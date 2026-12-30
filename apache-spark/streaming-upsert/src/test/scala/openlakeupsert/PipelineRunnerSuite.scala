package openlakeupsert

import org.apache.iceberg.Schema
import org.apache.iceberg.types.Types.{IntegerType, NestedField, StringType}

class PipelineRunnerSuite extends munit.FunSuite {
  private val id = NestedField.optional(1, "id", IntegerType.get())
  private val region = NestedField.optional(2, "region", StringType.get())
  private val initial = new Schema(id)
  private val extended = new Schema(id, region)

  private def retryable(): Throwable = {
    val condition = intercept[RetryableCondition.ColumnsAdded] {
      SparkUpsert.validateProjection(initial, extended, evolve = true)
    }
    // Spark wraps the exception from foreachBatch.
    new RuntimeException("stream", new RuntimeException("batch", condition))
  }

  test("only new columns with opt-in evolution mark a stale projection as retryable") {
    SparkUpsert.validateProjection(initial, initial, evolve = false)
    assert(RetryableCondition.find(retryable()).isDefined)
    for ((source, current, evolve) <- Seq(
      (initial, extended, false),
      (extended, initial, true),
      (initial, new Schema(NestedField.optional(1, "id", StringType.get()), region), true),
      (initial, new Schema(NestedField.optional(3, "id", IntegerType.get())), true)
    )) {
      val error = intercept[RuntimeException](SparkUpsert.validateProjection(source, current, evolve))
      assertEquals(RetryableCondition.find(error), None)
    }
  }

  test("allow exactly N restarts and rethrow the original failure on exhaustion") {
    val budget = new PipelineRunner.RestartBudget(2)
    assertEquals(budget.next(retryable(), progressed = false), 1)
    assertEquals(budget.next(retryable(), progressed = false), 2)
    val last = retryable()
    assert(intercept[RuntimeException](budget.next(last, progressed = false)) eq last)
    assert(intercept[RuntimeException](new PipelineRunner.RestartBudget(0).next(last, progressed = true)) eq last)
  }

  test("a later batch confirms a commit only within its own run") {
    val progress = new PipelineRunner.RunProgress
    intercept[IllegalStateException](progress.batch(7L)(throw new IllegalStateException("write failed")))
    progress.batch(8L)(())
    assert(!progress.hasCommittedBatch)
    progress.batch(8L)(())
    assert(!progress.hasCommittedBatch)
    intercept[RetryableCondition.SinkChanged] {
      progress.batch(9L)(throw new RetryableCondition.SinkChanged("replaced"))
    }
    assert(progress.hasCommittedBatch)
    val restarted = new PipelineRunner.RunProgress
    restarted.batch(9L)(())
    assert(!restarted.hasCommittedBatch)
  }

  test("progress resets the budget and an unrelated error always stops the stream") {
    val budget = new PipelineRunner.RestartBudget(1)
    assertEquals(budget.next(retryable(), progressed = false), 1)
    assertEquals(budget.next(retryable(), progressed = true), 1)
    val invalid = new IllegalStateException("invalid MERGE")
    assert(intercept[IllegalStateException](budget.next(invalid, progressed = true)) eq invalid)
  }
}
