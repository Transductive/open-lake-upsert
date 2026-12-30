package openlakeupsert

import org.apache.spark.sql.types.{IntegerType, StringType, StructType}

class PipelineRunnerSuite extends munit.FunSuite {
  private val initial = new StructType().add("id", IntegerType)
  private val extended = initial.add("region", StringType)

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
      (initial, new StructType().add("id", StringType).add("region", StringType), true)
    )) {
      val error = intercept[IllegalStateException](SparkUpsert.validateProjection(source, current, evolve))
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

  test("progress resets the budget and an unrelated error always stops the stream") {
    val budget = new PipelineRunner.RestartBudget(1)
    assertEquals(budget.next(retryable(), progressed = false), 1)
    assertEquals(budget.next(retryable(), progressed = true), 1)
    val invalid = new IllegalStateException("invalid MERGE")
    assert(intercept[IllegalStateException](budget.next(invalid, progressed = true)) eq invalid)
  }
}
