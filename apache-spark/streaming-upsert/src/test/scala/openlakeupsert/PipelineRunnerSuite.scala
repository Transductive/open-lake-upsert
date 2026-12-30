package openlakeupsert

import org.apache.spark.sql.types.{ArrayType, IntegerType, LongType, MapType, StringType, StructField, StructType}

class PipelineRunnerSuite extends munit.FunSuite {
  private val id = StructField("id", IntegerType)
  private val region = StructField("region", StringType)
  private def projection(fields: StructField*) = SourceProjection(StructType(fields), Map.empty)
  private val initial = projection(id)
  private val extended = projection(id, region)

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
      (initial, projection(id.copy(dataType = StringType), region), true),
      (initial, projection(id.copy(nullable = false)), true),
      (initial.copy(fieldIds = Map(1 -> "id")), initial.copy(fieldIds = Map(3 -> "id")), true)
    )) {
      val error = intercept[RuntimeException](SparkUpsert.validateProjection(source, current, evolve))
      assertEquals(RetryableCondition.find(error), None)
    }
  }

  test("comments at any depth and top-level moves can accompany a restart for new columns") {
    def details(label: StructField) =
      StructField("details", ArrayType(MapType(StringType, StructType(Seq(label)))))
    val label = StructField("label", StringType)
    val original = projection(id, details(label))
    val documented = id.withComment("Customer ID")
    val reordered = projection(details(label.withComment("New")), documented)
    SparkUpsert.validateProjection(original, reordered, evolve = false)
    SparkUpsert.validateProjection(reordered, original, evolve = false)
    val added = projection(details(label.withComment("New")), region, documented)
    assertEquals(original.addedColumns(added), Seq("region"))
    intercept[RetryableCondition.ColumnsAdded](SparkUpsert.validateProjection(original, added, evolve = true))
  }

  test("a comment and a new column cannot hide an incompatible nested change") {
    val code = StructField("code", IntegerType)
    val label = StructField("label", StringType)
    def payload(fields: StructField*) = StructField("details", StructType(fields))
    val original = projection(id, payload(code, label))
    val changed = Seq(
      payload(code.copy(name = "renamed"), label),
      payload(code.copy(dataType = LongType), label),
      payload(code.copy(nullable = false), label),
      payload(code), payload(label, code), payload(code, label, region))
    changed.foreach { field =>
      val current = projection(id.withComment("Customer ID"), field, region)
      intercept[IllegalArgumentException](SparkUpsert.validateProjection(original, current, evolve = true))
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
