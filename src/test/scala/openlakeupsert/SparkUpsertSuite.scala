package openlakeupsert

import java.nio.file.Files
import java.util.concurrent.{FutureTask, TimeUnit}
import org.apache.spark.sql.{Row, SparkSession}
import scala.concurrent.duration._

class SparkUpsertSuite extends munit.FunSuite {
  override val munitTimeout: Duration = 2.minutes
  private val dir = Files.createTempDirectory("upsert-tests")
  private val source = "lake.raw.customers"
  private val sink = source + "_streaming_upsert"
  private val config = Config(
    source = Source(source),
    stream = Stream(dir.resolve("checkpoint").toString, "availableNow"),
    merge = Merge(Seq("tenant", "id"), Seq("event_time", "seq"), Some(SoftDelete("is_deleted"))),
    spark = Map(
      "spark.master" -> "local[2]",
      "spark.ui.enabled" -> "false",
      "spark.sql.shuffle.partitions" -> "2",
      "spark.sql.catalog.lake" -> "org.apache.iceberg.spark.SparkCatalog",
      "spark.sql.catalog.lake.type" -> "hadoop",
      "spark.sql.catalog.lake.warehouse" -> dir.resolve("warehouse").toUri.toString
    )
  )
  private lazy val spark = Main.session(config)

  override def beforeAll(): Unit = {
    spark.sparkContext.setLogLevel("WARN")
    spark.sql("CREATE NAMESPACE lake.raw")
    spark.sql(s"""CREATE TABLE $source (
                 |  tenant INT, id INT, name STRING, event_time TIMESTAMP, seq BIGINT, is_deleted BOOLEAN
                 |) USING iceberg""".stripMargin)
  }
  override def afterAll(): Unit = spark.stop()

  private def drain(job: Config): Unit = {
    val query = SparkUpsert.start(spark, job)
    try assert(query.awaitTermination(90000L))
    finally if (query.isActive) query.stop()
    // The assertion session caches its own Iceberg metadata, separate from the stream.
    spark.catalog.refreshTable(job.sink.table.getOrElse(job.source.table + "_streaming_upsert"))
  }

  test("validate reflected columns before creating a sink") {
    val invalid = config.copy(merge = config.merge.copy(primaryKeys = Seq("tenant", "bad_key")),
      sink = Sink(table = Some("lake.raw.invalid")))
    val error = intercept[IllegalArgumentException](SparkUpsert.start(spark, invalid))
    assert(error.getMessage.contains("bad_key"))
    assert(!spark.catalog.tableExists("lake.raw.invalid"))
    intercept[IllegalArgumentException](SparkUpsert.start(spark, config.copy(sink = Sink(Some(source)))))
  }

  test("deduplicate, keep soft deletes, ignore late and equal versions, then reactivate") {
    def append(rows: String): Unit = {
      spark.sql(s"INSERT INTO $source VALUES $rows")
      drain(config)
    }
    def state: List[Row] = spark.sql(s"SELECT tenant, id, name, seq, is_deleted FROM $sink ORDER BY tenant, id")
      .collect().toList

    append("""(1, 1, 'Alice', TIMESTAMP '2026-01-03', 2, false),
             |(1, 1, 'stale', TIMESTAMP '2026-01-03', 1, false),
             |(1, 1, 'older', TIMESTAMP '2026-01-02', 99, false),
             |(2, 1, 'Bob', TIMESTAMP '2026-01-04', 1, false)""".stripMargin)
    assertEquals(state, List(Row(1, 1, "Alice", 2L, false), Row(2, 1, "Bob", 1L, false)))
    append("""(1, 1, NULL, TIMESTAMP '2026-01-03', 3, true),
             |(2, 1, NULL, TIMESTAMP '2026-01-02', 5, true),
             |(3, 1, NULL, TIMESTAMP '2026-01-03', 6, true)""".stripMargin)
    val deleted = List(Row(1, 1, "Alice", 3L, true), Row(2, 1, "Bob", 1L, false), Row(3, 1, null, 6L, true))
    assertEquals(state, deleted)
    append("""(1, 1, 'replay', TIMESTAMP '2026-01-03', 3, false),
             |(3, 1, 'late', TIMESTAMP '2026-01-03', 4, false)""".stripMargin)
    assertEquals(state, deleted)
    append("(1, 1, 'Alicia', TIMESTAMP '2026-01-04', 1, false)")
    assertEquals(state.head, Row(1, 1, "Alicia", 1L, false))

    spark.sql(s"DELETE FROM $source WHERE tenant = 2")
    spark.sql(s"UPDATE $source SET name = 'overwritten', seq = 99 WHERE tenant = 1")
    append("(3, 1, 'Charlie', TIMESTAMP '2026-01-04', 7, false)")
    assertEquals(state, List(Row(1, 1, "Alicia", 1L, false), Row(2, 1, "Bob", 1L, false),
      Row(3, 1, "Charlie", 7L, false)))

    val beforeDelete = state
    spark.sql(s"DELETE FROM $source")
    assert(spark.table(s"$source.snapshots").where("operation = 'delete'").count() > 0)
    append("(4, 1, 'Dora', TIMESTAMP '2026-01-05', 1, false)")
    assertEquals(state, beforeDelete :+ Row(4, 1, "Dora", 1L, false))
  }

  test("add top-level columns on opt-in and resume the same checkpoint") {
    val events = "lake.raw.events"
    spark.sql(s"CREATE TABLE $events (id INT, seq BIGINT) USING iceberg")
    val job = config.copy(source = Source(events), merge = Merge(Seq("id"), Seq("seq")),
      stream = Stream(dir.resolve("evolution").toString, "availableNow"))
    spark.sql(s"INSERT INTO $events VALUES (1, 1)")
    drain(job)
    spark.sql(s"ALTER TABLE $events ADD COLUMN region STRING")
    spark.sql(s"INSERT INTO $events VALUES (1, 2, 'east')")
    val error = intercept[IllegalArgumentException](SparkUpsert.start(spark, job))
    assert(error.getMessage.contains("region"))
    drain(job.copy(sink = Sink(evolveSchema = true)))
    assertEquals(spark.table(events + "_streaming_upsert").collect().toList, List(Row(1, 2L, "east")))
  }

  test("the CLI reopens a running stream on additive schema changes before committing the batch") {
    val events = "lake.raw.live_events"
    val target = events + "_streaming_upsert"
    spark.sql(s"CREATE TABLE $events (id INT, seq BIGINT) USING iceberg")
    spark.sql(s"INSERT INTO $events VALUES (1, 1)")
    val job = config.copy(source = Source(events), merge = Merge(Seq("id"), Seq("seq")),
      sink = Sink(evolveSchema = true), stream = Stream(dir.resolve("live").toString, "500 milliseconds"))

    val worker = new FutureTask[Unit](() => SparkUpsert.run(spark, job))
    val thread = new Thread(worker, "stream-test")
    thread.setDaemon(true)
    thread.start()

    def awaitState(expected: Row): Unit = {
      val deadline = 40.seconds.fromNow
      while (deadline.hasTimeLeft()) {
        if (worker.isDone) worker.get()
        if (spark.catalog.tableExists(target)) {
          spark.catalog.refreshTable(target)
          if (spark.table(target).collect().toList == List(expected)) return
        }
        Thread.sleep(250)
      }
      fail(s"Timed out waiting for $expected")
    }

    try {
      awaitState(Row(1, 1L))
      spark.sql(s"ALTER TABLE $events ADD COLUMN region STRING")
      spark.sql(s"INSERT INTO $events VALUES (1, 2, 'west')")
      awaitState(Row(1, 2L, "west"))
    } finally {
      spark.streams.active.foreach(_.stop())
      worker.get(15, TimeUnit.SECONDS)
    }
  }

  test("custom sink, dedupe and merge SQL can project a different schema without configured keys") {
    val events = "lake.raw.changes"
    spark.sql(s"CREATE TABLE $events (id INT, seq BIGINT) USING iceberg")
    spark.sql(s"INSERT INTO $events VALUES (1, 3), (1, 8)")
    val job = config.copy(
      source = Source(events),
      stream = Stream(dir.resolve("custom").toString, "availableNow"),
      sink = Sink(Some("lake.raw.custom"), Some("CREATE TABLE {{sink}} (id INT, latest BIGINT) USING iceberg")),
      dedupe = Dedupe(sql = Some("SELECT id, max(seq) AS latest FROM {{batch}} GROUP BY id")),
      merge = Merge(sql = Some("""MERGE INTO {{sink}} t USING {{batch}} s ON s.id = t.id
                               |WHEN MATCHED THEN UPDATE SET *
                               |WHEN NOT MATCHED THEN INSERT *""".stripMargin))
    )
    drain(job)
    assertEquals(spark.table("lake.raw.custom").collect().toList, List(Row(1, 8L)))
  }
}
