package openlakeupsert

import java.nio.file.Files
import org.apache.spark.sql.Row
import scala.concurrent.duration._

class DeltaUpsertSuite extends munit.FunSuite {
  override val munitTimeout: Duration = 3.minutes
  private val dir = Files.createTempDirectory("delta-upsert")
  private def job(name: String) = Config(
    source = Source(s"default.$name"),
    stream = Stream(dir.resolve(name).toString, "availableNow"),
    merge = Merge(Seq("id")),
    format = "delta",
    spark = Map(
      "spark.master" -> "local[2]",
      "spark.ui.enabled" -> "false",
      "spark.sql.shuffle.partitions" -> "2",
      "spark.databricks.delta.snapshotPartitions" -> "2",
      "spark.sql.warehouse.dir" -> dir.resolve("warehouse").toUri.toString
    )
  )
  private lazy val spark = Main.session(job("customers"))
  override def beforeAll(): Unit = spark.sparkContext.setLogLevel("WARN")
  override def afterAll(): Unit = spark.stop()

  private def create(source: String): Unit =
    spark.sql(s"""CREATE TABLE $source (id INT, seq INT, name STRING)
                 |USING delta TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')""".stripMargin)

  test("Delta reporting without the plugin fails before sink DDL or checkpoint changes") {
    val config = job("missing_plugin").copy(lakecursor = Lakecursor(enabled = true, endpoint = "http://localhost"))
    create(config.source.table)
    val error = intercept[IllegalArgumentException](SparkUpsert.run(spark, config))
    assert(error.getMessage.contains("--jars open-lake-upsert-delta-lakecursor.jar"))
    assert(error.getMessage.contains("--target delta-lakecursor"))
    assert(!spark.catalog.tableExists(config.source.table + "_streaming_upsert"))
    assert(!Files.exists(dir.resolve("missing_plugin")))
  }

  test("bootstrap, then mirror updates, deletes, key moves and reinserts by Delta commit") {
    val config = job("customers")
    val source = config.source.table
    val sink = source + "_streaming_upsert"
    def rows = spark.table(sink).orderBy("id").collect().toList
    create(source)
    spark.sql(s"INSERT INTO $source VALUES (1, 10, 'Alice'), (2, 20, 'Bob'), (3, 30, 'Cleo')")
    SparkUpsert.run(spark, config)
    val checkpoint = dir.resolve("customers/metadata")
    val query = Files.readString(checkpoint)
    assertEquals(rows, List(Row(1, 10, "Alice"), Row(2, 20, "Bob"), Row(3, 30, "Cleo")))
    assertEquals(spark.table(sink).columns.toList, List("id", "seq", "name"))
    spark.sql(s"UPDATE $source SET seq = 99, name = 'older commit' WHERE id = 1")
    spark.sql(s"UPDATE $source SET seq = 1, name = 'Alicia' WHERE id = 1")
    spark.sql(s"DELETE FROM $source WHERE id = 2")
    spark.sql(s"UPDATE $source SET id = 4 WHERE id = 3")
    spark.sql(s"INSERT INTO $source VALUES (5, 1, 'temporary')")
    spark.sql(s"DELETE FROM $source WHERE id = 5")
    SparkUpsert.run(spark, config)
    assertEquals(rows, List(Row(1, 1, "Alicia"), Row(4, 30, "Cleo")))
    spark.sql(s"INSERT INTO $source VALUES (2, 0, 'Bob again')")
    spark.sql(s"DELETE FROM $source WHERE id = 4")
    spark.sql(s"INSERT INTO $source VALUES (4, 2, 'new key owner')")
    SparkUpsert.run(spark, config)
    assertEquals(rows, List(Row(1, 1, "Alicia"), Row(2, 0, "Bob again"), Row(4, 2, "new key owner")))
    assertEquals(Files.readString(checkpoint), query)

    // Re-read the change history, including both sides of each UPDATE, into the same target.
    val replay = config.copy(source = Source(source, Map("startingVersion" -> "0")),
      stream = Stream(dir.resolve("replay").toString, "availableNow"))
    SparkUpsert.run(spark, replay)
    assertEquals(rows, spark.table(source).orderBy("id").collect().toList)
  }

  test("require CDF and reject mixed formats before creating a sink or checkpoint") {
    val config = job("no_feed")
    spark.sql("CREATE TABLE default.no_feed (id INT) USING DELTA")
    val e = intercept[IllegalArgumentException](SparkUpsert.run(spark, config))
    assert(e.getMessage.contains("Change Data Feed"), e.getMessage)
    assert(!spark.catalog.tableExists("default.no_feed_streaming_upsert"))
    assert(!Files.exists(dir.resolve("no_feed")))
    assert(!spark.sql("SHOW TBLPROPERTIES default.no_feed").collect().exists(_.getString(0) == "delta.enableChangeDataFeed"))

    val mixed = job("mixed")
    create(mixed.source.table)
    val invalid = mixed.copy(sink = Sink(createSql = Some("CREATE TABLE {{sink}} (id INT) USING iceberg")))
    val wrong = intercept[IllegalArgumentException](SparkUpsert.run(spark, invalid))
    assert(wrong.getMessage.contains("USING delta"), wrong.getMessage)
    assert(!spark.catalog.tableExists("default.mixed_streaming_upsert"))
    spark.sql("CREATE TABLE default.mixed_streaming_upsert (id INT, seq INT, name STRING) USING parquet")
    val failed = intercept[IllegalArgumentException](SparkUpsert.run(spark, mixed))
    assert(failed.getMessage.contains("Delta table"), failed.getMessage)
    assert(!Files.exists(dir.resolve("mixed")))
  }

  test("resume after opt-in evolution and prevent a replaced Delta sink from consuming offsets") {
    val config = job("evolution")
    val source = config.source.table
    val sink = source + "_streaming_upsert"
    create(source)
    spark.sql(s"INSERT INTO $source VALUES (1, 1, 'Alice')")
    SparkUpsert.run(spark, config)
    spark.sql(s"ALTER TABLE $source ADD COLUMNS (city STRING)")
    spark.sql(s"UPDATE $source SET city = 'NY' WHERE id = 1")
    val blocked = intercept[IllegalArgumentException](SparkUpsert.run(spark, config))
    assert(blocked.getMessage.contains("evolveSchema"), blocked.getMessage)
    assert(!spark.table(sink).columns.contains("city"))
    val evolved = config.copy(sink = Sink(evolveSchema = true))
    SparkUpsert.run(spark, evolved)
    assertEquals(spark.table(sink).collect().toList, List(Row(1, 1, "Alice", "NY")))
    spark.sql(s"DROP TABLE $sink")
    spark.sql(s"CREATE TABLE $sink (id INT, seq INT, name STRING, city STRING) USING delta")
    val replaced = intercept[IllegalArgumentException](SparkUpsert.run(spark, evolved))
    assert(replaced.getMessage.contains("different Delta table UUID"), replaced.getMessage)
    assertEquals(spark.table(sink).count(), 0L)
  }

  test("reject a replacement source before changing the sink, even with matching columns") {
    val config = job("replacement")
    val source = config.source.table
    val sink = source + "_streaming_upsert"
    create(source)
    spark.sql(s"INSERT INTO $source VALUES (7, 10, 'Alice')")
    SparkUpsert.run(spark, config)
    spark.sql(s"DROP TABLE $source")
    create(source)
    spark.sql(s"INSERT INTO $source VALUES (7, 11, 'New table')")
    val failure = intercept[IllegalArgumentException](SparkUpsert.run(spark, config))
    assert(failure.getMessage.contains("Source UUID"), failure.getMessage)
    assertEquals(spark.table(sink).collect().toList, List(Row(7, 10, "Alice")))
  }

  test("composite keys, explicit Delta CREATE and custom de-duplication keep CDF metadata out of the sink") {
    val config = job("composite").copy(
      merge = Merge(Seq("tenant", "id")),
      sink = Sink(createSql = Some(
        "CREATE TABLE IF NOT EXISTS {{sink}} (tenant INT, id INT, name STRING) USING DELTA PARTITIONED BY (tenant)")),
      dedupe = Dedupe(sql = Some(
        """SELECT tenant, id, upper(name) AS name, _change_type FROM (
          |  SELECT tenant, id, name, _change_type,
          |    ROW_NUMBER() OVER (PARTITION BY tenant, id ORDER BY _commit_version DESC,
          |      CASE WHEN _change_type IN ('insert','update_postimage') THEN 1 ELSE 0 END DESC) AS rn
          |  FROM {{batch}}
          |) WHERE rn = 1""".stripMargin)))
    val source = config.source.table
    val sink = source + "_streaming_upsert"
    spark.sql(s"""CREATE TABLE $source (tenant INT, id INT, name STRING) USING DELTA
                 |TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')""".stripMargin)
    spark.sql(s"INSERT INTO $source VALUES (1, 1, 'Alice'), (2, 1, 'Bob')")
    SparkUpsert.run(spark, config)
    spark.sql(s"DELETE FROM $source WHERE tenant = 2")
    spark.sql(s"UPDATE $source SET name = 'Alicia' WHERE tenant = 1")
    SparkUpsert.run(spark, config)
    assertEquals(spark.table(sink).collect().toList, List(Row(1, 1, "ALICIA")))
    assertEquals(spark.table(sink).columns.toList, List("tenant", "id", "name"))
  }
}
