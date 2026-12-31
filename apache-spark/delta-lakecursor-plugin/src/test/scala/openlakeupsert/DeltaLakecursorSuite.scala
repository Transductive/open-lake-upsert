package openlakeupsert

import java.nio.file.Files
import org.apache.spark.sql.Row
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

class DeltaLakecursorSuite extends munit.FunSuite {
  override val munitTimeout: Duration = 2.minutes
  private val dir = Files.createTempDirectory("delta-lakecursor")
  private def job(table: String) = Config(
    format = "delta",
    source = Source(s"default.$table"),
    stream = Stream(dir.resolve(table).toString, "availableNow"),
    merge = Merge(Seq("id")),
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

  private def create(source: String): Unit = {
    spark.sql(s"""CREATE TABLE $source (id INT, name STRING, seq INT) USING delta
                 |TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')""".stripMargin)
    spark.sql(s"INSERT INTO $source VALUES (7, 'Alice', 10), (8, 'Bob', 20)")
  }

  test("report the completed catalog CDF version and keep the same checkpoint across toggles") {
    LakecursorServer.withLakecursor { (endpoint, events) =>
      val config = job("customers")
      val source = config.source.table
      val sink = source + "_streaming_upsert"
      val metadata = dir.resolve("customers/metadata")
      val original = spark.streams.listListeners().toSet
      create(source)
      SparkUpsert.run(spark, config)
      val checkpoint = Files.readString(metadata)
      assert(events.isEmpty)

      spark.sql(s"UPDATE $source SET name = 'Alicia', seq = 1 WHERE id = 7")
      spark.sql(s"DELETE FROM $source WHERE id = 8")
      val enabled = Lakecursor(enabled = true, endpoint = endpoint)
      SparkUpsert.run(spark, config.copy(lakecursor = enabled))
      val detail = spark.sql(s"DESCRIBE DETAIL $source").head()
      val id = detail.getAs[String]("id")
      def reports = events.iterator().asScala.toList.filter(_.path("type").asText().startsWith("consumer."))
      assertEquals(reports.map(_.path("type").asText()), List("consumer.processed"))
      val processed = reports.head
      assertEquals(processed.path("dataset").asText(), s"delta:$id")
      assertEquals(processed.path("consumer").asText(), s"spark_catalog.$sink")
      assertEquals(processed.path("revision").asText(), "3")
      assertEquals(processed.at("/spark_batch/batch_id").asLong(-1), 1L)
      assert(!events.toString.contains(detail.getAs[String]("location")))
      assertEquals(spark.table(sink).collect().toList, List(Row(7, "Alicia", 1)))
      assertEquals(spark.streams.listListeners().toSet, original)

      events.clear()
      spark.sql(s"UPDATE $source SET id = 9 WHERE id = 7")
      val custom = enabled.copy(queryName = Some("mirror"), dataset = Some("sales.customers"), reportCheckpoints = true)
      SparkUpsert.run(spark, config.copy(lakecursor = custom))
      assertEquals(reports.map(_.path("type").asText()), List("consumer.processed", "consumer.checkpoint"))
      assert(reports.forall(e => e.path("dataset").asText() == "sales.customers" &&
        e.path("consumer").asText() == "mirror" && e.path("revision").asText() == "4"))
      assertEquals(spark.table(sink).collect().toList, List(Row(9, "Alicia", 1)))
      assertEquals(spark.streams.listListeners().toSet, original)

      events.clear()
      spark.sql(s"DELETE FROM $source WHERE id = 9")
      SparkUpsert.run(spark, config)
      assert(events.isEmpty)
      assert(spark.table(sink).isEmpty)
      assertEquals(Files.readString(metadata), checkpoint)
    }
  }

  test("invalid settings fail before Delta DDL and a reporting outage leaves the mirror running") {
    val config = job("unavailable")
    val source = config.source.table
    val sink = source + "_streaming_upsert"
    create(source)
    val original = spark.streams.listListeners().toSet
    def run(endpoint: String): Unit =
      SparkUpsert.run(spark, config.copy(lakecursor = Lakecursor(enabled = true, endpoint = endpoint)))
    intercept[IllegalArgumentException](run("bad://host"))
    assert(!spark.catalog.tableExists(sink) && !Files.exists(dir.resolve("unavailable")))
    run("http://127.0.0.1:1")
    assertEquals(spark.table(sink).count(), 2L)
    assertEquals(spark.streams.listListeners().toSet, original)
  }
}
