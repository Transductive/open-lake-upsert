package openlakeupsert

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.sun.net.httpserver.HttpServer
import java.net.InetSocketAddress
import java.nio.file.Files
import java.util.concurrent.ConcurrentLinkedQueue
import org.apache.spark.sql.Row
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._

class LakecursorSuite extends munit.FunSuite {
  override val munitTimeout: Duration = 2.minutes
  private val dir = Files.createTempDirectory("lakecursor-tests")
  private def jobFor(table: String, reporting: Lakecursor = Lakecursor()): Config = Config(
    source = Source(s"lake.raw.$table"),
    stream = Stream(dir.resolve(table).toString, "availableNow"),
    merge = Merge(Seq("id"), Seq("seq")),
    lakecursor = reporting,
    spark = Map(
      "spark.master" -> "local[2]",
      "spark.ui.enabled" -> "false",
      "spark.sql.shuffle.partitions" -> "2",
      "spark.sql.catalog.lake" -> "org.apache.iceberg.spark.SparkCatalog",
      "spark.sql.catalog.lake.type" -> "hadoop",
      "spark.sql.catalog.lake.warehouse" -> dir.resolve("warehouse").toUri.toString
    )
  )
  private lazy val spark = Main.session(jobFor("watched"))
  override def beforeAll(): Unit = {
    spark.sparkContext.setLogLevel("WARN")
    spark.sql("CREATE NAMESPACE lake.raw")
  }
  override def afterAll(): Unit = spark.stop()
  private def drain(job: Config): Unit = SparkUpsert.run(spark, job)

  private def withLakecursor(run: (String, ConcurrentLinkedQueue[JsonNode]) => Unit): Unit = {
    val events = new ConcurrentLinkedQueue[JsonNode]()
    val mapper = new ObjectMapper()
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext("/api/v1/events", exchange => {
      try {
        events.add(mapper.readTree(exchange.getRequestBody))
        exchange.sendResponseHeaders(204, -1)
      } finally exchange.close()
    })
    server.start()
    try run(s"http://127.0.0.1:${server.getAddress.getPort}", events)
    finally server.stop(0)
  }

  test("Lakecursor follows the source across opt-in, overrides and opt-out on one checkpoint") {
    withLakecursor { (endpoint, events) =>
      val job = jobFor("watched", Lakecursor(endpoint = endpoint))
      val source = job.source.table
      val sink = source + "_streaming_upsert"
      val cp = dir.resolve("watched")
      val original = spark.streams.listListeners().toSet
      spark.sql(s"CREATE TABLE $source (id INT, seq BIGINT) USING iceberg")
      def append(seq: Int): Unit = spark.sql(s"INSERT INTO $source VALUES (1, $seq)")
      def types = events.iterator().asScala.map(_.path("type").asText()).toList
      append(1)
      drain(job)
      assert(events.isEmpty)
      val checkpoint = Files.readString(cp.resolve("metadata"))

      append(2)
      val enabled = Lakecursor(enabled = true, endpoint = endpoint)
      drain(job.copy(lakecursor = enabled))
      val head = spark.sql(s"SELECT snapshot_id FROM $source.snapshots ORDER BY committed_at DESC").head().getLong(0)
      assertEquals(types, List("revision.observed", "consumer.processed"))
      val processed = events.iterator().asScala.toList.last
      assertEquals(processed.path("revision").asText(), head.toString)
      assertEquals(processed.path("consumer").asText(), sink)
      assertEquals(processed.path("dataset").asText(), source)
      assertEquals(processed.path("spark_batch").path("batch_id").asLong(), 1L)
      assertEquals(processed.at("/spark_batch/engine_version").asText(), spark.version)
      assertEquals(spark.streams.listListeners().toSet, original)

      events.clear()
      append(3)
      val custom = enabled.copy(queryName = Some("customer-upsert"), dataset = Some("raw.events"), reportCheckpoints = true)
      val query = SparkUpsert.start(spark, job.copy(lakecursor = custom))
      assertEquals(query.name, "customer-upsert")
      assert(query.awaitTermination(30000L))
      val deadline = 10.seconds.fromNow
      while (deadline.hasTimeLeft() && (events.size < 3 || spark.streams.listListeners().toSet != original)) Thread.sleep(25)
      assertEquals(types, List("revision.observed", "consumer.processed", "consumer.checkpoint"))
      assert(events.iterator().asScala.forall(e => e.path("dataset").asText() == "raw.events" &&
        e.path("consumer").asText() == "customer-upsert"))
      assertEquals(spark.streams.listListeners().toSet, original)

      append(4)
      drain(job)
      assertEquals(events.size, 3)
      assertEquals(Files.readString(cp.resolve("metadata")), checkpoint)
      assertEquals(spark.table(sink).collect().toList, List(Row(1, 4L)))
    }
  }

  test("invalid Lakecursor settings fail before sink DDL and a reporting outage does not fail MERGE") {
    val job = jobFor("report_failure", Lakecursor(enabled = true, endpoint = "bad://host"))
    val source = job.source.table
    val sink = source + "_streaming_upsert"
    val cp = dir.resolve("report_failure")
    spark.sql(s"CREATE TABLE $source (id INT, seq BIGINT) USING iceberg")
    spark.sql(s"INSERT INTO $source VALUES (1, 1)")
    val original = spark.streams.listListeners().toSet
    intercept[IllegalArgumentException](drain(job))
    assert(!spark.catalog.tableExists(sink) && !Files.exists(cp))
    drain(job.copy(lakecursor = job.lakecursor.copy(endpoint = "http://127.0.0.1:1")))
    assertEquals(spark.table(sink).collect().toList, List(Row(1, 1L)))
    assertEquals(spark.streams.listListeners().toSet, original)
  }
}
