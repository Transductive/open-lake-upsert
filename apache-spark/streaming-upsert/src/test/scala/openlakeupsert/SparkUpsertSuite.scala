package openlakeupsert

import java.io.{DataInputStream, DataOutputStream, EOFException, IOException}
import java.net.InetSocketAddress
import java.nio.file.Files
import java.util.UUID
import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch, FutureTask, TimeUnit}
import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.sun.net.httpserver.HttpServer
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.iceberg.TableUtil
import org.apache.iceberg.spark.Spark3Util
import org.apache.iceberg.types.Types
import org.apache.logging.log4j.{Level, LogManager}
import org.apache.logging.log4j.core.{LogEvent, Logger}
import org.apache.logging.log4j.core.appender.AbstractAppender
import org.apache.logging.log4j.core.config.Property
import org.apache.spark.sql.{Row, SparkSession, SparkSessionExtensions, SparkSessionExtensionsProvider}
import org.apache.spark.sql.catalyst.plans.logical.CreateTable
import org.apache.spark.sql.execution.QueryExecution
import org.apache.spark.sql.execution.streaming.checkpointing.FileContextBasedCheckpointFileManager
import org.apache.spark.sql.util.QueryExecutionListener
import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.util.Using

class InterruptedCheckpointManager(path: Path, conf: Configuration)
    extends FileContextBasedCheckpointFileManager(path, conf) {
  override def renameTempFile(temp: Path, dest: Path, overwrite: Boolean): Unit = {
    require(dest.getName == "_open_lake_upsert_sink" && !overwrite)
    throw new IOException("Interrupted before publishing the sink UUID")
  }
}

object TestSessionExtension {
  val calls = new java.util.concurrent.atomic.AtomicInteger
}

class TestSessionExtension extends SparkSessionExtensionsProvider {
  override def apply(extensions: SparkSessionExtensions): Unit = {
    TestSessionExtension.calls.incrementAndGet()
  }
}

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
      "spark.sql.extensions" -> classOf[TestSessionExtension].getName,
      "spark.sql.shuffle.partitions" -> "2",
      "spark.sql.catalog.lake" -> "org.apache.iceberg.spark.SparkCatalog",
      "spark.sql.catalog.lake.type" -> "hadoop",
      "spark.sql.catalog.mirror" -> "org.apache.iceberg.spark.SparkCatalog",
      "spark.sql.catalog.mirror.type" -> "hadoop",
      "spark.sql.catalog.mirror.warehouse" -> dir.resolve("warehouse").toUri.toString,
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

  test("preserve submitted and YAML extensions in order and load Iceberg once") {
    val iceberg = "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
    assertEquals(Main.extensions(Some("x.A, x.B"), Some(s"x.B, x.C, $iceberg, ")), s"x.A,x.B,x.C,$iceberg")
    assertEquals(Main.extensions(None, None), iceberg)
    assertEquals(spark.conf.get("spark.sql.extensions"), s"${classOf[TestSessionExtension].getName},$iceberg")
    assertEquals(TestSessionExtension.calls.get(), 1)
  }

  test("previewed dedupe and merge SQL run verbatim with quoted names and marker values") {
    val session = spark
    import session.implicits._
    val target = "lake.raw.preview"
    val rows = Seq((7, 1, "Alice", "I"), (7, 2, "sparse", "D'EL"))
      .toDF("customer id", "seq", "__olu_rank", "operation")
    val job = config.copy(merge = Merge(Seq("customer id"), Seq("seq"),
      Some(SoftDelete("operation", Seq("D'EL")))))
    val statements = BatchSql.generate(job, rows.columns.toSeq, target)
    assert(!statements.dedupe.contains("*") && !statements.merge.contains("*"))
    assert(statements.dedupe.contains("ROW_NUMBER() OVER event_order"))
    assert(statements.dedupe.contains("FIRST_VALUE("))
    assert(statements.merge.contains("USING `deduped_batch` AS s"))
    assert(!spark.catalog.tableExists("deduped_batch"))
    spark.sql(s"CREATE TABLE $target (`customer id` INT, seq INT, __olu_rank STRING, operation STRING) USING iceberg")
    rows.createTempView("raw_batch")
    try {
      spark.sql(statements.dedupe)
      assertEquals(spark.sql("SELECT __olu_rank FROM deduped_batch").head().getString(0), "sparse")
      spark.sql(statements.merge)
      assertEquals(spark.table(target).collect().toList, List(Row(7, 2, "Alice", "D'EL")))
    } finally {
      spark.catalog.dropTempView("deduped_batch")
      spark.catalog.dropTempView("raw_batch")
    }
  }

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
      val source = "lake.raw.watched"
      val sink = source + "_streaming_upsert"
      val cp = dir.resolve("watched")
      val job = config.copy(source = Source(source), stream = Stream(cp.toString, "availableNow"),
        merge = Merge(Seq("id"), Seq("seq")), lakecursor = Lakecursor(endpoint = endpoint))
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
    val source = "lake.raw.report_failure"
    val sink = source + "_streaming_upsert"
    val cp = dir.resolve("report_failure")
    val job = config.copy(source = Source(source), stream = Stream(cp.toString, "availableNow"),
      merge = Merge(Seq("id"), Seq("seq")), lakecursor = Lakecursor(enabled = true, endpoint = "bad://host"))
    spark.sql(s"CREATE TABLE $source (id INT, seq BIGINT) USING iceberg")
    spark.sql(s"INSERT INTO $source VALUES (1, 1)")
    val original = spark.streams.listListeners().toSet
    intercept[IllegalArgumentException](drain(job))
    assert(!spark.catalog.tableExists(sink) && !Files.exists(cp))
    drain(job.copy(lakecursor = job.lakecursor.copy(endpoint = "http://127.0.0.1:1")))
    assertEquals(spark.table(sink).collect().toList, List(Row(1, 1L)))
    assertEquals(spark.streams.listListeners().toSet, original)
  }

  private def currentSink(target: String): IcebergTables.TableState =
    IcebergTables.refresh(spark, IcebergTables.resolve(spark, target))

  private def captureLogs(name: String, level: Level)(run: ConcurrentLinkedQueue[String] => Unit): Unit = {
    val logger = LogManager.getLogger(name).asInstanceOf[Logger]
    val original = logger.getLevel
    val messages = new ConcurrentLinkedQueue[String]()
    val appender = new AbstractAppender("upsert-test", null, null, true, Property.EMPTY_ARRAY) {
      override def append(event: LogEvent): Unit = {
        messages.add(event.getMessage.getFormattedMessage)
      }
    }
    appender.start()
    logger.addAppender(appender)
    logger.setLevel(level)
    try run(messages) finally {
      logger.setLevel(original)
      logger.removeAppender(appender)
      appender.stop()
    }
  }

  private def assertSparkCreate(name: String)(run: => Unit): Unit = {
    val executed = new CountDownLatch(1)
    val listener = new QueryExecutionListener {
      override def onFailure(func: String, qe: QueryExecution, error: Exception): Unit = ()
      override def onSuccess(func: String, qe: QueryExecution, duration: Long): Unit = qe.analyzed match {
        case create: CreateTable if create.tableName.name() == name => executed.countDown()
        case _ => ()
      }
    }
    spark.listenerManager.register(listener)
    try {
      run
      assert(executed.await(5, TimeUnit.SECONDS), s"Spark did not execute CREATE TABLE for $name")
    } finally spark.listenerManager.unregister(listener)
  }

  test("validate reflected columns before creating a sink") {
    val invalid = config.copy(merge = config.merge.copy(primaryKeys = Seq("tenant", "bad_key")),
      sink = Sink(table = Some("lake.raw.invalid")))
    val error = intercept[IllegalArgumentException](SparkUpsert.start(spark, invalid))
    assert(error.getMessage.contains("bad_key"))
    assert(!spark.catalog.tableExists("lake.raw.invalid"))
    intercept[IllegalArgumentException](SparkUpsert.start(spark, config.copy(sink = Sink(Some(source)))))
    val invalidVersion = invalid.copy(merge = config.merge.copy(orderBy = Seq("name")))
    val typeError = intercept[IllegalArgumentException](SparkUpsert.start(spark, invalidVersion))
    assert(typeError.getMessage.contains("integer sequence or event timestamp"))
  }

  test("case differences cannot bypass sink type checks before CREATE, evolution or checkpoint writes") {
    val session = spark.newSession()
    session.conf.set("spark.sql.caseSensitive", "false")
    val events = "lake.raw.case_amounts"
    session.sql(s"CREATE TABLE $events (id BIGINT, seq BIGINT, amount DECIMAL(12,2), label STRING) USING iceberg")
    session.sql(s"INSERT INTO $events VALUES (1, 9007199254740992, 42.75, 'Alice')")
    for {
      (field, definition) <- Seq(
        "amount" -> "id BIGINT, SEQ BIGINT, AMOUNT DECIMAL(12,0)",
        "seq" -> "id BIGINT, SEQ DOUBLE, AMOUNT DECIMAL(12,2)",
        "id" -> "ID DOUBLE, SEQ BIGINT, AMOUNT DECIMAL(12,2)")
      existing <- Seq(true, false)
    } {
      val name = s"case_${field}_$existing"
      val target = "lake.raw." + name
      val progress = dir.resolve(name)
      val ddl = s"CREATE TABLE {{sink}} ($definition) USING iceberg"
      if (existing) session.sql(ddl.replace("{{sink}}", target))
      val job = config.copy(source = Source(events), stream = Stream(progress.toString, "availableNow"),
        sink = Sink(Some(target), Option.unless(existing)(ddl), evolveSchema = true),
        merge = Merge(Seq("id"), Seq("seq")))
      val error = intercept[IllegalArgumentException](SparkUpsert.run(session, job))
      assert(error.getMessage.contains(s"Incompatible column '$field'"), error.getMessage)
      assert(!Files.exists(progress))
      assertEquals(session.catalog.tableExists(target), existing)
      if (existing) {
        session.catalog.refreshTable(target)
        assert(!session.table(target).columns.contains("label"))
        assert(session.table(target).isEmpty)
      }
    }
  }

  test("mixed-case keys, ordering and marker preserve exact values and resume with the source spelling") {
    val session = spark.newSession()
    session.conf.set("spark.sql.caseSensitive", "false")
    val events = "lake.raw.mixed_events"
    val target = "lake.raw.mixed_state"
    val progress = dir.resolve("mixed")
    session.sql(s"CREATE TABLE $events (id BIGINT, seq BIGINT, amount DECIMAL(12,2), deleted BOOLEAN) USING iceberg")
    session.sql(s"INSERT INTO $events VALUES (1, 9007199254740992, 42.75, false)")
    val ddl = "CREATE TABLE {{sink}} (ID BIGINT, SEQ BIGINT, AMOUNT DECIMAL(12,2), DELETED BOOLEAN) USING iceberg"
    val job = config.copy(source = Source(events), stream = Stream(progress.toString, "availableNow"),
      sink = Sink(Some(target), Some(ddl)), merge = Merge(Seq("Id"), Seq("SeQ"), Some(SoftDelete("Deleted"))))
    SparkUpsert.run(session, job)
    val original = Files.readString(progress.resolve("metadata"))
    assertEquals(session.table(target).head().getDecimal(2).toPlainString, "42.75")

    val resumed = job.copy(merge = Merge(Seq("id"), Seq("seq"), Some(SoftDelete("deleted"))))
    session.sql(s"INSERT INTO $events VALUES (1, 9007199254740993, 51.25, false)")
    SparkUpsert.run(session, resumed)
    assertEquals(session.table(target).head().getLong(1), 9007199254740993L)
    session.sql(s"ALTER TABLE $events ADD COLUMN region STRING")
    session.sql(s"INSERT INTO $events VALUES (1, 9007199254740994, 64.80, false, 'east'), " +
      "(1, 9007199254740995, NULL, true, NULL)")
    SparkUpsert.run(session, job.copy(sink = job.sink.copy(evolveSchema = true)))
    assertEquals(session.table(target).columns.toList, List("ID", "SEQ", "AMOUNT", "DELETED", "region"))
    assertEquals(session.table(target).collect().toList,
      List(Row(1L, 9007199254740995L, new java.math.BigDecimal("64.80"), true, "east")))
    assertEquals(Files.readString(progress.resolve("metadata")), original)
  }

  test("the session resolver rejects ambiguous matches and respects exact spelling in case-sensitive mode") {
    val strict = spark.newSession()
    strict.conf.set("spark.sql.caseSensitive", "true")
    val folded = spark.newSession()
    folded.conf.set("spark.sql.caseSensitive", "false")
    val events = "lake.raw.strict_events"
    val target = "lake.raw.strict_state"
    val progress = dir.resolve("strict")
    strict.sql(s"CREATE TABLE $events (id INT, seq BIGINT, amount INT) USING iceberg")
    strict.sql(s"INSERT INTO $events VALUES (1, 1, 42)")
    strict.sql(s"CREATE TABLE $target (id INT, seq BIGINT, amount INT, AMOUNT INT) USING iceberg")
    val job = config.copy(source = Source(events), stream = Stream(progress.toString, "availableNow"),
      sink = Sink(Some(target), evolveSchema = true), merge = Merge(Seq("id"), Seq("seq")))
    def reject(session: SparkSession, c: Config, reason: String): Unit = {
      val error = intercept[IllegalArgumentException](SparkUpsert.run(session, c))
      assert(error.getMessage.contains(reason), error.getMessage)
      assert(!Files.exists(progress))
    }
    reject(folded, job, "Ambiguous column 'amount'")
    reject(folded, job.copy(merge = Merge(Seq("id", "ID"), Seq("seq"))), "distinct column names")
    reject(strict, job.copy(merge = Merge(Seq("ID"), Seq("seq"))), "Unknown column 'ID'")
    SparkUpsert.run(strict, job)
    assertEquals(strict.table(target).collect().toList, List(Row(1, 1L, 42, null)))
  }

  test("different catalog aliases resolving to the same UUID cannot write or evolve the source") {
    val target = "mirror.raw.customers"
    val progress = dir.resolve("self-merge")
    val before = Spark3Util.loadIcebergTable(spark, source)
    val original = before.currentSnapshot()
    val schemaId = before.schema().schemaId()
    assertEquals(Spark3Util.loadIcebergTable(spark, target).uuid(), before.uuid())
    val job = config.copy(stream = Stream(progress.toString, "availableNow", dropCheckpointWhenSinkRecreated = true),
      dedupe = Dedupe(sql = Some("SELECT tenant, id, event_time, seq, is_deleted, name AS extra FROM {{batch}}")),
      sink = Sink(Some(target), evolveSchema = true))
    val error = intercept[IllegalArgumentException](SparkUpsert.start(spark, job))
    assert(error.getMessage.contains("source Iceberg table"), error.getMessage)
    intercept[IllegalArgumentException] {
      IcebergTables.checkSink(spark, IcebergTables.resolve(spark, target), before.uuid(),
        java.util.UUID.randomUUID(), recover = true)
    }
    assert(!Files.exists(progress))
    before.refresh()
    assertEquals(before.currentSnapshot(), original)
    assertEquals(before.schema().schemaId(), schemaId)
  }

  test("reject stars, unnamed expressions and ambiguous projections before sink creation") {
    val target = "lake.raw.invalid_projection"
    val progress = dir.resolve("invalid_projection")
    val valid = "SELECT id, max(seq) AS seq FROM {{batch}} GROUP BY id"
    val merge = "MERGE INTO {{sink}} t USING {{batch}} s ON t.id = s.id WHEN MATCHED THEN UPDATE SET seq = s.seq"
    def reject(query: String, statement: String, reason: String): Unit = {
      val job = config.copy(stream = Stream(progress.toString, "availableNow"), sink = Sink(Some(target)),
        dedupe = Dedupe(sql = Some(query)), merge = Merge(sql = Some(statement)))
      val error = intercept[IllegalArgumentException](SparkUpsert.start(spark, job))
      assert(error.getMessage.toLowerCase.contains(reason.toLowerCase), error.getMessage)
      assert(!spark.catalog.tableExists(target) && !Files.exists(progress))
    }
    Seq("SELECT * FROM {{batch}}", "SELECT b.* FROM {{batch}} b",
      "SELECT * EXCEPT (tenant) FROM {{batch}}",
      "SELECT struct(b.*) AS payload FROM {{batch}} b",
      "WITH x AS (SELECT * FROM {{batch}}) SELECT id, seq FROM x",
      "SELECT id, seq FROM (SELECT DISTINCT * FROM {{batch}}) x",
      "SELECT id, seq FROM {{batch}} WHERE EXISTS (SELECT * FROM {{batch}})"
    ).foreach(query => reject(query, merge, "wildcard"))
    Seq(merge.replace("seq = s.seq", "*"), merge + " WHEN NOT MATCHED THEN INSERT *",
      merge.replace("USING {{batch}}", "USING (SELECT b.* FROM {{batch}} b)"),
      "WITH x AS (SELECT * FROM {{batch}}) " + merge.replace("{{batch}}", "x")
    ).foreach(statement => reject(valid, statement, "wildcard"))
    reject("SELECT id, max(seq) FROM {{batch}} GROUP BY id", merge, "alias")
    reject("SELECT id, seq AS ID FROM {{batch}}", merge, "ambiguous")
    reject("SELECT id, seq FROM {{batch}} UNION ALL TABLE {{batch}}", merge, "explicit select")
    reject(valid, merge.replace("t.id =", "id ="), "ambiguous")
    reject(valid, merge.replace("seq = s.seq", "seq = seq"), "ambiguous")
    reject(valid, merge + ", t.SEQ = s.seq", "ambiguous")
    reject(valid, merge + " WHEN NOT MATCHED THEN INSERT (id, ID) VALUES (s.id, s.seq)", "ambiguous")
    reject("SELECT id, a.seq FROM {{batch}} a JOIN {{batch}} b ON a.id = b.id", merge, "ambiguous")
  }

  test("count, multiplication and literal asterisks are not column expansion") {
    val query = """SELECT id, max(seq * 2) AS seq, count(*) AS total, '*' AS label
                  |FROM {{batch}} /* SELECT * */ GROUP BY id""".stripMargin
    val job = config.copy(merge = Merge(Seq("id"), Seq("seq")), dedupe = Dedupe(sql = Some(query)))
    val sql = BatchSql.generate(job, Seq("id", "seq"), "lake.raw.preview_named")
    assert(sql.merge.contains("s.`total`") && sql.merge.contains("s.`label`"))
    assert(!sql.dedupe.contains("events.*"))
    val input = spark.sql("SELECT 1 AS id, 3L AS seq")
    input.createTempView("raw_batch")
    try {
      spark.sql(sql.dedupe)
      assertEquals(spark.table("deduped_batch").collect().toList, List(Row(1, 6L, 1L, "*")))
    } finally {
      spark.catalog.dropTempView("raw_batch")
      spark.catalog.dropTempView("deduped_batch")
    }
  }

  test("reject non-MERGE statements and misdirected MERGEs before creating a sink or checkpoint") {
    val target = "lake.raw.unsafe_sql"
    val progress = dir.resolve("unsafe_sql")
    val statements = Seq(
      "SELECT id FROM {{batch}} UNION ALL SELECT id FROM {{sink}}",
      "MERGE INTO other t USING {{batch}} s ON t.id = s.id WHEN MATCHED THEN UPDATE SET seq = s.seq -- {{sink}}",
      "MERGE INTO {{sink}} t USING other s ON t.id = s.id WHEN MATCHED THEN UPDATE SET seq = s.seq -- {{batch}}",
      "WITH x AS (SELECT id, seq FROM {{batch}}) MERGE INTO {{sink}} t USING other s ON t.id = s.id WHEN MATCHED THEN UPDATE SET seq = s.seq"
    )
    statements.foreach { sql =>
      val job = config.copy(stream = Stream(progress.toString, "availableNow"), sink = Sink(Some(target)),
        dedupe = Dedupe(sql = Some("SELECT DISTINCT id, seq FROM {{batch}}")), merge = Merge(sql = Some(sql)))
      val error = intercept[IllegalArgumentException](SparkUpsert.start(spark, job))
      assert(error.getMessage.contains("merge.sql"))
    }
    assert(!spark.catalog.tableExists(target))
    assert(!Files.exists(progress))
    val valid = "WITH x AS (SELECT id, seq FROM {{batch}}) MERGE INTO {{sink}} t USING x s ON t.id = s.id WHEN MATCHED THEN UPDATE SET seq = s.seq"
    SqlValidation.validate(spark, config.copy(merge = Merge(sql = Some(valid))))
  }

  test("only one Iceberg CREATE targeting the sink can supply its definition") {
    val target = "lake.raw.invalid_create"
    val progress = dir.resolve("invalid_create")
    Seq(
      "DROP TABLE IF EXISTS {{sink}}",
      "CREATE TABLE lake.raw.wrong_table (id INT) USING iceberg -- {{sink}}",
      "CREATE TABLE {{sink}} (id INT) USING parquet",
      "CREATE TABLE {{sink}} USING iceberg AS SELECT id FROM {{source}}",
      "CREATE TABLE {{sink}} (id INT) USING iceberg; SELECT 1"
    ).foreach { statement =>
      val job = config.copy(stream = Stream(progress.toString, "availableNow"),
        sink = Sink(Some(target), Some(statement)))
      val error = intercept[IllegalArgumentException](SparkUpsert.start(spark, job))
      assert(error.getMessage.contains("sink.createSql"), error.getMessage)
    }
    assert(!spark.catalog.tableExists(target))
    assert(!spark.catalog.tableExists("lake.raw.wrong_table"))
    assert(!Files.exists(progress))
  }

  test("verify the full dedupe and MERGE against a proposed sink before creating it or resetting progress") {
    val target = "lake.raw.invalid_contract"
    val progress = Files.createDirectory(dir.resolve("invalid_contract"))
    val binding = Files.writeString(progress.resolve("_open_lake_upsert_sink"), "keep")
    def ddl(columns: String) = Sink(Some(target), Some(s"CREATE TABLE {{sink}} ($columns) USING iceberg"))
    val job = config.copy(stream = Stream(progress.toString, "availableNow", dropCheckpointWhenSinkRecreated = true),
      sink = ddl("id INT, latest BIGINT"),
      dedupe = Dedupe(sql = Some("SELECT id, max(seq) AS latest FROM {{batch}} GROUP BY id")),
      merge = Merge(primaryKeys = Seq("id"), sql = Some(
        """MERGE INTO {{sink}} t USING {{batch}} s ON t.id = s.id
          |WHEN MATCHED AND s.latest > t.latest THEN UPDATE SET latest = s.latest
          |WHEN NOT MATCHED THEN INSERT (id, latest) VALUES (s.id, s.latest)""".stripMargin)))
    def invalid(bad: Config, message: String): Unit = {
      val error = intercept[IllegalArgumentException](SparkUpsert.start(spark, bad))
      assert(error.getMessage.contains(message), error.getMessage)
      assert(!spark.catalog.tableExists(target))
      assertEquals(Files.readString(binding), "keep")
      assert(spark.sql("SHOW VIEWS LIKE 'raw_batch_*|deduped_batch_*'").isEmpty)
    }
    invalid(job.copy(sink = ddl("latest BIGINT")), "Missing primary key")
    invalid(job.copy(sink = ddl("id STRING, latest BIGINT")), "Incompatible column")
    invalid(job.copy(sink = ddl("id INT, other BIGINT")), "latest")
    invalid(job.copy(dedupe = Dedupe(sql = Some("SELECT id, missing FROM {{batch}}"))), "missing")
    invalid(job.copy(dedupe = Dedupe(sql = Some("SELECT id, seq FROM {{batch}}"))), "latest")
    invalid(job.copy(dedupe = Dedupe(sql = Some("SELECT id, name AS latest FROM {{batch}}"))), "latest")
    invalid(job.copy(merge = config.merge, dedupe = Dedupe()), "tenant")
    invalid(job.copy(merge = config.merge, sink = ddl("tenant INT, id INT").copy(evolveSchema = true),
      dedupe = Dedupe(sql = Some("SELECT tenant, id, name, seq, is_deleted FROM {{batch}}"))), "event_time")
    invalid(job.copy(sink = job.sink.copy(sortOrder = Seq("no_such_column DESC"))), "sink.sortOrder")
    invalid(job.copy(sink = Sink(Some(target), partitionBy = Seq("days(missing)"))), "sink.partitionBy")
    invalid(job.copy(sink = Sink(Some(target)), dedupe = Dedupe(sql = Some("SELECT id, seq FROM {{batch}}"))), "latest")
  }

  test("a rejected MERGE leaves pending additions and an existing sink untouched") {
    val target = "lake.raw.pending_additions"
    val progress = dir.resolve("pending_additions")
    spark.sql(s"CREATE TABLE $target (id INT, tenant INT) USING iceberg")
    val job = config.copy(stream = Stream(progress.toString, "availableNow"),
      sink = Sink(Some(target), evolveSchema = true),
      dedupe = Dedupe(sql = Some("SELECT tenant, id, name, seq, is_deleted FROM {{batch}}")))
    val error = intercept[IllegalArgumentException](SparkUpsert.start(spark, job))
    assert(error.getMessage.contains("event_time"), error.getMessage)
    spark.catalog.refreshTable(target)
    assertEquals(spark.table(target).columns.toList, List("id", "tenant"))
    assert(!Files.exists(progress))
  }

  test("Spark creates an empty sink from the source schema before any batches, even with no sink block") {
    val events = "lake.raw.new_events"
    val target = events + "_streaming_upsert"
    spark.sql(s"""CREATE TABLE $events (
                 |  `customer id` BIGINT NOT NULL, seq BIGINT,
                 |  payload STRUCT<name: STRING, balance: DECIMAL(12,2)> COMMENT 'profile {{source}}'
                 |) USING iceberg PARTITIONED BY (bucket(4, `customer id`))""".stripMargin)
    val job = config.copy(source = Source(events), stream = Stream(dir.resolve("new_events").toString, "availableNow"),
      merge = Merge(Seq("customer id"), Seq("seq")))
    assertSparkCreate("new_events_streaming_upsert")(drain(job))
    val table = Spark3Util.loadIcebergTable(spark, target)
    // Spark can run an empty first micro-batch and commit a zero-row MERGE snapshot.
    assert(spark.table(target).isEmpty)
    assert(spark.table(s"$target.files").isEmpty)
    assert(table.spec().isUnpartitioned && table.sortOrder().isUnsorted)
    assert(table.schema().findField("customer id").isRequired)
    assertEquals(table.schema().findField("payload").doc(), "profile {{source}}")
    assertEquals(spark.table(target).schema, spark.table(events).schema)
    spark.sql(s"INSERT INTO $events VALUES (7, 1, named_struct('name', 'Alice', 'balance', 12.50))")
    drain(job)
    assertEquals(spark.table(target).selectExpr("payload.name").collect().toList, List(Row("Alice")))
  }

  test("reject timestamp reinterpretation before CREATE, ADD COLUMNS or advancing the checkpoint") {
    val events = "lake.raw.timestamp_events"
    val target = events + "_streaming_upsert"
    val progress = dir.resolve("timestamps")
    val job = config.copy(source = Source(events), stream = Stream(progress.toString, "availableNow"),
      merge = Merge(Seq("id"), Seq("seq")), sink = Sink(evolveSchema = true))
    spark.sql(s"CREATE TABLE $events (id INT, seq BIGINT) USING iceberg")
    spark.sql(s"INSERT INTO $events VALUES (1, 1)")
    drain(job)
    val binding = progress.resolve("_open_lake_upsert_source.json")
    val original = Files.readString(binding)
    val setting = "spark.sql.timestampType"
    val default = spark.conf.get(setting)
    def reject(c: Config, session: SparkSession = spark): Unit = {
      val error = intercept[IllegalArgumentException](SparkUpsert.start(session, c))
      Seq("event_time", "TIMESTAMP_LTZ", "TIMESTAMP_NTZ").foreach { part =>
        assert(error.getMessage.contains(part), error.getMessage)
      }
    }
    try {
      spark.conf.set(setting, "TIMESTAMP_LTZ")
      spark.sql(s"ALTER TABLE $events ADD COLUMN event_time TIMESTAMP_LTZ")
      spark.sql(s"INSERT INTO $events VALUES (1, 2, CAST('2026-05-05T14:00:00Z' AS TIMESTAMP_LTZ))")
      val other = spark.newSession()
      other.conf.set(setting, "TIMESTAMP_NTZ")
      val active = SparkSession.getActiveSession
      reject(job, other)
      assertEquals(SparkSession.getActiveSession, active)
      spark.conf.set(setting, "TIMESTAMP_NTZ")
      reject(job)
      spark.catalog.refreshTable(target)
      assertEquals(spark.table(target).columns.toList, List("id", "seq"))
      assertEquals(Files.readString(binding), original)
      val fresh = "lake.raw.timestamp_fresh"
      val freshProgress = dir.resolve("timestamps_fresh")
      val create = job.copy(sink = Sink(Some(fresh)), stream = Stream(freshProgress.toString, "availableNow"))
      reject(create)
      reject(create.copy(sink = Sink(Some(fresh),
        Some("CREATE TABLE {{sink}} (id INT, seq BIGINT) USING iceberg"), evolveSchema = true)))
      assert(!spark.catalog.tableExists(fresh) && !Files.exists(freshProgress))
      drain(create.copy(sink = Sink(Some(fresh),
        Some("CREATE TABLE {{sink}} (id INT, seq BIGINT, event_time TIMESTAMP_LTZ) USING iceberg"))))
      spark.conf.set(setting, "TIMESTAMP_LTZ")
      drain(job)
      Seq(fresh, target).foreach { table =>
        assertEquals(spark.table(table).select("event_time").head().getTimestamp(0).toInstant,
          java.time.Instant.parse("2026-05-05T14:00:00Z"))
      }
    } finally spark.conf.set(setting, default)
  }

  test("reject Iceberg type changes before CREATE or ADD COLUMNS and resume with an explicit INT") {
    val events = "lake.raw.narrow_events"
    val target = events + "_streaming_upsert"
    val progress = dir.resolve("narrow")
    val job = config.copy(source = Source(events), stream = Stream(progress.toString, "availableNow"),
      merge = Merge(Seq("id"), Seq("seq")), sink = Sink(evolveSchema = true))
    spark.sql(s"CREATE TABLE $events (id INT, seq BIGINT) USING iceberg")
    spark.sql(s"INSERT INTO $events VALUES (1, 1)")
    def project(t: String): Config = job.copy(dedupe = Dedupe(sql = Some(
      s"SELECT id, seq, CAST(42 AS $t) AS status_code FROM {{batch}}")))
    def reject(c: Config, t: String): Unit = {
      val error = intercept[IllegalArgumentException](drain(c))
      Seq("status_code", t, "Iceberg returns INT").foreach { part =>
        assert(error.getMessage.contains(part), error.getMessage)
      }
    }
    val narrow = Seq("TINYINT", "SMALLINT")
    narrow.foreach { t =>
      reject(project(t), t)
      val ddl = s"CREATE TABLE {{sink}} (id INT, seq BIGINT, status_code $t) USING iceberg"
      reject(project(t).copy(sink = Sink(createSql = Some(ddl))), t)
      assert(!spark.catalog.tableExists(target) && !Files.exists(progress))
    }
    val nested = "SELECT id, seq, array(named_struct('status_code', CAST(42 AS SMALLINT))) AS history FROM {{batch}}"
    reject(job.copy(dedupe = Dedupe(sql = Some(nested))), "SMALLINT")
    assert(!spark.catalog.tableExists(target) && !Files.exists(progress))

    drain(job)
    val saved = Files.readString(progress.resolve("_open_lake_upsert_source.json"))
    spark.sql(s"INSERT INTO $events VALUES (1, 2)")
    narrow.foreach(t => reject(project(t), t))
    spark.catalog.refreshTable(target)
    assertEquals(spark.table(target).columns.toList, List("id", "seq"))
    assertEquals(Files.readString(progress.resolve("_open_lake_upsert_source.json")), saved)
    assert(!Files.exists(progress.resolve("commits").resolve("1")))
    drain(project("INT"))
    drain(project("INT"))
    assertEquals(spark.table(target).collect().toList, List(Row(1, 2L, 42)))
  }

  test("automatic creation and evolution warn only for lossy Iceberg fields being written") {
    val events = "lake.raw.native_types"
    val job = config.copy(source = Source(events), stream = Stream(dir.resolve("native_types").toString, "availableNow"),
      merge = Merge(Seq("id"), Seq("seq")), sink = Sink(evolveSchema = true))
    spark.sql(s"CREATE TABLE $events (id INT, seq BIGINT) USING iceberg")
    spark.sql(s"INSERT INTO $events VALUES (1, 1)")
    val sourceTable = Spark3Util.loadIcebergTable(spark, events)
    sourceTable.updateSchema()
      .addColumn("external_id", Types.UUIDType.get())
      .addColumn("codes", Types.ListType.ofRequired(10, Types.StringType.get()))
      .commit()
    captureLogs(SinkSchema.getClass.getName, Level.WARN) { messages =>
      drain(job)
      assert(messages.toString.contains("external_id changes from uuid to string"), messages.toString)
      assert(messages.toString.contains("codes.element changes from required to optional"), messages.toString)
      messages.clear()
      sourceTable.updateSchema()
        .addColumn("tag", Types.FixedType.ofLength(8))
        .addColumn("labels", Types.MapType.ofRequired(11, 12, Types.StringType.get(), Types.StringType.get()))
        .commit()
      drain(job)
      assert(messages.toString.contains("tag changes from fixed[8] to binary"), messages.toString)
      assert(messages.toString.contains("labels.value changes from required to optional"), messages.toString)
      assert(!messages.toString.contains("external_id"))
      messages.clear()
      drain(job)
      assert(messages.isEmpty, messages.toString)
    }
  }

  test("schema-copy layout is creation-only and independent of source partitioning") {
    val events = "lake.raw.layout_events"
    val target = events + "_streaming_upsert"
    spark.sql(s"CREATE TABLE $events (id INT, seq BIGINT) USING iceberg PARTITIONED BY (id)")
    spark.sql(s"INSERT INTO $events VALUES (1, 1)")
    val job = config.copy(source = Source(events), stream = Stream(dir.resolve("layout").toString, "availableNow"),
      merge = Merge(Seq("id"), Seq("seq")), sink = Sink(partitionBy = Seq("bucket(8, id)"),
        sortOrder = Seq("id ASC", "seq DESC NULLS LAST"), evolveSchema = true))
    def checkLayout(): Unit = {
      val table = Spark3Util.loadIcebergTable(spark, target)
      assertEquals(table.spec().fields().get(0).transform().toString, "bucket[8]")
      val order = table.sortOrder().fields()
      assertEquals(order.size(), 2)
      assertEquals(order.get(0).sourceId(), table.schema().findField("id").fieldId())
      assertEquals(order.get(1).sourceId(), table.schema().findField("seq").fieldId())
      assertEquals(order.get(1).direction(), org.apache.iceberg.SortDirection.DESC)
      assertEquals(order.get(1).nullOrder(), org.apache.iceberg.NullOrder.NULLS_LAST)
    }
    drain(job)
    checkLayout()
    spark.sql(s"ALTER TABLE $events ADD COLUMN label STRING")
    spark.sql(s"INSERT INTO $events VALUES (1, 2, 'Alicia')")
    drain(job.copy(sink = job.sink.copy(partitionBy = Seq("id"), sortOrder = Seq("seq ASC"))))
    checkLayout()
    assertEquals(spark.table(target).collect().toList, List(Row(1, 2L, "Alicia")))
  }

  test("auto-created sinks keep their format and merge mode on restart with schema evolution") {
    for ((name, mode, version) <- Seq(
      ("cow", Some("copy-on-write"), None),
      ("mor", Some("merge-on-read"), Some("2")),
      ("v3_mor", Some("merge-on-read"), Some("3")),
      ("v3_only", None, Some("3")),
      ("defaults", None, None)
    )) {
      val events = s"lake.raw.events_$name"
      val target = events + "_streaming_upsert"
      val expectedVersion = version.getOrElse("2").toInt
      val job = config.copy(source = Source(events), stream = Stream(dir.resolve(name).toString, "availableNow"),
        sink = Sink(mergeMode = mode, formatVersion = version, evolveSchema = true),
        merge = Merge(Seq("id"), Seq("seq")))
      def checkProperties(): Unit = {
        val table = Spark3Util.loadIcebergTable(spark, target)
        assertEquals(TableUtil.formatVersion(table), expectedVersion)
        val properties = table.properties()
        assertEquals(Option(properties.get("write.merge.mode")), mode)
        assert(!properties.containsKey("write.update.mode"))
        assert(!properties.containsKey("write.delete.mode"))
      }
      spark.sql(s"CREATE TABLE $events (id INT, seq BIGINT) USING iceberg")
      spark.sql(s"INSERT INTO $events VALUES (1, 1), (2, 1)")
      drain(job)
      checkProperties()

      spark.sql(s"ALTER TABLE $events ADD COLUMN region STRING")
      spark.sql(s"INSERT INTO $events VALUES (1, 2, 'east')")
      val opposite = job.sink.copy(
        mergeMode = Some(if (mode.contains("merge-on-read")) "copy-on-write" else "merge-on-read"),
        formatVersion = Some(if (expectedVersion == 2) "3" else "2"))
      drain(job.copy(sink = opposite))
      checkProperties()
      assertEquals(spark.table(target).orderBy("id").collect().toList,
        List(Row(1, 2L, "east"), Row(2, 1L, null)))
      val deletes = spark.sql(s"SELECT content, file_format FROM $target.files WHERE content <> 0").collect()
      if (mode.contains("merge-on-read")) {
        val format = if (expectedVersion == 3) "PUFFIN" else "PARQUET"
        assert(deletes.nonEmpty && deletes.forall(row => row.getInt(0) == 1 && row.getString(1) == format))
      } else assert(deletes.isEmpty)
    }
  }

  test("a competing CREATE wins without receiving our WRITE ORDERED BY") {
    val target = "lake.raw.race_winner"
    val job = config.copy(stream = Stream(dir.resolve("race").toString, "availableNow"),
      sink = Sink(Some(target), Some("CREATE TABLE IF NOT EXISTS {{sink}} (id INT, seq BIGINT) USING iceberg"),
        sortOrder = Seq("seq DESC")), merge = Merge(Seq("id"), sql = Some(
        "MERGE INTO {{sink}} t USING {{batch}} s ON t.id = s.id WHEN MATCHED THEN UPDATE SET seq = s.seq")),
      dedupe = Dedupe(orderBy = Seq("seq")))
    val initial = IcebergTables.refresh(spark, IcebergTables.resolve(spark, source))
    var checks = 0
    IcebergTables.prepare(spark, job, IcebergTables.resolve(spark, source), initial,
      IcebergTables.resolve(spark, target), initial.schema, SqlValidation.validate(spark, job), _ => {
        checks += 1
        if (checks == 1) {
          spark.sql(s"CREATE TABLE $target (id INT, seq BIGINT) USING iceberg")
          spark.sql(s"ALTER TABLE $target WRITE ORDERED BY id ASC")
        }
      })
    assertEquals(checks, 2)
    val table = Spark3Util.loadIcebergTable(spark, target)
    assertEquals(table.sortOrder().fields().get(0).sourceId(), table.schema().findField("id").fieldId())
  }

  test("Spark executes the custom CREATE and applies the requested sort order once") {
    val events = "lake.raw.events_v3"
    val target = "lake.raw.custom_v3"
    val ddl = """CREATE TABLE IF NOT EXISTS {{sink}} (id INT, seq BIGINT) USING iceberg
                |PARTITIONED BY (bucket(4, id))
                |COMMENT 'customer state'
                |TBLPROPERTIES ('format-version'='3', 'write.merge.mode'='merge-on-read', 'purpose'='curated')""".stripMargin
    val job = config.copy(source = Source(events), stream = Stream(dir.resolve("v3").toString, "availableNow"),
      sink = Sink(Some(target), Some(ddl), mergeMode = Some("CoW"), formatVersion = Some("2"),
        partitionBy = Seq("id"), sortOrder = Seq("seq DESC")),
      merge = Merge(Seq("id"), Seq("seq")))
    spark.sql(s"CREATE TABLE $events (id INT, seq BIGINT) USING iceberg")
    spark.sql(s"INSERT INTO $events VALUES (1, 1), (2, 1)")
    assertSparkCreate("custom_v3")(drain(job))
    spark.sql(s"INSERT INTO $events VALUES (1, 2)")
    drain(job.copy(sink = job.sink.copy(createSql = Some("unused {{sink}}"), sortOrder = Seq("id ASC"))))
    val table = Spark3Util.loadIcebergTable(spark, target)
    assertEquals(TableUtil.formatVersion(table), 3)
    assertEquals(table.properties().get("purpose"), "curated")
    assertEquals(table.properties().get("comment"), "customer state")
    assertEquals(table.spec().fields().get(0).transform().toString, "bucket[4]")
    assertEquals(table.sortOrder().fields().get(0).direction(), org.apache.iceberg.SortDirection.DESC)
    val deletes = spark.sql(s"SELECT content, file_format FROM $target.files WHERE content <> 0").collect()
    assert(deletes.nonEmpty && deletes.forall(row => row.getInt(0) == 1 && row.getString(1) == "PUFFIN"))
    assertEquals(spark.table(target).orderBy("id").collect().toList, List(Row(1, 2L), Row(2, 1L)))
  }

  test("custom MERGE can accept older events after built-in window deduplication") {
    val events = "lake.raw.late_events"
    val target = events + "_streaming_upsert"
    val job = config.copy(
      source = Source(events),
      stream = Stream(dir.resolve("late_events").toString, "availableNow"),
      dedupe = Dedupe(orderBy = Seq("seq")),
      merge = Merge(primaryKeys = Seq("id"), sql = Some(
        """MERGE INTO {{sink}} t USING {{batch}} s ON t.id = s.id
          |WHEN MATCHED AND s.seq < t.seq THEN UPDATE SET seq = s.seq
          |WHEN NOT MATCHED THEN INSERT (id, seq) VALUES (s.id, s.seq)""".stripMargin))
    )
    spark.sql(s"CREATE TABLE $events (id INT, seq BIGINT) USING iceberg")
    spark.sql(s"INSERT INTO $events VALUES (1, 3)")
    drain(job)
    spark.sql(s"INSERT INTO $events VALUES (1, 1), (1, 2)")
    drain(job)
    assertEquals(spark.table(target).collect().toList, List(Row(1, 2L)))
  }

  test("a generated MERGE with custom dedupe compares the full ordering across batches") {
    val target = "lake.raw.ordered_custom"
    val job = config.copy(merge = Merge(Seq("id"), Seq("event_time", "seq")),
      dedupe = Dedupe(sql = Some("SELECT DISTINCT id, name, event_time, seq FROM {{batch}}")))
    spark.sql(s"CREATE TABLE $target (id INT, name STRING, event_time TIMESTAMP, seq INT) USING iceberg")
    val writer = new SparkUpsert.BatchWriter(job, spark.table(target).schema, target)
    def write(batchId: Long, values: String): Unit = {
      val batch = spark.sql(s"SELECT id, name, event_time, seq FROM VALUES $values AS events(id, name, event_time, seq)")
      writer.upsert(batch, batchId)(currentSink(target))
    }
    val initial = "(1, 'Alice', TIMESTAMP '2026-01-02', 2)"
    write(0L, s"$initial, $initial")
    write(1L, "(1, 'older', TIMESTAMP '2026-01-01', 99)")
    write(2L, "(1, 'equal', TIMESTAMP '2026-01-02', 2)")
    assertEquals(spark.table(target).select("name").collect().toList, List(Row("Alice")))
    write(3L, "(1, 'Alicia', TIMESTAMP '2026-01-02', 3)")
    assertEquals(spark.table(target).select("name").collect().toList, List(Row("Alicia")))
  }

  test("a reused checkpoint rejects another source or key set before DDL or recovery") {
    val events = "lake.raw.bound_events"
    val other = "lake.raw.other_events"
    val target = "lake.raw.bound_state"
    val progress = dir.resolve("bound")
    spark.sql(s"CREATE TABLE $events (tenant INT, id INT, seq BIGINT) USING iceberg")
    spark.sql(s"CREATE TABLE $other (tenant INT, id INT, seq BIGINT, wrong_column STRING) USING iceberg")
    spark.sql(s"INSERT INTO $events VALUES (1, 7, 1)")
    val job = config.copy(source = Source(events), sink = Sink(Some(target), evolveSchema = true),
      stream = Stream(progress.toString, "availableNow", dropCheckpointWhenSinkRecreated = true),
      merge = Merge(Seq("tenant", "id"), Seq("seq")))
    drain(job)
    val metadata = Files.readString(progress.resolve("metadata"))
    val binding = Files.readString(progress.resolve("_open_lake_upsert_source.json"))
    def refused(bad: Config, reason: String): Unit = {
      val error = intercept[IllegalArgumentException](SparkUpsert.start(spark, bad))
      assert(error.getMessage.contains(reason), error.getMessage)
      assertEquals(Files.readString(progress.resolve("metadata")), metadata)
      assertEquals(Files.readString(progress.resolve("_open_lake_upsert_source.json")), binding)
    }
    val switched = job.copy(source = Source(other))
    refused(switched, "Source UUID")
    spark.sql(s"ALTER TABLE $events ADD COLUMN pending STRING")
    refused(job.copy(merge = job.merge.copy(primaryKeys = Seq("id"))), "Primary keys")
    spark.catalog.refreshTable(target)
    assertEquals(spark.table(target).columns.toList, List("tenant", "id", "seq"))
    assertEquals(spark.table(target).collect().toList, List(Row(1, 7, 1L)))
    spark.sql(s"DROP TABLE $target")
    refused(switched, "Source UUID")
    assert(!spark.catalog.tableExists(target))
  }

  test("an interrupted sink UUID write leaves no binding and can be retried in the original format") {
    val progress = dir.resolve("interrupted-binding")
    val binding = progress.resolve("_open_lake_upsert_sink")
    val hadoop = new Configuration(spark.sparkContext.hadoopConfiguration)
    val initial = IcebergTables.refresh(spark, IcebergTables.resolve(spark, source))
    def checkpoint = new Checkpoint(Stream(progress.toString), hadoop, initial, config.merge.primaryKeys)
    val uuid = UUID.randomUUID()
    val setting = "spark.sql.streaming.checkpointFileManagerClass"
    hadoop.set(setting, classOf[InterruptedCheckpointManager].getName)
    val failure = intercept[IOException](checkpoint.bind(sink, uuid))
    assert(failure.getMessage.contains("Interrupted before publishing"), failure.getMessage)
    assert(!Files.exists(binding))

    hadoop.unset(setting)
    checkpoint.bind(sink, uuid)
    val saved = Using.resource(new DataInputStream(Files.newInputStream(binding)))(_.readUTF())
    assertEquals(saved, uuid.toString)
    checkpoint.bind(sink, uuid)
  }

  test("corrupt checkpoint files stop startup before automatic recovery or sink creation") {
    val progress = Files.createDirectory(dir.resolve("damaged-binding"))
    val binding = progress.resolve("_open_lake_upsert_sink")
    val target = "lake.raw.damaged_binding_state"
    val job = config.copy(sink = Sink(Some(target)), stream = Stream(progress.toString, "availableNow",
      dropCheckpointWhenSinkRecreated = true))
    def refused(file: java.nio.file.Path): Throwable = {
      val failure = intercept[IllegalStateException](SparkUpsert.start(spark, job))
      assert(failure.getMessage.contains(file.getFileName.toString), failure.getMessage)
      assert(failure.getMessage.contains("fresh checkpoint"), failure.getMessage)
      assert(Files.exists(file))
      assert(!spark.catalog.tableExists(target))
      failure.getCause
    }
    Files.createFile(binding)
    assert(refused(binding).isInstanceOf[EOFException])
    Using.resource(new DataOutputStream(Files.newOutputStream(binding)))(_.writeUTF("invalid"))
    assert(refused(binding).isInstanceOf[IllegalArgumentException])
    val sourceFile = Files.writeString(progress.resolve("_open_lake_upsert_source.json"), "{")
    assert(refused(sourceFile) != null)
  }

  test("a legacy checkpoint adopts the source and detects offline renames on subsequent starts") {
    val events = "lake.raw.legacy_events"
    val target = events + "_streaming_upsert"
    val progress = dir.resolve("legacy")
    val job = config.copy(source = Source(events), stream = Stream(progress.toString, "availableNow"),
      merge = Merge(Seq("tenant", "id"), Seq("seq")), sink = Sink(evolveSchema = true))
    spark.sql(s"CREATE TABLE $events (tenant INT, id INT, seq BIGINT, name STRING) USING iceberg")
    spark.sql(s"INSERT INTO $events VALUES (1, 7, 1, 'Alice')")
    drain(job)
    val metadata = Files.readString(progress.resolve("metadata"))
    val binding = progress.resolve("_open_lake_upsert_source.json")
    val file = new org.apache.hadoop.fs.Path(binding.toUri)
    assert(file.getFileSystem(spark.sparkContext.hadoopConfiguration).delete(file, false))
    spark.sql(s"INSERT INTO $events VALUES (1, 7, 2, 'Alicia')")
    drain(job)
    assert(Files.exists(binding))
    assertEquals(Files.readString(progress.resolve("metadata")), metadata)
    drain(job.copy(merge = job.merge.copy(primaryKeys = Seq("id", "tenant"))))
    val saved = Files.readString(binding)
    spark.sql(s"ALTER TABLE $events RENAME COLUMN name TO full_name")
    val error = intercept[IllegalArgumentException](SparkUpsert.start(spark, job))
    assert(error.getMessage.contains("name"), error.getMessage)
    assertEquals(Files.readString(binding), saved)
    spark.catalog.refreshTable(target)
    assertEquals(spark.table(target).columns.toList, List("tenant", "id", "seq", "name"))
    assertEquals(spark.table(target).collect().toList, List(Row(1, 7, 2L, "Alicia")))
  }

  test("a live replacement stops before the next MERGE or checkpoint commit by default") {
    val events = "lake.raw.replaced_while_running"
    val target = events + "_streaming_upsert"
    val checkpoint = dir.resolve("live_replacement")
    spark.sql(s"CREATE TABLE $events (id INT, seq BIGINT) USING iceberg")
    spark.sql(s"INSERT INTO $events VALUES (1, 1)")
    val job = config.copy(source = Source(events), stream = Stream(checkpoint.toString, "500 milliseconds"),
      merge = Merge(Seq("id"), Seq("seq")))
    val query = SparkUpsert.start(spark, job)
    try {
      query.processAllAvailable()
      val next = query.lastProgress.batchId + 1
      spark.sql(s"DROP TABLE $target")
      spark.sql(s"CREATE TABLE $target (id INT, seq BIGINT) USING iceberg")
      spark.sql(s"INSERT INTO $events VALUES (2, 1)")
      val error = intercept[org.apache.spark.sql.streaming.StreamingQueryException](query.awaitTermination(45000L))
      assert(error.getMessage.contains("dropCheckpointWhenSinkRecreated"), error.getMessage)
      assert(!Files.exists(checkpoint.resolve("commits").resolve(next.toString)))
      spark.catalog.refreshTable(target)
      assert(spark.table(target).isEmpty)
    } finally if (query.isActive) query.stop()
  }

  test("opt-in live recovery replays all rows for a missing and a replaced sink") {
    val events = "lake.raw.live_replay"
    val target = events + "_streaming_upsert"
    val checkpoint = dir.resolve("live_replay")
    spark.sql(s"CREATE TABLE $events (id INT, seq BIGINT) USING iceberg")
    spark.sql(s"INSERT INTO $events VALUES (1, 1)")
    val job = config.copy(source = Source(events), merge = Merge(Seq("id"), Seq("seq")),
      stream = Stream(checkpoint.toString, "500 milliseconds", dropCheckpointWhenSinkRecreated = true, maxRestarts = 1))
    val worker = new FutureTask[Unit](() => SparkUpsert.run(spark, job))
    val thread = new Thread(worker, "replay-test")
    thread.setDaemon(true)
    thread.start()
    def awaitRows(count: Int): String = {
      val deadline = 30.seconds.fromNow
      while (deadline.hasTimeLeft()) {
        if (worker.isDone) worker.get()
        if (spark.catalog.tableExists(target)) {
          spark.catalog.refreshTable(target)
          val rows = spark.table(target).orderBy("id").collect().toList
          if (rows == (1 to count).map(n => Row(n, 1L)).toList)
            return Files.readString(checkpoint.resolve("metadata"))
        }
        Thread.sleep(250)
      }
      fail(s"Expected $count rows after replay")
    }
    try {
      val original = awaitRows(1)
      spark.sql(s"DROP TABLE $target")
      spark.sql(s"INSERT INTO $events VALUES (2, 1)")
      val replay = awaitRows(2)
      assertNotEquals(replay, original)
      spark.sql(s"DROP TABLE $target")
      spark.sql(s"CREATE TABLE $target (id INT, seq BIGINT) USING iceberg")
      spark.sql(s"INSERT INTO $events VALUES (3, 1)")
      assertNotEquals(awaitRows(3), replay)
    } finally {
      spark.streams.active.foreach(_.stop())
      worker.get(15, TimeUnit.SECONDS)
    }
  }

  test("a missing or replaced sink needs explicit checkpoint recovery, then resumes normally") {
    val events = "lake.raw.recovery"
    val target = events + "_streaming_upsert"
    val progress = dir.resolve("recovery")
    val job = config.copy(source = Source(events), stream = Stream(progress.toString, "availableNow"),
      merge = Merge(Seq("id")), dedupe = Dedupe(orderBy = Seq("seq")))
    val replay = job.copy(stream = job.stream.copy(dropCheckpointWhenSinkRecreated = true))
    spark.sql(s"CREATE TABLE $events (id INT, seq BIGINT) USING iceberg")
    spark.sql(s"INSERT INTO $events VALUES (1, 2), (1, 3)")
    drain(job)
    val metadata = Files.readString(progress.resolve("metadata"))
    spark.sql(s"DROP TABLE $target")
    spark.sql(s"INSERT INTO $events VALUES (2, 1)")
    val error = intercept[IllegalArgumentException](SparkUpsert.start(spark, job))
    assert(error.getMessage.contains("dropCheckpointWhenSinkRecreated"))
    assert(!spark.catalog.tableExists(target))
    assertEquals(Files.readString(progress.resolve("metadata")), metadata)
    drain(replay)
    val fresh = Files.readString(progress.resolve("metadata"))
    assert(fresh != metadata)
    assert(Files.exists(progress.resolve("_open_lake_upsert_source.json")))
    val archived = scala.util.Using.resource(Files.list(dir)) { paths =>
      paths.filter(_.getFileName.toString.startsWith("recovery.previous-")).findFirst().get()
    }
    assertEquals(Files.readString(archived.resolve("metadata")), metadata)
    spark.sql(s"INSERT INTO $events VALUES (1, 1)")
    drain(replay)
    assertEquals(Files.readString(progress.resolve("metadata")), fresh)
    assertEquals(spark.table(target).orderBy("id").collect().toList, List(Row(1, 3L), Row(2, 1L)))
    spark.sql(s"DROP TABLE $target")
    spark.sql(s"CREATE TABLE $target (id INT, seq BIGINT) USING iceberg")
    intercept[IllegalArgumentException](SparkUpsert.start(spark, job))
    drain(replay)
    assertEquals(spark.table(target).orderBy("id").collect().toList, List(Row(1, 3L), Row(2, 1L)))
  }

  test("custom.yaml keeps the latest eligible name when an update and delete arrive together") {
    val events = "lake.raw.example_events"
    val yaml = Files.readString(java.nio.file.Paths.get("examples/custom.yaml"))
    val job = Config.parse(yaml, Map("CHECKPOINT_LOCATION" -> dir.resolve("example").toString))
      .copy(source = Source(events))
    val target = job.sink.table.get
    spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.curated")
    spark.sql(s"CREATE TABLE $events (customer_id BIGINT, name STRING, event_seq BIGINT, is_deleted BOOLEAN) USING iceberg")
    spark.sql(s"INSERT INTO $events VALUES (1, 'Alice', 1, false), (2, 'Bob', 5, false), (3, 'Carol', 1, false)")
    drain(job)
    spark.sql(s"""INSERT INTO $events VALUES (1, 'Alicia', 2, false), (1, NULL, 3, true),
                 |(2, 'older', 4, false), (2, NULL, 6, true),
                 |(3, NULL, 2, false), (3, NULL, 3, true),
                 |(4, 'Dora', 1, false), (4, NULL, 2, true)""".stripMargin)
    drain(job)
    assertEquals(spark.table(target).orderBy("customer_id").collect().toList, List(
      Row(1L, "Alicia", 3L, true), Row(2L, "Bob", 6L, true),
      Row(3L, null, 3L, true), Row(4L, "Dora", 2L, true)))
  }

  test("unquoted YAML delete codes preserve the latest payload without matching true or 1") {
    val events = "lake.raw.literal_markers"
    val target = events + "_streaming_upsert"
    val job = Config.parse(
      s"""source: {table: $events}
         |stream: {checkpoint: '${dir.resolve("literal_markers")}', trigger: availableNow}
         |merge:
         |  primaryKeys: [id]
         |  orderBy: [seq]
         |  softDelete: {column: op, values: [YES, ON, 001]}
         |""".stripMargin, Map.empty)
    spark.sql(s"CREATE TABLE $events (id INT, seq BIGINT, name STRING, op STRING) USING iceberg")
    spark.sql(s"INSERT INTO $events VALUES (1, 1, 'Alice', 'UPDATE'), (2, 1, 'Bob', 'UPDATE')")
    drain(job)
    spark.sql(s"""INSERT INTO $events VALUES
                 |(1, 2, 'Alicia', 'UPDATE'), (1, 3, NULL, 'YES'), (2, 2, 'Robert', 'true'),
                 |(3, 1, 'Cam', 'UPDATE'), (3, 2, NULL, 'ON'),
                 |(4, 1, 'Dee', 'UPDATE'), (4, 2, NULL, '001'),
                 |(5, 1, 'Eve', 'UPDATE'), (5, 2, 'Eva', '1'), (6, 1, 'Finn', NULL)""".stripMargin)
    drain(job)
    assertEquals(spark.table(target).orderBy("id").collect().toList, List(
      Row(1, 3L, "Alicia", "YES"), Row(2, 2L, "Robert", "true"), Row(3, 2L, "Cam", "ON"),
      Row(4, 2L, "Dee", "001"), Row(5, 2L, "Eva", "1"), Row(6, 1L, "Finn", null)))
  }

  test("typed marker predicates handle boolean, numeric and temporal values in generated and custom de-dupe") {
    for ((name, dataType, values, active, deleted) <- Seq(
      ("bool", "BOOLEAN", "[TRUE]", "false", "true"),
      ("inverse", "BOOLEAN", "[false]", "true", "false"),
      ("number", "INT", "[001]", "0", "1"),
      ("decimal", "DECIMAL(6,2)", "[1]", "0.00", "1.00"),
      ("float", "FLOAT", "[1.25]", "0.0", "1.25"),
      ("date", "DATE", "[2026-01-01]", "DATE '2025-12-31'", "DATE '2026-01-01'"),
      ("timestamp", "TIMESTAMP", "['2026-01-01 12:00:00']", "NULL", "TIMESTAMP '2026-01-01 12:00:00'")
    )) {
      val events = "lake.raw.marker_" + name
      val target = events + "_streaming_upsert"
      val job = Config.parse(
        s"""source: {table: $events}
           |stream: {checkpoint: '${dir.resolve("marker_" + name)}', trigger: availableNow}
           |merge:
           |  primaryKeys: [id]
           |  orderBy: [seq]
           |  softDelete: {column: op, values: $values}
           |""".stripMargin, Map.empty)
      spark.sql(s"CREATE TABLE $events (id INT, seq BIGINT, name STRING, op $dataType) USING iceberg")
      val sql = BatchSql.generate(job, spark.table(events).schema, target)
      assert(sql.dedupe.contains("`op` IN (") && !sql.dedupe.contains("CAST(`op` AS STRING)"), sql.dedupe)
      spark.sql(s"INSERT INTO $events VALUES (1, 1, 'Alice', $active), (1, 2, NULL, $deleted)")
      drain(job)
      assertEquals(spark.table(target).select("seq", "name").head(), Row(2L, "Alice"))
      spark.sql(s"INSERT INTO $events VALUES (1, 3, NULL, $deleted)")
      drain(job.copy(dedupe = Dedupe(sql = Some("SELECT id, seq, name, op FROM {{batch}}"))))
      assertEquals(spark.table(target).select("seq", "name").head(), Row(3L, "Alice"))
    }
  }

  test("invalid markers fail on the reflected type before sink DDL or checkpoint creation") {
    val events = "lake.raw.invalid_markers"
    val target = events + "_streaming_upsert"
    val progress = dir.resolve("invalid_markers")
    spark.sql(s"""CREATE TABLE $events (id INT, seq BIGINT, flag BOOLEAN, code INT, amount DECIMAL(4,2),
                 |  ratio DOUBLE, day_code DATE, flags ARRAY<BOOLEAN>) USING iceberg""".stripMargin)
    def job(column: String, values: String*) = config.copy(source = Source(events),
      stream = Stream(progress.toString, "availableNow"),
      merge = Merge(Seq("id"), Seq("seq"), Some(SoftDelete(column, values.toList))))
    Seq(("flag", "BOOLEAN", "YES"), ("flag", "BOOLEAN", "1"), ("code", "INT", "2147483648"),
      ("code", "INT", "1.5"), ("amount", "DECIMAL(4,2)", "1.235"), ("amount", "DECIMAL(4,2)", "100"),
      ("ratio", "DOUBLE", "NaN"), ("ratio", "DOUBLE", "1e400"), ("ratio", "DOUBLE", "9007199254740993"),
      ("day_code", "DATE", "2026-02-30"), ("flags", "ARRAY", "true")
    ).foreach { case (column, dataType, bad) =>
      val error = intercept[IllegalArgumentException](drain(job(column, bad)))
      Seq("merge.softDelete.values", column, dataType, bad).foreach(part =>
        assert(error.getMessage.contains(part), error.getMessage))
      assert(!spark.catalog.tableExists(target) && !Files.exists(progress))
    }
    intercept[IllegalArgumentException](drain(job("flag", "true", "invalid")))
    val changed = job("flag", "true").copy(dedupe = Dedupe(sql = Some(
      "SELECT id, seq, CAST(flag AS STRING) AS flag FROM {{batch}}")))
    val error = intercept[IllegalArgumentException](drain(changed))
    assert(error.getMessage.contains("dedupe.sql") && error.getMessage.contains("flag"), error.getMessage)
    assert(!spark.catalog.tableExists(target) && !Files.exists(progress))
  }

  test("a soft delete retains the latest eligible payload across micro-batch boundaries") {
    val events = "lake.raw.soft_changes"
    val target = events + "_streaming_upsert"
    val job = config.copy(source = Source(events), stream = Stream(dir.resolve("payload").toString, "availableNow"),
      merge = Merge(Seq("id"), Seq("seq"), Some(SoftDelete("op", Seq("D", "DELETE")))))
    spark.sql(s"CREATE TABLE $events (id INT, name STRING, seq BIGINT, op STRING) USING iceberg")
    spark.sql(s"INSERT INTO $events VALUES (1, 'Alice', 1, 'I'), (2, 'Alicia', 2, 'U')")
    drain(job)
    spark.sql(s"""INSERT INTO $events VALUES (1, 'Alicia', 2, 'U'), (1, NULL, 3, 'D'),
                 |(2, 'old', 1, 'U'), (2, NULL, 3, 'D'), (3, 'Alicia', 2, 'I'), (3, NULL, 3, 'DELETE')""".stripMargin)
    drain(job)
    assertEquals(spark.table(target).orderBy("id").collect().toList,
      List(Row(1, "Alicia", 3L, "D"), Row(2, "Alicia", 3L, "D"), Row(3, "Alicia", 3L, "DELETE")))
  }

  test("bounded runs expose fresh rows in the calling session after initial load and restart") {
    val events = "lake.raw.caller_events"
    val target = "lake.raw.caller_state"
    val job = config.copy(source = Source(events), sink = Sink(Some(target)),
      stream = Stream(dir.resolve("caller").toString, "availableNow"), merge = Merge(Seq("id"), Seq("seq")))
    spark.sql(s"CREATE TABLE $events (id INT, seq BIGINT, name STRING) USING iceberg")
    spark.sql(s"INSERT INTO $events VALUES (1, 1, 'Bob')")
    SparkUpsert.run(spark, job)
    assertEquals(spark.table(target).collect().toList, List(Row(1, 1L, "Bob")))
    spark.sql(s"INSERT INTO $events VALUES (1, 2, 'Robert')")
    SparkUpsert.run(spark, job)
    assertEquals(spark.table(target).collect().toList, List(Row(1, 2L, "Robert")))
  }

  test("cache the de-duped view according to the live merge mode or an explicit override") {
    val events = "lake.raw.cache_events"
    spark.sql(s"CREATE TABLE $events (id INT, seq BIGINT) USING iceberg")
    spark.sql(s"INSERT INTO $events VALUES (1, 1), (1, 2), (2, 1), (2, 2)")
    def check(name: String, mode: String, cache: Option[Boolean], expected: Boolean): Unit = {
      val target = s"lake.raw.cache_$name"
      spark.sql(s"CREATE TABLE $target (id INT, seq BIGINT) USING iceberg TBLPROPERTIES ('write.merge.mode' = '$mode')")
      // Creation settings must have no effect on an existing sink.
      val opposite = if (mode == "copy-on-write") "MoR" else "CoW"
      val job = config.copy(source = Source(events), sink = Sink(Some(target), mergeMode = Some(opposite)),
        stream = Stream(dir.resolve(s"cache_$name").toString, "availableNow"),
        merge = Merge(Seq("id"), Seq("seq")), dedupe = Dedupe(cache = cache))
      captureLogs("openlakeupsert.sql", Level.INFO) { messages =>
        val query = SparkUpsert.start(spark, job)
        try {
          assert(query.awaitTermination(90000L))
          if (expected) assertEquals(query.recentProgress.map(_.numInputRows).sum, 4L)
        } finally if (query.isActive) query.stop()
        assertEquals(messages.toString.contains("CACHE LAZY TABLE `deduped_batch_"), expected)
        assertEquals(messages.toString.contains("UNCACHE TABLE IF EXISTS `deduped_batch_"), expected)
        assert(spark.sharedState.cacheManager.isEmpty)
      }
    }
    check("cow", "copy-on-write", None, expected = true)
    check("mor", "merge-on-read", None, expected = false)
    check("cow_off", "copy-on-write", Some(false), expected = false)
    check("mor_on", "merge-on-read", Some(true), expected = true)
  }

  test("one writer binds fresh rows on retry and on subsequent batches") {
    val target = "lake.raw.reused_sql"
    val job = config.copy(merge = Merge(Seq("id"), Seq("seq"), Some(SoftDelete("op", Seq("D")))))
    spark.sql(s"CREATE TABLE $target (id INT, name STRING, seq INT, op STRING) USING iceberg")
    val writer = new SparkUpsert.BatchWriter(job, spark.table(target).schema, target)

    def write(batchId: Long, values: String): Unit = {
      val batch = spark.sql(s"SELECT id, name, seq, op FROM VALUES $values AS events(id, name, seq, op)")
      writer.upsert(batch, batchId)(currentSink(target))
    }

    captureLogs("openlakeupsert.sql", Level.INFO) { messages =>
      intercept[Exception](write(0L, "(CAST(NULL AS INT), 'Alice', 1, 'I')"))
      assert(messages.toString.contains("CACHE LAZY TABLE"))
      assert(messages.toString.contains("UNCACHE TABLE IF EXISTS"))
      assert(spark.sharedState.cacheManager.isEmpty)
      assert(spark.sql("SHOW VIEWS LIKE 'raw_batch_*|deduped_batch_*'").isEmpty)
    }
    write(0L, "(1, 'Alice', 1, 'I')")
    assertEquals(spark.table(target).collect().toList, List(Row(1, "Alice", 1, "I")))
    write(1L, "(1, 'Alicia', 2, 'U'), (1, NULL, 3, 'D')")
    assertEquals(spark.table(target).collect().toList, List(Row(1, "Alicia", 3, "D")))
    assert(spark.sql("SHOW VIEWS LIKE 'raw_batch_*|deduped_batch_*'").isEmpty)
  }

  test("the built-in window keeps one row per key on exact ties including soft deletes") {
    val target = "lake.raw.tied_events"
    val job = config.copy(merge = Merge(Seq("id"), Seq("seq"), Some(SoftDelete("deleted"))))
    spark.sql(s"CREATE TABLE $target (id INT, seq INT, deleted BOOLEAN) USING iceberg")
    val rows = spark.sql("""SELECT id, seq, deleted FROM VALUES (1, 1, false), (1, 1, true),
                           | (2, 1, true), (2, 2, false), (2, 2, false) AS events(id, seq, deleted)""".stripMargin)
    val writer = new SparkUpsert.BatchWriter(job, rows.schema, target)
    writer.upsert(rows, batchId = 0L)(currentSink(target))
    assertEquals(spark.table(target).select("id", "seq").orderBy("id").collect().toList,
      List(Row(1, 1), Row(2, 2)))
  }

  test("reject null soft-delete versions and duplicate custom results before writing") {
    val target = "lake.raw.invalid_rows"
    spark.sql(s"CREATE TABLE $target (id INT, seq INT, deleted BOOLEAN) USING iceberg")
    val job = config.copy(merge = Merge(Seq("id"), Seq("seq"), Some(SoftDelete("deleted"))))
    def rejected(c: Config, values: String, reason: String): Unit = {
      val rows = spark.sql(s"SELECT id, seq, deleted FROM VALUES $values AS src(id, seq, deleted)")
      val writer = new SparkUpsert.BatchWriter(c, rows.schema, target)
      var cause: Throwable = intercept[Exception](writer.upsert(rows, batchId = 0L)(currentSink(target)))
      while (cause.getCause != null) cause = cause.getCause
      assert(cause.getMessage.contains(reason), cause.toString)
      spark.catalog.refreshTable(target)
      assertEquals(spark.table(target).count(), 0L)
      assert(spark.sql("SHOW VIEWS LIKE 'raw_batch_*|deduped_batch_*'").isEmpty)
    }
    rejected(job, "(1, CAST(NULL AS INT), true)", "Null soft-delete sequence")
    val custom = job.copy(dedupe = Dedupe(sql = Some("SELECT id, seq, deleted FROM {{batch}}")))
    rejected(custom, "(1, 1, false), (1, 2, true)", "multiple rows per key")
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

  test("source comments and top-level reordering keep the same query and checkpoint with evolution off") {
    val events = "lake.raw.documented_events"
    val target = events + "_streaming_upsert"
    val progress = dir.resolve("documented")
    val job = config.copy(source = Source(events), merge = Merge(Seq("id"), Seq("seq")),
      stream = Stream(progress.toString, "500 milliseconds", maxRestarts = 0))
    spark.sql(s"CREATE TABLE $events (id INT, seq BIGINT, name STRING COMMENT 'Original') USING iceberg")
    spark.sql(s"INSERT INTO $events VALUES (1, 1, 'Alice')")
    val query = SparkUpsert.start(spark, job)
    val metadata = progress.resolve("metadata")
    try {
      query.processAllAvailable()
      spark.sql(s"ALTER TABLE $events ALTER COLUMN name COMMENT 'First name'")
      spark.sql(s"INSERT INTO $events VALUES (1, 2, 'Alicia')")
      query.processAllAvailable()
      spark.catalog.refreshTable(target)
      assertEquals(spark.table(target).collect().toList, List(Row(1, 2L, "Alicia")))

      spark.sql(s"ALTER TABLE $events ALTER COLUMN name FIRST")
      spark.sql(s"INSERT INTO $events VALUES ('Ally', 1, 3)")
      query.processAllAvailable()
      assert(query.isActive)
      spark.catalog.refreshTable(target)
      assertEquals(spark.table(target).collect().toList, List(Row(1, 3L, "Ally")))
    } finally if (query.isActive) query.stop()

    val original = Files.readString(metadata)
    spark.sql(s"ALTER TABLE $events ALTER COLUMN name COMMENT 'Display name'")
    spark.sql(s"INSERT INTO $events VALUES ('Al', 1, 4)")
    drain(job.copy(stream = job.stream.copy(trigger = "availableNow")))
    assertEquals(Files.readString(metadata), original)
    assertEquals(spark.table(target).collect().toList, List(Row(1, 4L, "Al")))
    assertEquals(spark.table(target).schema("name").getComment(), Some("Original"))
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
    spark.sql(s"ALTER TABLE $events DROP COLUMN region")
    spark.sql(s"ALTER TABLE $events ADD COLUMN region STRING")
    val replaced = intercept[IllegalArgumentException](SparkUpsert.start(spark, job.copy(sink = Sink(evolveSchema = true))))
    assert(replaced.getMessage.contains("region") && replaced.getMessage.contains("field ID"), replaced.getMessage)
  }

  test("committed progress resets a one-restart budget even after idle triggers evict the report") {
    val events = "lake.raw.live_events"
    val target = events + "_streaming_upsert"
    spark.sql(s"CREATE TABLE $events (id INT, seq BIGINT) USING iceberg")
    spark.sql(s"INSERT INTO $events VALUES (1, 1)")
    val job = config.copy(source = Source(events), merge = Merge(Seq("id"), Seq("seq")),
      sink = Sink(evolveSchema = true),
      stream = Stream(dir.resolve("live").toString, "500 milliseconds", maxRestarts = 1))

    val runner = spark.newSession()
    runner.conf.set("spark.sql.streaming.numRecentProgressUpdates", "2")
    runner.conf.set("spark.sql.streaming.noDataProgressEventInterval", "100ms")
    val worker = new FutureTask[Unit](() => SparkUpsert.run(runner, job))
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
      val checkpoint = dir.resolve("live").resolve("metadata")
      val original = Files.readString(checkpoint)
      spark.sql(s"ALTER TABLE $events ADD COLUMN region STRING")
      spark.sql(s"INSERT INTO $events VALUES (1, 2, 'west')")
      awaitState(Row(1, 2L, "west"))
      def onlyIdleReports: Boolean = runner.streams.active.exists { q =>
        val reports = q.recentProgress
        reports.nonEmpty && reports.forall(p => p.batchId >= 2 && !p.durationMs.containsKey("addBatch"))
      }
      val deadline = 20.seconds.fromNow
      while (!onlyIdleReports && deadline.hasTimeLeft()) {
        if (worker.isDone) worker.get()
        Thread.sleep(100)
      }
      assert(onlyIdleReports)
      spark.sql(s"ALTER TABLE $events ADD COLUMNS (`post code` STRING, country STRING)")
      spark.sql(s"INSERT INTO $events VALUES (1, 3, 'west', '97035', 'US')")
      awaitState(Row(1, 3L, "west", "97035", "US"))
      assertEquals(Files.readString(checkpoint), original)
    } finally {
      runner.streams.active.foreach(_.stop())
      worker.get(15, TimeUnit.SECONDS)
    }
  }

  test("custom projection drives generated MERGE and only named fields evolve") {
    val events = "lake.raw.projected_events"
    val target = events + "_streaming_upsert"
    spark.sql(s"CREATE TABLE $events (id INT, seq BIGINT, raw_label STRING, internal_code INT) USING iceberg")
    spark.sql(s"INSERT INTO $events VALUES (1, 1, 'Alice', 10)")
    val job = config.copy(source = Source(events), stream = Stream(dir.resolve("projected").toString, "availableNow"),
      merge = Merge(Seq("id"), Seq("seq")), sink = Sink(evolveSchema = true),
      dedupe = Dedupe(sql = Some("SELECT id, seq, raw_label AS label FROM {{batch}}")))
    drain(job)
    assertEquals(spark.table(target).columns.toList, List("id", "seq", "label"))
    spark.sql(s"INSERT INTO $events VALUES (1, 2, 'Alicia', 11)")
    val renamed = "SELECT id, seq, raw_label AS label, length(raw_label) AS size FROM {{batch}}"
    drain(job.copy(dedupe = Dedupe(sql = Some(renamed))))
    assertEquals(spark.table(target).columns.toList, List("id", "seq", "label", "size"))
    assertEquals(spark.table(target).collect().toList, List(Row(1, 2L, "Alicia", 6)))
  }

  test("custom sink, dedupe and merge SQL can project a different schema without configured keys") {
    val events = "lake.raw.changes"
    spark.sql(s"CREATE TABLE $events (id INT, seq BIGINT) USING iceberg")
    spark.sql(s"INSERT INTO $events VALUES (1, 3), (1, 8)")
    val job = config.copy(
      source = Source(events),
      stream = Stream(dir.resolve("custom").toString, "availableNow"),
      sink = Sink(Some("lake.raw.custom"), Some("CREATE TABLE {{sink}} (id INT, latest BIGINT) USING iceberg"),
        evolveSchema = true),
      dedupe = Dedupe(sql = Some("SELECT id, max(seq) AS latest, count(*) AS ignored FROM {{batch}} GROUP BY id")),
      merge = Merge(sql = Some("""MERGE INTO {{sink}} t USING {{batch}} s ON s.id = t.id
                               |WHEN MATCHED THEN UPDATE SET latest = s.latest
                               |WHEN NOT MATCHED THEN INSERT (id, latest) VALUES (s.id, s.latest)""".stripMargin))
    )
    drain(job)
    assertEquals(spark.table("lake.raw.custom").columns.toList, List("id", "latest"))
    assertEquals(spark.table("lake.raw.custom").collect().toList, List(Row(1, 8L)))
    spark.sql(s"INSERT INTO $events VALUES (1, 12)")
    val query = "SELECT id, max(seq) AS latest, min(seq) AS low, count(*) AS ignored FROM {{batch}} GROUP BY id"
    val update = job.merge.sql.get.replace("SET latest = s.latest", "SET latest = s.latest, t.low = s.low")
    drain(job.copy(dedupe = Dedupe(sql = Some(query)), merge = Merge(sql = Some(update))))
    assertEquals(spark.table("lake.raw.custom").columns.toList, List("id", "latest", "low"))
    assertEquals(spark.table("lake.raw.custom").collect().toList, List(Row(1, 12L, 12L)))
  }
}
