package openlakeupsert

class ConfigSuite extends munit.FunSuite {
  test("load catalog and SQL examples with the same parser as the CLI") {
    val env = Map("ICEBERG_REST_URI" -> "http://localhost:8181", "ICEBERG_WAREHOUSE" -> "s3://data/",
      "CHECKPOINT_LOCATION" -> "/tmp/upsert")
    def read(name: String): Config =
      Config.parse(java.nio.file.Files.readString(java.nio.file.Paths.get(s"examples/$name.yaml")), env)
    val rest = read("rest")
    assertEquals(rest.merge.softDelete, Some(SoftDelete("is_deleted")))
    assertEquals(rest.source.options("streaming-skip-delete-snapshots"), "true")
    assertEquals(read("glue").merge.primaryKeys, Seq("tenant_id", "customer_id"))
    assert(read("custom").merge.sql.isDefined)
  }

  private val yaml = """
    |source:
    |  table: lake.raw.customers
    |stream:
    |  checkpoint: ${ROOT}/test
    |merge:
    |  primaryKeys: [customer_id]
    |  orderBy: [event_time, seq]
    |  softDelete:
    |    column: operation
    |    values: [DELETE, D]
    |""".stripMargin

  test("environment substitution stays inside YAML strings and preserves literal characters") {
    val config = Config.parse(yaml, Map("ROOT" -> "s3://bucket/$a: b"))
    assertEquals(config.stream.checkpoint, "s3://bucket/$a: b/test")
    assertEquals(config.merge.softDelete, Some(SoftDelete("operation", Seq("DELETE", "D"))))
    assertEquals(config.orderBy, Seq("event_time", "seq"))
    assertEquals(config.sink, Sink())
    assertEquals(config.engine, "spark")
    intercept[IllegalArgumentException](Config.parse(yaml, Map.empty))
  }

  test("typos, duplicate YAML keys and ambiguous settings fail fast") {
    val env = Map("ROOT" -> "/tmp")
    intercept[com.fasterxml.jackson.core.JsonProcessingException](Config.parse(yaml + "dedup: {}\n", env))
    intercept[com.fasterxml.jackson.core.JsonProcessingException](Config.parse(yaml + "merge: {}\n", env))
    intercept[IllegalArgumentException] {
      Config.parse(yaml + "dedupe: {orderBy: [seq], sql: 'SELECT * FROM {{batch}}'}\n", env)
    }
  }

  test("deduplication is mandatory and uses one ordering for both steps") {
    val job = Config(Source("lake.raw.events"), Stream("/tmp/job"), Merge(Seq("id")))
    intercept[IllegalArgumentException](job.validate())
    val ordered = job.copy(dedupe = Dedupe(orderBy = Seq("seq")))
    ordered.validate()
    assertEquals(ordered.orderBy, Seq("seq"))
    val same = ordered.copy(merge = job.merge.copy(orderBy = Seq("seq")))
    same.validate()
    intercept[IllegalArgumentException](same.copy(dedupe = Dedupe(enabled = false)).validate())
    intercept[IllegalArgumentException](same.copy(dedupe = Dedupe(orderBy = Seq("time"))).validate())
    intercept[IllegalArgumentException](job.copy(dedupe = Dedupe(orderBy = Seq("id"))).validate())
  }

  test("a generated MERGE requires ordering even with custom dedupe SQL") {
    val job = Config(Source("lake.raw.events"), Stream("/tmp/job"), Merge(Seq("id")),
      dedupe = Dedupe(sql = Some("SELECT DISTINCT * FROM {{batch}}")))
    val error = intercept[IllegalArgumentException](job.validate())
    assert(error.getMessage.contains("merge.orderBy"))
    intercept[IllegalArgumentException](BatchSql.generate(job, Seq("id", "seq"), "lake.raw.state"))
    intercept[IllegalArgumentException](job.copy(merge = Merge(Seq("id"), Seq("id"))).validate())
    job.copy(merge = Merge(Seq("id"), Seq("seq"))).validate()
  }

  test("sink uniqueness is opt-in and requires explicit keys even with custom SQL") {
    val env = Map("ROOT" -> "/tmp")
    assert(!Config.parse(yaml, env).sink.validateKeyUniqueness)
    val checked = Config.parse(yaml + "sink: {validateKeyUniqueness: true}\n", env)
    assert(checked.sink.validateKeyUniqueness)
    val keyless = checked.copy(dedupe = Dedupe(sql = Some("SELECT DISTINCT * FROM {{batch}}")),
      merge = Merge(sql = Some("MERGE INTO {{sink}} t USING {{batch}} s ON t.id = s.id WHEN MATCHED THEN UPDATE SET *")))
    val error = intercept[IllegalArgumentException](keyless.validate())
    assert(error.getMessage.contains("sink.validateKeyUniqueness requires merge.primaryKeys"))
    keyless.copy(sink = Sink()).validate()
  }

  test("an explicit ordering is required for soft deletes even with custom dedupe SQL") {
    val merge = Merge(Seq("id"), softDelete = Some(SoftDelete("deleted")))
    val job = Config(Source("lake.raw.events"), Stream("/tmp/job"), merge,
      dedupe = Dedupe(sql = Some("SELECT * FROM {{batch}}")))
    intercept[IllegalArgumentException](job.validate())
    job.copy(merge = merge.copy(orderBy = Seq("seq"))).validate()
  }
}
