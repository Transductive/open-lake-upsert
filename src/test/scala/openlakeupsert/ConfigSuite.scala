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
    assertEquals(config.dedupeOrder, Seq("event_time", "seq"))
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
}
