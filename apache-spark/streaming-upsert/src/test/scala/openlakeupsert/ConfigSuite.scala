package openlakeupsert

class ConfigSuite extends munit.FunSuite {
  test("load catalog and SQL examples with the same parser as the CLI") {
    val env = Map("ICEBERG_REST_URI" -> "http://localhost:8181", "ICEBERG_WAREHOUSE" -> "s3://data/",
      "CHECKPOINT_LOCATION" -> "/tmp/upsert")
    def read(name: String): Config =
      Config.parse(java.nio.file.Files.readString(java.nio.file.Paths.get(s"examples/$name.yaml")), env)
    val delta = read("delta")
    assert(delta.isDelta && delta.orderBy.isEmpty && !delta.lakecursor.enabled)
    delta.copy(lakecursor = Lakecursor(enabled = true, endpoint = "http://localhost")).validate()
    assertEquals(delta.merge.primaryKeys, Seq("customer_id"))
    val rest = read("rest")
    assertEquals(rest.format, "iceberg")
    assertEquals(rest.merge.softDelete, Some(SoftDelete("is_deleted")))
    assertEquals(rest.source.options("streaming-skip-delete-snapshots"), "true")
    val glue = read("glue")
    assertEquals(glue.merge.primaryKeys, Seq("tenant_id", "customer_id"))
    assertEquals(glue.sink.icebergMergeMode, Some("copy-on-write"))
    assertEquals(glue.sink.icebergFormatVersion, Some("2"))
    assertEquals(glue.sink.partitionBy, Seq("bucket(16, customer_id)"))
    assertEquals(glue.sink.sortOrder, Seq("tenant_id ASC", "customer_id ASC"))
    assertEquals(rest.sink.icebergMergeMode, None)
    assertEquals(rest.sink.icebergFormatVersion, None)
    val custom = read("custom")
    assert(custom.merge.sql.isDefined && custom.sink.createSql.isDefined)
    assertEquals(custom.sink.sortOrder, Seq("customer_id ASC", "event_seq DESC NULLS LAST"))
  }

  test("Delta uses CDF ordering and rejects conflicting options and Iceberg-only settings") {
    val config = Config(Source("raw.events"), Stream("/tmp/checkpoint"), Merge(Seq("id")), format = "delta")
    config.validate()
    config.copy(source = Source("raw.events", Map("readChangeFeed" -> "true"))).validate()
    Seq(
      config.copy(format = "unknown"),
      config.copy(sink = Sink(mergeMode = Some("cow"))),
      config.copy(sink = Sink(formatVersion = Some("3"))),
      config.copy(sink = Sink(sortOrder = Seq("id ASC"))),
      config.copy(source = Source("raw.events", Map("READCHANGEFEED" -> "false"))),
      config.copy(source = Source("raw.events", Map("skipChangeCommits" -> "true"))),
      config.copy(merge = Merge()),
      config.copy(merge = Merge(Seq("id"), Seq("sequence"))),
      config.copy(merge = Merge(Seq("id"), softDelete = Some(SoftDelete("deleted")))),
      config.copy(lakecursor = Lakecursor(enabled = true))
    ).foreach(bad => intercept[IllegalArgumentException](bad.validate()))
    val preview = BatchSql.generate(config, Seq("id", "name"), "curated.events")
    assert(preview.dedupe.contains("`_commit_version` DESC"))
    assert(preview.merge.contains("THEN DELETE"))
    assert(preview.merge.contains("INSERT (`id`, `name`)"))
    assert(!preview.merge.contains("_commit_timestamp"))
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

  test("soft-delete codes preserve the YAML scalar text until the Spark type is known") {
    val env = Map("ROOT" -> "/tmp", "CODE" -> "001, OFF")
    def parse(values: String): Config = Config.parse(yaml.replace("[DELETE, D]", values) +
      "sink: {evolveSchema: true}\ndedupe: {cache: false}\n", env)
    val job = parse("""[YES, ON, OFF, no, 001, 1.00, true, FALSE, "true", '001', "${CODE}"]""")
    assertEquals(job.merge.softDelete.get.values,
      Seq("YES", "ON", "OFF", "no", "001", "1.00", "true", "FALSE", "true", "001", "001, OFF"))
    assert(job.sink.evolveSchema)
    assertEquals(job.dedupe.cache, Some(false))
    assertEquals(parse("\n      - YES\n      - 001\n      - false").merge.softDelete.get.values,
      Seq("YES", "001", "false"))
    assertEquals(parse("['null']").merge.softDelete.get.values, Seq("null"))
    assertEquals(Config.parse(yaml.replace("    values: [DELETE, D]", ""), env).merge.softDelete,
      Some(SoftDelete("operation", Seq("true"))))
    Seq("", "null", "~", "[]", "[null]", "[~]", "[' ']").foreach { bad =>
      intercept[IllegalArgumentException](parse(bad))
    }
  }

  test("stream restart count defaults to three and accepts zero and environment overrides") {
    def read(value: String): Int = Config.parse(yaml.replace("stream:", "stream:\n  maxRestarts: ${N}"),
      Map("ROOT" -> "/tmp", "N" -> value)).stream.maxRestarts
    assertEquals(Config.parse(yaml, Map("ROOT" -> "/tmp")).stream.maxRestarts, 3)
    assertEquals(read("0"), 0)
    assertEquals(read("7"), 7)
    intercept[IllegalArgumentException](read("-1"))
  }

  test("Lakecursor is opt-in and disabled jobs do not require reporting variables") {
    val env = Map("ROOT" -> "/tmp")
    val block = """lakecursor:
                  |  endpoint: ${LAKECURSOR_ENDPOINT}
                  |  enabled: ${OBSERVE}
                  |  queryName: customer-upsert
                  |  dataset: raw.customers
                  |  reportCheckpoints: ${DURABLE}
                  |""".stripMargin
    assertEquals(Config.parse(yaml, env).lakecursor, Lakecursor())
    assertEquals(Config.parse(block + yaml, env + ("OBSERVE" -> "false")).lakecursor, Lakecursor())
    val enabled = env ++ Map("OBSERVE" -> "true", "LAKECURSOR_ENDPOINT" -> "http://localhost:7878", "DURABLE" -> "true")
    assertEquals(Config.parse(block + yaml, enabled).lakecursor,
      Lakecursor(true, "http://localhost:7878", Some("customer-upsert"), Some("raw.customers"), true))
    val simple = Config.parse(yaml + "lakecursor: {enabled: true, endpoint: lakecursor}\n", env)
    assertEquals(simple.lakecursor, Lakecursor(enabled = true, endpoint = "lakecursor"))
    intercept[IllegalArgumentException](Config.parse(block + yaml, env + ("OBSERVE" -> "true")))
    Seq("enabled: true", "enabled: sometimes", "enabled: true, endpoint: lakecursor, dataset: ''",
        "enabled: true, endpoint: lakecursor, queryName: ''").foreach { fields =>
      intercept[IllegalArgumentException](Config.parse(yaml + s"lakecursor: {$fields}\n", env))
    }
  }

  test("dedupe cache defaults to the sink mode and accepts boolean and environment overrides") {
    val env = Map("ROOT" -> "/tmp", "CACHE" -> "false")
    def read(value: String) = Config.parse(yaml + s"dedupe: {cache: $value}\n", env).dedupe.cache
    assertEquals(Config.parse(yaml, env).dedupe.cache, None)
    assertEquals(read("true"), Some(true))
    assertEquals(read("false"), Some(false))
    assertEquals(read("'${CACHE}'"), Some(false))
    intercept[com.fasterxml.jackson.core.JsonProcessingException](read("sometimes"))
  }

  test("sink merge modes support Iceberg names, abbreviations and environment variables") {
    def read(value: String): Sink =
      Config.parse(yaml + "sink: {mergeMode: '${MODE}'}\n", Map("ROOT" -> "/tmp", "MODE" -> value)).sink
    Seq("CoW", "copy-on-write").foreach(mode => assertEquals(read(mode).icebergMergeMode, Some("copy-on-write")))
    Seq("MoR", "merge-on-read").foreach(mode => assertEquals(read(mode).icebergMergeMode, Some("merge-on-read")))
    val error = intercept[IllegalArgumentException](read("append"))
    assert(error.getMessage.contains("sink.mergeMode"))
  }

  test("sink format version accepts v2 and v3 from YAML or the environment") {
    val env = Map("ROOT" -> "/tmp", "VERSION" -> "3")
    def read(value: String): Option[String] =
      Config.parse(yaml + s"sink: {formatVersion: $value}\n", env).sink.icebergFormatVersion
    Seq("2", "v2").foreach(value => assertEquals(read(value), Some("2")))
    Seq("3", "V3", "'${VERSION}'").foreach(value => assertEquals(read(value), Some("3")))
    Seq("1", "4", "2.5", "invalid").foreach { value =>
      val error = intercept[IllegalArgumentException](read(value))
      assert(error.getMessage.contains("sink.formatVersion"))
    }
  }

  test("typos, duplicate YAML keys and ambiguous settings fail fast") {
    val env = Map("ROOT" -> "/tmp")
    intercept[com.fasterxml.jackson.core.JsonProcessingException](Config.parse(yaml + "dedup: {}\n", env))
    intercept[com.fasterxml.jackson.core.JsonProcessingException](Config.parse(yaml + "merge: {}\n", env))
    intercept[IllegalArgumentException] {
      Config.parse(yaml + "dedupe: {orderBy: [seq], sql: 'SELECT seq FROM {{batch}}'}\n", env)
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
      dedupe = Dedupe(sql = Some("SELECT DISTINCT id, seq FROM {{batch}}")))
    val error = intercept[IllegalArgumentException](job.validate())
    assert(error.getMessage.contains("merge.orderBy"))
    intercept[IllegalArgumentException](BatchSql.generate(job, Seq("id", "seq"), "lake.raw.state"))
    intercept[IllegalArgumentException](job.copy(merge = Merge(Seq("id"), Seq("id"))).validate())
    job.copy(merge = Merge(Seq("id"), Seq("seq"))).validate()
  }

  test("an explicit ordering is required for soft deletes even with custom dedupe SQL") {
    val merge = Merge(Seq("id"), softDelete = Some(SoftDelete("deleted")))
    val job = Config(Source("lake.raw.events"), Stream("/tmp/job"), merge,
      dedupe = Dedupe(sql = Some("SELECT id, seq, deleted FROM {{batch}}")))
    intercept[IllegalArgumentException](job.validate())
    job.copy(merge = merge.copy(orderBy = Seq("seq"))).validate()
  }
}
