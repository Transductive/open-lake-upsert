package openlakeupsert

import java.nio.file.{Files, Path}
import java.util.Locale
import java.util.regex.Matcher

import com.fasterxml.jackson.core.{JsonParser, JsonToken}
import com.fasterxml.jackson.databind.{DeserializationFeature, ObjectMapper}
import com.fasterxml.jackson.databind.annotation.JsonDeserialize
import com.fasterxml.jackson.databind.node.ObjectNode
import com.fasterxml.jackson.databind.util.TokenBuffer
import com.fasterxml.jackson.dataformat.yaml.YAMLFactory
import com.fasterxml.jackson.module.scala.DefaultScalaModule

import scala.jdk.CollectionConverters._
import scala.util.Using

case class Source(table: String, options: Map[String, String] = Map.empty)
case class Stream(
    checkpoint: String,
    trigger: String = "1 minute",
    dropCheckpointWhenSinkRecreated: Boolean = false,
    maxRestarts: Int = 3
)
case class Sink(
    table: Option[String] = None,
    createSql: Option[String] = None,
    evolveSchema: Boolean = false,
    mergeMode: Option[String] = None,
    formatVersion: Option[String] = None,
    partitionBy: Seq[String] = Seq.empty,
    sortOrder: Seq[String] = Seq.empty
) {
  def icebergFormatVersion: Option[String] =
    formatVersion.map(_.trim.toLowerCase(Locale.ROOT).stripPrefix("v"))

  def icebergMergeMode: Option[String] = mergeMode.map(_.trim.toLowerCase(Locale.ROOT)).map {
    case "cow" => "copy-on-write"
    case "mor" => "merge-on-read"
    case mode => mode
  }
}
case class Dedupe(
    enabled: Boolean = true,
    orderBy: Seq[String] = Seq.empty,
    sql: Option[String] = None,
    @JsonDeserialize(contentAs = classOf[java.lang.Boolean]) cache: Option[Boolean] = None
)
case class SoftDelete(column: String, values: Seq[String] = Seq("true"))
case class Lakecursor(
    enabled: Boolean = false,
    endpoint: String = "",
    queryName: Option[String] = None,
    dataset: Option[String] = None,
    reportCheckpoints: Boolean = false
)
case class Merge(
    primaryKeys: Seq[String] = Seq.empty,
    orderBy: Seq[String] = Seq.empty,
    softDelete: Option[SoftDelete] = None,
    sql: Option[String] = None
)
case class Config(
    source: Source,
    stream: Stream,
    merge: Merge,
    sink: Sink = Sink(),
    dedupe: Dedupe = Dedupe(),
    spark: Map[String, String] = Map.empty,
    engine: String = "spark",
    lakecursor: Lakecursor = Lakecursor(),
    format: String = "iceberg"
) {
  def isDelta: Boolean = format == "delta"

  def orderBy: Seq[String] =
    if (merge.orderBy.nonEmpty) merge.orderBy else dedupe.orderBy

  def validate(): Unit = {
    def nonBlank(value: String): Boolean = value != null && value.trim.nonEmpty
    require(source != null && nonBlank(source.table), "source.table is required")
    require(stream != null && nonBlank(stream.checkpoint), "stream.checkpoint is required")
    require(nonBlank(stream.trigger), "stream.trigger must be a duration or availableNow")
    require(stream.maxRestarts >= 0, "stream.maxRestarts must be non-negative")
    require(format == "iceberg" || isDelta, "format must be iceberg or delta")
    if (isDelta) {
      require(engine == "spark", "Delta requires the Spark engine")
      require(!lakecursor.enabled, "The Lakecursor plugin only supports Iceberg sources")
      require(sink.mergeMode.isEmpty && sink.formatVersion.isEmpty && sink.sortOrder.isEmpty,
        "sink.mergeMode, sink.formatVersion and sink.sortOrder are Iceberg-only settings")
      require(merge.softDelete.isEmpty, "Delta mirrors physical changes through Change Data Feed. Omit merge.softDelete")
      require(orderBy.isEmpty, "Delta uses commit order. Omit merge.orderBy and dedupe.orderBy")
      source.options.foreach { case (name, value) =>
        val supported = name.toLowerCase(Locale.ROOT) match {
          case "readchangefeed" | "readchangedata" => "true".equalsIgnoreCase(value)
          case "ignorechanges" | "ignoredeletes" | "skipchangecommits" => "false".equalsIgnoreCase(value)
          case "streaming-skip-overwrite-snapshots" | "streaming-skip-delete-snapshots" |
              "excluderegex" | "endingversion" | "endingtimestamp" => false
          case _ => true
        }
        require(supported, s"source.options.$name conflicts with Delta Change Data Feed")
      }
    }
    if (lakecursor.enabled) {
      require(engine == "spark", "lakecursor is supported only by the Spark pipeline")
      require(nonBlank(lakecursor.endpoint), "lakecursor.endpoint is required when enabled")
      require(lakecursor.queryName.forall(nonBlank), "lakecursor.queryName must be non-empty")
      require(lakecursor.dataset.forall(nonBlank), "lakecursor.dataset must be non-empty")
    }
    require(merge != null, "merge is required")
    require(merge.primaryKeys.nonEmpty || merge.sql.isDefined, "Provide merge.primaryKeys or merge.sql")
    require(sink.table.forall(nonBlank), "sink.table must be non-empty")
    require(sink.icebergMergeMode.forall(Set("copy-on-write", "merge-on-read")),
      "sink.mergeMode must be copy-on-write (CoW) or merge-on-read (MoR)")
    require(sink.icebergFormatVersion.forall(Set("2", "3")), "sink.formatVersion must be 2 or 3")
    require(sink.partitionBy.forall(nonBlank), "sink.partitionBy requires partition expressions")
    require(sink.sortOrder.forall(nonBlank), "sink.sortOrder requires sort expressions")

    def columns(name: String, names: Seq[String]): Unit = {
      require(names.forall(nonBlank) && names.distinct == names, s"$name must contain distinct column names")
    }
    columns("merge.primaryKeys", merge.primaryKeys)
    columns("merge.orderBy", merge.orderBy)
    columns("dedupe.orderBy", dedupe.orderBy)
    require(dedupe.enabled, "Upserts require deduplication. Remove dedupe.enabled: false")
    require(merge.orderBy.isEmpty || dedupe.orderBy.isEmpty || merge.orderBy == dedupe.orderBy,
      "dedupe.orderBy and merge.orderBy must match in the same order")
    require(dedupe.sql.isEmpty || dedupe.orderBy.isEmpty, "Choose dedupe.orderBy or dedupe.sql")
    if (dedupe.sql.isEmpty) {
      require(isDelta || orderBy.nonEmpty, "Window deduplication requires merge.orderBy or dedupe.orderBy")
      require(merge.primaryKeys.nonEmpty, "Window deduplication requires merge.primaryKeys")
    } else if (merge.sql.isEmpty) {
      require(isDelta || merge.orderBy.nonEmpty, "A generated MERGE with dedupe.sql requires merge.orderBy")
    }
    if (orderBy.nonEmpty) {
      require(orderBy.exists(name => !merge.primaryKeys.contains(name)),
        "Ordering by primary keys alone cannot distinguish events for a key")
    }
    merge.softDelete.foreach { marker =>
      require(nonBlank(marker.column), "merge.softDelete.column is required")
      require(marker.values != null && marker.values.nonEmpty && marker.values.forall(nonBlank),
        "merge.softDelete.values requires at least one value and no null or blank entries")
      require(!merge.primaryKeys.contains(marker.column), "The soft delete marker cannot be a primary key")
      require(orderBy.nonEmpty && !merge.primaryKeys.contains(orderBy.head) && !orderBy.contains(marker.column),
        "Soft deletes require a sequence number or event timestamp as the leading ordering column")
    }
    merge.sql.foreach { sql =>
      require(merge.softDelete.isEmpty && merge.orderBy.isEmpty,
        "Custom merge.sql owns ordering and soft deletes. Set dedupe.orderBy for window deduplication")
      require(sql.contains("{{sink}}") && sql.contains("{{batch}}"), "merge.sql needs {{sink}} and {{batch}}")
    }
    dedupe.sql.foreach(sql => require(sql.contains("{{batch}}"), "dedupe.sql needs {{batch}}"))
    sink.createSql.foreach(sql => require(sql.contains("{{sink}}"), "sink.createSql needs {{sink}}"))
  }
}

object Config {
  private val mapper = new ObjectMapper(new YAMLFactory())
    .registerModule(DefaultScalaModule)
    .enable(JsonParser.Feature.STRICT_DUPLICATE_DETECTION)
    .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
    .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
  private val variable = """\$\{([A-Za-z_][A-Za-z0-9_]*)\}""".r

  def load(path: Path): Config = parse(Files.readString(path), sys.env)

  def parse(yaml: String, env: Map[String, String]): Config = {
    // Substitute only scalar text so environment values cannot change YAML structure.
    def expand(text: String): String = variable.replaceAllIn(text, m => {
      val name = m.group(1)
      val value = env.getOrElse(name, throw new IllegalArgumentException(s"Missing environment variable $name"))
      Matcher.quoteReplacement(value)
    })

    // Resolve the switch first, independent of key order. Disabled jobs need no reporting environment.
    def readLakecursor(parser: JsonParser): ObjectNode = {
      val settings = mapper.readerFor(classOf[ObjectNode]).without(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
        .readValue[ObjectNode](parser)
      val enabled = expand(settings.path("enabled").asText("false")).toBooleanOption.getOrElse {
        throw new IllegalArgumentException("lakecursor.enabled must be true or false")
      }
      if (!enabled) return mapper.createObjectNode()
      settings.put("enabled", true)
      settings.propertyStream().iterator().asScala.foreach { field =>
        if (field.getValue.isTextual) settings.put(field.getKey, expand(field.getValue.asText()))
      }
      settings
    }

    val config = Using.Manager { use =>
      val parser = use(mapper.getFactory.createParser(yaml))
      val tokens = use(new TokenBuffer(parser))
      val markerPath = "/merge/softDelete/values"
      while (parser.nextToken() != null) {
        val token = parser.currentToken()
        val context = parser.getParsingContext
        // The Scala module would otherwise apply the default [true] to an explicit null.
        require(token != JsonToken.VALUE_NULL || context.pathAsPointer().toString != markerPath,
          "merge.softDelete.values must be a list. Omit it to use [true]")
        // YAML still exposes the original text here, before YES becomes true or 001 becomes 1.
        val marker = context.inArray && context.getParent.pathAsPointer().toString == markerPath
        if (token == JsonToken.START_OBJECT && context.pathAsPointer().toString == "/lakecursor") {
          tokens.writeTree(readLakecursor(parser))
        } else if (token == JsonToken.VALUE_STRING || (marker && token.isScalarValue && token != JsonToken.VALUE_NULL))
          tokens.writeString(expand(parser.getText))
        else tokens.copyCurrentEvent(parser)
      }
      require(tokens.firstToken() == JsonToken.START_OBJECT, "Expected a YAML mapping")
      mapper.readValue(use(tokens.asParser()), classOf[Config])
    }.get
    config.validate()
    config
  }
}
