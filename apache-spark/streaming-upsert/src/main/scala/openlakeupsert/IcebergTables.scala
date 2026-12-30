package openlakeupsert

import java.util.UUID
import org.apache.iceberg.{RowLevelOperationMode, Schema, TableProperties}
import org.apache.iceberg.spark.{Spark3Util, SparkSchemaUtil}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.analysis.{NoSuchTableException, ResolvedIdentifier, TableAlreadyExistsException, UnresolvedIdentifier}
import org.apache.spark.sql.connector.catalog.{Identifier, Table, TableCatalog, TableInfo}
import org.apache.spark.sql.types.{ByteType, DataType, DecimalType, IntegerType, LongType, ShortType, StructField, StructType, TimestampNTZType, TimestampType}
import org.slf4j.LoggerFactory

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

private[openlakeupsert] case class TableRef(catalog: String, id: Identifier) {
  val parts: Seq[String] = Seq(catalog) ++ id.namespace() :+ id.name()
  val sql: String = parts.map(MergeSql.quote).mkString(".")

  def defaultSink: TableRef =
    TableRef(catalog, Identifier.of(id.namespace(), id.name() + "_streaming_upsert"))
}

private[openlakeupsert] object IcebergTables {
  private val log = LoggerFactory.getLogger(getClass)

  def resolve(spark: SparkSession, name: String): TableRef = {
    val state = spark.sessionState
    val parts = state.sqlParser.parseMultipartIdentifier(name)
    state.executePlan(UnresolvedIdentifier(parts)).analyzed match {
      case resolved: ResolvedIdentifier => TableRef(resolved.catalog.name(), resolved.identifier)
      case _ => throw new IllegalArgumentException(s"Cannot resolve table $name")
    }
  }

  final class TableState(table: Table) {
    val uuid: UUID = UUID.fromString(table.id())
    def copyOnWrite: Boolean = {
      val mode = table.properties().getOrDefault(TableProperties.MERGE_MODE, TableProperties.MERGE_MODE_DEFAULT)
      RowLevelOperationMode.COPY_ON_WRITE.modeName().equalsIgnoreCase(mode)
    }
    // A live sink check only needs its identity.
    lazy val schema: StructType = new TableInfo.Builder().withColumns(table.columns()).build().schema()
    // Use the same Spark catalog result. Spark's StructType alone loses Iceberg field IDs.
    lazy val icebergSchema: Schema = Spark3Util.toIcebergTable(table).schema()
    lazy val projection: SourceProjection = SourceProjection(schema, fieldIds(icebergSchema))
  }

  private def fieldIds(schema: Schema): Map[Int, String] =
    schema.idToName().asScala.iterator.map { case (id, name) => id.intValue() -> name }.toMap

  // Existing checkpoints store the Iceberg schema. Decode it once on resume.
  def savedProjection(schema: Schema): SourceProjection =
    SourceProjection(SparkSchemaUtil.convert(schema), fieldIds(schema))

  def refresh(spark: SparkSession, ref: TableRef): TableState = {
    val catalog = spark.sessionState.catalogManager.catalog(ref.catalog) match {
      case catalog: TableCatalog => catalog
      case _ => throw new IllegalArgumentException(s"${ref.catalog} is not a Spark table catalog")
    }
    catalog.invalidateTable(ref.id)
    val table = catalog.loadTable(ref.id)
    require("iceberg".equalsIgnoreCase(table.properties().get(TableCatalog.PROP_PROVIDER)),
      s"Expected an Iceberg table at ${ref.sql}")
    new TableState(table)
  }

  private def requireDistinct(sourceId: UUID, sinkId: UUID, sink: TableRef): Unit =
    require(sourceId != sinkId, s"Sink ${sink.sql} is the source Iceberg table (UUID $sourceId). Refusing to write")

  private def lookupSink(spark: SparkSession, sink: TableRef, sourceId: UUID): Option[TableState] = {
    val table = try refresh(spark, sink) catch { case _: NoSuchTableException => return None }
    requireDistinct(sourceId, table.uuid, sink)
    Some(table)
  }

  def checkSink(spark: SparkSession, sink: TableRef, sourceId: UUID, expected: UUID, recover: Boolean): TableState = {
    val reason = lookupSink(spark, sink, sourceId) match {
      case Some(current) if current.uuid == expected => return current
      case Some(current) => s"Sink ${sink.sql} was replaced (expected $expected, found ${current.uuid})"
      case None => s"Sink ${sink.sql} is missing"
    }
    if (recover) throw new RetryableCondition.SinkChanged(reason)
    throw new IllegalStateException(
      s"$reason. Stopped before MERGE. Use a fresh checkpoint or set stream.dropCheckpointWhenSinkRecreated: true to replay")
  }

  def prepare(spark: SparkSession, config: Config, source: TableRef, initial: TableState,
              sink: TableRef, projected: StructType, mapping: SqlValidation.Mapping,
              verify: Option[StructType] => Unit): UUID = {
    require(!source.sql.equalsIgnoreCase(sink.sql), "Source and sink must be different tables")

    val sourceFields = initial.schema
    val merge = config.merge
    val checkpoint = new Checkpoint(config.stream, spark.sparkContext.hadoopConfiguration, initial, merge.primaryKeys)
    checkpoint.checkSource(config.sink.evolveSchema)
    if (merge.softDelete.isDefined) {
      val leading = sourceFields(config.orderBy.head)
      leading.dataType match {
        case ByteType | ShortType | IntegerType | LongType | TimestampType | TimestampNTZType => ()
        case decimal: DecimalType if decimal.scale == 0 => ()
        case _ => throw new IllegalArgumentException(
          s"Soft deletes require an integer sequence or event timestamp, got ${leading.name}: ${leading.dataType}")
      }
    }

    val caseSensitive = spark.sessionState.conf.caseSensitiveAnalysis
    val evolvable = projected.filter(field => mapping.written.forall(_.exists(mapping.sameName(_, field.name))))

    def validateTarget(existing: StructType, preview: Boolean): Option[String] = {
      val names = existing.fieldNames.toSeq
      def lookup(name: String): Option[StructField] =
        mapping.resolve(name, names, sink.sql).map(existing(_))
      def checkType(expected: StructField, actual: StructField): Unit = {
        val compatible = if (caseSensitive) DataType.equalsIgnoreNullability(expected.dataType, actual.dataType)
          else DataType.equalsIgnoreCaseAndNullability(expected.dataType, actual.dataType)
        require(compatible, s"Incompatible column '${expected.name}' in ${sink.sql}. " +
          s"Expected ${expected.dataType.sql}, found '${actual.name}' with type ${actual.dataType.sql}")
      }

      merge.primaryKeys.foreach { key =>
        val actual = lookup(key).getOrElse {
          throw new IllegalArgumentException(s"Missing primary key column '$key' in ${sink.sql}")
        }
        checkType(sourceFields(key), actual)
      }
      // Use the same match for type checks and ADD COLUMNS. Custom MERGE assignments
      // can transform non-key types and are checked by Spark's analyzer.
      val missing = evolvable.filter { field =>
        val actual = lookup(field.name)
        if (merge.sql.isEmpty) actual.foreach(checkType(field, _))
        actual.isEmpty
      }
      require(missing.isEmpty || config.sink.evolveSchema || merge.sql.isDefined,
        s"Missing columns in ${sink.sql}: ${missing.map(_.name).mkString(", ")}. Enable sink.evolveSchema or supply a custom merge")
      val additions = if (!config.sink.evolveSchema) Seq.empty else
        missing.map(_.copy(nullable = true)).toSeq
      val alter = Option.when(additions.nonEmpty) {
        val fields = StructType(additions)
        val sql = s"ALTER TABLE ${sink.sql} ADD COLUMNS (${fields.toDDL})"
        val parsed = SqlValidation.addedSchema(spark, sql)
        SinkSchema.validateTypes(sink, fields, parsed)
        SinkSchema.checkStorageTypes(sink, parsed)
        if (!preview) SinkSchema.warnConversions(sink, initial.icebergSchema, parsed)
        sql -> parsed
      }
      val proposed = alter match {
        case Some((_, parsed)) => Some(StructType(existing.toSeq ++ parsed))
        case None => Option.when(preview)(existing)
      }
      SqlValidation.checking(s"dedupe / MERGE for ${sink.sql}")(verify(proposed))
      alter.map(_._1)
    }

    val target = lookupSink(spark, sink, initial.uuid).getOrElse {
      val options = config.sink
      val sql = options.createSql match {
        case Some(ddl) =>
          if (options.formatVersion.nonEmpty || options.mergeMode.nonEmpty || options.partitionBy.nonEmpty) {
            log.warn("sink.createSql controls PARTITIONED BY, format-version and write.merge.mode")
          }
          SqlValidation.renderCreate(spark, ddl, source, sink)
        case None => autoCreateSql(sink, projected, options)
      }
      createWithSpark(spark, options, sql, sink, initial.uuid, checkpoint, schema => {
        if (options.createSql.isEmpty) {
          SinkSchema.validateTypes(sink, projected, schema)
          SinkSchema.warnConversions(sink, initial.icebergSchema, schema)
        }
        validateTarget(schema, preview = true)
        ()
      })
      // A concurrent creator may have published a different table.
      lookupSink(spark, sink, initial.uuid).getOrElse(
        throw new IllegalStateException(s"Sink ${sink.sql} is missing after CREATE TABLE"))
    }

    val alter = validateTarget(target.schema, preview = false)
    checkpoint.bind(sink.sql, target.uuid)
    alter.foreach { sql =>
      checkSink(spark, sink, initial.uuid, target.uuid, recover = false)
      spark.sql(sql)
      spark.catalog.refreshTable(sink.sql)
      SqlValidation.checking(s"dedupe / MERGE for ${sink.sql}")(verify(None))
    }
    checkpoint.recordSource()
    target.uuid
  }

  private def autoCreateSql(sink: TableRef, fields: StructType, options: Sink): String = {
    val partitions = Option.when(options.partitionBy.nonEmpty) {
      s"PARTITIONED BY (${options.partitionBy.mkString(", ")})"
    }
    val properties = Seq(
      options.icebergFormatVersion.map(version => s"'format-version' = '$version'"),
      options.icebergMergeMode.map(mode => s"'write.merge.mode' = '$mode'")
    ).flatten
    val settings = Option.when(properties.nonEmpty)(s"TBLPROPERTIES (${properties.mkString(", ")})")
    val create = s"CREATE TABLE ${sink.sql} (${fields.toDDL}) USING iceberg"
    (Seq(create) ++ partitions ++ settings).mkString("\n")
  }

  private def createWithSpark(spark: SparkSession, options: Sink, sql: String, sink: TableRef,
                              sourceId: UUID, checkpoint: Checkpoint, validate: StructType => Unit): Unit = {
    val setting = if (options.createSql.isDefined) "sink.createSql"
      else if (options.partitionBy.nonEmpty) "sink.partitionBy"
      else "automatic sink schema"
    val create = SqlValidation.checking(setting)(SqlValidation.analyzeCreate(spark, sql, sink))
    validate(create.tableSchema)
    val orderSql = Option.when(options.sortOrder.nonEmpty) {
      val alter = s"ALTER TABLE ${sink.sql} WRITE ORDERED BY ${options.sortOrder.mkString(", ")}"
      SqlValidation.checking("sink.sortOrder")(SqlValidation.analyzeSort(spark, alter, create.tableSchema))
      alter
    }
    checkpoint.beforeCreate(sink.sql)

    try {
      if (orderSql.isDefined && create.ignoreIfExists) {
        // Spark reports a successful no-op for IF NOT EXISTS. Ask its CREATE command to
        // signal a collision so we never apply our ALTER to a concurrent creator's table.
        spark.sessionState.executePlan(create.copy(ignoreIfExists = false)).commandExecuted
      } else {
        spark.sql(sql)
      }
    } catch {
      case _: TableAlreadyExistsException => return
    }

    orderSql.foreach { alter =>
      requireDistinct(sourceId, refresh(spark, sink).uuid, sink)
      try spark.sql(alter)
      catch {
        case NonFatal(e) => throw new IllegalStateException(
          s"Created ${sink.sql} but could not set its write order. Before restarting, run $alter", e)
      }
    }
  }
}
