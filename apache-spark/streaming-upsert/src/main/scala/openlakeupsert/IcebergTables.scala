package openlakeupsert

import java.util.UUID
import org.apache.iceberg.{RowLevelOperationMode, Schema, TableProperties}
import org.apache.iceberg.spark.Spark3Util
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.analysis.{NoSuchTableException, ResolvedIdentifier, TableAlreadyExistsException, UnresolvedIdentifier}
import org.apache.spark.sql.connector.catalog.{Identifier, Table, TableCatalog, TableInfo}
import org.apache.spark.sql.types.{ByteType, DataType, DecimalType, IntegerType, LongType, ShortType, StructType, TimestampNTZType, TimestampType}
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
  }

  def addedColumns(previous: Schema, current: Schema): Seq[String] = {
    if (previous.asStruct() == current.asStruct()) return Seq.empty
    previous.columns().asScala.foreach { field =>
      require(current.asStruct().field(field.fieldId()) == field,
        s"Source column '${field.name()}' (Iceberg field ID ${field.fieldId()}) changed or was removed. " +
          "Only top-level additions are supported. Review the sink mapping and checkpoint")
    }
    current.columns().asScala.collect {
      case field if previous.asStruct().field(field.fieldId()) == null => field.name()
    }.toSeq
  }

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
              sink: TableRef, projected: StructType, written: Option[Seq[String]],
              verify: Option[StructType] => Unit): UUID = {
    require(!source.sql.equalsIgnoreCase(sink.sql), "Source and sink must be different tables")

    val sourceFields = initial.schema
    val merge = config.merge
    val checkpoint = new Checkpoint(config.stream, spark.sparkContext.hadoopConfiguration, initial, merge.primaryKeys)
    checkpoint.checkSource(config.sink.evolveSchema)
    val referenced = merge.primaryKeys ++ config.orderBy ++ merge.softDelete.map(_.column)
    val unknown = referenced.distinct.filterNot(sourceFields.fieldNames.contains)
    require(unknown.isEmpty, s"Unknown columns in ${source.sql}: ${unknown.mkString(", ")}")
    if (merge.softDelete.isDefined) {
      val leading = sourceFields(config.orderBy.head)
      leading.dataType match {
        case ByteType | ShortType | IntegerType | LongType | TimestampType | TimestampNTZType => ()
        case decimal: DecimalType if decimal.scale == 0 => ()
        case _ => throw new IllegalArgumentException(
          s"Soft deletes require an integer sequence or event timestamp, got ${leading.name}: ${leading.dataType}")
      }
    }

    val sameName = spark.sessionState.conf.resolver
    val evolvable = projected.filter(field => written.forall(_.exists(sameName(_, field.name))))

    def validateTarget(existing: StructType, preview: Boolean): Option[String] = {
      val missingKeys = merge.primaryKeys.filterNot(existing.fieldNames.contains)
      require(missingKeys.isEmpty, s"Missing primary key columns in ${sink.sql}: ${missingKeys.mkString(", ")}")
      val required = if (merge.sql.isDefined) merge.primaryKeys else projected.fieldNames.toSeq
      required.filter(existing.fieldNames.contains).foreach { name =>
        val expected = if (merge.primaryKeys.contains(name)) sourceFields(name) else projected(name)
        require(DataType.equalsIgnoreNullability(expected.dataType, existing(name).dataType),
          s"Incompatible column '$name' in ${sink.sql}")
      }
      val missing = required.filterNot(existing.fieldNames.contains)
      require(missing.isEmpty || config.sink.evolveSchema,
        s"Missing columns in ${sink.sql}: ${missing.mkString(", ")}. Enable sink.evolveSchema or supply a custom merge")
      val additions = if (!config.sink.evolveSchema) Seq.empty else
        evolvable.filterNot(field => existing.fieldNames.exists(sameName(_, field.name))).map(_.copy(nullable = true)).toSeq
      val alter = Option.when(additions.nonEmpty) {
        val fields = StructType(additions)
        val sql = s"ALTER TABLE ${sink.sql} ADD COLUMNS (${fields.toDDL})"
        val parsed = SqlValidation.addedSchema(spark, sql)
        SinkSchema.validateTypes(sink, fields, parsed)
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
