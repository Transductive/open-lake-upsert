package openlakeupsert

import org.apache.iceberg.{BaseTable, Schema, SortOrder, StaticTableOperations, Table, TableMetadata, TableProperties, Transaction}
import org.apache.iceberg.inmemory.InMemoryFileIO
import org.apache.iceberg.spark.{ExtendedParser, Spark3Util, SparkSchemaUtil}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.analysis.TableAlreadyExistsException
import org.apache.spark.sql.connector.catalog.Identifier
import org.apache.spark.sql.types.{ByteType, DataType, DecimalType, IntegerType, LongType, ShortType, StructType, TimestampNTZType, TimestampType}
import org.slf4j.LoggerFactory

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

private[openlakeupsert] case class TableRef(catalog: String, id: Identifier) {
  val sql: String = Spark3Util.quotedFullIdentifier(catalog, id)

  def defaultSink: TableRef =
    TableRef(catalog, Identifier.of(id.namespace(), id.name() + "_streaming_upsert"))
}

private[openlakeupsert] object IcebergTables {
  private val log = LoggerFactory.getLogger(getClass)

  def resolve(spark: SparkSession, name: String): TableRef = {
    val resolved = Spark3Util.catalogAndIdentifier(spark, name)
    TableRef(resolved.catalog().name(), resolved.identifier())
  }

  def prepare(spark: SparkSession, config: Config, source: TableRef, schema: Schema,
              sink: TableRef, verify: Table => Unit): Unit = {
    require(!source.sql.equalsIgnoreCase(sink.sql), "Source and sink must be different tables")

    val fields = SparkSchemaUtil.convert(schema)
    val merge = config.merge
    val referenced = merge.primaryKeys ++ config.orderBy ++ merge.softDelete.map(_.column)
    val unknown = referenced.distinct.filterNot(fields.fieldNames.contains)
    require(unknown.isEmpty, s"Unknown columns in ${source.sql}: ${unknown.mkString(", ")}")
    if (merge.softDelete.isDefined) {
      val leading = fields(config.orderBy.head)
      leading.dataType match {
        case ByteType | ShortType | IntegerType | LongType | TimestampType | TimestampNTZType => ()
        case decimal: DecimalType if decimal.scale == 0 => ()
        case _ => throw new IllegalArgumentException(
          s"Soft deletes require an integer sequence or event timestamp, got ${leading.name}: ${leading.dataType}")
      }
    }

    val checkpoint = new Checkpoint(config.stream, spark.sparkContext.hadoopConfiguration)

    def validateTarget(staged: Transaction): Unit = {
      val existing = SparkSchemaUtil.convert(staged.table().schema())
      val missingKeys = merge.primaryKeys.filterNot(existing.fieldNames.contains)
      require(missingKeys.isEmpty, s"Missing primary key columns in ${sink.sql}: ${missingKeys.mkString(", ")}")
      val required = if (merge.sql.isDefined) merge.primaryKeys else fields.fieldNames.toSeq
      required.filter(existing.fieldNames.contains).foreach { name =>
        require(DataType.equalsIgnoreNullability(fields(name).dataType, existing(name).dataType),
          s"Incompatible column '$name' in ${sink.sql}")
      }
      val missing = required.filterNot(existing.fieldNames.contains)
      require(missing.isEmpty || config.sink.evolveSchema,
        s"Missing columns in ${sink.sql}: ${missing.mkString(", ")}. Enable sink.evolveSchema or supply a custom merge")
      if (config.sink.evolveSchema) {
        val additions = schema.columns().asScala.filterNot(field => existing.fieldNames.contains(field.name()))
        if (additions.nonEmpty) {
          val update = staged.updateSchema()
          additions.foreach(field => update.addColumn(null, field.name(), field.`type`(), field.doc()))
          update.commit()
        }
      }
      SqlValidation.checking(s"dedupe / MERGE for ${sink.sql}")(verify(staged.table()))
    }

    if (!spark.catalog.tableExists(sink.sql)) {
      val options = config.sink
      val sql = options.createSql match {
        case Some(ddl) =>
          if (options.formatVersion.nonEmpty || options.mergeMode.nonEmpty || options.partitionBy.nonEmpty) {
            log.warn("sink.createSql controls PARTITIONED BY, format-version and write.merge.mode")
          }
          SqlValidation.renderCreate(spark, ddl, source, sink)
        case None => autoCreateSql(sink, fields, options)
      }
      createWithSpark(spark, options, sql, sink, checkpoint, validateTarget)
    }

    // Check the catalog's actual schema, including when another writer won the create.
    val target = Spark3Util.loadIcebergTable(spark, sink.sql)
    target.refresh()
    val change = target.newTransaction()
    validateTarget(change)
    checkpoint.bind(sink.sql, target.uuid())
    if (!target.schema().sameSchema(change.table().schema())) {
      change.commitTransaction()
      spark.catalog.refreshTable(sink.sql)
    }
  }

  private def autoCreateSql(sink: TableRef, fields: StructType, options: Sink): String = {
    val partitions = Option.when(options.partitionBy.nonEmpty) {
      s"PARTITIONED BY (${options.partitionBy.mkString(", ")})"
    }
    val properties = Seq(
      options.icebergFormatVersion.map(version => s"'${TableProperties.FORMAT_VERSION}' = '$version'"),
      options.icebergMergeMode.map(mode => s"'${TableProperties.MERGE_MODE}' = '$mode'")
    ).flatten
    val settings = Option.when(properties.nonEmpty)(s"TBLPROPERTIES (${properties.mkString(", ")})")
    val create = s"CREATE TABLE ${sink.sql} (${fields.toDDL}) USING iceberg"
    (Seq(create) ++ partitions ++ settings).mkString("\n")
  }

  private def createWithSpark(spark: SparkSession, options: Sink, sql: String, sink: TableRef,
                              checkpoint: Checkpoint, validate: Transaction => Unit): Unit = {
    val setting = if (options.createSql.isDefined) "sink.createSql"
      else if (options.partitionBy.nonEmpty) "sink.partitionBy"
      else "automatic sink schema"
    val (create, schema, spec) = SqlValidation.checking(setting) {
      val command = SqlValidation.analyzeCreate(spark, sql, sink)
      val fields = SparkSchemaUtil.convert(command.tableSchema)
      (command, fields, Spark3Util.toPartitionSpec(fields, command.partitioning.toArray))
    }
    // Give the MERGE analyzer Iceberg's row-level capabilities without touching the catalog.
    val metadata = TableMetadata.newTableMetadata(schema, spec, "memory://preview", java.util.Collections.emptyMap())
    val preview = new BaseTable(new StaticTableOperations(metadata, new InMemoryFileIO()), sink.sql)
    validate(preview.newTransaction())
    val sorted = options.sortOrder.nonEmpty
    if (sorted) {
      SqlValidation.checking("sink.sortOrder") {
        val sort = SortOrder.builderFor(schema)
        ExtendedParser.parseSortOrder(spark, options.sortOrder.mkString(", ")).asScala.foreach { field =>
          sort.sortBy(field.term(), field.direction(), field.nullOrder())
        }
        sort.build()
      }
    }
    checkpoint.beforeCreate(sink.sql)

    try {
      if (sorted && create.ignoreIfExists) {
        // Spark reports a successful no-op for IF NOT EXISTS. Ask its CREATE command to
        // signal a collision so we never apply our ALTER to a concurrent creator's table.
        spark.sessionState.executePlan(create.copy(ignoreIfExists = false)).commandExecuted
      } else {
        spark.sql(sql)
      }
    } catch {
      case _: TableAlreadyExistsException => return
    }

    if (sorted) {
      val alter = s"ALTER TABLE ${sink.sql} WRITE ORDERED BY ${options.sortOrder.mkString(", ")}"
      try spark.sql(alter)
      catch {
        case NonFatal(e) => throw new IllegalStateException(
          s"Created ${sink.sql} but could not set its write order. Before restarting, run $alter", e)
      }
    }
  }
}
