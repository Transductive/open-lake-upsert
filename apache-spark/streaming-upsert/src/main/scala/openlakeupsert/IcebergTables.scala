package openlakeupsert

import java.util.UUID
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.analysis.{ResolvedIdentifier, TableAlreadyExistsException, UnresolvedIdentifier}
import org.apache.spark.sql.connector.catalog.{Identifier, TableCatalog, TableInfo}
import org.apache.spark.sql.types.{ByteType, DataType, DecimalType, IntegerType, LongType, ShortType, StructField, StructType, TimestampNTZType, TimestampType}
import org.slf4j.LoggerFactory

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

  final case class TableState(uuid: UUID, schema: StructType)

  def refresh(spark: SparkSession, ref: TableRef): TableState = {
    val catalog = spark.sessionState.catalogManager.catalog(ref.catalog) match {
      case catalog: TableCatalog => catalog
      case _ => throw new IllegalArgumentException(s"${ref.catalog} is not a Spark table catalog")
    }
    catalog.invalidateTable(ref.id)
    val table = catalog.loadTable(ref.id)
    require("iceberg".equalsIgnoreCase(table.properties().get(TableCatalog.PROP_PROVIDER)),
      s"Expected an Iceberg table at ${ref.sql}")
    val schema = new TableInfo.Builder().withColumns(table.columns()).build().schema()
    TableState(UUID.fromString(table.id()), schema)
  }

  def prepare(spark: SparkSession, config: Config, source: TableRef, fields: StructType,
              sink: TableRef, verify: Option[StructType] => Unit): Unit = {
    require(!source.sql.equalsIgnoreCase(sink.sql), "Source and sink must be different tables")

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

    def validateTarget(existing: StructType, preview: Boolean): Seq[StructField] = {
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
      val additions = if (!config.sink.evolveSchema) Seq.empty else
        fields.filterNot(field => existing.fieldNames.contains(field.name)).map(_.copy(nullable = true)).toSeq
      val proposed = Option.when(preview || additions.nonEmpty)(StructType(existing.toSeq ++ additions))
      SqlValidation.checking(s"dedupe / MERGE for ${sink.sql}")(verify(proposed))
      additions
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
      createWithSpark(spark, options, sql, sink, checkpoint, schema => validateTarget(schema, preview = true))
    }

    // Check the catalog's actual schema, including when another writer won the create.
    val target = refresh(spark, sink)
    val additions = validateTarget(target.schema, preview = false)
    checkpoint.bind(sink.sql, target.uuid)
    if (additions.nonEmpty) {
      spark.sql(s"ALTER TABLE ${sink.sql} ADD COLUMNS (${StructType(additions).toDDL})")
      spark.catalog.refreshTable(sink.sql)
      SqlValidation.checking(s"dedupe / MERGE for ${sink.sql}")(verify(None))
    }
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
                              checkpoint: Checkpoint, validate: StructType => Unit): Unit = {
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
      try spark.sql(alter)
      catch {
        case NonFatal(e) => throw new IllegalStateException(
          s"Created ${sink.sql} but could not set its write order. Before restarting, run $alter", e)
      }
    }
  }
}
