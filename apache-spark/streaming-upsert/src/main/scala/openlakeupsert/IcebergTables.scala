package openlakeupsert

import org.apache.iceberg.{BaseTable, PartitionSpec, Schema, SortOrder, StaticTableOperations, Table, TableMetadata, TableProperties, Transaction}
import org.apache.iceberg.catalog.Catalog
import org.apache.iceberg.exceptions.AlreadyExistsException
import org.apache.iceberg.inmemory.InMemoryFileIO
import org.apache.iceberg.spark.{ExtendedParser, Spark3Util, SparkSchemaUtil}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.analysis.TableAlreadyExistsException
import org.apache.spark.sql.catalyst.plans.logical.CreateTable
import org.apache.spark.sql.connector.catalog.Identifier
import org.apache.spark.sql.types.{ByteType, DataType, DecimalType, IntegerType, LongType, ShortType, TimestampNTZType, TimestampType}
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
      config.sink.createSql match {
        case Some(ddl) =>
          createWithSpark(spark, config.sink, ddl, source, sink, checkpoint, validateTarget)
          // Check the catalog's actual schema, including when another writer won the create.
        case None =>
          try {
            val create = copySchema(spark, config.sink, schema, sink).createTransaction()
            validateTarget(create)
            checkpoint.beforeCreate(sink.sql)
            create.commitTransaction()
            checkpoint.bind(sink.sql, Spark3Util.loadIcebergTable(spark, sink.sql).uuid())
            return
          } catch {
            case _: AlreadyExistsException => ()
          }
      }
    }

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

  private def createWithSpark(spark: SparkSession, options: Sink, ddl: String, source: TableRef,
                              sink: TableRef, checkpoint: Checkpoint, validate: Transaction => Unit): Unit = {
    if (options.formatVersion.nonEmpty || options.mergeMode.nonEmpty || options.partitionBy.nonEmpty) {
      log.warn("sink.createSql controls PARTITIONED BY, format-version and write.merge.mode")
    }
    val (sql, create) = SqlValidation.analyzeCreate(spark, ddl, source, sink)
    // Give the MERGE analyzer Iceberg's row-level capabilities without touching the catalog.
    val schema = SparkSchemaUtil.convert(create.tableSchema)
    val spec = Spark3Util.toPartitionSpec(schema, create.partitioning.toArray)
    val metadata = TableMetadata.newTableMetadata(schema, spec, "memory://preview", java.util.Collections.emptyMap())
    val preview = new BaseTable(new StaticTableOperations(metadata, new InMemoryFileIO()), sink.sql)
    validate(preview.newTransaction())
    val sorted = sortOrder(spark, options, schema).isDefined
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

  private def sortOrder(spark: SparkSession, options: Sink, schema: Schema): Option[SortOrder] =
    Option.when(options.sortOrder.nonEmpty) {
      SqlValidation.checking("sink.sortOrder") {
        val sort = SortOrder.builderFor(schema)
        ExtendedParser.parseSortOrder(spark, options.sortOrder.mkString(", ")).asScala.foreach { field =>
          sort.sortBy(field.term(), field.direction(), field.nullOrder())
        }
        sort.build()
      }
    }

  private def copySchema(spark: SparkSession, options: Sink, schema: Schema,
                         sink: TableRef): Catalog.TableBuilder = {
    val catalog = Spark3Util.loadIcebergCatalog(spark, sink.catalog)
    val identifier = Spark3Util.identifierToTableIdentifier(sink.id)
    val properties = Seq(
      options.icebergFormatVersion.map(TableProperties.FORMAT_VERSION -> _),
      options.icebergMergeMode.map(TableProperties.MERGE_MODE -> _)
    ).flatten.toMap
    val partitions = if (options.partitionBy.isEmpty) PartitionSpec.unpartitioned()
    else SqlValidation.checking("sink.partitionBy") {
      val clause = options.partitionBy.mkString(", ")
      val plan = spark.sessionState.sqlParser.parsePlan(
        s"CREATE TABLE layout USING iceberg PARTITIONED BY ($clause)")
      plan match {
        case create: CreateTable => Spark3Util.toPartitionSpec(schema, create.partitioning.toArray)
        case _ => throw new IllegalArgumentException("Expected Iceberg partition expressions")
      }
    }
    val table = catalog.buildTable(identifier, schema).withPartitionSpec(partitions).withProperties(properties.asJava)
    sortOrder(spark, options, schema).fold(table)(table.withSortOrder)
  }
}
