package openlakeupsert

import org.apache.iceberg.{PartitionSpec, Schema, TableProperties}
import org.apache.iceberg.exceptions.AlreadyExistsException
import org.apache.iceberg.spark.{Spark3Util, SparkSchemaUtil}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.connector.catalog.Identifier
import org.apache.spark.sql.types.{ByteType, DataType, DecimalType, IntegerType, LongType, ShortType, TimestampNTZType, TimestampType}
import org.slf4j.LoggerFactory

import scala.jdk.CollectionConverters._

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

  def prepare(spark: SparkSession, config: Config, source: TableRef, schema: Schema): TableRef = {
    val sink = config.sink.table.map(resolve(spark, _)).getOrElse(source.defaultSink)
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
    if (!spark.catalog.tableExists(sink.sql)) {
      checkpoint.beforeCreate(sink.sql)
      // Pass both settings in the create request to preserve a concurrent creator's choices.
      val properties = Seq(
        config.sink.icebergFormatVersion.map(TableProperties.FORMAT_VERSION -> _),
        config.sink.icebergMergeMode.map(TableProperties.MERGE_MODE -> _)
      ).flatten.toMap
      config.sink.createSql match {
        case Some(ddl) =>
          if (properties.nonEmpty) {
            log.warn(s"sink.createSql takes precedence. Set ${properties.keys.mkString(", ")} in the DDL's TBLPROPERTIES.")
          }
          spark.sql(ddl.replace("{{sink}}", sink.sql).replace("{{source}}", source.sql))
        case None =>
          val catalog = Spark3Util.loadIcebergCatalog(spark, sink.catalog)
          val identifier = Spark3Util.identifierToTableIdentifier(sink.id)
          try catalog.createTable(identifier, schema, PartitionSpec.unpartitioned(), properties.asJava)
          catch {
            // Another writer may have created the table after the existence check.
            case _: AlreadyExistsException => ()
          }
      }
    }

    val target = Spark3Util.loadIcebergTable(spark, sink.sql)
    target.refresh()
    val existing = SparkSchemaUtil.convert(target.schema())
    val missingKeys = merge.primaryKeys.filterNot(existing.fieldNames.contains)
    require(missingKeys.isEmpty, s"Missing primary key columns in ${sink.sql}: ${missingKeys.mkString(", ")}")
    val required = if (merge.sql.isDefined) merge.primaryKeys else fields.fieldNames.toSeq
    required.filter(existing.fieldNames.contains).foreach { name =>
      require(DataType.equalsIgnoreNullability(fields(name).dataType, existing(name).dataType),
        s"Incompatible column '$name' in ${sink.sql}")
    }

    val additions = schema.columns().asScala.filterNot(field => existing.fieldNames.contains(field.name()))
    val missing = required.filterNot(existing.fieldNames.contains)
    require(missing.isEmpty || config.sink.evolveSchema,
      s"Missing columns in ${sink.sql}: ${missing.mkString(", ")}. Enable sink.evolveSchema or supply a custom merge")
    checkpoint.bind(sink.sql, target.uuid())
    if (config.sink.evolveSchema && additions.nonEmpty) {
      val update = target.updateSchema()
      additions.foreach(field => update.addColumn(null, field.name(), field.`type`(), field.doc()))
      update.commit()
      spark.catalog.refreshTable(sink.sql)
    }
    sink
  }
}
