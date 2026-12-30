package openlakeupsert

import java.util.UUID
import org.apache.iceberg.{RowLevelOperationMode, Schema, SchemaParser, TableProperties}
import org.apache.iceberg.spark.{Spark3Util, SparkSchemaUtil}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.plans.logical.{CreateTable, SetWriteDistributionAndOrdering, SortOrderParserUtil}
import org.apache.spark.sql.connector.catalog.{Table, TableCatalog, TableInfo}
import org.apache.spark.sql.types.StructType
import scala.jdk.CollectionConverters._

private[openlakeupsert] object IcebergTables extends SparkTables {
  override val provider = "iceberg"
  override val readOptions = Map(
    "streaming-skip-overwrite-snapshots" -> "true",
    "streaming-skip-delete-snapshots" -> "true"
  )

  final class TableState(table: Table) extends TableSnapshot {
    override val provider = IcebergTables.provider
    override def checkpointSchema: String = SchemaParser.toJson(icebergSchema)
    override def savedProjection(json: String): SourceProjection = {
      val saved = SchemaParser.fromJson(json)
      SourceProjection(SparkSchemaUtil.convert(saved), fieldIds(saved))
    }
    override def warnConversions(sink: TableRef, fields: StructType): Unit =
      SinkSchema.warnConversions(sink, icebergSchema, fields)

    val uuid: UUID = UUID.fromString(table.id())
    def cacheByDefault: Boolean = {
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

  override protected def validateStorage(sink: TableRef, fields: StructType): Unit =
    SinkSchema.checkStorageTypes(sink, fields)

  override protected def validateCreate(sink: TableRef, create: CreateTable): Unit = {
    Spark3Util.toPartitionSpec(SparkSchemaUtil.convert(create.tableSchema), create.partitioning.toArray)
    ()
  }

  def analyzeSort(spark: SparkSession, sql: String, schema: StructType): Unit = {
    spark.sessionState.sqlParser.parsePlan(sql) match {
      case order: SetWriteDistributionAndOrdering if order.sortOrder.nonEmpty =>
        new SortOrderParserUtil().collectSortOrder(SparkSchemaUtil.convert(schema), order.sortOrder)
        ()
      case _ => throw new IllegalArgumentException("Expected a WRITE ORDERED BY clause")
    }
  }
}
