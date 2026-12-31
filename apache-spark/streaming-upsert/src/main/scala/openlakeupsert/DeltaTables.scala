package openlakeupsert

import java.util.UUID
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException
import org.apache.spark.sql.catalyst.plans.logical.CreateTable
import org.apache.spark.sql.types.{DataType, StructType}

private[openlakeupsert] object DeltaTables extends SparkTables {
  override val provider = "delta"
  override val readOptions = Map("readChangeFeed" -> "true")

  final class TableState(val uuid: UUID, val schema: StructType, val changeFeed: Boolean,
                         val location: String) extends TableSnapshot {
    override val provider = DeltaTables.provider
    override val cacheByDefault = true
    override def validateSource(source: TableRef): Unit =
      require(changeFeed, s"Delta Change Data Feed must be enabled on ${source.sql} before streaming")
    override def checkpointSchema: String = schema.json
    override def savedProjection(json: String): SourceProjection = DataType.fromJson(json) match {
      case fields: StructType => SourceProjection(fields, Map.empty)
      case _ => throw new IllegalArgumentException("Expected a Spark struct in the Delta checkpoint")
    }
    override lazy val projection: SourceProjection = SourceProjection(schema, Map.empty)
  }

  // DESCRIBE DETAIL exposes the Delta log ID, including through catalog aliases.
  override def refresh(spark: SparkSession, ref: TableRef): TableState = {
    if (!spark.catalog.tableExists(ref.sql)) throw new NoSuchTableException(ref.parts)
    spark.catalog.refreshTable(ref.sql)
    val detail = spark.sql(s"DESCRIBE DETAIL ${ref.sql}").head()
    require(provider.equalsIgnoreCase(detail.getAs[String]("format")), s"Expected a Delta table at ${ref.sql}")
    val properties = detail.getMap[String, String](detail.fieldIndex("properties"))
    val enabled = properties.exists { case (key, value) =>
      key.equalsIgnoreCase("delta.enableChangeDataFeed") && value.equalsIgnoreCase("true")
    }
    new TableState(UUID.fromString(detail.getAs[String]("id")), spark.table(ref.sql).schema, enabled,
      detail.getAs[String]("location"))
  }

  override protected def validateCreate(sink: TableRef, create: CreateTable): Unit =
    require(create.partitioning.forall(_.name() == "identity"),
      "Delta partitionBy requires column names. Iceberg partition transforms are unsupported")
}
