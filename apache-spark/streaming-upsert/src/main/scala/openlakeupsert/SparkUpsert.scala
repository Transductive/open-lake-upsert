package openlakeupsert

import java.util.UUID
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}
import org.apache.spark.sql.types.{DataType, StructType}
import org.slf4j.LoggerFactory

object SparkUpsert {
  private val sqlLog = LoggerFactory.getLogger("openlakeupsert.sql")

  private val defaults = Map(
    "streaming-skip-overwrite-snapshots" -> "true",
    "streaming-skip-delete-snapshots" -> "true"
  )

  def run(spark: SparkSession, config: Config): Unit =
    PipelineRunner.run(config.stream.maxRestarts)(start(spark, config))

  def start(spark: SparkSession, config: Config): StreamingQuery = {
    config.validate()
    SqlValidation.validate(spark, config)
    val source = IcebergTables.resolve(spark, config.source.table)
    val initial = IcebergTables.refresh(spark, source)
    val schema = initial.schema
    val trigger = config.stream.trigger match {
      case "availableNow" => Trigger.AvailableNow()
      case interval => Trigger.ProcessingTime(interval)
    }
    val input = spark.readStream.options(defaults ++ config.source.options).table(source.sql)
    require(DataType.equalsIgnoreNullability(input.schema, schema),
      "Stream projection differs from the refreshed source schema")
    val sink = config.sink.table.map(IcebergTables.resolve(spark, _)).getOrElse(source.defaultSink)
    val writer = new BatchWriter(config, input.columns.toSeq, sink.sql)
    IcebergTables.prepare(spark, config, source, schema, sink, target =>
      writer.verify(spark, input.schema, sink, target))

    input.writeStream
      .trigger(trigger)
      .option("checkpointLocation", config.stream.checkpoint)
      .foreachBatch { (batch: DataFrame, batchId: Long) =>
        // The stream projection is fixed at analysis time. Never checkpoint a stale projection.
        val current = IcebergTables.refresh(batch.sparkSession, source)
        require(initial.uuid == current.uuid, s"Source ${source.sql} was replaced during streaming")
        validateProjection(schema, current.schema, config.sink.evolveSchema)
        writer.upsert(batch, batchId)
      }
      .start()
  }

  private[openlakeupsert] def validateProjection(expected: StructType, current: StructType, evolve: Boolean): Unit = {
    if (expected != current) {
      val added = current.fieldNames.diff(expected.fieldNames)
      if (added.isEmpty || !expected.forall(current.contains)) {
        throw new IllegalStateException("Source schema changed beyond top-level additions. Review the sink mapping")
      }
      if (!evolve) throw new IllegalStateException(
        s"Source columns added (${added.mkString(", ")}). Enable sink.evolveSchema or update the sink before restarting")
      throw new RetryableCondition.ColumnsAdded(added.toSeq)
    }
  }

  // Each query has a fixed projection. A schema restart creates a new writer.
  private[openlakeupsert] final class BatchWriter(config: Config, columns: Seq[String], sink: String)
      extends Serializable {
    private val suffix = UUID.randomUUID().toString.replace("-", "")
    private val input = "raw_batch_" + suffix
    private val output = "deduped_batch_" + suffix
    private val sql = BatchSql.generate(config, columns, sink, input, output)

    def verify(spark: SparkSession, schema: StructType, ref: TableRef, target: Option[StructType]): Unit = {
      val empty = spark.createDataFrame(java.util.Collections.emptyList[org.apache.spark.sql.Row](), schema)
      withDeduped(empty) {
        SqlValidation.analyzeMerge(spark, sql.merge, ref, target)
      }
    }

    def upsert(batch: DataFrame, batchId: Long): Unit = {
      sqlLog.info("Batch {} deduplication for {}\n{}", Long.box(batchId), sink, sql.dedupe)
      withDeduped(batch) {
        sqlLog.info("Batch {} merge for {}\n{}", Long.box(batchId), sink, sql.merge)
        batch.sparkSession.sql(sql.merge)
        ()
      }
    }

    private def withDeduped(batch: DataFrame)(run: => Unit): Unit = {
      val spark = batch.sparkSession
      batch.createTempView(input)
      try {
        spark.sql(sql.dedupe)
        try run finally spark.catalog.dropTempView(output)
      } finally spark.catalog.dropTempView(input)
    }
  }
}
