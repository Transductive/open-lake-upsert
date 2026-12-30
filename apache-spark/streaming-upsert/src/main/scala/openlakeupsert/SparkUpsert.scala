package openlakeupsert

import java.util.UUID
import org.apache.iceberg.spark.Spark3Util
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.streaming.{StreamingQuery, StreamingQueryException, Trigger}
import org.slf4j.LoggerFactory

object SparkUpsert {
  private val sqlLog = LoggerFactory.getLogger("openlakeupsert.sql")

  private class ColumnsAdded extends IllegalStateException(
    "Source columns added. Restart the stream from its checkpoint to refresh the projection")

  private val defaults = Map(
    "streaming-skip-overwrite-snapshots" -> "true",
    "streaming-skip-delete-snapshots" -> "true"
  )

  def run(spark: SparkSession, config: Config): Unit = {
    var restart = true
    while (restart) {
      restart = false
      try start(spark, config).awaitTermination()
      catch {
        case failure: StreamingQueryException if config.sink.evolveSchema =>
          var cause: Throwable = failure
          while (cause.getCause != null) cause = cause.getCause
          if (!cause.isInstanceOf[ColumnsAdded]) throw failure
          spark.catalog.refreshTable(config.source.table)
          restart = true
      }
    }
  }

  def start(spark: SparkSession, config: Config): StreamingQuery = {
    config.validate()
    SqlValidation.validate(spark, config)
    val source = IcebergTables.resolve(spark, config.source.table)
    val table = Spark3Util.loadIcebergTable(spark, source.sql)
    table.refresh()
    val schema = table.schema()
    val trigger = config.stream.trigger match {
      case "availableNow" => Trigger.AvailableNow()
      case interval => Trigger.ProcessingTime(interval)
    }
    val input = spark.readStream.options(defaults ++ config.source.options).table(source.sql)
    val sink = IcebergTables.prepare(spark, config, source, schema)
    val writer = new BatchWriter(config, input.columns.toSeq, sink.sql)

    input.writeStream
      .trigger(trigger)
      .option("checkpointLocation", config.stream.checkpoint)
      .foreachBatch { (batch: DataFrame, batchId: Long) =>
        // The stream projection is fixed at analysis time. Never checkpoint a stale projection.
        table.refresh()
        val current = table.schema()
        if (!current.sameSchema(schema)) {
          if (current.columns().size() > schema.columns().size() && current.columns().containsAll(schema.columns())) {
            throw new ColumnsAdded
          }
          throw new IllegalStateException("Source schema changed beyond top-level additions. Review the sink mapping")
        }
        writer.upsert(batch, batchId)
      }
      .start()
  }

  // Each query has a fixed projection. A schema restart creates a new writer.
  private[openlakeupsert] final class BatchWriter(config: Config, columns: Seq[String], sink: String)
      extends Serializable {
    private val suffix = UUID.randomUUID().toString.replace("-", "")
    private val input = "raw_batch_" + suffix
    private val output = "deduped_batch_" + suffix
    private val sql = BatchSql.generate(config, columns, sink, input, output)

    def upsert(batch: DataFrame, batchId: Long): Unit = {
      val spark = batch.sparkSession
      batch.createTempView(input)
      try {
        sqlLog.info("Batch {} deduplication for {}\n{}", Long.box(batchId), sink, sql.dedupe)
        spark.sql(sql.dedupe)
        try {
          sqlLog.info("Batch {} merge for {}\n{}", Long.box(batchId), sink, sql.merge)
          spark.sql(sql.merge)
        } finally spark.catalog.dropTempView(output)
      } finally spark.catalog.dropTempView(input)
    }
  }
}
