package openlakeupsert

import java.util.UUID
import org.apache.iceberg.spark.Spark3Util
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.{col, lit, raise_error, row_number, when}
import org.apache.spark.sql.streaming.{StreamingQuery, StreamingQueryException, Trigger}

object SparkUpsert {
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

    input.writeStream
      .trigger(trigger)
      .option("checkpointLocation", config.stream.checkpoint)
      .foreachBatch { (batch: DataFrame, _: Long) =>
        // The stream projection is fixed at analysis time. Never checkpoint a stale projection.
        table.refresh()
        val current = table.schema()
        if (!current.sameSchema(schema)) {
          if (current.columns().size() > schema.columns().size() && current.columns().containsAll(schema.columns())) {
            throw new ColumnsAdded
          }
          throw new IllegalStateException("Source schema changed beyond top-level additions. Review the sink mapping")
        }
        upsert(batch, config, sink.sql)
      }
      .start()
  }

  private def withView[A](rows: DataFrame)(use: String => A): A = {
    val name = "upsert_" + UUID.randomUUID().toString.replace("-", "")
    rows.createTempView(name)
    try use(name)
    finally rows.sparkSession.catalog.dropTempView(name)
  }

  private def deduplicate(batch: DataFrame, config: Config): DataFrame = {
    if (!config.dedupe.enabled) return batch
    config.dedupe.sql match {
      case Some(sql) =>
        withView(batch)(name => batch.sparkSession.sql(sql.replace("{{batch}}", name)))
      case None if config.dedupeOrder.nonEmpty =>
        val keys = config.merge.primaryKeys.map(name => col(MergeSql.quote(name)))
        val order = config.dedupeOrder.map(name => col(MergeSql.quote(name)).desc_nulls_last)
        val window = Window.partitionBy(keys: _*).orderBy(order: _*)
        val rank = "_rank_" + UUID.randomUUID().toString.replace("-", "")
        batch.withColumn(rank, row_number().over(window)).filter(col(rank) === 1).drop(rank)
      case None => batch
    }
  }

  private[openlakeupsert] def upsert(batch: DataFrame, config: Config, sink: String): Unit = {
    val keys = config.merge.primaryKeys
    val checked = if (keys.isEmpty) batch else {
      val hasNull = keys.map(name => col(MergeSql.quote(name)).isNull).reduce(_ || _)
      batch.filter(when(hasNull, raise_error(lit("Null primary key in upsert batch"))).otherwise(lit(true)))
    }
    val rows = deduplicate(checked, config)
    withView(rows) { view =>
      val spark = batch.sparkSession
      config.merge.sql match {
        case Some(sql) =>
          spark.sql(sql.replace("{{sink}}", sink).replace("{{batch}}", view))
        case None =>
          val (sql, args) = MergeSql.generate(config.merge, batch.columns.toSeq, sink, view)
          spark.sql(sql, args)
      }
    }
  }
}
