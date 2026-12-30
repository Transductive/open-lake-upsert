package openlakeupsert

import java.util.UUID
import org.apache.iceberg.spark.Spark3Util
import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.{coalesce, col, count, first, lead, lit, raise_error, row_number, struct, when}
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

  private def field(name: String): Column = col(MergeSql.quote(name))

  private def requireValues(rows: DataFrame, names: Seq[String], message: String): DataFrame = {
    if (names.isEmpty) return rows
    val missing = names.map(name => field(name).isNull).reduce(_ || _)
    rows.filter(when(missing, raise_error(lit(message))).otherwise(lit(true)))
  }

  private def activeRow(rows: DataFrame, marker: SoftDelete): Column = {
    val deleted = field(marker.column).cast("string").isin(marker.values: _*)
    when(!coalesce(deleted, lit(false)), struct(rows.columns.toSeq.map(field): _*))
  }

  private def deduplicate(batch: DataFrame, config: Config, active: String): DataFrame = {
    val merge = config.merge
    val keyed = requireValues(batch, merge.primaryKeys, "Null primary key in upsert batch")
    val rows = if (merge.softDelete.isDefined)
      requireValues(keyed, config.orderBy, "Null soft-delete sequence or event time")
    else keyed

    val byKey = Window.partitionBy(merge.primaryKeys.map(field): _*)
    val rank = "_rank_" + UUID.randomUUID().toString.replace("-", "")
    config.dedupe.sql match {
      case Some(sql) =>
        val result = withView(rows)(name => rows.sparkSession.sql(sql.replace("{{batch}}", name)))
        if (merge.primaryKeys.isEmpty) return result
        val checked = requireValues(result, merge.primaryKeys, "Null primary key after dedupe.sql")
          .withColumn(rank, count(lit(1)).over(byKey))
          .filter(when(col(rank) > 1, raise_error(lit("dedupe.sql returned multiple rows per key"))).otherwise(lit(true)))
          .drop(rank)
        merge.softDelete match {
          case Some(marker) =>
            requireValues(checked, config.orderBy, "Null version after dedupe.sql")
              .withColumn(active, activeRow(checked, marker))
          case None => checked
        }
      case None =>
        val order = config.orderBy.map(field)
        val window = byKey.orderBy(order.map(_.desc_nulls_last): _*)
        val ranked = rows.withColumn(rank, row_number().over(window))
        merge.softDelete match {
          case None => ranked.filter(col(rank) === 1).drop(rank)
          case Some(marker) =>
            // Compute the last active payload before filtering out the other versions.
            val fullKey = window.rowsBetween(Window.unboundedPreceding, Window.unboundedFollowing)
            val version = struct(order: _*)
            val next = rank + "_next"
            ranked.withColumn(active, first(activeRow(rows, marker), ignoreNulls = true).over(fullKey))
              .withColumn(next, lead(version, 1).over(window))
              .filter(when(version === col(next), raise_error(lit("Duplicate soft-delete version. Add a tie-breaker")))
                .otherwise(col(rank) === 1))
              .drop(rank, next)
        }
    }
  }

  private[openlakeupsert] def upsert(batch: DataFrame, config: Config, sink: String): Unit = {
    val active = "_active_" + UUID.randomUUID().toString.replace("-", "")
    val rows = deduplicate(batch, config, active)
    withView(rows) { view =>
      val sql = config.merge.sql match {
        case Some(custom) => custom.replace("{{sink}}", sink).replace("{{batch}}", view)
        case None => MergeSql.generate(config, batch.columns.toSeq, sink, view, active)
      }
      batch.sparkSession.sql(sql)
    }
  }
}
