package openlakeupsert

import java.util.UUID
import org.apache.iceberg.Schema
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
    PipelineRunner.run(config.stream.maxRestarts)(progress => start(spark, config, progress))

  def start(spark: SparkSession, config: Config): StreamingQuery =
    start(spark, config, new PipelineRunner.RunProgress)

  // The parser consults the thread's active SQLConf. Scope it to the same session
  // that will execute the generated DDL, including when callers use newSession().
  private def start(spark: SparkSession, config: Config, progress: PipelineRunner.RunProgress): StreamingQuery = spark.withActive {
    config.validate()
    val mapping = SqlValidation.validate(spark, config)
    val source = IcebergTables.resolve(spark, config.source.table)
    val initial = IcebergTables.refresh(spark, source)
    val sourceId = initial.uuid
    val sourceSchema = initial.icebergSchema
    val schema = initial.schema
    val trigger = config.stream.trigger match {
      case "availableNow" => Trigger.AvailableNow()
      case interval => Trigger.ProcessingTime(interval)
    }
    val input = spark.readStream.options(defaults ++ config.source.options).table(source.sql)
    require(DataType.equalsIgnoreNullability(input.schema, schema),
      "Stream projection differs from the refreshed source schema")
    val sink = config.sink.table.map(IcebergTables.resolve(spark, _)).getOrElse(source.defaultSink)
    val writer = new BatchWriter(config, input.columns.toSeq, sink.sql, mapping)
    val projected = SqlValidation.checking("dedupe.sql")(writer.projectedSchema(spark, schema))
    val sinkId = IcebergTables.prepare(spark, config, source, initial, sink, projected, mapping.written, target =>
      writer.verify(spark, input.schema, sink, target))

    input.writeStream
      .trigger(trigger)
      .option("checkpointLocation", config.stream.checkpoint)
      .foreachBatch { (batch: DataFrame, batchId: Long) =>
        progress.batch(batchId) {
          // The stream projection is fixed at analysis time. Never checkpoint a stale projection.
          val current = IcebergTables.refresh(batch.sparkSession, source)
          require(sourceId == current.uuid, s"Source ${source.sql} was replaced during streaming")
          validateProjection(sourceSchema, current.icebergSchema, config.sink.evolveSchema)
          writer.upsert(batch, batchId, () =>
            IcebergTables.checkSink(batch.sparkSession, sink, sourceId, sinkId,
              config.stream.dropCheckpointWhenSinkRecreated))
        }
      }
      .start()
  }

  private[openlakeupsert] def validateProjection(expected: Schema, current: Schema, evolve: Boolean): Unit = {
    val added = IcebergTables.addedColumns(expected, current)
    if (added.nonEmpty) {
      if (!evolve) throw new IllegalStateException(
        s"Source columns added (${added.mkString(", ")}). Enable sink.evolveSchema before restarting")
      throw new RetryableCondition.ColumnsAdded(added)
    }
  }

  // Each query has a fixed projection. A schema restart creates a new writer.
  private[openlakeupsert] final class BatchWriter(config: Config, columns: Seq[String], sink: String,
                                                  mapping: SqlValidation.Mapping)
      extends Serializable {
    def this(config: Config, columns: Seq[String], sink: String) =
      this(config, columns, sink, SqlValidation.preview(config))

    private val suffix = UUID.randomUUID().toString.replace("-", "")
    private val input = "raw_batch_" + suffix
    private val output = "deduped_batch_" + suffix
    private val sql = BatchSql.build(config, columns, sink, input, output, mapping)

    def projectedSchema(spark: SparkSession, schema: StructType): StructType = mapping.projected match {
      case None => schema
      case Some(names) =>
        val empty = spark.createDataFrame(java.util.Collections.emptyList[org.apache.spark.sql.Row](), schema)
        withDeduped(empty) {
          // Only user-selected fields belong to the sink. Exclude the soft-delete helper.
          val result = spark.table(output).schema
          val fields = if (config.merge.softDelete.isDefined) result.fields.dropRight(1) else result.fields
          val sameName = spark.sessionState.conf.resolver
          require(fields.length == names.size && fields.zip(names).forall { case (f, n) => sameName(f.name, n) },
            "Specify each output column explicitly and give computed columns an alias")
          StructType(fields)
        }
    }

    def verify(spark: SparkSession, schema: StructType, ref: TableRef, target: Option[StructType]): Unit = {
      val empty = spark.createDataFrame(java.util.Collections.emptyList[org.apache.spark.sql.Row](), schema)
      withDeduped(empty) {
        SqlValidation.analyzeMerge(spark, sql.merge, ref, target)
      }
    }

    def upsert(batch: DataFrame, batchId: Long, beforeMerge: () => Unit = () => ()): Unit = {
      sqlLog.info("Batch {} deduplication for {}\n{}", Long.box(batchId), sink, sql.dedupe)
      withDeduped(batch) {
        beforeMerge()
        sqlLog.info("Batch {} merge for {}\n{}", Long.box(batchId), sink, sql.merge)
        batch.sparkSession.sql(sql.merge)
        ()
      }
    }

    private def withDeduped[A](batch: DataFrame)(run: => A): A = {
      val spark = batch.sparkSession
      batch.createTempView(input)
      try {
        spark.sql(sql.dedupe)
        try run finally spark.catalog.dropTempView(output)
      } finally spark.catalog.dropTempView(input)
    }
  }
}
