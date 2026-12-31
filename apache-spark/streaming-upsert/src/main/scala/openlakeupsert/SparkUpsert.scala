package openlakeupsert

import java.util.UUID
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.streaming.{StreamingQuery, Trigger}
import org.apache.spark.sql.types.{DataType, StructType}
import org.slf4j.LoggerFactory

object SparkUpsert {
  private val sqlLog = LoggerFactory.getLogger("openlakeupsert.sql")

  private def tables(config: Config): SparkTables = if (config.isDelta) DeltaTables else IcebergTables

  def run(spark: SparkSession, config: Config): Unit = {
    PipelineRunner.run(config.stream.maxRestarts)(progress => start(spark, config, progress))
    // foreachBatch writes through the stream's session. Refresh the caller once
    // after the final successful run, outside the batch commit and retry path.
    if (config.stream.trigger == "availableNow") spark.withActive {
      val sink = config.sink.table.getOrElse(tables(config).resolve(spark, config.source.table).defaultSink.sql)
      spark.catalog.refreshTable(sink)
    }
  }

  def start(spark: SparkSession, config: Config): StreamingQuery =
    start(spark, config, new PipelineRunner.RunProgress).query

  // The parser consults the thread's active SQLConf. Scope it to the same session
  // that will execute the generated DDL, including when callers use newSession().
  private def start(spark: SparkSession, config: Config, progress: PipelineRunner.RunProgress): PipelineRunner.QueryRun = spark.withActive {
    config.validate()
    val mapping = SqlValidation.validate(spark, config)
    val backend = tables(config)
    val source = backend.resolve(spark, config.source.table)
    val initial = backend.refresh(spark, source)
    initial.validateSource(source)
    val sourceId = initial.uuid
    val sourceSchema = initial.projection
    val schema = initial.schema
    val trigger = config.stream.trigger match {
      case "availableNow" => Trigger.AvailableNow()
      case interval => Trigger.ProcessingTime(interval)
    }
    val input = spark.readStream.options(backend.readOptions ++ config.source.options).table(source.sql)
    val payload = if (config.isDelta) DeltaChanges.sourceFields(input.schema) else input.schema
    require(DataType.equalsIgnoreNullability(payload, schema),
      "Stream projection differs from the refreshed source schema")
    val sink = config.sink.table.map(backend.resolve(spark, _)).getOrElse(source.defaultSink)
    val reporting = Reporting.prepare(config, source, sink, initial)
    val columns = schema.fieldNames.toSeq
    val resolved = mapping.resolveSource(config, columns)
    val writer = new BatchWriter(resolved, input.schema, sink.sql, mapping)
    val projected = SqlValidation.checking("dedupe.sql")(writer.projectedSchema(spark, schema))
    val sinkId = backend.prepare(spark, resolved, source, initial, sink, projected, mapping, target =>
      writer.verify(spark, input.schema, sink, target))

    val stream = input.writeStream
      .trigger(trigger)
      .option("checkpointLocation", config.stream.checkpoint)
      .foreachBatch { (batch: DataFrame, batchId: Long) =>
        progress.batch(batchId) {
          // The stream projection is fixed at analysis time. Never checkpoint a stale projection.
          val current = backend.refresh(batch.sparkSession, source)
          require(sourceId == current.uuid, s"Source ${source.sql} was replaced during streaming")
          validateProjection(sourceSchema, current.projection, config.sink.evolveSchema)
          writer.upsert(batch, batchId) {
            backend.checkSink(batch.sparkSession, sink, sourceId, sinkId,
              config.stream.dropCheckpointWhenSinkRecreated)
          }
        }
      }
    reporting match {
      case Some(reporter) => reporter.start(spark, stream)
      case None => PipelineRunner.QueryRun(stream.start())
    }
  }

  private[openlakeupsert] def validateProjection(expected: SourceProjection, current: SourceProjection, evolve: Boolean): Unit = {
    val added = expected.addedColumns(current)
    if (added.nonEmpty) {
      if (!evolve) throw new IllegalStateException(
        s"Source columns added (${added.mkString(", ")}). Enable sink.evolveSchema before restarting")
      throw new RetryableCondition.ColumnsAdded(added)
    }
  }

  // Each query has a fixed projection. A schema restart creates a new writer.
  private[openlakeupsert] final class BatchWriter(config: Config, sourceSchema: StructType, sink: String,
                                                  mapping: SqlValidation.Mapping)
      extends Serializable {
    def this(config: Config, schema: StructType, sink: String) =
      this(config, schema, sink, SqlValidation.preview(config))

    private val suffix = UUID.randomUUID().toString.replace("-", "")
    private val input = "raw_batch_" + suffix
    private val output = "deduped_batch_" + suffix
    private val sql = BatchSql.build(config, sourceSchema.fieldNames.toSeq, sink, input, output, mapping, Some(sourceSchema))
    private val cacheSql = s"CACHE LAZY TABLE ${MergeSql.quote(output)}"
    private val uncacheSql = s"UNCACHE TABLE IF EXISTS ${MergeSql.quote(output)}"

    def projectedSchema(spark: SparkSession, schema: StructType): StructType = mapping.projected match {
      case None => schema
      case Some(names) =>
        val empty = spark.createDataFrame(java.util.Collections.emptyList[org.apache.spark.sql.Row](), sourceSchema)
        withDeduped(empty) {
          // Only user-selected fields belong to the sink. Exclude the soft-delete helper.
          val result = spark.table(output).schema
          val fields = if (config.merge.softDelete.isDefined) result.fields.dropRight(1) else result.fields
          val sameName = spark.sessionState.conf.resolver
          require(fields.length == names.size && fields.zip(names).forall { case (f, n) => sameName(f.name, n) },
            "Specify each output column explicitly and give computed columns an alias")
          val projected = StructType(fields)
          config.merge.softDelete.foreach { marker =>
            val actual = mapping.resolve(marker.column, projected.fieldNames.toSeq, "dedupe.sql")
            val expected = sourceSchema(marker.column).dataType
            require(actual.exists(name => projected(name).dataType == expected),
              s"dedupe.sql must preserve soft-delete column '${marker.column}' with type ${expected.sql}")
          }
          if (config.isDelta) DeltaChanges.payload(projected) else projected
        }
    }

    def verify(spark: SparkSession, schema: StructType, ref: TableRef, target: Option[StructType]): Unit = {
      val empty = spark.createDataFrame(java.util.Collections.emptyList[org.apache.spark.sql.Row](), schema)
      withDeduped(empty) {
        SqlValidation.analyzeMerge(spark, sql.merge, ref, target)
      }
    }

    def upsert(batch: DataFrame, batchId: Long)(checkSink: => TableSnapshot): Unit = {
      val spark = batch.sparkSession
      sqlLog.info("Batch {} deduplication for {}\n{}", Long.box(batchId), sink, sql.dedupe)
      withDeduped(batch) {
        // Always check the UUID, including when the cache policy is explicit.
        val target = checkSink
        val cache = config.dedupe.cache.getOrElse(target.cacheByDefault)
        try {
          if (cache) {
            sqlLog.info("Batch {} cache for {}\n{}", Long.box(batchId), sink, cacheSql)
            spark.sql(cacheSql)
          }
          sqlLog.info("Batch {} merge for {}\n{}", Long.box(batchId), sink, sql.merge)
          spark.sql(sql.merge)
          ()
        } finally if (cache) {
          sqlLog.info("Batch {} uncache for {}\n{}", Long.box(batchId), sink, uncacheSql)
          spark.sql(uncacheSql)
        }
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
