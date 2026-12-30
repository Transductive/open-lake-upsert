package openlakeupsert

import io.transductive.lakecursor.LakecursorSpark
import java.util.UUID
import java.util.concurrent.{CompletableFuture, TimeUnit, TimeoutException}
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.streaming.{DataStreamWriter, StreamingQueryListener}
import org.apache.spark.sql.streaming.StreamingQueryListener._
import org.slf4j.LoggerFactory
import scala.util.control.NonFatal

private[openlakeupsert] object LakecursorReporting {
  private val log = LoggerFactory.getLogger(getClass)

  // Construct the SDK config before sink DDL. Observe the very same catalog table read by Spark.
  def settings(config: Lakecursor, source: TableRef, sink: TableRef): Option[LakecursorSpark.Config] =
    Option.when(config.enabled) {
      new LakecursorSpark.Config(config.endpoint, config.queryName.getOrElse(sink.parts.mkString(".")),
        source.sql, config.dataset.getOrElse(source.parts.mkString(".")), config.reportCheckpoints)
    }

  def start(spark: SparkSession, settings: LakecursorSpark.Config, stream: DataStreamWriter[Row]): PipelineRunner.QueryRun = {
    val reader = LakecursorSpark.watch(spark, settings)
    // Spark delivers progress and termination asynchronously, even after awaitTermination returns.
    // Register last so the SDK can enqueue the final batch before we drain its reporting worker.
    val terminated = new CompletableFuture[Void]()
    val cleanup = new StreamingQueryListener {
      @volatile private var run: UUID = _
      override def onQueryStarted(event: QueryStartedEvent): Unit =
        if (settings.queryName == event.name && run == null) run = event.runId
      override def onQueryProgress(event: QueryProgressEvent): Unit = ()
      override def onQueryTerminated(event: QueryTerminatedEvent): Unit =
        if (event.runId == run) terminated.complete(null)
    }
    val drained = terminated.thenRunAsync(() => {
      spark.streams.removeListener(cleanup)
      reader.close()
    })
    try {
      spark.streams.addListener(cleanup)
      val query = stream.queryName(settings.queryName).start()
      PipelineRunner.QueryRun(query, () => {
        // The CLI must give the worker time to drain before stopping Spark or starting a new run.
        try drained.get(4, TimeUnit.SECONDS)
        catch {
          case _: TimeoutException =>
            terminated.complete(null)
            log.warn("Timed out draining Lakecursor reports")
          case _: InterruptedException => Thread.currentThread().interrupt()
          case NonFatal(e) => log.warn("Could not close the Lakecursor listener", e)
        }
      })
    } catch {
      case failure: Throwable =>
        spark.streams.removeListener(cleanup)
        reader.close()
        throw failure
    }
  }
}
