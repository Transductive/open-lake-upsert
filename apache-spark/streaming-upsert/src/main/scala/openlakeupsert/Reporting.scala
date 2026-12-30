package openlakeupsert

import java.util.{ServiceLoader, UUID}
import java.util.concurrent.{CompletableFuture, TimeUnit, TimeoutException}
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.streaming.{DataStreamWriter, StreamingQueryListener}
import org.apache.spark.sql.streaming.StreamingQueryListener._
import org.slf4j.LoggerFactory
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

/** Validate settings before sink DDL. Attach the listener only when the query is ready. */
private[openlakeupsert] trait ReportingPlugin {
  def name: String
  def prepare(config: Config, source: TableRef, sink: TableRef): Reporting
}

private[openlakeupsert] object Reporting {
  def prepare(config: Config, source: TableRef, sink: TableRef): Option[Reporting] =
    Option.when(config.lakecursor.enabled) {
      // Spark exposes --jars through the driver's thread context class loader.
      val plugins = ServiceLoader.load(classOf[ReportingPlugin]).iterator().asScala
      val plugin = plugins.find(_.name == "lakecursor").getOrElse {
        throw new IllegalArgumentException(
          "lakecursor.enabled requires the Lakecursor plugin. Add --jars open-lake-upsert-lakecursor.jar " +
            "to spark-submit or build the Docker image with --target lakecursor.")
      }
      plugin.prepare(config, source, sink)
    }
}

private[openlakeupsert] final case class Reporting(queryName: String, watch: SparkSession => AutoCloseable) {
  private val log = LoggerFactory.getLogger(getClass)

  def start(spark: SparkSession, stream: DataStreamWriter[Row]): PipelineRunner.QueryRun = {
    val reader = watch(spark)
    // Spark delivers progress and termination asynchronously, even after awaitTermination returns.
    // Register last so the plugin can enqueue the final batch before we close it.
    val terminated = new CompletableFuture[Void]()
    val cleanup = new StreamingQueryListener {
      @volatile private var run: UUID = _
      override def onQueryStarted(event: QueryStartedEvent): Unit =
        if (queryName == event.name && run == null) run = event.runId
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
      val query = stream.queryName(queryName).start()
      PipelineRunner.QueryRun(query, () => {
        // The CLI must give the worker time to drain before stopping Spark or starting a new run.
        try drained.get(4, TimeUnit.SECONDS)
        catch {
          case _: TimeoutException =>
            terminated.complete(null)
            log.warn(s"Timed out draining reports for $queryName")
          case _: InterruptedException => Thread.currentThread().interrupt()
          case NonFatal(e) => log.warn(s"Could not close the reporting listener for $queryName", e)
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
