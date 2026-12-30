package openlakeupsert

import org.apache.spark.sql.streaming.{StreamingQuery, StreamingQueryException}
import org.slf4j.LoggerFactory

/** Only validation failures explicitly marked here can restart a query. */
private[openlakeupsert] sealed abstract class RetryableCondition(message: String)
    extends IllegalStateException(message)

private[openlakeupsert] object RetryableCondition {
  final class ColumnsAdded(names: Seq[String]) extends RetryableCondition(
    s"Source columns added (${names.mkString(", ")}). Restart from the checkpoint to refresh the projection")

  final class SinkChanged(reason: String) extends RetryableCondition(reason)

  def find(failure: Throwable): Option[RetryableCondition] =
    Iterator.iterate(failure)(_.getCause).takeWhile(_ != null).collectFirst {
      case condition: RetryableCondition => condition
    }
}

private[openlakeupsert] object PipelineRunner {
  private val log = LoggerFactory.getLogger(getClass)

  def run(maxRestarts: Int)(start: => StreamingQuery): Unit = {
    val budget = new RestartBudget(maxRestarts)
    var finished = false
    while (!finished) {
      val query = start
      try {
        query.awaitTermination()
        finished = true
      } catch {
        case failure: StreamingQueryException =>
          // Spark emits progress after a completed trigger. Idle triggers have no addBatch.
          val progressed = query.recentProgress.exists(_.durationMs.containsKey("addBatch"))
          val attempt = budget.next(failure, progressed)
          log.warn(s"Restarting stream ${query.id} ($attempt/$maxRestarts)", failure)
      }
    }
  }

  final class RestartBudget(maxRestarts: Int) {
    private var used = 0

    def next(failure: Throwable, progressed: Boolean): Int = {
      if (RetryableCondition.find(failure).isEmpty) throw failure
      if (progressed) used = 0
      if (used >= maxRestarts) {
        log.error(s"Stream exhausted its $maxRestarts allowed restarts")
        throw failure
      }
      used += 1
      used
    }
  }
}
