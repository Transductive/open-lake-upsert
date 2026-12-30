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

  final case class QueryRun(query: StreamingQuery, afterTermination: () => Unit = () => ())

  def run(maxRestarts: Int)(start: RunProgress => QueryRun): Unit = {
    val budget = new RestartBudget(maxRestarts)
    var finished = false
    while (!finished) {
      val progress = new RunProgress
      val run = start(progress)
      val query = run.query
      try {
        query.awaitTermination()
        finished = true
      } catch {
        case failure: StreamingQueryException =>
          val attempt = budget.next(failure, progress.hasCommittedBatch)
          log.warn(s"Restarting stream ${query.id} ($attempt/$maxRestarts)", failure)
      } finally run.afterTermination()
    }
  }

  // foreachBatch returns before Spark commits offsets. A later batch ID in the
  // same query confirms the earlier commit, even after a long idle interval.
  final class RunProgress extends Serializable {
    private var completed: Option[Long] = None
    @volatile private var committed = false

    def hasCommittedBatch: Boolean = committed

    def batch(id: Long)(write: => Unit): Unit = {
      if (completed.exists(_ < id)) committed = true
      write
      completed = Some(id)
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
