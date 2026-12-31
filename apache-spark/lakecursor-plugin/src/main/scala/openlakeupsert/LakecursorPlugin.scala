package openlakeupsert

import io.transductive.lakecursor.LakecursorSpark

final class LakecursorPlugin extends ReportingPlugin {
  override val name = "lakecursor-iceberg"

  override def prepare(lc: Lakecursor, queryName: String, source: String): Reporting = {
    val settings = new LakecursorSpark.Config(lc.endpoint, queryName, source, lc.dataset.orNull, lc.reportCheckpoints)
    Reporting(queryName, spark => LakecursorSpark.watch(spark, settings))
  }
}
