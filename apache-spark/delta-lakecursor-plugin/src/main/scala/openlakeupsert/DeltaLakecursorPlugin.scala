package openlakeupsert

import io.transductive.lakecursor.LakecursorDeltaSpark

final class DeltaLakecursorPlugin extends ReportingPlugin {
  override val name = "lakecursor-delta"

  override def prepare(lc: Lakecursor, queryName: String, source: String): Reporting = {
    val settings = new LakecursorDeltaSpark.Config(lc.endpoint, queryName, source, lc.dataset.orNull, lc.reportCheckpoints)
    Reporting(queryName, spark => LakecursorDeltaSpark.watch(spark, settings))
  }
}
