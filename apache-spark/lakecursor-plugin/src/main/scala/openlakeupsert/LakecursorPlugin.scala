package openlakeupsert

import io.transductive.lakecursor.LakecursorSpark

final class LakecursorPlugin extends ReportingPlugin {
  override val name = "lakecursor"

  override def prepare(config: Config, source: TableRef, sink: TableRef): Reporting = {
    val lc = config.lakecursor
    val settings = new LakecursorSpark.Config(lc.endpoint, lc.queryName.getOrElse(sink.parts.mkString(".")),
      source.sql, lc.dataset.getOrElse(source.parts.mkString(".")), lc.reportCheckpoints)
    Reporting(settings.queryName, spark => LakecursorSpark.watch(spark, settings))
  }
}
