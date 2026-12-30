package openlakeupsert

import java.nio.file.Paths

object DuckDbUpsert {
  def main(args: Array[String]): Unit = {
    require(args.length == 1, "Usage: duckdb-microbatch-upsert <pipeline.yaml>")
    val config = Config.load(Paths.get(args(0)))
    require(config.engine == "duckdb", s"Expected engine 'duckdb', got '${config.engine}'")
    run(config)
  }

  def run(config: Config): Unit =
    throw new UnsupportedOperationException("DuckDB is experimental and has no execution backend yet")
}
