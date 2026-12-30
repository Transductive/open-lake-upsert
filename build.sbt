lazy val streamingUpsert = project.in(file("apache-spark/streaming-upsert"))
lazy val microbatchUpsert = project.in(file("duckdb/microbatch-upsert"))

lazy val root = project.in(file("."))
  .aggregate(streamingUpsert, microbatchUpsert)
  .settings(publish / skip := true)
