lazy val streamingUpsert = project.in(file("apache-spark/streaming-upsert"))
lazy val microbatchUpsert = project.in(file("duckdb/microbatch-upsert"))

// Build explicitly. The default aggregate must never resolve the optional SDK.
lazy val lakecursorPlugin = project.in(file("apache-spark/lakecursor-plugin"))
  .dependsOn(streamingUpsert)
  .settings(
    scalaVersion := (streamingUpsert / scalaVersion).value,
    version := (streamingUpsert / version).value,
    libraryDependencies := (streamingUpsert / libraryDependencies).value,
    Test / fork := true,
    Test / javaOptions := (streamingUpsert / Test / javaOptions).value
  )

lazy val root = project.in(file("."))
  .aggregate(streamingUpsert, microbatchUpsert)
  .settings(publish / skip := true)
