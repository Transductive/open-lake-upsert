lazy val streamingUpsert = project.in(file("apache-spark/streaming-upsert"))
lazy val microbatchUpsert = project.in(file("duckdb/microbatch-upsert"))

// Build explicitly. The default aggregate must never resolve the optional SDK.
lazy val lakecursorPlugin = project.in(file("apache-spark/lakecursor-plugin"))
  .dependsOn(streamingUpsert)
  .settings(pluginSettings)

lazy val deltaLakecursorPlugin = project.in(file("apache-spark/delta-lakecursor-plugin"))
  .dependsOn(streamingUpsert)
  .settings(pluginSettings)

lazy val pluginSettings = Seq(
  scalaVersion := (streamingUpsert / scalaVersion).value,
  version := (streamingUpsert / version).value,
  libraryDependencies := (streamingUpsert / libraryDependencies).value,
  Test / unmanagedSourceDirectories += (LocalRootProject / baseDirectory).value / "apache-spark" / "lakecursor-test",
  Test / fork := true,
  Test / javaOptions := (streamingUpsert / Test / javaOptions).value
)

lazy val root = project.in(file("."))
  .aggregate(streamingUpsert, microbatchUpsert)
  .settings(
    publish / skip := true,
    LakecursorBuild.sdk := LakecursorBuild.download(target.value)
  )
