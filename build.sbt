lazy val streamingUpsert = project.in(file("apache-spark/streaming-upsert"))

lazy val root = project.in(file("."))
  .aggregate(streamingUpsert)
  .settings(
    publish / skip := true,
    Compile / packageBin := (streamingUpsert / Compile / packageBin).value
  )
