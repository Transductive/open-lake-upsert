name := "open-lake-upsert"
version := "0.1.0-SNAPSHOT"
scalaVersion := "2.13.17"

val sparkVersion = "4.1.4"
val sparkLine = sparkVersion.split('.').take(2).mkString(".")
val icebergSparkRuntime = s"iceberg-spark-runtime-$sparkLine"
val icebergVersion = "1.12.0"
val jacksonVersion = "2.21.2"

Compile / unmanagedSourceDirectories +=
  baseDirectory.value.getParentFile.getParentFile / "shared" / "src" / "main" / "scala"

// The release SDK contains multiple engines. Use only the matching Iceberg reader.
val lakecursorVersion = "0.0.3"
val lakecursorReader = taskKey[File]("Resolve the Lakecursor Spark Iceberg reader")
lakecursorReader := {
  val name = s"lakecursor-spark-iceberg-${sparkLine}_${scalaBinaryVersion.value}-$lakecursorVersion.jar"
  val reader = target.value / "lakecursor" / name
  if (!reader.isFile) IO.withTemporaryDirectory { tmp =>
    val sdk = tmp / "lakecursor-sdk-v1.tar.gz"
    val release = s"https://github.com/Transductive/lakecursor/releases/download/v$lakecursorVersion"
    val stream = url(s"$release/${sdk.getName}").openStream()
    try IO.transfer(stream, sdk) finally stream.close()
    val digest = java.security.MessageDigest.getInstance("SHA-256").digest(IO.readBytes(sdk))
    require(java.util.HexFormat.of.formatHex(digest) == "bb0f36d7fab503e8aec8897aedd607a2d1e03c61b28b4c091914cfd9041a0105",
      "Lakecursor SDK checksum mismatch")
    val extract = scala.sys.process.Process(Seq("tar", "-xzf", sdk.getName, name), tmp)
    require(extract.! == 0, s"Could not extract $name from the Lakecursor SDK")
    IO.move(tmp / name, reader)
  }
  reader
}
Compile / unmanagedJars += Attributed.blank(lakecursorReader.value)

// Keep spark-submit self-contained, including the reader's license, notice and version metadata.
Compile / packageBin / mappings ++= {
  val reader = lakecursorReader.value
  val out = reader.getParentFile / reader.base
  IO.unzip(reader, out).toSeq.pair(Path.relativeTo(out)).filterNot(_._2 == "META-INF/MANIFEST.MF")
}

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-sql" % sparkVersion % Provided,
  "org.apache.iceberg" %% icebergSparkRuntime % icebergVersion % Provided,
  "com.fasterxml.jackson.module" %% "jackson-module-scala" % jacksonVersion % Provided,
  "com.fasterxml.jackson.dataformat" % "jackson-dataformat-yaml" % jacksonVersion,
  "org.scalameta" %% "munit" % "1.2.0" % Test
)

// Let the container build verify the actual runtime JARs against the compile-time versions.
val stageBasis = taskKey[File]("Stage the application and its expected Basis runtime")
stageBasis := {
  val stage = target.value / "basis"
  val binary = scalaBinaryVersion.value
  IO.copyFile((Compile / packageBin).value, stage / "open-lake-upsert.jar")
  IO.writeLines(stage / "required-jars", Seq(
    s"spark-sql_$binary-$sparkVersion.jar",
    s"scala-library-${scalaVersion.value}.jar",
    s"jackson-module-scala_$binary-$jacksonVersion.jar",
    s"jackson-dataformat-yaml-$jacksonVersion.jar",
    s"${icebergSparkRuntime}_$binary-$icebergVersion.jar",
    s"iceberg-aws-bundle-$icebergVersion.jar"
  ))
  stage
}

Test / fork := true
Test / parallelExecution := false
Test / javaOptions ++= Seq(
  "-Xmx2g",
  "-XX:ActiveProcessorCount=4",
  "--add-opens=java.base/java.nio=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED"
)
