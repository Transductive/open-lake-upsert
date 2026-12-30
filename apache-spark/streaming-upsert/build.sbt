name := "open-lake-upsert"
version := "0.1.0-SNAPSHOT"
scalaVersion := "2.13.17"

val sparkVersion = "4.1.4"
val icebergVersion = "1.12.0"
val jacksonVersion = "2.21.2"

// Keep the shared YAML contract and the experimental engine entry point in the job JAR.
Compile / unmanagedSourceDirectories ++= {
  val repo = baseDirectory.value.getParentFile.getParentFile
  Seq(
    repo / "shared" / "src" / "main" / "scala",
    repo / "duckdb" / "streaming-upsert" / "src" / "main" / "scala"
  )
}

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-sql" % sparkVersion % Provided,
  "org.apache.iceberg" %% "iceberg-spark-runtime-4.1" % icebergVersion % Provided,
  "com.fasterxml.jackson.module" %% "jackson-module-scala" % jacksonVersion % Provided,
  "com.fasterxml.jackson.dataformat" % "jackson-dataformat-yaml" % jacksonVersion,
  "org.scalameta" %% "munit" % "1.2.0" % Test
)

Test / fork := true
Test / parallelExecution := false
Test / javaOptions ++= Seq(
  "-Xmx2g",
  "-XX:ActiveProcessorCount=4",
  "--add-opens=java.base/java.nio=ALL-UNNAMED",
  "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED"
)
