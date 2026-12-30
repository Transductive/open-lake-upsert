name := "open-lake-upsert"
version := "0.1.0-SNAPSHOT"
scalaVersion := "2.13.17"

val sparkVersion = "4.1.4"
val icebergSparkRuntime = "iceberg-spark-runtime-" + sparkVersion.split('.').take(2).mkString(".")
val icebergVersion = "1.12.0"
val jacksonVersion = "2.21.2"

Compile / unmanagedSourceDirectories +=
  baseDirectory.value.getParentFile.getParentFile / "shared" / "src" / "main" / "scala"

// Lakecursor v0.0.2 distributes a Spark 3.5 / Scala 2.12 binary. Compile its
// Java reader against this project's provided Spark and Iceberg instead.
val lakecursorSource = taskKey[File]("Resolve the pinned Lakecursor reader source")
lakecursorSource := {
  val revision = "007dc4111947ecf288a8d7d1a106a2ecb40b6451"
  val root = target.value / "lakecursor" / s"lakecursor-$revision"
  if (!(root / ".ready").exists) IO.withTemporaryDirectory { tmp =>
    val zip = tmp / "lakecursor.zip"
    val stream = url(s"https://codeload.github.com/Transductive/lakecursor/zip/$revision").openStream()
    try IO.transfer(stream, zip) finally stream.close()
    val digest = java.security.MessageDigest.getInstance("SHA-256").digest(IO.readBytes(zip))
    require(java.util.HexFormat.of.formatHex(digest) == "4832317886162b3eb21c473bd00c333dae24036a4782de652a9f000fa9a21d00",
      "Lakecursor source checksum mismatch")
    IO.unzip(zip, root.getParentFile)
    IO.touch(root / ".ready")
  }
  root
}
Compile / sourceGenerators += Def.task {
  val root = lakecursorSource.value
  Seq("java/core", "apache-spark/common", "apache-spark/apache-iceberg/common",
    "apache-spark/apache-iceberg/v3.5").flatMap(module => (root / module / "src/main/java" ** "*.java").get)
}.taskValue
Compile / compileOrder := CompileOrder.JavaThenScala
Compile / packageBin / mappings += (lakecursorSource.value / "LICENSE") -> "META-INF/lakecursor/LICENSE"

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
