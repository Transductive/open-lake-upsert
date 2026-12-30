name := "open-lake-upsert"
version := "0.1.0-SNAPSHOT"
scalaVersion := "2.13.17"

Compile / packageBin / mappings += (baseDirectory.value.getParentFile.getParentFile / "LICENSE") -> "META-INF/LICENSE"

val sparkVersion = "4.1.4"
val sparkLine = sparkVersion.split('.').take(2).mkString(".")
val icebergSparkRuntime = s"iceberg-spark-runtime-$sparkLine"
val icebergVersion = "1.12.0"
val jacksonVersion = "2.21.2"

Compile / unmanagedSourceDirectories +=
  baseDirectory.value.getParentFile.getParentFile / "shared" / "src" / "main" / "scala"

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
