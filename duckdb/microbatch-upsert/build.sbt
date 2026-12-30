name := "duckdb-microbatch-upsert"
version := "0.1.0-SNAPSHOT"
scalaVersion := "2.13.18"

Compile / packageBin / mappings += (baseDirectory.value.getParentFile.getParentFile / "LICENSE") -> "META-INF/LICENSE"

val jacksonVersion = "2.21.2"

Compile / unmanagedSourceDirectories +=
  baseDirectory.value.getParentFile.getParentFile / "shared" / "src" / "main" / "scala"

libraryDependencies ++= Seq(
  "com.fasterxml.jackson.module" %% "jackson-module-scala" % jacksonVersion,
  "com.fasterxml.jackson.dataformat" % "jackson-dataformat-yaml" % jacksonVersion
)
