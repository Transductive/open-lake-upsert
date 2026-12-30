name := "open-lake-upsert-lakecursor"
Compile / packageBin / artifactPath := target.value / "open-lake-upsert-lakecursor.jar"
Compile / packageBin / mappings += (baseDirectory.value.getParentFile.getParentFile / "LICENSE") -> "META-INF/LICENSE"

// The release SDK contains multiple engines. Use only the matching Iceberg reader.
val lakecursorVersion = "0.0.3"
val lakecursorReader = taskKey[File]("Resolve the Lakecursor Spark Iceberg reader")
lakecursorReader := {
  val sparkVersion = libraryDependencies.value.collectFirst {
    case dep if dep.organization == "org.apache.spark" && dep.name == "spark-sql" => dep.revision
  }.getOrElse(sys.error("Run sbt lakecursorPlugin/package from the repository root to use the Spark project's version"))
  val sparkLine = sparkVersion.split('.').take(2).mkString(".")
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

// Ship the adapter and reader together, including the reader's license, notice and version metadata.
Compile / packageBin / mappings ++= {
  val reader = lakecursorReader.value
  val out = reader.getParentFile / reader.base
  IO.unzip(reader, out).toSeq.pair(Path.relativeTo(out)).filterNot(_._2 == "META-INF/MANIFEST.MF")
}
