import sbt._
import sbt.Keys._

object LakecursorBuild {
  private val sdkVersion = "0.0.4"
  private val sha256 = "cc4582f84d3863e7b8744374e08d0feea0a09de18479579bf205a21148e0f3f5"
  val sdk = taskKey[File]("Resolve the shared Lakecursor SDK archive")
  private val reader = taskKey[File]("Extract the matching Spark reader")

  def download(targetDir: File): File = {
    val archive = targetDir / "lakecursor" / sdkVersion / "lakecursor-sdk-v1.tar.gz"
    def verify(file: File): Unit = {
      val hash = java.security.MessageDigest.getInstance("SHA-256").digest(IO.readBytes(file))
      require(java.util.HexFormat.of.formatHex(hash) == sha256, "Lakecursor SDK checksum mismatch")
    }
    if (archive.isFile) verify(archive)
    else IO.withTemporaryDirectory { tmp =>
      val release = s"https://github.com/Transductive/lakecursor/releases/download/v$sdkVersion"
      val file = tmp / archive.getName
      val stream = url(s"$release/${file.getName}").openStream()
      try IO.transfer(stream, file) finally stream.close()
      verify(file)
      IO.move(file, archive)
    }
    archive
  }

  def settings(format: String): Seq[Setting[_]] = Seq(
    Compile / packageBin / artifactPath := target.value / s"${name.value}.jar",
    Compile / packageBin / mappings += (LocalRootProject / baseDirectory).value / "LICENSE" -> "META-INF/LICENSE",
    reader := {
      val archive = (LocalRootProject / sdk).value
      val sparkVersion = libraryDependencies.value.collectFirst {
        case dep if dep.organization == "org.apache.spark" && dep.name == "spark-sql" => dep.revision
      }.getOrElse(sys.error("Expected a Spark SQL dependency"))
      val sparkLine = sparkVersion.split('.').take(2).mkString(".")
      val jar = s"lakecursor-spark-$format-${sparkLine}_${scalaBinaryVersion.value}-$sdkVersion.jar"
      val dir = target.value / "lakecursor"
      IO.createDirectory(dir)
      val extract = scala.sys.process.Process(Seq("tar", "-xzf", archive.getAbsolutePath, jar), dir)
      require(extract.! == 0, s"Could not extract $jar from the Lakecursor SDK")
      dir / jar
    },
    Compile / unmanagedJars += Attributed.blank(reader.value),
    // Bundle just this reader, including its license, notice and version metadata.
    Compile / packageBin / mappings ++= {
      val jar = reader.value
      val out = jar.getParentFile / jar.base
      IO.unzip(jar, out).toSeq.pair(Path.relativeTo(out)).filterNot(_._2 == "META-INF/MANIFEST.MF")
    }
  )
}
