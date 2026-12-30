package openlakeupsert

import java.nio.file.Paths
import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession

object Main {
  private val extensionsKey = "spark.sql.extensions"
  private val icebergExtension = "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"

  def main(args: Array[String]): Unit = {
    require(args.length == 1, "Usage: open-lake-upsert <pipeline.yaml>")
    val config = Config.load(Paths.get(args(0)))
    require(config.engine == "spark", s"Expected engine 'spark', got '${config.engine}'")
    val spark = session(config)
    try SparkUpsert.run(spark, config)
    finally spark.stop()
  }

  def session(config: Config): SparkSession = {
    val builder = SparkSession.builder().appName("open-lake-upsert")
    config.spark.foreach { case (key, value) => builder.config(key, value) }
    val submitted = new SparkConf().getOption(extensionsKey)
    builder.config(extensionsKey, extensions(submitted, config.spark.get(extensionsKey))).getOrCreate()
  }

  private[openlakeupsert] def extensions(submitted: Option[String], configured: Option[String]): String = {
    val names = (submitted.toSeq ++ configured).flatMap(_.split(",")).map(_.trim).filter(_.nonEmpty)
    (names :+ icebergExtension).distinct.mkString(",")
  }
}
