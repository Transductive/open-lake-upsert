package openlakeupsert

import java.nio.file.Paths
import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession

object Main {
  private val extensionsKey = "spark.sql.extensions"
  private val icebergExtension = "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions"
  private val deltaExtension = "io.delta.sql.DeltaSparkSessionExtension"
  private val deltaCatalog = "org.apache.spark.sql.delta.catalog.DeltaCatalog"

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
    val submitted = new SparkConf()
    val extension = if (config.isDelta) {
      val key = "spark.sql.catalog.spark_catalog"
      val configured = config.spark.get(key).orElse(submitted.getOption(key))
      require(configured.forall(_ == deltaCatalog), s"Delta requires $key=$deltaCatalog")
      builder.config(key, deltaCatalog)
      deltaExtension
    } else icebergExtension
    builder.config(extensionsKey, extensions(submitted.getOption(extensionsKey), config.spark.get(extensionsKey), extension)).getOrCreate()
  }

  private[openlakeupsert] def extensions(submitted: Option[String], configured: Option[String],
                                         required: String = icebergExtension): String = {
    val names = (submitted.toSeq ++ configured).flatMap(_.split(",")).map(_.trim).filter(_.nonEmpty)
    (names :+ required).distinct.mkString(",")
  }
}
