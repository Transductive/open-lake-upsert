package openlakeupsert

import java.nio.file.Paths
import org.apache.spark.sql.SparkSession

object Main {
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
    builder.config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
      .getOrCreate()
  }
}
