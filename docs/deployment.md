# Deploying a stream

Choose one source and sink format per pipeline. Give each stream its own
durable checkpoint and keep it across restarts. Run the commands in the
linked guides from the repository root.

## Iceberg

Start with a catalog configuration for [AWS Glue](../apache-spark/streaming-upsert/examples/glue.yaml)
or a [REST catalog](../apache-spark/streaming-upsert/examples/rest.yaml).
Set the primary key and ordering columns in the [pipeline settings](spark.md#pipeline-settings).

- For a container, [build on Basis](spark.md#run-spark-on-basis) and
  [mount the configuration and checkpoint](spark.md#run-a-pipeline).
- For an existing Spark installation, use [spark-submit](spark.md#run-spark).
- To report progress, add the [Iceberg Lakecursor plugin](spark.md#optional-lakecursor-reporting).

If the sink disappears, [check the recovery procedure](spark.md#recovering-a-missing-or-replaced-sink)
before reusing the checkpoint. Spark can remember progress beyond the data in a replacement table.

## Delta Lake

[Configure Change Data Feed](delta.md#configure-the-source) on the source
and check the [checkpoint and table layout](delta.md#checkpoints-and-table-layout).
Use the [Delta submission instructions](delta.md#run-with-spark-submit).
The optional [Delta Lakecursor plugin](delta.md#optional-lakecursor-reporting)
tracks commit versions.

See [Contributing](../CONTRIBUTING.md) to build the application and the optional
plugins separately.

---

Previous · [Iceberg example](iceberg-example.md)   |   [Contents](../README.md)
