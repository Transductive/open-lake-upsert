# Open Lake Upsert

Open Lake Upsert applies changes from one table to another with Spark
Structured Streaming. Each micro-batch selects one change per key and
applies the changes in one SQL `MERGE INTO`. The source format determines
what counts as a newer change and how a delete reaches the sink.

| Source and sink | Ordering | Deletes |
| --- | --- | --- |
| [Apache Iceberg](docs/spark.md) (default) | Event time or sequence columns from YAML | An appended marker flags the row as deleted |
| [Delta Lake](docs/delta.md) (`format: delta`) | Latest Delta commit wins | A physical delete removes the matching row |

## A customer record

Suppose the sink holds Alice at sequence 1. The next batch contains a name
change to Alicia at sequence 2 and a soft delete at sequence 3. With Iceberg
ordered by sequence, the sink retains **Alicia**, records sequence **3** and
marks the row deleted. A late copy of sequence 2 cannot restore the row.

## Guide

1. [Follow the Iceberg example](docs/iceberg-example.md) through a checkpoint
   and restart, or [run the Delta example](docs/delta.md#try-it-locally).
2. [Configure Iceberg](docs/spark.md#example) or [configure Delta](docs/delta.md#configure-the-source).
   Choose your keys, checkpoint location and delete behavior.
3. [Deploy a stream](docs/deployment.md) on Basis or with `spark-submit`.
4. [Recover an Iceberg sink](docs/spark.md#recovering-a-missing-or-replaced-sink)
   or [review Delta checkpoints](docs/delta.md#checkpoints-and-table-layout).

The DuckDB module is an experimental YAML validator. The streaming behavior
described here applies to Spark.

[Project site](https://transductive.github.io/open-lake-upsert/) · [Build and test](CONTRIBUTING.md) · [Security](SECURITY.md)

## License

[Apache License 2.0](LICENSE). Each optional plugin bundles its matching
[Lakecursor reader](https://github.com/Transductive/lakecursor/tree/v0.0.4)
with its own MIT license and notice.
