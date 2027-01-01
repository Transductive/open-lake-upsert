# Open Lake Upsert

Open Lake Upsert investigates how to maintain the current state of a table
from a stream of changes. We study which update or delete should take
effect when changes arrive out of order or a job replays part of the
stream after a restart.

The implementation uses Spark Structured Streaming with Iceberg and Delta
Lake. Each micro-batch selects one change per key and applies the changes
in a single SQL `MERGE INTO`.

| Source and sink | Ordering | Deletes |
| --- | --- | --- |
| [Apache Iceberg](docs/spark.md) (default) | Event time or sequence columns from YAML | An appended marker flags the row as deleted |
| [Delta Lake](docs/delta.md) (`format: delta`) | Latest Delta commit wins | A physical delete removes the matching row |

## A Customer Record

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

## License

[Apache License 2.0](LICENSE). Each optional plugin bundles its matching
[Lakecursor reader](https://github.com/Transductive/lakecursor/tree/v0.0.4)
with its own MIT license and notice.

[Transductive OSS](https://transductive.github.io/) · [Project site](https://transductive.github.io/open-lake-upsert/) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md)
