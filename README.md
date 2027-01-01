# Open Lake Upsert

Open Lake Upsert explores how declarative upserts can support enterprise
data modeling in an open lakehouse. Teams write one upsert definition per
shared table. Open Lake Upsert applies it as changes arrive, keeping the
table current for every model that reads it.

## A Shared Customer Table

Suppose sales and support both need a list of active customers. A single
[Iceberg upsert definition](docs/iceberg-example.md#configure-your-iceberg-stream)
identifies each customer by `id`, orders changes by `seq` and uses `deleted`
to mark a soft delete.

The table holds Alice at sequence 1. The next batch contains a name change
to Alicia at sequence 2 and a delete at sequence 3. The table retains
**Alicia** and marks the record deleted at sequence **3**. Both models can
select active customers with `WHERE deleted IS NOT TRUE`. A late copy of
sequence 2 cannot make Alicia active again.

## Applying Changes

Each upsert definition names a source table and a primary key in YAML.
Spark Structured Streaming selects one change per key in each micro-batch
and applies the changes in a single SQL `MERGE INTO`.

| Source and sink | Ordering | Deletes |
| --- | --- | --- |
| [Apache Iceberg](docs/spark.md) (default) | Event time or sequence columns from YAML | An appended marker flags the row as deleted |
| [Delta Lake](docs/delta.md) (`format: delta`) | Latest Delta commit wins | A physical delete removes the matching row |

## Guide

1. [Follow the Iceberg example](docs/iceberg-example.md) through a checkpoint
   and restart, or [run the Delta example](docs/delta.md#try-it-locally).
2. [Configure Iceberg](docs/spark.md#example) or [configure Delta](docs/delta.md#configure-the-source).
   Choose your keys and checkpoint location, and review how the format handles deletes.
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
