# Open Lake Upsert

Open Lake Upsert explores the formalization of streaming lakehouse
architectures through declarative upserts. We investigate how different
execution engines can incrementally maintain the same table while preserving
strong guarantees around record identity, ordering and deduplication.

## The Strength of an Invariant

How certain do we need to be that we've seen a change before? Some
workloads can tolerate a probabilistic answer. A Bloom filter such as
the one in [Presence](https://github.com/Transductive/presence) can tell
us an event ID is definitely absent. Treating every possible match as
a duplicate risks discarding a new event.

For a table shared across enterprise data models, we want a stronger
invariant. **Applying the same batch twice in a row should leave the
same rows as applying it once.** The upsert definition must distinguish
a repeated change from a new change to the same record.

## A Shared Customer Table

Suppose sales and support both need a list of active customers. A single
[Iceberg upsert definition](docs/iceberg-example.md#configure-your-iceberg-stream)
identifies each customer by `id`, orders changes by `seq` and uses `deleted`
to mark a soft delete.

The table holds Alice at sequence 1. The next batch contains a name change
to Alicia at sequence 2 and a delete at sequence 3. The table retains
**Alicia** and marks the record deleted at sequence **3**. Retrying the
batch leaves that row unchanged. A late copy of sequence 2 cannot make
Alicia active again. Both models can select active customers with
`WHERE deleted IS NOT TRUE`.

## The Upsert Definition

Each upsert definition names a source table and a primary key in YAML.
The current implementation uses Spark Structured Streaming to select one
change per key in each micro-batch and apply the changes in a single SQL
`MERGE INTO`.

| Source and sink | Ordering | Deletes |
| --- | --- | --- |
| [Apache Iceberg](docs/spark.md) (default) | Event time or sequence columns from YAML | An appended marker flags the row as deleted |
| [Delta Lake](docs/delta.md) (`format: delta`) | Latest Delta commit wins | A physical delete removes the matching row |

The generated Iceberg merge updates a row only when the incoming version
is newer. For Delta, [one writer and one checkpoint](docs/delta.md#checkpoints-and-table-layout)
keep commits in order. Retrying the latest batch repeats the same actions.
Replaying an older range against a newer Delta table can overwrite later changes.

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
