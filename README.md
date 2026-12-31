# open-lake-upsert

Use Spark Structured Streaming to keep a table up to date. Each micro-batch
selects one change per key and applies it with a single SQL `MERGE INTO`.

| Source and sink | Ordering | Deletes |
| --- | --- | --- |
| [Apache Iceberg](docs/spark.md) (default) | Event time or sequence columns from YAML | Append a soft-delete marker |
| [Delta Lake](docs/delta.md) (`format: delta`) | Latest Delta commit wins | A physical delete removes the matching row |

[Project site](https://transductive.github.io/open-lake-upsert/) · [Try Iceberg locally](#try-it-locally) · [Try Delta locally](docs/delta.md#try-it-locally) · [AWS Glue](apache-spark/streaming-upsert/examples/glue.yaml) · [REST catalog](apache-spark/streaming-upsert/examples/rest.yaml) · [Custom SQL](apache-spark/streaming-upsert/examples/custom.yaml)

## Iceberg example

![Spark deduplicates two events for ID 7, merges the latest version into Iceberg and checkpoints the stream. Lakecursor optionally tracks Spark streaming progress and lag.](docs/architecture.svg)

Alice changes her name to Alicia at sequence 2. A soft delete follows at
sequence 3 in the same batch. The sink keeps **Alicia**, stores sequence **3**
and marks the row deleted. A late event at sequence 2 cannot undo the delete.

## Try it locally

From the repository root, run the example above with Docker. The image includes
Spark 4.1.4, Scala 2.13 and Iceberg 1.12.0. The test uses a temporary Iceberg
warehouse inside the container and needs no cloud credentials.

```sh
docker build -f apache-spark/streaming-upsert/Dockerfile -t open-lake-upsert:4.1.4 .

docker run --rm --network none --hostname localhost --read-only \
  --cap-drop=ALL --security-opt=no-new-privileges \
  --tmpfs /tmp:rw,noexec,nosuid,nodev,mode=1777 \
  --mount "type=bind,src=${PWD}/apache-spark/streaming-upsert/tests,dst=/tests,readonly" \
  open-lake-upsert:4.1.4 bash /tests/basis-smoke.sh
```

The first run writes Alice. The second resumes from the same checkpoint,
applies both events and checks the resulting row. Look for
`resumed the checkpoint and preserved Alicia at sequence 3` in the output.

## Configure your Iceberg stream

Start with the catalog settings from the [Glue](apache-spark/streaming-upsert/examples/glue.yaml)
or [REST](apache-spark/streaming-upsert/examples/rest.yaml) example.
For the four columns in the diagram, use these pipeline settings.

```yaml
source:
  table: lake.raw.customers
stream:
  checkpoint: ${CHECKPOINT_LOCATION}
  trigger: 1 minute
merge:
  primaryKeys: [id]
  orderBy: [seq]
  softDelete:
    column: deleted
```

Spark reads the source schema and creates `lake.raw.customers_streaming_upsert`
if needed. Set `sink.table` to choose a different name. Use a dedicated,
durable checkpoint for each stream.

- **Ordering** — The generated MERGE accepts only newer versions. Add a
  second ordering column to break ties. For soft deletes, use an increasing
  sequence or event timestamp per key.
- **Deletes** — Append an event with the configured marker. The stream skips
  physical delete and overwrite snapshots by default.
- **SQL** — [Inspect the generated SQL](docs/spark.md#inspect-the-sql-for-a-batch)
  or [supply your own](apache-spark/streaming-upsert/examples/custom.yaml)
  for deduplication, MERGE or sink creation.
- **Sink layout** — Choose [format version, write mode, partitioning and sort order](docs/spark.md#configure-a-new-iceberg-sink)
  at creation. Existing tables keep their settings.
- **Schema changes** — [Opt in to additive evolution](docs/spark.md#source-evolution)
  to restart from the checkpoint when the source gains columns.

## Build and run

| Component | Status | Build from the repository root |
| --- | --- | --- |
| [Spark streaming upsert](apache-spark/streaming-upsert/) | Runs on [Basis](docs/spark.md#run-spark-on-basis) or [spark-submit](docs/spark.md#run-spark) | `sbt streamingUpsert/package` |
| [Lakecursor for Iceberg](apache-spark/lakecursor-plugin/) | [Optional snapshot progress and lag](docs/spark.md#optional-lakecursor-reporting) | `sbt lakecursorPlugin/package` |
| [Lakecursor for Delta](apache-spark/delta-lakecursor-plugin/) | [Optional CDF commit progress and lag](docs/delta.md#optional-lakecursor-reporting) | `sbt deltaLakecursorPlugin/package` |
| [DuckDB micro-batch upsert](duckdb/microbatch-upsert/) | Experimental scaffold. Validates YAML only. | `sbt microbatchUpsert/package` |

With JDK 17 or 21 and sbt, run `sbt test package` to build both engines.
The default build skips the Lakecursor SDK. Run `sbt lakecursorPlugin/test` or
`sbt deltaLakecursorPlugin/test` to test the adapters separately.

## License

[Apache License 2.0](LICENSE). Each optional plugin bundles its matching
[Lakecursor reader](https://github.com/Transductive/lakecursor/tree/v0.0.4)
with its own MIT license and notice.
