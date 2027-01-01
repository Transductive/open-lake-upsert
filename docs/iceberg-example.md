# A Checkpoint and a Soft Delete

The [example](../apache-spark/streaming-upsert/tests/basis-smoke.sh) runs two
bounded Spark jobs against the same Iceberg warehouse. The first writes Alice.
The second resumes from the saved checkpoint and reads a name change followed
by a delete for the same key.

![Spark deduplicates two events for ID 7, merges the latest version into Iceberg and checkpoints the stream. Lakecursor optionally tracks Spark streaming progress and lag.](architecture.svg)

## Try It Locally

From the repository root, [build the Basis application image](spark.md#run-spark-on-basis)
and run the [offline smoke test](spark.md#offline-smoke-test). It runs Spark
4.1.4 with Scala 2.13 and Iceberg 1.12.0 in a temporary warehouse inside the
container. No cloud credentials are needed.

Look for `resumed the checkpoint and preserved Alicia at sequence 3` in the
output. The delete advances the sequence. That prevents an older event from
reintroducing the record. The stored name remains Alicia.

## Configure Your Iceberg Stream

Start with the catalog settings from the [Glue](../apache-spark/streaming-upsert/examples/glue.yaml)
or [REST](../apache-spark/streaming-upsert/examples/rest.yaml) example.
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
- **SQL** — [Inspect the generated SQL](spark.md#inspect-the-sql-for-a-batch)
  or [supply your own](../apache-spark/streaming-upsert/examples/custom.yaml)
  for deduplication, MERGE or sink creation.
- **Sink layout** — Choose [format version, write mode, partitioning and sort order](spark.md#configure-a-new-iceberg-sink)
  at creation. Existing tables keep their settings.
- **Schema changes** — [Opt in to additive evolution](spark.md#source-evolution)
  to restart from the checkpoint when the source gains columns.

---

[Contents](../README.md)   |   Next · [Deployment](deployment.md)
