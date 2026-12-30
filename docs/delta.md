# Delta Lake upserts with Spark

Use `format: delta` to mirror a Delta table into another Delta table using
[Change Data Feed (CDF)](https://docs.delta.io/delta-change-data-feed/).
Omitting `format` selects [Iceberg](spark.md). Choose one format per pipeline.

## Try it locally

Build the Delta image from the repository root and run the
[offline smoke test](../apache-spark/streaming-upsert/tests/delta-smoke.sh).

```sh
docker build --target delta -f apache-spark/streaming-upsert/Dockerfile \
  -t open-lake-upsert:4.1.4-delta .

docker run --rm --network none --hostname localhost --read-only \
  --cap-drop=ALL --security-opt=no-new-privileges \
  --tmpfs /tmp:rw,noexec,nosuid,nodev,mode=1777 \
  --mount "type=bind,src=${PWD}/apache-spark/streaming-upsert/tests,dst=/tests,readonly" \
  open-lake-upsert:4.1.4-delta bash /tests/delta-smoke.sh
```

The first run copies Alice and Bob. The test updates Alice to Alicia with a
lower business sequence and physically deletes Bob. The second run resumes
from the same checkpoint and verifies that only Alicia remains.

## Configure the source

Use a catalog table with CDF enabled. The job checks the property before
creating a sink and leaves the source untouched. The table owner can enable
CDF for future changes with the following statement.

```sql
ALTER TABLE spark_catalog.raw.customers
SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');
```

Start from [delta.yaml](../apache-spark/streaming-upsert/examples/delta.yaml).
Provide an existing source, a writable destination namespace, a persistent
metastore and a dedicated checkpoint accessible to Spark.

```yaml
format: delta
source:
  table: spark_catalog.raw.customers
stream:
  checkpoint: ${CHECKPOINT_LOCATION}
  trigger: 1 minute
sink:
  table: spark_catalog.curated.customers
  evolveSchema: false
merge:
  primaryKeys: [customer_id]
```

Omit `sink.table` to use `spark_catalog.raw.customers_streaming_upsert`.
List all columns of a composite key in `primaryKeys`. Keys must be non-null
and identify one current source row. CDF supplies the ordering, so omit
`merge.orderBy`, `dedupe.orderBy` and `merge.softDelete`. The job copies an
application-level delete flag like any other data column.

## How commit order works

Spark sets `readChangeFeed=true`. Without a starting offset, the initial
snapshot arrives as inserts. Subsequent batches contain changes since the
checkpoint. On a fresh checkpoint, use `source.options.startingVersion` or
`startingTimestamp` to replay available history. A starting version is inclusive
and must have CDF data available.

The generated SQL ranks each key by `_commit_version DESC`. Within one
commit, an insert or postimage wins over a delete or preimage. This handles
both sides of an update, even when the key changes.

| Winning record for each key | Sink action |
| --- | --- |
| `insert` or `update_postimage` | Insert or update, even if the business sequence decreased. |
| `delete` | Delete the matching row. A missing key stays absent. |
| `update_preimage` without an incoming row for that key | Remove the old key when the update moved the row. |

The temporary views expose `_change_type`, `_commit_version` and
`_commit_timestamp`. The generated sink contains only source data columns.
Use [SQL inspection](spark.md#inspect-the-sql-for-a-batch) to see the window
and MERGE. A custom `dedupe.sql` must keep the keys and `_change_type` for a
generated MERGE. A custom `merge.sql` owns all update and delete behavior.

## Checkpoints and table layout

- Start with a missing, empty or already synchronized sink. Snapshot inserts
  cannot remove stale sink-only keys. For a full rebuild, use an empty
  destination and a fresh checkpoint.
- Use one writer and one checkpoint per mirror. Spark delivers commits in
  order. Repeating the same batch produces the same rows. The sink stores no
  version watermark, so replaying an older range against a newer sink can
  overwrite its state.
- The job checks source and sink table IDs and the source schema on resume.
  Source replacements and key changes require a new checkpoint.
  [Sink replacement recovery](spark.md#recovering-a-missing-or-replaced-sink)
  is opt-in. Retain Delta history long enough for the stream to catch up.
- `sink.evolveSchema: true` permits top-level additions. Delta can stop the
  stream on a source schema change. Restart with the same checkpoint after
  reviewing the change. Renames, removals and incompatible types are unsupported.
- Use column names in `sink.partitionBy` or supply an explicit
  `CREATE TABLE {{sink}} (...) USING DELTA`. Iceberg format versions,
  write modes and sort orders do not apply. The current Lakecursor plugin
  supports Iceberg only.

## Run with spark-submit

The CLI configures the Delta session extension and `DeltaCatalog`. Configure
your metastore and storage credentials on the cluster. With Spark 4.1.4 and
Scala 2.13, use the [Spark 4.1 build of Delta Lake 4.5.0](https://repo.maven.apache.org/maven2/io/delta/delta-spark_4.1_2.13/4.5.0/).

```sh
sbt streamingUpsert/package
spark-submit \
  --class openlakeupsert.Main \
  --packages io.delta:delta-spark_4.1_2.13:4.5.0,com.fasterxml.jackson.dataformat:jackson-dataformat-yaml:2.21.2 \
  apache-spark/streaming-upsert/target/scala-2.13/open-lake-upsert_2.13-0.0.1.jar \
  apache-spark/streaming-upsert/examples/delta.yaml
```

Set `CHECKPOINT_LOCATION` in the driver environment. The Delta Basis image
includes the runtime JARs. With that image, mount your configuration at
`/config/pipeline.yaml` and omit `--packages`.
