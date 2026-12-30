# open-lake-upsert

Apply appended Iceberg events to a current-state Iceberg table with Spark Structured Streaming.
Each micro-batch can select a winner per key before executing one `MERGE INTO`.
The Spark backend uses Scala 2.13, Spark 4.1.4 and Iceberg 1.12.0.

Spark and DuckDB are independent sbt subprojects. Each builds its own JAR and
includes the [shared YAML configuration model and parser](shared/).

| Subproject | Directory | Entry point |
| --- | --- | --- |
| `streamingUpsert` | [apache-spark/streaming-upsert](apache-spark/streaming-upsert/) | `openlakeupsert.Main` |
| `microbatchUpsert` | [duckdb/microbatch-upsert](duckdb/microbatch-upsert/) | `openlakeupsert.DuckDbUpsert` |

The DuckDB scaffold accepts `engine: duckdb`, validates the configuration and exits
with an experimental backend message. Micro-batch execution is pending.

## Example

```yaml
source:
  table: lake.raw.customers
stream:
  checkpoint: ${CHECKPOINT_LOCATION}
  trigger: 1 minute
merge:
  primaryKeys: [customer_id]
  orderBy: [event_time, event_seq]
  softDelete:
    column: is_deleted
```

The job reads the source schema from Iceberg, validates the configured column names and
creates `lake.raw.customers_streaming_upsert` in the same namespace if missing.
The new table starts empty and unpartitioned. The stream populates it from append snapshots.
Use [REST](apache-spark/streaming-upsert/examples/rest.yaml) or
[AWS Glue](apache-spark/streaming-upsert/examples/glue.yaml) for a complete catalog configuration.

### Soft deletes

The marker must already exist in the source. For example, with `orderBy: [event_seq]`,
successive micro-batches for one customer produce these results.

| Appended row | Stored name | Stored sequence | Stored is_deleted |
| --- | --- | ---: | --- |
| Alice, 10, false | Alice | 10 | false |
| NULL, 12, true | Alice | 12 | true |
| Late update, 11, false | Alice | 12 | true |
| Alicia, 13, false | Alicia | 13 | false |

A matched soft delete updates only the marker and ordering columns. A first event that
already carries a deletion marker inserts the supplied row, preserving its version.
An active event replaces all source fields when its version wins. Consumers can select
active rows with `WHERE is_deleted IS NOT TRUE`.

`merge.softDelete.values` defaults to `["true"]`. For an operation column, use
`softDelete: {column: operation, values: [DELETE, D]}`. Values match the marker's
case-sensitive Spark string representation. A null marker counts as active.

The reader skips Iceberg overwrite and delete snapshots by default. Physical changes to
the upstream table produce no sink action. Set either skip option in `source.options`
to `false` to fail on that snapshot type. See [Iceberg streaming reads](https://iceberg.apache.org/docs/latest/spark-structured-streaming/).

## Build the subprojects

With JDK 17 or 21 and sbt, run `sbt test package` from the repository root to build
both projects. To select one project from the root, use its sbt ID.

```sh
sbt streamingUpsert/test streamingUpsert/package
sbt microbatchUpsert/package
```

Each directory also has its own `build.sbt`. Run `sbt package` there to build just
that project's JAR under `target/scala-2.13/`.

## Run Spark

Use a Spark 4.1.4 distribution built for Scala 2.13. The tests start local Spark
with temporary Iceberg tables. Run these commands from the repository root.

```sh
cd apache-spark/streaming-upsert
sbt test package
```

Set `ICEBERG_REST_URI`, `ICEBERG_WAREHOUSE` and `CHECKPOINT_LOCATION` for the REST example.
The source table and destination namespace must exist. Use a durable checkpoint
unique to this pipeline and accessible through Spark's Hadoop filesystem.

```sh
spark-submit \
  --class openlakeupsert.Main \
  --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0,com.fasterxml.jackson.dataformat:jackson-dataformat-yaml:2.21.2 \
  target/scala-2.13/open-lake-upsert_2.13-0.1.0-SNAPSHOT.jar examples/rest.yaml
```

For Glue, set `ICEBERG_WAREHOUSE` to an S3 URI, configure the AWS region and credentials
through the AWS SDK provider chain and set `CHECKPOINT_LOCATION`.

```sh
spark-submit \
  --class openlakeupsert.Main \
  --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0,org.apache.iceberg:iceberg-aws-bundle:1.12.0,com.fasterxml.jackson.dataformat:jackson-dataformat-yaml:2.21.2 \
  target/scala-2.13/open-lake-upsert_2.13-0.1.0-SNAPSHOT.jar examples/glue.yaml
```

Spark must be able to read the YAML file on the driver. Use `--files` to distribute
it in cluster mode. `${NAME}` expands inside YAML values using the driver's environment.
Supply catalog, authentication and filesystem settings through the `spark` map or
Spark submit configuration. For S3 checkpoints, use a cluster with the S3A connector.

## Pipeline settings

- `source.options` passes Iceberg reader settings through to Spark. `stream.trigger`
  accepts a processing interval (default `1 minute`) or `availableNow` for a bounded run.
- `merge.primaryKeys` takes one or more top-level column names, with the source spelling.
  Null keys fail the batch. Only the keys participate in the match.
- `merge.orderBy` defines a strict, lexicographic comparison on matched rows. A later
  timestamp wins, then a higher sequence breaks ties. Equal versions keep the stored row.
  Without ordering, matched rows update in arrival order.
- Deduplication uses `row_number()` over each key in descending order, nulls last.
  By default it uses `merge.orderBy`. Set `dedupe.orderBy` to choose different columns
  or `dedupe.enabled: false` to bypass the window. Use a deterministic tie-breaker.
  With no ordering or dedupe SQL, supply at most one event per key per batch.
- `sink.table` overrides the destination. `sink.createSql` overrides creation for a
  missing sink. It accepts `{{sink}}` and `{{source}}` as table references.
- `sink.evolveSchema: true` adds missing top-level columns as optional fields.
  The CLI restarts from the same checkpoint when new columns appear during streaming.
  Spark logs the interrupted batch before retrying with the updated schema.
  Other schema changes require review. Automatic evolution defaults to off.
- [Custom SQL](apache-spark/streaming-upsert/examples/custom.yaml) can replace either step. `dedupe.sql` reads
  `{{batch}}` as the raw batch and returns the rows to merge. The generated merge
  expects the original column names. In `merge.sql`, `{{batch}}` is the result of
  deduplication and `{{sink}}` is the destination. Custom merges define their own
  match, ordering and deletion rules. Keys are optional for custom SQL unless the
  built-in window needs them. Use trusted SQL that is safe to replay after a retry.
