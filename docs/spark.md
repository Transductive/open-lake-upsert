# Iceberg upserts with Spark

[Overview](../README.md) · [YAML settings](#pipeline-settings) · [Basis image](#run-spark-on-basis) · [spark-submit](#run-spark) · [Recovery](#automatic-restarts)

This guide covers the default Iceberg pipeline. For Delta Lake, see
[Delta Change Data Feed](delta.md). Commands
start in the repository root. Spark reads YAML on the driver and expands
`${NAME}` from the driver's environment.

## Example

```yaml
source:
  table: lake.raw.customers
stream:
  checkpoint: ${CHECKPOINT_LOCATION}
  dropCheckpointWhenSinkRecreated: false
  trigger: 1 minute
merge:
  primaryKeys: [customer_id]
  orderBy: [event_time, event_seq]
  softDelete:
    column: is_deleted
```

Spark creates a missing sink at startup, even when the source is empty. Choose
how Spark gets the table definition by setting or omitting `sink.createSql`.

| Configuration | What Spark does |
| --- | --- |
| Omit `sink.createSql` (default) | Generate and execute `CREATE TABLE` from the source schema or the named output of `dedupe.sql`, plus optional sink settings. |
| Supply `sink.createSql` | Execute your [Iceberg DDL](#supply-a-full-iceberg-create-table). |

With no `sink` block, the example creates `lake.raw.customers_streaming_upsert`
empty, unpartitioned and unsorted. Both paths check the proposed schema against
de-dupe and `MERGE` before creating the table. All rows, including the first
batch, go through the same upsert logic. Existing sinks skip creation.
Use [REST](../apache-spark/streaming-upsert/examples/rest.yaml) or
[AWS Glue](../apache-spark/streaming-upsert/examples/glue.yaml) for a complete catalog configuration.

### Optional Lakecursor reporting

The default Spark JAR and Basis image build without downloading or bundling
Lakecursor. Omit `lakecursor` or set `enabled: false` to skip plugin discovery,
listener registration and reporting environment variables, even if the plugin
is installed.

For [Delta reporting](delta.md#optional-lakecursor-reporting), use the separate
Delta adapter. For Iceberg, choose one of these options from the repository root.

- **Docker** — build the [Lakecursor image](#run-spark-on-basis). Its default
  command supplies the plugin to Spark.
- **spark-submit** — run `sbt lakecursorPlugin/package` and add
  `--jars apache-spark/lakecursor-plugin/target/open-lake-upsert-lakecursor.jar`
  before the application JAR. When running from `apache-spark/streaming-upsert`,
  use `../lakecursor-plugin/target/open-lake-upsert-lakecursor.jar`.

To enable reporting, add this top-level block to a Spark pipeline and set
`LAKECURSOR_ENDPOINT` on the driver, for example to `http://lakecursor:7878`.
If enabled without the plugin, startup fails before sink DDL or checkpoint changes.

```yaml
lakecursor:
  enabled: true
  endpoint: ${LAKECURSOR_ENDPOINT}
  queryName: customer-upsert
  dataset: raw.customer_events
  reportCheckpoints: false
```

Only `enabled: true` and `endpoint` are required. The [Glue example](../apache-spark/streaming-upsert/examples/glue.yaml)
includes the block switched off. To toggle it from the environment, use
`enabled: ${LAKECURSOR_ENABLED}` and set that variable to `true` or `false`.

- `queryName` names the Spark query and the Lakecursor consumer. It defaults
  to the fully qualified sink name. Use a stable name unique among active queries.
- `dataset` labels the Iceberg **source** in Lakecursor. It defaults to the fully
  qualified source name. Use an alias to match other readers of that table.
- `reportCheckpoints` defaults to `false`. Enable it for durable Spark checkpoints
  to report the last fully processed source snapshot covered by a batch commit.
  Spark owns the checkpoint. You can switch reporting on or off and resume from
  the same location.

The listener observes a single incremental Iceberg stream on the main branch.
It reads snapshot metadata on the driver and sends progress, snapshot IDs and
batch metrics in the background. It sends no row payloads. The
`spark_batch.engine_version` field identifies the running Spark version.
Delivery is best effort. A server outage can leave gaps in reporting while upserts continue.
Each automatic restart creates a new reporting run with the same consumer name.

For HTTP basic authentication, set `LAKECURSOR_BASIC_USER` and
`LAKECURSOR_BASIC_PASSWORD_FILE` (or `LAKECURSOR_BASIC_PASSWORD`) in the driver
environment. Keep credentials out of the endpoint URL. For a forward proxy,
set `LAKECURSOR_PROXY_URL`. For gRPC, add `lakecursor-grpc-0.0.4.jar` from
the [same SDK release](https://github.com/Transductive/lakecursor/releases/tag/v0.0.4).

### Type checks before sink DDL

Column matching follows the Spark session's `spark.sql.caseSensitive` setting.
With case-insensitive matching, `amount` and `AMOUNT` refer to the same column.
For a generated MERGE, a projected `amount DECIMAL(12,2)` therefore requires
`AMOUNT DECIMAL(12,2)` if that is the sink spelling. A different scale fails
validation even with `sink.evolveSchema: true`. An ambiguous match also fails
before sink DDL or checkpoint changes. With case-sensitive matching, use exact
names. Spark treats differently cased columns as distinct.

Configured keys, ordering fields and the soft-delete marker resolve against the
source. The checkpoint records the source spelling of the keys, so changing only
their capitalization in YAML is safe in a case-insensitive session. An actual
source column rename still triggers the [source evolution checks](#source-evolution).

Use `INT` for narrow integers in Spark SQL. Spark accepts `TINYINT` and
`SMALLINT` in a table definition, but reads those Iceberg columns back as
`INT`. The pipeline rejects those two declarations before executing a generated
or custom `CREATE TABLE` or a generated `ADD COLUMNS`, including nested fields.
For example, use `CAST(status_code AS INT) AS status_code` in `dedupe.sql`.

Before creating a sink or adding columns, the job compares the intended Spark
types with the types Spark parses from the generated SQL. A mismatch stops
startup before sink DDL or checkpoint changes. For example, if
`spark.sql.timestampType=TIMESTAMP_NTZ` makes Spark interpret a generated
`TIMESTAMP` as a local time without a zone, a projected `TIMESTAMP_LTZ` fails
validation. Use a compatible session setting or declare the correct type
explicitly in the sink.

Some Iceberg constraints are already lost when converting through Spark types.
For newly generated columns, the driver warns about conversions such as
`uuid` to `string`, `fixed[8]` to `binary`, or a required list element becoming
optional. Each warning identifies the sink and field path. These warnings
compare matching source and destination names and allow the job to continue.

### Configure a new Iceberg sink

```yaml
sink:
  table: lake.curated.customers
  formatVersion: 3
  mergeMode: merge-on-read
  partitionBy: ["bucket(16, customer_id)"]
  sortOrder: ["customer_id ASC", "event_time DESC NULLS LAST"]
  evolveSchema: true
```

Format, merge mode, partitioning and write order are independent creation options.
Existing sinks keep all four settings across restarts and schema evolution.
Omit the format or merge mode to use the catalog's default.

| YAML setting | Accepted values | Iceberg setting | Iceberg 1.12.0 default |
| --- | --- | --- | --- |
| `sink.formatVersion` | `2` or `3` (also `v2`, `v3`) | `format-version` | [2](https://github.com/apache/iceberg/blob/apache-iceberg-1.12.0/core/src/main/java/org/apache/iceberg/TableMetadata.java#L54-L72) |
| `sink.mergeMode` | `copy-on-write` or `merge-on-read` (also `CoW`, `MoR`) | `write.merge.mode` | [copy-on-write](https://iceberg.apache.org/docs/latest/configuration/#write-properties) |

`sink.partitionBy` takes Spark Iceberg partition expressions such as `tenant_id`,
`days(event_time)` or `bucket(16, customer_id)`. Quote expressions containing
commas in YAML lists. `sink.sortOrder` specifies Iceberg's write order. It has
no effect on the event ordering used for de-duplication or late arrivals.

For a Glue or REST sink queried from Snowflake, use Parquet data files.
CoW rewrites affected data files. MoR uses position deletes on Iceberg v2
and deletion vectors on v3. [Snowflake supports both for externally managed
tables](https://docs.snowflake.com/en/user-guide/tables-iceberg#considerations-and-limitations)
and excludes equality deletes. With MoR, schedule [table maintenance](https://docs.snowflake.com/en/user-guide/tables-iceberg-manage#use-row-level-deletes)
to keep delete files from accumulating. If Snowflake also writes to the table,
check [how Snowflake synchronizes write modes](https://docs.snowflake.com/en/user-guide/tables-iceberg-manage#write-mode-property-synchronization).

### Supply a full Iceberg CREATE TABLE

```yaml
sink:
  table: lake.curated.customers
  createSql: |
    CREATE TABLE IF NOT EXISTS {{sink}} (
      customer_id BIGINT, name STRING, event_time TIMESTAMP,
      event_seq BIGINT, is_deleted BOOLEAN
    ) USING iceberg
    PARTITIONED BY (bucket(16, customer_id))
    TBLPROPERTIES ('format-version' = '2', 'write.merge.mode' = 'copy-on-write')
  sortOrder: ["customer_id ASC", "event_time DESC NULLS LAST"]
```

For a missing sink, Spark executes the client's `CREATE TABLE` with an explicit
schema, the `{{sink}}` target and `USING iceberg`. The DDL controls the columns,
partitioning, location and table properties. It overrides `sink.partitionBy`,
`sink.formatVersion` and `sink.mergeMode`. The job rejects scripts, replacement
commands and `CREATE TABLE AS SELECT`. Existing sinks skip the DDL entirely.

At startup Spark checks the configured keys and types, resolves the de-dupe SQL
on an empty batch with the source schema, then analyzes the actual `MERGE` against
that result and an in-memory preview of the proposed schema. A missing field or
incompatible assignment fails before Spark executes the DDL or the checkpoint
changes. The job also checks the actual sink and any opt-in additions before streaming.
This checks SQL and schema compatibility. Row values, uniqueness after custom
de-duplication and the behavior of custom conditions still depend on the data.
See the [complete custom SQL example](../apache-spark/streaming-upsert/examples/custom.yaml).

### Name columns explicitly

Generated SQL lists every column. In custom SQL, give each computed expression
an alias, use distinct output names, and qualify any reference that could resolve
to more than one input. For example, use `ON t.id = s.id` when both sides have
an `id`. Each UPDATE or INSERT clause can write a given column only once.

```yaml
dedupe:
  sql: |
    SELECT id, max(seq) AS latest FROM {{batch}} GROUP BY id
merge:
  sql: |
    MERGE INTO {{sink}} t USING {{batch}} s ON t.id = s.id
    WHEN MATCHED AND s.latest > t.latest THEN UPDATE SET latest = s.latest
    WHEN NOT MATCHED THEN INSERT (id, latest) VALUES (s.id, s.latest)
```

Spark checks the SQL before sink creation or checkpoint changes. Wildcard expansion
is rejected even inside a CTE, subquery or function. This includes `SELECT *`,
`b.*`, `* EXCEPT`, `struct(b.*)`, `UPDATE SET *` and `INSERT *`. You can still use
`count(*) AS total`, multiplication and string literals containing asterisks.

Here Spark creates `id` and `latest`. With `sink.evolveSchema: true`, only
projected fields are eligible for addition. A custom MERGE further limits
additions to matching top-level names in its UPDATE or INSERT targets.
Raw `seq` and internal helper columns stay out of this sink. For a rename
inside the MERGE itself, declare the destination column in the sink schema.

### How MERGE verification works

`BatchWriter.verify` binds the stream schema to an empty DataFrame and runs the
same temporary view definition used in `foreachBatch`. The resulting view exposes
the de-dupe query's output columns. For example, if the query renames `seq` to
`latest`, a reference to `s.seq` in the MERGE fails at startup.

`SqlValidation.analyzeMerge` parses the MERGE with Spark's SQL parser. For an
existing sink, Spark resolves the table through its catalog. Before a CREATE
or ADD COLUMNS, a schema-only Spark DataSource V2 table represents the proposed
sink so Spark can check row-level assignments. Analysis stops at Catalyst's
`analyzed` plan. Only `foreachBatch` executes the MERGE.

### Set the write order

For either creation path, setting `sink.sortOrder` adds a separate Spark command
after creation.

```sql
ALTER TABLE lake.curated.customers
WRITE ORDERED BY customer_id ASC, event_time DESC NULLS LAST
```

When both `IF NOT EXISTS` and `sortOrder` are present, the job runs Spark's parsed
`CREATE TABLE` command with collision reporting enabled. If another writer created
the table first, the job skips `ALTER` and checks that table instead.
The two commands commit separately. If `ALTER` fails, the empty sink remains and
startup stops. Apply the reported `ALTER` before restarting.

### Inspect the SQL for a batch

At stream startup, the driver generates the de-dupe and MERGE SQL from the source
projection. Each stream gets its own pair of view names. An additive schema
restart regenerates both statements against the new projection.

In `foreachBatch`, Spark registers the incoming rows as a fresh temporary view
and runs the following steps. The driver logs each SQL statement at
`INFO` under `openlakeupsert.sql` with the batch ID and sink. Keep credentials
and other sensitive values out of SQL literals, including values expanded from
environment variables.

1. `CREATE TEMPORARY VIEW deduped_batch_… AS …` defines the validation and
   deduplication query. The soft-delete window computes the latest active row
   before the outer query selects the winner.
2. When caching is enabled, `CACHE LAZY TABLE deduped_batch_…` registers the
   de-duped result for reuse. The first read during MERGE populates it.
3. `MERGE INTO … USING deduped_batch_…` applies the result to Iceberg.
4. `UNCACHE TABLE IF EXISTS deduped_batch_…` releases the batch cache even
   if MERGE fails. Both temporary views are then dropped.

To enable just this logger in a driver with a higher log threshold, add these
lines to its `log4j2.properties`.

```properties
logger.upsertSql.name = openlakeupsert.sql
logger.upsertSql.level = info
```

To preview the statements without starting a stream or writing to Iceberg,
pass the source Spark schema to the generator. This validates soft-delete values
and produces the same typed comparisons used at startup.
The preview shows the two data-processing statements. It defaults to the view
names `raw_batch` and `deduped_batch`.

```scala
val sql = openlakeupsert.BatchSql.generate(
  config,
  spark.table(config.source.table).schema,
  "lake.raw.customers_streaming_upsert"
)
println(sql.dedupe)
println(sql.merge)
```

The earlier overload that accepts only column names still produces a text-based
preview. It cannot validate the type of a soft-delete marker.

### Cache the de-duped batch

Omit `dedupe.cache` to follow the sink's actual Iceberg `write.merge.mode`
on each batch. Copy-on-write enables caching by default because MERGE can
read its input more than once. Merge-on-read defaults to caching off. This
also applies to existing tables and sinks created by custom SQL.

Set `dedupe.cache` to `true` or `false` to override either default. The value
can also come from the environment.

```yaml
dedupe:
  cache: ${CACHE_DEDUPED_BATCH}
```

Caching uses executor storage for one batch. It can avoid duplicate input
scans and inflated Spark input-row counts. It has no effect on checkpoint
replay or the sink's Iceberg write mode.

### Reusing a checkpoint

Before creating or altering a sink or archiving a checkpoint, the job checks the
source Iceberg UUID, configured primary keys and source schema against the
previous run. The checkpoint stores these in `_open_lake_upsert_source.json`.
Reordering a composite key is fine. A different key set or source UUID stops
startup, even with sink recovery enabled. For SQL-only pipelines, the check
covers the keys declared in `merge.primaryKeys`.

The [source evolution checks](#source-evolution) compare Spark columns and types.
The saved field IDs also catch a drop and re-add under the same name while the
job was offline. Additions of top-level fields require `sink.evolveSchema: true`.
After verifying the sink, the job saves the updated schema for the next start.
These checks use catalog metadata and checkpoint files, with no table scan.

Spark writes each checkpoint marker atomically. Startup ignores hidden temporary
files left by an interrupted write. If `_open_lake_upsert_source.json` or
`_open_lake_upsert_sink` is unreadable, startup stops even with automatic sink
recovery enabled. Check storage access first. For a damaged marker, restore the
checkpoint from backup or use a fresh checkpoint after confirming that the
source retains enough history for replay.

When upgrading an older checkpoint, first start with its original source and
keys. The job warns that it cannot verify earlier input changes, keeps the
offsets and records the current input after verification.

### Recovering a missing or replaced sink

Spark checkpoints track source progress. Reusing old offsets with an empty table would
skip earlier events. The job records the destination's Iceberg UUID in the checkpoint.
The job checks the sink at startup and immediately before each MERGE. A missing
or replaced sink stops the job by default, leaving the interrupted batch uncommitted.
Older checkpoints acquire a UUID on their first start against an existing sink.

The source and sink must have different Iceberg UUIDs, even across catalog aliases.
Pointing both names at the same table always fails, regardless of recovery settings.
These checks do not lock the catalog. Coordinate table replacements with the writer.

To rebuild, set `stream.dropCheckpointWhenSinkRecreated: true`. The job moves the
dedicated checkpoint directory to `<checkpoint>.previous-<uuid>` and starts fresh at
the original path. It replays the append snapshots available under the configured
source options. Ensure the source still retains the required history. Subsequent
starts against the same sink resume normally. During streaming, the CLI uses
the [restart budget](#automatic-restarts) to run this recovery.

### Soft deletes

The marker must already exist in the source. Provide a monotonically increasing
integer sequence or event timestamp per key as the first ordering column.
Use additional columns to break ties. The built-in window rejects null version fields
and selects one row per key even on an exact tie. The generated MERGE ignores events
older than or equal to the stored version. For example, with `orderBy: [event_seq]`,
successive micro-batches for one customer produce these results.

| Appended row | Stored name | Stored sequence | Stored is_deleted |
| --- | --- | ---: | --- |
| Alice, 10, false | Alice | 10 | false |
| NULL, 12, true | Alice | 12 | true |
| Late update, 11, false | Alice | 12 | true |
| Alicia, 13, false | Alicia | 13 | false |

When a delete wins, the built-in window also retains the latest active payload in
that batch. If the active row is newer than the stored version, its payload is applied
alongside the winning delete marker and version. Otherwise the existing payload stays.
A delete with no prior state or active event inserts the supplied row, preserving its version.
An active event replaces all source fields when its version wins. Consumers can select
active rows with `WHERE is_deleted IS NOT TRUE`.

The [custom SQL example](../apache-spark/streaming-upsert/examples/custom.yaml)
shows the same behavior. With Alice at sequence 1 in the sink, an update to
Alicia at 2 and a delete at 3 in one batch produce `(Alicia, 3, true)`. The
de-dupe query carries the latest active name and sequence into the MERGE.
If that active event is older than the sink row, only the marker and sequence change.

The driver checks every entry in `merge.softDelete.values` against the source
column's Spark type before creating or altering a sink or changing the checkpoint.
It generates a typed SQL comparison once per query. A null marker in the data
counts as active. A custom `dedupe.sql` must preserve the marker's name and type.

| Source type | Example YAML values | Matching rules |
| --- | --- | --- |
| `STRING` | `["YES", "ON", "001"]` | Exact text, including case and leading zeros. Unquoted `YES`, `ON` and `001` preserve the same text. |
| `BOOLEAN` | `[true]` (default) or `[false]` | Only `true` and `false`, case-insensitive. Quoted forms work too. |
| Integer | `[1, 9]` | Whole numbers in range. `001` matches the number 1. |
| Decimal or floating point | `[1.25]` | Finite numbers that fit without rounding to a different code. |
| Date or timestamp | `["2026-01-01"]` | Spark must be able to cast the value to the column type. |
| Binary | `["D"]` | Spark converts the text to bytes. |

Use a nonempty list of scalar values. Quote string codes for clarity, especially
YAML null tokens such as `"null"`. For example, a string operation column can use
`softDelete: {column: operation, values: ["DELETE", "D"]}`.

For date and timestamp markers, Spark casts each configured value to the source
column type and compares the result. Startup fails if the cast fails. You can
rely on Spark's conversions when several inputs should match the same marker.

- For `DATE`, Spark can ignore a time or other text after a space. Both
  `"2026-01-01 08:30:00"` and `"2026-01-01 anything"` match `2026-01-01`.
- For `TIMESTAMP` and `TIMESTAMP_NTZ`, you can supply whole seconds, milliseconds
  or finer fractions. Spark [truncates fractions to microseconds](https://spark.apache.org/docs/4.1.4/sql-ref-datetime-pattern.html).
  For example, `"2026-01-01 09:12:13.1234568"` matches `2026-01-01 09:12:13.123456`.

If an earlier run misread a code, review affected rows. Correcting the YAML and
resuming the same checkpoint skips batches that already committed.

The reader skips Iceberg overwrite and delete snapshots by default. Physical changes to
the upstream table produce no sink action. Set either skip option in `source.options`
to `false` to fail on that snapshot type. See [Iceberg streaming reads](https://iceberg.apache.org/docs/latest/spark-structured-streaming/).

## Run Spark on Basis

Build the [Spark application image](../apache-spark/streaming-upsert/Dockerfile)
from the repository root with Docker BuildKit. The builder runs sbt. The
runtime uses `ghcr.io/transductive/basis/spark-jvm-python3:4.1.4` with its
original entrypoint and non-root user `9999:9999`.

```sh
docker build --pull -f apache-spark/streaming-upsert/Dockerfile -t open-lake-upsert:4.1.4 .
```

The version tag follows Basis rebuilds for this Spark release. To select an
immutable digest or a local Basis build, pass `--build-arg BASIS_IMAGE=...`.
For a local tag, omit `--pull`. The build checks Spark, Scala, Jackson and
Iceberg JAR names against the versions in [build.sbt](../apache-spark/streaming-upsert/build.sbt).
It includes the application, the Iceberg Spark runtime and the Iceberg AWS
bundle. Startup needs no package downloads.

For [Lakecursor reporting](#optional-lakecursor-reporting), build the optional
target and use its tag in the run command below. Pass `-e LAKECURSOR_ENDPOINT`
and enable reporting in your YAML.

```sh
docker build --target lakecursor -f apache-spark/streaming-upsert/Dockerfile -t open-lake-upsert:4.1.4-lakecursor .
```

### Run a pipeline

Set `ICEBERG_REST_URI` and `ICEBERG_WAREHOUSE` for a catalog reachable from
the container. The source table in the [REST example](../apache-spark/streaming-upsert/examples/rest.yaml)
must already exist. Mount your YAML read-only at `/config/pipeline.yaml`.
The default command runs `openlakeupsert.Main` on `local[2]` with Java 17.

```sh
docker run --rm --read-only --cap-drop=ALL --security-opt=no-new-privileges \
  --tmpfs /tmp:rw,noexec,nosuid,nodev,mode=1777 \
  --mount "type=bind,src=${PWD}/apache-spark/streaming-upsert/examples/rest.yaml,dst=/config/pipeline.yaml,readonly" \
  --mount type=volume,src=customer-upsert-state,dst=/opt/spark/work \
  -e ICEBERG_REST_URI -e ICEBERG_WAREHOUSE \
  -e CHECKPOINT_LOCATION=file:///opt/spark/work/checkpoint \
  open-lake-upsert:4.1.4
```

Use a dedicated volume per local pipeline and reuse it on restart. For
[Glue](../apache-spark/streaming-upsert/examples/glue.yaml), mount `glue.yaml`,
set the AWS region and supply credentials through the AWS SDK provider chain.
The AWS bundle provides Glue and Iceberg S3FileIO. Spark checkpoints on
`s3a://` require a separate Hadoop S3A connector compatible with the cluster.

Set `-e JAVA_VERSION=21` for Java 21. For cluster submission, override the
default command with `spark-submit`, your master and deployment options,
then `--class openlakeupsert.Main /opt/spark/open-lake-upsert.jar /config/pipeline.yaml`.
For the Lakecursor image, include `--jars /opt/spark/open-lake-upsert-lakecursor.jar`
before `--class` when overriding its command.
Use the same image and Java version on workers, mount the YAML on the driver
and use shared checkpoint storage. The image sets `JAVA_TOOL_OPTIONS` to load
Zstandard and Snappy from `/opt/spark/native` so `/tmp` can stay `noexec`.
Preserve those two properties if you override this variable.

### Offline smoke test

The [smoke test](../apache-spark/streaming-upsert/tests/basis-smoke.sh) creates
a disposable Iceberg source, runs two bounded jobs against one checkpoint
and verifies that the soft delete preserves Alicia at sequence 3. It needs
no external catalog or credentials. Repeat with `JAVA_VERSION=21` to test both JREs.

```sh
docker run --rm --network none --hostname localhost --read-only \
  --cap-drop=ALL --security-opt=no-new-privileges --tmpfs /tmp:rw,noexec,nosuid,nodev,mode=1777 \
  --mount "type=bind,src=${PWD}/apache-spark/streaming-upsert/tests,dst=/tests,readonly" \
  -e JAVA_VERSION=17 open-lake-upsert:4.1.4 bash /tests/basis-smoke.sh
```

The [CI workflow](../.github/workflows/ci.yml) also runs this test with the
plugin image on Java 21. It enables reporting on the second run and checks
that Lakecursor received batch 1 with zero processing and checkpoint lag.

## Build the subprojects

Spark and DuckDB are independent sbt subprojects. Each builds its own JAR and
includes the [shared YAML configuration model and parser](../shared/).

| Subproject | Directory | Entry point |
| --- | --- | --- |
| `streamingUpsert` | [apache-spark/streaming-upsert](../apache-spark/streaming-upsert/) | `openlakeupsert.Main` |
| `microbatchUpsert` | [duckdb/microbatch-upsert](../duckdb/microbatch-upsert/) | `openlakeupsert.DuckDbUpsert` |
| `lakecursorPlugin` (optional) | [apache-spark/lakecursor-plugin](../apache-spark/lakecursor-plugin/) | Iceberg reporting plugin |
| `deltaLakecursorPlugin` (optional) | [apache-spark/delta-lakecursor-plugin](../apache-spark/delta-lakecursor-plugin/) | Delta reporting plugin |

The DuckDB scaffold accepts `engine: duckdb`, validates the configuration and exits
with an experimental backend message. Micro-batch execution is pending.

With JDK 17 or 21 and sbt, run `sbt test package` from the repository root to
build Spark and DuckDB. To select one project from the root, use its sbt ID.

```sh
sbt streamingUpsert/test streamingUpsert/package
sbt microbatchUpsert/package
```

You can also run `sbt package` in either engine directory to build just that
engine's JAR under `target/scala-2.13/`.

Run each optional plugin's tests and packaging from the repository root.

```sh
sbt lakecursorPlugin/test lakecursorPlugin/package
sbt deltaLakecursorPlugin/test deltaLakecursorPlugin/package
```

Only the plugin builds download the [Lakecursor v0.0.4 SDK](https://github.com/Transductive/lakecursor/releases/tag/v0.0.4).
They verify its SHA-256 digest and use `tar` to extract the matching Spark 4.1
reader. Each JAR registers one adapter through Java's `ServiceLoader`. Use the
plugin from the same Open Lake Upsert release as the application JAR.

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
  target/scala-2.13/open-lake-upsert_2.13-0.0.3.jar examples/rest.yaml
```

For Glue, set `ICEBERG_WAREHOUSE` to an S3 URI, configure the AWS region and credentials
through the AWS SDK provider chain and set `CHECKPOINT_LOCATION`.

```sh
spark-submit \
  --class openlakeupsert.Main \
  --packages org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0,org.apache.iceberg:iceberg-aws-bundle:1.12.0,com.fasterxml.jackson.dataformat:jackson-dataformat-yaml:2.21.2 \
  target/scala-2.13/open-lake-upsert_2.13-0.0.3.jar examples/glue.yaml
```

Spark must be able to read the YAML file on the driver. Use `--files` to distribute
it in cluster mode. `${NAME}` expands inside YAML values using the driver's environment.
Supply catalog, authentication and filesystem settings through the `spark` map or
Spark submit configuration. For S3 checkpoints, use a cluster with the S3A connector.

When creating the Spark session, the CLI keeps `spark.sql.extensions` from
spark-submit, then adds extensions from YAML in order. It keeps the first
occurrence of each class and appends the Iceberg extension if missing.

## Automatic restarts

```yaml
stream:
  checkpoint: ${CHECKPOINT_LOCATION}
  maxRestarts: 3
sink:
  evolveSchema: true
```

Spark fixes the input projection when a stream starts. If the source gains
top-level columns, the pipeline's own validation stops the batch before MERGE
so the checkpoint cannot advance with a stale projection. With evolution enabled,
`RetryableCondition.ColumnsAdded` requests a restart.
The CLI uses `SparkUpsert.run` to reopen the query on the same Spark session and
checkpoint, refresh the schema, regenerate both SQL statements and apply a
verified `ALTER TABLE ... ADD COLUMNS` if needed. The interrupted batch is replayed.

The other retryable condition is `RetryableCondition.SinkChanged`. It requires
`stream.dropCheckpointWhenSinkRecreated: true` and triggers
[checkpoint archival and replay](#recovering-a-missing-or-replaced-sink).

`stream.maxRestarts` defaults to 3 retries after the initial start. Zero disables
automatic restarts. A committed micro-batch restores the full budget. Spark
commits offsets after `foreachBatch` returns, so the runner confirms progress
when a higher batch ID starts in the same run. Idle triggers cannot erase that
progress. Replaying the same batch ID or opening a query cannot reset the budget.
Exhaustion propagates the original Spark failure. Startup failures, incompatible
changes and other query errors stop immediately.

With `trigger: availableNow`, each Spark query sets its own input cutoff when
it starts. An automatic restart sets a new cutoff, so the same job can process
rows appended after the original query began. For example, if six rows were
available at launch and a seventh arrives before a schema restart, the restarted
query can pick up the seventh row. Without a restart, the next run picks it up.

After a successful `availableNow` run, `SparkUpsert.run(spark, config)` refreshes
the sink in the calling Spark session. A new `spark.table(...)` read then sees
the committed rows. `SparkUpsert.start`
returns a single asynchronous query. Callers managing that query can use
`spark.catalog.refreshTable(...)` after awaiting termination.

Spark may replay a batch if the driver stops after the MERGE and before the
checkpoint commit. The generated MERGE leaves equal versions unchanged on
replay. Copy-on-write can still rewrite matched data files even when all
row values stay the same. Custom MERGEs must handle their own replays.

### Source evolution

The job checks the source when it opens a checkpoint and again at the start of
each `foreachBatch`. A metadata change alone may not trigger a batch. This is a
best-effort guide for changes between those checks. It assumes Spark can still
read the table and resume its offsets.

| Source change | Running stream | Next start with the same checkpoint |
| --- | --- | --- |
| Add, edit or remove a column comment, including a nested comment | Continue | Resume |
| Reorder top-level columns with the same names, types and field IDs | Continue | Resume |
| Change table properties, partition spec or write order | Continue if readable | Resume if readable |
| Change only metadata such as a schema version, default value or identifier fields, keeping the same Spark columns, types, nullability and field IDs | Continue | Resume |
| Add one or more top-level columns with `sink.evolveSchema: true` | Restart and replay the interrupted batch | Use the new projection at startup |
| Add top-level columns with evolution off (default) | Stop before MERGE | Enable evolution to resume |
| Rename, remove, or drop and recreate a field, including under its old name | Stop | Reject the changed schema |
| Change a Spark type, including widening `INT` to `BIGINT`, or change nullability | Stop | Reject the changed schema |
| Add, drop, rename or reorder fields inside an existing struct, array element or map | Stop | Reject the changed schema |
| Lose access to the source or move it to a new name | Stop if the configured reference no longer resolves | Restore access or update the reference to the same source and sink |
| Replace the source table with a different UUID | Stop | Restore the original source or review the switch and use a fresh checkpoint |

These checks use the configured merge keys. Changing the order of a composite
key is safe on resume. Changing the set of configured keys stops startup.

Comments and top-level moves leave the existing sink layout unchanged. A new
top-level column can itself contain a struct, array or map. The restart applies
even if custom SQL excludes the new column. Only fields selected for the sink
are added, as optional columns. An incompatible change in the same update stops
the job even when additions are enabled.

Only a top-level addition can trigger an automatic **source** restart.
`SparkUpsert.run` and the CLI use the [restart budget](#automatic-restarts).
With no retries left, or when using `SparkUpsert.start` directly, start the job
again with the same checkpoint after addressing the change. A startup check
does not consume a retry.

## Pipeline settings

- `source.options` passes Iceberg reader settings through to Spark. `stream.trigger`
  accepts a processing interval (default `1 minute`) or `availableNow` for a bounded run.
- `merge.primaryKeys` takes one or more top-level column names resolved against the source.
  Null keys fail the batch. Only the keys participate in the match.
- Every upsert requires a deduplication strategy. Specify ordering columns for the
  built-in window or provide `dedupe.sql`. Setting `dedupe.enabled: false` fails validation.
- Every generated MERGE requires ordering fields. Set `merge.orderBy` to a sequence,
  an event timestamp, or a list such as `[event_time, event_seq]`. The built-in
  window uses the same order. A later timestamp wins, then a higher sequence
  breaks ties. When all ordering fields tie, `ROW_NUMBER() = 1` picks one row
  without guaranteeing which one. The generated MERGE updates only when the
  incoming version is strictly newer.
  With the built-in window, `dedupe.orderBy` is an alias. If both lists are
  set, they must be identical.
- `sink.table` overrides the destination. `sink.createSql` overrides creation for a
  missing sink. It accepts `{{sink}}` and `{{source}}` as table references.
- `sink.evolveSchema: true` adds missing top-level columns as optional fields.
  The CLI restarts from the same checkpoint when new columns appear during streaming.
  Spark logs the interrupted batch before retrying with the updated schema.
  See [source evolution](#source-evolution) for changes that can continue in place.
  Automatic evolution defaults to off.
- [Custom SQL](../apache-spark/streaming-upsert/examples/custom.yaml) can replace either step.
  `dedupe.sql` must query `{{batch}}` and return at most one row per key. The job checks
  this when keys are configured. A custom query owns the winner selection and payload
  projection. With a generated MERGE, retain the configured keys, ordering
  fields and soft-delete marker under their source names. Name the remaining
  outputs explicitly and set `merge.orderBy`. Ordering inside the query only
  applies to that batch.
- Spark parses custom SQL before creating the sink or starting the stream.
  `merge.sql` must be one `MERGE INTO {{sink}}` using the deduplicated `{{batch}}`.
  Your `WHEN MATCHED` conditions decide whether older events can overwrite newer
  rows. The pipeline adds no version filter to custom SQL. Use `dedupe.orderBy`
  with configured keys for the built-in window. When both steps use SQL, the
  queries can define their own keys. Use trusted, replay-safe SQL.
