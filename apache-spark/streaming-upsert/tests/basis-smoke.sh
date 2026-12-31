#!/usr/bin/env bash
# Run inside a disposable application container with this directory mounted at /tests.
set -euo pipefail
test "$(id -u):$(id -g)" = 9999:9999
test ! -w "$SPARK_HOME/jars"
test ! -w "$SPARK_HOME/native/libzstd-jni.so"
test ! -w "$SPARK_HOME/native/libsnappyjava.so"
test -r "$SPARK_HOME/open-lake-upsert.jar"
test -r "$SPARK_HOME/open-lake-upsert.LICENSE"
test ! -e "$SPARK_HOME/open-lake-upsert-delta-lakecursor.jar"
plugin="$SPARK_HOME/open-lake-upsert-lakecursor.jar"
submit_args=()
if [[ -z ${LAKECURSOR_ENDPOINT:-} ]]; then
  test ! -e "$plugin"
else
  test -r "$plugin"
  test ! -w "$plugin"
fi
export SPARK_LOCAL_IP=127.0.0.1
cd "$(mktemp -d)"
warehouse="file:$PWD/warehouse"

cat > pipeline.yaml <<EOF
spark:
  spark.ui.enabled: false
  spark.sql.shuffle.partitions: 2
  spark.sql.catalog.lake: org.apache.iceberg.spark.SparkCatalog
  spark.sql.catalog.lake.type: hadoop
  spark.sql.catalog.lake.warehouse: $warehouse
source:
  table: lake.raw.customers
stream:
  checkpoint: file:$PWD/checkpoint
  trigger: availableNow
merge:
  primaryKeys: [id]
  orderBy: [seq]
  softDelete: {column: deleted}
EOF

sql() {
  spark-sql --master 'local[2]' -S \
    --conf spark.ui.enabled=false --conf spark.sql.catalogImplementation=in-memory \
    --conf spark.sql.catalog.lake=org.apache.iceberg.spark.SparkCatalog \
    --conf spark.sql.catalog.lake.type=hadoop \
    --conf "spark.sql.catalog.lake.warehouse=$warehouse" -e "$1"
}

upsert() {
  spark-submit --master 'local[2]' "${submit_args[@]}" --class openlakeupsert.Main \
    "$SPARK_HOME/open-lake-upsert.jar" "$PWD/pipeline.yaml" > job.log 2>&1 || {
    cat job.log >&2
    exit 1
  }
}

sql "CREATE NAMESPACE lake.raw;
     CREATE TABLE lake.raw.customers (id BIGINT, seq BIGINT, name STRING, deleted BOOLEAN) USING iceberg
       TBLPROPERTIES ('write.parquet.compression-codec'='snappy');
     INSERT INTO lake.raw.customers VALUES (7, 1, 'Alice', false);"
upsert
test -f checkpoint/commits/0
cp checkpoint/metadata original-metadata
sql "INSERT INTO lake.raw.customers VALUES (7, 2, 'Alicia', false), (7, 3, NULL, true);"
if [[ -n ${LAKECURSOR_ENDPOINT:-} ]]; then
  # Install the adapter only on resume. The checkpoint must still belong to the same query.
  submit_args=(--jars "$plugin")
  cat >> pipeline.yaml <<'EOF'
lakecursor:
  enabled: true
  endpoint: ${LAKECURSOR_ENDPOINT}
  queryName: basis-smoke
  reportCheckpoints: true
EOF
fi
upsert
test -f checkpoint/commits/1
cmp original-metadata checkpoint/metadata
sql "SELECT assert_true(count(1) = 1 AND count_if(id = 7 AND seq = 3 AND name = 'Alicia' AND deleted) = 1)
     FROM lake.raw.customers_streaming_upsert;"
if [[ -n ${LAKECURSOR_ENDPOINT:-} ]]; then
  python3 - <<'PY'
import json
import os
from urllib.request import urlopen

with urlopen(os.environ["LAKECURSOR_ENDPOINT"] + "/api/v1/overview", timeout=10) as response:
    consumers = json.load(response)["consumers"]
reader = next(c for c in consumers if c["name"] == "basis-smoke")
batch = reader["spark_batch"]
assert batch["batch_id"] == 1 and batch["engine_version"] == "4.1.4", batch
assert reader["processed"] == reader["checkpoint"] == batch["revision"], reader
assert reader["lag"]["revisions"] == reader["checkpoint_lag"]["revisions"] == 0, reader
print("Lakecursor verified batch 1 with zero processing and checkpoint lag.")
PY
fi
echo "Basis Java $JAVA_VERSION passed: resumed the checkpoint and preserved Alicia at sequence 3."
