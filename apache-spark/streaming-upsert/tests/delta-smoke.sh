#!/usr/bin/env bash
# The embedded metastore and the warehouse live only for this container.
set -euo pipefail
plugin="$SPARK_HOME/open-lake-upsert-delta-lakecursor.jar"
test ! -e "$SPARK_HOME/open-lake-upsert-lakecursor.jar"
submit_args=()
if [[ -z ${LAKECURSOR_ENDPOINT:-} ]]; then
  test ! -e "$plugin"
else
  test -r "$plugin"
  test ! -w "$plugin"
fi
export SPARK_LOCAL_IP=127.0.0.1
cd "$(mktemp -d)"
options=(--master 'local[2]' --conf spark.ui.enabled=false
  --conf spark.sql.catalogImplementation=hive
  --conf "spark.sql.warehouse.dir=file:$PWD/warehouse"
  --conf spark.sql.shuffle.partitions=2
  --conf spark.databricks.delta.snapshotPartitions=2)
sql() {
  spark-sql "${options[@]}" -S \
    --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension \
    --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog \
    -e "$1" >sql.log 2>&1 || { cat sql.log >&2; exit 1; }
}
upsert() {
  spark-submit "${options[@]}" "${submit_args[@]}" --class openlakeupsert.Main \
    "$SPARK_HOME/open-lake-upsert.jar" "$PWD/pipeline.yaml" >job.log 2>&1 || {
    cat job.log >&2
    exit 1
  }
}

cat > pipeline.yaml <<EOF
format: delta
source:
  table: default.customers
stream:
  checkpoint: file:$PWD/checkpoint
  trigger: availableNow
merge:
  primaryKeys: [id]
EOF

sql "CREATE TABLE default.customers (id INT, name STRING, seq INT) USING DELTA
       TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');
     INSERT INTO default.customers VALUES (7, 'Alice', 10), (8, 'Bob', 20);"
upsert
test -f checkpoint/commits/0
cp checkpoint/metadata original-metadata
sql "UPDATE default.customers SET name = 'Alicia', seq = 1 WHERE id = 7;
     DELETE FROM default.customers WHERE id = 8;"
if [[ -n ${LAKECURSOR_ENDPOINT:-} ]]; then
  # Resume a plain Delta checkpoint with reporting enabled.
  submit_args=(--jars "$plugin")
  cp pipeline.yaml unobserved.yaml
  cat >> pipeline.yaml <<'EOF'
lakecursor:
  enabled: true
  endpoint: ${LAKECURSOR_ENDPOINT}
  queryName: delta-smoke
  reportCheckpoints: true
EOF
fi
upsert
cmp original-metadata checkpoint/metadata
test -f checkpoint/commits/1
sql "SELECT assert_true(count(1) = 1 AND count_if(id = 7 AND name = 'Alicia' AND seq = 1) = 1)
     FROM default.customers_streaming_upsert;"
echo "Delta resumed the checkpoint, applied the newer commit with a lower sequence and removed Bob."

if [[ -n ${LAKECURSOR_ENDPOINT:-} ]]; then
  # Drop the adapter entirely. The sink should advance while the last report stays at v3.
  submit_args=()
  cp unobserved.yaml pipeline.yaml
  sql "INSERT INTO default.customers VALUES (9, 'Carol', 30);"
  upsert
  cmp original-metadata checkpoint/metadata
  test -f checkpoint/commits/2
  sql "SELECT assert_true(count(1) = 2 AND count_if(id = 9 AND name = 'Carol') = 1)
       FROM default.customers_streaming_upsert;"
  python3 - <<'PY'
import json
import os
from urllib.request import urlopen

with urlopen(os.environ["LAKECURSOR_ENDPOINT"] + "/api/v1/overview", timeout=10) as response:
    consumers = json.load(response)["consumers"]
reader = next(c for c in consumers if c["name"] == "delta-smoke")
batch = reader["spark_batch"]
assert reader["format"] == "Delta Lake" and reader["dataset"].startswith("delta:"), reader
assert batch["batch_id"] == 1 and batch["engine_version"] == "4.1.4", batch
assert reader["processed"] == reader["checkpoint"] == batch["revision"] == reader["head"] == "3", reader
assert reader["lag"]["revisions"] == reader["checkpoint_lag"]["revisions"] == 0, reader
print("Lakecursor verified Delta version 3 and the same checkpoint resumed without the plugin.")
PY
fi
