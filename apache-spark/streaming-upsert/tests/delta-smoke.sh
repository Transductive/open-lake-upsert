#!/usr/bin/env bash
# The embedded metastore and the warehouse live only for this container.
set -euo pipefail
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
  spark-submit "${options[@]}" --class openlakeupsert.Main \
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
upsert
cmp original-metadata checkpoint/metadata
test -f checkpoint/commits/1
sql "SELECT assert_true(count(1) = 1 AND count_if(id = 7 AND name = 'Alicia' AND seq = 1) = 1)
     FROM default.customers_streaming_upsert;"
echo "Delta resumed the checkpoint, applied the newer commit with a lower sequence and removed Bob."
