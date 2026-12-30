#!/usr/bin/env bash
# Run inside a disposable application container with this directory mounted at /tests.
set -euo pipefail
test "$(id -u):$(id -g)" = 9999:9999
test ! -w "$SPARK_HOME/jars"
test ! -w "$SPARK_HOME/native/libzstd-jni.so"
test ! -w "$SPARK_HOME/native/libsnappyjava.so"
test -r "$SPARK_HOME/open-lake-upsert.jar"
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
  spark-submit --master 'local[2]' --class openlakeupsert.Main \
    "$SPARK_HOME/open-lake-upsert.jar" "$PWD/pipeline.yaml" > job.log 2>&1 || {
    cat job.log >&2
    exit 1
  }
}

sql "CREATE NAMESPACE lake.raw;
     CREATE TABLE lake.raw.customers (id BIGINT, seq BIGINT, name STRING, deleted BOOLEAN) USING iceberg
       TBLPROPERTIES ('write.parquet.compression-codec'='snappy');
     INSERT INTO lake.raw.customers VALUES (1, 1, 'Alice', false);"
upsert
test -f checkpoint/commits/0
sql "INSERT INTO lake.raw.customers VALUES (1, 2, 'Alicia', false), (1, 3, NULL, true);"
upsert
test -f checkpoint/commits/1
sql "SELECT assert_true(count(1) = 1 AND count_if(id = 1 AND seq = 3 AND name = 'Alicia' AND deleted) = 1)
     FROM lake.raw.customers_streaming_upsert;"
echo "Basis Java $JAVA_VERSION passed: resumed the checkpoint and preserved Alicia at sequence 3."
