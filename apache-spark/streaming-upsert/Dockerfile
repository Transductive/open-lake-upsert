# Build from the repository root. Override with a local Basis tag or an immutable GHCR digest.
ARG BASIS_IMAGE=ghcr.io/transductive/basis/spark-jvm-python3:4.1.4
FROM maven:3.10.2-eclipse-temurin-27@sha256:f290c21ed5f807f94c4d9cb4bfd7d73fa2be3b3905ee508130352935eea0e23f AS build
ADD --checksum=sha256:f01b20d7dd6f74bba381a069aebf9f953fe918d6e38fb21b439169e8c0ec6f49 \
    https://repo.maven.apache.org/maven2/org/scala-sbt/sbt-launch/1.13.2/sbt-launch-1.13.2.jar /tmp/sbt.jar
# Use the same sbt project and Zinc analysis for the core and reporting stages.
# Loading the build definitions does not resolve the optional Lakecursor SDK.
WORKDIR /src
COPY LICENSE build.sbt ./
COPY project/build.properties project/LakecursorBuild.scala project/
COPY duckdb/microbatch-upsert/build.sbt duckdb/microbatch-upsert/
COPY apache-spark/lakecursor-plugin/build.sbt apache-spark/lakecursor-plugin/
COPY apache-spark/delta-lakecursor-plugin/build.sbt apache-spark/delta-lakecursor-plugin/
COPY apache-spark/streaming-upsert/build.sbt apache-spark/streaming-upsert/
COPY shared/src/main/scala shared/src/main/scala
COPY apache-spark/streaming-upsert/src/main/scala apache-spark/streaming-upsert/src/main/scala
RUN --mount=type=cache,target=/root/.sbt \
    --mount=type=cache,target=/root/.cache/coursier \
    printf '[repositories]\ncentral: https://repo.maven.apache.org/maven2/\n' > /tmp/repos && \
    java -XX:ActiveProcessorCount=4 -Dsbt.override.build.repos=true -Dsbt.repository.config=/tmp/repos \
      -jar /tmp/sbt.jar streamingUpsert/stageBasis && \
    test ! -e target/lakecursor

# Resolve and package the optional readers only for the reporting targets.
FROM build AS plugin-build
COPY apache-spark/lakecursor-plugin/src/main apache-spark/lakecursor-plugin/src/main
COPY apache-spark/delta-lakecursor-plugin/src/main apache-spark/delta-lakecursor-plugin/src/main
RUN --mount=type=cache,target=/root/.sbt \
    --mount=type=cache,target=/root/.cache/coursier \
    java -XX:ActiveProcessorCount=4 -Dsbt.override.build.repos=true -Dsbt.repository.config=/tmp/repos \
      -jar /tmp/sbt.jar lakecursorPlugin/package deltaLakecursorPlugin/package

FROM ${BASIS_IMAGE} AS basis

# Parquet codecs otherwise extract shared libraries into /tmp at runtime.
# Use the libraries from Basis's own Spark JARs so a noexec tmpfs works.
FROM basis AS codecs
RUN set -eu; arch="$(uname -m)"; zstd_arch="$arch"; \
    if [ "$arch" = x86_64 ]; then zstd_arch=amd64; fi; \
    mkdir /tmp/native; \
    unzip -p "$SPARK_HOME"/jars/zstd-jni-*.jar "linux/$zstd_arch/libzstd-jni-*.so" > /tmp/native/libzstd-jni.so; \
    unzip -p "$SPARK_HOME"/jars/snappy-java-*.jar "org/xerial/snappy/native/Linux/$arch/libsnappyjava.so" > /tmp/native/libsnappyjava.so; \
    test -s /tmp/native/libzstd-jni.so && test -s /tmp/native/libsnappyjava.so

FROM basis AS runtime
# Keep Basis's non-root user and entrypoint. Resolve connectors at build time only.
COPY --chmod=0644 LICENSE /opt/spark/open-lake-upsert.LICENSE
COPY --from=codecs --chown=0:0 /tmp/native/ /opt/spark/native/
ENV JAVA_TOOL_OPTIONS="-DZstdNativePath=/opt/spark/native/libzstd-jni.so -Dorg.xerial.snappy.lib.path=/opt/spark/native"
COPY --from=build --chmod=0644 /src/apache-spark/streaming-upsert/target/basis/open-lake-upsert.jar /opt/spark/
RUN --mount=from=build,source=/src/apache-spark/streaming-upsert/target/basis/required-jars,target=/tmp/required-jars \
    set -eu; test "$(id -u):$(id -g)" = 9999:9999; \
    test -r "$SPARK_HOME/open-lake-upsert.jar"; test ! -w "$SPARK_HOME/open-lake-upsert.jar"; \
    while read -r jar; do \
      test -r "$SPARK_HOME/jars/$jar" || { echo "Missing expected runtime JAR: $jar" >&2; exit 1; }; \
    done < /tmp/required-jars

CMD ["spark-submit", "--master", "local[2]", "--class", "openlakeupsert.Main", "/opt/spark/open-lake-upsert.jar", "/config/pipeline.yaml"]

FROM runtime AS delta
ADD --chmod=0644 --checksum=sha256:beeb82fcfb3b59813aa90361a293641e8bc50bf2efff70c518099d4b2430389a \
    https://repo.maven.apache.org/maven2/io/delta/delta-spark_4.1_2.13/4.5.0/delta-spark_4.1_2.13-4.5.0.jar \
    /opt/spark/jars/
ADD --chmod=0644 --checksum=sha256:995fb0ddb2b4bcbde287abe5094d75fb460df5b3e343e2a7bb2accd6b838a25e \
    https://repo.maven.apache.org/maven2/io/delta/delta-storage/4.5.0/delta-storage-4.5.0.jar \
    /opt/spark/jars/
ADD --chmod=0644 --checksum=sha256:d691474c217718b14bcfcbd9c9dea93fea5f42dff8b660db9a523dcff5c9488f \
    https://repo.maven.apache.org/maven2/io/delta/delta-kernel-api/4.5.0/delta-kernel-api-4.5.0.jar \
    /opt/spark/jars/
ADD --chmod=0644 --checksum=sha256:bce0b1bd18f23084608814d0ad899abc1d8665a31e878796d12339a486c05514 \
    https://repo.maven.apache.org/maven2/io/delta/delta-kernel-defaults/4.5.0/delta-kernel-defaults-4.5.0.jar \
    /opt/spark/jars/
RUN --mount=from=build,source=/src/apache-spark/streaming-upsert/target/basis/delta-jars,target=/tmp/required-jars \
    set -eu; while read -r jar; do test -r "$SPARK_HOME/jars/$jar"; done < /tmp/required-jars

FROM runtime AS iceberg
ADD --chmod=0644 --checksum=sha256:3123c3798af642dd537230923548e013ef41cc28b6626e5225808cf5670a0f82 \
    https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/1.12.0/iceberg-spark-runtime-4.1_2.13-1.12.0.jar \
    /opt/spark/jars/
ADD --chmod=0644 --checksum=sha256:dd7e49ffa4ac9b215bed846581991259e3aec9bb2fa08d6cec029c46cd66d957 \
    https://repo.maven.apache.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.12.0/iceberg-aws-bundle-1.12.0.jar \
    /opt/spark/jars/
RUN --mount=from=build,source=/src/apache-spark/streaming-upsert/target/basis/iceberg-jars,target=/tmp/required-jars \
    set -eu; while read -r jar; do test -r "$SPARK_HOME/jars/$jar"; done < /tmp/required-jars

FROM delta AS delta-lakecursor
COPY --from=plugin-build --chmod=0644 /src/apache-spark/delta-lakecursor-plugin/target/open-lake-upsert-delta-lakecursor.jar /opt/spark/
CMD ["spark-submit", "--master", "local[2]", "--jars", "/opt/spark/open-lake-upsert-delta-lakecursor.jar", "--class", "openlakeupsert.Main", "/opt/spark/open-lake-upsert.jar", "/config/pipeline.yaml"]

FROM iceberg AS lakecursor
COPY --from=plugin-build --chmod=0644 /src/apache-spark/lakecursor-plugin/target/open-lake-upsert-lakecursor.jar /opt/spark/
CMD ["spark-submit", "--master", "local[2]", "--jars", "/opt/spark/open-lake-upsert-lakecursor.jar", "--class", "openlakeupsert.Main", "/opt/spark/open-lake-upsert.jar", "/config/pipeline.yaml"]

# Keep the default image free of optional plugins.
FROM iceberg AS core
