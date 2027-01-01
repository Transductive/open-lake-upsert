#!/usr/bin/env bash
# Compare the checked-out merge result to its base, or the entire push to its previous tip.
# Disabling rename detection keeps the deleted source visible for code renamed into docs.
set -euo pipefail
cd "$(git rev-parse --show-toplevel)"
# Documentation and repository metadata that cannot affect the build.
non_code=(
  ':(exclude).github/CODEOWNERS'
  ':(exclude).github/dependabot.yml'
  ':(exclude).github/workflows/pages.yml' # Checked by the project site workflow.
  ':(exclude,glob)**/*.md'
  ':(exclude,glob)docs/**/*.'{png,svg}
  ':(exclude,glob)site/**/*.'{css,html,js,png,jpg,svg,txt,woff2,scss}
)

# Keep build definitions shared. The Spark image loads every module's build.sbt.
spark=apache-spark/streaming-upsert
duckdb=(duckdb/microbatch-upsert/src duckdb/microbatch-upsert/project)
iceberg=(
  apache-spark/lakecursor-plugin/src
  "$spark/src/main/scala/openlakeupsert/IcebergTables.scala"
  "$spark/src/test/scala/openlakeupsert/SparkUpsertSuite.scala"
  "$spark/tests/basis-smoke.sh" "$spark/examples/"{custom,glue,rest}.yaml
)
delta=(
  apache-spark/delta-lakecursor-plugin/src
  "$spark/src/main/scala/openlakeupsert/Delta"{Changes,Tables}.scala
  "$spark/src/test/scala/openlakeupsert/DeltaUpsertSuite.scala"
  "$spark/tests/delta-smoke.sh" "$spark/examples/delta.yaml"
)

mode=full
if [[ "$GITHUB_EVENT_NAME" == pull_request ||
      ("$GITHUB_EVENT_NAME" == push && "$GITHUB_REF" == refs/heads/main) ]] &&
   [[ "$BASE_SHA" =~ ^[0-9a-f]{40}$ ]] && git cat-file -e "$BASE_SHA^{commit}" 2>/dev/null; then
  diff=(git diff --quiet --no-renames --ignore-submodules=none "$BASE_SHA" HEAD --)
  if "${diff[@]}" .; then
    echo "Empty change set, running all checks"
  elif [[ $? == 1 ]]; then
    # Only narrow the run if a single component accounts for the entire code diff.
    code=(. "${non_code[@]}")
    if "${diff[@]}" "${code[@]}"; then
      mode=docs
    elif [[ $? == 1 ]] && "${diff[@]}" "${code[@]}" "${duckdb[@]/#/:(exclude)}"; then
      mode=duckdb
    elif [[ $? == 1 ]] && "${diff[@]}" "${code[@]}" "${iceberg[@]/#/:(exclude)}"; then
      mode=iceberg
    elif [[ $? == 1 ]] && "${diff[@]}" "${code[@]}" "${delta[@]/#/:(exclude)}"; then
      mode="delta"
    fi
  fi
fi

echo "Validation scope: $mode"
echo "mode=$mode" >> "$GITHUB_OUTPUT"
