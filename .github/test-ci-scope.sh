#!/usr/bin/env bash
# Exercise real git diffs without touching the checkout.
set -euo pipefail
script="$(git rev-parse --show-toplevel)/.github/ci-scope.sh"
repo=$(mktemp -d)
trap 'rm -rf -- "$repo"' EXIT
cd "$repo"
git init -q
git config core.autocrlf false
git config user.name CI
git config user.email ci@example.invalid
git commit -qm base --allow-empty

check() {
  local expected=$1 path base actual
  shift
  base=$(git rev-parse HEAD)
  for path in "$@"; do
    mkdir -p "$(dirname "$path")"
    echo change >> "$path"
  done
  git add .
  git commit -qm change --allow-empty
  : > .git/scope
  GITHUB_EVENT_NAME="${event:-pull_request}" GITHUB_REF="${ref:-refs/heads/main}" \
    BASE_SHA="${before-$base}" GITHUB_OUTPUT="$repo/.git/scope" bash "$script"
  actual=$(paste -sd, .git/scope)
  if [[ "$actual" != "$expected" ]]; then
    echo "Expected $expected for $*, got $actual" >&2
    exit 1
  fi
}

spark=apache-spark/streaming-upsert
duck=duckdb/microbatch-upsert/src/main/scala/openlakeupsert/DuckDbUpsert.scala
iceberg="$spark/src/main/scala/openlakeupsert/IcebergTables.scala"
delta="$spark/src/main/scala/openlakeupsert/DeltaTables.scala"
check mode=docs .github/CODEOWNERS .github/dependabot.yml
check mode=docs .github/workflows/pages.yml site/index.html
check mode=docs README.md site/index.html
check mode=duckdb "$duck" README.md
check mode=iceberg "$iceberg" "$spark/tests/basis-smoke.sh"
check mode=iceberg apache-spark/lakecursor-plugin/src/Plugin.scala
event=push check mode=delta "$delta" "$spark/tests/delta-smoke.sh"
check mode=delta apache-spark/delta-lakecursor-plugin/src/Plugin.scala
check mode=full "$iceberg" "$delta"
check mode=full "$duck" shared/src/Config.scala
check mode=full "$delta" "$spark/Dockerfile"
check mode=full apache-spark/lakecursor-test/LakecursorServer.scala
check mode=full build.sbt
check mode=full .github/workflows/ci.yml
check mode=full
before=missing check mode=full "$duck"
event=workflow_dispatch check mode=full README.md
git mv "$delta" retired.md
check mode=full "$iceberg"
