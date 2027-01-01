# Contributing to Open Lake Upsert

## Build and Test

Use JDK 17 and sbt from the repository root to match [CI](.github/workflows/ci.yml).
Changes confined to documentation, CODEOWNERS, Dependabot configuration or
the Pages workflow skip sbt and Docker. The site has its own static checks.
The [CI classifier](.github/ci-scope.sh) selects checks for
changes confined to one component.

- DuckDB sources run `sbt -batch microbatchUpsert/test microbatchUpsert/package` without Spark or Docker.
- Iceberg or Delta changes run the shared Spark tests and the selected format's
  suite, reporting plugin checks and two Docker smoke tests.
- Shared code, build definitions, mixed changes, unknown paths and manual runs
  exercise the full build and both formats.

The first command tests and packages Spark and DuckDB. The other commands test and package
the optional adapters using the pinned Lakecursor reader SDK.

```sh
sbt -batch test package
sbt -batch lakecursorPlugin/test lakecursorPlugin/package
sbt -batch deltaLakecursorPlugin/test deltaLakecursorPlugin/package
```

For changes to streaming behavior, run the [Iceberg](docs/iceberg-example.md#try-it-locally)
or [Delta Lake](docs/delta.md#try-it-locally) Docker example. Include a
restart test when changing checkpoint, ordering or delete behavior. Keep the
core JAR independent of Lakecursor.

## Debugging in IntelliJ IDEA

Compare how the same configuration parser handles Delta and Iceberg.
The test reads local YAML files. It needs no running Spark cluster,
catalog or cloud credentials.

1. Install the Scala plugin. Open the root [build.sbt](build.sbt) as an
   sbt project and let the import finish. Use JDK 17 to match CI or JDK 21
   for this example.
2. Open [ConfigSuite.scala](apache-spark/streaming-upsert/src/test/scala/openlakeupsert/ConfigSuite.scala).
   In the first test, break on `val glue = read("glue")`. By that point
   the parser has loaded both the Delta and REST examples.
3. Use the gutter beside `ConfigSuite` to [debug the suite](https://www.jetbrains.com/help/idea/run-debug-and-test-scala.html)
   with the **MUnit** runner. Set its working directory to
   `apache-spark/streaming-upsert` inside the checkout. The test resolves
   `examples/` relative to that directory.
4. Inspect `delta.isDelta` and `rest.format`. Expect `true` and `"iceberg"`.
   Step into `read` to follow the Glue example through
   [Config.parse](shared/src/main/scala/openlakeupsert/Config.scala).

For a terminal check, run `sbt "streamingUpsert/testOnly openlakeupsert.ConfigSuite"`
from the repository root. sbt forks the test JVM, so a debugger attached
only to the sbt process will miss the breakpoint.

## Package a Single Component

| Component | Status | Build from the repository root |
| --- | --- | --- |
| [Spark streaming upsert](apache-spark/streaming-upsert/) | Runs on [Basis](docs/spark.md#run-spark-on-basis) or [spark-submit](docs/spark.md#run-spark) | `sbt streamingUpsert/package` |
| [Lakecursor for Iceberg](apache-spark/lakecursor-plugin/) | [Optional snapshot progress and lag](docs/spark.md#optional-lakecursor-reporting) | `sbt lakecursorPlugin/package` |
| [Lakecursor for Delta](apache-spark/delta-lakecursor-plugin/) | [Optional CDF commit progress and lag](docs/delta.md#optional-lakecursor-reporting) | `sbt deltaLakecursorPlugin/package` |
| [DuckDB micro-batch upsert](duckdb/microbatch-upsert/) | Experimental scaffold. Validates YAML only. | `sbt microbatchUpsert/package` |

The default build skips the Lakecursor SDK. See [the subproject guide](docs/spark.md#build-the-subprojects)
for JAR locations and [deployment](docs/deployment.md) for runtime configuration.

## Pull Requests

Open a pull request into `main` from a topic branch. Direct pushes to `main`
are blocked. Describe the behavior change, tests and any effect on existing
tables or checkpoints. Use synthetic data and remove credentials from logs.

Resolve review conversations, pass `Scala tests and packages` and
`Basis images and Iceberg checkpoint recovery`, and obtain approval from
[@MarquisC](https://github.com/MarquisC) before squash merging. Only @MarquisC
can override review or CI requirements through a pull request.

[Report suspected vulnerabilities privately](SECURITY.md).
