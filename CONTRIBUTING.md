# Contributing to Open Lake Upsert

## Build and test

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

For changes to streaming behavior, run the [Iceberg](README.md#try-it-locally)
or [Delta Lake](docs/delta.md#try-it-locally) Docker example. Include a
restart test when changing checkpoint, ordering or delete behavior. Keep the
core JAR independent of Lakecursor.

## Pull requests

Open a pull request into `main` from a topic branch. Direct pushes to `main`
are blocked. Describe the behavior change, tests and any effect on existing
tables or checkpoints. Use synthetic data and remove credentials from logs.

Resolve review conversations, pass `Scala tests and packages` and
`Basis images and Iceberg checkpoint recovery`, and obtain approval from
[@MarquisC](https://github.com/MarquisC) before squash merging. Only @MarquisC
can override review or CI requirements through a pull request.

[Report suspected vulnerabilities privately](SECURITY.md).
