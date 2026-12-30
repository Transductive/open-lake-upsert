package openlakeupsert

import org.apache.spark.sql.catalyst.expressions.Literal

/** The two statements submitted by foreachBatch, in execution order. */
final case class BatchSql(dedupe: String, merge: String)

object BatchSql {
  import MergeSql.quote

  def generate(
      config: Config,
      columns: Seq[String],
      sink: String,
      inputView: String = "raw_batch",
      outputView: String = "deduped_batch"
  ): BatchSql = {
    config.validate()
    // Keep helper names readable without shadowing a source column.
    var prefix = "__olu_"
    while (columns.exists(_.regionMatches(true, 0, prefix, 0, prefix.length))) prefix += "_"
    val active = prefix + "latest_active"
    val input = quote(inputView)
    val output = quote(outputView)
    val query = config.dedupe.sql match {
      case Some(sql) => customQuery(config, sql, input, active, prefix + "count")
      case None => rankedQuery(config, input, active, prefix + "rank", prefix + "next_version")
    }
    val merge = config.merge.sql match {
      case Some(sql) => sql.replace("{{sink}}", sink).replace("{{batch}}", output)
      case None => MergeSql.generate(config, columns, sink, output, active)
    }
    BatchSql(s"CREATE TEMPORARY VIEW $output AS\n$query", merge)
  }

  private def nulls(names: Seq[String]): String =
    names.map(name => s"${quote(name)} IS NULL").mkString(" OR ")

  private def checkedInput(config: Config, input: String): String = {
    val versionCheck = config.merge.softDelete.map { _ =>
      s"\n    WHEN ${nulls(config.orderBy)} THEN raise_error('Null soft-delete sequence or event time')"
    }.getOrElse("")
    s"""checked_input AS (
       |  SELECT *
       |  FROM $input
       |  WHERE CASE
       |    WHEN ${nulls(config.merge.primaryKeys)} THEN raise_error('Null primary key in upsert batch')$versionCheck
       |    ELSE TRUE
       |  END
       |)""".stripMargin
  }

  private def activeRow(marker: SoftDelete): String = {
    val values = marker.values.map(value => Literal(value).sql).mkString(", ")
    val deleted = s"CAST(${quote(marker.column)} AS STRING) IN ($values)"
    s"CASE WHEN NOT COALESCE($deleted, FALSE) THEN STRUCT(events.*) END"
  }

  private def rankedQuery(config: Config, input: String, active: String, rank: String, next: String): String = {
    val keys = config.merge.primaryKeys.map(quote).mkString(", ")
    val order = config.orderBy.map(quote)
    val sort = order.map(name => s"$name DESC NULLS LAST").mkString(", ")
    val window = s"PARTITION BY $keys ORDER BY $sort"
    val version = order.mkString("STRUCT(", ", ", ")")
    val softDelete = config.merge.softDelete
    val payload = softDelete.map { marker =>
      s""",
         |    FIRST_VALUE(${activeRow(marker)}) IGNORE NULLS
         |      OVER ($window
         |            ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS $active,
         |    LEAD($version) OVER event_order AS $next""".stripMargin
    }.getOrElse("")
    val exclude = if (softDelete.isDefined) s"$rank, $next" else rank
    val winner = if (softDelete.isEmpty) s"$rank = 1" else
      s"""CASE
         |  WHEN $version = $next THEN raise_error('Duplicate soft-delete version. Add a tie-breaker')
         |  ELSE $rank = 1
         |END""".stripMargin

    s"""WITH ${checkedInput(config, input)},
       |ranked AS (
       |  SELECT events.*,
       |    ROW_NUMBER() OVER event_order AS $rank$payload
       |  FROM checked_input AS events
       |  WINDOW event_order AS ($window)
       |)
       |SELECT * EXCEPT ($exclude)
       |FROM ranked
       |WHERE $winner""".stripMargin
  }

  private def customQuery(config: Config, sql: String, input: String, active: String, count: String): String = {
    val keys = config.merge.primaryKeys
    if (keys.isEmpty) return sql.replace("{{batch}}", input)

    val query = sql.trim.stripSuffix(";").replace("{{batch}}", "checked_input")
    val payload = config.merge.softDelete.map(marker => s",\n    ${activeRow(marker)} AS $active").getOrElse("")
    val versionCheck = config.merge.softDelete.map { _ =>
      s"\n  WHEN ${nulls(config.orderBy)} THEN raise_error('Null version after dedupe.sql')"
    }.getOrElse("")
    s"""WITH ${checkedInput(config, input)},
       |custom_rows AS (
       |$query
       |),
       |counted AS (
       |  SELECT events.*$payload,
       |    COUNT(*) OVER (PARTITION BY ${keys.map(quote).mkString(", ")}) AS $count
       |  FROM custom_rows AS events
       |)
       |SELECT * EXCEPT ($count)
       |FROM counted
       |WHERE CASE
       |  WHEN ${nulls(keys)} THEN raise_error('Null primary key after dedupe.sql')$versionCheck
       |  WHEN $count > 1 THEN raise_error('dedupe.sql returned multiple rows per key')
       |  ELSE TRUE
       |END""".stripMargin
  }
}
