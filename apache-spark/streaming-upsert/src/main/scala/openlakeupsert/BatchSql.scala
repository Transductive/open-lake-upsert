package openlakeupsert

import org.apache.spark.sql.catalyst.expressions.Literal
import org.apache.spark.sql.types.StructType

/** The two data-processing statements. BatchWriter manages the temporary cache. */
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
    val mapping = SqlValidation.preview(config)
    build(mapping.resolveSource(config, columns), columns, sink, inputView, outputView, mapping, None)
  }

  def generate(config: Config, schema: StructType, sink: String): BatchSql =
    generate(config, schema, sink, "raw_batch", "deduped_batch")

  def generate(config: Config, schema: StructType, sink: String, inputView: String, outputView: String): BatchSql = {
    config.validate()
    val mapping = SqlValidation.preview(config)
    val columns = schema.fieldNames.toSeq
    build(mapping.resolveSource(config, columns), columns, sink, inputView, outputView, mapping, Some(schema))
  }

  private[openlakeupsert] def build(config: Config, columns: Seq[String], sink: String,
      inputView: String, outputView: String, mapping: SqlValidation.Mapping, schema: Option[StructType]): BatchSql = {
    val inputs = if (config.isDelta) DeltaChanges.input(columns) else columns
    val projected = mapping.projected.getOrElse(inputs)
    // Keep helper names readable without shadowing a source column.
    var prefix = "__olu_"
    while ((inputs ++ projected).exists(_.regionMatches(true, 0, prefix, 0, prefix.length))) prefix += "_"
    val active = prefix + "latest_active"
    val input = quote(inputView)
    val output = quote(outputView)
    val deleted = config.merge.softDelete.map { marker =>
      schema match {
        case Some(fields) => SoftDeleteSql.predicate(marker, fields(marker.column).dataType)
        case None =>
          // The legacy names-only SQL preview has no source types.
          val values = marker.values.map(value => Literal(value).sql).mkString(", ")
          s"CAST(${quote(marker.column)} AS STRING) IN ($values)"
      }
    }
    val query = config.dedupe.sql match {
      case Some(sql) => customQuery(config, sql, input, inputs, projected, active, prefix + "count", deleted)
      case None => rankedQuery(config, input, inputs, active, prefix + "rank", deleted)
    }
    val merge = config.merge.sql match {
      case Some(sql) => sql.replace("{{sink}}", sink).replace("{{batch}}", output)
      case None if config.isDelta => DeltaChanges.merge(config.merge.primaryKeys, projected, sink, output)
      case None => MergeSql.generate(config, projected, sink, output, active, mapping.sameName)
    }
    BatchSql(s"CREATE TEMPORARY VIEW $output AS\n$query", merge)
  }

  private def nulls(names: Seq[String]): String =
    names.map(name => s"${quote(name)} IS NULL").mkString(" OR ")

  private def selectList(columns: Seq[String], prefix: String = ""): String =
    columns.map(name => prefix + quote(name)).mkString(", ")

  private def checkedInput(config: Config, input: String, columns: Seq[String]): String = {
    val versionCheck = config.merge.softDelete.map { _ =>
      s"\n    WHEN ${nulls(config.orderBy)} THEN raise_error('Null soft-delete sequence or event time')"
    }.getOrElse("")
    s"""checked_input AS (
       |  SELECT ${selectList(columns)}
       |  FROM $input
       |  WHERE CASE
       |    WHEN ${nulls(config.merge.primaryKeys)} THEN raise_error('Null primary key in upsert batch')$versionCheck
       |    ELSE TRUE
       |  END
       |)""".stripMargin
  }

  private def activeRow(deleted: String, columns: Seq[String]): String =
    s"CASE WHEN NOT COALESCE($deleted, FALSE) THEN STRUCT(${selectList(columns, "events.")}) END"

  private def rankedQuery(config: Config, input: String, columns: Seq[String], active: String, rank: String,
                          deleted: Option[String]): String = {
    val keys = config.merge.primaryKeys.map(quote).mkString(", ")
    val sort = if (config.isDelta) DeltaChanges.order else config.orderBy.map(name => s"${quote(name)} DESC NULLS LAST").mkString(", ")
    val window = s"PARTITION BY $keys ORDER BY $sort"
    val payload = deleted.map { predicate =>
      s""",
         |    FIRST_VALUE(${activeRow(predicate, columns)}) IGNORE NULLS
         |      OVER ($window
         |            ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS $active""".stripMargin
    }.getOrElse("")

    s"""WITH ${checkedInput(config, input, columns)},
       |ranked AS (
       |  SELECT ${selectList(columns, "events.")},
       |    ROW_NUMBER() OVER event_order AS $rank$payload
       |  FROM checked_input AS events
       |  WINDOW event_order AS ($window)
       |)
       |SELECT ${selectList(columns ++ config.merge.softDelete.map(_ => active))}
       |FROM ranked
       |WHERE $rank = 1""".stripMargin
  }

  private def customQuery(config: Config, sql: String, input: String, columns: Seq[String],
                          projected: Seq[String], active: String, count: String, deleted: Option[String]): String = {
    val keys = config.merge.primaryKeys
    if (keys.isEmpty) return sql.replace("{{batch}}", input)

    val query = sql.trim.stripSuffix(";").replace("{{batch}}", "checked_input")
    val payload = deleted.map(predicate => s",\n    ${activeRow(predicate, projected)} AS $active").getOrElse("")
    val versionCheck = config.merge.softDelete.map { _ =>
      s"\n  WHEN ${nulls(config.orderBy)} THEN raise_error('Null version after dedupe.sql')"
    }.getOrElse("")
    s"""WITH ${checkedInput(config, input, columns)},
       |custom_rows AS (
       |$query
       |),
       |counted AS (
       |  SELECT ${selectList(projected, "events.")}$payload,
       |    COUNT(1) OVER (PARTITION BY ${keys.map(quote).mkString(", ")}) AS $count
       |  FROM custom_rows AS events
       |)
       |SELECT ${selectList(projected ++ config.merge.softDelete.map(_ => active))}
       |FROM counted
       |WHERE CASE
       |  WHEN ${nulls(keys)} THEN raise_error('Null primary key after dedupe.sql')$versionCheck
       |  WHEN $count > 1 THEN raise_error('dedupe.sql returned multiple rows per key')
       |  ELSE TRUE
       |END""".stripMargin
  }
}
