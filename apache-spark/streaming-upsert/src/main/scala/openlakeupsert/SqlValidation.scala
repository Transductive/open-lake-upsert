package openlakeupsert

import java.util.UUID
import org.apache.iceberg.Table
import org.apache.iceberg.spark.source.SparkTable
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.analysis.{UnresolvedIdentifier, UnresolvedRelation}
import org.apache.spark.sql.catalyst.plans.logical.{CreateTable, LogicalPlan, MergeIntoTable, SubqueryAlias, UnresolvedWith}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import scala.util.control.NonFatal

private[openlakeupsert] object SqlValidation {
  def checking[A](setting: String)(check: => A): A =
    try check
    catch {
      case NonFatal(e) => throw new IllegalArgumentException(s"Invalid $setting. ${e.getMessage}", e)
    }

  def renderCreate(spark: SparkSession, ddl: String, source: TableRef, sink: TableRef): String =
    checking("sink.createSql") {
      val parser = spark.sessionState.sqlParser
      val marker = "sink_" + UUID.randomUUID().toString.replace("-", "")
      val template = ddl.replace("{{source}}", source.sql)
      val message = "Expected one CREATE TABLE [IF NOT EXISTS] {{sink}} (...) USING iceberg"
      parser.parsePlan(template.replace("{{sink}}", marker)) match {
        case create: CreateTable =>
          require(create.name match {
            case id: UnresolvedIdentifier => id.nameParts == Seq(marker)
            case _ => false
          }, message)
          require(create.columns.nonEmpty && create.tableSpec.provider.exists(_.equalsIgnoreCase("iceberg")), message)
        case _ => throw new IllegalArgumentException(message)
      }
      template.replace("{{sink}}", sink.sql)
    }

  def analyzeCreate(spark: SparkSession, sql: String, sink: TableRef): CreateTable = {
    val plan = spark.sessionState.sqlParser.parsePlan(sql)
    spark.sessionState.executePlan(plan).analyzed match {
      case create: CreateTable if create.tableName == sink.id &&
          create.tableSpec.provider.exists(_.equalsIgnoreCase("iceberg")) => create
      case _ => throw new IllegalArgumentException(s"Expected CREATE TABLE ${sink.sql} (...) USING iceberg")
    }
  }

  // Resolve the exact MERGE against the proposed or existing table. Stop at analysis.
  def analyzeMerge(spark: SparkSession, sql: String, sink: TableRef, target: Table): Unit = {
    val state = spark.sessionState
    val name = state.sqlParser.parseMultipartIdentifier(sink.sql)
    val catalog = state.catalogManager.catalog(sink.catalog)
    val plan = state.sqlParser.parsePlan(sql).transformDown {
      case table: UnresolvedRelation if table.multipartIdentifier == name =>
        SubqueryAlias(name, DataSourceV2Relation.create(new SparkTable(target), Some(catalog), Some(sink.id)))
    }
    state.executePlan(plan).analyzed
    ()
  }

  def validate(spark: SparkSession, config: Config): Unit = {
    val parser = spark.sessionState.sqlParser
    // Unique names let the parser distinguish table references from comments and string literals.
    val suffix = UUID.randomUUID().toString.replace("-", "")
    val batch = "batch_" + suffix
    val sink = "sink_" + suffix
    val sameName = spark.sessionState.conf.resolver

    // Only follow CTEs that reach the USING query. An unused CTE can mention the batch.
    def readsBatch(plan: LogicalPlan, names: Set[String] = Set(batch)): Boolean = plan match {
      case table: UnresolvedRelation =>
        table.multipartIdentifier.size == 1 && names.exists(sameName(_, table.multipartIdentifier.head))
      case merge: MergeIntoTable => readsBatch(merge.sourceTable, names)
      case cte: UnresolvedWith =>
        var visible = names
        cte.cteRelations.foreach { case (name, query, _) =>
          val usesBatch = readsBatch(query, visible)
          visible = visible.filterNot(sameName(_, name))
          if (usesBatch) visible += name
        }
        readsBatch(cte.child, visible)
      case _ => plan.children.exists(child => readsBatch(child, names))
    }

    config.dedupe.sql.foreach { sql =>
      val query = parser.parseQuery(sql.replace("{{batch}}", batch))
      require(readsBatch(query), "dedupe.sql must query {{batch}}")
    }

    config.merge.sql.foreach { sql =>
      val plan = parser.parsePlan(sql.replace("{{sink}}", sink).replace("{{batch}}", batch))
      val statement = plan match {
        case cte: UnresolvedWith => cte.child
        case other => other
      }
      statement match {
        case merge: MergeIntoTable =>
          val targetsSink = merge.targetTable.exists {
            case table: UnresolvedRelation => table.multipartIdentifier == Seq(sink)
            case _ => false
          }
          require(targetsSink && readsBatch(plan), "merge.sql must MERGE INTO {{sink}} using {{batch}}")
        case _ => throw new IllegalArgumentException("merge.sql must be a single MERGE INTO statement")
      }
    }
  }
}
