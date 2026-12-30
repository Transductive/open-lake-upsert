package openlakeupsert

import java.util.UUID
import org.apache.iceberg.spark.{Spark3Util, SparkSchemaUtil}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.analysis.{UnresolvedIdentifier, UnresolvedRelation}
import org.apache.spark.sql.catalyst.plans.logical.{CreateTable, LogicalPlan, MergeIntoTable, SubqueryAlias, UnresolvedWith}
import org.apache.spark.sql.catalyst.plans.logical.{SetWriteDistributionAndOrdering, SortOrderParserUtil}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.connector.catalog.{SupportsRowLevelOperations, TableCapability}
import org.apache.spark.sql.connector.write.{LogicalWriteInfo, RowLevelOperation, RowLevelOperationBuilder, RowLevelOperationInfo}
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap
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
          create.tableSpec.provider.exists(_.equalsIgnoreCase("iceberg")) =>
        // Check the plugin's transforms before Spark can publish a new sink.
        Spark3Util.toPartitionSpec(SparkSchemaUtil.convert(create.tableSchema), create.partitioning.toArray)
        create
      case _ => throw new IllegalArgumentException(s"Expected CREATE TABLE ${sink.sql} (...) USING iceberg")
    }
  }

  def analyzeSort(spark: SparkSession, sql: String, schema: StructType): Unit = {
    spark.sessionState.sqlParser.parsePlan(sql) match {
      case order: SetWriteDistributionAndOrdering if order.sortOrder.nonEmpty =>
        new SortOrderParserUtil().collectSortOrder(SparkSchemaUtil.convert(schema), order.sortOrder)
        ()
      case _ => throw new IllegalArgumentException("Expected a WRITE ORDERED BY clause")
    }
  }

  // Live tables resolve through Spark's catalog. Only substitute a relation for an
  // uncommitted CREATE or ADD COLUMNS. Never run the command during verification.
  def analyzeMerge(spark: SparkSession, sql: String, sink: TableRef, preview: Option[StructType]): Unit = {
    val state = spark.sessionState
    val parsed = state.sqlParser.parsePlan(sql)
    val plan = preview.fold(parsed) { fields =>
      val catalog = state.catalogManager.catalog(sink.catalog)
      val target = new PreviewTable(sink.sql, fields)
      parsed.transformDown {
        case table: UnresolvedRelation if table.multipartIdentifier == sink.parts =>
          SubqueryAlias(sink.parts, DataSourceV2Relation.create(target, Some(catalog), Some(sink.id)))
      }
    }
    state.executePlan(plan).analyzed
    ()
  }

  // Spark checks MERGE assignments against row-level table capabilities. A temp view
  // alone would skip those checks. This schema-only table cannot read or write data.
  private final class PreviewTable(sqlName: String, fields: StructType) extends SupportsRowLevelOperations {
    override def name(): String = sqlName
    override def schema(): StructType = fields
    override def capabilities(): java.util.Set[TableCapability] =
      java.util.EnumSet.of(TableCapability.BATCH_READ, TableCapability.BATCH_WRITE)

    override def newRowLevelOperationBuilder(info: RowLevelOperationInfo): RowLevelOperationBuilder =
      () => new RowLevelOperation {
        override def command(): RowLevelOperation.Command = info.command()
        override def newScanBuilder(options: CaseInsensitiveStringMap): Nothing =
          throw new UnsupportedOperationException("Cannot scan a proposed sink")
        override def newWriteBuilder(write: LogicalWriteInfo): Nothing =
          throw new UnsupportedOperationException("Cannot write to a proposed sink")
      }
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
