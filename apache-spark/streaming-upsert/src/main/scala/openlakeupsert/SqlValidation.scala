package openlakeupsert

import java.util.UUID
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.analysis.{UnresolvedIdentifier, UnresolvedRelation}
import org.apache.spark.sql.catalyst.analysis.{MultiAlias, Star, UnresolvedAlias, UnresolvedAttribute}
import org.apache.spark.sql.catalyst.expressions.{Alias, NamedExpression}
import org.apache.spark.sql.catalyst.parser.{CatalystSqlParser, ParserInterface}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, InsertAction, InsertStarAction, Project, SetOperation, Union, UpdateAction, UpdateStarAction}
import org.apache.spark.sql.catalyst.plans.logical.{AddColumns, CreateTable, LogicalPlan, MergeIntoTable, SubqueryAlias, UnresolvedWith}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.connector.catalog.{SupportsRowLevelOperations, TableCapability}
import org.apache.spark.sql.connector.write.{LogicalWriteInfo, RowLevelOperation, RowLevelOperationBuilder, RowLevelOperationInfo}
import org.apache.spark.sql.types.{DataType, StructField, StructType, TimestampType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import scala.util.control.NonFatal

private[openlakeupsert] object SqlValidation {
  def checking[A](setting: String)(check: => A): A =
    try check
    catch {
      case NonFatal(e) => throw new IllegalArgumentException(s"Invalid $setting. ${e.getMessage}", e)
    }

  private def sqlType(t: DataType): String = if (t == TimestampType) "TIMESTAMP_LTZ" else t.sql

  // Spark can render TIMESTAMP_LTZ as TIMESTAMP and parse it back as TIMESTAMP_NTZ.
  // Compare the parsed command with the intended types before publishing any DDL.
  def validateTypes(sink: TableRef, expected: StructType, parsed: StructType): Unit = {
    require(expected.fieldNames.sameElements(parsed.fieldNames), s"Generated DDL changed column names in ${sink.sql}")
    expected.zip(parsed).foreach { case (before, after) =>
      require(DataType.equalsIgnoreNullability(before.dataType, after.dataType),
        s"Generated DDL for ${sink.sql} changes column '${before.name}' from ${sqlType(before.dataType)} " +
          s"to ${sqlType(after.dataType)}. Check spark.sql.timestampType or supply an explicit sink schema")
    }
  }

  def renderCreate(spark: SparkSession, ddl: String, source: TableRef, sink: TableRef, provider: String): String =
    checking("sink.createSql") {
      val parser = spark.sessionState.sqlParser
      val marker = "sink_" + UUID.randomUUID().toString.replace("-", "")
      val template = ddl.replace("{{source}}", source.sql)
      val message = s"Expected one CREATE TABLE [IF NOT EXISTS] {{sink}} (...) USING $provider"
      parser.parsePlan(template.replace("{{sink}}", marker)) match {
        case create: CreateTable =>
          require(create.name match {
            case id: UnresolvedIdentifier => id.nameParts == Seq(marker)
            case _ => false
          }, message)
          require(create.columns.nonEmpty && create.tableSpec.provider.exists(_.equalsIgnoreCase(provider)), message)
        case _ => throw new IllegalArgumentException(message)
      }
      template.replace("{{sink}}", sink.sql)
    }

  def analyzeCreate(spark: SparkSession, sql: String, sink: TableRef, provider: String): CreateTable = {
    val plan = spark.sessionState.sqlParser.parsePlan(sql)
    spark.sessionState.executePlan(plan).analyzed match {
      case create: CreateTable if create.tableName == sink.id &&
          create.tableSpec.provider.exists(_.equalsIgnoreCase(provider)) =>
        create
      case _ => throw new IllegalArgumentException(s"Expected CREATE TABLE ${sink.sql} (...) USING $provider")
    }
  }

  // Parse the actual ALTER even for a proposed CREATE whose table does not exist yet.
  def addedSchema(spark: SparkSession, sql: String): StructType =
    spark.sessionState.sqlParser.parsePlan(sql) match {
      case add: AddColumns if add.columnsToAdd.forall(_.path.isEmpty) =>
        StructType(add.columnsToAdd.map(c => StructField(c.colName, c.dataType, c.nullable)))
      case _ => throw new IllegalArgumentException("Expected ALTER TABLE ... ADD COLUMNS for top-level fields")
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

  case class Mapping(projected: Option[Seq[String]], written: Option[Seq[String]],
                     sameName: (String, String) => Boolean) {
    def resolve(name: String, columns: Seq[String], table: String): Option[String] = {
      val matches = columns.filter(sameName(_, name))
      require(matches.size <= 1, s"Ambiguous column '$name' in $table. Matches ${matches.mkString(", ")}")
      matches.headOption
    }

    // Use the source spelling in generated SQL and in the checkpoint's key set.
    def resolveSource(config: Config, columns: Seq[String]): Config = {
      def column(name: String): String = resolve(name, columns, config.source.table).getOrElse {
        throw new IllegalArgumentException(s"Unknown column '$name' in ${config.source.table}")
      }
      val merge = config.merge
      val resolved = config.copy(
        merge = merge.copy(primaryKeys = merge.primaryKeys.map(column), orderBy = merge.orderBy.map(column),
          softDelete = merge.softDelete.map(marker => marker.copy(column = column(marker.column)))),
        dedupe = config.dedupe.copy(orderBy = config.dedupe.orderBy.map(column)))
      // Different spellings can refer to one key, ordering field or marker.
      if (resolved != config) resolved.validate()
      resolved
    }
  }

  def validate(spark: SparkSession, config: Config): Mapping =
    inspect(config, spark.sessionState.sqlParser, spark.sessionState.conf.resolver)

  def preview(config: Config): Mapping = SparkSession.getActiveSession match {
    case Some(spark) => validate(spark, config)
    case None if config.spark.get("spark.sql.caseSensitive").exists(_.toBoolean) =>
      inspect(config, CatalystSqlParser, _ == _)
    case None => inspect(config, CatalystSqlParser, _.equalsIgnoreCase(_))
  }

  private def inspect(config: Config, parser: ParserInterface, sameName: (String, String) => Boolean): Mapping = {
    // Unique names let the parser distinguish table references from comments and string literals.
    val suffix = UUID.randomUUID().toString.replace("-", "")
    val batch = "batch_" + suffix
    val sink = "sink_" + suffix

    def distinctNames(names: Seq[String], setting: String): Seq[String] = {
      names.foreach { name =>
        require(name.trim.nonEmpty && names.count(sameName(_, name)) == 1,
          s"$setting has an empty or ambiguous column '$name'. Give each column a distinct name")
      }
      names
    }

    // Inspect syntax before Spark expands stars or invents names for expressions.
    // The parser represents COUNT(*) as COUNT(1) and multiplication as arithmetic.
    def explicitColumns(plan: LogicalPlan, setting: String): Option[Seq[String]] = {
      def names(columns: Seq[NamedExpression]): Seq[String] = {
        val result = columns.flatMap {
          case attr: UnresolvedAttribute => Seq(attr.nameParts.last)
          case alias: Alias => Seq(alias.name)
          case multi: MultiAlias => multi.names
          case alias: UnresolvedAlias => alias.child match {
            case attr: UnresolvedAttribute => Seq(attr.nameParts.last)
            case _ => throw new IllegalArgumentException(s"$setting requires an alias for ${alias.child.sql}")
          }
          case other => throw new IllegalArgumentException(s"$setting requires an explicit column name for ${other.sql}")
        }
        distinctNames(result, setting)
      }
      def visit(node: LogicalPlan): Option[Seq[String]] = {
        val wildcard = node.expressions.exists(_.exists {
          case _: Star | _: UpdateStarAction | _: InsertStarAction => true
          case _ => false
        })
        require(!wildcard, s"$setting must name each column explicitly. Wildcard expansion is not supported")
        val inputs = node.children.map(visit)
        node.subqueries.foreach(visit)
        node match {
          case cte: UnresolvedWith => cte.cteRelations.foreach(entry => visit(entry._2))
          case _ => ()
        }
        node match {
          case project: Project => Some(names(project.projectList))
          case aggregate: Aggregate => Some(names(aggregate.aggregateExpressions))
          case _: Union | _: SetOperation =>
            require(inputs.forall(_.isDefined), s"$setting needs an explicit SELECT list in each branch")
            inputs.head
          case _ if inputs.size == 1 => inputs.head
          case _ => None
        }
      }
      visit(plan)
    }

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

    val projected = config.dedupe.sql.map { sql =>
      val query = parser.parseQuery(sql.replace("{{batch}}", batch))
      require(readsBatch(query), "dedupe.sql must query {{batch}}")
      explicitColumns(query, "dedupe.sql").getOrElse(
        throw new IllegalArgumentException("dedupe.sql needs an explicit SELECT list"))
    }

    val written = config.merge.sql.map { sql =>
      val plan = parser.parsePlan(sql.replace("{{sink}}", sink).replace("{{batch}}", batch))
      explicitColumns(plan, "merge.sql")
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
          val target = merge.targetTable match {
            case alias: SubqueryAlias => alias.identifier.name
            case _ => sink
          }
          val actions = merge.matchedActions ++ merge.notMatchedActions ++ merge.notMatchedBySourceActions
          actions.flatMap { action =>
            val assignments = action match {
              case update: UpdateAction => update.assignments
              case insert: InsertAction => insert.assignments
              case _ => Seq.empty
            }
            // Only direct top-level assignments can drive ADD COLUMNS. Spark resolves nested paths.
            val fields = assignments.flatMap(_.key match {
              case attr: UnresolvedAttribute => attr.nameParts match {
                case Seq(name) => Some(name)
                case Seq(alias, name) if sameName(alias, target) => Some(name)
                case _ => None
              }
              case _ => throw new IllegalArgumentException("merge.sql requires a named assignment target")
            })
            distinctNames(fields, "merge.sql")
          }.distinct
        case _ => throw new IllegalArgumentException("merge.sql must be a single MERGE INTO statement")
      }
    }
    Mapping(projected, written, sameName)
  }
}
