package openlakeupsert

import java.util.UUID
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.analysis.UnresolvedRelation
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, MergeIntoTable, UnresolvedWith}

private[openlakeupsert] object SqlValidation {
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
