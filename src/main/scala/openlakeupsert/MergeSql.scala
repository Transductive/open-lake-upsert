package openlakeupsert

private[openlakeupsert] object MergeSql {
  def quote(name: String): String = "`" + name.replace("`", "``") + "`"

  def generate(merge: Merge, columns: Seq[String], sink: String, view: String): (String, Map[String, String]) = {
    def assignments(names: Seq[String]): String =
      names.map(quote).map(name => s"$name = s.$name").mkString(", ")

    val on = merge.primaryKeys.map(quote).map(key => s"t.$key = s.$key").mkString(" AND ")
    val order = merge.orderBy.map(quote)
    def version(alias: String): String = order.map(name => s"$alias.$name").mkString("struct(", ", ", ")")
    val newer = if (order.isEmpty) "" else s" AND ${version("s")} > ${version("t")}"

    val deleteValues = merge.softDelete.toSeq.flatMap(_.values).zipWithIndex.map {
      case (value, index) => s"deleted$index" -> value
    }.toMap
    val softDelete = merge.softDelete.map { marker =>
      val values = deleteValues.keys.map(":" + _).mkString(", ")
      val deleted = s"CAST(s.${quote(marker.column)} AS STRING) IN ($values)"
      val changes = assignments((merge.orderBy :+ marker.column).distinct)
      s"WHEN MATCHED$newer AND $deleted THEN UPDATE SET $changes"
    }

    val names = columns.map(quote).mkString(", ")
    val values = columns.map(name => "s." + quote(name)).mkString(", ")
    val sql = s"""MERGE INTO $sink AS t
                 |USING $view AS s
                 |ON $on
                 |${softDelete.getOrElse("")}
                 |WHEN MATCHED$newer THEN UPDATE SET ${assignments(columns)}
                 |WHEN NOT MATCHED THEN INSERT ($names) VALUES ($values)""".stripMargin
    (sql, deleteValues)
  }
}
