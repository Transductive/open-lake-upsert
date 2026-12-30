package openlakeupsert

private[openlakeupsert] object MergeSql {
  def quote(name: String): String = "`" + name.replace("`", "``") + "`"

  def generate(config: Config, columns: Seq[String], sink: String, view: String, active: String): String = {
    val merge = config.merge
    val on = merge.primaryKeys.map(quote).map(key => s"t.$key = s.$key").mkString(" AND ")
    val order = config.orderBy.map(quote)
    def version(alias: String): String = order.map(name => s"$alias.$name").mkString("struct(", ", ", ")")
    val newer = if (order.isEmpty) "" else s" AND ${version("s")} > ${version("t")}"

    // A delete can advance the version while the stored payload is newer than any active row in this batch.
    val markerFields = config.orderBy ++ merge.softDelete.map(_.column)
    val activeRow = s"s.${quote(active)}"
    val keepPayload = merge.softDelete.map { _ =>
      val stale = s"$activeRow IS NULL OR ${version(activeRow)} <= ${version("t")}"
      val changes = markerFields.map(quote).map(name => s"$name = s.$name").mkString(", ")
      s"WHEN MATCHED$newer AND ($stale) THEN UPDATE SET $changes"
    }

    def incoming(name: String): String = {
      val field = quote(name)
      if (merge.softDelete.isEmpty || markerFields.contains(name) || merge.primaryKeys.contains(name)) s"s.$field"
      else s"IF($activeRow IS NULL, s.$field, $activeRow.$field)"
    }
    val assignments = columns.map(name => s"${quote(name)} = ${incoming(name)}").mkString(", ")
    val names = columns.map(quote).mkString(", ")
    val values = columns.map(incoming).mkString(", ")
    s"""MERGE INTO $sink AS t
       |USING $view AS s
       |ON $on
       |${keepPayload.getOrElse("")}
       |WHEN MATCHED$newer THEN UPDATE SET $assignments
       |WHEN NOT MATCHED THEN INSERT ($names) VALUES ($values)""".stripMargin
  }
}
