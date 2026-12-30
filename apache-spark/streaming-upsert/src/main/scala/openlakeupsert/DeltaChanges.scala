package openlakeupsert

import org.apache.spark.sql.types.StructType

/** Keep change feed metadata in the temporary views only. */
private[openlakeupsert] object DeltaChanges {
  private val metadata = Seq("_change_type", "_commit_version", "_commit_timestamp")
  private def isMetadata(column: String): Boolean = metadata.exists(_.equalsIgnoreCase(column))

  def sourceFields(schema: StructType): StructType = {
    require(metadata.forall(schema.fieldNames.contains), "Delta source did not provide Change Data Feed metadata")
    payload(schema)
  }

  def payload(schema: StructType): StructType = StructType(schema.filterNot(f => isMetadata(f.name)))
  def payload(columns: Seq[String]): Seq[String] = columns.filterNot(isMetadata)
  def input(columns: Seq[String]): Seq[String] = payload(columns) ++ metadata

  // An UPDATE has two images in the same commit. For an unchanged key the
  // postimage wins. If the key moved, the old key has only a preimage.
  val order: String =
    "`_commit_version` DESC, CASE WHEN `_change_type` IN ('insert', 'update_postimage') THEN 1 ELSE 0 END DESC"

  def merge(keys: Seq[String], projected: Seq[String], sink: String, view: String): String = {
    import MergeSql.quote
    require(projected.exists(_.equalsIgnoreCase("_change_type")),
      "Delta dedupe.sql must project _change_type for the generated MERGE")
    val columns = payload(projected).map(quote)
    val on = keys.map(quote).map(key => s"t.$key = s.$key").mkString("\n  AND ")
    val assignments = columns.map(name => s"$name = s.$name").mkString(",\n    ")
    val names = columns.mkString(", ")
    val values = columns.map(name => s"s.$name").mkString(", ")
    // The target never needs a synthetic version column. Spark advances the
    // checkpoint in commit order and replaying a batch repeats the same actions.
    s"""MERGE INTO $sink AS t
       |USING $view AS s
       |ON $on
       |WHEN MATCHED AND s.`_change_type` IN ('delete', 'update_preimage') THEN DELETE
       |WHEN MATCHED AND s.`_change_type` IN ('insert', 'update_postimage') THEN UPDATE SET
       |    $assignments
       |WHEN NOT MATCHED AND s.`_change_type` IN ('insert', 'update_postimage') THEN
       |  INSERT ($names)
       |  VALUES ($values)""".stripMargin
  }
}
