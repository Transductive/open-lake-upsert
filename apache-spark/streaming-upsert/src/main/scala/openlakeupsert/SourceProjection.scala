package openlakeupsert

import org.apache.spark.sql.types.{DataType, StructType}

private[openlakeupsert] case class SourceProjection(schema: StructType, fieldIds: Map[Int, String]) {
  def addedColumns(current: SourceProjection): Seq[String] = {
    if (this == current) return Seq.empty
    // A drop and re-add can have identical Spark columns but different IDs.
    fieldIds.foreach { case (id, name) =>
      require(current.fieldIds.get(id).contains(name),
        s"Source column '$name' (Iceberg field ID $id) was renamed, removed or replaced. Review the sink mapping and checkpoint")
    }
    val fields = current.schema.fields.map(f => f.name -> f).toMap
    schema.foreach { before =>
      val compatible = fields.get(before.name).exists { after =>
        // Compare names and types, including nested nullability, without column metadata.
        before.nullable == after.nullable &&
          DataType.equalsIgnoreNullability(before.dataType, after.dataType) &&
          DataType.equalsStructurally(before.dataType, after.dataType, ignoreNullability = false)
      }
      require(compatible, s"Source column '${before.name}' changed or was removed. Only top-level additions are supported")
    }
    val known = schema.fieldNames.toSet
    current.schema.fieldNames.filterNot(known).toList
  }
}
