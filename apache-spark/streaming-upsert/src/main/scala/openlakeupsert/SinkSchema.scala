package openlakeupsert

import org.apache.iceberg.Schema
import org.apache.iceberg.spark.SparkSchemaUtil
import org.apache.iceberg.types.Type
import org.apache.spark.sql.types.{DataType, StructType, TimestampType}
import org.slf4j.LoggerFactory
import scala.jdk.CollectionConverters._

private[openlakeupsert] object SinkSchema {
  private val log = LoggerFactory.getLogger(getClass)

  // Spark can render TIMESTAMP_LTZ as TIMESTAMP and parse it back as TIMESTAMP_NTZ.
  // Compare the parsed command with the intended types before publishing any DDL.
  def validateTypes(sink: TableRef, expected: StructType, parsed: StructType): Unit = {
    def sqlType(t: DataType): String = if (t == TimestampType) "TIMESTAMP_LTZ" else t.sql
    require(expected.fieldNames.sameElements(parsed.fieldNames), s"Generated DDL changed column names in ${sink.sql}")
    expected.zip(parsed).foreach { case (before, after) =>
      require(DataType.equalsIgnoreNullability(before.dataType, after.dataType),
        s"Generated DDL for ${sink.sql} changes column '${before.name}' from ${sqlType(before.dataType)} " +
          s"to ${sqlType(after.dataType)}. Check spark.sql.timestampType or supply an explicit sink schema")
    }
  }

  def warnConversions(sink: TableRef, source: Schema, parsed: StructType): Unit =
    conversions(source, parsed).foreach(change => log.warn(s"Generated Iceberg schema for ${sink.sql}: $change"))

  // Inspect only the columns being created or added. Iceberg represents struct
  // fields, list elements and map keys/values as named children.
  def conversions(source: Schema, parsed: StructType): Seq[String] = {
    val changes = Seq.newBuilder[String]
    def compare(from: Type.NestedType, to: Type.NestedType, prefix: String): Unit = {
      val fields = from.fields().asScala.map(f => f.name() -> f).toMap
      to.fields().asScala.foreach { field =>
        fields.get(field.name()).foreach { original =>
          val path = prefix + field.name()
          val before = original.`type`()
          val after = field.`type`()
          if (original.isRequired && field.isOptional) changes += s"$path changes from required to optional"
          if (before.isNestedType && before.typeId() == after.typeId()) {
            compare(before.asNestedType(), after.asNestedType(), path + ".")
          } else if (before.isPrimitiveType && after.isPrimitiveType && before != after &&
              SparkSchemaUtil.convert(before) == SparkSchemaUtil.convert(after)) {
            changes += s"$path changes from $before to $after"
          }
        }
      }
    }
    compare(source.asStruct(), SparkSchemaUtil.convert(parsed).asStruct(), "")
    changes.result()
  }
}
