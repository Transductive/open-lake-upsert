package openlakeupsert

import org.apache.iceberg.Schema
import org.apache.iceberg.spark.SparkSchemaUtil
import org.apache.iceberg.types.Type
import org.apache.spark.sql.types.{ArrayType, ByteType, DataType, MapType, ShortType, StructType, TimestampType}
import org.slf4j.LoggerFactory
import scala.jdk.CollectionConverters._

private[openlakeupsert] object SinkSchema {
  private val log = LoggerFactory.getLogger(getClass)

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

  // Spark accepts narrow integers in DDL, but they come back as INT on restart.
  def checkStorageTypes(sink: TableRef, parsed: StructType): Unit = {
    def check(path: String, t: DataType): Unit = t match {
      case ByteType | ShortType =>
        throw new IllegalArgumentException(s"Column '$path' in ${sink.sql} requests ${t.sql}. " +
          "Iceberg returns INT. Use INT in the projection and sink DDL")
      case StructType(fields) => fields.foreach(f => check(s"$path.${f.name}", f.dataType))
      case ArrayType(element, _) => check(s"$path.element", element)
      case MapType(key, value, _) =>
        check(s"$path.key", key)
        check(s"$path.value", value)
      case _ => ()
    }
    parsed.foreach(f => check(f.name, f.dataType))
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
