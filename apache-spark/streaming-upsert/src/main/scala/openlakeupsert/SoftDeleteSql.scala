package openlakeupsert

import org.apache.spark.sql.catalyst.expressions.{Cast, EvalMode, Literal}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import scala.util.Try

/** Validate constants once on the driver, before any sink DDL or checkpoint changes. */
private[openlakeupsert] object SoftDeleteSql {
  def predicate(marker: SoftDelete, dataType: DataType): String = {
    val sqlType = if (dataType == TimestampType) "TIMESTAMP_LTZ" else dataType.sql
    def literal(value: String): String = {
      def invalid(reason: String): Nothing = throw new IllegalArgumentException(
        s"Invalid merge.softDelete.values entry '$value' for column '${marker.column}' ($sqlType). $reason")

      dataType match {
        case _: StringType => Literal(value).sql
        case BooleanType =>
          // Spark also accepts aliases such as 'yes' and '1'. Keep boolean flags explicit.
          value.toBooleanOption.map(b => Literal(b).sql).getOrElse(invalid("Use true or false"))
        case _: NumericType | DateType | TimestampType | TimestampNTZType | BinaryType =>
          val raw = Literal(value)
          val cast = Cast(raw, dataType, Some(SQLConf.get.sessionLocalTimeZone), EvalMode.TRY)
          val typed = cast.eval()
          if (typed == null) invalid(s"Supply a valid $sqlType value within range")
          // A successful decimal or floating-point cast can still round a marker into another code.
          if (dataType.isInstanceOf[NumericType] &&
              !Try(BigDecimal(value) == BigDecimal(typed.toString)).getOrElse(false))
            invalid(s"Supply a finite $sqlType value that fits without rounding")
          s"CAST(${raw.sql} AS $sqlType)"
        case _ => invalid("Use a scalar marker column")
      }
    }
    val values = marker.values.map(literal).mkString(", ")
    s"${MergeSql.quote(marker.column)} IN ($values)"
  }
}
