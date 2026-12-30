/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     https://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.clickhouse.spark.read.format

import com.clickhouse.client.api.ClientConfigProperties
import org.apache.spark.sql.types._

/** What the query of an arrow read asks of ClickHouse, so that [[ClickHouseArrowReader]] can read its result. */
object ClickHouseArrowQuery {

  // Uncompressed, as client-v2 already compresses the response; plain vectors, as the reader decodes no dictionaries.
  val settings: Map[String, String] = Map(
    "output_format_arrow_compression_method" -> "none",
    "output_format_arrow_low_cardinality_as_dictionary" -> "0",
    "output_format_arrow_string_as_string" -> "1",
    "output_format_arrow_fixed_string_as_fixed_byte_array" -> "1",
    // JSON read as string has a plain `/`, as with the other formats; ClickHouse writes `\/` by default
    "output_format_json_escape_forward_slashes" -> "0"
  ).map { case (name, value) => ClientConfigProperties.serverSetting(name) -> value }

  // how ClickHouse converts the values Arrow cannot carry as their Spark type
  private val Conversions: Map[DataType, String => String] = Map(
    // Enum, UUID, IPv4, IPv6 and JSON read as string; a String stays as it is
    StringType -> (value => s"toString($value)"),
    // Int128, UInt128, Int256 and UInt256 as the connector maps them; Arrow carries them as bytes without a sign
    DecimalType(38, 0) -> (value => s"toDecimal128($value, 0)"),
    // JSON and Variant, which have no Arrow type
    VariantType -> (value => s"toJSONString($value)"),
    // Nothing, which ClickHouse before 26.4 cannot write to Arrow
    NullType -> (value => s"CAST($value AS Nullable(UInt8))")
  )

  // a nullable tuple is always rebuilt, an array, map or other tuple only when it holds a value that is converted
  private def needsConversion(dataType: DataType, nullable: Boolean): Boolean = dataType match {
    case ArrayType(elementType, containsNull) => needsConversion(elementType, containsNull)
    case MapType(keyType, valueType, valueContainsNull) =>
      needsConversion(keyType, nullable = false) || needsConversion(valueType, valueContainsNull)
    case struct: StructType => nullable || struct.exists(field => needsConversion(field.dataType, field.nullable))
    case _ => Conversions.contains(dataType)
  }

  /**
   * How the query selects `item`, read as `field`, among the `columns` it selects. ClickHouse converts the values
   * Arrow cannot carry as their Spark type; every other value is sent as it is stored. A nullable tuple is sent with
   * a first element that says whether it is NULL: ClickHouse before 26.4 loses that when it writes Arrow.
   */
  def selectItem(columns: Set[String])(item: String, field: StructField): String =
    convert(item, field.dataType, field.nullable, nextParameter = 0, columns)

  /**
   * `value` as the query selects it, converted when Arrow cannot carry it. Lambda parameters are numbered from
   * `nextParameter` on, and none is named as one of `columns`.
   */
  private def convert(
    value: String,
    dataType: DataType,
    nullable: Boolean,
    nextParameter: Int,
    columns: Set[String]
  ): String =
    dataType match {
      case _ if !needsConversion(dataType, nullable) => value
      case ArrayType(elementType, containsNull) =>
        val number = parameterNumber(nextParameter, columns, "__spark_x")
        val element = s"__spark_x$number"
        val convertedElement = convert(element, elementType, containsNull, number + 1, columns)
        s"arrayMap($element -> $convertedElement, $value)"
      case MapType(keyType, valueType, valueContainsNull) =>
        val number = parameterNumber(nextParameter, columns, "__spark_k", "__spark_v")
        val (key, mapValue) = (s"__spark_k$number", s"__spark_v$number")
        val convertedKey = convert(key, keyType, nullable = false, number + 1, columns)
        val convertedValue = convert(mapValue, valueType, valueContainsNull, number + 1, columns)
        s"mapApply(($key, $mapValue) -> ($convertedKey, $convertedValue), $value)"
      case struct: StructType =>
        val elements = struct.fields.zipWithIndex.map { case (field, ordinal) =>
          convert(s"tupleElement($value, ${ordinal + 1})", field.dataType, field.nullable, nextParameter, columns)
        }
        val isNull = if (nullable) Seq(s"isNull($value)") else Nil
        (isNull ++ elements).mkString("tuple(", ", ", ")")
      // ClickHouse allows no Nullable map key
      case NullType if !nullable => s"CAST($value AS UInt8)"
      case _ => Conversions(dataType)(value)
    }

  // ClickHouse's old analyzer mixes up a lambda parameter and a column of the same name. The prefix keeps it apart from
  // the columns of the filters too, which the query need not name: a filter can be on an ALIAS column.
  private def parameterNumber(from: Int, columns: Set[String], prefixes: String*): Int =
    Iterator.from(from).find(number => !prefixes.exists(prefix => columns.contains(s"$prefix$number"))).get
}
