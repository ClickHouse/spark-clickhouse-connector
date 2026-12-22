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
import com.clickhouse.spark.client.NodeClient
import com.clickhouse.spark.exception.CHClientException
import org.apache.spark.sql.clickhouse.ClickHouseSQLConf.READ_FORMAT
import org.apache.spark.sql.types._

/** What the query of an arrow read asks of ClickHouse, so that [[ClickHouseArrowReader]] can read its result. */
object ClickHouseArrowQuery {

  // Plain, uncompressed vectors: the reader decodes no dictionaries and Spark bundles no Arrow codec before 4.1.
  val settings: Map[String, String] = Map(
    "output_format_arrow_compression_method" -> "none",
    "output_format_arrow_low_cardinality_as_dictionary" -> "0",
    "output_format_arrow_string_as_string" -> "1",
    "output_format_arrow_fixed_string_as_fixed_byte_array" -> "1"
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

  // an array, map or tuple is rebuilt only when it holds a value that is converted
  private def needsConversion(dataType: DataType): Boolean = dataType match {
    case ArrayType(elementType, _) => needsConversion(elementType)
    case MapType(keyType, valueType, _) => needsConversion(keyType) || needsConversion(valueType)
    case struct: StructType => struct.exists(field => needsConversion(field.dataType))
    case _ => Conversions.contains(dataType)
  }

  /**
   * How the query selects `item`, read as `field`, among the `columns` it selects. ClickHouse converts the values
   * Arrow cannot carry as their Spark type; every other value is sent as it is stored.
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
      case _ if !needsConversion(dataType) => value
      case ArrayType(elementType, containsNull) =>
        val number = parameterNumber(nextParameter, columns, "x")
        val element = s"x$number"
        val convertedElement = convert(element, elementType, containsNull, number + 1, columns)
        s"arrayMap($element -> $convertedElement, $value)"
      case MapType(keyType, valueType, valueContainsNull) =>
        val number = parameterNumber(nextParameter, columns, "k", "v")
        val (key, mapValue) = (s"k$number", s"v$number")
        val convertedKey = convert(key, keyType, nullable = false, number + 1, columns)
        val convertedValue = convert(mapValue, valueType, valueContainsNull, number + 1, columns)
        s"mapApply(($key, $mapValue) -> ($convertedKey, $convertedValue), $value)"
      case struct: StructType =>
        val elements = struct.fields.zipWithIndex.map { case (field, ordinal) =>
          convert(s"tupleElement($value, ${ordinal + 1})", field.dataType, field.nullable, nextParameter, columns)
        }
        val rebuilt = elements.mkString("tuple(", ", ", ")")
        // tuple(...) alone would turn a NULL tuple into a tuple of NULLs
        if (nullable) s"if(isNull($value), NULL, $rebuilt)" else rebuilt
      case _ => Conversions(dataType)(value)
    }

  // ClickHouse's old analyzer mixes up a lambda parameter and a selected column of the same name
  private def parameterNumber(from: Int, columns: Set[String], prefixes: String*): Int =
    Iterator.from(from).find(number => !prefixes.exists(prefix => columns.contains(s"$prefix$number"))).get

  // the first version that writes a NULL tuple to Arrow as NULL (ClickHouse/ClickHouse#101272)
  private val NullTuplesSince = "26.4"

  /** Fails the read of a nullable tuple from ClickHouse before 26.4, which sends a NULL tuple as zeros and NULLs. */
  def checkServer(schema: StructType)(server: NodeClient): Unit = {
    val columns = schema.filter(field => hasNullableTuple(field.dataType, field.nullable))
    if (columns.nonEmpty) {
      val version = server.serverVersion // a query of its own
      if (version.isOlderThan(NullTuplesSince)) {
        throw CHClientException(
          s"Cannot read the nullable tuples in ${columns.map(c => s"`${c.name}`").mkString(", ")} " +
            s"with ${READ_FORMAT.key}=arrow from ClickHouse before $NullTuplesSince. " +
            s"This server runs $version, which sends a NULL tuple as a tuple of zeros and NULLs. " +
            s"Set ${READ_FORMAT.key}=json, or upgrade ClickHouse to $NullTuplesSince or later.",
          Some(server.nodeSpec)
        )
      }
    }
  }

  private def hasNullableTuple(dataType: DataType, nullable: Boolean): Boolean = dataType match {
    case struct: StructType => nullable || struct.exists(field => hasNullableTuple(field.dataType, field.nullable))
    case ArrayType(elementType, containsNull) => hasNullableTuple(elementType, containsNull)
    case MapType(keyType, valueType, valueContainsNull) =>
      hasNullableTuple(keyType, nullable = false) || hasNullableTuple(valueType, valueContainsNull)
    case _ => false
  }
}
