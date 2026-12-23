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

package com.clickhouse.spark

/** What a read format gets wrong today. The tests of these columns are pending, and fail once a column reads right. */
object KnownReadDifferences {

  /** `columns` is a regex for the whole of `table.column`, `spark` the start of the Spark versions that have it. */
  private case class KnownDifference(formats: Seq[String], cause: String, columns: String, spark: String)

  private def json(cause: String, columns: String, spark: String = "") =
    KnownDifference(Seq("json"), cause, columns, spark)
  private def binary(cause: String, columns: String, spark: String = "") =
    KnownDifference(Seq("binary"), cause, columns, spark)
  private def both(cause: String, columns: String, spark: String = "") =
    KnownDifference(Seq("json", "binary"), cause, columns, spark)

  // format: off
  private val all = Seq(
    json("a JSON column is an empty string (#639)", "json_.*|nested_types.*document.*", spark = "3."),
    binary("a JSON column is the text of a Java object (#639)", "json_.*|nested_types.*document.*", spark = "3."),

    both("intervals have a Spark type, but no reader reads them", ".*interval.*"),
    both("a NULL Variant fails", "variant_types.nullable_.*"),
    both("a Decimal of more than 38 digits makes the whole table unreadable (#638)", "unsupported_decimal_76_10.*"),

    json("NaN and infinity become 0, or NULL in a Nullable", ".*_nan_inf"),
    json("a Decimal is rounded to about 16 digits, or fails", ".*decimal(64|128)"),
    json("DateTime('<zone>') is shifted (#615)", "(plain|nullable|nested)_types.*(tokyo|new_york)"),
    json("only Maps with String keys are read", "nested_types.map_key_(bool|u?int|float|decimal|date|fixed_string).*"),
    json("bytes that are not UTF-8 fail", ".*_not_utf8"),

    binary("bytes that are not UTF-8 are replaced (#642)", ".*_not_utf8"),
    binary("IPv6 is not written as ClickHouse does (#644)", ".*ipv6.*"),
    binary("Array(Nullable(T)) fails for UInt64, DateTime and Tuple", ".*array_nullable_(uint64|datetime|named_tuple).*"),
    binary("dates, times and enums fail in JSON and Variant", "(json_types.path|variant_types.variant)_(nullable_|array_)?(date|enum).*"),
    binary("arrays become objects in JSON and Variant", "json_.*(path_array|document_(arrays|mixed_(types|array))).*|variant_types.*_arrays"),
    binary("nested objects are flattened to a.b in JSON", "json_types.document_nested_objects"),
    binary("a named Tuple loses its names in Variant", "variant_types.variant_tuples")
  )
  // format: on

  /** Why `format` reads `column` of `table` wrong on this Spark version, if it is known to. */
  def cause(format: String, sparkVersion: String, table: String, column: String): Option[String] =
    all.find { known =>
      known.formats.contains(format) && sparkVersion.startsWith(known.spark) &&
      s"$table.$column".matches(known.columns)
    }.map(_.cause)
}
