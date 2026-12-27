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

/**
 * What a read format gets wrong today. The tests of these columns are pending, and fail once a column reads right.
 *
 * The table is only about reads: what Spark gets from ClickHouse with each `spark.clickhouse.read.format`. An indented
 * row is an exception to the row above it. Change the table together with the list below.
 *
 * {{{
 * ClickHouse type                               read.format=json     read.format=binary              read.format=arrow
 * --------------------------------------------  -------------------  ------------------------------  ------------------
 * Bool, Float*, Int* and UInt* up to 38 digits  works                works                           works
 *   NaN and infinity                            0, NULL if Nullable  works                           works
 * Decimal                                       works                works                           works
 *   16 to 38 digits                             rounded, or fails    works                           works
 *   more than 38 digits                         table fails (#638)   table fails (#638)              table fails (#638)
 * Date, Date32, DateTime, DateTime64            works                works                           works
 *   DateTime64(7) or (8) after 2262-04-11       works                works                           fails
 *   type with a time zone                       shifted (#615)       works                           works
 * String, LowCardinality(String), UUID, IPv4    works                works                           works
 * IPv6                                          works                0:0:0:0:0:0:0:1 for ::1 (#644)  works
 *   Array that mixes in IPv4-mapped addresses   works                fails (clickhouse-java#3192)    works
 * Enum8, Enum16                                 works                works                           works
 * FixedString                                   works                works                           works
 *   bytes that are not UTF-8                    fails                replaced (#642)                 works
 * Interval*                                     fails                fails                           fails
 * Nullable, Array, Tuple                        works                works                           works
 *   Array of Nullable UInt64, DateTime, Tuple   works                fails                           works
 * Map                                           works                works                           works
 *   key that is not a string in Spark           fails                works                           works
 * JSON on Spark 4.x                             works                works                           works
 *   nested object                               works                {"a.b": 1} for {"a": {"b": 1}}  works
 *   array                                       works                becomes an object               works
 *   path of type Date, DateTime or Enum         works                fails                           works
 *   text that looks like a date or time         works                fails                           works
 *   keys "a" and "a.b" in one document          "a" is lost          works                           fails
 *   Float path that holds NaN or infinity       null                 works                           null
 * JSON on Spark 3.x                             empty string (#639)  text of a Java object (#639)    works
 *   keys "a" and "a.b" in one document          empty string (#639)  text of a Java object (#639)    "a" twice in text
 *   Float path that holds NaN or infinity       empty string (#639)  text of a Java object (#639)    null
 * Variant on Spark 4.x                          works                works                           works
 *   NULL                                        fails                fails                           fails
 *   NaN or infinity                             fails                works                           fails
 *   array                                       works                becomes an object               works
 *   named Tuple                                 works                becomes an array                works
 *   Date, DateTime or Enum                      works                fails                           works
 * Variant on Spark 3.x                          not supported        not supported                   not supported
 * Time, BFloat16, Dynamic, Point                not supported        not supported                   not supported
 * }}}
 *
 * Reading a column that is not supported fails with its name and type, the rest of its table works.
 *
 * The tests don't use the published jar. With it, binary fails for every table on Spark 3.5 (#636), and for JSON and
 * Variant columns on Spark 4.x (#648).
 */
object KnownReadDifferences {

  /** `columns` is a regex for the whole of `table.column`, `spark` the start of the Spark versions that have it. */
  private case class KnownDifference(formats: Seq[String], cause: String, columns: String, spark: String)

  private def json(cause: String, columns: String, spark: String = "") =
    KnownDifference(Seq("json"), cause, columns, spark)
  private def binary(cause: String, columns: String, spark: String = "") =
    KnownDifference(Seq("binary"), cause, columns, spark)
  private def arrow(cause: String, columns: String, spark: String = "") =
    KnownDifference(Seq("arrow"), cause, columns, spark)
  private def every(cause: String, columns: String, spark: String = "") =
    KnownDifference(Seq("json", "binary", "arrow"), cause, columns, spark)

  // format: off
  private val all = Seq(
    json("a JSON column is an empty string (#639)", "json_.*|nested_types.*document.*", spark = "3."),
    binary("a JSON column is the text of a Java object (#639)", "json_.*|nested_types.*document.*", spark = "3."),

    every("intervals have a Spark type, but no reader reads them", ".*interval.*"),
    every("a NULL Variant fails", "variant_types.nullable_.*"),
    every("a Decimal of more than 38 digits makes the whole table unreadable (#638)", "unsupported_decimal_76_10.*"),

    json("NaN and infinity are null in a JSON path and fail in a Variant", "(json_types.path|variant_types.variant)_.*_nan_inf"),
    json("NaN and infinity become 0, or NULL in a Nullable", ".*_nan_inf"),
    json("a Decimal is rounded to about 16 digits, or fails", ".*decimal(64|128)"),
    json("DateTime('<zone>') is shifted (#615)", "(plain|nullable|nested)_types.*(tokyo|new_york)"),
    json("only Maps with String keys are read", "nested_types.map_key_(bool|u?int|float|decimal|date|fixed_string).*"),
    json("bytes that are not UTF-8 fail", ".*_not_utf8"),
    json("the key a is lost in JSON that also has the key a.b", "json_types.document_dotted_keys"),

    binary("bytes that are not UTF-8 are replaced (#642)", ".*_not_utf8"),
    binary("IPv6 is not written as ClickHouse does (#644)", ".*ipv6.*"),
    binary("Array(Nullable(T)) fails for UInt64, DateTime and Tuple", ".*array_nullable_(uint64|datetime|named_tuple).*"),
    binary("dates, times and enums fail in JSON and Variant", "(json_types.path|variant_types.variant)_(nullable_|array_)?(date|enum).*|json_types.document_dates"),
    binary("arrays become objects in JSON and Variant", "json_.*(path_array|document_(arrays|mixed_(types|array))).*|variant_types.*_arrays"),
    binary("nested objects are flattened to a.b in JSON", "json_types.document_nested_objects"),
    binary("a named Tuple loses its names in Variant", "variant_types.variant_tuples"),

    arrow("ClickHouse sends the key a twice in JSON that also has the key a.b", "json_types.document_dotted_keys"),
    arrow("NaN and infinity are null in a JSON path and fail in a Variant", "(json_types.path|variant_types.variant)_.*_nan_inf")
  )
  // format: on

  /** Why `format` reads `column` of `table` wrong on this Spark version, if it is known to. */
  def cause(format: String, sparkVersion: String, table: String, column: String): Option[String] =
    all.find { known =>
      known.formats.contains(format) && sparkVersion.startsWith(known.spark) &&
      s"$table.$column".matches(known.columns)
    }.map(_.cause)
}
