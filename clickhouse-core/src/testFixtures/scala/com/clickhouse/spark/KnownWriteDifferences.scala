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

import com.clickhouse.data.ClickHouseVersion

/**
 * What a write format gets wrong today. The tests of these columns are pending, and fail once a column writes right.
 *
 * The table is only about writes: what ClickHouse stores when Spark writes the values of TypeTables with each
 * `spark.clickhouse.write.format`, compared with what ClickHouse stores for its own INSERT of the same values. An
 * indented row is an exception to the row above it, and a version is the ClickHouse version. Change the table
 * together with the list below. The differences that are bugs of the connector are in #669.
 *
 * {{{
 * ClickHouse type                                write.format=json                write.format=arrow
 * ---------------------------------------------  -------------------------------  -------------------------------
 * Bool, Int*, UInt*, Float64                     works                            works
 *   negative UInt (out of range)                 fails                            works, UInt64 fails
 * Decimal                                        works                            works
 *   more than 38 digits                          table fails (#638)               table fails (#638)
 * Float32                                        one bit off (1)                  works
 * String, UUID, IPv4, IPv6, Enum8, Enum16        works                            works
 * LowCardinality(String)                         works                            works
 *   NULL in LowCardinality(Nullable(String))     works                            empty string in 26.5
 * FixedString                                    fails, written as base64         works
 *   with read.fixedStringAs=string               works                            works
 *     bytes that are not UTF-8                   fails                            fails
 * Date, Date32, DateTime, DateTime64(0)          works                            works
 *   Date out of range                            works                            wraps around before 26.5,
 *                                                                                 fails before 1970 from 26.8
 *   Date32 out of range                          works                            fails before 26.8
 *   DateTime64 out of range                      fraction of a second lost        other value before 26.7
 *   DateTime after 2106 (out of range)           works                            clamped before 26.6 (2)
 *   DateTime64(1) to DateTime64(6)               fraction of a second lost        works
 *   DateTime64(7) to DateTime64(9)               fraction of a second lost        microseconds only, as in Spark
 *   column and catalog time zones differ (3)     shifted                          works
 * IntervalYear, IntervalMonth                    fails                            fails before 26.11
 * IntervalDay to IntervalMinute                  fails                            0 or microseconds before 26.7
 * IntervalSecond                                 fails                            microseconds before 26.5
 *   Map key of IntervalMonth                     works                            as above
 *   other Map key of an interval                 in months or microseconds        as above
 * Nullable, Array, named Tuple                   works                            works
 *   Nullable(Tuple)                              works                            fails in 26.7
 * unnamed Tuple                                  fails, written as an object      works
 * Map                                            works                            works
 *   key of type Bool                             fails before 27.1                works
 *   key of type Date or DateTime                 fails, or wrong                  works
 * JSON from a Variant on Spark 4.x               works                            works
 *   path of type (U)Int128, (U)Int256            fails before 26.8                fails before 26.8
 *   path of type Decimal64, Decimal128           rounded to 16 digits             rounded to 16 digits
 *     of 15 digits, Decimal128                   rounded before 26.5              rounded before 26.5
 * JSON on 3.x, or 4.x with read.jsonAs=string    fails, written as a JSON string  works
 * Variant on Spark 4.x                           works                            written as JSON text: fails,
 *                                                                                 or a string keeps its quotes
 *   NULL                                         fails                            fails
 *   NaN or infinity                              works                            fails
 *   text that looks like a number                a number                         a string with its quotes
 *   Bool, numbers and JSON                       works                            works before 26.5
 * Variant on Spark 3.x                           not supported                    not supported
 * Time, Time64, BFloat16, Dynamic, Point,        not supported                    not supported
 * Polygon, AggregateFunction, Nested,
 * IntervalWeek, IntervalQuarter
 * }}}
 *
 * (1) Before 26.7, or with precise_float_parsing=0, its default before 26.7.
 * (2) Where ClickHouse's own INSERT wraps it around.
 * (3) A DateTime('<zone>') column, or the `timezone` option of the catalog or the `clickhouse` data source
 * (Asia/Kolkata against a column in UTC). The json writer sends wall-clock text in the catalog time zone, and
 * ClickHouse reads it in the column's (#669). Near the end of its range, a DateTime('<zone>') wraps around, and a
 * DateTime64(9) fails.
 *
 * Writing a column of a type that is not supported, other than a Decimal of more than 38 digits, fails with its name
 * and type, the rest of its table works.
 *
 * Out of range is a value outside the range of the ClickHouse type, which ClickHouse's own INSERT clamps or wraps
 * around. The date and time columns are also written through the `clickhouse` data source with the time zone
 * Asia/Kolkata, the one the writers format times in, and differ as in UTC, except for (3).
 *
 * A Variant holds the numbers of a JSON document as numbers, and the writers send them as numbers. A String holds the
 * text the INSERT was given, which quotes long numbers.
 */
object KnownWriteDifferences {

  /**
   * `columns` is a regex for the whole of `table.column`, `spark` the start of the Spark versions that have it,
   * `since` and `before` the ClickHouse versions that have it: from `since`, and older than `before`, and `setting` a
   * `name=value` of a ClickHouse setting that has it. The first one that matches a column is its cause.
   */
  private case class KnownDifference(
    formats: Seq[String],
    cause: String,
    columns: String,
    spark: String,
    since: Option[String],
    before: Option[String],
    setting: Option[(String, String)]
  )

  private def json(
    cause: String,
    columns: String,
    spark: String = "",
    since: String = "",
    before: String = "",
    setting: String = ""
  ) = KnownDifference(Seq("json"), cause, columns, spark, version(since), version(before), nameAndValue(setting))
  private def arrow(
    cause: String,
    columns: String,
    spark: String = "",
    since: String = "",
    before: String = "",
    setting: String = ""
  ) = KnownDifference(Seq("arrow"), cause, columns, spark, version(since), version(before), nameAndValue(setting))
  private def every(
    cause: String,
    columns: String,
    spark: String = "",
    since: String = "",
    before: String = "",
    setting: String = ""
  ) =
    KnownDifference(Seq("json", "arrow"), cause, columns, spark, version(since), version(before), nameAndValue(setting))

  private def version(text: String): Option[String] = Some(text).filter(_.nonEmpty)

  private def nameAndValue(setting: String): Option[(String, String)] =
    Some(setting).filter(_.nonEmpty).map(text => text.takeWhile(_ != '=') -> text.dropWhile(_ != '=').drop(1))

  // format: off
  private val all = Seq(
    json("a string fails for a JSON column: it is written as a JSON string", "json_.*_as_string\\..*", spark = "4."),
    json("a string fails for a JSON column: it is written as a JSON string", "json_.*|nested_types.(array|map_value)_document.*", spark = "3."),
    json("an unnamed Tuple fails: it is written as an object", "(nested|variant)_types(_fixed_string_as_string|_in_kolkata)?\\.tuple_.*"),
    every("a NULL Variant fails", "variant_types.nullable_.*"),
    every("bytes that are not UTF-8 can't be a Spark String: they become U+FFFD, which makes the text too long", ".*_fixed_string_as_string\\..*not_utf8"),
    every("a Decimal of more than 38 digits makes the whole table unwritable (#638)", "unsupported_decimal_76_10.*"),

    json("a Map key of Bool fails", "nested_types.map_key_bool", before = "27.1"),
    json("a Map key of Date or DateTime fails, or is wrong", "nested_types(_in_kolkata)?\\.map_key_(date|datetime).*"),
    json("FixedString fails: it is written as base64", "(plain|nullable|nested)_types\\..*fixed_string.*"),
    json("a DateTime whose zone is not the catalog's is shifted: it is written as wall-clock text in the catalog time zone (#669), and the highest value of DateTime('<zone>') overflows", "(plain|nullable|nested)_types.*(tokyo|new_york)"),
    json("a DateTime whose zone is not the catalog's is shifted, and a DateTime64(9) near its end fails: it is written as wall-clock text in the catalog time zone (#669)", "(plain|nullable|nested|out_of_range)_types_in_kolkata\\..*datetime.*"),
    json("DateTime64 loses the fraction of a second", "(plain|nullable|nested|out_of_range)_types.*datetime64_[1-9]"),
    json("Float32 is one bit off", "(plain|nullable|nested|variant)_types.(.*_)?float32", before = "26.7"),
    json("Float32 is one bit off with precise_float_parsing=0", "(plain|nullable|nested|variant)_types.(.*_)?float32", setting = "precise_float_parsing=0"),
    json("intervals fail, and a Map key of IntervalYear is in months, of IntervalDay to IntervalSecond in microseconds", "(?!nested_types.map_key_interval_month|unsupported_).*interval.*"),
    json("text that looks like a number is a number in a Variant", "variant_types.variant_numbers"),
    json("a negative number fails for UInt: ClickHouse's JSON input rejects it, where its INSERT wraps it around", "out_of_range_types.uint(8|16|32|64)"),

    arrow("a Date before 1970 fails, where ClickHouse's INSERT stores 1970-01-01", "out_of_range_types(_in_kolkata)?\\.date", since = "26.8"),
    arrow("a Date out of range wraps around, where ClickHouse's INSERT clamps it", "out_of_range_types(_in_kolkata)?\\.date", before = "26.5"),
    arrow("a Date32 out of range fails, where ClickHouse's INSERT stores it", "out_of_range_types(_in_kolkata)?\\.date32", before = "26.8"),
    arrow("a DateTime64 out of range is clamped to another value than ClickHouse's INSERT stores", "out_of_range_types(_in_kolkata)?\\.datetime64_3", before = "26.7"),
    arrow("a DateTime after 2106 is clamped, where ClickHouse's INSERT wraps it around", "out_of_range_types(_in_kolkata)?\\.datetime", before = "26.6"),
    arrow("a UInt64 out of range fails, where ClickHouse's INSERT wraps it around", "out_of_range_types.uint64"),
    arrow("IntervalYear and IntervalMonth fail", ".*interval_(year|month)", before = "26.11"),
    arrow("IntervalDay, IntervalHour and IntervalMinute are 0, or in microseconds", ".*interval_(day|hour|minute)", before = "26.7"),
    arrow("IntervalSecond is in microseconds", ".*interval_second", before = "26.5"),
    arrow("a NULL in LowCardinality(Nullable(String)) is an empty string", "(nullable|nested)_types.(array_)?nullable_low_cardinality", since = "26.5", before = "26.6"),
    arrow("Nullable(Tuple) fails: a NULL Tuple has NULL fields that are not Nullable", "nullable_tuple_types.*", since = "26.7", before = "26.8"),
    arrow("a Variant is written as JSON text: a string keeps its quotes, and an array is a String", "variant_types.(variant_(string|low_cardinality|scalars|numbers|arrays|nested_arrays)|(array|map_value|tuple)_variant_scalars)"),
    arrow("a Variant is written as JSON text: Date, DateTime, FixedString, UUID, IP, Enum, Map and Tuple fail, and Float32 fails or is one bit off", "variant_types.variant_(date|datetime|fixed_string|uuid|ipv|enum|maps|tuples|float32).*"),
    arrow("a Variant is written as JSON text: NaN and infinity fail", "variant_types.variant_float64_nan_inf", before = "26.5"),
    arrow("a Variant is written as JSON text: Bool, Decimal, Float64, Int, UInt and JSON fail", "variant_types.variant_(bool|decimal|float64|u?int|json).*", since = "26.5"),

    every("Spark holds microseconds, so a DateTime64(7), (8) or (9) loses the digits after them", "(plain|nullable|nested)_types.*datetime64_[789]"),
    every("a JSON path of Int128, Int256, UInt128 or UInt256 fails for 38 digits: it is written as a number", "json_types.path_(nullable_|array_)?u?int(128|256)", spark = "4.", before = "26.8"),
    every("a JSON path of Decimal64 or Decimal128 is rounded to 16 digits: it is written as a number", "json_types.path_(nullable_|array_)?decimal(64|128)", spark = "4."),
    every("a JSON path of Decimal128 is rounded to 16 digits: it is written as a number", "json_types.path_(nullable_|array_)?decimal128_15_digits", spark = "4.", before = "26.5")
  )
  // format: on

  /**
   * Why `format` writes `column` of `table` wrong on this Spark and ClickHouse version, with this value of each
   * ClickHouse `setting`, if it is known to.
   */
  def cause(
    format: String,
    sparkVersion: String,
    clickhouseVersion: ClickHouseVersion,
    setting: String => Option[String],
    table: String,
    column: String
  ): Option[String] =
    all.find { known =>
      known.formats.contains(format) && sparkVersion.startsWith(known.spark) &&
      known.since.forall(clickhouseVersion.isNewerOrEqualTo) && known.before.forall(clickhouseVersion.isOlderThan) &&
      known.setting.forall { case (name, value) => setting(name).contains(value) } &&
      s"$table.$column".matches(known.columns)
    }.map(_.cause)
}
