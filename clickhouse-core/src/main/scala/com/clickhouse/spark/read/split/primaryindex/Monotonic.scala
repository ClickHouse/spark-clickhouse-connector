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

package com.clickhouse.spark.read.split.primaryindex

/** `f(column, constants...)`: applies `f` to a literal of `column`, cast to the column's type. */
private[primaryindex] case class Monotonic(column: String, columnType: String, before: String, after: String) {
  def apply(literal: String): String = s"${before}CAST(${castable(literal)} AS $columnType)$after"

  // a DateTime does not parse the fractional seconds a timestamp literal may carry
  private def castable(literal: String): String = literal match {
    case Monotonic.FractionalTimestamp(seconds) if KeyType.of(columnType).contains(KeyType.DateTimeKey(None)) =>
      s"'$seconds'"
    case _ => literal
  }
}

private[primaryindex] object Monotonic {

  /**
   * ClickHouse functions that never decrease as their date, time or timestamp argument grows, so that a range of the
   * argument maps to a range of the function. Periodic ones such as toHour, toDayOfWeek or toMonth do not qualify.
   */
  private val MonotonicTimeFunctions = Set(
    "toStartOfYear",
    "toStartOfISOYear",
    "toStartOfQuarter",
    "toStartOfMonth",
    "toLastDayOfMonth",
    "toMonday",
    "toStartOfWeek",
    "toLastDayOfWeek",
    "toStartOfDay",
    "toStartOfHour",
    "toStartOfMinute",
    "toStartOfSecond",
    "toStartOfMillisecond",
    "toStartOfMicrosecond",
    "toStartOfNanosecond",
    "toStartOfFiveMinutes",
    "toStartOfFiveMinute",
    "toStartOfTenMinutes",
    "toStartOfFifteenMinutes",
    "toStartOfInterval",
    "dateTrunc",
    "date_trunc",
    "toYear",
    "toISOYear",
    "toYYYYMM",
    "toYYYYMMDD",
    "toYYYYMMDDhhmmss",
    "toDate",
    "toDate32",
    "toDateTime",
    "toDateTime64",
    "toTimezone",
    "toTimeZone",
    "toUnixTimestamp",
    "toUnixTimestamp64Second",
    "toUnixTimestamp64Milli",
    "toUnixTimestamp64Micro",
    "toUnixTimestamp64Nano",
    "fromUnixTimestamp",
    "fromUnixTimestamp64Second",
    "fromUnixTimestamp64Milli",
    "fromUnixTimestamp64Micro",
    "fromUnixTimestamp64Nano",
    "toRelativeYearNum",
    "toRelativeQuarterNum",
    "toRelativeMonthNum",
    "toRelativeWeekNum",
    "toRelativeDayNum",
    "toRelativeHourNum",
    "toRelativeMinuteNum",
    "toRelativeSecondNum",
    "addWeeks",
    "addDays",
    "addHours",
    "addMinutes",
    "addSeconds",
    "subtractWeeks",
    "subtractDays",
    "subtractHours",
    "subtractMinutes",
    "subtractSeconds"
  )

  private val FractionalTimestamp = "'(\\d{4}-\\d{2}-\\d{2} \\d{2}:\\d{2}:\\d{2})\\.\\d+'".r

  private val Call = "(\\w+)\\((.*)\\)".r

  /**
   * The monotonic time function of one date, time or integer table column that `expression` is, its constant
   * arguments kept. `expression` is ClickHouse's own formatting of the key entry.
   */
  def of(expression: String, tableColumns: Map[String, String]): Option[Monotonic] =
    expression match {
      case Call(function, argList) if MonotonicTimeFunctions.contains(function) =>
        SqlText.splitArgs(argList).flatMap { args =>
          args.indices.filter(i => tableColumns.contains(SqlText.unquote(args(i)))) match {
            // on a String the functions follow string order instead
            case Seq(i) if KeyType.isTimeOrInteger(tableColumns(SqlText.unquote(args(i)))) =>
              val column = SqlText.unquote(args(i))
              val before = s"$function(" + args.take(i).map(_ + ", ").mkString
              val after = args.drop(i + 1).map(", " + _).mkString + ")"
              Some(Monotonic(column, tableColumns(column), before, after))
            case _ => None
          }
        }
      case _ => None
    }
}
