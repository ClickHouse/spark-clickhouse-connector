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

package com.clickhouse.spark.read.split.primarykey

import com.clickhouse.spark.read.split.primarykey.SqlText.Call

/**
 * `f(wrappedColumn, constants...)` of the ClickHouse primary key: applies `f` to a literal of the column it wraps,
 * cast to that column's type.
 */
private[primarykey] case class MonotonicPrimaryKeyFunction(
  wrappedColumn: String,
  wrappedColumnType: String,
  before: String,
  after: String
) {
  def apply(literal: String): String = s"${before}CAST(${castable(literal)} AS $wrappedColumnType)$after"

  // a DateTime does not parse the fractional seconds a timestamp literal may carry
  private def castable(literal: String): String = literal match {
    case MonotonicPrimaryKeyFunction.FractionalTimestamp(seconds)
        if PrimaryKeyType.of(wrappedColumnType).contains(PrimaryKeyType.DateTimeKey(None)) =>
      s"'$seconds'"
    case _ => literal
  }
}

private[primarykey] object MonotonicPrimaryKeyFunction {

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

  // where the column stands in a call of these; in the others it is the first argument
  private val ColumnPosition = Map("dateTrunc" -> 1, "date_trunc" -> 1).withDefaultValue(0)

  // these read a small integer as days and a larger one as seconds, so they restart over an integer column
  private val NotOverIntegers = Set("toDate", "toDate32")

  /**
   * The monotonic time function of one date, time or integer table column that `expression` is, its constant
   * arguments kept. The column stands where the function grows with it, and every other argument is a constant.
   * `expression` is the key entry's SQL, as `PrimaryKeyExpression` rebuilds it.
   */
  def of(expression: String, tableColumns: Map[String, String]): Option[MonotonicPrimaryKeyFunction] =
    expression match {
      case Call(function, argList) if MonotonicTimeFunctions.contains(function) =>
        SqlText.splitAtTopLevelCommas(argList).flatMap { args =>
          val i = ColumnPosition(function)
          val constants = args.indices.filter(_ != i).forall(j => isConstant(args(j)))
          args.lift(i).map(SqlText.unquote).filter(tableColumns.contains).collect {
            case column if constants && monotonicOver(function, tableColumns(column)) =>
              val before = s"$function(" + args.take(i).map(_ + ", ").mkString
              val after = args.drop(i + 1).map(", " + _).mkString + ")"
              MonotonicPrimaryKeyFunction(column, tableColumns(column), before, after)
          }
        }
      case _ => None
    }

  // whether `function` grows with a column of this type; a String sorts as text ('2024-10-01' < '2024-9-01')
  private def monotonicOver(function: String, columnType: String): Boolean =
    PrimaryKeyType.isTimeOrInteger(columnType) &&
      // toDate(n) jumps back at n = 65536 (days below, seconds above), but toDate(ts) over a DateTime grows fine
      !(NotOverIntegers.contains(function) && PrimaryKeyType.of(columnType).contains(PrimaryKeyType.IntegerKey))

  // a number, a string, or a call of constants such as toIntervalHour(1)
  private def isConstant(arg: String): Boolean = arg match {
    case literal if SqlText.isLiteral(literal) => true
    case Call(_, argList) => SqlText.splitAtTopLevelCommas(argList).exists(_.forall(isConstant))
    case _ => false
  }
}
