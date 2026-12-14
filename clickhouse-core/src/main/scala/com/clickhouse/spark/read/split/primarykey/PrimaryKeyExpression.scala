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

import com.clickhouse.spark.Utils
import com.clickhouse.spark.read.split.primarykey.SqlText.Call

/** The SQL of an expression of the primary key, rebuilt from the name of its column in the primary index. */
private[primarykey] object PrimaryKeyExpression {

  // what ClickHouse starts a literal with, beside a digit, and the literals it writes as a word
  private val LiteralStart = Set('-', '\'', '[', '(', '{')
  private val LiteralWords = Set("NULL", "true", "false", "inf", "nan")

  /**
   * The index names an expression as a call with its columns unquoted: `plus(a, b)` for `a + b`,
   * `toStartOfHour(event time)`. Its SQL is that call with the table columns among its arguments back-quoted, and
   * the numbers, strings and other such calls among them kept. None when `name` is not such a call, or does not tell
   * what an argument is.
   */
  def fromIndexName(name: String, tableColumns: Set[String]): Option[String] =
    // a column name that is not one argument, as with a comma in it, hides where the arguments end
    if (tableColumns.exists(column => !isOneArgument(column) && name.contains(column))) None
    else call(name, tableColumns)

  /** Whether `name` is written as a call is: a table column of that name can't be told from the call. */
  def isCall(name: String): Boolean = Call.pattern.matcher(name).matches

  private def isOneArgument(column: String): Boolean = SqlText.splitAtTopLevelCommas(column).contains(Seq(column))

  private def call(name: String, tableColumns: Set[String]): Option[String] = name match {
    case Call(function, argList) =>
      SqlText.splitAtTopLevelCommas(argList)
        .map(_.map(argument(_, tableColumns)))
        .collect { case args if args.forall(_.isDefined) => s"$function(${args.flatten.mkString(", ")})" }
    case _ => None
  }

  private def argument(arg: String, tableColumns: Set[String]): Option[String] =
    if (tableColumns.contains(arg)) Some(arg).filter(isColumnOnly).map(Utils.wrapBackQuote)
    else if (SqlText.isLiteral(arg)) Some(arg)
    else call(arg, tableColumns)

  // not a column named as a literal or a call, which is written as that literal or call is
  private def isColumnOnly(column: String): Boolean =
    !isCall(column) && !LiteralWords.contains(column) && !column.head.isDigit && !LiteralStart.contains(column.head) &&
      // `wrapBackQuote` does not escape these
      !column.exists(c => c == '`' || c == '\\')
}
