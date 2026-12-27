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

/** Reading and writing bits of ClickHouse SQL text. */
private[primarykey] object SqlText {

  // `function(arguments)`, and a number as ClickHouse writes one: `1`, `-1`, `0.5`, `1.` for 1.0, `1.5e-7`
  val Call = "(\\w+)\\((.*)\\)".r
  private val Number = "-?\\d+(?:\\.\\d*)?(?:e[+-]?\\d+)?".r

  /** Whether `text` is a number or a string as ClickHouse writes them. */
  def isLiteral(text: String): Boolean = Number.pattern.matcher(text).matches || isString(text)

  // quoted, a quote or a backslash inside it escaped; a loop, as a regex recurses once per character
  private def isString(text: String): Boolean =
    text.length > 1 && text.head == '\'' && {
      var i = 1
      while (i < text.length - 1 && text(i) != '\'') i += (if (text(i) == '\\') 2 else 1)
      i == text.length - 1 && text(i) == '\''
    }

  def quote(value: String): String = s"'${value.replace("\\", "\\\\").replace("'", "\\'")}'"

  def quoteIdentifier(name: String): String = s"`${name.replace("\\", "\\\\").replace("`", "\\`")}`"

  def unquote(identifier: String): String =
    if (identifier.length > 1 && identifier.startsWith("`") && identifier.endsWith("`"))
      identifier.substring(1, identifier.length - 1)
    else identifier

  // a list's expressions, split at the commas outside parentheses, square brackets and quotes; None when unbalanced
  def splitAtTopLevelCommas(expressionList: String): Option[Seq[String]] = {
    val expressions = Seq.newBuilder[String]
    val current = new StringBuilder
    var depth = 0
    var quote: Option[Char] = None
    var i = 0
    while (i < expressionList.length && depth >= 0) {
      val c = expressionList(i)
      quote match {
        case Some(q) =>
          current += c
          if (c == '\\' && i + 1 < expressionList.length) {
            current += expressionList(i + 1)
            i += 1
          } else if (c == q) quote = None
        case None => c match {
            case '\'' | '"' | '`' =>
              quote = Some(c)
              current += c
            case '(' | '[' =>
              depth += 1
              current += c
            case ')' | ']' =>
              depth -= 1
              current += c
            case ',' if depth == 0 =>
              expressions += current.toString.trim
              current.clear()
            case _ => current += c
          }
      }
      i += 1
    }
    expressions += current.toString.trim
    if (depth == 0 && quote.isEmpty) Some(expressions.result()) else None
  }

  /** The assignments of the settings `names` in a SETTINGS list, as written and in their order. */
  def assignmentsOf(names: Set[String], settings: String): Seq[String] =
    splitAtTopLevelCommas(settings).getOrElse(Nil).filter(assignment => names(assignment.takeWhile(_ != '=').trim))
}
