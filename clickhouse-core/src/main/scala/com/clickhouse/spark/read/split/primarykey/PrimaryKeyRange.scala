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

/**
 * A `[lower, upper)` range of a primary key prefix, compared lexicographically. `key` holds the entries as a task's
 * filter writes them: a back-quoted column, or an expression as a call with its columns back-quoted. A missing bound
 * is open-ended, so the ranges planned for a table cover every key value exactly once. A row with a NULL key entry
 * is on neither side of a bound: the range without a lower bound takes it, and the others leave it out.
 */
case class PrimaryKeyRange(key: Seq[String], lower: Option[Seq[String]], upper: Option[Seq[String]]) {

  /** The rows of the range as a WHERE conjunct. None without bounds: the whole table. */
  def filterExpr: Option[String] = (lower.map(bound(_, ">", ">=")), upper.map(bound(_, "<", "<"))) match {
    case (None, None) => None
    case (None, Some(below)) => Some(s"($below OR $anyEntryIsNull)")
    case (Some(atOrAbove), below) =>
      Some((atOrAbove +: below.toSeq).map(b => s"($b)").mkString("", " AND ", s" AND NOT ($anyEntryIsNull)"))
  }

  private def anyEntryIsNull: String = key.map(entry => s"isNull($entry)").mkString(" OR ")

  // expanded into `k1 > v1 OR (k1 = v1 AND ...)`, as ClickHouse's key analysis ignores tuple comparisons
  private def bound(values: Seq[String], op: String, lastOp: String): String = {
    def render(terms: List[(String, String)]): String = terms match {
      case (entry, value) :: Nil => s"$entry $lastOp $value"
      case (entry, value) :: rest =>
        val inner = if (rest.length > 1) s"(${render(rest)})" else render(rest)
        s"$entry $op $value OR ($entry = $value AND $inner)"
    }
    render(key.zip(values).toList)
  }
}
