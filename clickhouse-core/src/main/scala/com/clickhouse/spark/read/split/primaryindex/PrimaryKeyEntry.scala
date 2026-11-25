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

import com.clickhouse.spark.Utils
import com.clickhouse.spark.expr.PushedFilter

/**
 * An entry of the split key. The column of `mergeTreeIndex` named `name` holds its values; `sql` is how a task's
 * filter writes it against the table.
 */
sealed private[primaryindex] trait PrimaryKeyEntry {
  def name: String
  def sql: String
  def keyType: PrimaryKeyType

  /** In the cut query, where the entry is a column of the index. */
  def identifier: String = Utils.wrapBackQuote(name)

  /** A comparison or IN filter as a condition on this entry's index values, when it constrains them. */
  def indexCondition(filter: PushedFilter): Option[String]
}

/** A table column, written back-quoted. */
private[primaryindex] case class ColumnEntry(name: String, keyType: PrimaryKeyType) extends PrimaryKeyEntry {
  def sql: String = Utils.wrapBackQuote(name)

  def indexCondition(filter: PushedFilter): Option[String] = filter match {
    // the index column is named as the table column, so the filter applies as it is
    case PushedFilter.Compare(`name`, _, _) | PushedFilter.In(`name`, _) => Some(filter.sql)
    case _ => None
  }
}

/** A monotonic time function of a table column, so a filter on that column constrains it. */
private[primaryindex] case class MonotonicEntry(
  name: String,
  sql: String,
  keyType: PrimaryKeyType,
  keyFunction: MonotonicPrimaryKeyFunction
) extends PrimaryKeyEntry {

  // the column Spark filters on against the column ClickHouse's key function wraps
  def indexCondition(filter: PushedFilter): Option[String] = filter match {
    case PushedFilter.Compare(filterColumn, op, value) if filterColumn == keyFunction.wrappedColumn =>
      Some(s"$identifier ${relaxed(op).sql} ${keyFunction(value)}")
    case PushedFilter.In(filterColumn, values) if filterColumn == keyFunction.wrappedColumn =>
      Some(s"$identifier IN (${values.map(keyFunction.apply).mkString(", ")})")
    case _ => None
  }

  // a monotonic function repeats values, so `ts < X` only implies `f(ts) <= f(X)`
  private def relaxed(op: PushedFilter.Op): PushedFilter.Op = op match {
    case PushedFilter.Op.Lt => PushedFilter.Op.LtEq
    case PushedFilter.Op.Gt => PushedFilter.Op.GtEq
    case other => other
  }
}

/** Any other expression: cut on, but no filter constrains it. */
private[primaryindex] case class OpaqueEntry(name: String, sql: String, keyType: PrimaryKeyType)
    extends PrimaryKeyEntry {
  def indexCondition(filter: PushedFilter): Option[String] = None
}

private[primaryindex] object PrimaryKeyEntry {

  /**
   * The entry the index column `name` of `chType` is, `spelling` being ClickHouse's formatting of it in the primary
   * key. None when ranges can't be cut on its type.
   */
  def of(name: String, chType: String, spelling: String, tableColumns: Map[String, String]): Option[PrimaryKeyEntry] =
    PrimaryKeyType.of(chType).map { keyType =>
      // parenthesized, as an entry like `a AND b` binds looser than the comparison of a range bound
      val sql = s"($spelling)"
      if (tableColumns.contains(name)) ColumnEntry(name, keyType)
      else if (keyType == PrimaryKeyType.BytesKey) OpaqueEntry(name, sql, keyType)
      else
        MonotonicPrimaryKeyFunction.of(spelling, tableColumns).fold[PrimaryKeyEntry](OpaqueEntry(name, sql, keyType)) {
          keyFunction =>
            MonotonicEntry(name, sql, keyType, keyFunction)
        }
    }
}
