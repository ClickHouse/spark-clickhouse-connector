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
import com.clickhouse.spark.expr.PushedFilter

/**
 * An entry of the split key. The column of `mergeTreeIndex` named `name` holds its values; `sql` is how a task's
 * filter writes it against the table.
 */
sealed private[primarykey] trait PrimaryKeyEntry {
  def name: String
  def sql: String
  def keyType: PrimaryKeyType

  /** In the cut query, where the entry is a column of the index. */
  def identifier: String = Utils.wrapBackQuote(name)

  /** A comparison or IN filter as a condition on this entry's index values, when it constrains them. */
  def indexCondition(filter: PushedFilter): Option[String]
}

/** A table column, written back-quoted. */
private[primarykey] case class ColumnEntry(name: String, keyType: PrimaryKeyType) extends PrimaryKeyEntry {
  def sql: String = Utils.wrapBackQuote(name)

  def indexCondition(filter: PushedFilter): Option[String] = filter match {
    // the index column is named as the table column, so the filter applies as it is
    case PushedFilter.Compare(`name`, _, _) | PushedFilter.In(`name`, _) => Some(filter.sql)
    case _ => None
  }
}

/** A monotonic time function of a table column, so a filter on that column constrains it. */
private[primarykey] case class MonotonicEntry(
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

  // many values share one f(ts): a row with ts < X can have f(ts) = f(X), so a strict bound would lose it,
  // e.g. ts < '2024-03-15' keeps ts = '2024-03-10', yet toStartOfMonth gives '2024-03-01' for both
  private def relaxed(op: PushedFilter.Op): PushedFilter.Op = op match {
    case PushedFilter.Op.Lt => PushedFilter.Op.LtEq
    case PushedFilter.Op.Gt => PushedFilter.Op.GtEq
    case other => other
  }
}

/** An expression whose relation to the table's columns is undetermined: cut on, but no filter constrains it. */
private[primarykey] case class UndeterminedEntry(name: String, sql: String, keyType: PrimaryKeyType)
    extends PrimaryKeyEntry {
  def indexCondition(filter: PushedFilter): Option[String] = None
}

/** Why ranges can't be cut on an entry of the primary key, which ends the split key before it. */
sealed private[primarykey] trait NotCutOn
private[primarykey] case object UnsupportedType extends NotCutOn
private[primarykey] case class NameNotRebuilt(name: String) extends NotCutOn

private[primarykey] object PrimaryKeyEntry {

  /**
   * The entry the index column `name` of `chType` is: a table column, or an expression whose SQL is rebuilt from the
   * name. Or why ranges can't be cut on it.
   */
  def of(name: String, chType: String, tableColumns: Map[String, String]): Either[NotCutOn, PrimaryKeyEntry] =
    PrimaryKeyType.of(chType).toRight(UnsupportedType).flatMap { keyType =>
      tableColumns.get(name) match {
        // a column named as a call is written as that call is
        case Some(_) if PrimaryKeyExpression.isCall(name) => Left(NameNotRebuilt(name))
        // an expression aliased as a column: the index holds the expression, of its own type
        case Some(columnType) if !PrimaryKeyType.of(columnType).contains(keyType) => Left(NameNotRebuilt(name))
        case Some(_) => Right(ColumnEntry(name, keyType))
        // try to find an expression like toStartOfMonth
        case None =>
          PrimaryKeyExpression.fromIndexName(name, tableColumns.keySet).toRight(NameNotRebuilt(name)).map { sql =>
            if (keyType == PrimaryKeyType.BytesKey) UndeterminedEntry(name, sql, keyType)
            else
              MonotonicPrimaryKeyFunction.of(sql, tableColumns).fold[PrimaryKeyEntry](
                UndeterminedEntry(name, sql, keyType)
              ) {
                keyFunction =>
                  MonotonicEntry(name, sql, keyType, keyFunction)
              }
          }
      }
    }
}
