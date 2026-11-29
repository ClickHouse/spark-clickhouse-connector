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

import com.clickhouse.spark.client.NodeClient
import com.clickhouse.spark.exception.ClickHouseErrCode
import com.clickhouse.spark.expr.PushedFilter
import com.clickhouse.spark.read.split.primaryindex.PrimaryKeySplitSettings.{RowsPerTask, Tasks}
import com.clickhouse.spark.spec.TableSpec
import com.fasterxml.jackson.databind.JsonNode

import scala.util.control.NonFatal

/** Plans the primary key ranges a table is read in, from its primary index. */
object PrimaryKeyRangePlanner {

  // `mergeTreeIndex` returns these, then the primary key columns
  private val IndexColumns = Set("part_name", "mark_number", "rows_in_granule")

  // cut points with a longer value are skipped
  private val MaxLiteralLength = 1024

  /**
   * Splits `table` into ranges of its primary key holding about the same number of rows, cut from the primary index
   * without reading data: two at least, as many as `settings` size it to. Or why the table is read in one task: its
   * rows fit one, or it can't be split by its primary key.
   *
   * @param tableColumns
   *   every column with its ClickHouse type, telling key columns from key expressions
   * @param pushedFilters
   *   the filters Spark pushed down; those on the primary key limit the cuts to the rows read
   */
  def plan(
    table: TableSpec,
    tableColumns: Map[String, String],
    pushedFilters: Seq[PushedFilter],
    settings: PrimaryKeySplitSettings
  )(implicit nodeClient: NodeClient): Either[Unsplit, Seq[PrimaryKeyRange]] =
    try
      for {
        primaryKey <- getPrimaryKey(table, tableColumns)
        primaryIndexConditions = getPushedFiltersOnPrimaryKey(primaryKey, pushedFilters)
        cutPoints <- getCutPoints(table, primaryKey, primaryIndexConditions, settings)
      } yield createPrimaryKeyRanges(primaryKey, cutPoints)
    catch {
      case NonFatal(e) => Left(NotSplittable("planning the primary key ranges failed", Some(e)))
    }

  /** The entries of ClickHouse's primary key that ranges can be cut on. Or why the table has none. */
  private def getPrimaryKey(
    table: TableSpec,
    tableColumns: Map[String, String]
  )(implicit nodeClient: NodeClient): Either[NotSplittable, Seq[PrimaryKeyEntry]] =
    for {
      _ <- check(table.engine.endsWith("MergeTree"), s"the ${table.engine} engine has no primary index")
      _ <- check(table.primary_key.nonEmpty, "the table has no primary key")
      indexColumns <- describeIndex(table).toRight(NotSplittable("reading the primary index needs ClickHouse 24.2+"))
      spellings <- SqlText.splitArgs(table.primary_key).toRight(NotSplittable("the primary key can't be read"))
      _ <- check(
        indexColumns.count { case (name, _) => !IndexColumns.contains(name) } == spellings.size,
        "the primary index does not list the primary key"
      )
      primaryKey = splittableKeyPrefix(indexColumns, spellings, tableColumns)
      _ <- check(
        primaryKey.nonEmpty,
        "the primary key does not start with an integer, date, date time, string or UUID column or expression"
      )
    } yield primaryKey

  // a step of the plan: passes when `holds`, else ends it with why the table can't be split
  private def check(holds: Boolean, whyNot: String): Either[NotSplittable, Unit] =
    if (holds) Right(()) else Left(NotSplittable(whyNot))

  // None before ClickHouse 24.2, which lacks `mergeTreeIndex`
  private def describeIndex(table: TableSpec)(implicit nodeClient: NodeClient): Option[Seq[(String, String)]] =
    nodeClient.syncQueryOutputJSONEachRow(
      s"DESCRIBE TABLE mergeTreeIndex(${SqlText.quote(table.database)}, ${SqlText.quote(table.name)})"
    ) match {
      case Left(e) if e.code == ClickHouseErrCode.UNKNOWN_FUNCTION.code() => None
      case Left(e) => throw e
      case Right(output) => Some(output.records.toList.map(row => row.get("name").asText -> row.get("type").asText))
    }

  /**
   * The longest prefix of the primary key that ranges can be cut on, columns and expressions alike. `spellings`
   * are the entries as ClickHouse formats them, in the order of the index columns, which name them with their
   * identifiers unquoted.
   */
  private[primaryindex] def splittableKeyPrefix(
    indexColumns: Seq[(String, String)],
    spellings: Seq[String],
    tableColumns: Map[String, String]
  ): Seq[PrimaryKeyEntry] =
    indexColumns
      .filterNot { case (name, _) => IndexColumns.contains(name) }
      .zip(spellings)
      .map { case ((name, chType), spelling) => PrimaryKeyEntry.of(name, chType, spelling, tableColumns) }
      .takeWhile(_.isDefined)
      .flatten

  /**
   * The pushed filters whose column a primary key entry holds or wraps, as conditions on the primary index. The
   * other filters apply in the tasks only.
   */
  private[primaryindex] def getPushedFiltersOnPrimaryKey(
    primaryKey: Seq[PrimaryKeyEntry],
    pushedFilters: Seq[PushedFilter]
  ): Seq[String] = pushedFilters.flatMap(PrimaryIndexConditions(primaryKey, _))

  /**
   * The keys to cut at, in key order, read from the primary index. The smallest is dropped, as cutting there would
   * leave the first range empty. Without a second slice the rows read fit one task.
   */
  private def getCutPoints(
    table: TableSpec,
    primaryKey: Seq[PrimaryKeyEntry],
    primaryIndexConditions: Seq[String],
    settings: PrimaryKeySplitSettings
  )(implicit nodeClient: NodeClient): Either[Unsplit, Seq[Seq[String]]] = {
    val firstKeyOfEachSlice = nodeClient
      .syncQueryAndCheckOutputJSONCompactEachRowWithNamesAndTypes(
        cutsQuery(table, primaryKey, primaryIndexConditions, settings)
      )
      .records.toList
    val cutPoints = firstKeyOfEachSlice
      // the index returns plain text; a task's filter needs each value quoted as its type requires
      .map(toSqlLiterals(primaryKey, _))
      .distinct
      // ordered by key, so the first is the smallest: cutting there would leave the first range empty
      .drop(1)
      // a cut point is pasted into the query of two tasks, so a very long value would bloat those queries
      .filterNot(isTooLong)
    // one slice at most: a single granule, or no more rows than the settings give a task
    if (firstKeyOfEachSlice.length <= 1) Left(FitsOneTask)
    else check(cutPoints.nonEmpty, "the primary index yields no cut point within the filters").map(_ => cutPoints)
  }

  // a key read from the index as SQL literals, each value written as its primary key entry's type needs
  private def toSqlLiterals(primaryKey: Seq[PrimaryKeyEntry], indexKey: Array[JsonNode]): Seq[String] =
    primaryKey.zip(indexKey).map { case (entry, value) => entry.keyType.literal(value.asText) }

  // each range repeats its bounds in every scan query
  private def isTooLong(cutPoint: Seq[String]): Boolean = cutPoint.exists(_.length > MaxLiteralLength)

  /** The `[lower, upper)` ranges between consecutive cut points, open-ended at both ends. */
  private def createPrimaryKeyRanges(
    primaryKey: Seq[PrimaryKeyEntry],
    cutPoints: Seq[Seq[String]]
  ): Seq[PrimaryKeyRange] = {
    val key = primaryKey.map(_.sql)
    val bounds = cutPoints.map(Some(_))
    (None +: bounds).zip(bounds :+ None).map { case (lower, upper) => PrimaryKeyRange(key, lower, upper) }
  }

  /**
   * Orders the granules the conditions keep by the key they start at and returns the key of the first granule in each
   * `1/slices` of their rows, so ranges cut there hold about as many rows each and none less than a granule.
   * `slices` is the tasks set, or one per `rowsPerTask` of those rows.
   */
  private[primaryindex] def cutsQuery(
    table: TableSpec,
    primaryKey: Seq[PrimaryKeyEntry],
    primaryIndexConditions: Seq[String],
    settings: PrimaryKeySplitSettings
  ): String = {
    val identifiers = primaryKey.map(_.identifier).mkString(", ")
    val rows = "sum(rows_in_granule) OVER ()"
    val slices = settings match {
      case Tasks(tasks) => tasks.toString
      case RowsPerTask(rowsPerTask) => s"toUInt64(ceil($rows / $rowsPerTask))"
    }
    s"""SELECT ${primaryKey.map(entry => entry.keyType.read(entry.identifier)).mkString(", ")}
       |FROM (
       |  SELECT $identifiers,
       |    sum(rows_in_granule) OVER (ORDER BY $identifiers ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
       |      - rows_in_granule AS _rows_before,
       |    intDiv(_rows_before * $slices, $rows) AS _slice
       |  FROM mergeTreeIndex(${SqlText.quote(table.database)}, ${SqlText.quote(table.name)})
       |  WHERE ${("rows_in_granule > 0" +: primaryIndexConditions.map(c => s"($c)")).mkString(" AND ")}
       |)
       |ORDER BY _rows_before
       |LIMIT 1 BY _slice
       |""".stripMargin
  }
}
