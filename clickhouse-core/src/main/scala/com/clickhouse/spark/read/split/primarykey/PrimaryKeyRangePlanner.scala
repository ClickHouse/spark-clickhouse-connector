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

import com.clickhouse.spark.Logging
import com.clickhouse.spark.client.NodeClient
import com.clickhouse.spark.exception.ClickHouseErrCode
import com.clickhouse.spark.expr.PushedFilter
import com.clickhouse.spark.read.split.primarykey.PrimaryKeySplitSettings.{RowsPerTask, Tasks}
import com.clickhouse.spark.spec.TableSpec
import com.fasterxml.jackson.databind.node.ObjectNode

import scala.util.control.NonFatal

/** Plans the primary key ranges a table is read in, from its primary index. */
object PrimaryKeyRangePlanner extends Logging {

  // `mergeTreeIndex` returns these, then the primary key columns
  private val IndexColumns = Set("part_name", "mark_number", "rows_in_granule")

  // cut points with a longer value are skipped
  private val MaxLiteralLength = 1024

  // the cut query's columns for the time zone its session runs under, and the server's own
  private val SessionTimeZone = "_session_time_zone"
  private val ServerTimeZone = "_server_time_zone"

  // a key column named as a column of `mergeTreeIndex` or of the cut query would clash with it
  private val ReservedNames = IndexColumns ++ Set("_rows_before", "_slice", SessionTimeZone, ServerTimeZone)

  // the ClickHouse settings that set a session's time zone: the setting itself, or a settings profile holding it
  private val TimeZoneSettings = Set("session_timezone", "profile")

  /**
   * Splits `table` into ranges of its primary key holding about the same number of rows, cut from the primary index
   * without reading data: two at least, as many as `splitSettings` size it to. Or why the table is read in one task:
   * its rows fit one, or it can't be split by its primary key.
   *
   * @param tableColumns
   *   every column with its ClickHouse type, telling key columns from key expressions, and the columns in an
   *   expression
   * @param pushedFilters
   *   the filters Spark pushed down; those on the primary key limit the cuts to the rows read
   * @param serverPassthroughSettings
   *   the ClickHouse server settings the user set for the read, passed through to every task's query as they are;
   *   the cut query takes those that set the time zone
   */
  def plan(
    table: TableSpec,
    tableColumns: Map[String, String],
    pushedFilters: Seq[PushedFilter],
    splitSettings: PrimaryKeySplitSettings,
    serverPassthroughSettings: Option[String]
  )(implicit nodeClient: NodeClient): Either[Unsplit, Seq[PrimaryKeyRange]] =
    try
      for {
        splittablePrimaryKey <- getLongestSplittableKeyPrefix(table, tableColumns)
        primaryIndexConditions = getPushedFiltersOnPrimaryKey(splittablePrimaryKey, pushedFilters)
        cutPoints <- getCutPoints(
          table,
          splittablePrimaryKey,
          primaryIndexConditions,
          splitSettings,
          serverPassthroughSettings
        )
      } yield {
        logCuts(table, splittablePrimaryKey, primaryIndexConditions, cutPoints)
        createPrimaryKeyRanges(splittablePrimaryKey, cutPoints)
      }
    catch {
      case NonFatal(e) => Left(NotSplittable("planning the primary key ranges failed", Some(e)))
    }

  /**
   * The entries of ClickHouse's primary key that ranges can be cut on, built from its primary index alone. Or why the
   * table has none.
   */
  private def getLongestSplittableKeyPrefix(
    table: TableSpec,
    tableColumns: Map[String, String]
  )(implicit nodeClient: NodeClient): Either[NotSplittable, Seq[PrimaryKeyEntry]] =
    for {
      _ <- check(table.engine.endsWith("MergeTree"), s"the ${table.engine} engine has no primary index")
      _ <- check(table.primary_key.nonEmpty, "the table has no primary key")
      keyNames = describeKey(table)
      clashing = keyNames.filter(ReservedNames)
      _ <- check(
        clashing.isEmpty,
        s"the primary key has a column named as one the cut query uses: ${clashing.mkString(", ")}"
      )
      indexColumns <- describeIndex(table).toRight(NotSplittable("reading the primary index needs ClickHouse 24.2+"))
      primaryKey <- splittableKeyPrefix(indexColumns, tableColumns).left.map {
        case UnsupportedType =>
          NotSplittable(
            "the primary key does not start with an integer, date, date time, string or UUID column or expression"
          )
        case NameNotRebuilt(name) =>
          NotSplittable(
            "the primary key starts with an entry whose SQL can't be rebuilt from its name in the primary index: " +
              name
          )
      }
      // in case ClickHouse stops listing the key columns of `mergeTreeIndex` in primary key order
      _ <- check(
        followsKeyOrder(primaryKey, keyNames),
        s"mergeTreeIndex lists the primary key as ${primaryKey.map(_.name).mkString(", ")}, " +
          s"not in key order: ${keyNames.mkString(", ")}"
      )
    } yield primaryKey

  // the primary key's entries in key order, as ClickHouse names them in a SELECT, and so in `mergeTreeIndex`
  private def describeKey(table: TableSpec)(implicit nodeClient: NodeClient): Seq[String] =
    nodeClient
      .syncQueryAndCheckOutputJSONEachRow(
        s"DESCRIBE (SELECT ${table.primary_key} " +
          s"FROM ${SqlText.quoteIdentifier(table.database)}.${SqlText.quoteIdentifier(table.name)})"
      )
      .records.toList.map(_.get("name").asText)

  /**
   * Whether the split key starts the primary key, in its order. `keyNames` are the primary key's entries as
   * ClickHouse names them in a SELECT, which is how `mergeTreeIndex` names them too.
   */
  private[primarykey] def followsKeyOrder(splitKey: Seq[PrimaryKeyEntry], keyNames: Seq[String]): Boolean =
    keyNames.take(splitKey.length) == splitKey.map(_.name)

  // a step of the plan: passes when `holds`, else ends it with why the table can't be split
  private def check(holds: Boolean, whyNot: String): Either[NotSplittable, Unit] =
    if (holds) Right(()) else Left(NotSplittable(whyNot))

  // the key columns of the index with their types; None before ClickHouse 24.2, which lacks `mergeTreeIndex`
  private def describeIndex(table: TableSpec)(implicit nodeClient: NodeClient): Option[Seq[(String, String)]] =
    nodeClient.syncQueryOutputJSONEachRow(
      s"DESCRIBE TABLE mergeTreeIndex(${SqlText.quote(table.database)}, ${SqlText.quote(table.name)})"
    ) match {
      case Left(e) if e.code == ClickHouseErrCode.UNKNOWN_FUNCTION.code() => None
      case Left(e) => throw e
      case Right(output) =>
        val columns = output.records.toList.map(row => row.get("name").asText -> row.get("type").asText)
        Some(columns.filterNot { case (name, _) => IndexColumns.contains(name) })
    }

  /**
   * The longest prefix of the primary key that ranges can be cut on, columns and expressions alike: an entry per key
   * column of the index, built from its name and type, up to the first that ranges can't be cut on. Or why they
   * can't be cut on the first. `indexColumns` are the key columns of the index, in key order.
   */
  private[primarykey] def splittableKeyPrefix(
    indexColumns: Seq[(String, String)],
    tableColumns: Map[String, String]
  ): Either[NotCutOn, Seq[PrimaryKeyEntry]] = {
    // mergeTreeIndex lists the key columns in primary key order: verified in ClickHouse's source for every release
    // from 24.2 to 26.11, checked by PrimaryKeyRangePlanSuite, and checked on every plan
    val entries = indexColumns.map { case (name, chType) => PrimaryKeyEntry.of(name, chType, tableColumns) }
    entries.headOption match {
      case Some(Left(whyNot)) => Left(whyNot)
      case _ => Right(entries.takeWhile(_.isRight).flatMap(_.toOption))
    }
  }

  /**
   * The pushed filters whose column a primary key entry holds or wraps, as conditions on the primary index. The
   * other filters apply in the tasks only.
   */
  private[primarykey] def getPushedFiltersOnPrimaryKey(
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
    splitSettings: PrimaryKeySplitSettings,
    serverPassthroughSettings: Option[String]
  )(implicit nodeClient: NodeClient): Either[Unsplit, Seq[Seq[String]]] = {
    val firstKeyOfEachSlice = nodeClient
      .syncQueryAndCheckOutputJSONEachRow(
        cutsQuery(table, primaryKey, primaryIndexConditions, splitSettings, serverPassthroughSettings)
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
    // one slice at most: a single granule, or no more rows than the split settings give a task
    if (firstKeyOfEachSlice.length <= 1) Left(FitsOneTask)
    else
      for {
        _ <- checkTimeZone(primaryKey, firstKeyOfEachSlice.head)
        _ <- check(cutPoints.nonEmpty, "the primary index yields no cut point within the filters")
      } yield cutPoints
  }

  // a task evaluates a key expression under the session's time zone, while the index holds it under the server's
  private def checkTimeZone(primaryKey: Seq[PrimaryKeyEntry], indexKey: ObjectNode): Either[NotSplittable, Unit] = {
    val (session, server) = (indexKey.get(SessionTimeZone).asText, indexKey.get(ServerTimeZone).asText)
    check(
      session == server || primaryKey.forall(_.isInstanceOf[ColumnEntry]),
      s"session_timezone is $session, not the server's time zone, $server, so a key expression may evaluate " +
        "differently in a task than in the primary index"
    )
  }

  // a key read from the index as SQL literals, each entry's value read by its name and written as its type needs
  private def toSqlLiterals(primaryKey: Seq[PrimaryKeyEntry], indexKey: ObjectNode): Seq[String] =
    primaryKey.map(entry => entry.keyType.literal(indexKey.get(entry.name).asText))

  // each range repeats its bounds in every scan query
  private def isTooLong(cutPoint: Seq[String]): Boolean = cutPoint.exists(_.length > MaxLiteralLength)

  // where the ranges are cut, and the filters that narrowed the index read
  private def logCuts(
    table: TableSpec,
    primaryKey: Seq[PrimaryKeyEntry],
    primaryIndexConditions: Seq[String],
    cutPoints: Seq[Seq[String]]
  )(implicit nodeClient: NodeClient): Unit = if (log.isDebugEnabled) {
    val key = primaryKey.map(_.sql).mkString("(", ", ", ")")
    val cuts = cutPoints.map(_.mkString("(", ", ", ")")).mkString(", ")
    val within =
      if (primaryIndexConditions.isEmpty) "no filter on the primary key"
      else s"filters on the primary key ${primaryIndexConditions.map(c => s"($c)").mkString(" AND ")}"
    log.debug(
      s"Cut ${table.database}.${table.name} on ${nodeClient.nodeSpec.host} into ${cutPoints.length + 1} ranges of " +
        s"$key at $cuts, within $within"
    )
  }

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
   * `1/slices` of their rows, each value under its entry's name, so ranges cut there hold about as many rows each and
   * none less than a granule. `slices` is the tasks set, or one per `rowsPerTask` of those rows. Every row also tells
   * the session's time zone and the server's: the query takes those of `serverPassthroughSettings` that set the time
   * zone, so its session's is that of a task's query. The others stay off it, as some would fail it or cut it short.
   */
  private[primarykey] def cutsQuery(
    table: TableSpec,
    primaryKey: Seq[PrimaryKeyEntry],
    primaryIndexConditions: Seq[String],
    splitSettings: PrimaryKeySplitSettings,
    serverPassthroughSettings: Option[String]
  ): String = {
    val identifiers = primaryKey.map(_.identifier).mkString(", ")
    val values = primaryKey.map(entry => s"${entry.keyType.read(entry.identifier)} AS ${entry.identifier}")
    val rows = "sum(rows_in_granule) OVER ()"
    val slices = splitSettings match {
      case Tasks(tasks) => tasks.toString
      case RowsPerTask(rowsPerTask) => s"toUInt64(ceil($rows / $rowsPerTask))"
    }
    val timeZoneSettings = serverPassthroughSettings.toSeq.flatMap(SqlText.assignmentsOf(TimeZoneSettings, _))
    val settingsClause = if (timeZoneSettings.isEmpty) "" else timeZoneSettings.mkString("SETTINGS ", ", ", "\n")
    s"""SELECT ${values.mkString(", ")}, timezone() AS $SessionTimeZone, serverTimezone() AS $ServerTimeZone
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
       |$settingsClause""".stripMargin
  }
}
