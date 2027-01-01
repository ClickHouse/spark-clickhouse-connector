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

import com.clickhouse.client.ClickHouseProtocol.HTTP
import com.clickhouse.spark.base.{ClickHouseCloudMixIn, ClickHouseProvider, ClickHouseRetryMixIn, ClickHouseSingleMixIn}
import com.clickhouse.spark.client.NodeClient
import com.clickhouse.spark.expr.PushedFilter
import com.clickhouse.spark.read.split.primarykey.{
  FitsOneTask,
  NotSplittable,
  PrimaryKeyRange,
  PrimaryKeyRangePlanner,
  PrimaryKeySplitSettings,
  Unsplit
}
import com.clickhouse.spark.read.split.primarykey.PrimaryKeySplitSettings.{RowsPerTask, Tasks}
import com.clickhouse.spark.spec.{NodeSpec, TableSpec}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.tags.Cloud

import java.time.LocalDateTime
import java.util.UUID
import scala.collection.JavaConverters._

@Cloud
class ClickHouseCloudPrimaryKeyRangePlanSuite extends PrimaryKeyRangePlanSuite with ClickHouseCloudMixIn

class ClickHouseSinglePrimaryKeyRangePlanSuite extends PrimaryKeyRangePlanSuite with ClickHouseSingleMixIn

abstract class PrimaryKeyRangePlanSuite extends AnyFunSuite with BeforeAndAfterAll with ClickHouseProvider {

  private val granule = 64
  private val rows = 20000
  private val noCutPoint = "the primary index yields no cut point within the filters"
  private val notRebuilt =
    "the primary key starts with an entry whose SQL can't be rebuilt from its name in the primary index"
  private val database = s"test_db_${System.currentTimeMillis()}_${UUID.randomUUID().toString.split("-").head}"

  override def beforeAll(): Unit = {
    super.beforeAll()
    withNodeClient() { client =>
      ClickHouseRetryMixIn.createDatabaseWithRetry(database, client.syncQueryAndCheckOutputJSONEachRow(_))
    }
    if (isCloud) Thread.sleep(2000)
  }

  override def afterAll(): Unit =
    try withNodeClient() { client =>
        ClickHouseRetryMixIn.dropDatabaseWithRetry(database, client.syncQueryAndCheckOutputJSONEachRow(_))
      }
    finally super.afterAll()

  Seq(
    "Int32" -> s"toInt32(number) - ${rows / 2}",
    "Int64" -> "-9223372036854775808 + number",
    "UInt64" -> "18446744073709551615 - number",
    "Date" -> "toDate('2000-01-01') + number",
    "Date32" -> "toDate32('1900-01-01') + number",
    "DateTime" -> "toDateTime('2024-01-01 00:00:00', 'UTC') + number * 3600",
    // span the hour the column's time zone repeats when DST ends
    "DateTime('America/New_York')" -> "toDateTime('2024-11-03 04:30:00', 'UTC') + number",
    "DateTime64(6, 'America/New_York')" ->
      "toDateTime64('2024-11-03 04:30:00', 6, 'UTC') + toIntervalMicrosecond(number * 337123)",
    // every byte value, including quotes, backslashes and bytes that are not UTF-8
    "String" -> "concat(char(number % 256), toString(number))",
    "FixedString(4)" -> "toFixedString(reinterpretAsString(toUInt32(number * 2654435761)), 4)",
    "UUID" -> "generateUUIDv4(number)",
    "LowCardinality(String)" -> "toString(number % 5000)"
  ).foreach { case (keyType, values) =>
    test(s"ranges of a $keyType key hold about as many rows each and cover every row once") {
      withTable(mergeTree(s"(k $keyType, v UInt64)", "ORDER BY k"), s"SELECT $values, number FROM numbers($rows)") {
        table =>
          val ranges = table.ranges(8)
          assert(ranges.length === 8)
          assert(ranges.forall(_.key == Seq("`k`")))
          table.assertCovers(ranges)
          ranges.foreach(range => assert(math.abs(table.count(where(range)) - rows / 8) <= 2 * granule, range))
      }
    }
  }

  test("ranges cover every row once when the key changes in a high-cardinality prefix") {
    withTable(
      mergeTree("(tenant LowCardinality(String), ts DateTime, id UInt64)", "ORDER BY (tenant, ts, id)"),
      s"SELECT ['a', 'b', 'c'][1 + number % 3], toDateTime('2024-01-01 00:00:00') + number * 60, number " +
        s"FROM numbers($rows)"
    ) { table =>
      val ranges = table.ranges(8)
      assert(ranges.length === 8)
      assert(ranges.forall(_.key == Seq("`tenant`", "`ts`", "`id`")))
      table.assertCovers(ranges)
      // three tenants, yet every range holds an eighth of the rows
      ranges.foreach(range => assert(math.abs(table.count(where(range)) - rows / 8) <= 2 * granule, range))
    }
  }

  test("ranges are cut within the rows the key filters keep") {
    withTable(
      mergeTree("(tenant String, ts DateTime)", "PARTITION BY toYYYYMM(ts) ORDER BY (tenant, ts)"),
      s"SELECT ['a', 'b'][1 + number % 2], toDateTime('2024-01-01 00:00:00') + number * 400 FROM numbers($rows)"
    ) { table =>
      val lastMonth = "`ts` >= '2024-03-01 00:00:00'"
      val ranges =
        table.ranges(
          4,
          PushedFilter.Compare("ts", PushedFilter.Op.GtEq, "'2024-03-01 00:00:00'"),
          PushedFilter.Compare("v", PushedFilter.Op.Gt, "0")
        )
      assert(ranges.length === 4)
      table.assertCovers(ranges)
      val inLastMonth = table.count(lastMonth)
      ranges.foreach { range =>
        assert(math.abs(table.count(s"(${where(range)}) AND $lastMonth") - inLastMonth / 4) <= 2 * granule, range)
      }
    }
  }

  test("filters on key columns past a high-cardinality prefix still leave ranges to cut") {
    // ClickHouse 25.3+ does not load `ts` here, and mergeTreeIndex reports it as its default value
    withTable(
      mergeTree("(id UInt64, ts DateTime)", "ORDER BY (id, ts)"),
      s"SELECT number, toDateTime('2024-01-01 00:00:00') + number FROM numbers($rows)"
    ) { table =>
      val ranges = table.ranges(4, PushedFilter.Compare("ts", PushedFilter.Op.GtEq, "'2024-01-01 01:00:00'"))
      assert(ranges.length === 4)
      table.assertCovers(ranges)
    }
  }

  test("a key expression is cut on, written as the call its index name rebuilds to") {
    withTable(
      mergeTree("(tenant String, ts DateTime)", "ORDER BY (tenant, toStartOfHour(ts))"),
      s"SELECT toString(number % 100), toDateTime('2024-01-01 00:00:00') + number FROM numbers($rows)"
    ) { table =>
      val ranges = table.ranges(4)
      assert(ranges.length === 4)
      assert(ranges.forall(_.key == Seq("`tenant`", "toStartOfHour(`ts`)")))
      table.assertCovers(ranges)
    }
  }

  test("the split key follows the primary key's order, not the order the columns are declared in") {
    val columns = "(a UInt64, b UInt64, s String, ts DateTime)"
    Seq(
      "ORDER BY (s, a, b)" -> Seq("`s`", "`a`", "`b`"),
      "ORDER BY (b, s, a)" -> Seq("`b`", "`s`", "`a`"),
      "PRIMARY KEY (b, a) ORDER BY (b, a, s)" -> Seq("`b`", "`a`"),
      "PRIMARY KEY s ORDER BY (s, b)" -> Seq("`s`"),
      "ORDER BY (toDate(ts), s, a)" -> Seq("toDate(`ts`)", "`s`", "`a`"),
      "PRIMARY KEY (b, toStartOfHour(ts)) ORDER BY (b, toStartOfHour(ts), a)" ->
        Seq("`b`", "toStartOfHour(`ts`)")
    ).foreach { case (clauses, key) =>
      withTable(
        mergeTree(columns, clauses),
        s"SELECT number, number % 7, toString(number % 1000), toDateTime('2024-01-01 00:00:00') + number * 60 " +
          s"FROM numbers($rows)"
      ) { table =>
        val ranges = table.ranges(4)
        assert(ranges.forall(_.key == key), clauses)
        table.assertCovers(ranges)
      }
    }
  }

  test("a key expression over a column that needs quoting is rebuilt with the column back-quoted") {
    withTable(
      mergeTree("(`event time` DateTime, id UInt64)", "ORDER BY (toStartOfHour(`event time`), id)"),
      s"SELECT toDateTime('2024-01-01 00:00:00') + number, number FROM numbers($rows)"
    ) { table =>
      val ranges = table.ranges(4, PushedFilter.Compare("event time", PushedFilter.Op.GtEq, "'2024-01-01 04:00:00'"))
      assert(ranges.length === 4)
      assert(ranges.forall(_.key == Seq("toStartOfHour(`event time`)", "`id`")))
      table.assertCovers(ranges)
    }
  }

  test("a key column with a back-quote or a backslash in its name is cut on, the name escaped") {
    withTable(
      mergeTree("(`a\\`b` UInt64, `c\\\\d` UInt64)", "ORDER BY (`a\\`b`, `c\\\\d`)"),
      s"SELECT number % 100, number FROM numbers($rows)"
    ) { table =>
      val ranges = table.ranges(4)
      assert(ranges.length === 4)
      assert(ranges.forall(_.key == Seq("`a\\`b`", "`c\\\\d`")))
      table.assertCovers(ranges)
    }
  }

  test("a key of two expressions is cut on, each on the values of its own index column") {
    // the index names them `intDiv(k, 1000)` and `modulo(k, 1000)`, and each is written as its own name rebuilds to
    withTable(
      mergeTree("(k UInt64)", "ORDER BY (intDiv(k, 1000), k % 1000)"),
      s"SELECT number FROM numbers($rows)"
    ) { table =>
      val ranges = table.ranges(8)
      assert(ranges.length === 8)
      assert(ranges.forall(_.key == Seq("intDiv(`k`, 1000)", "modulo(`k`, 1000)")))
      table.assertCovers(ranges)
      // cut on each other's values, the ranges would not hold as many rows each
      ranges.foreach(range => assert(math.abs(table.count(where(range)) - rows / 8) <= 2 * granule, range))
    }
  }

  test("an array in the key ends the split key, and the entries before it are cut on") {
    // the index holds the entry as `array(a, b)`, of a type ranges are not cut on
    withTable(
      mergeTree("(k UInt64, a UInt32, b UInt32)", "ORDER BY (k, [a, b])"),
      s"SELECT number, 1, 2 FROM numbers($rows)"
    ) { table =>
      val ranges = table.ranges(8)
      assert(ranges.length === 8)
      assert(ranges.forall(_.key == Seq("`k`")))
      table.assertCovers(ranges)
    }
  }

  test("an entry whose index name is not rebuilt ends the split key, and the entries before it are cut on") {
    // the index names the entry `has([1, 2, 3], v)`, and an array is not an argument a name is rebuilt from
    withTable(
      mergeTree("(k UInt64, v UInt64)", "ORDER BY (k, has([1, 2, 3], v))"),
      s"SELECT number, number FROM numbers($rows)"
    ) { table =>
      val ranges = table.ranges(8)
      assert(ranges.length === 8)
      assert(ranges.forall(_.key == Seq("`k`")))
      table.assertCovers(ranges)
    }
  }

  test("a number in a key expression is kept, unless a column of that name makes it ambiguous") {
    // the index names both `1 + a` and `` `1` + a `` as `plus(1, a)`
    withTable(mergeTree("(a UInt32)", "ORDER BY (a, 1 + a)"), s"SELECT number FROM numbers($rows)") { table =>
      val ranges = table.ranges(8)
      assert(ranges.forall(_.key == Seq("`a`", "plus(1, `a`)")))
      table.assertCovers(ranges)
    }
    // a float as the index writes it: 1e3 is `1000.`
    withTable(mergeTree("(a UInt32)", "ORDER BY (toUInt32(a / 1e3), a)"), s"SELECT number FROM numbers($rows)") {
      table =>
        val ranges = table.ranges(8)
        assert(ranges.forall(_.key == Seq("toUInt32(divide(`a`, 1000.))", "`a`")))
        table.assertCovers(ranges)
    }
    withTable(
      mergeTree("(a UInt32, `1` UInt32)", "ORDER BY (a, `1` + a)"),
      s"SELECT number, number FROM numbers($rows)"
    ) { table =>
      val ranges = table.ranges(8)
      assert(ranges.forall(_.key == Seq("`a`")))
      table.assertCovers(ranges)
    }
  }

  test("a column named as a call is not cut on, as the index names the column and the call alike") {
    // the index column is `toDate(ts)` for both keys, holding the call's values for one and the column's for the other
    Seq("toDate(ts)", "`toDate(ts)`").foreach { entry =>
      withTable(
        // 26.12+ rejects a key expression named as a column unless the table allows it
        mergeTree(
          "(id UInt64, ts DateTime, `toDate(ts)` Date)",
          s"ORDER BY (id, $entry)",
          "allow_suspicious_indices = 1"
        ),
        s"SELECT number, toDateTime('2024-01-01 00:00:00') + number * 60, toDate('2000-01-01') + number % 7 " +
          s"FROM numbers($rows)"
      ) { table =>
        val ranges = table.ranges(8)
        assert(ranges.forall(_.key == Seq("`id`")), entry)
        table.assertCovers(ranges)
      }
    }
  }

  test("an expression aliased as a column is not cut on when the index holds another type than the column") {
    // 26.11+ rejects an alias in ORDER BY, yet tables created before keep theirs
    assume(serverVersion.isOlderThan("26.11"))
    // the index names the entry `x`, and holds `assumeNotNull(x)`: cut on the column, its NULLs would be in no range
    withTable(
      mergeTree("(x Nullable(UInt32), id UInt32)", "ORDER BY (assumeNotNull(x) AS x, id)"),
      s"SELECT if(number % 5 = 0, NULL, number), number FROM numbers($rows)"
    ) { table =>
      assert(table.plan(8) === Left(NotSplittable(s"$notRebuilt: x")))
    }
    // of the column's own type the alias can't be told from the column: every row is still in one range
    withTable(
      mergeTree("(ts DateTime, id UInt32)", "ORDER BY (toStartOfHour(ts) AS ts, id)"),
      s"SELECT toDateTime('2024-01-01 00:00:00', 'UTC') + number * 7, number FROM numbers($rows)"
    ) { table =>
      val ranges = table.ranges(8)
      assert(ranges.forall(_.key == Seq("`ts`", "`id`")))
      table.assertCovers(ranges)
    }
  }

  test("a column named as a call inside a key expression is not cut on") {
    // the index names `toUInt32(toYear(toDate(ts)))` alike for the call of `ts` and for either column
    withTable(
      mergeTree(
        "(ts DateTime, `toDate(ts)` Date, `toYear(toDate(ts))` UInt16)",
        "ORDER BY toUInt32(toYear(toDate(ts)))"
      ),
      s"SELECT toDateTime('2000-01-01 00:00:00', 'UTC') + number * 86400, toDate('1990-01-01') + number % 5000, " +
        s"1970 + number % 50 FROM numbers($rows)"
    ) { table =>
      assert(table.plan(8) === Left(NotSplittable(s"$notRebuilt: toUInt32(toYear(toDate(ts)))")))
    }
  }

  test("a row with a NULL key entry is read once, by the range without a lower bound") {
    // ranges are not planned on a key that can be NULL: this is for a filter that names something else than the key
    withTable(
      mergeTree("(name String, tenant Nullable(UInt32), id Nullable(UInt32))", "ORDER BY name"),
      "VALUES ('a', 1, 10), ('b', 2, 40), ('c', 2, 60), ('d', 3, 70), " +
        "('e', NULL, 5), ('f', 2, NULL), ('g', 3, NULL), ('h', 4, NULL)"
    ) { table =>
      val key = Seq("`tenant`", "`id`")
      val (first, second) = (Seq("2", "50"), Seq("3", "50"))
      val ranges = Seq(
        PrimaryKeyRange(key, None, Some(first)),
        PrimaryKeyRange(key, Some(first), Some(second)),
        PrimaryKeyRange(key, Some(second), None)
      )
      table.assertCovers(ranges)
      val withNull = "tenant IS NULL OR id IS NULL"
      assert(ranges.map(range => table.count(s"(${where(range)}) AND ($withNull)")) === Seq(4, 0, 0))
    }
  }

  test("a key expression is not cut on under a session time zone other than the server's") {
    // for a DateTime without a zone, toStartOfDay follows session_timezone in a task, while the index holds it in
    // the server's zone: cut on it, the rows near a cut would be in no range
    withTable(
      mergeTree("(ts DateTime, id UInt32)", "ORDER BY (toStartOfDay(ts), id)"),
      s"SELECT toDateTime('2024-01-01 00:00:00', 'UTC') + number * 60, number FROM numbers($rows)"
    ) { table =>
      val byDayAndId = Seq("toStartOfDay(`ts`)", "`id`")
      // no session time zone set: the server's applies
      assert(table.ranges(8).forall(_.key == byDayAndId))
      val server = table.serverTimeZone
      withSessionTimeZone("Asia/Tokyo") { tokyo =>
        assert(Table(table.name)(tokyo).plan(8) === Left(NotSplittable(
          s"session_timezone is Asia/Tokyo, not the server's time zone, $server, so a key expression may evaluate " +
            "differently in a task than in the primary index"
        )))
      }
      // set to the server's own zone, nothing differs
      withSessionTimeZone(server)(own => assert(Table(table.name)(own).ranges(8).forall(_.key == byDayAndId)))
    }
    // a key of columns does not depend on the session's time zone
    withTable(
      mergeTree("(ts DateTime, id UInt32)", "ORDER BY (ts, id)"),
      s"SELECT toDateTime('2024-01-01 00:00:00', 'UTC') + number * 60, number FROM numbers($rows)"
    ) { table =>
      withSessionTimeZone("Asia/Tokyo") { tokyo =>
        val underTokyo = Table(table.name)(tokyo)
        val ranges = underTokyo.ranges(8)
        assert(ranges.length === 8)
        assert(ranges.forall(_.key == Seq("`ts`", "`id`")))
        underTokyo.assertCovers(ranges)
      }
    }
  }

  test("the cut query runs under the time zone the server passthrough settings give a task's query") {
    // a task's query runs under all of them; the cut query takes those that set the time zone, so both tell the same
    withTable(
      mergeTree("(ts DateTime, id UInt32)", "ORDER BY (toStartOfDay(ts), id)"),
      s"SELECT toDateTime('2024-01-01 00:00:00', 'UTC') + number * 60, number FROM numbers($rows)"
    ) { table =>
      // the cut query tells Asia/Tokyo, as a task's query would, so the key expression is not cut on
      val underTokyo = Left(NotSplittable(
        s"session_timezone is Asia/Tokyo, not the server's time zone, ${table.serverTimeZone}, so a key expression " +
          "may evaluate differently in a task than in the primary index"
      ))
      assert(table.withServerPassthroughSettings("session_timezone='Asia/Tokyo'").plan(8) === underTokyo)
      // a settings profile sets it too; not on Cloud, whose replicas learn of a new profile with a delay
      if (!isCloud) withSettingsProfile("session_timezone = 'Asia/Tokyo'") { profile =>
        assert(table.withServerPassthroughSettings(s"profile='$profile'").plan(8) === underTokyo)
      }
    }
  }

  test("the cut query runs under no other server passthrough setting") {
    withTable(
      mergeTree("(ts DateTime, id UInt32)", "ORDER BY (toStartOfDay(ts), id)"),
      s"SELECT toDateTime('2024-01-01 00:00:00', 'UTC') + number * 60, number FROM numbers($rows)"
    ) { table =>
      // either of these would fail the cut query and leave the table one task
      val ranges = table.withServerPassthroughSettings("use_query_cache=1, max_result_rows=1").ranges(8)
      assert(ranges.length === 8)
      assert(ranges.forall(_.key == Seq("toStartOfDay(`ts`)", "`id`")))
    }
  }

  test("a filter on the column of a time function in the key places the cuts within the rows it keeps") {
    // a row a second for five and a half hours; the filter keeps the last hour and a half
    withTable(
      mergeTree("(ts DateTime, id UInt64)", "ORDER BY (toStartOfHour(ts), id)"),
      s"SELECT toDateTime('2024-01-01 00:00:00') + number, number FROM numbers($rows)"
    ) { table =>
      val lastHours = "`ts` >= '2024-01-01 04:00:00'"
      val ranges = table.ranges(4, PushedFilter.Compare("ts", PushedFilter.Op.GtEq, "'2024-01-01 04:00:00'"))
      assert(ranges.length === 4)
      assert(ranges.forall(_.key == Seq("toStartOfHour(`ts`)", "`id`")))
      table.assertCovers(ranges)
      val kept = table.count(lastHours)
      ranges.foreach { range =>
        assert(math.abs(table.count(s"(${where(range)}) AND $lastHours") - kept / 4) <= 2 * granule, range)
      }
    }
  }

  test("a table smaller than the requested ranges gets fewer, none smaller than a granule") {
    withTable(mergeTree("(k UInt64)", "ORDER BY k"), s"SELECT number FROM numbers(${granule * 3})") { table =>
      val ranges = table.ranges(8)
      assert(ranges.length === 3)
      table.assertCovers(ranges)
      ranges.foreach(range => assert(table.count(where(range)) === granule))
    }
  }

  test("a range is cut per rows per task the key filters keep, or into the tasks set whatever the rows") {
    withTable(mergeTree("(k UInt64)", "ORDER BY k"), s"SELECT number FROM numbers($rows)") { table =>
      val rowsPerTask = rows / 10
      val ranges = table.ranges(RowsPerTask(rowsPerTask))
      assert(ranges.length === 10)
      table.assertCovers(ranges)
      ranges.foreach(range => assert(math.abs(table.count(where(range)) - rowsPerTask) <= 2 * granule, range))
      // the filter keeps half the rows: half the tasks by rows, as many by tasks
      val upperHalf = PushedFilter.Compare("k", PushedFilter.Op.GtEq, (rows / 2).toString)
      assert(table.ranges(RowsPerTask(rowsPerTask), upperHalf).length === 5)
      assert(table.ranges(Tasks(6), upperHalf).length === 6)
      val bySix = table.ranges(Tasks(6))
      assert(bySix.length === 6)
      table.assertCovers(bySix)
    }
  }

  test("a smallest key spanning several granules does not leave the first range empty") {
    withTable(
      mergeTree("(k UInt64)", "ORDER BY k"),
      s"SELECT if(number < ${rows / 3}, 0, number) FROM numbers($rows)"
    ) {
      table =>
        val ranges = table.ranges(8)
        table.assertCovers(ranges)
        ranges.foreach(range => assert(table.count(where(range)) > 0, range))
    }
  }

  test("cut values too long for a scan query are skipped, leaving the table unsplit") {
    withTable(
      mergeTree("(k String)", "ORDER BY k"),
      s"SELECT concat(repeat('x', 2000), toString(number)) FROM numbers($rows)"
    ) { table =>
      assert(table.plan(8) === Left(NotSplittable(noCutPoint)))
    }
  }

  test("rows that fit one task are not split, which is not a failure to split") {
    // no granule, one granule, and filters keeping one granule of many
    Seq(0, granule).foreach { n =>
      withTable(mergeTree("(k UInt64)", "ORDER BY k"), s"SELECT number FROM numbers($n)") { table =>
        assert(table.plan(8) === Left(FitsOneTask), n)
      }
    }
    withTable(mergeTree("(k UInt64)", "ORDER BY k"), s"SELECT number FROM numbers($rows)") { table =>
      assert(table.plan(8, PushedFilter.Compare("k", PushedFilter.Op.Eq, "0")) === Left(FitsOneTask))
    }
  }

  test("tables without a key we can cut on are not split, saying why") {
    val noSplitColumn =
      "the primary key does not start with an integer, date, date time, string or UUID column or expression"
    Seq(
      mergeTree("(k UInt64)", "ORDER BY tuple()") -> "the table has no primary key",
      mergeTree("(k Nullable(UInt64))", "ORDER BY k", "allow_nullable_key = 1") -> noSplitColumn,
      mergeTree("(k Float64)", "ORDER BY k") -> noSplitColumn,
      mergeTree("(k UInt64)", "ORDER BY toFloat64(k)") -> noSplitColumn,
      mergeTree("(k UInt64)", "ORDER BY has([1, 2, 3], k)") -> s"$notRebuilt: has([1, 2, 3], k)",
      "(k UInt64) ENGINE = Memory" -> "the Memory engine has no primary index"
    ).foreach { case (ddl, reason) =>
      withTable(ddl, "SELECT 1") { table =>
        assert(table.plan(8) === Left(NotSplittable(reason)), ddl)
      }
    }
  }

  test("a key column named as a column of mergeTreeIndex or the cut query leaves the table unsplit, saying why") {
    Seq(
      "part_name",
      "mark_number",
      "rows_in_granule",
      "_rows_before",
      "_slice",
      "_session_time_zone",
      "_server_time_zone"
    ).foreach { name =>
      withTable(
        mergeTree(s"(id UInt64, `$name` UInt64)", s"ORDER BY (id, `$name`)"),
        s"SELECT number, number FROM numbers($rows)"
      ) { table =>
        assert(
          table.plan(4) === Left(NotSplittable(s"the primary key has a column named as one the cut query uses: $name")),
          name
        )
      }
    }
  }

  private case class Table(name: String, serverPassthroughSettings: Option[String] = None)(implicit
    client: NodeClient
  ) {

    private def records(sql: String) = client.syncQueryAndCheckOutputJSONEachRow(sql).records

    lazy val spec: TableSpec = {
      val row =
        records(s"SELECT engine, primary_key FROM system.tables WHERE database = '$database' AND name = '$name'").head
      TableSpec(
        database = database,
        name = name,
        uuid = "",
        engine = row.get("engine").asText,
        is_temporary = false,
        data_paths = Nil,
        metadata_path = "",
        metadata_modification_time = LocalDateTime.of(2026, 1, 1, 0, 0),
        dependencies_database = Nil,
        dependencies_table = Nil,
        create_table_query = "",
        engine_full = "",
        partition_key = "",
        sorting_key = "",
        primary_key = row.get("primary_key").asText,
        sampling_key = "",
        storage_policy = "",
        total_rows = None,
        total_bytes = None,
        lifetime_rows = None,
        lifetime_bytes = None
      )
    }

    private lazy val columns: Map[String, String] =
      records(s"SELECT name, type FROM system.columns WHERE database = '$database' AND table = '$name'")
        .map(row => row.get("name").asText -> row.get("type").asText).toMap

    // `slices` tasks, data permitting
    private def sized(slices: Int): PrimaryKeySplitSettings = Tasks(slices)

    def plan(slices: Int, filters: PushedFilter*): Either[Unsplit, Seq[PrimaryKeyRange]] =
      plan(sized(slices), filters: _*)

    def plan(settings: PrimaryKeySplitSettings, filters: PushedFilter*): Either[Unsplit, Seq[PrimaryKeyRange]] =
      PrimaryKeyRangePlanner.plan(spec, columns, filters, settings, serverPassthroughSettings)

    // the planned ranges of a table that must be splittable
    def ranges(slices: Int, filters: PushedFilter*): Seq[PrimaryKeyRange] =
      ranges(sized(slices), filters: _*)

    def ranges(settings: PrimaryKeySplitSettings, filters: PushedFilter*): Seq[PrimaryKeyRange] =
      plan(settings, filters: _*).fold(why => fail(s"Not split: $why"), identity)

    def serverTimeZone: String = records("SELECT serverTimezone() AS zone").head.get("zone").asText

    // the table as planned for a read with these server passthrough settings
    def withServerPassthroughSettings(settings: String): Table = copy(serverPassthroughSettings = Some(settings))

    def count(where: String): Long = records(s"SELECT count() AS c FROM `$database`.`$name` WHERE $where")
      .head.get("c").asLong

    // every row in exactly one range, checked row by row and through the primary index
    def assertCovers(ranges: Seq[PrimaryKeyRange]): Unit = {
      assert(count(ranges.map(range => s"(${where(range)})").mkString("", " + ", " != 1")) === 0)
      assert(ranges.map(range => count(where(range))).sum === count("1=1"))
    }
  }

  // the rows of a range, as `Table.count` takes them
  private def where(range: PrimaryKeyRange): String = range.filterExpr.getOrElse("1=1")

  private def mergeTree(columns: String, clauses: String, settings: String*): String =
    s"$columns ENGINE = MergeTree $clauses SETTINGS ${(s"index_granularity = $granule" +: settings).mkString(", ")}"

  // a connection whose queries run under `timeZone`, as the catalog option clickhouse_setting_session_timezone makes them
  private def withSessionTimeZone(timeZone: String)(f: NodeClient => Unit): Unit =
    Utils.tryWithResource(NodeClient(NodeSpec(
      clickhouseHost,
      Some(clickhouseHttpPort),
      Some(clickhouseTcpPort),
      HTTP,
      ssl = isSslEnabled,
      username = clickhouseUser,
      database = clickhouseDatabase,
      password = clickhousePassword,
      options = Map("clickhouse_setting_session_timezone" -> timeZone).asJava
    )))(f)

  // a settings profile holding `settings`, dropped after `f`
  private def withSettingsProfile(settings: String)(f: String => Unit): Unit = withNodeClient() { client =>
    val profile = s"pk_range_${UUID.randomUUID().toString.replace("-", "")}"
    client.syncQueryAndCheckOutputJSONEachRow(s"CREATE SETTINGS PROFILE `$profile` SETTINGS $settings")
    try f(profile)
    finally client.syncQueryAndCheckOutputJSONEachRow(s"DROP SETTINGS PROFILE IF EXISTS `$profile`")
  }

  /** Creates a table with a random name as `ddl`, fills it from `select` and drops it after `f`. */
  private def withTable(ddl: String, select: String)(f: Table => Unit): Unit = withNodeClient() { implicit client =>
    val name = s"pk_range_${UUID.randomUUID().toString.replace("-", "")}"
    client.syncQueryAndCheckOutputJSONEachRow(s"CREATE TABLE IF NOT EXISTS `$database`.`$name` $ddl")
    if (isCloud) Thread.sleep(1000)
    try {
      client.syncQueryAndCheckOutputJSONEachRow(s"INSERT INTO `$database`.`$name` $select")
      val table = Table(name)
      // each Cloud query may reach another replica, and mergeTreeIndex ignores select_sequential_consistency
      if (isCloud && table.spec.engine.endsWith("MergeTree"))
        client.syncQueryAndCheckOutputJSONEachRow(s"SYSTEM SYNC REPLICA ON CLUSTER default `$database`.`$name`")
      f(table)
    } finally client.syncQueryAndCheckOutputJSONEachRow(s"DROP TABLE IF EXISTS `$database`.`$name`")
  }
}
