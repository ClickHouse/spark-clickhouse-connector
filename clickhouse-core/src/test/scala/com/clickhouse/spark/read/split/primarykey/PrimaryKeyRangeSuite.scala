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

import com.clickhouse.spark.expr.PushedFilter
import com.clickhouse.spark.read.split.primarykey.PrimaryKeyType._
import com.clickhouse.spark.read.split.primarykey.PrimaryKeyRangePlanner.{
  cutsQuery,
  followsKeyOrder,
  getPushedFiltersOnPrimaryKey,
  splittableKeyPrefix
}
import com.clickhouse.spark.read.split.primarykey.PrimaryKeySplitSettings.{RowsPerTask, Tasks}
import com.clickhouse.spark.spec.TableSpec
import org.scalatest.funsuite.AnyFunSuite

import java.time.LocalDateTime

class PrimaryKeyRangeSuite extends AnyFunSuite {

  test("a single-entry range compares the entry with each bound") {
    assert(PrimaryKeyRange(Seq("`id`"), None, None).filterExpr === None)
    assert(PrimaryKeyRange(Seq("`id`"), Some(Seq("10")), None).filterExpr ===
      Some("(`id` >= 10) AND NOT (isNull(`id`))"))
    assert(PrimaryKeyRange(Seq("`id`"), None, Some(Seq("20"))).filterExpr === Some("(`id` < 20 OR isNull(`id`))"))
    assert(PrimaryKeyRange(Seq("`id`"), Some(Seq("10")), Some(Seq("20"))).filterExpr ===
      Some("(`id` >= 10) AND (`id` < 20) AND NOT (isNull(`id`))"))
  }

  test("the range without a lower bound takes the rows with a NULL key entry, and the others leave them out") {
    val key = Seq("`a`", "toStartOfHour(`ts`)")
    assert(PrimaryKeyRange(key, None, Some(Seq("4", "5"))).filterExpr ===
      Some("(`a` < 4 OR (`a` = 4 AND toStartOfHour(`ts`) < 5) OR isNull(`a`) OR isNull(toStartOfHour(`ts`)))"))
    assert(PrimaryKeyRange(key, Some(Seq("4", "5")), None).filterExpr ===
      Some("(`a` > 4 OR (`a` = 4 AND toStartOfHour(`ts`) >= 5)) AND NOT (isNull(`a`) OR isNull(toStartOfHour(`ts`)))"))
  }

  test("a multi-entry range compares the entries lexicographically, an expression as its call") {
    assert(PrimaryKeyRange(Seq("`a`", "`b`"), Some(Seq("1", "2")), None).filterExpr ===
      Some("(`a` > 1 OR (`a` = 1 AND `b` >= 2)) AND NOT (isNull(`a`) OR isNull(`b`))"))
    assert(PrimaryKeyRange(Seq("`a`", "`b`", "`c`"), Some(Seq("1", "2", "3")), Some(Seq("4", "5", "6"))).filterExpr ===
      Some("(`a` > 1 OR (`a` = 1 AND (`b` > 2 OR (`b` = 2 AND `c` >= 3)))) AND " +
        "(`a` < 4 OR (`a` = 4 AND (`b` < 5 OR (`b` = 5 AND `c` < 6)))) AND " +
        "NOT (isNull(`a`) OR isNull(`b`) OR isNull(`c`))"))
    val hour = "toDateTime('2024-01-05 10:00:00', 'UTC')"
    assert(PrimaryKeyRange(Seq("toStartOfHour(`ts`)", "`id`"), Some(Seq(hour, "7")), None).filterExpr ===
      Some(s"(toStartOfHour(`ts`) > $hour OR (toStartOfHour(`ts`) = $hour AND `id` >= 7)) AND " +
        "NOT (isNull(toStartOfHour(`ts`)) OR isNull(`id`))"))
  }

  test("ranges are cut on integer, date, date time, string and UUID keys") {
    Seq("Int8", "Int16", "Int32", "Int64", "UInt8", "UInt16", "UInt32", "UInt64").foreach { t =>
      assert(PrimaryKeyType.of(t) === Some(IntegerKey), t)
    }
    Seq("Date", "Date32").foreach(t => assert(PrimaryKeyType.of(t) === Some(DateKey), t))
    assert(PrimaryKeyType.of("UUID") === Some(UuidKey))
    assert(PrimaryKeyType.of("DateTime") === Some(DateTimeKey(None)))
    assert(PrimaryKeyType.of("DateTime('Asia/Kolkata')") === Some(DateTimeKey(None)))
    assert(PrimaryKeyType.of("DateTime64(3)") === Some(DateTimeKey(Some(3))))
    assert(PrimaryKeyType.of("DateTime64(6, 'Asia/Kolkata')") === Some(DateTimeKey(Some(6))))
    Seq("String", "FixedString(16)", "LowCardinality(String)", "LowCardinality(FixedString(2))").foreach { t =>
      assert(PrimaryKeyType.of(t) === Some(BytesKey), t)
    }
    assert(PrimaryKeyType.of("LowCardinality(UInt32)") === Some(IntegerKey))
  }

  test("ranges are not cut on types with values outside the order or inexact literals") {
    Seq(
      "Nullable(Int32)",
      "LowCardinality(Nullable(String))",
      "Float32",
      "Float64",
      "Int128",
      "UInt256",
      "Decimal(10, 2)",
      "Bool",
      "Enum8('a' = 1)",
      "Array(Int32)",
      "Tuple(Int32, String)"
    ).foreach(t => assert(PrimaryKeyType.of(t) === None, t))
  }

  test("cut values are written back as exact literals") {
    assert(IntegerKey.literal("-42") === "-42")
    assert(IntegerKey.literal("18446744073709551615") === "18446744073709551615")
    intercept[IllegalArgumentException](IntegerKey.literal("1 OR 1=1"))
    assert(DateKey.literal("2024-01-01") === "'2024-01-01'")
    assert(UuidKey.literal("61f0c404-5cb3-11e7-907b-a6006ad3dba0") === "'61f0c404-5cb3-11e7-907b-a6006ad3dba0'")
    assert(DateTimeKey(None).literal("2024-01-01 10:00:00") === "toDateTime('2024-01-01 10:00:00', 'UTC')")
    assert(DateTimeKey(Some(3)).literal("2024-01-01 10:00:00.123") ===
      "toDateTime64('2024-01-01 10:00:00.123', 3, 'UTC')")
  }

  test("string cut values keep every byte") {
    def hex(bytes: Int*): String = bytes.map(b => f"$b%02X").mkString
    assert(BytesKey.literal(hex('a', 'b')) === "'ab'")
    assert(BytesKey.literal("") === "''")
    assert(BytesKey.literal(hex('i', 't', '\'', 's', '\\')) === "'it\\'s\\\\'")
    // é in UTF-8, a zero byte, and a byte that is not UTF-8 at all
    assert(BytesKey.literal(hex(0xc3, 0xa9, 0x00, 0xff)) === "'\\xC3\\xA9\\x00\\xFF'")
    intercept[IllegalArgumentException](BytesKey.literal("ABC"))
    intercept[IllegalArgumentException](BytesKey.literal("0G"))
  }

  private val columns = Map(
    "tenant" -> "String",
    "ts" -> "DateTime",
    "id" -> "UInt64",
    "score" -> "Float64",
    "event time" -> "DateTime",
    "s" -> "String"
  )
  private val hourOfTs = MonotonicPrimaryKeyFunction("ts", "DateTime", "toStartOfHour(", ")")

  test("a list of expressions is split at its commas outside parentheses, square brackets and quotes") {
    // arguments as the primary index names them: an array, a string holding a comma and a parenthesis, a tuple
    assert(SqlText.splitAtTopLevelCommas("id, [a, b], concat(s, ', ('), (a, b), a") ===
      Some(Seq("id", "[a, b]", "concat(s, ', (')", "(a, b)", "a")))
    // an index into an array, a quoted name holding a comma, an escaped quote
    assert(SqlText.splitAtTopLevelCommas("arr[f(1, 2)], `a,b`, 'it\\'s, so'") ===
      Some(Seq("arr[f(1, 2)]", "`a,b`", "'it\\'s, so'")))
    assert(SqlText.splitAtTopLevelCommas("id") === Some(Seq("id")))
    Seq("a, [b", "a], b", "f(a, b", "a), b", "'a, b").foreach { unbalanced =>
      assert(SqlText.splitAtTopLevelCommas(unbalanced) === None, unbalanced)
    }
  }

  private def fromIndexName(name: String, tableColumns: Set[String] = columns.keySet): Option[String] =
    PrimaryKeyExpression.fromIndexName(name, tableColumns)

  test("the SQL of a key expression is rebuilt from its index name, its table columns back-quoted") {
    assert(fromIndexName("plus(id, 1)") === Some("plus(`id`, 1)"))
    assert(fromIndexName("toStartOfHour(event time)") === Some("toStartOfHour(`event time`)"))
    assert(fromIndexName("toStartOfInterval(ts, toIntervalHour(1), 'UTC')") ===
      Some("toStartOfInterval(`ts`, toIntervalHour(1), 'UTC')"))
    // any function; a negative and a fractional number; a string holding a comma, a parenthesis and a quote
    assert(fromIndexName("anyFunction(id, -1, 0.5, concat(s, ', (', 'it\\'s'))") ===
      Some("anyFunction(`id`, -1, 0.5, concat(`s`, ', (', 'it\\'s'))"))
    // floats as ClickHouse writes them: 1.0, 1e3, 1.5e-7, 1e23
    assert(fromIndexName("f(id, 1., 1000., 1.5e-7, 1e23, -0.)") === Some("f(`id`, 1., 1000., 1.5e-7, 1e23, -0.)"))
    // a string of any length
    val long = "'" + "x" * 100000 + "'"
    assert(fromIndexName(s"position(s, $long)") === Some(s"position(`s`, $long)"))
    // not a call, and arguments that are none of a table column, a number, a string or such a call:
    // a tuple element, an unknown column, an array, a tuple, a literal written as a word, the variable of a lambda
    Seq(
      "id",
      "tup.x",
      "plus(other, 1)",
      "has([1, 2], id)",
      "in(id, (1, 2))",
      "ifNull(id, true)",
      "ifNull(id, NULL)",
      "arrayMap(lambda(tuple(x), plus(x, 1)), arr)",
      "plus(id, 1",
      "plus(id, 1))"
    ).foreach(name => assert(fromIndexName(name) === None, name))
  }

  test("numbers and strings are told as ClickHouse writes them") {
    Seq("1", "-1", "0.5", "1.", "1000.", "-0.", "1.5e-7", "1e23", "''", "'a'", "'it\\'s'", "'a\\\\'", "'a, (b'")
      .foreach(literal => assert(SqlText.isLiteral(literal), literal))
    Seq("", "a", "1x", ".5", "1.2.3", "e5", "-", "true", "NULL", "[1, 2]", "(1, 2)", "'", "'a", "a'", "'a'b'", "'a\\'")
      .foreach(other => assert(!SqlText.isLiteral(other), other))
  }

  test("a name that does not tell what an argument is, is not rebuilt") {
    // a column named as a number or a string is written as that literal is
    assert(fromIndexName("plus(1, id)", Set("id")) === Some("plus(1, `id`)"))
    assert(fromIndexName("plus(1, id)", Set("id", "1")) === None)
    assert(fromIndexName("concat('x', s)", Set("s", "'x'")) === None)
    // so is a column named as any other literal: a float, a word, a tuple, an array
    assert(fromIndexName("plus(id, 1.)", Set("id", "1.")) === None)
    assert(fromIndexName("ifNull(id, true)", Set("id", "true")) === None)
    assert(fromIndexName("in(id, (1, 2))", Set("id", "(1, 2)")) === None)
    assert(fromIndexName("has([1, 2], id)", Set("id", "[1, 2]")) === None)
    // a column named as a call is written as that call is, whether or not the call can be rebuilt
    assert(fromIndexName("toYear(toDate(ts))", Set("toDate(ts)")) === None)
    assert(fromIndexName("toYear(toDate(ts))", Set("toDate(ts)", "ts")) === None)
    assert(fromIndexName("toUInt32(toYear(toDate(ts)))", Set("ts", "toDate(ts)", "toYear(toDate(ts))")) === None)
    assert(fromIndexName("plus(in(a, (1, 2)), a)", Set("a", "in(a, (1, 2))")) === None)
    // a column name the SQL can't back-quote
    assert(fromIndexName("plus(a\\, 1)", Set("a\\")) === None)
    assert(fromIndexName("plus(a`b`c, 1)", Set("a`b`c")) === None)
    // a column name holding a comma, or starting with a space, hides where the arguments end
    assert(fromIndexName("cityHash64(a, b)", Set("a", "b")) === Some("cityHash64(`a`, `b`)"))
    assert(fromIndexName("cityHash64(a, b)", Set("a", "b", "a, b")) === None)
    assert(fromIndexName("negate( x)", Set("x", " x")) === None)
    // such a column outside the name does not matter
    assert(fromIndexName("cityHash64(a, b)", Set("a", "b", "c, d")) === Some("cityHash64(`a`, `b`)"))
  }

  test("the split key is the primary key prefix ranges can be cut on, columns and expressions alike") {
    assert(splittableKeyPrefix(Seq("tenant" -> "String", "ts" -> "DateTime", "id" -> "UInt64"), columns) ===
      Right(Seq(
        ColumnEntry("tenant", BytesKey),
        ColumnEntry("ts", DateTimeKey(None)),
        ColumnEntry("id", IntegerKey)
      )))
    assert(splittableKeyPrefix(Seq("toStartOfHour(ts)" -> "DateTime", "id" -> "UInt64"), columns) ===
      Right(Seq(
        MonotonicEntry("toStartOfHour(ts)", "toStartOfHour(`ts`)", DateTimeKey(None), hourOfTs),
        ColumnEntry("id", IntegerKey)
      )))
    assert(splittableKeyPrefix(Seq("cityHash64(id)" -> "UInt64"), columns) ===
      Right(Seq(UnfilterableEntry("cityHash64(id)", "cityHash64(`id`)", IntegerKey))))
    // only the names pair an index column with its SQL, whatever the order of the columns
    assert(splittableKeyPrefix(Seq("plus(id, 1)" -> "UInt64", "toYear(ts)" -> "UInt16"), columns).map(_.map(_.sql)) ===
      Right(Seq("plus(`id`, 1)", "toYear(`ts`)")))
    assert(splittableKeyPrefix(Seq("toYear(ts)" -> "UInt16", "plus(id, 1)" -> "UInt64"), columns).map(_.map(_.sql)) ===
      Right(Seq("toYear(`ts`)", "plus(`id`, 1)")))
  }

  test("the split key ends at the first entry of an unsupported type, or whose name is not rebuilt") {
    val id = ColumnEntry("id", IntegerKey)
    assert(splittableKeyPrefix(Seq("id" -> "UInt64", "score" -> "Float64", "ts" -> "DateTime"), columns) ===
      Right(Seq(id)))
    assert(splittableKeyPrefix(Seq("id" -> "UInt64", "has([1, 2], id)" -> "UInt8", "ts" -> "DateTime"), columns) ===
      Right(Seq(id)))
    // a column named as a call: the name does not tell which of the two the index holds
    val named = columns + ("toDate(ts)" -> "Date")
    assert(splittableKeyPrefix(Seq("id" -> "UInt64", "toDate(ts)" -> "Date"), named) === Right(Seq(id)))
    assert(splittableKeyPrefix(Seq("id" -> "UInt64", "toDate(ts)" -> "Date"), named - "ts") === Right(Seq(id)))
    // an expression aliased as a column, `assumeNotNull(x) AS x`: the index column is of the expression's type
    val nullable = Map("id" -> "UInt64", "x" -> "Nullable(UInt32)", "n" -> "UInt32")
    assert(splittableKeyPrefix(Seq("id" -> "UInt64", "x" -> "UInt32"), nullable) === Right(Seq(id)))
    assert(splittableKeyPrefix(Seq("id" -> "UInt64", "n" -> "String"), nullable) === Right(Seq(id)))
    // a column of the same key type, declared otherwise: as a Distributed table may declare its local table's column
    assert(splittableKeyPrefix(Seq("tenant" -> "LowCardinality(String)"), columns) ===
      Right(Seq(ColumnEntry("tenant", BytesKey))))
    // the first entry: the table has no split key, for that reason
    assert(splittableKeyPrefix(Seq("score" -> "Nullable(Int32)", "id" -> "UInt64"), columns) === Left(UnsupportedType))
    assert(splittableKeyPrefix(Seq("has([1, 2], id)" -> "UInt8", "id" -> "UInt64"), columns) ===
      Left(NameNotRebuilt("has([1, 2], id)")))
    assert(splittableKeyPrefix(Seq("toDate(ts)" -> "Date"), named) === Left(NameNotRebuilt("toDate(ts)")))
    assert(splittableKeyPrefix(Seq("x" -> "UInt32", "id" -> "UInt64"), nullable) === Left(NameNotRebuilt("x")))
    // the type is looked at first
    assert(splittableKeyPrefix(Seq("array(id, id)" -> "Array(UInt64)"), columns) === Left(UnsupportedType))
  }

  test("a split key out of primary key order is caught, should ClickHouse stop listing mergeTreeIndex in key order") {
    // a guard only: every ClickHouse release from 24.2 lists the key columns of mergeTreeIndex in key order
    val tenant = ColumnEntry("tenant", BytesKey)
    val hour = MonotonicEntry("toStartOfHour(ts)", "toStartOfHour(`ts`)", DateTimeKey(None), hourOfTs)
    val key = Seq("tenant", "toStartOfHour(ts)", "tuple(a, b)")
    assert(followsKeyOrder(Seq(tenant, hour), key))
    assert(followsKeyOrder(Seq(tenant), key))
    assert(!followsKeyOrder(Seq(hour, tenant), key))
    assert(!followsKeyOrder(Seq(hour), key))
    assert(!followsKeyOrder(Seq(tenant, hour), Seq("tenant")))
  }

  test("an expression is written as the call its index name rebuilds to, the index naming it unquoted") {
    // mergeTreeIndex calls the column `toStartOfHour(event time)`, which is not valid SQL
    val entries = splittableKeyPrefix(
      Seq("toStartOfHour(event time)" -> "DateTime", "id" -> "UInt64"),
      columns
    ).fold(whyNot => fail(s"Not cut on: $whyNot"), identity)
    assert(entries.map(_.sql) === Seq("toStartOfHour(`event time`)", "`id`"))
    assert(entries.head.identifier === "`toStartOfHour(event time)`")
    assert(entries.head === MonotonicEntry(
      "toStartOfHour(event time)",
      "toStartOfHour(`event time`)",
      DateTimeKey(None),
      MonotonicPrimaryKeyFunction("event time", "DateTime", "toStartOfHour(", ")")
    ))
    // the index names an operator as its function, so a range bound compares the entry without parentheses
    val sum = splittableKeyPrefix(Seq("plus(id, 1)" -> "UInt64"), columns).fold(_ => Nil, _.map(_.sql))
    assert(PrimaryKeyRange(sum, Some(Seq("5")), None).filterExpr ===
      Some("(plus(`id`, 1) >= 5) AND NOT (isNull(plus(`id`, 1)))"))
    // a String-typed function result follows string order, so a filter on its column can't place the cuts
    assert(splittableKeyPrefix(Seq("toString(ts)" -> "String"), columns) ===
      Right(Seq(UnfilterableEntry("toString(ts)", "toString(`ts`)", BytesKey))))
  }

  test("a monotonic time function is monotonic over a date, time or integer column") {
    Seq("Date", "Date32", "DateTime", "DateTime64(3, 'UTC')", "UInt32", "LowCardinality(Int64)")
      .foreach(t => assert(PrimaryKeyType.isTimeOrInteger(t), t))
    Seq("String", "UUID", "Nullable(DateTime)", "Float64").foreach(t => assert(!PrimaryKeyType.isTimeOrInteger(t), t))
  }

  test("a monotonic time function of one column is recognised with its constant arguments") {
    assert(MonotonicPrimaryKeyFunction.of("toStartOfHour(ts)", columns) === Some(hourOfTs))
    assert(MonotonicPrimaryKeyFunction.of("toStartOfHour(`ts`)", columns) === Some(hourOfTs))
    assert(MonotonicPrimaryKeyFunction.of("toYYYYMM(ts)", columns) === Some(MonotonicPrimaryKeyFunction(
      "ts",
      "DateTime",
      "toYYYYMM(",
      ")"
    )))
    assert(MonotonicPrimaryKeyFunction.of("date_trunc('hour', ts, 'UTC')", columns) ===
      Some(MonotonicPrimaryKeyFunction("ts", "DateTime", "date_trunc('hour', ", ", 'UTC')")))
    assert(MonotonicPrimaryKeyFunction.of("toStartOfInterval(ts, toIntervalHour(1))", columns) ===
      Some(MonotonicPrimaryKeyFunction("ts", "DateTime", "toStartOfInterval(", ", toIntervalHour(1))")))
    assert(MonotonicPrimaryKeyFunction.of("toStartOfDay(ts, 'Europe/Paris')", columns) ===
      Some(MonotonicPrimaryKeyFunction("ts", "DateTime", "toStartOfDay(", ", 'Europe/Paris')")))
    // periodic, not a call, two columns, no column, an unknown column, unbalanced
    assert(MonotonicPrimaryKeyFunction.of("toHour(ts)", columns) === None)
    assert(MonotonicPrimaryKeyFunction.of("toStartOfHour(ts) + 1", columns) === None)
    assert(MonotonicPrimaryKeyFunction.of("plus(toStartOfHour(ts), 1)", columns) === None)
    assert(MonotonicPrimaryKeyFunction.of("toStartOfInterval(ts, id)", columns) === None)
    assert(MonotonicPrimaryKeyFunction.of("toStartOfHour(now())", columns) === None)
    assert(MonotonicPrimaryKeyFunction.of("toStartOfHour(other)", columns) === None)
    assert(MonotonicPrimaryKeyFunction.of("toStartOfHour(ts))", columns) === None)
    // a String column orders as text, not as time; month-level shifts of a DateTime are not monotonic either
    assert(MonotonicPrimaryKeyFunction.of("toDateTime(s)", columns) === None)
    assert(MonotonicPrimaryKeyFunction.of("addMonths(ts, 1)", columns) === None)
    assert(MonotonicPrimaryKeyFunction.of("addDays(ts, 1)", columns) === Some(MonotonicPrimaryKeyFunction(
      "ts",
      "DateTime",
      "addDays(",
      ", 1)"
    )))
    // constants as ClickHouse formats them: negative, nested in a call
    assert(MonotonicPrimaryKeyFunction.of("addDays(ts, -1)", columns) === Some(MonotonicPrimaryKeyFunction(
      "ts",
      "DateTime",
      "addDays(",
      ", -1)"
    )))
    assert(MonotonicPrimaryKeyFunction.of(
      "toStartOfInterval(ts, toIntervalHour(1), toDateTime('2024-01-01 00:30:00'))",
      columns
    ) ===
      Some(MonotonicPrimaryKeyFunction(
        "ts",
        "DateTime",
        "toStartOfInterval(",
        ", toIntervalHour(1), toDateTime('2024-01-01 00:30:00'))"
      )))
    // the column where the function decreases with it, and beside an argument that is not a constant
    assert(MonotonicPrimaryKeyFunction.of("subtractDays(toDate('2030-01-01'), id)", columns) === None)
    assert(MonotonicPrimaryKeyFunction.of("addSeconds(ts, unknown * 60)", columns) === None)
    assert(MonotonicPrimaryKeyFunction.of("addSeconds(ts, now())", columns) === None)
    assert(MonotonicPrimaryKeyFunction.of("date_trunc(ts, 'hour')", columns) === None)
    // toDate reads a small integer as days and a larger one as seconds
    assert(MonotonicPrimaryKeyFunction.of("toDate(id)", columns) === None)
    assert(MonotonicPrimaryKeyFunction.of("toDate(ts)", columns) === Some(MonotonicPrimaryKeyFunction(
      "ts",
      "DateTime",
      "toDate(",
      ")"
    )))
    assert(hourOfTs("'2024-01-05 00:00:00'") === "toStartOfHour(CAST('2024-01-05 00:00:00' AS DateTime))")
  }

  test("a monotonic function of a DateTime column drops the fractional seconds of a literal") {
    def hourOf(columnType: String): String =
      MonotonicPrimaryKeyFunction("ts", columnType, "toStartOfHour(", ")")("'2024-01-05 00:00:00.123456'")
    // a DateTime does not parse them, and the comparison is relaxed to the function's value anyway
    assert(hourOf("DateTime") === "toStartOfHour(CAST('2024-01-05 00:00:00' AS DateTime))")
    assert(hourOf("DateTime('UTC')") === "toStartOfHour(CAST('2024-01-05 00:00:00' AS DateTime('UTC')))")
    assert(hourOf("DateTime64(3)") === "toStartOfHour(CAST('2024-01-05 00:00:00.123456' AS DateTime64(3)))")
    assert(hourOf("Date") === "toStartOfHour(CAST('2024-01-05 00:00:00.123456' AS Date))")
  }

  test("cut points are read from the index granules the key filters keep") {
    val key = Seq(
      ColumnEntry("tenant", BytesKey),
      ColumnEntry("ts", DateTimeKey(None))
    )
    val filters = Seq(
      PushedFilter.Compare("tenant", PushedFilter.Op.Eq, "'a'"),
      PushedFilter.Compare("ts", PushedFilter.Op.GtEq, "'2024-02-01 00:00:00'"),
      PushedFilter.Other("(`tenant` = 'b') OR (`ts` < '2024-01-01 00:00:00')", Set("tenant", "ts")),
      PushedFilter.Compare("value", PushedFilter.Op.Gt, "1"),
      PushedFilter.Other("`tenant` = `value`", Set("tenant", "value"))
    )
    assert(cutsQuery(tableSpec, key, getPushedFiltersOnPrimaryKey(key, filters), settings, None) ===
      """SELECT hex(`tenant`) AS `tenant`, toString(`ts`, 'UTC') AS `ts`, timezone() AS _session_time_zone, serverTimezone() AS _server_time_zone
        |FROM (
        |  SELECT `tenant`, `ts`,
        |    sum(rows_in_granule) OVER (ORDER BY `tenant`, `ts` ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
        |      - rows_in_granule AS _rows_before,
        |    intDiv(_rows_before * toUInt64(ceil(sum(rows_in_granule) OVER () / 4000000)), sum(rows_in_granule) OVER ()) AS _slice
        |  FROM mergeTreeIndex('db', 'tbl')
        |  WHERE rows_in_granule > 0 AND ((`tenant` = 'a')) AND ((`ts` >= '2024-02-01 00:00:00') OR `ts` = defaultValueOfArgumentType(`ts`)) AND (((`tenant` = 'b') OR (`ts` < '2024-01-01 00:00:00')) OR `ts` = defaultValueOfArgumentType(`ts`))
        |)
        |ORDER BY _rows_before
        |LIMIT 1 BY _slice
        |""".stripMargin)
    // a number of tasks slices by that number, whatever the rows
    assert(cutsQuery(tableSpec, key, getPushedFiltersOnPrimaryKey(key, filters), Tasks(4), None).contains(
      "intDiv(_rows_before * 4, sum(rows_in_granule) OVER ()) AS _slice"
    ))
  }

  test("a filter on the column of a monotonic time function places the cuts, strict comparisons relaxed") {
    val key = Seq(
      MonotonicEntry("toStartOfHour(ts)", "toStartOfHour(`ts`)", DateTimeKey(None), hourOfTs),
      ColumnEntry("id", IntegerKey)
    )
    val filters = Seq(
      PushedFilter.Compare("ts", PushedFilter.Op.GtEq, "'2024-01-05 00:00:00'"),
      PushedFilter.Compare("ts", PushedFilter.Op.Lt, "'2024-01-06 00:00:00'"),
      PushedFilter.In("ts", Seq("'2024-01-07 00:00:00'")),
      PushedFilter.Compare("id", PushedFilter.Op.Gt, "5"),
      PushedFilter.Other("`ts` IS NOT NULL", Set("ts"))
    )
    assert(cutsQuery(tableSpec, key, getPushedFiltersOnPrimaryKey(key, filters), settings, None) ===
      """SELECT toString(`toStartOfHour(ts)`, 'UTC') AS `toStartOfHour(ts)`, toString(`id`) AS `id`, timezone() AS _session_time_zone, serverTimezone() AS _server_time_zone
        |FROM (
        |  SELECT `toStartOfHour(ts)`, `id`,
        |    sum(rows_in_granule) OVER (ORDER BY `toStartOfHour(ts)`, `id` ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)
        |      - rows_in_granule AS _rows_before,
        |    intDiv(_rows_before * toUInt64(ceil(sum(rows_in_granule) OVER () / 4000000)), sum(rows_in_granule) OVER ()) AS _slice
        |  FROM mergeTreeIndex('db', 'tbl')
        |  WHERE rows_in_granule > 0 AND ((`toStartOfHour(ts)` >= toStartOfHour(CAST('2024-01-05 00:00:00' AS DateTime)))) AND ((`toStartOfHour(ts)` <= toStartOfHour(CAST('2024-01-06 00:00:00' AS DateTime)))) AND ((`toStartOfHour(ts)` IN (toStartOfHour(CAST('2024-01-07 00:00:00' AS DateTime))))) AND ((`id` > 5) OR `id` = defaultValueOfArgumentType(`id`))
        |)
        |ORDER BY _rows_before
        |LIMIT 1 BY _slice
        |""".stripMargin)
  }

  test("the cut query takes the server passthrough settings that set the time zone, and no others") {
    def settingsClause(serverPassthroughSettings: String): String =
      cutsQuery(tableSpec, Seq(ColumnEntry("id", IntegerKey)), Nil, Tasks(4), Some(serverPassthroughSettings))
        .split("LIMIT 1 BY _slice\n", -1).last
    assert(settingsClause("final=1, session_timezone = 'Asia/Tokyo', max_result_rows=1") ===
      "SETTINGS session_timezone = 'Asia/Tokyo'\n")
    // a settings profile can hold the time zone; the order is kept, as a later assignment wins
    assert(settingsClause("profile='reader', log_comment='x, profile=y', session_timezone='UTC'") ===
      "SETTINGS profile='reader', session_timezone='UTC'\n")
    assert(settingsClause("final=1, max_execution_time=5") === "")
  }

  private val settings = RowsPerTask(4000000)

  private val tableSpec = TableSpec(
    database = "db",
    name = "tbl",
    uuid = "",
    engine = "MergeTree",
    is_temporary = false,
    data_paths = Nil,
    metadata_path = "",
    metadata_modification_time = LocalDateTime.of(2026, 1, 1, 0, 0),
    dependencies_database = Nil,
    dependencies_table = Nil,
    create_table_query = "",
    engine_full = "MergeTree ORDER BY (tenant, ts)",
    partition_key = "",
    sorting_key = "tenant, ts",
    primary_key = "tenant, ts",
    sampling_key = "",
    storage_policy = "",
    total_rows = None,
    total_bytes = None,
    lifetime_rows = None,
    lifetime_bytes = None
  )
}
