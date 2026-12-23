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

import com.clickhouse.spark.expr.PushedFilter
import org.apache.spark.sql.sources._
import org.scalatest.funsuite.AnyFunSuite

import java.io.{ByteArrayOutputStream, ObjectOutputStream}
import java.sql.{Date, Timestamp}
import java.time.Instant
import java.util.TimeZone

class SQLHelperSuite extends AnyFunSuite with SQLHelper {

  // A JVM default zone that differs from the catalog zone, as in issue #607.
  private def withJvmZone[T](zone: String)(body: => T): T = {
    val original = TimeZone.getDefault
    TimeZone.setDefault(TimeZone.getTimeZone(zone))
    try body
    finally TimeZone.setDefault(original)
  }

  private def compile(f: Filter): Option[String] = compileFilter(f)

  test("timestamp comparisons are UTC DateTime64 literals whatever the JVM zone") {
    // Spark's literal '2024-01-05 00:00:00' in America/Los_Angeles
    val instant = Instant.parse("2024-01-05T08:00:00Z")
    val expected = Some("`ts` >= toDateTime64('2024-01-05 08:00:00', 6, 'UTC')")
    Seq("UTC", "America/Los_Angeles", "Asia/Kolkata", "Asia/Tokyo").foreach { zone =>
      withJvmZone(zone) {
        assert(compile(GreaterThanOrEqual("ts", Timestamp.from(instant))) === expected, zone)
        assert(compile(GreaterThanOrEqual("ts", instant)) === expected, zone)
      }
    }
  }

  test("a scan that mixes in SQLHelper still serializes after compiling a timestamp") {
    // Scans such as ClickHouseBatchScan mix this trait in and are serialized to executors after the
    // driver has compiled the pushed filters, which initializes the (non-serializable) formatter.
    val helper = new SQLHelper with Serializable {}
    assert(helper.compileFilter(GreaterThan("ts", Instant.parse("2024-01-05T08:00:00Z"))).isDefined)
    val out = new ObjectOutputStream(new ByteArrayOutputStream())
    try out.writeObject(helper)
    finally out.close()
  }

  test("Timestamp and Instant literals render the same") {
    withJvmZone("America/Los_Angeles") {
      Seq("2024-01-05T08:00:00Z", "2024-01-05T08:00:00.5Z", "1969-12-31T23:59:59.999999Z").foreach { text =>
        val instant = Instant.parse(text)
        assert(compileValue(Timestamp.from(instant)) === compileValue(instant), text)
      }
    }
  }

  test("sub-second and pre-1970 comparisons keep their value") {
    val subSecond = Instant.parse("2024-01-05T08:00:00.123456Z")
    assert(compile(GreaterThan("ts", subSecond)) ===
      Some("`ts` > toDateTime64('2024-01-05 08:00:00.123456', 6, 'UTC')"))
    val pre1970 = Instant.parse("1969-07-20T20:17:40Z")
    assert(compile(LessThan("ts", Timestamp.from(pre1970))) ===
      Some("`ts` < toDateTime64('1969-07-20 20:17:40', 6, 'UTC')"))
  }

  test("IN with whole-second timestamps is pushed as UTC DateTime literals") {
    withJvmZone("America/Los_Angeles") {
      val values: Array[Any] = Array(
        Timestamp.from(Instant.parse("2024-01-05T08:00:00Z")),
        Instant.parse("2024-01-05T09:00:00Z")
      )
      assert(compile(In("ts", values)) === Some(
        "`ts` IN (toDateTime('2024-01-05 08:00:00', 'UTC'),toDateTime('2024-01-05 09:00:00', 'UTC'))"
      ))
    }
  }

  test("IN with a timestamp a DateTime cannot hold is not pushed") {
    Seq("2024-01-05T09:00:00.5Z", "1969-12-31T23:59:59Z", "2106-02-07T06:28:16Z").foreach { text =>
      val values: Array[Any] = Array(Timestamp.from(Instant.parse("2024-01-05T08:00:00Z")), Instant.parse(text))
      assert(compile(In("ts", values)) === None, text)
      assert(compile(Not(In("ts", values))) === None, text)
      assert(compile(And(In("ts", values), IsNotNull("ts"))) === None, text)
    }
    val bounds: Array[Any] = Array(Instant.EPOCH, Instant.parse("2106-02-07T06:28:15Z"))
    assert(compile(In("ts", bounds)).isDefined)
  }

  test("IN without timestamps is unchanged") {
    assert(compile(In("id", Array[Any](1, 2, 3))) === Some("`id` IN (1,2,3)"))
    assert(compile(In("s", Array[Any]("a", "b'c"))) === Some("`s` IN ('a','b\\'c')"))
  }

  test("string literals escape quotes and backslashes") {
    assert(compile(EqualTo("s", "it's")) === Some("""`s` = 'it\'s'"""))
    assert(compile(EqualTo("s", """C:\""")) === Some("""`s` = 'C:\\'"""))
    assert(compile(EqualTo("s", """\' OR 1=1)) --""")) === Some("""`s` = '\\\' OR 1=1)) --'"""))
    assert(compile(In("s", Array[Any]("""a\b""", "c'd"))) === Some("""`s` IN ('a\\b','c\'d')"""))
  }

  test("startsWith, endsWith and contains match their value literally") {
    assert(compile(StringStartsWith("s", "abc")) === Some("`s` LIKE 'abc%'"))
    assert(compile(StringStartsWith("s", "a_")) === Some("""`s` LIKE 'a\\_%'"""))
    assert(compile(StringEndsWith("s", "50%")) === Some("""`s` LIKE '%50\\%'"""))
    assert(compile(StringContains("s", "it's")) === Some("""`s` LIKE '%it\'s%'"""))
    // a trailing backslash must not escape the wildcard after it
    assert(compile(StringStartsWith("s", """C:\""")) === Some("""`s` LIKE 'C:\\\\%'"""))
  }

  test("Date literal stays a calendar date") {
    withJvmZone("America/Los_Angeles") {
      assert(compile(EqualTo("d", Date.valueOf("2024-01-05"))) === Some("`d` = '2024-01-05'"))
    }
  }

  test("pushed filters keep the shape of a comparison and of an IN list, timestamps as compileFilter writes them") {
    val eight = Instant.parse("2024-01-05T08:00:00Z")
    val nine = Instant.parse("2024-01-05T09:00:00Z")
    val pushed = compilePushedFilters(Seq(
      GreaterThanOrEqual("ts", Timestamp.from(eight)),
      In("ts", Array[Any](Timestamp.from(eight), nine)),
      IsNotNull("ts")
    ))
    assert(pushed === Seq(
      PushedFilter.Compare("ts", PushedFilter.Op.GtEq, "toDateTime64('2024-01-05 08:00:00', 6, 'UTC')"),
      PushedFilter.In(
        "ts",
        Seq("toDateTime('2024-01-05 08:00:00', 'UTC')", "toDateTime('2024-01-05 09:00:00', 'UTC')")
      ),
      PushedFilter.Other("`ts` IS NOT NULL", Set("ts"))
    ))
  }

  test("a pushed filter is the SQL compileFilter compiles, and is left out when that pushes nothing") {
    val whole = Instant.parse("2024-01-05T08:00:00Z")
    val subSecond = Instant.parse("2024-01-05T09:00:00.5Z")
    val filters = Seq(
      EqualTo("id", 1),
      LessThan("ts", whole),
      LessThanOrEqual("ts", subSecond),
      GreaterThan("s", "b'c"),
      GreaterThanOrEqual("ts", Timestamp.from(whole)),
      In("ts", Array[Any](whole)),
      In("ts", Array[Any](whole, subSecond)),
      In("id", Array.empty[Any]),
      In("s", Array[Any]("a", "b'c")),
      Not(In("ts", Array[Any](whole))),
      And(In("ts", Array[Any](subSecond)), IsNotNull("ts")),
      Or(EqualTo("id", 1), IsNull("id"))
    )
    filters.foreach(f => assert(compilePushedFilters(Seq(f)).map(_.sql) === compile(f).toSeq, f))
    // the IN list with a timestamp a DateTime cannot hold, alone and inside AND
    assert(filters.count(f => compilePushedFilters(Seq(f)).isEmpty) === 2)
  }
}
