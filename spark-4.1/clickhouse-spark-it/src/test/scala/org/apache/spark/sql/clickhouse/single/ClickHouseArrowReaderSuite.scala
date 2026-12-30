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

package org.apache.spark.sql.clickhouse.single

import com.clickhouse.spark.base.{ClickHouseCloudMixIn, ClickHouseSingleMixIn}
import com.clickhouse.spark.read.ClickHouseBatchScan
import org.apache.spark.SparkConf
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.types.NullType
import org.apache.spark.sql.util.ArrowUtils
import org.scalatest.tags.Cloud

import java.math.{BigDecimal => JBigDecimal}
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.{Await, Future}
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration._

@Cloud
class ClickHouseCloudArrowReaderSuite extends ClickHouseArrowReaderSuite with ClickHouseCloudMixIn

class ClickHouseSingleArrowReaderSuite extends ClickHouseArrowReaderSuite with ClickHouseSingleMixIn

/**
 * Reads with `spark.clickhouse.read.format=arrow`: the type cases of ClickHouseReaderTestBase, and what only the
 * columnar reader has.
 */
abstract class ClickHouseArrowReaderSuite extends ClickHouseReaderTestBase {

  override protected def sparkConf: SparkConf = super.sparkConf
    .set("spark.clickhouse.read.format", "arrow")

  /** A table of `columns` ordered by `key`, created and dropped as withKVTable does. */
  private def withColumns(tbl: String, columns: String, settings: String = "")(f: (String, String) => Unit): Unit = {
    val db = if (useSuiteLevelDatabase) testDatabaseName else "test_db"
    try {
      if (!useSuiteLevelDatabase) {
        runClickHouseSQL(s"CREATE DATABASE IF NOT EXISTS `$db`")
      }
      runClickHouseSQL(s"CREATE TABLE `$db`.`$tbl` ($columns) ENGINE = MergeTree() ORDER BY key $settings")

      if (isCloud) Thread.sleep(1000)

      f(db, tbl)
    } finally
      if (useSuiteLevelDatabase) {
        dropTableWithRetry(db, tbl)
      } else {
        runClickHouseSQL(s"DROP TABLE IF EXISTS `$db`.`$tbl`")
        runClickHouseSQL(s"DROP DATABASE IF EXISTS `$db`")
      }
  }

  private def batchScan(df: DataFrame): BatchScanExec =
    df.queryExecution.sparkPlan.collectFirst { case scan: BatchScanExec => scan }
      .getOrElse(fail(s"no ClickHouse scan in ${df.queryExecution.sparkPlan}"))

  /** Checks `query` with the column vectors read by generated code and by the interpreted row iterator. */
  private def checkRead(query: String, expected: Seq[Row]): Unit =
    Seq("true", "false").foreach { wholeStage =>
      withSQLConf("spark.sql.codegen.wholeStage" -> wholeStage) {
        val df = spark.sql(query)
        assert(batchScan(df).supportsColumnar, s"not a columnar scan: ${df.queryExecution.sparkPlan}")
        checkAnswer(df, expected)
      }
    }

  private def decimal(text: String): JBigDecimal = new JBigDecimal(text)

  test("arrow converts in ClickHouse only what Arrow cannot carry") {
    withColumns(
      "arrow_select",
      "key Int32, u8 UInt8, s String, e Enum8('a' = 1, 'b' = 2), dt DateTime, wide Int128, " +
        "arr Array(UInt16), arr_e Array(Enum8('a' = 1, 'b' = 2)), m Map(String, UUID), " +
        "t Tuple(n UInt32, e Enum8('a' = 1, 'b' = 2)), j JSON"
    ) { (db, tbl) =>
      val query = scanQuery(spark.sql(s"SELECT * FROM $db.$tbl"))
      assert(
        query.startsWith(
          "SELECT `key`, `u8`, toString(`s`), toString(`e`), `dt`, toDecimal128(`wide`, 0), " +
            "`arr`, arrayMap(__spark_x0 -> toString(__spark_x0), `arr_e`), " +
            "mapApply((__spark_k0, __spark_v0) -> (toString(__spark_k0), toString(__spark_v0)), `m`), " +
            "tuple(tupleElement(`t`, 1), toString(tupleElement(`t`, 2))), toJSONString(`j`) " +
            s"FROM `$db`.`$tbl`"
        ),
        query
      )
    }
  }

  // ClickHouse's old analyzer mixes up a lambda parameter and a column of the same name
  test("array elements are not mixed up with a column that only the filter reads") {
    withColumns("arrow_filter_names", "key Int32, x0 Int32, x0_text String ALIAS toString(x0), tags Array(String)") {
      (db, tbl) =>
        runClickHouseSQL(s"INSERT INTO `$db`.`$tbl` (key, x0, tags) VALUES (1, 5, ['a', 'b'])")
        withSQLConf("spark.clickhouse.read.settings" -> "allow_experimental_analyzer=0") {
          checkRead(s"SELECT tags FROM $db.$tbl WHERE x0_text = '5'", Seq(Row(Seq("a", "b"))))
        }
    }
  }

  test("integers at their bounds") {
    withColumns(
      "arrow_integers",
      "key Int32, i8 Int8, i16 Int16, i32 Int32, i64 Int64, u8 UInt8, u16 UInt16, u32 UInt32, u64 UInt64, " +
        "i128 Int128, u128 UInt128, i256 Int256, u256 UInt256, nu8 Nullable(UInt8), nu64 Nullable(UInt64), " +
        "ni128 Nullable(Int128)"
    ) { (db, tbl) =>
      val digits38 = "9" * 38
      runClickHouseSQL(
        s"""INSERT INTO `$db`.`$tbl` VALUES
           |(1, -128, -32768, -2147483648, -9223372036854775808, 0, 0, 0, 0, '-$digits38', 0, '-$digits38', 0, 0, 0, 0),
           |(2, 127, 32767, 2147483647, 9223372036854775807, 255, 65535, 4294967295, 18446744073709551615,
           |  '$digits38', '$digits38', '$digits38', '$digits38', 255, 18446744073709551615, '-$digits38'),
           |(3, 0, 0, 0, 0, 128, 32768, 2147483648, 9223372036854775808, 0, 0, 0, 0, NULL, NULL, NULL)
           |""".stripMargin
      )
      checkRead(
        s"SELECT * FROM $db.$tbl ORDER BY key",
        Seq(
          Row(
            1,
            -128.toByte,
            -32768.toShort,
            -2147483648,
            Long.MinValue,
            0.toShort,
            0,
            0L,
            decimal("0"),
            decimal(s"-$digits38"),
            decimal("0"),
            decimal(s"-$digits38"),
            decimal("0"),
            0.toShort,
            decimal("0"),
            decimal("0")
          ),
          Row(
            2,
            127.toByte,
            32767.toShort,
            2147483647,
            Long.MaxValue,
            255.toShort,
            65535,
            4294967295L,
            decimal("18446744073709551615"),
            decimal(digits38),
            decimal(digits38),
            decimal(digits38),
            decimal(digits38),
            255.toShort,
            decimal("18446744073709551615"),
            decimal(s"-$digits38")
          ),
          Row(
            3,
            0.toByte,
            0.toShort,
            0,
            0L,
            128.toShort,
            32768,
            2147483648L,
            decimal("9223372036854775808"),
            decimal("0"),
            decimal("0"),
            decimal("0"),
            decimal("0"),
            null,
            null,
            null
          )
        )
      )
    }
  }

  test("an integer of more than 38 digits fails the read") {
    withKVTable("test_db", "arrow_wide_overflow", valueColDef = "UInt128") { (db, tbl) =>
      runClickHouseSQL(s"INSERT INTO `$db`.`$tbl` VALUES (1, '340282366920938463463374607431768211455')")
      val e = intercept[Exception](spark.sql(s"SELECT value FROM $db.$tbl").collect())
      assert(e.getMessage.contains("DECIMAL_OVERFLOW"), e.getMessage)
    }
  }

  test("dates and timestamps at their bounds and in every unit") {
    withColumns(
      "arrow_times",
      "key Int32, d Date, d32 Date32, dt DateTime, dt_tokyo DateTime('Asia/Tokyo'), dt0 DateTime64(0), " +
        "dt3 DateTime64(3), dt6 DateTime64(6), dt9 DateTime64(9), dt3_ny DateTime64(3, 'America/New_York'), " +
        "nd Nullable(Date), ndt Nullable(DateTime), ndt3 Nullable(DateTime64(3))"
    ) { (db, tbl) =>
      runClickHouseSQL(
        s"""INSERT INTO `$db`.`$tbl` VALUES
           |(1, '1970-01-01', '1900-01-01', '1970-01-01 00:00:00', '1970-01-01 09:00:00', '1900-01-01 00:00:00',
           |  '1900-01-01 00:00:00.001', '1900-01-01 00:00:00.000001', '1900-01-01 00:00:00.000000999',
           |  '1969-12-31 19:00:00.000', '1970-01-01', '1970-01-01 00:00:00', '1969-12-31 23:59:59.999'),
           |(2, '2149-06-06', '2299-12-31', '2106-02-07 06:28:15', '2024-03-15 10:20:30', '2299-12-31 23:59:59',
           |  '2299-12-31 23:59:59.999', '2299-12-31 23:59:59.999999', '2262-04-11 23:47:16.854775807',
           |  '2024-03-15 10:20:30.123', NULL, NULL, NULL)
           |""".stripMargin
      )
      checkRead(
        s"SELECT * FROM $db.$tbl ORDER BY key",
        Seq(
          Row(
            1,
            date("1970-01-01"),
            date("1900-01-01"),
            timestamp("1970-01-01T00:00:00Z"),
            timestamp("1970-01-01T00:00:00Z"),
            timestamp("1900-01-01T00:00:00Z"),
            timestamp("1900-01-01T00:00:00.001Z"),
            timestamp("1900-01-01T00:00:00.000001Z"),
            // nanoseconds are cut, as by the other formats
            timestamp("1900-01-01T00:00:00Z"),
            timestamp("1970-01-01T00:00:00Z"),
            date("1970-01-01"),
            timestamp("1970-01-01T00:00:00Z"),
            timestamp("1969-12-31T23:59:59.999Z")
          ),
          Row(
            2,
            date("2149-06-06"),
            date("2299-12-31"),
            timestamp("2106-02-07T06:28:15Z"),
            timestamp("2024-03-15T01:20:30Z"),
            timestamp("2299-12-31T23:59:59Z"),
            timestamp("2299-12-31T23:59:59.999Z"),
            timestamp("2299-12-31T23:59:59.999999Z"),
            timestamp("2262-04-11T23:47:16.854775Z"),
            timestamp("2024-03-15T14:20:30.123Z"),
            null,
            null,
            null
          )
        )
      )
    }
  }

  test("decimals and floats") {
    withColumns(
      "arrow_decimals",
      "key Int32, d9 Decimal(9, 2), d18 Decimal(18, 4), d38 Decimal(38, 10), d38_0 Decimal(38, 0), " +
        "nd18 Nullable(Decimal(18, 4)), f32 Float32, f64 Float64, nf64 Nullable(Float64)"
    ) { (db, tbl) =>
      runClickHouseSQL(
        s"""INSERT INTO `$db`.`$tbl` VALUES
           |(1, '-9999999.99', '-99999999999999.9999', '-9999999999999999999999999999.9999999999',
           |  '-${"9" * 38}', '0.0001', -1.5, -2.5, nan),
           |(2, '9999999.99', '99999999999999.9999', '9999999999999999999999999999.9999999999',
           |  '${"9" * 38}', NULL, inf, -inf, NULL)
           |""".stripMargin
      )
      checkRead(
        s"SELECT * FROM $db.$tbl ORDER BY key",
        Seq(
          Row(
            1,
            decimal("-9999999.99"),
            decimal("-99999999999999.9999"),
            decimal("-9999999999999999999999999999.9999999999"),
            decimal("-" + "9" * 38),
            decimal("0.0001"),
            -1.5f,
            -2.5d,
            Double.NaN
          ),
          Row(
            2,
            decimal("9999999.99"),
            decimal("99999999999999.9999"),
            decimal("9999999999999999999999999999.9999999999"),
            decimal("9" * 38),
            null,
            Float.PositiveInfinity,
            Double.NegativeInfinity,
            null
          )
        )
      )
    }
  }

  test("values ClickHouse sends as text") {
    withColumns(
      "arrow_text",
      "key Int32, s String, ns Nullable(String), lc LowCardinality(String), lcn LowCardinality(Nullable(String)), " +
        "e8 Enum8('a' = 1, 'b' = -2), e16 Enum16('x' = 1000, 'y' = -1000), ne Nullable(Enum8('a' = 1)), " +
        "uuid UUID, nuuid Nullable(UUID), ip4 IPv4, ip6 IPv6, nip4 Nullable(IPv4), " +
        "fs FixedString(4), nfs Nullable(FixedString(4)), b Bool, nb Nullable(Bool)"
    ) { (db, tbl) =>
      runClickHouseSQL(
        s"""INSERT INTO `$db`.`$tbl` VALUES
           |(1, 'héllo, 世界', 'x', 'lc', 'lcn', 'b', 'y', 'a', '61f0c404-5cb3-11e7-907b-a6006ad3dba0',
           |  '00000000-0000-0000-0000-000000000000', '192.168.1.1', '2001:db8::1', '255.255.255.255', 'abcd', 'ab',
           |  true, false),
           |(2, '', NULL, '', NULL, 'a', 'x', NULL, 'ffffffff-ffff-ffff-ffff-ffffffffffff', NULL, '0.0.0.0',
           |  '::ffff:192.168.1.1', NULL, 'ab', NULL, false, NULL)
           |""".stripMargin
      )
      checkRead(
        s"SELECT * FROM $db.$tbl ORDER BY key",
        Seq(
          Row(
            1,
            "héllo, 世界",
            "x",
            "lc",
            "lcn",
            "b",
            "y",
            "a",
            "61f0c404-5cb3-11e7-907b-a6006ad3dba0",
            "00000000-0000-0000-0000-000000000000",
            "192.168.1.1",
            "2001:db8::1",
            "255.255.255.255",
            "abcd".getBytes,
            Array[Byte]('a', 'b', 0, 0),
            true,
            false
          ),
          Row(
            2,
            "",
            null,
            "",
            null,
            "a",
            "x",
            null,
            "ffffffff-ffff-ffff-ffff-ffffffffffff",
            null,
            "0.0.0.0",
            "::ffff:192.168.1.1",
            null,
            Array[Byte]('a', 'b', 0, 0),
            null,
            false,
            null
          )
        )
      )
    }
  }

  test("a FixedString read as string loses its zero padding") {
    withSQLConf("spark.clickhouse.read.fixedStringAs" -> "string") {
      withKVTable("test_db", "arrow_fixed_as_string", valueColDef = "FixedString(4)") { (db, tbl) =>
        runClickHouseSQL(s"INSERT INTO `$db`.`$tbl` VALUES (1, 'abcd'), (2, 'ab')")
        checkRead(s"SELECT key, value FROM $db.$tbl ORDER BY key", Seq(Row(1, "abcd"), Row(2, "ab")))
      }
    }
  }

  test("JSON read as string keeps its slashes") {
    withSQLConf("spark.clickhouse.read.jsonAs" -> "string") {
      withKVTable("test_db", "arrow_json_slashes", valueColDef = "JSON") { (db, tbl) =>
        runClickHouseSQL(s"""INSERT INTO `$db`.`$tbl` VALUES (1, '{"url": "http://a/b"}')""")
        checkRead(s"SELECT value FROM $db.$tbl", Seq(Row("""{"url":"http://a/b"}""")))
        checkRead(s"SELECT key FROM $db.$tbl WHERE instr(value, 'http://a/b') > 0", Seq(Row(1)))
      }
    }
  }

  test("nested values") {
    withColumns(
      "arrow_nested",
      "key Int32, arr Array(Int32), arr_n Array(Nullable(String)), arr_u Array(UInt64), " +
        "arr_e Array(Enum8('a' = 1, 'b' = 2)), arr_fs Array(FixedString(2)), arr_w Array(Nullable(Int128)), " +
        "arr_arr Array(Array(UUID)), arr_dt Array(DateTime), " +
        "m Map(String, UInt32), m_e Map(LowCardinality(String), Nullable(Enum8('a' = 1))), " +
        "m_arr Map(String, Array(IPv4)), m_k Map(UInt16, Date), " +
        "t Tuple(n UInt8, e Enum8('a' = 1, 'b' = 2), s String), t_u Tuple(UInt16, Array(Nullable(UUID))), " +
        "arr_t Array(Tuple(e Enum16('x' = 1000), n UInt32))"
    ) { (db, tbl) =>
      val uuid = "61f0c404-5cb3-11e7-907b-a6006ad3dba0"
      runClickHouseSQL(
        s"""INSERT INTO `$db`.`$tbl` VALUES
           |(1, [1, -2], ['a', NULL, ''], [0, 18446744073709551615], ['b', 'a'], ['ab', 'c'], [NULL, -5],
           |  [['$uuid'], []], ['2024-03-15 10:20:30'],
           |  {'a': 4294967295}, {'k': 'a', 'n': NULL}, {'ips': ['10.0.0.1', '10.0.0.2']}, {65535: '2149-06-06'},
           |  (255, 'b', 's'), (65535, ['$uuid', NULL]), [('x', 7), ('x', 4294967295)]),
           |(2, [], [], [], [], [], [], [], [], {}, {}, {}, {}, (0, 'a', ''), (0, []), [])
           |""".stripMargin
      )
      checkRead(
        s"SELECT * FROM $db.$tbl ORDER BY key",
        Seq(
          Row(
            1,
            Seq(1, -2),
            Seq("a", null, ""),
            Seq(decimal("0"), decimal("18446744073709551615")),
            Seq("b", "a"),
            Seq("ab".getBytes, Array[Byte]('c', 0)),
            Seq(null, decimal("-5")),
            Seq(Seq(uuid), Seq()),
            Seq(timestamp("2024-03-15T10:20:30Z")),
            Map("a" -> 4294967295L),
            Map("k" -> "a", "n" -> null),
            Map("ips" -> Seq("10.0.0.1", "10.0.0.2")),
            Map(65535 -> date("2149-06-06")),
            Row(255.toShort, "b", "s"),
            Row(65535, Seq(uuid, null)),
            Seq(Row("x", 7L), Row("x", 4294967295L))
          ),
          Row(
            2,
            Seq(),
            Seq(),
            Seq(),
            Seq(),
            Seq(),
            Seq(),
            Seq(),
            Seq(),
            Map(),
            Map(),
            Map(),
            Map(),
            Row(0.toShort, "a", ""),
            Row(0, Seq()),
            Seq()
          )
        )
      )
    }
  }

  test("JSON and Variant values nested in arrays") {
    withColumns(
      "arrow_nested_variant",
      "key Int32, arr_j Array(JSON), arr_v Array(Variant(String, Bool))"
    ) { (db, tbl) =>
      runClickHouseSQL(
        s"""INSERT INTO `$db`.`$tbl` SELECT
           |  1,
           |  ['{"a": "x"}', '{"b": [true]}'],
           |  ['text'::Variant(String, Bool), true::Variant(String, Bool)]
           |""".stripMargin
      )
      checkRead(
        s"SELECT transform(arr_j, j -> to_json(j)), transform(arr_v, v -> to_json(v)) FROM $db.$tbl",
        Seq(Row(Seq("""{"a":"x"}""", """{"b":[true]}"""), Seq("\"text\"", "true")))
      )
    }
  }

  test("a NULL in an array or map that Spark copies") {
    withColumns(
      "arrow_copied_nulls",
      "key Int32, k Array(Int32), v Array(Nullable(Int32)), s Array(Nullable(String))"
    ) { (db, tbl) =>
      runClickHouseSQL(s"INSERT INTO `$db`.`$tbl` VALUES (1, [1, 2], [7, NULL], ['x', NULL]), (2, [3], [8], ['y'])")
      checkRead(
        s"SELECT map_from_arrays(k, s) FROM $db.$tbl ORDER BY key",
        Seq(Row(Map(1 -> "x", 2 -> null)), Row(Map(3 -> "y")))
      )
      checkRead(
        s"SELECT map_from_arrays(k, v) FROM $db.$tbl ORDER BY key",
        Seq(Row(Map(1 -> 7, 2 -> null)), Row(Map(3 -> 8)))
      )
    }
  }

  test("nullable tuples keep their NULLs") {
    assume(serverVersion.isNewerOrEqualTo("26.1"), "ClickHouse has no Nullable(Tuple(...))")
    val tuples = Seq(
      "numbers" -> "Nullable(Tuple(a Int32, b Nullable(Int32)))",
      "stored" -> "Nullable(Tuple(b Bool, dec Decimal(9, 2), d Date, arr Array(UInt16), m Map(Int32, Int64)))",
      "text" -> "Nullable(Tuple(s String, n Int32))",
      "mixed" -> "Nullable(Tuple(arr Array(UUID), m Map(String, UInt8), w Int256, t Tuple(e Enum8('x' = 1), n Int32)))",
      "nested" -> "Nullable(Tuple(n Int32, t Nullable(Tuple(s String, n Int32))))",
      "arr_numbers" -> "Array(Nullable(Tuple(a Int32, b Int32)))",
      "arr_text" -> "Array(Nullable(Tuple(s String, n Int32)))",
      "m_text" -> "Map(String, Nullable(Tuple(s String, n Int32)))"
    )
    withColumns(
      "arrow_nullable_tuples",
      (("key" -> "Int32") +: tuples).map { case (name, chType) => s"$name $chType" }.mkString(", "),
      "SETTINGS allow_experimental_nullable_tuple_type = 1"
    ) { (db, tbl) =>
      val uuid = "61f0c404-5cb3-11e7-907b-a6006ad3dba0"
      // the last row has a tuple of NULLs and zeros where the row before it has NULL
      runClickHouseSQL(
        s"""INSERT INTO `$db`.`$tbl` VALUES
           |(1, (1, 2), (true, 1.25, '2026-01-02', [65535], {1: 2}), ('a', 1),
           |  (['$uuid'], {'k': 255}, -5, ('x', 3)), (1, ('b', 2)),
           |  [(4, 5), NULL], [('c', 3), NULL], {'k': ('d', 6), 'n': NULL}),
           |(2, NULL, NULL, NULL, NULL, NULL, [NULL], [], {}),
           |(3, (0, NULL), (false, 0, '1970-01-01', [], {}), ('', 0),
           |  ([], {}, 0, ('x', 0)), (0, NULL), [(0, 0)], [('', 0)], {'': ('', 0)})
           |""".stripMargin
      )
      checkRead(
        s"SELECT * FROM $db.$tbl ORDER BY key",
        Seq(
          Row(
            1,
            Row(1, 2),
            Row(true, decimal("1.25"), java.sql.Date.valueOf("2026-01-02"), Seq(65535), Map(1 -> 2L)),
            Row("a", 1),
            Row(Seq(uuid), Map("k" -> 255.toShort), decimal("-5"), Row("x", 3)),
            Row(1, Row("b", 2)),
            Seq(Row(4, 5), null),
            Seq(Row("c", 3), null),
            Map("k" -> Row("d", 6), "n" -> null)
          ),
          Row(2, null, null, null, null, null, Seq(null), Seq(), Map()),
          Row(
            3,
            Row(0, null),
            Row(false, decimal("0.00"), java.sql.Date.valueOf("1970-01-01"), Seq(), Map()),
            Row("", 0),
            Row(Seq(), Map(), decimal("0"), Row("x", 0)),
            Row(0, null),
            Seq(Row(0, 0)),
            Seq(Row("", 0)),
            Map("" -> Row("", 0))
          )
        )
      )
    }
  }

  test("LowCardinality is read plain, and fails clearly when sent as a dictionary") {
    withColumns(
      "arrow_low_cardinality",
      "key Int32, lc LowCardinality(String), arr Array(LowCardinality(Nullable(String)))"
    ) { (db, tbl) =>
      runClickHouseSQL(s"INSERT INTO `$db`.`$tbl` VALUES (1, 'a', ['a', NULL]), (2, 'a', [])")
      val query = s"SELECT * FROM $db.$tbl ORDER BY key"
      checkRead(query, Seq(Row(1, "a", Seq("a", null)), Row(2, "a", Seq())))

      withSQLConf(READ_SETTINGS_KEY -> readSettingsWith("output_format_arrow_low_cardinality_as_dictionary=1")) {
        val e = intercept[Exception](spark.sql(query).collect())
        assert(
          e.getMessage.contains("Column `lc` arrived dictionary-encoded") &&
            e.getMessage.contains(s"Remove output_format_arrow_low_cardinality_as_dictionary from $READ_SETTINGS_KEY"),
          e.getMessage
        )
      }
    }
  }

  test("a result of several record batches") {
    withKVTable("test_db", "arrow_batches", valueColDef = "String") { (db, tbl) =>
      val rows = 200000
      runClickHouseSQL(s"INSERT INTO `$db`.`$tbl` SELECT number, toString(number) FROM numbers($rows)")

      val df = spark.sql(s"SELECT key, value FROM $db.$tbl")
      val scan = batchScan(df).scan.asInstanceOf[ClickHouseBatchScan]
      val batchSizes = scan.planInputPartitions.toSeq.flatMap { partition =>
        val reader = scan.createColumnarReader(partition)
        try Iterator.continually(reader).takeWhile(_.next()).map(_.get.numRows).toList
        finally reader.close()
      }
      assert(batchSizes.length > 1 && batchSizes.sum === rows, batchSizes)

      // a reader closed before the end of its stream, as under a LIMIT that is not pushed down
      val reader = scan.createColumnarReader(scan.planInputPartitions.head)
      try assert(reader.next() && reader.get.numRows > 0)
      finally reader.close()

      checkRead(
        s"SELECT COUNT(key), SUM(key), SUM(CAST(value AS BIGINT)) FROM (SELECT key, value FROM $db.$tbl)",
        Seq(Row(rows.toLong, rows.toLong * (rows - 1) / 2, rows.toLong * (rows - 1) / 2))
      )
    }
  }

  // as Spark does when a LIMIT ends a task while a TRANSFORM or, up to Spark 3.5, a Python UDF still reads the scan
  test("a reader closed while another thread is in next() frees its memory") {
    val df = spark.sql("SELECT number FROM clickhouse.system.numbers")
    val scan = batchScan(df).scan.asInstanceOf[ClickHouseBatchScan]
    val allocated = ArrowUtils.rootAllocator.getAllocatedMemory
    (1 to 20).foreach { _ =>
      val reader = scan.createColumnarReader(scan.planInputPartitions.head)
      assert(reader.next())
      val reading = Future(while (reader.next()) {}) // system.numbers has no end, only the close ends this
      Thread.sleep(5)
      reader.close()
      assert(Await.ready(reading, 30.seconds).value.exists(_.isFailure), "a closed reader looked read to its end")
    }
    assert(ArrowUtils.rootAllocator.getAllocatedMemory === allocated)
  }

  // such a close can miss the query, which then goes on sending batches
  test("a reader closed while another thread opens its query stops loading batches") {
    val df = spark.sql("SELECT number FROM clickhouse.system.numbers")
    val scan = batchScan(df).scan.asInstanceOf[ClickHouseBatchScan]
    (1 to 10).foreach { i =>
      val reader = scan.createColumnarReader(scan.planInputPartitions.head)
      val batches = new AtomicInteger
      val reading = Future(while (reader.next()) batches.incrementAndGet())
      Thread.sleep(i % 2)
      val before = batches.get
      reader.close()
      val during = batches.get - before
      assert(Await.ready(reading, 30.seconds).value.exists(_.isFailure), "a closed reader looked read to its end")
      // one, for the next() that close waits for, and room for a slow machine; without the check it can be thousands
      assert(during < 100, "batches loaded while the reader was being closed")
    }
  }

  // Spark feeds the script from a thread of its own, which is still loading a batch when the LIMIT ends the task
  test("a LIMIT ends a query while a script still reads the scan") {
    val db = if (useSuiteLevelDatabase) testDatabaseName else "test_db"
    val view = "arrow_endless_view"
    try {
      if (!useSuiteLevelDatabase) {
        runClickHouseSQL(s"CREATE DATABASE IF NOT EXISTS `$db`")
      }
      runClickHouseSQL(
        s"""CREATE VIEW `$db`.`$view` AS
           |SELECT arrayMap(x -> rand(x), range(1000000)) AS data FROM system.numbers
           |""".stripMargin
      )
      if (isCloud) Thread.sleep(1000)

      // batches of one 4 MB row, and generated code, which does not copy it: most of the time goes into loading
      withSQLConf(
        "spark.sql.codegen.wholeStage" -> "true",
        READ_SETTINGS_KEY -> readSettingsWith("max_block_size=1")
      ) {
        // two lines, as Spark reads one ahead: with only one it would wait for the endless input
        val df = spark.sql(
          s"""SELECT TRANSFORM(size(data)) USING 'sleep 0.2; echo first; echo second; cat > /dev/null' AS (line)
             |FROM $db.$view LIMIT 1
             |""".stripMargin
        )
        (1 to 10).foreach(_ => assert(df.collect() === Array(Row("first"))))
      }
    } finally {
      runClickHouseSQL(s"DROP VIEW IF EXISTS `$db`.`$view`")
      if (!useSuiteLevelDatabase) {
        runClickHouseSQL(s"DROP DATABASE IF EXISTS `$db`")
      }
    }
  }

  test("empty results and pushed-down aggregates") {
    withColumns("arrow_aggregates", "key Int32, name String, amount UInt32, at DateTime") { (db, tbl) =>
      checkRead(s"SELECT * FROM $db.$tbl", Seq())
      checkRead(s"SELECT COUNT(*) FROM $db.$tbl", Seq(Row(0L)))

      runClickHouseSQL(
        s"""INSERT INTO `$db`.`$tbl` VALUES
           |(1, 'a', 10, '2024-03-15 10:20:30'), (2, 'a', 4294967295, '2024-03-16 10:20:30'),
           |(3, 'b', 1, '2024-03-17 10:20:30')
           |""".stripMargin
      )
      checkRead(s"SELECT * FROM $db.$tbl WHERE key > 999", Seq())
      checkRead(s"SELECT COUNT(*) FROM $db.$tbl", Seq(Row(3L)))
      // no column is read, only the number of rows
      val noColumn = s"SELECT 1 FROM $db.$tbl"
      assert(scanQuery(spark.sql(noColumn)).startsWith("SELECT 1 FROM"))
      checkRead(noColumn, Seq(Row(1), Row(1), Row(1)))
      checkRead(
        s"SELECT MIN(name), MAX(amount), SUM(amount), MAX(at), COUNT(name) FROM $db.$tbl",
        Seq(Row("a", 4294967295L, decimal("4294967306"), timestamp("2024-03-17T10:20:30Z"), 3L))
      )

      val grouped = s"SELECT name, SUM(amount), MIN(at) FROM $db.$tbl GROUP BY name ORDER BY name"
      checkRead(
        grouped,
        Seq(
          Row("a", decimal("4294967305"), timestamp("2024-03-15T10:20:30Z")),
          Row("b", decimal("1"), timestamp("2024-03-17T10:20:30Z"))
        )
      )
      val groupedQuery = scanQuery(spark.sql(grouped))
      assert(groupedQuery.startsWith("SELECT toString(name), SUM(`amount`), MIN(`at`) FROM"), groupedQuery)
    }
  }

  test("a query that fails after ClickHouse started sending its result fails the read with the error") {
    val db = if (useSuiteLevelDatabase) testDatabaseName else "test_db"
    val view = "arrow_failing_view"
    try {
      if (!useSuiteLevelDatabase) {
        runClickHouseSQL(s"CREATE DATABASE IF NOT EXISTS `$db`")
      }
      runClickHouseSQL(
        s"""CREATE VIEW `$db`.`$view` AS
           |SELECT number AS key, throwIf(number = 1900000, 'boom') AS failing FROM numbers(2000000)
           |""".stripMargin
      )
      if (isCloud) Thread.sleep(1000)

      // not pushed down, so ClickHouse streams megabytes of keys before the row that fails
      val e = intercept[Exception](spark.sql(s"SELECT SUM(key + failing) FROM $db.$view").collect())
      assert(e.getMessage.contains("boom"), e.getMessage)
      if (!isCloud) {
        assert(e.getMessage.contains("ClickHouse failed while sending its Arrow result"), e.getMessage)
      }
    } finally {
      runClickHouseSQL(s"DROP VIEW IF EXISTS `$db`.`$view`")
      if (!useSuiteLevelDatabase) {
        runClickHouseSQL(s"DROP DATABASE IF EXISTS `$db`")
      }
    }
  }

  // the default before 26.2, where the type cases read it
  test("a Date that ClickHouse sends as UInt16") {
    assume(serverVersion.isNewerOrEqualTo("26.2"), "ClickHouse before 26.2 has no setting for it")
    withColumns("arrow_date_as_uint16", "key Int32, d Date, nd Nullable(Date), arr Array(Date)") { (db, tbl) =>
      runClickHouseSQL(
        s"""INSERT INTO `$db`.`$tbl` VALUES
           |(1, '1970-01-01', NULL, ['2024-03-15']), (2, '2149-06-06', '2149-06-06', [])
           |""".stripMargin
      )
      withSQLConf(READ_SETTINGS_KEY -> readSettingsWith("output_format_arrow_date_as_uint16=1")) {
        checkRead(
          s"SELECT * FROM $db.$tbl ORDER BY key",
          Seq(
            Row(1, date("1970-01-01"), null, Seq(date("2024-03-15"))),
            Row(2, date("2149-06-06"), date("2149-06-06"), Seq())
          )
        )
      }
    }
  }

  // only a query has a column of this type, a table cannot
  test("a Nothing column is NULL, and a map of Nothing is empty") {
    val db = if (useSuiteLevelDatabase) testDatabaseName else "test_db"
    val view = "arrow_nothing_view"
    try {
      if (!useSuiteLevelDatabase) {
        runClickHouseSQL(s"CREATE DATABASE IF NOT EXISTS `$db`")
      }
      runClickHouseSQL(
        s"CREATE VIEW `$db`.`$view` AS SELECT toInt32(number) AS key, NULL AS n, map() AS m FROM numbers(2)"
      )
      if (isCloud) Thread.sleep(1000)

      assert(spark.table(s"$db.$view").schema("n").dataType === NullType)
      checkRead(s"SELECT key, n FROM $db.$view ORDER BY key", Seq(Row(0, null), Row(1, null)))
      checkRead(s"SELECT key, m FROM $db.$view ORDER BY key", Seq(Row(0, Map()), Row(1, Map())))
    } finally {
      runClickHouseSQL(s"DROP VIEW IF EXISTS `$db`.`$view`")
      if (!useSuiteLevelDatabase) {
        runClickHouseSQL(s"DROP DATABASE IF EXISTS `$db`")
      }
    }
  }

  test("_part_index of a table with several parts") {
    // never merged, so each insert stays a part
    val settings = "SETTINGS max_bytes_to_merge_at_max_space_in_pool = 1"
    withColumns("arrow_part_index", "key Int32", settings) { (db, tbl) =>
      (1 to 3).foreach(key => runClickHouseSQL(s"INSERT INTO `$db`.`$tbl` VALUES ($key)"))
      checkRead(s"SELECT _part_index FROM $db.$tbl", Seq(Row(0L), Row(1L), Row(2L)))
    }
  }

  test("metadata columns") {
    withKVTable("test_db", "arrow_metadata", valueColDef = "String") { (db, tbl) =>
      runClickHouseSQL(s"INSERT INTO `$db`.`$tbl` VALUES (1, 'a')")
      val rows = spark.sql(s"SELECT key, _part, _partition_id, _part_index, _sample_factor FROM $db.$tbl").collect()
      assert(rows.length === 1)
      assert(rows.head.getInt(0) === 1)
      assert(rows.head.getString(1).nonEmpty)
      assert(rows.head.getString(2) === "all")
      assert(rows.head.getLong(3) === 0L)
      assert(rows.head.getDouble(4) === 1.0d)
    }
  }
}
