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

import com.fasterxml.jackson.databind.{DeserializationFeature, JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.TextNode

import java.math.{BigDecimal => JBigDecimal}
import java.nio.charset.StandardCharsets.{ISO_8859_1, UTF_8}
import java.time.temporal.ChronoUnit.MICROS
import java.time.{Duration, LocalDate, LocalDateTime, Period, ZoneId}
import scala.collection.JavaConverters._

/**
 * The tables ClickHouseReaderTestBase reads in every format, and the values it expects.
 *
 * To add a type, add its line to [[scalars]]: its Nullable, nested, typed JSON path and Variant columns are derived.
 */
object TypeTables {

  /**
   * `settings` are the ClickHouse settings that creating the table needs, `since` the first ClickHouse version that has
   * its types, and `spark` the start of the Spark versions it is for.
   */
  case class TypeTable(
    name: String,
    columns: Seq[TypeColumn],
    settings: Map[String, String] = Map.empty,
    since: Option[String] = None,
    spark: String = ""
  ) {
    def createSql(database: String): String = {
      val definitions = columns.map(c => s"`${c.name}` ${c.clickhouseType}")
      s"CREATE TABLE `$database`.`$name` (id Int32, ${definitions.mkString(", ")}) ENGINE = MergeTree ORDER BY id"
    }

    def insertSql(database: String): String = {
      val rows = (0 to 2).map(id => s"($id, ${columns.map(c => toSql(c.rows(id))).mkString(", ")})")
      s"INSERT INTO `$database`.`$name` VALUES ${rows.mkString(", ")}"
    }
  }

  /** `rows` are the values for id 0, 1 and 2, each null or a Scalar, Seq, Map, Tuple, Json or Unreadable. */
  case class TypeColumn(name: String, clickhouseType: String, sparkType: String, rows: Seq[Any])

  /** `text` is the value as ClickHouse prints it, `spark` as Spark holds it. */
  case class Scalar(text: String, spark: Any)
  case class Tuple(fields: Any*)

  /** A value Spark reads as JSON: its SQL literal, and the document ClickHouse prints for it. */
  case class Json(sql: String, document: String)

  /** A value Spark has no type for: its SQL literal. */
  case class Unreadable(sql: String)

  /** A Spark type, and its value for a text ClickHouse prints. */
  private case class SparkType(name: String)(val parse: String => Any)

  private val boolean = SparkType("boolean")(_.toBoolean)
  private val tinyint = SparkType("tinyint")(_.toByte)
  private val smallint = SparkType("smallint")(_.toShort)
  private val int = SparkType("int")(_.toInt)
  private val bigint = SparkType("bigint")(_.toLong)
  private val float = SparkType("float")(_.toFloat)
  private val double = SparkType("double")(_.toDouble)
  private def decimal(precision: Int, scale: Int) = SparkType(s"decimal($precision,$scale)")(new JBigDecimal(_))
  private val string = SparkType("string")(identity)
  private val binary = SparkType("binary")(_.getBytes(UTF_8))
  private val bytes = SparkType("binary")(_.getBytes(ISO_8859_1)) // one character is one byte
  private val date = SparkType("date")(LocalDate.parse(_))
  private def timestamp(zone: String = "UTC") = SparkType("timestamp") { text =>
    LocalDateTime.parse(text.replace(' ', 'T')).atZone(ZoneId.of(zone)).toInstant.truncatedTo(MICROS)
  }

  private val digits38 = "9" * 38 // the most Spark can hold
  private val decimal128Max = s"${"9" * 18}.${"9" * 20}"
  // in digits, as ClickHouse before 26.7 stores 3.4028235e38 one bit off
  private val float32Max = new JBigDecimal(Float.MaxValue.toDouble).toPlainString

  // format: off
  /** Column name, ClickHouse type, Spark type, and the lowest, an ordinary and the highest value. */
  private val scalars = Seq(
    scalar("bool", "Bool", boolean, "false", "true", "true"),
    scalar("int8", "Int8", tinyint, "-128", "42", "127"),
    scalar("int16", "Int16", smallint, "-32768", "42", "32767"),
    scalar("int32", "Int32", int, "-2147483648", "42", "2147483647"),
    scalar("int64", "Int64", bigint, "-9223372036854775808", "42", "9223372036854775807"),
    scalar("int128", "Int128", decimal(38, 0), s"-$digits38", "42", digits38),
    scalar("int256", "Int256", decimal(38, 0), s"-$digits38", "42", digits38),
    scalar("uint8", "UInt8", smallint, "0", "128", "255"),
    scalar("uint16", "UInt16", int, "0", "32768", "65535"),
    scalar("uint32", "UInt32", bigint, "0", "2147483648", "4294967295"),
    scalar("uint64", "UInt64", decimal(20, 0), "0", "9223372036854775808", "18446744073709551615"),
    scalar("uint128", "UInt128", decimal(38, 0), "0", "42", digits38),
    scalar("uint256", "UInt256", decimal(38, 0), "0", "42", digits38),
    scalar("float32", "Float32", float, s"-$float32Max", "0", float32Max),
    scalar("float64", "Float64", double, "-1.7976931348623157E308", "2.718281828459045", "1.7976931348623157E308"),
    scalar("decimal32", "Decimal32(4)", decimal(9, 4), "-99999.9999", "1.5", "99999.9999"),
    scalar("decimal64", "Decimal64(10)", decimal(18, 10), "-99999999.9999999999", "1.5", "99999999.9999999999"),
    scalar("decimal128", "Decimal128(20)", decimal(38, 20), s"-$decimal128Max", "1.5", decimal128Max),
    scalar("decimal64_15_digits", "Decimal64(10)", decimal(18, 10), "-99999.9999999999", "1.5", "99999.9999999999"),
    scalar("decimal128_15_digits", "Decimal128(20)", decimal(38, 20), "-99999.9999999999", "1.5", "99999.9999999999"),
    scalar("decimal_9_2", "Decimal(9, 2)", decimal(9, 2), "-9999999.99", "42", "9999999.99"),
    scalar("date", "Date", date, "1970-01-01", "2024-03-15", "2149-06-06"),
    scalar("date32", "Date32", date, "1900-01-01", "2024-03-15", "2299-12-31"),
    scalar("datetime", "DateTime", timestamp(), "1970-01-01 00:00:00", "2024-03-15 10:20:30", "2106-02-07 06:28:15"),
    scalar("datetime32", "DateTime32", timestamp(), "1970-01-01 00:00:00", "2024-03-15 10:20:30", "2106-02-07 06:28:15"),
    scalar("datetime_tokyo", "DateTime('Asia/Tokyo')", timestamp("Asia/Tokyo"), "1970-01-01 09:00:00", "2024-03-15 10:20:30", "2106-02-07 15:28:15"),
    scalar("datetime64_0", "DateTime64(0)", timestamp(), "1900-01-01 00:00:00", "2024-03-15 10:20:30", "2299-12-31 23:59:59"),
    scalar("datetime64_1", "DateTime64(1)", timestamp(), "1900-01-01 00:00:00.1", "2024-03-15 10:20:30.1", "2299-12-31 23:59:59.9"),
    scalar("datetime64_2", "DateTime64(2)", timestamp(), "1900-01-01 00:00:00.01", "2024-03-15 10:20:30.12", "2299-12-31 23:59:59.99"),
    scalar("datetime64_3", "DateTime64(3)", timestamp(), "1900-01-01 00:00:00.001", "2024-03-15 10:20:30.123", "2299-12-31 23:59:59.999"),
    scalar("datetime64_4", "DateTime64(4)", timestamp(), "1900-01-01 00:00:00.0001", "2024-03-15 10:20:30.1234", "2299-12-31 23:59:59.9999"),
    scalar("datetime64_5", "DateTime64(5)", timestamp(), "1900-01-01 00:00:00.00001", "2024-03-15 10:20:30.12345", "2299-12-31 23:59:59.99999"),
    scalar("datetime64_6", "DateTime64(6)", timestamp(), "1900-01-01 00:00:00.000001", "2024-03-15 10:20:30.123456", "2299-12-31 23:59:59.999999"),
    // Arrow holds these three in nanoseconds, which end in 2262
    scalar("datetime64_7", "DateTime64(7)", timestamp(), "1900-01-01 00:00:00.0000001", "2024-03-15 10:20:30.1234567", "2262-04-11 23:47:16.8547758"),
    scalar("datetime64_8", "DateTime64(8)", timestamp(), "1900-01-01 00:00:00.00000001", "2024-03-15 10:20:30.12345678", "2262-04-11 23:47:16.85477580"),
    scalar("datetime64_9", "DateTime64(9)", timestamp(), "1900-01-01 00:00:00.000000001", "2024-03-15 10:20:30.123456789", "2262-04-11 23:47:16.854775807"),
    scalar("datetime64_new_york", "DateTime64(3, 'America/New_York')", timestamp("America/New_York"), "1900-01-01 00:00:00.001", "2024-03-15 10:20:30.123", "2299-12-31 18:59:59.999"),
    scalar("string", "String", string, "", "it's \"quoted\" \\ 世界 🎉\n", "z" * 10000),
    scalar("low_cardinality", "LowCardinality(String)", string, "", "héllo", "zz"),
    scalar("fixed_string", "FixedString(4)", binary, "\u0000\u0000\u0000\u0000", "ab\u0000\u0000", "zzzz"),
    scalar("fixed_string_multi_byte", "FixedString(8)", binary, "éééé", "日本ab", "🎉🎉"),
    scalar("uuid", "UUID", string, "00000000-0000-0000-0000-000000000000", "61f0c404-5cb3-11e7-907b-a6006ad3dba0", "ffffffff-ffff-ffff-ffff-ffffffffffff"),
    scalar("ipv4", "IPv4", string, "0.0.0.0", "192.168.1.1", "255.255.255.255"),
    scalar("ipv6", "IPv6", string, "::", "2001:db8::1", "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff"),
    scalar("ipv6_from_ipv4", "IPv6", string, "::10.0.0.1", "::ffff:10.0.0.1", "::ffff:255.255.255.255"),
    scalar("enum8", "Enum8('low' = -128, 'mid' = 0, 'high' = 127)", string, "low", "mid", "high"),
    scalar("enum16", "Enum16('low' = -32768, 'mid' = 0, 'high' = 32767)", string, "low", "mid", "high")
  )

  /** The same for NaN and infinity, which JSON has no number for: Spark prints them as text. */
  private val nanAndInfinity = Seq(
    scalar("float32_nan_inf", "Float32", float, "-Infinity", "NaN", "Infinity"),
    scalar("float64_nan_inf", "Float64", double, "-Infinity", "NaN", "Infinity")
  )

  /** The same for values that a JSON document can't hold. */
  private val scalarsNotInJson = Seq(
    scalar("fixed_string_not_utf8", "FixedString(4)", bytes, "\u0080\u0080\u0080\u0080", "a\u00FE\u00C3\u0028", "\u00FF\u00FF\u00FF\u00FF"),
    scalar("interval_year", "IntervalYear", SparkType("interval year")(n => Period.ofYears(n.toInt)), "-1", "0", "1"),
    scalar("interval_month", "IntervalMonth", SparkType("interval month")(n => Period.ofMonths(n.toInt)), "-1", "0", "1"),
    scalar("interval_day", "IntervalDay", SparkType("interval day")(n => Duration.ofDays(n.toLong)), "-1", "0", "1"),
    scalar("interval_hour", "IntervalHour", SparkType("interval hour")(n => Duration.ofHours(n.toLong)), "-1", "0", "1"),
    scalar("interval_minute", "IntervalMinute", SparkType("interval minute")(n => Duration.ofMinutes(n.toLong)), "-1", "0", "1"),
    scalar("interval_second", "IntervalSecond", SparkType("interval second")(n => Duration.ofSeconds(n.toLong)), "-1", "0", "1")
  )

  /** Untyped JSON columns: name and three documents. */
  private val documents = Seq(
    document("flat_objects", """{"name": "Alice", "age": 30}""", """{"name": "Bob", "ok": true}""", "{}"),
    document("nested_objects", """{"a": {"b": {"c": {"d": 1}}}}""", """{"person": {"name": "Alice"}, "city": "NYC"}""", "{}"),
    document("arrays", """{"tags": ["a", "b"], "nums": [1, null]}""", """{"empty": []}""", """{"nested": [[1, 2], [3]]}"""),
    document("arrays_of_objects", """{"x": [{"y": [{"z": "deep"}]}]}""", """{"x": [{"y": 1}, {"y": 2}]}""", """{"x": [{}]}"""),
    document("nulls", """{"a": null, "b": 1}""", """{"a": 1, "b": null}""", """{"a": null}"""),
    document("mixed_scalars", """{"v": "text", "w": true}""", """{"v": 42, "w": "text"}""", """{"v": false, "w": 1.5}"""),
    document("mixed_types", """{"v": "text", "w": true}""", """{"v": 42, "w": [1]}""", """{"v": [{"x": 1}, {"x": "a"}], "w": {"y": 1.5}}"""),
    document("numbers", """{"v": -9223372036854775808}""", """{"v": 0.123456789, "w": 1e100}""", """{"v": 9223372036854775807}"""),
    document("strings", """{"v": ""}""", """{"v": "café 🎉 @#$%", "w": "say \"hi\""}""", """{"v": "2024-03-15 10:20:30"}"""),
    // ClickHouse stores text that looks like a date as a Date or DateTime, unless its path already holds text
    document("dates", """{"date": "2024-03-15"}""", """{"datetime": "2024-03-15 10:20:30"}""", """{"datetime64": "2024-03-15 10:20:30.123456789"}"""),
    // ClickHouse prints "a" twice, as {"a": 1, "a": {"b": 2}}, so this expects the document as inserted
    document("dotted_keys", """{"service": "x", "service.name": "y"}""", """{"a": 1, "a.b": 2, "a.b.c": 3}""", "{}")
  )

  /** Variant columns: name, ClickHouse type, and three values as SQL literal -> the JSON ClickHouse prints. */
  private val mixedVariants = Seq(
    variant("scalars", "Variant(String, Int64, Float64, Bool)", "'text'" -> "\"text\"", "42" -> "42", "true" -> "true"),
    variant("numbers", "Variant(String, Int64, Float64)", "'127'" -> "\"127\"", "9223372036854775807" -> "9223372036854775807", "2.718281828" -> "2.718281828"),
    variant("arrays", "Variant(String, Array(String), Array(Int64))", "[]" -> "[]", "'text'" -> "\"text\"", "['a', 'b']" -> """["a", "b"]"""),
    variant("nested_arrays", "Variant(String, Array(Array(String)))", "[]" -> "[]", "'text'" -> "\"text\"", "[['a', 'b'], ['c']]" -> """[["a", "b"], ["c"]]"""),
    variant("maps", "Variant(Int64, Map(String, Int64))", "map()" -> "{}", "42" -> "42", "{'a': 1}" -> """{"a": 1}"""),
    variant("tuples", "Variant(Int64, Tuple(a Int64, b String))", "(1, 'x')" -> """{"a": 1, "b": "x"}""", "42" -> "42", "(2, '')" -> """{"a": 2, "b": ""}"""),
    variant("json", "Variant(Int64, JSON)", "CAST('{}' AS JSON)" -> "{}", "42" -> "42", """CAST('{"a": 1}' AS JSON)""" -> """{"a": 1}""")
  )

  /** Types without a Spark type: name, ClickHouse type and an SQL literal. One can make its whole table unreadable. */
  private val unsupportedTables = Seq(
    unsupportedType("time", "Time", "'10:20:30'", since = Some("25.12")),
    unsupportedType("time64", "Time64(3)", "'10:20:30.123'", since = Some("25.12")),
    unsupportedType("bfloat16", "BFloat16", "1.5"),
    unsupportedType("dynamic", "Dynamic", "42"),
    unsupportedType("point", "Point", "(1, 2)"),
    unsupportedType("polygon", "Polygon", "[[(0, 0), (1, 0), (1, 1)]]"),
    unsupportedType("aggregate_function", "AggregateFunction(sum, Int32)", "arrayReduce('sumState', [toInt32(1)])"),
    unsupportedType("nested", "Nested(a Int32, b String)", "[(1, 'x')]", settings = Map("flatten_nested" -> "0")),
    unsupportedType("interval_week", "IntervalWeek", "1"),
    unsupportedType("interval_quarter", "IntervalQuarter", "1"),
    unsupportedType("decimal_76_10", "Decimal(76, 10)", "1.5"),
    unsupportedType("variant", "Variant(Int64, String)", "42", spark = "3.")
  )
  // format: on

  private val everyScalar = scalars ++ nanAndInfinity ++ scalarsNotInJson
  private val flatObjects = documents.head
  private val int32 = scalar("int32", "Int32", int, "1", "2", "3")
  private val namedTuple =
    TypeColumn(
      "named_tuple",
      "Tuple(a Int32, b String)",
      "struct<a:int,b:string>",
      int32.rows.map(Tuple(_, str("text")))
    )

  private val supportedTables = Seq(
    TypeTable("plain_types", everyScalar),
    TypeTable("nullable_types", everyScalar.map(nullable)),
    TypeTable(
      "nested_types",
      everyScalar.map(array) ++
        everyScalar.map(c => array(nullable(c))) ++
        everyScalar.map(mapKey) ++
        everyScalar.map(mapValue) ++
        everyScalar.map(tuple) ++
        Seq(
          namedTuple,
          array(array(int32)),
          array(mapValue(int32)),
          array(namedTuple),
          array(flatObjects),
          mapValue(array(nullable(int32))),
          mapValue(mapValue(int32)),
          mapValue(namedTuple),
          mapValue(flatObjects),
          tuple(array(int32)),
          tuple(mapValue(int32)),
          tuple(flatObjects)
        )
    ),
    TypeTable(
      "nullable_tuple_types",
      Seq(nullable(namedTuple), array(nullable(namedTuple)), mapValue(nullable(namedTuple))),
      settings = Map("allow_experimental_nullable_tuple_type" -> "1"),
      since = Some("26.1")
    ),
    TypeTable(
      "json_types",
      scalars.map(typedPath) ++
        scalars.map(c => typedPath(nullable(c))) ++
        scalars.map(c => typedPath(array(c))) ++
        nanAndInfinity.map(typedPath) ++
        documents ++
        Seq(nullable(flatObjects))
    ),
    TypeTable(
      "json_mixed_array_types",
      Seq(document("mixed_array", """{"v": [1, "a", true]}""", """{"v": [1.5, [1]]}""", """{"v": [{"x": 1}, "a"]}""")),
      since = Some("25.8")
    ),
    TypeTable(
      "variant_types",
      scalars.map(variant) ++
        nanAndInfinity.map(variant) ++
        mixedVariants ++
        Seq(
          withNullRow(mixedVariants.head),
          array(mixedVariants.head),
          mapValue(mixedVariants.head),
          tuple(mixedVariants.head)
        ),
      spark = "4."
    )
  )

  /** The tables with types Spark can hold. Spark 3.x has no Variant type, and reads JSON as strings. */
  def supported(sparkVersion: String): Seq[TypeTable] = {
    val tables = supportedTables.filter(table => sparkVersion.startsWith(table.spark))
    if (sparkVersion.startsWith("3.")) tables.map(jsonAsString) else tables
  }

  /**
   * Values outside the range of their ClickHouse type, which ClickHouse's own INSERT clamps or wraps around. Only for
   * writes: a read gets the stored value, not the one in the table.
   */
  private val outOfRangeTable = TypeTable(
    "out_of_range_types",
    Seq(
      scalar("date", "Date", date, "1969-12-31", "1900-01-01", "2150-01-01"),
      scalar("date32", "Date32", date, "1899-12-31", "1000-01-01", "2300-01-01"),
      scalar("datetime", "DateTime", timestamp(), "1969-12-31 23:59:59", "1900-01-01 00:00:00", "2107-01-01 00:00:00"),
      scalar(
        "datetime64_3",
        "DateTime64(3)",
        timestamp(),
        "1899-12-31 23:59:59.999",
        "1000-01-01 00:00:00.000",
        "2300-01-01 00:00:00.000"
      ),
      scalar("uint8", "UInt8", smallint, "-1", "256", "-128"),
      scalar("uint16", "UInt16", int, "-1", "65536", "-32768"),
      scalar("uint32", "UInt32", bigint, "-1", "4294967296", "-2147483648"),
      scalar("uint64", "UInt64", decimal(20, 0), "-1", "18446744073709551616", "-9223372036854775808")
    )
  )

  /** The tables only the write tests use. */
  def writeOnly(sparkVersion: String): Seq[TypeTable] = Seq(outOfRangeTable)

  /** The tables with a type Spark can't hold. */
  def unsupported(sparkVersion: String): Seq[TypeTable] =
    unsupportedTables.filter(table => sparkVersion.startsWith(table.spark))

  private def jsonAsString(table: TypeTable): TypeTable =
    table.copy(columns = table.columns.map(c => c.copy(sparkType = c.sparkType.replace("variant", "string"))))

  private def scalar(name: String, clickhouseType: String, sparkType: SparkType, values: String*): TypeColumn =
    TypeColumn(name, clickhouseType, sparkType.name, values.map(text => Scalar(text, sparkType.parse(text))))

  private def str(text: String): Scalar = Scalar(text, text)

  private def nullable(c: TypeColumn): TypeColumn = {
    val clickhouseType =
      if (c.clickhouseType == "LowCardinality(String)") "LowCardinality(Nullable(String))"
      else s"Nullable(${c.clickhouseType})"
    withNullRow(c).copy(clickhouseType = clickhouseType)
  }

  private def withNullRow(c: TypeColumn): TypeColumn =
    c.copy(name = s"nullable_${c.name}", rows = Seq(c.rows.head, null, c.rows.last))

  private def array(c: TypeColumn): TypeColumn = {
    val rows = Seq(c.rows, Nil, Seq(c.rows(1)))
    TypeColumn(s"array_${c.name}", s"Array(${c.clickhouseType})", s"array<${c.sparkType}>", rows)
  }

  private def mapKey(c: TypeColumn): TypeColumn = {
    val rows =
      Seq(Map(c.rows.head -> int32.rows.head, c.rows.last -> int32.rows.last), Map.empty, Map(c.rows(1) -> null))
    TypeColumn(
      s"map_key_${c.name}",
      s"Map(${c.clickhouseType}, Nullable(Int32))",
      s"map<${c.sparkType},int>",
      rows
    )
  }

  private def mapValue(c: TypeColumn): TypeColumn = {
    val rows = Seq(Map(str("low") -> c.rows.head, str("high") -> c.rows.last), Map.empty, Map(str("mid") -> c.rows(1)))
    TypeColumn(s"map_value_${c.name}", s"Map(String, ${c.clickhouseType})", s"map<string,${c.sparkType}>", rows)
  }

  private def tuple(c: TypeColumn): TypeColumn = {
    val rows = c.rows.map(v => Tuple(v, int32.rows.head))
    TypeColumn(s"tuple_${c.name}", s"Tuple(${c.clickhouseType}, Int32)", s"struct<_1:${c.sparkType},_2:int>", rows)
  }

  private def document(name: String, documents: String*): TypeColumn =
    TypeColumn(s"document_$name", "JSON", "variant", documents.map(d => Json(quote(d), d)))

  private def typedPath(c: TypeColumn): TypeColumn = {
    val rows = c.rows.map { v =>
      Json(quote(s"""{"v": ${toJson(v, quoteNumbers = true)}}"""), s"""{"v": ${toJson(v, quoteNumbers = false)}}""")
    }
    TypeColumn(s"path_${c.name}", s"JSON(v ${c.clickhouseType})", "variant", rows)
  }

  private def variant(c: TypeColumn): TypeColumn =
    variant(c.name, s"Variant(${c.clickhouseType})", c.rows.map(v => toSql(v) -> toJson(v, quoteNumbers = false)): _*)

  private def variant(name: String, clickhouseType: String, values: (String, String)*): TypeColumn =
    TypeColumn(s"variant_$name", clickhouseType, "variant", values.map { case (sql, json) => Json(sql, json) })

  private def unsupportedType(
    name: String,
    clickhouseType: String,
    sql: String,
    since: Option[String] = None,
    spark: String = "",
    settings: Map[String, String] = Map.empty
  ): TypeTable = {
    val column = TypeColumn(name, clickhouseType, "unsupported", Seq.fill(3)(Unreadable(sql)))
    TypeTable(s"unsupported_$name", Seq(column), settings, since, spark)
  }

  /** The value in a VALUES list. */
  private def toSql(value: Any): String = value match {
    case null => "NULL"
    case Scalar(text, _: Number | _: java.lang.Boolean | _: Period | _: Duration) => text
    case Scalar(_, bytes: Array[Byte]) => bytes.map(byte => f"\\x$byte%02X").mkString("'", "", "'")
    case Scalar(text, _) => quote(text)
    case items: Seq[_] => items.map(toSql).mkString("[", ", ", "]")
    case entries: Map[_, _] => entries.map { case (k, v) => s"${toSql(k)}: ${toSql(v)}" }.mkString("{", ", ", "}")
    case Tuple(fields @ _*) => fields.map(toSql).mkString("(", ", ", ")")
    case Json(sql, _) => sql
    case Unreadable(sql) => sql
  }

  /** The value in a JSON document. ClickHouse prints numbers bare, but reads long ones exactly only from a string. */
  private def toJson(value: Any, quoteNumbers: Boolean): String = value match {
    case null => "null"
    case Scalar(_, boolean: java.lang.Boolean) => boolean.toString
    case Scalar(_, number: Number) if !quoteNumbers && isFinite(number) => number.toString
    case Scalar(text, _) => new TextNode(text).toString
    case items: Seq[_] => items.map(toJson(_, quoteNumbers)).mkString("[", ", ", "]")
  }

  private def isFinite(number: Number): Boolean = !number.doubleValue.isNaN && !number.doubleValue.isInfinite

  private def quote(text: String): String = "'" + text.replace("\\", "\\\\").replace("'", "\\'") + "'"

  private val jsonMapper = new ObjectMapper().enable(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS)

  /** A JSON document by content: keys sorted, null members dropped and numbers by value. */
  def normalizeJson(document: String): String = normalizeJson(jsonMapper.readTree(document))

  private def normalizeJson(node: JsonNode): String =
    if (node.isObject)
      node.fields.asScala.filterNot(_.getValue.isNull)
        .map(member => s"${new TextNode(member.getKey)}: ${normalizeJson(member.getValue)}")
        .toSeq.sorted.mkString("{", ", ", "}")
    else if (node.isArray) node.elements.asScala.map(normalizeJson).mkString("[", ", ", "]")
    else if (node.isNumber) node.decimalValue.stripTrailingZeros.toString
    else node.toString
}
