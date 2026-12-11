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

import com.clickhouse.spark.{KnownReadDifferences, TypeTables}
import com.clickhouse.spark.TypeTables.{Json, Scalar, Tuple, TypeColumn, TypeTable}
import com.clickhouse.spark.exception.CHClientException
import org.apache.spark.SPARK_VERSION
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.types._

import java.nio.file.{Files, Paths}
import scala.collection.JavaConverters._
import scala.collection.mutable
import scala.util.Try

/**
 * Shared test cases for both JSON and Binary readers.
 * Subclasses only need to configure the read format.
 * 
 * The types and their values are in TypeTables, what a format reads wrong today is in KnownReadDifferences.
 */
trait ClickHouseReaderTestBase extends SparkClickHouseSingleTest {

  /**
   * Reads a table using both the Catalog API and TableProvider API,
   * verifies they return the same data, and returns the DataFrame.
   * 
   * @param db Database name
   * @param tbl Table name
   * @param columns Column selection (default: "*")
   * @param orderBy Optional ORDER BY clause
   * @return DataFrame from the Catalog API
   */
  def readTableWithBothAPIs(
    db: String,
    tbl: String,
    columns: String = "*",
    orderBy: Option[String] = None
  ): DataFrame = {
    import org.apache.spark.sql.functions.col

    val catalogQuery = orderBy match {
      case Some(order) => s"SELECT $columns FROM $db.$tbl ORDER BY $order"
      case None => s"SELECT $columns FROM $db.$tbl"
    }
    val catalogDF = spark.sql(catalogQuery)

    val tableProviderDFBase = spark.read
      .format("clickhouse")
      .option("host", clickhouseHost)
      .option("http_port", clickhouseHttpPort.toString)
      .option("protocol", "http")
      .option("user", clickhouseUser)
      .option("password", clickhousePassword)
      .option("database", db)
      .option("table", tbl)
      .option("ssl", isSslEnabled.toString)
      .load()

    val tableProviderDFSelected = if (columns == "*") {
      tableProviderDFBase
    } else {
      val columnList = columns.split(",").map(_.trim)
      tableProviderDFBase.select(columnList.map(col): _*)
    }

    val tableProviderDF = orderBy match {
      case Some(order) =>
        val orderColumns = order.split(",").map(_.trim).map(col)
        tableProviderDFSelected.orderBy(orderColumns: _*)
      case None => tableProviderDFSelected
    }

    checkAnswer(catalogDF, tableProviderDF.collect())

    catalogDF
  }

  // ============================================================================
  // Every type of TypeTables
  // ============================================================================

  (TypeTables.supported(SPARK_VERSION) ++ TypeTables.unsupported(SPARK_VERSION)).foreach { table =>
    test(s"${table.name}: ClickHouse accepts the rows")(create(table).get)
  }

  TypeTables.supported(SPARK_VERSION).foreach { table =>
    table.columns.foreach { column =>
      testRead(table, s"${table.name}.${column.name}: ${column.clickhouseType}") {
        val result = Try(readColumn(table, column))
        report(table, column, result.map { case (sparkType, values) => s"$sparkType ${values.mkString(" | ")}" })
        check(table, column)(assert(result.get === (column.sparkType -> column.rows.map(show))))
      }
    }

    testRead(table, s"${table.name}: the whole table, through the catalog and spark.read") {
      val columns = table.columns.filter(knownDifference(table, _).isEmpty)
      val names = "id" +: columns.map(_.name)
      val rows = readTableWithBothAPIs(testDatabaseName, table.name, names.mkString(", "), Some("id")).collect()
      columns.foreach(c => assert(rows.map(row => show(row.getAs[Any](c.name))).toSeq === c.rows.map(show), c.name))
    }
  }

  TypeTables.unsupported(SPARK_VERSION).foreach { table =>
    val column = table.columns.head
    testRead(table, s"${table.name}: reading the ${column.clickhouseType} fails with its name, the rest works") {
      val result = Try {
        val df = spark.table(s"$testDatabaseName.${table.name}")
        val error = intercept[CHClientException](df.select(column.name).collect())
        assert(error.getMessage.contains(s"`${column.name}` ${column.clickhouseType}"))
        assert(df.select("id").collect().length === column.rows.length)
        df.schema(column.name).dataType.catalogString
      }
      report(table, column, result)
      check(table, column)(assert(result.get === column.sparkType))
    }
  }

  /** A test that reads a table, canceled if ClickHouse did not accept its rows. */
  private def testRead(table: TypeTable, name: String)(body: => Unit): Unit = test(name) {
    assume(create(table).isSuccess, "ClickHouse did not accept the rows")
    withSQLConf(
      "spark.sql.session.timeZone" -> "UTC",
      "spark.sql.datetime.java8API.enabled" -> "true",
      // the default from ClickHouse 25.8: integers in JSON are numbers, not strings
      READ_SETTINGS_KEY -> readSettingsWith("output_format_json_quote_64bit_integers=0")
    )(body)
  }

  private val created = mutable.Map.empty[String, Try[Unit]]

  /** Creates and fills the table for the first test that needs it. */
  private def create(table: TypeTable): Try[Unit] = {
    table.since.foreach(version => assume(serverVersion.isNewerOrEqualTo(version), s"needs ClickHouse $version"))
    created.getOrElseUpdate(
      table.name,
      Try {
        val settings = table.settings.map { case (name, value) => s"option.clickhouse_setting_$name" -> value }
        runClickHouseSQL(s"CREATE DATABASE IF NOT EXISTS `$testDatabaseName`")
        runClickHouseSQL(table.createSql(testDatabaseName), cmdRunnerOptions ++ settings)
        eventuallyOnCloud(runClickHouseSQL(table.insertSql(testDatabaseName)))
      }
    )
  }

  private lazy val readFormat: String = spark.conf.get("spark.clickhouse.read.format")

  /** The column's Spark type, and its values in the order of the ids. */
  private def readColumn(table: TypeTable, column: TypeColumn): (String, Seq[String]) = {
    val df = spark.table(s"$testDatabaseName.${table.name}").select("id", column.name)
    val rows = df.collect().sortBy(_.getInt(0))
    df.schema(column.name).dataType.catalogString -> rows.map(row => show(row.get(1))).toSeq
  }

  /** A value of Spark or of TypeTables as text, to compare and to report. */
  private def show(value: Any): String = value match {
    case null => "NULL"
    case Scalar(_, spark) => show(spark)
    case Json(_, document) => TypeTables.normalizeJson(document)
    case Tuple(fields @ _*) => fields.map(show).mkString("(", ", ", ")")
    case struct: Row => struct.toSeq.map(show).mkString("(", ", ", ")")
    case items: scala.collection.Seq[_] => items.map(show).mkString("[", ", ", "]")
    case entries: scala.collection.Map[_, _] =>
      entries.toSeq.map { case (k, v) => s"${show(k)}: ${show(v)}" }.sorted.mkString("{", ", ", "}")
    // a JSON column is a string on Spark 3.x
    case text: String if text.startsWith("{") => Try(TypeTables.normalizeJson(text)).getOrElse(s"'$text'")
    case text: String => s"'$text'"
    case bytes: Array[Byte] => bytes.map(byte => f"$byte%02X").mkString("x'", "", "'")
    case number: java.math.BigDecimal => number.stripTrailingZeros.toPlainString
    case other => other.toString
  }

  private def knownDifference(table: TypeTable, column: TypeColumn): Option[String] =
    KnownReadDifferences.cause(readFormat, SPARK_VERSION, table.name, column.name)

  /** Checks a column. One with a known difference has to fail: its test is pending until it reads right. */
  private def check(table: TypeTable, column: TypeColumn)(assertion: => Unit): Unit =
    knownDifference(table, column) match {
      case None => assertion
      case Some(cause) if Try(assertion).isSuccess =>
        fail(s"It reads right now, remove it from KnownReadDifferences: $cause")
      case Some(cause) =>
        info(cause)
        pending
    }

  private val reportLines = mutable.ArrayBuffer.empty[String]

  private def report(table: TypeTable, column: TypeColumn, result: Try[String]): Unit = {
    val text = printable(result.fold(e => s"FAILS ${rootCause(e)}", identity)).take(500)
    reportLines += s"${table.name}.${column.name}: ${column.clickhouseType} -> $text"
  }

  /** The first line of the innermost error. */
  private def rootCause(error: Throwable): String =
    if (error.getCause != null) rootCause(error.getCause)
    else s"${error.getClass.getSimpleName}: ${error.getMessage}".takeWhile(_ != '\n')

  /** The text for diff: control characters escaped, and without the object ids that change with every run. */
  private def printable(text: String): String =
    text.replaceAll("@[0-9a-f]+", "").flatMap(c => if (c.isControl) f"\\x${c.toInt}%02X" else c.toString)

  /** Writes what this format read to build/read-types/<format>.txt, to compare formats with diff. */
  override def afterAll(): Unit =
    try if (reportLines.nonEmpty) {
        val directory = Files.createDirectories(Paths.get("build", "read-types"))
        Files.write(directory.resolve(s"$readFormat.txt"), reportLines.asJava)
      }
    finally super.afterAll()

  // ============================================================================
  // IPv6 text
  // ============================================================================

  test("decode IPv6 - text as ClickHouse prints it") {
    withKVTable("test_db", "test_ipv6_text", valueColDef = "IPv6") { (actualDb: String, actualTbl: String) =>
      runClickHouseSQL(
        s"""INSERT INTO $actualDb.test_ipv6_text VALUES
           |(1, '::'),
           |(2, '2001:DB8:0:0:0:0:0:1'),
           |(3, '2001:db8:0:0:1:0:0:1'),
           |(4, '2001:db8:0:1:1:1:1:1'),
           |(5, '::ffff:10.0.0.1'),
           |(6, '::10.0.0.1')
           |""".stripMargin
      )

      val df = readTableWithBothAPIs(actualDb, actualTbl, columns = "key, value", orderBy = Some("key"))
      checkAnswer(
        df,
        Row(1, "::") :: Row(2, "2001:db8::1") :: Row(3, "2001:db8::1:0:0:1") :: Row(4, "2001:db8:0:1:1:1:1:1") ::
          Row(5, "::ffff:10.0.0.1") :: Row(6, "::10.0.0.1") :: Nil
      )
    }
  }

  test("decode IPv6 - IPv4-mapped address nested in a Tuple, an Array and a Map") {
    withKVTable("test_db", "test_ipv6_nested", valueColDef = "Tuple(String, Array(IPv6), Map(String, IPv6))") {
      (actualDb: String, actualTbl: String) =>
        runClickHouseSQL(
          s"""INSERT INTO $actualDb.test_ipv6_nested VALUES
             |(1, ('x', ['::ffff:10.0.0.1'], {'k': '::ffff:10.0.0.1'}))
             |""".stripMargin
        )

        val df = readTableWithBothAPIs(actualDb, actualTbl, columns = "key, value", orderBy = Some("key"))
        checkAnswer(df, Row(1, Row("x", Seq("::ffff:10.0.0.1"), Map("k" -> "::ffff:10.0.0.1"))) :: Nil)
    }
  }

  // ============================================================================
  // Special column names
  // ============================================================================

  test("decode SpecialChar Cols: cols having space and applying filter") {
    val schema: StructType = StructType(Seq(
      StructField("id", IntegerType, nullable = false),
      StructField("`space col`", StringType, nullable = true),
      StructField("`1col`", StringType, nullable = true),
      StructField("`hyphen-col`", StringType, nullable = true)
    ))
    withTable("test_db", "special_char_col", schema) {
      (actualDb: String, actualTbl: String) =>
        runClickHouseSQL(
          s"""INSERT INTO $actualDb.special_char_col VALUES
             |(1, NULL, NULL, NULL),
             |(2, 'Bob', 'Bob2', 'Bob3')
             |""".stripMargin
        )

        var df = readTableWithBothAPIs(
          actualDb,
          actualTbl,
          columns = "id, `space col`, `1col`, `hyphen-col`",
          orderBy = Some("id")
        )
        df = df.filter(col("space col").isNotNull)
          .filter(col("1col").isNotNull)
          .filter(col("hyphen-col").isNotNull)

        val result = df.collect()
        assert(result.length == 1)

        assert(result(0).getString(1) == "Bob")
        assert(result(0).getString(2) == "Bob2")
        assert(result(0).getString(3) == "Bob3")
    }
  }

}
