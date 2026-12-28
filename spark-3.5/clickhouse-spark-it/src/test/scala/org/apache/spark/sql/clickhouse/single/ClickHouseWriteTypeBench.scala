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

import com.clickhouse.spark.{KnownWriteDifferences, TypeTables}
import com.clickhouse.spark.TypeTables.{Json, Scalar, Tuple, TypeColumn, TypeTable}
import com.clickhouse.spark.exception.CHClientException
import com.fasterxml.jackson.databind.JsonNode
import org.apache.spark.SPARK_VERSION
import org.apache.spark.sql.{Row, SaveMode}
import org.apache.spark.sql.clickhouse.TestUtils
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, StringType, StructType}

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Paths}
import scala.collection.JavaConverters._
import scala.collection.mutable
import scala.util.{Failure, Success, Try}

/**
 * Shared test cases for the JSON and Arrow writers: writes every type of TypeTables with the suite's
 * `spark.clickhouse.write.format`, and checks that ClickHouse stores what it stores for its own INSERT of the same
 * values.
 *
 * Spark writes the values of TypeTables as Spark holds them, into a table like the one ClickHouse inserts them into.
 * The test of a column compares the two tables, as ClickHouse prints them: with the type of each path of a JSON
 * column, and the type of a Variant. What a format writes wrong today is in KnownWriteDifferences.
 */
trait ClickHouseWriteTypeBench extends SparkClickHouseSingleTest {

  /**
   * A table Spark writes: the columns of a table of TypeTables that `only` keeps, written with `confs`, into
   * `<name>_written`. With `options`, through the `clickhouse` data source with these options, not the catalog.
   */
  private case class WriteTable(
    table: TypeTable,
    name: String,
    confs: Map[String, String] = Map.empty,
    only: TypeColumn => Boolean = _ => true,
    options: Option[Map[String, String]] = None
  ) {
    def columns: Seq[TypeColumn] = table.columns.filter(only)
  }

  private val writeTables: Seq[WriteTable] = {
    val tables = TypeTables.supported(SPARK_VERSION) ++ TypeTables.writeOnly(SPARK_VERSION)
    def variants(suffix: String, confs: (String, String)*)(keep: TypeColumn => Boolean): Seq[WriteTable] =
      tables.filter(_.columns.exists(keep)).map(t => WriteTable(t, s"${t.name}_$suffix", confs.toMap, keep))
    // JSON is a string on Spark 3.x. On Spark 4.x it is a Variant, or a string with read.jsonAs=string.
    val jsonAsString =
      if (SPARK_VERSION.startsWith("3.")) Nil
      else variants("as_string", "spark.clickhouse.read.jsonAs" -> "string")(_ => true)
        .filter(_.table.name.startsWith("json_"))
    // the columns of a type, but not in JSON or a Variant, which hold their values as JSON
    def of(name: String)(c: TypeColumn): Boolean =
      c.clickhouseType.contains(name) && !c.clickhouseType.contains("JSON") && !c.clickhouseType.contains("Variant")
    // a catalog time zone, which the writers format times in, that is not UTC, nor a whole number of hours from it
    val kolkata = variants("in_kolkata")(of("Date")).map(_.copy(options = Some(Map("timezone" -> "Asia/Kolkata"))))
    val fixedStringAs = "spark.clickhouse.read.fixedStringAs" -> "string"
    val fixedStringAsString = variants("fixed_string_as_string", fixedStringAs)(of("FixedString"))
    tables.map(t => WriteTable(t, t.name)) ++ jsonAsString ++ kolkata ++ fixedStringAsString
  }

  (TypeTables.supported(SPARK_VERSION) ++ TypeTables.writeOnly(SPARK_VERSION) ++ TypeTables.unsupported(SPARK_VERSION))
    .foreach(table => test(s"${table.name}: ClickHouse accepts the rows")(insert(table).get))

  writeTables.foreach { w =>
    w.columns.foreach { column =>
      testWrite(w.table, s"${w.name}.${column.name}: ${column.clickhouseType}") {
        val expected = inserted(w.table)(column.name)
        val result = written(w)(column.name)
        report(w, column, result, expected)
        check(w, column)(assert(result.get === expected))
      }
    }

    // a table with `options` only through the data source: the catalog has no options of its own for one test
    val paths = if (w.options.isEmpty) "the catalog and df.write" else "df.write"
    testWrite(w.table, s"${w.name}: the whole table, through $paths") {
      val columns = w.columns.filter(knownDifference(w, _).isEmpty)
      assume(columns.nonEmpty, "every column has a known difference")
      val expected = inserted(w.table)
      val writes = if (w.options.isEmpty) Seq(None, Some(Map.empty[String, String])) else Seq(w.options)
      writes.foreach { options =>
        val table =
          w.table.copy(name = s"${w.name}_${if (options.isEmpty) "catalog" else "provider"}", columns = columns)
        write(table, w.confs, options).get
        val values = stored(table.name, columns)
        columns.foreach(c => assert(values(c.name) === expected(c.name), c.name))
      }
    }
  }

  TypeTables.unsupported(SPARK_VERSION).foreach { table =>
    val column = table.columns.head
    testWrite(table, s"${table.name}: writing the ${column.clickhouseType} fails with its name, the rest works") {
      val result = Try {
        val target = table.copy(name = s"${table.name}_written")
        createTable(target)
        val path = s"$testDatabaseName.${target.name}"
        val schema = spark.table(path).schema
        val error = intercept[CHClientException] {
          spark.createDataFrame(Seq(Row(0, null)).asJava, schema).writeTo(path).append()
        }
        assert(error.getMessage.contains(s"`${column.name}` ${column.clickhouseType}"))
        spark.createDataFrame(Seq(Row(0)).asJava, StructType(schema.fields.take(1))).writeTo(path).append()
        eventuallyOnCloud(assert(spark.table(path).count() === 1))
        schema(column.name).dataType.catalogString
      }
      val text = result.fold(e => s"FAILS ${rootCause(e)}", identity)
      reportLines += s"${table.name}.${column.name}: ${column.clickhouseType} -> ${printable(text)}"
      check(WriteTable(table, table.name), column)(assert(result.get === column.sparkType))
    }
  }

  /** A test that writes a table, canceled if ClickHouse did not accept its rows. */
  private def testWrite(table: TypeTable, name: String)(body: => Unit): Unit = test(name) {
    assume(insert(table).isSuccess, "ClickHouse did not accept the rows")
    body
  }

  private lazy val writeFormat: String = spark.conf.get("spark.clickhouse.write.format")

  private val insertedTables = mutable.Map.empty[String, Try[Unit]]

  /** Creates the table and inserts its rows with ClickHouse's own INSERT, for the first test that needs it. */
  private def insert(table: TypeTable): Try[Unit] = {
    table.since.foreach(version => assume(serverVersion.isNewerOrEqualTo(version), s"needs ClickHouse $version"))
    insertedTables.getOrElseUpdate(
      table.name,
      Try {
        createTable(table)
        eventuallyOnCloud(runClickHouseSQL(table.insertSql(testDatabaseName)))
      }
    )
  }

  private val storedTables = mutable.Map.empty[String, Map[String, Seq[String]]]

  /** What ClickHouse stores for its own INSERT of the table, by column. */
  private def inserted(table: TypeTable): Map[String, Seq[String]] =
    storedTables.getOrElseUpdate(table.name, stored(table.name, table.columns))

  private val writtenTables = mutable.Map.empty[String, Map[String, Try[Seq[String]]]]

  /**
   * What ClickHouse stores when Spark writes the table, by column. Writes it for the first test that needs it. If the
   * table fails, the columns without a known difference are written together, and the others each to a table of its
   * own, to see which ones fail. If those without a known difference fail together, they too are written one by one.
   */
  private def written(w: WriteTable): Map[String, Try[Seq[String]]] =
    writtenTables.getOrElseUpdate(
      w.name, {
        val table = w.table.copy(name = s"${w.name}_written", columns = w.columns)
        def alone(c: TypeColumn): (String, Try[Seq[String]]) = {
          val single = table.copy(name = s"${table.name}_${c.name}", columns = Seq(c))
          c.name -> write(single, w.confs, w.options).map(_ => stored(single.name, single.columns)(c.name))
        }
        def together(name: String, columns: Seq[TypeColumn]): Option[Map[String, Try[Seq[String]]]] = {
          val group = table.copy(name = name, columns = columns)
          write(group, w.confs, w.options).toOption.map { _ =>
            Try(stored(group.name, columns)) match {
              case Success(values) => columns.map(c => c.name -> Success(values(c.name))).toMap
              case Failure(e) => columns.map(c => c.name -> Failure(e)).toMap
            }
          }
        }
        together(table.name, table.columns).getOrElse {
          val (known, others) = table.columns.partition(knownDifference(w, _).isDefined)
          val good =
            if (others.isEmpty) Map.empty[String, Try[Seq[String]]]
            else together(s"${table.name}_together", others).getOrElse(others.map(alone).toMap)
          good ++ known.map(alone).toMap
        }
      }
    )

  /**
   * Creates the table, and writes its rows with Spark: the values of TypeTables as Spark holds them. Through the
   * catalog, or with `options` through the `clickhouse` data source with these options.
   */
  private def write(
    table: TypeTable,
    confs: Map[String, String],
    options: Option[Map[String, String]] = None
  ): Try[Unit] = Try {
    createTable(table)
    val settings = Seq(
      "spark.sql.session.timeZone" -> "UTC",
      "spark.sql.datetime.java8API.enabled" -> "true",
      // one insert of all rows, as ClickHouse infers the type of a JSON path per insert
      "spark.clickhouse.write.batchSize" -> "10000"
    ) ++ confs
    withSQLConf(settings: _*) {
      val name = s"$testDatabaseName.${table.name}"
      val schema = spark.table(name).schema
      val rows = (0 until rowCount).map { id =>
        Row.fromSeq(id +: table.columns.map(c => toSpark(c.rows(id), schema(c.name).dataType)))
      }
      // one task, so one insert
      val df = spark.createDataFrame(rows.asJava, schema).coalesce(1)
      options match {
        case None => df.writeTo(name).append()
        case Some(extra) => df.write.format("clickhouse").mode(SaveMode.Append).options(cmdRunnerOptions ++ extra)
            .option("database", testDatabaseName).option("table", table.name).save()
      }
    }
  }

  private def createTable(table: TypeTable): Unit = {
    val settings = table.settings.map { case (name, value) => s"option.clickhouse_setting_$name" -> value }
    runClickHouseSQL(s"CREATE DATABASE IF NOT EXISTS `$testDatabaseName`")
    runClickHouseSQL(table.createSql(testDatabaseName), cmdRunnerOptions ++ settings)
  }

  /** A value of TypeTables as Spark holds it in a column of `dataType`. */
  private def toSpark(value: Any, dataType: DataType): Any = (value, dataType) match {
    case (null, _) => null
    case (Scalar(_, bytes: Array[Byte]), StringType) => new String(bytes, UTF_8)
    case (Scalar(_, spark), _) => spark
    case (items: Seq[_], ArrayType(element, _)) => items.map(toSpark(_, element))
    case (entries: Map[_, _], MapType(key, element, _)) =>
      entries.map { case (k, v) => toSpark(k, key) -> toSpark(v, element) }
    case (Tuple(fields @ _*), struct: StructType) =>
      Row.fromSeq(fields.zip(struct.fields).map { case (field, f) => toSpark(field, f.dataType) })
    // as a string, the document ClickHouse was given, as ClickHouse reads long numbers exactly only from a string
    case (json: Json, StringType) => text(json)
    case (Json(_, document), _) => TestUtils.jsonValue(document, dataType)
  }

  /** The text of a JSON value's SQL literal, if it is a string. */
  private def text(json: Json): String =
    if (json.sql.startsWith("'")) json.sql.substring(1, json.sql.length - 1).replaceAll("\\\\(.)", "$1")
    else json.document

  /**
   * The columns of a table as ClickHouse prints them, in the order of the ids. A few at a time, as rows are long. All
   * the rows have to be there: on Cloud, a replica may not have them yet right after the write.
   */
  private def stored(table: String, columns: Seq[TypeColumn]): Map[String, Seq[String]] =
    columns.grouped(20).flatMap { group =>
      val expressions = group.map(c => s"${describe(c)} AS `${c.name}`")
      val sql = s"SELECT ${expressions.mkString(", ")} FROM `$testDatabaseName`.`$table` ORDER BY id"
      var rows = Seq.empty[JsonNode]
      eventuallyOnCloud {
        // each row as JSON text: the client's own JSON objects are of the shaded Jackson in the runtime jar
        rows = runClickHouseSQL(sql).collect().map(row => TestUtils.om.readTree(row.getString(0))).toSeq
        assert(rows.length === rowCount, s"rows of $table")
      }
      group.map { c =>
        c.name -> rows.map { row =>
          val node = row.get(c.name)
          if (node == null || node.isNull) "NULL" else node.asText
        }
      }
    }.toMap

  /** The rows of each table of TypeTables: ids 0, 1 and 2. */
  private val rowCount = 3

  /** The column as ClickHouse prints it. A FixedString in hex, as its bytes need not be UTF-8. */
  private def describe(column: TypeColumn): String = {
    val name = s"`${column.name}`"
    if (column.clickhouseType.contains("FixedString")) s"hex(toString($name))"
    else s"toString(${withTypes(name, column.clickhouseType, depth = 0)})"
  }

  /**
   * A value of `clickhouseType` with the types of a JSON value's paths and the type of a Variant, also inside an
   * Array, a Map or a Tuple of TypeTables.
   */
  private def withTypes(value: String, clickhouseType: String, depth: Int): String = {
    val x = s"x$depth"
    def inner(prefix: String, suffix: String) = clickhouseType.stripPrefix(prefix).stripSuffix(suffix)
    if (!clickhouseType.contains("JSON") && !clickhouseType.contains("Variant")) value
    else if (clickhouseType.startsWith("JSON") || clickhouseType.startsWith("Nullable(JSON"))
      s"concat(toString($value), ' ', toString(JSONAllPathsWithTypes(assumeNotNull($value))))"
    else if (clickhouseType.startsWith("Variant")) s"concat(variantType($value), ' ', toString($value))"
    else if (clickhouseType.startsWith("Array("))
      s"arrayMap($x -> ${withTypes(x, inner("Array(", ")"), depth + 1)}, $value)"
    else if (clickhouseType.startsWith("Map(String, "))
      s"mapApply((k$depth, $x) -> (k$depth, ${withTypes(x, inner("Map(String, ", ")"), depth + 1)}), $value)"
    else if (clickhouseType.startsWith("Tuple(") && clickhouseType.endsWith(", Int32)"))
      s"tuple(${withTypes(s"tupleElement($value, 1)", inner("Tuple(", ", Int32)"), depth + 1)}, tupleElement($value, 2))"
    else value
  }

  private def knownDifference(w: WriteTable, column: TypeColumn): Option[String] =
    KnownWriteDifferences.cause(writeFormat, SPARK_VERSION, serverVersion, serverSetting, w.name, column.name)

  private val serverSettings = mutable.Map.empty[String, Option[String]]

  /** The value of a ClickHouse setting for the user the tests write as, if the server has it. */
  private def serverSetting(name: String): Option[String] =
    serverSettings.getOrElseUpdate(
      name,
      runClickHouseSQL(s"SELECT value FROM system.settings WHERE name = '$name'").collect()
        .map(row => TestUtils.om.readTree(row.getString(0)).get("value").asText).headOption
    )

  /** Checks a column. One with a known difference has to fail: its test is pending until it writes right. */
  private def check(w: WriteTable, column: TypeColumn)(assertion: => Unit): Unit =
    knownDifference(w, column) match {
      case None => assertion
      case Some(cause) if Try(assertion).isSuccess =>
        fail(s"It writes right now, remove it from KnownWriteDifferences: $cause")
      case Some(cause) =>
        info(cause)
        pending
    }

  private val reportLines = mutable.ArrayBuffer.empty[String]

  private def report(w: WriteTable, column: TypeColumn, result: Try[Seq[String]], expected: Seq[String]): Unit = {
    def show(values: Seq[String]): String = values.map(value => printable(value).take(200)).mkString(" | ")
    val text = result match {
      case Failure(e) => s"FAILS ${printable(rootCause(e)).take(300)}"
      case Success(values) if values == expected => show(values)
      case Success(values) => s"${show(values)}, ClickHouse stores ${show(expected)}"
    }
    reportLines += s"${w.name}.${column.name}: ${column.clickhouseType} -> $text"
  }

  /** The first line of the innermost error. */
  private def rootCause(error: Throwable): String =
    if (error.getCause != null) rootCause(error.getCause)
    else s"${error.getClass.getSimpleName}: ${error.getMessage}".takeWhile(_ != '\n')

  /** The text for diff: control characters escaped, and without the object ids that change with every run. */
  private def printable(text: String): String =
    text.replaceAll("@[0-9a-f]+", "").flatMap(c => if (c.isControl) f"\\x${c.toInt}%02X" else c.toString)

  /** Writes what this format stored to build/write-types/<format>.txt, to compare formats with diff. */
  override def afterAll(): Unit =
    try if (reportLines.nonEmpty) {
        val directory = Files.createDirectories(Paths.get("build", "write-types"))
        Files.write(directory.resolve(s"$writeFormat.txt"), reportLines.asJava)
      }
    finally super.afterAll()
}
