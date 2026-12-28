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

import com.clickhouse.spark.base.ClickHouseSingleMixIn
import org.apache.spark.SparkConf
import org.apache.spark.sql.SaveMode

import scala.util.{Failure, Success, Try}

class ClickHouseSingleJsonColumnWriteSuite extends ClickHouseJsonColumnWriteSuite with ClickHouseSingleMixIn

/**
 * Writes a Spark `StringType` column holding JSON text into a ClickHouse `JSON` column, with typed paths of every type
 * plus untyped paths, and checks the stored values against what ClickHouse itself stores when it converts the same
 * text with the same settings (`INSERT ... SELECT`). A few values are also pinned, so that both sides cannot drift
 * together.
 *
 * The Arrow writer sends the JSON as a plain string and leaves the String -> JSON conversion to the server, so a server
 * change in how that conversion parses values, or which settings it honours, shows up here as a difference.
 *
 * Differences ClickHouse has an open issue for are listed in `knownDifferences`. While they still differ the test is
 * pending; any other difference fails it, and so does a listed value that no longer differs, so that its entry gets
 * removed.
 *
 * Arrow only: the JSONEachRow writer sends a `StringType` value as a quoted JSON string, which ClickHouse rejects for a
 * `JSON` column.
 */
abstract class ClickHouseJsonColumnWriteSuite extends SparkClickHouseSingleTest {

  override protected def sparkConf: SparkConf = super.sparkConf
    .set("spark.clickhouse.write.format", "arrow")
    // one insert per write, not one per few rows as the base conf's batch size would make it
    .set("spark.clickhouse.write.batchSize", "10000")

  /** A JSON path and the literals written to it. `chType = None` leaves the path untyped (`Dynamic`). */
  private case class PathCases(chType: Option[String], literals: Seq[String])

  private def typed(chType: String, literals: String*): PathCases = PathCases(Some(chType), literals)
  private def dynamic(literals: String*): PathCases = PathCases(None, literals)

  private val ts = "2026-12-16T13:32:47.736"

  private val pathCases: Seq[PathCases] = Seq(
    typed("Int8", "-128", "127", "\"42\""),
    typed("Int16", "-32768", "32767"),
    typed("Int32", "-2147483648", "2147483647", "\"7\""),
    typed("Int64", "-9223372036854775808", "9223372036854775807", "\"9223372036854775807\""),
    typed("Int128", "\"-170141183460469231731687303715884105728\"", "\"170141183460469231731687303715884105727\""),
    typed("Int256", "\"57896044618658097711785492504343953926634992332820282019728792003956564819967\""),
    typed("UInt8", "0", "255"),
    typed("UInt16", "65535"),
    typed("UInt32", "4294967295"),
    typed("UInt64", "18446744073709551615", "\"18446744073709551615\""),
    typed("UInt128", "\"340282366920938463463374607431768211455\""),
    typed("UInt256", "\"115792089237316195423570985008687907853269984665640564039457584007913129639935\""),
    typed("Float32", "1.5", "-0.25", "\"3.25\"", "1e10"),
    typed("Float64", "3.141592653589793", "-1e-300", "\"2.5\"", "1.7976931348623157e308"),
    typed("Decimal32(4)", "12345.6789", "\"-0.0001\""),
    typed("Decimal64(6)", "123456789012.123456", "\"123456789012.123456\"", "\"1.5\""),
    typed("Decimal128(10)", "\"12345678901234567890.0123456789\""),
    typed("Decimal256(20)", "\"1234567890123456789012345678901234567890.01234567890123456789\""),
    typed("Bool", "true", "false", "\"true\"", "1", "0"),
    typed("String", "\"hello\"", "\"\"", "\"unicode \\u00e9\\u4e2d\"", "\"line\\nbreak\"", "\"quote \\\" and ' \""),
    typed("FixedString(4)", "\"abcd\"", "\"ab\""),
    typed("UUID", "\"61f0c404-5cb3-11e7-907b-a6006ad3dba0\""),
    typed("IPv4", "\"192.168.1.1\"", "\"0.0.0.0\""),
    typed("IPv6", "\"2001:db8::1\"", "\"::ffff:192.168.1.1\""),
    typed("Enum8('a' = 1, 'b' = 2)", "\"a\"", "\"b\""),
    typed("Enum16('x' = 1000, 'y' = 2000)", "\"y\""),
    typed("LowCardinality(String)", "\"lc\""),
    typed("LowCardinality(Nullable(String))", "null", "\"lc\""),
    typed("Date", "\"2026-12-16\"", "\"2026-12-16T13:32:47Z\"", "\"2026/12/16\"", "20803"),
    typed("Date32", "\"1900-01-01\"", "\"2299-12-31\""),
    typed(
      "DateTime('UTC')",
      "\"2026-12-16 13:32:47\"",
      "\"2026-12-16T13:32:47\"",
      "\"2026-12-16T13:32:47Z\"",
      "\"2026-12-16T15:32:47+02:00\"",
      "1797427967",
      "\"1797427967\""
    ),
    typed(
      "DateTime64(3, 'UTC')",
      "\"2026-12-16 13:32:47.736\"",
      s""""$ts"""",
      s""""${ts}Z"""",
      "\"2026-12-16T15:32:47.736+02:00\"",
      "\"2026-12-16T13:32:47Z\"",
      "1797427967",
      "1797427967.736",
      "1797427967736",
      "\"1797427967.736\""
    ),
    typed("DateTime64(6, 'UTC')", "\"2026-12-16T13:32:47.123456Z\"", "\"2026-12-16 13:32:47.123456\""),
    typed("DateTime64(9, 'UTC')", "\"2026-12-16T13:32:47.123456789Z\""),
    typed("DateTime64(3, 'Asia/Jerusalem')", s""""${ts}Z"""", "\"2026-12-16 15:32:47.736\""),
    typed("Time", "\"13:32:47\""),
    typed("Time64(3)", "\"13:32:47.736\""),
    typed("Nullable(Int32)", "null", "5"),
    typed("Nullable(DateTime64(3, 'UTC'))", "null", s""""${ts}Z""""),
    typed("Array(Int32)", "[1, 2, 3]", "[]"),
    typed("Array(Nullable(String))", "[\"a\", null]"),
    typed("Array(DateTime64(3, 'UTC'))", s"""["${ts}Z", "2026-12-16 13:32:47.736"]"""),
    typed("Array(Array(Int32))", "[[1], [2, 3]]"),
    typed("Tuple(a Int32, b String)", """{"a": 1, "b": "x"}"""),
    typed("Tuple(ts DateTime64(3, 'UTC'), n Int32)", s"""{"ts": "${ts}Z", "n": 1}"""),
    typed("Map(String, Int32)", """{"k1": 1, "k2": 2}"""),
    typed("Map(String, DateTime64(3, 'UTC'))", s"""{"k": "${ts}Z"}"""),
    // untyped paths: the stored value and the inferred type (checked via JSONAllPathsWithTypes) must match too
    dynamic(
      "42",
      "-1.5",
      "true",
      "null",
      "\"text\"",
      s""""${ts}Z"""",
      "\"2026-12-16\"",
      "[1, 2]",
      """{"nested": {"deep": "x"}}"""
    )
  )

  /** One row: the JSON document `{"<path>": <literal>}`. */
  private case class Sample(id: Int, path: String, chType: Option[String], literal: String) {
    def doc: String = s"""{"$path": $literal}"""
    def label: String = s"${chType.getOrElse("<untyped>")} <- $literal"
  }

  private val typedPaths: Seq[(String, String)] = pathCases.zipWithIndex.collect {
    case (PathCases(Some(t), _), i) => s"p$i" -> t
  }

  private val rows: Seq[Sample] = pathCases.zipWithIndex.flatMap { case (pc, i) =>
    pc.literals.map(lit => (s"${if (pc.chType.isDefined) "p" else "d"}$i", pc.chType, lit))
  }.zipWithIndex.map { case ((path, t, lit), id) => Sample(id + 1, path, t, lit) }

  /**
   * Settings sent with both the connector's write and the oracle `INSERT ... SELECT`. `golden` pins a few stored values,
   * keyed by the row's label. `requiredSetting` skips the scenario on servers without that setting, and `parses` on
   * servers whose own INSERT, with these settings, does not store this literal in a JSON path of this type.
   */
  private case class Scenario(
    name: String,
    settings: Map[String, String],
    requiredSetting: Option[String] = None,
    parses: Option[(String, String)] = None,
    golden: Map[String, String] = Map.empty
  )

  /** ISO 8601 with Z, which older ClickHouse (25.3) does not parse in a JSON path, even with best_effort. */
  private val isoWithZ = Some("DateTime('UTC')" -> "\"2026-12-16T13:32:47Z\"")

  private val bestEffortGolden = Map(
    ("DateTime64(3, 'UTC') <- \"" + ts + "Z\"") -> "2026-12-16 13:32:47.736",
    "DateTime64(3, 'UTC') <- \"2026-12-16T15:32:47.736+02:00\"" -> "2026-12-16 13:32:47.736",
    "DateTime('UTC') <- \"2026-12-16T13:32:47Z\"" -> "2026-12-16 13:32:47",
    "DateTime64(9, 'UTC') <- \"2026-12-16T13:32:47.123456789Z\"" -> "2026-12-16 13:32:47.123456789",
    ("DateTime64(3, 'Asia/Jerusalem') <- \"" + ts + "Z\"") -> "2026-12-16 15:32:47.736",
    ("Nullable(DateTime64(3, 'UTC')) <- \"" + ts + "Z\"") -> "2026-12-16 13:32:47.736",
    "Int64 <- 9223372036854775807" -> "9223372036854775807",
    "UInt256 <- \"115792089237316195423570985008687907853269984665640564039457584007913129639935\"" ->
      "115792089237316195423570985008687907853269984665640564039457584007913129639935",
    "Decimal64(6) <- \"123456789012.123456\"" -> "123456789012.123456",
    "UUID <- \"61f0c404-5cb3-11e7-907b-a6006ad3dba0\"" -> "61f0c404-5cb3-11e7-907b-a6006ad3dba0",
    "IPv6 <- \"2001:db8::1\"" -> "2001:db8::1"
  )

  // declared before `scenarios` and `knownDifferences`, which read it while the suite initialises
  private val rawValueScenario = "best_effort + input_format_read_datetime_number_as_raw_value=1"

  private val scenarios: Seq[Scenario] = Seq(
    Scenario("server defaults", Map.empty),
    Scenario(
      "date_time_input_format=best_effort",
      Map("date_time_input_format" -> "best_effort"),
      parses = isoWithZ,
      golden = bestEffortGolden
    ),
    Scenario(
      rawValueScenario,
      Map("date_time_input_format" -> "best_effort", "input_format_read_datetime_number_as_raw_value" -> "1"),
      requiredSetting = Some("input_format_read_datetime_number_as_raw_value"),
      parses = isoWithZ,
      golden = bestEffortGolden + ("DateTime64(3, 'UTC') <- 1797427967736" -> "2026-12-16 13:32:47.736")
    )
  )

  /**
   * A ClickHouse bug that makes the connector store values differently: on the server versions in `versions` (ranges
   * as ClickHouseVersion.check takes them), in `scenarios`
   * (all if empty), the rows whose label `matches`, as long as their difference fits `symptom`. A listed row that
   * differs in another way fails the test.
   */
  private case class KnownDifference(
    cause: String,
    versions: Seq[String],
    matches: String => Boolean,
    symptom: String => Boolean,
    scenarios: Set[String] = Set.empty
  )

  private val arrowIssue = "https://github.com/ClickHouse/ClickHouse/issues/143499"
  private val arrowIssueVersions = Seq("[26.7,26.8)", "[26.9,26.11)")

  private val knownDifferences = Seq(
    KnownDifference(
      s"the native Arrow reader parses String -> JSON with default settings, so ISO 8601 with Z or an offset " +
        s"fails ($arrowIssue)",
      versions = arrowIssueVersions,
      matches = _.matches(""".*DateTime.* <- .*T[0-9:.]+(Z|[+-][0-9]{2}:[0-9]{2})".*"""),
      symptom = _.contains("but the connector write failed: Code: 117.")
    ),
    KnownDifference(
      s"the native Arrow reader does not infer an ISO 8601 string with Z on an untyped path as DateTime64 " +
        s"($arrowIssue)",
      versions = arrowIssueVersions,
      matches = _.matches("""<untyped> <- "[0-9-]+T[0-9:.]+Z""""),
      symptom = _.contains("but the connector stored String ")
    )
  )

  private def sqlString(s: String): String = "'" + s.replace("\\", "\\\\").replace("'", "\\'") + "'"

  /** Client options that send `settings` the way the connector's write does: as `clickhouse_setting_*`. */
  private def withSettings(settings: Map[String, String]): Map[String, String] =
    cmdRunnerOptions ++ settings.map { case (k, v) => s"option.clickhouse_setting_$k" -> v }

  private def queryStrings(sql: String): Seq[String] = runClickHouseSQL(sql).collect().map(_.getString(0)).toSeq

  private def serverHasSetting(name: String): Boolean =
    queryStrings(s"SELECT count() AS c FROM system.settings WHERE name = ${sqlString(name)}")
      .exists(json => org.apache.spark.sql.clickhouse.TestUtils.om.readTree(json).get("c").asText.toLong > 0)

  /** Whether ClickHouse's own INSERT, with `settings`, stores `literal` in a JSON path of `chType`. */
  private def serverParses(db: String, chType: String, literal: String, settings: Map[String, String]): Boolean = {
    val probe = s"`$db`.`json_parse_probe`"
    try Try {
        runClickHouseSQL(s"CREATE TABLE $probe (data JSON(p $chType)) ENGINE = Memory")
        val doc = sqlString(s"""{"p": $literal}""")
        runClickHouseSQL(s"INSERT INTO $probe SELECT * FROM values('data String', ($doc))", withSettings(settings))
      }.isSuccess
    finally runClickHouseSQL(s"DROP TABLE IF EXISTS $probe")
  }

  /** Types a supported server may lack, and are then skipped; any other type the server refuses fails the test. */
  private val optionalTypes = Set("Time", "Time64(3)")

  /** Typed paths whose type this server accepts in a `JSON` column, and the types it refuses. */
  private def supportedTypedPaths(db: String): (Seq[(String, String)], Seq[String]) = {
    val probe = s"`$db`.`json_type_probe`"
    val (ok, refused) = typedPaths.partition { case (_, t) =>
      try Try(runClickHouseSQL(s"CREATE TABLE $probe (data JSON(p $t)) ENGINE = Memory")).isSuccess
      finally runClickHouseSQL(s"DROP TABLE IF EXISTS $probe")
    }
    (ok, refused.map(_._2))
  }

  private def createJsonTable(db: String, tbl: String, paths: Seq[(String, String)]): Unit =
    runClickHouseSQL(
      s"""CREATE TABLE `$db`.`$tbl` (
         |  id Int32,
         |  data JSON(${paths.map { case (p, t) => s"$p $t" }.mkString(", ")})
         |) ENGINE = MergeTree() ORDER BY id
         |""".stripMargin
    )

  /** ClickHouse's own String -> JSON conversion of `rs` into `db.tbl`; returns the error of each row it rejects. */
  private def oracleInsert(
    db: String,
    tbl: String,
    rs: Seq[Sample],
    settings: Map[String, String]
  ): Map[Int, String] = {
    def insert(batch: Seq[Sample]): Try[Unit] = Try {
      val values = batch.map(r => s"(${r.id}, ${sqlString(r.doc)})").mkString(", ")
      runClickHouseSQL(
        s"INSERT INTO `$db`.`$tbl` SELECT * FROM values('id Int32, data String', $values)",
        withSettings(settings)
      )
    }
    if (insert(rs).isSuccess) Map.empty
    else {
      runClickHouseSQL(s"TRUNCATE TABLE `$db`.`$tbl`")
      rs.flatMap(r => insert(Seq(r)).failed.toOption.map(e => r.id -> rootMessage(e))).toMap
    }
  }

  /** The connector's write of `rs` into `db.tbl`; returns the error of each row it fails to write. */
  private def connectorWrite(
    db: String,
    tbl: String,
    rs: Seq[Sample],
    settings: Map[String, String]
  ): Map[Int, String] = {
    val options = withSettings(settings) ++ Map("database" -> db, "table" -> tbl)
    def write(batch: Seq[Sample]): Try[Unit] = Try {
      // one task, so a failed write leaves nothing behind for the per-row retry to race with
      spark.createDataFrame(batch.map(r => (r.id, r.doc))).toDF("id", "data").coalesce(1)
        .write.format("clickhouse").mode(SaveMode.Append).options(options).save()
    }
    write(rs) match {
      case Success(_) => Map.empty
      case Failure(_) =>
        runClickHouseSQL(s"TRUNCATE TABLE `$db`.`$tbl`")
        rs.flatMap(r => write(Seq(r)).failed.toOption.map(e => r.id -> rootMessage(e))).toMap
    }
  }

  /** The ClickHouse error in `e`'s cause chain (the one carrying `Code: <n>`), else the innermost message. */
  private def rootMessage(e: Throwable): String = {
    val messages = Iterator.iterate(e)(_.getCause).takeWhile(_ != null).toSeq
      .map(t => Option(t.getMessage).getOrElse(t.toString))
    val msg = messages.find(_.contains("Code: ")).getOrElse(messages.last)
    msg.substring(math.max(0, msg.indexOf("Code: "))).linesIterator.toSeq.headOption.getOrElse("").take(160)
  }

  private def errorCode(err: String): Option[String] = "Code: (\\d+)".r.findFirstMatchIn(err).map(_.group(1))

  /** `id -> stored JSON text and the type of every path`, as the server renders them. */
  private def stored(db: String, tbl: String): Map[Int, String] =
    queryStrings(
      s"""SELECT id, concat(toString(data), ' ', toString(JSONAllPathsWithTypes(data))) AS v
         |FROM `$db`.`$tbl` ORDER BY id""".stripMargin
    ).map { json =>
      val node = org.apache.spark.sql.clickhouse.TestUtils.om.readTree(json)
      node.get("id").asInt -> node.get("v").asText
    }.toMap

  /** The row's own path as stored, with its type for untyped paths: what a failure message shows. */
  private def storedPath(db: String, tbl: String, row: Sample): String = {
    val path = s"data.`${row.path}`"
    val expr = if (row.chType.isEmpty) s"concat(dynamicType($path), ' ', toString($path))" else s"toString($path)"
    queryStrings(s"SELECT $expr AS v FROM `$db`.`$tbl` WHERE id = ${row.id}")
      .map(json => org.apache.spark.sql.clickhouse.TestUtils.om.readTree(json).get("v").asText)
      .headOption.getOrElse("<no row>")
  }

  // Single-node only: the reads below do not apply the Cloud read-consistency settings.
  scenarios.foreach { scenario =>
    test(s"write String into JSON typed paths matches the server's own conversion - ${scenario.name}") {
      scenario.requiredSetting.foreach { s =>
        assume(serverHasSetting(s), s"server has no setting $s")
      }
      val db = if (useSuiteLevelDatabase) testDatabaseName else "json_column_write_db"
      val (oracleTbl, connectorTbl) = ("json_oracle", "json_connector")
      try {
        if (!useSuiteLevelDatabase) runClickHouseSQL(s"CREATE DATABASE IF NOT EXISTS `$db`")
        scenario.parses.foreach { case (chType, literal) =>
          assume(serverParses(db, chType, literal, scenario.settings), s"ClickHouse does not parse $literal as $chType")
        }
        val (paths, refused) = supportedTypedPaths(db)
        val unexpectedlyRefused = refused.filterNot(optionalTypes.contains)
        if (unexpectedlyRefused.nonEmpty)
          fail(s"server refuses JSON typed paths of: ${unexpectedlyRefused.mkString(", ")}")
        if (refused.nonEmpty) info(s"skipped types this server lacks: ${refused.mkString(", ")}")
        val pathNames = paths.map(_._1).toSet
        val active = rows.filter(r => r.chType.isEmpty || pathNames.contains(r.path))
        createJsonTable(db, oracleTbl, paths)
        createJsonTable(db, connectorTbl, paths)

        val rejected = oracleInsert(db, oracleTbl, active, scenario.settings)
        val failed = connectorWrite(db, connectorTbl, active, scenario.settings)
        val expected = stored(db, oracleTbl)
        val actual = stored(db, connectorTbl)

        val goldenMissing = scenario.golden.keySet -- active.map(_.label)
        // (label, problem). A golden value for a row that is not written is never a known difference.
        val goldenProblems = goldenMissing.toSeq.sorted.map(l => l -> "golden value for a row that is not written")
        val problems = active.flatMap { r =>
          val problem = (rejected.get(r.id), failed.get(r.id)) match {
            case (Some(want), Some(got)) if errorCode(want) != errorCode(got) =>
              Some(s"both reject it, with different errors: ClickHouse $want; connector $got")
            case (Some(err), Some(_)) =>
              scenario.golden.get(r.label).map(_ => s"golden row rejected by both: $err")
            case (Some(err), None) =>
              Some(s"ClickHouse rejects it ($err), but the connector stored ${storedPath(db, connectorTbl, r)}")
            case (None, Some(err)) =>
              Some(s"ClickHouse stores ${storedPath(db, oracleTbl, r)}, but the connector write failed: $err")
            case (None, None) if actual.get(r.id) != expected.get(r.id) =>
              val (got, want) = (storedPath(db, connectorTbl, r), storedPath(db, oracleTbl, r))
              // the row's own path may agree while another path's value or inferred type differs
              if (got != want) Some(s"ClickHouse stores $want, but the connector stored $got")
              else Some(s"rows differ: connector ${actual.get(r.id)}; ClickHouse ${expected.get(r.id)}")
            case (None, None) => scenario.golden.get(r.label).flatMap { want =>
                val got = storedPath(db, connectorTbl, r)
                if (got == want) None else Some(s"both store $got; expected $want")
              }
          }
          problem.map(p => r.label -> p)
        }

        val known = knownDifferences.filter { k =>
          k.versions.exists(serverVersion.check(_)) &&
          (k.scenarios.isEmpty || k.scenarios.contains(scenario.name))
        }
        def causeOf(label: String, problem: String): Option[String] =
          known.find(k => k.matches(label) && k.symptom(problem)).map(_.cause)
        def lines(ps: Seq[(String, String)]): String = ps.map { case (l, p) => s"  $l: $p" }.mkString("\n")

        val (expectedProblems, rowProblems) = problems.partition { case (l, p) => causeOf(l, p).isDefined }
        val unexpectedProblems = goldenProblems ++ rowProblems
        if (unexpectedProblems.nonEmpty) {
          val alsoKnown =
            if (expectedProblems.isEmpty) ""
            else s"\nand ${expectedProblems.size} known differences:\n" + lines(expectedProblems)
          fail(
            s"\n${unexpectedProblems.size} of ${active.size} JSON values differ under [${scenario.name}]:\n" +
              lines(unexpectedProblems) + alsoKnown
          )
        }
        val differing = expectedProblems.map(_._1).toSet
        val noLongerDiffering =
          active.map(_.label).filter(l => known.exists(_.matches(l)) && !differing.contains(l))
        if (noLongerDiffering.nonEmpty) {
          fail(
            s"\nThese values are now stored as ClickHouse stores them; remove them from knownDifferences:\n" +
              noLongerDiffering.map(l => s"  $l").mkString("\n")
          )
        }
        if (expectedProblems.nonEmpty) {
          expectedProblems.groupBy { case (l, p) => causeOf(l, p).get }.foreach { case (cause, ps) =>
            info(s"${ps.size} known differences: $cause")
          }
          pendingUntilFixed {
            fail(s"\n${expectedProblems.size} known differences:\n" + lines(expectedProblems))
          }
        }
      } finally {
        Try(runClickHouseSQL(s"DROP TABLE IF EXISTS `$db`.`$oracleTbl`"))
        Try(runClickHouseSQL(s"DROP TABLE IF EXISTS `$db`.`$connectorTbl`"))
        if (!useSuiteLevelDatabase) Try(runClickHouseSQL(s"DROP DATABASE IF EXISTS `$db`"))
      }
    }
  }
}
