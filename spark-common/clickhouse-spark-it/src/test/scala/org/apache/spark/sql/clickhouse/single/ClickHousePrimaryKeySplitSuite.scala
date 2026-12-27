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
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.clickhouse.ClickHouseSQLConf.{
  READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_BY_TARGET_ROWS,
  READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_FIXED,
  READ_SPLIT_STRATEGY
}
import org.apache.spark.sql.clickhouse.ClickHouseSQLConf.{
  SPLIT_STRATEGY_BY_PARTITION,
  SPLIT_STRATEGY_BY_PRIMARY_KEY,
  SPLIT_STRATEGY_NONE
}
import org.apache.spark.sql.types.{DoubleType, IntegerType, LongType, StructField, StructType, TimestampType}
import org.scalatest.tags.Cloud

@Cloud
class ClickHouseCloudPrimaryKeySplitSuite extends ClickHousePrimaryKeySplitSuite with ClickHouseCloudMixIn

class ClickHouseSinglePrimaryKeySplitSuite extends ClickHousePrimaryKeySplitSuite with ClickHouseSingleMixIn

abstract class ClickHousePrimaryKeySplitSuite extends SparkClickHouseSingleTest {

  private val granule = 64
  private val rows = 9000

  test("a read is split into ranges of the primary key holding about as many rows each") {
    withIdTable() { (db, tbl) =>
      withPrimaryKeySplit(READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_FIXED.key -> "4") {
        eventuallyOnCloud {
          val df = spark.table(s"$db.$tbl")
          val parts = inputPartitions(df)
          assert(parts.length === 4)
          assert(parts.forall(_.filterExpr.exists(_.startsWith("(`id` "))))
          assert(parts.head.filterExpr.exists(_.startsWith("(`id` <")) && parts.last.filterExpr.exists(
            _.startsWith("(`id` >=")
          ))
          rowsPerTask(df, 4).foreach(n => assert(math.abs(n - rows / 4) <= granule))
        }
        checkAnswer(spark.table(s"$db.$tbl"), (0 until rows).map(id => Row(id.toLong, id / (rows / 3))))
      }
    }
  }

  test("every range of a filtered read holds rows the query reads") {
    withIdTable() { (db, tbl) =>
      withPrimaryKeySplit(READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_FIXED.key -> "4") {
        // only the last ClickHouse partition can match
        val lastThird = s"id >= ${rows - rows / 3}"
        eventuallyOnCloud {
          val df = spark.table(s"$db.$tbl").filter(lastThird)
          assert(inputPartitions(df).length === 4)
          rowsPerTask(df, 4).foreach(n => assert(math.abs(n - rows / 3 / 4) <= granule))
        }
        val expected = (rows - rows / 3 until rows).map(id => Row(id.toLong))
        checkAnswer(spark.table(s"$db.$tbl").filter(lastThird).select("id"), expected)
      }
    }
  }

  test("a key of a time function is cut on, and a filter on its column places the cuts") {
    // 9000 rows a minute apart, 150 hours, keyed by the hour and the id
    withTable(
      "db_pk_split",
      "tbl_pk_split_hour",
      StructType(Seq(
        StructField("ts", TimestampType, nullable = false),
        StructField("id", LongType, nullable = false)
      )),
      sortKeys = Seq("toStartOfHour(ts)", "id"),
      extraProperties = Map("settings.index_granularity" -> granule.toString)
    ) { (db, tbl) =>
      runClickHouseSQL(
        s"""INSERT INTO `$db`.`$tbl`
           |SELECT toDateTime('2024-01-01 00:00:00', 'UTC') + number * 60, number FROM numbers($rows)
           |""".stripMargin
      )
      syncReplicas(db, tbl)
      withPrimaryKeySplit(READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_FIXED.key -> "4") {
        eventuallyOnCloud {
          val parts = inputPartitions(spark.table(s"$db.$tbl"))
          assert(parts.length === 4)
          assert(parts.forall(_.filterExpr.exists(_.contains("toStartOfHour(`ts`)"))))
        }
        // the last 54 hours; without the filter placing the cuts, two of the four tasks would read nothing
        val df = spark.table(s"$db.$tbl").filter("ts >= timestamp'2024-01-05 00:00:00Z'")
        eventuallyOnCloud {
          assert(inputPartitions(df).length === 4)
          val perTask = rowsPerTask(df, 4)
          perTask.foreach(n => assert(math.abs(n - perTask.sum / 4) <= granule))
        }
        checkAnswer(df.select("id"), (96 * 60 until rows).map(id => Row(id.toLong)))
      }
    }
  }

  test("a time filter places the cuts when the time function follows another key entry") {
    // 10 tenants of 900 rows a minute apart. Tenant t starts 90 * t minutes before 2024-01-05, so 900 - 90 * t of its
    // rows fall on that day: all 900 of tenant 0, 90 of tenant 9.
    val perTenant = rows / 10
    withTable(
      "db_pk_split",
      "tbl_pk_split_tenant_hour",
      StructType(Seq(
        StructField("tenant_id", LongType, nullable = false),
        StructField("ts", TimestampType, nullable = false),
        StructField("id", LongType, nullable = false)
      )),
      sortKeys = Seq("tenant_id", "toStartOfHour(ts)"),
      extraProperties = Map("settings.index_granularity" -> granule.toString)
    ) { (db, tbl) =>
      runClickHouseSQL(
        s"""INSERT INTO `$db`.`$tbl`
           |SELECT
           |  intDiv(number, $perTenant) AS tenant_id,
           |  toDateTime('2024-01-05 00:00:00', 'UTC') - tenant_id * 90 * 60 + (number % $perTenant) * 60,
           |  number
           |FROM numbers($rows)
           |""".stripMargin
      )
      syncReplicas(db, tbl)
      withPrimaryKeySplit(READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_FIXED.key -> "4") {
        // a filter on the time only: the tenant leads every bound, the hour follows it
        val df = spark.table(s"$db.$tbl")
          .filter("ts >= timestamp'2024-01-05 00:00:00Z' AND ts < timestamp'2024-01-06 00:00:00Z'")
        eventuallyOnCloud {
          val parts = inputPartitions(df)
          assert(parts.length === 4)
          assert(parts.forall(_.filterExpr.exists(_.startsWith("(`tenant_id` "))))
          assert(parts.forall(_.filterExpr.exists(_.contains("toStartOfHour(`ts`)"))))
          // cut over all days, the tasks would read about 1980, 1620, 810 and 540 rows of the day
          val perTask = rowsPerTask(df, 4)
          perTask.foreach(n => assert(math.abs(n - perTask.sum / 4) <= 3 * granule, perTask))
        }
        val onTheDay = (0 until rows).filter(n => n % perTenant >= 90 * (n / perTenant))
        checkAnswer(df.select("id"), onTheDay.map(id => Row(id.toLong)))
      }
    }
  }

  test("a DateTime key in a zone other than UTC is cut on, every row read once") {
    // 9000 rows a minute apart from 2024-01-01 00:00:00 UTC, in a column zoned to Tokyo
    val db = if (useSuiteLevelDatabase) testDatabaseName else "db_pk_split"
    val tbl = s"tbl_pk_split_tokyo_${System.nanoTime()}"
    try {
      if (!useSuiteLevelDatabase) runClickHouseSQL(s"CREATE DATABASE IF NOT EXISTS `$db`")
      runClickHouseSQL(
        s"""CREATE TABLE `$db`.`$tbl` (ts DateTime('Asia/Tokyo'), id UInt64) ENGINE = MergeTree()
           |ORDER BY ts SETTINGS index_granularity = $granule
           |""".stripMargin
      )
      runClickHouseSQL(
        s"INSERT INTO `$db`.`$tbl` SELECT toDateTime('2024-01-01 00:00:00', 'UTC') + number * 60, number " +
          s"FROM numbers($rows)"
      )
      syncReplicas(db, tbl)
      withPrimaryKeySplit(READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_FIXED.key -> "4") {
        // the last 54 hours
        def df = spark.table(s"`$db`.`$tbl`").filter("ts >= timestamp'2024-01-05 00:00:00Z'")
        eventuallyOnCloud {
          assert(inputPartitions(df).forall(_.filterExpr.exists(_.startsWith("(`ts` "))))
          val perTask = rowsPerTask(df, 4)
          perTask.foreach(n => assert(math.abs(n - perTask.sum / 4) <= granule, perTask))
        }
        checkAnswer(df.select("id"), (96 * 60 until rows).map(id => Row(id.toLong)))
        checkAnswer(spark.table(s"`$db`.`$tbl`").select("id"), (0 until rows).map(id => Row(id.toLong)))
      }
    } finally
      if (useSuiteLevelDatabase) dropTableWithRetry(db, tbl)
      else runClickHouseSQL(s"DROP TABLE IF EXISTS `$db`.`$tbl`")
  }

  test("a table keyed by an expression is not split when the session time zone is not the server's") {
    // for a DateTime without a zone, toStartOfDay follows session_timezone in a task, while the index holds it in
    // the server's zone: read in key ranges, the rows near a cut would be read by no task
    val db = if (useSuiteLevelDatabase) testDatabaseName else "db_pk_split"
    val tbl = s"tbl_pk_split_session_tz_${System.nanoTime()}"
    try {
      if (!useSuiteLevelDatabase) runClickHouseSQL(s"CREATE DATABASE IF NOT EXISTS `$db`")
      runClickHouseSQL(
        s"""CREATE TABLE `$db`.`$tbl` (ts DateTime, id UInt64) ENGINE = MergeTree()
           |ORDER BY (toStartOfDay(ts), id) SETTINGS index_granularity = $granule
           |""".stripMargin
      )
      runClickHouseSQL(
        s"INSERT INTO `$db`.`$tbl` SELECT toDateTime('2024-01-01 00:00:00', 'UTC') + number * 60, number " +
          s"FROM numbers($rows)"
      )
      syncReplicas(db, tbl)
      withPrimaryKeySplit(READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_FIXED.key -> "4") {
        // under the server's time zone: four ranges of the key
        eventuallyOnCloud(assert(inputPartitions(spark.table(s"`$db`.`$tbl`")).length === 4))
        // under another: one task, every row
        def underTokyo = spark.read
          .format("clickhouse")
          .options(cmdRunnerOptions ++ Map(
            "database" -> db,
            "table" -> tbl,
            "option.clickhouse_setting_session_timezone" -> "Asia/Tokyo"
          ))
          .load()
        eventuallyOnCloud(assert(inputPartitions(underTokyo).map(_.filterExpr) === Seq(None)))
        checkAnswer(underTokyo.select("id"), (0 until rows).map(id => Row(id.toLong)))
      }
    } finally
      if (useSuiteLevelDatabase) dropTableWithRetry(db, tbl)
      else runClickHouseSQL(s"DROP TABLE IF EXISTS `$db`.`$tbl`")
  }

  test("a table keyed by an expression is not split when a profile in the read settings sets another time zone") {
    // Cloud replicas learn of a new settings profile with a delay
    assume(!isCloud)
    val db = "db_pk_split"
    val tbl = s"tbl_pk_split_profile_tz_${System.nanoTime()}"
    val profile = s"pk_split_tokyo_${System.nanoTime()}"
    try {
      runClickHouseSQL(s"CREATE DATABASE IF NOT EXISTS `$db`")
      runClickHouseSQL(
        s"""CREATE TABLE `$db`.`$tbl` (ts DateTime, id UInt64) ENGINE = MergeTree()
           |ORDER BY (toStartOfDay(ts), id) SETTINGS index_granularity = $granule
           |""".stripMargin
      )
      runClickHouseSQL(
        s"INSERT INTO `$db`.`$tbl` SELECT toDateTime('2024-01-01 00:00:00', 'UTC') + number * 60, number " +
          s"FROM numbers($rows)"
      )
      runClickHouseSQL(s"CREATE SETTINGS PROFILE `$profile` SETTINGS session_timezone = 'Asia/Tokyo'")
      withPrimaryKeySplit(READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_FIXED.key -> "4") {
        def df = spark.table(s"`$db`.`$tbl`")
        // without the profile: four ranges of the key
        assert(inputPartitions(df).length === 4)
        // a task's query runs under the profile, and so does the cut query: one task, every row
        withSQLConf(READ_SETTINGS_KEY -> s"profile='$profile'") {
          assert(inputPartitions(df).map(_.filterExpr) === Seq(None))
          checkAnswer(df.select("id"), (0 until rows).map(id => Row(id.toLong)))
        }
      }
    } finally {
      runClickHouseSQL(s"DROP SETTINGS PROFILE IF EXISTS `$profile`")
      runClickHouseSQL(s"DROP TABLE IF EXISTS `$db`.`$tbl`")
    }
  }

  test("ranges cut over parts whose keys overlap read every row once") {
    // three parts of interleaved ids, kept apart by allowing no merge
    withTable(
      "db_pk_split",
      "tbl_pk_split_parts",
      StructType(Seq(StructField("id", LongType, nullable = false))),
      extraProperties = Map(
        "settings.index_granularity" -> granule.toString,
        "settings.max_bytes_to_merge_at_max_space_in_pool" -> "1"
      )
    ) { (db, tbl) =>
      (0 until 3).foreach { k =>
        runClickHouseSQL(s"INSERT INTO `$db`.`$tbl` SELECT number * 3 + $k FROM numbers(${rows / 3})")
      }
      syncReplicas(db, tbl)
      val parts = spark.sql(
        s"SELECT count(*) FROM system.parts WHERE active = 1 AND database = '$db' AND table = '$tbl'"
      ).head().getLong(0)
      assert(parts === 3)
      withPrimaryKeySplit(READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_FIXED.key -> "4") {
        def df = spark.table(s"$db.$tbl")
        eventuallyOnCloud {
          val perTask = rowsPerTask(df, 4)
          perTask.foreach(n => assert(math.abs(n - rows / 4) <= 3 * granule, perTask))
        }
        checkAnswer(df, (0 until rows).map(id => Row(id.toLong)))
      }
    }
  }

  test("a filter that keeps no rows is one task under byPrimaryKey") {
    withIdTable(partitions = 1) { (db, tbl) =>
      withPrimaryKeySplit(READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_FIXED.key -> "4") {
        val df = spark.table(s"$db.$tbl").filter(s"id >= $rows")
        assert(inputPartitions(df).map(_.filterExpr) === Seq(None))
        assert(rowsPerTask(df, 1) === Seq(0))
        checkAnswer(df, Seq.empty)
      }
    }
  }

  test("a read whose rows fit parallelismByTargetRows is one task") {
    withIdTable(partitions = 1) { (db, tbl) =>
      withPrimaryKeySplit(READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_BY_TARGET_ROWS.key -> (rows * 2).toString) {
        val df = spark.table(s"$db.$tbl")
        assert(inputPartitions(df).map(_.filterExpr) === Seq(None))
        assert(rowsPerTask(df, 1) === Seq(rows))
        checkAnswer(df.select("id"), (0 until rows).map(id => Row(id.toLong)))
      }
    }
  }

  test("a key of three values is cut into one task per value, whatever parallelismFixed asks for") {
    // a range never splits a key value
    withTable(
      "db_pk_split",
      "tbl_pk_split_low_cardinality",
      StructType(Seq(StructField("k", IntegerType, nullable = false), StructField("id", LongType, nullable = false))),
      sortKeys = Seq("k"),
      extraProperties = Map("settings.index_granularity" -> granule.toString)
    ) { (db, tbl) =>
      runClickHouseSQL(s"INSERT INTO `$db`.`$tbl` SELECT intDiv(number, ${rows / 3}), number FROM numbers($rows)")
      syncReplicas(db, tbl)
      withPrimaryKeySplit(READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_FIXED.key -> "8") {
        def df = spark.table(s"$db.$tbl")
        eventuallyOnCloud {
          assert(inputPartitions(df).forall(_.filterExpr.exists(_.startsWith("(`k` "))))
          assert(rowsPerTask(df, 3) === Seq.fill(3)(rows / 3))
        }
        checkAnswer(df.select("id"), (0 until rows).map(id => Row(id.toLong)))
      }
    }
  }

  test("a read falls back to one task when the primary key can't be split on") {
    // NaN falls outside every range, so a Float64 key is never split on
    withTable(
      "db_pk_split",
      "tbl_pk_split_float",
      StructType(Seq(StructField("f", DoubleType, nullable = false), StructField("m", IntegerType, nullable = false))),
      sortKeys = Seq("f"),
      partKeys = Seq("m")
    ) { (db, tbl) =>
      runClickHouseSQL(s"INSERT INTO `$db`.`$tbl` SELECT number / 2, intDiv(number, ${rows / 3}) FROM numbers($rows)")
      syncReplicas(db, tbl)
      withPrimaryKeySplit() {
        assert(inputPartitions(spark.table(s"$db.$tbl")).map(_.filterExpr) === Seq(None))
        checkAnswer(spark.table(s"$db.$tbl").select("m"), (0 until rows).map(id => Row(id / (rows / 3))))
      }
      withSQLConf(READ_SPLIT_STRATEGY.key -> SPLIT_STRATEGY_BY_PARTITION) {
        eventuallyOnCloud(assert(inputPartitions(spark.table(s"$db.$tbl")).length === 3))
      }
    }
  }

  test("a read is one task under the none task split strategy") {
    withIdTable() { (db, tbl) =>
      withSQLConf(READ_SPLIT_STRATEGY.key -> SPLIT_STRATEGY_NONE) {
        val df = spark.table(s"$db.$tbl")
        assert(inputPartitions(df).map(_.filterExpr) === Seq(None))
        checkAnswer(df.select("id"), (0 until rows).map(id => Row(id.toLong)))
      }
    }
  }

  test("a read is split by ClickHouse partition by default") {
    withIdTable() { (db, tbl) =>
      val df = spark.table(s"$db.$tbl")
      eventuallyOnCloud {
        val parts = inputPartitions(spark.table(s"$db.$tbl"))
        assert(parts.length === 3)
        assert(parts.forall(_.filterExpr.exists(_.startsWith("_partition_id "))))
      }
      checkAnswer(df.select("id"), (0 until rows).map(id => Row(id.toLong)))
    }
  }

  test("byPartition reads a task per ClickHouse partition, whatever the byPrimaryKey settings") {
    // nine partitions, more than three tasks per core
    withIdTable(partitions = 9) { (db, tbl) =>
      withSQLConf(
        READ_SPLIT_STRATEGY.key -> SPLIT_STRATEGY_BY_PARTITION,
        READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_FIXED.key -> "1",
        READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_BY_TARGET_ROWS.key -> "100"
      ) {
        val df = spark.table(s"$db.$tbl")
        eventuallyOnCloud {
          val parts = inputPartitions(spark.table(s"$db.$tbl"))
          assert(parts.length === 9)
          assert(parts.forall(_.filterExpr.exists(_.startsWith("_partition_id "))))
        }
        checkAnswer(df.select("id"), (0 until rows).map(id => Row(id.toLong)))
      }
    }
  }

  test("parallelismFixed can be set per read") {
    withIdTable() { (db, tbl) =>
      def df = spark.read
        .option(READ_SPLIT_STRATEGY.key, SPLIT_STRATEGY_BY_PRIMARY_KEY)
        .option(READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_FIXED.key, "5")
        .table(s"$db.$tbl")
      eventuallyOnCloud {
        val parts = inputPartitions(df)
        assert(parts.length === 5)
        assert(parts.forall(_.filterExpr.exists(_.startsWith("(`id` "))))
      }
      checkAnswer(df.select("id"), (0 until rows).map(id => Row(id.toLong)))
    }
  }

  test("an unpartitioned table is one task by default") {
    withIdTable(partitions = 1) { (db, tbl) =>
      val df = spark.table(s"$db.$tbl")
      assert(inputPartitions(df).map(_.filterExpr) === Seq(None))
      assert(rowsPerTask(df, 1) === Seq(rows))
      checkAnswer(df.select("id"), (0 until rows).map(id => Row(id.toLong)))
    }
  }

  test("byPrimaryKey with parallelismFixed of 1 is one task") {
    withIdTable(partitions = 1) { (db, tbl) =>
      withPrimaryKeySplit(READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_FIXED.key -> "1") {
        val df = spark.table(s"$db.$tbl")
        assert(inputPartitions(df).map(_.filterExpr) === Seq(None))
        assert(rowsPerTask(df, 1) === Seq(rows))
        checkAnswer(df.select("id"), (0 until rows).map(id => Row(id.toLong)))
      }
    }
  }

  test("byPrimaryKey cuts at most one task per granule, whatever parallelismFixed asks for") {
    val granules = (rows + granule - 1) / granule
    withIdTable(partitions = 1) { (db, tbl) =>
      withPrimaryKeySplit(READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_FIXED.key -> "100000") {
        eventuallyOnCloud {
          val df = spark.table(s"$db.$tbl")
          assert(inputPartitions(df).length === granules)
          val perTask = rowsPerTask(df, granules)
          assert(perTask.forall(n => n > 0 && n <= granule), perTask)
        }
        checkAnswer(spark.table(s"$db.$tbl").select("id"), (0 until rows).map(id => Row(id.toLong)))
      }
    }
  }

  test("byPrimaryKey cuts into three tasks per core by default, or into the tasks or by the rows per task set") {
    val byDefault = 3 * spark.sparkContext.defaultParallelism
    withIdTable(partitions = 9) { (db, tbl) =>
      withPrimaryKeySplit() {
        def byDefaultRead = spark.table(s"$db.$tbl")
        // 9000 rows in tasks of 500
        def bySize =
          spark.read.option(READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_BY_TARGET_ROWS.key, "500").table(s"$db.$tbl")
        // 10 tasks of 900 rows each
        def byTasks = spark.read.option(READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_FIXED.key, "10").table(s"$db.$tbl")
        eventuallyOnCloud {
          assert(inputPartitions(byDefaultRead).length === byDefault)
          assert(inputPartitions(bySize).length === 18)
          rowsPerTask(bySize, 18).foreach(n => assert(math.abs(n - 500) <= granule))
          assert(inputPartitions(byTasks).length === 10)
          rowsPerTask(byTasks, 10).foreach(n => assert(math.abs(n - 900) <= granule))
        }
        Seq(byDefaultRead, bySize, byTasks).foreach { df =>
          checkAnswer(df.select("id"), (0 until rows).map(id => Row(id.toLong)))
        }
      }
    }
  }

  test("the task split strategy is set per read in any case and must be a known one") {
    withIdTable() { (db, tbl) =>
      def df = spark.read.option(READ_SPLIT_STRATEGY.key, SPLIT_STRATEGY_BY_PRIMARY_KEY.toUpperCase).table(s"$db.$tbl")
      eventuallyOnCloud {
        val parts = inputPartitions(df)
        assert(parts.length > 1)
        assert(parts.forall(_.filterExpr.exists(_.startsWith("(`id` "))))
      }
      checkAnswer(df.select("id"), (0 until rows).map(id => Row(id.toLong)))
      val e = intercept[IllegalArgumentException] {
        inputPartitions(spark.read.option(READ_SPLIT_STRATEGY.key, "rangeSplit").table(s"$db.$tbl"))
      }
      assert(e.getMessage.contains(READ_SPLIT_STRATEGY.key))
      assert(e.getMessage.contains(SPLIT_STRATEGY_BY_PRIMARY_KEY))
    }
  }

  test("an aggregation with GROUP BY is pushed into each range") {
    withIdTable() { (db, tbl) =>
      withPrimaryKeySplit(READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_FIXED.key -> "4") {
        val sql = s"SELECT m, COUNT(*), MIN(id), MAX(id), SUM(id) FROM $db.$tbl WHERE id >= 100 GROUP BY m"
        eventuallyOnCloud(assert(inputPartitions(spark.sql(sql)).length === 4))
        val expected = (100 until rows).groupBy(_ / (rows / 3)).toSeq.map { case (m, ids) =>
          Row(m, ids.length.toLong, ids.min.toLong, ids.max.toLong, ids.map(_.toLong).sum)
        }
        checkAnswer(spark.sql(sql), expected)
      }
    }
  }

  test("an aggregation without GROUP BY is pushed into each range, also one the filter empties") {
    // a range the filter empties must not add ClickHouse's defaults (a MIN of 0) to the result
    withIdTable() { (db, tbl) =>
      withPrimaryKeySplit(READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_FIXED.key -> "4") {
        val sql = s"SELECT MIN(id), MAX(id), COUNT(*) FROM $db.$tbl WHERE m = 0 AND id >= 100"
        eventuallyOnCloud(assert(inputPartitions(spark.sql(sql)).length === 4))
        checkAnswer(spark.sql(sql), Row(100L, rows / 3 - 1L, rows / 3 - 100L))
      }
    }
  }

  test("a large table of overlapping parts is split into balanced ranges that read every row once") {
    // 10M rows in ten inserts, each across all 100 tenants and 91 days, so the parts overlap in key
    val total = 10000000L
    val inserts = 10
    val db = if (useSuiteLevelDatabase) testDatabaseName else "db_pk_split"
    val tbl = s"tbl_pk_split_large_${System.nanoTime()}"
    try {
      if (!useSuiteLevelDatabase) runClickHouseSQL(s"CREATE DATABASE IF NOT EXISTS `$db`")
      runClickHouseSQL(
        s"""CREATE TABLE `$db`.`$tbl` (tenant_id UInt32, ts DateTime('UTC'), id Int64) ENGINE = MergeTree()
           |PARTITION BY toYYYYMM(ts) ORDER BY (tenant_id, toStartOfHour(ts), id)
           |""".stripMargin
      )
      (0 until inserts).foreach { k =>
        runClickHouseSQL(
          s"""INSERT INTO `$db`.`$tbl`
             |SELECT id % 100, toDateTime('2024-01-01 00:00:00', 'UTC') + (id * 7919) % (91 * 86400), id
             |FROM (SELECT toInt64(number * $inserts + $k) AS id FROM numbers(${total / inserts}))
             |""".stripMargin
        )
      }
      syncReplicas(db, tbl)
      val week = "ts >= toDateTime('2024-02-01 00:00:00', 'UTC') AND ts < toDateTime('2024-02-08 00:00:00', 'UTC')"
      val inWeek = clickHouseLong(s"SELECT count() FROM `$db`.`$tbl` WHERE $week")
      def table = spark.table(s"`$db`.`$tbl`")
      // the rows ClickHouse holds in the range of each task of `df`, within `where`
      def rowsPerRange(df: DataFrame, where: String): Seq[Long] = inputPartitions(df).map { part =>
        clickHouseLong(s"SELECT count() FROM `$db`.`$tbl` WHERE ${part.filterExpr.get} AND ($where)")
      }

      withPrimaryKeySplit(READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_FIXED.key -> "16") {
        eventuallyOnCloud {
          val perRange = rowsPerRange(table, "1")
          assert(perRange.length === 16)
          assert(perRange.sum === total)
          perRange.foreach(n => assert(n > total / 16 / 2 && n < total / 16 * 3 / 2, perRange))
          // each task reads exactly the rows of its range
          assert(rowsPerTask(table.select("id"), 16).map(_.toLong) === perRange)
        }
        checkAnswer(
          spark.sql(s"SELECT COUNT(*), MIN(id), MAX(id), SUM(id) FROM `$db`.`$tbl`"),
          Row(total, 0L, total - 1, total * (total - 1) / 2)
        )
      }

      // a week of the 91 days, in tasks of 100k rows of the granules the filter keeps
      withPrimaryKeySplit(READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_BY_TARGET_ROWS.key -> "100000") {
        val sparkWeek = "ts >= timestamp'2024-02-01 00:00:00Z' AND ts < timestamp'2024-02-08 00:00:00Z'"
        def df = table.filter(sparkWeek).select("id")
        eventuallyOnCloud {
          val perRange = rowsPerRange(df, week)
          assert(perRange.length > 1)
          assert(perRange.sum === inWeek)
          assert(rowsPerTask(df, perRange.length).map(_.toLong) === perRange)
        }
      }
    } finally
      if (useSuiteLevelDatabase) dropTableWithRetry(db, tbl)
      else runClickHouseSQL(s"DROP TABLE IF EXISTS `$db`.`$tbl`")
  }

  /**
   * Creates a table of `rows` ids in 64-row granules, partitioned into equal parts of the ids, thirds by default, or
   * unpartitioned with 1.
   */
  private def withIdTable(partitions: Int = 3)(f: (String, String) => Unit): Unit =
    withTable(
      "db_pk_split",
      "tbl_pk_split",
      StructType(Seq(StructField("id", LongType, nullable = false), StructField("m", IntegerType, nullable = false))),
      partKeys = if (partitions > 1) Seq("m") else Nil,
      extraProperties = Map("settings.index_granularity" -> granule.toString)
    ) { (db, tbl) =>
      runClickHouseSQL(
        s"INSERT INTO `$db`.`$tbl` SELECT number, intDiv(number, ${rows / partitions}) FROM numbers($rows)"
      )
      syncReplicas(db, tbl)
      f(db, tbl)
    }

  // each Cloud query may reach another replica, and mergeTreeIndex ignores select_sequential_consistency
  private def syncReplicas(db: String, tbl: String): Unit =
    if (isCloud) runClickHouseSQL(s"SYSTEM SYNC REPLICA ON CLUSTER default `$db`.`$tbl`")

  /** The single number `sql` returns, run in ClickHouse. */
  private def clickHouseLong(sql: String): Long = {
    val row = runClickHouseSQL(s"SELECT toString(($sql)) AS v").head().getString(0)
    "\"v\":\"(-?\\d+)\"".r.findFirstMatchIn(row).map(_.group(1).toLong).getOrElse(fail(s"no number in $row"))
  }

  /** Runs `f` with reads split by `byPrimaryKey`, and with `confs`. */
  private def withPrimaryKeySplit(confs: (String, String)*)(f: => Unit): Unit =
    withSQLConf((READ_SPLIT_STRATEGY.key -> SPLIT_STRATEGY_BY_PRIMARY_KEY) +: confs: _*)(f)

  /** The rows each task of a run of `df` read, checking that `tasks` tasks ran. */
  private def rowsPerTask(df: DataFrame, tasks: Int): Seq[Int] = {
    val perTask = df.rdd.mapPartitions(it => Iterator(it.size)).collect().toSeq
    assert(perTask.length === tasks, perTask)
    perTask
  }
}
