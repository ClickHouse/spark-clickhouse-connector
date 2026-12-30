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

package org.apache.spark.sql.clickhouse.cluster

import com.clickhouse.spark.read.ClickHouseBatchScan
import com.clickhouse.spark.spec.ShardSpec
import org.apache.spark.sql.clickhouse.ClickHouseSQLConf.{
  READ_DISTRIBUTED_CONVERT_LOCAL,
  READ_FORMAT,
  READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_BY_TARGET_ROWS,
  READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_FIXED,
  READ_SPLIT_STRATEGY
}
import org.apache.spark.sql.clickhouse.ClickHouseSQLConf.{SPLIT_STRATEGY_BY_PRIMARY_KEY, SPLIT_STRATEGY_NONE}
import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec

class ClickHouseClusterReadSuite extends SparkClickHouseClusterTest {

  test("clickhouse metadata column - distributed table") {
    withSimpleDistTable("single_replica", "db_w", "t_dist", true) { (_, db, tbl_dist, _) =>
      assert(READ_DISTRIBUTED_CONVERT_LOCAL.defaultValueString == "true")

      withSQLConf(READ_DISTRIBUTED_CONVERT_LOCAL.key -> "true") {
        // `_shard_num` is dedicated for Distributed table
        val cause = intercept[AnalysisException] {
          spark.sql(s"SELECT y, _shard_num FROM $db.$tbl_dist")
        }
        assert(cause.message.contains("`_shard_num` cannot be resolved"))
      }

      Seq("json", "binary", "arrow").foreach { format =>
        withSQLConf(READ_DISTRIBUTED_CONVERT_LOCAL.key -> "false", READ_FORMAT.key -> format) {
          checkAnswer(
            spark.sql(s"SELECT y, _shard_num FROM $db.$tbl_dist"),
            Seq(
              Row(2021, 2),
              Row(2022, 3),
              Row(2023, 4),
              Row(2024, 1)
            )
          )
        }
      }
    }
  }

  test("push down aggregation - distributed table") {
    withSimpleDistTable("single_replica", "db_agg_col", "t_dist", true) { (_, db, tbl_dist, _) =>
      checkAnswer(
        spark.sql(s"SELECT COUNT(id) FROM $db.$tbl_dist"),
        Seq(Row(4))
      )

      checkAnswer(
        spark.sql(s"SELECT MIN(id) FROM $db.$tbl_dist"),
        Seq(Row(1))
      )

      checkAnswer(
        spark.sql(s"SELECT MAX(id) FROM $db.$tbl_dist"),
        Seq(Row(4))
      )

      checkAnswer(
        spark.sql(s"SELECT m, COUNT(DISTINCT id) FROM $db.$tbl_dist GROUP BY m"),
        Seq(
          Row(1, 1),
          Row(2, 1),
          Row(3, 1),
          Row(4, 1)
        )
      )

      checkAnswer(
        spark.sql(s"SELECT m, SUM(DISTINCT id) FROM $db.$tbl_dist GROUP BY m"),
        Seq(
          Row(1, 1),
          Row(2, 2),
          Row(3, 3),
          Row(4, 4)
        )
      )
    }
  }

  test("push down aggregation - distributed table with cluster macros") {
    withSimpleDistTableUsingMacro("{cluster}", "single_replica", "db_agg_col", "t_dist", true) { (_, db, tbl_dist, _) =>
      checkAnswer(
        spark.sql(s"SELECT COUNT(id) FROM $db.$tbl_dist"),
        Seq(Row(4))
      )

      checkAnswer(
        spark.sql(s"SELECT MIN(id) FROM $db.$tbl_dist"),
        Seq(Row(1))
      )

      checkAnswer(
        spark.sql(s"SELECT MAX(id) FROM $db.$tbl_dist"),
        Seq(Row(4))
      )

      checkAnswer(
        spark.sql(s"SELECT m, COUNT(DISTINCT id) FROM $db.$tbl_dist GROUP BY m"),
        Seq(
          Row(1, 1),
          Row(2, 1),
          Row(3, 1),
          Row(4, 1)
        )
      )

      checkAnswer(
        spark.sql(s"SELECT m, SUM(DISTINCT id) FROM $db.$tbl_dist GROUP BY m"),
        Seq(
          Row(1, 1),
          Row(2, 2),
          Row(3, 3),
          Row(4, 4)
        )
      )
    }
  }

  test("a distributed table is split shard by shard with convertLocal, and read in one task without") {
    withSimpleDistTable("single_replica", "db_one_task", "t_dist", true) { (_, db, tbl_dist, tbl_local) =>
      // convertLocal is on; byPartition, the default, reads one task per shard and partition of the local table
      val parts = inputPartitions(spark.table(s"$db.$tbl_dist"))
      assert(parts.length > 1 && parts.forall(_.table.name == tbl_local))
      checkAnswer(spark.table(s"$db.$tbl_dist").select("id"), Seq(Row(1L), Row(2L), Row(3L), Row(4L)))

      // without it the partitions can't be listed through the engine, and the read is one task
      withSQLConf(READ_DISTRIBUTED_CONVERT_LOCAL.key -> "false") {
        assert(inputPartitions(spark.table(s"$db.$tbl_dist")).map(_.table.name) === Seq(tbl_dist))
      }

      withSQLConf(READ_SPLIT_STRATEGY.key -> SPLIT_STRATEGY_BY_PRIMARY_KEY) {
        // a shard holds one row, too few to cut, so byPrimaryKey reads it in a task
        val byShard = inputPartitions(spark.table(s"$db.$tbl_dist"))
        assert(byShard.length === 4 && byShard.forall(p => p.table.name == tbl_local && p.filterExpr.isEmpty))
        checkAnswer(spark.table(s"$db.$tbl_dist").select("id"), Seq(Row(1L), Row(2L), Row(3L), Row(4L)))

        // without convertLocal there is no index across shards, and the read is one task through the engine
        withSQLConf(READ_DISTRIBUTED_CONVERT_LOCAL.key -> "false") {
          assert(inputPartitions(spark.table(s"$db.$tbl_dist")).map(_.table.name) === Seq(tbl_dist))
        }
      }

      withSQLConf(READ_SPLIT_STRATEGY.key -> SPLIT_STRATEGY_NONE) {
        val df = spark.table(s"$db.$tbl_dist")
        assert(inputPartitions(df).map(_.table.name) === Seq(tbl_dist))
        checkAnswer(df.select("id"), Seq(Row(1L), Row(2L), Row(3L), Row(4L)))
      }
    }
  }

  test("byPrimaryKey cuts every shard's local table into ranges of its primary key") {
    val (rows, granule) = (8000, 64)
    autoCleanupDistTable("single_replica", "db_key_split", "t_dist") { (cluster, db, tbl_dist, tbl_local) =>
      runClickHouseSQL(
        s"""CREATE TABLE $db.$tbl_local ON CLUSTER '$cluster' (id Int64)
           |ENGINE = MergeTree() ORDER BY id SETTINGS index_granularity = $granule
           |""".stripMargin
      )
      runClickHouseSQL(
        s"""CREATE TABLE $db.$tbl_dist ON CLUSTER '$cluster' (id Int64)
           |ENGINE = Distributed('$cluster', '$db', '$tbl_local', id)
           |""".stripMargin
      )
      runClickHouseSQL(
        s"INSERT INTO $db.$tbl_dist SETTINGS insert_distributed_sync = 1 SELECT number FROM numbers($rows)"
      )
      withSQLConf(READ_SPLIT_STRATEGY.key -> SPLIT_STRATEGY_BY_PRIMARY_KEY) {
        // every shard is cut by its own rows: 2000 in tasks of 500
        withSQLConf(READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_BY_TARGET_ROWS.key -> "500") {
          val bySize = inputPartitions(spark.table(s"$db.$tbl_dist"))
          assert(bySize.length === 16)
          assert(bySize.groupBy(_.candidateNodes.nodes.head).values.forall(_.length == 4))
        }
        // 4 shards share 8 tasks: 2 key ranges of its local table each
        withSQLConf(READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_FIXED.key -> "8") {
          val df = spark.table(s"$db.$tbl_dist")
          val parts = inputPartitions(df)
          assert(parts.length === 8)
          assert(parts.forall(p => p.table.name == tbl_local && p.filterExpr.exists(_.startsWith("(`id` "))))
          assert(parts.groupBy(_.candidateNodes.nodes.head).values.forall(_.length == 2))
          df.rdd.mapPartitions(it => Iterator(it.size)).collect()
            .foreach(n => assert(math.abs(n - rows / 8) <= granule))
          checkAnswer(df, (0 until rows).map(id => Row(id.toLong)))
        }
      }
    }
  }

  test("byPrimaryKey cuts a shard's local table on a key column the Distributed table does not list") {
    val (rows, granule) = (8000, 64)
    autoCleanupDistTable("single_replica", "db_key_split_local", "t_dist") { (cluster, db, tbl_dist, tbl_local) =>
      // `bucket` is a column of the local table alone: a shard is planned with its local table's columns
      runClickHouseSQL(
        s"""CREATE TABLE $db.$tbl_local ON CLUSTER '$cluster' (id Int64, bucket UInt32 DEFAULT id % 16)
           |ENGINE = MergeTree() ORDER BY (bucket, id) SETTINGS index_granularity = $granule
           |""".stripMargin
      )
      runClickHouseSQL(
        s"""CREATE TABLE $db.$tbl_dist ON CLUSTER '$cluster' (id Int64)
           |ENGINE = Distributed('$cluster', '$db', '$tbl_local', id)
           |""".stripMargin
      )
      runClickHouseSQL(
        s"INSERT INTO $db.$tbl_dist SETTINGS insert_distributed_sync = 1 SELECT number FROM numbers($rows)"
      )
      withSQLConf(
        READ_SPLIT_STRATEGY.key -> SPLIT_STRATEGY_BY_PRIMARY_KEY,
        READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_FIXED.key -> "8"
      ) {
        // 4 shards share 8 tasks: 2 key ranges of its local table each
        val df = spark.table(s"$db.$tbl_dist")
        val parts = inputPartitions(df)
        assert(parts.length === 8)
        assert(parts.forall(p => p.table.name == tbl_local && p.filterExpr.exists(_.startsWith("(`bucket` "))))
        assert(parts.groupBy(_.candidateNodes.nodes.head).values.forall(_.length == 2))
        checkAnswer(df, (0 until rows).map(id => Row(id.toLong)))
      }
    }
  }

  test("runtime filter - distributed table") {
    withSimpleDistTable("single_replica", "runtime_db", "runtime_tbl", true) { (_, db, tbl_dist, _) =>
      spark.sql("set spark.clickhouse.read.runtimeFilter.enabled=false")
      checkAnswer(
        spark.sql(s"SELECT id FROM $db.$tbl_dist " +
          s"WHERE id IN (" +
          s"  SELECT id FROM $db.$tbl_dist " +
          s"  WHERE DATE_FORMAT(create_time, 'yyyy-MM-dd') between '2021-01-01' and '2022-01-01'" +
          s")"),
        Row(1)
      )

      spark.sql("set spark.clickhouse.read.runtimeFilter.enabled=true")
      val df = spark.sql(s"SELECT id FROM $db.$tbl_dist " +
        s"WHERE id IN (" +
        s"  SELECT id FROM $db.$tbl_dist " +
        s"  WHERE DATE_FORMAT(create_time, 'yyyy-MM-dd') between '2021-01-01' and '2022-01-01'" +
        s")")
      checkAnswer(df, Row(1))
      val runtimeFilterExists = df.queryExecution.sparkPlan.exists {
        case BatchScanExec(_, _, runtimeFilters, _, _, table, _, _, _)
            if table.name() == TableIdentifier(tbl_dist, Some(db)).quotedString
              && runtimeFilters.nonEmpty => true
        case _ => false
      }
      assert(runtimeFilterExists)
    }
  }

  test("convertLocal read plans per-shard partition id ranges and reads partitions created after planning") {
    withSimpleDistTable("single_replica", "db_part_range", "t_dist", true) { (_, db, tbl_dist, _) =>
      def insert(rows: String): Unit = runClickHouseSQL(
        s"INSERT INTO $db.$tbl_dist (create_time, y, m, id, value) SETTINGS distributed_foreground_insert = 1 " +
          s"VALUES $rows"
      )
      // y=2021 is routed to shard 2 (see the metadata column test), which already holds m=1
      insert("('2021-05-05 00:00:00', 2021, 5, 5, '5'), ('2021-06-06 00:00:00', 2021, 6, 6, '6')")

      withSQLConf(READ_DISTRIBUTED_CONVERT_LOCAL.key -> "true") {
        val df = spark.sql(s"SELECT id FROM $db.$tbl_dist")
        val planned = df.queryExecution.sparkPlan.collectFirst { case s: BatchScanExec => s.scan }
          .getOrElse(fail(s"no ClickHouse scan in ${df.queryExecution.sparkPlan}"))
          .asInstanceOf[ClickHouseBatchScan]
          .inputPartitions
          .toSeq
        val byShard = planned.groupBy(_.candidateNodes.asInstanceOf[ShardSpec].num)
        assert(planned.length === 6)
        assert(byShard.keySet === Set(1, 2, 3, 4))
        assert(byShard(2).map(_.filterExpr) === Seq(
          Some("_partition_id < '5'"),
          Some("_partition_id >= '5' AND _partition_id < '6'"),
          Some("_partition_id >= '6'")
        ))
        // a shard with one partition reads its whole local table
        Seq(1, 3, 4).foreach(shard => assert(byShard(shard).map(_.filterExpr) === Seq(None)))

        // after planning: a new partition between listed ids on shard 2, and one on single-partition shard 3
        insert("('2021-03-03 00:00:00', 2021, 3, 7, '7'), ('2022-07-07 00:00:00', 2022, 7, 8, '8')")
        // collect the same Dataset: a new one would list system.parts again
        assert(df.collect().map(_.getLong(0)).sorted.toSeq === (1L to 8L).toList)
      }
    }
  }

  test("a distributed table of one shard is read from its local table on the shard when the split leaves one task") {
    autoCleanupDistTable("single_shard", "db_one_shard", "t_dist") { (cluster, db, tbl_dist, tbl_local) =>
      runClickHouseSQL(s"CREATE TABLE $db.$tbl_local ON CLUSTER $cluster (id Int64) ENGINE = MergeTree() ORDER BY id")
      runClickHouseSQL(
        s"CREATE TABLE $db.$tbl_dist ON CLUSTER $cluster AS $db.$tbl_local " +
          s"ENGINE = Distributed('$cluster', '$db', '$tbl_local')"
      )
      runClickHouseSQL(
        s"INSERT INTO $db.$tbl_dist (id) SETTINGS distributed_foreground_insert = 1 VALUES (0), (1), (2), (3)"
      )
      def df = spark.table(s"$db.$tbl_dist")
      // the table each task reads, its filter, and its nodes: the shard's two replicas, or the catalog node
      def tasks = inputPartitions(df).map(p => (p.table.name, p.filterExpr, p.candidateNodes.nodes.length))
      val rows = (0L until 4L).map(Row(_))

      // byPartition, the default: the unpartitioned local table lists one partition
      assert(tasks === Seq((tbl_local, None, 2)))
      checkAnswer(df, rows)

      // byPrimaryKey: the four rows fit one task
      withSQLConf(READ_SPLIT_STRATEGY.key -> SPLIT_STRATEGY_BY_PRIMARY_KEY) {
        assert(tasks === Seq((tbl_local, None, 2)))
        checkAnswer(df, rows)
      }

      // none reads the table through the Distributed engine, on the catalog node
      withSQLConf(READ_SPLIT_STRATEGY.key -> SPLIT_STRATEGY_NONE) {
        assert(tasks === Seq((tbl_dist, None, 1)))
        checkAnswer(df, rows)
      }
    }
  }
}
