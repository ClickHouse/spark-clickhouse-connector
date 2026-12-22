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

package com.clickhouse.spark.read

import com.clickhouse.spark.Log4j2CaptureHelper
import com.clickhouse.spark.base.ClickHouseServerStub
import com.clickhouse.spark.read.format.ClickHouseJsonReader
import com.clickhouse.spark.telemetry.UserAnalyticsFactory
import com.clickhouse.spark.func.StaticFunctionRegistry
import com.clickhouse.spark.ClickHouseTable
import com.clickhouse.spark.exception.{CHClientException, CHServerException}
import com.clickhouse.spark.expr.PushedFilter
import com.clickhouse.spark.read.split.TaskSplit
import com.clickhouse.spark.read.split.TaskSplit.{OneTask, OneTaskReason}
import com.clickhouse.spark.read.split.TaskSplit.OneTaskReason._
import com.clickhouse.spark.spec.{
  ClusterSpec,
  DistributedEngineSpec,
  MergeTreeEngineSpec,
  NodeSpec,
  ReplicaSpec,
  ShardSpec,
  TableEngineSpec,
  TableSpec
}
import org.apache.spark.sql.clickhouse.ClickHouseSQLConf.{
  READ_DISTRIBUTED_CONVERT_LOCAL,
  READ_DISTRIBUTED_USE_CLUSTER_NODES,
  READ_FORMAT,
  READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_BY_TARGET_ROWS,
  READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_FIXED,
  READ_SPLIT_STRATEGY,
  SPLIT_STRATEGY_BY_PARTITION,
  SPLIT_STRATEGY_BY_PRIMARY_KEY,
  SPLIT_STRATEGY_NONE
}
import org.apache.spark.sql.clickhouse.ReadOptions
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._
import com.clickhouse.spark.read.split.primarykey.NotSplittable
import org.scalatest.funsuite.AnyFunSuite

import java.time.{LocalDateTime, ZoneId}

class ClickHouseBatchScanSuite extends AnyFunSuite with Log4j2CaptureHelper {

  test("a read that falls back to one task warns about read performance, saying why") {
    // without convertLocal, byPrimaryKey has no index across the shards of a Distributed table
    val scan = batchScan(scanJob())
    val (partitions, warnings) = captureWarnings(classOf[ClickHouseBatchScan].getName)(scan.inputPartitions)
    assert(
      partitions.toSeq.map(p => (p.table.name, p.filterExpr, p.candidateNodes)) === Seq(("dist", None, catalogNode))
    )
    assert(warnings === Seq(
      "Reading db.dist as one task, which may impact read performance: " + DistributedIndex.message
    ))
  }

  // Spark runs a DataFrame's plan again as it is, also after spark.clickhouse.read.format changed
  test("a scan reads in the format it was built with") {
    val rows = under("json")(batchScan(scanJob()))
    val batches = under("arrow")(batchScan(scanJob()))
    under("arrow") {
      val partition = rows.inputPartitions.head
      assert(!rows.supportColumnarReads(partition))
      val reader = rows.createReader(partition)
      try assert(reader.isInstanceOf[ClickHouseJsonReader])
      finally reader.close()
    }
    under("json")(assert(batches.supportColumnarReads(batches.inputPartitions.head)))
  }

  // against a stub, as CI runs no ClickHouse before 26.4
  test("arrow does not read a nullable tuple from ClickHouse before 26.4, which does not send its NULLs") {
    // the queries that reading `column` sends to a server of `version`, and how the read fails: the stub sends no data
    def read(column: StructField, version: String): (Seq[String], String) =
      ClickHouseServerStub.withServer(version) { server =>
        val job = scanJob(SPLIT_STRATEGY_NONE).copy(node = server.node, readSchema = StructType(Seq(column)))
        val scan = under("arrow")(batchScan(job))
        val reader = scan.createColumnarReader(scan.inputPartitions.head)
        val error = intercept[CHClientException](reader.next()).getMessage
        // Spark ends the task of a failed read with both, and neither may send a query
        reader.currentMetricsValues
        reader.close()
        (server.queries, error)
      }

    val tuple = new StructType().add("a", IntegerType)
    val versionQuery = ClickHouseServerStub.VERSION_QUERY
    val dataQuery = "SELECT `c` FROM `db`.`dist`"
    Seq(
      StructField("c", tuple),
      StructField("c", ArrayType(tuple)),
      StructField("c", MapType(IntegerType, tuple)),
      StructField("c", new StructType().add("t", tuple), nullable = false)
    ).foreach { column =>
      val (queries, error) = read(column, "26.3.34.136")
      assert(queries === Seq(versionQuery), column)
      assert(
        error.contains("Cannot read the nullable tuples in `c` with spark.clickhouse.read.format=arrow " +
          "from ClickHouse before 26.4. This server runs 26.3.34.136,"),
        error
      )
      assert(read(column, "26.4.1.1141")._1 === Seq(versionQuery, dataQuery), column)
    }
    // the version is only asked for when it matters
    Seq(
      StructField("c", IntegerType),
      StructField("c", tuple, nullable = false),
      StructField("c", ArrayType(tuple, containsNull = false)),
      StructField("c", MapType(IntegerType, tuple, valueContainsNull = false))
    ).foreach(column => assert(read(column, "26.3.34.136")._1 === Seq(dataQuery), column))
  }

  // Spark asks a task for its metrics when it ends, also after its read failed
  test("a query that fails is sent once, in every read format") {
    Seq("json", "binary", "arrow").foreach { format =>
      ClickHouseServerStub.withServer("26.4.1.1141", failsQueries = true) { server =>
        val job = scanJob(SPLIT_STRATEGY_NONE)
          .copy(node = server.node, readSchema = new StructType().add("c", IntegerType))
        val scan = under(format)(batchScan(job))
        val partition = scan.inputPartitions.head
        val reader =
          if (scan.supportColumnarReads(partition)) scan.createColumnarReader(partition)
          else scan.createReader(partition)
        intercept[CHServerException](reader.next())
        assert(reader.currentMetricsValues.isEmpty, format)
        reader.close()
        assert(server.queries === Seq("SELECT `c` FROM `db`.`dist`"), format)
      }
    }
  }

  test("a Distributed table with more shards than tasks is read in one task per shard, not warned about") {
    // a shard left with one task is not planned, so no I/O
    val scan = batchScan(scanJob(shards = 4, tasks = Some(2)))
    val (partitions, warnings) = captureWarnings(classOf[ClickHouseBatchScan].getName)(scan.inputPartitions)
    assert(partitions.toSeq.map(p => (p.table.name, p.filterExpr)) === Seq.fill(4)(("local", None)))
    assert(partitions.toSeq.map(_.candidateNodes.nodes.head.host) === (1 to 4).map(n => s"10.0.0.$n"))
    assert(warnings.isEmpty)
    // neither setting set: three tasks per core of the default parallelism of 2, six for eight shards
    val byDefault = batchScan(scanJob(shards = 8, tasks = None)).inputPartitions
    assert(byDefault.toSeq.map(p => (p.table.name, p.filterExpr)) === Seq.fill(8)(("local", None)))
  }

  test("a read set to both parallelismFixed and parallelismByTargetRows fails, naming both settings") {
    val error = intercept[CHClientException](batchScan(scanJob(tasks = Some(4), rowsPerTask = Some(1000))).taskSplit)
    assert(error.getMessage.contains(
      s"Set either ${READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_FIXED.key} or ${READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_BY_TARGET_ROWS.key}, not both"
    ))
  }

  test("a one task read that was asked for is not warned about") {
    Seq(
      scanJob(strategy = SPLIT_STRATEGY_NONE),
      scanJob(tasks = Some(1))
    ).foreach { job =>
      val (partitions, warnings) =
        captureWarnings(classOf[ClickHouseBatchScan].getName)(batchScan(job).inputPartitions)
      assert(partitions.length === 1 && warnings.isEmpty)
    }
  }

  test("a read that needs no split is one task for its strategy's reason, without querying ClickHouse") {
    def split(job: ScanJobDescription): TaskSplit = batchScan(job).taskSplit
    // the Distributed table through its engine, on the catalog node
    def throughEngine(reason: OneTaskReason): TaskSplit = OneTask(reason, tableSpec(), catalogNode)

    assert(split(scanJob(strategy = SPLIT_STRATEGY_NONE)) === throughEngine(Chosen))
    assert(split(scanJob(strategy = SPLIT_STRATEGY_NONE, tasks = Some(1))) === throughEngine(Chosen))

    // tasks 1 is one task under byPrimaryKey only
    assert(split(scanJob(tasks = Some(1))) === throughEngine(TasksOne))
    assert(split(scanJob(shards = 2, tasks = Some(1))) === throughEngine(TasksOne))
    assert(
      split(scanJob(strategy = SPLIT_STRATEGY_BY_PARTITION, tasks = Some(1))) === throughEngine(DistributedPartitions)
    )

    // a Distributed table without convertLocal
    assert(split(scanJob()) === throughEngine(DistributedIndex))
    assert(split(scanJob(strategy = SPLIT_STRATEGY_BY_PARTITION)) === throughEngine(DistributedPartitions))
  }

  test("a Distributed table whose shards or local table can't be resolved is read in one task, not failed") {
    Seq(
      scanJob(shards = 2).copy(cluster = None),
      scanJob(shards = 2).copy(localTableSpec = None),
      scanJob(shards = 2).copy(cluster = Some(ClusterSpec("single", Array.empty))),
      scanJob(shards = 2).copy(cluster = Some(ClusterSpec("single", Array(ShardSpec(1, 1, Array.empty)))))
    ).foreach { job =>
      batchScan(job).taskSplit match {
        case OneTask(NoKeyRanges(NotSplittable(reason, Some(_))), table, node) =>
          assert(reason === "planning the primary key ranges failed")
          assert((table, node) === (tableSpec(), catalogNode))
        case other => fail(s"Not one task through the engine: $other")
      }
    }
  }

  test("a read option setting useClusterNodes on a Distributed table read through its engine fails") {
    Seq(SPLIT_STRATEGY_NONE, SPLIT_STRATEGY_BY_PARTITION, SPLIT_STRATEGY_BY_PRIMARY_KEY).foreach { strategy =>
      val error = intercept[IllegalArgumentException](batchScan(scanJob(strategy, useClusterNodes = true)).taskSplit)
      assert(error.getMessage.contains(s"`${READ_DISTRIBUTED_USE_CLUSTER_NODES.key}` is not support yet."), strategy)
    }
    // read by shard, the cluster's nodes are read anyway
    val byShard = batchScan(scanJob(shards = 4, tasks = Some(2), useClusterNodes = true)).inputPartitions
    assert(byShard.length === 4)
  }

  test("the WHERE clause joins the task's filter and the pushed filters, and is left out without any") {
    val filters = Seq(PushedFilter.Compare("id", PushedFilter.Op.Gt, "1"), PushedFilter.Other("a OR b", Set("a", "b")))
    val filtered = scanJob().copy(filters = filters)
    assert(filtered.whereClause(Some("p = 1")) === "WHERE (p = 1) AND (`id` > 1) AND (a OR b)")
    assert(filtered.whereClause(None) === "WHERE (`id` > 1) AND (a OR b)")
    assert(scanJob().whereClause(Some("p = 1")) === "WHERE (p = 1)")
    assert(scanJob().whereClause(None) === "")
  }

  test("table identity ignores volatile runtime statistics") {
    def table(rows: Option[Long]): ClickHouseTable =
      clickHouseTable(spec = tableSpec().copy(total_rows = rows, total_bytes = rows, lifetime_rows = rows))
    // two loads either side of a write must stay equal, or plan reuse breaks
    assert(table(Some(0L)) === table(Some(2L)))
    assert(table(Some(0L)).hashCode === table(Some(2L)).hashCode)
    assert(table(None) === table(Some(2L)))
  }

  test("table identity ignores replica-local metadata") {
    // replica-local: whichever replica served the load
    def table(suffix: String): ClickHouseTable = clickHouseTable(spec =
      tableSpec().copy(
        data_paths = List(s"store/$suffix"),
        metadata_path = s"metadata/$suffix",
        metadata_modification_time = LocalDateTime.of(2026, 1, 1, 0, 0).plusSeconds(suffix.length.toLong)
      )
    )
    assert(table("a") === table("bb"))
    assert(table("a").hashCode === table("bb").hashCode)
  }

  test("table identity holds across separately built cluster specs") {
    // a catalog is built per getTable, so two loads carry different ClusterSpec instances
    def cluster(): ClusterSpec =
      ClusterSpec("single", Array(ShardSpec(1, 1, Array(ReplicaSpec(1, NodeSpec("127.0.0.1"))))))
    assert(cluster() === cluster())
    assert(cluster().hashCode === cluster().hashCode)

    // queryClusterSpecs groups an unordered `system.clusters` result, so array order is not stable
    val r1 = ReplicaSpec(1, NodeSpec("10.0.0.1"))
    val r2 = ReplicaSpec(2, NodeSpec("10.0.0.2"))
    val shard1 = (replicas: Array[ReplicaSpec]) => ShardSpec(1, 1, replicas)
    val shard2 = ShardSpec(2, 1, Array(ReplicaSpec(1, NodeSpec("10.0.0.3"))))
    val a = ClusterSpec("c", Array(shard1(Array(r1, r2)), shard2))
    val b = ClusterSpec("c", Array(shard2, shard1(Array(r2, r1))))
    assert(a === b)
    assert(a.hashCode === b.hashCode)
    // a genuinely different topology must still differ: same hosts, swapped replica numbers
    val swapped = ClusterSpec(
      "c",
      Array(shard1(Array(ReplicaSpec(1, NodeSpec("10.0.0.2")), ReplicaSpec(2, NodeSpec("10.0.0.1")))), shard2)
    )
    assert(a !== swapped)

    def table(): ClickHouseTable = clickHouseTable(
      cluster = Some(cluster()),
      engineSpec = DistributedEngineSpec(
        engine_clause = "Distributed('single', 'db', 'local')",
        cluster = "single",
        local_db = "db",
        local_table = "local"
      )
    )
    assert(table() === table())
    assert(table().hashCode === table().hashCode)
  }

  test("table identity still distinguishes different tables") {
    assert(clickHouseTable(spec = tableSpec().copy(name = "other")) !== clickHouseTable())
    assert(clickHouseTable(spec = tableSpec().copy(uuid = "other")) !== clickHouseTable())
    assert(clickHouseTable(spec = tableSpec().copy(database = "other")) !== clickHouseTable())
    assert(clickHouseTable(node = NodeSpec("10.0.0.1")) !== clickHouseTable())
  }

  private def clickHouseTable(
    node: NodeSpec = NodeSpec("127.0.0.1"),
    cluster: Option[ClusterSpec] = None,
    spec: TableSpec = tableSpec(),
    engineSpec: TableEngineSpec = MergeTreeEngineSpec(engine_clause = "MergeTree")
  ): ClickHouseTable = ClickHouseTable(
    node = node,
    cluster = cluster,
    tz = ZoneId.of("UTC"),
    spec = spec,
    engineSpec = engineSpec,
    functionRegistry = StaticFunctionRegistry
  )

  private def tableSpec(): TableSpec = TableSpec(
    database = "db",
    name = "dist",
    uuid = "",
    engine = "Distributed",
    is_temporary = false,
    data_paths = Nil,
    metadata_path = "",
    metadata_modification_time = LocalDateTime.of(2026, 1, 1, 0, 0),
    dependencies_database = Nil,
    dependencies_table = Nil,
    create_table_query = "",
    engine_full = "Distributed('single', 'db', 'local')",
    partition_key = "",
    sorting_key = "",
    primary_key = "",
    sampling_key = "",
    storage_policy = "",
    total_rows = None,
    total_bytes = None,
    lifetime_rows = None,
    lifetime_bytes = None
  )

  private val catalogNode = NodeSpec("127.0.0.1")

  private def under[T](format: String)(run: => T): T = {
    val conf = new SQLConf
    conf.setConfString(READ_FORMAT.key, format)
    SQLConf.withExistingConf(conf)(run)
  }

  private def batchScan(job: ScanJobDescription): ClickHouseBatchScan =
    new ClickHouseBatchScan(job, UserAnalyticsFactory.createCapture(), tableColumns = Map.empty, defaultParallelism = 2)

  // a Distributed table scan without convertDistributedToLocal plans its one task without any I/O; given `shards`,
  // it is read by shard with convertDistributedToLocal
  private def scanJob(
    strategy: String = SPLIT_STRATEGY_BY_PRIMARY_KEY,
    shards: Int = 0,
    tasks: Option[Int] = Some(4),
    rowsPerTask: Option[Long] = None,
    useClusterNodes: Boolean = false
  ): ScanJobDescription = {
    val readOptions = new java.util.HashMap[String, String]()
    readOptions.put(READ_DISTRIBUTED_CONVERT_LOCAL.key, (shards > 0).toString)
    readOptions.put(READ_DISTRIBUTED_USE_CLUSTER_NODES.key, useClusterNodes.toString)
    readOptions.put(READ_SPLIT_STRATEGY.key, strategy)
    tasks.foreach(n => readOptions.put(READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_FIXED.key, n.toString))
    rowsPerTask.foreach(n => readOptions.put(READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_BY_TARGET_ROWS.key, n.toString))
    ScanJobDescription(
      node = catalogNode,
      tz = ZoneId.of("UTC"),
      tableSpec = tableSpec(),
      tableEngineSpec = DistributedEngineSpec(
        engine_clause = "Distributed('single', 'db', 'local')",
        cluster = "single",
        local_db = "db",
        local_table = "local"
      ),
      cluster = if (shards == 0) None
      else Some(ClusterSpec(
        "single",
        (1 to shards).map(n => ShardSpec(n, 1, Array(ReplicaSpec(1, NodeSpec(s"10.0.0.$n"))))).toArray
      )),
      localTableSpec = if (shards == 0) None else Some(tableSpec().copy(name = "local", engine = "MergeTree")),
      localTableEngineSpec = None,
      readOptions = new ReadOptions(readOptions),
      functionRegistry = StaticFunctionRegistry
    )
  }
}
