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

import com.clickhouse.spark.{ClickHouseHelper, Utils}
import com.clickhouse.spark.client.NodeClient
import com.clickhouse.spark.read.TaskSplit.OneTask
import com.clickhouse.spark.read.TaskSplit.OneTaskReason._
import com.clickhouse.spark.read.split.partition.TablePartition
import com.clickhouse.spark.read.split.primaryindex.{
  LimitedToOneTask,
  PrimaryIndexSplitSettings,
  PrimaryKeyRangePlanner,
  TableKeyRanges
}
import com.clickhouse.spark.spec.{DistributedEngineSpec, Nodes, TableSpec}

/** Plans the split of a read on the driver, querying ClickHouse only for what its strategy needs. */
private[read] class TaskSplitPlanner(
  scanJob: ScanJobDescription,
  tableColumns: Map[String, String], // every column with its ClickHouse type
  defaultParallelism: Int // Spark's, when the read is planned
) extends ClickHouseHelper {

  private val queryTimeoutMs: Long = scanJob.readOptions.clientQueryTimeout

  // read through its engine, a Distributed table shows neither its partitions nor a primary index
  private val readThroughDistributedEngine: Boolean =
    scanJob.tableEngineSpec.isInstanceOf[DistributedEngineSpec] && !scanJob.readOptions.convertDistributedToLocal

  /** Each strategy falls back to one task on its own, never to another split, and says why. */
  def plan(): TaskSplit = scanJob.readOptions.taskSplitStrategy match {
    case TaskSplitStrategy.OneTask => OneTask(Chosen)
    case _ if scanJob.globalAggregatePushed => OneTask(GlobalAggregate)
    case TaskSplitStrategy.Partition => planPartitionSplit()
    case TaskSplitStrategy.PrimaryIndex => planPrimaryIndexSplit()
  }

  private def planPartitionSplit(): TaskSplit =
    if (readThroughDistributedEngine) OneTask(DistributedPartitions)
    else TaskSplit.byPartition(listPartitions())

  private def planPrimaryIndexSplit(): TaskSplit =
    if (scanJob.readOptions.primaryIndexSplitMaxParallelism.contains(1)) OneTask(MaxParallelismOne)
    else if (readThroughDistributedEngine) OneTask(DistributedIndex)
    else TaskSplit.byPrimaryIndex(planPrimaryKeyRanges())

  // a table a split reads, on `nodes`
  private case class SplitTable(table: TableSpec, nodes: Nodes)

  // the table itself; for a Distributed table every shard's local table
  private def splitTables: Seq[SplitTable] = scanJob.tableEngineSpec match {
    case _: DistributedEngineSpec =>
      scanJob.cluster.get.shards.toSeq.map(shard => SplitTable(scanJob.localTableSpec.get, shard))
    case _ => Seq(SplitTable(scanJob.tableSpec, scanJob.node))
  }

  // the ClickHouse partitions of every split table, listed on its first node
  private def listPartitions(): Seq[TablePartition] = splitTables.flatMap { case SplitTable(table, nodes) =>
    Utils.tryWithResource(NodeClient(nodes.nodes.head, queryTimeoutMs)) { implicit nodeClient: NodeClient =>
      queryPartitionSpec(table.database, table.name).map(TablePartition(table, nodes, _))
    }
  }

  // the key ranges of every split table, planned on its first node; a shard left with one task is not planned
  private def planPrimaryKeyRanges(): Seq[TableKeyRanges] = {
    val tables = splitTables
    val settings = PrimaryIndexSplitSettings.perTable(
      tables = tables.length,
      maxParallelism = scanJob.readOptions.primaryIndexSplitMaxParallelism,
      targetRowsPerTask = scanJob.readOptions.primaryIndexSplitTargetRowsPerTask,
      defaultParallelism = defaultParallelism
    )
    tables.map { case SplitTable(table, nodes) =>
      val ranges =
        if (settings.maxParallelism.contains(1)) Left(LimitedToOneTask)
        else Utils.tryWithResource(NodeClient(nodes.nodes.head, queryTimeoutMs)) { implicit nodeClient: NodeClient =>
          PrimaryKeyRangePlanner.plan(table, tableColumns, scanJob.filters, settings)
        }
      TableKeyRanges(table, nodes, ranges)
    }
  }
}
