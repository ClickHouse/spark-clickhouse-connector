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
import com.clickhouse.spark.exception.CHClientException
import com.clickhouse.spark.read.split.{TaskSplit, TaskSplitStrategy}
import com.clickhouse.spark.read.split.TaskSplit.{OneTask, OneTaskReason}
import com.clickhouse.spark.read.split.TaskSplit.OneTaskReason._
import com.clickhouse.spark.read.split.partition.TablePartition
import com.clickhouse.spark.read.split.primarykey.{
  LimitedToOneTask,
  NotSplittable,
  PrimaryKeyRangePlanner,
  PrimaryKeySplitSettings,
  TableKeyRanges
}
import com.clickhouse.spark.read.split.primarykey.PrimaryKeySplitSettings.{RowsPerTask, Tasks}
import com.clickhouse.spark.spec.{DistributedEngineSpec, Nodes, TableSpec}
import org.apache.spark.sql.clickhouse.ClickHouseSQLConf.{
  READ_DISTRIBUTED_USE_CLUSTER_NODES,
  READ_SETTINGS,
  READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_BY_TARGET_ROWS,
  READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_FIXED
}

import scala.util.control.NonFatal

/** Plans the split of a read on the driver, querying ClickHouse only for what its strategy needs. */
private[read] class TaskSplitPlanner(
  scanJob: ScanJobDescription,
  tableColumns: Map[String, String], // every column of the table read, with its ClickHouse type
  defaultParallelism: Int // Spark's, when the read is planned
) extends ClickHouseHelper {

  private val queryTimeoutMs: Long = scanJob.readOptions.clientQueryTimeout

  // the server settings the user set, passed through to every task's query; read as ClickHouseScanQuery reads them
  private val serverPassthroughSettings: Option[String] = conf.getConf(READ_SETTINGS)

  // read through its engine, a Distributed table shows neither its partitions nor a primary index
  private val readThroughDistributedEngine: Boolean =
    scanJob.tableEngineSpec.isInstanceOf[DistributedEngineSpec] && !scanJob.readOptions.convertDistributedToLocal

  /** Each strategy falls back to one task on its own, never to another split, and says why. */
  def plan(): TaskSplit = {
    // unsupported: true fails the conf's own check when read, and this throw should that check go
    if (readThroughDistributedEngine && scanJob.readOptions.useClusterNodesForDistributed)
      throw CHClientException(s"${READ_DISTRIBUTED_USE_CLUSTER_NODES.key} is not supported yet.")
    scanJob.readOptions.taskSplitStrategy match {
      case TaskSplitStrategy.NoSplit => wholeTableTask(Chosen)
      case TaskSplitStrategy.ByPartition => planPartitionSplit()
      case TaskSplitStrategy.ByPrimaryKey => planPrimaryKeySplit()
    }
  }

  private def planPartitionSplit(): TaskSplit =
    if (readThroughDistributedEngine) wholeTableTask(DistributedPartitions)
    else TaskSplit.byPartition(listPartitions())

  private def planPrimaryKeySplit(): TaskSplit = {
    val settings = primaryKeySplitSettings
    if (settings == Tasks(1)) wholeTableTask(TasksOne)
    else if (readThroughDistributedEngine) wholeTableTask(DistributedIndex)
    else
      // the shards and their nodes are looked up here, outside the planner's own catch
      try TaskSplit.byPrimaryKey(planPrimaryKeyRanges(settings))
      catch {
        case NonFatal(e) =>
          OneTask(
            NoKeyRanges(NotSplittable("planning the primary key ranges failed", Some(e))),
            scanJob.tableSpec,
            scanJob.node
          )
      }
  }

  // the table as it is, a Distributed table through its engine
  private def wholeTableTask(reason: OneTaskReason): TaskSplit = OneTask(reason, scanJob.tableSpec, scanJob.node)

  // the size the read is set to, by tasks or by rows per task, but not both; neither set is the default tasks
  private def primaryKeySplitSettings: PrimaryKeySplitSettings =
    (scanJob.readOptions.byPrimaryKeyParallelismFixed, scanJob.readOptions.byPrimaryKeyParallelismByTargetRows) match {
      case (Some(_), Some(_)) => throw CHClientException(
          s"Set either ${READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_FIXED.key} or ${READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_BY_TARGET_ROWS.key}, not both"
        )
      case (Some(tasks), None) =>
        logSizing(s"${READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_FIXED.key} asks for $tasks tasks")
        Tasks(tasks)
      case (None, Some(rowsPerTask)) =>
        logSizing(s"${READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_BY_TARGET_ROWS.key} asks for $rowsPerTask rows per task")
        RowsPerTask(rowsPerTask)
      case (None, None) =>
        val settings = PrimaryKeySplitSettings.default(defaultParallelism)
        logSizing(
          s"the default asks for ${settings.tasks} tasks, from Spark's default parallelism of $defaultParallelism"
        )
        settings
    }

  private def logSizing(sizing: String): Unit =
    log.info(s"Sizing the primary key split of ${scanJob.tableSpec.database}.${scanJob.tableSpec.name}: $sizing")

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
      // strict: on Scala 2.12 the listing streams from the response, which closes with the client
      val listed = queryPartitionSpec(table.database, table.name).toList
      TablePartition.plan(table, nodes, listed, byId = scanJob.readOptions.splitByPartitionId)
    }
  }

  // the key ranges of every split table, planned on its first node; a shard left with one task is not planned
  private def planPrimaryKeyRanges(read: PrimaryKeySplitSettings): Seq[TableKeyRanges] = {
    val tables = splitTables
    val splitSettings = PrimaryKeySplitSettings.perTable(read, tables.length)
    tables.map { case SplitTable(table, nodes) =>
      val ranges =
        if (splitSettings == Tasks(1)) Left(LimitedToOneTask)
        else Utils.tryWithResource(NodeClient(nodes.nodes.head, queryTimeoutMs)) { implicit nodeClient: NodeClient =>
          columnsOf(table).flatMap(
            PrimaryKeyRangePlanner.plan(table, _, scanJob.filters, splitSettings, serverPassthroughSettings)
          )
        }
      TableKeyRanges(table, nodes, ranges)
    }
  }

  // the columns of a split table: a shard's local table has its own, read on the shard as no other table tells them
  private def columnsOf(table: TableSpec)(implicit
    nodeClient: NodeClient
  ): Either[NotSplittable, Map[String, String]] =
    scanJob.tableEngineSpec match {
      case _: DistributedEngineSpec =>
        try Right(queryTableColumns(table.database, table.name).toMap)
        catch {
          case NonFatal(e) => Left(NotSplittable("reading the columns of the shard's local table failed", Some(e)))
        }
      case _ => Right(tableColumns)
    }
}
