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

import com.clickhouse.spark.read.split.partition.TablePartition
import com.clickhouse.spark.read.split.primarykey.{FitsOneTask, LimitedToOneTask, NotSplittable, TableKeyRanges}
import com.clickhouse.spark.spec.{Nodes, TableSpec}
import org.apache.spark.sql.clickhouse.ClickHouseSQLConf._

/** How a read is split into tasks. Every task's table, nodes and filter follow from it alone. */
sealed trait TaskSplit

object TaskSplit {

  /**
   * The whole table in one task, `table` on `nodes`: a Distributed table through its engine, or the local table of its
   * one shard.
   */
  case class OneTask(reason: OneTaskReason, table: TableSpec, nodes: Nodes) extends TaskSplit

  /** One task per ClickHouse partition; of every shard's local table for a Distributed table. */
  case class PartitionSplit(partitions: Seq[TablePartition]) extends TaskSplit

  /**
   * One task per range of the primary key; of every shard's local table for a Distributed table, a shard that can't
   * be split being one task.
   */
  case class PrimaryKeySplit(tableKeyRanges: Seq[TableKeyRanges]) extends TaskSplit

  /** Why a read is one task. */
  sealed trait OneTaskReason {
    def message: String
  }

  object OneTaskReason {

    /** One task is what the read asks for or needs. */
    sealed abstract class Intended(val message: String) extends OneTaskReason

    /** The configured split does not apply to the read, which may impact read performance. */
    sealed abstract class Fallback(val message: String) extends OneTaskReason

    case object Chosen extends Intended(s"${READ_SPLIT_STRATEGY.key} is $SPLIT_STRATEGY_NONE")
    case object TasksOne extends Intended(s"${READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_FIXED.key} is 1")
    case object RowsFitOneTask extends Intended("the primary index sizes the rows read to one task")
    case object DistributedPartitions extends Fallback(
          "the partitions of a Distributed table can't be listed through its engine; " +
            s"${READ_DISTRIBUTED_CONVERT_LOCAL.key} reads it by shard and partition"
        )
    case object DistributedIndex extends Fallback(
          "a Distributed table has no primary index across shards; " +
            s"${READ_DISTRIBUTED_CONVERT_LOCAL.key} reads it by shard and key range"
        )
    case object SinglePartition extends Fallback("system.parts lists at most one partition")
    case class NoKeyRanges(why: NotSplittable) extends Fallback(why.reason)
  }

  import OneTaskReason._

  /** One task per listed partition, or one task on the table of the only one listed. */
  def byPartition(partitions: Seq[TablePartition]): TaskSplit = partitions match {
    case Seq(only) => OneTask(SinglePartition, only.table, only.nodes)
    case _ => PartitionSplit(partitions)
  }

  /**
   * One task per key range of every table in `tableKeyRanges`: the table read, or every shard's local table for a
   * Distributed table. One task on the only table when it can't be split or fits one task.
   */
  def byPrimaryKey(tableKeyRanges: Seq[TableKeyRanges]): TaskSplit = tableKeyRanges match {
    case Seq(TableKeyRanges(table, nodes, Left(why: NotSplittable))) => OneTask(NoKeyRanges(why), table, nodes)
    case Seq(TableKeyRanges(table, nodes, Left(FitsOneTask))) => OneTask(RowsFitOneTask, table, nodes)
    case _ => PrimaryKeySplit(tableKeyRanges)
  }

  /** A line to log about how a read is split. */
  sealed trait SplitLog

  object SplitLog {
    case class Info(message: String) extends SplitLog
    case class Warn(message: String, cause: Option[Throwable] = None) extends SplitLog
  }

  /** What to log about reading `table` with `split`. */
  def describe(split: TaskSplit, table: String): Seq[SplitLog] = {
    val slow = "which may impact read performance"
    split match {
      case OneTask(reason: Intended, _, _) => Seq(SplitLog.Info(s"Reading $table as one task: ${reason.message}"))
      case OneTask(NoKeyRanges(NotSplittable(reason, cause)), _, _) =>
        Seq(SplitLog.Warn(s"Reading $table as one task, $slow: $reason", cause))
      case OneTask(reason: Fallback, _, _) =>
        Seq(SplitLog.Warn(s"Reading $table as one task, $slow: ${reason.message}"))
      case PartitionSplit(partitions) =>
        Seq(SplitLog.Info(s"Reading $table in ${partitions.length} tasks by ClickHouse partition"))
      case PrimaryKeySplit(tableKeyRanges) =>
        // only the shards of a Distributed table are unsplit here: a lone unsplit table is one task
        val unsplit = tableKeyRanges.flatMap(_.ranges.left.toOption)
        val shardLogs = unsplit.distinct.map { why =>
          val shards =
            s"Reading ${unsplit.count(_ == why)} of ${tableKeyRanges.length} shards of $table as one task each"
          why match {
            case LimitedToOneTask =>
              SplitLog.Info(
                s"$shards: the tasks of the read (${READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_FIXED.key}) give each shard one"
              )
            case FitsOneTask => SplitLog.Info(s"$shards: ${RowsFitOneTask.message}")
            case NotSplittable(reason, cause) => SplitLog.Warn(s"$shards, $slow: $reason", cause)
          }
        }
        val tasks = tableKeyRanges.map(_.filterExprs.length).sum
        val each = tableKeyRanges.flatMap(_.ranges.toOption).headOption
          .fold("shard")(ranges => s"range of (${ranges.head.key.mkString(", ")})")
        shardLogs :+ SplitLog.Info(s"Reading $table in $tasks tasks, one per $each")
    }
  }
}
