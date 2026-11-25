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
import com.clickhouse.spark.read.split.primaryindex.{LimitedToOneTask, NotSplittable, TableKeyRanges}
import com.clickhouse.spark.spec.{DistributedEngineSpec, TableEngineSpec}
import org.apache.spark.sql.clickhouse.ClickHouseSQLConf._

/** How a read is split into tasks. Every task's table, nodes and filter follow from it alone. */
sealed trait TaskSplit

object TaskSplit {

  /** The whole table in one task; a Distributed table through its engine. */
  case class OneTask(reason: OneTaskReason) extends TaskSplit

  /** One task per ClickHouse partition; of every shard's local table for a Distributed table. */
  case class PartitionSplit(partitions: Seq[TablePartition]) extends TaskSplit

  /**
   * One task per range of the primary key; of every shard's local table for a Distributed table, a shard that can't
   * be split being one task.
   */
  case class PrimaryIndexSplit(tableKeyRanges: Seq[TableKeyRanges]) extends TaskSplit

  /** Why a read is one task. */
  sealed trait OneTaskReason {
    def message: String
  }

  object OneTaskReason {

    /** One task is what the read asks for or needs. */
    sealed abstract class Intended(val message: String) extends OneTaskReason

    /** The configured split does not apply to the read, which may impact read performance. */
    sealed abstract class Fallback(val message: String) extends OneTaskReason

    case object Chosen extends Intended(s"${READ_TASK_SPLIT_STRATEGY.key} is $TASK_SPLIT_STRATEGY_ONE_TASK")
    case object GlobalAggregate extends Intended("an aggregation is pushed down without GROUP BY")
    case object MaxParallelismOne extends Intended(s"${READ_PRIMARY_INDEX_SPLIT_MAX_PARALLELISM.key} is 1")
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

  /**
   * Decides the split for the configured `strategy`. Each strategy falls back to one task on its own, never to
   * another split, and says why. `partitions` and `primaryKeyRanges` query ClickHouse, so they are by-name and only
   * evaluated when their strategy gets that far. `primaryKeyRanges` holds the table read, or every shard's local table
   * for a Distributed table.
   */
  def resolve(
    strategy: TaskSplitStrategy,
    globalAggregatePushed: Boolean,
    primaryIndexSplitMaxParallelism: Option[Int],
    engine: TableEngineSpec,
    convertDistributedToLocal: Boolean,
    partitions: => Seq[TablePartition],
    primaryKeyRanges: => Seq[TableKeyRanges]
  ): TaskSplit = {
    val distributed = engine.isInstanceOf[DistributedEngineSpec]
    strategy match {
      case TaskSplitStrategy.OneTask => OneTask(Chosen)
      case _ if globalAggregatePushed => OneTask(GlobalAggregate)
      case TaskSplitStrategy.Partition if distributed && !convertDistributedToLocal => OneTask(DistributedPartitions)
      case TaskSplitStrategy.Partition =>
        val listed = partitions
        if (listed.size <= 1) OneTask(SinglePartition) else PartitionSplit(listed)
      case TaskSplitStrategy.PrimaryIndex if primaryIndexSplitMaxParallelism.contains(1) =>
        OneTask(MaxParallelismOne)
      case TaskSplitStrategy.PrimaryIndex if distributed && !convertDistributedToLocal => OneTask(DistributedIndex)
      case TaskSplitStrategy.PrimaryIndex =>
        primaryKeyRanges match {
          case Seq(TableKeyRanges(_, _, Left(why: NotSplittable))) => OneTask(NoKeyRanges(why))
          case Seq(TableKeyRanges(_, _, Left(LimitedToOneTask))) => OneTask(MaxParallelismOne)
          case tableKeyRanges => PrimaryIndexSplit(tableKeyRanges)
        }
    }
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
      case OneTask(reason: Intended) => Seq(SplitLog.Info(s"Reading $table as one task: ${reason.message}"))
      case OneTask(NoKeyRanges(NotSplittable(reason, cause))) =>
        Seq(SplitLog.Warn(s"Reading $table as one task, $slow: $reason", cause))
      case OneTask(reason: Fallback) => Seq(SplitLog.Warn(s"Reading $table as one task, $slow: ${reason.message}"))
      case PartitionSplit(partitions) =>
        Seq(SplitLog.Info(s"Reading $table in ${partitions.length} tasks by ClickHouse partition"))
      case PrimaryIndexSplit(tableKeyRanges) =>
        // only the shards of a Distributed table are unsplit here: a lone unsplit table is one task
        val unsplit = tableKeyRanges.flatMap(_.ranges.left.toOption)
        val shardLogs = unsplit.distinct.map { why =>
          val shards =
            s"Reading ${unsplit.count(_ == why)} of ${tableKeyRanges.length} shards of $table as one task each"
          why match {
            case LimitedToOneTask =>
              SplitLog.Info(s"$shards: ${READ_PRIMARY_INDEX_SPLIT_MAX_PARALLELISM.key} leaves one task per shard")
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
