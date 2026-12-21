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

package com.clickhouse.spark.read.split

import com.clickhouse.spark.read.split.TaskSplit._
import com.clickhouse.spark.read.split.TaskSplit.OneTaskReason._
import com.clickhouse.spark.read.split.partition.TablePartition
import com.clickhouse.spark.read.split.primarykey.{
  FitsOneTask,
  LimitedToOneTask,
  NotSplittable,
  PrimaryKeyRange,
  TableKeyRanges
}
import com.clickhouse.spark.spec.{NoPartitionSpec, NodeSpec, PartitionSpec, ReplicaSpec, ShardSpec}
import com.clickhouse.spark.spec.TableSpecs.tableSpec
import org.scalatest.funsuite.AnyFunSuite

class TaskSplitSuite extends AnyFunSuite {

  private val ranges =
    Seq(PrimaryKeyRange(Seq("id"), None, Some(Seq("10"))), PrimaryKeyRange(Seq("id"), Some(Seq("10")), None))
  private val why = NotSplittable("the table has no primary key")
  private val split = TableKeyRanges(tableSpec(), NodeSpec("127.0.0.1"), Right(ranges))
  private val unsplit = TableKeyRanges(tableSpec(), NodeSpec("127.0.0.2"), Left(why))
  private val limited = TableKeyRanges(tableSpec(), NodeSpec("127.0.0.3"), Left(LimitedToOneTask))
  private val fits = TableKeyRanges(tableSpec(), NodeSpec("127.0.0.4"), Left(FitsOneTask))
  private val twoPartitions = Seq("1", "2")
    .map(id => TablePartition(tableSpec(), NodeSpec("127.0.0.1"), PartitionSpec(id, id, 1, 1), idRange = None))

  test("byPrimaryKey splits by the planned ranges, or is one task for the planner's reason") {
    assert(byPrimaryKey(Seq(split)) === PrimaryKeySplit(Seq(split)))
    assert(byPrimaryKey(Seq(unsplit)) === OneTask(NoKeyRanges(why), unsplit.table, unsplit.nodes))
    assert(byPrimaryKey(Seq(fits)) === OneTask(RowsFitOneTask, fits.table, fits.nodes))
  }

  test("byPrimaryKey splits a Distributed table shard by shard, an unsplit shard one task") {
    assert(byPrimaryKey(Seq(split, split)) === PrimaryKeySplit(Seq(split, split)))
    assert(byPrimaryKey(Seq(split, unsplit)) === PrimaryKeySplit(Seq(split, unsplit)))
    assert(byPrimaryKey(Seq(unsplit, unsplit)) === PrimaryKeySplit(Seq(unsplit, unsplit)))
    assert(byPrimaryKey(Seq(limited, limited)) === PrimaryKeySplit(Seq(limited, limited)))
    assert(byPrimaryKey(Seq(split, fits)) === PrimaryKeySplit(Seq(split, fits)))
  }

  test("byPartition splits by the listed partitions, or is one task on the table of the only one listed") {
    assert(byPartition(twoPartitions) === PartitionSplit(twoPartitions))
    assert(byPartition(twoPartitions.take(1)) === OneTask(SinglePartition, tableSpec(), NodeSpec("127.0.0.1")))
  }

  test("one task on the only shard of a Distributed table reads its local table on that shard") {
    val local = tableSpec(name = "local")
    val shard = ShardSpec(1, 1, Array(ReplicaSpec(1, NodeSpec("10.0.0.1"))))
    assert(byPartition(Seq(TablePartition(local, shard, NoPartitionSpec, idRange = None))) ===
      OneTask(SinglePartition, local, shard))
    assert(byPrimaryKey(Seq(TableKeyRanges(local, shard, Left(FitsOneTask)))) === OneTask(RowsFitOneTask, local, shard))
  }

  test("describe warns about a shard that can't be split, not about one whose rows fit one task") {
    assert(describe(PrimaryKeySplit(Seq(split, fits, unsplit)), "db.t") === Seq(
      SplitLog.Info(s"Reading 1 of 3 shards of db.t as one task each: ${RowsFitOneTask.message}"),
      SplitLog.Warn(
        s"Reading 1 of 3 shards of db.t as one task each, which may impact read performance: ${why.reason}"
      ),
      SplitLog.Info("Reading db.t in 4 tasks, one per range of (id)")
    ))
    assert(describe(OneTask(RowsFitOneTask, fits.table, fits.nodes), "db.t") === Seq(
      SplitLog.Info(s"Reading db.t as one task: ${RowsFitOneTask.message}")
    ))
  }
}
