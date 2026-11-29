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

import com.clickhouse.spark.read.TaskSplit._
import com.clickhouse.spark.read.TaskSplit.OneTaskReason._
import com.clickhouse.spark.read.split.partition.TablePartition
import com.clickhouse.spark.read.split.primaryindex.{
  FitsOneTask,
  LimitedToOneTask,
  NotSplittable,
  PrimaryKeyRange,
  TableKeyRanges
}
import com.clickhouse.spark.spec.{NodeSpec, PartitionSpec}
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

  test("byPrimaryIndex splits by the planned ranges, or is one task for the planner's reason") {
    assert(byPrimaryIndex(Seq(split)) === PrimaryIndexSplit(Seq(split)))
    assert(byPrimaryIndex(Seq(unsplit)) === OneTask(NoKeyRanges(why)))
    assert(byPrimaryIndex(Seq(fits)) === OneTask(RowsFitOneTask))
  }

  test("byPrimaryIndex splits a Distributed table shard by shard, an unsplit shard one task") {
    assert(byPrimaryIndex(Seq(split, split)) === PrimaryIndexSplit(Seq(split, split)))
    assert(byPrimaryIndex(Seq(split, unsplit)) === PrimaryIndexSplit(Seq(split, unsplit)))
    assert(byPrimaryIndex(Seq(unsplit, unsplit)) === PrimaryIndexSplit(Seq(unsplit, unsplit)))
    assert(byPrimaryIndex(Seq(limited, limited)) === PrimaryIndexSplit(Seq(limited, limited)))
    assert(byPrimaryIndex(Seq(split, fits)) === PrimaryIndexSplit(Seq(split, fits)))
  }

  test("byPartition splits by the listed partitions, or is one task when at most one is listed") {
    assert(byPartition(twoPartitions) === PartitionSplit(twoPartitions))
    assert(byPartition(twoPartitions.take(1)) === OneTask(SinglePartition))
    assert(byPartition(Nil) === OneTask(SinglePartition))
  }

  test("describe warns about a shard that can't be split, not about one whose rows fit one task") {
    assert(describe(PrimaryIndexSplit(Seq(split, fits, unsplit)), "db.t") === Seq(
      SplitLog.Info(s"Reading 1 of 3 shards of db.t as one task each: ${RowsFitOneTask.message}"),
      SplitLog.Warn(
        s"Reading 1 of 3 shards of db.t as one task each, which may impact read performance: ${why.reason}"
      ),
      SplitLog.Info("Reading db.t in 4 tasks, one per range of (id)")
    ))
    assert(describe(OneTask(RowsFitOneTask), "db.t") === Seq(
      SplitLog.Info(s"Reading db.t as one task: ${RowsFitOneTask.message}")
    ))
  }
}
