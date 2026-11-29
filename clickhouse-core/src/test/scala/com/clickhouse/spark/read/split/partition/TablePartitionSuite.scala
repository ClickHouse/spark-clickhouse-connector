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

package com.clickhouse.spark.read.split.partition

import com.clickhouse.spark.spec.TableSpecs.tableSpec
import com.clickhouse.spark.spec.{NoPartitionSpec, NodeSpec, PartitionIdRange, PartitionSpec}
import org.scalatest.concurrent.TimeLimits
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.time.SpanSugar._

class TablePartitionSuite extends AnyFunSuite with TimeLimits {

  private def partition(id: String): PartitionSpec = PartitionSpec(id, id, 1, 1)

  private def plan(listed: Seq[PartitionSpec], byId: Boolean, partitionKey: String = ""): Seq[TablePartition] =
    TablePartition.plan(tableSpec(partitionKey = partitionKey), NodeSpec("127.0.0.1"), listed, byId)

  test("by id, the partitions read the ranges between the sorted distinct listed ids") {
    // listed out of id order with a duplicate: String order puts "10" before "3"
    val partitions = plan(Seq("3", "1", "10", "1").map(partition), byId = true)
    assert(partitions.map(_.filterExpr) === Seq(
      Some("_partition_id < '10'"),
      Some("_partition_id >= '10' AND _partition_id < '3'"),
      Some("_partition_id >= '3'")
    ))
    assert(partitions.map(_.partition.partition_id) === Seq("1", "10", "3"))
    // each reads the range that holds its listed partition
    assert(partitions.forall(p => p.idRange.exists(_.contains(p.partition.partition_id))))
  }

  test("by id, a single listed partition reads the whole table") {
    val partitions = plan(Seq(partition("202105")), byId = true)
    assert(partitions.map(_.idRange) === Seq(Some(PartitionIdRange(None, None))))
    assert(partitions.map(_.filterExpr) === Seq(None))
  }

  test("planning many partitions stays fast") {
    // well under a second; a plan quadratic in the partitions takes billions of steps and fails the limit
    val ids = (0 until 200000).map(i => f"$i%08d")
    val partitions = failAfter(15.seconds)(plan(ids.reverse.map(partition), byId = true))
    assert(partitions.length === ids.length)
    assert(partitions(100000).filterExpr === Some("_partition_id >= '00100000' AND _partition_id < '00100001'"))
  }

  test("by value, every listed partition is filtered by the value of the partition key") {
    val partitions = plan(Seq("1", "2", "2").map(partition), byId = false, partitionKey = "m")
    assert(partitions.map(_.filterExpr) === Seq(Some("m = 1"), Some("m = 2"), Some("m = 2")))
    assert(partitions.forall(_.idRange.isEmpty))

    def filterExpr(listed: PartitionSpec, partitionKey: String): Option[String] =
      plan(Seq(listed), byId = false, partitionKey).head.filterExpr
    assert(filterExpr(PartitionSpec("202401", "202401", 1, 1), "toYYYYMM(d)") === Some("toYYYYMM(d) = 202401"))
    assert(filterExpr(PartitionSpec("2024-01-01", "20240101", 1, 1), "d") === Some("d = '2024-01-01'"))
    assert(filterExpr(PartitionSpec("(1,'2024-01-01')", "1-20240101", 1, 1), "(m, d)") ===
      Some("(m, d) = (1,'2024-01-01')"))
  }

  test("no partition is the whole table") {
    Seq(true, false).foreach { byId =>
      assert(plan(Seq(NoPartitionSpec), byId).map(_.filterExpr) === Seq(None), s"byId=$byId")
    }
  }
}
