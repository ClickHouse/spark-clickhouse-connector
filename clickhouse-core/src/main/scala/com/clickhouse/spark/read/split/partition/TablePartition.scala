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

import com.clickhouse.spark.spec.{NoPartitionSpec, Nodes, PartitionIdRange, PartitionSpec, TableSpec}

/**
 * A ClickHouse partition of `table` read in one task, from one of `nodes`. With `idRange` the task reads every
 * partition id in the range, its own among them; without one, the rows with its value of the partition key.
 */
case class TablePartition(
  table: TableSpec,
  nodes: Nodes,
  partition: PartitionSpec,
  idRange: Option[PartitionIdRange]
) {

  /**
   * The rows of the task as a WHERE conjunct: by the range of partition ids, or by the value of the partition key.
   * None for the whole table.
   */
  def filterExpr: Option[String] = (partition, idRange) match {
    case (NoPartitionSpec, _) => None
    case (_, Some(range)) => range.filterExpr
    case (PartitionSpec(partitionValue, _, _, _), None) =>
      Some(s"${table.partition_key} = ${compileValue(partitionValue)}")
  }

  // TODO improve and test
  private def compileValue(partitionValue: String): String =
    (partitionValue.contains("-"), partitionValue.contains("(")) match {
      // quote when partition by a single Date Type column to avoid illegal types of arguments (Date, Int64)
      case (true, false) => s"'$partitionValue'"
      // Date type column is quoted if there are multi partition columns
      case _ => s"$partitionValue"
    }
}

object TablePartition {

  /**
   * The tasks of the partitions `system.parts` lists for `table`. By id, one per distinct id, each reading the ids
   * from its own up to the next listed one, so that together they read every partition, listed or not. By value, or
   * for an unpartitioned or empty table, one per listed partition.
   */
  def plan(table: TableSpec, nodes: Nodes, listed: Seq[PartitionSpec], byId: Boolean): Seq[TablePartition] =
    if (!byId || listed.exists(_ eq NoPartitionSpec)) listed.map(TablePartition(table, nodes, _, idRange = None))
    else {
      // listed by (partition, partition_id): one per id, in the order of the ids
      val firstById = listed.groupBy(_.partition_id).map { case (id, sameId) => id -> sameId.head }
      PartitionIdRange.coverById(firstById.keys.toSeq).map { case (id, range) =>
        TablePartition(table, nodes, firstById(id), Some(range))
      }
    }
}
