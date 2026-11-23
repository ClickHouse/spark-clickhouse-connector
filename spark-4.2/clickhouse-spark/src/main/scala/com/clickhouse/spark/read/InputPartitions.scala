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

import com.clickhouse.spark.spec.{NodeSpec, Nodes, TableSpec}
import org.apache.spark.sql.connector.read.InputPartition
import org.apache.spark.sql.connector.read.partitioning.Partitioning

case class ClickHousePartitioning(inputParts: Array[ClickHouseInputPartition]) extends Partitioning {

  override def numPartitions(): Int = inputParts.length

}

/** A read task: the rows of `table` that `filterExpr` selects, read from one of `candidateNodes`. */
case class ClickHouseInputPartition(
  table: TableSpec,
  filterExpr: Option[String], // a WHERE conjunct, rendered on the driver; none for the whole table
  candidateNodes: Nodes, // try to use them only when preferredNode unavailable
  preferredNode: Option[NodeSpec] = None, // TODO assigned by ScanBuilder in Spark Driver side
  partitionIdRange: Option[PartitionIdRange] // no default: None reads only the listed partition id
) extends InputPartition {

  override def preferredLocations(): Array[String] = preferredNode match {
    case Some(preferred) => Array(preferred.host)
    case None => candidateNodes.nodes.map(_.host)
  }
}

object ClickHouseInputPartition {

  /**
   * Builds the scan tasks for the partitions of one table (or one shard's local table) listed from `system.parts`.
   *
   * With `splitByPartitionId`, there is one task per distinct listed partition id, each reading its
   * [[PartitionIdRange]] from [[PartitionIdRange.cover]], so a partition missing from the listing still falls into
   * exactly one task.
   *
   * Without `splitByPartitionId`, or when the table is listed as unpartitioned / empty ([[NoPartitionSpec]]),
   * this is one task per listed spec, as before.
   */
  def plan(
    table: TableSpec,
    specs: Seq[PartitionSpec],
    splitByPartitionId: Boolean,
    nodes: Nodes
  ): Seq[ClickHouseInputPartition] =
    if (!splitByPartitionId || specs.exists(_ eq NoPartitionSpec)) {
      specs.map(ClickHouseInputPartition(table, _, splitByPartitionId, nodes, partitionIdRange = None))
    } else {
      // the listing is ordered by (partition, partition_id): dedupe and re-order by id
      val firstById = specs.groupBy(_.partition_id).map { case (id, ss) => id -> ss.head }
      PartitionIdRange.coverById(firstById.keys.toSeq).map { case (id, range) =>
        ClickHouseInputPartition(
          table,
          firstById(id),
          filterByPartitionId = true,
          nodes,
          preferredNode = None,
          partitionIdRange = Some(range)
        )
      }
    }
}
