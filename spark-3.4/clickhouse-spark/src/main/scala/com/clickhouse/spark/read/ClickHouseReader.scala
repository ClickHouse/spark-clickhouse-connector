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

import com.clickhouse.spark.{ClickHouseHelper, Logging}
import com.clickhouse.data.ClickHouseCompression
import com.clickhouse.spark.format.StreamOutput
import org.apache.spark.sql.catalyst.{InternalRow, SQLConfHelper}
import org.apache.spark.sql.clickhouse.ClickHouseSQLConf._
import org.apache.spark.sql.connector.metric.CustomTaskMetric
import org.apache.spark.sql.connector.read.PartitionReader
import org.apache.spark.sql.types._
import com.clickhouse.client.api.query.QueryResponse

abstract class ClickHouseReader[Record](
  scanJob: ScanJobDescription,
  part: ClickHouseInputPartition
) extends PartitionReader[InternalRow]
    with ClickHouseHelper
    with SQLConfHelper
    with Logging {

  val readDistributedUseClusterNodes: Boolean = conf.getConf(READ_DISTRIBUTED_USE_CLUSTER_NODES)
  val readDistributedConvertLocal: Boolean = conf.getConf(READ_DISTRIBUTED_CONVERT_LOCAL)

  val database: String = part.table.database
  val table: String = part.table.name
  val readSchema: StructType = scanJob.readSchema
//  val codec: ClickHouseCompression = scanJob.readOptions.compressionCodec

  def format: String

  lazy val query: ClickHouseScanQuery = new ClickHouseScanQuery(scanJob, part, format)

  lazy val resp: QueryResponse = query.resp

  override def currentMetricsValues: Array[CustomTaskMetric] = query.metrics

  def streamOutput: Iterator[Record]

  private var currentRecord: Record = _

  override def next(): Boolean = {
    val hasNext = streamOutput.hasNext
    if (hasNext) currentRecord = streamOutput.next
    hasNext
  }

  override def get: InternalRow = decode(currentRecord)

  def decode(record: Record): InternalRow

  override def close(): Unit = query.close()
}
