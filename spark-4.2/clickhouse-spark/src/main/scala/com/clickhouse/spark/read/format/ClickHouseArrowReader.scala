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

package com.clickhouse.spark.read.format

import com.clickhouse.data.ClickHouseFormat
import com.clickhouse.spark.exception.CHClientException
import com.clickhouse.spark.format.ClickHouseArrowStream
import com.clickhouse.spark.read.{ClickHouseInputPartition, ClickHouseScanQuery, ScanJobDescription}
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.VectorSchemaRoot
import org.apache.spark.sql.clickhouse.SparkUtils
import org.apache.spark.sql.connector.metric.CustomTaskMetric
import org.apache.spark.sql.connector.read.PartitionReader
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.vectorized.{ColumnVector, ColumnarBatch}

/**
 * Reads a partition as ClickHouse `ArrowStream` and hands Spark each record batch as a [[ColumnarBatch]] over the
 * Arrow vectors, without copying them. ClickHouse sends one record batch per block.
 *
 * ClickHouse converts the values Arrow cannot carry as their Spark type, see [[ClickHouseArrowQuery.selectItem]];
 * the others arrive in the Arrow type ClickHouse stores them as, which [[ClickHouseArrowColumnVector]] reads.
 */
class ClickHouseArrowReader(
  scanJob: ScanJobDescription,
  part: ClickHouseInputPartition
) extends PartitionReader[ColumnarBatch] {

  val query: ClickHouseScanQuery =
    new ClickHouseScanQuery(
      scanJob,
      part,
      ClickHouseFormat.ArrowStream.name,
      ClickHouseArrowQuery.settings,
      ClickHouseArrowQuery.selectItem(scanJob.readSchema.fieldNames.toSet)
    )

  private val readSchema: StructType = scanJob.readSchema

  private val allocator: BufferAllocator = SparkUtils.spawnArrowAllocator("reader for ClickHouse")

  // opened by the first next(), which sends the query
  private var stream: Option[ClickHouseArrowStream] = None

  private var batch: ColumnarBatch = _

  // volatile: close sets it before it waits for the thread in next(), which then loads no further batch
  @volatile private var closed = false

  // synchronized with close: Spark can close the reader while the thread of a TRANSFORM or Python UDF is in next()
  override def next(): Boolean = synchronized {
    if (closed) throw CHClientException("The Arrow reader is closed")
    val opened = stream.getOrElse(openStream())
    val loaded = opened.loadNextBatch()
    if (loaded) batch = columnarBatch(opened.root)
    loaded
  }

  private def openStream(): ClickHouseArrowStream = {
    val opened = new ClickHouseArrowStream(query.resp.getInputStream, allocator)
    stream = Some(opened)
    opened
  }

  override def get: ColumnarBatch = batch

  override def currentMetricsValues: Array[CustomTaskMetric] = query.metrics

  private def columnarBatch(root: VectorSchemaRoot): ColumnarBatch = {
    val vectors = root.getFieldVectors
    // a query that selects no column, e.g. for COUNT(*), still returns a constant per row
    val columns: Array[ColumnVector] =
      if (readSchema.isEmpty) Array.empty
      else if (vectors.size != readSchema.length) {
        throw CHClientException(s"Expected ${readSchema.length} Arrow columns but ClickHouse sent ${root.getSchema}")
      } else {
        readSchema.fields.zipWithIndex.map { case (field, ordinal) =>
          ClickHouseArrowColumnVector(field.name, field.dataType, field.nullable, vectors.get(ordinal))
        }
      }
    new ColumnarBatch(columns, root.getRowCount)
  }

  // the query first, which ends a next() in another thread; the vectors go back to the allocator before it is closed
  override def close(): Unit = {
    closed = true
    try query.close()
    finally
      synchronized {
        try stream.foreach(_.close())
        finally allocator.close()
      }
  }
}
