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

import com.clickhouse.client.api.ClientConfigProperties
import com.clickhouse.spark.client.NodeClient
import com.clickhouse.spark.exception.CHClientException
import com.clickhouse.spark.read.{ClickHouseInputPartition, ClickHouseScanQuery, ScanJobDescription}
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.VectorSchemaRoot
import org.apache.arrow.vector.ipc.ArrowStreamReader
import org.apache.spark.sql.clickhouse.ClickHouseSQLConf.READ_FORMAT
import org.apache.spark.sql.clickhouse.SparkUtils
import org.apache.spark.sql.connector.metric.CustomTaskMetric
import org.apache.spark.sql.connector.read.PartitionReader
import org.apache.spark.sql.types._
import org.apache.spark.sql.vectorized.{ColumnVector, ColumnarBatch}

import java.io.{ByteArrayOutputStream, IOException, InputStream, PushbackInputStream}
import java.nio.charset.StandardCharsets.UTF_8
import java.util

/**
 * Reads a partition as ClickHouse `ArrowStream` and hands Spark each record batch as a [[ColumnarBatch]] over the
 * Arrow vectors, without copying them. ClickHouse sends one record batch per block.
 *
 * ClickHouse converts the values Arrow cannot carry as their Spark type, see [[ClickHouseArrowReader.selectItem]];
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
      "ArrowStream",
      ClickHouseArrowReader.settings,
      ClickHouseArrowReader.selectItem(scanJob.readSchema.fieldNames.toSet),
      ClickHouseArrowReader.checkServer(scanJob.readSchema)
    )

  private val readSchema: StructType = scanJob.readSchema

  private val allocator: BufferAllocator = SparkUtils.spawnArrowAllocator("reader for ClickHouse")

  // opened by the first next(), which sends the query
  private var stream: Option[ClickHouseArrowStream] = None

  private var batch: ColumnarBatch = _

  private var closed = false

  // synchronized with close: Spark can close the reader while the thread of a TRANSFORM or Python UDF is in next()
  override def next(): Boolean = synchronized {
    if (closed) throw CHClientException("The Arrow reader is closed")
    val opened = stream.getOrElse {
      val arrowStream = new ClickHouseArrowStream(query.resp.getInputStream, allocator)
      stream = Some(arrowStream)
      arrowStream
    }
    val loaded = opened.loadNextBatch()
    if (loaded) batch = columnarBatch(opened.root)
    loaded
  }

  override def get: ColumnarBatch = batch

  // none before ClickHouse answered: Spark asks a failed read too, and the query's metrics would send the query
  override def currentMetricsValues: Array[CustomTaskMetric] = if (stream.isEmpty) Array.empty else query.metrics

  private def columnarBatch(root: VectorSchemaRoot): ColumnarBatch = {
    val vectors = root.getFieldVectors
    // a query that selects no column, e.g. for COUNT(*), still returns a constant per row
    val columns: Array[ColumnVector] =
      if (readSchema.isEmpty) Array.empty
      else if (vectors.size != readSchema.length) {
        throw CHClientException(s"Expected ${readSchema.length} Arrow columns but ClickHouse sent ${root.getSchema}")
      } else {
        readSchema.fields.zipWithIndex.map { case (field, ordinal) =>
          ClickHouseArrowColumnVector(field.name, field.dataType, vectors.get(ordinal))
        }
      }
    new ColumnarBatch(columns, root.getRowCount)
  }

  // the query first, which ends a next() in another thread; the vectors go back to the allocator before it is closed
  override def close(): Unit =
    try query.close()
    finally
      synchronized {
        closed = true
        try stream.foreach(_.close())
        finally allocator.close()
      }
}

/**
 * The record batches of a ClickHouse `ArrowStream` response.
 *
 * When a query fails after ClickHouse started sending its result, ClickHouse writes the error as text into the
 * response, which Arrow would read as the length of its next message. Every Arrow message starts with a continuation
 * marker, so anything else in its place fails the read, and so does a response that ends before the end-of-stream
 * message.
 */
class ClickHouseArrowStream(response: InputStream, allocator: BufferAllocator) extends AutoCloseable {
  import ClickHouseArrowStream._

  private val in = new PushbackInputStream(response, CONTINUATION.length) {
    // the response is the query's to close: closing it here would first read the rest of it
    override def close(): Unit = ()
  }
  private val reader = new ArrowStreamReader(in, allocator)
  private var schemaRead = false
  // Spark 3.3 asks for a batch again after the end
  private var endOfStreamRead = false

  /** The vectors of the batch that loadNextBatch loaded last. */
  def root: VectorSchemaRoot = reader.getVectorSchemaRoot

  def loadNextBatch(): Boolean =
    if (endOfStreamRead) false
    else {
      if (!schemaRead) {
        expectMessage()
        reader.getVectorSchemaRoot
        schemaRead = true
      }
      expectMessage()
      endOfStreamRead = !reader.loadNextBatch()
      !endOfStreamRead
    }

  private def expectMessage(): Unit = {
    val start = new Array[Byte](CONTINUATION.length)
    var read = 0
    var count = 0
    while (read < start.length && count >= 0) {
      count = in.read(start, read, start.length - read)
      if (count > 0) read += count
    }
    if (read == 0) {
      throw CHClientException("The Arrow result of ClickHouse ended before its end-of-stream message")
    }
    if (!util.Arrays.equals(start, CONTINUATION)) throw failure(start, read)
    in.unread(start)
  }

  /** The error ClickHouse wrote in place of an Arrow message; `start` holds its first `read` bytes. */
  private def failure(start: Array[Byte], read: Int): CHClientException = {
    val text = new ByteArrayOutputStream()
    text.write(start, 0, read)
    // Byte by byte: ClickHouse breaks the response off after the error, and the client then fails a longer read
    // instead of returning the bytes it has.
    val brokenOff =
      try {
        var next = in.read()
        while (next >= 0 && text.size < MAX_ERROR_LENGTH) {
          text.write(next)
          next = in.read()
        }
        None
      } catch {
        case e: IOException => Some(e)
      }
    CHClientException(
      "ClickHouse failed while sending its Arrow result: " + new String(text.toByteArray, UTF_8).trim,
      cause = brokenOff
    )
  }

  override def close(): Unit = reader.close()
}

object ClickHouseArrowStream {
  // the first four bytes of every Arrow IPC message
  private val CONTINUATION = Array.fill[Byte](4)(-1)
  private val MAX_ERROR_LENGTH = 4096
}

object ClickHouseArrowReader {

  // Plain, uncompressed vectors: the reader decodes no dictionaries and Spark bundles no Arrow codec before 4.1.
  val settings: Map[String, String] = Map(
    "output_format_arrow_compression_method" -> "none",
    "output_format_arrow_low_cardinality_as_dictionary" -> "0",
    "output_format_arrow_string_as_string" -> "1",
    "output_format_arrow_fixed_string_as_fixed_byte_array" -> "1"
  ).map { case (name, value) => ClientConfigProperties.serverSetting(name) -> value }

  // the first version that writes a NULL tuple to Arrow as NULL (ClickHouse/ClickHouse#101272)
  private val NullTuplesSince = "26.4"

  /** Fails the read of a nullable tuple from ClickHouse before 26.4, which sends a NULL tuple as zeros and NULLs. */
  def checkServer(schema: StructType)(server: NodeClient): Unit = {
    val columns = schema.filter(field => hasNullableTuple(field.dataType, field.nullable))
    lazy val version = server.serverVersion // a query of its own, so asked for only when a column needs it
    if (columns.nonEmpty && version.isOlderThan(NullTuplesSince)) {
      throw CHClientException(
        s"Cannot read the nullable tuples in ${columns.map(c => s"`${c.name}`").mkString(", ")} " +
          s"with ${READ_FORMAT.key}=arrow from ClickHouse before $NullTuplesSince. " +
          s"This server runs $version, which sends a NULL tuple as a tuple of zeros and NULLs. " +
          s"Set ${READ_FORMAT.key}=json, or upgrade ClickHouse to $NullTuplesSince or later.",
        Some(server.nodeSpec)
      )
    }
  }

  private def hasNullableTuple(dataType: DataType, nullable: Boolean): Boolean = dataType match {
    case struct: StructType => nullable || struct.exists(field => hasNullableTuple(field.dataType, field.nullable))
    case ArrayType(elementType, containsNull) => hasNullableTuple(elementType, containsNull)
    case MapType(keyType, valueType, valueContainsNull) =>
      hasNullableTuple(keyType, nullable = false) || hasNullableTuple(valueType, valueContainsNull)
    case _ => false
  }

  // Int128, UInt128, Int256 and UInt256 as the connector maps them; Arrow carries them as bytes without a sign
  private val WideInteger = DecimalType(38, 0)

  /**
   * How the query selects `item`, read as `field`, among the `columns` it selects. ClickHouse converts the values
   * Arrow cannot carry as their Spark type; every other value is sent as it is stored.
   */
  def selectItem(columns: Set[String])(item: String, field: StructField): String =
    converted(item, field.dataType, field.nullable, depth = 0, columns).getOrElse(item)

  /**
   * `value` converted for Arrow, or None when it is sent as it is. Lambda parameters are numbered from `depth` on,
   * and none is named as one of `columns`.
   */
  private def converted(
    value: String,
    dataType: DataType,
    nullable: Boolean,
    depth: Int,
    columns: Set[String]
  ): Option[String] =
    dataType match {
      // Enum, UUID, IPv4, IPv6 and JSON read as string; a String stays as it is
      case StringType => Some(s"toString($value)")
      case WideInteger => Some(s"toDecimal128($value, 0)")
      // JSON and Variant, which have no Arrow type
      case VariantType => Some(s"toJSONString($value)")
      // Nothing, which ClickHouse 26.3 and older cannot write to Arrow
      case NullType => Some(s"CAST($value AS Nullable(UInt8))")
      case ArrayType(elementType, containsNull) =>
        val number = parameterNumber(depth, columns, "x")
        val element = s"x$number"
        converted(element, elementType, containsNull, number + 1, columns)
          .map(convertedElement => s"arrayMap($element -> $convertedElement, $value)")
      case MapType(keyType, valueType, valueContainsNull) =>
        val number = parameterNumber(depth, columns, "k", "v")
        val (key, mapValue) = (s"k$number", s"v$number")
        val convertedKey = converted(key, keyType, nullable = false, number + 1, columns)
        val convertedValue = converted(mapValue, valueType, valueContainsNull, number + 1, columns)
        if (convertedKey.isEmpty && convertedValue.isEmpty) None
        else {
          Some(s"mapApply(($key, $mapValue) -> " +
            s"(${convertedKey.getOrElse(key)}, ${convertedValue.getOrElse(mapValue)}), $value)")
        }
      case struct: StructType =>
        val elements = struct.fields.indices.map(ordinal => s"tupleElement($value, ${ordinal + 1})")
        val convertedElements = struct.fields.zip(elements).map { case (field, element) =>
          converted(element, field.dataType, field.nullable, depth, columns)
        }
        if (convertedElements.forall(_.isEmpty)) None
        else {
          val rebuilt = convertedElements.zip(elements).map { case (convertedElement, element) =>
            convertedElement.getOrElse(element)
          }.mkString("tuple(", ", ", ")")
          // tuple(...) alone would turn a NULL tuple into a tuple of NULLs
          Some(if (nullable) s"if(isNull($value), NULL, $rebuilt)" else rebuilt)
        }
      case _ => None
    }

  // ClickHouse's old analyzer mixes up a lambda parameter and a selected column of the same name
  private def parameterNumber(depth: Int, columns: Set[String], prefixes: String*): Int =
    Iterator.from(depth).find(number => !prefixes.exists(prefix => columns.contains(s"$prefix$number"))).get
}
