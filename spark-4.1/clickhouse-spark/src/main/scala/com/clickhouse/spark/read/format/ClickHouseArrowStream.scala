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

import com.clickhouse.spark.exception.CHClientException
import org.apache.arrow.memory.BufferAllocator
import org.apache.arrow.vector.VectorSchemaRoot
import org.apache.arrow.vector.ipc.ArrowStreamReader

import java.io.{ByteArrayOutputStream, IOException, InputStream, PushbackInputStream}
import java.nio.charset.StandardCharsets.UTF_8
import java.util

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

  def loadNextBatch(): Boolean = {
    if (!schemaRead) readSchema()
    if (!endOfStreamRead) {
      expectMessage()
      endOfStreamRead = !reader.loadNextBatch()
    }
    !endOfStreamRead
  }

  // the first message; Arrow reads it when asked for the vectors
  private def readSchema(): Unit = {
    expectMessage()
    reader.getVectorSchemaRoot
    schemaRead = true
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
