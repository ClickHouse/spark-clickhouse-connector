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
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector.{IntVector, VectorSchemaRoot}
import org.apache.arrow.vector.ipc.ArrowStreamWriter
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, IOException, InputStream}
import java.nio.channels.ClosedByInterruptException
import java.nio.charset.StandardCharsets.UTF_8

class ClickHouseArrowStreamSuite extends AnyFunSuite with BeforeAndAfterAll {

  private val allocator = new RootAllocator(Long.MaxValue)

  // fails when a test left a buffer allocated
  override def afterAll(): Unit = allocator.close()

  /** An ArrowStream of the batches [1, 2, 3] and [4, 5], and where its first and its second batch end. */
  private val (arrowStream, firstBatchEnd, secondBatchEnd) = {
    val out = new ByteArrayOutputStream()
    val vector = new IntVector("c", allocator)
    val root = VectorSchemaRoot.of(vector)
    val writer = new ArrowStreamWriter(root, null, out)
    def writeBatch(values: Int*): Int = {
      vector.allocateNew(values.length)
      values.zipWithIndex.foreach { case (value, row) => vector.setSafe(row, value) }
      root.setRowCount(values.length)
      writer.writeBatch()
      out.size
    }
    try {
      writer.start()
      val firstEnd = writeBatch(1, 2, 3)
      val secondEnd = writeBatch(4, 5)
      writer.end()
      (out.toByteArray, firstEnd, secondEnd)
    } finally {
      writer.close()
      root.close()
    }
  }

  private val error =
    "\r\n__exception__\r\ntag\r\nCode: 395. DB::Exception: boom. (FUNCTION_THROW_IF_VALUE_IS_NON_ZERO)\n"

  /**
   * A response ClickHouse broke off, as the client hands it out: a read that reaches the end fails, without
   * returning the bytes before it.
   */
  private def brokenOff(bytes: Array[Byte]): InputStream = new InputStream {
    private val in = new ByteArrayInputStream(bytes)
    private def end = new IOException("Premature end of chunk coded message body")
    override def read(): Int = if (in.available > 0) in.read() else throw end
    override def read(buffer: Array[Byte], offset: Int, length: Int): Int =
      if (in.available >= length) in.read(buffer, offset, length) else throw end
  }

  /** A complete response that tells whether it was closed. */
  private class Response extends ByteArrayInputStream(arrowStream) {
    var closed = false
    override def close(): Unit = closed = true
  }

  private def withStream(response: InputStream)(check: ClickHouseArrowStream => Unit): Unit = {
    val stream = new ClickHouseArrowStream(response, allocator)
    try check(stream)
    finally stream.close()
  }

  private def nextBatch(stream: ClickHouseArrowStream): Option[Seq[Int]] =
    if (stream.loadNextBatch()) {
      val vector = stream.root.getVector(0).asInstanceOf[IntVector]
      Some((0 until stream.root.getRowCount).map(vector.get))
    } else None

  test("the batches of a complete response") {
    withStream(new ByteArrayInputStream(arrowStream)) { stream =>
      assert(nextBatch(stream) === Some(Seq(1, 2, 3)))
      assert(nextBatch(stream) === Some(Seq(4, 5)))
      assert(nextBatch(stream) === None)
    }
  }

  // Spark 3.3 asks for a batch again after the end
  test("a complete response has no batch when asked again after its end") {
    withStream(new ByteArrayInputStream(arrowStream)) { stream =>
      while (nextBatch(stream).isDefined) {}
      assert(nextBatch(stream) === None)
    }
  }

  test("an error ClickHouse wrote after a batch fails the read with its text") {
    val failed = arrowStream.take(firstBatchEnd) ++ error.getBytes(UTF_8)
    Seq(new ByteArrayInputStream(failed), brokenOff(failed)).foreach { response =>
      withStream(response) { stream =>
        assert(nextBatch(stream) === Some(Seq(1, 2, 3)))
        val message = intercept[CHClientException](nextBatch(stream)).getMessage
        assert(
          message.contains("ClickHouse failed while sending its Arrow result: __exception__") &&
            message.endsWith("Code: 395. DB::Exception: boom. (FUNCTION_THROW_IF_VALUE_IS_NON_ZERO)"),
          message
        )
      }
    }
  }

  test("an error in place of the first message fails the read with its text") {
    Seq("Code: 241. DB::Exception: Memory limit exceeded", "no").foreach { text =>
      withStream(new ByteArrayInputStream(text.getBytes(UTF_8))) { stream =>
        assert(intercept[CHClientException](nextBatch(stream)).getMessage.endsWith(text))
      }
    }
  }

  test("a response that ends before the end-of-stream message fails the read") {
    withStream(new ByteArrayInputStream(arrowStream.take(firstBatchEnd))) { stream =>
      assert(nextBatch(stream) === Some(Seq(1, 2, 3)))
      val message = intercept[CHClientException](nextBatch(stream)).getMessage
      assert(message.contains("ended before its end-of-stream message"), message)
    }
    // also when every batch arrived: only the end-of-stream message tells that there is no more
    withStream(new ByteArrayInputStream(arrowStream.take(secondBatchEnd))) { stream =>
      assert(nextBatch(stream) === Some(Seq(1, 2, 3)))
      assert(nextBatch(stream) === Some(Seq(4, 5)))
      intercept[CHClientException](nextBatch(stream))
    }
    withStream(new ByteArrayInputStream(Array.empty[Byte])) { stream =>
      intercept[CHClientException](nextBatch(stream))
    }
  }

  // closing the response of a read that stops early would first read the rest of it
  test("close leaves the response open") {
    val response = new Response
    withStream(response)(stream => assert(nextBatch(stream) === Some(Seq(1, 2, 3))))
    assert(!response.closed)
  }

  // Arrow reads through a channel that closes its input when the thread is interrupted, as a killed task is
  test("an interrupt of the reading thread fails the read and leaves the response open") {
    val response = new Response
    withStream(response) { stream =>
      Thread.currentThread.interrupt()
      try intercept[ClosedByInterruptException](nextBatch(stream))
      finally Thread.interrupted() // clears the interrupt for the next test
    }
    assert(!response.closed)
  }
}
