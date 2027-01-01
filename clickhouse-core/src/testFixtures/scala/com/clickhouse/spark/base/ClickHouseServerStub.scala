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

package com.clickhouse.spark.base

import com.clickhouse.spark.spec.NodeSpec
import com.sun.net.httpserver.{HttpExchange, HttpHandler, HttpServer}

import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets.UTF_8
import java.util.Collections
import java.util.concurrent.ConcurrentLinkedQueue
import scala.collection.JavaConverters._
import scala.io.Source

/** A local HTTP server in the place of ClickHouse, which fails queries or answers them with an empty result. */
class ClickHouseServerStub private (server: HttpServer) {

  private val received = new ConcurrentLinkedQueue[String]
  private val receivedParams = new ConcurrentLinkedQueue[String]

  // uncompressed, so the error can be plain text
  val node: NodeSpec = NodeSpec(
    "127.0.0.1",
    _http_port = Some(server.getAddress.getPort),
    options = Collections.singletonMap("compress", "false")
  )

  /** Every query received so far, with whitespace collapsed. */
  def queries: Seq[String] = received.asScala.toList

  /** The URL parameters of every query received so far, which carry the server settings. */
  def params: Seq[Seq[String]] = receivedParams.asScala.toList.map(_.split("&").toSeq)
}

object ClickHouseServerStub {

  def withFailingServer[T](f: ClickHouseServerStub => T): T = withServer(_ => true)(f)

  def withServer[T](fails: String => Boolean)(f: ClickHouseServerStub => T): T = {
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    val stub = new ClickHouseServerStub(server)
    server.createContext(
      "/",
      new HttpHandler {
        override def handle(exchange: HttpExchange): Unit = {
          val query = Source.fromInputStream(exchange.getRequestBody, "UTF-8").mkString.replaceAll("\\s+", " ").trim
          stub.received.add(query)
          stub.receivedParams.add(exchange.getRequestURI.getQuery)
          if (fails(query)) {
            val error = "Code: 395. DB::Exception: boom".getBytes(UTF_8)
            exchange.sendResponseHeaders(500, error.length)
            exchange.getResponseBody.write(error)
          } else exchange.sendResponseHeaders(200, -1)
          exchange.close()
        }
      }
    )
    server.start()
    try f(stub)
    finally server.stop(0)
  }
}
