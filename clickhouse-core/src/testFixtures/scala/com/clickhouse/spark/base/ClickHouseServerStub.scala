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

/**
 * A local HTTP server in the place of ClickHouse: it tells its version, and answers any other query with no data, or
 * with an error when it fails queries.
 */
class ClickHouseServerStub private (server: HttpServer) {

  private val received = new ConcurrentLinkedQueue[String]

  // uncompressed, so the answers can be plain text
  val node: NodeSpec = NodeSpec(
    "127.0.0.1",
    _http_port = Some(server.getAddress.getPort),
    options = Collections.singletonMap("compress", "false")
  )

  /** Every query received so far, with whitespace collapsed. */
  def queries: Seq[String] = received.asScala.toList
}

object ClickHouseServerStub {

  val VERSION_QUERY = "SELECT version() AS version"

  def withServer[T](version: String, failsQueries: Boolean = false)(f: ClickHouseServerStub => T): T = {
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    val stub = new ClickHouseServerStub(server)
    server.createContext(
      "/",
      new HttpHandler {
        override def handle(exchange: HttpExchange): Unit = {
          val query = Source.fromInputStream(exchange.getRequestBody, "UTF-8").mkString.replaceAll("\\s+", " ").trim
          stub.received.add(query)
          val (status, text) =
            if (query == VERSION_QUERY) (200, s"""{"version":"$version"}""")
            else if (failsQueries) (500, "Code: 395. DB::Exception: boom")
            else (200, "")
          val answer = text.getBytes(UTF_8)
          exchange.sendResponseHeaders(status, if (answer.isEmpty) -1 else answer.length)
          exchange.getResponseBody.write(answer)
          exchange.close()
        }
      }
    )
    server.start()
    try f(stub)
    finally server.stop(0)
  }
}
