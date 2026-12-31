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

package com.clickhouse.spark.client

import com.clickhouse.client.ClickHouseProtocol.HTTP
import com.clickhouse.spark.{LogCaptureHelper, Utils}
import com.clickhouse.spark.exception.{CHClientException, CHServerException}
import com.clickhouse.spark.spec.NodeSpec
import com.sun.net.httpserver.{HttpExchange, HttpHandler, HttpServer}
import org.scalatest.funsuite.AnyFunSuite

import java.net.{InetSocketAddress, SocketTimeoutException}
import java.util
import java.util.concurrent.{CountDownLatch, TimeUnit}
import scala.collection.JavaConverters._
import scala.io.Source

/**
 * Unit tests for [[NodeClient]] that do not require a running ClickHouse server. Building a
 * `NodeClient` does not open a connection, and the query tests use a local HTTP stub, so these run offline.
 *
 * Options are handed to clickhouse-java untouched: it knows its own option keys and warns about and
 * drops the rest, which is what this asserts (issue #557). That connector settings never reach the
 * client in the first place is covered by `ClickHouseHelperSuite`. The validation happens while
 * `Client.build()` parses the config map, so no server is needed.
 */
class NodeClientSuite extends AnyFunSuite with LogCaptureHelper {

  private val ConnectorLogger = "com.clickhouse.spark.client.NodeClient"
  private val ClientConfigLogger = "com.clickhouse.client.api.ClientConfigProperties"

  /** Builds a NodeClient with the given options and returns the WARN messages it produced. */
  private def warningsForOptions(options: (String, String)*): Seq[String] = {
    val optionMap = new util.HashMap[String, String]()
    options.foreach { case (k, v) => optionMap.put(k, v) }
    val nodeSpec = NodeSpec(
      _host = "localhost",
      _http_port = Some(8443),
      protocol = HTTP,
      options = optionMap
    )
    val (_, warnings) = captureWarnings(ConnectorLogger, ClientConfigLogger) {
      val client = NodeClient(nodeSpec)
      client.close()
    }
    warnings
  }

  private val UnknownKey = "definitely_not_a_ch_client_option"

  test("unrecognized client options are dropped with a warning") {
    // A typo must be reported, not swallowed. From clickhouse-java 0.9.7 on the client throws here
    // unless `NodeClient` passes `ignore_unknown_config_key=true`.
    val warnings = warningsForOptions(UnknownKey -> "x")

    assert(
      warnings.exists(_.contains(UnknownKey)),
      s"expected a warning about the unrecognized option `$UnknownKey`, got: ${warnings.mkString("; ")}"
    )
  }

  /** Runs `f` with a client of a local HTTP server that answers every request with `handler`. */
  private def withStubServer(
    queryTimeoutMs: Long,
    options: Map[String, String] = Map.empty
  )(handler: HttpExchange => Unit)(f: NodeClient => Unit): Unit = {
    val server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0)
    server.createContext(
      "/",
      new HttpHandler {
        override def handle(exchange: HttpExchange): Unit =
          try handler(exchange)
          finally exchange.close()
      }
    )
    server.start()
    try {
      // uncompressed, so the response can be plain text
      val nodeSpec = NodeSpec(
        "127.0.0.1",
        Some(server.getAddress.getPort),
        options = (options + ("compress" -> "false")).asJava
      )
      val client = NodeClient(nodeSpec, queryTimeoutMs)
      try f(client)
      finally client.close()
    } finally server.stop(0)
  }

  private def sendRows(exchange: HttpExchange, rows: Int = 1, pauseMs: Long = 0): Unit = {
    exchange.sendResponseHeaders(200, 0)
    (1 to rows).foreach { i =>
      exchange.getResponseBody.write(s"""{"a":$i}\n""".getBytes("UTF-8"))
      exchange.getResponseBody.flush()
      Thread.sleep(pauseMs)
    }
  }

  private def assertTimesOut(query: => Any): Unit = {
    val startNanos = System.nanoTime()
    val error = intercept[CHClientException](query)
    val elapsedMs = (System.nanoTime() - startNanos) / 1000000L

    val causes = Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).toList
    assert(causes.exists(_.isInstanceOf[SocketTimeoutException]), causes.mkString(" <- "))
    assert(elapsedMs < 5000, s"the query blocked the caller for ${elapsedMs}ms")
  }

  test("a metadata query fails after the query timeout when ClickHouse sends nothing") {
    val release = new CountDownLatch(1)
    withStubServer(queryTimeoutMs = 200)(_ => release.await(10, TimeUnit.SECONDS)) { client =>
      try assertTimesOut(client.syncQueryAndCheckOutputJSONEachRow("SELECT 1"))
      finally release.countDown()
    }
  }

  test("a metadata query fails after the query timeout when the response stalls") {
    val release = new CountDownLatch(1)
    withStubServer(queryTimeoutMs = 200) { exchange =>
      sendRows(exchange)
      release.await(10, TimeUnit.SECONDS)
    } { client =>
      try assertTimesOut(client.syncQueryAndCheckOutputJSONEachRow("SELECT 1"))
      finally release.countDown()
    }
  }

  test("a slow response that keeps sending data does not time out") {
    withStubServer(queryTimeoutMs = 500)(sendRows(_, rows = 8, pauseMs = 100)) { client =>
      assert(client.syncQueryAndCheckOutputJSONEachRow("SELECT 1").records.size === 8)
    }
  }

  test("the query timeout does not limit a scan") {
    withStubServer(queryTimeoutMs = 200) { exchange =>
      Thread.sleep(1000)
      sendRows(exchange)
    } { client =>
      Utils.tryWithResource(client.queryAndCheck("SELECT 1", "JSONEachRow")) { response =>
        assert(Source.fromInputStream(response.getInputStream, "UTF-8").mkString === "{\"a\":1}\n")
      }
    }
  }

  test("the socket_timeout option wins over the query timeout") {
    withStubServer(queryTimeoutMs = 200, options = Map("socket_timeout" -> "10000")) { exchange =>
      Thread.sleep(1000)
      sendRows(exchange)
    } { client =>
      assert(client.syncQueryAndCheckOutputJSONEachRow("SELECT 1").records.size === 1)
    }

    val release = new CountDownLatch(1)
    withStubServer(queryTimeoutMs = 60000, options = Map("socket_timeout" -> "200")) { _ =>
      release.await(10, TimeUnit.SECONDS)
    } { client =>
      try {
        assertTimesOut(client.syncQueryAndCheckOutputJSONEachRow("SELECT 1"))
        assertTimesOut(client.queryAndCheck("SELECT 1", "JSONEachRow"))
      } finally release.countDown()
    }
  }

  test("a socket_timeout in the query settings wins over the query timeout but not over the option") {
    val unlimited = Map("socket_timeout" -> "0")
    withStubServer(queryTimeoutMs = 200) { exchange =>
      Thread.sleep(1000)
      sendRows(exchange)
    } { client =>
      assert(client.syncQueryAndCheckOutputJSONEachRow("SELECT 1", unlimited).records.size === 1)
    }

    val release = new CountDownLatch(1)
    withStubServer(queryTimeoutMs = 60000, options = Map("socket_timeout" -> "200")) { _ =>
      release.await(10, TimeUnit.SECONDS)
    } { client =>
      try assertTimesOut(client.syncQueryAndCheckOutputJSONEachRow("SELECT 1", unlimited))
      finally release.countDown()
    }
  }

  test("a server error keeps its code") {
    withStubServer(queryTimeoutMs = 10000) { exchange =>
      val body = "Code: 60. DB::Exception: Unknown table".getBytes("UTF-8")
      exchange.getResponseHeaders.add("X-ClickHouse-Exception-Code", "60")
      exchange.sendResponseHeaders(404, body.length)
      exchange.getResponseBody.write(body)
    } { client =>
      assert(intercept[CHServerException](client.queryAndCheck("SELECT 1", "JSONEachRow")).code === 60)
      assert(intercept[CHServerException](client.syncQueryAndCheckOutputJSONEachRow("SELECT 1")).code === 60)
    }
  }
}
