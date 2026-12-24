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
import com.clickhouse.spark.LogCaptureHelper
import com.clickhouse.spark.exception.{CHClientException, CHServerException}
import com.clickhouse.spark.spec.NodeSpec
import com.sun.net.httpserver.{HttpExchange, HttpHandler, HttpServer}
import org.scalatest.funsuite.AnyFunSuite

import java.io.ByteArrayInputStream
import java.net.InetSocketAddress
import java.util
import java.util.concurrent.{CountDownLatch, TimeUnit, TimeoutException}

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
    options: util.Map[String, String] = util.Collections.emptyMap()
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
      val nodeSpec = NodeSpec("127.0.0.1", Some(server.getAddress.getPort), options = options)
      val client = NodeClient(nodeSpec, queryTimeoutMs)
      try f(client)
      finally client.close()
    } finally server.stop(0)
  }

  test("a query without a response fails after the query timeout") {
    val releaseResponse = new CountDownLatch(1)
    withStubServer(queryTimeoutMs = 200) { exchange =>
      releaseResponse.await(10, TimeUnit.SECONDS)
      exchange.sendResponseHeaders(200, -1)
    } { client =>
      try
        Seq[() => Any](
          () => client.queryAndCheck("SELECT sleep(3)", "JSONEachRow"),
          () => client.syncQueryAndCheckOutputJSONEachRow("SELECT sleep(3)")
        ).foreach { query =>
          val startNanos = System.nanoTime()
          val error = intercept[CHClientException](query())
          val elapsedMs = (System.nanoTime() - startNanos) / 1000000L

          assert(error.getCause.isInstanceOf[TimeoutException])
          assert(error.getMessage.contains("200 ms"))
          assert(elapsedMs < 5000, s"the query blocked the caller for ${elapsedMs}ms")
        }
      finally releaseResponse.countDown()
    }
  }

  test("the async option does not turn off the query timeout") {
    val releaseResponse = new CountDownLatch(1)
    withStubServer(queryTimeoutMs = 200, options = util.Collections.singletonMap("async", "false")) { exchange =>
      releaseResponse.await(10, TimeUnit.SECONDS)
      exchange.sendResponseHeaders(200, -1)
    } { client =>
      try {
        Seq(Map.empty[String, String], Map("async" -> "false")).foreach { settings =>
          val error = intercept[CHClientException](client.queryAndCheck("SELECT sleep(3)", "JSONEachRow", settings))
          assert(error.getCause.isInstanceOf[TimeoutException])
        }
        assert(!client.ping())
      } finally releaseResponse.countDown()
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

      val data = new ByteArrayInputStream("{}".getBytes("UTF-8"))
      client.syncInsertOutputJSONEachRow("db", "t", "JSONEachRow", data) match {
        case Left(error: CHServerException) => assert(error.code === 60)
        case other => fail(s"expected a server error, got: $other")
      }
    }
  }
}
