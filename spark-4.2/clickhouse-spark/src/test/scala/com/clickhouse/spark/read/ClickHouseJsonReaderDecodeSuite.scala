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

import com.clickhouse.spark.exception.CHClientException
import com.clickhouse.spark.format.{JSONCompactEachRowWithNamesAndTypesStreamOutput, StreamOutput}
import com.clickhouse.spark.read.format.ClickHouseJsonReader
import com.clickhouse.spark.spec._
import com.clickhouse.spark.func.StaticFunctionRegistry
import com.fasterxml.jackson.databind.JsonNode
import org.apache.spark.sql.clickhouse.ReadOptions
import org.apache.spark.sql.types._
import org.scalatest.funsuite.AnyFunSuite

import java.io.ByteArrayInputStream
import java.nio.charset.StandardCharsets.UTF_8
import java.time.{LocalDateTime, ZoneId}

class ClickHouseJsonReaderDecodeSuite extends AnyFunSuite {

  private val errorText =
    "Code: 395. DB::Exception: Value passed to 'throwIf' function is non-zero: boom. (FUNCTION_THROW_IF_VALUE_IS_NON_ZERO)"

  private val twoColumns = new StructType().add("id", LongType).add("name", StringType)

  private val header = "[\"id\",\"name\"]\n[\"Int64\",\"String\"]\n"
  private val goodRows = "[1,\"a\"]\n[2,\"b\"]\n[3,\"c\"]\n"

  // the reader's streamOutput is replaced by a canned response, so no connection to ClickHouse is made
  private def reader(schema: StructType, body: String): ClickHouseJsonReader = {
    val job = scanJob().copy(readSchema = schema)
    new ClickHouseJsonReader(job, partition()) {
      override lazy val streamOutput: StreamOutput[Array[JsonNode]] =
        JSONCompactEachRowWithNamesAndTypesStreamOutput.deserializeStream(
          new ByteArrayInputStream(body.getBytes(UTF_8))
        )
    }
  }

  test("rows matching the read schema decode") {
    val r = reader(twoColumns, header + goodRows)
    val rows = Seq.newBuilder[(Long, String)]
    while (r.next()) { val row = r.get; rows += ((row.getLong(0), row.getUTF8String(1).toString)) }
    assert(rows.result() === Seq((1L, "a"), (2L, "b"), (3L, "c")))
  }

  test("a mid-stream ClickHouse error row fails with the ClickHouse error, not ArrayIndexOutOfBounds") {
    val r = reader(twoColumns, header + goodRows + s"""["$errorText"]\n""")
    (1 to 3).foreach { _ => assert(r.next()); r.get }
    assert(r.next())
    val e = intercept[CHClientException](r.get)
    assert(e.getMessage.contains("Code: 395. DB::Exception"))
    assert(e.getMessage.contains("boom"))
  }

  test("a one column String read schema decodes a mid-stream error row as data") {
    val schema = new StructType().add("id", StringType)
    val r = reader(schema, "[\"id\"]\n[\"String\"]\n[\"ok\"]\n" + s"""["$errorText"]\n""")
    // a one-value row is not a length mismatch here, so it is decoded as data
    assert(r.next() && r.get.getUTF8String(0).toString === "ok")
    assert(r.next() && r.get.getUTF8String(0).toString.startsWith("Code: 395"))
  }

  test("a mid-stream error row fails for a single column read schema of a non-text type") {
    val schema = new StructType().add("id", LongType)
    val r = reader(schema, "[\"id\"]\n[\"Int64\"]\n[7]\n" + s"""["$errorText"]\n""")
    assert(r.next() && r.get.getLong(0) === 7L)
    assert(r.next())
    val e = intercept[CHClientException](r.get)
    assert(e.getMessage.contains("Code: 395. DB::Exception"))
  }

  test("a row of the wrong length that is not a ClickHouse error fails with its content") {
    val r = reader(twoColumns, header + "[1,\"a\",\"extra\"]\n")
    assert(r.next())
    val e = intercept[CHClientException](r.get)
    assert(e.getMessage.contains("expected 2 values"))
    assert(e.getMessage.contains("""[1,"a","extra"]"""))
  }

  test("a short row that is not a ClickHouse error fails with its content") {
    val r = reader(twoColumns, header + "[1]\n")
    assert(r.next())
    val e = intercept[CHClientException](r.get)
    assert(e.getMessage.contains("but got 1: [1]"))
  }

  test("an empty read schema (COUNT(*)) still decodes the constant row") {
    val r = reader(new StructType(), "[\"1\"]\n[\"UInt8\"]\n[1]\n[1]\n")
    assert(r.next())
    assert(r.get.numFields === 1)
    assert(r.next())
    assert(!r.next())
  }

  test("an empty read schema still surfaces a mid-stream ClickHouse error row") {
    val r = reader(new StructType(), "[\"1\"]\n[\"UInt8\"]\n[1]\n" + s"""["$errorText"]\n""")
    assert(r.next())
    r.get
    assert(r.next())
    val e = intercept[CHClientException](r.get)
    assert(e.getMessage.contains("Code: 395. DB::Exception"))
  }

  private def tableSpec(): TableSpec = TableSpec(
    database = "db",
    name = "t",
    uuid = "",
    engine = "MergeTree",
    is_temporary = false,
    data_paths = Nil,
    metadata_path = "",
    metadata_modification_time = LocalDateTime.of(2026, 1, 1, 0, 0),
    dependencies_database = Nil,
    dependencies_table = Nil,
    create_table_query = "",
    engine_full = "MergeTree",
    partition_key = "",
    sorting_key = "",
    primary_key = "",
    sampling_key = "",
    storage_policy = "",
    total_rows = None,
    total_bytes = None,
    lifetime_rows = None,
    lifetime_bytes = None
  )

  private def partition(): ClickHouseInputPartition = ClickHouseInputPartition(
    table = tableSpec(),
    partition = NoPartitionSpec,
    filterByPartitionId = false,
    candidateNodes = NodeSpec("127.0.0.1"),
    partitionIdRange = None
  )

  private def scanJob(): ScanJobDescription = ScanJobDescription(
    node = NodeSpec("127.0.0.1"),
    tz = ZoneId.of("UTC"),
    tableSpec = tableSpec(),
    tableEngineSpec = MergeTreeEngineSpec(engine_clause = "MergeTree"),
    cluster = None,
    localTableSpec = None,
    localTableEngineSpec = None,
    readOptions = new ReadOptions(new java.util.HashMap[String, String]()),
    functionRegistry = StaticFunctionRegistry
  )
}
