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

package org.apache.spark.sql.clickhouse.single

import com.clickhouse.spark.base.{ClickHouseCloudMixIn, ClickHouseSingleMixIn}
import org.apache.spark.SparkConf
import org.scalatest.tags.Cloud

import java.nio.charset.StandardCharsets

@Cloud
class ClickHouseCloudBinaryReaderSuite extends ClickHouseBinaryReaderSuite with ClickHouseCloudMixIn

class ClickHouseSingleBinaryReaderSuite extends ClickHouseBinaryReaderSuite with ClickHouseSingleMixIn

/**
 * Test suite for ClickHouse Binary Reader.
 * Uses binary format for reading data from ClickHouse.
 * All test cases are inherited from ClickHouseReaderTestBase.
 */
abstract class ClickHouseBinaryReaderSuite extends ClickHouseReaderTestBase {

  // Override to use binary format for reading
  override protected def sparkConf: SparkConf = super.sparkConf
    .set("spark.clickhouse.read.format", "binary")
    .set("spark.clickhouse.write.format", "arrow")

  // All tests are inherited from ClickHouseReaderTestBase
  // Additional binary-specific tests can be added here if needed

  test("decode BinaryType - FixedString keeps bytes that are not valid UTF-8") {
    withKVTable("test_db", "test_fixedstring_bytes", valueColDef = "Nullable(FixedString(4))") {
      (actualDb: String, actualTbl: String) =>
        runClickHouseSQL(
          s"""INSERT INTO $actualDb.test_fixedstring_bytes VALUES
             |(1, unhex('80FFC300')),
             |(2, NULL),
             |(3, 'abcd')
             |""".stripMargin
        )

        val df = readTableWithBothAPIs(actualDb, actualTbl, columns = "key, value", orderBy = Some("key"))
        val result = df.collect()
        assert(result.length == 3)
        assert(result(0).getAs[Array[Byte]](1).sameElements(Array(0x80, 0xff, 0xc3, 0x00).map(_.toByte)))
        assert(result(1).isNullAt(1))
        assert(result(2).getAs[Array[Byte]](1).sameElements("abcd".getBytes(StandardCharsets.UTF_8)))
    }
  }

  test("decode BinaryType - FixedString next to an array of nullable strings") {
    withKVTable(
      "test_db",
      "test_fixedstring_nullable_array",
      keyColDef = "FixedString(4)",
      valueColDef = "Array(Nullable(String))"
    ) { (actualDb: String, actualTbl: String) =>
      runClickHouseSQL(
        s"""INSERT INTO $actualDb.test_fixedstring_nullable_array VALUES
           |('abcd', ['a', NULL]),
           |(unhex('80FFC300'), [])
           |""".stripMargin
      )

      val df = readTableWithBothAPIs(actualDb, actualTbl, columns = "key, value", orderBy = Some("key"))
      val result = df.collect()
      assert(result.length == 2)
      assert(result(0).getSeq[String](1) == Seq("a", null))
      assert(result(0).getAs[Array[Byte]](0).sameElements("abcd".getBytes(StandardCharsets.UTF_8)))
      assert(result(1).getSeq[String](1).isEmpty)
      assert(result(1).getAs[Array[Byte]](0).sameElements(Array(0x80, 0xff, 0xc3, 0x00).map(_.toByte)))
    }
  }
}
