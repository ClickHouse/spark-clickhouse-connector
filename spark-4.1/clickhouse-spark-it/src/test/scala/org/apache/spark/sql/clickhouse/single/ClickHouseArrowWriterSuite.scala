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

import com.clickhouse.spark.base.ClickHouseSingleMixIn
import org.apache.spark.SparkConf

class ClickHouseSingleArrowWriterSuite extends ClickHouseArrowWriterSuite with ClickHouseSingleMixIn

abstract class ClickHouseArrowWriterSuite extends ClickHouseWriterTestBase {

  override protected def sparkConf: SparkConf = super.sparkConf
    .set("spark.clickhouse.write.format", "arrow")
    .set("spark.clickhouse.read.format", "json")

  // Arrow writer supports VariantType for JSON-only data (via workaround),
  // but does not support mixed types with variant_types option - skip those tests
  override def test(testName: String, testTags: org.scalatest.Tag*)(testFun: => Any)(implicit
    pos: org.scalactic.source.Position
  ): Unit =
    if (testName.startsWith("write VariantType with variant_types")) {
      ignore(testName, testTags: _*)(testFun)(pos)
    } else {
      super.test(testName, testTags: _*)(testFun)(pos)
    }

  /** The type of a path of a JSON column, and a document that has the timestamp there. */
  private val timestampPaths = Seq[(String, String => String)](
    "DateTime64(3)" -> (timestamp => s"""{"v":"$timestamp"}"""),
    "Nullable(DateTime64(3))" -> (timestamp => s"""{"v":"$timestamp"}"""),
    "Array(DateTime64(3))" -> (timestamp => s"""{"v":["$timestamp"]}"""),
    "Map(String, DateTime64(3))" -> (timestamp => s"""{"v":{"k":"$timestamp"}}""")
  )

  timestampPaths.foreach { case (pathType, document) =>
    def write(timestamp: String): Unit =
      withKVTable("test_db", "test_json_timestamp_path", valueColDef = s"JSON(v $pathType)") {
        (actualDb: String, actualTbl: String) =>
          spark.sql(s"SELECT 1 AS key, parse_json('${document(timestamp)}') AS value")
            .writeTo(s"$actualDb.$actualTbl").append()
          withNodeClient() { client =>
            val stored =
              client.syncQueryAndCheckOutputJSONEachRow(s"SELECT toString(value) AS v FROM $actualDb.$actualTbl")
            assert(stored.records.map(_.get("v").asText) === Seq(document("2026-12-16 13:32:47.736")))
          }
      }

    test(s"write 2026-12-16 13:32:47.736 to a JSON path of type $pathType") {
      write("2026-12-16 13:32:47.736")
    }

    test(s"write 2026-12-16T13:32:47.736Z to a JSON path of type $pathType") {
      assume(serverVersion.isNewerOrEqualTo("26.5"), "ClickHouse accepts ISO 8601 by default from 26.5")
      // ClickHouse 26.7 fails to insert it as Arrow: https://github.com/ClickHouse/ClickHouse/issues/143499
      if (serverVersion.isNewerOrEqualTo("26.7") && serverVersion.isOlderThan("26.8"))
        pendingUntilFixed(write("2026-12-16T13:32:47.736Z"))
      else write("2026-12-16T13:32:47.736Z")
    }
  }
}
