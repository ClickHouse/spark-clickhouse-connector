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

// under `com.clickhouse.spark` (unlike the sibling suites) to reach the `private[spark]` analytics classes
package com.clickhouse.spark.single

import com.clickhouse.spark.base.{ClickHouseCloudMixIn, ClickHouseSingleMixIn}
import com.clickhouse.spark.read.{ClickHouseBatchScan, ScanJobDescription}
import com.clickhouse.spark.write.{ClickHouseBatchWrite, WriteJobDescription}
import com.clickhouse.spark.telemetry.UserAnalyticsFactory
import com.clickhouse.spark.{ClickHouseCatalog, ClickHouseTable}
import org.apache.spark.SPARK_VERSION
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.clickhouse.ClickHouseSQLConf.SEND_ANONYMOUS_USAGE_STATS
import org.apache.spark.sql.clickhouse.single.SparkClickHouseSingleTest
import org.apache.spark.sql.clickhouse.{ReadOptions, WriteOptions}
import org.apache.spark.sql.connector.catalog.Identifier
import org.apache.spark.sql.connector.write.PhysicalWriteInfo
import org.apache.spark.sql.execution.streaming.runtime.MemoryStream
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.scalatest.tags.Cloud

import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.security.MessageDigest
import java.util.UUID

@Cloud
class ClickHouseCloudUserAnalyticsEventsSuite extends UserAnalyticsEventsSuite with ClickHouseCloudMixIn

class ClickHouseSingleUserAnalyticsEventsSuite extends UserAnalyticsEventsSuite with ClickHouseSingleMixIn

abstract class UserAnalyticsEventsSuite extends SparkClickHouseSingleTest {

  // independent re-implementations, so the assertions do not reuse the production derivations
  private def expectedSha256Hex16(value: String): String =
    MessageDigest.getInstance("SHA-256")
      .digest(value.getBytes(StandardCharsets.UTF_8))
      .map(b => f"$b%02x").mkString.take(16)

  private def expectedTableId(uuid: String): String = uuid.toLowerCase.replace("-", "").take(16)

  /** Loads the table through the production catalog path: `initialize` + `loadTable`. */
  private def loadClickHouseTable(db: String, tbl: String): ClickHouseTable = {
    val catalogOptions = new java.util.HashMap[String, String]()
    cmdRunnerOptions.foreach { case (key, value) => catalogOptions.put(key, value) }
    val catalog = new ClickHouseCatalog()
    catalog.initialize("clickhouse", new CaseInsensitiveStringMap(catalogOptions))
    catalog.loadTable(Identifier.of(Array(db), tbl)).asInstanceOf[ClickHouseTable]
  }

  /** Ground truth fetched from the live server, independently of the catalog metadata. */
  private def tableUuidAndEngine(db: String, tbl: String): (String, String) = {
    var uuidAndEngine: (String, String) = null
    withNodeClient() { client =>
      val row = client.syncQueryAndCheckOutputJSONEachRow(
        s"SELECT uuid, engine FROM system.tables WHERE database = '$db' AND name = '$tbl'"
      ).records.head
      uuidAndEngine = (row.get("uuid").asText, row.get("engine").asText)
    }
    uuidAndEngine
  }

  /**
   * Ground truth fetched from the live server. Each Cloud request can reach a different replica, and replicas can run
   * different versions (e.g. during a rolling upgrade), so on Cloud this is the version of every replica.
   */
  private def liveServerVersions(): Set[String] = {
    val source = if (isCloud) "clusterAllReplicas('default', system.one)" else "system.one"
    var versions: Set[String] = Set.empty
    withNodeClient() { client =>
      val output = client.syncQueryAndCheckOutputJSONEachRow(s"SELECT DISTINCT version() AS version FROM $source")
      versions = output.records.map(_.get("version").asText).toSet
    }
    versions
  }

  private def scanJob(table: ClickHouseTable, readOptions: ReadOptions): ScanJobDescription =
    ScanJobDescription(
      node = table.node,
      tz = table.tz,
      tableSpec = table.spec,
      tableEngineSpec = table.engineSpec,
      cluster = table.cluster,
      localTableSpec = table.localTableSpec,
      localTableEngineSpec = table.localTableEngineSpec,
      readOptions = readOptions,
      functionRegistry = table.functionRegistry
    )

  private def writeJob(table: ClickHouseTable, writeOptions: WriteOptions): WriteJobDescription =
    WriteJobDescription(
      queryId = UUID.randomUUID().toString,
      tableSchema = table.schema,
      metadataSchema = new StructType(),
      dataSetSchema = table.schema,
      node = table.node,
      tz = table.tz,
      tableSpec = table.spec,
      tableEngineSpec = table.engineSpec,
      cluster = table.cluster,
      localTableSpec = table.localTableSpec,
      localTableEngineSpec = table.localTableEngineSpec,
      shardingKey = table.shardingKey,
      partitionKey = table.partitionKey,
      sortingKey = table.sortingKey,
      writeOptions = writeOptions,
      writeSettings = Map.empty,
      functionRegistry = table.functionRegistry
    )

  private def options(entries: (String, String)*): java.util.Map[String, String] = {
    val map = new java.util.HashMap[String, String]()
    entries.foreach { case (key, value) => map.put(key, value) }
    map
  }

  private val onePartition: PhysicalWriteInfo = new PhysicalWriteInfo {
    override def numPartitions(): Int = 1
  }

  test("the production read and write hooks report one event carrying the job's metadata") {
    withSimpleTable("usage_stats_db", "usage_stats_tbl", writeData = true) { (db, tbl) =>
      spark.sql(s"SELECT * FROM `$db`.`$tbl`").collect() // a real job: the analytics-wired plan serializes and runs

      val table = loadClickHouseTable(db, tbl)
      val (uuid, engine) = tableUuidAndEngine(db, tbl)
      val serverVersions = liveServerVersions()
      assert(table.spec.uuid === uuid)

      val enabled = options(SEND_ANONYMOUS_USAGE_STATS.key -> "true") // the shared IT conf turns reporting off
      val readCapture = UserAnalyticsFactory.createCapture()
      new ClickHouseBatchScan(
        scanJob(table, new ReadOptions(enabled)),
        readCapture,
        tableColumns = Map.empty,
        defaultParallelism = 1
      ).createReaderFactory
      assert(readCapture.events.map(_.event) === Seq("read"))

      val writeCapture = UserAnalyticsFactory.createCapture()
      val write =
        new ClickHouseBatchWrite(writeJob(table, new WriteOptions(enabled)), isOverwrite = false, writeCapture)
      write.createBatchWriterFactory(onePartition)
      assert(writeCapture.events.map(_.event) === Seq("write"))

      val readEvent = readCapture.events.head
      val writeEvent = writeCapture.events.head
      Seq(readEvent, writeEvent).foreach { event =>
        assert(event.sparkVersion === SPARK_VERSION)
        assert(event.appNameHash === Some(expectedSha256Hex16(spark.sparkContext.appName)))
        assert(event.tableId === Some(expectedTableId(uuid)))
        assert(event.engine === engine)
        // recorded by the catalog's connection check, which may have reached any replica
        assert(event.serverVersion.isDefined)
        assert(serverVersions.contains(event.serverVersion.get))

        // this suite runs against the fat runtime jar: the versions must survive its composite
        // `<spark>_<scala>_<connector>` manifest, so no `_` may leak through
        val params = event.toParams.toMap
        assert(params("connector_version") !== "unknown")
        assert(!params("connector_version").contains("_"))
        assert(params("client_version").matches("""\d+\.\d+\.\d+.*"""))
        assert(!params("client_version").contains("_"))

        assert(params("language_version") === sys.props("java.version"))
        assert(params("execution_mode") === "unknown") // built on the test thread, not a micro-batch
      }
      assert(readEvent.format === spark.conf.get("spark.clickhouse.read.format"))
      assert(writeEvent.format === spark.conf.get("spark.clickhouse.write.format"))
      assert(readEvent.convertLocal.toString === spark.conf.get("spark.clickhouse.read.distributed.convertLocal"))
      assert(writeEvent.convertLocal.toString === spark.conf.get("spark.clickhouse.write.distributed.convertLocal"))
      assert(readEvent.readSplitStrategy === Some(spark.conf.get("spark.clickhouse.read.taskSplitStrategy")))
      assert(writeEvent.readSplitStrategy === None)
    }
  }

  test("an event reported from a foreachBatch micro-batch is flagged as streaming") {
    withSimpleTable("usage_stats_db", "usage_stats_streaming", writeData = false) { (db, tbl) =>
      val table = loadClickHouseTable(db, tbl)
      val enabled = options(SEND_ANONYMOUS_USAGE_STATS.key -> "true")
      val writeCapture = UserAnalyticsFactory.createCapture()
      // runs on Spark's micro-batch thread, where a user's foreachBatch write plans its write
      val perBatch: (DataFrame, Long) => Unit = (_, _) =>
        new ClickHouseBatchWrite(writeJob(table, new WriteOptions(enabled)), isOverwrite = false, writeCapture)
          .createBatchWriterFactory(onePartition)

      import testImplicits._
      val input = MemoryStream[Int]
      input.addData(1)
      val query = input.toDF().writeStream
        .foreachBatch(perBatch)
        .option("checkpointLocation", Files.createTempDirectory("usage-stats-streaming").toString)
        .start()
      try query.processAllAvailable()
      finally query.stop()

      assert(writeCapture.events.map(_.toParams.toMap.apply("execution_mode")) === Seq("streaming"))
    }
  }

  test("spark.clickhouse.sendAnonymousUsageStats=false suppresses reporting") {
    withSimpleTable("usage_stats_db", "usage_stats_opt_out", writeData = false) { (db, tbl) =>
      val table = loadClickHouseTable(db, tbl)
      val disabled = options(SEND_ANONYMOUS_USAGE_STATS.key -> "false")

      val readCapture = UserAnalyticsFactory.createCapture()
      new ClickHouseBatchScan(
        scanJob(table, new ReadOptions(disabled)),
        readCapture,
        tableColumns = Map.empty,
        defaultParallelism = 1
      ).createReaderFactory

      val writeCapture = UserAnalyticsFactory.createCapture()
      new ClickHouseBatchWrite(writeJob(table, new WriteOptions(disabled)), isOverwrite = false, writeCapture)
        .createBatchWriterFactory(onePartition)

      assert(readCapture.events.isEmpty)
      assert(writeCapture.events.isEmpty)
    }
  }
}
