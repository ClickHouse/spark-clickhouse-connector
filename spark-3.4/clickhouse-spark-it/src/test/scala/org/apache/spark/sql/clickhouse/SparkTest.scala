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

package org.apache.spark.sql.clickhouse

import com.clickhouse.spark.base.ClickHouseRetryMixIn

import org.apache.spark.SparkConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.{DataFrame, QueryTest}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2ScanRelation
import com.clickhouse.spark.ClickHouseCommandRunner
import com.clickhouse.spark.read.{ClickHouseBatchScan, ClickHouseInputPartition}

import java.sql.{Date, Timestamp}
import java.time.Instant

trait SparkTest extends QueryTest with SharedSparkSession {

  def cmdRunnerOptions: Map[String, String]

  /**
   * @param text format yyyy-[m]m-[d]d
   * @return A SQL Date
   */
  def date(text: String): Date = Date.valueOf(text)

  /**
   * @param text format 2007-12-03T10:15:30.00Z
   * @return A SQL Timestamp
   */
  def timestamp(text: String): Timestamp = Timestamp.from(Instant.parse(text))

  override protected def sparkConf: SparkConf = super.sparkConf
    .setMaster("local[2]")
    .setAppName("spark-ut")
    .set("spark.ui.enabled", "false")
    .set("spark.driver.host", "localhost")
    .set("spark.driver.memory", "500M")
    .set("spark.sql.catalogImplementation", "in-memory")
    .set("spark.sql.codegen.wholeStage", "false")
    .set("spark.sql.shuffle.partitions", "2")
    // downstream repos compile these fixtures without the Gradle DO_NOT_TRACK env
    .set("spark.clickhouse.sendAnonymousUsageStats", "false")

  def runClickHouseSQL(sql: String, options: Map[String, String] = cmdRunnerOptions): DataFrame = {
    def run(): DataFrame = spark.executeCommand(classOf[ClickHouseCommandRunner].getName, sql, options)
    try run()
    catch {
      // Cloud sometimes fails the first insert into a new table with ZNODEEXISTS and rolls it back; retry once
      case e: Exception if Option(e.getMessage).exists(_.contains("ZNODEEXISTS")) =>
        Thread.sleep(1000)
        run()
    }
  }

  protected def createDatabaseWithRetry(db: String, maxRetries: Int = 5): Unit =
    ClickHouseRetryMixIn.createDatabaseWithRetry(db, runClickHouseSQL(_), maxRetries)

  protected def dropDatabaseWithRetry(db: String, maxRetries: Int = 5): Unit =
    ClickHouseRetryMixIn.dropDatabaseWithRetry(db, runClickHouseSQL(_), maxRetries)

  protected def dropTableWithRetry(db: String, tbl: String, maxRetries: Int = 5): Unit =
    ClickHouseRetryMixIn.dropTableWithRetry(db, tbl, runClickHouseSQL(_), maxRetries)

  def autoCleanupTable(
    database: String,
    table: String,
    cleanup: Boolean = true
  )(block: (String, String) => Unit): Unit =
    try {
      spark.sql(s"CREATE DATABASE IF NOT EXISTS `$database`")
      block(database, table)
    } finally if (cleanup) {
        spark.sql(s"DROP TABLE IF EXISTS `$database`.`$table`")
        spark.sql(s"DROP DATABASE IF EXISTS `$database` CASCADE")
      }

  def withClickHouseSingleIdTable(
    database: String,
    table: String,
    cleanup: Boolean = true
  )(block: (String, String) => Unit): Unit = autoCleanupTable(database, table, cleanup) { (database, table) =>
    spark.sql(
      s"""CREATE TABLE IF NOT EXISTS `$database`.`$table` (
         |  id Long NOT NULL
         |) USING ClickHouse
         |TBLPROPERTIES (
         |  engine = 'MergeTree()',
         |  order_by = 'id',
         |  settings.index_granularity = 8192
         |)
         |""".stripMargin
    )
    block(database, table)
  }

  /** The input partitions of every ClickHouse scan in `df`'s plan. */
  def inputPartitions(df: DataFrame): Seq[ClickHouseInputPartition] =
    df.queryExecution.optimizedPlan.collect { case relation: DataSourceV2ScanRelation => relation.scan }
      .flatMap { case scan: ClickHouseBatchScan => scan.inputPartitions }

  // for debugging webui
  protected def infiniteLoop(): Unit = while (true) {
    Thread.sleep(1000)
    spark.catalog.listTables()
  }
}
