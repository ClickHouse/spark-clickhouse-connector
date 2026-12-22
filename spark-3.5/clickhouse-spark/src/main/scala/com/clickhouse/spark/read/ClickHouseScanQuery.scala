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

import com.clickhouse.client.api.query.QueryResponse
import com.clickhouse.spark.Metrics.{BLOCKS_READ, BYTES_READ}
import com.clickhouse.spark.TaskMetric
import com.clickhouse.spark.client.{NodeClient, NodesClient}
import org.apache.spark.sql.catalyst.SQLConfHelper
import org.apache.spark.sql.clickhouse.ClickHouseSQLConf._
import org.apache.spark.sql.connector.metric.CustomTaskMetric
import org.apache.spark.sql.types.StructField

/**
 * The query of one scan task and its response, in any read format.
 *
 * @param formatSettings the ClickHouse settings the format is read with; those the user set win over them
 * @param selectItem how the SELECT reads a column, given the column as the SELECT names it
 * @param checkServer fails the read when the server it goes to cannot send its result in the format
 */
class ClickHouseScanQuery(
  scanJob: ScanJobDescription,
  part: ClickHouseInputPartition,
  format: String,
  formatSettings: Map[String, String] = Map.empty,
  selectItem: (String, StructField) => String = (column, _) => column,
  checkServer: NodeClient => Unit = _ => ()
) extends SQLConfHelper with AutoCloseable {

  // the server settings the user set, passed through in the SQL
  private val serverPassthroughSettings: Option[String] = conf.getConf(READ_SETTINGS)

  private lazy val nodesClient = NodesClient(part.candidateNodes, scanJob.readOptions.clientQueryTimeout)

  lazy val sql: String = {
    val readSchema = scanJob.readSchema
    val selectItems =
      if (readSchema.isEmpty) {
        "1" // for case like COUNT(*) which prunes all columns
      } else {
        readSchema.map { field =>
          val column = if (scanJob.groupByClause.isDefined) field.name else s"`${field.name}`"
          selectItem(column, field)
        }.mkString(", ")
      }
    s"""SELECT $selectItems
       |FROM `${part.table.database}`.`${part.table.name}`
       |${scanJob.whereClause(part.filterExpr)}
       |${scanJob.groupByClause.getOrElse("")}
       |${scanJob.orderByClause.getOrElse("")}
       |${scanJob.limit.map(n => s"LIMIT $n").getOrElse("")}
       |${serverPassthroughSettings.map(settings => s"SETTINGS $settings").getOrElse("")}
       |""".stripMargin
  }

  // volatile: Spark can ask for the metrics in another thread than the one that reads
  @volatile private var answer: Option[QueryResponse] = None

  /** Sent on first use, to a server that passed the check. */
  lazy val resp: QueryResponse = {
    val server = nodesClient.node // the same one for both: each call picks a node at random
    checkServer(server)
    val response = server.queryAndCheck(sql, format, formatSettings)
    answer = Some(response)
    response
  }

  /** None before ClickHouse answered: Spark asks after a failed read too, which must not send the query again. */
  def metrics: Array[CustomTaskMetric] = answer match {
    case None => Array.empty
    case Some(response) =>
      Array(
        TaskMetric(BLOCKS_READ, 0L), // response.getSummary.getStatistics.getBlocks
        TaskMetric(BYTES_READ, response.getReadBytes)
      )
  }

  override def close(): Unit = nodesClient.close()
}
