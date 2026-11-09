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

import com.clickhouse.spark.client.NodeClient
import com.clickhouse.spark.exception.CHClientException
import com.clickhouse.spark.read.format.{ClickHouseBinaryReader, ClickHouseJsonReader}
import com.clickhouse.spark.spec.{DistributedEngineSpec, NoPartitionSpec, TableEngineSpec}
import com.clickhouse.spark.{BlocksReadMetric, BytesReadMetric, ClickHouseHelper, Logging, SQLHelper, Utils}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.{InternalRow, SQLConfHelper}
import org.apache.spark.sql.clickhouse.{ClickHouseUnsupportedType, ExprUtils}
import org.apache.spark.sql.clickhouse.ClickHouseSQLConf._
import org.apache.spark.sql.connector.expressions.{Expressions, NamedReference, SortOrder => V2SortOrder, Transform}
import org.apache.spark.sql.connector.expressions.aggregate.{Aggregation, Count, CountStar}
import org.apache.spark.sql.connector.metric.CustomMetric
import org.apache.spark.sql.connector.read._
import org.apache.spark.sql.connector.read.partitioning.{Partitioning, UnknownPartitioning}
import org.apache.spark.sql.sources.{AlwaysTrue, Filter}
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, StructType}
import com.clickhouse.spark._
import com.clickhouse.spark.telemetry.{UserAnalytics, UserAnalyticsEvents, UserAnalyticsFactory}
import com.clickhouse.spark.expr.ExprRender
import com.clickhouse.spark.spec._

import scala.util.control.NonFatal

class ClickHouseScanBuilder(
  scanJob: ScanJobDescription,
  physicalSchema: StructType,
  metadataSchema: StructType,
  partitionTransforms: Array[Transform]
) extends ScanBuilder
    with SupportsPushDownTopN
    with SupportsPushDownLimit
    with SupportsPushDownFilters
    with SupportsPushDownAggregates
    with SupportsPushDownRequiredColumns
    with ClickHouseHelper
    with SQLHelper
    with SQLConfHelper
    with Logging {

  private val reservedMetadataSchema: StructType = StructType(
    metadataSchema.dropWhile(field => physicalSchema.fields.map(_.name).contains(field.name))
  )

  private var _readSchema: StructType = StructType(
    physicalSchema.fields ++ reservedMetadataSchema.fields
  )

  private var _limit: Option[Int] = None

  override def pushLimit(limit: Int): Boolean = {
    this._limit = Some(limit)
    true
  }

  private var _orderByClause: Option[String] = None

  override def pushTopN(orders: Array[V2SortOrder], limit: Int): Boolean = {
    if (!conf.getConf(READ_PUSHDOWN_TOP_N)) return false

    val translated = orders.map(o => ExprUtils.toClickHouseSortOrderOpt(o, scanJob.functionRegistry))
    if (translated.exists(_.isEmpty)) return false

    this._orderByClause =
      Some(translated.flatten.map(ExprRender.renderOrder).mkString("ORDER BY ", ", ", ""))
    this._limit = Some(limit)
    true
  }

  // Each ClickHouse input partition runs its own `ORDER BY ... LIMIT n`, returning a local
  // top-N. Spark must perform the final global merge across partitions, so we always
  // report the pushdown as partial.
  override def isPartiallyPushed: Boolean = true

  private var _pushedFilters = Array.empty[Filter]

  override def pushedFilters: Array[Filter] = this._pushedFilters

  override def pushFilters(filters: Array[Filter]): Array[Filter] = {
    val (pushed, unSupported) = filters.partition(f => compileFilter(f).isDefined)
    this._pushedFilters = pushed
    unSupported
  }

  private var _pushedGroupByCols: Option[Array[String]] = None
  // GROUP BY, or HAVING count() > 0 for an aggregation without one; see pushAggregation
  private var _groupByClause: Option[String] = None

  /** Array, Map and Tuple columns, whose MIN/MAX cannot be made NULL on every server; see compileAggregate. */
  private def containerColumns: Set[String] = physicalSchema.collect {
    case f if isContainerType(f.dataType) => f.name
  }.toSet

  private def isContainerType(dataType: DataType): Boolean = dataType match {
    case _: ArrayType | _: MapType | _: StructType => true
    case _ => false
  }

  /** Such aggregations must be declined - pushing them fails Spark's output-schema assertion. */
  private def referencesUnsupportedColumn(aggregation: Aggregation): Boolean = {
    val unsupportedColumnNames = ClickHouseUnsupportedType.unsupportedColumns(physicalSchema).map(_._1).toSet
    (aggregation.aggregateExpressions ++ aggregation.groupByExpressions)
      .flatMap(_.references.map(_.fieldNames.head))
      .exists(unsupportedColumnNames.contains)
  }

  override def pushAggregation(aggregation: Aggregation): Boolean = {
    if (referencesUnsupportedColumn(aggregation)) return false

    // A task that matches nothing must not contribute ClickHouse's empty-set defaults to Spark's
    // merge; see compileAggregate. With a GROUP BY it returns no group, and without one
    // `HAVING count() > 0` drops its row - unless there is a COUNT, whose 0 row Spark needs.
    val grouped = aggregation.groupByExpressions.nonEmpty
    val counts = aggregation.aggregateExpressions.exists {
      case _: Count | _: CountStar => true
      case _ => false
    }
    val nullIfEmpty = !grouped && counts
    val compiledAggs = aggregation.aggregateExpressions.flatMap(compileAggregate(_, nullIfEmpty, containerColumns))
    if (compiledAggs.length != aggregation.aggregateExpressions.length) return false

    val compiledGroupByCols = aggregation.groupByExpressions.map(_.toString)

    // The column names here are already quoted and can be used to build sql string directly.
    // e.g. [`DEPT`, `NAME`, MAX(`SALARY`), MIN(`BONUS`)] =>
    //        SELECT `DEPT`, `NAME`, MAX(`SALARY`), MIN(`BONUS`)
    //        FROM `test`.`employee`
    //        WHERE 1=0
    //        GROUP BY `DEPT`, `NAME`
    val compiledSelectItems = compiledGroupByCols ++ compiledAggs
    val groupByClause =
      if (grouped) "GROUP BY " + compiledGroupByCols.mkString(", ")
      else if (nullIfEmpty) ""
      else "HAVING count() > 0"
    val aggQuery =
      s"""SELECT ${compiledSelectItems.mkString(", ")}
         |FROM ${quoted(scanJob.tableSpec.database)}.${quoted(scanJob.tableSpec.name)}
         |WHERE 1=0
         |$groupByClause
         |""".stripMargin
    try {
      val queryTimeoutMs = scanJob.readOptions.clientQueryTimeout
      _readSchema = Utils.tryWithResource(NodeClient(scanJob.node, queryTimeoutMs)) { implicit nodeClient: NodeClient =>
        val fields = (getQueryOutputSchema(aggQuery) zip compiledSelectItems)
          .map { case (structField, colExpr) => structField.copy(name = colExpr) }
        StructType(fields)
      }
      _pushedGroupByCols = Some(compiledGroupByCols)
      _groupByClause = Some(groupByClause)
      true
    } catch {
      case NonFatal(e) =>
        log.error("Failed to push down aggregation to ClickHouse", e)
        false
    }
  }

  override def pruneColumns(requiredSchema: StructType): Unit = {
    val requiredCols = requiredSchema.map(_.name)
    this._readSchema = StructType(_readSchema.filter(field => requiredCols.contains(field.name)))
  }

  /** The pruned read schema must not contain placeholder [[ClickHouseUnsupportedType]] columns. */
  private def validateReadSchema(): Unit = {
    val unsupportedColumns = ClickHouseUnsupportedType.unsupportedColumns(_readSchema)
    if (unsupportedColumns.nonEmpty) {
      throw CHClientException(
        s"Can not read columns with unsupported ClickHouse types: " +
          s"${ColumnUtils.renderColumns(unsupportedColumns)}. " +
          "Select only the supported columns explicitly instead of referencing these columns (e.g. via SELECT *)."
      )
    }
  }

  // without GROUP BY, an empty task still returns a row of ClickHouse's defaults (not NULL) that Spark merges in
  private def taskSplitStrategy: String =
    if (_pushedGroupByCols.exists(_.isEmpty)) TASK_SPLIT_STRATEGY_ONE_TASK else scanJob.readOptions.taskSplitStrategy

  override def build(): Scan = {
    validateReadSchema()
    new ClickHouseBatchScan(
      scanJob.copy(
        readSchema = _readSchema,
        filtersExpr = compileFilters(AlwaysTrue :: pushedFilters.toList),
        groupByClause = _groupByClause,
        orderByClause = _orderByClause,
        limit = _limit
      ),
      UserAnalyticsFactory.create(),
      taskSplitStrategy = taskSplitStrategy,
      tableColumns = physicalSchema.fieldNames.toSet,
      pushedFilters = pushedFilters
    )
  }
}

class ClickHouseBatchScan(
  scanJob: ScanJobDescription,
  @transient private val userAnalytics: UserAnalytics,
  taskSplitStrategy: String = TASK_SPLIT_STRATEGY_PARTITION,
  tableColumns: Set[String] = Set.empty,
  pushedFilters: Array[Filter] = Array.empty
) extends Scan with Batch
    with SupportsReportPartitioning
    with SupportsRuntimeFiltering
    with PartitionReaderFactory
    with ClickHouseHelper
    with SQLHelper {

  private var runtimeFilters: Array[Filter] = Array.empty

  val database: String = scanJob.database
  val table: String = scanJob.table

  private val queryTimeoutMs: Long = scanJob.readOptions.clientQueryTimeout

  lazy val inputPartitions: Array[ClickHouseInputPartition] = {
    val partitions = scanJob.tableEngineSpec match {
      case _: TableEngineSpec if taskSplitStrategy == TASK_SPLIT_STRATEGY_ONE_TASK =>
        Array(wholeTablePartition)
      case DistributedEngineSpec(_, _, local_db, local_table, _, _) if scanJob.readOptions.convertDistributedToLocal =>
        scanJob.cluster.get.shards.flatMap { shardSpec =>
          Utils.tryWithResource(NodeClient(shardSpec.nodes.head, queryTimeoutMs)) { implicit nodeClient: NodeClient =>
            // per-shard _partition_id ranges, see ClickHouseInputPartition.plan
            ClickHouseInputPartition.plan(
              scanJob.localTableSpec.get,
              queryPartitionSpec(local_db, local_table),
              scanJob.readOptions.splitByPartitionId,
              shardSpec // TODO pickup preferred
            )
          }
        }
      case _: DistributedEngineSpec if scanJob.readOptions.useClusterNodesForDistributed =>
        throw CHClientException(
          s"${READ_DISTRIBUTED_USE_CLUSTER_NODES.key} is not supported yet."
        )
      case _: DistributedEngineSpec =>
        // we can not collect all partitions from single node, thus should treat table as no partitioned table
        Array(wholeTablePartition)
      case _: TableEngineSpec if taskSplitStrategy == TASK_SPLIT_STRATEGY_PARTITION =>
        Utils.tryWithResource(NodeClient(scanJob.node, queryTimeoutMs)) { implicit nodeClient: NodeClient =>
          queryPartitionSpec(database, table).map { partitionSpec =>
            ClickHouseInputPartition(
              scanJob.tableSpec,
              partitionSpec,
              scanJob.readOptions.splitByPartitionId,
              scanJob.node // TODO pickup preferred
            )
          }
        }.toArray
      case _: TableEngineSpec =>
        Utils.tryWithResource(NodeClient(scanJob.node, queryTimeoutMs)) { implicit nodeClient: NodeClient =>
          primaryKeyRanges match {
            case Some(ranges) => ranges.map { range =>
                ClickHouseInputPartition(
                  scanJob.tableSpec,
                  NoPartitionSpec,
                  scanJob.readOptions.splitByPartitionId,
                  scanJob.node,
                  keyRange = Some(range)
                )
              }.toArray
            case None => Array(wholeTablePartition)
          }
        }
    }
    if (partitions.length == 1 && taskSplitStrategy != TASK_SPLIT_STRATEGY_ONE_TASK) {
      log.warn(s"Reading $database.$table as a single partition, which may impact read performance")
    }
    partitions
  }

  // the whole table in one task; for a Distributed table, through the Distributed engine
  private def wholeTablePartition: ClickHouseInputPartition =
    ClickHouseInputPartition(scanJob.tableSpec, NoPartitionSpec, scanJob.readOptions.splitByPartitionId, scanJob.node)

  private def primaryKeyRanges(implicit nodeClient: NodeClient): Option[Seq[PrimaryKeyRange]] = {
    val filters = pushedFilters.toSeq.flatMap(f => compileFilter(f).map(_ -> f.references.toSet))
    val slices = scanJob.readOptions.parallelism.getOrElse(3 * SparkSession.active.sparkContext.defaultParallelism)
    PrimaryKeyRange.plan(scanJob.tableSpec, tableColumns, filters, slices)
  }

  override def toBatch: Batch = this

  // may contains meta columns
  override def readSchema(): StructType = scanJob.readSchema

  override def planInputPartitions: Array[InputPartition] = inputPartitions.toArray

  // TODO KeyGroupedPartitioning
  override def outputPartitioning(): Partitioning = new UnknownPartitioning(inputPartitions.length)

  override def createReaderFactory: PartitionReaderFactory = {
    // may run more than once per scan (e.g. AQE reuse); the sink reports each table once
    // never runs on executors, where the @transient sink would be null; Option is just-in-case
    Option(userAnalytics).foreach(
      _.reportJobRun(UserAnalyticsEvents.readEvent(scanJob), scanJob.readOptions.sendAnonymousUsageStats)
    )
    this
  }

  override def createReader(_partition: InputPartition): PartitionReader[InternalRow] = {
    val format = scanJob.readOptions.format
    val partition = _partition.asInstanceOf[ClickHouseInputPartition]
    val finalScanJob = scanJob.copy(filtersExpr =
      scanJob.filtersExpr + " AND "
        + compileFilters(AlwaysTrue :: runtimeFilters.toList)
    )
    format match {
      case "json" => new ClickHouseJsonReader(finalScanJob, partition)
      case "binary" => new ClickHouseBinaryReader(finalScanJob, partition)
      case unsupported => throw CHClientException(s"Unsupported read format: $unsupported")
    }
  }

  override def supportedCustomMetrics(): Array[CustomMetric] = Array(
    BlocksReadMetric(),
    BytesReadMetric()
  )

  override def filterAttributes(): Array[NamedReference] =
    if (scanJob.readOptions.runtimeFilterEnabled) {
      scanJob.readSchema.fields.map(field => Expressions.column(field.name))
    } else {
      Array.empty
    }

  override def filter(filters: Array[Filter]): Unit =
    runtimeFilters = filters
}
