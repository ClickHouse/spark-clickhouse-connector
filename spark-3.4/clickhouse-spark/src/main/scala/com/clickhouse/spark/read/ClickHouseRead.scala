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
import com.clickhouse.spark.read.TaskSplit._
import com.clickhouse.spark.read.TaskSplit.OneTaskReason._
import com.clickhouse.spark.spec.{
  DistributedEngineSpec,
  Nodes,
  NotSplittable,
  PrimaryIndexSplitSettings,
  PrimaryKeyRange,
  TableKeyRanges,
  TablePartition,
  TableSpec
}
import com.clickhouse.spark.{BlocksReadMetric, BytesReadMetric, ClickHouseHelper, Logging, SQLHelper, Utils}
import org.apache.spark.sql.catalyst.{InternalRow, SQLConfHelper}
import org.apache.spark.sql.clickhouse.{ClickHouseUnsupportedType, ExprUtils}
import org.apache.spark.sql.clickhouse.ClickHouseSQLConf._
import org.apache.spark.sql.connector.expressions.{Expressions, NamedReference, SortOrder => V2SortOrder, Transform}
import org.apache.spark.sql.connector.expressions.aggregate.{Aggregation, Count, CountStar}
import org.apache.spark.sql.connector.metric.CustomMetric
import org.apache.spark.sql.connector.read._
import org.apache.spark.sql.connector.read.partitioning.{Partitioning, UnknownPartitioning}
import org.apache.spark.sql.sources.Filter
import org.apache.spark.sql.types.StructType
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

  private var _pushedGroupBy: Option[Seq[String]] = None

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
      _pushedGroupBy = Some(compiledGroupByCols.toList)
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

  override def build(): Scan = {
    validateReadSchema()
    new ClickHouseBatchScan(
      scanJob.copy(
        readSchema = _readSchema,
        filters = compilePushedFilters(pushedFilters.toSeq),
        pushedGroupBy = _pushedGroupBy,
        orderByClause = _orderByClause,
        limit = _limit
      ),
      UserAnalyticsFactory.create()
    )
  }

}

class ClickHouseBatchScan(scanJob: ScanJobDescription, @transient private val userAnalytics: UserAnalytics)
    extends Scan with Batch
    with SupportsReportPartitioning
    with SupportsRuntimeFiltering
    with PartitionReaderFactory
    with ClickHouseHelper
    with SQLHelper {

  private var runtimeFilters: Array[Filter] = Array.empty

  private val queryTimeoutMs: Long = scanJob.readOptions.clientQueryTimeout

  // the scan doubles as the reader factory shipped to every task; the split stays on the driver
  @transient lazy val taskSplit: TaskSplit = TaskSplit.resolve(
    strategy = scanJob.readOptions.taskSplitStrategy,
    globalAggregatePushed = scanJob.globalAggregatePushed,
    primaryIndexSplitMaxParallelism = scanJob.readOptions.primaryIndexSplitMaxParallelism,
    engine = scanJob.tableEngineSpec,
    convertDistributedToLocal = scanJob.readOptions.convertDistributedToLocal,
    partitions = listPartitions(),
    primaryKeyRanges = planPrimaryKeyRanges()
  )

  // the one place a split becomes tasks: each names its table, its filter and the nodes to read from
  @transient lazy val inputPartitions: Array[ClickHouseInputPartition] = {
    logSplit(taskSplit)
    val tasks = taskSplit match {
      case OneTask(_) => Seq(ClickHouseInputPartition(scanJob.tableSpec, "1=1", scanJob.node))
      case PartitionSplit(partitions) =>
        val byId = scanJob.readOptions.splitByPartitionId
        // TODO pickup preferred
        partitions.map(p => ClickHouseInputPartition(p.table, p.filterExpr(byId), p.nodes))
      case PrimaryIndexSplit(tables) =>
        tables.flatMap(t => t.filterExprs.map(ClickHouseInputPartition(t.table, _, t.nodes)))
    }
    tasks.toArray
  }

  // a table a split reads, on `nodes`
  private case class SplitTable(table: TableSpec, nodes: Nodes)

  // the table itself; for a Distributed table every shard's local table
  private def splitTables: Seq[SplitTable] = scanJob.tableEngineSpec match {
    case _: DistributedEngineSpec =>
      scanJob.cluster.get.shards.toSeq.map(shard => SplitTable(scanJob.localTableSpec.get, shard))
    case _ => Seq(SplitTable(scanJob.tableSpec, scanJob.node))
  }

  // the ClickHouse partitions of every split table, listed on its first node
  private def listPartitions(): Seq[TablePartition] = splitTables.flatMap { case SplitTable(table, nodes) =>
    Utils.tryWithResource(NodeClient(nodes.nodes.head, queryTimeoutMs)) { implicit nodeClient: NodeClient =>
      queryPartitionSpec(table.database, table.name).map(TablePartition(table, nodes, _))
    }
  }

  // the key ranges of every split table, planned on its first node; a shard left with one task is not planned
  private def planPrimaryKeyRanges(): Seq[TableKeyRanges] = {
    val tables = splitTables
    val settings = PrimaryIndexSplitSettings(
      maxParallelism = scanJob.readOptions.primaryIndexSplitMaxParallelism,
      targetRowsPerTask = scanJob.readOptions.primaryIndexSplitTargetRowsPerTask,
      defaultParallelism = scanJob.defaultParallelism,
      tables = tables.length
    )
    tables.map { case SplitTable(table, nodes) =>
      val ranges =
        if (settings.maxParallelism.contains(1))
          Left(NotSplittable(s"${READ_PRIMARY_INDEX_SPLIT_MAX_PARALLELISM.key} leaves one task per shard"))
        else Utils.tryWithResource(NodeClient(nodes.nodes.head, queryTimeoutMs)) { implicit nodeClient: NodeClient =>
          PrimaryKeyRange.plan(table, scanJob.tableColumns, scanJob.filters, settings)
        }
      TableKeyRanges(table, nodes, ranges)
    }
  }

  private def logSplit(split: TaskSplit): Unit = {
    val table = s"${scanJob.tableSpec.database}.${scanJob.tableSpec.name}"
    split match {
      case OneTask(reason: Intended) =>
        log.info(s"Reading $table as one task: ${reason.message}")
      case OneTask(NoKeyRanges(NotSplittable(reason, Some(cause)))) =>
        log.warn(s"Reading $table as one task, which may impact read performance: $reason", cause)
      case OneTask(reason: Fallback) =>
        log.warn(s"Reading $table as one task, which may impact read performance: ${reason.message}")
      case PartitionSplit(partitions) =>
        log.info(s"Reading $table in ${partitions.length} tasks by ClickHouse partition")
      case PrimaryIndexSplit(tables) =>
        // only the shards of a Distributed table are unsplit here: a lone unsplit table is one task
        val unsplit = tables.flatMap(_.ranges.left.toOption)
        unsplit.distinct.foreach { why =>
          val message = s"Reading ${unsplit.count(_ == why)} of ${tables.length} shards of $table as one task each, " +
            s"which may impact read performance: ${why.reason}"
          why.cause match {
            case Some(cause) => log.warn(message, cause)
            case None => log.warn(message)
          }
        }
        val tasks = tables.map(_.filterExprs.length).sum
        val each = tables.flatMap(_.ranges.toOption).headOption
          .fold("shard")(ranges => s"range of (${ranges.head.key.mkString(", ")})")
        log.info(s"Reading $table in $tasks tasks, one per $each")
    }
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
    val finalScanJob = scanJob.copy(filters = scanJob.filters ++ compilePushedFilters(runtimeFilters.toSeq))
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
