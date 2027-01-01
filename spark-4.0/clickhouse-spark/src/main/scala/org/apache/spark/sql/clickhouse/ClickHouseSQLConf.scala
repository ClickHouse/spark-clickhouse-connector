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

import org.apache.spark.internal.config.{ConfigEntry, OptionalConfigEntry}
import org.apache.spark.sql.internal.SQLConf._
import com.clickhouse.spark.Constants
import com.clickhouse.spark.exception.ClickHouseErrCode._

import java.util.concurrent.TimeUnit

/**
 * Run the following command to update the configuration docs.
 *   UPDATE=1 ./gradlew test --tests=ConfigurationSuite
 */
object ClickHouseSQLConf {

  val WRITE_BATCH_SIZE: ConfigEntry[Int] =
    buildConf("spark.clickhouse.write.batchSize")
      .doc("The number of records per batch on writing to ClickHouse.")
      .version("0.1.0")
      .intConf
      .checkValue(v => v > 0, "`spark.clickhouse.write.batchSize` should be positive.")
      .createWithDefault(10000)

  val WRITE_MAX_RETRY: ConfigEntry[Int] =
    buildConf("spark.clickhouse.write.maxRetry")
      .doc("The maximum number of write we will retry for a single batch write failed with retryable codes.")
      .version("0.1.0")
      .intConf
      .checkValue(_ >= 0, "Should be 0 or positive. 0 means disable retry.")
      .createWithDefault(3)

  val WRITE_RETRY_INTERVAL: ConfigEntry[Long] =
    buildConf("spark.clickhouse.write.retryInterval")
      .doc("The interval in seconds between write retry.")
      .version("0.1.0")
      .timeConf(TimeUnit.SECONDS)
      .createWithDefaultString("10s")

  val WRITE_RETRYABLE_ERROR_CODES: ConfigEntry[Seq[Int]] =
    buildConf("spark.clickhouse.write.retryableErrorCodes")
      .doc("The retryable error codes returned by ClickHouse server when write failing.")
      .version("0.1.0")
      .intConf
      .toSequence
      .checkValue(codes => !codes.exists(_ <= OK.code), "Error code should be positive.")
      .createWithDefault(MEMORY_LIMIT_EXCEEDED.code :: Nil)

  val WRITE_REPARTITION_NUM: ConfigEntry[Int] =
    buildConf("spark.clickhouse.write.repartitionNum")
      .doc("Repartition data to meet the distributions of ClickHouse table is required before writing, " +
        "use this conf to specific the repartition number, value less than 1 mean no requirement.")
      .version("0.1.0")
      .intConf
      .createWithDefault(0)

  val WRITE_REPARTITION_BY_PARTITION: ConfigEntry[Boolean] =
    buildConf("spark.clickhouse.write.repartitionByPartition")
      .doc("Whether to repartition data by ClickHouse partition keys to meet the distributions of " +
        "ClickHouse table before writing.")
      .version("0.3.0")
      .booleanConf
      .createWithDefault(true)

  val WRITE_REPARTITION_STRICTLY: ConfigEntry[Boolean] =
    buildConf("spark.clickhouse.write.repartitionStrictly")
      .doc("If `true`, Spark will strictly distribute incoming records across partitions to satisfy " +
        "the required distribution before passing the records to the data source table on write. " +
        "Otherwise, Spark may apply certain optimizations to speed up the query but break the " +
        "distribution requirement. Note, this configuration requires SPARK-37523(available in " +
        "Spark 3.4), w/o this patch, it always acts as `true`.")
      .version("0.3.0")
      .booleanConf
      .createWithDefault(false)

  val WRITE_DISTRIBUTED_USE_CLUSTER_NODES: ConfigEntry[Boolean] =
    buildConf("spark.clickhouse.write.distributed.useClusterNodes")
      .doc("Write to all nodes of cluster when writing Distributed table.")
      .version("0.1.0")
      .booleanConf
      .createWithDefault(true)

  val READ_DISTRIBUTED_USE_CLUSTER_NODES: ConfigEntry[Boolean] =
    buildConf("spark.clickhouse.read.distributed.useClusterNodes")
      .doc("Read from all nodes of cluster when reading Distributed table.")
      .internal
      .version("0.1.0")
      .booleanConf
      .checkValue(_ == false, s"`spark.clickhouse.read.distributed.useClusterNodes` is not support yet.")
      .createWithDefault(false)

  val WRITE_DISTRIBUTED_CONVERT_LOCAL: ConfigEntry[Boolean] =
    buildConf("spark.clickhouse.write.distributed.convertLocal")
      .doc("When writing Distributed table, write local table instead of itself. " +
        "If `true`, ignore `spark.clickhouse.write.distributed.useClusterNodes`. " +
        "This bypasses ClickHouse's native routing, requiring Spark to evaluate the sharding key. " +
        "When using unsupported sharding expressions, set `spark.clickhouse.ignoreUnsupportedTransform` " +
        "to `false` to prevent silent data distribution errors.")
      .version("0.1.0")
      .booleanConf
      .createWithDefault(false)

  val WRITE_DISTRIBUTED_CONVERT_LOCAL_ALLOW_UNSUPPORTED_SHARDING: ConfigEntry[Boolean] =
    buildConf("spark.clickhouse.write.distributed.convertLocal.allowUnsupportedSharding")
      .doc("Allow writing to Distributed tables with `convertLocal=true` and `ignoreUnsupportedTransform=true` " +
        "when the sharding key is unsupported. This is dangerous and may cause data corruption due to incorrect " +
        "sharding. Only set to `true` if you understand the risks and have verified your data distribution. " +
        "By default, this combination will throw an error to prevent silent data corruption.")
      .version("0.9.0")
      .booleanConf
      .createWithDefault(false)

  val READ_DISTRIBUTED_CONVERT_LOCAL: ConfigEntry[Boolean] =
    buildConf(Constants.READ_DISTRIBUTED_CONVERT_LOCAL_KEY)
      .doc("When reading Distributed table, read local table instead of itself. " +
        s"If `true`, ignore `${READ_DISTRIBUTED_USE_CLUSTER_NODES.key}`. " +
        "A split read then reads every shard's local table, each split on its own by " +
        "`spark.clickhouse.read.split.strategy`.")
      .version("0.1.0")
      .booleanConf
      .createWithDefault(true)

  val READ_SPLIT_BY_PARTITION_ID: ConfigEntry[Boolean] =
    buildConf("spark.clickhouse.read.splitByPartitionId")
      .doc("If `true`, construct input partition filter by virtual column `_partition_id`, " +
        "instead of partition value. There are known bugs to assemble SQL predication by " +
        "partition value. This feature requires ClickHouse Server v21.6+")
      .version("0.4.0")
      .booleanConf
      .createWithDefault(true)

  val SPLIT_STRATEGY_NONE: String = Constants.SPLIT_STRATEGY_NONE
  val SPLIT_STRATEGY_BY_PARTITION: String = Constants.SPLIT_STRATEGY_BY_PARTITION
  val SPLIT_STRATEGY_BY_PRIMARY_KEY: String = Constants.SPLIT_STRATEGY_BY_PRIMARY_KEY
  private val SPLIT_STRATEGIES =
    Seq(SPLIT_STRATEGY_NONE, SPLIT_STRATEGY_BY_PARTITION, SPLIT_STRATEGY_BY_PRIMARY_KEY)

  val READ_SPLIT_STRATEGY: ConfigEntry[String] =
    buildConf(Constants.READ_SPLIT_STRATEGY_KEY)
      .doc(s"How a read is split into input partitions. `$SPLIT_STRATEGY_BY_PARTITION` reads one input " +
        s"partition per ClickHouse partition. `$SPLIT_STRATEGY_BY_PRIMARY_KEY` splits reads of " +
        "MergeTree-family tables into ranges of the primary key holding about the same number of rows, cut from " +
        "the primary index within the query's filters on key columns, as many as " +
        "`spark.clickhouse.read.split.byPrimaryKey.parallelismFixed` or " +
        "`spark.clickhouse.read.split.byPrimaryKey.parallelismByTargetRows` size the read to. " +
        s"`$SPLIT_STRATEGY_NONE` reads the whole table in one input partition. " +
        s"`$SPLIT_STRATEGY_BY_PRIMARY_KEY` falls " +
        s"back to `$SPLIT_STRATEGY_NONE` on ClickHouse before 24.2 and when the primary key does not start " +
        "with an integer, date, date time, string or UUID column or expression. A Distributed table is split only " +
        s"with `${READ_DISTRIBUTED_CONVERT_LOCAL.key}`: every shard's local table is split on its own, and a shard " +
        "that can't be split is read in one input partition. Without it the table is read in one input partition " +
        "through the Distributed engine.")
      .version("0.11.2")
      .stringConf
      .transform(v => SPLIT_STRATEGIES.find(_.equalsIgnoreCase(v)).getOrElse(v))
      .checkValues(SPLIT_STRATEGIES.toSet)
      .createWithDefault(SPLIT_STRATEGY_BY_PARTITION)

  val READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_FIXED: OptionalConfigEntry[Int] =
    buildConf(Constants.READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_FIXED_KEY)
      .doc(s"The input partitions `$SPLIT_STRATEGY_BY_PRIMARY_KEY` splits a read into: ranges of the primary key " +
        "holding about the same number of rows each, fewer when the rows read span fewer granules, as a range holds " +
        "at least one. A Distributed table read by shard divides them equally among its shards, each getting at " +
        "least one. A value of 1 reads the table in one input partition, a Distributed table through its engine. " +
        "Set this or `spark.clickhouse.read.split.byPrimaryKey.parallelismByTargetRows`, not both. With neither set, a read is " +
        "split into three times Spark's default parallelism.")
      .version("0.11.2")
      .intConf
      .checkValue(_ > 0, "`spark.clickhouse.read.split.byPrimaryKey.parallelismFixed` should be positive.")
      .createOptional

  val READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_BY_TARGET_ROWS: OptionalConfigEntry[Long] =
    buildConf("spark.clickhouse.read.split.byPrimaryKey.parallelismByTargetRows")
      .doc(s"The rows `$SPLIT_STRATEGY_BY_PRIMARY_KEY` aims at per input partition: it cuts one range of the " +
        "primary key per that many rows of the granules the query's filters on key columns keep, so the number of " +
        "input partitions follows the rows read. A Distributed table read by shard is sized shard by shard. An " +
        "input partition holds more rows than this when the table can't be split, or when one key value does. " +
        "Set this or `spark.clickhouse.read.split.byPrimaryKey.parallelismFixed`, not both.")
      .version("0.11.2")
      .longConf
      .checkValue(_ > 0, "`spark.clickhouse.read.split.byPrimaryKey.parallelismByTargetRows` should be positive.")
      .createOptional

  val WRITE_LOCAL_SORT_BY_PARTITION: ConfigEntry[Boolean] =
    buildConf("spark.clickhouse.write.localSortByPartition")
      .doc(s"If `true`, do local sort by partition before writing. If not set, it equals to " +
        s"`${WRITE_REPARTITION_BY_PARTITION.key}`.")
      .version("0.3.0")
      .fallbackConf(WRITE_REPARTITION_BY_PARTITION)

  val WRITE_LOCAL_SORT_BY_KEY: ConfigEntry[Boolean] =
    buildConf("spark.clickhouse.write.localSortByKey")
      .doc("If `true`, do local sort by sort keys before writing.")
      .version("0.3.0")
      .booleanConf
      .createWithDefault(true)

  val IGNORE_UNSUPPORTED_TRANSFORM: ConfigEntry[Boolean] =
    buildConf("spark.clickhouse.ignoreUnsupportedTransform")
      .doc("ClickHouse supports using complex expressions as sharding keys or partition values, " +
        "e.g. `cityHash64(col_1, col_2)`, and those can not be supported by Spark now. If `true`, " +
        "ignore the unsupported expressions and log a warning, otherwise fail fast w/ an exception. " +
        s"Note, when `${WRITE_DISTRIBUTED_CONVERT_LOCAL.key}` is enabled, ignoring unsupported " +
        "sharding keys may corrupt the data.")
      .version("0.4.0")
      .booleanConf
      .createWithDefault(true)

  val READ_COMPRESSION_CODEC: ConfigEntry[String] =
    buildConf("spark.clickhouse.read.compression.codec")
      .doc("The codec used to decompress data for reading. Supported codecs: none, lz4.")
      .version("0.5.0")
      .stringConf
      .createWithDefault("lz4")

  val WRITE_COMPRESSION_CODEC: ConfigEntry[String] =
    buildConf("spark.clickhouse.write.compression.codec")
      .doc("The codec used to compress data for writing. Supported codecs: none, lz4.")
      .version("0.3.0")
      .stringConf
      .createWithDefault("lz4")

  val READ_FORMAT: ConfigEntry[String] =
    buildConf("spark.clickhouse.read.format")
      .doc("Serialize format for reading. Supported formats: json, binary, arrow")
      .version("0.6.0")
      .stringConf
      .transform(_.toLowerCase)
      .createWithDefault("json")

  val RUNTIME_FILTER_ENABLED: ConfigEntry[Boolean] =
    buildConf("spark.clickhouse.read.runtimeFilter.enabled")
      .doc("Enable runtime filter for reading.")
      .version("0.8.0")
      .booleanConf
      .createWithDefault(false)

  val WRITE_FORMAT: ConfigEntry[String] =
    buildConf("spark.clickhouse.write.format")
      .doc("Serialize format for writing. Supported formats: json, arrow")
      .version("0.4.0")
      .stringConf
      .transform {
        case s if s equalsIgnoreCase "JSONEachRow" => "json"
        case s if s equalsIgnoreCase "ArrowStream" => "arrow"
        case s => s.toLowerCase
      }
      .createWithDefault("arrow")

  val USE_NULLABLE_QUERY_SCHEMA: ConfigEntry[Boolean] =
    buildConf("spark.clickhouse.useNullableQuerySchema")
      .doc("If `true`, mark all the fields of the query schema as nullable when executing " +
        "`CREATE/REPLACE TABLE ... AS SELECT ...` on creating the table. Note, this " +
        "configuration requires SPARK-43390(available in Spark 3.5), w/o this patch, " +
        "it always acts as `true`.")
      .version("0.8.0")
      .booleanConf
      .createWithDefault(false)

  val READ_FIXED_STRING_AS: ConfigEntry[String] =
    buildConf("spark.clickhouse.read.fixedStringAs")
      .doc("Read ClickHouse FixedString type as the specified Spark data type. Supported types: binary, string")
      .version("0.8.0")
      .stringConf
      .transform(_.toLowerCase)
      .createWithDefault("binary")

  val READ_JSON_AS: ConfigEntry[String] =
    buildConf("spark.clickhouse.read.jsonAs")
      .doc("[Spark 4.0+ only] Read ClickHouse JSON type as the specified Spark data type. " +
        "Supported types: variant (VariantType), string")
      .version("0.9.0")
      .stringConf
      .transform(_.toLowerCase)
      .checkValue(
        v => v == "variant" || v == "string",
        "`spark.clickhouse.read.jsonAs` must be either 'variant' or 'string'"
      )
      .createWithDefault("variant")

  val READ_SETTINGS: OptionalConfigEntry[String] =
    buildConf("spark.clickhouse.read.settings")
      .doc("Settings when read from ClickHouse. e.g. `final=1, max_execution_time=5`")
      .version("0.9.0")
      .stringConf
      .transform(_.toLowerCase)
      .createOptional

  val WRITE_OPTION_PREFIX: String = "spark.clickhouse.write.option."

  val WRITE_OPTION: OptionalConfigEntry[String] =
    buildConf(s"${WRITE_OPTION_PREFIX}<name>")
      .doc("ClickHouse Java client insert option applied when writing. Replace `<name>` with a client option " +
        s"key, for example `${WRITE_OPTION_PREFIX}clickhouse_setting_log_comment`, " +
        s"`${WRITE_OPTION_PREFIX}http_header_<header>`, `${WRITE_OPTION_PREFIX}custom_<name>`, " +
        "or a recognized unprefixed client option. Writer options override SQLConf entries with the same " +
        "option key.")
      .version("0.10.1")
      .stringConf
      .createOptional

  val READ_PUSHDOWN_TOP_N: ConfigEntry[Boolean] =
    buildConf("spark.clickhouse.read.pushdown.topN")
      .doc("Whether to push down `ORDER BY ... LIMIT n` (top-N) to ClickHouse. " +
        "When `true`, eligible sort orders combined with a LIMIT are translated into a " +
        "ClickHouse `ORDER BY ... LIMIT n` clause and Spark performs a final merge across " +
        "input partitions. When `false`, the `ORDER BY ... LIMIT n` is left for Spark to " +
        "evaluate; plain `LIMIT n` queries (no `ORDER BY`) are unaffected.")
      .version("0.10.1")
      .booleanConf
      .createWithDefault(true)

  val CLIENT_QUERY_TIMEOUT: ConfigEntry[Long] =
    buildConf("spark.clickhouse.client.queryTimeout")
      .doc("The maximum time to wait for ClickHouse to send data on metadata and DDL queries, such as schema " +
        "lookups, read planning, CREATE TABLE and TRUNCATE. DELETE FROM, DROP TABLE and reads and writes of " +
        "table data are not limited. The catalog option `option.socket_timeout` (in milliseconds) limits every " +
        "request and wins over this config. The timeout does not stop the query on the server. To limit how long " +
        "queries run there, set `max_execution_time` (in seconds) through the catalog option " +
        "`option.clickhouse_setting_max_execution_time`, or only for reads of table data through " +
        "`spark.clickhouse.read.settings`.")
      .version("0.10.1")
      .timeConf(TimeUnit.MILLISECONDS)
      .checkValue(_ > 0, "`spark.clickhouse.client.queryTimeout` should be positive.")
      .createWithDefaultString("60s")

  val SEND_ANONYMOUS_USAGE_STATS: ConfigEntry[Boolean] =
    buildConf("spark.clickhouse.sendAnonymousUsageStats")
      .doc("Whether to send anonymous usage statistics to ClickHouse when Spark plans " +
        "a read from ClickHouse or executes a write to it. The event carries only the connector, " +
        "ClickHouse Java client, ClickHouse server, Spark, and Java versions, the OS name, coarse runtime " +
        "facts (platform, table engine, wire format, `convertLocal` setting, read task split strategy, " +
        "test-run and streaming flags), " +
        "a one-way hash of the Spark application name, and a truncated random table UUID; never data, names, " +
        "hostnames, or credentials. Also disabled " +
        "when the `DO_NOT_TRACK` environment variable is set to `true` or `1`.")
      .version("0.10.3")
      .booleanConf
      .createWithDefault(true)

}
