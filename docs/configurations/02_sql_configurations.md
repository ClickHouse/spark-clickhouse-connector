---
license: |
  Licensed under the Apache License, Version 2.0 (the "License");
  you may not use this file except in compliance with the License.
  You may obtain a copy of the License at
  
      https://www.apache.org/licenses/LICENSE-2.0
  
  Unless required by applicable law or agreed to in writing, software
  distributed under the License is distributed on an "AS IS" BASIS,
  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
  See the License for the specific language governing permissions and
  limitations under the License.
---

<!--begin-include-->
|Key | Default | Description | Since
|--- | ------- | ----------- | -----
spark.clickhouse.client.queryTimeout|60s|The maximum time the ClickHouse client will wait for a single query or ping operation to complete on a NodeClient. Applied as a future-handle timeout on every client.query(...) and client.ping(...) call.|0.10.1
spark.clickhouse.ignoreUnsupportedTransform|true|ClickHouse supports using complex expressions as sharding keys or partition values, e.g. `cityHash64(col_1, col_2)`, and those can not be supported by Spark now. If `true`, ignore the unsupported expressions and log a warning, otherwise fail fast w/ an exception. Note, when `spark.clickhouse.write.distributed.convertLocal` is enabled, ignoring unsupported sharding keys may corrupt the data.|0.4.0
spark.clickhouse.read.compression.codec|lz4|The codec used to decompress data for reading. Supported codecs: none, lz4.|0.5.0
spark.clickhouse.read.distributed.convertLocal|true|When reading Distributed table, read local table instead of itself. If `true`, ignore `spark.clickhouse.read.distributed.useClusterNodes`. A split read then reads every shard's local table, each split on its own by `spark.clickhouse.read.split.strategy`.|0.1.0
spark.clickhouse.read.fixedStringAs|binary|Read ClickHouse FixedString type as the specified Spark data type. Supported types: binary, string|0.8.0
spark.clickhouse.read.format|json|Serialize format for reading. Supported formats: json, binary|0.6.0
spark.clickhouse.read.jsonAs|variant|[Spark 4.0+ only] Read ClickHouse JSON type as the specified Spark data type. Supported types: variant (VariantType), string|0.9.0
spark.clickhouse.read.pushdown.topN|true|Whether to push down `ORDER BY ... LIMIT n` (top-N) to ClickHouse. When `true`, eligible sort orders combined with a LIMIT are translated into a ClickHouse `ORDER BY ... LIMIT n` clause and Spark performs a final merge across input partitions. When `false`, the `ORDER BY ... LIMIT n` is left for Spark to evaluate; plain `LIMIT n` queries (no `ORDER BY`) are unaffected.|0.10.1
spark.clickhouse.read.runtimeFilter.enabled|false|Enable runtime filter for reading.|0.8.0
spark.clickhouse.read.settings|<undefined>|Settings when read from ClickHouse. e.g. `final=1, max_execution_time=5`|0.9.0
spark.clickhouse.read.split.byPrimaryKey.parallelismByTargetRows|<undefined>|The rows `byPrimaryKey` aims at per input partition: it cuts one range of the primary key per that many rows of the granules the query's filters on key columns keep, so the number of input partitions follows the rows read. A Distributed table read by shard is sized shard by shard. An input partition holds more rows than this when the table can't be split, or when one key value does. Set this or `spark.clickhouse.read.split.byPrimaryKey.parallelismFixed`, not both.|0.11.2
spark.clickhouse.read.split.byPrimaryKey.parallelismFixed|<undefined>|The input partitions `byPrimaryKey` splits a read into: ranges of the primary key holding about the same number of rows each, fewer when the rows read span fewer granules, as a range holds at least one. A Distributed table read by shard divides them equally among its shards, each getting at least one. A value of 1 reads the table in one input partition, a Distributed table through its engine. Set this or `spark.clickhouse.read.split.byPrimaryKey.parallelismByTargetRows`, not both. With neither set, a read is split into three times Spark's default parallelism.|0.11.2
spark.clickhouse.read.split.strategy|byPartition|How a read is split into input partitions. `byPartition` reads one input partition per ClickHouse partition. `byPrimaryKey` splits reads of MergeTree-family tables into ranges of the primary key holding about the same number of rows, cut from the primary index within the query's filters on key columns, as many as `spark.clickhouse.read.split.byPrimaryKey.parallelismFixed` or `spark.clickhouse.read.split.byPrimaryKey.parallelismByTargetRows` size the read to. `none` reads the whole table in one input partition. `byPrimaryKey` falls back to `none` on ClickHouse before 24.2 and when the primary key does not start with an integer, date, date time, string or UUID column or expression. A Distributed table is split only with `spark.clickhouse.read.distributed.convertLocal`: every shard's local table is split on its own, and a shard that can't be split is read in one input partition. Without it the table is read in one input partition through the Distributed engine. `byPrimaryKey` assumes key expressions evaluate the same at read time as when the rows were written; rows written under another session time zone, or after a column or server time zone change, may be missed.|0.11.2
spark.clickhouse.read.splitByPartitionId|true|If `true`, construct input partition filter by virtual column `_partition_id`, instead of partition value. There are known bugs to assemble SQL predication by partition value. This feature requires ClickHouse Server v21.6+|0.4.0
spark.clickhouse.sendAnonymousUsageStats|true|Whether to send anonymous usage statistics to ClickHouse when Spark plans a read from ClickHouse or executes a write to it. The event carries only the connector, ClickHouse Java client, ClickHouse server, Spark, and Java versions, the OS name, coarse runtime facts (platform, table engine, wire format, `convertLocal` setting, read task split strategy, test-run and streaming flags), a one-way hash of the Spark application name, and a truncated random table UUID; never data, names, hostnames, or credentials. Also disabled when the `DO_NOT_TRACK` environment variable is set to `true` or `1`.|0.10.3
spark.clickhouse.useNullableQuerySchema|false|If `true`, mark all the fields of the query schema as nullable when executing `CREATE/REPLACE TABLE ... AS SELECT ...` on creating the table. Note, this configuration requires SPARK-43390(available in Spark 3.5), w/o this patch, it always acts as `true`.|0.8.0
spark.clickhouse.write.batchSize|10000|The number of records per batch on writing to ClickHouse.|0.1.0
spark.clickhouse.write.compression.codec|lz4|The codec used to compress data for writing. Supported codecs: none, lz4.|0.3.0
spark.clickhouse.write.distributed.convertLocal|false|When writing Distributed table, write local table instead of itself. If `true`, ignore `spark.clickhouse.write.distributed.useClusterNodes`. This bypasses ClickHouse's native routing, requiring Spark to evaluate the sharding key. When using unsupported sharding expressions, set `spark.clickhouse.ignoreUnsupportedTransform` to `false` to prevent silent data distribution errors.|0.1.0
spark.clickhouse.write.distributed.convertLocal.allowUnsupportedSharding|false|Allow writing to Distributed tables with `convertLocal=true` and `ignoreUnsupportedTransform=true` when the sharding key is unsupported. This is dangerous and may cause data corruption due to incorrect sharding. Only set to `true` if you understand the risks and have verified your data distribution. By default, this combination will throw an error to prevent silent data corruption.|0.9.0
spark.clickhouse.write.distributed.useClusterNodes|true|Write to all nodes of cluster when writing Distributed table.|0.1.0
spark.clickhouse.write.format|arrow|Serialize format for writing. Supported formats: json, arrow|0.4.0
spark.clickhouse.write.localSortByKey|true|If `true`, do local sort by sort keys before writing.|0.3.0
spark.clickhouse.write.localSortByPartition|<value of spark.clickhouse.write.repartitionByPartition>|If `true`, do local sort by partition before writing. If not set, it equals to `spark.clickhouse.write.repartitionByPartition`.|0.3.0
spark.clickhouse.write.maxRetry|3|The maximum number of write we will retry for a single batch write failed with retryable codes.|0.1.0
spark.clickhouse.write.option.<name>|<undefined>|ClickHouse Java client insert option applied when writing. Replace `<name>` with a client option key, for example `spark.clickhouse.write.option.clickhouse_setting_log_comment`, `spark.clickhouse.write.option.http_header_<header>`, `spark.clickhouse.write.option.custom_<name>`, or a recognized unprefixed client option. Writer options override SQLConf entries with the same option key.|0.10.1
spark.clickhouse.write.repartitionByPartition|true|Whether to repartition data by ClickHouse partition keys to meet the distributions of ClickHouse table before writing.|0.3.0
spark.clickhouse.write.repartitionNum|0|Repartition data to meet the distributions of ClickHouse table is required before writing, use this conf to specific the repartition number, value less than 1 mean no requirement.|0.1.0
spark.clickhouse.write.repartitionStrictly|false|If `true`, Spark will strictly distribute incoming records across partitions to satisfy the required distribution before passing the records to the data source table on write. Otherwise, Spark may apply certain optimizations to speed up the query but break the distribution requirement. Note, this configuration requires SPARK-37523(available in Spark 3.4), w/o this patch, it always acts as `true`.|0.3.0
spark.clickhouse.write.retryInterval|10s|The interval in seconds between write retry.|0.1.0
spark.clickhouse.write.retryableErrorCodes|241|The retryable error codes returned by ClickHouse server when write failing.|0.1.0
<!--end-include-->
