<!--
Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    https://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

### Added
- Reads of MergeTree-family tables can be split into ranges of the primary key instead of one input partition per ClickHouse partition, with `spark.clickhouse.read.split.strategy=byPrimaryKey` ([#XXX](https://github.com/ClickHouse/spark-clickhouse-connector/pull/XXX)). The driver cuts the rows the query's filters on key columns select into ranges of about as many rows each, reading only the primary index (`mergeTreeIndex`, ClickHouse 24.2+). Tasks then no longer map to ClickHouse partitions a filtered query can't match, and unpartitioned tables and single partitions are read in parallel. The ranges cover every key value, so such reads do not depend on a `system.parts` listing that can miss a partition on a lagging replica. New SQL configs: `spark.clickhouse.read.split.strategy` selects the strategy: `byPartition` (default), which reads one input partition per ClickHouse partition as before, `byPrimaryKey`, or `none`, which reads the table in a single input partition. A `byPrimaryKey` read is cut into `spark.clickhouse.read.split.byPrimaryKey.parallelismFixed` ranges, or into one range per `spark.clickhouse.read.split.byPrimaryKey.parallelismByTargetRows` rows read; setting both fails the read, and with neither set it is cut into three times Spark's default parallelism. It cuts fewer ranges when the data read spans fewer granules. The key may start with an expression, such as `toStartOfHour(ts)`; a pushed-down filter on the column of a monotonic time function in the key (`toStartOfHour`, `toYYYYMM`, `date_trunc` and the like) also places the cuts within the rows it selects. `byPrimaryKey` reads in a single input partition on ClickHouse before 24.2 and when the primary key does not start with an integer, date, date time, string or UUID column or expression. A Distributed table read with `spark.clickhouse.read.distributed.convertLocal` (the default) is split shard by shard under both strategies: every shard's local table is split on its own, under `byPrimaryKey` with an equal share of the input partitions, and a shard that can't be split is read in one input partition. Without `convertLocal` it is read in one input partition through the Distributed engine. Applies to all Spark profiles (3.3/3.4/3.5/4.0/4.1/4.2).
- Arrow read format ([#661](https://github.com/ClickHouse/spark-clickhouse-connector/pull/661)). `spark.clickhouse.read.format=arrow` reads ClickHouse `ArrowStream` and hands Spark column batches over the Arrow vectors, instead of decoding row by row. It is opt-in: the default stays `json`. It reads the same column types as the other formats; values Arrow cannot carry as their Spark type (Enum, UUID, IPv4, IPv6, Int128/UInt128/Int256/UInt256, JSON, Variant) are converted to text or Decimal by ClickHouse in the query. Unlike the other formats, a FixedString read as string (`spark.clickhouse.read.fixedStringAs=string`) loses its trailing zero bytes, and `output_format_arrow_low_cardinality_as_dictionary=1` in `spark.clickhouse.read.settings` is rejected. Also unlike them, it fails the query on a `DateTime64(7)` or `DateTime64(8)` value after 2262-04-11 23:47:16 UTC, as ClickHouse sends these types to Arrow in nanoseconds, which end there. On Spark 4.x it fails the query on a JSON document with both the keys `a` and `a.b`, for which ClickHouse sends `a` twice; `json` loses the value of `a` instead, and with `spark.clickhouse.read.jsonAs=string` arrow reads the document as text. Like `json`, it fails the query on a 128- or 256-bit integer of more than 38 digits. Like `json` and unlike `binary`, it returns the 64-bit integers of a JSON or Variant column, which by default is every integer of a JSON column, as strings when ClickHouse quotes them in JSON text (`output_format_json_quote_64bit_integers=1`, the default before ClickHouse 25.8); with `output_format_json_quote_64bit_integers=0` in `spark.clickhouse.read.settings` all three formats return numbers. Like `json` and unlike `binary`, it reads NaN and infinity in a Float path of a JSON column as `null` and fails the query on a Variant that holds one, as ClickHouse writes them as `null` in JSON text; with `output_format_json_quote_denormals=1` in `spark.clickhouse.read.settings` both formats read them as the strings `nan`, `inf` and `-inf`. On Spark before 3.4.4 and 3.5.2, a query in which Spark copies an array or map of numbers, booleans, dates or timestamps that holds a NULL, such as `map_from_arrays`, fails, as Spark would read the NULL as `0` or `false`. On Spark 4.0, `map_from_arrays` also fails on an array of tuples with a JSON or Variant field, which that Spark version cannot copy; `json` and `binary` read it, and so does arrow when JSON is read as string (`spark.clickhouse.read.jsonAs=string`). A query that feeds the rows of a scan to `TRANSFORM` or `RDD.pipe` and ends before it has read them all, e.g. under a `LIMIT`, can crash the executor JVM when the rows hold large strings: Spark does not wait for the thread that still reads them when it closes the reader ([SPARK-61195](https://issues.apache.org/jira/browse/SPARK-61195)). Read with `json` or `binary` in such a query. The reader asks ClickHouse for uncompressed batches (`output_format_arrow_compression_method=none`) and for JSON text with plain slashes (`output_format_json_escape_forward_slashes=0`), so a ClickHouse user in readonly mode (`readonly=1`) can read with arrow only when both settings are already in the user's settings in ClickHouse. Applies to all Spark profiles (3.3/3.4/3.5/4.0/4.1/4.2).

### Changed
- Bump the bundled clickhouse-java client-v2 and JDBC from 0.11.1 to 0.11.3. With `spark.clickhouse.read.format=binary`, `Array(Nullable(UInt64))`, `Array(Nullable(DateTime))`, `Array(Nullable(DateTime64))` and `Array(Nullable(Tuple(...)))` columns now read instead of failing with `array element type mismatch` ([#662](https://github.com/ClickHouse/spark-clickhouse-connector/pull/662)). Applies to all Spark profiles (3.3/3.4/3.5/4.0/4.1/4.2).
- Bumped commons-codec to 1.23.0 (CVE-2026-119078) and commons-lang3 to 3.18.0 (CVE-2025-48924). The runtime jars bundle commons-codec unrelocated, so Spark's own copy still takes precedence unless `userClassPathFirst` is set; commons-lang3 is not bundled (Spark provides it) ([#628](https://github.com/ClickHouse/spark-clickhouse-connector/pull/628)). Applies to all Spark profiles (3.3/3.4/3.5/4.0/4.1/4.2).

### Fixed
- The JSON reader (`spark.clickhouse.read.format=json`) now fails with the ClickHouse error when the server aborts a query after it started streaming ([#627](https://github.com/ClickHouse/spark-clickhouse-connector/issues/627)). ClickHouse then sends the error as a one-value row (`["Code: 395. DB::Exception: ..."]`) in place of data, which the reader decoded against the read schema and surfaced as an unrelated `ArrayIndexOutOfBoundsException`. A row whose length differs from the read schema now throws a `CHClientException` carrying the ClickHouse error text (or, for any other mismatch, the row's content). Rows of the expected length, including the constant row of a `COUNT(*)` scan, decode as before. The binary reader was not checked. Applies to all Spark profiles (3.3/3.4/3.5/4.0/4.1/4.2).
- `spark.clickhouse.client.queryTimeout` (default `60s`) now limits how long metadata and DDL queries (schema lookups, read planning, `CREATE TABLE`, `TRUNCATE` and the like) wait for ClickHouse to send data ([#665](https://github.com/ClickHouse/spark-clickhouse-connector/pull/665)). It had no effect by default, because the Java client ran the query on the calling thread before the timeout started. It is now set as the client's `socket_timeout`, so a response that stalls partway fails too, while a slow one that keeps sending data does not. Changing it with `SET` also applies to a catalog that is already in use. The connector now stops waiting for slow DDL too, so raise the timeout for it. Scans, inserts, `DELETE FROM`, `DROP TABLE` and SQL run through `ClickHouseCommandRunner` are not limited unless `option.socket_timeout` is set, which wins over the config. The timeout does not stop the query on the server; set `max_execution_time` for that. Applies to all Spark profiles (3.3/3.4/3.5/4.0/4.1/4.2).
- `DELETE FROM`, `TRUNCATE TABLE`, `CREATE DATABASE`, `DROP TABLE`, `DROP DATABASE` and dropping or truncating a partition now fail in Spark when ClickHouse rejects them or the connector stops waiting for them ([#665](https://github.com/ClickHouse/spark-clickhouse-connector/pull/665)). Before, the error was logged or dropped, so they looked successful. Applies to all Spark profiles (3.3/3.4/3.5/4.0/4.1/4.2).
- `DELETE FROM` waits again until the rows are deleted on every replica, unless the catalog option `option.clickhouse_setting_mutations_sync` is set to another value ([#665](https://github.com/ClickHouse/spark-clickhouse-connector/pull/665)). Since 0.9.0 the `mutations_sync=2` setting that asks for this did not reach ClickHouse, because it lacked the prefix the Java client needs for server settings, so `DELETE FROM` returned while the rows were still there. Applies to all Spark profiles (3.3/3.4/3.5/4.0/4.1/4.2).
- `DELETE FROM`, `TRUNCATE TABLE` and dropping or truncating a partition now work on a Distributed table whose cluster is a macro, such as `Distributed('{cluster}', ...)` ([#665](https://github.com/ClickHouse/spark-clickhouse-connector/pull/665)). ClickHouse rejected the unquoted name in `ON CLUSTER`. Applies to all Spark profiles (3.3/3.4/3.5/4.0/4.1/4.2).
- Binary reads (`spark.clickhouse.read.format=binary`) on Spark 3.3/3.4/3.5 no longer fail with `NoSuchMethodError: ImmutableMap$Builder.buildKeepingLast()` under `spark-submit` and on Databricks ([#663](https://github.com/ClickHouse/spark-clickhouse-connector/pull/663), [#636](https://github.com/ClickHouse/spark-clickhouse-connector/issues/636)). The runtime jars bundled the Java client's Guava 33 unrelocated, and Spark 3.x puts its own Guava 14 ahead of it on the classpath (as does any classpath with a Guava older than 31 before the connector). The bundled Guava is now relocated to `com.clickhouse.spark.shaded.guava`, so the runtime jars no longer provide `com.google.common` classes to other code. Applies to all Spark profiles (3.3/3.4/3.5/4.0/4.1/4.2).
- Binary reads (`spark.clickhouse.read.format=binary`) of `JSON` and `Variant` columns on Spark 4.x no longer fail with `NoSuchMethodError: VariantBuilder.parseJson(com.clickhouse.spark.shaded.jackson.core.JsonParser, boolean)` ([#663](https://github.com/ClickHouse/spark-clickhouse-connector/pull/663), [#648](https://github.com/ClickHouse/spark-clickhouse-connector/issues/648)). The 4.x runtime jars relocate Jackson, which also rewrote the connector's call to Spark's Jackson-based `parseJson`; the connector now passes Spark the JSON text instead. Applies to Spark 4.0/4.1/4.2.
- Pushed-down timestamp filters are now sent as UTC-typed literals (`toDateTime64('<UTC>', 6, 'UTC')` for comparisons, `toDateTime('<UTC>', 'UTC')` in `IN` lists) instead of plain text in the JVM default zone, so rows are no longer silently missing or extra when the JVM zone, the catalog zone (`spark.clickhouse.tz`) or the column's own zone (e.g. `DateTime('Asia/Tokyo')`) differ. Sub-second and pre-1970 values keep their value; an `IN` list containing a timestamp a `DateTime` cannot hold (sub-second, before 1970 or after 2106) is left to Spark ([#609](https://github.com/ClickHouse/spark-clickhouse-connector/pull/609)). Applies to all Spark profiles (3.3/3.4/3.5/4.0/4.1/4.2).
- A pushed-down aggregate over no matching rows now follows SQL semantics ([#616](https://github.com/ClickHouse/spark-clickhouse-connector/pull/616)). ClickHouse returns a column's default rather than NULL for an aggregate over no rows, so a task whose filters matched nothing contributed a `0` (or `[]` for an Array, a tuple of defaults for a Tuple) that Spark folded into the final value: `SELECT MIN(id) FROM t WHERE id > 999` returned `0` instead of NULL. An empty task now returns no row: a GROUP BY already returns only the groups that have rows, and an aggregation without one is pushed down with `HAVING count() > 0`, keeping its plain aggregates, their types and their use of part metadata. With a `COUNT` that is not possible, since Spark needs its `0` row, so there `MIN` and `MAX` are pushed down as `if(count() = 0, NULL, min(col))` and `SUM` as `sumOrNull`, and `MIN`/`MAX` of an Array, Map or Tuple column is not pushed down: ClickHouse cannot make a Tuple NULL before 26.3, and makes an Array or Map NULL only by turning it into a `Variant`. Applies to all Spark profiles (3.3/3.4/3.5/4.0/4.1/4.2).
- A read with `spark.clickhouse.read.splitByPartitionId=true` (the default) no longer misses partitions that are absent from the `system.parts` listing it was planned from ([#620](https://github.com/ClickHouse/spark-clickhouse-connector/pull/620)). The scan lists a table's partitions from one node, and a partition that node does not have yet (not yet synchronized to it from the other replicas, or created after planning) was in no task's filter, so its rows were silently missing when another node served the read. Each scan task now reads a range of `_partition_id` values between neighbouring listed ids (`_partition_id >= 'a' AND _partition_id < 'b'`; the first task has no lower bound, the last no upper bound, a single partition reads the whole table) instead of one partition id, so together the tasks cover every partition exactly once, listed or not; part pruning still applies. Under `convertLocal` the ranges are built per shard. Unpartitioned tables and Distributed reads without `convertLocal` already read the whole table and are unchanged; `splitByPartitionId=false` still filters each task on one listed partition value, so it can still miss an unlisted partition. Applies to all Spark profiles (3.3/3.4/3.5/4.0/4.1/4.2).
- String filters pushed down to ClickHouse now match their value literally ([#660](https://github.com/ClickHouse/spark-clickhouse-connector/pull/660)). `startsWith`, `endsWith` and `contains` (and the `LIKE` patterns Spark turns into them) sent `%` and `_` unescaped, so they acted as wildcards and extra rows came back, and a `'` in the value failed the query. A backslash was not escaped in any string literal, so a value containing one could match the wrong rows, fail the query or end the literal early. The same escaping applies to `DELETE` filters and to string partition values. Applies to all Spark profiles (3.3/3.4/3.5/4.0/4.1/4.2).
- `DESCRIBE TABLE EXTENDED` no longer fails on Spark 4.x for a table with a column of an unsupported ClickHouse type such as `AggregateFunction` ([#664](https://github.com/ClickHouse/spark-clickhouse-connector/pull/664)). To look for table statistics, Spark 4 builds a scan of the full schema without reading it, and building that scan rejected the placeholder `unsupported` columns with `Can not read columns with unsupported ClickHouse types`. The check now runs when a read is planned, before ClickHouse is queried for the split, so reads that reference such a column (`SELECT *`, selecting it, aggregating or ordering by it) still fail with the same message. Applies to Spark profiles 4.0/4.1/4.2 (the change is also made in 3.3/3.4/3.5, where `DESCRIBE TABLE EXTENDED` builds no scan and already worked).
- With the `json` and `binary` read formats, a task whose query fails before ClickHouse sends a result no longer sends that query a second time ([#661](https://github.com/ClickHouse/spark-clickhouse-connector/pull/661)). Spark asks a task for its metrics when it ends, failed or not, and that sent the query again. Applies to all Spark profiles (3.3/3.4/3.5/4.0/4.1/4.2).

## [0.11.0] - 2026-11-11

### Added
- Usage statistics ([#576](https://github.com/ClickHouse/spark-clickhouse-connector/pull/576)). The connector now sends a lightweight, anonymous usage event to ClickHouse's telemetry endpoint when Spark plans a read from ClickHouse or executes a write to it (at most one read and one write event per table per Spark application), carrying only the connector, ClickHouse Java client, ClickHouse server, Spark, and Java versions, the OS name, coarse runtime facts (platform, table engine, wire format, `convertLocal` setting, test-run and streaming flags), a one-way hash of the Spark application name, and a truncated random table UUID — never data, names, hostnames, or credentials. Events are sent asynchronously and best-effort, so they can never fail or slow down a job. Opt out with the new SQL config `spark.clickhouse.sendAnonymousUsageStats=false` (default `true`) or the standard `DO_NOT_TRACK` environment variable. Applies to all Spark profiles (3.3/3.4/3.5/4.0/4.1/4.2).
- Support for Spark 4.1 ([#602](https://github.com/ClickHouse/spark-clickhouse-connector/pull/602)). New `spark-4.1` build profile (Scala 2.13, Java 17), published as `clickhouse-spark-runtime-4.1_2.13`. The connector code is identical to the Spark 4.0 profile.
- Support for Spark 4.2 ([#600](https://github.com/ClickHouse/spark-clickhouse-connector/pull/600)). New `spark-4.2` build profile (Spark 4.2.1, Scala 2.13, Java 17), published as `clickhouse-spark-runtime-4.2_2.13`. The connector code matches the Spark 4.1 profile apart from pattern-match arity fixes for Spark 4.2's `TransformExpression`, `CharType` and `VarcharType`.

### Changed
- The Spark 4.0 and 4.1 runtime jars no longer bundle `scala-library`, which came in through `jackson-module-scala`; Spark provides it ([#604](https://github.com/ClickHouse/spark-clickhouse-connector/pull/604)).
- Bump the bundled clickhouse-java client-v2 and JDBC from 0.9.5 to 0.11.1. Unrecognized catalog `option.*` keys still log a warning and are dropped instead of failing the client build ([#598](https://github.com/ClickHouse/spark-clickhouse-connector/pull/598)).

## [0.10.2] - 2026-10-22

### Known Issues
- Reads fail against ClickHouse 26.9+ with `Invalid LZ4 magic byte`. From 26.9 the server compresses `compress=1` responses with ZSTD by default, and the bundled client-v2 0.9.5 only decodes LZ4 ([#584](https://github.com/ClickHouse/spark-clickhouse-connector/pull/584)).

### Security
- The format API (`format("clickhouse")` reads and writes) no longer logs the connection options at INFO. On Spark 3.3–3.5, v0.10.0 and v0.10.1 wrote the plaintext `password` option to the Spark driver log on every schema inference. Users of those versions should treat passwords that reached their driver logs as exposed.

## [0.10.1] - 2026-09-24

### Known Issues
- Reads fail against ClickHouse 26.9+ with `Invalid LZ4 magic byte`. From 26.9 the server compresses `compress=1` responses with ZSTD by default, and the bundled client-v2 0.9.5 only decodes LZ4 ([#584](https://github.com/ClickHouse/spark-clickhouse-connector/pull/584)).

### Added
- Per-write ClickHouse Java client insert options through `spark.clickhouse.write.option.<name>` ([#553](https://github.com/ClickHouse/spark-clickhouse-connector/pull/553)), including server settings such as `clickhouse_setting_log_comment`.
- `clickhouse.column.<name>.json_hints` table property for Spark 4.0 `VariantType` columns ([#561](https://github.com/ClickHouse/spark-clickhouse-connector/pull/561)). Maps the column to a ClickHouse `JSON(...)` type with typed paths, `SKIP` paths and parameters. Mutually exclusive with `variant_types`.
- Additional write metrics ([#558](https://github.com/ClickHouse/spark-clickhouse-connector/pull/558)): number of flushes (batch inserts), failed write attempts (including retried ones), min/max flushed batch size (rows), a batch-fill distribution (four buckets of flushed batch size relative to the configured `batchSize`), and clients connected to ClickHouse, across all Spark profiles (3.3/3.4/3.5/4.0). Write metrics now also account for the final batch flushed during task commit, so `recordsWritten` no longer undercounts by the per-task remainder.
- Top-N pushdown for read scans ([#543](https://github.com/ClickHouse/spark-clickhouse-connector/pull/543)). `ORDER BY ... LIMIT n` queries are now pushed down to ClickHouse (`SupportsPushDownTopN`) across all Spark profiles (3.3/3.4/3.5/4.0). Each input partition runs its own local top-N and Spark performs a final global merge across partitions. Gated by the new SQL config `spark.clickhouse.read.pushdown.topN` (default `true`).
- Configurable ClickHouse query timeout ([#542](https://github.com/ClickHouse/spark-clickhouse-connector/pull/542)). Added the SQL config `spark.clickhouse.client.queryTimeout` (default `60s`) to control the timeout for ClickHouse client query and ping operations across the catalog, read, and write paths.

### Changed
- Reads that plan a single input partition (e.g. a view or an unpartitioned table) now log a warning, since single-partition reads may impact read performance ([#575](https://github.com/ClickHouse/spark-clickhouse-connector/pull/575)). Also stopped logging the spurious "Unknown table engine" warning when the table is a view (its `engine_full` is empty by design). Applies to all Spark profiles (3.3/3.4/3.5/4.0).

### Fixed
- Runtime statistics no longer take part in a ClickHouse table's identity ([#579](https://github.com/ClickHouse/spark-clickhouse-connector/pull/579)). `ClickHouseTable` is a case class, so its generated equality included `total_rows`, `total_bytes` and the `lifetime_*` counters from `system.tables`, which change as data commits. Spark finds cached data by comparing plans and a `DataSourceV2Relation` carries the `Table`, so two loads of the same table taken either side of a write compared unequal and silently defeated plan reuse — `CACHE TABLE` lookups missing, reused exchanges and self-join detection not firing. Equality and `hashCode` now use only the stable fields; the statistics remain available in `properties()`. Applies to all Spark profiles (3.3/3.4/3.5/4.0).
- Sort rows by shard number instead of by sharding key value when writing to a Distributed table with `spark.clickhouse.write.distributed.convertLocal=true` ([#562](https://github.com/ClickHouse/spark-clickhouse-connector/pull/562)), on Spark profiles 3.4/3.5/4.0 (Spark 3.3 cannot resolve catalog functions in write sort orders). Consecutive sharding key values map to different shards, so the previous key-value sort forced the writer to flush a tiny batch at almost every distinct key boundary, producing roughly one INSERT per distinct sharding key value instead of about one INSERT per shard per Spark partition. Writes through the session catalog-less `TableProvider` path (`format("clickhouse")`) keep the previous key-value sort, since Spark cannot resolve the shard-number function there. Shard routing tables (`ShardUtils.calcShard`) are now precomputed once per cluster instead of rebuilt per call, keeping the shard-number sort cheap and speeding up per-row shard routing in the writer.
- Stopped leaking the connector-only `ssl` option into the clickhouse-java client ([#563](https://github.com/ClickHouse/spark-clickhouse-connector/pull/563)). `option.ssl` (which selects the `https://`/`http://` URL scheme) is now read into a first-class `NodeSpec.ssl` field and stripped from the options forwarded to the client. As a failsafe, the forwarded options are filtered to those the v2 client recognizes and any dropped key is logged, so connector-only settings and typos (e.g. `ssl_mode`) no longer trigger `Unknown and unmapped config properties` warnings. No behavior change — SSL is still driven by the URL scheme.
- Tables containing columns with unsupported ClickHouse types (e.g. `AggregateFunction`, `Point`) no longer fail every query and write during analysis ([#457](https://github.com/ClickHouse/spark-clickhouse-connector/issues/457)). Such columns now appear in the Spark table schema with a placeholder `unsupported` type (the original ClickHouse type is kept in the field metadata under `clickhouse.type`), so operations touching only supported columns succeed, while reading an unsupported column — explicitly or via `SELECT *` — or writing to it fails with an error listing the offending columns and their ClickHouse types. The columns are also listed in the `unsupported.columns` table property (visible via `SHOW TBLPROPERTIES` / `DESCRIBE TABLE EXTENDED`). Applies to all Spark profiles (3.3/3.4/3.5/4.0).
- Honor the ClickHouse `use_time_zone` option for catalog timezone selection ([#548](https://github.com/ClickHouse/spark-clickhouse-connector/pull/548)). When the connector-specific `timezone` option is not set, `option.use_time_zone` is now used as a fallback for the catalog timezone (an explicit `timezone` still takes precedence). The value continues to be filtered out of the raw ClickHouse client options.
- Fixed writing `VariantType` nested inside `Array`/`Map`/`Struct` columns via Arrow format ([#541](https://github.com/ClickHouse/spark-clickhouse-connector/pull/541)). Previously only top-level `VariantType` fields were JSON-stringified, so nested variants (e.g. writing to a ClickHouse `Array(JSON)` column) failed with `CANNOT_PARSE_QUOTED_STRING`.
- Prevented extra quotes in filter expressions when columns have special characters ([#538](https://github.com/ClickHouse/spark-clickhouse-connector/pull/538)).
- Moved the `useNullableQuerySchema` override from `ClickHouseTable` to `ClickHouseCatalog` ([#516](https://github.com/ClickHouse/spark-clickhouse-connector/pull/516)). The override had no effect on `ClickHouseTable` (which does not implement `TableCatalog`); applying it on the catalog ensures Spark honors the configured nullable query-schema behavior (SPARK-43390).

## [0.10.0] - 2026-01-19

### Added
- Variant type support ([#456](https://github.com/ClickHouse/spark-clickhouse-connector/pull/456)). Added support for Spark 4.0's `VariantType` mapped to ClickHouse's `JSON`/`Variant` type. Requires Spark 4.0+ and ClickHouse 25.3+.
- TableProvider API support ([#471](https://github.com/ClickHouse/spark-clickhouse-connector/pull/471)). Added `ClickHouseTableProvider` implementation enabling format-based access pattern (`.format("clickhouse")`), making the connector compatible with Databricks Unity Catalog and other environments that require TableProvider API.
- Support for macros in cluster names ([#400](https://github.com/ClickHouse/spark-clickhouse-connector/pull/400)). The connector now resolves ClickHouse macros (e.g., `{cluster}`) in Distributed table cluster names, allowing dynamic cluster resolution based on node-specific macro definitions.

### Changed
- **Breaking Change**: Default value of `spark.clickhouse.ignoreUnsupportedTransform` changed from `false` to `true` ([#499](https://github.com/ClickHouse/spark-clickhouse-connector/pull/499)). Writes to tables with unsupported partition/sharding expressions (e.g., `PARTITION BY tuple()`, `PARTITION BY substring(...)`) now log a warning and continue instead of failing. To restore the old fail-fast behavior, set `spark.clickhouse.ignoreUnsupportedTransform=false`. **Warning**: For Distributed tables with `spark.clickhouse.write.distributed.convertLocal=true`, unsupported sharding keys may cause data corruption. The connector validates this and throws an error by default. To allow it, explicitly set `spark.clickhouse.write.distributed.convertLocal.allowUnsupportedSharding=true`.

### Fixed
- Fixed UInt64 type mapping to prevent data loss and overflow ([#477](https://github.com/ClickHouse/spark-clickhouse-connector/pull/477)). ClickHouse `UInt64` type (range: 0 to 18446744073709551615) is now mapped to Spark `DecimalType(20, 0)` instead of `LongType` to safely handle the full value range without overflow. Previously, values greater than 9223372036854775807 (Long.MAX_VALUE) would overflow or lose precision.

## [0.9.0] - 2025-12-01

### Added
- Support for Spark 4.0 ([#452](https://github.com/ClickHouse/spark-clickhouse-connector/pull/452)). This enables compatibility with the latest Spark version, allowing users to leverage new Spark 4.0 features and improvements.
- Support for reading with settings ([#367](https://github.com/ClickHouse/spark-clickhouse-connector/pull/367)). Users can now pass ClickHouse settings when reading data, providing more control over query execution.
- Binary reader supports String for Array/Map reading ([#395](https://github.com/ClickHouse/spark-clickhouse-connector/pull/395)). Improved handling of String types when reading Array and Map columns in binary format.
- Struct type support ([#453](https://github.com/ClickHouse/spark-clickhouse-connector/pull/453)). Added support for reading and writing ClickHouse Struct types, expanding the range of supported data types.

### Changed
- Updated ClickHouse Java client version to 0.9.4 ([#428](https://github.com/ClickHouse/spark-clickhouse-connector/pull/428)). This update brings bug fixes and improvements from the latest ClickHouse Java client.
- Aligned Spark 4.0 dependencies with Spark 4.0.1 release ([#458](https://github.com/ClickHouse/spark-clickhouse-connector/pull/458)). Ensures compatibility with the stable Spark 4.0.1 release.
- Updated supported ClickHouse versions ([#425](https://github.com/ClickHouse/spark-clickhouse-connector/pull/425)). Updated the list of tested and supported ClickHouse server versions.

### Fixed
- Fixed tests and SonarQube configuration ([#419](https://github.com/ClickHouse/spark-clickhouse-connector/pull/419), [#422](https://github.com/ClickHouse/spark-clickhouse-connector/pull/422), [#423](https://github.com/ClickHouse/spark-clickhouse-connector/pull/423)). Resolved issues with test execution and code quality analysis tools.
- Fixed resources configuration ([#426](https://github.com/ClickHouse/spark-clickhouse-connector/pull/426)). Corrected resource file handling in the build process.

## [0.8.1] - 2024-11-05

### Fixed
- Protect from ArrayIndexOutOfBoundsException exception when extracting values for user agent ([#360](https://github.com/ClickHouse/spark-clickhouse-connector/pull/360)). Fixed a potential crash when parsing user agent strings, improving stability.

## [0.8.0] - 2024-08-12

### Added
- Support for Spark 3.5. Added compatibility with Apache Spark 3.5, expanding the range of supported Spark versions.
- Added dedicated user agent. The connector now identifies itself with a specific user agent string for better tracking and debugging.

### Changed
- Upgraded to Java client version 0.6.3. Updated to a newer version of the ClickHouse Java client with improved stability and features.
- Tested against cloud. The connector has been validated against ClickHouse Cloud environments.

### Removed
- gRPC support is removed, now HTTP is the only option. The gRPC protocol has been deprecated and removed in favor of HTTP, which provides better compatibility and is the recommended protocol.

### Breaking Changes
- Project groupId is renamed from `com.github.housepower` to `com.clickhouse.spark`. Users need to update their dependency coordinates when upgrading.
- Class `xenon.clickhouse.ClickHouseCatalog` is renamed to `com.clickhouse.spark.ClickHouseCatalog`. Code using the old class name needs to be updated to the new package structure.

## [0.7.3] - 2024-02-06

### Changed
- Compatible with Spark 3.3, 3.4
- Uses ClickHouse JDBC version 0.4.6

## [0.6.1] - 2023-04-27

### Fixed
- Spark 3.3: Fix custom options

## [0.6.0] - 2023-03-13

### Added
- Support for reading Bool type
- Support for RowBinary format in reading
- Support for read metrics
- Support `Date` type as partition column in `dropPartition`
- Support `tcp_port` in catalog option
- Allow setting arbitrary options for ClickHouseClient

### Changed
- Changed default protocol to HTTP
- Simplified spark.clickhouse.write.format values
- Use clickhouse java client to parse schema
- Renamed and reorganized functions

### Fixed
- Fixed Decimal reading in JSON format
- Fixed timestamp value transformation
- Respect ClickHouse ORDER BY Clause default behavior

## [0.5.0] - 2022-08-09

### Added
- Switched from ClickHouse raw gRPC Client to ClickHouse Official Java Client
- HTTP protocol support added
- Support compression on reading
- Support write metrics
- Add column comment when create clickhouse table

### Changed
- Extended range of supported ClickHouse Server versions
- Use ClickHouse Java client
- Support compression on reading

### Removed
- gzip and zstd write compression support has been removed (currently supported codecs are `none`, `lz4` (default))

[Unreleased]: https://github.com/ClickHouse/spark-clickhouse-connector/compare/v0.11.0...HEAD
[0.11.0]: https://github.com/ClickHouse/spark-clickhouse-connector/releases/tag/v0.11.0
[0.10.2]: https://github.com/ClickHouse/spark-clickhouse-connector/releases/tag/v0.10.2
[0.10.1]: https://github.com/ClickHouse/spark-clickhouse-connector/releases/tag/v0.10.1
[0.10.0]: https://github.com/ClickHouse/spark-clickhouse-connector/releases/tag/v0.10.0
[0.9.0]: https://github.com/ClickHouse/spark-clickhouse-connector/releases/tag/v0.9.0
[0.8.1]: https://github.com/ClickHouse/spark-clickhouse-connector/releases/tag/v0.8.1
[0.8.0]: https://github.com/ClickHouse/spark-clickhouse-connector/releases/tag/v0.8.0
[0.7.3]: https://github.com/ClickHouse/spark-clickhouse-connector/releases/tag/v0.7.3
[0.6.1]: https://github.com/ClickHouse/spark-clickhouse-connector/releases/tag/v0.6.1
[0.6.0]: https://github.com/ClickHouse/spark-clickhouse-connector/releases/tag/v0.6.0
[0.5.0]: https://github.com/ClickHouse/spark-clickhouse-connector/releases/tag/v0.5.0
