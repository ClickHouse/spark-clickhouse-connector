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

# Code Layout & Cross-Version Conventions

## Module layout

Gradle multi-project build parameterized by `spark_binary_version` and
`scala_binary_version`. One invocation = one Spark version.

```
clickhouse-core/           Spark-agnostic core: NodeClient/ClusterClient,
                           NodeSpec/ClusterSpec/TableSpec, sharding hash
                           functions, format plumbing, SQL parser, test mixins.
clickhouse-core-it/        Core IT tests (no Spark dep).
spark-common/              Sources that are the same for Spark 3.4 … 4.2:
                             clickhouse-spark/src/{main,test}/
                             clickhouse-spark-it/src/test/
                           Not a Gradle project: each spark-<v>/ project (except
                           3.3) adds these as extra source directories.
spark-3.3/                 ┐
spark-3.4/                 │
spark-3.5/                 ├─ Per-Spark-version trees. Each one contains:
spark-4.0/                 │    clickhouse-spark/          (main connector code)
spark-4.1/                 │    clickhouse-spark-runtime/  (shadowed runtime jar)
spark-4.2/                 ┘    clickhouse-spark-it/       (Spark IT tests)
docker/                    Compose files for single-node + cluster CH.
.github/workflows/         CI.
```

## Where to edit

Paths under `clickhouse-spark/src/main/scala/`. A file is either in
`spark-common/` (one copy for 3.4 … 4.2) or in each `spark-<v>/`; 3.3 always
has its own copy. `ls` both before editing:

- `com/clickhouse/spark/`
  - `ClickHouseCatalog.scala` — `TableCatalog` + `SupportsNamespaces` +
    `FunctionCatalog`. Owns the long-lived `NodeClient`; discovers cluster
    topology on `initialize`.
  - `ClickHouseTableProvider.scala` — `TableProvider` for the `clickhouse`
    short name. Internally constructs a temporary `ClickHouseCatalog`; keep
    behavior consistent with the catalog path.
  - `ClickHouseTable.scala` — `Table` impl wired to read/write builders.
  - `read/` — `ClickHouseRead.scala` (Scan / ScanBuilder / push-downs),
    `ClickHouseReader.scala` (partition reader), `read/format/` readers.
  - `write/` — `ClickHouseWrite.scala` (WriteBuilder / BatchWrite),
    `ClickHouseWriter.scala` (DataWriter), `write/format/` writers.
  - `func/` — pushable scalar functions (xxHash64, MurmurHash2/3, CityHash64,
    MultiStringArgsHash) and the function registries.
- `org/apache/spark/sql/clickhouse/`
  - `ClickHouseSQLConf.scala` — Spark `SQLConf` entries (`spark.clickhouse.*`).
    Changes require regenerating the `ConfigurationSuite` golden file (see
    [`build-and-test.md`](build-and-test.md)).
  - `ExprUtils.scala` — Spark `Expression` ↔ ClickHouse expression mapping.
    **Most cross-version drift lives here. Review with extreme care.**

Shared code lives in `clickhouse-core/src/main/scala/com/clickhouse/spark/`,
notably `client/` (`NodeClient`, `ClusterClient`), `spec/` (`NodeSpec`,
`ClusterSpec`, `TableSpec`, engines, partitioning), and `expr/` (`ExprRender`
— renders compiled expressions/sort orders into SQL).

---

## Cross-version duplication is intentional

Files that are the same for Spark 3.4 … 4.2 live once in `spark-common/`. A
change there lands in all of those versions; the matching `spark-3.3/` copy
still needs the change by hand.

The files that stay in `spark-<v>/` (3.4 … 4.2) differ between Spark versions,
mostly where the underlying Spark API does. **Whenever you change one of those
in one tree, you almost certainly need the same change in the others.** This
is the single most common defect in PRs to this repo.

- Only move a file into `spark-common/` when every 3.4 … 4.2 copy is the same.
  Don't add Spark-version branches or shims to make a file fit.
- When a `spark-common/` file has to start differing for one Spark version,
  move it back into every `spark-<v>/` tree rather than branching inside it.
- Never keep a copy of the same file in both `spark-common/` and a
  `spark-<v>/` tree: the build fails (duplicate classes for Scala sources, a
  duplicate-entry error for resources).
- Code in `spark-common/` compiles against every 3.4 … 4.2 Spark version and,
  for 3.4 / 3.5, Scala 2.12 too, and may call the per-version files
  (`ExprUtils`, the readers and writers, …).

### Push-down surface

The connector's read path implements a fixed set of Spark V2
`SupportsPushDown*` interfaces. Everything else (projections with
expressions, joins, sort without limit, window functions, etc.) runs in
Spark on the result rows. This is intentional, not an oversight.

| Concern | Hook in `ClickHouseRead.scala` | Translation contract |
|--|--|--|
| `WHERE` filters | `ClickHouseScanBuilder.pushFilters` (mixes `SupportsPushDownFilters`) | `SQLHelper.compileFilter(f): Option[String]`. Unsupported filters are returned to Spark for post-filtering — `null`/`None` is the supported "not pushable" signal. |
| `GROUP BY` + agg fns | `ClickHouseScanBuilder.pushAggregation` (mixes `SupportsPushDownAggregates`) | `SQLHelper.compileAggregate(AggregateFunc): Option[String]`. All-or-nothing per call. Limited to `MIN`/`MAX`/`COUNT`/`SUM`/`COUNT(*)` on a single-segment `NamedReference`. Issues a probe `... WHERE 1=0` to derive the output schema. An empty task must not contribute ClickHouse's empty-set defaults (`0`, `[]`): without `GROUP BY` the query gets `HAVING count() > 0`, or, when there is a `COUNT` (whose `0` row Spark needs), `MIN`/`MAX` become `if(count() = 0, NULL, …)` and `SUM` `sumOrNull`, and container `MIN`/`MAX` is declined. The clause is threaded as `groupByClause`. |
| `LIMIT n` | `ClickHouseScanBuilder.pushLimit` (mixes `SupportsPushDownLimit`) | Stored as `_limit`, threaded into the final SQL. |
| `ORDER BY … LIMIT n` (top-N) | `ClickHouseScanBuilder.pushTopN` (mixes `SupportsPushDownTopN`, gated by `spark.clickhouse.read.pushdown.topN`, default `true`) | Each sort order is translated via `ExprUtils.toClickHouseSortOrderOpt` + `ExprRender.renderOrder` (shared `clickhouse-core/.../expr/`). All-or-nothing: if any order is untranslatable (or the conf is off), returns `false`. On success renders an `ORDER BY …` clause (threaded as `orderByClause`) and sets `_limit`. **Partial push-down** (`isPartiallyPushed = true`): each input partition runs its own `ORDER BY … LIMIT n` local top-N, and Spark performs the final global merge across partitions. |
| Column pruning | `ClickHouseScanBuilder.pruneColumns` (mixes `SupportsPushDownRequiredColumns`) | Narrows `_readSchema` by name match. **No expression rewriting** — projections that are anything other than a column reference run in Spark. |
| Runtime/DPP filters | `ClickHouseBatchScan.{filter, filterAttributes}` (mixes `SupportsRuntimeFiltering`, gated by `spark.clickhouse.read.runtimeFilter.enabled`) | At `createReader` time, `runtimeFilters` are `compileFilters`-rendered and `AND`-merged into the per-partition `filtersExpr`. |
| Function lookup in expressions | `ExprUtils.toCatalyst` / `toSparkExpression` / `toSparkTransformOpt` + `FunctionRegistry` | V2 `ApplyTransform` whose name resolves in the `FunctionRegistry` is recognised; args walk recursively. |
| DDL `PARTITION BY` rendering | `ExprUtils.toClickHouse(transform: Transform): Expr` | Used at table create/alter time. Identifier quoting is the user's responsibility (DDL is user-typed). Do not "fix" this in lockstep with read-path quoting. |
| Catalog functions (`SHOW FUNCTIONS`, etc.) | `ClickHouseCatalog.{listFunctions, loadFunction}` (`extends FunctionCatalog`) | Backed by `StaticFunctionRegistry` (built-in hash funcs) + a `DynamicFunctionRegistry` populated at `initialize` (per-cluster shard hash funcs, e.g. `clickhouse_shard_xxHash64`). |

**Explicit non-goals (and how Spark falls back):**

- **No projection push-down.** Spark V2 has no `SupportsPushDownProjection`
  at all — projection is column pruning (`SupportsPushDownRequiredColumns`)
  only. `ClickHouseScanBuilder.pruneColumns` matches by **top-level field
  name** (`requiredCols.contains(field.name)`), so nested struct/map/array
  members are still fetched in full and any expression beyond a bare column
  reference (`col + 1`, `length(s)`, `s.a`) runs in Spark.
- **No join push-down.** `SupportsPushDownJoin` (SPARK-52187) only exists
  in Spark 4.1+ and no tree implements it. Zero matches for
  `JoinPushdown|pushDownJoin|SupportsPushDownJoin` on `main`. Joins run
  as two independent `ClickHouseBatchScan`s plus a Spark-side join.
  `ClickHouseCommandRunner` is **not** a join escape hatch — it's an
  `ExternalCommandRunner` returning `Array[String]`, intended for DDL.
- **No source-side expression evaluation beyond `SQLHelper`.** Bugs in
  `compileFilter` / `compileAggregate` silently produce wrong results, not
  exceptions. Add tests that assert the generated SQL string, not just the
  result rows.

### Cross-version drift

The six trees diverge in narrow, predictable places. Diff carefully:

- **Spark 4.x reworked `AnalysisException` for error classes.** 4.0 / 4.1 / 4.2:
  `new AnalysisException(errorClass = "...", messageParameters = Map(...))`.
  3.3 / 3.4 / 3.5 still use the positional
  `new AnalysisException(message, cause = Some(e))`. The
  `UnsupportedOperationException` handler in `ExprUtils.scala` is the
  canonical place this shows up; compare each tree before copying.
- **`ExprUtils` function-translation signatures differ between 3.3 and
  3.4+.** 3.4 / 3.5 / 4.x thread a `functionRegistry: FunctionRegistry`
  argument through `toCatalyst`, `toSparkTransformOpt`, `toSparkExpression`,
  `toClickHouse`, and `toClickHouseSortOrderOpt` (so 3.3 calls
  `pushTopN`'s `toClickHouseSortOrderOpt(o)` while 3.4+ call
  `toClickHouseSortOrderOpt(o, scanJob.functionRegistry)`). 3.3 has no
  `FunctionRegistry` parameter on these signatures — `ApplyTransform`
  resolution is narrower as a result, and any
  push-down that wants to translate a Spark function call into a ClickHouse
  one must implement the 3.3 path more conservatively. Do not paste a 3.4+
  patch into 3.3 without auditing every call site.
- **`SupportsPushDown*` mix-in list on `ClickHouseScanBuilder` is uniform
  on `main` today** (TopN + Limit + Filters + Aggregates + RequiredColumns)
  but is *not* guaranteed to stay uniform across versions if a future Spark
  release adds an interface only one tree implements. Always grep the actual
  `extends ScanBuilder with ...` line in each tree before assuming
  identical surface.
- **Spark 4.2 widened catalyst case classes the connector pattern-matches
  on.** `TransformExpression` gained a 4th field (`reducedWith`), and
  `CharType` / `VarcharType` gained a `collation` field, so `spark-4.2/`
  matches `TransformExpression(f, _, _, _)`, `CharType(_, _)` and
  `VarcharType(_, _)` (in `ExprUtils`, `ClickHouseWriter`, `SchemaUtils`)
  where 4.0 / 4.1 use one wildcard fewer. These are the only source
  differences between `spark-4.1/` and `spark-4.2/`.

### `VariantType` is Spark 4.x-only

The symbols `VariantType`, `VariantVal`, and `Variant` do not exist on the
Spark 3.x classpath. Variant-handling code — the 4.x `ClickHouseArrowStreamWriter`
override of `revisedDataSchema`, its `variantToJsonString` helper,
schema-mapping branches, related tests — lives **only** in the 4.x trees
(`spark-4.0/`, `spark-4.1/`, `spark-4.2/`). (The base `ClickHouseWriter.revisedDataSchema`
field itself exists in every version; only the Variant-rewrite override is
4.x-only.)

---

## The Java client (V2) — non-negotiables

All real I/O goes through `com.clickhouse.spark.client.NodeClient`, which
wraps `com.clickhouse.client.api.Client` from `com.clickhouse:client-v2`.

- **Never use the deprecated V1 API** — the symbols to grep against are
  `com.clickhouse.client.ClickHouseClient`, `ClickHouseRequest`,
  `ClickHouseResponse`. V2 only (`com.clickhouse.client.api.*`).
- `Client` and `NodeClient` are `AutoCloseable`. The catalog owns the
  top-level instance; per-shard clients live in `ClusterClient`.
- **Read wire formats:** `json` → `JSONCompactEachRowWithNamesAndTypes`,
  `binary` → `RowBinaryWithNamesAndTypes`. Selected via
  `spark.clickhouse.read.format`.
- **Write wire formats:** `json` → `JSONEachRow`, `arrow` → `ArrowStream`.
  Selected via `spark.clickhouse.write.format`.
- **Read and write format names are not symmetric** — `arrow` is write-only,
  `binary` is read-only. New data types must be wired through every format
  the user could pick on either side, not just the default.
- **`Client.Builder.setOption(...)` silently drops arbitrary ClickHouse
  server settings.** Only keys prefixed with `clickhouse_setting_` are
  translated into URL params / `SETTINGS` clauses; everything else is stored
  on the client config but never reaches the server. Use catalog
  `option.clickhouse_setting_<name>=<value>`, or
  `spark.clickhouse.read.settings=<k>=<v>,...` (literal `SETTINGS` clause on
  the SELECT). **There is no `spark.clickhouse.write.settings`** — for
  write-path server settings, use `option.clickhouse_setting_*`.
- **Arrow write Variant workaround (Spark 4.x only):**
  `spark-4.<v>/clickhouse-spark/.../write/format/ClickHouseArrowStreamWriter.scala`
  (identical in 4.0 / 4.1 / 4.2)
  overrides `revisedDataSchema` to rewrite every `VariantType` field to
  `StringType`, then serializes each value via a local `variantToJsonString`
  helper before handing it to the Arrow writer (see
  [*`VariantType` is Spark 4.x-only*](#varianttype-is-spark-4x-only) above for
  why this lives only in the 4.x trees). Intentional, not dead code: ClickHouse's
  Arrow input format does not recognise Arrow `Union`, the `arrow.variant`
  extension type, or any other structural Variant encoding. Do not "clean it up"
  without first verifying ClickHouse's Arrow reader can consume the new encoding
  end-to-end.
