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

package com.clickhouse.spark

import com.clickhouse.client.config.ClickHouseClientOption._

object Constants {
  // format: off
  //////////////////////////////////////////////////////////
  //////// clickhouse datasource catalog properties ////////
  //////////////////////////////////////////////////////////
  final val CATALOG_PROP_HOST           = "host"
  final val CATALOG_PROP_TCP_PORT       = "tcp_port"
  final val CATALOG_PROP_HTTP_PORT      = "http_port"
  final val CATALOG_PROP_PROTOCOL       = "protocol"
  final val CATALOG_PROP_USER           = "user"
  final val CATALOG_PROP_PASSWORD       = "password"
  final val CATALOG_PROP_DATABASE       = "database"
  final val CATALOG_PROP_TZ             = "timezone" // server(default), client, UTC+3, Asia/Shanghai, etc.
  final val CATALOG_INFER_RUNTIME_ENV   = "infer_runtime_env"
  final val CATALOG_PROP_OPTION_PREFIX  = "option."
  final val CATALOG_PROP_OPTION_TZ      = CATALOG_PROP_OPTION_PREFIX + USE_TIME_ZONE.getKey
  // Connector setting for the http/https scheme; captured as NodeSpec.ssl, not forwarded to client.
  final val CATALOG_PROP_SSL            = "ssl"
  final val CATALOG_PROP_IGNORE_OPTIONS = Seq(
    DATABASE.getKey, COMPRESS.getKey, DECOMPRESS.getKey, FORMAT.getKey, RETRY.getKey,
    USE_SERVER_TIME_ZONE.getKey, USE_SERVER_TIME_ZONE_FOR_DATES.getKey, SERVER_TIME_ZONE.getKey, USE_TIME_ZONE.getKey,
    CATALOG_INFER_RUNTIME_ENV)

  //////////////////////////////////////////////////////////
  ////////// clickhouse datasource table properties ////////
  //////////////////////////////////////////////////////////
  final val TABLE_PROP_UNSUPPORTED_COLUMNS = "unsupported.columns"

  //////////////////////////////////////////////////////////
  ////////// clickhouse datasource read properties /////////
  //////////////////////////////////////////////////////////
  final val READ_DISTRIBUTED_CONVERT_LOCAL_KEY = "spark.clickhouse.read.distributed.convertLocal"
  final val READ_SPLIT_STRATEGY_KEY            = "spark.clickhouse.read.split.strategy"
  final val READ_SPLIT_BY_PRIMARY_KEY_PARALLELISM_FIXED_KEY =
    "spark.clickhouse.read.split.byPrimaryKey.parallelismFixed"
  // values of READ_SPLIT_STRATEGY_KEY
  final val SPLIT_STRATEGY_NONE           = "none"
  final val SPLIT_STRATEGY_BY_PARTITION   = "byPartition"
  final val SPLIT_STRATEGY_BY_PRIMARY_KEY = "byPrimaryKey"

  //////////////////////////////////////////////////////////
  ///////// clickhouse datasource write properties /////////
  //////////////////////////////////////////////////////////
  // format: on
}
