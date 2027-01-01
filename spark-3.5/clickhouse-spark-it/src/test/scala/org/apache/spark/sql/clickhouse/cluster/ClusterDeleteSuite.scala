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

package org.apache.spark.sql.clickhouse.cluster

class ClusterDeleteSuite extends SparkClickHouseClusterTest {

  test("truncate distribute table") {
    withSimpleDistTable("single_replica", "db_truncate", "tbl_truncate", true) { (_, db, tbl_dist, _) =>
      assert(spark.table(s"$db.$tbl_dist").count() === 4)
      spark.sql(s"TRUNCATE TABLE $db.$tbl_dist")
      assert(spark.table(s"$db.$tbl_dist").count() === 0)
    }
  }

  test("delete from distribute table") {
    withSimpleDistTable("single_replica", "db_delete", "tbl_delete", true) { (_, db, tbl_dist, _) =>
      assert(spark.table(s"$db.$tbl_dist").count() === 4)
      spark.sql(s"DELETE FROM $db.$tbl_dist WHERE m = 1")
      assert(spark.table(s"$db.$tbl_dist").count() === 3)
    }
  }

  test("delete, truncate and drop a distribute table whose cluster is a macro") {
    withSimpleDistTableUsingMacro("{cluster}", "single_replica", "db_macro", "tbl_macro", true) {
      (_, db, tbl_dist, _) =>
        spark.sql(s"DELETE FROM $db.$tbl_dist WHERE m = 1")
        assert(spark.table(s"$db.$tbl_dist").count() === 3)
        spark.sql(s"ALTER TABLE $db.$tbl_dist DROP PARTITION(m = 2)")
        assert(spark.table(s"$db.$tbl_dist").count() === 2)
        spark.sql(s"TRUNCATE TABLE $db.$tbl_dist")
        assert(spark.table(s"$db.$tbl_dist").count() === 0)
        spark.sql(s"DROP TABLE $db.$tbl_dist")
        assert(!spark.catalog.tableExists(s"$db.$tbl_dist"))
    }
  }

  test("drop a distribute table that exists on one node only") {
    autoCleanupDistTable("single_replica", "db_one_node", "tbl_one_node") { (cluster, db, tbl_dist, tbl_local) =>
      runClickHouseSQL(s"CREATE TABLE $db.$tbl_local ON CLUSTER $cluster (id Int64) ENGINE = MergeTree ORDER BY id")
      runClickHouseSQL(s"CREATE TABLE $db.$tbl_dist (id Int64) ENGINE = Distributed($cluster, $db, $tbl_local, id)")
      spark.sql(s"DROP TABLE $db.$tbl_dist")
      assert(!spark.catalog.tableExists(s"$db.$tbl_dist"))
    }
  }
}
