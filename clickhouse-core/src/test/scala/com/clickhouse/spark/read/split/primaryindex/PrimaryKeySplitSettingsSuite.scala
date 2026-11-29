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

package com.clickhouse.spark.read.split.primaryindex

import com.clickhouse.spark.read.split.primaryindex.PrimaryKeySplitSettings.{RowsPerTask, Tasks}
import org.scalatest.funsuite.AnyFunSuite

class PrimaryKeySplitSettingsSuite extends AnyFunSuite {

  test("a read neither setting sizes gets three tasks per core") {
    assert(PrimaryKeySplitSettings.default(defaultParallelism = 2) === Tasks(6))
  }

  test("tables sharing a read get an equal share of its tasks, one each at least") {
    assert(PrimaryKeySplitSettings.perTable(Tasks(8), tables = 1) === Tasks(8))
    assert(PrimaryKeySplitSettings.perTable(Tasks(8), tables = 2) === Tasks(4))
    assert(PrimaryKeySplitSettings.perTable(Tasks(8), tables = 3) === Tasks(2))
    assert(PrimaryKeySplitSettings.perTable(Tasks(2), tables = 4) === Tasks(1))
  }

  test("tables sharing a read each get its rows per task") {
    assert(PrimaryKeySplitSettings.perTable(RowsPerTask(1000), tables = 4) === RowsPerTask(1000))
  }
}
