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

/** How the primary key split sizes the read of a table: into a number of tasks, or by the rows each task reads. */
sealed trait PrimaryKeySplitSettings

object PrimaryKeySplitSettings {

  /** About `tasks` ranges holding as many rows each. */
  case class Tasks(tasks: Int) extends PrimaryKeySplitSettings

  /** A range per `rowsPerTask` rows read. */
  case class RowsPerTask(rowsPerTask: Long) extends PrimaryKeySplitSettings

  // the tasks of a read neither setting sizes, per core of Spark's default parallelism
  private val DefaultTasksPerCore = 3

  /** The size of a read neither setting sizes: three tasks per core of Spark's default parallelism. */
  def default(defaultParallelism: Int): Tasks = Tasks(DefaultTasksPerCore * defaultParallelism)

  /** For one of `tables` sharing `read`: an equal share of its tasks, one at least, or its rows per task. */
  def perTable(read: PrimaryKeySplitSettings, tables: Int): PrimaryKeySplitSettings = read match {
    case Tasks(tasks) => Tasks(math.max(1, tasks / tables))
    case rowsPerTask: RowsPerTask => rowsPerTask
  }
}
