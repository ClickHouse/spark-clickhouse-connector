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

import org.apache.spark.sql.clickhouse.ClickHouseSQLConf._

/** The split a read is configured for, `name` being its value of `read.taskSplitStrategy`. */
sealed abstract class TaskSplitStrategy(val name: String)

object TaskSplitStrategy {
  case object OneTask extends TaskSplitStrategy(TASK_SPLIT_STRATEGY_ONE_TASK)
  case object Partition extends TaskSplitStrategy(TASK_SPLIT_STRATEGY_PARTITION)
  case object PrimaryIndex extends TaskSplitStrategy(TASK_SPLIT_STRATEGY_PRIMARY_INDEX)

  private val values = Seq(OneTask, Partition, PrimaryIndex)

  /** The strategy of a name the conf has checked. */
  def of(name: String): TaskSplitStrategy =
    values.find(_.name == name).getOrElse(throw new IllegalArgumentException(s"Unknown task split strategy: $name"))
}
