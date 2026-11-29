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

/** Why a table is read in one task instead of key ranges. */
sealed trait Unsplit

/** The read's tasks, shared among its tables, leave the table one, so its index is not read. */
case object LimitedToOneTask extends Unsplit

/** The rows read are one task's at most, so there is nothing to cut. */
case object FitsOneTask extends Unsplit

/** Why a table can't be split by its primary key, with the failure when planning threw. */
case class NotSplittable(reason: String, cause: Option[Throwable] = None) extends Unsplit
