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

package com.clickhouse.spark.base

import scala.util.{Failure, Success, Try}

object RetryUtils {

  def retryOnReplicationError[T](
    operation: => T,
    operationName: String,
    maxRetries: Int = 5,
    failSilently: Boolean = false
  ): T = {
    var attempt = 0
    while (attempt < maxRetries)
      Try(operation) match {
        case Success(result) => return result
        case Failure(e) if e.getMessage.contains("Code: 341") && attempt < maxRetries - 1 =>
          // Code 341: UNFINISHED - replication in progress, retry
          attempt += 1
          Thread.sleep(Math.pow(2, attempt).toLong * 1000)
        case Failure(e) if failSilently && attempt == maxRetries - 1 =>
          System.err.println(s"Warning: $operationName failed after $maxRetries attempts: ${e.getMessage}")
          return null.asInstanceOf[T]
        case Failure(e) =>
          throw new RuntimeException(s"$operationName failed after $attempt attempts", e)
      }
    throw new RuntimeException(s"$operationName exhausted $maxRetries retries")
  }

  /**
   * Retries `operation` when ClickHouse Cloud fails the first insert into a new table with
   * `Code: 244 ... ZNODEEXISTS (at index 10) for part all_0_0_0`. That is a SharedMergeTree race on
   * the first part commit: the server rolls the part back ("Undoing transaction ... It shouldn't
   * happen"), so nothing was written and running the insert again cannot duplicate rows. It hit about
   * 16 first inserts a month across the connector test suites on the shared Cloud service, at any
   * load. Any other failure, and the last attempt's, is rethrown unchanged.
   */
  def retryOnFirstPartCommitConflict[T](operation: => T, maxRetries: Int = 3): T = {
    var attempt = 1
    while (true)
      Try(operation) match {
        case Success(result) => return result
        case Failure(e) if attempt < maxRetries && isFirstPartCommitConflict(e) =>
          System.err.println(s"Retrying after a first-part commit conflict (attempt $attempt): ${e.getMessage}")
          Thread.sleep(500L * attempt)
          attempt += 1
        case Failure(e) => throw e
      }
    throw new IllegalStateException("unreachable")
  }

  /** Whether `e`, or any of its causes, is the first-part ZNODEEXISTS commit conflict. */
  def isFirstPartCommitConflict(e: Throwable): Boolean =
    Iterator.iterate(e)(_.getCause).takeWhile(_ != null).exists { t =>
      val message = Option(t.getMessage).getOrElse("")
      message.contains("Code: 244") && message.contains("ZNODEEXISTS") && message.contains("for part all_0_0_0")
    }
}
