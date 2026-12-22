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

import java.net.{Inet4Address, InetAddress}

object IPv6Text {

  /**
   * Renders the value of an `IPv6` column as ClickHouse's `toString` does (`formatIPv6`): the longest
   * run of at least two zero groups, the first one on a tie, becomes `::`, and `::a.b.c.d` and
   * `::ffff:a.b.c.d` keep the IPv4 tail. An `Inet4Address` is read as the IPv4-mapped address
   * `::ffff:a.b.c.d`, which is what `InetAddress.getByAddress` returns for one.
   */
  def of(address: InetAddress): String = {
    val bytes = address match {
      case v4: Inet4Address => Array.fill[Byte](10)(0) ++ Array[Byte](-1, -1) ++ v4.getAddress
      case v6 => v6.getAddress
    }
    val groups = Array.tabulate(8)(i => (bytes(2 * i) & 0xff) << 8 | bytes(2 * i + 1) & 0xff)
    var zerosStart = -1
    var zerosLength = 1
    var i = 0
    while (i < 8) {
      var end = i
      while (end < 8 && groups(end) == 0) end += 1
      if (end - i > zerosLength) {
        zerosStart = i
        zerosLength = end - i
      }
      i = end + 1
    }
    def hex(from: Int, until: Int): String = groups.slice(from, until).map(Integer.toHexString).mkString(":")
    if (zerosStart == -1) {
      hex(0, 8)
    } else if (zerosStart == 0 && (zerosLength == 6 || zerosLength == 5 && groups(5) == 0xffff)) {
      (if (zerosLength == 5) "::ffff:" else "::") + bytes.drop(12).map(_ & 0xff).mkString(".")
    } else {
      hex(0, zerosStart) + "::" + hex(zerosStart + zerosLength, 8)
    }
  }
}
