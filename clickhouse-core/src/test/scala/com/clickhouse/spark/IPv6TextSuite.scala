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

import org.scalatest.funsuite.AnyFunSuite

import java.net.InetAddress

class IPv6TextSuite extends AnyFunSuite {

  // expected values are what toString of an IPv6 column prints in ClickHouse 26.11
  test("renders IPv6 addresses as ClickHouse does") {
    Seq(
      "0:0:0:0:0:0:0:0" -> "::",
      "0:0:0:0:0:0:0:1" -> "::1",
      "2001:db8:0:0:0:0:0:0" -> "2001:db8::",
      "2001:DB8:0:0:0:0:0:ABCD" -> "2001:db8::abcd",
      "2001:db8:1:2:3:4:5:6" -> "2001:db8:1:2:3:4:5:6",
      "2001:db8:0:1:1:1:1:1" -> "2001:db8:0:1:1:1:1:1",
      "2001:db8:0:0:1:0:0:1" -> "2001:db8::1:0:0:1",
      "1:0:0:2:0:0:0:3" -> "1:0:0:2::3",
      "0:0:0:0:0:0:a00:1" -> "::10.0.0.1",
      "0:0:0:0:0:0:1:0" -> "::0.1.0.0",
      "0:0:0:0:0:ffff:0:0" -> "::ffff:0.0.0.0",
      "0:0:0:0:ffff:0:a00:1" -> "::ffff:0:a00:1",
      "0:0:0:0:1:ffff:a00:1" -> "::1:ffff:a00:1",
      "64:ff9b:0:0:0:0:c000:221" -> "64:ff9b::c000:221"
    ).foreach { case (input, expected) =>
      assert(IPv6Text.of(InetAddress.getByName(input)) === expected, input)
    }
  }

  test("renders an Inet4Address as the IPv4-mapped address it was decoded from") {
    // InetAddress.getByAddress returns an Inet4Address for the 16 bytes of ::ffff:10.0.0.1
    val mapped = InetAddress.getByAddress(Array.fill[Byte](10)(0) ++ Array[Byte](-1, -1, 10, 0, 0, 1))
    assert(IPv6Text.of(mapped) === "::ffff:10.0.0.1")
  }
}
