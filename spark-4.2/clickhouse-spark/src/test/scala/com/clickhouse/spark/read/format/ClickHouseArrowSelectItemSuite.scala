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

package com.clickhouse.spark.read.format

import org.apache.spark.sql.types._
import org.scalatest.funsuite.AnyFunSuite

class ClickHouseArrowSelectItemSuite extends AnyFunSuite {

  private def select(dataType: DataType, nullable: Boolean = false, columns: Set[String] = Set("c")): String =
    ClickHouseArrowQuery.selectItem(columns)("`c`", StructField("c", dataType, nullable))

  test("values Arrow carries as their Spark type are selected as they are stored") {
    Seq(
      BooleanType,
      ByteType,
      ShortType,
      IntegerType,
      LongType,
      FloatType,
      DoubleType,
      DateType,
      TimestampType,
      BinaryType,
      DecimalType(9, 2),
      DecimalType(20, 0),
      DecimalType(38, 10),
      ArrayType(LongType),
      MapType(IntegerType, ArrayType(DateType)),
      new StructType().add("a", ShortType).add("b", ArrayType(TimestampType))
    ).foreach(dataType => assert(select(dataType) === "`c`", dataType))
  }

  test("strings, wide integers, variants and nulls are converted by ClickHouse") {
    assert(select(StringType) === "toString(`c`)")
    assert(select(StringType, nullable = true) === "toString(`c`)")
    assert(select(DecimalType(38, 0)) === "toDecimal128(`c`, 0)")
    assert(select(VariantType) === "toJSONString(`c`)")
    assert(select(NullType, nullable = true) === "CAST(`c` AS Nullable(UInt8))")
    assert(select(MapType(NullType, NullType)) ===
      "mapApply((__spark_k0, __spark_v0) -> (CAST(__spark_k0 AS UInt8), CAST(__spark_v0 AS Nullable(UInt8))), `c`)")
  }

  test("only the elements that need it are converted inside arrays, maps and tuples") {
    assert(select(ArrayType(StringType)) === "arrayMap(__spark_x0 -> toString(__spark_x0), `c`)")
    assert(select(ArrayType(ArrayType(DecimalType(38, 0)))) ===
      "arrayMap(__spark_x0 -> arrayMap(__spark_x1 -> toDecimal128(__spark_x1, 0), __spark_x0), `c`)")
    assert(select(MapType(IntegerType, StringType)) ===
      "mapApply((__spark_k0, __spark_v0) -> (__spark_k0, toString(__spark_v0)), `c`)")
    assert(select(MapType(StringType, LongType)) ===
      "mapApply((__spark_k0, __spark_v0) -> (toString(__spark_k0), __spark_v0), `c`)")
    assert(select(MapType(StringType, ArrayType(VariantType))) ===
      "mapApply((__spark_k0, __spark_v0) -> (toString(__spark_k0), " +
      "arrayMap(__spark_x1 -> toJSONString(__spark_x1), __spark_v0)), `c`)")
    assert(select(new StructType().add("a", ShortType).add("b", StringType)) ===
      "tuple(tupleElement(`c`, 1), toString(tupleElement(`c`, 2)))")
    val tuples = ArrayType(
      new StructType().add("a", StringType).add("b", MapType(StringType, LongType)),
      containsNull = false
    )
    assert(select(tuples) ===
      "arrayMap(__spark_x0 -> tuple(toString(tupleElement(__spark_x0, 1)), " +
      "mapApply((__spark_k1, __spark_v1) -> (toString(__spark_k1), __spark_v1), tupleElement(__spark_x0, 2))), `c`)")
  }

  // ClickHouse's old analyzer mixes up a lambda parameter and a selected column of the same name
  test("no lambda parameter is named as a selected column") {
    val columns = Set("c", "__spark_x0", "__spark_k1", "__spark_v0")
    assert(select(ArrayType(StringType), columns = columns) === "arrayMap(__spark_x1 -> toString(__spark_x1), `c`)")
    assert(select(ArrayType(ArrayType(StringType)), columns = columns) ===
      "arrayMap(__spark_x1 -> arrayMap(__spark_x2 -> toString(__spark_x2), __spark_x1), `c`)")
    assert(select(MapType(StringType, ArrayType(StringType)), columns = columns) ===
      "mapApply((__spark_k2, __spark_v2) -> (toString(__spark_k2), arrayMap(__spark_x3 -> toString(__spark_x3), " +
      "__spark_v2)), `c`)")
  }

  test("a nullable tuple is sent with a first element that says whether it is NULL") {
    val tuple = new StructType().add("a", ShortType)
    assert(select(tuple, nullable = true) === "tuple(isNull(`c`), tupleElement(`c`, 1))")
    assert(select(new StructType().add("a", StringType), nullable = true) ===
      "tuple(isNull(`c`), toString(tupleElement(`c`, 1)))")
    // the tuple is nullable as an array element, a map value and a field of another tuple too
    assert(select(ArrayType(tuple)) ===
      "arrayMap(__spark_x0 -> tuple(isNull(__spark_x0), tupleElement(__spark_x0, 1)), `c`)")
    assert(select(MapType(IntegerType, tuple)) ===
      "mapApply((__spark_k0, __spark_v0) -> (__spark_k0, tuple(isNull(__spark_v0), tupleElement(__spark_v0, 1))), `c`)")
    assert(select(new StructType().add("n", ShortType).add("t", tuple)) ===
      "tuple(tupleElement(`c`, 1), tuple(isNull(tupleElement(`c`, 2)), tupleElement(tupleElement(`c`, 2), 1)))")
  }
}
