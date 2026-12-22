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
    ClickHouseArrowReader.selectItem(columns)("`c`", StructField("c", dataType, nullable))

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
  }

  test("only the elements that need it are converted inside arrays, maps and tuples") {
    assert(select(ArrayType(StringType)) === "arrayMap(x0 -> toString(x0), `c`)")
    assert(select(ArrayType(ArrayType(DecimalType(38, 0)))) ===
      "arrayMap(x0 -> arrayMap(x1 -> toDecimal128(x1, 0), x0), `c`)")
    assert(select(MapType(IntegerType, StringType)) === "mapApply((k0, v0) -> (k0, toString(v0)), `c`)")
    assert(select(MapType(StringType, LongType)) === "mapApply((k0, v0) -> (toString(k0), v0), `c`)")
    assert(select(MapType(StringType, ArrayType(VariantType))) ===
      "mapApply((k0, v0) -> (toString(k0), arrayMap(x1 -> toJSONString(x1), v0)), `c`)")
    assert(select(new StructType().add("a", ShortType).add("b", StringType)) ===
      "tuple(tupleElement(`c`, 1), toString(tupleElement(`c`, 2)))")
    val tuples = ArrayType(
      new StructType().add("a", StringType).add("b", MapType(StringType, LongType)),
      containsNull = false
    )
    assert(select(tuples) ===
      "arrayMap(x0 -> tuple(toString(tupleElement(x0, 1)), " +
      "mapApply((k1, v1) -> (toString(k1), v1), tupleElement(x0, 2))), `c`)")
  }

  // ClickHouse's old analyzer mixes up a lambda parameter and a selected column of the same name
  test("no lambda parameter is named as a selected column") {
    val columns = Set("c", "x0", "k1", "v0")
    assert(select(ArrayType(StringType), columns = columns) === "arrayMap(x1 -> toString(x1), `c`)")
    assert(select(ArrayType(ArrayType(StringType)), columns = columns) ===
      "arrayMap(x1 -> arrayMap(x2 -> toString(x2), x1), `c`)")
    assert(select(MapType(StringType, ArrayType(StringType)), columns = columns) ===
      "mapApply((k2, v2) -> (toString(k2), arrayMap(x3 -> toString(x3), v2)), `c`)")
  }

  test("a nullable tuple is selected as it is, or keeps its NULLs when its fields need a conversion") {
    assert(select(new StructType().add("a", ShortType), nullable = true) === "`c`")
    val tuple = new StructType().add("a", StringType)
    assert(select(tuple, nullable = true) === "if(isNull(`c`), NULL, tuple(toString(tupleElement(`c`, 1))))")
    // the tuple is nullable as an array element, a map value and a field of another tuple too
    assert(select(ArrayType(tuple)) ===
      "arrayMap(x0 -> if(isNull(x0), NULL, tuple(toString(tupleElement(x0, 1)))), `c`)")
    assert(select(MapType(IntegerType, tuple)) ===
      "mapApply((k0, v0) -> (k0, if(isNull(v0), NULL, tuple(toString(tupleElement(v0, 1))))), `c`)")
    assert(select(new StructType().add("n", ShortType).add("t", tuple)) ===
      "tuple(tupleElement(`c`, 1), if(isNull(tupleElement(`c`, 2)), NULL, " +
      "tuple(toString(tupleElement(tupleElement(`c`, 2), 1)))))")
  }
}
