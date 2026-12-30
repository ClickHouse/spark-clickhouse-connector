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

import com.clickhouse.spark.exception.CHClientException
import org.apache.arrow.memory.RootAllocator
import org.apache.arrow.vector._
import org.apache.arrow.vector.complex.{ListVector, MapVector, StructVector}
import org.apache.arrow.vector.types.pojo.{ArrowType, DictionaryEncoding, Field, FieldType}
import org.apache.spark.sql.types._
import org.apache.spark.sql.vectorized.{ColumnVector, ColumnarArray}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.math.{BigDecimal => JBigDecimal}
import java.nio.charset.StandardCharsets.UTF_8
import scala.collection.JavaConverters._

class ClickHouseArrowColumnVectorSuite extends AnyFunSuite with BeforeAndAfterAll {

  private val allocator = new RootAllocator(Long.MaxValue)

  // fails when a test left a buffer allocated
  override def afterAll(): Unit = allocator.close()

  private def field(name: String, fieldType: FieldType, children: Field*): Field =
    new Field(name, fieldType, children.asJava)

  private def nullable(arrowType: ArrowType): FieldType = FieldType.nullable(arrowType)

  /** Reads `vector` of `rows` rows as `dataType`, then closes it. */
  private def read[V <: FieldVector](dataType: DataType, vector: V, rows: Int, nullable: Boolean = false)(
    fill: V => Unit
  )(check: ColumnVector => Unit): Unit =
    try {
      fill(vector)
      vector.setValueCount(rows)
      check(ClickHouseArrowColumnVector("c", dataType, nullable, vector))
    } finally vector.close()

  private def utf8(text: String): Array[Byte] = text.getBytes(UTF_8)

  test("signed integers, floats and booleans") {
    read(ByteType, new TinyIntVector("c", allocator), 2) { v => v.setSafe(0, -128); v.setSafe(1, 127) } { c =>
      assert(c.getByte(0) === -128 && c.getByte(1) === 127)
    }
    read(ShortType, new SmallIntVector("c", allocator), 2) { v => v.setSafe(0, -32768); v.setSafe(1, 32767) } { c =>
      assert(c.getShort(0) === -32768 && c.getShort(1) === 32767)
    }
    read(IntegerType, new IntVector("c", allocator), 2) { v =>
      v.setSafe(0, Int.MinValue); v.setSafe(1, Int.MaxValue)
    }(c => assert(c.getInt(0) === Int.MinValue && c.getInt(1) === Int.MaxValue))
    read(LongType, new BigIntVector("c", allocator), 2) { v =>
      v.setSafe(0, Long.MinValue); v.setSafe(1, Long.MaxValue)
    }(c => assert(c.getLong(0) === Long.MinValue && c.getLong(1) === Long.MaxValue))
    read(FloatType, new Float4Vector("c", allocator), 2) { v => v.setSafe(0, -1.5f); v.setSafe(1, Float.NaN) } { c =>
      assert(c.getFloat(0) === -1.5f && c.getFloat(1).isNaN)
    }
    read(DoubleType, new Float8Vector("c", allocator), 2) { v =>
      v.setSafe(0, -2.5d); v.setSafe(1, Double.PositiveInfinity)
    }(c => assert(c.getDouble(0) === -2.5d && c.getDouble(1).isPosInfinity))
    read(BooleanType, new BitVector("c", allocator), 3) { v => v.setSafe(0, 1); v.setSafe(1, 0); v.setNull(2) } { c =>
      assert(c.getBoolean(0) && !c.getBoolean(1) && c.isNullAt(2))
    }
  }

  test("unsigned integers are read into the wider Spark type") {
    read(ShortType, new UInt1Vector("c", allocator), 2) { v => v.setSafe(0, 0); v.setSafe(1, 255) } { c =>
      assert(c.getShort(0) === 0 && c.getShort(1) === 255)
    }
    read(IntegerType, new UInt2Vector("c", allocator), 2) { v => v.setSafe(0, 0); v.setSafe(1, 65535) } { c =>
      assert(c.getInt(0) === 0 && c.getInt(1) === 65535)
    }
    read(LongType, new UInt4Vector("c", allocator), 2) { v => v.setSafe(0, 0); v.setSafe(1, -1) } { c =>
      assert(c.getLong(0) === 0L && c.getLong(1) === 4294967295L)
    }
    read(DecimalType(20, 0), new UInt8Vector("c", allocator), 4) { v =>
      v.setSafe(0, 0L); v.setSafe(1, Long.MaxValue); v.setSafe(2, Long.MinValue); v.setSafe(3, -1L)
    } { c =>
      val values = (0 until 4).map(c.getDecimal(_, 20, 0).toJavaBigDecimal)
      assert(values === Seq("0", "9223372036854775807", "9223372036854775808", "18446744073709551615")
        .map(new JBigDecimal(_)))
    }
  }

  test("the metadata columns the connector declares narrower than ClickHouse sends them") {
    // _part_index, a UInt64 declared as long
    read(LongType, new UInt8Vector("c", allocator), 1)(_.setSafe(0, 7L))(c => assert(c.getLong(0) === 7L))
    // _shard_num, a UInt32 declared as int
    read(IntegerType, new UInt4Vector("c", allocator), 1)(_.setSafe(0, 2))(c => assert(c.getInt(0) === 2))
  }

  test("a null slot is null, and its fixed-width value is read without an error") {
    read(IntegerType, new UInt2Vector("c", allocator), 3) { v => v.setSafe(0, 1); v.setNull(1); v.setSafe(2, 3) } {
      c =>
        assert(c.hasNull && c.numNulls === 1)
        assert(!c.isNullAt(0) && c.isNullAt(1) && !c.isNullAt(2))
        c.getInt(1) // Spark may read a null slot
    }
    read(DecimalType(20, 0), new UInt8Vector("c", allocator), 1)(_.setNull(0)) { c =>
      assert(c.isNullAt(0) && c.getDecimal(0, 20, 0) === null)
    }
  }

  test("a NULL in an array that Spark copies stays NULL or fails the read") {
    // slot 2 is left unset, which is NULL
    def check[V <: FieldVector](dataType: DataType, vector: V)(set: (V, Int) => Unit): Unit =
      read(dataType, vector, 4) { v => set(v, 0); set(v, 1); set(v, 3) } { c =>
        // the elements without the NULL
        assert(new ColumnarArray(c, 0, 2).copy().numElements() === 2)
        try {
          val copied = new ColumnarArray(c, 1, 3).copy()
          assert((0 until 3).map(copied.isNullAt) === Seq(false, true, false), dataType)
        } catch {
          case e: CHClientException =>
            assert(e.getMessage.contains(s"reads a NULL ${dataType.catalogString} in an array"))
        }
      }
    check(BooleanType, new BitVector("c", allocator))((v, i) => v.setSafe(i, 1))
    check(ByteType, new TinyIntVector("c", allocator))((v, i) => v.setSafe(i, 1))
    check(ShortType, new UInt1Vector("c", allocator))((v, i) => v.setSafe(i, 1))
    check(IntegerType, new IntVector("c", allocator))((v, i) => v.setSafe(i, 1))
    check(LongType, new BigIntVector("c", allocator))((v, i) => v.setSafe(i, 1L))
    check(FloatType, new Float4Vector("c", allocator))((v, i) => v.setSafe(i, 1f))
    check(DoubleType, new Float8Vector("c", allocator))((v, i) => v.setSafe(i, 1d))
    check(DateType, new DateDayVector("c", allocator))((v, i) => v.setSafe(i, 1))
    check(TimestampType, new UInt4Vector("c", allocator))((v, i) => v.setSafe(i, 1))
    check(StringType, new VarCharVector("c", allocator))((v, i) => v.setSafe(i, utf8("a")))
  }

  test("the nulls are counted once per column, as Spark asks for each array it copies") {
    val vector = new IntVector("c", allocator)
    read(IntegerType, vector, 2) { v => v.setSafe(0, 1); v.setSafe(1, 2) } { c =>
      assert(!c.hasNull && c.numNulls === 0)
      vector.setNull(0) // a loaded batch does not change; a second count would find this NULL
      assert(!c.hasNull && c.numNulls === 0)
    }
  }

  test("dates") {
    read(DateType, new DateDayVector("c", allocator), 2) { v => v.setSafe(0, -25567); v.setSafe(1, 120529) } { c =>
      assert(c.getInt(0) === -25567 && c.getInt(1) === 120529)
    }
    // Date as an unsigned number of days
    read(DateType, new UInt2Vector("c", allocator), 2) { v => v.setSafe(0, 0); v.setSafe(1, 65535) } { c =>
      assert(c.getInt(0) === 0 && c.getInt(1) === 65535)
    }
  }

  test("timestamps of every unit are read as microseconds") {
    // DateTime, unsigned seconds
    read(TimestampType, new UInt4Vector("c", allocator), 2) { v => v.setSafe(0, 1710498030); v.setSafe(1, -1) } { c =>
      assert(c.getLong(0) === 1710498030000000L && c.getLong(1) === 4294967295000000L)
    }
    read(TimestampType, new TimeStampSecTZVector("c", allocator, "UTC"), 2) { v =>
      v.setSafe(0, 1710498030L); v.setSafe(1, -2208988800L)
    }(c => assert(c.getLong(0) === 1710498030000000L && c.getLong(1) === -2208988800000000L))
    read(TimestampType, new TimeStampMilliTZVector("c", allocator, "Asia/Tokyo"), 2) { v =>
      v.setSafe(0, 1710498030123L); v.setSafe(1, -1L)
    }(c => assert(c.getLong(0) === 1710498030123000L && c.getLong(1) === -1000L))
    read(TimestampType, new TimeStampMicroTZVector("c", allocator, "UTC"), 1)(_.setSafe(0, 1710498030123456L)) { c =>
      assert(c.getLong(0) === 1710498030123456L)
    }
    // nanoseconds are cut towards the past, also before 1970
    read(TimestampType, new TimeStampNanoTZVector("c", allocator, "UTC"), 2) { v =>
      v.setSafe(0, 1710498030123456789L); v.setSafe(1, -1L)
    }(c => assert(c.getLong(0) === 1710498030123456L && c.getLong(1) === -1L))
  }

  test("decimals") {
    val value = new JBigDecimal("-1234567890123456789012345678.0123456789")
    read(DecimalType(38, 10), new DecimalVector("c", allocator, 38, 10), 2) { v =>
      v.setSafe(0, value); v.setNull(1)
    } { c =>
      assert(c.getDecimal(0, 38, 10).toJavaBigDecimal === value)
      assert(c.isNullAt(1) && c.getDecimal(1, 38, 10) === null)
    }
  }

  test("strings and FixedString") {
    read(StringType, new VarCharVector("c", allocator), 3) { v =>
      v.setSafe(0, utf8("héllo, 世界")); v.setSafe(1, utf8("")); v.setNull(2)
    } { c =>
      assert(c.getUTF8String(0).toString === "héllo, 世界" && c.getUTF8String(1).toString === "")
      assert(c.isNullAt(2) && c.getUTF8String(2) === null)
    }
    read(BinaryType, new FixedSizeBinaryVector("c", allocator, 3), 2) { v =>
      v.setSafe(0, Array[Byte](-1, 0, 7)); v.setNull(1)
    } { c =>
      assert(c.getBinary(0) === Array[Byte](-1, 0, 7))
      assert(c.isNullAt(1) && c.getBinary(1) === null)
    }
  }

  test("arrays") {
    read(ArrayType(IntegerType, containsNull = true), ListVector.empty("c", allocator), 3) { v =>
      val elements = v.addOrGetVector[UInt2Vector](nullable(new ArrowType.Int(16, false))).getVector
      v.startNewValue(0)
      elements.setSafe(0, 65535); elements.setNull(1)
      v.endValue(0, 2)
      v.startNewValue(1)
      v.endValue(1, 0)
      v.startNewValue(2)
      elements.setSafe(2, 3)
      v.endValue(2, 1)
    } { c =>
      val first = c.getArray(0)
      assert(first.numElements === 2 && first.getInt(0) === 65535 && first.isNullAt(1))
      assert(c.getArray(1).numElements === 0)
      assert(c.getArray(2).toIntArray === Array(3))
    }
  }

  test("maps") {
    val map = field(
      "c",
      nullable(new ArrowType.Map(false)),
      field(
        "entries",
        FieldType.notNullable(ArrowType.Struct.INSTANCE),
        field("key", FieldType.notNullable(ArrowType.Utf8.INSTANCE)),
        field("value", nullable(new ArrowType.Int(32, false)))
      )
    ).createVector(allocator).asInstanceOf[MapVector]
    read(MapType(StringType, LongType, valueContainsNull = true), map, 2) { v =>
      val entries = v.getDataVector.asInstanceOf[StructVector]
      val keys = entries.getChildByOrdinal(0).asInstanceOf[VarCharVector]
      val values = entries.getChildByOrdinal(1).asInstanceOf[UInt4Vector]
      v.startNewValue(0)
      entries.setIndexDefined(0); keys.setSafe(0, utf8("a")); values.setSafe(0, -1)
      entries.setIndexDefined(1); keys.setSafe(1, utf8("b")); values.setNull(1)
      v.endValue(0, 2)
      v.startNewValue(1)
      v.endValue(1, 0)
    } { c =>
      val first = c.getMap(0)
      assert(first.numElements === 2)
      assert(first.keyArray.getUTF8String(0).toString === "a" && first.valueArray.getLong(0) === 4294967295L)
      assert(first.keyArray.getUTF8String(1).toString === "b" && first.valueArray.isNullAt(1))
      assert(c.getMap(1).numElements === 0)
    }
  }

  private val structType = new StructType().add("n", ShortType).add("s", StringType)

  /** A vector to read as `structType`; that of a nullable one has a first child that says whether it is NULL. */
  private def structVector(ofNullable: Boolean): StructVector = {
    val isNull = field("isNull", FieldType.notNullable(new ArrowType.Int(8, false)))
    val fields = Seq(field("n", nullable(new ArrowType.Int(8, false))), field("s", nullable(ArrowType.Utf8.INSTANCE)))
    val children = if (ofNullable) isNull +: fields else fields
    field("c", FieldType.notNullable(ArrowType.Struct.INSTANCE), children: _*)
      .createVector(allocator).asInstanceOf[StructVector]
  }

  test("structs") {
    read(structType, structVector(ofNullable = false), 1) { v =>
      v.setIndexDefined(0)
      v.getChildByOrdinal(0).asInstanceOf[UInt1Vector].setSafe(0, 255)
      v.getChildByOrdinal(1).asInstanceOf[VarCharVector].setNull(0)
    } { c =>
      val first = c.getStruct(0)
      assert(first.getShort(0) === 255 && first.isNullAt(1))
      assert(!c.isNullAt(0) && !c.hasNull && c.numNulls === 0)
    }
  }

  test("a nullable struct is NULL where its first child says so") {
    read(structType, structVector(ofNullable = true), 3, nullable = true) { v =>
      val nulls = v.getChildByOrdinal(0).asInstanceOf[UInt1Vector]
      val numbers = v.getChildByOrdinal(1).asInstanceOf[UInt1Vector]
      val strings = v.getChildByOrdinal(2).asInstanceOf[VarCharVector]
      (0 until 3).foreach(v.setIndexDefined)
      nulls.setSafe(0, 0); numbers.setSafe(0, 255); strings.setSafe(0, utf8("a"))
      nulls.setSafe(1, 1); numbers.setNull(1); strings.setNull(1)
      nulls.setSafe(2, 0); numbers.setNull(2); strings.setNull(2)
    } { c =>
      val first = c.getStruct(0)
      assert(first.getShort(0) === 255 && first.getUTF8String(1).toString === "a")
      assert(c.isNullAt(1) && c.getStruct(1) === null)
      // a struct of NULLs is not NULL
      val last = c.getStruct(2)
      assert(!c.isNullAt(2) && last.isNullAt(0) && last.isNullAt(1))
      assert(c.hasNull && c.numNulls === 1)
    }
  }

  test("a NullType column is all nulls, whatever was sent") {
    read(NullType, new UInt1Vector("c", allocator), 2) { v => v.setNull(0); v.setNull(1) } { c =>
      assert(c.isNullAt(0) && c.isNullAt(1) && c.hasNull && c.numNulls === 2)
    }
  }

  test("closing a column leaves the vector to the stream reader") {
    read(IntegerType, new IntVector("c", allocator), 1)(_.setSafe(0, 5)) { c =>
      c.close()
      assert(c.getInt(0) === 5)
    }
  }

  test("a pair of a Spark type and an Arrow vector that is not read fails naming the column and both types") {
    def rejected(dataType: DataType, vector: FieldVector, nullable: Boolean = false): String =
      try intercept[CHClientException](ClickHouseArrowColumnVector("c", dataType, nullable, vector)).getMessage
      finally vector.close()

    val message = rejected(StringType, new VarBinaryVector("c", allocator))
    assert(message.contains("column `c` as string") && message.contains("c: Binary"), message)
    // a timestamp without a time zone is not an instant
    rejected(TimestampType, new TimeStampMilliVector("c", allocator))
    // a decimal of another scale would be rounded
    rejected(DecimalType(18, 2), new DecimalVector("c", allocator, 18, 4))
    // only a UInt64 is an unsigned decimal, and it has no fraction
    rejected(DecimalType(20, 2), new UInt8Vector("c", allocator))
    rejected(LongType, new IntVector("c", allocator))
    rejected(new StructType().add("n", ShortType), structVector(ofNullable = false))
    // only a nullable struct comes with a child that says whether it is NULL
    rejected(structType, structVector(ofNullable = true))
    rejected(structType, structVector(ofNullable = false), nullable = true)
    // also inside a container
    rejected(
      ArrayType(StringType), {
        val list = ListVector.empty("c", allocator)
        list.addOrGetVector[VarBinaryVector](nullable(ArrowType.Binary.INSTANCE))
        list
      }
    )
  }

  test("a dictionary-encoded vector fails naming the setting that sends it") {
    val encoded = field(
      "c",
      new FieldType(true, new ArrowType.Int(32, true), new DictionaryEncoding(1L, false, null))
    ).createVector(allocator)
    try {
      val message =
        intercept[CHClientException](ClickHouseArrowColumnVector("c", StringType, nullable = false, encoded)).getMessage
      assert(
        message.contains("Column `c` arrived dictionary-encoded") &&
          message.contains("output_format_arrow_low_cardinality_as_dictionary") &&
          message.contains("spark.clickhouse.read.settings"),
        message
      )
    } finally encoded.close()
  }
}
