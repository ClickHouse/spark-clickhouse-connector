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
import org.apache.arrow.vector._
import org.apache.arrow.vector.complex.{ListVector, MapVector, StructVector}
import org.apache.arrow.vector.holders.NullableVarCharHolder
import org.apache.spark.SPARK_VERSION
import org.apache.spark.sql.catalyst.util.DateTimeConstants.{MICROS_PER_MILLIS, MICROS_PER_SECOND, NANOS_PER_MICROS}
import org.apache.spark.sql.clickhouse.ClickHouseSQLConf.{READ_FORMAT, READ_SETTINGS}
import org.apache.spark.sql.execution.vectorized.OnHeapColumnVector
import org.apache.spark.sql.types._
import org.apache.spark.sql.vectorized.{ColumnVector, ColumnarArray, ColumnarMap}
import org.apache.spark.unsafe.types.UTF8String
import java.nio.charset.StandardCharsets.UTF_8

/**
 * A Spark column over an Arrow vector of a ClickHouse `ArrowStream` response, read in place.
 *
 * Spark's own `ArrowColumnVector` reads the Arrow types Spark writes. ClickHouse also sends unsigned integers,
 * `DateTime` as seconds, timestamps in any unit and fixed-size binary, so [[ClickHouseArrowColumnVector.apply]]
 * lists the pairs of a Spark type and an Arrow vector that are read; any other pair fails the read.
 *
 * Fixed-width values are read from the data buffer: Arrow's `get` rejects a null slot, which Spark may read. The
 * vector belongs to the stream reader, so `close` leaves it alone.
 */
abstract class ClickHouseArrowColumnVector(sparkType: DataType, vector: ValueVector) extends ColumnVector(sparkType) {

  // Arrow counts the whole vector on every call, and Spark asks for each array it copies
  private lazy val nullCount: Int = vector.getNullCount

  override def close(): Unit = ()
  override def hasNull: Boolean = nullCount > 0
  override def numNulls(): Int = nullCount
  override def isNullAt(rowId: Int): Boolean = vector.isNull(rowId)

  private def notRead(as: String): Nothing =
    throw new UnsupportedOperationException(s"A ${dataType.catalogString} column is not read as $as")

  override def getBoolean(rowId: Int): Boolean = notRead("boolean")
  override def getByte(rowId: Int): Byte = notRead("byte")
  override def getShort(rowId: Int): Short = notRead("short")
  override def getInt(rowId: Int): Int = notRead("int")
  override def getLong(rowId: Int): Long = notRead("long")
  override def getFloat(rowId: Int): Float = notRead("float")
  override def getDouble(rowId: Int): Double = notRead("double")
  override def getDecimal(rowId: Int, precision: Int, scale: Int): Decimal = notRead("decimal")
  override def getUTF8String(rowId: Int): UTF8String = notRead("string")
  override def getBinary(rowId: Int): Array[Byte] = notRead("binary")
  override def getArray(rowId: Int): ColumnarArray = notRead("array")
  override def getMap(rowId: Int): ColumnarMap = notRead("map")
  override def getChild(ordinal: Int): ColumnVector = notRead("struct")

  // Spark copies an array of these types with them
  override def getBooleans(rowId: Int, count: Int): Array[Boolean] = {
    failOnLostNull(rowId, count)
    super.getBooleans(rowId, count)
  }
  override def getBytes(rowId: Int, count: Int): Array[Byte] = {
    failOnLostNull(rowId, count)
    super.getBytes(rowId, count)
  }
  override def getShorts(rowId: Int, count: Int): Array[Short] = {
    failOnLostNull(rowId, count)
    super.getShorts(rowId, count)
  }
  override def getInts(rowId: Int, count: Int): Array[Int] = {
    failOnLostNull(rowId, count)
    super.getInts(rowId, count)
  }
  override def getLongs(rowId: Int, count: Int): Array[Long] = {
    failOnLostNull(rowId, count)
    super.getLongs(rowId, count)
  }
  override def getFloats(rowId: Int, count: Int): Array[Float] = {
    failOnLostNull(rowId, count)
    super.getFloats(rowId, count)
  }
  override def getDoubles(rowId: Int, count: Int): Array[Double] = {
    failOnLostNull(rowId, count)
    super.getDoubles(rowId, count)
  }

  private def failOnLostNull(rowId: Int, count: Int): Unit =
    if (hasNull && (rowId until rowId + count).exists(isNullAt) && ClickHouseArrowColumnVector.sparkCopyLosesNulls) {
      throw CHClientException(
        s"Spark $SPARK_VERSION reads a NULL ${dataType.catalogString} in an array or map as 0 or false when it copies " +
          "the array or map, as map_from_arrays does. " +
          s"Set ${READ_FORMAT.key} to binary, or use Spark 3.4.4, 3.5.2 or later."
      )
    }
}

object ClickHouseArrowColumnVector {

  // Spark before 3.4.4 and 3.5.2; copied here, not told from the version, which a vendor's build can have patched
  private lazy val sparkCopyLosesNulls: Boolean = {
    val elements = new OnHeapColumnVector(1, IntegerType)
    elements.putNull(0)
    !new ColumnarArray(elements, 0, 1).copy().isNullAt(0)
  }

  private def uint8(vector: UInt1Vector, rowId: Int): Int = vector.getDataBuffer.getByte(rowId) & 0xff
  private def uint16(vector: UInt2Vector, rowId: Int): Int =
    vector.getDataBuffer.getShort(rowId.toLong * UInt2Vector.TYPE_WIDTH) & 0xffff
  private def uint32(vector: UInt4Vector, rowId: Int): Long =
    vector.getDataBuffer.getInt(rowId.toLong * UInt4Vector.TYPE_WIDTH) & 0xffffffffL
  private def int64(vector: BaseFixedWidthVector, rowId: Int): Long =
    vector.getDataBuffer.getLong(rowId.toLong * BigIntVector.TYPE_WIDTH)

  /** The column that reads `vector` as `dataType`, `nullable` or not; `name` is the selected column, for the error. */
  def apply(name: String, dataType: DataType, nullable: Boolean, vector: ValueVector): ColumnVector = {
    if (vector.getField.getDictionary != null) {
      throw CHClientException(
        s"Column `$name` arrived dictionary-encoded, which read.format=arrow does not decode. " +
          s"Remove output_format_arrow_low_cardinality_as_dictionary from ${READ_SETTINGS.key}."
      )
    }
    (dataType, vector) match {
      case (BooleanType, v: BitVector) =>
        new ClickHouseArrowColumnVector(dataType, v) {
          override def getBoolean(rowId: Int): Boolean = BitVectorHelper.get(v.getDataBuffer, rowId) == 1
        }
      case (ByteType, v: TinyIntVector) =>
        new ClickHouseArrowColumnVector(dataType, v) {
          override def getByte(rowId: Int): Byte = v.getDataBuffer.getByte(rowId)
        }
      case (ShortType, v: SmallIntVector) =>
        new ClickHouseArrowColumnVector(dataType, v) {
          override def getShort(rowId: Int): Short = v.getDataBuffer.getShort(rowId.toLong * SmallIntVector.TYPE_WIDTH)
        }
      case (ShortType, v: UInt1Vector) => // UInt8
        new ClickHouseArrowColumnVector(dataType, v) {
          override def getShort(rowId: Int): Short = uint8(v, rowId).toShort
        }
      case (IntegerType, v: IntVector) =>
        new ClickHouseArrowColumnVector(dataType, v) {
          override def getInt(rowId: Int): Int = v.getDataBuffer.getInt(rowId.toLong * IntVector.TYPE_WIDTH)
        }
      case (IntegerType, v: UInt2Vector) => // UInt16
        new ClickHouseArrowColumnVector(dataType, v) {
          override def getInt(rowId: Int): Int = uint16(v, rowId)
        }
      case (IntegerType, v: UInt4Vector) => // _shard_num, a UInt32 the connector declares as int
        new ClickHouseArrowColumnVector(dataType, v) {
          override def getInt(rowId: Int): Int = v.getDataBuffer.getInt(rowId.toLong * UInt4Vector.TYPE_WIDTH)
        }
      case (LongType, v: BigIntVector) =>
        new ClickHouseArrowColumnVector(dataType, v) {
          override def getLong(rowId: Int): Long = int64(v, rowId)
        }
      case (LongType, v: UInt4Vector) => // UInt32
        new ClickHouseArrowColumnVector(dataType, v) {
          override def getLong(rowId: Int): Long = uint32(v, rowId)
        }
      case (LongType, v: UInt8Vector) => // _part_index, a UInt64 the connector declares as long
        new ClickHouseArrowColumnVector(dataType, v) {
          override def getLong(rowId: Int): Long = int64(v, rowId)
        }
      case (FloatType, v: Float4Vector) =>
        new ClickHouseArrowColumnVector(dataType, v) {
          override def getFloat(rowId: Int): Float = v.getDataBuffer.getFloat(rowId.toLong * Float4Vector.TYPE_WIDTH)
        }
      case (DoubleType, v: Float8Vector) =>
        new ClickHouseArrowColumnVector(dataType, v) {
          override def getDouble(rowId: Int): Double = v.getDataBuffer.getDouble(rowId.toLong * Float8Vector.TYPE_WIDTH)
        }
      case (decimal: DecimalType, v: DecimalVector) if decimal.scale == v.getScale =>
        new ClickHouseArrowColumnVector(dataType, v) {
          override def getDecimal(rowId: Int, precision: Int, scale: Int): Decimal =
            if (isNullAt(rowId)) null else Decimal(v.getObject(rowId), precision, scale)
        }
      case (decimal: DecimalType, v: UInt8Vector) if decimal.scale == 0 => // UInt64
        new ClickHouseArrowColumnVector(dataType, v) {
          override def getDecimal(rowId: Int, precision: Int, scale: Int): Decimal =
            if (isNullAt(rowId)) null
            else {
              val signed = int64(v, rowId)
              if (signed >= 0) Decimal(signed, precision, scale)
              else Decimal(new java.math.BigDecimal(v.getObjectNoOverflow(rowId)), precision, scale)
            }
        }
      case (StringType, v: VarCharVector) =>
        new ClickHouseArrowColumnVector(dataType, v) {
          private val holder = new NullableVarCharHolder

          // points into the Arrow buffer, as Spark's ArrowColumnVector does
          override def getUTF8String(rowId: Int): UTF8String = {
            v.get(rowId, holder)
            if (holder.isSet == 0) null
            else UTF8String.fromAddress(null, holder.buffer.memoryAddress + holder.start, holder.end - holder.start)
          }
        }
      case (BinaryType, v: FixedSizeBinaryVector) => // FixedString
        new ClickHouseArrowColumnVector(dataType, v) {
          override def getBinary(rowId: Int): Array[Byte] = if (isNullAt(rowId)) null else v.get(rowId)
        }
      case (DateType, v: DateDayVector) =>
        new ClickHouseArrowColumnVector(dataType, v) {
          override def getInt(rowId: Int): Int = v.getDataBuffer.getInt(rowId.toLong * DateDayVector.TYPE_WIDTH)
        }
      case (DateType, v: UInt2Vector) => // Date from ClickHouse before 26.2
        new ClickHouseArrowColumnVector(dataType, v) {
          override def getInt(rowId: Int): Int = uint16(v, rowId)
        }
      case (TimestampType, v: UInt4Vector) => // DateTime
        new ClickHouseArrowColumnVector(dataType, v) {
          override def getLong(rowId: Int): Long = uint32(v, rowId) * MICROS_PER_SECOND
        }
      case (TimestampType, v: TimeStampSecTZVector) => // DateTime64(0)
        new ClickHouseArrowColumnVector(dataType, v) {
          override def getLong(rowId: Int): Long = int64(v, rowId) * MICROS_PER_SECOND
        }
      case (TimestampType, v: TimeStampMilliTZVector) => // DateTime64(1..3)
        new ClickHouseArrowColumnVector(dataType, v) {
          override def getLong(rowId: Int): Long = int64(v, rowId) * MICROS_PER_MILLIS
        }
      case (TimestampType, v: TimeStampMicroTZVector) => // DateTime64(4..6)
        new ClickHouseArrowColumnVector(dataType, v) {
          override def getLong(rowId: Int): Long = int64(v, rowId)
        }
      case (TimestampType, v: TimeStampNanoTZVector) => // DateTime64(7..9)
        new ClickHouseArrowColumnVector(dataType, v) {
          override def getLong(rowId: Int): Long = Math.floorDiv(int64(v, rowId), NANOS_PER_MICROS)
        }
      case (NullType, v) =>
        new ClickHouseArrowColumnVector(dataType, v) {
          override def hasNull: Boolean = true
          override def numNulls(): Int = v.getValueCount
          override def isNullAt(rowId: Int): Boolean = true
        }
      case (ArrayType(elementType, containsNull), v: ListVector) =>
        val elements = apply(name, elementType, containsNull, v.getDataVector)
        new ClickHouseArrowColumnVector(dataType, v) {
          override def getArray(rowId: Int): ColumnarArray =
            if (isNullAt(rowId)) null
            else {
              val start = v.getElementStartIndex(rowId)
              new ColumnarArray(elements, start, v.getElementEndIndex(rowId) - start)
            }
        }
      case (MapType(keyType, valueType, valueContainsNull), v: MapVector) =>
        val entries = v.getDataVector.asInstanceOf[StructVector]
        val keys = apply(name, keyType, nullable = false, entries.getChildByOrdinal(0))
        val values = apply(name, valueType, valueContainsNull, entries.getChildByOrdinal(1))
        new ClickHouseArrowColumnVector(dataType, v) {
          override def getMap(rowId: Int): ColumnarMap =
            if (isNullAt(rowId)) null
            else {
              val start = v.getElementStartIndex(rowId)
              new ColumnarMap(keys, values, start, v.getElementEndIndex(rowId) - start)
            }
        }
      case (struct: StructType, v: StructVector) if !nullable && struct.length == v.size =>
        val children = structChildren(name, struct, v, first = 0)
        new ClickHouseArrowColumnVector(dataType, v) {
          override def getChild(ordinal: Int): ColumnVector = children(ordinal)
        }
      case (struct: StructType, v: StructVector) if nullable && struct.length + 1 == v.size =>
        val isNull = v.getChildByOrdinal(0).asInstanceOf[UInt1Vector] // see ClickHouseArrowQuery.selectItem
        val children = structChildren(name, struct, v, first = 1)
        new ClickHouseArrowColumnVector(dataType, v) {
          override def hasNull: Boolean = numNulls() > 0
          override def numNulls(): Int = (0 until v.getValueCount).count(isNullAt)
          override def isNullAt(rowId: Int): Boolean = uint8(isNull, rowId) == 1
          override def getChild(ordinal: Int): ColumnVector = children(ordinal)
        }
      case _ =>
        throw CHClientException(
          s"read.format=arrow does not read column `$name` as ${dataType.catalogString} " +
            s"from the Arrow field ClickHouse sent: ${vector.getField}"
        )
    }
  }

  // the columns of a struct's fields, the first of which is child `first` of the vector
  private def structChildren(name: String, struct: StructType, vector: StructVector, first: Int): Array[ColumnVector] =
    struct.fields.zipWithIndex.map { case (field, ordinal) =>
      apply(name, field.dataType, field.nullable, vector.getChildByOrdinal(first + ordinal))
    }
}
