package com.snowflake.snowpark.internal

import com.snowflake.snowpark.{Row, SnowflakeObject}
import com.snowflake.snowpark.internal.jdbc.FieldMetadata
import com.snowflake.snowpark.internal.jdbc.StructuredParityCases._
import org.scalatest.funsuite.AnyFunSuite

import scala.collection.mutable.ArrayBuffer

// The stored-procedure JDBC 4.x conversion of plain JDK values. Jdbc3SessionSuite exercises the
// separate legacy reader, including the cases where it intentionally produces different results.
class SnowflakeResultSetExtSuite extends AnyFunSuite {

  private def convert(value: Any, column: FieldMetadata, nested: Boolean = false): Any =
    SnowflakeResultSetExt.convert(value, column, nested)

  test("a top-level ARRAY is an ArrayBuffer and a nested one is an Array") {
    val column = array(array(bigint()))
    val top = convert(jlist(jlist(1L)), column)
    assert(top.isInstanceOf[ArrayBuffer[_]])
    assert(top.asInstanceOf[ArrayBuffer[Any]].head.isInstanceOf[Array[_]])
    assert(convert(jlist(1L), array(bigint()), nested = true).isInstanceOf[Array[_]])
  }

  test("an OBJECT is a Row of its declared fields, matched by name") {
    val column = obj(bigint("a"), varchar("b"))
    val row = convert(jmap("b" -> "x", "a" -> 5L), column).asInstanceOf[Row]
    assert(row.isInstanceOf[SnowflakeObject])
    assert(normalize(row) == Map("a" -> 5L, "b" -> "x"))
    // a value the data lacks is null, and one the type does not declare is dropped
    assert(normalize(convert(jmap("a" -> 1L, "z" -> "?"), column)) == Map("a" -> 1L, "b" -> null))
  }

  test("a null is null at every level") {
    assert(convert(null, array(bigint())) == null)
    assert(convert(null, obj(bigint("a")), nested = true) == null)
    assert(convert(null, bigint(), nested = true) == null)
    assert(normalize(convert(jlist(null, null), array(varchar()))) == ("buffer", List(null, null)))
  }

  test("a BIGINT NUMBER is a Long whichever form the driver delivers") {
    val column = bigint()
    assert(convert(5L, column) == 5L)
    assert(convert(Integer.valueOf(5), column) == 5L)
    assert(convert(java.math.BigDecimal.valueOf(5), column) == 5L)
    assert(convert("5", column) == 5L)
  }

  private val tooBig = new java.math.BigDecimal("99999999999999999999")
  private val longMax = new java.math.BigDecimal(Long.MaxValue)
  private val longMin = new java.math.BigDecimal(Long.MinValue)

  test("a BIGINT map key outside the Long range fails like JDBC 3.x's String key does") {
    val column = map(bigint(), varchar())
    // JDBC 3.x delivers the key as a String, which Jdbc3ResultSetExt parses with toLong
    val legacy = intercept[NumberFormatException](tooBig.toPlainString.toLong)
    Seq[Any](tooBig, tooBig.toBigInteger, tooBig.negate(), tooBig.toPlainString).foreach { key =>
      val e = intercept[NumberFormatException](convert(jmap(key -> "v"), column))
      assert(e.getMessage.contains(tooBig.toPlainString))
      assert(e.getClass == legacy.getClass)
    }
    // one past either end of the range
    Seq(longMax.add(java.math.BigDecimal.ONE), longMin.subtract(java.math.BigDecimal.ONE))
      .foreach { key =>
        intercept[NumberFormatException](convert(jmap(key -> "v"), column))
      }
    // a key with a fraction is not an integral Long either
    intercept[NumberFormatException](convert(jmap(new java.math.BigDecimal("1.5") -> "v"), column))
  }

  test("a BIGINT map key in the Long range is exact, in every form the driver delivers") {
    val column = map(bigint(), varchar())
    val expected = Map[Any, Any](
      Long.MaxValue -> "max",
      Long.MinValue -> "min",
      5L -> "five",
      7L -> "seven",
      9L -> "nine")
    val converted = convert(
      jmap(
        longMax -> "max",
        longMin -> "min",
        java.lang.Long.valueOf(5) -> "five",
        Integer.valueOf(7) -> "seven",
        "9" -> "nine"),
      column)
    assert(converted == expected)
    assert(converted.asInstanceOf[Map[Any, Any]].keys.forall(_.isInstanceOf[Long]))
  }

  test("the BIGINT map key check applies to nested maps and to the key only") {
    val inner = map(bigint(), bigint())
    val outer = map(varchar(), inner)
    intercept[NumberFormatException](
      convert(jmap("a" -> jmap(tooBig -> 1L)), outer, nested = false))
    intercept[NumberFormatException](convert(jlist(jmap(tooBig -> 1L)), array(inner)))
    // values and array elements keep the conversion that both drivers always had
    assert(convert(jmap(1L -> tooBig), inner) == Map(1L -> tooBig.toBigInteger.longValue()))
    assert(
      convert(jlist(tooBig), array(bigint())).asInstanceOf[ArrayBuffer[Any]] ==
        ArrayBuffer[Any](tooBig.toBigInteger.longValue()))
  }

  test("a scale-zero DECIMAL map key keeps the JDBC 3.x string shape without rounding") {
    val column = map(decimal(38, 0), varchar())
    val converted = convert(jmap(tooBig -> "big", new java.math.BigDecimal(5) -> "five"), column)
    assert(converted == Map("9223372036854775808" -> "big", "5" -> "five"))
    assert(convert(jlist(tooBig), array(decimal(38, 0))) == ArrayBuffer[Any](tooBig))
    // a synthetic map with a non-zero scale retains the decimal value
    val scaled = new java.math.BigDecimal("1.25")
    assert(convert(jmap(scaled -> "x"), map(decimal(10, 2), varchar())) == Map(scaled -> "x"))
  }

  test("a NUMBER with a scale stays a BigDecimal") {
    val value = new java.math.BigDecimal("12.50")
    assert(convert(value, decimal(10, 2)) == value)
  }

  test("untyped ARRAY, OBJECT and VARIANT are text") {
    assert(convert("[1,2]", FieldMetadata("", "ARRAY", java.sql.Types.ARRAY)) == "[1,2]")
    assert(convert("{\"a\":1}", FieldMetadata("", "OBJECT", java.sql.Types.STRUCT)) == "{\"a\":1}")
    assert(convert("3", FieldMetadata("", "VARIANT", java.sql.Types.VARCHAR)) == "3")
  }

  test("dates, times, timestamps and plain values are passed on") {
    val date = java.sql.Date.valueOf("2024-02-29")
    val time = java.sql.Time.valueOf("12:34:56")
    val timestamp = java.sql.Timestamp.valueOf("2024-02-29 12:34:56.789")
    assert(convert(date, FieldMetadata("", "DATE", java.sql.Types.DATE)) == date)
    assert(convert(time, FieldMetadata("", "TIME", java.sql.Types.TIME)) == time)
    Seq("TIMESTAMP_NTZ", "TIMESTAMP_LTZ").foreach { name =>
      assert(convert(timestamp, FieldMetadata("", name, java.sql.Types.TIMESTAMP)) == timestamp)
    }
    assert(
      convert(timestamp, FieldMetadata("", "TIMESTAMP_TZ", java.sql.Types.TIMESTAMP_WITH_TIMEZONE))
        == timestamp)
    assert(convert(1.5, FieldMetadata("", "DOUBLE", java.sql.Types.DOUBLE)) == 1.5)
    assert(convert(true, boolean()) == true)
    val bytes = Array[Byte](1, 2)
    val converted = convert(bytes, FieldMetadata("", "BINARY", java.sql.Types.BINARY))
    assert(converted.asInstanceOf[AnyRef] eq bytes)
    assert(convert("text", varchar()) == "text")
  }

  test("intervals are Durations and Periods, from the numbers JDBC 3.x gives or from the types") {
    val dayTime = FieldMetadata("", "INTERVAL_DAY_TIME", java.sql.Types.OTHER)
    assert(convert(90L * 1000000000L, dayTime) == java.time.Duration.ofSeconds(90))
    assert(convert(-1500000000L, dayTime) == java.time.Duration.ofMillis(-1500))
    assert(convert(java.time.Duration.ofHours(2), dayTime) == java.time.Duration.ofHours(2))
    val yearMonth = FieldMetadata("", "INTERVAL_YEAR_MONTH", java.sql.Types.OTHER)
    assert(convert(14, yearMonth) == java.time.Period.of(1, 2, 0))
    assert(convert(java.time.Period.of(3, 1, 0), yearMonth) == java.time.Period.of(3, 1, 0))
  }

  test("a type that cannot be converted is reported by name") {
    val e = intercept[UnsupportedOperationException] {
      convert("POINT(1 2)", FieldMetadata("", "GEOGRAPHY", java.sql.Types.VARCHAR))
    }
    assert(e.getMessage.contains("GEOGRAPHY"))
  }
}
