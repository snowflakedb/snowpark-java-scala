package com.snowflake.snowpark.internal

import com.snowflake.snowpark.{Row, SnowflakeObject}
import com.snowflake.snowpark.internal.jdbc.FieldMetadata
import com.snowflake.snowpark.internal.jdbc.StructuredParityCases._
import org.scalatest.funsuite.AnyFunSuite

import scala.collection.mutable.ArrayBuffer

// The conversion of structured values, which does not depend on the driver: it works on the plain
// JDK values that every SnowflakeSession returns (see StructuredParityCases for the cases that
// both drivers must agree on).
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
