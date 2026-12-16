package com.snowflake.snowpark.internal.jdbc3

import java.sql.ResultSet
import java.util

import com.snowflake.snowpark.Row
import net.snowflake.client.core.arrow.StructObjectWrapper
import net.snowflake.client.core.{
  ArrowSqlInput,
  ColumnTypeHelper,
  SFArrowResultSet,
  SFBaseResultSet
}
import net.snowflake.client.jdbc.internal.apache.arrow.vector.util.{
  JsonStringArrayList,
  JsonStringHashMap
}
import net.snowflake.client.jdbc.{
  FieldMetadata,
  SnowflakeBaseResultSet,
  SnowflakeResultSetMetaData,
  SnowflakeResultSetV1,
  SnowflakeUtil
}

import scala.collection.JavaConverters._

/**
 * The JDBC 3.x reader of structured columns, unchanged from the `SnowflakeResultSetExt` that
 * Snowpark shipped before it supported JDBC 4.x. It is the only reader that [[Jdbc3Session]] uses,
 * for clients and for the legacy stored-procedure runtime alike, so what JDBC 3.x users get from
 * Snowpark does not change. Its quirks are part of that behavior and are kept on purpose:
 *
 *   - a null nested in a structured value is not handled (an ARRAY of strings with a null element
 *     fails with a `NullPointerException`); only a SQL NULL column value is, by [[isNull]];
 *   - a typed OBJECT pairs the entries of the driver's map with the declared fields by position,
 *     not by name, and its `Row` is keyed by the driver's keys;
 *   - the value of a top-level ARRAY is a Scala `Buffer`, of a nested ARRAY an `Array`.
 *
 * Do not fix or tidy this class. JDBC 4.x has its own, normalizing path.
 */
private[snowpark] object Jdbc3ResultSetExt {
  def apply(data: ResultSet): Jdbc3ResultSetExt =
    data match {
      case sfResultSet: SnowflakeResultSetV1 => new Jdbc3ResultSetExt(sfResultSet)
      case other =>
        throw new IllegalArgumentException(
          s"Unsupported JDBC ResultSet Object: ${other.getClass.getSimpleName}")
    }
}

// Extends the Snowflake ResultSet to access private fields
private[snowpark] class Jdbc3ResultSetExt(data: SnowflakeResultSetV1) {
  // used by structured types
  // the baseResultSet is not always SFArrowResultSet
  lazy val baseResultSet: SFBaseResultSet = {
    val sfResultSet = data.asInstanceOf[SnowflakeBaseResultSet]
    val baseResultSetField =
      classOf[SnowflakeBaseResultSet].getDeclaredField("sfBaseResultSet")
    baseResultSetField.setAccessible(true)
    baseResultSetField.get(sfResultSet).asInstanceOf[SFBaseResultSet]
  }

  lazy val arrowResultSet: SFArrowResultSet =
    baseResultSet.asInstanceOf[SFArrowResultSet]

  private def getObjectInternal(index: Int): Any = {
    SnowflakeUtil.mapSFExceptionToSQLException(() => baseResultSet.getObject(index))
  }

  def isNull(index: Int): Boolean =
    getObjectInternal(index) == null

  def getObject(index: Int): Any = {
    val meta = data.getMetaData
    // convert meta to field meta
    val field = new FieldMetadata(
      meta.getColumnName(index),
      meta.getColumnTypeName(index),
      meta.getColumnType(index),
      true,
      0,
      0,
      0,
      false,
      null,
      meta
        .asInstanceOf[SnowflakeResultSetMetaData]
        .getColumnFields(index))
    convertToSnowparkValue(getObjectInternal(index), field)
  }

  private def convertToSnowparkValue(value: Any, meta: FieldMetadata): Any = {
    meta.getTypeName match {
      // semi structured
      case "ARRAY" if meta.getFields.isEmpty => value.toString
      // structured array
      case "ARRAY" if meta.getFields.size() == 1 =>
        value match {
          case arr: util.ArrayList[_] => // for JDBC older than 3.20.0
            arr.toArray
              .map(v => convertToSnowparkValue(v, meta.getFields.get(0)))
          case arr: StructObjectWrapper => // for JDBC 3.21.0+
            arr.getObject
              .asInstanceOf[JsonStringArrayList[_]]
              .asScala
              .map(v => convertToSnowparkValue(v, meta.getFields.get(0)))
          case _ =>
            throw new IllegalArgumentException(
              s"Unsupported Structured Array Type: ${value.getClass.getSimpleName}");
        }

      // semi-structured
      case "OBJECT" if meta.getFields.isEmpty => value.toString
      // structured map, Map type has two fields, and both field names are empty
      case "OBJECT" if meta.getFields.size() == 2 && meta.getFields.get(0).getName.isEmpty =>
        value match {
          // nested structured maps are JsonStringArrayValues
          case subMap: JsonStringArrayList[_] =>
            subMap.asScala.map { case mapValue: JsonStringHashMap[_, _] =>
              convertToSnowparkValue(mapValue.get("key"), meta.getFields.get(0)) ->
                convertToSnowparkValue(mapValue.get("value"), meta.getFields.get(1))
            }.toMap
          case map: util.HashMap[_, _] =>
            map.asScala.map { case (key, value) =>
              convertToSnowparkValue(key, meta.getFields.get(0)) ->
                convertToSnowparkValue(value, meta.getFields.get(1))
            }.toMap
          case map: StructObjectWrapper => // for JDBC 3.21.0 +
            map.getObject
              .asInstanceOf[util.HashMap[_, _]]
              .asScala
              .map { case (key, value) =>
                convertToSnowparkValue(key, meta.getFields.get(0)) ->
                  convertToSnowparkValue(value, meta.getFields.get(1))
              }
              .toMap
        }
      // object, object's field name can't be empty
      case "OBJECT" if value.isInstanceOf[StructObjectWrapper] =>
        value.asInstanceOf[StructObjectWrapper].getObject match {
          case arrowSqlInput: ArrowSqlInput =>
            convertToSnowparkValue(arrowSqlInput.getInput, meta)
          case map: java.util.Map[String, _] =>
            Row.fromMap(
              map.asScala.toList
                .zip(meta.getFields.asScala)
                .map { case ((key, value), metadata) =>
                  key -> convertToSnowparkValue(value, metadata)
                }
                .toMap)
        }
      case "OBJECT" => // JDBC older than 3.20.0
        value match {
          case arrowSqlInput: ArrowSqlInput =>
            convertToSnowparkValue(arrowSqlInput.getInput, meta)
          case map: java.util.Map[String, _] =>
            Row.fromMap(
              map.asScala.toList
                .zip(meta.getFields.asScala)
                .map { case ((key, value), metadata) =>
                  key -> convertToSnowparkValue(value, metadata)
                }
                .toMap)
        }

      case "NUMBER" if meta.getType == java.sql.Types.BIGINT =>
        value match {
          case str: String => str.toLong // number key in structured map
          case bd: java.math.BigDecimal => bd.toBigInteger.longValue()
        }
      case "DOUBLE" | "BOOLEAN" | "BINARY" | "NUMBER" => value
      case "VARCHAR" | "VARIANT" => value.toString // Text to String
      case "INTERVAL_DAY_TIME" =>
        val nanos = value.asInstanceOf[Long]
        val sign = java.lang.Long.signum(nanos)
        val abs = Math.abs(nanos)
        val d = java.time.Duration.ofSeconds(abs / 1000000000L, abs % 1000000000L)
        if (sign < 0) d.negated() else d
      case "INTERVAL_YEAR_MONTH" =>
        val months = value.asInstanceOf[Number].intValue()
        java.time.Period.of(months / 12, months % 12, 0)
      case "DATE" =>
        arrowResultSet.convertToDate(value, null)
      case "TIME" =>
        arrowResultSet.convertToTime(value, meta.getScale)
      case _
          if meta.getType == java.sql.Types.TIMESTAMP ||
            meta.getType == java.sql.Types.TIMESTAMP_WITH_TIMEZONE =>
        val columnSubType = meta.getType
        val columnType = ColumnTypeHelper
          .getColumnType(columnSubType, arrowResultSet.getSession)
        arrowResultSet.convertToTimestamp(value, columnType, columnSubType, null, meta.getScale)
      case _ =>
        throw new UnsupportedOperationException(s"Unsupported type: ${meta.getTypeName}")
    }
  }
}
