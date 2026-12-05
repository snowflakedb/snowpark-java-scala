package com.snowflake.snowpark.internal.jdbc3

import java.io.InputStream
import java.sql.{
  Connection,
  PreparedStatement,
  ResultSet,
  ResultSetMetaData,
  SQLException,
  Statement
}
import java.util.{Properties, List => JList}

import com.snowflake.snowpark.internal.ErrorMessage
import com.snowflake.snowpark.internal.jdbc.{FieldMetadata, QueryStatus, SnowflakeSession}
import net.snowflake.client.core.arrow.StructObjectWrapper
import net.snowflake.client.core.{
  ArrowSqlInput,
  ColumnTypeHelper,
  SFArrowResultSet,
  SFBaseResultSet,
  QueryStatus => SFQueryStatus
}
import net.snowflake.client.jdbc.internal.apache.arrow.vector.util.{
  JsonStringArrayList,
  JsonStringHashMap
}
import net.snowflake.client.jdbc.internal.fasterxml.jackson.databind.ObjectMapper
import net.snowflake.client.jdbc.internal.fasterxml.jackson.databind.node.ObjectNode
import net.snowflake.client.jdbc.telemetry.TelemetryUtil
import net.snowflake.client.jdbc.{
  SnowflakeBaseResultSet,
  SnowflakeConnectString,
  SnowflakeConnectionV1,
  SnowflakePreparedStatement,
  SnowflakeReauthenticationRequest,
  SnowflakeResultSet,
  SnowflakeResultSetMetaData,
  SnowflakeSQLException,
  SnowflakeStatement,
  SnowflakeUtil,
  FieldMetadata => SFFieldMetadata
}

import scala.collection.JavaConverters._

/**
 * [[SnowflakeSession]] on a JDBC 3.x connection (`SnowflakeConnectionV1`): the fallback for clients
 * that run on JDBC 3.x, and the session of the legacy stored-procedure runtime.
 *
 * It is compiled against JDBC 3.x only and is never loaded when the JDBC 4.x driver is in use. It
 * reaches into driver internals (including one private field), which is why JDBC 4.x has its own
 * implementation that uses public APIs only. It is kept until JDBC 3.x support is retired.
 */
private[snowpark] class Jdbc3Session private (
    connection: SnowflakeConnectionV1,
    storedProcedure: Boolean)
    extends SnowflakeSession {

  private lazy val telemetryClient = connection.getSFBaseSession.getTelemetryClient

  override def getConnection: Connection = connection

  override def isStoredProcedure: Boolean = storedProcedure

  override def getSessionId: String = connection.getSessionID

  override def getDatabase: String = connection.getSFBaseSession.getDatabase

  override def getSchema: String = connection.getSFBaseSession.getSchema

  override def getSessionParameter(name: String): String = {
    val param = connection.getSFBaseSession.getOtherParameter(name)
    if (param == null) null else param.toString
  }

  override def getQueryStatus(queryId: String): QueryStatus = {
    val status = connection.getSFBaseSession.getQueryStatus(queryId)
    QueryStatus(String.valueOf(status), SFQueryStatus.isStillRunning(status))
  }

  override def getChildQueryIds(queryId: String): Seq[String] =
    connection.getChildQueryIds(queryId).toSeq

  override def executeAsyncQuery(statement: PreparedStatement): ResultSet =
    statement.asInstanceOf[SnowflakePreparedStatement].executeAsyncQuery()

  override def setStatementParameter(statement: Statement, name: String, value: Any): Unit =
    statement.asInstanceOf[SnowflakeStatement].setParameter(name, value)

  override def getQueryId(statement: Statement): String =
    statement.asInstanceOf[SnowflakeStatement].getQueryID

  override def getQueryId(resultSet: ResultSet): String =
    resultSet.asInstanceOf[SnowflakeResultSet].getQueryID

  override def uploadStream(
      stageName: String,
      destPrefix: String,
      data: InputStream,
      destFileName: String,
      compress: Boolean): Unit =
    connection.uploadStream(stageName, destPrefix, data, destFileName, compress)

  override def downloadStream(
      stageName: String,
      sourceFileName: String,
      decompress: Boolean): InputStream =
    connection.downloadStream(stageName, sourceFileName, decompress)

  override def submitTelemetry(eventJson: String): Unit = {
    val event = Jdbc3Session.Mapper.readTree(eventJson).asInstanceOf[ObjectNode]
    telemetryClient.addLogToBatch(TelemetryUtil.buildJobData(event))
    telemetryClient.sendBatchAsync()
  }

  override def getColumnFields(metadata: ResultSetMetaData, column: Int): List[FieldMetadata] =
    Jdbc3Session.toFieldMetadata(
      metadata.asInstanceOf[SnowflakeResultSetMetaData].getColumnFields(column))

  override def getStructuredObject(resultSet: ResultSet, column: Int): AnyRef = {
    val meta = resultSet.getMetaData
    val field = FieldMetadata(
      name = meta.getColumnName(column),
      typeName = meta.getColumnTypeName(column),
      sqlType = meta.getColumnType(column),
      fields = getColumnFields(meta, column))
    new Jdbc3StructuredDecoder(resultSet).decode(column, field)
  }

  override def isSnowflakeError(error: Throwable): Boolean = Jdbc3Session.isSnowflakeError(error)

  override def isReauthenticationRequest(error: Throwable): Boolean =
    error.isInstanceOf[SnowflakeReauthenticationRequest]
}

private[snowpark] object Jdbc3Session {
  private val Mapper = new ObjectMapper()

  /** The session of a client connection opened with the Snowpark client app id. */
  def createClientSession(connURL: String, connParam: Properties): SnowflakeSession = {
    val connStr = SnowflakeConnectString.parse(connURL, connParam)
    if (!connStr.isValid) {
      throw ErrorMessage.MISC_INVALID_CONNECTION_STRING(s"$connStr")
    }
    new Jdbc3Session(
      new SnowflakeConnectionV1(new SnowparkSFConnectionHandler(connStr), connURL, connParam),
      storedProcedure = false)
  }

  /** The session of a legacy stored-procedure call, on the connection the runtime created. */
  def forStoredProcedure(connection: SnowflakeConnectionV1): SnowflakeSession =
    new Jdbc3Session(connection, storedProcedure = true)

  /**
   * The session of a stored-procedure call on a JDBC 3.x `connection` that is seen through the
   * `java.sql` interface.
   */
  def fromConnection(connection: Connection): SnowflakeSession =
    forStoredProcedure(connection match {
      case v1: SnowflakeConnectionV1 => v1
      case other => other.unwrap(classOf[SnowflakeConnectionV1])
    })

  def isSnowflakeError(error: Throwable): Boolean = error.isInstanceOf[SnowflakeSQLException]

  private def toFieldMetadata(fields: JList[SFFieldMetadata]): List[FieldMetadata] =
    if (fields == null) {
      Nil
    } else {
      fields.asScala.map { f =>
        FieldMetadata(
          name = f.getName,
          typeName = f.getTypeName,
          sqlType = f.getType,
          precision = f.getPrecision,
          scale = f.getScale,
          nullable = f.isNullable,
          fields = toFieldMetadata(f.getFields))
      }.toList
    }
}

/**
 * Decodes the JDBC 3.x driver's representation of structured values into the plain JDK values that
 * [[SnowflakeSession.getStructuredObject]] promises: ARRAY as `java.util.ArrayList`, structured MAP
 * as an insertion-ordered `java.util.Map`, and typed OBJECT as a `java.util.Map` from each declared
 * field name to its value. Fields are matched by name, never by position.
 */
private class Jdbc3StructuredDecoder(data: ResultSet) {
  // the baseResultSet is not always SFArrowResultSet
  private lazy val baseResultSet: SFBaseResultSet = {
    val field = classOf[SnowflakeBaseResultSet].getDeclaredField("sfBaseResultSet")
    field.setAccessible(true)
    field.get(data.asInstanceOf[SnowflakeBaseResultSet]).asInstanceOf[SFBaseResultSet]
  }

  private lazy val arrowResultSet: SFArrowResultSet =
    baseResultSet.asInstanceOf[SFArrowResultSet]

  def decode(column: Int, field: FieldMetadata): AnyRef =
    decode(SnowflakeUtil.mapSFExceptionToSQLException(() => baseResultSet.getObject(column)), field)

  private def decode(value: Any, field: FieldMetadata): AnyRef = {
    lazy val fields = field.fields
    if (value == null) {
      null
    } else {
      field.typeName match {
        case "ARRAY" | "OBJECT" if fields.isEmpty => value.toString
        case "ARRAY" =>
          // the driver delivers the top-level array wrapped, and nested arrays as ArrayLists
          val elements: java.util.List[_] = value match {
            case arr: java.util.ArrayList[_] => arr
            case w: StructObjectWrapper => w.getObject.asInstanceOf[JsonStringArrayList[_]]
            case _ =>
              throw new IllegalArgumentException(
                s"Unsupported Structured Array Type: ${value.getClass.getSimpleName}")
          }
          val result = new java.util.ArrayList[AnyRef](elements.size())
          elements.asScala.foreach(e => result.add(decode(e, fields.head)))
          result
        case "OBJECT" if FieldMetadata.isStructuredMap(fields) =>
          val entries: Iterable[(Any, Any)] = value match {
            // nested structured maps are JsonStringArrayValues
            case subMap: JsonStringArrayList[_] =>
              subMap.asScala.map { case entry: JsonStringHashMap[_, _] =>
                entry.get("key") -> entry.get("value")
              }
            case map: java.util.HashMap[_, _] => map.asScala.toSeq
            case w: StructObjectWrapper =>
              w.getObject.asInstanceOf[java.util.HashMap[_, _]].asScala.toSeq
          }
          val result = new java.util.LinkedHashMap[AnyRef, AnyRef]()
          entries.foreach { case (k, v) =>
            result.put(decode(k, fields.head), decode(v, fields(1)))
          }
          result
        case "OBJECT" =>
          value match {
            case w: StructObjectWrapper => decode(w.getObject, field)
            case input: ArrowSqlInput => decode(input.getInput, field)
            case map: java.util.Map[_, _] =>
              val values = map.asInstanceOf[java.util.Map[AnyRef, AnyRef]]
              val result = new java.util.LinkedHashMap[String, AnyRef]()
              fields.foreach(f => result.put(f.name, decode(lookup(values, f.name), f)))
              result
          }
        case "VARCHAR" | "VARIANT" => value.toString
        case "DATE" => arrowResultSet.convertToDate(value, null)
        case "TIME" => arrowResultSet.convertToTime(value, field.scale)
        case _
            if field.sqlType == java.sql.Types.TIMESTAMP ||
              field.sqlType == java.sql.Types.TIMESTAMP_WITH_TIMEZONE =>
          val columnType =
            ColumnTypeHelper.getColumnType(field.sqlType, arrowResultSet.getSession)
          arrowResultSet.convertToTimestamp(value, columnType, field.sqlType, null, field.scale)
        case _ => value.asInstanceOf[AnyRef]
      }
    }
  }

  // The value of the OBJECT field called `name`: the entry with exactly that key, or else the only
  // entry whose key differs in case only, or else none.
  private def lookup(values: java.util.Map[AnyRef, AnyRef], name: String): AnyRef =
    if (values.containsKey(name)) {
      values.get(name)
    } else {
      val matches = values.asScala.keys.filter(_.toString.equalsIgnoreCase(name)).toList
      matches match {
        case key :: Nil => values.get(key)
        case _ => null
      }
    }
}
