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
import net.snowflake.client.core.{QueryStatus => SFQueryStatus}
import net.snowflake.client.jdbc.internal.fasterxml.jackson.databind.ObjectMapper
import net.snowflake.client.jdbc.internal.fasterxml.jackson.databind.node.ObjectNode
import net.snowflake.client.jdbc.telemetry.TelemetryUtil
import net.snowflake.client.jdbc.{
  SnowflakeConnectString,
  SnowflakeConnectionV1,
  SnowflakeDriver,
  SnowflakePreparedStatement,
  SnowflakeReauthenticationRequest,
  SnowflakeResultSet,
  SnowflakeResultSetMetaData,
  SnowflakeSQLException,
  SnowflakeStatement,
  FieldMetadata => SFFieldMetadata
}

import scala.collection.JavaConverters._

/**
 * [[SnowflakeSession]] on a JDBC 3.x connection (`SnowflakeConnectionV1`): the session of every
 * client Snowpark opens, and of the legacy stored-procedure runtime.
 *
 * It is compiled against JDBC 3.x only and is never loaded for a JDBC 4.x stored-procedure
 * connection. It reaches into driver internals (including one private field), which is why JDBC 4.x
 * has its own implementation that uses public APIs only. It reads result sets exactly as Snowpark
 * did before JDBC 4.x support, through [[Jdbc3ResultSetExt]]. It is kept until JDBC 3.x support is
 * retired.
 */
private[snowpark] class Jdbc3Session private (
    connection: SnowflakeConnectionV1,
    storedProcedure: Boolean)
    extends SnowflakeSession {

  private lazy val telemetryClient = connection.getSFBaseSession.getTelemetryClient

  override def getConnection: Connection = connection

  override def isStoredProcedure: Boolean = storedProcedure

  override def getSessionId: String = connection.getSessionID

  // What Snowpark has always reported with the session info: the driver's own static version and
  // class, which can differ from the connection's metadata and class.
  override def getDriverVersion: String = SnowflakeDriver.implementVersion

  override def getDriverClass: Class[_] = classOf[SnowflakeDriver]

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

  override def isNull(resultSet: ResultSet, column: Int): Boolean =
    Jdbc3ResultSetExt(resultSet).isNull(column)

  override def getStructuredValue(resultSet: ResultSet, column: Int): Any = {
    val ext = Jdbc3ResultSetExt(resultSet)
    if (ext.isNull(column)) null else ext.getObject(column)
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
