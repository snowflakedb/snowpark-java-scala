package com.snowflake.snowpark.internal.jdbc4

import java.io.InputStream
import java.sql.{
  Connection,
  PreparedStatement,
  ResultSet,
  ResultSetMetaData,
  SQLException,
  Statement,
  Wrapper
}
import java.util.{List => JList}

import com.snowflake.snowpark.internal.SnowflakeResultSetExt
import com.snowflake.snowpark.internal.jdbc.{FieldMetadata, QueryStatus, SnowflakeSession}
import net.snowflake.client.api.connection.{
  DownloadStreamConfig,
  SnowflakeConnection,
  UploadStreamConfig
}
import net.snowflake.client.api.exception.SnowflakeSQLException
import net.snowflake.client.api.resultset.{
  SnowflakeResultSet,
  SnowflakeResultSetMetaData,
  FieldMetadata => DriverFieldMetadata
}
import net.snowflake.client.api.statement.{SnowflakePreparedStatement, SnowflakeStatement}

import scala.collection.JavaConverters._

/**
 * [[SnowflakeSession]] on the Snowflake JDBC 4.x [[java.sql.Connection]] that a stored-procedure
 * runtime hands to Snowpark. It is the only JDBC 4.x implementation: Snowpark opens its own client
 * connections with JDBC 3.x (see `Jdbc3Session`).
 *
 * It uses `java.sql` and the driver's public `net.snowflake.client.api` package (4.5.0 or later)
 * and nothing else: no driver internals, no reflection and no session or factory provided by the
 * driver. The connection stays owned by its creator, which closes it; this class never does.
 *
 * There is one deliberate, narrow exception to "public only": [[isReauthenticationRequest]]
 * recognizes the driver's internal `SnowflakeReauthenticationRequest` by the name of that class in
 * the exception's class hierarchy, as JDBC 3.x does by type. See [[isReauthenticationRequest]].
 *
 * Driver objects are reached through [[java.sql.Wrapper#unwrap]], which a connection, statement,
 * result set or metadata object that already implements the driver interface answers with itself.
 * Failures are the driver's own and are not translated.
 *
 * @param connection
 *   the connection to wrap. It must implement, or unwrap to, the driver's `SnowflakeConnection`
 */
private[snowpark] final class Jdbc4Session(connection: Connection) extends SnowflakeSession {
  import Jdbc4Session._

  require(connection != null, "connection must not be null")

  private val driverConnection: SnowflakeConnection =
    unwrapOrFail(connection, classOf[SnowflakeConnection])

  override def getConnection: Connection = connection

  override def isStoredProcedure: Boolean = true

  override def getSessionId: String = driverConnection.getSessionID

  override def getDatabase: String = driverConnection.getDatabase

  override def getSchema: String = connection.getSchema

  override def getSessionParameter(name: String): String =
    driverConnection.getSessionParameter(name)

  override def getQueryStatus(queryId: String): QueryStatus = {
    val status = driverConnection.getQueryStatus(queryId)
    QueryStatus(status.getName, status.isStillRunning)
  }

  override def getChildQueryIds(queryId: String): Seq[String] =
    driverConnection.getChildQueryIds(queryId).toSeq

  override def executeAsyncQuery(statement: PreparedStatement): ResultSet =
    unwrapOrFail(statement, classOf[SnowflakePreparedStatement]).executeAsyncQuery()

  override def setStatementParameter(statement: Statement, name: String, value: Any): Unit =
    unwrapOrFail(statement, classOf[SnowflakeStatement])
      .setParameter(name, value.asInstanceOf[AnyRef])

  override def getQueryId(statement: Statement): String =
    unwrapOrFail(statement, classOf[SnowflakeStatement]).getQueryID

  override def getQueryId(resultSet: ResultSet): String =
    unwrapOrFail(resultSet, classOf[SnowflakeResultSet]).getQueryID

  override def uploadStream(
      stageName: String,
      destPrefix: String,
      data: InputStream,
      destFileName: String,
      compress: Boolean): Unit =
    driverConnection.uploadStream(
      stageName,
      destFileName,
      data,
      UploadStreamConfig.builder().setDestPrefix(destPrefix).setCompressData(compress).build())

  override def downloadStream(
      stageName: String,
      sourceFileName: String,
      decompress: Boolean): InputStream =
    driverConnection.downloadStream(
      stageName,
      sourceFileName,
      DownloadStreamConfig.builder().setDecompress(decompress).build())

  override def submitTelemetry(eventJson: String): Unit =
    driverConnection.submitTelemetry(eventJson)

  override def getColumnFields(metadata: ResultSetMetaData, column: Int): List[FieldMetadata] =
    toFieldMetadata(
      unwrapOrFail(metadata, classOf[SnowflakeResultSetMetaData]).getColumnFields(column))

  // the raw value, as the driver's public getter returns it
  override def isNull(resultSet: ResultSet, column: Int): Boolean =
    resultSet.getObject(column) == null

  /**
   * The driver's plain JDK value of structured column `column`: ARRAY as a `java.util.List`, MAP as
   * a `java.util.Map`, typed OBJECT as a `java.util.Map` from field name to value.
   */
  private[snowpark] def getStructuredObject(resultSet: ResultSet, column: Int): AnyRef =
    unwrapOrFail(resultSet, classOf[SnowflakeResultSet]).getStructuredValue(column)

  override def getStructuredValue(resultSet: ResultSet, column: Int): Any = {
    val meta = resultSet.getMetaData
    val field = FieldMetadata(
      name = meta.getColumnName(column),
      typeName = meta.getColumnTypeName(column),
      sqlType = meta.getColumnType(column),
      fields = getColumnFields(meta, column))
    SnowflakeResultSetExt.convert(getStructuredObject(resultSet, column), field, nested = false)
  }

  override def isSnowflakeError(error: Throwable): Boolean =
    error.isInstanceOf[SnowflakeSQLException]

  /**
   * Whether `error` is the driver's `SnowflakeReauthenticationRequest`, or a subclass of it, as
   * `Jdbc3Session` matches by type. This preserves the JDBC 3.x behavior, which depends on the type
   * the driver raises and not on the vendor code: a plain `SnowflakeSQLException` with code 390112,
   * or with any code the driver reauthenticates on, is NOT a reauthentication request. The driver's
   * public getters cannot tell the two apart, because the driver can build the same response either
   * as that type or as a plain exception.
   *
   * `SnowflakeReauthenticationRequest` is not public API (`net.snowflake.client.internal.jdbc`), so
   * it is neither imported nor loaded. This is the only exception to this class's public-API-only
   * design: `error` must first be the public `SnowflakeSQLException`, and then the check walks its
   * superclass chain comparing class names, with no `Class.forName`, no reflected calls and no
   * fallback to the error code. If a driver release renames or moves that class, this stops
   * matching (it fails closed to "not a reauthentication request"); the test
   * `Jdbc4ReauthenticationSuite` runs against the real driver class to catch that.
   */
  override def isReauthenticationRequest(error: Throwable): Boolean = error match {
    case e: SnowflakeSQLException =>
      hasSuperclassNamed(e.getClass, ReauthenticationRequestClassName)
    case _ => false
  }
}

private[snowpark] object Jdbc4Session {

  /** The session of a stored-procedure call, on the connection the runtime created. */
  def forStoredProcedure(connection: Connection): Jdbc4Session =
    new Jdbc4Session(connection)

  /**
   * The internal driver class that `isReauthenticationRequest` matches by name. Present in the
   * published driver as `net.snowflake.client.internal.jdbc.SnowflakeReauthenticationRequest`, a
   * public subclass of `SnowflakeSQLException`.
   */
  private[snowpark] val ReauthenticationRequestClassName =
    "net.snowflake.client.internal.jdbc.SnowflakeReauthenticationRequest"

  /** Whether `cls` or one of its superclasses has exactly the name `name`. */
  @scala.annotation.tailrec
  private def hasSuperclassNamed(cls: Class[_], name: String): Boolean =
    cls != null && (cls.getName == name || hasSuperclassNamed(cls.getSuperclass, name))

  private def unwrapOrFail[T](wrapper: Wrapper, iface: Class[T]): T =
    if (iface.isInstance(wrapper)) {
      iface.cast(wrapper)
    } else {
      try wrapper.unwrap(iface)
      catch {
        case e: SQLException =>
          throw new IllegalArgumentException(
            s"${wrapper.getClass.getName} does not implement ${iface.getName}",
            e)
      }
    }

  private def toFieldMetadata(fields: JList[DriverFieldMetadata]): List[FieldMetadata] =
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
