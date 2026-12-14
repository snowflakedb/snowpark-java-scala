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
import java.util.{Properties, List => JList}

import com.snowflake.snowpark.internal.{ErrorMessage, Utils}
import com.snowflake.snowpark.internal.jdbc.{FieldMetadata, QueryStatus, SnowflakeSession}
import net.snowflake.client.api.connection.{
  DownloadStreamConfig,
  SnowflakeConnection,
  UploadStreamConfig
}
import net.snowflake.client.api.driver.SnowflakeDriver
import net.snowflake.client.api.exception.SnowflakeSQLException
import net.snowflake.client.api.resultset.{
  SnowflakeResultSet,
  SnowflakeResultSetMetaData,
  FieldMetadata => DriverFieldMetadata
}
import net.snowflake.client.api.statement.{SnowflakePreparedStatement, SnowflakeStatement}

import scala.collection.JavaConverters._

/**
 * [[SnowflakeSession]] on any Snowflake JDBC 4.x [[java.sql.Connection]], for clients and for
 * stored procedures alike. It is the only JDBC 4.x implementation.
 *
 * It uses `java.sql` and the driver's public `net.snowflake.client.api` package (4.4.3 or later)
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
 * @param isStoredProcedure
 *   whether the connection belongs to a stored procedure call. This only changes how Snowpark
 *   behaves (for example `Session.close()` is rejected and no query tag is set); the driver calls
 *   are the same.
 */
private[snowpark] final class Jdbc4Session(
    connection: Connection,
    override val isStoredProcedure: Boolean)
    extends SnowflakeSession {
  import Jdbc4Session._

  require(connection != null, "connection must not be null")

  private val driverConnection: SnowflakeConnection =
    unwrapOrFail(connection, classOf[SnowflakeConnection])

  override def getConnection: Connection = connection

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

  override def getStructuredObject(resultSet: ResultSet, column: Int): AnyRef =
    unwrapOrFail(resultSet, classOf[SnowflakeResultSet]).getStructuredValue(column)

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

  /** The internal application identity Snowpark reports to Snowflake at login. */
  val ClientAppId = "Snowpark"

  // The driver's documented connection property names for the internal application identity
  // (SFSessionProperty.INTERNAL_APPLICATION_NAME / INTERNAL_APPLICATION_VERSION). They are plain
  // strings here: the driver's public API exposes no constant for them.
  private[snowpark] val InternalApplicationNameProperty = "internalApplicationName"
  private[snowpark] val InternalApplicationVersionProperty = "internalApplicationVersion"

  /**
   * A client session on a new connection that the driver opens for `connURL`. The connection logs
   * in as the Snowpark internal application, with the Snowpark version, through the driver's
   * `internalApplicationName` and `internalApplicationVersion` connection properties.
   */
  def createClientSession(connURL: String, connParam: Properties): SnowflakeSession = {
    val driver = SnowflakeDriver.INSTANCE
    if (!driver.acceptsURL(connURL)) {
      throw ErrorMessage.MISC_INVALID_CONNECTION_STRING(connURL)
    }
    new Jdbc4Session(
      driver.connect(connURL, clientProperties(connParam)),
      isStoredProcedure = false)
  }

  /**
   * The connection properties of a Snowpark client: the caller's, with the Snowpark internal
   * application identity. The driver requires the name and the version together, and accepts only
   * its documented characters, which Snowpark's version number satisfies. The identity is
   * Snowpark's, so it replaces an internal one the caller might have set. The driver looks property
   * names up case-insensitively, so every case variation of the two names is removed before the
   * canonical pair is added. Other caller properties, including unrelated ones such as
   * `clientAppId` and `clientAppVersion`, are preserved as given. `connParam` is not modified.
   */
  private[snowpark] def clientProperties(connParam: Properties): Properties = {
    val properties = new Properties()
    connParam.entrySet.asScala.foreach(e => properties.put(e.getKey, e.getValue))
    properties.keySet.asScala.toList.foreach {
      case key: String
          if key.equalsIgnoreCase(InternalApplicationNameProperty) ||
            key.equalsIgnoreCase(InternalApplicationVersionProperty) =>
        properties.remove(key)
      case _ =>
    }
    properties.put(InternalApplicationNameProperty, ClientAppId)
    properties.put(
      InternalApplicationVersionProperty,
      Utils.extractValidVersionNumber(Utils.Version))
    properties
  }

  /** The session of a stored-procedure call, on the connection the runtime created. */
  def forStoredProcedure(connection: Connection): SnowflakeSession =
    new Jdbc4Session(connection, isStoredProcedure = true)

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
