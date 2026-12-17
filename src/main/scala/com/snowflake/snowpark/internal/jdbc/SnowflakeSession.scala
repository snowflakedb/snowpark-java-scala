package com.snowflake.snowpark.internal.jdbc

import java.io.InputStream
import java.sql.{Connection, PreparedStatement, ResultSet, ResultSetMetaData, Statement}

/**
 * The Snowflake-specific operations that [[com.snowflake.snowpark.internal.ServerConnection]] needs
 * on top of `java.sql`. Everything Snowpark asks of the driver goes through this trait, so only its
 * implementations know which JDBC driver generation is on the class path:
 *
 *   - `Jdbc4Session` (package `jdbc4`) wraps the JDBC 4.x `java.sql.Connection` of a stored
 *     procedure. It is the only JDBC 4.x implementation. It uses nothing but `java.sql` and the
 *     driver's public `net.snowflake.client.api` package.
 *   - `Jdbc3Session` (package `jdbc3`) wraps a JDBC 3.x connection. It is the session of every
 *     client that Snowpark opens, and of the legacy stored-procedure runtime.
 *
 * The trait is internal to Snowpark: it is not a public or cross-repository contract. Methods that
 * accept a [[Statement]], [[ResultSet]] or [[ResultSetMetaData]] expect objects created from this
 * session's connection.
 */
private[snowpark] trait SnowflakeSession {

  /** The JDBC connection that SQL is executed on. Its creator owns it. */
  def getConnection: Connection

  /**
   * Whether this session runs inside a stored procedure. Snowpark keys its stored-procedure
   * behavior off this, for example forbidding `Session.close()` and skipping the query tag.
   */
  def isStoredProcedure: Boolean

  def getSessionId: String

  /**
   * The version of the JDBC driver, as reported by `Session.getSessionInfo`. `Jdbc3Session` reports
   * the driver's implementation version, as Snowpark always did; the default asks the connection's
   * metadata and never loads a driver class of another generation.
   */
  def getDriverVersion: String =
    try getConnection.getMetaData.getDriverVersion
    catch { case scala.util.control.NonFatal(_) => "unknown" }

  /**
   * A class of the JDBC driver, whose location `Session.getSessionInfo` reports as the driver
   * library. `Jdbc3Session` reports `SnowflakeDriver`, as Snowpark always did; the default is the
   * class of the connection.
   */
  def getDriverClass: Class[_] = getConnection.getClass

  def getDatabase: String

  def getSchema: String

  /** The value of the named session parameter, or `null` if the session has no such parameter. */
  def getSessionParameter(name: String): String

  def getQueryStatus(queryId: String): QueryStatus

  /** The IDs of the queries run by a multi-statement query, in execution order. */
  def getChildQueryIds(queryId: String): Seq[String]

  /**
   * Submits `statement` for asynchronous execution and returns immediately. The query ID is
   * available through `getQueryId(ResultSet)`.
   */
  def executeAsyncQuery(statement: PreparedStatement): ResultSet

  /** Sets a Snowflake statement-level parameter, such as `QUERY_TAG`. */
  def setStatementParameter(statement: Statement, name: String, value: Any): Unit

  def getQueryId(statement: Statement): String

  def getQueryId(resultSet: ResultSet): String

  /**
   * Uploads `data` to `stageName/destPrefix/destFileName`, compressing it first when `compress` is
   * set.
   */
  def uploadStream(
      stageName: String,
      destPrefix: String,
      data: InputStream,
      destFileName: String,
      compress: Boolean): Unit

  def downloadStream(stageName: String, sourceFileName: String, decompress: Boolean): InputStream

  /** Submits one client telemetry event, given as a JSON object. */
  def submitTelemetry(eventJson: String): Unit

  /**
   * Describes column `column` (1-based) of `metadata`, including the nested fields of structured
   * ARRAY, MAP and OBJECT columns. The list holds the nested fields and is empty for a scalar
   * column and for an untyped ARRAY or OBJECT.
   */
  def getColumnFields(metadata: ResultSetMetaData, column: Int): List[FieldMetadata]

  /**
   * Whether the value of column `column` (1-based) in the current row is SQL `NULL`. It looks at
   * the raw value, because a typed getter turns a null into a default such as `0` or `false`.
   */
  def isNull(resultSet: ResultSet, column: Int): Boolean

  /**
   * The Snowpark value of the structured column `column` (1-based) in the current row: an ARRAY, a
   * MAP, a typed OBJECT or a scalar nested in one, as a `Seq`, `Map` or `Row` of Snowpark values,
   * or `null` for SQL `NULL`. How the driver's representation is converted is up to the session:
   * `Jdbc3Session` keeps exactly what Snowpark did before it supported JDBC 4.x, while
   * `Jdbc4Session` normalizes the driver's plain JDK values with `SnowflakeResultSetExt.convert`.
   */
  def getStructuredValue(resultSet: ResultSet, column: Int): Any

  /** Whether `error` was raised by Snowflake's driver, as opposed to by the JDK or the network. */
  def isSnowflakeError(error: Throwable): Boolean

  /** Whether `error` asks the client to authenticate again, for example an expired token. */
  def isReauthenticationRequest(error: Throwable): Boolean
}

/** The status of a query as reported by Snowflake. */
private[snowpark] final case class QueryStatus(name: String, isStillRunning: Boolean)

/**
 * Describes a column or a nested field of a structured column.
 *
 * @param name
 *   the field name. Empty or `null` for the key and value of a structured MAP and for an ARRAY
 *   element.
 * @param typeName
 *   the Snowflake type name, such as `NUMBER`, `ARRAY` or `OBJECT`
 * @param sqlType
 *   the `java.sql.Types` constant
 * @param fields
 *   the nested fields of a structured ARRAY (the element), MAP (key and value) or OBJECT
 */
private[snowpark] final case class FieldMetadata(
    name: String,
    typeName: String,
    sqlType: Int,
    precision: Int = 0,
    scale: Int = 0,
    nullable: Boolean = true,
    fields: List[FieldMetadata] = Nil)

private[snowpark] object FieldMetadata {

  /**
   * Whether `fields` describe a structured MAP, which is exactly two unnamed fields: the key and
   * the value. The name is `null` from JDBC 4.x and empty from JDBC 3.x. The fields of a typed
   * OBJECT are always named.
   */
  def isStructuredMap(fields: Seq[FieldMetadata]): Boolean =
    fields.size == 2 && {
      val name = fields.head.name
      name == null || name.isEmpty
    }
}
