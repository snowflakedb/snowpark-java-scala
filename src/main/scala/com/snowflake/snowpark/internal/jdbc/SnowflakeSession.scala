package com.snowflake.snowpark.internal.jdbc

import java.io.InputStream
import java.sql.{Connection, PreparedStatement, ResultSet, ResultSetMetaData, Statement}

/**
 * The Snowflake-specific operations that [[com.snowflake.snowpark.internal.ServerConnection]] needs
 * on top of `java.sql`. Everything Snowpark asks of the driver goes through this trait, so only its
 * implementations know which JDBC driver generation is on the class path:
 *
 *   - `Jdbc4Session` (package `jdbc4`) wraps any JDBC 4.x `java.sql.Connection`. It is the only
 *     JDBC 4.x implementation and serves clients and stored procedures alike. It uses nothing but
 *     `java.sql` and the driver's public `net.snowflake.client.api` package.
 *   - `Jdbc3Session` (package `jdbc3`) wraps a JDBC 3.x connection. It is a legacy fallback for
 *     clients on JDBC 3.x and for the legacy stored-procedure runtime.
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
   * The value of the structured column `column` (1-based) in the current row as plain JDK values,
   * decoded recursively from the column's declared type:
   *
   *   - `ARRAY(T)`: a `java.util.List`;
   *   - `MAP(K, V)`: a `java.util.Map` from keys to values;
   *   - typed `OBJECT(...)`: a `java.util.Map` from each declared field name to its value, matched
   *     by name;
   *   - untyped `ARRAY`, `OBJECT` and `VARIANT` at any level: the JSON text as a `String`;
   *   - scalars: the value the driver returns for a top-level column of that type, with DATE, TIME
   *     and TIMESTAMP as `java.sql.Date`, `java.sql.Time` and `java.sql.Timestamp`;
   *   - SQL `NULL`: `null` at any level.
   *
   * The shape of the collections carries no information: `Session` and `Row` conventions are
   * applied by `SnowflakeResultSetExt`, not by the session.
   */
  def getStructuredObject(resultSet: ResultSet, column: Int): AnyRef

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
