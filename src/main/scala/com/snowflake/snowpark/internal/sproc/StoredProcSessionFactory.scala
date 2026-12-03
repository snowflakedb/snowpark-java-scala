package com.snowflake.snowpark.internal.sproc

import java.sql.Connection

import com.snowflake.snowpark.Session
import com.snowflake.snowpark.internal.jdbc.SnowflakeSessions

/**
 * Entry points that a stored-procedure runtime calls through JNI to work with Snowpark in a
 * procedure call. The runtime owns the call's JDBC connection: it opens the connection before the
 * call, and closes it after Snowpark has dropped its temporary objects.
 *
 * The JNI signatures must not change:
 *   - [[fromJdbcConnection]]: `(Ljava/sql/Connection;)Lcom/snowflake/snowpark/Session;`
 *   - [[dropTempObjects]]: `(Lcom/snowflake/snowpark/Session;)V`
 *
 * Runtimes that still hand over a JDBC 3.x `SnowflakeConnectionV1` keep calling
 * `Session.apply(SnowflakeConnectionV1)`, which is unchanged.
 */
private[snowpark] object StoredProcSessionFactory {

  /**
   * Creates the Snowpark [[Session]] of a stored-procedure call on `connection`, a connection the
   * runtime created. Snowpark selects the implementation from the connection: a JDBC 4.x connection
   * is wrapped in `Jdbc4Session`, which needs Snowflake JDBC 4.4.2 or later, and a JDBC 3.x
   * connection in `Jdbc3Session`.
   *
   * The connection must implement, or [[java.sql.Wrapper#unwrap unwrap]] to, the driver's own
   * connection type as seen by Snowpark's class loader. The caller keeps ownership of the
   * connection and does not close it until after [[dropTempObjects]].
   *
   * @throws IllegalArgumentException
   *   if `connection` is null or is not a Snowflake JDBC connection that Snowpark supports.
   * @throws IllegalStateException
   *   if `connection` is a JDBC 4.x connection from a driver older than 4.4.2.
   */
  def fromJdbcConnection(connection: Connection): Session = {
    require(connection != null, "connection must not be null")
    Session.builder.createInternal(Some(SnowflakeSessions.forStoredProcedure(connection)))
  }

  /**
   * Drops the temporary objects that `session` created in this call, such as the stages, views and
   * functions that Snowpark names itself. Call it while the connection is still open, before
   * closing the connection. It only drops what Snowpark created and tracked, and may be called more
   * than once.
   *
   * @throws IllegalArgumentException
   *   if `session` is null.
   * @throws java.sql.SQLException
   *   if an object could not be dropped. The others are still dropped first.
   */
  def dropTempObjects(session: Session): Unit = {
    require(session != null, "session must not be null")
    session.dropAllTempObjects()
  }
}
