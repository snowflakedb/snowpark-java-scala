package com.snowflake.snowpark.internal.jdbc

import java.sql.{Connection, SQLException}
import java.util.Properties

import com.snowflake.snowpark.internal.jdbc3.Jdbc3Session
import com.snowflake.snowpark.internal.jdbc4.Jdbc4Session

/**
 * Chooses the [[SnowflakeSession]] implementation. A client always gets a `Jdbc3Session`. A stored
 * procedure gets the session of the generation of the connection that its runtime created.
 *
 * This object and the code that calls it must run on a class path that has only JDBC 3.x, or only
 * JDBC 4.x, so it never mentions a driver class directly: a stored-procedure connection is
 * recognized by the names of the driver's public classes, which are looked up without initializing
 * or linking them. `Jdbc4Session` and `Jdbc3Session` link their driver classes only when one of
 * their methods is first called, which happens only for the generation that was selected here.
 */
private[snowpark] object SnowflakeSessions {

  // What identifies a JDBC 4.x connection: the public interface of the driver's connection, in the
  // `net.snowflake.client.api` package that JDBC 3.x does not have.
  private val Jdbc4ConnectionInterface = "net.snowflake.client.api.connection.SnowflakeConnection"
  private val Jdbc4ResultSetInterface = "net.snowflake.client.api.resultset.SnowflakeResultSet"

  // What identifies a JDBC 3.x connection.
  private val Jdbc3ConnectionClass = "net.snowflake.client.jdbc.SnowflakeConnectionV1"

  // The first JDBC 4.x release with the public APIs that `Jdbc4Session` uses (structured values).
  val MinimumJdbc4Version = "4.5.0"

  private def loadClass(name: String): Option[Class[_]] =
    try Some(Class.forName(name, false, getClass.getClassLoader))
    catch {
      case _: ClassNotFoundException | _: LinkageError => None
    }

  private def hasMethod(className: String, method: String, parameterTypes: Class[_]*): Boolean =
    loadClass(className).exists { cls =>
      try {
        cls.getMethod(method, parameterTypes: _*)
        true
      } catch {
        case _: NoSuchMethodException | _: LinkageError => false
      }
    }

  // The JDBC 4.x classes that Jdbc4Session needs exist in every release that has the API at all,
  // except for the members added in MinimumJdbc4Version; probe the structured-value getter.
  private def requireJdbc4Version(): Unit =
    if (!hasMethod(Jdbc4ResultSetInterface, "getStructuredValue", classOf[Int])) {
      throw new IllegalStateException(
        s"Snowpark needs Snowflake JDBC driver $MinimumJdbc4Version or later, but the JDBC 4.x " +
          "driver on the class path lacks the public APIs it uses.")
    }

  /**
   * The session of a client connection that Snowpark opens. Clients always log in with the JDBC 3.x
   * driver as the Snowpark application; only stored procedures can use a JDBC 4.x connection, which
   * the runtime opens (see [[forStoredProcedure]]).
   */
  def createClientSession(connURL: String, connParam: Properties): SnowflakeSession =
    Jdbc3Session.createClientSession(connURL, connParam)

  /**
   * The session of a stored-procedure call on `connection`, which the runtime created: a
   * [[Jdbc4Session]] for a JDBC 4.x connection and a [[Jdbc3Session]] for a JDBC 3.x one.
   *
   * @throws IllegalArgumentException
   *   if `connection` is neither, as seen by Snowpark's class loader.
   */
  def forStoredProcedure(connection: Connection): SnowflakeSession = {
    require(connection != null, "connection must not be null")
    if (isInstanceOrWrapper(connection, Jdbc4ConnectionInterface)) {
      requireJdbc4Version()
      Jdbc4Session.forStoredProcedure(connection)
    } else if (isInstanceOrWrapper(connection, Jdbc3ConnectionClass)) {
      Jdbc3Session.fromConnection(connection)
    } else {
      throw new IllegalArgumentException(
        s"${connection.getClass.getName} is not a Snowflake JDBC connection that Snowpark can " +
          s"use: it must implement or unwrap to $Jdbc4ConnectionInterface (JDBC 4.x) or " +
          s"$Jdbc3ConnectionClass (JDBC 3.x), as seen by Snowpark's class loader.")
    }
  }

  private def isInstanceOrWrapper(connection: Connection, className: String): Boolean =
    loadClass(className).exists { cls =>
      cls.isInstance(connection) ||
      (try connection.isWrapperFor(cls)
      catch { case _: SQLException => false })
    }
}

/** Matches the errors that `session` reports as raised by Snowflake. */
private[snowpark] class SnowflakeErrorExtractor(session: SnowflakeSession) {
  def unapply(t: Throwable): Option[SQLException] = t match {
    case e: SQLException if session.isSnowflakeError(e) => Some(e)
    case _ => None
  }
}
