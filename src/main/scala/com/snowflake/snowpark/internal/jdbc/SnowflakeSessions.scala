package com.snowflake.snowpark.internal.jdbc

import java.sql.{Connection, SQLException}
import java.util.Properties

import com.snowflake.snowpark.internal.jdbc3.Jdbc3Session
import com.snowflake.snowpark.internal.jdbc4.Jdbc4Session

/**
 * Chooses the [[SnowflakeSession]] implementation for the JDBC driver generation on the class path.
 *
 * This object and the code that calls it must run on a class path that has only JDBC 3.x, or only
 * JDBC 4.x, so it never mentions a driver class directly: the driver is recognized by the names of
 * its public classes, which are looked up without initializing or linking them. `Jdbc4Session` and
 * `Jdbc3Session` link their driver classes only when one of their methods is first called, which
 * happens only for the generation that was selected here.
 */
private[snowpark] object SnowflakeSessions {

  // What identifies a JDBC 4.x driver: the public interface of its connection, and its driver
  // class, in the `net.snowflake.client.api` package that JDBC 3.x does not have.
  private val Jdbc4ConnectionInterface = "net.snowflake.client.api.connection.SnowflakeConnection"
  private val Jdbc4DriverClass = "net.snowflake.client.api.driver.SnowflakeDriver"
  private val Jdbc4ResultSetInterface = "net.snowflake.client.api.resultset.SnowflakeResultSet"
  private val Jdbc4ExceptionClass = "net.snowflake.client.api.exception.SnowflakeSQLException"

  // What identifies a JDBC 3.x connection.
  private val Jdbc3ConnectionClass = "net.snowflake.client.jdbc.SnowflakeConnectionV1"

  // The first JDBC 4.x release with the public APIs that `Jdbc4Session` uses: structured values,
  // error classification and the client application identity.
  val MinimumJdbc4Version = "4.4.2"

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

  /** Whether the JDBC 4.x public API is on the class path, whatever its version. */
  private[snowpark] def isJdbc4OnClassPath: Boolean =
    loadClass(Jdbc4DriverClass).isDefined && loadClass(Jdbc4ConnectionInterface).isDefined

  // The JDBC 4.x classes that Jdbc4Session needs exist in every release that has the API at all,
  // except for the members added in MinimumJdbc4Version; check one of each kind.
  private def requireJdbc4Version(): Unit =
    if (!hasMethod(Jdbc4ResultSetInterface, "getStructuredValue", classOf[Int]) ||
      !hasMethod(Jdbc4ExceptionClass, "isReauthenticationRequired")) {
      throw new IllegalStateException(
        s"Snowpark needs Snowflake JDBC driver $MinimumJdbc4Version or later, but the JDBC 4.x " +
          "driver on the class path lacks the public APIs it uses.")
    }

  /**
   * The session of a client connection that Snowpark opens. A JDBC 4.x driver on the class path
   * opens an ordinary connection; otherwise Snowpark logs in with the JDBC 3.x driver.
   *
   * @throws IllegalStateException
   *   if the JDBC 4.x driver on the class path is older than [[MinimumJdbc4Version]].
   */
  def createClientSession(connURL: String, connParam: Properties): SnowflakeSession =
    if (isJdbc4OnClassPath) {
      requireJdbc4Version()
      Jdbc4Session.createClientSession(connURL, connParam)
    } else {
      Jdbc3Session.createClientSession(connURL, connParam)
    }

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
