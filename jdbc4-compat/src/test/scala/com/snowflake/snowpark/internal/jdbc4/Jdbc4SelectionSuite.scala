package com.snowflake.snowpark.internal.jdbc4

import java.lang.reflect.{InvocationHandler, Method, Proxy}
import java.net.{URL, URLClassLoader}
import java.sql.Connection
import java.util.concurrent.ConcurrentLinkedQueue

import com.snowflake.snowpark.Session
import com.snowflake.snowpark.internal.Utils.TempObjectType
import com.snowflake.snowpark.internal.analyzer.TempType
import com.snowflake.snowpark.internal.jdbc.SnowflakeSessions
import com.snowflake.snowpark.internal.jdbc4.Jdbc4Fakes._
import com.snowflake.snowpark.internal.sproc.StoredProcSessionFactory
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite

import scala.collection.JavaConverters._

// How Snowpark picks Jdbc4Session for a connection of the JDBC 4.x driver, on a classpath that has
// only that driver, and what a stored-procedure runtime gets from StoredProcSessionFactory.
class Jdbc4SelectionSuite extends AnyFunSuite with BeforeAndAfterEach {

  override def afterEach(): Unit = {
    Session.resetGlobalStoredProcSession()
    super.afterEach()
  }

  test("a JDBC 4.x connection gets a stored-procedure Jdbc4Session, directly or through unwrap") {
    val driver = driverConnection { case ("getSessionID", Nil) => "s" }
    val direct = SnowflakeSessions.forStoredProcedure(driver.instance)
    assert(direct.isInstanceOf[Jdbc4Session])
    assert(direct.isStoredProcedure)
    assert(direct.getConnection eq driver.instance)
    assert(direct.getSessionId == "s")

    val wrapper = wrappingConnection(driver.instance)
    val unwrapped = SnowflakeSessions.forStoredProcedure(wrapper.instance)
    assert(unwrapped.isInstanceOf[Jdbc4Session])
    assert(unwrapped.getConnection eq wrapper.instance)
    assert(unwrapped.getSessionId == "s")
  }

  test("a connection that is not a Snowflake JDBC connection is rejected") {
    intercept[IllegalArgumentException](SnowflakeSessions.forStoredProcedure(null))
    val foreign = fake[Connection](classOf[Connection])()
    val e = intercept[IllegalArgumentException] {
      SnowflakeSessions.forStoredProcedure(foreign.instance)
    }
    assert(e.getMessage.contains("net.snowflake.client.api.connection.SnowflakeConnection"))
    assert(e.getMessage.contains("net.snowflake.client.jdbc.SnowflakeConnectionV1"))
  }

  // A class loader that records the classes it loads, over the class path of this test, to show
  // which of the two session implementations a selection links.
  private class RecordingLoader(urls: Array[URL])
      extends URLClassLoader(urls, ClassLoader.getSystemClassLoader.getParent) {
    val loaded = new ConcurrentLinkedQueue[String]()
    override def loadClass(name: String, resolve: Boolean): Class[_] = {
      val cls = super.loadClass(name, resolve)
      loaded.add(name)
      cls
    }
  }

  private def classPathUrls: Array[URL] =
    sys.props("java.class.path").split(java.io.File.pathSeparator).filter(_.nonEmpty).map { p =>
      new java.io.File(p).toURI.toURL
    }

  test("selecting JDBC 4.x never loads JDBC 3.x classes") {
    val loader = new RecordingLoader(classPathUrls)
    try {
      val handler = new InvocationHandler {
        override def invoke(proxy: AnyRef, method: Method, args: Array[AnyRef]): AnyRef =
          method.getReturnType match {
            case t if t == java.lang.Boolean.TYPE => java.lang.Boolean.FALSE
            case t if t == java.lang.Integer.TYPE => Integer.valueOf(0)
            case _ => null
          }
      }
      val connection = Proxy
        .newProxyInstance(
          loader,
          Array(
            classOf[Connection],
            loader.loadClass("net.snowflake.client.api.connection.SnowflakeConnection")),
          handler)
        .asInstanceOf[Connection]

      val sessions = loader.loadClass("com.snowflake.snowpark.internal.jdbc.SnowflakeSessions$")
      val module = sessions.getField("MODULE$").get(null)
      val session = sessions
        .getMethod("forStoredProcedure", classOf[Connection])
        .invoke(module, connection)

      val names = loader.loaded.asScala.toList
      assert(session.getClass.getName.endsWith("Jdbc4Session"), session.getClass.getName)
      assert(names.contains("com.snowflake.snowpark.internal.jdbc4.Jdbc4Session"))
      assert(!names.exists(_.contains("Jdbc3")), names.filter(_.contains("Jdbc3")))
      assert(!names.contains("net.snowflake.client.jdbc.SnowflakeConnectionV1"))
    } finally loader.close()
  }

  // ---- fromJdbcConnection ----

  // A JDBC 4.x stored-procedure connection that runs any statement, and the SQL it was given.
  private def sqlConnection() = {
    val meta = driverMetaData { case ("getColumnCount", Nil) => Integer.valueOf(0) }
    val resultSet = driverResultSet {
      case ("getMetaData", Nil) => meta.instance
      case ("getQueryID", Nil) => "qid"
    }
    val statement = driverStatement { case ("executeQuery", Nil) => resultSet.instance }
    driverConnection {
      case ("prepareStatement", List(_: String)) => statement.instance
      case ("getSessionID", Nil) => "sproc-session"
    }
  }

  test("fromJdbcConnection selects a stored-procedure Jdbc4Session for the runtime's connection") {
    val connection = sqlConnection()
    val session = StoredProcSessionFactory.fromJdbcConnection(connection.instance)
    assert(session.conn.isStoredProc)
    assert(session.conn.sfSession.isInstanceOf[Jdbc4Session])
    assert(session.conn.connection eq connection.instance)
    assert(Session.getActiveSession.contains(session))
  }

  test("fromJdbcConnection rejects null and connections that are not Snowflake's") {
    intercept[IllegalArgumentException](StoredProcSessionFactory.fromJdbcConnection(null))
    intercept[IllegalArgumentException] {
      StoredProcSessionFactory.fromJdbcConnection(fake[Connection](classOf[Connection])().instance)
    }
    assert(Session.getActiveSession.isEmpty)
  }

  test("dropTempObjects drops the temporary objects while the connection is open") {
    val connection = sqlConnection()
    val session = StoredProcSessionFactory.fromJdbcConnection(connection.instance)
    session.recordTempObjectIfNecessary(TempObjectType.Table, "db.s.T1", TempType.Temporary)
    session.recordTempObjectIfNecessary(TempObjectType.Stage, "db.s.ST", TempType.Temporary)

    StoredProcSessionFactory.dropTempObjects(session)

    val drops = connection
      .named("prepareStatement")
      .map(_._2.head.asInstanceOf[String].toLowerCase)
      .filter(_.startsWith("drop"))
    assert(drops.toSet == Set("drop table if exists db.s.t1", "drop stage if exists db.s.st"))
    assert(session.getTempObjectMap.isEmpty)
    // the runtime closes the connection, never Snowpark
    assert(connection.named("close").isEmpty)
  }

  test("dropTempObjects ignores SQL error 2003 on the open connection, and reports the others") {
    val meta = driverMetaData { case ("getColumnCount", Nil) => Integer.valueOf(0) }
    val resultSet = driverResultSet { case ("getMetaData", Nil) => meta.instance }
    val statement = driverStatement { case ("executeQuery", Nil) => resultSet.instance }
    val other = new java.sql.SQLException("cannot drop", "42000", 2004)
    val connection = driverConnection {
      case ("prepareStatement", List(sql: String)) if sql.toLowerCase.contains("t1") =>
        throw new java.sql.SQLException("schema does not exist", "02000", 2003)
      case ("prepareStatement", List(sql: String)) if sql.toLowerCase.contains("t2") =>
        throw other
      case ("prepareStatement", List(_: String)) => statement.instance
      case ("getSessionID", Nil) => "sproc-session"
    }
    val session = StoredProcSessionFactory.fromJdbcConnection(connection.instance)
    Seq("T1", "T2", "T3").foreach { name =>
      session.recordTempObjectIfNecessary(TempObjectType.Table, s"db.s.$name", TempType.Temporary)
    }

    val e = intercept[java.sql.SQLException](StoredProcSessionFactory.dropTempObjects(session))
    assert(e eq other)
    assert(connection.named("prepareStatement").size == 3)
    assert(session.getTempObjectMap.keySet.toSet == Set("db.s.T2"))
    assert(connection.named("close").isEmpty)
  }
}
