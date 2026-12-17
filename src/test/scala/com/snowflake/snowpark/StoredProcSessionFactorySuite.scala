package com.snowflake.snowpark

import java.sql.{Connection, PreparedStatement, ResultSet, ResultSetMetaData, SQLException}

import com.snowflake.snowpark.internal.Utils.TempObjectType
import com.snowflake.snowpark.internal.analyzer.TempType
import com.snowflake.snowpark.internal.jdbc.SnowflakeSession
import com.snowflake.snowpark.internal.jdbc3.Jdbc3Session
import com.snowflake.snowpark.internal.sproc.StoredProcSessionFactory
import net.snowflake.client.jdbc.{SnowflakeConnectionV1, SnowflakeDriver}
import org.mockito.ArgumentMatchers.{any, anyInt, anyString}
import org.mockito.Mockito
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funsuite.AnyFunSuite

import scala.collection.JavaConverters._

// Runs on the legacy JDBC 3.x test classpath. The JDBC 4.x selection is tested in jdbc4Compat.
class StoredProcSessionFactorySuite extends AnyFunSuite with BeforeAndAfterEach {

  override def afterEach(): Unit = {
    Session.resetGlobalStoredProcSession()
    super.afterEach()
  }

  // A stored-procedure session over mocks, and the SQL it sent to its connection. A statement
  // fails when its SQL contains one of `failing`, or throws the very `throwing` instance when its
  // SQL contains the key.
  private def sessionOverMocks(
      failing: Set[String] = Set.empty,
      throwing: Map[String, Throwable] = Map.empty,
      driverVersion: String = "0.0.0",
      driverClass: Class[_] = classOf[Connection],
      sessionId: String = "1") = {
    val sql = new java.util.concurrent.CopyOnWriteArrayList[String]()
    val connection = Mockito.mock(classOf[Connection])
    Mockito.when(connection.isClosed).thenReturn(false)
    Mockito.when(connection.prepareStatement(anyString())).thenAnswer { invocation =>
      val query = invocation.getArgument[String](0)
      sql.add(query)
      throwing.collectFirst { case (marker, error) if query.contains(marker) => error }.foreach {
        error => throw error
      }
      if (failing.exists(query.contains)) {
        throw new SQLException(s"cannot run: $query")
      }
      val meta = Mockito.mock(classOf[ResultSetMetaData])
      Mockito.when(meta.getColumnCount).thenReturn(0)
      val rs = Mockito.mock(classOf[ResultSet])
      Mockito.when(rs.getMetaData).thenReturn(meta)
      val statement = Mockito.mock(classOf[PreparedStatement])
      Mockito.when(statement.executeQuery()).thenReturn(rs)
      statement
    }
    val sfSession = Mockito.mock(classOf[SnowflakeSession])
    Mockito.when(sfSession.isStoredProcedure).thenReturn(true)
    Mockito.when(sfSession.getConnection).thenReturn(connection)
    Mockito.when(sfSession.getColumnFields(any(), anyInt())).thenReturn(Nil)
    // the session info, which is built when the session is created
    Mockito.when(sfSession.getDriverVersion).thenReturn(driverVersion)
    Mockito.when(sfSession.getDriverClass).thenAnswer(_ => driverClass)
    Mockito.when(sfSession.getSessionId).thenReturn(sessionId)
    (Session.builder.createInternal(Some(sfSession)), sql.asScala, sfSession)
  }

  test("session info reports the driver version and class that the session names") {
    val (session, _, _) =
      sessionOverMocks(
        driverVersion = "9.8.7",
        driverClass = classOf[SnowflakeDriver],
        sessionId = "sid")
    val info = new com.fasterxml.jackson.databind.ObjectMapper().readTree(session.sessionInfo)
    assert(info.get("jdbc.version").asText() == "9.8.7")
    assert(info.get("jdbc.session.id").asText() == "sid")
    val expectedLibrary = com.snowflake.snowpark.internal.UDFClassPath
      .getPathForClass(classOf[SnowflakeDriver])
      .map(com.snowflake.snowpark.internal.Utils.escapePath)
    assert(expectedLibrary.nonEmpty)
    assert(info.get("jdbc.library").asText() == expectedLibrary.get)
  }

  test("a JDBC 3.x session keeps the session info of the legacy driver, not the connection's") {
    // the mocked connection class and metadata differ from the driver's static version and class
    val connection = Mockito.mock(classOf[SnowflakeConnectionV1])
    val metaData = Mockito.mock(classOf[java.sql.DatabaseMetaData])
    Mockito.when(metaData.getDriverVersion).thenReturn("not.the.implementation.version")
    Mockito.when(connection.getMetaData).thenReturn(metaData)
    val session = Jdbc3Session.forStoredProcedure(connection)
    assert(session.getDriverVersion == SnowflakeDriver.implementVersion)
    assert(session.getDriverClass == classOf[SnowflakeDriver])
    assert(session.getDriverClass != connection.getClass)
  }

  test("fromJdbcConnection wraps a JDBC 3.x connection in a stored-procedure Jdbc3Session") {
    val connection = Mockito.mock(classOf[SnowflakeConnectionV1])
    val session = StoredProcSessionFactory.fromJdbcConnection(connection)
    assert(session.conn.isStoredProc)
    assert(session.conn.sfSession.isInstanceOf[Jdbc3Session])
    assert(session.conn.connection eq connection)
    assert(Session.getActiveSession.contains(session))
  }

  test("fromJdbcConnection rejects null and connections that are not Snowflake's") {
    intercept[IllegalArgumentException](StoredProcSessionFactory.fromJdbcConnection(null))
    val e = intercept[IllegalArgumentException] {
      StoredProcSessionFactory.fromJdbcConnection(Mockito.mock(classOf[Connection]))
    }
    assert(e.getMessage.contains("not a Snowflake JDBC connection"))
    // nothing became the session of the call
    assert(Session.getActiveSession.isEmpty)
  }

  test("there is no way to hand over a driver-neutral session") {
    val methods = StoredProcSessionFactory.getClass.getMethods.map(_.getName).toSet
    assert(methods.contains("fromJdbcConnection"))
    assert(!methods.contains("fromSnowflakeSession"))
  }

  test("dropTempObjects drops every temporary object Snowpark created, on the open connection") {
    val (session, sql, _) = sessionOverMocks()
    session.recordTempObjectIfNecessary(TempObjectType.Table, "db.s.T1", TempType.Temporary)
    session.recordTempObjectIfNecessary(TempObjectType.View, "db.s.V1", TempType.Temporary)
    assert(session.getTempObjectMap.size == 2)

    StoredProcSessionFactory.dropTempObjects(session)

    val drops = sql.filter(_.toLowerCase.startsWith("drop")).map(_.toLowerCase)
    assert(drops.toSet == Set("drop table if exists db.s.t1", "drop view if exists db.s.v1"))
    assert(session.getTempObjectMap.isEmpty)
    // nothing is left to drop the second time
    sql.clear()
    StoredProcSessionFactory.dropTempObjects(session)
    assert(sql.isEmpty)
  }

  test("dropTempObjects tries every object, then reports the first failure and retries only it") {
    val (session, sql, _) = sessionOverMocks(failing = Set("T2", "T3"))
    Seq("T1", "T2", "T3", "T4").foreach { name =>
      session.recordTempObjectIfNecessary(TempObjectType.Table, s"db.s.$name", TempType.Temporary)
    }

    val e = intercept[SQLException](StoredProcSessionFactory.dropTempObjects(session))
    assert(e.getMessage.startsWith("cannot run: drop"))
    assert(e.getSuppressed.length == 1)
    // every object was tried, even after a failure
    assert(sql.size == 4)
    // only the failures stay recorded
    assert(session.getTempObjectMap.keySet.toSet == Set("db.s.T2", "db.s.T3"))

    sql.clear()
    intercept[SQLException](StoredProcSessionFactory.dropTempObjects(session))
    assert(sql.size == 2)
  }

  test("dropTempObjects ignores SQL error 2003, and still reports and drops the others") {
    val gone = new SQLException("schema does not exist", "02000", 2003)
    val other = new SQLException("cannot drop", "42000", 2004)
    val (session, sql, _) = sessionOverMocks(throwing = Map("T1" -> gone, "T3" -> other))
    Seq("T1", "T2", "T3", "T4").foreach { name =>
      session.recordTempObjectIfNecessary(TempObjectType.Table, s"db.s.$name", TempType.Temporary)
    }

    val e = intercept[SQLException](StoredProcSessionFactory.dropTempObjects(session))
    assert(e eq other)
    assert(e.getSuppressed.isEmpty)
    // every object was tried, and only the failure that is not 2003 stays recorded
    assert(sql.size == 4)
    assert(session.getTempObjectMap.keySet.toSet == Set("db.s.T3"))
  }

  test("dropTempObjects does not fail when every drop fails with SQL error 2003") {
    val gone = new SQLException("database does not exist", "02000", 2003)
    val (session, sql, _) = sessionOverMocks(throwing = Map("T" -> gone))
    Seq("T1", "T2").foreach { name =>
      session.recordTempObjectIfNecessary(TempObjectType.Table, s"db.s.$name", TempType.Temporary)
    }

    StoredProcSessionFactory.dropTempObjects(session)

    assert(sql.size == 2)
    assert(session.getTempObjectMap.isEmpty)
  }

  test("dropTempObjects survives one throwable thrown for several objects") {
    val same = new SQLException("cannot drop", "42000", 2004)
    val (session, sql, _) = sessionOverMocks(throwing = Map("T" -> same))
    Seq("T1", "T2", "T3").foreach { name =>
      session.recordTempObjectIfNecessary(TempObjectType.Table, s"db.s.$name", TempType.Temporary)
    }

    // no IllegalArgumentException from the throwable suppressing itself, and every drop is tried
    val e = intercept[SQLException](StoredProcSessionFactory.dropTempObjects(session))
    assert(e eq same)
    assert(e.getSuppressed.isEmpty)
    assert(sql.size == 3)
    assert(session.getTempObjectMap.size == 3)
  }

  test("dropTempObjects rejects null") {
    intercept[IllegalArgumentException](StoredProcSessionFactory.dropTempObjects(null))
  }
}
