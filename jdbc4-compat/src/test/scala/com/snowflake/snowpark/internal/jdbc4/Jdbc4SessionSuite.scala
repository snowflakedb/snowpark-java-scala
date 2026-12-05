package com.snowflake.snowpark.internal.jdbc4

import java.io.{ByteArrayInputStream, InputStream}
import java.sql.{Connection, SQLException}
import java.util.Properties

import com.snowflake.snowpark.internal.{ServerConnection, Utils}
import com.snowflake.snowpark.internal.jdbc.{FieldMetadata, SnowflakeSession}
import com.snowflake.snowpark.internal.jdbc.StructuredParityCases._
import com.snowflake.snowpark.internal.jdbc4.Jdbc4Fakes._
import com.snowflake.snowpark.types.{BooleanType, StringType, StructuredMapType}
import net.snowflake.client.api.connection.{DownloadStreamConfig, UploadStreamConfig}
import net.snowflake.client.api.exception.SnowflakeSQLException
import net.snowflake.client.api.resultset.QueryStatus
import org.scalatest.funsuite.AnyFunSuite

// Runs on the production classpath of the regular client: Snowpark plus only the exact JDBC 4.x
// driver (`jdbcVersionExact` in build.sbt). The driver's connection, statement and result set types
// are faked through the driver's real public interfaces; the JDBC 3.x run of the same structured
// value cases is Jdbc3SessionSuite in the root project.
class Jdbc4SessionSuite extends AnyFunSuite {

  private def status(name: String): QueryStatus =
    new QueryStatus(0L, 0, "", "q", name, 0L, "", 0L, name, 0, "", 0, "", "")

  // ---- the session on the driver's connection ----

  test("the session delegates its connection operations to the driver's public API") {
    val download = new ByteArrayInputStream(Array[Byte](1, 2, 3))
    val connection = driverConnection {
      case ("getSessionID", Nil) => "42"
      case ("getDatabase", Nil) => "DB"
      case ("getSchema", Nil) => "SC"
      case ("getSessionParameter", List("P")) => "value"
      case ("getQueryStatus", List("q1")) => status("RUNNING")
      case ("getQueryStatus", List("q2")) => status("SUCCESS")
      case ("getChildQueryIds", List("q1")) => Array("c1", "c2")
      case ("downloadStream", _) => download
    }
    val session = new Jdbc4Session(connection.instance, isStoredProcedure = false)

    assert(session.getConnection eq connection.instance)
    assert(!session.isStoredProcedure)
    assert(session.getSessionId == "42")
    assert(session.getDatabase == "DB")
    assert(session.getSchema == "SC")
    assert(session.getSessionParameter("P") == "value")
    assert(session.getQueryStatus("q1").name == "RUNNING")
    assert(session.getQueryStatus("q1").isStillRunning)
    assert(session.getQueryStatus("q2").name == "SUCCESS")
    assert(!session.getQueryStatus("q2").isStillRunning)
    assert(session.getChildQueryIds("q1") == Seq("c1", "c2"))

    session.submitTelemetry("{\"type\":\"x\"}")
    assert(
      connection.named("submitTelemetry") == List(("submitTelemetry", List("{\"type\":\"x\"}"))))
  }

  test("uploads and downloads go through the stream configurations") {
    val download = new ByteArrayInputStream(Array[Byte](9))
    val connection = driverConnection { case ("downloadStream", _) => download }
    val session = new Jdbc4Session(connection.instance, isStoredProcedure = true)

    val data: InputStream = new ByteArrayInputStream(Array[Byte](1))
    session.uploadStream("@stage", "folder/", data, "file.txt", compress = false)
    val upload = connection.named("uploadStream").head._2
    assert(upload.take(3) == List("@stage", "file.txt", data))
    val uploadConfig = upload(3).asInstanceOf[UploadStreamConfig]
    assert(uploadConfig.getDestPrefix == "folder/")
    assert(!uploadConfig.isCompressData)

    session.uploadStream("@stage", "p", data, "f", compress = true)
    assert(
      connection.named("uploadStream")(1)._2(3).asInstanceOf[UploadStreamConfig].isCompressData)

    assert(session.downloadStream("@stage", "file.txt", decompress = true) eq download)
    val downloadCall = connection.named("downloadStream").head._2
    assert(downloadCall.take(2) == List("@stage", "file.txt"))
    assert(downloadCall(2).asInstanceOf[DownloadStreamConfig].isDecompress)
    session.downloadStream("@stage", "file.txt", decompress = false)
    assert(
      !connection
        .named("downloadStream")(1)
        ._2(2)
        .asInstanceOf[DownloadStreamConfig]
        .isDecompress)
  }

  test("the stored-procedure flag changes nothing but what the session reports") {
    val connection = driverConnection { case ("getSessionID", Nil) => "7" }
    val storedProc = Jdbc4Session.forStoredProcedure(connection.instance)
    assert(storedProc.isStoredProcedure)
    assert(storedProc.getSessionId == "7")
    val client = new Jdbc4Session(connection.instance, isStoredProcedure = false)
    assert(!client.isStoredProcedure)
    assert(client.getSessionId == "7")
  }

  test("the session never closes the connection it was given") {
    val connection = driverConnection()
    val session = Jdbc4Session.forStoredProcedure(connection.instance)
    session.getSessionId
    session.getDatabase
    assert(connection.named("close").isEmpty)
  }

  test("a connection that unwraps to the driver's connection works the same") {
    val driver = driverConnection { case ("getSessionID", Nil) => "pooled" }
    val wrapper = wrappingConnection(driver.instance)
    val session = new Jdbc4Session(wrapper.instance, isStoredProcedure = true)
    assert(session.getConnection eq wrapper.instance)
    assert(session.getSessionId == "pooled")
  }

  test("a connection that is not the driver's, or null, is rejected") {
    intercept[IllegalArgumentException](new Jdbc4Session(null, isStoredProcedure = true))
    val foreign = fake[Connection](classOf[Connection])()
    val e = intercept[IllegalArgumentException] {
      new Jdbc4Session(foreign.instance, isStoredProcedure = true)
    }
    assert(e.getMessage.contains("net.snowflake.client.api.connection.SnowflakeConnection"))
    assert(e.getCause.isInstanceOf[SQLException])
  }

  // ---- statements and result sets ----

  test("statement and result set operations use the driver's public interfaces") {
    val session = new Jdbc4Session(driverConnection().instance, isStoredProcedure = false)
    val async = driverResultSet()
    val statement = driverStatement {
      case ("executeAsyncQuery", Nil) => async.instance
      case ("getQueryID", Nil) => "statement-query"
    }
    val resultSet = driverResultSet { case ("getQueryID", Nil) => "result-set-query" }

    assert(session.executeAsyncQuery(statement.instance) eq async.instance)
    assert(session.getQueryId(statement.instance) == "statement-query")
    assert(session.getQueryId(resultSet.instance) == "result-set-query")
    session.setStatementParameter(statement.instance, "MULTI_STATEMENT_COUNT", 3)
    session.setStatementParameter(statement.instance, "QUERY_TAG", "tag")
    assert(
      statement.named("setParameter") == List(
        ("setParameter", List("MULTI_STATEMENT_COUNT", Integer.valueOf(3))),
        ("setParameter", List("QUERY_TAG", "tag"))))
  }

  test("statements and result sets are reached through unwrap as well") {
    val session = new Jdbc4Session(driverConnection().instance, isStoredProcedure = false)
    val driverStmt = driverStatement { case ("getQueryID", Nil) => "q" }
    val stmtWrapper = fake[java.sql.Statement](classOf[java.sql.Statement]) {
      case ("unwrap", List(c))
          if c == classOf[net.snowflake.client.api.statement.SnowflakeStatement] =>
        driverStmt.instance
    }
    assert(session.getQueryId(stmtWrapper.instance) == "q")
    intercept[IllegalArgumentException] {
      session.getQueryId(fake[java.sql.Statement](classOf[java.sql.Statement])().instance)
    }
    intercept[IllegalArgumentException] {
      session.getQueryId(fake[java.sql.ResultSet](classOf[java.sql.ResultSet])().instance)
    }
  }

  // ---- errors ----

  test("Snowflake errors are the driver's SnowflakeSQLException") {
    val session = Jdbc4Session.forStoredProcedure(driverConnection().instance)
    assert(session.isSnowflakeError(new SnowflakeSQLException("invalid identifier 'A'")))
    assert(session.isSnowflakeError(new SnowflakeSQLException("bad", "42000", 2003)))
    assert(!session.isSnowflakeError(new SQLException("plain")))
    assert(!session.isSnowflakeError(new RuntimeException("other")))
  }

  test("reauthentication requests are the driver's isReauthenticationRequired") {
    val session = Jdbc4Session.forStoredProcedure(driverConnection().instance)
    val expired = new SnowflakeSQLException("expired") {
      override def isReauthenticationRequired: Boolean = true
    }
    assert(session.isReauthenticationRequest(expired))
    // 390112 (session expired) is one of the driver's reauthentication codes; 2003 is not
    assert(session.isReauthenticationRequest(new SnowflakeSQLException("x", "08001", 390112)))
    assert(!session.isReauthenticationRequest(new SnowflakeSQLException("x", "42000", 2003)))
    assert(!session.isReauthenticationRequest(new SQLException("plain")))
    assert(!session.isReauthenticationRequest(new RuntimeException("other")))
  }

  // ---- the client application identity ----

  test("a client logs in as Snowpark with the driver's internal application properties") {
    assert(Jdbc4Session.InternalApplicationNameProperty == "internalApplicationName")
    assert(Jdbc4Session.InternalApplicationVersionProperty == "internalApplicationVersion")
    val given = new Properties()
    given.put("user", "u")
    given.put("clientAppId", "Mine")
    given.put("clientAppVersion", "0.0.1")
    given.put("a-number", Integer.valueOf(5))

    val properties = Jdbc4Session.clientProperties(given)

    assert(properties.get("internalApplicationName") == "Snowpark")
    assert(
      properties.get("internalApplicationVersion") ==
        Utils.extractValidVersionNumber(Utils.Version))
    // unrelated caller properties are preserved
    assert(properties.get("clientAppId") == "Mine")
    assert(properties.get("clientAppVersion") == "0.0.1")
    assert(properties.get("user") == "u")
    assert(properties.get("a-number") == Integer.valueOf(5))
    assert(properties.size == 6)
    // the caller's properties are not modified
    assert(given.size == 4)
    assert(!given.containsKey("internalApplicationName"))
    assert(!given.containsKey("internalApplicationVersion"))

    // the characters the driver accepts for the two properties
    assert(
      properties.getProperty("internalApplicationName").matches("[A-Za-z][A-Za-z0-9._-]{0,63}"))
    assert(
      properties
        .getProperty("internalApplicationVersion")
        .matches("[A-Za-z0-9][A-Za-z0-9._+-]{0,63}"))
  }

  test("Snowpark's internal application identity replaces one that the caller set") {
    val given = new Properties()
    given.put("internalApplicationName", "Other")
    given.put("internalApplicationVersion", "9.9.9")

    val properties = Jdbc4Session.clientProperties(given)

    assert(properties.get("internalApplicationName") == "Snowpark")
    assert(
      properties.get("internalApplicationVersion") ==
        Utils.extractValidVersionNumber(Utils.Version))
    assert(properties.size == 2)
    assert(given.get("internalApplicationName") == "Other")
    assert(given.get("internalApplicationVersion") == "9.9.9")
  }

  test("Snowpark's internal application identity replaces case variations from the caller") {
    val given = new Properties()
    given.put("INTERNALAPPLICATIONNAME", "Upper")
    given.put("InternalApplicationName", "Mixed")
    given.put("internalapplicationversion", "1.2.3")
    given.put("INTERNALAPPLICATIONVERSION", "4.5.6")
    given.put("user", "u")

    val properties = Jdbc4Session.clientProperties(given)

    assert(properties.size == 3)
    assert(properties.get("internalApplicationName") == "Snowpark")
    assert(
      properties.get("internalApplicationVersion") ==
        Utils.extractValidVersionNumber(Utils.Version))
    assert(properties.get("user") == "u")
    Seq(
      "INTERNALAPPLICATIONNAME",
      "InternalApplicationName",
      "internalapplicationversion",
      "INTERNALAPPLICATIONVERSION").foreach(k => assert(!properties.containsKey(k), k))
    // the caller's properties are not modified
    assert(given.size == 5)
    assert(given.get("INTERNALAPPLICATIONNAME") == "Upper")
    assert(given.get("InternalApplicationName") == "Mixed")
    assert(given.get("internalapplicationversion") == "1.2.3")
    assert(given.get("INTERNALAPPLICATIONVERSION") == "4.5.6")
    assert(!given.containsKey("internalApplicationName"))
    assert(!given.containsKey("internalApplicationVersion"))
  }

  test("a client with a connection string the driver does not accept fails with Snowpark's error") {
    val e = intercept[com.snowflake.snowpark.SnowparkClientException] {
      Jdbc4Session.createClientSession("not-a-snowflake-url", new Properties())
    }
    assert(e.errorCode == "0405", e.getMessage)
  }

  // ---- column metadata ----

  test("column fields are converted from the driver's field metadata, nested ones too") {
    val column = array(obj(decimal(10, 2, "price"), varchar("name")))
    val session = Jdbc4Session.forStoredProcedure(driverConnection().instance)
    val meta = columnMetaData(column)
    val fields = session.getColumnFields(meta.instance, 1)
    assert(fields.size == 1)
    val element = fields.head
    assert(element.typeName == "OBJECT" && element.sqlType == java.sql.Types.STRUCT)
    assert(element.fields.map(_.name) == List("price", "name"))
    assert(element.fields.head.precision == 10 && element.fields.head.scale == 2)
    assert(element.fields.head.typeName == "NUMBER")
    assert(element.fields(1).sqlType == java.sql.Types.VARCHAR)

    val none = driverMetaData { case ("getColumnFields", _) => null }
    assert(session.getColumnFields(none.instance, 1).isEmpty)
  }

  test("unnamed MAP fields (null names from the driver) still make a map type") {
    // JDBC 4.x names the key and value of a MAP null, JDBC 3.x ""
    val meta = columnMetaData(map(varchar(), boolean()))
    val session = Jdbc4Session.forStoredProcedure(driverConnection().instance)
    val fields = session.getColumnFields(meta.instance, 1)
    assert(fields.map(_.name) == List(null, null))
    assert(
      ServerConnection.getDataType(
        java.sql.Types.STRUCT,
        "OBJECT",
        0,
        0,
        signed = false,
        fields) == StructuredMapType(StringType, BooleanType, true))
  }

  // ---- structured values: the cases shared with the JDBC 3.x suite ----

  cases.foreach { c =>
    test(s"structured value: ${c.name}") {
      val session = Jdbc4Session.forStoredProcedure(driverConnection().instance)
      val (rs, meta) = structuredResultSet(c.column, c.sessionValue)
      assert(readFields(session, meta.instance) == canonical(c.column.fields))
      assert(readColumn(session, rs.instance) == expectedOf(c))
      assert(rs.named("getStructuredValue").size == 1)
    }
  }

  test("the structured value is read once per column through getStructuredValue") {
    val session = Jdbc4Session.forStoredProcedure(driverConnection().instance)
    val value = jlist(1L, 2L)
    val (rs, _) = structuredResultSet(array(bigint()), value)
    assert(session.getStructuredObject(rs.instance, 1) eq value)
    assert(rs.named("getStructuredValue") == List(("getStructuredValue", List(Integer.valueOf(1)))))
  }

  test("a client and a stored procedure convert structured values the same way") {
    val driver = driverConnection()
    val sessions: Seq[SnowflakeSession] = Seq(
      new Jdbc4Session(driver.instance, isStoredProcedure = false),
      Jdbc4Session.forStoredProcedure(driver.instance))
    cases.foreach { c =>
      val results = sessions.map { session =>
        val (rs, _) = structuredResultSet(c.column, c.sessionValue)
        readColumn(session, rs.instance)
      }
      assert(results.distinct.size == 1, c.name)
    }
  }

  // ---- what Jdbc4Session may use ----

  private def classBytes(name: String): String = {
    val in = getClass.getClassLoader.getResourceAsStream(name.replace('.', '/') + ".class")
    assert(in != null, name)
    try
      new String(
        Iterator.continually(in.read()).takeWhile(_ >= 0).map(_.toByte).toArray,
        "ISO-8859-1")
    finally in.close()
  }

  test("Jdbc4Session uses public driver APIs only: no internals, no reflection, no factories") {
    val forbidden = Seq(
      "net/snowflake/client/internal",
      "net/snowflake/client/jdbc",
      "net/snowflake/client/core",
      "java/lang/reflect",
      "setAccessible",
      "forName",
      "ServiceLoader",
      "com/snowflake/session/api")
    Seq(
      "com.snowflake.snowpark.internal.jdbc4.Jdbc4Session",
      "com.snowflake.snowpark.internal.jdbc4.Jdbc4Session$").foreach { name =>
      val bytes = classBytes(name)
      forbidden.foreach(f => assert(!bytes.contains(f), s"$name mentions $f"))
    }
    assert(
      classBytes("com.snowflake.snowpark.internal.jdbc4.Jdbc4Session").contains(
        "net/snowflake/client/api/connection/SnowflakeConnection"))
  }
}
