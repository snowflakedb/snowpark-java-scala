package com.snowflake.snowpark.internal.jdbc3

import java.net.{URL, URLClassLoader}
import java.sql.{Connection, ResultSet, ResultSetMetaData, SQLException, Statement}
import java.util.concurrent.ConcurrentLinkedQueue

import com.snowflake.snowpark.{Row, SnowparkClientException}
import com.snowflake.snowpark.internal.ServerConnection
import com.snowflake.snowpark.internal.jdbc.{FieldMetadata, SnowflakeSession, SnowflakeSessions}
import com.snowflake.snowpark.internal.jdbc.StructuredParityCases._
import com.snowflake.snowpark.types.{
  BooleanType,
  StringType,
  StructField,
  StructType,
  StructuredMapType
}
import net.snowflake.client.core.arrow.StructObjectWrapper
import net.snowflake.client.core.{SFBaseResultSet, SFSessionProperty}
import net.snowflake.client.jdbc.internal.apache.arrow.vector.util.{
  JsonStringArrayList,
  JsonStringHashMap
}
import net.snowflake.client.jdbc.{
  SnowflakeBaseResultSet,
  SnowflakeConnectionV1,
  SnowflakeResultSetV1,
  SnowflakeReauthenticationRequest,
  SnowflakeResultSetMetaData,
  SnowflakeSQLException,
  FieldMetadata => SFFieldMetadata
}
import org.mockito.ArgumentMatchers.{any, anyInt}
import org.mockito.Mockito
import org.scalatest.funsuite.AnyFunSuite

import scala.collection.JavaConverters._

// Runs on the legacy JDBC 3.x (jdbc3-legacy) test classpath: Jdbc3Session, which every client and
// the legacy stored-procedure runtime use, and which reads result sets exactly as Snowpark did
// before it supported JDBC 4.x. Jdbc4Session, which normalizes structured values and serves JDBC
// 4.x stored procedures only, is covered by the jdbc4Compat project (StructuredParityCases).
class Jdbc3SessionSuite extends AnyFunSuite {

  private def storedProcSession() = {
    val conn = Mockito.mock(classOf[SnowflakeConnectionV1])
    (Jdbc3Session.forStoredProcedure(conn), conn)
  }

  // ---- the session ----

  test("legacy stored-procedure session reports itself as a stored procedure") {
    val (session, conn) = storedProcSession()
    assert(session.isStoredProcedure)
    assert(session.getConnection eq conn)
  }

  test("Snowflake errors are the driver's SnowflakeSQLException only") {
    val (session, _) = storedProcSession()
    assert(session.isSnowflakeError(new SnowflakeSQLException("invalid identifier 'A'", "42000")))
    assert(!session.isSnowflakeError(new SQLException("plain")))
    assert(!session.isSnowflakeError(new RuntimeException("other")))
  }

  test("reauthentication requests are recognized") {
    val (session, _) = storedProcSession()
    assert(
      session.isReauthenticationRequest(
        new SnowflakeReauthenticationRequest("qid", "expired", "08001", 390112)))
    assert(!session.isReauthenticationRequest(new SnowflakeSQLException("x", "08001")))
    assert(!session.isReauthenticationRequest(new RuntimeException("other")))
  }

  test("client info property key agrees with JDBC 3.x") {
    assert(SFSessionProperty.CLIENT_INFO.getPropertyKey == "snowflakeClientInfo")
  }

  // ---- session selection ----

  test("JDBC 3.x is on the class path and JDBC 4.x is not") {
    Class.forName("net.snowflake.client.jdbc.SnowflakeConnectionV1")
    intercept[ClassNotFoundException](
      Class.forName("net.snowflake.client.api.connection.SnowflakeConnection"))
  }

  test("a JDBC 3.x connection gets a Jdbc3Session, directly or through unwrap") {
    val conn = Mockito.mock(classOf[SnowflakeConnectionV1])
    val direct = SnowflakeSessions.forStoredProcedure(conn)
    assert(direct.isInstanceOf[Jdbc3Session])
    assert(direct.isStoredProcedure)
    assert(direct.getConnection eq conn)

    val pooled = Mockito.mock(classOf[Connection])
    Mockito.when(pooled.isWrapperFor(classOf[SnowflakeConnectionV1])).thenReturn(true)
    Mockito.when(pooled.unwrap(classOf[SnowflakeConnectionV1])).thenReturn(conn)
    val unwrapped = SnowflakeSessions.forStoredProcedure(pooled)
    assert(unwrapped.isInstanceOf[Jdbc3Session])
    assert(unwrapped.getConnection eq conn)
  }

  test("a connection that is not a Snowflake JDBC connection is rejected") {
    intercept[IllegalArgumentException](SnowflakeSessions.forStoredProcedure(null))
    val foreign = Mockito.mock(classOf[Connection])
    val e = intercept[IllegalArgumentException](SnowflakeSessions.forStoredProcedure(foreign))
    assert(e.getMessage.contains("net.snowflake.client.api.connection.SnowflakeConnection"))
    assert(e.getMessage.contains("net.snowflake.client.jdbc.SnowflakeConnectionV1"))
  }

  test("a client session is always a JDBC 3.x session") {
    val e = intercept[SnowparkClientException] {
      SnowflakeSessions.createClientSession("not-a-snowflake-url", new java.util.Properties())
    }
    assert(e.errorCode == "0405", e.getMessage)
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

  test("selecting JDBC 3.x never loads a JDBC 4.x class") {
    val loader = new RecordingLoader(classPathUrls)
    try {
      val v1 = loader.loadClass("net.snowflake.client.jdbc.SnowflakeConnectionV1")
      // an instance without running a constructor: the session only stores its connection
      val unsafeField = Class.forName("sun.misc.Unsafe").getDeclaredField("theUnsafe")
      unsafeField.setAccessible(true)
      val unsafe = unsafeField.get(null).asInstanceOf[sun.misc.Unsafe]
      val connection = unsafe.allocateInstance(v1).asInstanceOf[Connection]

      val sessions = loader.loadClass("com.snowflake.snowpark.internal.jdbc.SnowflakeSessions$")
      val module = sessions.getField("MODULE$").get(null)
      val session = sessions
        .getMethod("forStoredProcedure", classOf[Connection])
        .invoke(module, connection)

      val names = loader.loaded.asScala.toList
      assert(session.getClass.getName.endsWith("Jdbc3Session"), session.getClass.getName)
      assert(names.contains("com.snowflake.snowpark.internal.jdbc3.Jdbc3Session"))
      assert(!names.exists(_.contains("Jdbc4Session")), names.filter(_.contains("Jdbc4")))
      assert(!names.exists(_.startsWith("net.snowflake.client.api.")), names)
    } finally loader.close()
  }

  // ---- structured values: the JDBC 3.x reader as it was before JDBC 4.x support ----

  // JDBC 3.x field metadata for the neutral one; an unnamed field is called "" as JDBC 3.x does.
  private def driverFields(fields: Seq[FieldMetadata]): java.util.List[SFFieldMetadata] =
    fields.map { f =>
      new SFFieldMetadata(
        if (f.name == null) "" else f.name,
        f.typeName,
        f.sqlType,
        f.nullable,
        0,
        f.precision,
        f.scale,
        false,
        null,
        driverFields(f.fields))
    }.asJava

  // A JDBC 3.x result set of one column whose underlying driver result set returns `raw`.
  private def resultSet(column: FieldMetadata, raw: AnyRef): (ResultSet, ResultSetMetaData) = {
    val meta = Mockito.mock(
      classOf[SnowflakeResultSetMetaData],
      Mockito.withSettings().extraInterfaces(classOf[ResultSetMetaData]))
    val plain = meta.asInstanceOf[ResultSetMetaData]
    Mockito.when(plain.getColumnName(1)).thenReturn("c")
    Mockito.when(plain.getColumnTypeName(1)).thenReturn(column.typeName)
    Mockito.when(plain.getColumnType(1)).thenReturn(column.sqlType)
    Mockito.when(meta.getColumnFields(1)).thenReturn(driverFields(column.fields))

    val sfBase = Mockito.mock(classOf[SFBaseResultSet])
    Mockito.when(sfBase.getObject(1)).thenReturn(raw, Nil: _*)
    val rs = Mockito.mock(classOf[SnowflakeResultSetV1])
    val sfField = classOf[SnowflakeBaseResultSet].getDeclaredField("sfBaseResultSet")
    sfField.setAccessible(true)
    sfField.set(rs, sfBase)
    Mockito.when(rs.getMetaData).thenReturn(plain)
    (rs, plain)
  }

  private def read(column: FieldMetadata, raw: AnyRef): Any = {
    val (session, _) = storedProcSession()
    val (rs, _) = resultSet(column, raw)
    session.getStructuredValue(rs, 1)
  }

  private def wrapped(value: AnyRef): AnyRef = new StructObjectWrapper(null, value)

  private def arrowList(values: AnyRef*): JsonStringArrayList[AnyRef] = {
    val list = new JsonStringArrayList[AnyRef]()
    values.foreach(v => list.add(v))
    list
  }

  private val one = java.math.BigDecimal.ONE

  test("the column metadata of a JDBC 3.x result set is read through the driver") {
    val (session, _) = storedProcSession()
    val column = array(obj(decimal(10, 2, "price"), varchar("name")))
    val (_, meta) = resultSet(column, null)
    assert(canonical(session.getColumnFields(meta, 1)) == canonical(column.fields))
  }

  test("a SQL NULL is found by the raw probe, and every structured type reads it as null") {
    val (session, _) = storedProcSession()
    Seq(array(bigint()), map(varchar(), bigint()), obj(bigint("a")), varchar()).foreach { column =>
      val (rs, _) = resultSet(column, null)
      assert(session.isNull(rs, 1))
      assert(session.getStructuredValue(rs, 1) == null)
    }
    val (rs, _) = resultSet(array(bigint()), wrapped(arrowList(one)))
    assert(!session.isNull(rs, 1))
  }

  test("the raw probe and the structured reader need the driver's own result set") {
    val (session, _) = storedProcSession()
    val plain = Mockito.mock(classOf[ResultSet])
    val e = intercept[IllegalArgumentException](session.isNull(plain, 1))
    assert(e.getMessage.startsWith("Unsupported JDBC ResultSet Object"))
    intercept[IllegalArgumentException](session.getStructuredValue(plain, 1))
  }

  test("a top-level ARRAY is a Buffer and nested ARRAYs are Arrays") {
    val column = array(array(bigint()))
    val result = read(column, wrapped(arrowList(arrowList(one), arrowList())))
    assert(result.isInstanceOf[scala.collection.mutable.Buffer[_]])
    val outer = result.asInstanceOf[scala.collection.mutable.Buffer[Any]]
    assert(outer.forall(_.isInstanceOf[Array[_]]))
    assert(outer.map(_.asInstanceOf[Array[Any]].toSeq) == Seq(Seq(1L), Seq()))
  }

  test("an ARRAY from a driver older than 3.20.0 arrives unwrapped and is an Array") {
    val result = read(array(bigint()), arrowList(one, java.math.BigDecimal.TEN))
    assert(result.asInstanceOf[Array[Any]].toSeq == Seq(1L, 10L))
  }

  test("an ARRAY that is neither a list nor wrapped is rejected") {
    intercept[IllegalArgumentException](read(array(bigint()), new java.util.LinkedList[AnyRef]()))
  }

  test("a null element of an ARRAY is not handled: the legacy reader fails on it") {
    // Only a null column value is a null; a null inside a structured value is not, as before.
    intercept[NullPointerException](read(array(varchar()), wrapped(arrowList("a", null))))
    intercept[MatchError](read(array(bigint()), wrapped(arrowList(one, null))))
  }

  test("an untyped ARRAY and OBJECT are text") {
    assert(read(FieldMetadata("", "ARRAY", java.sql.Types.ARRAY), "[1,2]") == "[1,2]")
    assert(read(FieldMetadata("", "OBJECT", java.sql.Types.STRUCT), "{}") == "{}")
  }

  test("a MAP is a Scala Map, whichever way the driver delivers it") {
    val column = map(varchar(), bigint())
    val topLevel = new java.util.HashMap[AnyRef, AnyRef]()
    topLevel.put("a", one)
    assert(read(column, wrapped(topLevel)) == Map("a" -> 1L))
    assert(read(column, topLevel) == Map("a" -> 1L))

    // nested maps are lists of {key, value}, and number keys are strings
    val entry = new JsonStringHashMap[AnyRef, AnyRef]()
    entry.put("key", "5")
    entry.put("value", "v")
    val nested = read(array(map(bigint(), varchar())), wrapped(arrowList(arrowList(entry))))
    assert(nested.asInstanceOf[scala.collection.Seq[Any]].toList == List(Map(5L -> "v")))
  }

  test("a typed OBJECT pairs the driver's entries with the declared fields by position") {
    val column = obj(bigint("a"), varchar("b"))
    def raw(entries: (String, AnyRef)*): AnyRef = {
      val map = new java.util.LinkedHashMap[AnyRef, AnyRef]()
      entries.foreach { case (k, v) => map.put(k, v) }
      map
    }
    // the Row has the driver's keys, each value converted by the field at the same position
    assert(
      normalize(read(column, wrapped(raw("a" -> one, "b" -> "s")))) ==
        Map("a" -> 1L, "b" -> "s"))
    assert(
      normalize(read(column, wrapped(raw("x" -> one, "y" -> "s")))) ==
        Map("x" -> 1L, "y" -> "s"))
    // before 3.20.0 the entries are not wrapped
    assert(normalize(read(column, raw("a" -> one, "b" -> "s"))) == Map("a" -> 1L, "b" -> "s"))
    // entries in another order than declared are not matched by name: "s" is read as a BIGINT
    intercept[NumberFormatException](read(column, wrapped(raw("b" -> "s", "a" -> one))))
  }

  test("structured values are read by the legacy reader through SnowflakeResultSetExt too") {
    val (session, _) = storedProcSession()
    val (rs, _) = resultSet(array(bigint()), wrapped(arrowList(one)))
    assert(session.getStructuredValue(rs, 1) == scala.collection.mutable.Buffer(1L))
    val viaExt = new com.snowflake.snowpark.internal.SnowflakeResultSetExt(rs, session)
    assert(!viaExt.isNull(1))
    assert(viaExt.getObject(1) == scala.collection.mutable.Buffer(1L))
  }

  // ---- column types and the row iterator, over a mock session ----

  test("MAP key and value names may be null or empty; OBJECT fields stay named") {
    // null from JDBC 4.x, empty from JDBC 3.x
    Seq(null, "").foreach { name =>
      val mapFields = List(varchar(name), boolean(name))
      assert(
        ServerConnection.getDataType(
          java.sql.Types.STRUCT,
          "OBJECT",
          0,
          0,
          signed = false,
          mapFields) == StructuredMapType(StringType, BooleanType, true))
    }
    val objectFields = List(varchar("k"), boolean("v"))
    assert(
      ServerConnection.getDataType(
        java.sql.Types.STRUCT,
        "OBJECT",
        0,
        0,
        signed = false,
        objectFields) == StructType(
        Seq(StructField("k", StringType, true), StructField("v", BooleanType, true))))
  }

  test("row iterator returns null for cells that the session's raw probe finds null") {
    val types = Seq(
      ("INTEGER", java.sql.Types.INTEGER),
      ("BOOLEAN", java.sql.Types.BOOLEAN),
      ("DOUBLE", java.sql.Types.DOUBLE),
      ("VARCHAR", java.sql.Types.VARCHAR))
    val session = Mockito.mock(classOf[SnowflakeSession])
    val conn = Mockito.mock(classOf[Connection])
    Mockito.when(conn.isClosed).thenReturn(false)
    Mockito.when(session.getConnection).thenReturn(conn)
    val rs = Mockito.mock(classOf[ResultSet])
    val meta = Mockito.mock(classOf[ResultSetMetaData])
    Mockito.when(rs.getMetaData).thenReturn(meta)
    Mockito.when(meta.getColumnCount).thenReturn(types.size)
    types.zipWithIndex.foreach { case ((name, sqlType), i) =>
      Mockito.when(meta.getColumnLabel(i + 1)).thenReturn(s"C$i")
      Mockito.when(meta.getColumnTypeName(i + 1)).thenReturn(name)
      Mockito.when(meta.getColumnType(i + 1)).thenReturn(sqlType)
      Mockito.when(meta.isSigned(i + 1)).thenReturn(true)
      Mockito.when(meta.isNullable(i + 1)).thenReturn(ResultSetMetaData.columnNullable)
    }
    Mockito.when(session.getColumnFields(any(), anyInt())).thenReturn(Nil)
    // first row: all null; the typed getters would return defaults (0 / false) if consulted
    Mockito.when(rs.next()).thenReturn(true, false)
    Mockito.when(session.isNull(any(), anyInt())).thenReturn(true)
    Mockito.when(rs.getInt(anyInt())).thenReturn(0)
    Mockito.when(rs.getBoolean(anyInt())).thenReturn(false)
    Mockito.when(rs.getDouble(anyInt())).thenReturn(0.0)
    val statement = Mockito.mock(classOf[Statement])
    Mockito.when(statement.getResultSet).thenReturn(rs)

    val server = new ServerConnection(Map.empty, true, Some(session))
    val (iterator, _) = server.resultSetToIterator(statement)
    assert(iterator.hasNext)
    val row = iterator.next()
    assert(row == Row(null, null, null, null))
    (1 to types.size).foreach(i => assert(row.isNullAt(i - 1)))
    Mockito.verify(rs, Mockito.never()).getInt(anyInt())
    Mockito.verify(rs, Mockito.never()).getBoolean(anyInt())
    Mockito.verify(rs, Mockito.never()).getDouble(anyInt())
    Mockito.verify(rs, Mockito.never()).getString(anyInt())
    Mockito.verify(rs, Mockito.never()).wasNull()
  }

  test("row iterator reads the typed getter for non-null cells") {
    val session = Mockito.mock(classOf[SnowflakeSession])
    val conn = Mockito.mock(classOf[Connection])
    Mockito.when(conn.isClosed).thenReturn(false)
    Mockito.when(session.getConnection).thenReturn(conn)
    val rs = Mockito.mock(classOf[ResultSet])
    val meta = Mockito.mock(classOf[ResultSetMetaData])
    Mockito.when(rs.getMetaData).thenReturn(meta)
    Mockito.when(meta.getColumnCount).thenReturn(1)
    Mockito.when(meta.getColumnLabel(1)).thenReturn("C0")
    Mockito.when(meta.getColumnTypeName(1)).thenReturn("INTEGER")
    Mockito.when(meta.getColumnType(1)).thenReturn(java.sql.Types.INTEGER)
    Mockito.when(meta.isSigned(1)).thenReturn(true)
    Mockito.when(session.getColumnFields(any(), anyInt())).thenReturn(Nil)
    Mockito.when(rs.next()).thenReturn(true, false)
    Mockito.when(rs.getInt(1)).thenReturn(5)
    val statement = Mockito.mock(classOf[Statement])
    Mockito.when(statement.getResultSet).thenReturn(rs)
    val (iterator, _) = new ServerConnection(Map.empty, true, Some(session))
      .resultSetToIterator(statement)
    assert(iterator.next() == Row(5))
  }
}
