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
  SnowflakeReauthenticationRequest,
  SnowflakeResultSetMetaData,
  SnowflakeSQLException,
  FieldMetadata => SFFieldMetadata
}
import org.mockito.ArgumentMatchers.{any, anyInt}
import org.mockito.Mockito
import org.scalatest.funsuite.AnyFunSuite

import scala.collection.JavaConverters._

// Runs on the legacy JDBC 3.x (jdbc3-legacy) test classpath: the Jdbc3Session fallback that clients
// on JDBC 3.x and legacy stored procedures use. Jdbc4Session is covered by the jdbc4Compat project,
// which runs the same structured-value cases (StructuredParityCases) on the JDBC 4.x driver.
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
    assert(!SnowflakeSessions.isJdbc4OnClassPath)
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

  test("a client session without a JDBC 4.x driver uses JDBC 3.x") {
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

  // ---- structured values ----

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

  // The JDBC 3.x representation of a session value: the top-level value is wrapped, arrays are
  // Arrow lists, nested maps are lists of {key, value}, numbers are BigDecimals and number keys of
  // maps are strings. Object values come in the reverse of the declared order.
  private def jdbc3Value(value: AnyRef, field: FieldMetadata, top: Boolean): AnyRef = {
    def wrap(o: AnyRef): AnyRef = if (top) new StructObjectWrapper(null, o) else o
    if (value == null) {
      null
    } else {
      field.typeName match {
        case "ARRAY" =>
          val list = new JsonStringArrayList[AnyRef]()
          value.asInstanceOf[java.util.List[AnyRef]].asScala.foreach { e =>
            list.add(jdbc3Value(e, field.fields.head, top = false))
          }
          wrap(list)
        case "OBJECT" if FieldMetadata.isStructuredMap(field.fields) =>
          val Seq(keyField, valueField) = field.fields
          val entries = value.asInstanceOf[java.util.Map[AnyRef, AnyRef]].asScala.toSeq
          def key(k: AnyRef): AnyRef =
            if (keyField.typeName == "NUMBER") String.valueOf(k)
            else jdbc3Value(k, keyField, top = false)
          if (top) {
            val map = new java.util.HashMap[AnyRef, AnyRef]()
            entries.foreach { case (k, v) =>
              map.put(key(k), jdbc3Value(v, valueField, top = false))
            }
            wrap(map)
          } else {
            val list = new JsonStringArrayList[AnyRef]()
            entries.foreach { case (k, v) =>
              val entry = new JsonStringHashMap[AnyRef, AnyRef]()
              entry.put("key", key(k))
              entry.put("value", jdbc3Value(v, valueField, top = false))
              list.add(entry)
            }
            list
          }
        case "OBJECT" =>
          val map = new java.util.LinkedHashMap[AnyRef, AnyRef]()
          value.asInstanceOf[java.util.Map[AnyRef, AnyRef]].asScala.toSeq.reverse.foreach {
            case (k, v) =>
              val f = field.fields.find(_.name == k).get
              map.put(k, jdbc3Value(v, f, top = false))
          }
          wrap(map)
        case "NUMBER" =>
          value match {
            case l: java.lang.Long => java.math.BigDecimal.valueOf(l)
            case other => other
          }
        case _ => value
      }
    }
  }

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
    val rs = Mockito.mock(classOf[SnowflakeBaseResultSet])
    val sfField = classOf[SnowflakeBaseResultSet].getDeclaredField("sfBaseResultSet")
    sfField.setAccessible(true)
    sfField.set(rs, sfBase)
    Mockito.when(rs.getMetaData).thenReturn(plain)
    (rs, plain)
  }

  cases.foreach { c =>
    test(s"structured value: ${c.name}") {
      val (session, _) = storedProcSession()
      val (rs, meta) = resultSet(c.column, jdbc3Value(c.sessionValue, c.column, top = true))
      assert(readFields(session, meta) == canonical(c.column.fields))
      assert(readColumn(session, rs) == expectedOf(c))
    }
  }

  private def decode(column: FieldMetadata, raw: AnyRef): AnyRef = {
    val (rs, _) = resultSet(column, raw)
    new Jdbc3StructuredDecoder(rs).decode(1, column)
  }

  test("decoder returns ArrayList for every array, whichever way the driver delivers it") {
    val column = array(bigint())
    def numbers(): JsonStringArrayList[AnyRef] = {
      val list = new JsonStringArrayList[AnyRef]()
      list.add(java.math.BigDecimal.ONE)
      list.add(null)
      list
    }
    val expected = java.util.Arrays.asList[AnyRef](java.math.BigDecimal.ONE, null)
    val plain = new java.util.ArrayList[AnyRef]()
    plain.add(java.math.BigDecimal.ONE)
    plain.add(null)
    Seq(plain, numbers(), new StructObjectWrapper(null, numbers())).foreach { raw =>
      val decoded = decode(column, raw)
      assert(decoded.getClass == classOf[java.util.ArrayList[_]])
      assert(decoded == expected)
    }
    intercept[IllegalArgumentException](decode(column, new java.util.LinkedList[AnyRef]()))
  }

  test("decoder matches OBJECT fields by name: exact, else unique case-insensitive, else null") {
    val column = obj(bigint("a"), varchar("B"), boolean("c"))
    val one = java.math.BigDecimal.ONE
    def raw(entries: (String, AnyRef)*): AnyRef = {
      val map = new java.util.LinkedHashMap[AnyRef, AnyRef]()
      entries.foreach { case (k, v) => map.put(k, v) }
      map
    }
    def fields(c: FieldMetadata, raw: AnyRef): java.util.Map[String, AnyRef] =
      decode(c, raw).asInstanceOf[java.util.Map[String, AnyRef]]

    // values in another order than declared: the result has the declared order
    var decoded = fields(column, raw("c" -> java.lang.Boolean.TRUE, "B" -> "b", "a" -> one))
    assert(decoded.keySet.asScala.toList == List("a", "B", "c"))
    assert(decoded.get("a") == one && decoded.get("B") == "b")
    // a unique key that differs in case only
    decoded = fields(column, raw("A" -> one, "b" -> "b"))
    assert(decoded.get("a") == one && decoded.get("B") == "b")
    // an exact key wins over a case-insensitive one
    decoded = fields(column, raw("A" -> java.math.BigDecimal.TEN, "a" -> one))
    assert(decoded.get("a") == one)
    // several keys that differ in case only and none is exact: ambiguous, so null
    decoded = fields(
      obj(FieldMetadata("Id", "NUMBER", java.sql.Types.BIGINT)),
      raw("ID" -> one, "id" -> java.math.BigDecimal.TEN))
    assert(decoded.get("Id") == null)
    // a missing field is null
    decoded = fields(column, raw("a" -> one))
    assert(decoded.get("c") == null)
  }

  test("a top-level ARRAY is an ArrayBuffer and nested ARRAYs are Arrays") {
    val (session, _) = storedProcSession()
    val column = array(array(bigint()))
    val value = jlist(jlist(1L), jlist())
    val (rs, _) = resultSet(column, jdbc3Value(value, column, top = true))
    val result = new com.snowflake.snowpark.internal.SnowflakeResultSetExt(rs, session)
      .getObject(1)
    assert(result.isInstanceOf[scala.collection.mutable.ArrayBuffer[_]])
    val outer = result.asInstanceOf[scala.collection.mutable.ArrayBuffer[Any]]
    assert(outer.forall(_.isInstanceOf[Array[_]]))
    assert(outer.map(_.asInstanceOf[Array[Any]].toSeq) == Seq(Seq(1L), Seq()))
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

  test("row iterator returns null for null cells without consulting the typed getter") {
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
    Mockito.when(rs.getObject(anyInt())).thenReturn(null, Nil: _*)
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
    Mockito.when(rs.getObject(1)).thenReturn(Integer.valueOf(5), Nil: _*)
    Mockito.when(rs.getInt(1)).thenReturn(5)
    val statement = Mockito.mock(classOf[Statement])
    Mockito.when(statement.getResultSet).thenReturn(rs)
    val (iterator, _) = new ServerConnection(Map.empty, true, Some(session))
      .resultSetToIterator(statement)
    assert(iterator.next() == Row(5))
  }
}
