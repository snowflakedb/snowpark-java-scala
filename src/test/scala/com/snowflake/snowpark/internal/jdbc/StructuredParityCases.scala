package com.snowflake.snowpark.internal.jdbc

import java.sql.{ResultSet, ResultSetMetaData}

import com.snowflake.snowpark.SnowflakeObject
import com.snowflake.snowpark.internal.SnowflakeResultSetExt

import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer

/**
 * Structured columns that must reach Snowpark as the same values whichever driver and session
 * produced them. The Jdbc3Session suite and the Jdbc4Session suite (in the jdbc4Compat project,
 * which compiles this file as well) each feed every case through their own session, from their own
 * driver's representation of the value, and compare the result with `expected`.
 *
 * A case has three parts:
 *   - `column`: the column's declared type. An unnamed field (an array element or a map key or
 *     value) is called "": JDBC 3.x reports an empty name and JDBC 4.x null, and both are accepted.
 *   - `sessionValue`: the JDK value that [[SnowflakeSession.getStructuredObject]] returns for the
 *     column, which is what JDBC 4.x's `getStructuredValue` documents and what Jdbc3Session
 *     converts the JDBC 3.x value to.
 *   - `expected`: what Snowpark makes of it, in the shape described by [[normalize]].
 */
object StructuredParityCases {

  case class ParityCase(name: String, column: FieldMetadata, sessionValue: AnyRef, expected: Any)

  // ---- column types ----

  def bigint(name: String = ""): FieldMetadata =
    FieldMetadata(name, "NUMBER", java.sql.Types.BIGINT, precision = 38)

  def decimal(precision: Int, scale: Int, name: String = ""): FieldMetadata =
    FieldMetadata(name, "NUMBER", java.sql.Types.DECIMAL, precision = precision, scale = scale)

  def varchar(name: String = ""): FieldMetadata =
    FieldMetadata(name, "VARCHAR", java.sql.Types.VARCHAR)

  def boolean(name: String = ""): FieldMetadata =
    FieldMetadata(name, "BOOLEAN", java.sql.Types.BOOLEAN)

  def array(element: FieldMetadata, name: String = ""): FieldMetadata =
    FieldMetadata(name, "ARRAY", java.sql.Types.ARRAY, fields = List(element))

  def map(key: FieldMetadata, value: FieldMetadata): FieldMetadata =
    FieldMetadata("", "OBJECT", java.sql.Types.STRUCT, fields = List(key, value))

  def obj(fields: FieldMetadata*): FieldMetadata =
    FieldMetadata("", "OBJECT", java.sql.Types.STRUCT, fields = fields.toList)

  // ---- session values ----

  def jlist(values: Any*): java.util.List[AnyRef] =
    new java.util.ArrayList[AnyRef](values.map(_.asInstanceOf[AnyRef]).asJava)

  def jmap(entries: (Any, Any)*): java.util.Map[AnyRef, AnyRef] = {
    val m = new java.util.LinkedHashMap[AnyRef, AnyRef]()
    entries.foreach { case (k, v) => m.put(k.asInstanceOf[AnyRef], v.asInstanceOf[AnyRef]) }
    m
  }

  // ---- the cases ----

  val cases: Seq[ParityCase] = Seq(
    ParityCase(
      "ARRAY of numbers with a null",
      array(bigint()),
      jlist(1L, null, 3L),
      ArrayBuffer[Any](1L, null, 3L)),
    ParityCase("ARRAY of strings", array(varchar()), jlist("a", "b"), ArrayBuffer[Any]("a", "b")),
    ParityCase(
      "ARRAY of decimals",
      array(decimal(10, 2)),
      jlist(new java.math.BigDecimal("1.50")),
      ArrayBuffer[Any](new java.math.BigDecimal("1.50"))),
    ParityCase("empty ARRAY", array(bigint()), jlist(), ArrayBuffer[Any]()),
    ParityCase(
      "ARRAY of ARRAYs: the nested arrays are Arrays",
      array(array(bigint())),
      jlist(jlist(1L), jlist()),
      ArrayBuffer[Any](Array[Any](1L), Array[Any]())),
    ParityCase(
      "MAP from strings to numbers",
      map(varchar(), bigint()),
      jmap("a" -> 1L, "b" -> 2L),
      Map[Any, Any]("a" -> 1L, "b" -> 2L)),
    ParityCase(
      "MAP from numbers to strings",
      map(bigint(), varchar()),
      jmap(1L -> "x", 2L -> null),
      Map[Any, Any](1L -> "x", 2L -> null)),
    ParityCase(
      "MAP from strings to ARRAYs",
      map(varchar(), array(bigint())),
      jmap("k" -> jlist(1L, 2L)),
      Map[Any, Any]("k" -> Array[Any](1L, 2L))),
    ParityCase(
      "OBJECT fields are matched by name, whatever the order of the values",
      obj(bigint("a"), varchar("b"), array(bigint(), "c")),
      jmap("c" -> jlist(7L), "b" -> "s", "a" -> 1L),
      Map[String, Any]("a" -> 1L, "b" -> "s", "c" -> Array[Any](7L))),
    ParityCase(
      "OBJECT with a null and a missing field",
      obj(bigint("a"), varchar("b"), boolean("c")),
      jmap("a" -> null, "c" -> true),
      Map[String, Any]("a" -> null, "b" -> null, "c" -> true)),
    ParityCase(
      "ARRAY of OBJECTs",
      array(obj(varchar("k"), boolean("v"))),
      jlist(jmap("v" -> true, "k" -> "a")),
      ArrayBuffer[Any](Map[String, Any]("k" -> "a", "v" -> true))),
    ParityCase(
      "OBJECT with a MAP and an ARRAY",
      obj(map(varchar(), bigint()).copy(name = "m"), array(varchar(), "l")),
      jmap("l" -> jlist("x"), "m" -> jmap("k" -> 5L)),
      Map[String, Any]("m" -> Map[Any, Any]("k" -> 5L), "l" -> Array[Any]("x"))))

  // ---- comparing results ----

  /**
   * Reduces a Snowpark value to a comparable one that keeps what matters to users: the shape of
   * every array (`ArrayBuffer` or `Array`), maps as maps, and an OBJECT's `Row` as the map of its
   * fields by name. Values that are not structured stay as they are.
   */
  def normalize(value: Any): Any = value match {
    case null => null
    case buffer: ArrayBuffer[_] => ("buffer", buffer.map(normalize).toList)
    case array: Array[_] => ("array", array.map(normalize).toList)
    case o: SnowflakeObject => o.map.map { case (k, v) => k -> normalize(v) }
    case m: scala.collection.Map[_, _] => m.map { case (k, v) => normalize(k) -> normalize(v) }
    case other => other
  }

  /** The case's expected value, in the same form as [[normalize]]. */
  def expectedOf(c: ParityCase): Any = normalize(c.expected)

  /**
   * The fields as they must come back from `getColumnFields`, whether unnamed ones are null or "".
   */
  def canonical(fields: Seq[FieldMetadata]): List[FieldMetadata] =
    fields.map { f =>
      f.copy(name = Option(f.name).getOrElse(""), fields = canonical(f.fields))
    }.toList

  /** What Snowpark makes of column 1 of `resultSet`, read through `session`. */
  def readColumn(session: SnowflakeSession, resultSet: ResultSet): Any =
    normalize(new SnowflakeResultSetExt(resultSet, session).getObject(1))

  /** The column's metadata as `session` reports it, with unnamed fields called "". */
  def readFields(session: SnowflakeSession, meta: ResultSetMetaData): List[FieldMetadata] =
    canonical(session.getColumnFields(meta, 1))
}
