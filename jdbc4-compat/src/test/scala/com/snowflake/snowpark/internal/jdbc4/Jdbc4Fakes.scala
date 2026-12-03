package com.snowflake.snowpark.internal.jdbc4

import java.lang.reflect.{InvocationHandler, Method, Proxy}
import java.sql.{Connection, PreparedStatement, ResultSet, ResultSetMetaData}

import com.snowflake.snowpark.internal.jdbc.FieldMetadata
import net.snowflake.client.api.connection.SnowflakeConnection
import net.snowflake.client.api.resultset.{
  SnowflakeResultSet,
  SnowflakeResultSetMetaData,
  FieldMetadata => DriverFieldMetadata,
  SnowflakeType
}
import net.snowflake.client.api.statement.{SnowflakePreparedStatement, SnowflakeStatement}

import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer

/**
 * Fakes of the JDBC 4.x objects that Jdbc4Session talks to. Each one implements the driver's real
 * public interfaces next to the `java.sql` ones, as the driver's own classes do, and records the
 * calls it gets. Nothing here uses the driver's internal classes.
 */
object Jdbc4Fakes {

  type Call = (String, List[AnyRef])
  type Answer = PartialFunction[Call, AnyRef]

  /** A fake of `interfaces` that answers from `answer`; everything else returns a default. */
  class Fake[T <: AnyRef](val interfaces: Seq[Class[_]], answer: Answer) {
    val calls = new ArrayBuffer[Call]()
    private val handler = new InvocationHandler {
      override def invoke(proxy: AnyRef, method: Method, args: Array[AnyRef]): AnyRef = {
        val arguments = Option(args).map(_.toList).getOrElse(Nil)
        val call = (method.getName, arguments)
        if (answer.isDefinedAt(call)) {
          calls.synchronized(calls += call)
          answer(call)
        } else {
          method.getName match {
            case "toString" => "Fake" + interfaces.map(_.getSimpleName).mkString("[", ",", "]")
            case "hashCode" => Integer.valueOf(System.identityHashCode(proxy))
            case "equals" => java.lang.Boolean.valueOf(proxy eq arguments.head)
            case "unwrap" if interfaces.contains(arguments.head) => proxy
            case "isWrapperFor" => java.lang.Boolean.valueOf(interfaces.contains(arguments.head))
            case "unwrap" =>
              throw new java.sql.SQLException(s"not a wrapper for ${arguments.head}")
            case _ =>
              calls.synchronized(calls += call)
              default(method.getReturnType)
          }
        }
      }
    }
    val instance: T = Proxy
      .newProxyInstance(getClass.getClassLoader, interfaces.toArray, handler)
      .asInstanceOf[T]

    def named(name: String): List[Call] = calls.synchronized(calls.filter(_._1 == name).toList)
  }

  private def default(returnType: Class[_]): AnyRef =
    if (returnType == java.lang.Boolean.TYPE) java.lang.Boolean.FALSE
    else if (returnType == java.lang.Integer.TYPE) Integer.valueOf(0)
    else if (returnType == java.lang.Long.TYPE) java.lang.Long.valueOf(0L)
    else null

  def fake[T <: AnyRef](interfaces: Class[_]*)(answer: Answer = PartialFunction.empty): Fake[T] =
    new Fake[T](interfaces, answer)

  /** A connection that is the driver's `SnowflakeConnection` as well. */
  def driverConnection(answer: Answer = PartialFunction.empty): Fake[Connection] =
    fake[Connection](classOf[Connection], classOf[SnowflakeConnection])(answer)

  /** A connection like a pool's wrapper: it is not the driver's, but unwraps to it. */
  def wrappingConnection(driver: AnyRef): Fake[Connection] =
    fake[Connection](classOf[Connection]) {
      case ("unwrap", List(c)) if c == classOf[SnowflakeConnection] => driver
      case ("isWrapperFor", List(c)) if c == classOf[SnowflakeConnection] =>
        java.lang.Boolean.TRUE
    }

  def driverStatement(answer: Answer = PartialFunction.empty): Fake[PreparedStatement] =
    fake[PreparedStatement](
      classOf[PreparedStatement],
      classOf[SnowflakePreparedStatement],
      classOf[SnowflakeStatement])(answer)

  def driverResultSet(answer: Answer = PartialFunction.empty): Fake[ResultSet] =
    fake[ResultSet](classOf[ResultSet], classOf[SnowflakeResultSet])(answer)

  def driverMetaData(answer: Answer = PartialFunction.empty): Fake[ResultSetMetaData] =
    fake[ResultSetMetaData](classOf[ResultSetMetaData], classOf[SnowflakeResultSetMetaData])(answer)

  /**
   * The driver's field metadata for `field`. The driver reports no name for the key and value of a
   * MAP and for the element of an ARRAY (null), which is what `name == ""` stands for here.
   */
  class DriverField(f: FieldMetadata) extends DriverFieldMetadata {
    override def getName: String = if (f.name == "") null else f.name
    override def getTypeName: String = f.typeName
    override def getType: Int = f.sqlType
    override def isNullable: Boolean = f.nullable
    override def getByteLength: Int = 0
    override def getPrecision: Int = f.precision
    override def getScale: Int = f.scale
    override def isFixed: Boolean = false
    override def getBase: SnowflakeType = null
    override def getFields: java.util.List[DriverFieldMetadata] = driverFields(f.fields)
  }

  def driverFields(fields: Seq[FieldMetadata]): java.util.List[DriverFieldMetadata] =
    fields.map(f => new DriverField(f): DriverFieldMetadata).asJava

  /** The driver's column metadata of a single column called `c`, whose type is `column`. */
  def columnMetaData(column: FieldMetadata): Fake[ResultSetMetaData] =
    driverMetaData {
      case ("getColumnName", List(i)) if i == Integer.valueOf(1) => "c"
      case ("getColumnTypeName", List(i)) if i == Integer.valueOf(1) => column.typeName
      case ("getColumnType", List(i)) if i == Integer.valueOf(1) =>
        Integer.valueOf(column.sqlType)
      case ("getColumnFields", List(i)) if i == Integer.valueOf(1) =>
        driverFields(column.fields)
    }

  /** A result set of the column `column` whose structured value is `value`. */
  def structuredResultSet(
      column: FieldMetadata,
      value: AnyRef): (Fake[ResultSet], Fake[ResultSetMetaData]) = {
    val meta = columnMetaData(column)
    val rs = driverResultSet {
      case ("getMetaData", Nil) => meta.instance
      case ("getStructuredValue", List(i)) if i == Integer.valueOf(1) => value
    }
    (rs, meta)
  }
}
