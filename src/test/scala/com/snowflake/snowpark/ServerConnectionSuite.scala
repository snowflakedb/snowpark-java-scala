package com.snowflake.snowpark

import com.snowflake.snowpark.internal.ServerConnection
import com.snowflake.snowpark.internal.analyzer._
import com.snowflake.snowpark.internal.jdbc.{QueryStatus, SnowflakeSession}
import com.snowflake.snowpark.types._
import net.snowflake.client.jdbc.{SnowflakeResultSet, SnowflakeSQLException, SnowflakeStatement}
import org.mockito.ArgumentMatchers.anyString
import org.mockito.Mockito.{mock, never, times, verify, when}

import java.sql.{Connection, ResultSet, ResultSetMetaData, SQLException, Statement}
import scala.collection.mutable.{ArrayBuffer, HashMap}

class ServerConnectionSuite extends SNTestBase {

  test("Confirm: JDBC Statement.getResultSet() can get the expected ResultSet") {
    val statement = session.conn.connection.createStatement()
    val rs = statement.executeQuery("select 123")
    assert(rs.eq(statement.getResultSet))
    rs.next()
    assert(rs.getInt(1) == 123)
  }

  test("Confirm: JDBC Statement.close() can close the ResultSet") {
    val statement = session.conn.connection.createStatement()
    val rs = statement.executeQuery("select 123")
    statement.close()
    val ex = intercept[SnowflakeSQLException] {
      rs.next()
      rs.getInt(1)
    }
    assert(ex.getMessage.contains("Result set has been closed."))
  }

  test("test ServerConnection.waitForQueryDone(queryID)") {
    val statement = session.conn.connection.createStatement()
    try {
      // positive test
      var queryID = statement
        .asInstanceOf[SnowflakeStatement]
        .executeAsyncQuery("select SYSTEM$WAIT(2)")
        .asInstanceOf[SnowflakeResultSet]
        .getQueryID
      assert(!session.conn.waitForQueryDone(queryID, 100).isStillRunning)

      // Negative tests
      queryID = statement
        .asInstanceOf[SnowflakeStatement]
        .executeAsyncQuery("select SYSTEM$WAIT(100)")
        .asInstanceOf[SnowflakeResultSet]
        .getQueryID
      val ex1 = intercept[SnowparkClientException] {
        session.conn.waitForQueryDone(queryID, 20)
      }
      assert(
        ex1.errorCode.equals("0318") &&
          ex1.message.contains("The function call has been running for 19 seconds"))
    } finally {
      session.cancelAll()
      statement.close()
    }
  }

  test("test ServerConnection.executeAsync(plan) negative") {
    val df1 = session.sql("show tables").select("\"name\"")
    val ex1 = intercept[SnowparkClientException] {
      session.conn.executeAsync(df1.snowflakePlan)
    }
    assert(ex1.errorCode.equals("0317") && ex1.getMessage.contains("show tables"))

    val largeData = for (i <- 0 to 1024) yield Row(i)
    val df2 = session.createDataFrame(largeData, StructType(Seq(StructField("ID", LongType))))
    val ex2 = intercept[SnowparkClientException] {
      session.conn.executeAsync(df2.snowflakePlan)
    }
    assert(ex2.errorCode.equals("0317") && ex2.getMessage.contains("INSERT  INTO"))
  }

  test("test ServerConnection.executeAsync(plan) and getAsyncResult() positive") {
    // one query
    var plan = session.range(100).snowflakePlan
    var asyncJob = session.conn.executeAsync(plan)
    var iterator = session.conn.getAsyncResult(asyncJob.getQueryId(), Int.MaxValue, Some(plan))._1
    var rows = iterator.toSeq
    assert(rows.size == 100 && rows.head.getLong(0) == 0 && rows.last.getLong(0) == 99)

    // multiple queries
    val tableName = randomName()
    val queries = Seq(
      s"create or replace temporary table $tableName (c1 int, c2 string)",
      s"insert into $tableName values (1, 'abc'), (123, 'dfdffdfdf')",
      "select SYSTEM$WAIT(2)",
      s"select max(c1) from $tableName").map(Query(_))
    val attrs = Seq(Attribute("C1", LongType))
    plan = new SnowflakePlan(
      queries,
      schemaValueStatement(attrs),
      Seq(Query(s"drop table if exists $tableName", true)),
      session,
      None,
      supportAsyncMode = true)
    asyncJob = session.conn.executeAsync(plan)
    iterator = session.conn.getAsyncResult(asyncJob.getQueryId(), Int.MaxValue, Some(plan))._1
    rows = iterator.toSeq
    assert(rows.size == 1 && rows.head.getLong(0) == 123)
  }

  test("test ServerConnection.executeAsync(plan) and getAsyncResult() negative") {
    // one query
    var plan = session.sql(s"select to_number('not_a_number') as C1").snowflakePlan
    var asyncJob = session.conn.executeAsync(plan)
    val ex1 = intercept[SnowflakeSQLException] {
      session.conn.getAsyncResult(asyncJob.getQueryId(), Int.MaxValue, Some(plan))._1
    }
    assert(ex1.getMessage.contains("Numeric value 'not_a_number' is not recognized"))

    // multiple queries
    val tableName = randomName()
    val attrs = Seq(Attribute("C1", LongType))
    val queries2 = Seq(
      s"create or replace temporary table $tableName (c1 int, c2 string)",
      s"insert into $tableName values (1, 'abc'), (123, 'dfdffdfdf')",
      "select SYSTEM$WAIT(2)",
      s"select to_number('not_a_number') as C1").map(Query(_))
    plan = new SnowflakePlan(
      queries2,
      schemaValueStatement(attrs),
      Seq(Query(s"drop table if exists $tableName", true)),
      session,
      None,
      supportAsyncMode = true)
    asyncJob = session.conn.executeAsync(plan)
    val ex2 = intercept[SnowflakeSQLException] {
      session.conn.getAsyncResult(asyncJob.getQueryId(), Int.MaxValue, Some(plan))._1
    }
    assert(ex2.getMessage.contains("Numeric value 'not_a_number' is not recognized"))
    assert(ex2.getMessage.contains("Uncaught Execution of multiple statements failed on statement"))
  }

  // A post action that records every attempt to run it and optionally fails.
  private class RecordingPostAction(
      name: String,
      attempts: ArrayBuffer[String],
      failure: Option[Exception] = None)
      extends Query(s"drop table if exists $name", s"place_holder_$name", true, Seq.empty) {
    override def runQuery(
        conn: ServerConnection,
        placeholders: HashMap[String, String],
        statementParameters: Map[String, Any]): String = {
      attempts += name
      failure.foreach(e => throw e)
      name
    }
  }

  // getAsyncResult() is exercised against a mocked JDBC connection, so these tests do not
  // issue any query to the server.
  private class AsyncResultFixture(
      postActions: Seq[Query],
      resultScanFailure: Option[SQLException] = None) {
    private val queryId = "async_query_id"
    val statement: Statement = mock(classOf[Statement])
    val conn: ServerConnection = {
      val sfSession = mock(classOf[SnowflakeSession])
      // a stored procedure session does not read the query tag from the server
      when(sfSession.isStoredProcedure).thenReturn(true)
      when(sfSession.getQueryStatus(queryId)).thenReturn(QueryStatus("SUCCESS", false))
      when(sfSession.getChildQueryIds(queryId)).thenReturn(Seq("child_query_id"))
      val jdbcConn = mock(classOf[Connection])
      when(jdbcConn.isClosed).thenReturn(false)
      when(jdbcConn.createStatement()).thenReturn(statement)
      when(sfSession.getConnection).thenReturn(jdbcConn)
      resultScanFailure.foreach(e => when(statement.executeQuery(anyString())).thenThrow(e))
      val resultSetMeta = mock(classOf[ResultSetMetaData])
      when(resultSetMeta.getColumnCount).thenReturn(0)
      val resultSet = mock(classOf[ResultSet])
      when(resultSet.getMetaData).thenReturn(resultSetMeta)
      // one (empty) row, so the iterator keeps the statement open until it is consumed
      when(resultSet.next()).thenReturn(true, false)
      when(statement.getResultSet).thenReturn(resultSet)
      new ServerConnection(Map.empty, isScalaAPI = true, Some(sfSession))
    }

    val plan: SnowflakePlan = {
      val mockSession = mock(classOf[Session])
      when(mockSession.isLazyAnalysis).thenReturn(true)
      when(mockSession.conn).thenReturn(conn)
      new SnowflakePlan(
        Seq(Query("select 1")),
        "select 1",
        postActions,
        mockSession,
        None,
        supportAsyncMode = true)
    }

    def getAsyncResult(): (Iterator[Row], StructType) =
      conn.getAsyncResult(queryId, Int.MaxValue, Some(plan))
  }

  test("ServerConnection.getAsyncResult() runs all post actions in order on success") {
    val attempts = ArrayBuffer.empty[String]
    val fixture = new AsyncResultFixture(
      Seq(
        new RecordingPostAction("first", attempts),
        new RecordingPostAction("second", attempts),
        new RecordingPostAction("third", attempts)))

    val (iterator, schema) = fixture.getAsyncResult()

    assert(attempts == Seq("first", "second", "third"))
    assert(schema.isEmpty)
    // the statement backs the returned iterator, so it must stay open on success
    assert(iterator.hasNext)
    verify(fixture.statement, never()).close()
  }

  test("ServerConnection.getAsyncResult() attempts later post actions after one fails") {
    val attempts = ArrayBuffer.empty[String]
    val failure = new SQLException("failed to drop first")
    val fixture = new AsyncResultFixture(
      Seq(
        new RecordingPostAction("first", attempts, Some(failure)),
        new RecordingPostAction("second", attempts),
        new RecordingPostAction("third", attempts)))

    val ex = intercept[SQLException] {
      fixture.getAsyncResult()
    }

    // every post action is attempted, and the first failure is the one reported
    assert(attempts == Seq("first", "second", "third"))
    assert(ex.eq(failure))
    assert(ex.getSuppressed.isEmpty)
    // no result is returned, so the statement is closed
    verify(fixture.statement, times(1)).close()
  }

  test("ServerConnection.getAsyncResult() suppresses later post action failures") {
    val attempts = ArrayBuffer.empty[String]
    val failure1 = new SQLException("failed to drop first")
    val failure3 = new IllegalStateException("failed to drop third")
    val fixture = new AsyncResultFixture(
      Seq(
        new RecordingPostAction("first", attempts, Some(failure1)),
        new RecordingPostAction("second", attempts),
        new RecordingPostAction("third", attempts, Some(failure3)),
        new RecordingPostAction("fourth", attempts)))

    val ex = intercept[SQLException] {
      fixture.getAsyncResult()
    }

    assert(attempts == Seq("first", "second", "third", "fourth"))
    assert(ex.eq(failure1))
    assert(ex.getSuppressed.toSeq == Seq(failure3))
    verify(fixture.statement, times(1)).close()
  }

  test("ServerConnection.getAsyncResult() does not run post actions if the result scan fails") {
    val attempts = ArrayBuffer.empty[String]
    val scanFailure = new SQLException("failed to scan result")
    val fixture = new AsyncResultFixture(
      Seq(new RecordingPostAction("first", attempts), new RecordingPostAction("second", attempts)),
      Some(scanFailure))

    val ex = intercept[SQLException] {
      fixture.getAsyncResult()
    }

    assert(ex.eq(scanFailure))
    assert(attempts.isEmpty)
    verify(fixture.statement, times(1)).close()
  }

  test("ServerConnection.getStatementParameters()") {
    val parameters1 = session.conn.getStatementParameters()
    assert(parameters1.size == 1 && parameters1.contains("QUERY_TAG"))

    val parameters2 = session.conn.getStatementParameters(true)
    assert(
      parameters2.size == 2 && parameters2.contains("QUERY_TAG") && parameters2.contains(
        "SNOWPARK_SKIP_TXN_COMMIT_IN_DDL"))

    try {
      session.setQueryTag("test_tag_123")
      assert(session.conn.getStatementParameters().isEmpty)
      val parameters3 = session.conn.getStatementParameters(true)
      assert(parameters3.size == 1 && parameters3.contains("SNOWPARK_SKIP_TXN_COMMIT_IN_DDL"))
    } finally {
      session.unsetQueryTag()
    }
  }

  test("ServerConnection with binding parameters") {
    val sql = "select * from values (?),(?),(?)"
    val params = Seq(1, 2, 3)

    val statement = session.conn.connection.prepareStatement(sql)
    params.zipWithIndex.foreach { case (p, i) =>
      statement.setObject(i + 1, p)
    }

    val rs = statement.executeQuery()
    assert(rs.eq(statement.getResultSet))
    rs.next()
    assert(rs.getInt(1) == 1)
    rs.next()
    assert(rs.getInt(1) == 2)
    rs.next()
    assert(rs.getInt(1) == 3)

    // Test multi-statement with binding parameters not supported.implicit class
    val tableName = randomName()
    val queries = Seq(
      Query(s"create or replace temporary table $tableName (c1 int, c2 string)"),
      Query(
        s"insert into $tableName values (?, ?), (?, ?)",
        false,
        Seq(1, "abc", 123, "dfdffdfdf")),
      Query("select SYSTEM$WAIT(?)", false, Seq(2)),
      Query(s"select max(c1) from $tableName"))
    val plan = new SnowflakePlan(
      queries,
      schemaValueStatement(Seq(Attribute("C1", LongType))),
      Seq(Query(s"drop table if exists $tableName", true)),
      session,
      None,
      supportAsyncMode = true)

    assertThrows[SnowparkClientException] {
      session.conn.executeAsync(plan)
    }
  }
}
