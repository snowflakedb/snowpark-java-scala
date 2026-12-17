package com.snowflake.snowpark.internal.jdbc4

import java.sql.SQLException

import com.snowflake.snowpark.internal.jdbc4.Jdbc4Fakes._
import net.snowflake.client.api.exception.SnowflakeSQLException
import org.scalatest.funsuite.AnyFunSuite

// Jdbc4Session matches the driver's SnowflakeReauthenticationRequest by class name in the
// exception's class hierarchy (see Jdbc4Session.isReauthenticationRequest), as Jdbc3Session matches
// it by type. This is the only place in Snowpark that mentions the internal class by type, and it
// does so in a test only: the production code compiles against, and links to, the public API.
class Jdbc4ReauthenticationSuite extends AnyFunSuite {
  import net.snowflake.client.internal.jdbc.SnowflakeReauthenticationRequest

  private class Deeper(queryId: String, reason: String, state: String, code: Int)
      extends SnowflakeReauthenticationRequest(queryId, reason, state, code)
  private class Deepest(queryId: String, reason: String, state: String, code: Int)
      extends Deeper(queryId, reason, state, code)

  private val session = Jdbc4Session.forStoredProcedure(driverConnection().instance)

  // The driver's own code for an expired session; the type, not this code, is what is matched.
  private val SessionExpired = 390112

  test("the name Jdbc4Session matches is the real driver class, a SnowflakeSQLException") {
    assert(
      classOf[SnowflakeReauthenticationRequest].getName ==
        Jdbc4Session.ReauthenticationRequestClassName)
    assert(
      classOf[SnowflakeSQLException].isAssignableFrom(classOf[SnowflakeReauthenticationRequest]))
  }

  test("the driver's SnowflakeReauthenticationRequest is a reauthentication request") {
    val real = new SnowflakeReauthenticationRequest("qid", "expired", "08001", SessionExpired)
    assert(session.isSnowflakeError(real))
    assert(session.isReauthenticationRequest(real))
  }

  test("a subclass of SnowflakeReauthenticationRequest is a reauthentication request") {
    val sub = new SnowflakeReauthenticationRequest("qid", "expired", "08001", SessionExpired) {}
    assert(session.isReauthenticationRequest(sub))
    // and a subclass of a subclass
    val deeper = new Deeper("qid", "expired", "08001", 1)
    assert(session.isReauthenticationRequest(deeper))
    assert(session.isReauthenticationRequest(new Deepest("qid", "expired", "08001", 1)))
  }

  test("a request keeps matching whatever vendor code it carries") {
    assert(
      session.isReauthenticationRequest(
        new SnowflakeReauthenticationRequest("qid", "other", "42000", 2003)))
  }

  test("a plain SnowflakeSQLException is not, even with the same vendor code") {
    assert(
      !session.isReauthenticationRequest(new SnowflakeSQLException("x", "08001", SessionExpired)))
    assert(
      !session.isReauthenticationRequest(
        new SnowflakeSQLException("qid", "expired", "08001", SessionExpired)))
    assert(!session.isReauthenticationRequest(new SnowflakeSQLException("x", "42000", 2003)))
    assert(!session.isReauthenticationRequest(new SnowflakeSQLException("expired")))
  }

  test("an unrelated SnowflakeSQLException subclass with the same code is not a request") {
    val expired = new SnowflakeSQLException("expired", "08001", SessionExpired) {}
    assert(session.isSnowflakeError(expired))
    assert(!session.isReauthenticationRequest(expired))
  }

  test("only Snowflake exceptions can be reauthentication requests") {
    assert(!session.isReauthenticationRequest(new SQLException("plain", "08001", SessionExpired)))
    assert(!session.isReauthenticationRequest(new RuntimeException("other")))
    assert(!session.isReauthenticationRequest(null))
  }
}
