package com.snowflake.snowpark.internal

/**
 * Keeps the existing version helper available without loading a JDBC 3.x class on JDBC 4.x. The
 * JDBC 3.x connection handler itself lives in the jdbc3 package.
 */
object SnowparkSFConnectionHandler {
  def extractValidVersionNumber(version: String): String =
    Utils.extractValidVersionNumber(version)
}
