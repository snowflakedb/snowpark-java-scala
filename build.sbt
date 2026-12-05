import scala.util.Properties
import java.time.Year
import NativePackagerHelper._

lazy val isFipsRelease = {
  val result = sys.env.getOrElse("SNOWPARK_FIPS", "false").toBoolean
  // scalastyle:off println
  println(s"FIPS Build: $result")
  // scalastyle:on println
  result
}
lazy val includeFatJarsAndBundles = {
  // When the PUBLISH environment variable is true, we assume the caller is publishing to Maven,
  // in which case we do not want to include fat JAR, ZIP, or Tarball bundle artifacts.
  val result = !sys.env.getOrElse("PUBLISH", "false").toBoolean
  // scalastyle:off println
  println(s"Including Fat JARs and Bundles in published artifacts: $result")
  // scalastyle:on println
  result
}
def isFatJarOrBundle(c: String): Boolean =
  c.contains("with-dependencies") || c.contains("fat-test") || c.contains("bundle")

lazy val snowparkName = s"snowpark${if (isFipsRelease) "-fips" else ""}"
lazy val jdbcName = s"snowflake-jdbc${if (isFipsRelease) "-fips" else ""}"
lazy val snowparkVersion = "1.22.0-SNAPSHOT"

lazy val Javadoc = config("genjavadoc") extend Compile

lazy val javadocSettings = inConfig(Javadoc)(Defaults.configSettings) ++ Seq(
  addCompilerPlugin(
    "com.typesafe.genjavadoc" %% "genjavadoc-plugin" % "0.19" cross CrossVersion.full),
  scalacOptions += s"-P:genjavadoc:out=${target.value}/javaDoc",
  Javadoc / apiURL := Some(
    url("https://docs.snowflake.com/developer-guide/snowpark/reference/java/index.html")),
  Javadoc / sources := (Compile / sources).value.filter(s =>
    s.getName.endsWith(".java") &&
      !(s.getParent.contains("internal") || s.getParent.contains("Internal"))),
  Javadoc / javacOptions := Seq(
    "--allow-script-in-comments",
    "-use",
    "-windowtitle",
    s"Snowpark Java API Reference $snowparkVersion",
    "-doctitle",
    s"Snowpark Java API Reference $snowparkVersion",
    "-header",
    s"""<div style="margin-top: 14px"><strong>
                  |  Snowpark Java API Reference $snowparkVersion <br/>
                  |  <a style="text-transform: none" href="https://docs.snowflake.com/en/developer-guide/snowpark/java/index.html" target="_top">[Snowpark Developer Guide for Java]</a>
                  |</strong></div>""".stripMargin,
    "-bottom",
    s"""&#169; ${Year.now.getValue} Snowflake Inc. All Rights Reserved
                   |<!-- Google Analytics Code -->
                   |<script>
                   |  (function(i,s,o,g,r,a,m){i['GoogleAnalyticsObject']=r;i[r]=i[r]||function(){
                   |  (i[r].q=i[r].q||[]).push(arguments)},i[r].l=1*new Date();a=s.createElement(o),
                   |  m=s.getElementsByTagName(o)[0];a.async=1;a.src=g;m.parentNode.insertBefore(a,m)
                   |  })(window,document,'script','//www.google-analytics.com/analytics.js','ga');
                   |
                   |  ga('create', 'UA-48785629-1', 'auto');
                   |  ga('send', 'pageview');
                   |</script>
                   |
                   |<!-- Global site tag (gtag.js) - Google Analytics -->
                   |<script async src="https://www.googletagmanager.com/gtag/js?id=G-00K70YK8HQ"></script>
                   |<script>
                   |  window.dataLayer = window.dataLayer || [];
                   |  function gtag(){dataLayer.push(arguments);}
                   |  gtag('js', new Date());
                   |  gtag('config', 'G-00K70YK8HQ');
                   |</script>
                   |
                   |<script>
                   |if (typeof useModuleDirectories !== 'undefined') {
                   |  useModuleDirectories = false;
                   |}
                   |</script>""".stripMargin),
  Javadoc / packageDoc / artifactName := ((sv, mod, art) =>
    "" + mod.name + "_" + sv.binary + "-" + mod.revision + "-javadoc.jar"))

// ---------------------------------------------------------------------------------------------
// JDBC driver versions
//
// `jdbcVersionExact` is the ONLY hand-edited production JDBC version. It is a JDBC 4.x release with
// the public APIs that Jdbc4Session uses (SnowflakeResultSet.getStructuredValue,
// SnowflakeSQLException.isReauthenticationRequired and the internalApplicationName /
// internalApplicationVersion connection properties: 4.4.2 or later). It selects the driver for
//   * the published Snowpark POM (the one and only net.snowflake:snowflake-jdbc dependency),
//   * the regular Java/Scala client distribution (the bundle's lib/ directory),
//   * the compile classpath of Jdbc4Session, which is compiled against the driver's public
//     net.snowflake.client.api package, and
//   * the Java stored-procedure exact runtime (via the exact-runtime metadata resource below).
// Fat jars never contain the driver.
//
// The default build therefore needs `jdbcVersionExact` to be published. Until then, validate with a
// locally built driver: for local pre-release validation ONLY (e.g. a locally built
// 4.4.2-SNAPSHOT), pass explicit system properties to sbt, with an isolated repository
// (scripts/install-local-jdbc.sh), after `sbt clean jdbc4Compat/clean`:
// sbt -Dsnowpark.jdbcVersionExact=4.4.2-SNAPSHOT -Dmaven.repo.local=DIR ...
// No environment variable is read, a non-default value is announced loudly, and publishing with
// an override fails. Do not change the literal default for validation.
//
// `jdbcVersion` (JDBC 3.27.1) is a build/legacy-compatibility dependency only: Jdbc3Session is
// compiled against it, and the root project's tests run on it. Snowpark falls back to Jdbc3Session
// when the JDBC 4.x API is not on the runtime class path (clients on JDBC 3.x, legacy stored
// procedures). It is held in the hidden `jdbc3-legacy` configuration, so it is NOT in the published
// POM, the distribution, or any production runtime classpath; JDBC 3.x and 4.x must never share a
// runtime classpath. They share exactly one class name (net.snowflake.client.jdbc.SnowflakeDriver),
// which Snowpark does not use, so both can be on the compile classpath. Neither driver's classes
// are linked until Snowpark selects the matching session (see SnowflakeSessions).
// 3.27.0+ is required for native INTERVAL -> java.time.Duration / Period ResultSet reads.
// TODO: Retire this dependency, Jdbc3Session and the legacy stored-procedure entry point after all
// supported runtimes use JDBC 4.x.
// ---------------------------------------------------------------------------------------------
val jdbcVersionExactOverrideProperty = "snowpark.jdbcVersionExact"
val jdbcVersionExact = sys.props.getOrElse(jdbcVersionExactOverrideProperty, "4.4.2")
val jdbcVersionExactIsOverridden = sys.props.contains(jdbcVersionExactOverrideProperty)
val jdbcVersion = "3.27.1"
// A pre-release override is resolved ONLY from an isolated local Maven repository that the caller
// names explicitly with -Dmaven.repo.local=DIR. DIR must contain the JDBC jar together with JDBC's
// public_pom.xml (see scripts/install-local-jdbc.sh). The default ~/.m2 is rejected: it holds the
// build POM, which pulls internal transitive jars and changes Snowpark's dependency versions. Run
// `sbt clean jdbc4Compat/clean` whenever the override or DIR changes, so neither project can reuse
// a stale update cache.
lazy val localJdbcResolvers: Seq[Resolver] =
  if (jdbcVersionExactIsOverridden) {
    val repo = sys.props
      .get("maven.repo.local")
      .map(file)
      .getOrElse(
        sys.error(
          s"-D$jdbcVersionExactOverrideProperty requires -Dmaven.repo.local=DIR, an isolated " +
            "repository made with scripts/install-local-jdbc.sh"))
    require(
      repo.getCanonicalFile != (Path.userHome / ".m2" / "repository").getCanonicalFile,
      "-Dmaven.repo.local must be an isolated repository, not ~/.m2/repository")
    Seq(MavenCache("local-jdbc-pre-release", repo))
  } else Nil
val jdbcVersionExactOverrideChecked: Unit = if (jdbcVersionExactIsOverridden) {
  // scalastyle:off println
  println(
    s"WARNING: -D$jdbcVersionExactOverrideProperty=$jdbcVersionExact overrides the production " +
      "JDBC version. This is for local pre-release validation only.")
  // scalastyle:on println
  require(
    !sys.env.getOrElse("PUBLISH", "false").toBoolean,
    s"-D$jdbcVersionExactOverrideProperty must not be set when publishing")
}
val jacksonVersion = "2.18.0"
val openTelemetryVersion = "1.39.0"
val slf4jVersion = "2.0.16"

// Hidden configuration holding the legacy JDBC 3.x driver. It is deliberately not a standard Maven
// scope, so it never reaches the published POM, the distribution, or a production runtime classpath.
lazy val Jdbc3Legacy = config("jdbc3-legacy").hide

lazy val exactJdbcJarName = s"$jdbcName-$jdbcVersionExact.jar"
lazy val legacyJdbcJarName = s"$jdbcName-$jdbcVersion.jar"
def isJdbcDriverJar(f: java.io.File): Boolean =
  f.getName == exactJdbcJarName || f.getName == legacyJdbcJarName

// Exact-runtime metadata, consumed by packaging automation that pairs a Snowpark build with its
// driver. The same content is packaged inside the Snowpark jar.
lazy val exactRuntimeMetadataPath = "META-INF/snowflake/snowpark-exact-runtime.properties"
lazy val exactRuntimeMetadata = taskKey[Seq[(String, String)]](
  "Exact JDBC runtime metadata (JDBC_GAV, JDBC_SHA256, ...) derived from jdbcVersionExact")
lazy val requireNoJdbcOverride =
  taskKey[Unit]("Fails when -Dsnowpark.jdbcVersionExact overrides the production JDBC version")
lazy val printExactRuntimeMetadata =
  taskKey[Unit]("Print the exact-runtime metadata as KEY=VALUE lines")
lazy val exportExactRuntimeMetadata = taskKey[File](
  "Write the exact-runtime metadata to target/exact-runtime/snowpark-exact-runtime.properties")

def sha256Hex(file: File): String = {
  val digest = java.security.MessageDigest.getInstance("SHA-256")
  val in = new java.io.FileInputStream(file)
  try {
    val buf = new Array[Byte](8192)
    var n = in.read(buf)
    while (n >= 0) {
      digest.update(buf, 0, n)
      n = in.read(buf)
    }
  } finally in.close()
  digest.digest().map("%02x".format(_)).mkString
}

def metadataText(entries: Seq[(String, String)]): String =
  entries.map { case (k, v) => s"$k=$v\n" }.mkString

// Compile (and document) against both drivers: Jdbc4Session needs the exact JDBC 4.x driver, which
// the project depends on, and Jdbc3Session needs JDBC 3.x. Neither classpath is ever used to run
// Snowpark: the runtime classpath, the distribution and the POM carry the exact driver only.
lazy val bothJdbcDriversClasspath: Seq[Setting[_]] = Seq(externalDependencyClasspath := {
  val legacy = Classpaths.managedJars(Jdbc3Legacy, classpathTypes.value, update.value)
  externalDependencyClasspath.value ++ legacy
})

// Run the root project's tests on the legacy JDBC 3.x driver instead of the exact one: its suites
// use JDBC 3.x classes, and the JDBC 3.x and 4.x drivers must never share a runtime classpath. The
// exact driver is tested by the jdbc4Compat project.
lazy val legacyJdbcTestClasspath: Seq[Setting[_]] = Seq(externalDependencyClasspath := {
  val legacy = Classpaths.managedJars(Jdbc3Legacy, classpathTypes.value, update.value)
  externalDependencyClasspath.value.filterNot(a => isJdbcDriverJar(a.data)) ++ legacy
})

lazy val root = (project in file("."))
  .enablePlugins(BuildInfoPlugin, UniversalPlugin)
  .configs(Javadoc)
  .settings(javadocSettings: _*)
  .configs(CodeVerificationTests)
  .configs(JavaAPITests)
  .configs(OtherTests)
  .configs(NonparallelTests)
  .configs(UDFTests)
  .configs(UDTFTests)
  .configs(UDAFTests)
  .configs(SprocTests)
  .settings(
    organization := "com.snowflake",
    organizationName := "Snowflake Computing",
    organizationHomepage := Some(url("https://www.snowflake.com/")),
    name := snowparkName,
    version := snowparkVersion,
    description := "Snowflake's DataFrame API",
    // scalastyle:off
    apiURL := Some(url(
      "https://docs.snowflake.com/developer-guide/snowpark/reference/scala/com/snowflake/snowpark/index.html")),
    // scalastyle:on
    startYear := Some(2018),
    licenses := Seq(
      "The Apache Software License, Version 2.0" ->
        url("http://www.apache.org/licenses/LICENSE-2.0.txt")),
    maintainer := "snowflake-java@snowflake.net",
    scmInfo := Some(
      ScmInfo(
        browseUrl = url("https://github.com/snowflakedb/snowpark-java-scala/tree/main"),
        connection = "scm:git:git://github.com/snowflakedb/snowpark-java-scala")),
    homepage := Some(url("https://github.com/snowflakedb/snowpark-java-scala")),
    scalaVersion := sys.props.getOrElse("SCALA_VERSION", default = "2.12.20"),
    crossScalaVersions := Seq("2.12.20", "2.13.16"),
    // Compile to Java 8 bytecode so published artifacts run on JDK 8 through 21+.
    javacOptions ++= Seq("-source", "1.8", "-target", "1.8"),
    ivyConfigurations += Jdbc3Legacy,
    // Only for local pre-release validation of an explicit -Dsnowpark.jdbcVersionExact override.
    resolvers ++= localJdbcResolvers,
    libraryDependencies ++= Seq(
      "com.fasterxml.jackson.core" % "jackson-databind" % jacksonVersion,
      "com.fasterxml.jackson.core" % "jackson-core" % jacksonVersion,
      "com.fasterxml.jackson.core" % "jackson-annotations" % jacksonVersion,
      "com.fasterxml.jackson.module" %% "jackson-module-scala" % jacksonVersion,
      "com.github.vertical-blank" % "sql-formatter" % "1.0.2",
      "commons-codec" % "commons-codec" % "1.15",
      "commons-io" % "commons-io" % "2.14.0",
      "io.opentelemetry" % "opentelemetry-api" % openTelemetryVersion,
      "javax.xml.bind" % "jaxb-api" % "2.3.1",
      // Production driver: published POM, distribution, runtime.
      "net.snowflake" % jdbcName % jdbcVersionExact,
      // Legacy driver: compile/test of the Jdbc3Session fallback only.
      ("net.snowflake" % jdbcName % jdbcVersion) % Jdbc3Legacy,
      "org.scala-lang" % "scala-library" % scalaVersion.value,
      "org.scala-lang" % "scala-compiler" % scalaVersion.value,
      "org.slf4j" % "slf4j-api" % slf4jVersion,
      "org.slf4j" % "slf4j-simple" % slf4jVersion,
      // tests
      "io.opentelemetry" % "opentelemetry-sdk" % openTelemetryVersion % Test,
      "io.opentelemetry" % "opentelemetry-exporters-inmemory" % "0.9.1" % Test,
      "com.github.sbt" % "junit-interface" % "0.13.3" % Test,
      "org.mockito" % "mockito-core" % "2.23.0" % Test,
      "org.scalatest" %% "scalatest" % "3.2.19" % Test),
    inConfig(Compile)(bothJdbcDriversClasspath),
    inConfig(Javadoc)(bothJdbcDriversClasspath),
    inConfig(Test)(legacyJdbcTestClasspath),
    scalafmtOnCompile := true,
    javafmtOnCompile := true,
    Test / testOptions := Seq(Tests.Argument(TestFrameworks.JUnit, "-a", "-v", "-q")),
    // Test Groups
    inConfig(CodeVerificationTests)(Defaults.testTasks),
    CodeVerificationTests / testOptions += Tests.Filter(isCodeVerification),
    inConfig(JavaAPITests)(Defaults.testTasks),
    JavaAPITests / testOptions += Tests.Filter(isJavaAPITests),
    JavaAPITests / parallelExecution := false,
    inConfig(OtherTests)(Defaults.testTasks),
    OtherTests / testOptions += Tests.Filter(isRemainingTest),
    inConfig(NonparallelTests)(Defaults.testTasks),
    NonparallelTests / testOptions += Tests.Filter(isNonparallelTests),
    NonparallelTests / parallelExecution := false,
    inConfig(UDFTests)(Defaults.testTasks),
    UDFTests / testOptions += Tests.Filter(isUDFTests),
    inConfig(UDTFTests)(Defaults.testTasks),
    UDTFTests / testOptions += Tests.Filter(isUDTFTests),
    inConfig(SprocTests)(Defaults.testTasks),
    SprocTests / testOptions += Tests.Filter(isSprocTests),
    inConfig(UDAFTests)(Defaults.testTasks),
    UDAFTests / testOptions += Tests.Filter(isUDAFTests),
    // Build Info
    buildInfoKeys := Seq[BuildInfoKey](name, version, scalaVersion, sbtVersion),
    buildInfoPackage := "com.snowflake.snowpark.internal",
    // doc settings
    Compile / doc / scalacOptions ++= Seq(
      "-doc-title",
      "Snowpark Scala API Reference",
      "-doc-version",
      snowparkVersion,
      "-doc-footer",
      s"© ${Year.now.getValue} Snowflake Inc. All Rights Reserved",
      "-skip-packages",
      "com.snowflake.snowpark_java::com.snowflake.snowpark.internal"),
    Compile / packageDoc / artifact := {
      val base = (Compile / packageDoc / artifact).value
      base.withClassifier(Some("scaladoc"))
    },
    Javadoc / packageDoc / artifact := {
      val base = (Javadoc / packageDoc / artifact).value
      base.withClassifier(Some("javadoc"))
    },
    addArtifact(Javadoc / packageDoc / artifact, Javadoc / packageDoc),

    // Release settings

    // Disable publishing the source files JAR unless publishing to maven.
    Compile / packageSrc / publishArtifact := !includeFatJarsAndBundles,

    // Disable publishing test source files in all scenarios.
    Test / packageSrc / publishArtifact := false,

    // Exact-runtime metadata: the only JDBC version input is jdbcVersionExact. The driver jar is the
    // one sbt resolved for the runtime classpath, so JDBC_SHA256 is that exact artifact's digest.
    exactRuntimeMetadata := {
      val jars = (Runtime / externalDependencyClasspath).value
        .map(_.data)
        .filter(_.getName == exactJdbcJarName)
        .distinct
      require(
        jars.size == 1,
        s"Expected exactly one $exactJdbcJarName on the runtime classpath, found: $jars")
      Seq(
        "JDBC_GAV" -> s"net.snowflake:$jdbcName:$jdbcVersionExact",
        "JDBC_SHA256" -> sha256Hex(jars.head))
    },
    Compile / resourceGenerators += Def.task {
      val f = (Compile / resourceManaged).value / exactRuntimeMetadataPath
      IO.write(f, metadataText(exactRuntimeMetadata.value))
      Seq(f)
    }.taskValue,
    requireNoJdbcOverride := require(
      !jdbcVersionExactIsOverridden,
      s"-D$jdbcVersionExactOverrideProperty must not be set when publishing"),
    printExactRuntimeMetadata := {
      // scalastyle:off println
      exactRuntimeMetadata.value.foreach { case (k, v) => println(s"$k=$v") }
      // scalastyle:on println
    },
    exportExactRuntimeMetadata := {
      val f = target.value / "exact-runtime" / "snowpark-exact-runtime.properties"
      IO.write(f, metadataText(exactRuntimeMetadata.value))
      streams.value.log.info(s"Wrote $f")
      f
    },

    // Fat JAR settings
    assembly / assemblyJarName :=
      s"${snowparkName}_${scalaVersion.value.split("\\.").take(2).mkString(".")}-$snowparkVersion-with-dependencies.jar",
    assembly / assemblyMergeStrategy := {
      // keep the exact-runtime metadata in the fat jar; it describes the driver to pair it with
      case PathList("META-INF", "snowflake", "snowpark-exact-runtime.properties") =>
        MergeStrategy.preferProject
      case PathList("META-INF", xs @ _*) => MergeStrategy.discard
      case _ => MergeStrategy.preferProject
    },
    assembly / assemblyOption ~= { _.withCacheOutput(false) },
    assemblyPackageScala / assembleArtifact := false, // exclude scala libraries
    assembly / assemblyExcludedJars := { // exclude snowflake jdbc (any version) from the fat jar
      val cp = (assembly / fullClasspath).value
      cp filter { a => isJdbcDriverJar(a.data) }
    },
    // Release fat JAR including all dependencies except those excluded above
    assembly / artifact := {
      val base = (Compile / packageBin / artifact).value
      base.withClassifier(Some("with-dependencies"))
    },
    addArtifact(assembly / artifact, assembly),

    // Test fat JAR settings (include test classes and dependencies)
    inConfig(Test)(baseAssemblySettings),
    Test / assembly / assemblyJarName := {
      val scalaBin = scalaVersion.value.split("\\.").take(2).mkString(".")
      s"${snowparkName}_${scalaBin}-${snowparkVersion}-tests-with-dependencies.jar"
    },
    Test / assembly / assemblyMergeStrategy := {
      case PathList("META-INF", xs @ _*) => MergeStrategy.discard
      case _ => MergeStrategy.preferProject
    },
    Test / assembly / assemblyOption ~= { _.withCacheOutput(false) },
    // For Scala 2.12, sbt-assembly's isScalaLibraryFile treats scala-xml as a core
    // Scala library and strips it when assemblyPackageScala is false. For 2.13 this
    // was fixed (scala-xml is no longer part of the 2.13 standard distribution).
    // ScalaTest 3.2.19 needs scala-xml at runtime, so for 2.12 we enable
    // assemblyPackageScala and manually exclude only the core JARs we don't want.
    Test / assemblyPackageScala / assembleArtifact := scalaBinaryVersion.value == "2.12",
    Test / assembly / assemblyExcludedJars := {
      val cp = (Test / assembly / fullClasspath).value
      val baseExcluded = cp filter { a => isJdbcDriverJar(a.data) }
      val scalaCoreExcluded =
        if (scalaBinaryVersion.value == "2.12") {
          val scalaV = scalaVersion.value
          cp filter { att =>
            Set(
              s"scala-library-$scalaV.jar",
              s"scala-reflect-$scalaV.jar",
              s"scala-compiler-$scalaV.jar").contains(att.data.getName)
          }
        } else Nil
      baseExcluded ++ scalaCoreExcluded
    },
    Test / assembly / fullClasspath ++= (Test / fullClasspath).value,
    // Publish the fat test JAR alongside normal artifacts
    Test / assembly / artifact := {
      val base = (Test / packageBin / artifact).value
      base.withName(s"fat-test-$snowparkName").withClassifier(Some("fat-test"))
    },
    addArtifact(Test / assembly / artifact, Test / assembly),

    // Define snowpark client bundles
    Universal / mappings ++= Seq(
      (Compile / packageBin).value -> s"${snowparkName}_${scalaVersion.value.split("\\.").take(2).mkString(".")}-$snowparkVersion.jar",
      assembly.value -> s"${snowparkName}_${scalaVersion.value.split("\\.").take(2).mkString(".")}-$snowparkVersion-with-dependencies.jar",
      file("preview-tarball/preload.scala") -> "preload.scala",
      file("preview-tarball/run.sh") -> "run.sh"),
    // The runtime classpath carries the exact JDBC driver, never the legacy 3.x one.
    Universal / mappings ++= (Runtime / dependencyClasspath).value.map { f =>
      file(f.data.getPath) -> s"lib/${f.data.getName}"
    },
    Universal / mappings ++= contentOf((Compile / doc).value).map { case (f, s) =>
      f -> s"doc/scala/$s"
    },
    Universal / mappings ++= contentOf((Javadoc / doc).value).map { case (f, s) =>
      f -> s"doc/java/$s"
    },
    // Publish zip archive
    addArtifact(
      Artifact(name = snowparkName, `type` = "bundle", extension = "zip", classifier = "bundle"),
      Universal / packageBin),
    // Publish zip tarball archive
    addArtifact(
      Artifact(name = snowparkName, `type` = "bundle", extension = "tar.gz", classifier = "bundle"),
      Universal / packageZipTarball),

    // Explicitly list checksum files to be generated for visibility
    checksums := Seq("md5", "sha1"),

    // Filter out bundles and fat jars if publishing to maven
    artifacts := artifacts.value filter (a =>
      includeFatJarsAndBundles || !isFatJarOrBundle(a.classifier.getOrElse(""))),
    packagedArtifacts := packagedArtifacts.value filter (af =>
      includeFatJarsAndBundles || !isFatJarOrBundle(af._1.classifier.getOrElse(""))),

    // Signed publish settings
    credentials += Credentials(Path.userHome / ".ivy2" / ".credentials"),
    // Set up GPG key for release build from environment variable: GPG_HEX_CODE
    // Build jenkins job must have set it, otherwise, the release build will fail.
    credentials += Credentials(
      "GnuPG Key ID",
      "gpg",
      Properties.envOrNone("GPG_HEX_CODE").getOrElse("Jenkins_build_not_set_GPG_HEX_CODE"),
      "ignored" // this field is ignored; passwords are supplied by pinentry
    ),
    Global / pgpPassphrase := Properties.envOrNone("GPG_KEY_PASSPHRASE").map(_.toCharArray),
    // Release artifacts must use the literal jdbcVersionExact default, never a local override.
    // publishLocalSigned is included because deploy-common.sh stages the S3 release with it
    // (PUBLISH=false), so the PUBLISH check at load time does not cover it.
    publish := publish.dependsOn(requireNoJdbcOverride).value,
    PgpKeys.publishSigned := PgpKeys.publishSigned.dependsOn(requireNoJdbcOverride).value,
    PgpKeys.publishLocalSigned := PgpKeys.publishLocalSigned
      .dependsOn(requireNoJdbcOverride)
      .value,
    publishMavenStyle := true,
    releaseCrossBuild := true,
    releasePublishArtifactsAction := PgpKeys.publishSigned.value,
    // New setting for the Central Portal
    publishTo := {
      val centralSnapshots = "https://central.sonatype.com/repository/maven-snapshots/"
      if (isSnapshot.value) {
        Some("central-snapshots" at centralSnapshots)
      } else {
        localStaging.value
      }
    },
    pomExtra :=
      <developers>
        <developer>
          <name>Snowflake Support Team</name>
          <email>snowflake-java@snowflake.net</email>
          <organization>Snowflake Computing</organization>
          <organizationUrl>https://www.snowflake.com</organizationUrl>
        </developer>
      </developers>)

// Unpublished compatibility project. The root project's tests run on JDBC 3.x, but this project's
// classpath resolves only the production JDBC driver (jdbcVersionExact) that root publishes,
// exactly as in the regular-client distribution and the exact stored-procedure runtime. Its tests
// run Jdbc4Session against the driver's real public API and verify the published POM and the
// packaged exact-runtime metadata. The two drivers must never share a runtime classpath.
lazy val jdbc4Compat: Project = (project in file("jdbc4-compat"))
  .dependsOn(root)
  .settings(
    name := s"$snowparkName-jdbc4-compat",
    version := snowparkVersion,
    scalaVersion := (root / scalaVersion).value,
    crossScalaVersions := (root / crossScalaVersions).value,
    // Only for local pre-release validation of an explicit -Dsnowpark.jdbcVersionExact override.
    resolvers ++= localJdbcResolvers,
    libraryDependencies += "org.scalatest" %% "scalatest" % "3.2.19" % Test,
    // The structured-value cases that the root project's Jdbc3Session suite runs on JDBC 3.x too.
    Test / unmanagedSources += (root / baseDirectory).value / "src" / "test" / "scala" /
      "com" / "snowflake" / "snowpark" / "internal" / "jdbc" / "StructuredParityCases.scala",
    publish / skip := true,
    Test / fork := true,
    Test / javaOptions ++= Seq(
      s"-Dsnowpark.expectedJdbcJar=$exactJdbcJarName",
      s"-Dsnowpark.expectedJdbcGav=net.snowflake:$jdbcName:$jdbcVersionExact",
      s"-Dsnowpark.legacyJdbcVersion=$jdbcVersion",
      s"-Dsnowpark.exactRuntimeMetadataPath=$exactRuntimeMetadataPath",
      s"-Dsnowpark.pomFile=${(root / makePom).value.getAbsolutePath}"))

// Test Groups
// Code Verification
def isCodeVerification(name: String): Boolean = {
  name.startsWith("com.snowflake.code_verification")
}
lazy val CodeVerificationTests = config("CodeVerificationTests") extend Test

lazy val nonParallelTestsList = Seq("OpenTelemetry", "AsyncJob")
// Tests can't be parallely processed
def isNonparallelTests(name: String): Boolean = {
  nonParallelTestsList.exists(name.contains)
}
lazy val NonparallelTests = config("NonparallelTests") extend Test

def isUDAFTests(name: String): Boolean = {
  name.contains("UDAF")
}
lazy val UDAFTests = config("UDAFTests") extend Test

def isUDFTests(name: String): Boolean = {
  name.contains("UDF") && !isUDAFTests(name)
}
lazy val UDFTests = config("UDFTests") extend Test

def isUDTFTests(name: String): Boolean = {
  name.contains("UDTF")
}
lazy val UDTFTests = config("UDTFTests") extend Test

lazy val sprocNames: Seq[String] = Seq(
  "JavaStoredProcedureSuite",
  "snowpark_test.StoredProcedureSuite",
  "JavaSProcNonStoredProcSuite")
def isSprocTests(name: String): Boolean = {
  sprocNames.exists(name.endsWith)
}
lazy val SprocTests = config("SprocTests") extend Test

// Java API Tests
def isJavaAPITests(name: String): Boolean = {
  (name.startsWith("com.snowflake.snowpark.Java") ||
    name.startsWith("com.snowflake.snowpark_test.Java")) &&
  !isUDFTests(name) &&
  !isUDTFTests(name) &&
  !isUDAFTests(name) &&
  !isSprocTests(name) &&
  !isNonparallelTests(name)
}
lazy val JavaAPITests = config("JavaAPITests") extend Test

// FIPS Tests

// other Tests
def isRemainingTest(name: String): Boolean = {
  !isCodeVerification(name) &&
  !isNonparallelTests(name) &&
  !isUDFTests(name) &&
  !isUDTFTests(name) &&
  !isUDAFTests(name) &&
  !isSprocTests(name) &&
  !isJavaAPITests(name)
}
lazy val OtherTests = config("OtherTests") extend Test

Test / javaOptions ++= {
  val javaVersion = scala.util.Properties.javaVersion
  val isJava8 = javaVersion.startsWith("1.8") || javaVersion.startsWith("8")

  val moduleOptions = if (isJava8) {
    // Java 8: --add-opens is not supported
    Seq.empty
  } else {
    // Java 9+: --add-opens and --add-exports are required to access module internals
    Seq(
      "--add-opens=java.base/java.io=ALL-UNNAMED",
      "--add-opens=java.base/java.nio=ALL-UNNAMED",
      "--add-opens=java.base/java.lang=ALL-UNNAMED",
      "--add-opens=java.base/java.lang.reflect=ALL-UNNAMED",
      "--add-opens=java.base/java.util=ALL-UNNAMED",
      "--add-opens=java.base/sun.security.util=ALL-UNNAMED",
      "--add-exports=java.base/sun.nio.ch=ALL-UNNAMED",
      "--add-exports=jdk.unsupported/sun.misc=ALL-UNNAMED")
  }

  // Pass FIPS_TEST system property from sbt JVM to forked test JVM
  val fipsTestOption = sys.props.get("FIPS_TEST").map(v => s"-DFIPS_TEST=$v").toSeq

  moduleOptions ++ fipsTestOption
}

Test / fork := true
