#!/bin/bash -e
#
# Creates an isolated local Maven repository holding one JDBC driver jar together with JDBC's
# public_pom.xml, for LOCAL pre-release validation of `jdbcVersionExact` (see CONTRIBUTING.md).
#
# Do not use ~/.m2: a locally installed JDBC snapshot has the JDBC *build* POM, which pulls in
# internal transitive jars and changes Snowpark's own dependency versions. The public POM is what
# Maven Central publishes, so the resulting classpath is representative.
#
# Usage:
#   scripts/install-local-jdbc.sh --repo DIR --version VERSION --jar JAR --pom PUBLIC_POM [--fips]
#
#   --repo DIR       new or existing isolated repository directory (must not be ~/.m2/repository)
#   --version V      version to install as, e.g. 4.4.2-SNAPSHOT
#   --jar JAR        the driver jar (snowflake-jdbc.jar, or the FIPS jar with --fips)
#   --pom PUBLIC_POM public_pom.xml (FIPS/public_pom.xml with --fips) from the JDBC repository
#   --fips           install as snowflake-jdbc-fips
#
# Requires python3 (3.8+) to rewrite the POM version.
#
# Then, after `sbt clean jdbc4Compat/clean` (so neither project reuses a stale update cache):
#   sbt -Dsnowpark.jdbcVersionExact=V -Dmaven.repo.local=DIR "++ 2.12.20 jdbc4Compat/test"

repo=; version=; jar=; pom=; artifact=snowflake-jdbc
while [ $# -gt 0 ]; do
  case "$1" in
    --repo) repo="$2"; shift 2 ;;
    --version) version="$2"; shift 2 ;;
    --jar) jar="$2"; shift 2 ;;
    --pom) pom="$2"; shift 2 ;;
    --fips) artifact=snowflake-jdbc-fips; shift ;;
    *) echo "Unknown argument: $1" >&2; exit 1 ;;
  esac
done
if [ -z "$repo" ] || [ -z "$version" ] || [ -z "$jar" ] || [ -z "$pom" ]; then
  sed -n '/^# Usage:/,/^$/p' "$0" | sed 's/^# \{0,1\}//' >&2
  exit 1
fi
[ -f "$jar" ] || { echo "[ERROR] jar not found: $jar" >&2; exit 1; }
[ -f "$pom" ] || { echo "[ERROR] POM not found: $pom" >&2; exit 1; }
if ! command -v python3 >/dev/null 2>&1 ||
  ! python3 -c 'import sys; raise SystemExit(sys.version_info < (3, 8))'; then
  echo "[ERROR] install-local-jdbc.sh requires Python 3.8+" >&2
  exit 1
fi
case "$version" in
  *[!A-Za-z0-9._+-]*)
    echo "[ERROR] version contains characters unsafe for Maven coordinates or XML: $version" >&2
    exit 1
    ;;
esac

mkdir -p "$repo"
if [ "$(cd "$repo" && pwd -P)" = "$(cd "$HOME/.m2/repository" 2>/dev/null && pwd -P)" ]; then
  echo "[ERROR] --repo must be an isolated directory, not ~/.m2/repository" >&2
  exit 1
fi

dir="$repo/net/snowflake/$artifact/$version"
rm -rf "$dir"
mkdir -p "$dir"
cp "$jar" "$dir/$artifact-$version.jar"
out="$dir/$artifact-$version.pom"
# Validate the public coordinates (direct children of <project>, so comments and dependency
# elements cannot be mistaken for them) and replace only /project/version. XML formatting may be
# normalised by the serializer.
if ! python3 - "$pom" "$out" "$artifact" "$version" <<'PY'
import sys
import xml.etree.ElementTree as ET

source, output, artifact, version = sys.argv[1:]
for _, (prefix, uri) in ET.iterparse(source, events=["start-ns"]):
    ET.register_namespace(prefix, uri)
tree = ET.parse(source, ET.XMLParser(target=ET.TreeBuilder(insert_comments=True)))
root = tree.getroot()
ns = root.tag[: root.tag.find("}") + 1]  # "{uri}" for a namespaced POM, "" otherwise

if (
    root.tag != ns + "project"
    or root.find(ns + "parent") is not None
    or root.findtext(ns + "groupId") != "net.snowflake"
    or root.findtext(ns + "artifactId") != artifact
    or root.find(ns + "version") is None
):
    raise SystemExit(1)

root.find(ns + "version").text = version
tree.write(output, encoding="utf-8", xml_declaration=True)
PY
then
  echo "[ERROR] $pom must be a parent-free public POM for net.snowflake:$artifact" >&2
  rm -rf "$dir"
  exit 1
fi

if command -v sha256sum >/dev/null 2>&1; then
  sha=$(sha256sum < "$dir/$artifact-$version.jar" | cut -d' ' -f1)
else
  sha=$(shasum -a 256 < "$dir/$artifact-$version.jar" | cut -d' ' -f1)
fi
echo "Installed $artifact:$version into $repo"
echo "sha256: $sha"
