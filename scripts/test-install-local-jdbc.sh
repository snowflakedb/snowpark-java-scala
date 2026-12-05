#!/bin/bash -e
#
# Tests scripts/install-local-jdbc.sh with synthetic jar/POM files (no network, no JDBC needed).
# Usage: scripts/test-install-local-jdbc.sh
# The test uses POSIX command-line tools and python3 (needed by the installer), so it runs on macOS as
# well as Linux.

here="$(cd "$(dirname "$0")" && pwd)"
script="$here/install-local-jdbc.sh"
tmp="$(mktemp -d)"
trap 'rm -rf "$tmp"' EXIT

fail() { echo "[FAIL] $*" >&2; exit 1; }

echo fake-jar > "$tmp/driver.jar"

write_pom() { # artifact, placeholder, layout
  local project='<project>' before= version="  <version>$2</version>"
  case "${3:-plain}" in
    plain) ;;
    comment-before-version)
      before='  <!-- <version>COMMENT</version> must not be treated as /project/version. -->' ;;
    same-line-comments-both)
      version="  <!-- <version>COMMENT</version> --><version>$2</version><!-- <version>COMMENT</version> -->" ;;
    multiline-comment)
      before=$'  <!--\n    <version>COMMENT</version>\n  -->' ;;
    namespaced) # like JDBC's public_pom.xml
      project='<project xmlns="http://maven.apache.org/POM/4.0.0" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 http://maven.apache.org/xsd/maven-4.0.0.xsd">'
      before='  <!-- <version>COMMENT</version> -->' ;;
    *) fail "unknown POM layout: $3" ;;
  esac
  cat <<EOF
<?xml version="1.0" encoding="UTF-8"?>
$project
  <modelVersion>4.0.0</modelVersion>
  <groupId>net.snowflake</groupId>
  <artifactId>$1</artifactId>
$before
$version
  <dependencies>
    <dependency>
      <artifactId>other</artifactId>
      <version>9.9.9</version>
    </dependency>
  </dependencies>
</project>
EOF
}

check_install() { # name, artifact, placeholder, version, layout, extra args...
  local name="$1" artifact="$2" placeholder="$3" version="$4" layout="$5"
  shift 5
  write_pom "$artifact" "$placeholder" "$layout" > "$tmp/$name.pom"
  "$script" --repo "$tmp/$name-repo" --version "$version" --jar "$tmp/driver.jar" \
    --pom "$tmp/$name.pom" "$@" > "$tmp/$name.out" || { cat "$tmp/$name.out" >&2; fail "$name: install failed"; }
  local installed="$tmp/$name-repo/net/snowflake/$artifact/$version/$artifact-$version"
  [ -f "$installed.jar" ] || fail "$name: jar not installed"
  grep -q "<version>$version</version>" "$installed.pom" || fail "$name: project version not replaced"
  ! grep -q "<version>$placeholder</version>" "$installed.pom" || fail "$name: placeholder version remains"
  if [ "$layout" != plain ]; then
    grep -q '<version>COMMENT</version>' "$installed.pom" || fail "$name: XML comment was modified"
  fi
  # only the first <version> may change: the dependency version must be untouched
  grep -q '<version>9.9.9</version>' "$installed.pom" || fail "$name: dependency version changed"
  [ "$(grep -F -o "<version>$version</version>" "$installed.pom" | wc -l | tr -d ' ')" = 1 ] ||
    fail "$name: more than one version replaced"
  if [ "$layout" = namespaced ]; then
    grep -q 'xmlns="http://maven.apache.org/POM/4.0.0"' "$installed.pom" || fail "$name: default namespace lost"
    grep -q 'xsi:schemaLocation=' "$installed.pom" || fail "$name: xsi prefix lost"
    ! grep -q 'ns0:' "$installed.pom" || fail "$name: namespace prefixes rewritten"
  fi
  grep -q '^sha256: [0-9a-f]\{64\}$' "$tmp/$name.out" || fail "$name: no sha256 reported"
}

check_install multiline snowflake-jdbc "PLACEHOLDER" 4.4.2-SNAPSHOT plain
for layout in same-line-comments-both multiline-comment namespaced; do
  check_install "$layout" snowflake-jdbc "PLACEHOLDER" 4.4.2-SNAPSHOT "$layout"
done
check_install comment snowflake-jdbc "PLACEHOLDER" 4.4.2-SNAPSHOT comment-before-version
grep -q '<!-- <version>COMMENT</version> must not be treated' \
  "$tmp/comment-repo/net/snowflake/snowflake-jdbc/4.4.2-SNAPSHOT/snowflake-jdbc-4.4.2-SNAPSHOT.pom" ||
  fail "XML comment was modified"
check_install fips snowflake-jdbc-fips "99.99.99" 4.4.2-SNAPSHOT plain --fips

# A dependency artifactId must not make a POM with the wrong project artifactId pass validation.
write_pom snowflake-jdbc X plain |
  sed 's|<artifactId>other</artifactId>|<artifactId>snowflake-jdbc-fips</artifactId>|' \
    > "$tmp/wrong.pom"
if "$script" --repo "$tmp/wrong-repo" --version 1 --jar "$tmp/driver.jar" --pom "$tmp/wrong.pom" --fips \
  > /dev/null 2>&1; then
  fail "wrong artifact POM was accepted"
fi

# POMs with another groupId, no project version, or malformed XML are rejected without leaving files
sed 's|<groupId>net.snowflake</groupId>|<groupId>other</groupId>|' "$tmp/multiline.pom" > "$tmp/group.pom"
sed '/<version>PLACEHOLDER<\/version>/d' "$tmp/multiline.pom" > "$tmp/noversion.pom"
sed 's|</project>||' "$tmp/multiline.pom" > "$tmp/malformed.pom"
for bad in group noversion malformed; do
  if "$script" --repo "$tmp/$bad-repo" --version 1 --jar "$tmp/driver.jar" --pom "$tmp/$bad.pom" \
    > /dev/null 2>&1; then
    fail "$bad POM was accepted"
  fi
  [ ! -e "$tmp/$bad-repo/net/snowflake/snowflake-jdbc/1" ] || fail "$bad POM left a partial install"
done

# a build POM with a parent is rejected
sed 's|<modelVersion>|<parent><artifactId>p</artifactId></parent><modelVersion>|' \
  "$tmp/multiline.pom" > "$tmp/parent.pom"
if "$script" --repo "$tmp/parent-repo" --version 1 --jar "$tmp/driver.jar" --pom "$tmp/parent.pom" \
  > /dev/null 2>&1; then
  fail "POM with a parent was accepted"
fi

# XML/path metacharacters in a version are rejected instead of producing malformed coordinates.
if "$script" --repo "$tmp/unsafe-repo" --version '4.4.2&bad' --jar "$tmp/driver.jar" \
  --pom "$tmp/multiline.pom" > /dev/null 2>&1; then
  fail "unsafe version was accepted"
fi

# ~/.m2/repository is rejected
mkdir -p "$tmp/home/.m2/repository"
if HOME="$tmp/home" "$script" --repo "$tmp/home/.m2/repository" --version 1 --jar "$tmp/driver.jar" \
  --pom "$tmp/multiline.pom" > /dev/null 2>&1; then
  fail "~/.m2/repository was accepted"
fi

echo "[PASS] install-local-jdbc.sh"
