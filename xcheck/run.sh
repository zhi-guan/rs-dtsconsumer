#!/usr/bin/env bash
# Differential test: Rust port vs. the original Java jar.
#
#   JAVA_JAR=/path/to/DTS_Consumer-1.5-SNAPSHOT-jar-with-dependencies.jar xcheck/run.sh [N]
#
# Requires a JDK (8–18: Double.toString changed in JDK 19) and cargo.
set -euo pipefail
cd "$(dirname "$0")/.."
JAR="${JAVA_JAR:?set JAVA_JAR to the original jar-with-dependencies}"
N="${1:-3000}"
BUILD="$(mktemp -d)"
trap 'rm -rf "$BUILD"' EXIT

XCHECK_N="$N" cargo test --quiet xcheck_ -- --ignored >/dev/null
javac -encoding UTF-8 -cp "$JAR" -d "$BUILD" xcheck/XCheck.java xcheck/XCheckTables.java
java -cp "$BUILD:$JAR" XCheck xcheck/fixtures xcheck/java_out.txt 2>/dev/null
java -cp "$BUILD:$JAR" XCheckTables charsets xcheck/charsets_in.txt xcheck/java_charsets.txt 2>/dev/null
java -cp "$BUILD:$JAR" XCheckTables doubles xcheck/doubles_in.txt xcheck/java_doubles.txt 2>/dev/null

status=0
for t in charsets doubles; do
  if cmp -s "xcheck/java_$t.txt" "xcheck/rust_$t.txt"; then
    echo "OK: $t – $(wc -l < "xcheck/rust_$t.txt" | tr -d ' ') values identical"
  else
    echo "MISMATCH in $t:"; diff "xcheck/java_$t.txt" "xcheck/rust_$t.txt" | head -10; status=1
  fi
done

# BLOB/GEOMETRY columns print Object#toString() (identity hash) – normalise it.
norm() { sed -E 's/recordprocessor\.FieldValue@[0-9a-f]+/recordprocessor.FieldValue@HASH/g' "$1"; }
if diff <(norm xcheck/java_out.txt) <(norm xcheck/rust_out.txt) > xcheck/diff.txt; then
  total=$(wc -l < xcheck/rust_out.txt | tr -d ' ')
  sends=$(grep -c ' SEND ' xcheck/rust_out.txt || true)
  errs=$(grep -c ' ERR$' xcheck/rust_out.txt || true)
  echo "OK: records – $total results identical ($sends sent payloads, $errs error cases)"
else
  echo "MISMATCH in records: see xcheck/diff.txt"; head -20 xcheck/diff.txt; status=1
fi
exit $status
