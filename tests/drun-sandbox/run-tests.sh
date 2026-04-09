#!/bin/bash
# Adversarial sandbox escape tests for drun.
# Each test case lives in cases/*.js with metadata in comments:
#   // Flags: <drun flags>
#   // Expect: <substring that must appear>
#   // Expect-not: <substring that must NOT appear>

set -uo pipefail

DRUN="${DRUN:-./bazel-bin/src/workerd/server/drun}"
TESTS_DIR="$(cd "$(dirname "$0")" && pwd)"
PORT=$((20000 + RANDOM % 10000))
PASS=0
FAIL=0

run_server_test() {
  local flags="$1" script="$2"
  local p=$PORT
  ((PORT++))
  $DRUN $flags --port=$p "$script" >/dev/null 2>&1 &
  local pid=$!
  local started=false
  for i in $(seq 1 100); do
    if curl -s --connect-timeout 0.2 "http://localhost:$p/" >/dev/null 2>&1; then
      started=true; break
    fi
    sleep 0.1
  done
  local result=""
  if $started; then
    result=$(curl -s --max-time 8 "http://localhost:$p/" 2>/dev/null)
  fi
  kill "$pid" 2>/dev/null
  # Use timeout on wait to avoid hanging on V8 shutdown crashes.
  local waited=0
  while kill -0 "$pid" 2>/dev/null && [ $waited -lt 5 ]; do
    sleep 0.1; ((waited++))
  done
  kill -9 "$pid" 2>/dev/null; wait "$pid" 2>/dev/null || true
  echo "$result"
}

echo "========================================"
echo "  drun sandbox adversarial tests"
echo "========================================"

for testfile in "$TESTS_DIR"/cases/*.js; do
  name=$(basename "$testfile" .js)
  # Parse metadata from comments.
  flags=$(grep '^// Flags:' "$testfile" | head -1 | sed 's|^// Flags: *||')
  if [ "$flags" = "(none)" ]; then flags=""; fi

  echo ""
  echo "--- $name ---"

  result=$(run_server_test "$flags" "$testfile")

  # Check all Expect: lines (must contain).
  while IFS= read -r line; do
    expected=$(echo "$line" | sed 's|^// Expect: *||')
    if echo "$result" | grep -qF "$expected"; then
      echo "  PASS: contains '$expected'"
      ((PASS++))
    else
      echo "  FAIL: expected '$expected'"
      echo "    got: $(echo "$result" | head -3)"
      ((FAIL++))
    fi
  done < <(grep '^// Expect:' "$testfile" | grep -v 'Expect-not:')

  # Check all Expect-not: lines (must NOT contain).
  while IFS= read -r line; do
    # Handle comma-separated values: "Expect-not: PATH, USER"
    values=$(echo "$line" | sed 's|^// Expect-not: *||')
    IFS=',' read -ra parts <<< "$values"
    for part in "${parts[@]}"; do
      forbidden=$(echo "$part" | xargs)  # trim whitespace
      if echo "$result" | grep -qF "$forbidden"; then
        echo "  FAIL: found forbidden '$forbidden'"
        echo "    got: $(echo "$result" | head -3)"
        ((FAIL++))
      else
        echo "  PASS: no '$forbidden'"
        ((PASS++))
      fi
    done
  done < <(grep '^// Expect-not:' "$testfile")
done

echo ""
echo "========================================"
printf "  Results: %d passed, %d failed\n" "$PASS" "$FAIL"
echo "========================================"
exit $FAIL
