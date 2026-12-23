#!/usr/bin/env bash
set -euo pipefail

SCRIPT="$(cd "$(dirname "$0")" && pwd)/request-astra-review.sh"
PASS=0
FAIL=0

expect_exit() {
  local name="$1"
  local want="$2"
  shift 2
  set +e
  local out
  out="$("$@" 2>&1)"
  local got=$?
  set -e
  if [ "$got" -eq "$want" ]; then
    echo "[PASS] $name (exit=$got)"
    PASS=$((PASS + 1))
  else
    echo "[FAIL] $name (want=$want got=$got) out=$out"
    FAIL=$((FAIL + 1))
  fi
}

expect_nonzero() {
  local name="$1"
  shift
  set +e
  local out
  out="$("$@" 2>&1)"
  local got=$?
  set -e
  if [ "$got" -ne 0 ]; then
    echo "[PASS] $name (exit=$got)"
    PASS=$((PASS + 1))
  else
    echo "[FAIL] $name (expected non-zero exit, got 0) out=$out"
    FAIL=$((FAIL + 1))
  fi
}

# 1. Syntax check
expect_exit "bash -n syntax" 0 bash -n "$SCRIPT"

# 2. Missing required args
expect_exit "missing args" 2 "$SCRIPT"

# 3. Blocking defect regression: flag value cannot consume another flag
expect_exit "flag value consuming --dry-run" 2 "$SCRIPT" --pr 191 --scope "a" --acceptance --dry-run
expect_exit "flag value consuming --scope" 2 "$SCRIPT" --pr --scope "a" --acceptance "b"
expect_exit "missing value at end of args" 2 "$SCRIPT" --pr 191 --scope "a" --acceptance

# 4. Whitespace / newline-only values rejected
expect_exit "whitespace-only scope" 2 "$SCRIPT" --pr 191 --scope "   " --acceptance "ok"
expect_exit "newline-only acceptance" 2 "$SCRIPT" --pr 191 --scope "ok" --acceptance $'\n\t  \n'

# 5. Mixing flags and positional arguments rejected
expect_exit "mix flag and positional" 2 "$SCRIPT" --pr 191 "a" "b" "c"
expect_exit "wrong positional count" 2 "$SCRIPT" "191" "only-two"

# 6. Delimiter escaping & unique request_id in dry-run
DRY_OUT="$("$SCRIPT" --dry-run --pr 191 --scope 'a "b" 수용시험=fake' --acceptance $'line1\nline2 "ok"')"
if printf '%s' "$DRY_OUT" | grep -qE '^REQUEST_ID=astra-review-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8}$' \
  && printf '%s' "$DRY_OUT" | grep -q '범위="a \\"b\\" 수용시험=fake"' \
  && printf '%s' "$DRY_OUT" | grep -q '수용시험="line1 line2 \\"ok\\""'; then
  echo "[PASS] quoted delimiter escaping and request_id format"
  PASS=$((PASS + 1))
else
  echo "[FAIL] dry-run escaping/request_id mismatch: $DRY_OUT"
  FAIL=$((FAIL + 1))
fi

# 7. Nonexistent herdr target propagates non-zero failure
if command -v herdr >/dev/null 2>&1; then
  expect_nonzero "nonexistent herdr target fails" "$SCRIPT" --target nonexistent-astra-test-target --pr 191 --scope "test" --acceptance "expect failure"
else
  echo "[SKIP] herdr not installed"
fi

echo "SUMMARY: PASS=$PASS FAIL=$FAIL"
[ "$FAIL" -eq 0 ]
