#!/usr/bin/env bash
set -euo pipefail

# Portable conformance test suite for the canonical Review Gate Contract.
# Copy this file alongside scripts/request-astra-review.sh to verify alignment
# in any repository.

SCRIPT="$(cd "$(dirname "$0")" && pwd)/request-astra-review.sh"
PASS=0
FAIL=0
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

HEAD_A="aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
HEAD_B="bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"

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

check_no_verdict_words() {
  local name="$1"
  local text="$2"
  if printf '%s' "$text" | grep -qE '확인됨|확인 안 됨|관측 불가'; then
    echo "[FAIL] $name leaked verdict words: $text"
    FAIL=$((FAIL + 1))
  else
    echo "[PASS] $name (no verdict words)"
    PASS=$((PASS + 1))
  fi
}

# 1. Syntax & subcommand dispatch
expect_exit "bash -n syntax" 0 bash -n "$SCRIPT"
expect_exit "missing subcommand" 2 "$SCRIPT"
expect_exit "unknown subcommand" 2 "$SCRIPT" send

# 2. request usage errors -> exit 2
expect_exit "request missing args" 2 "$SCRIPT" request
expect_exit "request flag value consuming --dry-run" 2 "$SCRIPT" request --pr 191 --head "$HEAD_A" --scope "s" --acceptance --dry-run
expect_exit "request flag value consuming --scope" 2 "$SCRIPT" request --pr --scope "s" --acceptance "a" --head "$HEAD_A"
expect_exit "request whitespace-only scope" 2 "$SCRIPT" request --pr 191 --head "$HEAD_A" --scope "   " --acceptance "a"
expect_exit "request newline-only acceptance" 2 "$SCRIPT" request --pr 191 --head "$HEAD_A" --scope "s" --acceptance $'\n\t \n'
expect_exit "request mix flag and positional" 2 "$SCRIPT" request --pr 191 "p" "s" "a"
expect_exit "request invalid head sha" 2 "$SCRIPT" request --pr 191 --head "short-sha" --scope "s" --acceptance "a"

# 3. request --dry-run -> exit 0, single line, zero verdict words, no herdr call
DRY_OUT="$("$SCRIPT" request --dry-run --repo StatPan/test --pr 191 --head "$HEAD_A" --scope "s" --acceptance "a")"
if [ "$(printf '%s\n' "$DRY_OUT" | wc -l | tr -d ' ')" -eq 1 ] \
  && printf '%s' "$DRY_OUT" | grep -qE "^DRY_RUN request_id=astra-review-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8} repo=StatPan/test pr=191 head=${HEAD_A}$"; then
  echo "[PASS] request --dry-run single-line format"
  PASS=$((PASS + 1))
else
  echo "[FAIL] request --dry-run format mismatch: $DRY_OUT"
  FAIL=$((FAIL + 1))
fi
check_no_verdict_words "request --dry-run stdout" "$DRY_OUT"

# 4. request with missing herdr -> strictly exit 1 (never 127)
EMPTY_BIN="$TMP_DIR/empty-bin"
mkdir -p "$EMPTY_BIN"
for cmd in bash python3 git tr; do
  ln -s "$(command -v "$cmd")" "$EMPTY_BIN/$cmd"
done
expect_exit "request missing herdr returns 1" 1 env PATH="$EMPTY_BIN" "$SCRIPT" request --repo StatPan/test --pr 191 --head "$HEAD_A" --scope "s" --acceptance "a"

# 5. request with mock herdr success -> exit 0, exact single line REQUEST_SENT, zero verdict words
MOCK_BIN="$TMP_DIR/mock-bin"
mkdir -p "$MOCK_BIN"
cat <<'EOF' > "$MOCK_BIN/herdr"
#!/usr/bin/env bash
exit 0
EOF
chmod +x "$MOCK_BIN/herdr"
SENT_OUT="$(PATH="$MOCK_BIN:$PATH" "$SCRIPT" request --repo StatPan/test --pr 191 --head "$HEAD_A" --scope "s" --acceptance "a")"
if [ "$(printf '%s\n' "$SENT_OUT" | wc -l | tr -d ' ')" -eq 1 ] \
  && printf '%s' "$SENT_OUT" | grep -qE "^REQUEST_SENT request_id=astra-review-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8} repo=StatPan/test pr=191 head=${HEAD_A}$"; then
  echo "[PASS] request live single-line REQUEST_SENT format"
  PASS=$((PASS + 1))
else
  echo "[FAIL] request stdout format mismatch: $SENT_OUT"
  FAIL=$((FAIL + 1))
fi
check_no_verdict_words "request stdout" "$SENT_OUT"

# 6. request with mock herdr failure -> strictly exit 1
FAIL_BIN="$TMP_DIR/fail-bin"
mkdir -p "$FAIL_BIN"
cat <<'EOF' > "$FAIL_BIN/herdr"
#!/usr/bin/env bash
echo "mock transport failure" >&2
exit 42
EOF
chmod +x "$FAIL_BIN/herdr"
expect_exit "request herdr failure normalized to exit 1" 1 env PATH="$FAIL_BIN:$PATH" "$SCRIPT" request --repo StatPan/test --pr 191 --head "$HEAD_A" --scope "s" --acceptance "a"

# 7. request with real nonexistent herdr target -> exit 1
if command -v herdr >/dev/null 2>&1; then
  expect_exit "request nonexistent real herdr target returns 1" 1 "$SCRIPT" request --target nonexistent-astra-test-target --repo StatPan/test --pr 191 --head "$HEAD_A" --scope "s" --acceptance "a"
fi

# 8. verify usage errors -> exit 2
expect_exit "verify missing --pr" 2 "$SCRIPT" verify --head "$HEAD_A"
expect_exit "verify non-numeric --pr" 2 "$SCRIPT" verify --pr abc --head "$HEAD_A"
expect_exit "verify invalid --head" 2 "$SCRIPT" verify --pr 191 --head "bad"

# 9. verify exit codes: 0=confirmed, 3=not confirmed, 1=unobservable (missing/head mismatch/request_id mismatch)
cat <<EOF > "$TMP_DIR/c_ok.json"
[{"body":"ASTRA_VERDICT request_id=req-1 head=${HEAD_A} 판정=확인됨"}]
EOF
expect_exit "verify confirmed -> exit 0" 0 "$SCRIPT" verify --pr 191 --head "$HEAD_A" --comments-file "$TMP_DIR/c_ok.json"

cat <<EOF > "$TMP_DIR/c_no.json"
[{"body":"ASTRA_VERDICT request_id=req-2 head=${HEAD_A} 판정=확인 안 됨"}]
EOF
expect_exit "verify not confirmed -> exit 3" 3 "$SCRIPT" verify --pr 191 --head "$HEAD_A" --comments-file "$TMP_DIR/c_no.json"

cat <<EOF > "$TMP_DIR/c_stale.json"
[{"body":"ASTRA_VERDICT request_id=req-1 head=${HEAD_B} 판정=확인됨"}]
EOF
expect_exit "verify stale head mismatch -> exit 1" 1 "$SCRIPT" verify --pr 191 --head "$HEAD_A" --comments-file "$TMP_DIR/c_stale.json"

echo '[]' > "$TMP_DIR/c_empty.json"
expect_exit "verify missing verdict -> exit 1" 1 "$SCRIPT" verify --pr 191 --head "$HEAD_A" --comments-file "$TMP_DIR/c_empty.json"

expect_exit "verify request_id mismatch -> exit 1" 1 "$SCRIPT" verify --pr 191 --head "$HEAD_A" --request-id req-other --comments-file "$TMP_DIR/c_ok.json"

cat <<EOF > "$TMP_DIR/c_supersede.json"
[
  {"body":"ASTRA_VERDICT request_id=req-1 head=${HEAD_A} 판정=확인 안 됨"},
  {"body":"ASTRA_VERDICT request_id=req-2 head=${HEAD_A} 판정=확인됨"}
]
EOF
expect_exit "verify latest verdict supersedes earlier -> exit 0" 0 "$SCRIPT" verify --pr 191 --head "$HEAD_A" --comments-file "$TMP_DIR/c_supersede.json"

echo "SUMMARY: PASS=$PASS FAIL=$FAIL"
[ "$FAIL" -eq 0 ]
