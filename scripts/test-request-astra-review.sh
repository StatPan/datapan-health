#!/usr/bin/env bash
set -euo pipefail

# Portable conformance test suite for the canonical Review Gate Contract.
# Copy this file alongside scripts/request-astra-review.sh to verify alignment
# in any repository. Verifies exit codes, side effects (mock call counts),
# combined stdout+stderr verdict-word absence, strict line/SHA matching,
# TTL expiration, remote PR head verification, and large stdin payloads.

SCRIPT="$(cd "$(dirname "$0")" && pwd)/request-astra-review.sh"
PASS=0
FAIL=0
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

HEAD_A="aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
HEAD_B="bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
NOW_ISO="2026-12-23T10:00:00Z"
FRESH_TS="2026-12-23T09:30:00Z"
FRESH_TS_2="2026-12-23T09:45:00Z"
STALE_TS="2026-12-19T00:00:00Z"
OLD_2000_TS="2000-01-01T00:00:00Z"

# Shared spy herdr that records every invocation line.
SPY_BIN="$TMP_DIR/spy-bin"
SPY_LOG="$TMP_DIR/herdr-calls.log"
mkdir -p "$SPY_BIN"
cat <<EOF > "$SPY_BIN/herdr"
#!/usr/bin/env bash
echo "\$*" >> "$SPY_LOG"
exit 0
EOF
chmod +x "$SPY_BIN/herdr"

reset_spy() {
  : > "$SPY_LOG"
}

spy_count() {
  if [ ! -f "$SPY_LOG" ]; then
    echo 0
    return
  fi
  wc -l < "$SPY_LOG" | tr -d ' '
}

record_pass() {
  echo "[PASS] $1"
  PASS=$((PASS + 1))
}

record_fail() {
  echo "[FAIL] $1"
  FAIL=$((FAIL + 1))
}

check_no_verdict_words() {
  local name="$1"
  local text="$2"
  if printf '%s' "$text" | grep -qE '확인됨|확인 안 됨|관측 불가'; then
    record_fail "$name leaked verdict words: $text"
  else
    record_pass "$name (no verdict words)"
  fi
}

run_capture() {
  local out_file="$TMP_DIR/last.out"
  local err_file="$TMP_DIR/last.err"
  local both_file="$TMP_DIR/last.both"
  set +e
  "$@" >"$out_file" 2>"$err_file"
  LAST_RC=$?
  set -e
  LAST_OUT="$(cat "$out_file")"
  LAST_ERR="$(cat "$err_file")"
  cat "$out_file" "$err_file" >"$both_file"
  LAST_BOTH="$(cat "$both_file")"
}

expect_exit_and_no_send() {
  local name="$1"
  local want="$2"
  shift 2
  reset_spy
  run_capture env PATH="$SPY_BIN:$PATH" "$@"
  local calls
  calls="$(spy_count)"
  if [ "$LAST_RC" -eq "$want" ] && [ "$calls" -eq 0 ]; then
    record_pass "$name (exit=$LAST_RC calls=0)"
  else
    record_fail "$name (want_exit=$want got_exit=$LAST_RC calls=$calls) out=$LAST_OUT err=$LAST_ERR"
  fi
  check_no_verdict_words "$name combined stdout+stderr" "$LAST_BOTH"
}

expect_exit_stdout() {
  local name="$1"
  local want="$2"
  local pattern="$3"
  shift 3
  run_capture "$@"
  if [ "$LAST_RC" -eq "$want" ] && printf '%s' "$LAST_OUT" | grep -qE "$pattern"; then
    record_pass "$name (exit=$LAST_RC)"
  else
    record_fail "$name (want_exit=$want got_exit=$LAST_RC pattern=$pattern) out=$LAST_OUT err=$LAST_ERR"
  fi
}

# 1. Syntax & subcommand dispatch
run_capture bash -n "$SCRIPT"
[ "$LAST_RC" -eq 0 ] && record_pass "bash -n syntax" || record_fail "bash -n syntax (rc=$LAST_RC)"
expect_exit_and_no_send "missing subcommand" 2 "$SCRIPT"
expect_exit_and_no_send "unknown subcommand" 2 "$SCRIPT" send
expect_exit_and_no_send "help usage" 2 "$SCRIPT" --help

# 2. request usage errors -> exit 2, zero herdr calls, zero verdict words combined
expect_exit_and_no_send "request missing args" 2 "$SCRIPT" request
expect_exit_and_no_send "request flag consuming --dry-run" 2 "$SCRIPT" request --pr 191 --head "$HEAD_A" --scope "s" --acceptance --dry-run
expect_exit_and_no_send "request flag consuming --scope" 2 "$SCRIPT" request --pr --scope "s" --acceptance "a" --head "$HEAD_A"
expect_exit_and_no_send "request whitespace-only scope" 2 "$SCRIPT" request --pr 191 --head "$HEAD_A" --scope "   " --acceptance "a"
expect_exit_and_no_send "request newline-only acceptance" 2 "$SCRIPT" request --pr 191 --head "$HEAD_A" --scope "s" --acceptance $'\n\t \n'
expect_exit_and_no_send "request mix flag and positional" 2 "$SCRIPT" request --pr 191 "p" "s" "a"
expect_exit_and_no_send "request invalid head sha" 2 "$SCRIPT" request --pr 191 --head "short-sha" --scope "s" --acceptance "a"
expect_exit_and_no_send "request whitespace positional PR" 2 "$SCRIPT" request "   " "s" "a"
expect_exit_and_no_send "request tab positional PR" 2 "$SCRIPT" request $'\t' "s" "a"
expect_exit_and_no_send "request newline positional PR" 2 "$SCRIPT" request $'\n' "s" "a"
expect_exit_and_no_send "request empty positional PR" 2 "$SCRIPT" request "" "s" "a"
expect_exit_and_no_send "request whitespace --pr" 2 "$SCRIPT" request --pr "   " --head "$HEAD_A" --scope "s" --acceptance "a"
expect_exit_and_no_send "request invalid --repo space" 2 "$SCRIPT" request --repo "bad repo" --pr 191 --head "$HEAD_A" --scope "s" --acceptance "a"
expect_exit_and_no_send "request invalid --repo missing slash" 2 "$SCRIPT" request --repo "onlyone" --pr 191 --head "$HEAD_A" --scope "s" --acceptance "a"
expect_exit_and_no_send "request invalid --target newline" 2 "$SCRIPT" request --target $'product-main\n' --pr 191 --head "$HEAD_A" --scope "s" --acceptance "a"
expect_exit_and_no_send "request invalid --pr with newline" 2 "$SCRIPT" request --pr $'191\n192' --head "$HEAD_A" --scope "s" --acceptance "a"
expect_exit_and_no_send "request invalid --pr with verdict word" 2 "$SCRIPT" request --pr "확인됨" --head "$HEAD_A" --scope "s" --acceptance "a"
expect_exit_and_no_send "request invalid --pr with equals" 2 "$SCRIPT" request --pr "191=bad" --head "$HEAD_A" --scope "s" --acceptance "a"

# 3. request --dry-run -> exit 0, single line, zero calls, zero verdict words combined
reset_spy
run_capture env PATH="$SPY_BIN:$PATH" "$SCRIPT" request --dry-run --repo StatPan/test --pr 191 --head "$HEAD_A" --scope "s" --acceptance "a"
if [ "$LAST_RC" -eq 0 ] \
  && [ "$(spy_count)" -eq 0 ] \
  && [ "$(printf '%s\n' "$LAST_OUT" | wc -l | tr -d ' ')" -eq 1 ] \
  && printf '%s' "$LAST_OUT" | grep -qE "^DRY_RUN request_id=astra-review-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8} repo=StatPan/test pr=191 head=${HEAD_A}$"; then
  record_pass "request --dry-run single-line format and zero sends"
else
  record_fail "request --dry-run mismatch rc=$LAST_RC calls=$(spy_count) out=$LAST_OUT err=$LAST_ERR"
fi
check_no_verdict_words "request --dry-run combined stdout+stderr" "$LAST_BOTH"

# 4. request with missing herdr -> strictly exit 1 (never 127), zero verdict words combined
EMPTY_BIN="$TMP_DIR/empty-bin"
mkdir -p "$EMPTY_BIN"
for cmd in bash python3 git tr; do
  ln -s "$(command -v "$cmd")" "$EMPTY_BIN/$cmd"
done
run_capture env PATH="$EMPTY_BIN" "$SCRIPT" request --repo StatPan/test --pr 191 --head "$HEAD_A" --scope "s" --acceptance "a"
if [ "$LAST_RC" -eq 1 ]; then
  record_pass "request missing herdr returns 1"
else
  record_fail "request missing herdr want=1 got=$LAST_RC out=$LAST_OUT err=$LAST_ERR"
fi
check_no_verdict_words "request missing herdr combined stdout+stderr" "$LAST_BOTH"

# 5. request mock herdr success -> exit 0, 1 call each, unique request_id, zero verdict words combined
reset_spy
run_capture env PATH="$SPY_BIN:$PATH" "$SCRIPT" request --repo StatPan/test --pr 191 --head "$HEAD_A" --scope "s" --acceptance "a"
OUT1="$LAST_OUT"; BOTH1="$LAST_BOTH"; RC1="$LAST_RC"
RID1="$(printf '%s' "$OUT1" | sed -n 's/.*request_id=\([^ ]*\).*/\1/p')"

run_capture env PATH="$SPY_BIN:$PATH" "$SCRIPT" request --repo StatPan/test --pr 191 --head "$HEAD_A" --scope "s" --acceptance "a"
OUT2="$LAST_OUT"; BOTH2="$LAST_BOTH"; RC2="$LAST_RC"
RID2="$(printf '%s' "$OUT2" | sed -n 's/.*request_id=\([^ ]*\).*/\1/p')"

if [ "$RC1" -eq 0 ] && [ "$RC2" -eq 0 ] && [ "$(spy_count)" -eq 2 ] \
  && [ "$(printf '%s\n' "$OUT1" | wc -l | tr -d ' ')" -eq 1 ] \
  && printf '%s' "$OUT1" | grep -qE "^REQUEST_SENT request_id=astra-review-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8} repo=StatPan/test pr=191 head=${HEAD_A}$" \
  && [ -n "$RID1" ] && [ -n "$RID2" ] && [ "$RID1" != "$RID2" ]; then
  record_pass "request live single-line REQUEST_SENT, call count, and unique request_id"
else
  record_fail "request live failed rc1=$RC1 rc2=$RC2 calls=$(spy_count) rid1=$RID1 rid2=$RID2 out1=$OUT1 out2=$OUT2"
fi
check_no_verdict_words "request live run 1 combined stdout+stderr" "$BOTH1"
check_no_verdict_words "request live run 2 combined stdout+stderr" "$BOTH2"

# 6. request mock herdr failure echoing verdict words -> exit 1, internal_code=42 preserved, zero verdict words combined
FAIL_BIN="$TMP_DIR/fail-bin"
mkdir -p "$FAIL_BIN"
cat <<'EOF' > "$FAIL_BIN/herdr"
#!/usr/bin/env bash
echo "확인됨 확인 안 됨 관측 불가"
echo "mock transport failure 확인됨 확인 안 됨 관측 불가" >&2
exit 42
EOF
chmod +x "$FAIL_BIN/herdr"
run_capture env PATH="$FAIL_BIN:$PATH" "$SCRIPT" request --repo StatPan/test --pr 191 --head "$HEAD_A" --scope "s" --acceptance "a"
if [ "$LAST_RC" -eq 1 ] && printf '%s' "$LAST_ERR" | grep -q "internal_code=42"; then
  record_pass "request herdr failure normalized to exit 1 with internal_code=42"
else
  record_fail "request herdr failure failed rc=$LAST_RC out=$LAST_OUT err=$LAST_ERR"
fi
check_no_verdict_words "request herdr failure combined stdout+stderr" "$LAST_BOTH"

# 7. request real nonexistent herdr target -> exit 1, zero verdict words combined
if command -v herdr >/dev/null 2>&1; then
  run_capture "$SCRIPT" request --target nonexistent-astra-test-target --repo StatPan/test --pr 191 --head "$HEAD_A" --scope "s" --acceptance "a"
  if [ "$LAST_RC" -eq 1 ]; then
    record_pass "request nonexistent real herdr target returns 1"
  else
    record_fail "request nonexistent real herdr target want=1 got=$LAST_RC out=$LAST_OUT err=$LAST_ERR"
  fi
  check_no_verdict_words "request nonexistent target combined stdout+stderr" "$LAST_BOTH"
fi

# 8. verify usage errors -> exit 2
run_capture "$SCRIPT" verify --head "$HEAD_A"
[ "$LAST_RC" -eq 2 ] && record_pass "verify missing --pr -> exit 2" || record_fail "verify missing --pr rc=$LAST_RC"
run_capture "$SCRIPT" verify --pr abc --head "$HEAD_A"
[ "$LAST_RC" -eq 2 ] && record_pass "verify non-numeric --pr -> exit 2" || record_fail "verify non-numeric --pr rc=$LAST_RC"
run_capture "$SCRIPT" verify --pr 191 --head "bad"
[ "$LAST_RC" -eq 2 ] && record_pass "verify invalid --head -> exit 2" || record_fail "verify invalid --head rc=$LAST_RC"
run_capture "$SCRIPT" verify --pr 191 --head "$HEAD_A" --request-id "bad id"
[ "$LAST_RC" -eq 2 ] && record_pass "verify invalid --request-id space -> exit 2" || record_fail "verify invalid --request-id space rc=$LAST_RC"
run_capture "$SCRIPT" verify --pr 191 --head "$HEAD_A" --request-id "req=1"
[ "$LAST_RC" -eq 2 ] && record_pass "verify invalid --request-id equals -> exit 2" || record_fail "verify invalid --request-id equals rc=$LAST_RC"
run_capture "$SCRIPT" verify --pr 191 --head "$HEAD_A" --repo "bad repo"
[ "$LAST_RC" -eq 2 ] && record_pass "verify invalid --repo -> exit 2" || record_fail "verify invalid --repo rc=$LAST_RC"
run_capture "$SCRIPT" verify --pr 191 --head "$HEAD_A" --max-age-hours 0
[ "$LAST_RC" -eq 2 ] && record_pass "verify invalid --max-age-hours 0 -> exit 2" || record_fail "verify invalid --max-age-hours 0 rc=$LAST_RC"
run_capture "$SCRIPT" verify --pr 191 --head "$HEAD_A" --now "not-a-timestamp"
[ "$LAST_RC" -eq 2 ] && record_pass "verify invalid --now -> exit 2" || record_fail "verify invalid --now rc=$LAST_RC"

# 9. verify strict marker, TTL, ordering, mismatch, and malformed payloads (offline comments-file)
cat <<EOF > "$TMP_DIR/c_ok.json"
[{"created_at":"${FRESH_TS}","body":"ASTRA_VERDICT request_id=req-1 head=${HEAD_A} 판정=확인됨"}]
EOF
expect_exit_stdout "verify confirmed -> exit 0" 0 "^VERDICT=확인됨 request_id=req-1 head=${HEAD_A}$" \
  "$SCRIPT" verify --pr 191 --head "$HEAD_A" --now "$NOW_ISO" --comments-file "$TMP_DIR/c_ok.json"

cat <<EOF > "$TMP_DIR/c_no.json"
[{"created_at":"${FRESH_TS}","body":"ASTRA_VERDICT request_id=req-2 head=${HEAD_A} 판정=확인 안 됨"}]
EOF
expect_exit_stdout "verify not confirmed -> exit 3" 3 "^VERDICT=확인 안 됨 request_id=req-2 head=${HEAD_A}$" \
  "$SCRIPT" verify --pr 191 --head "$HEAD_A" --now "$NOW_ISO" --comments-file "$TMP_DIR/c_no.json"

cat <<EOF > "$TMP_DIR/c_stale_head.json"
[{"created_at":"${FRESH_TS}","body":"ASTRA_VERDICT request_id=req-1 head=${HEAD_B} 판정=확인됨"}]
EOF
expect_exit_stdout "verify stale head mismatch -> exit 1" 1 "^UNOBSERVABLE$" \
  "$SCRIPT" verify --pr 191 --head "$HEAD_A" --now "$NOW_ISO" --comments-file "$TMP_DIR/c_stale_head.json"

echo '[]' > "$TMP_DIR/c_empty.json"
expect_exit_stdout "verify missing verdict -> exit 1" 1 "^UNOBSERVABLE$" \
  "$SCRIPT" verify --pr 191 --head "$HEAD_A" --now "$NOW_ISO" --comments-file "$TMP_DIR/c_empty.json"

expect_exit_stdout "verify request_id mismatch -> exit 1" 1 "^UNOBSERVABLE$" \
  "$SCRIPT" verify --pr 191 --head "$HEAD_A" --request-id req-other --now "$NOW_ISO" --comments-file "$TMP_DIR/c_ok.json"

cat <<EOF > "$TMP_DIR/c_forward.json"
[
  {"created_at":"${FRESH_TS}","body":"ASTRA_VERDICT request_id=req-1 head=${HEAD_A} 판정=확인 안 됨"},
  {"created_at":"${FRESH_TS_2}","body":"ASTRA_VERDICT request_id=req-2 head=${HEAD_A} 판정=확인됨"}
]
EOF
expect_exit_stdout "verify forward order (not confirmed -> confirmed) -> exit 0" 0 "^VERDICT=확인됨 request_id=req-2 head=${HEAD_A}$" \
  "$SCRIPT" verify --pr 191 --head "$HEAD_A" --now "$NOW_ISO" --comments-file "$TMP_DIR/c_forward.json"

cat <<EOF > "$TMP_DIR/c_reverse.json"
[
  {"created_at":"${FRESH_TS}","body":"ASTRA_VERDICT request_id=req-1 head=${HEAD_A} 판정=확인됨"},
  {"created_at":"${FRESH_TS_2}","body":"ASTRA_VERDICT request_id=req-2 head=${HEAD_A} 판정=확인 안 됨"}
]
EOF
expect_exit_stdout "verify reverse order (confirmed -> not confirmed) -> exit 3" 3 "^VERDICT=확인 안 됨 request_id=req-2 head=${HEAD_A}$" \
  "$SCRIPT" verify --pr 191 --head "$HEAD_A" --now "$NOW_ISO" --comments-file "$TMP_DIR/c_reverse.json"

# Adversarial marker rejections
cat <<EOF > "$TMP_DIR/c_example.json"
[{"created_at":"${FRESH_TS}","body":"회신형식=\"ASTRA_VERDICT request_id=req-1 head=${HEAD_A} 판정=확인됨|확인 안 됨\""}]
EOF
expect_exit_stdout "verify rejects quoted example marker -> exit 1" 1 "^UNOBSERVABLE$" \
  "$SCRIPT" verify --pr 191 --head "$HEAD_A" --now "$NOW_ISO" --comments-file "$TMP_DIR/c_example.json"

cat <<EOF > "$TMP_DIR/c_quoted.json"
[{"created_at":"${FRESH_TS}","body":"\"ASTRA_VERDICT request_id=req-1 head=${HEAD_A} 판정=확인됨\""}]
EOF
expect_exit_stdout "verify rejects quoted line -> exit 1" 1 "^UNOBSERVABLE$" \
  "$SCRIPT" verify --pr 191 --head "$HEAD_A" --now "$NOW_ISO" --comments-file "$TMP_DIR/c_quoted.json"

cat <<EOF > "$TMP_DIR/c_backtick.json"
[{"created_at":"${FRESH_TS}","body":"\`ASTRA_VERDICT request_id=req-1 head=${HEAD_A} 판정=확인됨\`"}]
EOF
expect_exit_stdout "verify rejects backticked line -> exit 1" 1 "^UNOBSERVABLE$" \
  "$SCRIPT" verify --pr 191 --head "$HEAD_A" --now "$NOW_ISO" --comments-file "$TMP_DIR/c_backtick.json"

cat <<EOF > "$TMP_DIR/c_blockquote.json"
[{"created_at":"${FRESH_TS}","body":"> ASTRA_VERDICT request_id=req-1 head=${HEAD_A} 판정=확인됨"}]
EOF
expect_exit_stdout "verify rejects markdown blockquote -> exit 1" 1 "^UNOBSERVABLE$" \
  "$SCRIPT" verify --pr 191 --head "$HEAD_A" --now "$NOW_ISO" --comments-file "$TMP_DIR/c_blockquote.json"

cat <<EOF > "$TMP_DIR/c_short_sha.json"
[{"created_at":"${FRESH_TS}","body":"ASTRA_VERDICT request_id=req-1 head=aaaaaaa 판정=확인됨"}]
EOF
expect_exit_stdout "verify rejects 7-char short SHA -> exit 1" 1 "^UNOBSERVABLE$" \
  "$SCRIPT" verify --pr 191 --head "$HEAD_A" --now "$NOW_ISO" --comments-file "$TMP_DIR/c_short_sha.json"

cat <<EOF > "$TMP_DIR/c_suffix.json"
[{"created_at":"${FRESH_TS}","body":"ASTRA_VERDICT request_id=req-1 head=${HEAD_A} 판정=확인됨 아님"}]
EOF
expect_exit_stdout "verify rejects suffix tampering -> exit 1" 1 "^UNOBSERVABLE$" \
  "$SCRIPT" verify --pr 191 --head "$HEAD_A" --now "$NOW_ISO" --comments-file "$TMP_DIR/c_suffix.json"

# Expiration & timestamp checks
cat <<EOF > "$TMP_DIR/c_no_ts.json"
[{"body":"ASTRA_VERDICT request_id=req-1 head=${HEAD_A} 판정=확인됨"}]
EOF
expect_exit_stdout "verify rejects missing timestamp -> exit 1" 1 "^UNOBSERVABLE$" \
  "$SCRIPT" verify --pr 191 --head "$HEAD_A" --now "$NOW_ISO" --comments-file "$TMP_DIR/c_no_ts.json"

cat <<EOF > "$TMP_DIR/c_2000.json"
[{"created_at":"${OLD_2000_TS}","body":"ASTRA_VERDICT request_id=req-1 head=${HEAD_A} 판정=확인됨"}]
EOF
expect_exit_stdout "verify rejects year-2000 expired comment -> exit 1" 1 "^UNOBSERVABLE$" \
  "$SCRIPT" verify --pr 191 --head "$HEAD_A" --now "$NOW_ISO" --comments-file "$TMP_DIR/c_2000.json"

cat <<EOF > "$TMP_DIR/c_ttl.json"
[{"created_at":"${STALE_TS}","body":"ASTRA_VERDICT request_id=req-1 head=${HEAD_A} 판정=확인됨"}]
EOF
expect_exit_stdout "verify rejects comment older than max-age-hours -> exit 1" 1 "^UNOBSERVABLE$" \
  "$SCRIPT" verify --pr 191 --head "$HEAD_A" --max-age-hours 72 --now "$NOW_ISO" --comments-file "$TMP_DIR/c_ttl.json"

# Malformed JSON & non-JSON raw text
printf '{not valid json' > "$TMP_DIR/c_malformed.json"
expect_exit_stdout "verify rejects malformed JSON -> exit 1" 1 "^UNOBSERVABLE$" \
  "$SCRIPT" verify --pr 191 --head "$HEAD_A" --now "$NOW_ISO" --comments-file "$TMP_DIR/c_malformed.json"

printf 'ASTRA_VERDICT request_id=req-1 head=%s 판정=확인됨\n' "$HEAD_A" > "$TMP_DIR/c_raw.txt"
expect_exit_stdout "verify rejects non-JSON raw text -> exit 1" 1 "^UNOBSERVABLE$" \
  "$SCRIPT" verify --pr 191 --head "$HEAD_A" --now "$NOW_ISO" --comments-file "$TMP_DIR/c_raw.txt"

# Large payload (>150KB) must NOT fail with exit 126 (Argument list too long)
python3 - "$TMP_DIR/c_large.json" "$FRESH_TS" "$HEAD_A" <<'PY'
import json, sys
path, ts, head = sys.argv[1], sys.argv[2], sys.argv[3]
filler = "x" * 150000
data = [
    {"created_at": ts, "body": filler},
    {"created_at": ts, "body": f"Review complete.\nASTRA_VERDICT request_id=req-large head={head} 판정=확인됨\n"},
]
with open(path, "w", encoding="utf-8") as f:
    json.dump(data, f, ensure_ascii=False)
PY
expect_exit_stdout "verify handles 150KB+ comments JSON via temp file -> exit 0" 0 "^VERDICT=확인됨 request_id=req-large head=${HEAD_A}$" \
  "$SCRIPT" verify --pr 191 --head "$HEAD_A" --now "$NOW_ISO" --comments-file "$TMP_DIR/c_large.json"

# 10. verify live mode remote PR head checks (mock gh)
GH_MISMATCH_BIN="$TMP_DIR/gh-mismatch"
mkdir -p "$GH_MISMATCH_BIN"
cat <<EOF > "$GH_MISMATCH_BIN/gh"
#!/usr/bin/env bash
if [[ "\$*" == *"/pulls/"* ]]; then
  echo "${HEAD_B}"
  exit 0
fi
if [[ "\$*" == *"/comments"* ]]; then
  echo '[[{"created_at":"${FRESH_TS}","body":"ASTRA_VERDICT request_id=req-live head=${HEAD_A} 판정=확인됨"}]]'
  exit 0
fi
exit 1
EOF
chmod +x "$GH_MISMATCH_BIN/gh"
expect_exit_stdout "verify live remote head mismatch -> exit 1" 1 "^UNOBSERVABLE$" \
  env PATH="$GH_MISMATCH_BIN:$PATH" "$SCRIPT" verify --repo StatPan/test --pr 191 --head "$HEAD_A" --now "$NOW_ISO"

GH_FAIL_BIN="$TMP_DIR/gh-fail"
mkdir -p "$GH_FAIL_BIN"
cat <<'EOF' > "$GH_FAIL_BIN/gh"
#!/usr/bin/env bash
exit 1
EOF
chmod +x "$GH_FAIL_BIN/gh"
expect_exit_stdout "verify live remote head fetch error -> exit 1" 1 "^UNOBSERVABLE$" \
  env PATH="$GH_FAIL_BIN:$PATH" "$SCRIPT" verify --repo StatPan/test --pr 191 --head "$HEAD_A" --now "$NOW_ISO"

GH_OK_BIN="$TMP_DIR/gh-ok"
mkdir -p "$GH_OK_BIN"
cat <<EOF > "$GH_OK_BIN/gh"
#!/usr/bin/env bash
if [[ "\$*" == *"/pulls/"* ]]; then
  echo "${HEAD_A}"
  exit 0
fi
if [[ "\$*" == *"/comments"* ]]; then
  echo '[[{"created_at":"${FRESH_TS}","body":"ASTRA_VERDICT request_id=req-p1 head=${HEAD_A} 판정=확인 안 됨"}],[{"created_at":"${FRESH_TS_2}","body":"ASTRA_VERDICT request_id=req-p2 head=${HEAD_A} 판정=확인됨"}]]'
  exit 0
fi
exit 1
EOF
chmod +x "$GH_OK_BIN/gh"
expect_exit_stdout "verify live paginated slurp remote head match -> exit 0" 0 "^VERDICT=확인됨 request_id=req-p2 head=${HEAD_A}$" \
  env PATH="$GH_OK_BIN:$PATH" "$SCRIPT" verify --repo StatPan/test --pr 191 --head "$HEAD_A" --now "$NOW_ISO"

expect_exit_stdout "verify live uses remote head when --head omitted -> exit 0" 0 "^VERDICT=확인됨 request_id=req-p2 head=${HEAD_A}$" \
  env PATH="$GH_OK_BIN:$PATH" "$SCRIPT" verify --repo StatPan/test --pr 191 --now "$NOW_ISO"

echo "SUMMARY: PASS=$PASS FAIL=$FAIL"
[ "$FAIL" -eq 0 ]
