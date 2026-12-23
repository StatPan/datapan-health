#!/usr/bin/env bash
set -euo pipefail

# Portable conformance test suite for the canonical Independent Review Gate CLI
# (gira:independent-review/v1 PR review receipts + isolated reviewer execution).
# Verifies exit codes, side effects (mock call counts), combined stdout+stderr
# zero legacy verdict words, status state separation (completed != approval),
# base-commit policy enforcement, strict JSON schema/independence checks,
# persistent blocking findings, malformed supersession, active CHANGES_REQUESTED,
# >150KB payloads, and head-pinned merge.

SCRIPT="$(cd "$(dirname "$0")" && pwd)/request-astra-review.sh"
PASS=0
FAIL=0
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "$TMP_DIR"' EXIT

HEAD_A="aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
HEAD_B="bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
BASE_A="1111111111111111111111111111111111111111"
BASE_B="2222222222222222222222222222222222222222"
TS_1="2026-12-23T09:00:00Z"
TS_2="2026-12-23T09:10:00Z"
TS_3="2026-12-23T09:20:00Z"

POLICY_FILE="$TMP_DIR/policy.json"
cat <<'EOF' > "$POLICY_FILE"
{
  "schema_version": "independent-review-gate/v1",
  "policy": "required_or_recorded_independent",
  "allowed_recorders": ["StatPan"],
  "allowed_base_branches": ["main"]
}
EOF

EMPTY_REC_POLICY="$TMP_DIR/policy-empty-recorders.json"
cat <<'EOF' > "$EMPTY_REC_POLICY"
{
  "schema_version": "independent-review-gate/v1",
  "policy": "required_or_recorded_independent",
  "allowed_recorders": [],
  "allowed_base_branches": ["main"]
}
EOF

DISABLED_POLICY="$TMP_DIR/policy-disabled.json"
cat <<'EOF' > "$DISABLED_POLICY"
{
  "schema_version": "independent-review-gate/v1",
  "policy": "none",
  "allowed_recorders": ["StatPan"],
  "allowed_base_branches": ["main"]
}
EOF

# Shared spy gira binary
SPY_BIN="$TMP_DIR/spy-bin"
SPY_LOG="$TMP_DIR/gira-calls.log"
mkdir -p "$SPY_BIN"
cat <<EOF > "$SPY_BIN/gira"
#!/usr/bin/env bash
echo "\$*" >> "$SPY_LOG"
exit 0
EOF
chmod +x "$SPY_BIN/gira"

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

# Helper to emit a valid receipt JSON wrapped in marker
make_receipt_body() {
  python3 - "$@" <<'PY'
import json, sys
overrides = json.loads(sys.argv[1]) if len(sys.argv) > 1 else {}
receipt = {
    "schema_version": "gira-independent-review/v1",
    "repository": "StatPan/test",
    "pull_request": 191,
    "head_sha": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    "base_ref": "main",
    "base_sha": "1111111111111111111111111111111111111111",
    "verdict": "GO",
    "reviewer": {"id": "reviewer-run-1", "kind": "ai", "run_ref": "https://example.test/runs/reviewer-1"},
    "implementer": {"id": "implementer-run-1", "kind": "ai", "run_ref": "https://example.test/runs/implementer-1"},
    "recorder": "StatPan",
    "independent": True,
    "evidence_refs": ["https://github.com/StatPan/test/pull/191"],
    "findings": [],
    "limitations": ["No runtime deployment check performed."],
    "acceptance_checks": [
        {
            "criterion": "PR review receipt satisfies contract",
            "command_or_input": "bash scripts/test-request-astra-review.sh",
            "observed_output": "SUMMARY: PASS=91 FAIL=0",
            "met": True,
            "environment": "live",
        }
    ],
    "falsification": {
        "expected_if_wrong": "Negative fixture or unmet acceptance criterion exits 0",
        "observed": "All negative fixtures exited non-zero as specified",
    },
    "code_notes": ["Code structure reviewed separately; not used as GO basis."],
}
for k, v in overrides.items():
    if v == "__DELETE__":
        receipt.pop(k, None)
    else:
        receipt[k] = v
print("<!-- gira:independent-review/v1 -->\n" + json.dumps(receipt, indent=2), end="")
PY
}

write_reviews() {
  local out_path="$1"
  shift
  python3 - "$out_path" "$@" <<'PY'
import json, sys
out_path = sys.argv[1]
items = [json.loads(arg) for arg in sys.argv[2:]]
with open(out_path, "w", encoding="utf-8") as f:
    json.dump(items, f)
PY
}

make_review_obj() {
  local id="$1"
  local state="$2"
  local commit_id="$3"
  local login="$4"
  local submitted_at="$5"
  local body="$6"
  python3 - "$id" "$state" "$commit_id" "$login" "$submitted_at" "$body" <<'PY'
import json, sys
print(json.dumps({
    "id": int(sys.argv[1]),
    "state": sys.argv[2],
    "commit_id": sys.argv[3],
    "user": {"login": sys.argv[4]},
    "submitted_at": sys.argv[5],
    "body": sys.argv[6],
}))
PY
}

# =====================================================================
# 1. Syntax & subcommand dispatch
# =====================================================================
run_capture bash -n "$SCRIPT"
[ "$LAST_RC" -eq 0 ] && record_pass "bash -n syntax" || record_fail "bash -n syntax (rc=$LAST_RC)"
expect_exit_and_no_send "missing subcommand" 2 "$SCRIPT"
expect_exit_and_no_send "unknown subcommand" 2 "$SCRIPT" send
expect_exit_and_no_send "help usage" 2 "$SCRIPT" --help

# =====================================================================
# 2. request usage errors -> exit 2, zero calls, zero verdict words combined
# =====================================================================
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
expect_exit_and_no_send "request branch PR without --ticket" 2 "$SCRIPT" request --repo StatPan/test --pr feature/branch --head "$HEAD_A" --scope "s" --acceptance "a"
expect_exit_and_no_send "request invalid --repo space" 2 "$SCRIPT" request --repo "bad repo" --pr 191 --head "$HEAD_A" --scope "s" --acceptance "a"
expect_exit_and_no_send "request invalid --pr with verdict word" 2 "$SCRIPT" request --pr "확인됨" --head "$HEAD_A" --scope "s" --acceptance "a"
expect_exit_and_no_send "request invalid --request-id space" 2 "$SCRIPT" request --repo StatPan/test --pr 191 --head "$HEAD_A" --request-id "bad id" --scope "s" --acceptance "a"
expect_exit_and_no_send "request -- hyphen pr" 2 "$SCRIPT" request -- -pr s a
expect_exit_and_no_send "request -- hyphen scope" 2 "$SCRIPT" request -- 191 -s a
expect_exit_and_no_send "request -- hyphen acceptance" 2 "$SCRIPT" request -- 191 s -a
expect_exit_and_no_send "request duplicate whitespace --pr then valid --pr" 2 "$SCRIPT" request --repo StatPan/test --pr "   " --pr 191 --head "$HEAD_A" --scope "s" --acceptance "a"
expect_exit_and_no_send "request duplicate --pr" 2 "$SCRIPT" request --repo StatPan/test --pr 191 --pr 192 --head "$HEAD_A" --scope "s" --acceptance "a"

# =====================================================================
# 3. request --dry-run, success, missing gira, failure normalization
# =====================================================================
reset_spy
run_capture env PATH="$SPY_BIN:$PATH" "$SCRIPT" request --dry-run --repo StatPan/test --pr 191 --head "$HEAD_A" --scope "s" --acceptance "a"
if [ "$LAST_RC" -eq 0 ] \
  && [ "$(spy_count)" -eq 0 ] \
  && [ "$(printf '%s\n' "$LAST_OUT" | wc -l | tr -d ' ')" -eq 1 ] \
  && printf '%s' "$LAST_OUT" | grep -qE "^DRY_RUN request_id=reviewer-run-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8} repo=StatPan/test pr=191 head=${HEAD_A}$"; then
  record_pass "request --dry-run single-line format and zero sends"
else
  record_fail "request --dry-run mismatch rc=$LAST_RC calls=$(spy_count) out=$LAST_OUT err=$LAST_ERR"
fi
check_no_verdict_words "request --dry-run combined stdout+stderr" "$LAST_BOTH"

EMPTY_BIN="$TMP_DIR/empty-bin"
mkdir -p "$EMPTY_BIN"
for cmd in bash python3 git tr; do
  ln -s "$(command -v "$cmd")" "$EMPTY_BIN/$cmd"
done
run_capture env PATH="$EMPTY_BIN" "$SCRIPT" request --repo StatPan/test --pr 191 --head "$HEAD_A" --scope "s" --acceptance "a"
[ "$LAST_RC" -eq 1 ] && record_pass "request missing gira returns 1" || record_fail "request missing gira want=1 got=$LAST_RC"
check_no_verdict_words "request missing gira combined stdout+stderr" "$LAST_BOTH"

reset_spy
run_capture env PATH="$SPY_BIN:$PATH" "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --head "$HEAD_A" --scope "s" --acceptance "a"
OUT1="$LAST_OUT"; BOTH1="$LAST_BOTH"; RC1="$LAST_RC"
RID1="$(printf '%s' "$OUT1" | sed -n 's/.*request_id=\([^ ]*\).*/\1/p')"
run_capture env PATH="$SPY_BIN:$PATH" "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --head "$HEAD_A" --scope "s" --acceptance "a"
OUT2="$LAST_OUT"; BOTH2="$LAST_BOTH"; RC2="$LAST_RC"
RID2="$(printf '%s' "$OUT2" | sed -n 's/.*request_id=\([^ ]*\).*/\1/p')"
if [ "$RC1" -eq 0 ] && [ "$RC2" -eq 0 ] && [ "$(spy_count)" -eq 2 ] \
  && grep -q -- "run start 190 --repo StatPan/test --role reviewer" "$SPY_LOG" \
  && printf '%s' "$OUT1" | grep -qE "^REQUEST_SENT request_id=reviewer-run-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8} repo=StatPan/test pr=191 head=${HEAD_A}$" \
  && [ -n "$RID1" ] && [ -n "$RID2" ] && [ "$RID1" != "$RID2" ]; then
  record_pass "request mock gira success, role=reviewer, call count=2, unique request_id"
else
  record_fail "request mock gira failed rc1=$RC1 rc2=$RC2 calls=$(spy_count) rid1=$RID1 rid2=$RID2 out1=$OUT1"
fi
check_no_verdict_words "request live run 1 combined stdout+stderr" "$BOTH1"
check_no_verdict_words "request live run 2 combined stdout+stderr" "$BOTH2"

FAIL_BIN="$TMP_DIR/fail-bin"
mkdir -p "$FAIL_BIN"
cat <<'EOF' > "$FAIL_BIN/gira"
#!/usr/bin/env bash
echo "확인됨 확인 안 됨 관측 불가"
echo "mock runner failure 확인됨 확인 안 됨 관측 불가" >&2
exit 42
EOF
chmod +x "$FAIL_BIN/gira"
run_capture env PATH="$FAIL_BIN:$PATH" "$SCRIPT" request --repo StatPan/test --pr 191 --head "$HEAD_A" --scope "s" --acceptance "a"
if [ "$LAST_RC" -eq 1 ] && printf '%s' "$LAST_ERR" | grep -q "internal_code=42"; then
  record_pass "request gira failure normalized to exit 1 with internal_code=42"
else
  record_fail "request gira failure failed rc=$LAST_RC out=$LAST_OUT err=$LAST_ERR"
fi
check_no_verdict_words "request gira failure combined stdout+stderr" "$LAST_BOTH"

# =====================================================================
# 4. status subcommand state separation (completed != approval)
# =====================================================================
GIRA_ST_BIN="$TMP_DIR/gira-st-bin"
mkdir -p "$GIRA_ST_BIN"
cat <<'EOF' > "$GIRA_ST_BIN/gira"
#!/usr/bin/env bash
if [[ "$*" == *"run-running"* ]]; then
  echo '{"manifest":{"run_id":"run-running","status":"running"}}'
  exit 0
fi
if [[ "$*" == *"run-completed"* ]]; then
  echo '{"manifest":{"run_id":"run-completed","status":"completed"}}'
  exit 0
fi
if [[ "$*" == *"run-failed"* ]]; then
  echo '{"manifest":{"run_id":"run-failed","status":"failed"}}'
  exit 0
fi
exit 1
EOF
chmod +x "$GIRA_ST_BIN/gira"

expect_exit_stdout "status running -> IN_REVIEW" 0 "^STATE=IN_REVIEW run_id=run-running raw_status=running$" \
  env PATH="$GIRA_ST_BIN:$PATH" "$SCRIPT" status --run-id run-running
expect_exit_stdout "status completed -> RESULT_RECEIVED (not approval)" 0 "^STATE=RESULT_RECEIVED run_id=run-completed raw_status=completed note=not_approval$" \
  env PATH="$GIRA_ST_BIN:$PATH" "$SCRIPT" status --run-id run-completed
expect_exit_stdout "status failed -> UNOBSERVABLE" 1 "^STATE=UNOBSERVABLE run_id=run-failed reason=reviewer_run_failed" \
  env PATH="$GIRA_ST_BIN:$PATH" "$SCRIPT" status --run-id run-failed
expect_exit_stdout "status missing -> UNOBSERVABLE" 1 "^STATE=UNOBSERVABLE run_id=run-missing reason=run_not_found$" \
  env PATH="$GIRA_ST_BIN:$PATH" "$SCRIPT" status --run-id run-missing

# =====================================================================
# 5. verify usage errors -> exit 2
# =====================================================================
run_capture "$SCRIPT" verify --help
[ "$LAST_RC" -eq 2 ] && record_pass "verify --help -> exit 2" || record_fail "verify --help rc=$LAST_RC"
check_no_verdict_words "verify --help combined stdout+stderr" "$LAST_BOTH"
run_capture "$SCRIPT" verify --head "$HEAD_A"
[ "$LAST_RC" -eq 2 ] && record_pass "verify missing --pr -> exit 2" || record_fail "verify missing --pr rc=$LAST_RC"
run_capture "$SCRIPT" verify --pr abc --head "$HEAD_A"
[ "$LAST_RC" -eq 2 ] && record_pass "verify non-numeric --pr -> exit 2" || record_fail "verify non-numeric --pr rc=$LAST_RC"
run_capture "$SCRIPT" verify --pr 191 --head "short"
[ "$LAST_RC" -eq 2 ] && record_pass "verify invalid --head -> exit 2" || record_fail "verify invalid --head rc=$LAST_RC"
run_capture "$SCRIPT" verify --pr 191 --base-sha "short"
[ "$LAST_RC" -eq 2 ] && record_pass "verify invalid --base-sha -> exit 2" || record_fail "verify invalid --base-sha rc=$LAST_RC"
run_capture "$SCRIPT" verify --repo StatPan/test --pr 191 --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main --reviews-file "$TMP_DIR/nonexistent.json" --policy-file "$POLICY_FILE"
[ "$LAST_RC" -eq 2 ] && record_pass "verify fixture flags rejected without REVIEW_GATE_ALLOW_TEST_FIXTURES=1 -> exit 2" || record_fail "verify fixture isolation rc=$LAST_RC err=$LAST_ERR"

# =====================================================================
# 6. verify receipt semantics (offline fixtures — isolated via env var)
# =====================================================================
export REVIEW_GATE_ALLOW_TEST_FIXTURES=1
GO_BODY="$(make_receipt_body '{}')"
write_reviews "$TMP_DIR/r_go.json" "$(make_review_obj 101 COMMENTED "$HEAD_A" StatPan "$TS_1" "$GO_BODY")"
expect_exit_stdout "verify valid GO receipt -> exit 0" 0 "^STATE=APPROVED review_id=101 recorder=StatPan reviewer_id=reviewer-run-1 head=${HEAD_A} base=${BASE_A}$" \
  "$SCRIPT" verify --repo StatPan/test --pr 191 --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main --reviews-file "$TMP_DIR/r_go.json" --policy-file "$POLICY_FILE"

# Empty allowed_recorders rejected (never allow-all)
expect_exit_stdout "verify empty allowed_recorders rejected -> exit 1" 1 "^STATE=UNOBSERVABLE reason=review_policy_invalid$" \
  "$SCRIPT" verify --repo StatPan/test --pr 191 --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main --reviews-file "$TMP_DIR/r_go.json" --policy-file "$EMPTY_REC_POLICY"

# Policy trying to disable gate with policy=none rejected
expect_exit_stdout "verify disabled policy=none rejected -> exit 1" 1 "^STATE=UNOBSERVABLE reason=review_policy_invalid$" \
  "$SCRIPT" verify --repo StatPan/test --pr 191 --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main --reviews-file "$TMP_DIR/r_go.json" --policy-file "$DISABLED_POLICY"

# Untrusted recorder ignored
UNTRUSTED_BODY="$(make_receipt_body '{"recorder":"evil-user"}')"
write_reviews "$TMP_DIR/r_untrusted.json" "$(make_review_obj 102 COMMENTED "$HEAD_A" evil-user "$TS_1" "$UNTRUSTED_BODY")"
expect_exit_stdout "verify untrusted recorder ignored -> exit 1" 1 "^STATE=UNOBSERVABLE reason=review_required_but_absent$" \
  "$SCRIPT" verify --repo StatPan/test --pr 191 --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main --reviews-file "$TMP_DIR/r_untrusted.json" --policy-file "$POLICY_FILE"

# Non-COMMENTED review rejected as malformed
write_reviews "$TMP_DIR/r_approved_state.json" "$(make_review_obj 103 APPROVED "$HEAD_A" StatPan "$TS_1" "$GO_BODY")"
expect_exit_stdout "verify non-COMMENTED receipt rejected -> exit 1" 1 "^STATE=UNOBSERVABLE reason=recorded_review_invalid$" \
  "$SCRIPT" verify --repo StatPan/test --pr 191 --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main --reviews-file "$TMP_DIR/r_approved_state.json" --policy-file "$POLICY_FILE"

# Unknown JSON field rejected
UNKNOWN_BODY="$(make_receipt_body '{"extra_field":"nope"}')"
write_reviews "$TMP_DIR/r_unknown.json" "$(make_review_obj 104 COMMENTED "$HEAD_A" StatPan "$TS_1" "$UNKNOWN_BODY")"
expect_exit_stdout "verify unknown JSON field rejected -> exit 1" 1 "^STATE=UNOBSERVABLE reason=recorded_review_invalid$" \
  "$SCRIPT" verify --repo StatPan/test --pr 191 --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main --reviews-file "$TMP_DIR/r_unknown.json" --policy-file "$POLICY_FILE"

# independent: false rejected
NOT_IND_BODY="$(make_receipt_body '{"independent":false}')"
write_reviews "$TMP_DIR/r_notind.json" "$(make_review_obj 105 COMMENTED "$HEAD_A" StatPan "$TS_1" "$NOT_IND_BODY")"
expect_exit_stdout "verify independent=false rejected -> exit 1" 1 "^STATE=UNOBSERVABLE reason=recorded_review_invalid$" \
  "$SCRIPT" verify --repo StatPan/test --pr 191 --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main --reviews-file "$TMP_DIR/r_notind.json" --policy-file "$POLICY_FILE"

# Same actor ID rejected
SAME_ID_BODY="$(make_receipt_body '{"reviewer":{"id":"same-id","kind":"ai","run_ref":"https://example.test/r1"},"implementer":{"id":"same-id","kind":"ai","run_ref":"https://example.test/i1"}}')"
write_reviews "$TMP_DIR/r_sameid.json" "$(make_review_obj 106 COMMENTED "$HEAD_A" StatPan "$TS_1" "$SAME_ID_BODY")"
expect_exit_stdout "verify same reviewer/implementer ID rejected -> exit 1" 1 "^STATE=UNOBSERVABLE reason=recorded_review_invalid$" \
  "$SCRIPT" verify --repo StatPan/test --pr 191 --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main --reviews-file "$TMP_DIR/r_sameid.json" --policy-file "$POLICY_FILE"

# Same run_ref rejected
SAME_REF_BODY="$(make_receipt_body '{"reviewer":{"id":"rev-1","kind":"ai","run_ref":"https://example.test/same"},"implementer":{"id":"imp-1","kind":"ai","run_ref":"https://example.test/same"}}')"
write_reviews "$TMP_DIR/r_sameref.json" "$(make_review_obj 107 COMMENTED "$HEAD_A" StatPan "$TS_1" "$SAME_REF_BODY")"
expect_exit_stdout "verify same reviewer/implementer run_ref rejected -> exit 1" 1 "^STATE=UNOBSERVABLE reason=recorded_review_invalid$" \
  "$SCRIPT" verify --repo StatPan/test --pr 191 --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main --reviews-file "$TMP_DIR/r_sameref.json" --policy-file "$POLICY_FILE"

# head_sha / base_sha / base_ref mismatches -> stale (exit 1)
write_reviews "$TMP_DIR/r_head_stale.json" "$(make_review_obj 108 COMMENTED "$HEAD_B" StatPan "$TS_1" "$(make_receipt_body "{\"head_sha\":\"${HEAD_B}\"}")")"
expect_exit_stdout "verify head_sha mismatch -> exit 1" 1 "^STATE=UNOBSERVABLE reason=recorded_review_stale$" \
  "$SCRIPT" verify --repo StatPan/test --pr 191 --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main --reviews-file "$TMP_DIR/r_head_stale.json" --policy-file "$POLICY_FILE"

write_reviews "$TMP_DIR/r_base_stale.json" "$(make_review_obj 109 COMMENTED "$HEAD_A" StatPan "$TS_1" "$(make_receipt_body "{\"base_sha\":\"${BASE_B}\"}")")"
expect_exit_stdout "verify base_sha mismatch -> exit 1" 1 "^STATE=UNOBSERVABLE reason=recorded_review_stale$" \
  "$SCRIPT" verify --repo StatPan/test --pr 191 --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main --reviews-file "$TMP_DIR/r_base_stale.json" --policy-file "$POLICY_FILE"

expect_exit_stdout "verify base_ref not allowlisted -> exit 1" 1 "^STATE=UNOBSERVABLE reason=base_branch_not_allowlisted$" \
  "$SCRIPT" verify --repo StatPan/test --pr 191 --head "$HEAD_A" --base-sha "$BASE_A" --base-ref feature --reviews-file "$TMP_DIR/r_go.json" --policy-file "$POLICY_FILE"

# BLOCKED receipt -> exit 3
BLOCKED_BODY="$(make_receipt_body "{\"verdict\":\"BLOCKED\",\"findings\":[{\"id\":\"F1\",\"severity\":\"blocking\",\"status\":\"open\",\"summary\":\"auth bypass\",\"evidence_refs\":[\"https://github.com/StatPan/test/pull/191#r1\"]}]}")"
write_reviews "$TMP_DIR/r_blocked.json" "$(make_review_obj 110 COMMENTED "$HEAD_A" StatPan "$TS_1" "$BLOCKED_BODY")"
expect_exit_stdout "verify BLOCKED receipt -> exit 3" 3 "^STATE=CHANGES_REQUIRED reason=recorded_review_blocked$" \
  "$SCRIPT" verify --repo StatPan/test --pr 191 --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main --reviews-file "$TMP_DIR/r_blocked.json" --policy-file "$POLICY_FILE"

# Earlier open blocking finding NOT erased by later empty GO (even on new head!)
OLD_BLOCKED_BODY="$(make_receipt_body "{\"head_sha\":\"${HEAD_B}\",\"verdict\":\"BLOCKED\",\"findings\":[{\"id\":\"F1\",\"severity\":\"blocking\",\"status\":\"open\",\"summary\":\"auth bypass\",\"evidence_refs\":[\"https://github.com/StatPan/test/pull/191#r1\"]}]}")"
write_reviews "$TMP_DIR/r_persist.json" \
  "$(make_review_obj 111 COMMENTED "$HEAD_B" StatPan "$TS_1" "$OLD_BLOCKED_BODY")" \
  "$(make_review_obj 112 COMMENTED "$HEAD_A" StatPan "$TS_2" "$GO_BODY")"
expect_exit_stdout "verify earlier open blocker NOT erased by later empty GO -> exit 3" 3 "^STATE=CHANGES_REQUIRED reason=recorded_review_blocked$" \
  "$SCRIPT" verify --repo StatPan/test --pr 191 --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main --reviews-file "$TMP_DIR/r_persist.json" --policy-file "$POLICY_FILE"

# Resolving blocker by SAME recorder+reviewer with https evidence_refs -> exit 0
RESOLVED_GO_BODY="$(make_receipt_body "{\"findings\":[{\"id\":\"F1\",\"severity\":\"blocking\",\"status\":\"resolved\",\"summary\":\"fixed auth bypass\",\"evidence_refs\":[\"https://github.com/StatPan/test/commit/${HEAD_A}\"]}]}")"
write_reviews "$TMP_DIR/r_resolved.json" \
  "$(make_review_obj 113 COMMENTED "$HEAD_B" StatPan "$TS_1" "$OLD_BLOCKED_BODY")" \
  "$(make_review_obj 114 COMMENTED "$HEAD_A" StatPan "$TS_2" "$RESOLVED_GO_BODY")"
expect_exit_stdout "verify blocker resolved by same recorder+reviewer with evidence -> exit 0" 0 "^STATE=APPROVED review_id=114 " \
  "$SCRIPT" verify --repo StatPan/test --pr 191 --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main --reviews-file "$TMP_DIR/r_resolved.json" --policy-file "$POLICY_FILE"

# Resolution by DIFFERENT reviewer rejected as malformed
DIFF_REV_RESOLVE="$(make_receipt_body "{\"reviewer\":{\"id\":\"reviewer-run-2\",\"kind\":\"ai\",\"run_ref\":\"https://example.test/runs/reviewer-2\"},\"findings\":[{\"id\":\"F1\",\"severity\":\"blocking\",\"status\":\"resolved\",\"summary\":\"fixed\",\"evidence_refs\":[\"https://github.com/StatPan/test/commit/${HEAD_A}\"]}]}")"
write_reviews "$TMP_DIR/r_diffrev.json" \
  "$(make_review_obj 115 COMMENTED "$HEAD_B" StatPan "$TS_1" "$OLD_BLOCKED_BODY")" \
  "$(make_review_obj 116 COMMENTED "$HEAD_A" StatPan "$TS_2" "$DIFF_REV_RESOLVE")"
expect_exit_stdout "verify resolution by different reviewer rejected -> exit 1" 1 "^STATE=UNOBSERVABLE reason=recorded_review_invalid$" \
  "$SCRIPT" verify --repo StatPan/test --pr 191 --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main --reviews-file "$TMP_DIR/r_diffrev.json" --policy-file "$POLICY_FILE"

# Malformed trusted receipt blocks until superseded by same recorder
BAD_BODY="<!-- gira:independent-review/v1 --> {not-json"
SUPERSEDE_BODY="$(make_receipt_body '{"supersedes_review_ids":[117]}')"
write_reviews "$TMP_DIR/r_malformed_open.json" \
  "$(make_review_obj 117 COMMENTED "$HEAD_A" StatPan "$TS_1" "$BAD_BODY")" \
  "$(make_review_obj 118 COMMENTED "$HEAD_A" StatPan "$TS_2" "$GO_BODY")"
expect_exit_stdout "verify malformed trusted receipt blocks plain GO -> exit 1" 1 "^STATE=UNOBSERVABLE reason=recorded_review_invalid$" \
  "$SCRIPT" verify --repo StatPan/test --pr 191 --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main --reviews-file "$TMP_DIR/r_malformed_open.json" --policy-file "$POLICY_FILE"

write_reviews "$TMP_DIR/r_superseded.json" \
  "$(make_review_obj 117 COMMENTED "$HEAD_A" StatPan "$TS_1" "$BAD_BODY")" \
  "$(make_review_obj 119 COMMENTED "$HEAD_A" StatPan "$TS_2" "$SUPERSEDE_BODY")"
expect_exit_stdout "verify malformed receipt superseded by same recorder -> exit 0" 0 "^STATE=APPROVED review_id=119 " \
  "$SCRIPT" verify --repo StatPan/test --pr 191 --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main --reviews-file "$TMP_DIR/r_superseded.json" --policy-file "$POLICY_FILE"

# Active CHANGES_REQUESTED review blocks even with valid GO receipt
write_reviews "$TMP_DIR/r_cr.json" \
  "$(make_review_obj 120 COMMENTED "$HEAD_A" StatPan "$TS_1" "$GO_BODY")" \
  "$(make_review_obj 121 CHANGES_REQUESTED "$HEAD_A" other-reviewer "$TS_2" "Please fix.")"
expect_exit_stdout "verify active CHANGES_REQUESTED blocks -> exit 3" 3 "^STATE=CHANGES_REQUIRED reason=review_changes_requested$" \
  "$SCRIPT" verify --repo StatPan/test --pr 191 --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main --reviews-file "$TMP_DIR/r_cr.json" --policy-file "$POLICY_FILE"

# GO acceptance_checks & falsification enforcement (code review alone never yields GO)
NO_ACC_BODY="$(make_receipt_body '{"acceptance_checks":"__DELETE__"}')"
write_reviews "$TMP_DIR/r_no_acc.json" "$(make_review_obj 130 COMMENTED "$HEAD_A" StatPan "$TS_1" "$NO_ACC_BODY")"
expect_exit_stdout "verify GO missing acceptance_checks -> exit 3" 3 "^STATE=CHANGES_REQUIRED reason=go_missing_acceptance_evidence$" \
  "$SCRIPT" verify --repo StatPan/test --pr 191 --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main --reviews-file "$TMP_DIR/r_no_acc.json" --policy-file "$POLICY_FILE"

EMPTY_ACC_BODY="$(make_receipt_body '{"acceptance_checks":[]}')"
write_reviews "$TMP_DIR/r_empty_acc.json" "$(make_review_obj 131 COMMENTED "$HEAD_A" StatPan "$TS_1" "$EMPTY_ACC_BODY")"
expect_exit_stdout "verify GO empty acceptance_checks -> exit 3" 3 "^STATE=CHANGES_REQUIRED reason=go_missing_acceptance_evidence$" \
  "$SCRIPT" verify --repo StatPan/test --pr 191 --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main --reviews-file "$TMP_DIR/r_empty_acc.json" --policy-file "$POLICY_FILE"

UNMET_ACC_BODY="$(make_receipt_body '{"acceptance_checks":[{"criterion":"c1","command_or_input":"cmd","observed_output":"fail","met":false,"environment":"live"}]}')"
write_reviews "$TMP_DIR/r_unmet_acc.json" "$(make_review_obj 132 COMMENTED "$HEAD_A" StatPan "$TS_1" "$UNMET_ACC_BODY")"
expect_exit_stdout "verify GO unmet acceptance criterion -> exit 3" 3 "^STATE=CHANGES_REQUIRED reason=go_unmet_acceptance_criterion$" \
  "$SCRIPT" verify --repo StatPan/test --pr 191 --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main --reviews-file "$TMP_DIR/r_unmet_acc.json" --policy-file "$POLICY_FILE"

EMPTY_OUT_BODY="$(make_receipt_body '{"acceptance_checks":[{"criterion":"c1","command_or_input":"cmd","observed_output":"   ","met":true,"environment":"live"}]}')"
write_reviews "$TMP_DIR/r_empty_out.json" "$(make_review_obj 133 COMMENTED "$HEAD_A" StatPan "$TS_1" "$EMPTY_OUT_BODY")"
expect_exit_stdout "verify GO empty observed_output -> exit 3" 3 "^STATE=CHANGES_REQUIRED reason=go_incomplete_acceptance_evidence$" \
  "$SCRIPT" verify --repo StatPan/test --pr 191 --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main --reviews-file "$TMP_DIR/r_empty_out.json" --policy-file "$POLICY_FILE"

SUB_NO_SCOPE_BODY="$(make_receipt_body '{"acceptance_checks":[{"criterion":"c1","command_or_input":"cmd","observed_output":"ok","met":true,"environment":"substitute"}]}')"
write_reviews "$TMP_DIR/r_sub_noscope.json" "$(make_review_obj 134 COMMENTED "$HEAD_A" StatPan "$TS_1" "$SUB_NO_SCOPE_BODY")"
expect_exit_stdout "verify GO substitute without substitute_scope -> exit 3" 3 "^STATE=CHANGES_REQUIRED reason=go_incomplete_acceptance_evidence$" \
  "$SCRIPT" verify --repo StatPan/test --pr 191 --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main --reviews-file "$TMP_DIR/r_sub_noscope.json" --policy-file "$POLICY_FILE"

SUB_OK_BODY="$(make_receipt_body '{"acceptance_checks":[{"criterion":"c1","command_or_input":"cmd","observed_output":"ok","met":true,"environment":"substitute","substitute_scope":"mock gh HTTP only; live GitHub API not called"}]}')"
write_reviews "$TMP_DIR/r_sub_ok.json" "$(make_review_obj 135 COMMENTED "$HEAD_A" StatPan "$TS_1" "$SUB_OK_BODY")"
expect_exit_stdout "verify GO substitute with substitute_scope -> exit 0" 0 "^STATE=APPROVED review_id=135 " \
  "$SCRIPT" verify --repo StatPan/test --pr 191 --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main --reviews-file "$TMP_DIR/r_sub_ok.json" --policy-file "$POLICY_FILE"

NO_FALS_BODY="$(make_receipt_body '{"falsification":"__DELETE__"}')"
write_reviews "$TMP_DIR/r_no_fals.json" "$(make_review_obj 136 COMMENTED "$HEAD_A" StatPan "$TS_1" "$NO_FALS_BODY")"
expect_exit_stdout "verify GO missing falsification -> exit 3" 3 "^STATE=CHANGES_REQUIRED reason=go_missing_falsification$" \
  "$SCRIPT" verify --repo StatPan/test --pr 191 --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main --reviews-file "$TMP_DIR/r_no_fals.json" --policy-file "$POLICY_FILE"

# Large payload (>150KB) via temp file
python3 - "$TMP_DIR/r_large.json" "$HEAD_A" "$TS_1" "$TS_2" "$GO_BODY" <<'PY'
import json, sys
path, head, ts1, ts2, go_body = sys.argv[1:6]
data = [
    {"id": 200, "state": "COMMENTED", "commit_id": head, "user": {"login": "bot"}, "submitted_at": ts1, "body": "x" * 150000},
    {"id": 201, "state": "COMMENTED", "commit_id": head, "user": {"login": "StatPan"}, "submitted_at": ts2, "body": go_body},
]
with open(path, "w", encoding="utf-8") as f:
    json.dump(data, f)
PY
expect_exit_stdout "verify handles 150KB+ reviews JSON via temp file -> exit 0" 0 "^STATE=APPROVED review_id=201 " \
  "$SCRIPT" verify --repo StatPan/test --pr 191 --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main --reviews-file "$TMP_DIR/r_large.json" --policy-file "$POLICY_FILE"

# =====================================================================
# 7. verify live mode (mock gh: base-commit policy, remote head/base, --slurp)
# =====================================================================
unset REVIEW_GATE_ALLOW_TEST_FIXTURES
POLICY_B64="$(base64 -w0 "$POLICY_FILE")"
REV_JSON_ESC="$(cat "$TMP_DIR/r_go.json")"

GH_OK_BIN="$TMP_DIR/gh-ok"
MERGE_LOG="$TMP_DIR/merge.log"
mkdir -p "$GH_OK_BIN"
cat <<EOF > "$GH_OK_BIN/gh"
#!/usr/bin/env bash
if [[ "\$1" == "pr" && "\$2" == "merge" ]]; then
  echo "\$*" >> "$MERGE_LOG"
  exit 0
fi
if [[ "\$*" == *"/pulls/191/reviews"* ]]; then
  echo '[${REV_JSON_ESC}]'
  exit 0
fi
if [[ "\$*" == *"/pulls/191"* ]]; then
  echo '{"head":{"sha":"${HEAD_A}"},"base":{"sha":"${BASE_A}","ref":"main"}}'
  exit 0
fi
if [[ "\$*" == *"/git/ref/heads/main"* ]]; then
  echo "${BASE_A}"
  exit 0
fi
if [[ "\$*" == *"/contents/config/independent-review-gate.v1.json"* && "\$*" == *"ref=${BASE_A}"* ]]; then
  echo '{"type":"file","path":"config/independent-review-gate.v1.json","encoding":"base64","content":"${POLICY_B64}"}'
  exit 0
fi
exit 1
EOF
chmod +x "$GH_OK_BIN/gh"

expect_exit_stdout "verify live reads base-commit policy + paginated slurp -> exit 0" 0 "^STATE=APPROVED review_id=101 recorder=StatPan reviewer_id=reviewer-run-1 head=${HEAD_A} base=${BASE_A}$" \
  env PATH="$GH_OK_BIN:$PATH" "$SCRIPT" verify --repo StatPan/test --pr 191

expect_exit_stdout "verify live remote head mismatch -> exit 1" 1 "^STATE=UNOBSERVABLE reason=head_mismatch$" \
  env PATH="$GH_OK_BIN:$PATH" "$SCRIPT" verify --repo StatPan/test --pr 191 --head "$HEAD_B"

# Missing base-commit policy fails closed
GH_NOPOL_BIN="$TMP_DIR/gh-nopol"
mkdir -p "$GH_NOPOL_BIN"
cat <<EOF > "$GH_NOPOL_BIN/gh"
#!/usr/bin/env bash
if [[ "\$1" == "pr" && "\$2" == "merge" ]]; then
  echo "\$*" >> "$MERGE_LOG"
  exit 0
fi
if [[ "\$*" == *"/git/ref/heads/main"* ]]; then
  echo "${BASE_A}"
  exit 0
fi
if [[ "\$*" == *"/pulls/191"* && "\$*" != *"/reviews"* ]]; then
  echo '{"head":{"sha":"${HEAD_A}"},"base":{"sha":"${BASE_A}","ref":"main"}}'
  exit 0
fi
exit 1
EOF
chmod +x "$GH_NOPOL_BIN/gh"
expect_exit_stdout "verify live missing base-commit policy fails closed -> exit 1" 1 "^STATE=UNOBSERVABLE reason=review_policy_not_configured$" \
  env PATH="$GH_NOPOL_BIN:$PATH" "$SCRIPT" verify --repo StatPan/test --pr 191

# Stale base SHA vs live base branch tip fails closed
GH_STALE_BASE_BIN="$TMP_DIR/gh-stale-base"
mkdir -p "$GH_STALE_BASE_BIN"
cat <<EOF > "$GH_STALE_BASE_BIN/gh"
#!/usr/bin/env bash
if [[ "\$1" == "pr" && "\$2" == "merge" ]]; then
  echo "\$*" >> "$MERGE_LOG"
  exit 0
fi
if [[ "\$*" == *"/git/ref/heads/main"* ]]; then
  echo "${BASE_B}"
  exit 0
fi
if [[ "\$*" == *"/pulls/191"* && "\$*" != *"/reviews"* ]]; then
  echo '{"head":{"sha":"${HEAD_A}"},"base":{"sha":"${BASE_A}","ref":"main"}}'
  exit 0
fi
if [[ "\$*" == *"/pulls/191/reviews"* ]]; then
  echo '[${REV_JSON_ESC}]'
  exit 0
fi
if [[ "\$*" == *"/contents/config/independent-review-gate.v1.json"* ]]; then
  echo '{"type":"file","path":"config/independent-review-gate.v1.json","encoding":"base64","content":"${POLICY_B64}"}'
  exit 0
fi
exit 1
EOF
chmod +x "$GH_STALE_BASE_BIN/gh"

expect_exit_stdout "verify live stale base_sha vs live base tip -> exit 1" 1 "^STATE=UNOBSERVABLE reason=base_sha_stale$" \
  env PATH="$GH_STALE_BASE_BIN:$PATH" "$SCRIPT" verify --repo StatPan/test --pr 191

# =====================================================================
# 8. merge subcommand: pins --match-head-commit on GO, blocks on failure
# =====================================================================
: > "$MERGE_LOG"
run_capture env PATH="$GH_OK_BIN:$PATH" "$SCRIPT" merge --repo StatPan/test --pr 191
if [ "$LAST_RC" -eq 0 ] && grep -q -- "--match-head-commit ${HEAD_A}" "$MERGE_LOG"; then
  record_pass "merge pins --match-head-commit to verified head SHA on GO"
else
  record_fail "merge failed rc=$LAST_RC log=$(cat "$MERGE_LOG") out=$LAST_OUT err=$LAST_ERR"
fi

: > "$MERGE_LOG"
run_capture env PATH="$GH_NOPOL_BIN:$PATH" "$SCRIPT" merge --repo StatPan/test --pr 191
if [ "$LAST_RC" -eq 1 ] && [ ! -s "$MERGE_LOG" ]; then
  record_pass "merge does NOT invoke gh pr merge when verify fails"
else
  record_fail "merge should have blocked rc=$LAST_RC log=$(cat "$MERGE_LOG")"
fi

: > "$MERGE_LOG"
run_capture env PATH="$GH_STALE_BASE_BIN:$PATH" "$SCRIPT" merge --repo StatPan/test --pr 191
if [ "$LAST_RC" -eq 1 ] && [ ! -s "$MERGE_LOG" ]; then
  record_pass "merge does NOT invoke gh pr merge when base_sha is stale"
else
  record_fail "merge should have blocked on stale base rc=$LAST_RC log=$(cat "$MERGE_LOG")"
fi

# =====================================================================
# 9. check-stale-base-policy.sh (portable CI guard)
# =====================================================================
STALE_GUARD="$(cd "$(dirname "$0")" && pwd)/check-stale-base-policy.sh"
TEST_REPO="$TMP_DIR/stale-repo"
mkdir -p "$TEST_REPO/.gira" "$TEST_REPO/config"
git -C "$TEST_REPO" init -q -b main
git -C "$TEST_REPO" config user.email "test@example.com"
git -C "$TEST_REPO" config user.name "Test"
echo "initial" > "$TEST_REPO/README.md"
echo "finish_review_policy: none" > "$TEST_REPO/.gira/config.yaml"
git -C "$TEST_REPO" add README.md .gira/config.yaml
git -C "$TEST_REPO" commit -qm "base"
C_BASE="$(git -C "$TEST_REPO" rev-parse HEAD)"

echo "docs update" >> "$TEST_REPO/README.md"
git -C "$TEST_REPO" add README.md
git -C "$TEST_REPO" commit -qm "non-policy change"
C_NONPOL="$(git -C "$TEST_REPO" rev-parse HEAD)"

echo '{"schema_version":"independent-review-gate/v1"}' > "$TEST_REPO/config/independent-review-gate.v1.json"
git -C "$TEST_REPO" add config/independent-review-gate.v1.json
git -C "$TEST_REPO" commit -qm "add gate file"
C_GATE="$(git -C "$TEST_REPO" rev-parse HEAD)"

echo "finish_review_policy: required_or_recorded_independent" > "$TEST_REPO/.gira/config.yaml"
git -C "$TEST_REPO" add .gira/config.yaml
git -C "$TEST_REPO" commit -qm "enable policy"
C_POL="$(git -C "$TEST_REPO" rev-parse HEAD)"

expect_exit_stdout "stale-base guard same commit -> exit 0" 0 "^BASE_POLICY_CURRENT$" \
  bash "$STALE_GUARD" --repo-dir "$TEST_REPO" --base-sha "$C_BASE" --live-base-sha "$C_BASE"
expect_exit_stdout "stale-base guard non-policy commit -> exit 0" 0 "^BASE_POLICY_CURRENT$" \
  bash "$STALE_GUARD" --repo-dir "$TEST_REPO" --base-sha "$C_BASE" --live-base-sha "$C_NONPOL"
expect_exit_stdout "stale-base guard gate file added -> exit 1" 1 "^STALE_BASE_POLICY_DRIFT changed=config/independent-review-gate.v1.json$" \
  bash "$STALE_GUARD" --repo-dir "$TEST_REPO" --base-sha "$C_BASE" --live-base-sha "$C_GATE"
expect_exit_stdout "stale-base guard config.yaml changed -> exit 1" 1 "^STALE_BASE_POLICY_DRIFT changed=\.gira/config\.yaml$" \
  bash "$STALE_GUARD" --repo-dir "$TEST_REPO" --base-sha "$C_GATE" --live-base-sha "$C_POL"

# Non-linear divergent branches: identical policy blobs -> exit 0, differing blob -> exit 1
git -C "$TEST_REPO" checkout -qb alt-same "$C_POL"
echo "divergent non-policy" >> "$TEST_REPO/README.md"
git -C "$TEST_REPO" add README.md
git -C "$TEST_REPO" commit -qm "divergent same policy"
C_DIV_SAME="$(git -C "$TEST_REPO" rev-parse HEAD)"

git -C "$TEST_REPO" checkout -qb alt-diff "$C_POL"
echo '{"schema_version":"independent-review-gate/v1","allowed_recorders":["other"]}' > "$TEST_REPO/config/independent-review-gate.v1.json"
git -C "$TEST_REPO" add config/independent-review-gate.v1.json
git -C "$TEST_REPO" commit -qm "divergent diff policy"
C_DIV_DIFF="$(git -C "$TEST_REPO" rev-parse HEAD)"

expect_exit_stdout "stale-base guard non-linear identical policy blobs -> exit 0" 0 "^BASE_POLICY_CURRENT$" \
  bash "$STALE_GUARD" --repo-dir "$TEST_REPO" --base-sha "$C_POL" --live-base-sha "$C_DIV_SAME"
expect_exit_stdout "stale-base guard non-linear differing policy blob -> exit 1" 1 "^STALE_BASE_POLICY_DRIFT changed=config/independent-review-gate\.v1\.json$" \
  bash "$STALE_GUARD" --repo-dir "$TEST_REPO" --base-sha "$C_DIV_SAME" --live-base-sha "$C_DIV_DIFF"

echo "SUMMARY: PASS=$PASS FAIL=$FAIL"
[ "$FAIL" -eq 0 ]
