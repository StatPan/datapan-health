#!/usr/bin/env bash
set -euo pipefail

# Portable conformance test suite for the canonical Independent Review Gate CLI
# (gira:independent-review/v1 PR review receipts + isolated reviewer execution).
# Verifies exit codes, side effects (mock call counts), combined stdout+stderr
# zero legacy verdict words, status state separation (completed != approval),
# base-commit policy enforcement, strict JSON schema/independence checks,
# persistent blocking findings, malformed supersession, active CHANGES_REQUESTED,
# >150KB payloads, strict Gira contract parity, and mocked-gh live verification.

ROOT_DIR="$(cd "$(dirname "$0")/.." && pwd)"
if [ -x "$ROOT_DIR/.venv/bin/python3" ]; then
  export PATH="$ROOT_DIR/.venv/bin:$PATH"
fi
SCRIPT="$ROOT_DIR/scripts/request-astra-review.sh"
PASS=0
FAIL=0
SKIP=0
cleanup_tmp_python() {
  local mode="$1"
  local target="$2"
  command -v python3 >/dev/null 2>&1 || return 127
  python3 -B -I - "$mode" "$TMP_DIR_REAL" "$TMP_DIR_SNAPSHOT" "$target" <<'PY'
import os
import shutil
import stat
import sys

mode, root, expected_id, target = sys.argv[1:5]

def reject(code=2):
    sys.exit(code)

if not root or root != os.path.realpath(root) or root in ("/", "/tmp", "/var/tmp"):
    reject()
try:
    root_st = os.lstat(root)
except OSError:
    reject()
if stat.S_ISLNK(root_st.st_mode) or not stat.S_ISDIR(root_st.st_mode):
    reject()
if f"{root_st.st_dev}:{root_st.st_ino}" != expected_id:
    reject()

if mode == "all":
    if target != root:
        reject()
elif mode == "child":
    if not target or target == root or os.path.dirname(target) != root:
        reject()
    base = os.path.basename(target)
    if base in ("", ".", ".."):
        reject()
else:
    reject()

try:
    target_st = os.lstat(target)
except FileNotFoundError:
    sys.exit(0)
except OSError:
    reject()
if stat.S_ISLNK(target_st.st_mode):
    reject()
if not (stat.S_ISDIR(target_st.st_mode) or stat.S_ISREG(target_st.st_mode)):
    reject()

def restore_permissions(path):
    try:
        st = os.lstat(path)
    except OSError:
        return
    if stat.S_ISLNK(st.st_mode):
        return
    if stat.S_ISDIR(st.st_mode):
        try:
            os.chmod(path, st.st_mode | stat.S_IRWXU, follow_symlinks=False)
        except OSError:
            pass
        try:
            with os.scandir(path) as entries_iter:
                entries = list(entries_iter)
        except OSError:
            return
        for entry in entries:
            try:
                if entry.is_symlink():
                    continue
                if entry.is_dir(follow_symlinks=False):
                    restore_permissions(entry.path)
            except OSError:
                continue

restore_permissions(target)
try:
    if stat.S_ISDIR(target_st.st_mode):
        shutil.rmtree(target)
    else:
        os.unlink(target)
except OSError:
    reject(3)
PY
}

restore_tmp_permissions_shell() {
  local path="$1"
  [ -L "$path" ] && return 0
  [ -d "$path" ] || return 0
  chmod u+rwx -- "$path" 2>/dev/null || true
  local child
  for child in "$path"/* "$path"/.[!.]* "$path"/..?*; do
    [ -e "$child" ] || [ -L "$child" ] || continue
    [ -L "$child" ] && continue
    restore_tmp_permissions_shell "$child"
  done
}

tmp_root_matches_snapshot() {
  [ -n "${TMP_DIR_REAL:-}" ] && [ -n "${TMP_DIR_SNAPSHOT:-}" ] || return 1
  [ ! -L "$TMP_DIR_REAL" ] && [ -d "$TMP_DIR_REAL" ] || return 1
  local current_id
  current_id="$(stat -c '%d:%i' -- "$TMP_DIR_REAL" 2>/dev/null)" || return 1
  [ "$current_id" = "$TMP_DIR_SNAPSHOT" ]
}

cleanup_tmp_path() {
  local target="${1:-}"
  [ -n "$target" ] || return 0
  tmp_root_matches_snapshot || return 0
  case "$target" in
    "$TMP_DIR_REAL"/?*) ;;
    *) return 0 ;;
  esac
  local name="${target#"$TMP_DIR_REAL"/}"
  case "$name" in
    ""|"."|".."|*/*) return 0 ;;
  esac
  [ -L "$target" ] && return 0
  [ -e "$target" ] || return 0
  if command -v python3 >/dev/null 2>&1; then
    cleanup_tmp_python child "$target" >/dev/null 2>&1 || true
  else
    restore_tmp_permissions_shell "$target"
    rm -rf -- "$target" 2>/dev/null || true
  fi
}

cleanup_all_tmp() {
  local status="${1:-0}"
  trap - EXIT INT TERM
  if tmp_root_matches_snapshot; then
    if command -v python3 >/dev/null 2>&1; then
      cleanup_tmp_python all "$TMP_DIR_REAL" >/dev/null 2>&1 || true
    else
      restore_tmp_permissions_shell "$TMP_DIR_REAL"
      rm -rf -- "$TMP_DIR_REAL" 2>/dev/null || true
    fi
  fi
  exit "$status"
}

TMP_PARENT_RAW="${TMPDIR:-/tmp}"
[ -n "$TMP_PARENT_RAW" ] && [ "$TMP_PARENT_RAW" != "/" ] || {
  printf 'error: unsafe temp parent rejected\n' >&2
  exit 1
}
TMP_PARENT="$(CDPATH= cd -P -- "$TMP_PARENT_RAW" 2>/dev/null && pwd -P)" || {
  printf 'error: could not resolve temp parent\n' >&2
  exit 1
}
[ -n "$TMP_PARENT" ] && [ "$TMP_PARENT" != "/" ] && [ -d "$TMP_PARENT" ] && [ ! -L "$TMP_PARENT" ] || {
  printf 'error: unsafe temp parent rejected\n' >&2
  exit 1
}
TMP_PREFIX="datapan-health-astra-review-test."
TMP_DIR="$(mktemp -d "$TMP_PARENT/${TMP_PREFIX}XXXXXXXX")" || {
  printf 'error: could not create temp directory\n' >&2
  exit 1
}
case "$TMP_DIR" in
  "$TMP_PARENT/$TMP_PREFIX"?*) TMP_REMAINDER="${TMP_DIR#"$TMP_PARENT/$TMP_PREFIX"}" ;;
  *) TMP_REMAINDER="" ;;
esac
case "$TMP_REMAINDER" in
  ""|*/*) TMP_REMAINDER="" ;;
esac
if [ -z "$TMP_REMAINDER" ] || [ -L "$TMP_DIR" ] || [ ! -d "$TMP_DIR" ]; then
  printf 'error: unsafe temp directory rejected: %s\n' "$TMP_DIR" >&2
  exit 1
fi
TMP_DIR_REAL="$(CDPATH= cd -P -- "$TMP_DIR" 2>/dev/null && pwd -P)" || {
  printf 'error: could not resolve temp directory\n' >&2
  exit 1
}
if [ "$TMP_DIR_REAL" != "$TMP_DIR" ] \
  || [ "$TMP_DIR_REAL" = "/" ] \
  || [ "$TMP_DIR_REAL" = "/tmp" ] \
  || [ "$TMP_DIR_REAL" = "/var/tmp" ] \
  || [ "$TMP_DIR_REAL" = "${HOME:-}" ] \
  || [ "$TMP_DIR_REAL" = "$TMP_PARENT" ]; then
  printf 'error: unsafe temp directory rejected: %s\n' "$TMP_DIR_REAL" >&2
  exit 1
fi
TMP_DIR_SNAPSHOT="$(stat -c '%d:%i' -- "$TMP_DIR_REAL")"
readonly TMP_PARENT TMP_PREFIX TMP_DIR TMP_DIR_REAL TMP_DIR_SNAPSHOT
trap 'cleanup_all_tmp $?' EXIT
trap 'cleanup_all_tmp 130' INT
trap 'cleanup_all_tmp 143' TERM
printf 'Review test artifacts: %s (removed on exit)\n' "$TMP_DIR" >&2
REAL_GIRA="$(command -v gira || true)"
export REAL_GIRA
TEST_XDG_CONFIG_HOME="$TMP_DIR/xdg-config"
mkdir -p "$TEST_XDG_CONFIG_HOME"
export TEST_XDG_CONFIG_HOME
GIRA_BACKEND="$TMP_DIR/gira-backend"
cat <<'EOF' > "$GIRA_BACKEND"
#!/usr/bin/env bash
set -euo pipefail
if [ -z "${XDG_CONFIG_HOME+x}" ]; then
  export XDG_CONFIG_HOME="${TEST_XDG_CONFIG_HOME:?}"
fi
exec "${REAL_GIRA:?}" "$@"
EOF
chmod +x "$GIRA_BACKEND"
export GIRA_BACKEND
ISO_DIR="$TMP_DIR/isolated-clone"
git clone -q --no-local "$ROOT_DIR" "$ISO_DIR"
ISO_REAL="$(cd "$ISO_DIR" && pwd -P)"
REQ_HEAD="$(git -C "$ISO_DIR" rev-parse HEAD)"

HEAD_A="aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
HEAD_B="bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
BASE_A="1111111111111111111111111111111111111111"
BASE_B="2222222222222222222222222222222222222222"
TS_1="2026-12-23T09:00:00Z"
TS_2="2026-12-23T09:10:00Z"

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

CASE_DUP_POLICY="$TMP_DIR/policy-case-duplicate.json"
cat <<'EOF' > "$CASE_DUP_POLICY"
{
  "schema_version": "independent-review-gate/v1",
  "policy": "required_or_recorded_independent",
  "allowed_recorders": ["StatPan", "statpan"],
  "allowed_base_branches": ["main"]
}
EOF

MALFORMED_CONFIG="$TMP_DIR/base-config-malformed.yaml"
cat <<'EOF' > "$MALFORMED_CONFIG"
repo: StatPan/test
finish_review_policy: required_or_recorded_independent
recorded_review:
  allowed_recorders: [StatPan, "unterminated
EOF

# Shared spy gira/gh binaries and request launch fixtures
SPY_BIN="$TMP_DIR/spy-bin"
SPY_LOG="$TMP_DIR/gira-calls.log"
REQ_GH_LOG="$TMP_DIR/request-gh-calls.log"
REQ_GH_PR_JSON="$TMP_DIR/req-pr.json"
REQ_GIRA_DRYRUN_JSON="$TMP_DIR/req-dryrun.json"
DRYRUN_RENDER="$TMP_DIR/render-dryrun.py"
APPLY_VERIFY="$TMP_DIR/verify-apply-preview.py"
APPLY_LAUNCH_LOG="$TMP_DIR/apply-launch.log"
export SPY_LOG REQ_GH_LOG REQ_GH_PR_JSON REQ_GIRA_DRYRUN_JSON DRYRUN_RENDER APPLY_VERIFY APPLY_LAUNCH_LOG
cat <<'PY' > "$DRYRUN_RENDER"
import json, sys
path, *args = sys.argv[1:]
with open(path, "r", encoding="utf-8") as f:
    raw = f.read()
try:
    data = json.loads(raw)
except Exception:
    sys.stdout.write(raw)
    sys.exit(0)
manifest = data.get("manifest") if isinstance(data, dict) else None
# The default fixture leaves run_id as a sentinel and echoes the requested --id,
# matching an actual Gira dry-run manifest. A test that intentionally supplies a
# different run_id overrides the sentinel and is preserved for mismatch checking.
if isinstance(manifest, dict) and manifest.get("run_id") == "reviewer-run-fixture":
    for i, arg in enumerate(args):
        if arg == "--id" and i + 1 < len(args):
            manifest["run_id"] = args[i + 1]
            break
json.dump(data, sys.stdout)
PY
cat <<'PY' > "$APPLY_VERIFY"
import json, os, sys

def fail(reason):
    print("apply_preview_" + reason, file=sys.stderr)
    sys.exit(65)

def fold(value):
    return value.strip().lower() if isinstance(value, str) else None

args = sys.argv[1:]
if len(args) < 3 or args[0] != "run" or args[1] != "start":
    fail("command")
ticket = args[2]
flags = set()
values = {}
i = 3
while i < len(args):
    arg = args[i]
    if arg in ("--apply", "--exec", "--json", "--verify-local"):
        flags.add(arg)
        i += 1
    elif arg in ("--repo", "--role", "--id", "--context", "--workdir", "--from-preview", "--state-root", "--profile", "--executor"):
        if i + 1 >= len(args):
            fail("missing_value:" + arg)
        values[arg] = args[i + 1]
        i += 2
    else:
        fail("unexpected_arg:" + arg)
if not {"--apply", "--exec", "--json"}.issubset(flags):
    fail("missing_apply_flags")
if "--verify-local" not in flags:
    fail("missing_verify_local")
preview_path = values.get("--from-preview")
if not preview_path or not os.path.isabs(preview_path) or not os.path.isfile(preview_path):
    fail("missing_from_preview")
try:
    with open(preview_path, "r", encoding="utf-8") as f:
        data = json.load(f)
except Exception:
    fail("invalid_json")
if not isinstance(data, dict) or data.get("dry_run") is not True:
    fail("not_dry_run")
manifest = data.get("manifest")
if not isinstance(manifest, dict):
    fail("missing_manifest")
try:
    with open(os.environ["REQ_GH_PR_JSON"], "r", encoding="utf-8") as f:
        pr = json.load(f)
except Exception:
    fail("remote_unreadable")
pr_number = pr.get("number")
pr_head = pr.get("headRefOid")
pr_base_sha = pr.get("baseRefOid")
pr_base_ref = pr.get("baseRefName")
if type(pr_number) is not int or not isinstance(pr_head, str) or not isinstance(pr_base_sha, str) or not isinstance(pr_base_ref, str):
    fail("remote_invalid")
repo = values.get("--repo", "")
role = values.get("--role", "")
run_id = values.get("--id", "")
workdir = values.get("--workdir", "")
if fold(manifest.get("repo")) != repo.lower():
    fail("mismatch:repo")
if type(manifest.get("ticket")) is not int or str(manifest.get("ticket")) != str(ticket):
    fail("mismatch:ticket")
if manifest.get("role") != role:
    fail("mismatch:role")
if manifest.get("run_id") != run_id:
    fail("mismatch:run_id")
if type(manifest.get("pull_request")) is not int or manifest.get("pull_request") != pr_number:
    fail("mismatch:pull_request")
if fold(manifest.get("head_sha")) != fold(pr_head):
    fail("mismatch:head_sha")
if fold(manifest.get("base_sha")) != fold(pr_base_sha):
    fail("mismatch:base_sha")
if manifest.get("base_ref") != pr_base_ref:
    fail("mismatch:base_ref")
manifest_workdir = manifest.get("work_dir")
if not isinstance(manifest_workdir, str) or not os.path.isabs(manifest_workdir) or not os.path.exists(manifest_workdir):
    fail("mismatch:work_dir")
if manifest_workdir != workdir or os.path.realpath(manifest_workdir) != os.path.realpath(workdir):
    fail("mismatch:work_dir")
PY
mkdir -p "$SPY_BIN"
cat <<'EOF' > "$SPY_BIN/gira"
#!/usr/bin/env bash
if [[ "${1-}" == "config" && "${2-}" == "storage" ]]; then
  exec "${GIRA_BACKEND:?}" "$@"
fi
echo "$*" >> "$SPY_LOG"
if [[ "$*" == *"--dry-run"* ]]; then
  python3 "${DRYRUN_RENDER:?}" "${REQ_GIRA_DRYRUN_JSON:?}" "$@"
  exit 0
fi
if ! python3 "${APPLY_VERIFY:?}" "$@"; then
  exit 65
fi
printf 'LAUNCHED\n' >> "${APPLY_LAUNCH_LOG:?}"
exit 0
EOF
cat <<'EOF' > "$SPY_BIN/gh"
#!/usr/bin/env bash
echo "$*" >> "${REQ_GH_LOG:?}"
if [[ "$1" == "pr" && "$2" == "view" ]]; then
  cat "${REQ_GH_PR_JSON:?}"
  exit 0
fi
exit 1
EOF
chmod +x "$SPY_BIN/gira" "$SPY_BIN/gh"

python3 - "$REQ_GH_PR_JSON" "$REQ_GIRA_DRYRUN_JSON" "$REQ_HEAD" "$BASE_A" "$ISO_REAL" <<'PY'
import json, os, sys
pr_path, dry_path, head, base, workdir = sys.argv[1:6]
state_root = os.path.join(os.path.dirname(dry_path), "gira-state-out")
run_dir = os.path.join(state_root, "runs", "reviewer-run-fixture")
with open(pr_path, "w", encoding="utf-8") as f:
    json.dump({
        "number": 191,
        "headRefOid": head,
        "baseRefOid": base,
        "baseRefName": "main",
        "headRefName": "issue-190",
        "state": "OPEN",
    }, f)
with open(dry_path, "w", encoding="utf-8") as f:
    json.dump({
        "schema_version": "gira-run-start-report/v1",
        "dry_run": True,
        "exec": False,
        "manifest": {
            "schema_version": "gira-run/v1",
            "run_id": "reviewer-run-fixture",
            "repo": "StatPan/test",
            "ticket": 190,
            "role": "reviewer",
            "profile": "default",
            "executor": "codex",
            "status": "dry-run",
            "started_at": "2026-12-23T09:00:00Z",
            "work_dir": workdir,
            "pull_request": 191,
            "head_sha": head,
            "base_ref": "main",
            "base_sha": base,
            "manifest_path": os.path.join(run_dir, "manifest.json"),
            "prompt_path": os.path.join(run_dir, "prompt.json"),
            "event_log_path": os.path.join(run_dir, "events.jsonl"),
            "stderr_log_path": os.path.join(run_dir, "stderr.log"),
            "result_path": os.path.join(run_dir, "result.md"),
        },
    }, f)
PY

make_manifest_variant() {
  python3 - "$REQ_GIRA_DRYRUN_JSON" "$1" "$2" "$3" <<'PY'
import json, sys
src, out, field, value_json = sys.argv[1:5]
with open(src, "r", encoding="utf-8") as f:
    data = json.load(f)
data["manifest"][field] = json.loads(value_json)
with open(out, "w", encoding="utf-8") as f:
    json.dump(data, f)
PY
}

make_pr_variant() {
  python3 - "$REQ_GH_PR_JSON" "$1" "$2" "$3" <<'PY'
import json, sys
src, out, field, value_json = sys.argv[1:5]
with open(src, "r", encoding="utf-8") as f:
    data = json.load(f)
data[field] = json.loads(value_json)
with open(out, "w", encoding="utf-8") as f:
    json.dump(data, f)
PY
}

reset_spy() {
  : > "$SPY_LOG"
  : > "$REQ_GH_LOG"
  : > "$APPLY_LAUNCH_LOG"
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

record_skip() {
  echo "[SKIP] $1"
  SKIP=$((SKIP + 1))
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

# Helper to emit a valid Gira receipt JSON wrapped in the marker. Health adds
# no nonstandard receipt fields; per-criterion observation evidence is a separate
# QA requirement linked through inspectable https evidence_refs.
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
    "limitations": ["Per-criterion observation QA evidence is recorded separately on the PR and linked in evidence_refs."],
}
for key, value in overrides.items():
    if value == "__DELETE__":
        receipt.pop(key, None)
    else:
        receipt[key] = value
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
expect_exit_and_no_send "request flag consuming --dry-run" 2 "$SCRIPT" request --pr 191 --ticket 190 --workdir "$ISO_DIR" --head "$REQ_HEAD" --scope "s" --acceptance --dry-run
expect_exit_and_no_send "request flag consuming --scope" 2 "$SCRIPT" request --pr --scope "s" --acceptance "a" --ticket 190 --workdir "$ISO_DIR" --head "$REQ_HEAD"
expect_exit_and_no_send "request whitespace-only scope" 2 "$SCRIPT" request --pr 191 --ticket 190 --workdir "$ISO_DIR" --head "$REQ_HEAD" --scope "   " --acceptance "a"
expect_exit_and_no_send "request newline-only acceptance" 2 "$SCRIPT" request --pr 191 --ticket 190 --workdir "$ISO_DIR" --head "$REQ_HEAD" --scope "s" --acceptance $'\n\t \n'
expect_exit_and_no_send "request mix flag and positional" 2 "$SCRIPT" request --pr 191 "p" "s" "a"
expect_exit_and_no_send "request invalid head sha" 2 "$SCRIPT" request --pr 191 --ticket 190 --workdir "$ISO_DIR" --head "short-sha" --scope "s" --acceptance "a"
expect_exit_and_no_send "request whitespace positional PR" 2 "$SCRIPT" request "   " "s" "a" --ticket 190 --workdir "$ISO_DIR"
expect_exit_and_no_send "request tab positional PR" 2 "$SCRIPT" request $'\t' "s" "a" --ticket 190 --workdir "$ISO_DIR"
expect_exit_and_no_send "request newline positional PR" 2 "$SCRIPT" request $'\n' "s" "a" --ticket 190 --workdir "$ISO_DIR"
expect_exit_and_no_send "request empty positional PR" 2 "$SCRIPT" request "" "s" "a" --ticket 190 --workdir "$ISO_DIR"
expect_exit_and_no_send "request branch PR without --ticket" 2 "$SCRIPT" request --repo StatPan/test --pr feature/branch --workdir "$ISO_DIR" --head "$REQ_HEAD" --scope "s" --acceptance "a"
expect_exit_and_no_send "request numeric PR without --ticket (no same-number fallback)" 2 "$SCRIPT" request --repo StatPan/test --pr 191 --workdir "$ISO_DIR" --head "$REQ_HEAD" --scope "s" --acceptance "a"
expect_exit_and_no_send "request invalid --ticket" 2 "$SCRIPT" request --repo StatPan/test --pr 191 --ticket nope --workdir "$ISO_DIR" --head "$REQ_HEAD" --scope "s" --acceptance "a"
expect_exit_and_no_send "request missing --workdir" 2 "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --head "$REQ_HEAD" --scope "s" --acceptance "a"
expect_exit_and_no_send "request workdir original worktree rejected" 2 "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$ROOT_DIR" --head "$REQ_HEAD" --scope "s" --acceptance "a"
expect_exit_and_no_send "request workdir inside original rejected" 2 "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$ROOT_DIR/scripts" --head "$REQ_HEAD" --scope "s" --acceptance "a"
expect_exit_and_no_send "request workdir containing original rejected" 2 "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$(dirname "$ROOT_DIR")" --head "$REQ_HEAD" --scope "s" --acceptance "a"
expect_exit_and_no_send "request workdir clone subdirectory rejected" 2 "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$ISO_DIR/scripts" --head "$REQ_HEAD" --scope "s" --acceptance "a"
touch "$ISO_DIR/dirty-untracked.tmp"
expect_exit_and_no_send "request dirty clone rejected" 2 "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$ISO_DIR" --head "$REQ_HEAD" --scope "s" --acceptance "a"
mv "${ISO_DIR:?}/dirty-untracked.tmp" "${TMP_DIR:?}/dirty-untracked.tmp"

# Shallow clones and clones borrowing objects through alternates are rejected.
SHALLOW_DIR="$TMP_DIR/shallow-clone"
git clone -q --depth 1 "file://$ROOT_DIR" "$SHALLOW_DIR"
if [ "$(git -C "$SHALLOW_DIR" rev-parse --is-shallow-repository)" = "true" ]; then
  expect_exit_and_no_send "request shallow clone rejected" 2 "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$SHALLOW_DIR" --head "$REQ_HEAD" --scope "s" --acceptance "a"
else
  record_fail "test setup could not create shallow clone"
fi
cleanup_tmp_path "$SHALLOW_DIR"

ALT_CLONE="$TMP_DIR/alternates-clone"
git clone -q --no-local "$ROOT_DIR" "$ALT_CLONE"
mkdir -p "$ALT_CLONE/.git/objects/info"
printf '%s\n' "$ISO_DIR/.git/objects" > "$ALT_CLONE/.git/objects/info/alternates"
expect_exit_and_no_send "request clone with object alternates rejected" 2 "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$ALT_CLONE" --head "$REQ_HEAD" --scope "s" --acceptance "a"
cleanup_tmp_path "$ALT_CLONE"

# A failing cleanliness inspection must fail closed, never look like a clean clone.
REAL_GIT="$(command -v git)"
BAD_TREE_BIN="$TMP_DIR/bad-ls-tree-bin"
mkdir -p "$BAD_TREE_BIN"
cat <<EOF > "$BAD_TREE_BIN/git"
#!/usr/bin/env bash
for arg in "\$@"; do
  if [ "\$arg" = "ls-tree" ]; then
    echo "mock git ls-tree failure" >&2
    exit 42
  fi
done
exec "$REAL_GIT" "\$@"
EOF
chmod +x "$BAD_TREE_BIN/git"
reset_spy
run_capture env PATH="$BAD_TREE_BIN:$SPY_BIN:$PATH" "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$ISO_DIR" --head "$REQ_HEAD" --scope "s" --acceptance "a"
if [ "$LAST_RC" -eq 1 ] && [ "$(spy_count)" -eq 0 ] \
  && printf '%s' "$LAST_ERR" | grep -q "could not inspect clone cleanliness"; then
  record_pass "request git ls-tree error fails closed before gira"
else
  record_fail "request git ls-tree error rc=$LAST_RC calls=$(spy_count) out=$LAST_OUT err=$LAST_ERR"
fi
check_no_verdict_words "request git ls-tree error combined stdout+stderr" "$LAST_BOTH"

# Regression F2: assume-unchanged/skip-worktree index flags conceal tracked edits.
ISO_AGENTS_BACKUP="$TMP_DIR/iso-AGENTS.md.orig"
cp "$ISO_DIR/AGENTS.md" "$ISO_AGENTS_BACKUP"

git -C "$ISO_DIR" update-index --assume-unchanged AGENTS.md
printf '\n# concealed edit probe (assume-unchanged)\n' >> "$ISO_DIR/AGENTS.md"
if [ -z "$(git -C "$ISO_DIR" status --porcelain --untracked-files=all)" ]; then
  record_pass "fixture assume-unchanged hides tracked edit from git status"
else
  record_fail "fixture assume-unchanged did not hide tracked edit from git status: $(git -C "$ISO_DIR" status --porcelain --untracked-files=all)"
fi
reset_spy
run_capture env PATH="$SPY_BIN:$PATH" "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$ISO_DIR" --head "$REQ_HEAD" --scope "s" --acceptance "a"
if [ "$LAST_RC" -eq 2 ] && [ "$(spy_count)" -eq 0 ] \
  && printf '%s' "$LAST_ERR" | grep -q "index flags conceal tracked state: assume-unchanged"; then
  record_pass "request clone assume-unchanged edit rejected"
else
  record_fail "request clone assume-unchanged edit rc=$LAST_RC calls=$(spy_count) out=$LAST_OUT err=$LAST_ERR"
fi
check_no_verdict_words "request clone assume-unchanged edit combined stdout+stderr" "$LAST_BOTH"
git -C "$ISO_DIR" update-index --no-assume-unchanged AGENTS.md
cp "$ISO_AGENTS_BACKUP" "$ISO_DIR/AGENTS.md"

if [ -z "$(git -C "$ISO_DIR" status --porcelain --untracked-files=all)" ]; then
  record_pass "fixture assume-unchanged cleanup restored clean clone"
else
  record_fail "fixture assume-unchanged cleanup left dirty clone: $(git -C "$ISO_DIR" status --porcelain --untracked-files=all)"
fi
reset_spy
run_capture env PATH="$SPY_BIN:$PATH" "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$ISO_DIR" --head "$REQ_HEAD" --scope "s" --acceptance "a"
if [ "$LAST_RC" -eq 0 ] && [ "$(spy_count)" -eq 2 ] \
  && printf '%s' "$LAST_OUT" | grep -qE "^REQUEST_SENT request_id=reviewer-run-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8} repo=StatPan/test pr=191 head=${REQ_HEAD}$"; then
  record_pass "request clean clone positive control accepted"
else
  record_fail "request clean clone positive control rc=$LAST_RC calls=$(spy_count) out=$LAST_OUT err=$LAST_ERR"
fi
check_no_verdict_words "request clean clone positive control combined stdout+stderr" "$LAST_BOTH"

git -C "$ISO_DIR" update-index --skip-worktree AGENTS.md
printf '\n# concealed edit probe (skip-worktree)\n' >> "$ISO_DIR/AGENTS.md"
if [ -z "$(git -C "$ISO_DIR" status --porcelain --untracked-files=all)" ]; then
  record_pass "fixture skip-worktree hides tracked edit from git status"
else
  record_fail "fixture skip-worktree did not hide tracked edit from git status: $(git -C "$ISO_DIR" status --porcelain --untracked-files=all)"
fi
reset_spy
run_capture env PATH="$SPY_BIN:$PATH" "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$ISO_DIR" --head "$REQ_HEAD" --scope "s" --acceptance "a"
if [ "$LAST_RC" -eq 2 ] && [ "$(spy_count)" -eq 0 ] \
  && printf '%s' "$LAST_ERR" | grep -q "index flags conceal tracked state: skip-worktree"; then
  record_pass "request clone skip-worktree edit rejected"
else
  record_fail "request clone skip-worktree edit rc=$LAST_RC calls=$(spy_count) out=$LAST_OUT err=$LAST_ERR"
fi
check_no_verdict_words "request clone skip-worktree edit combined stdout+stderr" "$LAST_BOTH"
git -C "$ISO_DIR" update-index --no-skip-worktree AGENTS.md
cp "$ISO_AGENTS_BACKUP" "$ISO_DIR/AGENTS.md"

if [ -z "$(git -C "$ISO_DIR" status --porcelain --untracked-files=all)" ]; then
  record_pass "fixture skip-worktree cleanup restored clean clone"
else
  record_fail "fixture skip-worktree cleanup left dirty clone: $(git -C "$ISO_DIR" status --porcelain --untracked-files=all)"
fi

# A failing index flag inspection must fail closed, never look like a clean clone.
BAD_LSFILES_BIN="$TMP_DIR/bad-lsfiles-bin"
mkdir -p "$BAD_LSFILES_BIN"
cat <<EOF > "$BAD_LSFILES_BIN/git"
#!/usr/bin/env bash
for arg in "\$@"; do
  if [ "\$arg" = "ls-files" ]; then
    echo "mock git ls-files failure" >&2
    exit 42
  fi
done
exec "$REAL_GIT" "\$@"
EOF
chmod +x "$BAD_LSFILES_BIN/git"
reset_spy
run_capture env PATH="$BAD_LSFILES_BIN:$SPY_BIN:$PATH" "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$ISO_DIR" --head "$REQ_HEAD" --scope "s" --acceptance "a"
if [ "$LAST_RC" -eq 1 ] && [ "$(spy_count)" -eq 0 ] \
  && printf '%s' "$LAST_ERR" | grep -q "could not inspect clone index flags"; then
  record_pass "request git ls-files index flag error fails closed before gira"
else
  record_fail "request git ls-files index flag error rc=$LAST_RC calls=$(spy_count) out=$LAST_OUT err=$LAST_ERR"
fi
check_no_verdict_words "request git ls-files index flag error combined stdout+stderr" "$LAST_BOTH"

# Every other clone metadata inspection must also fail closed on command error.
for meta_flag in --show-toplevel --git-common-dir --is-shallow-repository --git-path; do
  META_FAIL_BIN="$TMP_DIR/meta-fail-bin-${meta_flag#--}"
  mkdir -p "$META_FAIL_BIN"
  cat <<EOF > "$META_FAIL_BIN/git"
#!/usr/bin/env bash
for arg in "\$@"; do
  if [ "\$arg" = "$meta_flag" ]; then
    echo "mock git metadata failure ($meta_flag)" >&2
    exit 42
  fi
done
exec "$REAL_GIT" "\$@"
EOF
  chmod +x "$META_FAIL_BIN/git"
  reset_spy
  run_capture env PATH="$META_FAIL_BIN:$SPY_BIN:$PATH" "$SCRIPT" request --dry-run --repo StatPan/test --pr 191 --ticket 190 --workdir "$ISO_DIR" --head "$REQ_HEAD" --scope "s" --acceptance "a"
  if [ "$LAST_RC" -eq 1 ] && [ "$(spy_count)" -eq 0 ] \
    && printf '%s' "$LAST_ERR" | grep -q "could not inspect"; then
    record_pass "request git metadata failure ${meta_flag} fails closed before gira"
  else
    record_fail "request git metadata failure ${meta_flag} rc=$LAST_RC calls=$(spy_count) out=$LAST_OUT err=$LAST_ERR"
  fi
  check_no_verdict_words "request git metadata failure ${meta_flag} combined stdout+stderr" "$LAST_BOTH"
done

expect_workdir_rejected() {
  local name="$1"
  local want="$2"
  local pattern="$3"
  local workdir="$4"
  reset_spy
  run_capture env PATH="$SPY_BIN:$PATH" "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$workdir" --head "$REQ_HEAD" --scope "s" --acceptance "a"
  if [ "$LAST_RC" -eq "$want" ] && [ "$(spy_count)" -eq 0 ] \
    && [ ! -s "$REQ_GH_LOG" ] && [ ! -s "$APPLY_LAUNCH_LOG" ] \
    && printf '%s' "$LAST_ERR" | grep -qF -- "$pattern"; then
    record_pass "$name (exit=$LAST_RC calls=0 gh=0 launch=0)"
  else
    record_fail "$name (want_exit=$want got_exit=$LAST_RC calls=$(spy_count) gh=$(wc -c < "$REQ_GH_LOG" 2>/dev/null || echo 0) launch=$(wc -c < "$APPLY_LAUNCH_LOG" 2>/dev/null || echo 0)) out=$LAST_OUT err=$LAST_ERR"
  fi
  check_no_verdict_words "$name combined stdout+stderr" "$LAST_BOTH"
}

# Review regression: ignored untracked files and nested ignored directories must not pass
# the clean-clone gate, and rejection must not call gh/gira or launch a reviewer.
IGNORED_FILE_CLONE="$TMP_DIR/ignored-untracked-file-clone"
git clone -q --no-local "$ROOT_DIR" "$IGNORED_FILE_CLONE"
printf '%s\n' 'scripts/AGENTS.md' >> "$IGNORED_FILE_CLONE/.git/info/exclude"
printf 'ignored instructions\n' > "$IGNORED_FILE_CLONE/scripts/AGENTS.md"
if [ -z "$(git -C "$IGNORED_FILE_CLONE" status --porcelain --untracked-files=all)" ] \
  && [ -n "$(git -C "$IGNORED_FILE_CLONE" status --porcelain --untracked-files=all --ignored=matching)" ]; then
  record_pass "fixture ignored untracked file hidden from plain git status"
else
  record_fail "fixture ignored untracked file setup plain=[$(git -C "$IGNORED_FILE_CLONE" status --porcelain --untracked-files=all)] ignored=[$(git -C "$IGNORED_FILE_CLONE" status --porcelain --untracked-files=all --ignored=matching)]"
fi
expect_workdir_rejected "request clone ignored untracked file rejected" 2 "must be a clean clone" "$IGNORED_FILE_CLONE"
cleanup_tmp_path "$IGNORED_FILE_CLONE"

IGNORED_DIR_CLONE="$TMP_DIR/ignored-nested-dir-clone"
git clone -q --no-local "$ROOT_DIR" "$IGNORED_DIR_CLONE"
mkdir -p "$IGNORED_DIR_CLONE/docs/generated/nested"
printf '%s\n' 'docs/generated/' >> "$IGNORED_DIR_CLONE/.git/info/exclude"
printf 'ignored nested output\n' > "$IGNORED_DIR_CLONE/docs/generated/nested/file.md"
if [ -z "$(git -C "$IGNORED_DIR_CLONE" status --porcelain --untracked-files=all)" ] \
  && [ -n "$(git -C "$IGNORED_DIR_CLONE" status --porcelain --untracked-files=all --ignored=matching)" ]; then
  record_pass "fixture nested ignored directory hidden from plain git status"
else
  record_fail "fixture nested ignored directory setup plain=[$(git -C "$IGNORED_DIR_CLONE" status --porcelain --untracked-files=all)] ignored=[$(git -C "$IGNORED_DIR_CLONE" status --porcelain --untracked-files=all --ignored=matching)]"
fi
expect_workdir_rejected "request clone nested ignored directory rejected" 2 "must be a clean clone" "$IGNORED_DIR_CLONE"
cleanup_tmp_path "$IGNORED_DIR_CLONE"

# Review regression: a clone-local clean filter can conceal same-size tracked edits from
# git status and index flags. Validation must compare raw file content/modes against the
# unfiltered HEAD tree and must never invoke the clone-specific filter helper.
FILTER_SAME_SIZE_CLONE="$TMP_DIR/filter-same-size-clone"
git clone -q --no-local "$ROOT_DIR" "$FILTER_SAME_SIZE_CLONE"
FILTER_CANONICAL_AGENTS="$TMP_DIR/filter-same-size-canonical-AGENTS.md"
cp "$FILTER_SAME_SIZE_CLONE/AGENTS.md" "$FILTER_CANONICAL_AGENTS"
python3 - "$FILTER_SAME_SIZE_CLONE/AGENTS.md" <<'PY'
import sys
path = sys.argv[1]
with open(path, "rb") as f:
    data = f.read()
probe = b"OFFLINE FILTER PROBE"
if len(data) < len(probe):
    sys.exit(1)
with open(path, "wb") as f:
    f.write(probe + data[len(probe):])
PY
git -C "$FILTER_SAME_SIZE_CLONE" config filter.mask.clean "cat '$FILTER_CANONICAL_AGENTS'"
printf '%s\n' 'AGENTS.md filter=mask' > "$FILTER_SAME_SIZE_CLONE/.git/info/attributes"
FILTER_HEAD_BLOB="$(git -C "$FILTER_SAME_SIZE_CLONE" rev-parse HEAD:AGENTS.md)"
FILTER_RAW_BLOB="$(git -C "$FILTER_SAME_SIZE_CLONE" hash-object --no-filters AGENTS.md)"
FILTER_FILTERED_BLOB="$(git -C "$FILTER_SAME_SIZE_CLONE" hash-object AGENTS.md)"
if [ -z "$(git -C "$FILTER_SAME_SIZE_CLONE" status --porcelain --untracked-files=all)" ] \
  && [ "$(git -C "$FILTER_SAME_SIZE_CLONE" ls-files -v AGENTS.md)" = "H AGENTS.md" ] \
  && [ "$FILTER_RAW_BLOB" != "$FILTER_HEAD_BLOB" ] \
  && [ "$FILTER_FILTERED_BLOB" = "$FILTER_HEAD_BLOB" ] \
  && [ "$(wc -c < "$FILTER_SAME_SIZE_CLONE/AGENTS.md" | tr -d ' ')" = "$(wc -c < "$FILTER_CANONICAL_AGENTS" | tr -d ' ')" ]; then
  record_pass "fixture same-size clean filter conceals modified tracked file with clean status"
else
  record_fail "fixture same-size clean filter setup status=[$(git -C "$FILTER_SAME_SIZE_CLONE" status --porcelain --untracked-files=all)] tag=[$(git -C "$FILTER_SAME_SIZE_CLONE" ls-files -v AGENTS.md)] raw=$FILTER_RAW_BLOB head=$FILTER_HEAD_BLOB filtered=$FILTER_FILTERED_BLOB"
fi
FILTER_MARKER_NEG="$TMP_DIR/filter-same-size-invoked.marker"
FILTER_HELPER="$TMP_DIR/filter-mask-helper.sh"
cat > "$FILTER_HELPER" <<EOF
#!/usr/bin/env bash
printf 'invoked\n' >> "$FILTER_MARKER_NEG"
cat "$FILTER_CANONICAL_AGENTS"
EOF
chmod +x "$FILTER_HELPER"
git -C "$FILTER_SAME_SIZE_CLONE" config filter.mask.clean "$FILTER_HELPER"
reset_spy
run_capture env PATH="$SPY_BIN:$PATH" "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$FILTER_SAME_SIZE_CLONE" --head "$REQ_HEAD" --scope "s" --acceptance "a"
if [ "$LAST_RC" -eq 2 ] && [ "$(spy_count)" -eq 0 ] && [ ! -s "$REQ_GH_LOG" ] && [ ! -s "$APPLY_LAUNCH_LOG" ] \
  && [ ! -e "$FILTER_MARKER_NEG" ] \
  && printf '%s' "$LAST_ERR" | grep -qF "must be a clean clone" \
  && printf '%s' "$LAST_ERR" | grep -qF "tracked file differs from HEAD: AGENTS.md"; then
  record_pass "request clone same-size clean filter concealed edit rejected without launch or filter invocation"
else
  record_fail "request clone same-size clean filter concealed edit rc=$LAST_RC calls=$(spy_count) gh=$(wc -c < "$REQ_GH_LOG" 2>/dev/null || echo 0) launch=$(wc -c < "$APPLY_LAUNCH_LOG" 2>/dev/null || echo 0) marker=$([ -e "$FILTER_MARKER_NEG" ] && echo present || echo absent) out=$LAST_OUT err=$LAST_ERR"
fi
check_no_verdict_words "request clone same-size clean filter concealed edit combined stdout+stderr" "$LAST_BOTH"
cleanup_tmp_path "$FILTER_SAME_SIZE_CLONE"

# Positive control: a clean clone carrying a clone-local filter configuration is accepted,
# and validation does not invoke its filter helper.
FILTER_CLEAN_CLONE="$TMP_DIR/filter-clean-clone"
git clone -q --no-local "$ROOT_DIR" "$FILTER_CLEAN_CLONE"
FILTER_MARKER_POS="$TMP_DIR/filter-clean-invoked.marker"
FILTER_HELPER_POS="$TMP_DIR/filter-clean-helper.sh"
cat > "$FILTER_HELPER_POS" <<EOF
#!/usr/bin/env bash
printf 'invoked\n' >> "$FILTER_MARKER_POS"
cat "$FILTER_CANONICAL_AGENTS"
EOF
chmod +x "$FILTER_HELPER_POS"
git -C "$FILTER_CLEAN_CLONE" config filter.mask.clean "$FILTER_HELPER_POS"
printf '%s\n' 'AGENTS.md filter=mask' > "$FILTER_CLEAN_CLONE/.git/info/attributes"
FILTER_CLEAN_REAL="$(python3 -c 'import os,sys; print(os.path.realpath(sys.argv[1], strict=True), end="")' "$FILTER_CLEAN_CLONE")"
FILTER_CLEAN_WORKDIR_JSON="$(python3 -c 'import json,sys; print(json.dumps(sys.argv[1]), end="")' "$FILTER_CLEAN_REAL")"
FILTER_CLEAN_DRYRUN="$TMP_DIR/dry-workdir-filter-clean.json"
make_manifest_variant "$FILTER_CLEAN_DRYRUN" work_dir "$FILTER_CLEAN_WORKDIR_JSON"
reset_spy
run_capture env PATH="$SPY_BIN:$PATH" REQ_GIRA_DRYRUN_JSON="$FILTER_CLEAN_DRYRUN" "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$FILTER_CLEAN_CLONE" --head "$REQ_HEAD" --scope "s" --acceptance "a"
if [ "$LAST_RC" -eq 0 ] && [ "$(spy_count)" -eq 2 ] && [ -s "$REQ_GH_LOG" ] \
  && [ ! -e "$FILTER_MARKER_POS" ] \
  && printf '%s' "$LAST_OUT" | grep -qE "^REQUEST_SENT request_id=reviewer-run-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8} repo=StatPan/test pr=191 head=${REQ_HEAD}$"; then
  record_pass "request clean clone with clone-local filter accepted without invoking filter helper"
else
  record_fail "request clean clone with clone-local filter rc=$LAST_RC calls=$(spy_count) gh=$(wc -c < "$REQ_GH_LOG" 2>/dev/null || echo 0) marker=$([ -e "$FILTER_MARKER_POS" ] && echo present || echo absent) out=$LAST_OUT err=$LAST_ERR"
fi
check_no_verdict_words "request clean clone with clone-local filter combined stdout+stderr" "$LAST_BOTH"
cleanup_tmp_path "$FILTER_CLEAN_CLONE"

# Relevant cleanliness failures: unreadable tracked file, executable mode mismatch, symlink
# content mismatch, unsupported tracked entry, and unsupported worktree entry all fail closed.
UNREADABLE_FILE_CLONE="$TMP_DIR/unreadable-tracked-file-clone"
git clone -q --no-local "$ROOT_DIR" "$UNREADABLE_FILE_CLONE"
UNREADABLE_FILE_MODE="$(stat -c '%a' "$UNREADABLE_FILE_CLONE/AGENTS.md")"
chmod 000 "$UNREADABLE_FILE_CLONE/AGENTS.md"
if [ "$(id -u)" -eq 0 ]; then
  record_skip "request clone unreadable tracked file fails closed (running as root)"
else
  expect_workdir_rejected "request clone unreadable tracked file fails closed" 1 "could not read tracked file: AGENTS.md" "$UNREADABLE_FILE_CLONE"
fi
chmod "$UNREADABLE_FILE_MODE" "$UNREADABLE_FILE_CLONE/AGENTS.md"
cleanup_tmp_path "$UNREADABLE_FILE_CLONE"

MODE_MISMATCH_CLONE="$TMP_DIR/mode-mismatch-clone"
git clone -q --no-local "$ROOT_DIR" "$MODE_MISMATCH_CLONE"
chmod 755 "$MODE_MISMATCH_CLONE/AGENTS.md"
expect_workdir_rejected "request clone tracked file mode mismatch rejected" 2 "tracked file mode differs from HEAD: AGENTS.md" "$MODE_MISMATCH_CLONE"
cleanup_tmp_path "$MODE_MISMATCH_CLONE"

SYMLINK_MISMATCH_CLONE="$TMP_DIR/symlink-mismatch-clone"
git clone -q --no-local "$ROOT_DIR" "$SYMLINK_MISMATCH_CLONE"
ln -s AGENTS.md "$SYMLINK_MISMATCH_CLONE/link-probe"
git -C "$SYMLINK_MISMATCH_CLONE" add link-probe
git -C "$SYMLINK_MISMATCH_CLONE" -c user.name=probe -c user.email=probe@example.test commit -q -m "add symlink probe"
ln -sfn README.md "$SYMLINK_MISMATCH_CLONE/link-probe"
if [ -L "$SYMLINK_MISMATCH_CLONE/link-probe" ] \
  && [ "$(git -C "$SYMLINK_MISMATCH_CLONE" ls-tree HEAD link-probe | awk '{print $1}')" = "120000" ]; then
  record_pass "fixture tracked symlink content mismatch prepared"
else
  record_fail "fixture tracked symlink content mismatch setup tree=[$(git -C "$SYMLINK_MISMATCH_CLONE" ls-tree HEAD link-probe)]"
fi
expect_workdir_rejected "request clone tracked symlink content mismatch rejected" 2 "tracked symlink differs from HEAD: link-probe" "$SYMLINK_MISMATCH_CLONE"
cleanup_tmp_path "$SYMLINK_MISMATCH_CLONE"

GITLINK_CLONE="$TMP_DIR/unsupported-tracked-entry-clone"
git clone -q --no-local "$ROOT_DIR" "$GITLINK_CLONE"
GITLINK_PARENT="$(git -C "$GITLINK_CLONE" rev-parse "${REQ_HEAD}~1")"
git -C "$GITLINK_CLONE" update-index --add --cacheinfo "160000,${GITLINK_PARENT},gitlink-probe"
GITLINK_TREE="$(git -C "$GITLINK_CLONE" write-tree)"
GITLINK_COMMIT="$(printf 'gitlink probe\n' | git -C "$GITLINK_CLONE" -c user.name=probe -c user.email=probe@example.test commit-tree "$GITLINK_TREE" -p "$REQ_HEAD")"
git -C "$GITLINK_CLONE" reset -q --soft "$GITLINK_COMMIT"
if git -C "$GITLINK_CLONE" ls-tree HEAD | grep -q $'^160000 commit .*\tgitlink-probe$'; then
  record_pass "fixture HEAD tree contains unsupported gitlink entry"
else
  record_fail "fixture HEAD tree unsupported gitlink setup tree=[$(git -C "$GITLINK_CLONE" ls-tree HEAD gitlink-probe)]"
fi
expect_workdir_rejected "request clone unsupported tracked gitlink rejected" 2 "unsupported tracked entry: gitlink-probe" "$GITLINK_CLONE"
cleanup_tmp_path "$GITLINK_CLONE"

UNSUPPORTED_ENTRY_CLONE="$TMP_DIR/unsupported-worktree-entry-clone"
git clone -q --no-local "$ROOT_DIR" "$UNSUPPORTED_ENTRY_CLONE"
mkfifo "$UNSUPPORTED_ENTRY_CLONE/unsupported-fifo"
expect_workdir_rejected "request clone unsupported worktree entry rejected" 2 "unsupported worktree entry: unsupported-fifo" "$UNSUPPORTED_ENTRY_CLONE"
cleanup_tmp_path "$UNSUPPORTED_ENTRY_CLONE"

# Preserve the staged-change guarantee: a clone whose raw working tree matches HEAD but whose
# index carries a staged change must still be rejected.
STAGED_INDEX_CLONE="$TMP_DIR/staged-index-clone"
git clone -q --no-local "$ROOT_DIR" "$STAGED_INDEX_CLONE"
STAGED_AGENTS_SAVE="$TMP_DIR/staged-AGENTS.md.orig"
cp "$STAGED_INDEX_CLONE/AGENTS.md" "$STAGED_AGENTS_SAVE"
printf '\n# staged-only index edit probe\n' >> "$STAGED_INDEX_CLONE/AGENTS.md"
git -C "$STAGED_INDEX_CLONE" add AGENTS.md
cp "$STAGED_AGENTS_SAVE" "$STAGED_INDEX_CLONE/AGENTS.md"
if [ "$(git -C "$STAGED_INDEX_CLONE" status --porcelain --untracked-files=all)" = "MM AGENTS.md" ]; then
  record_pass "fixture staged-only index change hides raw worktree match from HEAD"
else
  record_fail "fixture staged-only index change setup status=[$(git -C "$STAGED_INDEX_CLONE" status --porcelain --untracked-files=all)]"
fi
expect_workdir_rejected "request clone staged-only index change rejected" 2 "index differs from HEAD: AGENTS.md" "$STAGED_INDEX_CLONE"
cleanup_tmp_path "$STAGED_INDEX_CLONE"

# Review regression: replacement refs, loose or packed, must be rejected before gh/gira
# or launch, and inherited Git environment must not mask the replacement-ref check.
REPLACE_LOOSE_CLONE="$TMP_DIR/replacement-ref-loose-clone"
git clone -q --no-local "$ROOT_DIR" "$REPLACE_LOOSE_CLONE"
REPLACE_BASE="$(git -C "$REPLACE_LOOSE_CLONE" rev-parse "${REQ_HEAD}~1")"
git -C "$REPLACE_LOOSE_CLONE" checkout -q --detach "$REPLACE_BASE"
git -C "$REPLACE_LOOSE_CLONE" replace "$REQ_HEAD" "$REPLACE_BASE"
git -C "$REPLACE_LOOSE_CLONE" checkout -q --detach "$REQ_HEAD"
if [ -z "$(git -C "$REPLACE_LOOSE_CLONE" status --porcelain --untracked-files=all)" ] \
  && [ "$(git -C "$REPLACE_LOOSE_CLONE" rev-parse 'HEAD^{tree}')" != "$(git --no-replace-objects -C "$REPLACE_LOOSE_CLONE" rev-parse 'HEAD^{tree}')" ] \
  && [ "$(git -C "$REPLACE_LOOSE_CLONE" for-each-ref --format='%(refname)' refs/replace)" = "refs/replace/${REQ_HEAD}" ]; then
  record_pass "fixture loose replacement ref hides reviewed tree with clean status"
else
  record_fail "fixture loose replacement ref setup status=[$(git -C "$REPLACE_LOOSE_CLONE" status --porcelain --untracked-files=all)] refs=[$(git -C "$REPLACE_LOOSE_CLONE" for-each-ref --format='%(refname)' refs/replace)]"
fi
expect_workdir_rejected "request clone with loose Git replacement ref rejected" 2 "Git replacement refs" "$REPLACE_LOOSE_CLONE"

REPLACE_PACKED_CLONE="$TMP_DIR/replacement-ref-packed-clone"
git clone -q --no-local "$ROOT_DIR" "$REPLACE_PACKED_CLONE"
git -C "$REPLACE_PACKED_CLONE" checkout -q --detach "$REPLACE_BASE"
git -C "$REPLACE_PACKED_CLONE" replace "$REQ_HEAD" "$REPLACE_BASE"
git -C "$REPLACE_PACKED_CLONE" checkout -q --detach "$REQ_HEAD"
git -C "$REPLACE_PACKED_CLONE" pack-refs --all --prune
if [ ! -e "$REPLACE_PACKED_CLONE/.git/refs/replace/$REQ_HEAD" ] \
  && [ -f "$REPLACE_PACKED_CLONE/.git/packed-refs" ] \
  && grep -qF "refs/replace/${REQ_HEAD}" "$REPLACE_PACKED_CLONE/.git/packed-refs" \
  && [ "$(git -C "$REPLACE_PACKED_CLONE" for-each-ref --format='%(refname)' refs/replace)" = "refs/replace/${REQ_HEAD}" ] \
  && [ -z "$(git -C "$REPLACE_PACKED_CLONE" status --porcelain --untracked-files=all)" ]; then
  record_pass "fixture packed replacement ref hides reviewed tree with clean status"
else
  record_fail "fixture packed replacement ref setup loose=[$(test -e "$REPLACE_PACKED_CLONE/.git/refs/replace/$REQ_HEAD" && echo present || echo absent)] refs=[$(git -C "$REPLACE_PACKED_CLONE" for-each-ref --format='%(refname)' refs/replace)] status=[$(git -C "$REPLACE_PACKED_CLONE" status --porcelain --untracked-files=all)]"
fi
expect_workdir_rejected "request clone with packed Git replacement ref rejected" 2 "Git replacement refs" "$REPLACE_PACKED_CLONE"
cleanup_tmp_path "$REPLACE_PACKED_CLONE"

reset_spy
run_capture env PATH="$SPY_BIN:$PATH" GIT_NO_REPLACE_OBJECTS=1 GIT_REPLACE_REF_BASE=refs/alt/ \
  "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$REPLACE_LOOSE_CLONE" --head "$REQ_HEAD" --scope "s" --acceptance "a"
if [ "$LAST_RC" -eq 2 ] && [ "$(spy_count)" -eq 0 ] && [ ! -s "$APPLY_LAUNCH_LOG" ] \
  && printf '%s' "$LAST_ERR" | grep -qF "Git replacement refs"; then
  record_pass "request inherited Git replacement environment cannot mask replacement refs"
else
  record_fail "request inherited Git replacement environment rc=$LAST_RC calls=$(spy_count) launch=$(wc -c < "$APPLY_LAUNCH_LOG" 2>/dev/null || echo 0) out=$LAST_OUT err=$LAST_ERR"
fi
check_no_verdict_words "request inherited Git replacement environment combined stdout+stderr" "$LAST_BOTH"
cleanup_tmp_path "$REPLACE_LOOSE_CLONE"

REPLACE_ENV_CLONE="$TMP_DIR/replacement-ref-env-clone"
git clone -q --no-local "$ROOT_DIR" "$REPLACE_ENV_CLONE"
git -C "$REPLACE_ENV_CLONE" checkout -q --detach "$REPLACE_BASE"
git -C "$REPLACE_ENV_CLONE" update-ref "refs/alt/${REQ_HEAD}" "$REPLACE_BASE"
GIT_REPLACE_REF_BASE=refs/alt/ git -C "$REPLACE_ENV_CLONE" checkout -q --detach "$REQ_HEAD"
if [ -z "$(GIT_REPLACE_REF_BASE=refs/alt/ git -C "$REPLACE_ENV_CLONE" status --porcelain --untracked-files=all)" ] \
  && [ -n "$(git -C "$REPLACE_ENV_CLONE" status --porcelain --untracked-files=all)" ]; then
  record_pass "fixture inherited GIT_REPLACE_REF_BASE selected replacement tree"
else
  record_fail "fixture inherited GIT_REPLACE_REF_BASE setup env=[$(GIT_REPLACE_REF_BASE=refs/alt/ git -C "$REPLACE_ENV_CLONE" status --porcelain --untracked-files=all)] real=[$(git -C "$REPLACE_ENV_CLONE" status --porcelain --untracked-files=all)]"
fi
reset_spy
run_capture env PATH="$SPY_BIN:$PATH" GIT_REPLACE_REF_BASE=refs/alt/ \
  "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$REPLACE_ENV_CLONE" --head "$REQ_HEAD" --scope "s" --acceptance "a"
if [ "$LAST_RC" -eq 2 ] && [ "$(spy_count)" -eq 0 ] && [ ! -s "$APPLY_LAUNCH_LOG" ] \
  && printf '%s' "$LAST_ERR" | grep -qF "must be a clean clone"; then
  record_pass "request ignores inherited GIT_REPLACE_REF_BASE namespace redirection"
else
  record_fail "request inherited GIT_REPLACE_REF_BASE rc=$LAST_RC calls=$(spy_count) launch=$(wc -c < "$APPLY_LAUNCH_LOG" 2>/dev/null || echo 0) out=$LAST_OUT err=$LAST_ERR"
fi
check_no_verdict_words "request inherited GIT_REPLACE_REF_BASE combined stdout+stderr" "$LAST_BOTH"
cleanup_tmp_path "$REPLACE_ENV_CLONE"

# A failing replacement-ref inspection must fail closed, never look like a clean clone.
BAD_REPLACE_BIN="$TMP_DIR/bad-replace-refs-bin"
mkdir -p "$BAD_REPLACE_BIN"
cat <<EOF > "$BAD_REPLACE_BIN/git"
#!/usr/bin/env bash
for arg in "\$@"; do
  if [ "\$arg" = "for-each-ref" ]; then
    echo "mock git for-each-ref failure" >&2
    exit 42
  fi
done
exec "$REAL_GIT" "\$@"
EOF
chmod +x "$BAD_REPLACE_BIN/git"
reset_spy
run_capture env PATH="$BAD_REPLACE_BIN:$SPY_BIN:$PATH" "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$ISO_DIR" --head "$REQ_HEAD" --scope "s" --acceptance "a"
if [ "$LAST_RC" -eq 1 ] && [ "$(spy_count)" -eq 0 ] && [ ! -s "$APPLY_LAUNCH_LOG" ] \
  && printf '%s' "$LAST_ERR" | grep -qF "could not inspect clone replacement refs"; then
  record_pass "request replacement ref inspection error fails closed before gira"
else
  record_fail "request replacement ref inspection error rc=$LAST_RC calls=$(spy_count) out=$LAST_OUT err=$LAST_ERR"
fi
check_no_verdict_words "request replacement ref inspection error combined stdout+stderr" "$LAST_BOTH"

# Regression F1: the caller-supplied --workdir must resolve physically (never via Bash
# logical cd or CDPATH), so a symlink followed by `..` cannot select a different clone.
F1_ROOT="$TMP_DIR/f1-physical-binding"
mkdir -p "$F1_ROOT/physical/nested/deeper" "$F1_ROOT/lexical"
F1_DIRTY_CLONE="$F1_ROOT/physical/nested/clone"
git clone -q --no-local "$ROOT_DIR" "$F1_DIRTY_CLONE"
printf 'dirty\n' > "$F1_DIRTY_CLONE/dirty.txt"
ln -s "$ISO_DIR" "$F1_ROOT/lexical/clone"
F1_PARENT_LINK="$F1_ROOT/lexical/isolated-parent-link"
ln -s "$F1_ROOT/physical/nested/deeper" "$F1_PARENT_LINK"
F1_TRAVERSAL_WORKDIR="$F1_PARENT_LINK/../clone"
F1_REAL_TARGET="$(python3 -c 'import os,sys; print(os.path.realpath(sys.argv[1], strict=True), end="")' "$F1_TRAVERSAL_WORKDIR")"
F1_LOGICAL_TARGET="$(cd -- "$F1_TRAVERSAL_WORKDIR" && pwd -P)"
if [ "$F1_REAL_TARGET" = "$F1_DIRTY_CLONE" ] && [ "$F1_LOGICAL_TARGET" = "$ISO_REAL" ] && [ "$F1_REAL_TARGET" != "$ISO_REAL" ]; then
  record_pass "fixture caller symlink-plus-dotdot physical and logical targets differ"
else
  record_fail "fixture caller symlink-plus-dotdot wrong real=$F1_REAL_TARGET logical=$F1_LOGICAL_TARGET dirty=$F1_DIRTY_CLONE iso=$ISO_REAL"
fi
expect_workdir_rejected "request caller workdir symlink-plus-dotdot physically dirty rejected" 2 "must be a clean clone" "$F1_TRAVERSAL_WORKDIR"

# A trailing newline must not collapse a distinct physical directory onto the clean clone.
mkdir "${ISO_REAL}"$'\n'
ln -s "${ISO_REAL}"$'\n' "$F1_ROOT/newline-alias"
expect_workdir_rejected "request physical path ending in newline rejected" 2 "must be an existing directory" "$F1_ROOT/newline-alias"

# Positive caller control: symlink-plus-dotdot resolving physically to the clean clone is accepted
# and the canonical physical path is what reaches the reviewer launcher.
F1_ISO_PARENT="$(dirname "$ISO_REAL")"
F1_ISO_BASE="$(basename "$ISO_REAL")"
mkdir -p "$F1_ISO_PARENT/f1pos-deeper"
ln -s "$F1_ISO_PARENT/f1pos-deeper" "$F1_ROOT/lexical/pos-parent-link"
ln -s "$ISO_DIR" "$F1_ROOT/lexical/$F1_ISO_BASE"
F1_POS_WORKDIR="$F1_ROOT/lexical/pos-parent-link/../$F1_ISO_BASE"
reset_spy
run_capture env PATH="$SPY_BIN:$PATH" "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$F1_POS_WORKDIR" --head "$REQ_HEAD" --scope "s" --acceptance "a"
if [ "$LAST_RC" -eq 0 ] && [ "$(spy_count)" -eq 2 ] \
  && grep -qF -- "--workdir ${ISO_REAL}" "$SPY_LOG" \
  && printf '%s' "$LAST_OUT" | grep -qE "^REQUEST_SENT request_id=reviewer-run-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8} repo=StatPan/test pr=191 head=${REQ_HEAD}$"; then
  record_pass "request caller workdir symlink-plus-dotdot physical clean clone positive control"
else
  record_fail "request caller workdir symlink-plus-dotdot positive rc=$LAST_RC calls=$(spy_count) out=$LAST_OUT err=$LAST_ERR log=$(cat "$SPY_LOG" 2>/dev/null || true)"
fi
check_no_verdict_words "request caller workdir symlink-plus-dotdot positive control combined stdout+stderr" "$LAST_BOTH"

# Positive caller control: a direct symlink alias resolves to the same physical clean clone.
CLONE_ALIAS="$TMP_DIR/isolated-clone-alias"
ln -s "$ISO_DIR" "$CLONE_ALIAS"
reset_spy
run_capture env PATH="$SPY_BIN:$PATH" "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$CLONE_ALIAS" --head "$REQ_HEAD" --scope "s" --acceptance "a"
if [ "$LAST_RC" -eq 0 ] && [ "$(spy_count)" -eq 2 ] \
  && grep -qF -- "--workdir ${ISO_REAL}" "$SPY_LOG" \
  && printf '%s' "$LAST_OUT" | grep -qE "^REQUEST_SENT request_id=reviewer-run-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8} repo=StatPan/test pr=191 head=${REQ_HEAD}$"; then
  record_pass "request caller workdir symlink alias canonicalized to physical clean clone"
else
  record_fail "request caller workdir symlink alias rc=$LAST_RC calls=$(spy_count) out=$LAST_OUT err=$LAST_ERR log=$(cat "$SPY_LOG" 2>/dev/null || true)"
fi
check_no_verdict_words "request caller workdir symlink alias combined stdout+stderr" "$LAST_BOTH"

# Positive caller control: real --no-local clone whose path contains spaces.
SPACES_CLONE="$TMP_DIR/isolated clone with spaces"
git clone -q --no-local "$ROOT_DIR" "$SPACES_CLONE"
SPACES_REAL="$(cd "$SPACES_CLONE" && pwd -P)"
SPACES_WORKDIR_JSON="$(python3 -c 'import json,sys; print(json.dumps(sys.argv[1]), end="")' "$SPACES_REAL")"
SPACES_DRYRUN="$TMP_DIR/dry-workdir-spaces.json"
make_manifest_variant "$SPACES_DRYRUN" work_dir "$SPACES_WORKDIR_JSON"
reset_spy
run_capture env PATH="$SPY_BIN:$PATH" REQ_GIRA_DRYRUN_JSON="$SPACES_DRYRUN" "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$SPACES_CLONE" --head "$REQ_HEAD" --scope "s" --acceptance "a"
if [ "$LAST_RC" -eq 0 ] && [ "$(spy_count)" -eq 2 ] \
  && grep -qF -- "--workdir ${SPACES_REAL}" "$SPY_LOG" \
  && printf '%s' "$LAST_OUT" | grep -qE "^REQUEST_SENT request_id=reviewer-run-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8} repo=StatPan/test pr=191 head=${REQ_HEAD}$"; then
  record_pass "request caller workdir with spaces positive control"
else
  record_fail "request caller workdir with spaces rc=$LAST_RC calls=$(spy_count) out=$LAST_OUT err=$LAST_ERR log=$(cat "$SPY_LOG" 2>/dev/null || true)"
fi
check_no_verdict_words "request caller workdir with spaces combined stdout+stderr" "$LAST_BOTH"
cleanup_tmp_path "$SPACES_CLONE"

# Regression F1 CDPATH: relative --workdir must resolve from the caller cwd, never CDPATH.
CDPATH_FIXTURE="$TMP_DIR/f1-cdpath"
mkdir -p "$CDPATH_FIXTURE"
CDPATH_ORIG="$CDPATH_FIXTURE/orig"
git clone -q --no-local "$ROOT_DIR" "$CDPATH_ORIG"
CDPATH_DIR="$CDPATH_FIXTURE/cdpath"
mkdir -p "$CDPATH_DIR"
ln -s "$F1_DIRTY_CLONE" "$CDPATH_ORIG/cdpath-neg"
ln -s "$ISO_DIR" "$CDPATH_DIR/cdpath-neg"
ln -s "$ISO_DIR" "$CDPATH_ORIG/cdpath-pos"
ln -s "$F1_DIRTY_CLONE" "$CDPATH_DIR/cdpath-pos"

pushd "$CDPATH_ORIG" >/dev/null
reset_spy
run_capture env PATH="$SPY_BIN:$PATH" CDPATH="$CDPATH_DIR" "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "cdpath-neg" --head "$REQ_HEAD" --scope "s" --acceptance "a"
CDPATH_NEG_RC="$LAST_RC"
CDPATH_NEG_CALLS="$(spy_count)"
CDPATH_NEG_LAUNCH="$(wc -c < "$APPLY_LAUNCH_LOG" | tr -d ' ')"
CDPATH_NEG_ERR="$LAST_ERR"
CDPATH_NEG_BOTH="$LAST_BOTH"
popd >/dev/null
if [ "$CDPATH_NEG_RC" -eq 2 ] && [ "$CDPATH_NEG_CALLS" -eq 0 ] && [ "$CDPATH_NEG_LAUNCH" -eq 0 ] \
  && printf '%s' "$CDPATH_NEG_ERR" | grep -qF "must be a clean clone"; then
  record_pass "request caller workdir ignores CDPATH and rejects physically dirty clone"
else
  record_fail "request caller workdir CDPATH negative rc=$CDPATH_NEG_RC calls=$CDPATH_NEG_CALLS launch=$CDPATH_NEG_LAUNCH err=$CDPATH_NEG_ERR"
fi
check_no_verdict_words "request caller workdir CDPATH negative combined stdout+stderr" "$CDPATH_NEG_BOTH"

pushd "$CDPATH_ORIG" >/dev/null
reset_spy
run_capture env PATH="$SPY_BIN:$PATH" CDPATH="$CDPATH_DIR" "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "cdpath-pos" --head "$REQ_HEAD" --scope "s" --acceptance "a"
CDPATH_POS_RC="$LAST_RC"
CDPATH_POS_CALLS="$(spy_count)"
CDPATH_POS_OUT="$LAST_OUT"
CDPATH_POS_ERR="$LAST_ERR"
CDPATH_POS_BOTH="$LAST_BOTH"
CDPATH_POS_LOG="$(cat "$SPY_LOG")"
popd >/dev/null
if [ "$CDPATH_POS_RC" -eq 0 ] && [ "$CDPATH_POS_CALLS" -eq 2 ] \
  && [[ "$CDPATH_POS_LOG" == *"--workdir ${ISO_REAL}"* ]] \
  && printf '%s' "$CDPATH_POS_OUT" | grep -qE "^REQUEST_SENT request_id=reviewer-run-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8} repo=StatPan/test pr=191 head=${REQ_HEAD}$"; then
  record_pass "request caller workdir ignores CDPATH and accepts physically clean clone"
else
  record_fail "request caller workdir CDPATH positive rc=$CDPATH_POS_RC calls=$CDPATH_POS_CALLS out=$CDPATH_POS_OUT err=$CDPATH_POS_ERR log=$CDPATH_POS_LOG"
fi
check_no_verdict_words "request caller workdir CDPATH positive combined stdout+stderr" "$CDPATH_POS_BOTH"
cleanup_tmp_path "$CDPATH_FIXTURE"
cleanup_tmp_path "$F1_ROOT"

# Regression #190 F2: legacy .git/info/grafts metadata can rewrite Git ancestry
# while leaving HEAD, tree bytes, and clean status intact; it must fail closed
# before any gh/gira call or reviewer launch, and clean controls stay accepted.
GRAFT_CLONE="$TMP_DIR/legacy-graft-clone"
git clone -q --no-local "$ROOT_DIR" "$GRAFT_CLONE"
printf '%s\n' "$REQ_HEAD" > "$GRAFT_CLONE/.git/info/grafts"
if [ -f "$GRAFT_CLONE/.git/info/grafts" ]; then
  record_pass "fixture legacy .git/info/grafts prepared"
else
  record_fail "fixture legacy .git/info/grafts setup failed"
fi
expect_workdir_rejected "request clone legacy .git/info/grafts rejected" 1 "legacy .git/info/grafts" "$GRAFT_CLONE"
cleanup_tmp_path "$GRAFT_CLONE"

GRAFT_SYMLINK_CLONE="$TMP_DIR/legacy-graft-symlink-clone"
git clone -q --no-local "$ROOT_DIR" "$GRAFT_SYMLINK_CLONE"
ln -s missing-graft-target "$GRAFT_SYMLINK_CLONE/.git/info/grafts"
expect_workdir_rejected "request clone symlinked legacy graft path rejected" 1 "legacy .git/info/grafts" "$GRAFT_SYMLINK_CLONE"
cleanup_tmp_path "$GRAFT_SYMLINK_CLONE"

GRAFT_UNREADABLE_CLONE="$TMP_DIR/legacy-graft-unreadable-clone"
git clone -q --no-local "$ROOT_DIR" "$GRAFT_UNREADABLE_CLONE"
GRAFT_INFO_MODE="$(stat -c '%a' "$GRAFT_UNREADABLE_CLONE/.git/info")"
chmod 000 "$GRAFT_UNREADABLE_CLONE/.git/info"
if [ "$(id -u)" -eq 0 ]; then
  record_skip "request clone uninspectable legacy graft path fails closed (running as root)"
else
  expect_workdir_rejected "request clone uninspectable legacy graft path fails closed" 1 "could not inspect clone legacy .git/info/grafts" "$GRAFT_UNREADABLE_CLONE"
fi
chmod "$GRAFT_INFO_MODE" "$GRAFT_UNREADABLE_CLONE/.git/info"
cleanup_tmp_path "$GRAFT_UNREADABLE_CLONE"

# Regression #190 F1: effective Gira state/output paths (explicit, default/configured,
# relative, and symlink-parent forms) must physically stay outside both checkouts and
# their Git metadata before any dispatch; safe outside controls remain accepted.
expect_state_path_rejected() {
  local name="$1"
  local want="$2"
  local pattern="$3"
  local workdir="$4"
  local state_root="$5"
  local want_calls="$6"
  shift 6
  local -a state_args=(
    "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190
    --workdir "$workdir" --head "$REQ_HEAD" --scope "s" --acceptance "a"
  )
  if [ "$state_root" != "__OMIT__" ]; then
    state_args+=(--state-root "$state_root")
  fi
  reset_spy
  run_capture env PATH="$SPY_BIN:$PATH" "$@" "${state_args[@]}"
  local calls gh_empty=1
  calls="$(spy_count)"
  if [ "$want_calls" -eq 0 ] && [ -s "$REQ_GH_LOG" ]; then
    gh_empty=0
  fi
  if [ "$LAST_RC" -eq "$want" ] && [ "$calls" -eq "$want_calls" ] \
    && [ "$gh_empty" -eq 1 ] && [ ! -s "$APPLY_LAUNCH_LOG" ] \
    && printf '%s' "$LAST_ERR" | grep -qF -- "$pattern"; then
    record_pass "$name (exit=$LAST_RC calls=$calls launch=0)"
  else
    record_fail "$name (want_exit=$want got_exit=$LAST_RC calls=$calls want_calls=$want_calls gh=$(wc -c < "$REQ_GH_LOG" 2>/dev/null || echo 0) launch=$(wc -c < "$APPLY_LAUNCH_LOG" 2>/dev/null || echo 0)) out=$LAST_OUT err=$LAST_ERR"
  fi
  check_no_verdict_words "$name combined stdout+stderr" "$LAST_BOTH"
}

run_request_expect_sent() {
  local name="$1"
  local workdir="$2"
  local state_root="$3"
  shift 3
  local -a state_args=(
    "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190
    --workdir "$workdir" --head "$REQ_HEAD" --scope "s" --acceptance "a"
  )
  if [ "$state_root" != "__OMIT__" ]; then
    state_args+=(--state-root "$state_root")
  fi
  reset_spy
  run_capture env PATH="$SPY_BIN:$PATH" "$@" "${state_args[@]}"
  if [ "$LAST_RC" -eq 0 ] && [ "$(spy_count)" -eq 2 ] \
    && [ "$(wc -l < "$APPLY_LAUNCH_LOG" | tr -d ' ')" -eq 1 ] \
    && printf '%s' "$LAST_OUT" | grep -qE "^REQUEST_SENT request_id=reviewer-run-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8} repo=StatPan/test pr=191 head=${REQ_HEAD}$"; then
    record_pass "$name"
  else
    record_fail "$name rc=$LAST_RC calls=$(spy_count) launch=$(wc -c < "$APPLY_LAUNCH_LOG" 2>/dev/null || echo 0) out=$LAST_OUT err=$LAST_ERR"
  fi
  check_no_verdict_words "$name combined stdout+stderr" "$LAST_BOTH"
}

STATE_OUTSIDE="$TMP_DIR/safe-gira-state"
expect_state_path_rejected "request explicit state root inside reviewer clone rejected" 1 "must stay outside" "$ISO_DIR" "$ISO_DIR/review-state" 0
expect_state_path_rejected "request explicit state root inside caller checkout rejected" 1 "must stay outside" "$ISO_DIR" "$ROOT_DIR/review-state" 0
expect_state_path_rejected "request explicit state root inside reviewer Git metadata rejected" 1 "must stay outside" "$ISO_DIR" "$ISO_DIR/.git/review-state" 0
expect_state_path_rejected "request explicit state root inside caller Git metadata rejected" 1 "must stay outside" "$ISO_DIR" "$ROOT_DIR/.git/review-state" 0
expect_state_path_rejected "request explicit relative state root inside caller rejected" 1 "must stay outside" "$ISO_DIR" "./review-state-relative" 0
expect_state_path_rejected "request default XDG state root inside reviewer clone rejected" 1 "must stay outside" "$ISO_DIR" "__OMIT__" 0 XDG_CONFIG_HOME="$ISO_DIR/xdg-config"
expect_state_path_rejected "request default HOME state root inside caller checkout rejected" 1 "must stay outside" "$ISO_DIR" "__OMIT__" 0 XDG_CONFIG_HOME= HOME="$ROOT_DIR/fake-home"

STATE_CFG_INSIDE="$TMP_DIR/state-config-inside"
mkdir -p "$STATE_CFG_INSIDE/gira"
cat > "$STATE_CFG_INSIDE/gira/config.yaml" <<EOF
default_owner: StatPan
paths:
  state_root: "$ISO_DIR/config-state"
EOF
expect_state_path_rejected "request global configured state root inside reviewer clone rejected" 1 "must stay outside" "$ISO_DIR" "__OMIT__" 0 XDG_CONFIG_HOME="$STATE_CFG_INSIDE"

STATE_CFG_RELATIVE="$TMP_DIR/state-config-relative"
mkdir -p "$STATE_CFG_RELATIVE/gira"
printf 'paths:\n  state_root: review-state-relative\n' > "$STATE_CFG_RELATIVE/gira/config.yaml"
expect_state_path_rejected "request global relative state root inside caller rejected" 1 "must stay outside" "$ISO_DIR" "__OMIT__" 0 XDG_CONFIG_HOME="$STATE_CFG_RELATIVE"

STATE_CFG_BAD="$TMP_DIR/state-config-bad"
mkdir -p "$STATE_CFG_BAD/gira"
printf 'paths:\n\tstate_root: /tmp/uninspectable\n' > "$STATE_CFG_BAD/gira/config.yaml"
expect_state_path_rejected "request malformed global state config fails closed" 1 "could not inspect Gira default state root configuration" "$ISO_DIR" "__OMIT__" 0 XDG_CONFIG_HOME="$STATE_CFG_BAD"

ln -s "$ISO_DIR" "$TMP_DIR/state-link-reviewer"
expect_state_path_rejected "request symlink parent state root into reviewer clone rejected" 1 "must stay outside" "$ISO_DIR" "$TMP_DIR/state-link-reviewer/nested/state" 0
ln -s "$ROOT_DIR/.git" "$TMP_DIR/state-link-caller-git"
expect_state_path_rejected "request symlink parent state root into caller Git metadata rejected" 1 "must stay outside" "$ISO_DIR" "$TMP_DIR/state-link-caller-git/state" 0

STATE_RUNS_LINK="$TMP_DIR/state-runs-link-outside"
mkdir -p "$STATE_RUNS_LINK"
ln -s "$ISO_DIR" "$STATE_RUNS_LINK/runs"
expect_state_path_rejected "request symlinked runs output directory into reviewer clone rejected" 1 "must stay outside" "$ISO_DIR" "$STATE_RUNS_LINK" 0

ln -s state-loop-b "$TMP_DIR/state-loop-a"
ln -s state-loop-a "$TMP_DIR/state-loop-b"
expect_state_path_rejected "request state root symlink loop fails closed" 1 "could not resolve Gira state path" "$ISO_DIR" "$TMP_DIR/state-loop-a/state" 0

STATE_DENIED="$TMP_DIR/state-denied-parent"
mkdir -p "$STATE_DENIED"
chmod 000 "$STATE_DENIED"
if [ "$(id -u)" -eq 0 ]; then
  record_skip "request uninspectable state root parent fails closed (running as root)"
else
  expect_state_path_rejected "request uninspectable state root parent fails closed" 1 "could not resolve Gira state path" "$ISO_DIR" "$STATE_DENIED/state" 0
fi
chmod 700 "$STATE_DENIED"

ln -s missing-state-target "$TMP_DIR/state-dangling"
expect_state_path_rejected "request dangling state root symlink fails closed" 1 "could not resolve Gira state path" "$ISO_DIR" "$TMP_DIR/state-dangling" 0

STATE_PREEXIST="$TMP_DIR/state-preexisting-run"
mkdir -p "$STATE_PREEXIST/runs/reviewer-run-preexisting"
reset_spy
run_capture env PATH="$SPY_BIN:$PATH" "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$ISO_DIR" --head "$REQ_HEAD" --request-id reviewer-run-preexisting --state-root "$STATE_PREEXIST" --scope "s" --acceptance "a"
if [ "$LAST_RC" -eq 1 ] && [ "$(spy_count)" -eq 0 ] && [ ! -s "$REQ_GH_LOG" ] && [ ! -s "$APPLY_LAUNCH_LOG" ] \
  && printf '%s' "$LAST_ERR" | grep -qF "Gira run directory already exists"; then
  record_pass "request preexisting run directory rejected before dispatch (exit=$LAST_RC calls=0)"
else
  record_fail "request preexisting run directory rc=$LAST_RC calls=$(spy_count) gh=$(wc -c < "$REQ_GH_LOG" 2>/dev/null || echo 0) launch=$(wc -c < "$APPLY_LAUNCH_LOG" 2>/dev/null || echo 0) out=$LAST_OUT err=$LAST_ERR"
fi
check_no_verdict_words "request preexisting run directory combined stdout+stderr" "$LAST_BOTH"

STATE_MANIFEST_INSIDE_JSON="$(printf '"%s"' "$ISO_DIR/review-manifest-probe.json")"
STATE_MANIFEST_DRYRUN="$TMP_DIR/dry-state-manifest-inside.json"
make_manifest_variant "$STATE_MANIFEST_DRYRUN" manifest_path "$STATE_MANIFEST_INSIDE_JSON"
expect_state_path_rejected "request dry-run manifest path inside reviewer clone rejected before apply" 1 "must stay outside" "$ISO_DIR" "$STATE_OUTSIDE" 1 REQ_GIRA_DRYRUN_JSON="$STATE_MANIFEST_DRYRUN"

STATE_MISSING_FIELD_DRYRUN="$TMP_DIR/dry-state-missing-field.json"
python3 -B -I - "$REQ_GIRA_DRYRUN_JSON" "$STATE_MISSING_FIELD_DRYRUN" <<'PY'
import json, sys
src, out = sys.argv[1:3]
with open(src, "r", encoding="utf-8") as handle:
    data = json.load(handle)
del data["manifest"]["prompt_path"]
with open(out, "w", encoding="utf-8") as handle:
    json.dump(data, handle)
PY
expect_state_path_rejected "request dry-run preview missing artifact field rejected before apply" 1 "missing or invalid Gira dry-run run artifact path: prompt_path" "$ISO_DIR" "$STATE_OUTSIDE" 1 REQ_GIRA_DRYRUN_JSON="$STATE_MISSING_FIELD_DRYRUN"

mkdir -p "$STATE_OUTSIDE"
run_request_expect_sent "request explicit state root outside checkouts accepted" "$ISO_DIR" "$STATE_OUTSIDE"

STATE_CFG_OUTSIDE="$TMP_DIR/state-config-outside"
mkdir -p "$STATE_CFG_OUTSIDE/gira"
cat > "$STATE_CFG_OUTSIDE/gira/config.yaml" <<EOF
paths:
  state_root: "$TMP_DIR/configured-outside-state"
EOF
run_request_expect_sent "request global configured state root outside checkouts accepted" "$ISO_DIR" "__OMIT__" XDG_CONFIG_HOME="$STATE_CFG_OUTSIDE"

STATE_OUTSIDE_LINK_TARGET="$TMP_DIR/safe-gira-state-symlink-target"
mkdir -p "$STATE_OUTSIDE_LINK_TARGET"
ln -s "$STATE_OUTSIDE_LINK_TARGET" "$TMP_DIR/state-link-outside"
run_request_expect_sent "request state root via outside symlink parent accepted" "$ISO_DIR" "$TMP_DIR/state-link-outside/state"

STATE_RELATIVE_OUTSIDE="$(python3 -c 'import os,sys; print(os.path.relpath(sys.argv[1], os.getcwd()), end="")' "$TMP_DIR/relative-outside-state")"
run_request_expect_sent "request relative state root outside checkouts accepted" "$ISO_DIR" "$STATE_RELATIVE_OUTSIDE"

STATE_TILDE_HOME="$TMP_DIR/state-tilde-home"
mkdir -p "$STATE_TILDE_HOME"
# Pass a literal tilde so the helper, not this shell, expands it against the fixture HOME.
# shellcheck disable=SC2088
run_request_expect_sent "request tilde state root expands outside checkouts accepted" "$ISO_DIR" "~/safe-tilde-state" HOME="$STATE_TILDE_HOME"
STATE_TILDE_REAL="$(python3 -B -I -c 'import os,sys; print(os.path.realpath(sys.argv[1]), end="")' "$STATE_TILDE_HOME/safe-tilde-state")"
if [ "$(grep -cF -- "--state-root $STATE_TILDE_REAL " "$SPY_LOG")" -eq 2 ]; then
  record_pass "request pinned resolved state root on both preview and apply"
else
  record_fail "request pinned state root missing on preview/apply: expected=$STATE_TILDE_REAL log=$(cat "$SPY_LOG")"
fi

# Regression F2: clone object storage must be physically independent (no shared
# .git/objects via symlinks, nested symlinks, hardlinks, or Git metadata redirection).
OBJ_ROOT_LINK_CLONE="$TMP_DIR/objects-root-link-clone"
git clone -q --no-local "$ROOT_DIR" "$OBJ_ROOT_LINK_CLONE"
mv "$OBJ_ROOT_LINK_CLONE/.git/objects" "$OBJ_ROOT_LINK_CLONE/.git/objects.real"
ln -s "$ROOT_DIR/.git/objects" "$OBJ_ROOT_LINK_CLONE/.git/objects"
if [ -L "$OBJ_ROOT_LINK_CLONE/.git/objects" ] && [ -d "$ROOT_DIR/.git/objects" ]; then
  record_pass "fixture clone .git/objects symlink to original object store"
else
  record_fail "fixture clone .git/objects symlink missing"
fi
expect_workdir_rejected "request clone .git/objects symlink to original rejected" 2 "must not share object storage" "$OBJ_ROOT_LINK_CLONE"

# Inherited Git redirection variables cannot mask shared object storage.
reset_spy
run_capture env PATH="$SPY_BIN:$PATH" \
  GIT_DIR="$ROOT_DIR/.git" \
  GIT_WORK_TREE="$ROOT_DIR" \
  GIT_COMMON_DIR="$ROOT_DIR/.git" \
  GIT_OBJECT_DIRECTORY="$ROOT_DIR/.git/objects" \
  GIT_ALTERNATE_OBJECT_DIRECTORIES="$ROOT_DIR/.git/objects" \
  "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$OBJ_ROOT_LINK_CLONE" --head "$REQ_HEAD" --scope "s" --acceptance "a"
if [ "$LAST_RC" -eq 2 ] && [ "$(spy_count)" -eq 0 ] && [ ! -s "$APPLY_LAUNCH_LOG" ] \
  && printf '%s' "$LAST_ERR" | grep -qF "must not share object storage"; then
  record_pass "request inherited Git redirection cannot hide shared object storage"
else
  record_fail "request inherited Git redirection shared object storage rc=$LAST_RC calls=$(spy_count) out=$LAST_OUT err=$LAST_ERR"
fi
check_no_verdict_words "request inherited Git redirection shared object storage combined stdout+stderr" "$LAST_BOTH"
cleanup_tmp_path "$OBJ_ROOT_LINK_CLONE"

OBJ_NESTED_CLONE="$TMP_DIR/objects-nested-link-clone"
git clone -q --no-local "$ROOT_DIR" "$OBJ_NESTED_CLONE"
mv "$OBJ_NESTED_CLONE/.git/objects/pack" "$OBJ_NESTED_CLONE/.git/objects.real-pack"
ln -s "$ISO_DIR/.git/objects/pack" "$OBJ_NESTED_CLONE/.git/objects/pack"
if [ -L "$OBJ_NESTED_CLONE/.git/objects/pack" ]; then
  record_pass "fixture nested objects/pack symlink to shared pack"
else
  record_fail "fixture nested objects/pack symlink missing"
fi
expect_workdir_rejected "request clone nested objects/pack symlink rejected" 2 "nested symlink in object store" "$OBJ_NESTED_CLONE"
cleanup_tmp_path "$OBJ_NESTED_CLONE"

HL_BARE="$TMP_DIR/hardlink-source-bare"
git clone -q --bare --no-local "$ROOT_DIR" "$HL_BARE"
OBJ_HARDLINK_CLONE="$TMP_DIR/objects-hardlink-clone"
git clone -q --no-local "$ROOT_DIR" "$OBJ_HARDLINK_CLONE"
mv "$OBJ_HARDLINK_CLONE/.git/objects/pack" "$OBJ_HARDLINK_CLONE/.git/objects.real-pack"
mkdir -p "$OBJ_HARDLINK_CLONE/.git/objects/pack"
HL_LINKED=0
for hl_file in "$HL_BARE"/objects/pack/pack-*; do
  [ -f "$hl_file" ] || continue
  ln "$hl_file" "$OBJ_HARDLINK_CLONE/.git/objects/pack/$(basename "$hl_file")"
  HL_LINKED=$((HL_LINKED + 1))
done
if [ "$HL_LINKED" -ge 2 ]; then
  record_pass "fixture hardlinked pack objects from another clone"
else
  record_fail "fixture hardlinked pack objects missing (linked=$HL_LINKED)"
fi
expect_workdir_rejected "request clone hardlinked pack objects rejected" 2 "hardlinked object file in object store" "$OBJ_HARDLINK_CLONE"
cleanup_tmp_path "$OBJ_HARDLINK_CLONE"
cleanup_tmp_path "$HL_BARE"

OBJ_UNREADABLE_CLONE="$TMP_DIR/objects-unreadable-clone"
git clone -q --no-local "$ROOT_DIR" "$OBJ_UNREADABLE_CLONE"
mkdir -p "$OBJ_UNREADABLE_CLONE/.git/objects/zz-unreadable"
chmod 000 "$OBJ_UNREADABLE_CLONE/.git/objects/zz-unreadable"
if [ "$(id -u)" -eq 0 ]; then
  record_skip "request clone unreadable object store inspection fails closed (running as root)"
else
  expect_workdir_rejected "request clone unreadable object store inspection fails closed" 1 "could not inspect clone object store" "$OBJ_UNREADABLE_CLONE"
fi
chmod 755 "$OBJ_UNREADABLE_CLONE/.git/objects/zz-unreadable"
mkfifo "$OBJ_UNREADABLE_CLONE/.git/objects/zz-unreadable/entry-fifo"
expect_workdir_rejected "request clone unexpected object store entry fails closed" 1 "could not inspect clone object store" "$OBJ_UNREADABLE_CLONE"
cleanup_tmp_path "$OBJ_UNREADABLE_CLONE"

OBJ_COMMONDIR_CLONE="$TMP_DIR/objects-commondir-clone"
git clone -q --no-local "$ROOT_DIR" "$OBJ_COMMONDIR_CLONE"
printf '%s\n' "$ISO_DIR/.git" > "$OBJ_COMMONDIR_CLONE/.git/commondir"
expect_workdir_rejected "request clone commondir metadata redirection rejected" 2 "own physical Git metadata directory" "$OBJ_COMMONDIR_CLONE"
cleanup_tmp_path "$OBJ_COMMONDIR_CLONE"

OBJ_GITLINK_CLONE="$TMP_DIR/objects-gitlink-clone"
git clone -q --no-local "$ROOT_DIR" "$OBJ_GITLINK_CLONE"
mv "$OBJ_GITLINK_CLONE/.git" "$OBJ_GITLINK_CLONE/.git.real"
ln -s "$ISO_DIR/.git" "$OBJ_GITLINK_CLONE/.git"
expect_workdir_rejected "request clone .git symlink redirection rejected" 2 "physical .git directory" "$OBJ_GITLINK_CLONE"
cleanup_tmp_path "$OBJ_GITLINK_CLONE"

# Review regression: physical clone metadata, including the index, must be private to the
# clone. A clean-status clone whose index links to another clone must fail closed before gh/gira.
SHARED_INDEX_PEER="$TMP_DIR/shared-index-peer"
git clone -q --no-local "$ROOT_DIR" "$SHARED_INDEX_PEER"
SHARED_INDEX_CLONE="$TMP_DIR/shared-index-clone"
git clone -q --no-local "$ROOT_DIR" "$SHARED_INDEX_CLONE"
mv "$SHARED_INDEX_CLONE/.git/index" "$SHARED_INDEX_CLONE/.git/index.original"
ln -s "$SHARED_INDEX_PEER/.git/index" "$SHARED_INDEX_CLONE/.git/index"
SHARED_INDEX_TARGET="$(python3 -c 'import os,sys; print(os.path.realpath(sys.argv[1], strict=True), end="")' "$SHARED_INDEX_CLONE/.git/index")"
if [ -L "$SHARED_INDEX_CLONE/.git/index" ] \
  && [ "$SHARED_INDEX_TARGET" = "$(python3 -c 'import os,sys; print(os.path.realpath(sys.argv[1], strict=True), end="")' "$SHARED_INDEX_PEER/.git/index")" ] \
  && [ -z "$(git -C "$SHARED_INDEX_CLONE" status --porcelain --untracked-files=all)" ]; then
  record_pass "fixture shared metadata index symlink keeps clean status"
else
  record_fail "fixture shared metadata index symlink setup target=$SHARED_INDEX_TARGET status=[$(git -C "$SHARED_INDEX_CLONE" status --porcelain --untracked-files=all)]"
fi
expect_workdir_rejected "request clone shared metadata index symlink rejected" 2 "share or link Git metadata" "$SHARED_INDEX_CLONE"
cleanup_tmp_path "$SHARED_INDEX_CLONE"

HARDLINKED_INDEX_CLONE="$TMP_DIR/hardlinked-index-clone"
git clone -q --no-local "$ROOT_DIR" "$HARDLINKED_INDEX_CLONE"
mv "$HARDLINKED_INDEX_CLONE/.git/index" "$HARDLINKED_INDEX_CLONE/.git/index.original"
ln "$SHARED_INDEX_PEER/.git/index" "$HARDLINKED_INDEX_CLONE/.git/index"
if [ "$(stat -c '%h' "$HARDLINKED_INDEX_CLONE/.git/index")" -ge 2 ]; then
  record_pass "fixture hardlinked metadata index shares an inode with another clone"
else
  record_fail "fixture hardlinked metadata index nlink=$(stat -c '%h' "$HARDLINKED_INDEX_CLONE/.git/index")"
fi
expect_workdir_rejected "request clone hardlinked metadata index rejected" 2 "hardlinked metadata: index" "$HARDLINKED_INDEX_CLONE"
cleanup_tmp_path "$HARDLINKED_INDEX_CLONE"
cleanup_tmp_path "$SHARED_INDEX_PEER"

# Review regression: partial/promisor clones must be rejected offline before dispatch.
PARTIAL_SOURCE="$TMP_DIR/partial-source"
mkdir -p "$PARTIAL_SOURCE"
git -C "$PARTIAL_SOURCE" init -q -b main
git -C "$PARTIAL_SOURCE" config uploadpack.allowFilter true
printf 'partial fixture instruction\n' > "$PARTIAL_SOURCE/AGENTS.md"
git -C "$PARTIAL_SOURCE" add AGENTS.md
git -C "$PARTIAL_SOURCE" -c user.name=probe -c user.email=probe@example.test commit -qm "partial fixture"
PARTIAL_CLONE="$TMP_DIR/partial-promisor-clone"
git clone -q --no-local --filter=blob:none "file://$PARTIAL_SOURCE" "$PARTIAL_CLONE"
if [ "$(git -C "$PARTIAL_CLONE" config --local --get remote.origin.promisor)" = "true" ] \
  && [ -n "$(find "$PARTIAL_CLONE/.git/objects/pack" -name '*.promisor' -print -quit 2>/dev/null)" ]; then
  record_pass "fixture partial clone carries promisor configuration and pack marker"
else
  record_fail "fixture partial clone setup promisor=[$(git -C "$PARTIAL_CLONE" config --local --get remote.origin.promisor 2>/dev/null)] markers=[$(find "$PARTIAL_CLONE/.git/objects/pack" -name '*.promisor' -print 2>/dev/null)]"
fi
expect_workdir_rejected "request partial clone rejected" 2 "partial or promisor clone" "$PARTIAL_CLONE"
cleanup_tmp_path "$PARTIAL_CLONE"
cleanup_tmp_path "$PARTIAL_SOURCE"

PROMISOR_MARKER_CLONE="$TMP_DIR/promisor-marker-clone"
git clone -q --no-local "$ROOT_DIR" "$PROMISOR_MARKER_CLONE"
: > "$PROMISOR_MARKER_CLONE/.git/objects/pack/pack-fixture.promisor"
if [ -f "$PROMISOR_MARKER_CLONE/.git/objects/pack/pack-fixture.promisor" ] \
  && [ -z "$(git -C "$PROMISOR_MARKER_CLONE" status --porcelain --untracked-files=all)" ]; then
  record_pass "fixture promisor pack marker preserves clean status"
else
  record_fail "fixture promisor pack marker setup status=[$(git -C "$PROMISOR_MARKER_CLONE" status --porcelain --untracked-files=all)]"
fi
expect_workdir_rejected "request promisor pack marker clone rejected" 2 "partial or promisor clone" "$PROMISOR_MARKER_CLONE"
cleanup_tmp_path "$PROMISOR_MARKER_CLONE"

# Review regression: a full-clone check must prove complete local object integrity offline.
# A committed blob missing from the object database must fail closed before dispatch.
MISSING_OBJECT_SOURCE="$TMP_DIR/missing-object-source"
mkdir -p "$MISSING_OBJECT_SOURCE"
git -C "$MISSING_OBJECT_SOURCE" init -q -b main
printf 'missing object fixture instruction\n' > "$MISSING_OBJECT_SOURCE/AGENTS.md"
git -C "$MISSING_OBJECT_SOURCE" add AGENTS.md
git -C "$MISSING_OBJECT_SOURCE" -c user.name=probe -c user.email=probe@example.test commit -qm "missing object fixture"
MISSING_OBJECT_CLONE="$TMP_DIR/missing-object-clone"
git clone -q --no-hardlinks "$MISSING_OBJECT_SOURCE" "$MISSING_OBJECT_CLONE"
MISSING_OBJECT_BLOB="$(git -C "$MISSING_OBJECT_CLONE" rev-parse 'HEAD:AGENTS.md')"
MISSING_OBJECT_PATH="$MISSING_OBJECT_CLONE/.git/objects/${MISSING_OBJECT_BLOB:0:2}/${MISSING_OBJECT_BLOB:2}"
MISSING_OBJECT_RETAINED="$TMP_DIR/retained-missing-blob-$MISSING_OBJECT_BLOB"
mv "$MISSING_OBJECT_PATH" "$MISSING_OBJECT_RETAINED"
if [ ! -e "$MISSING_OBJECT_PATH" ] && [ -f "$MISSING_OBJECT_RETAINED" ] \
  && [ -f "$MISSING_OBJECT_CLONE/AGENTS.md" ] \
  && [ "$(git -C "$MISSING_OBJECT_CLONE" rev-parse HEAD)" = "$(git -C "$MISSING_OBJECT_SOURCE" rev-parse HEAD)" ]; then
  record_pass "fixture missing committed blob preserves worktree, index, tree, and HEAD"
else
  record_fail "fixture missing committed blob setup exists=$([ -e "$MISSING_OBJECT_PATH" ] && echo yes || echo no) retained=$([ -f "$MISSING_OBJECT_RETAINED" ] && echo yes || echo no) worktree=$([ -f "$MISSING_OBJECT_CLONE/AGENTS.md" ] && echo yes || echo no)"
fi
if git -C "$MISSING_OBJECT_CLONE" fsck --full >/dev/null 2>&1; then
  record_fail "fixture missing committed blob unexpectedly passes git fsck --full"
else
  record_pass "fixture missing committed blob fails git fsck --full"
fi
expect_workdir_rejected "request clone missing committed object rejected before gh/gira" 1 "could not inspect clone object integrity" "$MISSING_OBJECT_CLONE"
cleanup_tmp_path "$MISSING_OBJECT_CLONE"
cleanup_tmp_path "$MISSING_OBJECT_RETAINED"
cleanup_tmp_path "$MISSING_OBJECT_SOURCE"

# Positive control: a fresh independent full clone with an intact object database is accepted.
INTACT_CONTROL_CLONE="$TMP_DIR/intact-control-clone"
git clone -q --no-local "$ROOT_DIR" "$INTACT_CONTROL_CLONE"
if git -C "$INTACT_CONTROL_CLONE" fsck --full >/dev/null 2>&1; then
  record_pass "fixture intact control clone passes git fsck --full"
else
  record_fail "fixture intact control clone fsck failed"
fi
INTACT_CONTROL_REAL="$(python3 -c 'import os,sys; print(os.path.realpath(sys.argv[1], strict=True), end="")' "$INTACT_CONTROL_CLONE")"
INTACT_CONTROL_WORKDIR_JSON="$(python3 -c 'import json,sys; print(json.dumps(sys.argv[1]), end="")' "$INTACT_CONTROL_REAL")"
INTACT_CONTROL_DRYRUN="$TMP_DIR/dry-workdir-intact-control.json"
make_manifest_variant "$INTACT_CONTROL_DRYRUN" work_dir "$INTACT_CONTROL_WORKDIR_JSON"
reset_spy
run_capture env PATH="$SPY_BIN:$PATH" REQ_GIRA_DRYRUN_JSON="$INTACT_CONTROL_DRYRUN" "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$INTACT_CONTROL_CLONE" --head "$REQ_HEAD" --scope "s" --acceptance "a"
if [ "$LAST_RC" -eq 0 ] && [ "$(spy_count)" -eq 2 ] && [ -s "$REQ_GH_LOG" ] && [ -s "$APPLY_LAUNCH_LOG" ] \
  && grep -qF -- "--workdir ${INTACT_CONTROL_REAL}" "$SPY_LOG" \
  && printf '%s' "$LAST_OUT" | grep -qE "^REQUEST_SENT request_id=reviewer-run-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8} repo=StatPan/test pr=191 head=${REQ_HEAD}$"; then
  record_pass "request intact independent full clone positive control accepted and dispatched"
else
  record_fail "request intact independent full clone positive control rc=$LAST_RC calls=$(spy_count) gh=$(wc -c < "$REQ_GH_LOG" 2>/dev/null || echo 0) launch=$(wc -c < "$APPLY_LAUNCH_LOG" 2>/dev/null || echo 0) out=$LAST_OUT err=$LAST_ERR log=$(cat "$SPY_LOG" 2>/dev/null || true)"
fi
check_no_verdict_words "request intact independent full clone positive control combined stdout+stderr" "$LAST_BOTH"
cleanup_tmp_path "$INTACT_CONTROL_CLONE"

expect_exit_and_no_send "request --dry-run original workdir rejected" 2 "$SCRIPT" request --dry-run --repo StatPan/test --pr 191 --ticket 190 --workdir "$ROOT_DIR" --head "$REQ_HEAD" --scope "s" --acceptance "a"
expect_exit_and_no_send "request positional requires explicit --ticket" 2 "$SCRIPT" request 191 "s" "a" --workdir "$ISO_DIR"
expect_exit_and_no_send "request positional requires --workdir" 2 "$SCRIPT" request 191 "s" "a" --ticket 190
expect_exit_and_no_send "request invalid --repo space" 2 "$SCRIPT" request --repo "bad repo" --pr 191 --ticket 190 --workdir "$ISO_DIR" --head "$REQ_HEAD" --scope "s" --acceptance "a"
expect_exit_and_no_send "request invalid --pr with verdict word" 2 "$SCRIPT" request --pr "확인됨" --ticket 190 --workdir "$ISO_DIR" --head "$REQ_HEAD" --scope "s" --acceptance "a"
expect_exit_and_no_send "request invalid --request-id space" 2 "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$ISO_DIR" --head "$REQ_HEAD" --request-id "bad id" --scope "s" --acceptance "a"
expect_exit_and_no_send "request -- hyphen pr" 2 "$SCRIPT" request -- -pr s a
expect_exit_and_no_send "request -- hyphen scope" 2 "$SCRIPT" request -- 191 -s a
expect_exit_and_no_send "request -- hyphen acceptance" 2 "$SCRIPT" request -- 191 s -a
expect_exit_and_no_send "request duplicate whitespace --pr then valid --pr" 2 "$SCRIPT" request --repo StatPan/test --pr "   " --pr 191 --ticket 190 --workdir "$ISO_DIR" --head "$REQ_HEAD" --scope "s" --acceptance "a"
expect_exit_and_no_send "request duplicate --pr" 2 "$SCRIPT" request --repo StatPan/test --pr 191 --pr 192 --ticket 190 --workdir "$ISO_DIR" --head "$REQ_HEAD" --scope "s" --acceptance "a"

# =====================================================================
# 3. request --dry-run, success, missing binaries, failures, mismatches
# =====================================================================
reset_spy
run_capture env PATH="$SPY_BIN:$PATH" "$SCRIPT" request --dry-run --repo StatPan/test --pr 191 --ticket 190 --workdir "$ISO_DIR" --head "$REQ_HEAD" --scope "s" --acceptance "a"
if [ "$LAST_RC" -eq 0 ] \
  && [ "$(spy_count)" -eq 0 ] \
  && [ ! -s "$REQ_GH_LOG" ] \
  && [ "$(printf '%s\n' "$LAST_OUT" | wc -l | tr -d ' ')" -eq 1 ] \
  && printf '%s' "$LAST_OUT" | grep -qE "^DRY_RUN request_id=reviewer-run-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8} repo=StatPan/test pr=191 head=${REQ_HEAD}$"; then
  record_pass "request --dry-run single-line format, zero sends, zero gh calls"
else
  record_fail "request --dry-run mismatch rc=$LAST_RC calls=$(spy_count) gh=$(cat "$REQ_GH_LOG") out=$LAST_OUT err=$LAST_ERR"
fi
check_no_verdict_words "request --dry-run combined stdout+stderr" "$LAST_BOTH"

EMPTY_BIN="$TMP_DIR/empty-bin"
mkdir -p "$EMPTY_BIN"
for cmd in bash python3 git tr; do
  ln -s "$(command -v "$cmd")" "$EMPTY_BIN/$cmd"
done
run_capture env PATH="$EMPTY_BIN" "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$ISO_DIR" --head "$REQ_HEAD" --scope "s" --acceptance "a"
[ "$LAST_RC" -eq 1 ] && record_pass "request missing gira returns 1" || record_fail "request missing gira want=1 got=$LAST_RC"
check_no_verdict_words "request missing gira combined stdout+stderr" "$LAST_BOTH"

NO_GH_REQ_BIN="$TMP_DIR/no-gh-req-bin"
mkdir -p "$NO_GH_REQ_BIN"
for cmd in bash python3 git tr mktemp rm; do
  ln -sf "$(command -v "$cmd")" "$NO_GH_REQ_BIN/$cmd"
done
ln -sf "$SPY_BIN/gira" "$NO_GH_REQ_BIN/gira"
reset_spy
run_capture env PATH="$NO_GH_REQ_BIN" "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$ISO_DIR" --head "$REQ_HEAD" --scope "s" --acceptance "a"
if [ "$LAST_RC" -eq 1 ] && [ "$(spy_count)" -eq 0 ] && printf '%s' "$LAST_ERR" | grep -q "gh CLI not found"; then
  record_pass "request missing gh fails closed before gira launch"
else
  record_fail "request missing gh rc=$LAST_RC calls=$(spy_count) out=$LAST_OUT err=$LAST_ERR"
fi
check_no_verdict_words "request missing gh combined stdout+stderr" "$LAST_BOTH"

reset_spy
run_capture env PATH="$SPY_BIN:$PATH" "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$ISO_DIR" --head "$REQ_HEAD" --scope "s" --acceptance "a"
OUT1="$LAST_OUT"; BOTH1="$LAST_BOTH"; RC1="$LAST_RC"
RID1="$(printf '%s' "$OUT1" | sed -n 's/.*request_id=\([^ ]*\).*/\1/p')"
run_capture env PATH="$SPY_BIN:$PATH" "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$ISO_DIR" --head "$REQ_HEAD" --scope "s" --acceptance "a"
OUT2="$LAST_OUT"; BOTH2="$LAST_BOTH"; RC2="$LAST_RC"
RID2="$(printf '%s' "$OUT2" | sed -n 's/.*request_id=\([^ ]*\).*/\1/p')"
mapfile -t REQUEST_CALLS < "$SPY_LOG"
if [ "$RC1" -eq 0 ] && [ "$RC2" -eq 0 ] && [ "${#REQUEST_CALLS[@]}" -eq 4 ] \
  && [[ "${REQUEST_CALLS[0]}" == *"run start 190 --repo StatPan/test --role reviewer"* ]] \
  && [[ "${REQUEST_CALLS[0]}" == *"--workdir ${ISO_REAL}"* ]] \
  && [[ "${REQUEST_CALLS[0]}" == *"--verify-local --dry-run --json"* ]] \
  && [[ "${REQUEST_CALLS[0]}" == *"docs/finish-review-policy.md"* ]] \
  && [[ "${REQUEST_CALLS[0]}" == *"evidence_refs"* ]] \
  && [[ "${REQUEST_CALLS[0]}" == *"do NOT post GitHub PR reviews/comments"* ]] \
  && [[ "${REQUEST_CALLS[0]}" == *"gira run receipt"* ]] \
  && [[ "${REQUEST_CALLS[1]}" == *"run start 190 --repo StatPan/test --role reviewer"* ]] \
  && [[ "${REQUEST_CALLS[1]}" == *"--verify-local --apply --exec --json --from-preview "* ]] \
  && [[ "${REQUEST_CALLS[2]}" == *"--verify-local --dry-run --json"* ]] \
  && [[ "${REQUEST_CALLS[3]}" == *"--verify-local --apply --exec --json --from-preview "* ]] \
  && [ "$(wc -l < "$APPLY_LAUNCH_LOG" | tr -d ' ')" -eq 2 ] \
  && ! grep -q -- "run start 191" "$SPY_LOG" \
  && grep -q "pr view 191 --repo StatPan/test --json number,headRefOid,baseRefOid,baseRefName,headRefName,state" "$REQ_GH_LOG" \
  && printf '%s' "$OUT1" | grep -qE "^REQUEST_SENT request_id=reviewer-run-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8} repo=StatPan/test pr=191 head=${REQ_HEAD}$" \
  && [ -n "$RID1" ] && [ -n "$RID2" ] && [ "$RID1" != "$RID2" ]; then
  record_pass "request mock gira dry-run manifest validation, then apply, explicit ticket 190, clean isolated clone head, unique request_id"
else
  record_fail "request mock gira failed rc1=$RC1 rc2=$RC2 calls=${#REQUEST_CALLS[@]} rid1=$RID1 rid2=$RID2 out1=$OUT1 log=$(cat "$SPY_LOG") gh=$(cat "$REQ_GH_LOG")"
fi
check_no_verdict_words "request live run 1 combined stdout+stderr" "$BOTH1"
check_no_verdict_words "request live run 2 combined stdout+stderr" "$BOTH2"

# Inherited Git environment cannot redirect worktree/object/store/config resolution.
reset_spy
run_capture env PATH="$SPY_BIN:$PATH" \
  GIT_DIR="$TMP_DIR/no-git-dir" \
  GIT_WORK_TREE="$TMP_DIR/no-work-tree" \
  GIT_INDEX_FILE="$TMP_DIR/no-index" \
  GIT_COMMON_DIR="$TMP_DIR/no-common" \
  GIT_OBJECT_DIRECTORY="$TMP_DIR/no-objects" \
  GIT_ALTERNATE_OBJECT_DIRECTORIES="$TMP_DIR/no-alternates" \
  GIT_CONFIG_COUNT=1 \
  GIT_CONFIG_KEY_0=core.worktree \
  GIT_CONFIG_VALUE_0="$TMP_DIR/no-config-worktree" \
  "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$ISO_DIR" --head "$REQ_HEAD" --scope "s" --acceptance "a"
if [ "$LAST_RC" -eq 0 ] && [ "$(spy_count)" -eq 2 ] \
  && printf '%s' "$LAST_OUT" | grep -qE "^REQUEST_SENT request_id=reviewer-run-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8} repo=StatPan/test pr=191 head=${REQ_HEAD}$"; then
  record_pass "request ignores inherited Git environment redirects"
else
  record_fail "request inherited Git environment rc=$LAST_RC calls=$(spy_count) out=$LAST_OUT err=$LAST_ERR"
fi
check_no_verdict_words "request inherited Git environment combined stdout+stderr" "$LAST_BOTH"

# Branch form resolves via gh pr view and still validates manifest PR/head/base.
reset_spy
run_capture env PATH="$SPY_BIN:$PATH" "$SCRIPT" request --repo StatPan/test --pr feature/branch --ticket 190 --workdir "$ISO_DIR" --head "$REQ_HEAD" --scope "s" --acceptance "a"
if [ "$LAST_RC" -eq 0 ] && [ "$(spy_count)" -eq 2 ] \
  && grep -q "pr view feature/branch --repo StatPan/test --json number,headRefOid,baseRefOid,baseRefName,headRefName,state" "$REQ_GH_LOG" \
  && printf '%s' "$LAST_OUT" | grep -qE "^REQUEST_SENT request_id=reviewer-run-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8} repo=StatPan/test pr=feature/branch head=${REQ_HEAD}$"; then
  record_pass "request resolves branch via gh pr view and validates against resolved PR"
else
  record_fail "request branch resolution failed rc=$LAST_RC calls=$(spy_count) out=$LAST_OUT err=$LAST_ERR gh=$(cat "$REQ_GH_LOG")"
fi
check_no_verdict_words "request branch resolution combined stdout+stderr" "$LAST_BOTH"

# Omitted --head uses the resolved remote PR head and still validates exact clone HEAD.
reset_spy
run_capture env PATH="$SPY_BIN:$PATH" "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$ISO_DIR" --scope "s" --acceptance "a"
if [ "$LAST_RC" -eq 0 ] && [ "$(spy_count)" -eq 2 ] \
  && printf '%s' "$LAST_OUT" | grep -qE "^REQUEST_SENT request_id=reviewer-run-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8} repo=StatPan/test pr=191 head=${REQ_HEAD}$"; then
  record_pass "request omitted --head resolves remote PR head and validates manifest"
else
  record_fail "request omitted --head failed rc=$LAST_RC calls=$(spy_count) out=$LAST_OUT err=$LAST_ERR"
fi
check_no_verdict_words "request omitted --head combined stdout+stderr" "$LAST_BOTH"

# Remote/head mismatches fail closed with zero gira calls.
ALT_PR_HEAD="$TMP_DIR/req-pr-other-head.json"
make_pr_variant "$ALT_PR_HEAD" headRefOid "\"${HEAD_B}\""
reset_spy
run_capture env PATH="$SPY_BIN:$PATH" REQ_GH_PR_JSON="$ALT_PR_HEAD" "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$ISO_DIR" --head "$REQ_HEAD" --scope "s" --acceptance "a"
if [ "$LAST_RC" -eq 1 ] && [ "$(spy_count)" -eq 0 ] && printf '%s' "$LAST_ERR" | grep -q -- "--head does not match remote PR head"; then
  record_pass "request rejects --head mismatch with remote PR before gira"
else
  record_fail "request remote head mismatch rc=$LAST_RC calls=$(spy_count) out=$LAST_OUT err=$LAST_ERR"
fi
check_no_verdict_words "request remote head mismatch combined stdout+stderr" "$LAST_BOTH"

reset_spy
run_capture env PATH="$SPY_BIN:$PATH" REQ_GH_PR_JSON="$ALT_PR_HEAD" "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$ISO_DIR" --head "$HEAD_B" --scope "s" --acceptance "a"
if [ "$LAST_RC" -eq 1 ] && [ "$(spy_count)" -eq 0 ] && printf '%s' "$LAST_ERR" | grep -q -- "--workdir HEAD does not match remote PR head"; then
  record_pass "request rejects clone HEAD mismatch with remote PR before gira"
else
  record_fail "request clone head mismatch rc=$LAST_RC calls=$(spy_count) out=$LAST_OUT err=$LAST_ERR"
fi
check_no_verdict_words "request clone head mismatch combined stdout+stderr" "$LAST_BOTH"

ALT_PR_NUMBER="$TMP_DIR/req-pr-other-number.json"
make_pr_variant "$ALT_PR_NUMBER" number '192'
reset_spy
run_capture env PATH="$SPY_BIN:$PATH" REQ_GH_PR_JSON="$ALT_PR_NUMBER" "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$ISO_DIR" --head "$REQ_HEAD" --scope "s" --acceptance "a"
if [ "$LAST_RC" -eq 1 ] && [ "$(spy_count)" -eq 0 ] && printf '%s' "$LAST_ERR" | grep -q "resolved PR #192 for requested PR #191"; then
  record_pass "request rejects gh pr view PR number mismatch before gira"
else
  record_fail "request PR number mismatch rc=$LAST_RC calls=$(spy_count) out=$LAST_OUT err=$LAST_ERR"
fi
check_no_verdict_words "request PR number mismatch combined stdout+stderr" "$LAST_BOTH"

expect_manifest_mismatch() {
  local name="$1"
  local field="$2"
  local value_json="$3"
  local expected="$4"
  local variant="$TMP_DIR/dry-${name}.json"
  make_manifest_variant "$variant" "$field" "$value_json"
  reset_spy
  run_capture env PATH="$SPY_BIN:$PATH" REQ_GIRA_DRYRUN_JSON="$variant" "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$ISO_DIR" --head "$REQ_HEAD" --scope "s" --acceptance "a"
  if [ "$LAST_RC" -eq 1 ] && [ "$(spy_count)" -eq 1 ] \
    && grep -q -- "--dry-run --json" "$SPY_LOG" \
    && ! grep -q -- "--apply" "$SPY_LOG" \
    && printf '%s' "$LAST_ERR" | grep -q "$expected"; then
    record_pass "request manifest mismatch ${name} fails closed before apply"
  else
    record_fail "request manifest mismatch ${name} rc=$LAST_RC calls=$(spy_count) out=$LAST_OUT err=$LAST_ERR log=$(cat "$SPY_LOG")"
  fi
  check_no_verdict_words "request manifest mismatch ${name} combined stdout+stderr" "$LAST_BOTH"
}

expect_manifest_mismatch repo repo '"StatPan/other"' repo_mismatch
expect_manifest_mismatch ticket ticket '191' ticket_mismatch
expect_manifest_mismatch role role '"implementer"' role_mismatch
expect_manifest_mismatch pull_request pull_request '192' pull_request_mismatch
expect_manifest_mismatch head_sha head_sha "\"${HEAD_B}\"" head_sha_mismatch
expect_manifest_mismatch base_sha base_sha "\"${BASE_B}\"" base_sha_mismatch
expect_manifest_mismatch base_ref base_ref '"develop"' base_ref_mismatch
expect_manifest_mismatch run_id run_id '"reviewer-run-fixture-other"' run_id_mismatch
expect_manifest_mismatch work_dir work_dir '"/tmp/not-the-isolated-clone"' work_dir_mismatch
ISO_LINK="$TMP_DIR/isolated-link"
ln -s "$ISO_DIR" "$ISO_LINK"
ISO_LINK_JSON="$(printf '"%s"' "$ISO_LINK")"
expect_manifest_mismatch work_dir_symlink work_dir "$ISO_LINK_JSON" work_dir_mismatch

# Regression F3: a symlink followed by `..` can lexically normalize to the clone
# while physically resolving elsewhere; only the exact canonical path is valid.
ISO_PARENT="$(dirname "$ISO_REAL")"
ISO_BASE="$(basename "$ISO_REAL")"
TRAVERSAL_ROOT="$TMP_DIR/traversal-root"
mkdir -p "$TRAVERSAL_ROOT/nested/deeper" "$TRAVERSAL_ROOT/nested/$ISO_BASE"
TRAVERSAL_LINK="$ISO_PARENT/isolated-parent-link"
ln -s "$TRAVERSAL_ROOT/nested/deeper" "$TRAVERSAL_LINK"
TRAVERSAL_WORKDIR="$TRAVERSAL_LINK/../$ISO_BASE"
TRAVERSAL_JSON="$(printf '"%s"' "$TRAVERSAL_WORKDIR")"
NORM_TRAVERSAL="$(python3 -c 'import os, sys; print(os.path.normpath(sys.argv[1]))' "$TRAVERSAL_WORKDIR")"
REAL_TRAVERSAL="$(python3 -c 'import os, sys; print(os.path.realpath(sys.argv[1]))' "$TRAVERSAL_WORKDIR")"
if [ "$NORM_TRAVERSAL" = "$ISO_REAL" ] && [ "$REAL_TRAVERSAL" != "$ISO_REAL" ]; then
  record_pass "fixture symlink-plus-dotdot lexically matches but physically differs"
else
  record_fail "fixture symlink-plus-dotdot wrong norm=$NORM_TRAVERSAL real=$REAL_TRAVERSAL expected=$ISO_REAL"
fi
expect_manifest_mismatch work_dir_symlink_parent_traversal work_dir "$TRAVERSAL_JSON" work_dir_mismatch

SIBLING_DIR="$ISO_PARENT/isolated-sibling"
mkdir -p "$SIBLING_DIR"
DOTDOT_WORKDIR="$SIBLING_DIR/../$ISO_BASE"
DOTDOT_JSON="$(printf '"%s"' "$DOTDOT_WORKDIR")"
expect_manifest_mismatch work_dir_dotdot_noncanonical work_dir "$DOTDOT_JSON" work_dir_mismatch
TRAILING_SLASH_JSON="$(printf '"%s/"' "$ISO_REAL")"
expect_manifest_mismatch work_dir_trailing_slash work_dir "$TRAILING_SLASH_JSON" work_dir_mismatch
expect_manifest_mismatch work_dir_leading_space work_dir "\" $ISO_REAL\"" work_dir_mismatch
expect_manifest_mismatch work_dir_trailing_space work_dir "\"$ISO_REAL \"" work_dir_mismatch

# Positive control: the exact physical canonical clone path remains accepted.
reset_spy
run_capture env PATH="$SPY_BIN:$PATH" "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$ISO_DIR" --head "$REQ_HEAD" --scope "s" --acceptance "a"
if [ "$LAST_RC" -eq 0 ] && [ "$(spy_count)" -eq 2 ] \
  && printf '%s' "$LAST_OUT" | grep -qE "^REQUEST_SENT request_id=reviewer-run-[0-9]{8}T[0-9]{6}Z-[0-9a-f]{8} repo=StatPan/test pr=191 head=${REQ_HEAD}$"; then
  record_pass "request manifest exact canonical work_dir positive control accepted"
else
  record_fail "request manifest exact canonical work_dir positive control rc=$LAST_RC calls=$(spy_count) out=$LAST_OUT err=$LAST_ERR"
fi
check_no_verdict_words "request manifest exact canonical work_dir positive control combined stdout+stderr" "$LAST_BOTH"

BAD_DRYRUN_JSON="$TMP_DIR/dry-bad.json"
printf '{not-json' > "$BAD_DRYRUN_JSON"
reset_spy
run_capture env PATH="$SPY_BIN:$PATH" REQ_GIRA_DRYRUN_JSON="$BAD_DRYRUN_JSON" "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$ISO_DIR" --head "$REQ_HEAD" --scope "s" --acceptance "a"
if [ "$LAST_RC" -eq 1 ] && [ "$(spy_count)" -eq 1 ] && ! grep -q -- "--apply" "$SPY_LOG" && printf '%s' "$LAST_ERR" | grep -q "invalid_json"; then
  record_pass "request malformed dry-run JSON fails closed before apply"
else
  record_fail "request malformed dry-run JSON rc=$LAST_RC calls=$(spy_count) out=$LAST_OUT err=$LAST_ERR"
fi
check_no_verdict_words "request malformed dry-run combined stdout+stderr" "$LAST_BOTH"

FAIL_BIN="$TMP_DIR/fail-bin"
FAIL_LOG="$TMP_DIR/fail-calls.log"
mkdir -p "$FAIL_BIN"
cat <<EOF > "$FAIL_BIN/gira"
#!/usr/bin/env bash
if [[ "\${1-}" == "config" && "\${2-}" == "storage" ]]; then
  exec "\${GIRA_BACKEND:?}" "\$@"
fi
echo "\$*" >> "$FAIL_LOG"
echo "확인됨 확인 안 됨 관측 불가"
echo "mock runner failure 확인됨 확인 안 됨 관측 불가" >&2
exit 42
EOF
chmod +x "$FAIL_BIN/gira"
: > "$FAIL_LOG"
reset_spy
run_capture env PATH="$FAIL_BIN:$SPY_BIN:$PATH" "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$ISO_DIR" --head "$REQ_HEAD" --scope "s" --acceptance "a"
if [ "$LAST_RC" -eq 1 ] && printf '%s' "$LAST_ERR" | grep -q "internal_code=42" \
  && [ "$(wc -l < "$FAIL_LOG" | tr -d ' ')" -eq 1 ] \
  && grep -q -- "--dry-run --json" "$FAIL_LOG" && ! grep -q -- "--apply" "$FAIL_LOG"; then
  record_pass "request dry-run gira failure stops before apply with normalized exit 1 internal_code=42"
else
  record_fail "request dry-run gira failure failed rc=$LAST_RC out=$LAST_OUT err=$LAST_ERR calls=$(cat "$FAIL_LOG")"
fi
check_no_verdict_words "request dry-run failure combined stdout+stderr" "$LAST_BOTH"

APPLY_FAIL_BIN="$TMP_DIR/apply-fail-bin"
APPLY_FAIL_LOG="$TMP_DIR/apply-fail-calls.log"
mkdir -p "$APPLY_FAIL_BIN"
cat <<EOF > "$APPLY_FAIL_BIN/gira"
#!/usr/bin/env bash
if [[ "\${1-}" == "config" && "\${2-}" == "storage" ]]; then
  exec "\${GIRA_BACKEND:?}" "\$@"
fi
echo "\$*" >> "$APPLY_FAIL_LOG"
if [[ "\$*" == *"--dry-run"* ]]; then
  python3 "\${DRYRUN_RENDER:?}" "\${REQ_GIRA_DRYRUN_JSON:?}" "\$@"
  exit 0
fi
if ! python3 "\${APPLY_VERIFY:?}" "\$@"; then
  exit 65
fi
echo "확인됨 확인 안 됨 관측 불가"
echo "mock apply failure 확인됨 확인 안 됨 관측 불가" >&2
exit 43
EOF
chmod +x "$APPLY_FAIL_BIN/gira"
: > "$APPLY_FAIL_LOG"
reset_spy
run_capture env PATH="$APPLY_FAIL_BIN:$SPY_BIN:$PATH" "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$ISO_DIR" --head "$REQ_HEAD" --scope "s" --acceptance "a"
if [ "$LAST_RC" -eq 1 ] && printf '%s' "$LAST_ERR" | grep -q "internal_code=43" \
  && [ "$(wc -l < "$APPLY_FAIL_LOG" | tr -d ' ')" -eq 2 ] \
  && grep -q -- "--dry-run --json" "$APPLY_FAIL_LOG" \
  && grep -q -- "--apply --exec --json --from-preview " "$APPLY_FAIL_LOG"; then
  record_pass "request apply gira failure after validated dry-run returns 1 internal_code=43"
else
  record_fail "request apply gira failure failed rc=$LAST_RC out=$LAST_OUT err=$LAST_ERR calls=$(cat "$APPLY_FAIL_LOG")"
fi
check_no_verdict_words "request apply failure combined stdout+stderr" "$LAST_BOTH"

# Regression F1: --from-preview binds apply to the exact validated dry-run JSON.
MUTATE_APPLY_BIN="$TMP_DIR/mutate-apply-bin"
mkdir -p "$MUTATE_APPLY_BIN"
cat <<'EOF' > "$MUTATE_APPLY_BIN/gira"
#!/usr/bin/env bash
if [[ "${1-}" == "config" && "${2-}" == "storage" ]]; then
  exec "${GIRA_BACKEND:?}" "$@"
fi
echo "$*" >> "${MUTATE_LOG:?}"
if [[ "$*" == *"--dry-run"* ]]; then
  python3 "${DRYRUN_RENDER:?}" "${REQ_GIRA_DRYRUN_JSON:?}" "$@"
  cp "${MUTATE_PR_JSON:?}" "${REQ_GH_PR_JSON:?}"
  exit 0
fi
python3 "${APPLY_VERIFY:?}" "$@"
EOF
chmod +x "$MUTATE_APPLY_BIN/gira"

expect_preview_apply_mismatch() {
  local name="$1"
  local pr_variant="$2"
  local state_file="$TMP_DIR/f1-state-${name}.json"
  local mutate_log="$TMP_DIR/f1-mutate-${name}.log"
  cp "$REQ_GH_PR_JSON" "$state_file"
  : > "$mutate_log"
  reset_spy
  run_capture env PATH="$MUTATE_APPLY_BIN:$SPY_BIN:$PATH" \
    REQ_GH_PR_JSON="$state_file" MUTATE_PR_JSON="$pr_variant" MUTATE_LOG="$mutate_log" \
    "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$ISO_DIR" --head "$REQ_HEAD" --scope "s" --acceptance "a"
  if [ "$LAST_RC" -eq 1 ] && [ "$(wc -l < "$mutate_log" | tr -d ' ')" -eq 2 ] \
    && grep -q -- "--dry-run --json" "$mutate_log" \
    && grep -q -- "--apply --exec --json --from-preview " "$mutate_log" \
    && [ ! -s "$APPLY_LAUNCH_LOG" ] \
    && printf '%s' "$LAST_ERR" | grep -q "internal_code=65"; then
    record_pass "request apply from-preview rejects changed PR ${name} before launch"
  else
    record_fail "request apply from-preview changed ${name} rc=$LAST_RC launch=$(wc -c < "$APPLY_LAUNCH_LOG") out=$LAST_OUT err=$LAST_ERR log=$(cat "$mutate_log")"
  fi
  check_no_verdict_words "request apply from-preview changed ${name} combined stdout+stderr" "$LAST_BOTH"
}

F1_HEAD_ALT="$TMP_DIR/f1-pr-head.json"
make_pr_variant "$F1_HEAD_ALT" headRefOid "\"${HEAD_B}\""
expect_preview_apply_mismatch head_sha "$F1_HEAD_ALT"
F1_BASE_SHA_ALT="$TMP_DIR/f1-pr-base-sha.json"
make_pr_variant "$F1_BASE_SHA_ALT" baseRefOid "\"${BASE_B}\""
expect_preview_apply_mismatch base_sha "$F1_BASE_SHA_ALT"
F1_BASE_REF_ALT="$TMP_DIR/f1-pr-base-ref.json"
make_pr_variant "$F1_BASE_REF_ALT" baseRefName '"develop"'
expect_preview_apply_mismatch base_ref "$F1_BASE_REF_ALT"

UNSUPPORTED_ENGINE_BIN="$TMP_DIR/unsupported-engine-bin"
UNSUPPORTED_LOG="$TMP_DIR/unsupported-engine-calls.log"
mkdir -p "$UNSUPPORTED_ENGINE_BIN"
cat <<'EOF' > "$UNSUPPORTED_ENGINE_BIN/gira"
#!/usr/bin/env bash
if [[ "${1-}" == "config" && "${2-}" == "storage" ]]; then
  exec "${GIRA_BACKEND:?}" "$@"
fi
echo "$*" >> "${UNSUPPORTED_LOG:?}"
if [[ "$*" == *"--dry-run"* ]]; then
  python3 "${DRYRUN_RENDER:?}" "${REQ_GIRA_DRYRUN_JSON:?}" "$@"
  exit 0
fi
if [[ "$*" == *"--from-preview"* ]]; then
  echo "unsupported flag: --from-preview" >&2
  exit 2
fi
echo "old engine invoked without --from-preview fallback" >&2
exit 64
EOF
chmod +x "$UNSUPPORTED_ENGINE_BIN/gira"
: > "$UNSUPPORTED_LOG"
reset_spy
run_capture env PATH="$UNSUPPORTED_ENGINE_BIN:$SPY_BIN:$PATH" UNSUPPORTED_LOG="$UNSUPPORTED_LOG" \
  "$SCRIPT" request --repo StatPan/test --pr 191 --ticket 190 --workdir "$ISO_DIR" --head "$REQ_HEAD" --scope "s" --acceptance "a"
if [ "$LAST_RC" -eq 1 ] && [ "$(wc -l < "$UNSUPPORTED_LOG" | tr -d ' ')" -eq 2 ] \
  && grep -q -- "--dry-run --json" "$UNSUPPORTED_LOG" \
  && grep -q -- "--apply --exec --json --from-preview " "$UNSUPPORTED_LOG" \
  && [ "$(grep -c -- "--apply" "$UNSUPPORTED_LOG")" -eq 1 ] \
  && [ ! -s "$APPLY_LAUNCH_LOG" ] \
  && printf '%s' "$LAST_ERR" | grep -q "internal_code=2"; then
  record_pass "request apply unsupported --from-preview engine fails closed with no fallback launch"
else
  record_fail "request apply unsupported engine rc=$LAST_RC launch=$(wc -c < "$APPLY_LAUNCH_LOG") out=$LAST_OUT err=$LAST_ERR log=$(cat "$UNSUPPORTED_LOG")"
fi
check_no_verdict_words "request apply unsupported engine combined stdout+stderr" "$LAST_BOTH"
cleanup_tmp_path "$ISO_DIR"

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
# 5. verify usage errors + no file/test-mode bypass -> exit 2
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
[ "$LAST_RC" -eq 2 ] && record_pass "verify rejects removed --reviews-file/--policy-file bypass -> exit 2" || record_fail "verify removed fixture flags rc=$LAST_RC err=$LAST_ERR"
run_capture env REVIEW_GATE_ALLOW_TEST_FIXTURES=1 "$SCRIPT" verify --pr 191 --reviews-file "$TMP_DIR/nonexistent.json"
[ "$LAST_RC" -eq 2 ] && record_pass "verify rejects fixture env bypass -> exit 2" || record_fail "verify fixture env bypass rc=$LAST_RC err=$LAST_ERR"

# =====================================================================
# 6. verify thin real-Gira adapter semantics via mocked `gh` PATH only
# =====================================================================
GH_MOCK_BIN="$TMP_DIR/gh-mock-bin"
GH_MOCK_STATE=""
GH_MOCK_LOG="$TMP_DIR/gh-mock.log"
mkdir -p "$GH_MOCK_BIN"
cat <<'EOF' > "$GH_MOCK_BIN/gh"
#!/usr/bin/env bash
set -euo pipefail
state="${GH_MOCK_STATE:?}"
printf '%s\n' "$*" >> "${GH_MOCK_LOG:-$state/calls.log}"
args="$*"
if [[ "$args" == "issue view "* ]]; then
  echo '{"number":190,"title":"t","body":"Closes #190"}'
  exit 0
fi
if [[ "$args" == "repo view "* ]]; then
  echo '{"nameWithOwner":"StatPan/test","viewerPermission":"ADMIN","defaultBranchRef":{"name":"main"}}'
  exit 0
fi
if [[ "$args" == *"/issues/190/timeline"* ]]; then
  cat "$state/timeline.json"
  exit 0
fi
if [[ "$args" == *"/issues/190"* && "$args" != *"/timeline"* ]]; then
  echo '{"number":190,"title":"t","body":"Closes #190","state":"open"}'
  exit 0
fi
if [[ "$args" == *"/contents/.gira/config.yaml"* || "$args" == *"/contents/.gira/config.toml"* ]]; then
  if [ -f "$state/config_missing" ]; then
    echo "HTTP 404: Not Found" >&2
    exit 1
  fi
  cat "$state/config_response.json"
  exit 0
fi
if [[ "$args" == *"/contents/config/independent-review-gate.v1.json"* ]]; then
  if [ -f "$state/policy_missing" ]; then
    echo "HTTP 404: Not Found" >&2
    exit 1
  fi
  cat "$state/policy_response.json"
  exit 0
fi
if [[ "$args" == *"/git/ref/heads/"* ]]; then
  cat "$state/base_tip.txt"
  exit 0
fi
if [[ "$args" == *"/pulls/"*"/reviews"* ]]; then
  if [[ "$args" == *"--slurp"* ]]; then
    python3 - "$state/reviews.json" <<'PY'
import json, sys
with open(sys.argv[1], "r", encoding="utf-8") as f:
    data = json.load(f)
print(json.dumps([data]), end="")
PY
  else
    cat "$state/reviews.json"
  fi
  exit 0
fi
if [[ "$args" == *"/branches/"*"/protection"* || "$args" == *"/rules/branches/"* ]]; then
  exit 1
fi
if [[ "$args" == *"/commits/"*"/check-runs"* ]]; then
  echo '[{"total_count":0,"check_runs":[]}]'
  exit 0
fi
if [[ "$args" == *"/commits/"*"/status"* ]]; then
  echo '[{"statuses":[]}]'
  exit 0
fi
if [[ "$args" == *"/pulls/"* ]]; then
  if [[ -f "$state/initial-pr.json" && ! -e "$state/initial-read" ]]; then
    : > "$state/initial-read"
    cat "$state/initial-pr.json"
  else
    cat "$state/pr.json"
  fi
  exit 0
fi
exit 1
EOF
chmod +x "$GH_MOCK_BIN/gh"

gh_mock_state() {
  GH_MOCK_STATE="$(mktemp -d "${TMP_DIR:?}/gh-mock-state.XXXXXXXX")"
  local reviews_file="$1"
  local policy_file="${2:-$POLICY_FILE}"
  local base_tip="${3:-$BASE_A}"
  local head_sha="${4:-$HEAD_A}"
  local base_sha="${5:-$BASE_A}"
  local base_ref="${6:-main}"
  local config_mode="${7:-present}"
  local config_file="${8:-}"
  cp "$reviews_file" "$GH_MOCK_STATE/reviews.json"
  printf '%s\n' "$base_tip" > "$GH_MOCK_STATE/base_tip.txt"
  printf '{"number":191,"title":"t","body":"Closes #190","state":"open","html_url":"https://github.com/StatPan/test/pull/191","user":{"login":"StatPan"},"draft":false,"merged_at":null,"merge_commit_sha":"","mergeable_state":"clean","head":{"ref":"issue-190","sha":"%s"},"base":{"ref":"%s","sha":"%s"}}\n' "$head_sha" "$base_ref" "$base_sha" > "$GH_MOCK_STATE/pr.json"
  cat > "$GH_MOCK_STATE/timeline.json" <<'EOF'
[{"event":"cross-referenced","source":{"issue":{"number":191,"pull_request":{"url":"https://api.github.com/repos/StatPan/test/pulls/191","html_url":"https://github.com/StatPan/test/pull/191"}}}}]
EOF
  if [ -n "$config_file" ]; then
    cp "$config_file" "$GH_MOCK_STATE/base_config.yaml"
  else
    sed 's#^repo: .*#repo: StatPan/test#' "$ROOT_DIR/.gira/config.yaml" > "$GH_MOCK_STATE/base_config.yaml"
  fi
  if [ "$config_mode" = "__MISSING__" ]; then
    : > "$GH_MOCK_STATE/config_missing"
  else
    python3 - "$GH_MOCK_STATE/base_config.yaml" ".gira/config.yaml" "$GH_MOCK_STATE/config_response.json" <<'PY'
import base64, json, sys
raw = open(sys.argv[1], "rb").read()
with open(sys.argv[3], "w", encoding="utf-8") as f:
    json.dump({"type": "file", "path": sys.argv[2], "encoding": "base64", "content": base64.b64encode(raw).decode()}, f)
PY
  fi
  if [ "$policy_file" = "__MISSING__" ]; then
    : > "$GH_MOCK_STATE/policy_missing"
  else
    python3 - "$policy_file" ".gira/config.yaml" "$GH_MOCK_STATE/policy_response.json" <<'PY'
import base64, json, sys
raw = open(sys.argv[1], "rb").read()
with open(sys.argv[3], "w", encoding="utf-8") as f:
    json.dump({"type": "file", "path": "config/independent-review-gate.v1.json", "encoding": "base64", "content": base64.b64encode(raw).decode()}, f)
PY
  fi
}

run_verify_mock() {
  run_capture env PATH="$GH_MOCK_BIN:$PATH" GH_MOCK_STATE="$GH_MOCK_STATE" GH_MOCK_LOG="$GH_MOCK_LOG" "$SCRIPT" verify --repo StatPan/test --pr 191 "$@"
}

# Real Gira executes against mocked gh; this wrapper only mutates the emitted
# JSON so adapter binding and review_evidence-only checks can be exercised.
REAL_GIRA_BIN="$(command -v gira)"
GIRA_MUTATE_SCRIPT="$TMP_DIR/mutate-gira-result.py"
cat <<'PY' > "$GIRA_MUTATE_SCRIPT"
import json, sys
field, value_json = sys.argv[1:3]
data = json.load(sys.stdin)
value = json.loads(value_json)
parts = field.split(".")
node = data
for part in parts[:-1]:
    if not isinstance(node, dict) or part not in node:
        raise SystemExit(1)
    node = node[part]
if not isinstance(node, dict):
    raise SystemExit(1)
node[parts[-1]] = value
json.dump(data, sys.stdout)
PY
GIRA_MUTATE_BIN="$TMP_DIR/gira-mutate-bin"
mkdir -p "$GIRA_MUTATE_BIN"
cat <<'EOF' > "$GIRA_MUTATE_BIN/gira"
#!/usr/bin/env bash
set -euo pipefail
out="$("${REAL_GIRA_BIN:?}" "$@")"
printf '%s' "$out" | python3 "${GIRA_MUTATE_SCRIPT:?}" "${GIRA_MUTATE_FIELD:?}" "${GIRA_MUTATE_VALUE:?}"
EOF
chmod +x "$GIRA_MUTATE_BIN/gira"
run_verify_mutated() {
  local field="$1"
  local value_json="$2"
  shift 2
  run_capture env PATH="$GIRA_MUTATE_BIN:$GH_MOCK_BIN:$PATH" \
    GH_MOCK_STATE="$GH_MOCK_STATE" GH_MOCK_LOG="$GH_MOCK_LOG" \
    REAL_GIRA_BIN="$REAL_GIRA_BIN" GIRA_MUTATE_SCRIPT="$GIRA_MUTATE_SCRIPT" \
    GIRA_MUTATE_FIELD="$field" GIRA_MUTATE_VALUE="$value_json" \
    "$SCRIPT" verify --repo StatPan/test --pr 191 "$@"
}

GO_BODY="$(make_receipt_body '{}')"
write_reviews "$TMP_DIR/r_go.json" "$(make_review_obj 101 COMMENTED "$HEAD_A" StatPan "$TS_1" "$GO_BODY")"
gh_mock_state "$TMP_DIR/r_go.json"
run_verify_mock --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
if [ "$LAST_RC" -eq 0 ] && printf '%s' "$LAST_OUT" | grep -qE "^STATE=APPROVED review_id=101 recorder=StatPan reviewer_id=reviewer-run-1 head=${HEAD_A} base=${BASE_A}$"; then
  record_pass "verify valid GO receipt via mocked gh -> exit 0"
else
  record_fail "verify valid GO receipt failed rc=$LAST_RC out=$LAST_OUT err=$LAST_ERR"
fi
check_no_verdict_words "verify valid GO combined stdout+stderr" "$LAST_BOTH"

# A valid later response must not repair an invalid first PR identity.
for number in '192' 'missing' 'null' 'true' '191.0' '"191"'; do
  gh_mock_state "$TMP_DIR/r_go.json"
  python3 - "$GH_MOCK_STATE/pr.json" "$number" > "$GH_MOCK_STATE/initial-pr.json" <<'PY'
import json, sys
with open(sys.argv[1], encoding="utf-8") as f:
    pr = json.load(f)
if sys.argv[2] == "missing":
    del pr["number"]
else:
    pr["number"] = json.loads(sys.argv[2])
json.dump(pr, sys.stdout)
PY
  run_verify_mock --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
  if [ "$LAST_RC" -eq 1 ] && [ "$LAST_OUT" = 'STATE=UNOBSERVABLE reason=pr_metadata_invalid' ]; then
    record_pass "verify rejects initial PR number $number"
  else
    record_fail "initial PR number $number rc=$LAST_RC out=$LAST_OUT err=$LAST_ERR"
  fi
done

# Actual Gira sees a valid receipt on a different branch at the same commit.
alt_body="$(make_receipt_body '{"base_ref":"review-alt"}')"
write_reviews "$TMP_DIR/alt.json" "$(make_review_obj 101 COMMENTED "$HEAD_A" StatPan "$TS_1" "$alt_body")"
sed 's/\["main"\]/["main","review-alt"]/' "$POLICY_FILE" > "$TMP_DIR/alt-policy.json"
initial_pr="$GH_MOCK_STATE/pr.json"
gh_mock_state "$TMP_DIR/alt.json" "$TMP_DIR/alt-policy.json" "$BASE_A" "$HEAD_A" "$BASE_A" review-alt
cp "$initial_pr" "$GH_MOCK_STATE/initial-pr.json"
run_verify_mock --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
if [ "$LAST_RC" -eq 1 ] && [ "$LAST_OUT" = 'STATE=UNOBSERVABLE reason=base_ref_mismatch' ]; then
  record_pass 'verify rejects mid-read same-SHA branch change'
else
  record_fail "retarget rc=$LAST_RC out=$LAST_OUT err=$LAST_ERR"
fi
run_verify_mock --head "$HEAD_A" --base-sha "$BASE_A" --base-ref review-alt
if [ "$LAST_RC" -eq 0 ] && [[ "$LAST_OUT" == 'STATE=APPROVED review_id=101 '* ]]; then
  record_pass 'verify accepts matching review-alt control'
else
  record_fail "retarget control rc=$LAST_RC out=$LAST_OUT err=$LAST_ERR"
fi

# Caller base/head/ref flags must exactly match PR metadata before Gira runs.
gh_mock_state "$TMP_DIR/r_go.json"
run_verify_mock --head "$HEAD_A" --base-sha "$BASE_B" --base-ref main
if [ "$LAST_RC" -eq 1 ] && [ "$LAST_OUT" = "STATE=UNOBSERVABLE reason=base_sha_mismatch" ]; then
  record_pass "verify caller --base-sha mismatch -> base_sha_mismatch"
else
  record_fail "verify caller base_sha mismatch rc=$LAST_RC out=$LAST_OUT err=$LAST_ERR"
fi
gh_mock_state "$TMP_DIR/r_go.json"
run_verify_mock --head "$HEAD_A" --base-sha "$BASE_A" --base-ref feature
if [ "$LAST_RC" -eq 1 ] && [ "$LAST_OUT" = "STATE=UNOBSERVABLE reason=base_ref_mismatch" ]; then
  record_pass "verify caller --base-ref mismatch -> base_ref_mismatch"
else
  record_fail "verify caller base_ref mismatch rc=$LAST_RC out=$LAST_OUT err=$LAST_ERR"
fi

# The adapter fails closed when real Gira's ticket/repo/PR/head/base binding
# does not match the requested PR; it also consumes only review_evidence.
gh_mock_state "$TMP_DIR/r_go.json"
run_verify_mutated repo '"StatPan/other"' --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
if [ "$LAST_RC" -eq 1 ] && [ "$LAST_OUT" = "STATE=UNOBSERVABLE reason=review_evidence_unavailable" ]; then
  record_pass "verify rejects Gira repo binding mismatch"
else
  record_fail "verify Gira repo binding mismatch rc=$LAST_RC out=$LAST_OUT err=$LAST_ERR"
fi
gh_mock_state "$TMP_DIR/r_go.json"
run_verify_mutated issue '191' --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
if [ "$LAST_RC" -eq 1 ] && [ "$LAST_OUT" = "STATE=UNOBSERVABLE reason=review_evidence_unavailable" ]; then
  record_pass "verify rejects Gira ticket binding mismatch"
else
  record_fail "verify Gira ticket binding mismatch rc=$LAST_RC out=$LAST_OUT err=$LAST_ERR"
fi
gh_mock_state "$TMP_DIR/r_go.json"
run_verify_mutated pr_number '192' --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
if [ "$LAST_RC" -eq 1 ] && [ "$LAST_OUT" = "STATE=UNOBSERVABLE reason=review_evidence_unavailable" ]; then
  record_pass "verify rejects Gira PR binding mismatch"
else
  record_fail "verify Gira PR binding mismatch rc=$LAST_RC out=$LAST_OUT err=$LAST_ERR"
fi
gh_mock_state "$TMP_DIR/r_go.json"
run_verify_mutated review_evidence.head_sha "\"${HEAD_B}\"" --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
if [ "$LAST_RC" -eq 1 ] && [ "$LAST_OUT" = "STATE=UNOBSERVABLE reason=review_evidence_unavailable" ]; then
  record_pass "verify rejects Gira review_evidence head binding mismatch"
else
  record_fail "verify Gira evidence head binding mismatch rc=$LAST_RC out=$LAST_OUT err=$LAST_ERR"
fi
gh_mock_state "$TMP_DIR/r_go.json"
run_verify_mutated review_evidence.base_sha "\"${BASE_B}\"" --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
if [ "$LAST_RC" -eq 1 ] && [ "$LAST_OUT" = "STATE=UNOBSERVABLE reason=review_evidence_unavailable" ]; then
  record_pass "verify rejects Gira review_evidence base binding mismatch"
else
  record_fail "verify Gira evidence base binding mismatch rc=$LAST_RC out=$LAST_OUT err=$LAST_ERR"
fi
# Native approval and policy exemptions are not independent receipts.
for mutation in 'status:"not_required"' 'status:"approved"' 'status:"unexpected"' \
    'status:" independent_recorded "' 'status:""' 'status:null' 'review_id:true' \
    'review_id:null' 'recorder:null' 'reviewer_id:""' 'base_tip_sha:null' "base_tip_sha:\"$BASE_B\""; do
  gh_mock_state "$TMP_DIR/r_go.json"
  run_verify_mutated "review_evidence.${mutation%%:*}" "${mutation#*:}" --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
  if [ "$LAST_RC" -eq 1 ] && [ "$LAST_OUT" = "STATE=UNOBSERVABLE reason=review_evidence_unavailable" ]; then
    record_pass "verify rejects invalid independent evidence $mutation"
  else
    record_fail "verify mutation $mutation rc=$LAST_RC out=$LAST_OUT err=$LAST_ERR"
  fi
done

gh_mock_state "$TMP_DIR/r_go.json"
for ref in '"review-alt"' 'null' '""'; do
  run_verify_mutated readiness.pull_request.base_ref_name "$ref" --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
  if [ "$LAST_RC" -eq 1 ] && [ "$LAST_OUT" = 'STATE=UNOBSERVABLE reason=base_ref_mismatch' ]; then
    record_pass "verify rejects same-SHA retarget or missing branch $ref"
  else
    record_fail "base ref mutation $ref rc=$LAST_RC out=$LAST_OUT err=$LAST_ERR"
  fi
done
gh_mock_state "$TMP_DIR/r_go.json"
for mutation in 'available:false' 'available:null' 'number:999' 'number:true' 'number:null' \
    "head_sha:\"$HEAD_B\"" "base_sha:\"$BASE_B\""; do
  run_verify_mutated "readiness.pull_request.${mutation%%:*}" "${mutation#*:}" --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
  if [ "$LAST_RC" -eq 1 ] && [ "$LAST_OUT" = 'STATE=UNOBSERVABLE reason=review_evidence_unavailable' ]; then
    record_pass "verify rejects invalid observed PR $mutation"
  else
    record_fail "observed PR $mutation rc=$LAST_RC out=$LAST_OUT err=$LAST_ERR"
  fi
done
run_verify_mutated readiness.ready false --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
if [ "$LAST_RC" -eq 0 ] && printf '%s' "$LAST_OUT" | grep -qE "^STATE=APPROVED review_id=101 recorder=StatPan reviewer_id=reviewer-run-1 head=${HEAD_A} base=${BASE_A}$"; then
  record_pass "verify binds PR metadata but ignores readiness.ready"
else
  record_fail "verify readiness mutation rc=$LAST_RC out=$LAST_OUT err=$LAST_ERR"
fi
gh_mock_state "$TMP_DIR/r_go.json"
run_verify_mutated review_policy '{"value":"none"}' --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
if [ "$LAST_RC" -eq 0 ] && printf '%s' "$LAST_OUT" | grep -qE "^STATE=APPROVED review_id=101 recorder=StatPan reviewer_id=reviewer-run-1 head=${HEAD_A} base=${BASE_A}$"; then
  record_pass "verify delegates policy adjudication to Gira review_evidence"
else
  record_fail "verify policy mutation rc=$LAST_RC out=$LAST_OUT err=$LAST_ERR"
fi

# Missing base config -> exact Gira reason review_policy_not_configured
gh_mock_state "$TMP_DIR/r_go.json" "$POLICY_FILE" "$BASE_A" "$HEAD_A" "$BASE_A" main "__MISSING__"
run_verify_mock --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
if [ "$LAST_RC" -eq 1 ] && [ "$LAST_OUT" = "STATE=UNOBSERVABLE reason=review_policy_not_configured" ]; then
  record_pass "verify missing base config -> review_policy_not_configured exit 1"
else
  record_fail "verify missing base config rc=$LAST_RC out=$LAST_OUT err=$LAST_ERR"
fi

# Recorded mode selected at base but gate file missing -> exact Gira reason review_policy_invalid
gh_mock_state "$TMP_DIR/r_go.json" "__MISSING__"
run_verify_mock --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
if [ "$LAST_RC" -eq 1 ] && [ "$LAST_OUT" = "STATE=UNOBSERVABLE reason=review_policy_invalid" ]; then
  record_pass "verify missing gate file -> review_policy_invalid exit 1"
else
  record_fail "verify missing gate file rc=$LAST_RC out=$LAST_OUT err=$LAST_ERR"
fi

# Empty allowed_recorders rejected (never allow-all)
gh_mock_state "$TMP_DIR/r_go.json" "$EMPTY_REC_POLICY"
run_verify_mock --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
[ "$LAST_RC" -eq 1 ] && [ "$LAST_OUT" = "STATE=UNOBSERVABLE reason=review_policy_invalid" ] && record_pass "verify empty allowed_recorders -> review_policy_invalid" || record_fail "verify empty allowed_recorders rc=$LAST_RC out=$LAST_OUT"

# Policy trying to disable gate with policy=none rejected
gh_mock_state "$TMP_DIR/r_go.json" "$DISABLED_POLICY"
run_verify_mock --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
[ "$LAST_RC" -eq 1 ] && [ "$LAST_OUT" = "STATE=UNOBSERVABLE reason=review_policy_invalid" ] && record_pass "verify disabled policy=none -> review_policy_invalid" || record_fail "verify disabled policy rc=$LAST_RC out=$LAST_OUT"

# Duplicate JSON keys in gate policy rejected
DUP_POLICY_FILE="$TMP_DIR/policy-duplicate.json"
printf '{"schema_version":"independent-review-gate/v1","policy":"required_or_recorded_independent","policy":"required_or_recorded_independent","allowed_recorders":["StatPan"],"allowed_base_branches":["main"]}\n' > "$DUP_POLICY_FILE"
gh_mock_state "$TMP_DIR/r_go.json" "$DUP_POLICY_FILE"
run_verify_mock --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
[ "$LAST_RC" -eq 1 ] && [ "$LAST_OUT" = "STATE=UNOBSERVABLE reason=review_policy_invalid" ] && record_pass "verify duplicate policy keys -> review_policy_invalid" || record_fail "verify duplicate policy rc=$LAST_RC out=$LAST_OUT"

# Malformed base YAML config rejected exactly as actual Gira does
gh_mock_state "$TMP_DIR/r_go.json" "$POLICY_FILE" "$BASE_A" "$HEAD_A" "$BASE_A" main present "$MALFORMED_CONFIG"
run_verify_mock --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
[ "$LAST_RC" -eq 1 ] && [ "$LAST_OUT" = "STATE=UNOBSERVABLE reason=review_policy_invalid" ] && record_pass "verify malformed base YAML -> review_policy_invalid" || record_fail "verify malformed base YAML rc=$LAST_RC out=$LAST_OUT err=$LAST_ERR"

# Case-insensitive duplicate allowed_recorders rejected exactly as actual Gira does
gh_mock_state "$TMP_DIR/r_go.json" "$CASE_DUP_POLICY"
run_verify_mock --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
[ "$LAST_RC" -eq 1 ] && [ "$LAST_OUT" = "STATE=UNOBSERVABLE reason=review_policy_invalid" ] && record_pass "verify case-insensitive duplicate recorder -> review_policy_invalid" || record_fail "verify case-insensitive duplicate recorder rc=$LAST_RC out=$LAST_OUT err=$LAST_ERR"

# Stale base tip -> exact Gira reason review_policy_stale_base
gh_mock_state "$TMP_DIR/r_go.json" "$POLICY_FILE" "$BASE_B"
run_verify_mock --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
[ "$LAST_RC" -eq 1 ] && [ "$LAST_OUT" = "STATE=UNOBSERVABLE reason=review_policy_stale_base" ] && record_pass "verify stale base -> review_policy_stale_base" || record_fail "verify stale base rc=$LAST_RC out=$LAST_OUT"

# Base branch not allowlisted -> recorded receipts cannot satisfy (review_required_but_absent)
gh_mock_state "$TMP_DIR/r_go.json" "$POLICY_FILE" "$BASE_A" "$HEAD_A" "$BASE_A" "feature"
run_verify_mock --head "$HEAD_A" --base-sha "$BASE_A" --base-ref feature
[ "$LAST_RC" -eq 1 ] && [ "$LAST_OUT" = "STATE=UNOBSERVABLE reason=review_required_but_absent" ] && record_pass "verify base branch not allowlisted -> review_required_but_absent" || record_fail "verify base branch rc=$LAST_RC out=$LAST_OUT"

# Untrusted recorder ignored -> review_required_but_absent
UNTRUSTED_BODY="$(make_receipt_body '{"recorder":"evil-user"}')"
write_reviews "$TMP_DIR/r_untrusted.json" "$(make_review_obj 102 COMMENTED "$HEAD_A" evil-user "$TS_1" "$UNTRUSTED_BODY")"
gh_mock_state "$TMP_DIR/r_untrusted.json"
run_verify_mock --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
[ "$LAST_RC" -eq 1 ] && [ "$LAST_OUT" = "STATE=UNOBSERVABLE reason=review_required_but_absent" ] && record_pass "verify untrusted recorder ignored -> review_required_but_absent" || record_fail "verify untrusted recorder rc=$LAST_RC out=$LAST_OUT"

# Non-COMMENTED review rejected as malformed
write_reviews "$TMP_DIR/r_approved_state.json" "$(make_review_obj 103 APPROVED "$HEAD_A" StatPan "$TS_1" "$GO_BODY")"
gh_mock_state "$TMP_DIR/r_approved_state.json"
run_verify_mock --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
[ "$LAST_RC" -eq 1 ] && printf '%s' "$LAST_OUT" | grep -qE "^STATE=UNOBSERVABLE reason=recorded_review_invalid$" && record_pass "verify non-COMMENTED receipt rejected -> recorded_review_invalid" || record_fail "verify non-COMMENTED rc=$LAST_RC out=$LAST_OUT"

# Unknown/nonstandard JSON fields rejected (strict Gira v1 decoder parity)
UNKNOWN_BODY="$(make_receipt_body '{"extra_field":"nope"}')"
write_reviews "$TMP_DIR/r_unknown.json" "$(make_review_obj 104 COMMENTED "$HEAD_A" StatPan "$TS_1" "$UNKNOWN_BODY")"
gh_mock_state "$TMP_DIR/r_unknown.json"
run_verify_mock --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
[ "$LAST_RC" -eq 1 ] && printf '%s' "$LAST_OUT" | grep -qE "^STATE=UNOBSERVABLE reason=recorded_review_invalid$" && record_pass "verify unknown JSON field rejected -> recorded_review_invalid" || record_fail "verify unknown field rc=$LAST_RC out=$LAST_OUT"

for forbidden in acceptance_checks falsification code_notes; do
  FORBIDDEN_BODY="$(make_receipt_body "{\"${forbidden}\":[]}")"
  write_reviews "$TMP_DIR/r_forbidden.json" "$(make_review_obj 104 COMMENTED "$HEAD_A" StatPan "$TS_1" "$FORBIDDEN_BODY")"
  gh_mock_state "$TMP_DIR/r_forbidden.json"
  run_verify_mock --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
  [ "$LAST_RC" -eq 1 ] && printf '%s' "$LAST_OUT" | grep -qE "^STATE=UNOBSERVABLE reason=recorded_review_invalid$" && record_pass "verify rejects nonstandard top-level ${forbidden} -> recorded_review_invalid" || record_fail "verify top-level ${forbidden} rc=$LAST_RC out=$LAST_OUT"
done

# Duplicate receipt JSON keys rejected
DUP_BODY="$(python3 - "$GO_BODY" <<'PY'
import sys
body = sys.argv[1]
idx = body.rfind("}")
print(body[:idx] + ',\n  "verdict": "GO"\n' + body[idx:], end="")
PY
)"
write_reviews "$TMP_DIR/r_dup.json" "$(make_review_obj 104 COMMENTED "$HEAD_A" StatPan "$TS_1" "$DUP_BODY")"
gh_mock_state "$TMP_DIR/r_dup.json"
run_verify_mock --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
[ "$LAST_RC" -eq 1 ] && printf '%s' "$LAST_OUT" | grep -qE "^STATE=UNOBSERVABLE reason=recorded_review_invalid$" && record_pass "verify duplicate receipt JSON key -> recorded_review_invalid" || record_fail "verify duplicate key rc=$LAST_RC out=$LAST_OUT"

# independent: false rejected
NOT_IND_BODY="$(make_receipt_body '{"independent":false}')"
write_reviews "$TMP_DIR/r_notind.json" "$(make_review_obj 105 COMMENTED "$HEAD_A" StatPan "$TS_1" "$NOT_IND_BODY")"
gh_mock_state "$TMP_DIR/r_notind.json"
run_verify_mock --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
[ "$LAST_RC" -eq 1 ] && printf '%s' "$LAST_OUT" | grep -qE "^STATE=UNOBSERVABLE reason=recorded_review_invalid$" && record_pass "verify independent=false rejected -> recorded_review_invalid" || record_fail "verify independent=false rc=$LAST_RC out=$LAST_OUT"

# Same actor ID rejected
SAME_ID_BODY="$(make_receipt_body '{"reviewer":{"id":"same-id","kind":"ai","run_ref":"https://example.test/r1"},"implementer":{"id":"same-id","kind":"ai","run_ref":"https://example.test/i1"}}')"
write_reviews "$TMP_DIR/r_sameid.json" "$(make_review_obj 106 COMMENTED "$HEAD_A" StatPan "$TS_1" "$SAME_ID_BODY")"
gh_mock_state "$TMP_DIR/r_sameid.json"
run_verify_mock --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
[ "$LAST_RC" -eq 1 ] && printf '%s' "$LAST_OUT" | grep -qE "^STATE=UNOBSERVABLE reason=recorded_review_invalid$" && record_pass "verify same reviewer/implementer ID rejected -> recorded_review_invalid" || record_fail "verify same ID rc=$LAST_RC out=$LAST_OUT"

# Same run_ref rejected
SAME_REF_BODY="$(make_receipt_body '{"reviewer":{"id":"rev-1","kind":"ai","run_ref":"https://example.test/same"},"implementer":{"id":"imp-1","kind":"ai","run_ref":"https://example.test/same"}}')"
write_reviews "$TMP_DIR/r_sameref.json" "$(make_review_obj 107 COMMENTED "$HEAD_A" StatPan "$TS_1" "$SAME_REF_BODY")"
gh_mock_state "$TMP_DIR/r_sameref.json"
run_verify_mock --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
[ "$LAST_RC" -eq 1 ] && printf '%s' "$LAST_OUT" | grep -qE "^STATE=UNOBSERVABLE reason=recorded_review_invalid$" && record_pass "verify same reviewer/implementer run_ref rejected -> recorded_review_invalid" || record_fail "verify same run_ref rc=$LAST_RC out=$LAST_OUT"

# evidence_refs and limitations validations remain (inspectable https refs required)
BAD_REFS_BODY="$(make_receipt_body '{"evidence_refs":["http://insecure.example/ref"]}')"
write_reviews "$TMP_DIR/r_bad_refs.json" "$(make_review_obj 108 COMMENTED "$HEAD_A" StatPan "$TS_1" "$BAD_REFS_BODY")"
gh_mock_state "$TMP_DIR/r_bad_refs.json"
run_verify_mock --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
[ "$LAST_RC" -eq 1 ] && [ "$LAST_OUT" = "STATE=UNOBSERVABLE reason=recorded_review_invalid" ] && record_pass "verify non-https evidence_refs rejected" || record_fail "verify non-https refs rc=$LAST_RC out=$LAST_OUT"

EMPTY_LIM_BODY="$(make_receipt_body '{"limitations":[]}')"
write_reviews "$TMP_DIR/r_empty_lim.json" "$(make_review_obj 109 COMMENTED "$HEAD_A" StatPan "$TS_1" "$EMPTY_LIM_BODY")"
gh_mock_state "$TMP_DIR/r_empty_lim.json"
run_verify_mock --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
[ "$LAST_RC" -eq 1 ] && [ "$LAST_OUT" = "STATE=UNOBSERVABLE reason=recorded_review_invalid" ] && record_pass "verify empty limitations rejected" || record_fail "verify empty limitations rc=$LAST_RC out=$LAST_OUT"

# Stale receipt head/base -> recorded_review_stale
write_reviews "$TMP_DIR/r_head_stale.json" "$(make_review_obj 110 COMMENTED "$HEAD_B" StatPan "$TS_1" "$(make_receipt_body "{\"head_sha\":\"${HEAD_B}\"}")")"
gh_mock_state "$TMP_DIR/r_head_stale.json"
run_verify_mock --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
[ "$LAST_RC" -eq 1 ] && printf '%s' "$LAST_OUT" | grep -qE "^STATE=UNOBSERVABLE reason=recorded_review_stale$" && record_pass "verify head_sha mismatch -> recorded_review_stale" || record_fail "verify head stale rc=$LAST_RC out=$LAST_OUT"

write_reviews "$TMP_DIR/r_base_stale.json" "$(make_review_obj 111 COMMENTED "$HEAD_A" StatPan "$TS_1" "$(make_receipt_body "{\"base_sha\":\"${BASE_B}\"}")")"
gh_mock_state "$TMP_DIR/r_base_stale.json"
run_verify_mock --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
[ "$LAST_RC" -eq 1 ] && printf '%s' "$LAST_OUT" | grep -qE "^STATE=UNOBSERVABLE reason=recorded_review_stale$" && record_pass "verify base_sha mismatch -> recorded_review_stale" || record_fail "verify base stale rc=$LAST_RC out=$LAST_OUT"

# BLOCKED receipt -> exit 3
BLOCKED_BODY="$(make_receipt_body "{\"verdict\":\"BLOCKED\",\"findings\":[{\"id\":\"F1\",\"severity\":\"blocking\",\"status\":\"open\",\"summary\":\"auth bypass\",\"evidence_refs\":[\"https://github.com/StatPan/test/pull/191#r1\"]}]}")"
write_reviews "$TMP_DIR/r_blocked.json" "$(make_review_obj 112 COMMENTED "$HEAD_A" StatPan "$TS_1" "$BLOCKED_BODY")"
gh_mock_state "$TMP_DIR/r_blocked.json"
run_verify_mock --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
[ "$LAST_RC" -eq 3 ] && [ "$LAST_OUT" = "STATE=CHANGES_REQUIRED reason=recorded_review_blocked" ] && record_pass "verify BLOCKED receipt -> recorded_review_blocked exit 3" || record_fail "verify BLOCKED rc=$LAST_RC out=$LAST_OUT"

# Earlier open blocking finding NOT erased by later empty GO (even on new head)
OLD_BLOCKED_BODY="$(make_receipt_body "{\"head_sha\":\"${HEAD_B}\",\"verdict\":\"BLOCKED\",\"findings\":[{\"id\":\"F1\",\"severity\":\"blocking\",\"status\":\"open\",\"summary\":\"auth bypass\",\"evidence_refs\":[\"https://github.com/StatPan/test/pull/191#r1\"]}]}")"
write_reviews "$TMP_DIR/r_persist.json"   "$(make_review_obj 113 COMMENTED "$HEAD_B" StatPan "$TS_1" "$OLD_BLOCKED_BODY")"   "$(make_review_obj 114 COMMENTED "$HEAD_A" StatPan "$TS_2" "$GO_BODY")"
gh_mock_state "$TMP_DIR/r_persist.json"
run_verify_mock --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
[ "$LAST_RC" -eq 3 ] && [ "$LAST_OUT" = "STATE=CHANGES_REQUIRED reason=recorded_review_blocked" ] && record_pass "verify earlier open blocker NOT erased by later GO -> exit 3" || record_fail "verify persistent blocker rc=$LAST_RC out=$LAST_OUT"

# Resolving blocker by SAME recorder+reviewer with https evidence_refs -> exit 0
RESOLVED_GO_BODY="$(make_receipt_body "{\"findings\":[{\"id\":\"F1\",\"severity\":\"blocking\",\"status\":\"resolved\",\"summary\":\"fixed auth bypass\",\"evidence_refs\":[\"https://github.com/StatPan/test/commit/${HEAD_A}\"]}]}")"
write_reviews "$TMP_DIR/r_resolved.json"   "$(make_review_obj 115 COMMENTED "$HEAD_B" StatPan "$TS_1" "$OLD_BLOCKED_BODY")"   "$(make_review_obj 116 COMMENTED "$HEAD_A" StatPan "$TS_2" "$RESOLVED_GO_BODY")"
gh_mock_state "$TMP_DIR/r_resolved.json"
run_verify_mock --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
[ "$LAST_RC" -eq 0 ] && printf '%s' "$LAST_OUT" | grep -qE "^STATE=APPROVED review_id=116 " && record_pass "verify blocker resolved by same recorder+reviewer -> exit 0" || record_fail "verify resolved blocker rc=$LAST_RC out=$LAST_OUT"

# Resolution by DIFFERENT reviewer rejected as malformed
DIFF_REV_RESOLVE="$(make_receipt_body "{\"reviewer\":{\"id\":\"reviewer-run-2\",\"kind\":\"ai\",\"run_ref\":\"https://example.test/runs/reviewer-2\"},\"findings\":[{\"id\":\"F1\",\"severity\":\"blocking\",\"status\":\"resolved\",\"summary\":\"fixed\",\"evidence_refs\":[\"https://github.com/StatPan/test/commit/${HEAD_A}\"]}]}")"
write_reviews "$TMP_DIR/r_diffrev.json"   "$(make_review_obj 117 COMMENTED "$HEAD_B" StatPan "$TS_1" "$OLD_BLOCKED_BODY")"   "$(make_review_obj 118 COMMENTED "$HEAD_A" StatPan "$TS_2" "$DIFF_REV_RESOLVE")"
gh_mock_state "$TMP_DIR/r_diffrev.json"
run_verify_mock --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
[ "$LAST_RC" -eq 1 ] && [ "$LAST_OUT" = "STATE=UNOBSERVABLE reason=recorded_review_invalid" ] && record_pass "verify resolution by different reviewer rejected -> recorded_review_invalid" || record_fail "verify diff reviewer rc=$LAST_RC out=$LAST_OUT"

# Malformed trusted receipt blocks until superseded by same recorder
BAD_BODY="<!-- gira:independent-review/v1 --> {not-json"
SUPERSEDE_BODY="$(make_receipt_body '{"supersedes_review_ids":[119]}')"
write_reviews "$TMP_DIR/r_malformed_open.json"   "$(make_review_obj 119 COMMENTED "$HEAD_A" StatPan "$TS_1" "$BAD_BODY")"   "$(make_review_obj 120 COMMENTED "$HEAD_A" StatPan "$TS_2" "$GO_BODY")"
gh_mock_state "$TMP_DIR/r_malformed_open.json"
run_verify_mock --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
[ "$LAST_RC" -eq 1 ] && [ "$LAST_OUT" = "STATE=UNOBSERVABLE reason=recorded_review_invalid" ] && record_pass "verify malformed trusted receipt blocks plain GO -> exit 1" || record_fail "verify malformed open rc=$LAST_RC out=$LAST_OUT"

write_reviews "$TMP_DIR/r_superseded.json"   "$(make_review_obj 119 COMMENTED "$HEAD_A" StatPan "$TS_1" "$BAD_BODY")"   "$(make_review_obj 121 COMMENTED "$HEAD_A" StatPan "$TS_2" "$SUPERSEDE_BODY")"
gh_mock_state "$TMP_DIR/r_superseded.json"
run_verify_mock --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
[ "$LAST_RC" -eq 0 ] && printf '%s' "$LAST_OUT" | grep -qE "^STATE=APPROVED review_id=121 " && record_pass "verify malformed receipt superseded by same recorder -> exit 0" || record_fail "verify superseded rc=$LAST_RC out=$LAST_OUT"

# Active CHANGES_REQUESTED review blocks even with valid GO receipt
write_reviews "$TMP_DIR/r_cr.json"   "$(make_review_obj 122 COMMENTED "$HEAD_A" StatPan "$TS_1" "$GO_BODY")"   "$(make_review_obj 123 CHANGES_REQUESTED "$HEAD_A" other-reviewer "$TS_2" "Please fix.")"
gh_mock_state "$TMP_DIR/r_cr.json"
run_verify_mock --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
[ "$LAST_RC" -eq 3 ] && [ "$LAST_OUT" = "STATE=CHANGES_REQUIRED reason=review_changes_requested" ] && record_pass "verify active CHANGES_REQUESTED blocks -> exit 3" || record_fail "verify changes requested rc=$LAST_RC out=$LAST_OUT"

# Large payload (>150KB) through mocked gh (no production file bypass)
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
gh_mock_state "$TMP_DIR/r_large.json"
run_verify_mock --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
[ "$LAST_RC" -eq 0 ] && printf '%s' "$LAST_OUT" | grep -qE "^STATE=APPROVED review_id=201 " && record_pass "verify handles 150KB+ mocked gh reviews payload -> exit 0" || record_fail "verify large payload rc=$LAST_RC out=$LAST_OUT err=$LAST_ERR"

# Remote head mismatch via mocked gh
gh_mock_state "$TMP_DIR/r_go.json"
run_verify_mock --head "$HEAD_B" --base-sha "$BASE_A" --base-ref main
[ "$LAST_RC" -eq 1 ] && [ "$LAST_OUT" = "STATE=UNOBSERVABLE reason=head_mismatch" ] && record_pass "verify remote head mismatch -> head_mismatch exit 1" || record_fail "verify head mismatch rc=$LAST_RC out=$LAST_OUT"

# Missing gh fails closed
gh_mock_state "$TMP_DIR/r_go.json"
NO_GH_BIN="$TMP_DIR/no-gh-bin"
mkdir -p "$NO_GH_BIN"
for cmd in bash python3 git tr mktemp rm; do
  ln -sf "$(command -v "$cmd")" "$NO_GH_BIN/$cmd"
done
run_capture env PATH="$NO_GH_BIN" "$SCRIPT" verify --repo StatPan/test --pr 191 --head "$HEAD_A"
[ "$LAST_RC" -eq 1 ] && [ "$LAST_OUT" = "STATE=UNOBSERVABLE reason=gh_missing" ] && record_pass "verify missing gh -> gh_missing exit 1" || record_fail "verify missing gh rc=$LAST_RC out=$LAST_OUT"

# Missing gira fails closed before policy validation
NO_GIRA_BIN="$TMP_DIR/no-gira-bin"
mkdir -p "$NO_GIRA_BIN"
for cmd in bash python3 git tr mktemp rm; do
  ln -sf "$(command -v "$cmd")" "$NO_GIRA_BIN/$cmd"
done
ln -sf "$GH_MOCK_BIN/gh" "$NO_GIRA_BIN/gh"
run_capture env PATH="$NO_GIRA_BIN" "$SCRIPT" verify --repo StatPan/test --pr 191 --head "$HEAD_A"
[ "$LAST_RC" -eq 1 ] && [ "$LAST_OUT" = "STATE=UNOBSERVABLE reason=gira_missing" ] && record_pass "verify missing gira -> gira_missing exit 1" || record_fail "verify missing gira rc=$LAST_RC out=$LAST_OUT err=$LAST_ERR"

# Internal temp files are removed on success and failure paths
CLEAN_TMP="$TMP_DIR/script-tmp"
mkdir -p "$CLEAN_TMP"
gh_mock_state "$TMP_DIR/r_go.json"
run_capture env TMPDIR="$CLEAN_TMP" PATH="$GH_MOCK_BIN:$PATH" GH_MOCK_STATE="$GH_MOCK_STATE" GH_MOCK_LOG="$GH_MOCK_LOG" "$SCRIPT" verify --repo StatPan/test --pr 191 --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
if [ "$LAST_RC" -eq 0 ] && [ -z "$(find "$CLEAN_TMP" -mindepth 1 -print -quit)" ]; then
  record_pass "verify cleans temp files on success"
else
  record_fail "verify temp cleanup success rc=$LAST_RC files=$(find "$CLEAN_TMP" -mindepth 1 -print)"
fi
gh_mock_state "$TMP_DIR/r_blocked.json"
run_capture env TMPDIR="$CLEAN_TMP" PATH="$GH_MOCK_BIN:$PATH" GH_MOCK_STATE="$GH_MOCK_STATE" GH_MOCK_LOG="$GH_MOCK_LOG" "$SCRIPT" verify --repo StatPan/test --pr 191 --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
if [ "$LAST_RC" -eq 3 ] && [ -z "$(find "$CLEAN_TMP" -mindepth 1 -print -quit)" ]; then
  record_pass "verify cleans temp files on blocked exit 3"
else
  record_fail "verify temp cleanup blocked rc=$LAST_RC files=$(find "$CLEAN_TMP" -mindepth 1 -print)"
fi

# =====================================================================
# 7. Engine conformance: actual `gira ticket finish --dry-run` output
# =====================================================================
# Actual Gira dry-runs exit 0 even when blocked, so parse
# .review_evidence.blocker, .readiness.ready, and .readiness.pull_request
# rather than trusting the process exit code. The live conformance check is
# opt-in so this test never contacts GitHub by default.
conformance_engine_json() {
  local output="$1"
  python3 - "$output" <<'PY'
import json, re, sys
try:
    data = json.loads(sys.argv[1])
except Exception as exc:
    print(f"invalid-json:{exc}")
    sys.exit(1)
if not isinstance(data, dict) or data.get("dry_run") is not True:
    print("not-dry-run")
    sys.exit(1)
ev = data.get("review_evidence") if isinstance(data.get("review_evidence"), dict) else {}
ready = data.get("readiness") if isinstance(data.get("readiness"), dict) else {}
pr = ready.get("pull_request") if isinstance(ready.get("pull_request"), dict) else {}
blocker = str(ev.get("blocker") or "")
allowed = {
    "review_required_but_absent",
    "review_policy_stale_base",
    "review_policy_invalid",
    "review_policy_not_configured",
    "recorded_review_invalid",
    "recorded_review_blocked",
    "recorded_review_stale",
    "review_changes_requested",
}
if blocker and blocker not in allowed:
    print(f"unexpected-blocker:{blocker}")
    sys.exit(1)
for field in ("head_sha", "base_sha"):
    value = pr.get(field)
    if value is not None and not re.fullmatch(r"[0-9a-fA-F]{40}", str(value)):
        print(f"invalid-{field}")
        sys.exit(1)
print(f"OK blocker={blocker or 'none'} ready={str(ready.get('ready')).lower()} pr={pr.get('number') or data.get('pr_number') or 0} head={pr.get('head_sha','')} base={pr.get('base_sha','')} base_ref={pr.get('base_ref_name','')}")
PY
}

if [ "${HEALTH_REVIEW_GATE_LIVE_CONFORMANCE:-0}" = "1" ]; then
  LIVE_TICKET="${HEALTH_REVIEW_GATE_TICKET:-190}"
  LIVE_REPO="${HEALTH_REVIEW_GATE_REPO:-StatPan/datapan-health}"
  LIVE_PASS_ARGS=()
  if [ -n "${HEALTH_REVIEW_GATE_PR:-}" ]; then
    LIVE_PASS_ARGS+=(--pr "$HEALTH_REVIEW_GATE_PR")
  fi
  set +e
  LIVE_ENGINE_OUT="$(gira ticket finish "$LIVE_TICKET" --repo "$LIVE_REPO" --dry-run --json 2>/dev/null)"
  LIVE_ENGINE_RC=$?
  set -e
  LIVE_CHECK_OUT="$(conformance_engine_json "$LIVE_ENGINE_OUT")"
  if [ "$LIVE_ENGINE_RC" -eq 0 ] && printf '%s' "$LIVE_CHECK_OUT" | grep -q '^OK '; then
    record_pass "opt-in live Gira dry-run conformance schema (${LIVE_CHECK_OUT})"
  else
    record_fail "opt-in live Gira dry-run conformance rc=$LIVE_ENGINE_RC out=$LIVE_CHECK_OUT"
  fi
else
  record_skip "opt-in live Gira dry-run conformance skipped (set HEALTH_REVIEW_GATE_LIVE_CONFORMANCE=1; never calls GitHub by default)"
fi

# Offline conformance against the actual installed Gira binary using only
# mocked `gh` on PATH (no GitHub calls). Gira dry-run exits 0 even when a
# review blocker exists, so compare review_evidence.blocker, readiness.ready,
# and readiness.pull_request rather than the process exit code.
if command -v gira >/dev/null 2>&1; then
  GIRA_CONF_REPO="$TMP_DIR/gira-conformance-repo"
  mkdir -p "$GIRA_CONF_REPO/.gira"
  sed 's#^repo: .*#repo: StatPan/test#' "$ROOT_DIR/.gira/config.yaml" > "$GIRA_CONF_REPO/.gira/config.yaml"

  conformance_parse_engine() {
    python3 - "$1" <<'PY'
import json, sys
try:
    data = json.loads(sys.argv[1])
except Exception:
    print("invalid-json")
    sys.exit(1)
if not isinstance(data, dict) or data.get("dry_run") is not True:
    print("not-dry-run")
    sys.exit(1)
ev = data.get("review_evidence") if isinstance(data.get("review_evidence"), dict) else {}
ready = data.get("readiness") if isinstance(data.get("readiness"), dict) else {}
pr = ready.get("pull_request") if isinstance(ready.get("pull_request"), dict) else {}
blocker = str(ev.get("blocker") or "")
status = str(ev.get("status") or "")
print(f"status={status} blocker={blocker} ready={str(ready.get('ready')).lower()} pr={pr.get('number') or 0} head={pr.get('head_sha','')} base={pr.get('base_sha','')} base_ref={pr.get('base_ref_name','')}")
PY
  }

  run_gira_conformance() {
    local name="$1"
    local want_blocker="$2"
    local reviews_file="$3"
    local policy_file="$4"
    local base_tip="$5"
    local config_mode="$6"
    local want_rc="$7"
    local config_file="${8:-}"
    gh_mock_state "$reviews_file" "$policy_file" "$base_tip" "$HEAD_A" "$BASE_A" main "$config_mode" "$config_file"
    set +e
    ENGINE_OUT="$(cd "$GIRA_CONF_REPO" && env PATH="$GH_MOCK_BIN:$PATH" GH_MOCK_STATE="$GH_MOCK_STATE" GH_MOCK_LOG="$GH_MOCK_LOG" gira ticket finish 190 --repo StatPan/test --dry-run --json 2>"$TMP_DIR/gira-engine.err")"
    ENGINE_RC=$?
    set -e
    ENGINE_PARSED="$(conformance_parse_engine "$ENGINE_OUT")" || ENGINE_PARSED="parse-failed"
    run_verify_mock --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
    OUR_REASON="$(printf '%s' "$LAST_OUT" | sed -n 's/^STATE=[A-Z_]* reason=\([a-z_]*\)$/\1/p')"
    if [ "$ENGINE_RC" -eq 0 ] \
      && printf '%s' "$ENGINE_PARSED" | grep -q "blocker=${want_blocker} " \
      && [ "$LAST_RC" -eq "$want_rc" ] \
      && [ "$OUR_REASON" = "$want_blocker" ]; then
      record_pass "actual Gira dry-run conformance ${name}: blocker=${want_blocker}, Health reason=${want_blocker}, engine exit=0"
    else
      record_fail "actual Gira conformance ${name} failed engine_rc=$ENGINE_RC engine=$ENGINE_PARSED health_rc=$LAST_RC health_out=$LAST_OUT engine_err=$(cat "$TMP_DIR/gira-engine.err")"
    fi
  }

  printf '[]' > "$TMP_DIR/r_none.json"
  run_gira_conformance "review_required_but_absent" "review_required_but_absent" "$TMP_DIR/r_none.json" "$POLICY_FILE" "$BASE_A" "present" 1
  run_gira_conformance "review_policy_stale_base" "review_policy_stale_base" "$TMP_DIR/r_go.json" "$POLICY_FILE" "$BASE_B" "present" 1
  run_gira_conformance "review_policy_invalid" "review_policy_invalid" "$TMP_DIR/r_go.json" "$EMPTY_REC_POLICY" "$BASE_A" "present" 1
  run_gira_conformance "malformed_base_yaml" "review_policy_invalid" "$TMP_DIR/r_go.json" "$POLICY_FILE" "$BASE_A" "present" 1 "$MALFORMED_CONFIG"
  run_gira_conformance "case_insensitive_duplicate_recorder" "review_policy_invalid" "$TMP_DIR/r_go.json" "$CASE_DUP_POLICY" "$BASE_A" "present" 1
  run_gira_conformance "review_policy_not_configured" "review_policy_not_configured" "$TMP_DIR/r_go.json" "$POLICY_FILE" "$BASE_A" "__MISSING__" 1

  # Valid recorded GO receipt is accepted by both engine and Health verifier.
  gh_mock_state "$TMP_DIR/r_go.json" "$POLICY_FILE" "$BASE_A"
  set +e
  ENGINE_OUT="$(cd "$GIRA_CONF_REPO" && env PATH="$GH_MOCK_BIN:$PATH" GH_MOCK_STATE="$GH_MOCK_STATE" GH_MOCK_LOG="$GH_MOCK_LOG" gira ticket finish 190 --repo StatPan/test --dry-run --json 2>"$TMP_DIR/gira-engine.err")"
  ENGINE_RC=$?
  set -e
  ENGINE_PARSED="$(conformance_parse_engine "$ENGINE_OUT")" || ENGINE_PARSED="parse-failed"
  run_verify_mock --head "$HEAD_A" --base-sha "$BASE_A" --base-ref main
  if [ "$ENGINE_RC" -eq 0 ] \
    && printf '%s' "$ENGINE_PARSED" | grep -q "status=independent_recorded blocker= " \
    && [ "$LAST_RC" -eq 0 ] \
    && printf '%s' "$LAST_OUT" | grep -qE "^STATE=APPROVED "; then
    record_pass "actual Gira dry-run conformance valid GO receipt: engine independent_recorded, Health APPROVED"
  else
    record_fail "actual Gira conformance valid GO failed engine_rc=$ENGINE_RC engine=$ENGINE_PARSED health_rc=$LAST_RC health_out=$LAST_OUT engine_err=$(cat "$TMP_DIR/gira-engine.err")"
  fi
else
  record_skip "actual Gira dry-run conformance skipped (gira not installed)"
fi

# =====================================================================
# 8. No direct GitHub merge bypass: gira ticket finish only
# =====================================================================
run_capture "$SCRIPT" merge --repo StatPan/test --pr 191
[ "$LAST_RC" -eq 2 ] && record_pass "merge subcommand removed (usage error exit 2)" || record_fail "merge subcommand should be rejected rc=$LAST_RC"
check_no_verdict_words "merge subcommand rejection combined stdout+stderr" "$LAST_BOTH"
if grep -q 'gh pr merge' "$SCRIPT"; then
  record_fail "script still contains a direct gh pr merge bypass"
else
  record_pass "script has no direct gh pr merge bypass"
fi
if grep -q 'gira ticket finish' "$ROOT_DIR/AGENTS.md" && grep -q -- '--expect-head' "$ROOT_DIR/AGENTS.md" && grep -q -- '--dry-run' "$ROOT_DIR/AGENTS.md" \
  && grep -q 'precheck' "$ROOT_DIR/AGENTS.md" \
  && grep -q '최종 머지 게이트가 아니다' "$ROOT_DIR/AGENTS.md" \
  && grep -q '권위 있는 머지 판정' "$ROOT_DIR/AGENTS.md" \
  && grep -q 'review_evidence' "$ROOT_DIR/AGENTS.md" \
  && grep -q '#197' "$ROOT_DIR/AGENTS.md" \
  && grep -q 'byte-identical' "$ROOT_DIR/AGENTS.md" \
  && grep -q 'run_id' "$ROOT_DIR/AGENTS.md" \
  && grep -q 'work_dir' "$ROOT_DIR/AGENTS.md" \
  && ! grep -q 'scripts/request-astra-review.sh merge' "$ROOT_DIR/AGENTS.md" \
  && ! grep -q 'MARKER = ' "$SCRIPT" \
  && ! grep -q 'REQUIRED_KEYS' "$SCRIPT" \
  && ! grep -q 'fetch_base_config' "$SCRIPT"; then
  record_pass "AGENTS distinguishes thin verify precheck from authoritative Gira and #197 CI verifier"
else
  record_fail "AGENTS finish workflow documentation missing required thin-adapter or Gira-finish contract"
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
echo "SKIPPED: SKIP=$SKIP"
[ "$FAIL" -eq 0 ]
