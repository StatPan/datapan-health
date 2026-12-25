#!/usr/bin/env bash
set -euo pipefail

# Regression for the fail-closed CI precondition in .github/workflows/ci.yaml
# that runs directly before the shared scripts/check-stale-base-policy.sh guard.
# The workflow step body is extracted from the YAML and executed unchanged
# against Git fixtures. All fixtures, logs, and retained tree objects are kept
# under the scratch directory so the evidence is preserved after the run.
#
# Usage:
#   bash scripts/check-stale-base-policy-ci-precondition-test.sh [scratch-dir]

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
SCRATCH_PARENT="${1:-${F4_SCRATCH_ROOT:-}}"
if [ -n "$SCRATCH_PARENT" ]; then
  mkdir -p "$SCRATCH_PARENT"
  SCRATCH_PARENT="$(cd "$SCRATCH_PARENT" && pwd)"
  WORK="$(mktemp -d "$SCRATCH_PARENT/ci-stale-policy-precondition.XXXXXX")"
else
  WORK="$(mktemp -d "${TMPDIR:-/tmp}/ci-stale-policy-precondition.XXXXXX")"
fi
printf 'SCRATCH=%s\n' "$WORK"

unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE GIT_OBJECT_DIRECTORY \
  GIT_ALTERNATE_OBJECT_DIRECTORIES GIT_COMMON_DIR || true

PASS=0
FAIL=0
record_pass() {
  PASS=$((PASS + 1))
  printf 'PASS: %s\n' "$1"
}
record_fail() {
  FAIL=$((FAIL + 1))
  printf 'FAIL: %s\n' "$1"
}

WORKFLOW="$ROOT/.github/workflows/ci.yaml"
STEP="$WORK/ci-stale-policy-step.sh"
awk '
  $0 ~ /^      - name: Check stale base review policy drift[[:space:]]*$/ { found=1; next }
  found && $0 ~ /^        run: [|][[:space:]]*$/ { in_run=1; next }
  in_run {
    if ($0 ~ /^          /) { print substr($0, 11); next }
    if ($0 ~ /^[[:space:]]*$/) { print ""; next }
    exit
  }
' "$WORKFLOW" > "$STEP"

if [ ! -s "$STEP" ] \
  || ! grep -Fq 'scripts/check-stale-base-policy.sh' "$STEP" \
  || ! grep -Fq '.gira/config.yaml' "$STEP"; then
  printf 'error: failed to extract stale-policy CI step from %s\n' "$WORKFLOW" >&2
  exit 1
fi

new_repo() {
  local repo="$1"
  mkdir -p "$repo/.gira" "$repo/config" "$repo/scripts"
  git -C "$repo" init -q -b main
  git -C "$repo" config user.email "test@example.com"
  git -C "$repo" config user.name "Test"
  cp "$ROOT/scripts/check-stale-base-policy.sh" "$repo/scripts/check-stale-base-policy.sh"
  printf 'base\n' > "$repo/README.md"
  printf '%s\n' \
    'repo: StatPan/datapan-health' \
    'finish_review_policy: required_or_recorded_independent' \
    > "$repo/.gira/config.yaml"
  printf '%s\n' \
    '{"schema_version":"independent-review-gate/v1"}' \
    > "$repo/config/independent-review-gate.v1.json"
  git -C "$repo" add README.md .gira/config.yaml \
    config/independent-review-gate.v1.json scripts/check-stale-base-policy.sh
  git -C "$repo" commit -qm "base"
}

set_live_ref() {
  git -C "$1" update-ref refs/remotes/origin/main "$2"
}

run_case() {
  local name="$1"
  local repo="$2"
  local base_sha="$3"
  local expected_rc="$4"
  local expected_stdout="$5"
  local expected_stderr_substring="${6:-}"
  local case_dir="$WORK/$name"
  mkdir -p "$case_dir"
  local stdout_log="$case_dir/stdout.log"
  local stderr_log="$case_dir/stderr.log"
  local rc
  if (cd "$repo" && BASE_SHA="$base_sha" BASE_REF="main" bash "$STEP") \
    >"$stdout_log" 2>"$stderr_log"; then
    rc=0
  else
    rc=$?
  fi
  local actual_stdout actual_stderr
  actual_stdout="$(cat "$stdout_log")"
  actual_stderr="$(cat "$stderr_log")"
  printf '%s: exit=%s stdout=%q stderr=%q\n' \
    "$name" "$rc" "$actual_stdout" "$actual_stderr"
  if [ "$rc" -eq "$expected_rc" ]; then
    record_pass "$name: exit $rc"
  else
    record_fail "$name: expected exit $expected_rc, got $rc"
  fi
  if [ "$actual_stdout" = "$expected_stdout" ]; then
    record_pass "$name: stdout matched"
  else
    record_fail "$name: stdout expected [$expected_stdout], got [$actual_stdout]"
  fi
  if [ -n "$expected_stderr_substring" ]; then
    case "$actual_stderr" in
      *"$expected_stderr_substring"*)
        record_pass "$name: stderr contained expected diagnostic"
        ;;
      *)
        record_fail "$name: stderr missing [$expected_stderr_substring]"
        ;;
    esac
  fi
}

REPO_CURRENT_SAME="$WORK/current-same"
new_repo "$REPO_CURRENT_SAME"
CURRENT_SAME_SHA="$(git -C "$REPO_CURRENT_SAME" rev-parse HEAD)"
set_live_ref "$REPO_CURRENT_SAME" "$CURRENT_SAME_SHA"
run_case "current_same_commit" "$REPO_CURRENT_SAME" "$CURRENT_SAME_SHA" \
  0 "BASE_POLICY_CURRENT"

REPO_CURRENT_NONPOLICY="$WORK/current-nonpolicy"
new_repo "$REPO_CURRENT_NONPOLICY"
BASE_NONPOLICY_SHA="$(git -C "$REPO_CURRENT_NONPOLICY" rev-parse HEAD)"
printf 'docs update\n' >> "$REPO_CURRENT_NONPOLICY/README.md"
git -C "$REPO_CURRENT_NONPOLICY" add README.md
git -C "$REPO_CURRENT_NONPOLICY" commit -qm "non-policy change"
LIVE_NONPOLICY_SHA="$(git -C "$REPO_CURRENT_NONPOLICY" rev-parse HEAD)"
set_live_ref "$REPO_CURRENT_NONPOLICY" "$LIVE_NONPOLICY_SHA"
run_case "current_nonpolicy_commit" "$REPO_CURRENT_NONPOLICY" "$BASE_NONPOLICY_SHA" \
  0 "BASE_POLICY_CURRENT"

REPO_DRIFT="$WORK/drift"
new_repo "$REPO_DRIFT"
BASE_DRIFT_SHA="$(git -C "$REPO_DRIFT" rev-parse HEAD)"
printf '%s\n' \
  '{"schema_version":"independent-review-gate/v1","allowed_recorders":["other"]}' \
  > "$REPO_DRIFT/config/independent-review-gate.v1.json"
git -C "$REPO_DRIFT" add config/independent-review-gate.v1.json
git -C "$REPO_DRIFT" commit -qm "change policy gate"
LIVE_DRIFT_SHA="$(git -C "$REPO_DRIFT" rev-parse HEAD)"
set_live_ref "$REPO_DRIFT" "$LIVE_DRIFT_SHA"
run_case "drift_policy_gate" "$REPO_DRIFT" "$BASE_DRIFT_SHA" \
  1 "STALE_BASE_POLICY_DRIFT changed=config/independent-review-gate.v1.json"

REPO_MISSING_TREES="$WORK/missing-trees"
new_repo "$REPO_MISSING_TREES"
BASE_MISSING_SHA="$(git -C "$REPO_MISSING_TREES" rev-parse HEAD)"
printf '%s\n' \
  '{"schema_version":"independent-review-gate/v1","allowed_recorders":["other"]}' \
  > "$REPO_MISSING_TREES/config/independent-review-gate.v1.json"
git -C "$REPO_MISSING_TREES" add config/independent-review-gate.v1.json
git -C "$REPO_MISSING_TREES" commit -qm "change policy gate for missing-tree fixture"
LIVE_MISSING_SHA="$(git -C "$REPO_MISSING_TREES" rev-parse HEAD)"
set_live_ref "$REPO_MISSING_TREES" "$LIVE_MISSING_SHA"

RETAINED_TREES="$WORK/retained-tree-objects"
mkdir -p "$RETAINED_TREES"
for commit in "$BASE_MISSING_SHA" "$LIVE_MISSING_SHA"; do
  tree_oid="$(git -C "$REPO_MISSING_TREES" rev-parse "${commit}^{tree}")"
  object_path="$REPO_MISSING_TREES/.git/objects/${tree_oid:0:2}/${tree_oid:2}"
  if [ ! -f "$object_path" ]; then
    printf 'error: expected loose tree object at %s\n' "$object_path" >&2
    exit 1
  fi
  mv "$object_path" "$RETAINED_TREES/$tree_oid"
  printf 'retained tree object %s at %s\n' "$tree_oid" "$RETAINED_TREES/$tree_oid"
done
run_case "missing_tree_objects" "$REPO_MISSING_TREES" "$BASE_MISSING_SHA" \
  1 "" "commit tree unavailable or unreadable"

REPO_ABSENT="$WORK/absent-policy"
new_repo "$REPO_ABSENT"
BASE_ABSENT_SHA="$(git -C "$REPO_ABSENT" rev-parse HEAD)"
git -C "$REPO_ABSENT" rm --cached -q config/independent-review-gate.v1.json
git -C "$REPO_ABSENT" commit -qm "remove mandatory policy file"
LIVE_ABSENT_SHA="$(git -C "$REPO_ABSENT" rev-parse HEAD)"
set_live_ref "$REPO_ABSENT" "$LIVE_ABSENT_SHA"
run_case "absent_mandatory_policy_file" "$REPO_ABSENT" "$BASE_ABSENT_SHA" \
  1 "" "mandatory policy file absent"

printf 'SCRATCH=%s\n' "$WORK"
printf 'SUMMARY: PASS=%d FAIL=%d\n' "$PASS" "$FAIL"
[ "$FAIL" -eq 0 ]
