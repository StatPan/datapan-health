#!/usr/bin/env bash
set -euo pipefail

# Never let inherited Git metadata or configuration redirect operations to the original worktree
# or another object store.
unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE GIT_COMMON_DIR GIT_OBJECT_DIRECTORY GIT_ALTERNATE_OBJECT_DIRECTORIES \
  GIT_NAMESPACE GIT_SHALLOW_FILE GIT_CEILING_DIRECTORIES GIT_DISCOVERY_ACROSS_FILESYSTEM \
  GIT_CONFIG GIT_CONFIG_COUNT GIT_CONFIG_GLOBAL GIT_CONFIG_SYSTEM GIT_CONFIG_NOSYSTEM GIT_CONFIG_PARAMETERS \
  GIT_EXEC_PATH GIT_TEMPLATE_DIR GIT_SSH GIT_SSH_COMMAND GIT_PROXY_COMMAND
for git_env_name in $(compgen -e); do
  case "$git_env_name" in
    GIT_CONFIG_KEY_*|GIT_CONFIG_VALUE_*) unset "$git_env_name" ;;
  esac
done

# Canonical Independent Review Gate CLI (gira:independent-review/v1)
# Subcommands:
#   - request: launch an isolated local reviewer process via `gira run start --role reviewer`.
#       Requires an explicit --ticket (never inferred from the PR number) and a clean, independent,
#       non-shallow full clone root --workdir outside the original worktree, with no borrowed object
#       alternates and no inherited Git environment overrides. The original worktree and linked
#       worktrees sharing its Git metadata are rejected. Resolves the remote PR via `gh pr view`,
#       requires the clone HEAD to equal the remote PR head, runs `gira run start --dry-run --json`
#       and validates manifest.run_id, work_dir (canonical clone path), repo, ticket, role,
#       pull_request, head_sha, base_sha, and base_ref against the resolved PR before
#       `--apply --exec`. The reviewer returns evidence in the local run result only; it does not
#       post PR reviews/comments or mutate the repository/remote.
#       A trusted recorder posts the receipt separately with `gira run receipt` (dry-run then apply).
#       exit 0 = launched/preview (stdout: single line "REQUEST_SENT ..." or "DRY_RUN ...", never approval)
#       exit 1 = unobservable (gira/gh missing, PR/manifest/head mismatch, dry-run or launch failure)
#       exit 2 = usage error
#     (Combined stdout+stderr of `request` and `usage` contain zero legacy verdict words.)
#   - status: inspect local reviewer run state via `gira run status --json`.
#       completed -> STATE=RESULT_RECEIVED (explicitly NOT approval)
#       running   -> STATE=IN_REVIEW
#       missing/failed -> STATE=UNOBSERVABLE (exit 1)
#   - verify: validate GitHub PR reviews (COMMENTED) containing `<!-- gira:independent-review/v1 -->`
#     against immutable base-commit policy `config/independent-review-gate.v1.json` and remote PR
#     head/base. Gira `docs/finish-review-policy.md` is the sole receipt contract; Health adds no
#     mandatory nonstandard receipt fields and reads remote `gh api` state directly (no fixture or
#     file bypass). Receipt JSON strictly uses only the Gira v1 fields, requires inspectable https
#     evidence_refs and non-empty limitations, and keeps per-criterion observation QA evidence as a
#     separate repository QA requirement linked from evidence_refs.
#     Failure reasons preserve Gira's exact names: review_required_but_absent,
#     review_policy_stale_base, review_policy_invalid, and
#     review_policy_not_configured; blocker findings map to recorded_review_blocked.
#     Second line of defense alongside gira's engine-level base-tip check: rejects any PR where
#     `pr.base.sha != live git/ref/heads/<base_ref>` unconditionally (`review_policy_stale_base`).
#     Independence model:
#       - Separation is tracked by agent/process execution unit (`reviewer.id`/`run_ref` distinct
#         from `implementer.id`/`run_ref`), NOT by separate GitHub accounts.
#       - `allowed_recorders` is a hygiene check, not proof of independence.
#     exit 0 = STATE=APPROVED ...
#     exit 1 = STATE=UNOBSERVABLE reason=...
#     exit 2 = usage error
#     exit 3 = STATE=CHANGES_REQUIRED reason=...
#   Merge/finish is intentionally NOT implemented here: there is no direct GitHub merge bypass.
#   Use preflight `verify`, then `gira ticket finish <ticket> --repo OWNER/REPO
#   --expect-head <verified-head> --dry-run`, and only after it passes run the same command
#   with `--apply`.

TMP_FILES=()
TMP_LAST=""
cleanup() {
  local f
  for f in "${TMP_FILES[@]-}"; do
    if [ -n "$f" ]; then
      rm -f -- "$f"
    fi
  done
}
trap cleanup EXIT

make_tmp() {
  local f
  f="$(mktemp)"
  TMP_FILES+=("$f")
  TMP_LAST="$f"
}

usage() {
  cat <<'EOF' >&2
Usage:
  scripts/request-astra-review.sh request --pr <num-or-branch> --ticket <num> --workdir <isolated-clone> --scope <text> --acceptance <text> [--repo OWNER/REPO] [--head <40-hex>] [--request-id <id>] [--state-root <path>] [--dry-run]
  scripts/request-astra-review.sh request <pr-or-branch> <scope> <acceptance> --ticket <num> --workdir <isolated-clone> [--repo OWNER/REPO] [--dry-run]
  scripts/request-astra-review.sh status --run-id <id> [--state-root <path>]
  scripts/request-astra-review.sh verify --pr <num> [--repo OWNER/REPO] [--head <40-hex>] [--base-sha <40-hex>] [--base-ref <branch>]

  request requires an explicit issue ticket (`--ticket`) and a clean, independent full clone root
  (`--workdir`, exact remote PR HEAD, outside and not sharing Git metadata with the original
  worktree). The remote PR is resolved with `gh pr view`; Gira dry-run manifest fields must match
  before launch. The reviewer returns evidence only (no posting, commits, pushes, or mutations);
  a trusted recorder posts the receipt separately via `gira run receipt`.
  Finish/merge is performed only by `gira ticket finish --expect-head <40-hex>`:
  preflight verify, run `gira ticket finish ... --dry-run`, then `--apply` with the same head.

Exit codes:
  request: 0=sent/preview (not approval), 1=unobservable, 2=usage error
  status:  0=observed state (completed is NOT approval), 1=unobservable, 2=usage error
  verify:  0=approved, 1=unobservable, 2=usage error, 3=changes required
EOF
  exit 2
}

require_flag_value() {
  local flag="$1"
  local remaining="$2"
  local next_val="${3-}"
  if [ "$remaining" -lt 2 ]; then
    echo "error: ${flag} requires a value" >&2
    usage
  fi
  if [ -z "$next_val" ] || [[ "$next_val" == -* ]] || [ -z "$(trim_ws "$next_val")" ]; then
    echo "error: ${flag} value cannot be empty, whitespace-only, or start with '-'" >&2
    usage
  fi
}

require_single_flag() {
  local flag="$1"
  local seen="$2"
  if [ "$seen" -ne 0 ]; then
    echo "error: duplicate flag: ${flag}" >&2
    usage
  fi
}

trim_ws() {
  python3 -c 'import sys; print(" ".join(sys.argv[1].split()), end="")' "$1"
}

detect_repo() {
  local url
  url="$(git remote get-url origin 2>/dev/null || true)"
  if [ -z "$url" ]; then
    printf 'StatPan/datapan-health'
    return 0
  fi
  python3 -c '
import re, sys
u = sys.argv[1].strip()
m = re.search(r"[:/]([^/]+/[^/]+?)(?:\.git)?$", u)
print(m.group(1) if m else "StatPan/datapan-health", end="")
' "$url"
}

is_hex40() {
  [[ "$1" =~ ^[0-9a-fA-F]{40}$ ]]
}

is_valid_repo() {
  [[ "$1" =~ ^[A-Za-z0-9._-]+/[A-Za-z0-9._-]+$ ]]
}

is_valid_request_pr() {
  [[ "$1" =~ ^[A-Za-z0-9][A-Za-z0-9._/-]{0,127}$ ]] && [[ "$1" != *".."* ]]
}

is_valid_positive_int() {
  [[ "$1" =~ ^[1-9][0-9]*$ ]]
}

is_valid_id() {
  [[ "$1" =~ ^[A-Za-z0-9._:-]{1,128}$ ]]
}

is_valid_branch() {
  [[ "$1" =~ ^[A-Za-z0-9._/-]{1,128}$ ]] && [[ "$1" != *".."* ]]
}

generate_request_id() {
  python3 -c 'import datetime, secrets; ts = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ"); print("reviewer-run-" + ts + "-" + secrets.token_hex(4), end="")'
}

resolve_physical_dir() {
  local path="$1"
  [ -d "$path" ] || return 1
  (cd -- "$path" 2>/dev/null && pwd -P)
}

ISOLATED_WORKDIR=""
validate_isolated_workdir() {
  local raw="$1"
  local work_real orig_top orig_real orig_common work_common
  if ! work_real="$(resolve_physical_dir "$raw")"; then
    echo "error: --workdir must be an existing directory" >&2
    usage
  fi
  orig_top="$(git rev-parse --show-toplevel 2>/dev/null || true)"
  if [ -n "$orig_top" ]; then
    orig_real="$(resolve_physical_dir "$orig_top" || true)"
  else
    orig_real="$(pwd -P)"
  fi
  if [ -z "$orig_real" ]; then
    echo "error: could not resolve the original worktree" >&2
    usage
  fi
  if [ "$work_real" = "$orig_real" ]; then
    echo "error: --workdir must be an isolated copy outside the original worktree" >&2
    usage
  fi
  case "$work_real/" in
    "$orig_real/"*)
      echo "error: --workdir must be outside the original worktree" >&2
      usage
      ;;
  esac
  case "$orig_real/" in
    "$work_real/"*)
      echo "error: --workdir must not contain the original worktree" >&2
      usage
      ;;
  esac
  if [ ! -e "$work_real/.git" ]; then
    echo "error: --workdir must be a full git clone root, not an export or subdirectory" >&2
    usage
  fi
  local work_top
  work_top="$(git -C "$work_real" rev-parse --show-toplevel 2>/dev/null || true)"
  if [ -z "$work_top" ]; then
    echo "error: --workdir must be a git clone root" >&2
    usage
  fi
  work_top="$(resolve_physical_dir "$work_top" || printf '%s' "$work_top")"
  if [ "$work_top" != "$work_real" ]; then
    echo "error: --workdir must be the git clone root, not a subdirectory" >&2
    usage
  fi
  orig_common="$(git -C "$orig_real" rev-parse --path-format=absolute --git-common-dir 2>/dev/null || true)"
  work_common="$(git -C "$work_real" rev-parse --path-format=absolute --git-common-dir 2>/dev/null || true)"
  if [ -n "$orig_common" ] && [ -n "$work_common" ]; then
    orig_common="$(resolve_physical_dir "$orig_common" || printf '%s' "$orig_common")"
    work_common="$(resolve_physical_dir "$work_common" || printf '%s' "$work_common")"
    if [ "$orig_common" = "$work_common" ]; then
      echo "error: --workdir must be a full clone, not a linked worktree sharing the original Git metadata" >&2
      usage
    fi
  fi
  local status_out status_rc
  set +e
  status_out="$(git -C "$work_real" status --porcelain --untracked-files=all 2>/dev/null)"
  status_rc=$?
  set -e
  if [ "$status_rc" -ne 0 ]; then
    echo "error: could not inspect clone cleanliness (git status failed)" >&2
    exit 1
  fi
  if [ -n "$status_out" ]; then
    echo "error: --workdir must be a clean clone (no modified, staged, or untracked files)" >&2
    usage
  fi

  local shallow_val shallow_rc
  set +e
  shallow_val="$(git -C "$work_real" rev-parse --is-shallow-repository 2>/dev/null)"
  shallow_rc=$?
  set -e
  if [ "$shallow_rc" -ne 0 ] || { [ "$shallow_val" != "true" ] && [ "$shallow_val" != "false" ]; }; then
    echo "error: could not inspect clone depth" >&2
    exit 1
  fi
  if [ "$shallow_val" = "true" ]; then
    echo "error: --workdir must not be a shallow clone" >&2
    usage
  fi

  local alt_rel alt_path alt_rc
  for alt_rel in objects/info/alternates objects/info/http-alternates; do
    set +e
    alt_path="$(git -C "$work_real" rev-parse --path-format=absolute --git-path "$alt_rel" 2>/dev/null)"
    alt_rc=$?
    set -e
    if [ "$alt_rc" -ne 0 ] || [ -z "$alt_path" ]; then
      echo "error: could not inspect clone object alternates" >&2
      exit 1
    fi
    if [ -e "$alt_path" ] || [ -L "$alt_path" ]; then
      echo "error: --workdir must not borrow objects via Git alternates" >&2
      usage
    fi
  done
  ISOLATED_WORKDIR="$work_real"
}

cmd_request() {
  local repo=""
  local pr_or_branch=""
  local ticket=""
  local head_sha=""
  local scope=""
  local acceptance=""
  local request_id=""
  local state_root=""
  local workdir=""
  local dry_run=0
  local used_pr_flag=0
  local used_scope_flag=0
  local used_acceptance_flag=0
  local used_positional=0
  local used_request_id_flag=0
  local seen_repo=0
  local seen_ticket=0
  local seen_head=0
  local seen_state_root=0
  local seen_workdir=0
  local -a positional=()

  while [ $# -gt 0 ]; do
    case "$1" in
      --repo)
        require_single_flag "$1" "$seen_repo"
        require_flag_value "$1" "$#" "${2-}"
        repo="$2"
        seen_repo=1
        shift 2
        ;;
      --pr)
        require_single_flag "$1" "$used_pr_flag"
        require_flag_value "$1" "$#" "${2-}"
        pr_or_branch="$2"
        used_pr_flag=1
        shift 2
        ;;
      --ticket)
        require_single_flag "$1" "$seen_ticket"
        require_flag_value "$1" "$#" "${2-}"
        ticket="$2"
        seen_ticket=1
        shift 2
        ;;
      --head)
        require_single_flag "$1" "$seen_head"
        require_flag_value "$1" "$#" "${2-}"
        head_sha="$2"
        seen_head=1
        shift 2
        ;;
      --scope)
        require_single_flag "$1" "$used_scope_flag"
        require_flag_value "$1" "$#" "${2-}"
        scope="$2"
        used_scope_flag=1
        shift 2
        ;;
      --acceptance)
        require_single_flag "$1" "$used_acceptance_flag"
        require_flag_value "$1" "$#" "${2-}"
        acceptance="$2"
        used_acceptance_flag=1
        shift 2
        ;;
      --request-id|--id)
        require_single_flag "$1" "$used_request_id_flag"
        require_flag_value "$1" "$#" "${2-}"
        request_id="$2"
        used_request_id_flag=1
        shift 2
        ;;
      --state-root)
        require_single_flag "$1" "$seen_state_root"
        require_flag_value "$1" "$#" "${2-}"
        state_root="$2"
        seen_state_root=1
        shift 2
        ;;
      --workdir)
        require_single_flag "$1" "$seen_workdir"
        require_flag_value "$1" "$#" "${2-}"
        workdir="$2"
        seen_workdir=1
        shift 2
        ;;
      --dry-run)
        dry_run=1
        shift
        ;;
      -h|--help)
        usage
        ;;
      --)
        shift
        positional+=("$@")
        break
        ;;
      -*)
        echo "error: unknown flag" >&2
        usage
        ;;
      *)
        positional+=("$1")
        shift
        ;;
    esac
  done

  if [ "${#positional[@]}" -gt 0 ]; then
    if [ "$used_pr_flag" -eq 1 ] || [ "$used_scope_flag" -eq 1 ] || [ "$used_acceptance_flag" -eq 1 ]; then
      echo "error: cannot mix positional arguments with --pr/--scope/--acceptance flags" >&2
      usage
    fi
    if [ "${#positional[@]}" -ne 3 ]; then
      echo "error: positional form requires exactly 3 arguments: <pr-or-branch> <scope> <acceptance>" >&2
      usage
    fi
    if [[ "${positional[0]}" == -* ]] || [[ "${positional[1]}" == -* ]] || [[ "${positional[2]}" == -* ]]; then
      echo "error: positional arguments cannot start with '-'" >&2
      usage
    fi
    used_positional=1
    pr_or_branch="${positional[0]}"
    scope="${positional[1]}"
    acceptance="${positional[2]}"
  fi

  if [ -z "$repo" ]; then
    repo="$(detect_repo)"
  fi
  if [ "$used_pr_flag" -eq 0 ] && [ "$used_positional" -eq 0 ]; then
    pr_or_branch="$(git rev-parse --abbrev-ref HEAD 2>/dev/null || true)"
  fi
  if [ -z "$head_sha" ] && [ "$dry_run" -eq 1 ]; then
    head_sha="$(git rev-parse HEAD 2>/dev/null || true)"
  fi

  local scope_clean acceptance_clean
  scope_clean="$(trim_ws "$scope")"
  acceptance_clean="$(trim_ws "$acceptance")"

  if ! is_valid_repo "$repo"; then
    echo "error: invalid --repo format (expected OWNER/REPO)" >&2
    usage
  fi
  if ! is_valid_request_pr "$pr_or_branch"; then
    echo "error: invalid or empty pr/branch value" >&2
    usage
  fi
  if [ "$dry_run" -eq 1 ]; then
    if ! is_hex40 "$head_sha"; then
      echo "error: --head must be a 40-character hex commit SHA" >&2
      usage
    fi
  elif [ -n "$head_sha" ] && ! is_hex40 "$head_sha"; then
    echo "error: --head must be a 40-character hex commit SHA" >&2
    usage
  fi
  if [ -z "$scope_clean" ] || [ -z "$acceptance_clean" ]; then
    echo "error: --scope and --acceptance must be non-empty" >&2
    usage
  fi

  if [ "$seen_ticket" -eq 0 ] || [ -z "$ticket" ]; then
    echo "error: --ticket <num> is required explicitly (never inferred from the PR number)" >&2
    usage
  fi
  if ! is_valid_positive_int "$ticket"; then
    echo "error: --ticket must be a positive integer" >&2
    usage
  fi

  if [ "$seen_workdir" -eq 0 ] || [ -z "$workdir" ]; then
    echo "error: --workdir <isolated-clone> is required; the reviewer never runs in the original worktree" >&2
    usage
  fi
  validate_isolated_workdir "$workdir"

  if [ "$used_request_id_flag" -eq 1 ]; then
    if ! is_valid_id "$request_id"; then
      echo "error: invalid --request-id format" >&2
      usage
    fi
  else
    request_id="$(generate_request_id)"
  fi
  if ! is_valid_id "$request_id"; then
    echo "error: generated invalid request_id" >&2
    exit 1
  fi

  local head_clean
  head_clean="$(printf '%s' "$head_sha" | tr '[:upper:]' '[:lower:]')"

  if [ "$dry_run" -eq 1 ]; then
    # Preview only: zero calls to gira, zero verdict words across combined stdout+stderr.
    printf 'DRY_RUN request_id=%s repo=%s pr=%s head=%s\n' "$request_id" "$repo" "$pr_or_branch" "$head_clean"
    exit 0
  fi

  if ! command -v gira >/dev/null 2>&1; then
    echo "error: gira CLI not found in PATH (internal_code=127)" >&2
    exit 1
  fi
  if ! command -v gh >/dev/null 2>&1; then
    echo "error: gh CLI not found in PATH (internal_code=127)" >&2
    exit 1
  fi

  make_tmp
  local pr_json_tmp="$TMP_LAST"
  local gh_rc
  if gh pr view "$pr_or_branch" --repo "$repo" --json number,headRefOid,baseRefOid,baseRefName,headRefName,state >"$pr_json_tmp" 2>/dev/null; then
    :
  else
    gh_rc=$?
    echo "error: failed to resolve remote PR repo=${repo} pr=${pr_or_branch} request_id=${request_id} internal_code=${gh_rc}" >&2
    exit 1
  fi
  local pr_meta pr_rc
  set +e
  pr_meta="$(python3 - "$pr_json_tmp" <<'PY'
import json, re, sys
try:
    with open(sys.argv[1], "r", encoding="utf-8") as f:
        data = json.load(f)
except Exception:
    sys.exit(1)
if not isinstance(data, dict):
    sys.exit(1)
number = data.get("number")
head = data.get("headRefOid")
base_sha = data.get("baseRefOid")
base_ref = data.get("baseRefName")
state = data.get("state")
hex40 = re.compile(r"^[0-9a-fA-F]{40}$")
if type(number) is not int or number <= 0:
    sys.exit(1)
if type(head) is not str or not hex40.fullmatch(head.strip()):
    sys.exit(1)
if type(base_sha) is not str or not hex40.fullmatch(base_sha.strip()):
    sys.exit(1)
if type(base_ref) is not str or not base_ref.strip():
    sys.exit(1)
if type(state) is str and state.strip() and state.strip().upper() != "OPEN":
    sys.exit(1)
print(f"{number}\t{head.strip().lower()}\t{base_sha.strip().lower()}\t{base_ref.strip()}")
PY
)"
  pr_rc=$?
  set -e
  if [ "$pr_rc" -ne 0 ]; then
    echo "error: remote PR metadata is invalid repo=${repo} pr=${pr_or_branch} request_id=${request_id} internal_code=1" >&2
    exit 1
  fi
  local pr_number remote_head remote_base_sha remote_base_ref
  IFS=$'\t' read -r pr_number remote_head remote_base_sha remote_base_ref <<<"$pr_meta"
  if is_valid_positive_int "$pr_or_branch" && [ "$pr_or_branch" -ne "$pr_number" ]; then
    echo "error: gh pr view resolved PR #${pr_number} for requested PR #${pr_or_branch} request_id=${request_id} internal_code=1" >&2
    exit 1
  fi
  if [ "$seen_head" -eq 1 ] && [ "$head_clean" != "$remote_head" ]; then
    echo "error: --head does not match remote PR head repo=${repo} pr=${pr_or_branch} request_id=${request_id} internal_code=1" >&2
    exit 1
  fi
  head_clean="$remote_head"

  local worktree_head_raw worktree_head worktree_rc
  set +e
  worktree_head_raw="$(git -C "$ISOLATED_WORKDIR" rev-parse HEAD 2>/dev/null)"
  worktree_rc=$?
  set -e
  worktree_head="$(printf '%s' "$worktree_head_raw" | tr '[:upper:]' '[:lower:]')"
  if [ "$worktree_rc" -ne 0 ] || [ "$worktree_head" != "$remote_head" ]; then
    echo "error: --workdir HEAD does not match remote PR head repo=${repo} pr=${pr_or_branch} request_id=${request_id} internal_code=1" >&2
    exit 1
  fi

  local context
  context="$(printf 'Independent PR review request. repo=%s pr=%s pr_number=%s head=%s base_ref=%s base_sha=%s reviewer_run_id=%s scope=%s acceptance=%s Requirements: (1) Run in a separate session/process from the implementer and record distinct reviewer.id/run_ref vs implementer.id/run_ref (account separation is not assumed). (2) Return evidence only in the local run result/result file; do NOT post GitHub PR reviews/comments, commit, push, or otherwise mutate the repository or remote. A trusted recorder posts the Gira receipt separately with `gira run receipt` (dry-run then apply). (3) The structured receipt contract is Gira docs/finish-review-policy.md, bound to exact head_sha, base_sha, and base_ref. Top-level JSON may contain ONLY the Gira v1 receipt fields (schema_version, repository, pull_request, head_sha, base_ref, base_sha, verdict, reviewer, implementer, recorder, independent, evidence_refs, findings, limitations, optional supersedes_review_ids); Gira strict decoding rejects unknown fields, so do not add nonstandard fields. (4) Per-criterion observed execution evidence (criterion, command/input, observed output, met/unmet, live vs substitute environment and substitute scope) is a separate QA requirement recorded on the PR and linked from inspectable non-empty https evidence_refs. (5) GO is allowed only when every acceptance criterion has observed evidence of being met; code review notes alone never justify GO. Every unmet or unevidenced criterion blocks GO.' \
    "$repo" "$pr_or_branch" "$pr_number" "$head_clean" "$remote_base_ref" "$remote_base_sha" "$request_id" "$scope_clean" "$acceptance_clean")"

  local -a base_cmd=(gira run start "$ticket" --repo "$repo" --role reviewer --id "$request_id" --context "$context")
  if [ -n "$state_root" ]; then
    base_cmd+=(--state-root "$state_root")
  fi
  base_cmd+=(--workdir "$ISOLATED_WORKDIR")

  make_tmp
  local dryrun_tmp="$TMP_LAST"
  local rc
  if "${base_cmd[@]}" --dry-run --json >"$dryrun_tmp" 2>/dev/null; then
    :
  else
    rc=$?
    # Do NOT echo raw runner output; it may contain verdict words.
    echo "error: reviewer dry-run failed repo=${repo} pr=${pr_or_branch} request_id=${request_id} internal_code=${rc}" >&2
    exit 1
  fi

  local manifest_err manifest_rc
  set +e
  manifest_err="$(python3 - "$dryrun_tmp" "$repo" "$ticket" "$pr_number" "$remote_head" "$remote_base_sha" "$remote_base_ref" "$request_id" "$ISOLATED_WORKDIR" <<'PY'
import json, os, sys
path, repo, ticket, pr_number, head, base_sha, base_ref, request_id, workdir = sys.argv[1:10]
try:
    with open(path, "r", encoding="utf-8") as f:
        data = json.load(f)
except Exception:
    print("invalid_json")
    sys.exit(1)
if not isinstance(data, dict) or data.get("dry_run") is not True:
    print("not_dry_run")
    sys.exit(1)
manifest = data.get("manifest")
if not isinstance(manifest, dict):
    print("missing_manifest")
    sys.exit(1)
if manifest.get("run_id") != request_id:
    print("run_id_mismatch")
    sys.exit(1)
manifest_work_dir = manifest.get("work_dir")
if type(manifest_work_dir) is not str or not manifest_work_dir.strip():
    print("work_dir_mismatch")
    sys.exit(1)
manifest_work_dir = manifest_work_dir.strip()
if not os.path.isabs(manifest_work_dir) or os.path.normpath(manifest_work_dir) != os.path.normpath(workdir):
    print("work_dir_mismatch")
    sys.exit(1)
def fold(value):
    return value.strip().lower() if type(value) is str else None
if fold(manifest.get("repo")) != repo.lower():
    print("repo_mismatch")
    sys.exit(1)
manifest_ticket = manifest.get("ticket")
if type(manifest_ticket) is not int or manifest_ticket != int(ticket):
    print("ticket_mismatch")
    sys.exit(1)
if manifest.get("role") != "reviewer":
    print("role_mismatch")
    sys.exit(1)
manifest_pr = manifest.get("pull_request")
if type(manifest_pr) is not int or manifest_pr != int(pr_number):
    print("pull_request_mismatch")
    sys.exit(1)
if fold(manifest.get("head_sha")) != head.lower():
    print("head_sha_mismatch")
    sys.exit(1)
if fold(manifest.get("base_sha")) != base_sha.lower():
    print("base_sha_mismatch")
    sys.exit(1)
manifest_base_ref = manifest.get("base_ref")
if type(manifest_base_ref) is not str or manifest_base_ref.strip() != base_ref:
    print("base_ref_mismatch")
    sys.exit(1)
PY
)"
  manifest_rc=$?
  set -e
  if [ "$manifest_rc" -ne 0 ]; then
    echo "error: reviewer dry-run manifest validation failed (${manifest_err:-invalid}) repo=${repo} pr=${pr_or_branch} request_id=${request_id} internal_code=1" >&2
    exit 1
  fi

  if "${base_cmd[@]}" --apply --exec --json >/dev/null 2>&1; then
    # Strict single-line stdout with zero verdict words.
    printf 'REQUEST_SENT request_id=%s repo=%s pr=%s head=%s\n' "$request_id" "$repo" "$pr_or_branch" "$head_clean"
    exit 0
  else
    rc=$?
    # Do NOT echo raw runner output; it may contain verdict words.
    echo "error: reviewer launch failed repo=${repo} pr=${pr_or_branch} request_id=${request_id} internal_code=${rc}" >&2
    exit 1
  fi
}

cmd_status() {
  local run_id=""
  local state_root=""

  while [ $# -gt 0 ]; do
    case "$1" in
      --run-id|--id)
        require_flag_value "$1" "$#" "${2-}"
        run_id="$2"
        shift 2
        ;;
      --state-root)
        require_flag_value "$1" "$#" "${2-}"
        state_root="$2"
        shift 2
        ;;
      -h|--help)
        usage
        ;;
      *)
        echo "error: unknown argument for status" >&2
        usage
        ;;
    esac
  done

  if ! is_valid_id "$run_id"; then
    echo "error: status requires a valid --run-id" >&2
    usage
  fi

  if ! command -v gira >/dev/null 2>&1; then
    echo "STATE=UNOBSERVABLE run_id=${run_id} reason=gira_missing"
    exit 1
  fi

  local -a cmd=(gira run status --id "$run_id" --json)
  if [ -n "$state_root" ]; then
    cmd+=(--state-root "$state_root")
  fi

  make_tmp
  local status_tmp="$TMP_LAST"
  if ! "${cmd[@]}" >"$status_tmp" 2>/dev/null; then
    echo "STATE=UNOBSERVABLE run_id=${run_id} reason=run_not_found"
    exit 1
  fi

  local result rc
  set +e
  result="$(python3 - "$run_id" "$status_tmp" <<'PY'
import json, sys

run_id = sys.argv[1]
path = sys.argv[2]
try:
    with open(path, "r", encoding="utf-8") as f:
        data = json.load(f)
except Exception:
    print(f"STATE=UNOBSERVABLE run_id={run_id} reason=status_unparseable")
    sys.exit(1)

if not isinstance(data, dict):
    print(f"STATE=UNOBSERVABLE run_id={run_id} reason=status_unparseable")
    sys.exit(1)

manifest = data.get("manifest") if isinstance(data.get("manifest"), dict) else data
raw_status = manifest.get("status")
if not isinstance(raw_status, str) or not raw_status.strip():
    print(f"STATE=UNOBSERVABLE run_id={run_id} reason=status_missing")
    sys.exit(1)

s = raw_status.strip().lower()
if s in ("running", "started", "in_progress", "in-progress"):
    print(f"STATE=IN_REVIEW run_id={run_id} raw_status={s}")
    sys.exit(0)
if s in ("completed", "done", "succeeded", "finished"):
    print(f"STATE=RESULT_RECEIVED run_id={run_id} raw_status={s} note=not_approval")
    sys.exit(0)
if s in ("prepared", "dry-run", "dry_run", "queued", "pending"):
    print(f"STATE=REQUESTED run_id={run_id} raw_status={s}")
    sys.exit(0)
if s in ("failed", "error", "cancelled", "canceled", "aborted"):
    print(f"STATE=UNOBSERVABLE run_id={run_id} reason=reviewer_run_failed raw_status={s}")
    sys.exit(1)

print(f"STATE=UNOBSERVABLE run_id={run_id} reason=unknown_status raw_status={s}")
sys.exit(1)
PY
)"
  rc=$?
  set -e
  printf '%s\n' "$result"
  exit "$rc"
}

fetch_base_config() {
  local repo="$1"
  local base_sha="$2"
  local out_file="$3"
  local config_path
  for config_path in .gira/config.yaml .gira/config.toml; do
    make_tmp
    local api_tmp="$TMP_LAST"
    make_tmp
    local err_tmp="$TMP_LAST"
    if gh api "repos/${repo}/contents/${config_path}" --method GET -f "ref=${base_sha}" >"$api_tmp" 2>"$err_tmp"; then
      if python3 - "$repo" "$config_path" "$api_tmp" "$out_file" <<'PY'
import base64, json, sys
repo, expected_path, api_path, out_path = sys.argv[1:5]
try:
    with open(api_path, "r", encoding="utf-8") as f:
        meta = json.load(f)
except Exception:
    sys.exit(1)
if not isinstance(meta, dict):
    sys.exit(1)
if meta.get("type") != "file" or meta.get("path") != expected_path or meta.get("encoding") != "base64":
    sys.exit(1)
content_b64 = meta.get("content")
if not isinstance(content_b64, str) or not content_b64.strip():
    sys.exit(1)
try:
    raw = base64.b64decode("".join(content_b64.split())).decode("utf-8")
except Exception:
    sys.exit(1)
with open(out_path, "w", encoding="utf-8") as f:
    f.write(raw)
PY
      then
        return 0
      fi
      return 1
    fi
    if ! grep -Eiq 'http 404|404 not found|status: 404' "$err_tmp"; then
      return 1
    fi
  done
  return 2
}

fetch_base_policy() {
  local repo="$1"
  local base_sha="$2"
  local out_file="$3"
  local policy_path="config/independent-review-gate.v1.json"
  make_tmp
  local api_tmp="$TMP_LAST"

  # Read strictly from immutable base_sha; PR candidate and local checkout are never trusted.
  if ! gh api "repos/${repo}/contents/${policy_path}" --method GET -f "ref=${base_sha}" >"$api_tmp" 2>/dev/null; then
    return 1
  fi
  python3 - "$repo" "$policy_path" "$api_tmp" "$out_file" <<'PY'
import base64, json, sys

repo, expected_path, api_path, out_path = sys.argv[1:5]
with open(api_path, "r", encoding="utf-8") as f:
    meta = json.load(f)
if not isinstance(meta, dict):
    sys.exit(1)
if meta.get("type") != "file" or meta.get("path") != expected_path or meta.get("encoding") != "base64":
    sys.exit(1)
content_b64 = meta.get("content")
if not isinstance(content_b64, str) or not content_b64.strip():
    sys.exit(1)
raw = base64.b64decode("".join(content_b64.split())).decode("utf-8")
cfg = json.loads(raw)
if not isinstance(cfg, dict):
    sys.exit(1)
bound = cfg.get("repo") or cfg.get("repository")
if isinstance(bound, str) and bound.strip() and bound.strip().lower() != repo.lower():
    sys.exit(1)
with open(out_path, "w", encoding="utf-8") as f:
    f.write(raw)
PY
}

cmd_verify() {
  local repo=""
  local pr_num=""
  local head_sha=""
  local base_sha=""
  local base_ref=""
  local used_head_flag=0
  local used_base_sha_flag=0
  local used_base_ref_flag=0
  local seen_repo=0
  local seen_pr=0

  while [ $# -gt 0 ]; do
    case "$1" in
      --repo)
        require_single_flag "$1" "$seen_repo"
        require_flag_value "$1" "$#" "${2-}"
        repo="$2"
        seen_repo=1
        shift 2
        ;;
      --pr)
        require_single_flag "$1" "$seen_pr"
        require_flag_value "$1" "$#" "${2-}"
        pr_num="$2"
        seen_pr=1
        shift 2
        ;;
      --head)
        require_single_flag "$1" "$used_head_flag"
        require_flag_value "$1" "$#" "${2-}"
        head_sha="$2"
        used_head_flag=1
        shift 2
        ;;
      --base-sha)
        require_single_flag "$1" "$used_base_sha_flag"
        require_flag_value "$1" "$#" "${2-}"
        base_sha="$2"
        used_base_sha_flag=1
        shift 2
        ;;
      --base-ref)
        require_single_flag "$1" "$used_base_ref_flag"
        require_flag_value "$1" "$#" "${2-}"
        base_ref="$2"
        used_base_ref_flag=1
        shift 2
        ;;
      -h|--help)
        usage
        ;;
      *)
        echo "error: unknown argument for verify" >&2
        usage
        ;;
    esac
  done

  if [ -z "$repo" ]; then
    repo="$(detect_repo)"
  fi

  if ! is_valid_repo "$repo"; then
    echo "error: invalid --repo format (expected OWNER/REPO)" >&2
    usage
  fi
  if ! is_valid_positive_int "$pr_num"; then
    echo "error: verify requires numeric --pr" >&2
    usage
  fi
  if [ "$used_head_flag" -eq 1 ] && ! is_hex40 "$head_sha"; then
    echo "error: --head must be a 40-character hex commit SHA" >&2
    usage
  fi
  if [ "$used_base_sha_flag" -eq 1 ] && ! is_hex40 "$base_sha"; then
    echo "error: --base-sha must be a 40-character hex commit SHA" >&2
    usage
  fi
  if [ "$used_base_ref_flag" -eq 1 ] && ! is_valid_branch "$base_ref"; then
    echo "error: invalid --base-ref format" >&2
    usage
  fi

  local caller_head="" caller_base_sha="" caller_base_ref=""
  if [ "$used_head_flag" -eq 1 ]; then
    caller_head="$(printf '%s' "$head_sha" | tr '[:upper:]' '[:lower:]')"
  fi
  if [ "$used_base_sha_flag" -eq 1 ]; then
    caller_base_sha="$(printf '%s' "$base_sha" | tr '[:upper:]' '[:lower:]')"
  fi
  if [ "$used_base_ref_flag" -eq 1 ]; then
    caller_base_ref="$base_ref"
  fi

  make_tmp
  local reviews_tmp="$TMP_LAST"
  make_tmp
  local policy_tmp="$TMP_LAST"
  make_tmp
  local config_tmp="$TMP_LAST"

  local target_head="" target_base_sha="" target_base_ref=""

  if ! command -v gh >/dev/null 2>&1; then
    echo "STATE=UNOBSERVABLE reason=gh_missing"
    exit 1
  fi

  make_tmp
  local pr_tmp="$TMP_LAST"
  if ! gh api "repos/${repo}/pulls/${pr_num}" >"$pr_tmp" 2>/dev/null; then
    echo "STATE=UNOBSERVABLE reason=pr_metadata_unavailable"
    exit 1
  fi

  local meta_out
  if ! meta_out="$(python3 - "$pr_tmp" <<'PY'
import json, re, sys
with open(sys.argv[1], "r", encoding="utf-8") as f:
    pr = json.load(f)
if not isinstance(pr, dict):
    sys.exit(1)
head = (pr.get("head") or {}).get("sha")
base = pr.get("base") or {}
base_sha = base.get("sha")
base_ref = base.get("ref")
hex40 = re.compile(r"^[0-9a-fA-F]{40}$")
if not isinstance(head, str) or not hex40.fullmatch(head):
    sys.exit(1)
if not isinstance(base_sha, str) or not hex40.fullmatch(base_sha):
    sys.exit(1)
if not isinstance(base_ref, str) or not base_ref.strip():
    sys.exit(1)
print(f"{head.lower()}\t{base_sha.lower()}\t{base_ref.strip()}")
PY
)"; then
    echo "STATE=UNOBSERVABLE reason=pr_metadata_invalid"
    exit 1
  fi
  IFS=$'\t' read -r target_head target_base_sha target_base_ref <<<"$meta_out"

  if [ -n "$caller_head" ] && [ "$caller_head" != "$target_head" ]; then
    echo "STATE=UNOBSERVABLE reason=head_mismatch"
    exit 1
  fi
  if [ -n "$caller_base_sha" ] && [ "$caller_base_sha" != "$target_base_sha" ]; then
    echo "STATE=UNOBSERVABLE reason=base_sha_mismatch"
    exit 1
  fi
  if [ -n "$caller_base_ref" ] && [ "$caller_base_ref" != "$target_base_ref" ]; then
    echo "STATE=UNOBSERVABLE reason=base_ref_mismatch"
    exit 1
  fi

  # Layer A stale-base guard: reject stale PR base SHAs before evaluating policy.
  local live_base_tip=""
  if ! live_base_tip="$(gh api "repos/${repo}/git/ref/heads/${target_base_ref}" --jq '.object.sha' 2>/dev/null)"; then
    echo "STATE=UNOBSERVABLE reason=live_base_tip_unavailable"
    exit 1
  fi
  live_base_tip="$(printf '%s' "$live_base_tip" | tr -d '\r\n ' | tr '[:upper:]' '[:lower:]')"
  if ! is_hex40 "$live_base_tip"; then
    echo "STATE=UNOBSERVABLE reason=live_base_tip_unavailable"
    exit 1
  fi
  if [ "$live_base_tip" != "$target_base_sha" ]; then
    echo "STATE=UNOBSERVABLE reason=review_policy_stale_base"
    exit 1
  fi

  set +e
  fetch_base_config "$repo" "$target_base_sha" "$config_tmp"
  config_fetch_rc=$?
  set -e
  if [ "$config_fetch_rc" -eq 2 ]; then
    echo "STATE=UNOBSERVABLE reason=review_policy_not_configured"
    exit 1
  elif [ "$config_fetch_rc" -ne 0 ]; then
    echo "STATE=UNOBSERVABLE reason=review_policy_invalid"
    exit 1
  fi
  set +e
  python3 - "$repo" "$config_tmp" <<'PY'
import re, sys
repo, path = sys.argv[1:3]
try:
    raw = open(path, "r", encoding="utf-8").read()
except Exception:
    sys.exit(1)
repo_match = re.search(r"(?m)^\s*repo\s*[:=]\s*[\"']?([^\"'\s#]+)", raw)
if repo_match and repo_match.group(1).strip().lower() != repo.lower():
    sys.exit(1)
policy_match = re.search(r"(?m)^\s*finish_review_policy\s*[:=]\s*[\"']?([^\"'\s#]*)", raw)
if not policy_match or not policy_match.group(1).strip():
    sys.exit(2)
if policy_match.group(1).strip().lower() != "required_or_recorded_independent":
    sys.exit(1)
PY
  config_parse_rc=$?
  set -e
  if [ "$config_parse_rc" -eq 2 ]; then
    echo "STATE=UNOBSERVABLE reason=review_policy_not_configured"
    exit 1
  elif [ "$config_parse_rc" -ne 0 ]; then
    echo "STATE=UNOBSERVABLE reason=review_policy_invalid"
    exit 1
  fi
  if ! fetch_base_policy "$repo" "$target_base_sha" "$policy_tmp"; then
    echo "STATE=UNOBSERVABLE reason=review_policy_invalid"
    exit 1
  fi

  if ! gh api --paginate --slurp "repos/${repo}/pulls/${pr_num}/reviews" >"$reviews_tmp" 2>/dev/null; then
    echo "STATE=UNOBSERVABLE reason=review_evidence_unavailable"
    exit 1
  fi

  local result rc
  set +e
  result="$(python3 - "$repo" "$pr_num" "$target_head" "$target_base_sha" "$target_base_ref" "$policy_tmp" "$reviews_tmp" <<'PY'
import datetime, json, re, sys, urllib.parse

MARKER = "<!-- gira:independent-review/v1 -->"
SCHEMA_VERSION = "gira-independent-review/v1"
HEX40 = re.compile(r"^[0-9a-fA-F]{40}$")
GH_LOGIN = re.compile(r"^[A-Za-z0-9](?:[A-Za-z0-9-]{0,37}[A-Za-z0-9])?(?:\[bot\])?$")

REQUIRED_KEYS = {
    "schema_version",
    "repository",
    "pull_request",
    "head_sha",
    "base_ref",
    "base_sha",
    "verdict",
    "reviewer",
    "implementer",
    "recorder",
    "independent",
    "evidence_refs",
    "findings",
    "limitations",
}
OPTIONAL_KEYS = {"supersedes_review_ids"}
ALLOWED_KEYS = REQUIRED_KEYS | OPTIONAL_KEYS
IDENTITY_KEYS = {"id", "kind", "run_ref"}
FINDING_REQUIRED_KEYS = {"id", "severity", "status", "summary"}
FINDING_ALLOWED_KEYS = FINDING_REQUIRED_KEYS | {"evidence_refs"}
ACCEPTANCE_REQUIRED_KEYS = {"criterion", "command_or_input", "observed_output", "met", "environment"}
ACCEPTANCE_ALLOWED_KEYS = ACCEPTANCE_REQUIRED_KEYS | {"substitute_scope"}
FALSIFICATION_KEYS = {"expected_if_wrong", "observed"}

repo, pr_num_str, target_head, target_base_sha, target_base_ref, policy_path, reviews_path = sys.argv[1:8]
pr_num = int(pr_num_str)
target_head = target_head.lower()
target_base_sha = target_base_sha.lower()

def fail(state, reason, code):
    print(f"STATE={state} reason={reason}")
    sys.exit(code)

def is_hex40(val):
    return type(val) is str and bool(HEX40.fullmatch(val))

def parse_rfc3339(val):
    if type(val) is not str:
        return None
    s = val.strip()
    if not s:
        return None
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        dt = datetime.datetime.fromisoformat(s)
    except ValueError:
        return None
    if dt.tzinfo is None:
        return None
    return dt.astimezone(datetime.timezone.utc)

def valid_evidence_refs(refs):
    if type(refs) is not list or len(refs) == 0:
        return False
    for ref in refs:
        if type(ref) is not str or not ref.strip():
            return False
        parsed = urllib.parse.urlparse(ref.strip())
        if parsed.scheme != "https" or not parsed.hostname or parsed.username is not None or parsed.password is not None:
            return False
    return True

def non_empty_strings(vals):
    if type(vals) is not list or len(vals) == 0:
        return False
    return all(type(v) is str and bool(v.strip()) for v in vals)

def reject_duplicate_pairs(pairs):
    obj = {}
    seen = set()
    for key, value in pairs:
        if type(key) is not str:
            raise ValueError("non-string JSON key")
        if any(ord(ch) > 127 for ch in key):
            raise ValueError("non-ASCII JSON key")
        folded = key.lower()
        if folded in seen:
            raise ValueError("duplicate JSON key")
        seen.add(folded)
        obj[key] = value
    return obj

def load_json_strict(text):
    stripped = text.strip()
    if not stripped:
        raise ValueError("empty JSON")
    decoder = json.JSONDecoder(object_pairs_hook=reject_duplicate_pairs)
    obj, end = decoder.raw_decode(stripped)
    if stripped[end:].strip() != "":
        raise ValueError("trailing JSON")
    return obj

# Load and validate policy (JSON from config/independent-review-gate.v1.json)
try:
    with open(policy_path, "r", encoding="utf-8") as f:
        policy_cfg = load_json_strict(f.read())
except Exception:
    fail("UNOBSERVABLE", "review_policy_invalid", 1)

if not isinstance(policy_cfg, dict):
    fail("UNOBSERVABLE", "review_policy_invalid", 1)

bound_repo = policy_cfg.get("repo") or policy_cfg.get("repository")
if isinstance(bound_repo, str) and bound_repo.strip() and bound_repo.strip().lower() != repo.lower():
    fail("UNOBSERVABLE", "review_policy_invalid", 1)

schema_v = policy_cfg.get("schema_version")
policy_val = policy_cfg.get("policy")
if type(schema_v) is not str or schema_v.strip() != "independent-review-gate/v1":
    fail("UNOBSERVABLE", "review_policy_invalid", 1)
if type(policy_val) is not str or policy_val.strip().lower() != "required_or_recorded_independent":
    fail("UNOBSERVABLE", "review_policy_invalid", 1)

rec_cfg = policy_cfg.get("recorded_review") if isinstance(policy_cfg.get("recorded_review"), dict) else policy_cfg
allowed_recorders_raw = rec_cfg.get("allowed_recorders")
allowed_branches_raw = rec_cfg.get("allowed_base_branches")
if not non_empty_strings(allowed_recorders_raw) or not non_empty_strings(allowed_branches_raw):
    fail("UNOBSERVABLE", "review_policy_invalid", 1)

allowed_recorders = set()
for r in allowed_recorders_raw:
    login = r.strip()
    if not GH_LOGIN.fullmatch(login):
        fail("UNOBSERVABLE", "review_policy_invalid", 1)
    allowed_recorders.add(login.lower())

allowed_branches = {b.strip() for b in allowed_branches_raw}
if target_base_ref.strip() not in allowed_branches:
    fail("UNOBSERVABLE", "review_required_but_absent", 1)

# Load and flatten paginated PR reviews
try:
    with open(reviews_path, "r", encoding="utf-8") as f:
        raw_reviews = json.loads(f.read())
except Exception:
    fail("UNOBSERVABLE", "review_evidence_unavailable", 1)

reviews = []
if type(raw_reviews) is list:
    if len(raw_reviews) > 0 and all(type(elem) is list for elem in raw_reviews):
        for page in raw_reviews:
            reviews.extend(page)
    else:
        reviews = raw_reviews
else:
    fail("UNOBSERVABLE", "review_evidence_unavailable", 1)

# Validate IDs & submitted_at on relevant reviews and sort stably
ordered = []
seen_ids = set()
for idx, rev in enumerate(reviews):
    if not isinstance(rev, dict):
        fail("UNOBSERVABLE", "review_evidence_unavailable", 1)
    state = (rev.get("state") or "").strip().upper() if type(rev.get("state")) is str else ""
    body = rev.get("body") if type(rev.get("body")) is str else ""
    relevant = state in ("APPROVED", "CHANGES_REQUESTED", "DISMISSED") or body.strip().startswith(MARKER)
    if not relevant:
        ordered.append((False, None, 0, idx, rev))
        continue
    rev_id = rev.get("id")
    if type(rev_id) is not int or rev_id <= 0 or rev_id in seen_ids:
        fail("UNOBSERVABLE", "review_evidence_unavailable", 1)
    seen_ids.add(rev_id)
    submitted_at = parse_rfc3339(rev.get("submitted_at"))
    if submitted_at is None:
        fail("UNOBSERVABLE", "review_evidence_unavailable", 1)
    ordered.append((True, submitted_at, rev_id, idx, rev))

ordered.sort(key=lambda t: (0 if t[0] else 1, t[1] or datetime.datetime.min.replace(tzinfo=datetime.timezone.utc), t[2], t[3]))
sorted_reviews = [t[4] for t in ordered]

# Check active CHANGES_REQUESTED reviews (latest state per lowercase login)
latest_state_by_login = {}
for rev in sorted_reviews:
    state = (rev.get("state") or "").strip().upper() if type(rev.get("state")) is str else ""
    if state not in ("APPROVED", "CHANGES_REQUESTED", "DISMISSED"):
        continue
    user = rev.get("user")
    login = user.get("login", "").strip().lower() if isinstance(user, dict) and type(user.get("login")) is str else ""
    if not login:
        if state == "CHANGES_REQUESTED":
            fail("CHANGES_REQUIRED", "review_changes_requested", 3)
        continue
    latest_state_by_login[login] = state

for st in latest_state_by_login.values():
    if st == "CHANGES_REQUESTED":
        fail("CHANGES_REQUIRED", "review_changes_requested", 3)

def decode_receipt(body):
    trimmed = body.strip()
    if not trimmed.startswith(MARKER):
        return None, False, None
    raw_json = trimmed[len(MARKER):].strip()
    if not raw_json:
        return None, True, "empty_receipt"
    try:
        obj = load_json_strict(raw_json)
    except Exception:
        return None, True, "invalid_json"
    if type(obj) is not dict:
        return None, True, "not_object"
    keys = set(obj.keys())
    if not REQUIRED_KEYS.issubset(keys) or not keys.issubset(ALLOWED_KEYS):
        return None, True, "invalid_keys"
    return obj, True, None

def validate_identity(ident):
    if type(ident) is not dict or set(ident.keys()) != IDENTITY_KEYS:
        return False
    if type(ident["id"]) is not str or not ident["id"].strip():
        return False
    if ident["kind"] not in ("human", "ai"):
        return False
    if type(ident["run_ref"]) is not str or not ident["run_ref"].strip():
        return False
    return True

def validate_receipt_history(receipt, recorder_login):
    if receipt["schema_version"] != SCHEMA_VERSION:
        return "unsupported_schema"
    if type(receipt["repository"]) is not str or receipt["repository"].strip().lower() != repo.lower():
        return "repo_mismatch"
    if type(receipt["pull_request"]) is not int or receipt["pull_request"] != pr_num:
        return "pr_mismatch"
    if not is_hex40(receipt["head_sha"].strip() if type(receipt["head_sha"]) is str else None):
        return "invalid_head_sha"
    if not is_hex40(receipt["base_sha"].strip() if type(receipt["base_sha"]) is str else None):
        return "invalid_base_sha"
    if type(receipt["base_ref"]) is not str or not receipt["base_ref"].strip():
        return "invalid_base_ref"
    if type(receipt["recorder"]) is not str or receipt["recorder"].strip().lower() != recorder_login.lower():
        return "recorder_mismatch"
    if recorder_login.lower() not in allowed_recorders:
        return "recorder_untrusted"
    if type(receipt["independent"]) is not bool or receipt["independent"] is not True:
        return "not_independent"
    if not validate_identity(receipt["reviewer"]) or not validate_identity(receipt["implementer"]):
        return "invalid_identity"
    if receipt["reviewer"]["id"].strip().lower() == receipt["implementer"]["id"].strip().lower():
        return "same_actor_id"
    if receipt["reviewer"]["run_ref"].strip().lower() == receipt["implementer"]["run_ref"].strip().lower():
        return "same_run_ref"
    if receipt["verdict"] not in ("GO", "BLOCKED"):
        return "invalid_verdict"
    if not valid_evidence_refs(receipt["evidence_refs"]):
        return "invalid_evidence_refs"
    if not non_empty_strings(receipt["limitations"]):
        return "invalid_limitations"
    findings = receipt["findings"]
    if type(findings) is not list:
        return "invalid_findings"
    seen_fids = set()
    has_open_blocking = False
    for f in findings:
        if type(f) is not dict:
            return "invalid_finding"
        fkeys = set(f.keys())
        if not FINDING_REQUIRED_KEYS.issubset(fkeys) or not fkeys.issubset(FINDING_ALLOWED_KEYS):
            return "invalid_finding_keys"
        if type(f["id"]) is not str or not f["id"].strip():
            return "invalid_finding_id"
        fid = f["id"].strip()
        if fid in seen_fids:
            return "duplicate_finding_id"
        seen_fids.add(fid)
        if type(f["summary"]) is not str or not f["summary"].strip():
            return "invalid_finding_summary"
        if f["severity"] not in ("blocking", "non_blocking"):
            return "invalid_finding_severity"
        if f["status"] not in ("open", "resolved"):
            return "invalid_finding_status"
        if f["status"] == "resolved":
            if not valid_evidence_refs(f.get("evidence_refs")):
                return "resolved_missing_evidence"
        if f["severity"] == "blocking" and f["status"] == "open":
            has_open_blocking = True
    if receipt["verdict"] == "GO" and has_open_blocking:
        return "go_with_open_blocking"
    if receipt["verdict"] == "BLOCKED" and not has_open_blocking:
        return "blocked_without_open_finding"
    if "supersedes_review_ids" in receipt and receipt["supersedes_review_ids"] is not None:
        sup = receipt["supersedes_review_ids"]
        if type(sup) is not list:
            return "invalid_supersedes"
        seen_sup = set()
        for sid in sup:
            if type(sid) is not int or sid <= 0 or sid in seen_sup:
                return "invalid_supersedes_id"
            seen_sup.add(sid)
    return None

unresolved_malformed = {}
unresolved_findings = set()
latest = None
stale = False

for rev in sorted_reviews:
    body = rev.get("body") if type(rev.get("body")) is str else ""
    receipt, marked, decode_err = decode_receipt(body)
    if not marked:
        continue
    user = rev.get("user")
    login = user.get("login", "").strip() if isinstance(user, dict) and type(user.get("login")) is str else ""
    login_key = login.lower()
    if login_key not in allowed_recorders:
        continue
    rev_id = rev.get("id")
    if type(rev_id) is not int or rev_id <= 0:
        unresolved_malformed[0] = login_key
        latest = ("UNOBSERVABLE", "recorded_review_invalid", None)
        continue
    state = (rev.get("state") or "").strip().upper() if type(rev.get("state")) is str else ""
    commit_id = (rev.get("commit_id") or "").strip().lower() if type(rev.get("commit_id")) is str else ""
    hist_err = validate_receipt_history(receipt, login) if decode_err is None else decode_err
    if state != "COMMENTED" or hist_err is not None or commit_id != receipt["head_sha"].strip().lower():
        unresolved_malformed[rev_id] = login_key
        latest = ("UNOBSERVABLE", "recorded_review_invalid", None)
        continue

    current = (
        receipt["head_sha"].strip().lower() == target_head
        and receipt["base_sha"].strip().lower() == target_base_sha
        and receipt["base_ref"].strip() == target_base_ref.strip()
    )
    if not current:
        stale = True

    staged_malformed = dict(unresolved_malformed)
    staged_findings = set(unresolved_findings)

    sup_ids = receipt.get("supersedes_review_ids") or []
    invalid_op = False
    for sid in sup_ids:
        owner = staged_malformed.get(sid)
        if owner is None or owner != login_key:
            invalid_op = True
            break
    if invalid_op:
        unresolved_malformed[rev_id] = login_key
        latest = ("UNOBSERVABLE", "recorded_review_invalid", None)
        continue
    for sid in sup_ids:
        staged_malformed.pop(sid, None)

    reviewer_id_key = receipt["reviewer"]["id"].strip().lower()
    for f in receipt["findings"]:
        if f["severity"] != "blocking":
            continue
        fkey = (login_key, reviewer_id_key, f["id"].strip())
        if f["status"] == "open":
            staged_findings.add(fkey)
        elif f["status"] == "resolved":
            if fkey not in staged_findings:
                unresolved_malformed[rev_id] = login_key
                latest = ("UNOBSERVABLE", "recorded_review_invalid", None)
                invalid_op = True
                break
            staged_findings.remove(fkey)
    if invalid_op:
        continue

    unresolved_malformed = staged_malformed
    unresolved_findings = staged_findings

    if receipt["verdict"] == "BLOCKED":
        if current:
            latest = ("CHANGES_REQUIRED", "recorded_review_blocked", None)
        continue
    if current:
        latest = ("APPROVED", None, (rev_id, login, receipt["reviewer"]["id"].strip()))

if unresolved_malformed:
    fail("UNOBSERVABLE", "recorded_review_invalid", 1)
if unresolved_findings:
    fail("CHANGES_REQUIRED", "recorded_review_blocked", 3)
if latest is not None and latest[0] == "CHANGES_REQUIRED":
    fail("CHANGES_REQUIRED", latest[1], 3)
if latest is not None and latest[0] == "APPROVED":
    rev_id, login, rid = latest[2]
    print(f"STATE=APPROVED review_id={rev_id} recorder={login} reviewer_id={rid} head={target_head} base={target_base_sha}")
    sys.exit(0)
if stale:
    fail("UNOBSERVABLE", "recorded_review_stale", 1)
fail("UNOBSERVABLE", "review_required_but_absent", 1)
PY
)"
  rc=$?
  set -e
  printf '%s\n' "$result"
  exit "$rc"
}

if [ $# -lt 1 ]; then
  usage
fi

SUBCMD="$1"
shift
case "$SUBCMD" in
  request)
    cmd_request "$@"
    ;;
  status)
    cmd_status "$@"
    ;;
  verify)
    cmd_verify "$@"
    ;;
  -h|--help)
    usage
    ;;
  *)
    echo "error: first argument must be 'request', 'status', or 'verify'" >&2
    usage
    ;;
esac
