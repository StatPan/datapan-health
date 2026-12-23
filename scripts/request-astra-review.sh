#!/usr/bin/env bash
set -euo pipefail

# Canonical Independent Review Gate CLI (gira:independent-review/v1)
# Subcommands:
#   - request: launch an isolated local reviewer process via `gira run start --role reviewer`.
#       exit 0 = launched/preview (stdout: single line "REQUEST_SENT ..." or "DRY_RUN ...", never approval)
#       exit 1 = unobservable (gira missing / launch failure; internal code on stderr only)
#       exit 2 = usage error
#     (Combined stdout+stderr of `request` and `usage` contain zero legacy verdict words.)
#   - status: inspect local reviewer run state via `gira run status --json`.
#       completed -> STATE=RESULT_RECEIVED (explicitly NOT approval)
#       running   -> STATE=IN_REVIEW
#       missing/failed -> STATE=UNOBSERVABLE (exit 1)
#   - verify: validate GitHub PR reviews (COMMENTED) containing `<!-- gira:independent-review/v1 -->`
#     against immutable base-commit policy `config/independent-review-gate.v1.json` and remote PR
#     head/base (receipt schema parity with gira finish_review_policy.go).
#     Second line of defense alongside gira's engine-level base-tip check: rejects any PR where
#     `pr.base.sha != live git/ref/heads/<base_ref>` unconditionally (`base_sha_stale`).
#     Independence model:
#       - Separation is tracked by agent/process execution unit (`reviewer.id`/`run_ref` distinct
#         from `implementer.id`/`run_ref`), NOT by separate GitHub accounts.
#       - `allowed_recorders` is a hygiene check, not proof of independence.
#       - Evidence must reflect actual execution (command, input, observed output, verdict) plus
#         a falsification check ("what would be visible if wrong" and what was observed), with
#         any substitute/mock conditions disclosed in `limitations`.
#       exit 0 = STATE=APPROVED ...
#       exit 1 = STATE=UNOBSERVABLE reason=...
#       exit 2 = usage error
#       exit 3 = STATE=CHANGES_REQUIRED reason=...
#   - merge: re-run live `verify` immediately before merge, then merge pinned to verified head SHA.

TMP_FILES=()
cleanup() {
  local f
  for f in "${TMP_FILES[@]-}"; do
    if [ -n "$f" ] && [ -f "$f" ]; then
      rm -f "$f"
    fi
  done
}
trap cleanup EXIT

make_tmp() {
  local f
  f="$(mktemp)"
  TMP_FILES+=("$f")
  printf '%s' "$f"
}

usage() {
  cat <<'EOF' >&2
Usage:
  scripts/request-astra-review.sh request --pr <num-or-branch> --scope <text> --acceptance <text> [--ticket <num>] [--repo OWNER/REPO] [--head <40-hex>] [--request-id <id>] [--state-root <path>] [--workdir <path>] [--dry-run]
  scripts/request-astra-review.sh request <pr-or-branch> <scope> <acceptance>
  scripts/request-astra-review.sh status --run-id <id> [--state-root <path>]
  scripts/request-astra-review.sh verify --pr <num> [--repo OWNER/REPO] [--head <40-hex>] [--base-sha <40-hex>] [--base-ref <branch>] [--reviews-file <path>] [--policy-file <path>]
  scripts/request-astra-review.sh merge --pr <num> [--repo OWNER/REPO]

Exit codes:
  request: 0=sent/preview (not approval), 1=unobservable, 2=usage error
  status:  0=observed state (completed is NOT approval), 1=unobservable, 2=usage error
  verify:  0=approved, 1=unobservable, 2=usage error, 3=changes required
  merge:   0=merged at verified head, 1=unobservable/merge failed, 2=usage error, 3=changes required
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
  if [ -z "$head_sha" ]; then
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
  if ! is_hex40 "$head_sha"; then
    echo "error: --head must be a 40-character hex commit SHA" >&2
    usage
  fi
  if [ -z "$scope_clean" ] || [ -z "$acceptance_clean" ]; then
    echo "error: --scope and --acceptance must be non-empty" >&2
    usage
  fi

  if [ -z "$ticket" ]; then
    if is_valid_positive_int "$pr_or_branch"; then
      ticket="$pr_or_branch"
    else
      echo "error: --ticket <num> is required when --pr is a branch name" >&2
      usage
    fi
  elif ! is_valid_positive_int "$ticket"; then
    echo "error: --ticket must be a positive integer" >&2
    usage
  fi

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

  local context
  context="$(printf 'Independent PR review request. repo=%s pr=%s head=%s reviewer_run_id=%s scope=%s acceptance=%s Requirements: (1) Run in a separate session/process from the implementer and record distinct reviewer.id/run_ref vs implementer.id/run_ref (account separation is not assumed). (2) Pass is strictly based on observed acceptance criteria, NOT code review reading: include acceptance_checks[] (each with criterion, command_or_input, observed_output, met:true/false, environment:live|substitute, substitute_scope when substitute), falsification (expected_if_wrong, observed), and optional separate code_notes[] (never grounds for GO). Every unmet or unevidenced criterion blocks GO. Submit a GitHub COMMENTED PR review starting with <!-- gira:independent-review/v1 --> followed by strict JSON (schema_version=gira-independent-review/v1) bound to exact head_sha, base_sha, and base_ref.' \
    "$repo" "$pr_or_branch" "$head_clean" "$request_id" "$scope_clean" "$acceptance_clean")"

  local -a cmd=(gira run start "$ticket" --repo "$repo" --role reviewer --id "$request_id" --context "$context" --apply --exec --json)
  if [ -n "$state_root" ]; then
    cmd+=(--state-root "$state_root")
  fi
  if [ -n "$workdir" ]; then
    cmd+=(--workdir "$workdir")
  fi

  local rc
  if "${cmd[@]}" >/dev/null 2>&1; then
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

  local status_tmp
  status_tmp="$(make_tmp)"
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

fetch_base_policy() {
  local repo="$1"
  local base_sha="$2"
  local out_file="$3"
  local policy_path="config/independent-review-gate.v1.json"
  local api_tmp
  api_tmp="$(make_tmp)"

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
  local reviews_file=""
  local policy_file=""
  local used_head_flag=0
  local used_base_sha_flag=0
  local used_base_ref_flag=0
  local seen_repo=0
  local seen_pr=0
  local seen_reviews_file=0
  local seen_policy_file=0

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
      --reviews-file)
        require_single_flag "$1" "$seen_reviews_file"
        require_flag_value "$1" "$#" "${2-}"
        reviews_file="$2"
        seen_reviews_file=1
        shift 2
        ;;
      --policy-file)
        require_single_flag "$1" "$seen_policy_file"
        require_flag_value "$1" "$#" "${2-}"
        policy_file="$2"
        seen_policy_file=1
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

  if [ -n "$reviews_file" ] || [ -n "$policy_file" ]; then
    if [ "${REVIEW_GATE_ALLOW_TEST_FIXTURES:-0}" != "1" ]; then
      echo "error: --reviews-file and --policy-file are test-only fixtures (set REVIEW_GATE_ALLOW_TEST_FIXTURES=1)" >&2
      exit 2
    fi
  fi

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

  local reviews_tmp policy_tmp pr_tmp
  reviews_tmp="$(make_tmp)"
  policy_tmp="$(make_tmp)"

  local target_head="" target_base_sha="" target_base_ref=""

  if [ -n "$reviews_file" ]; then
    if [ ! -f "$reviews_file" ]; then
      echo "STATE=UNOBSERVABLE reason=reviews_file_not_found"
      exit 1
    fi
    if [ -z "$policy_file" ] || [ ! -f "$policy_file" ]; then
      echo "STATE=UNOBSERVABLE reason=review_policy_not_configured"
      exit 1
    fi
    if [ -z "$caller_head" ] || [ -z "$caller_base_sha" ] || [ -z "$caller_base_ref" ]; then
      echo "STATE=UNOBSERVABLE reason=review_evidence_unavailable"
      exit 1
    fi
    cp "$reviews_file" "$reviews_tmp"
    cp "$policy_file" "$policy_tmp"
    target_head="$caller_head"
    target_base_sha="$caller_base_sha"
    target_base_ref="$caller_base_ref"
  else
    if ! command -v gh >/dev/null 2>&1; then
      echo "STATE=UNOBSERVABLE reason=gh_missing"
      exit 1
    fi

    pr_tmp="$(make_tmp)"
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
      echo "STATE=UNOBSERVABLE reason=base_sha_stale"
      exit 1
    fi

    if ! fetch_base_policy "$repo" "$target_base_sha" "$policy_tmp"; then
      echo "STATE=UNOBSERVABLE reason=review_policy_not_configured"
      exit 1
    fi

    if ! gh api --paginate --slurp "repos/${repo}/pulls/${pr_num}/reviews" >"$reviews_tmp" 2>/dev/null; then
      echo "STATE=UNOBSERVABLE reason=review_evidence_unavailable"
      exit 1
    fi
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
OPTIONAL_KEYS = {"supersedes_review_ids", "acceptance_checks", "falsification", "code_notes"}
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

# Load and validate policy (JSON from config/independent-review-gate.v1.json)
try:
    with open(policy_path, "r", encoding="utf-8") as f:
        policy_cfg = json.loads(f.read())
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
    fail("UNOBSERVABLE", "base_branch_not_allowlisted", 1)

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
    dec = json.JSONDecoder()
    try:
        obj, end_idx = dec.raw_decode(raw_json)
    except Exception:
        return None, True, "invalid_json"
    if raw_json[end_idx:].strip() != "":
        return None, True, "trailing_json"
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
    if "code_notes" in receipt and receipt["code_notes"] is not None:
        if type(receipt["code_notes"]) is not list or any(type(n) is not str or not n.strip() for n in receipt["code_notes"]):
            return "invalid_code_notes"
    return None

def validate_go_observation_evidence(receipt):
    checks = receipt.get("acceptance_checks")
    if type(checks) is not list or len(checks) == 0:
        return "go_missing_acceptance_evidence"
    any_unmet = False
    for item in checks:
        if type(item) is not dict:
            return "go_incomplete_acceptance_evidence"
        ikeys = set(item.keys())
        if not ACCEPTANCE_REQUIRED_KEYS.issubset(ikeys) or not ikeys.issubset(ACCEPTANCE_ALLOWED_KEYS):
            return "go_incomplete_acceptance_evidence"
        for field in ("criterion", "command_or_input", "observed_output"):
            if type(item.get(field)) is not str or not item[field].strip():
                return "go_incomplete_acceptance_evidence"
        if type(item.get("met")) is not bool:
            return "go_incomplete_acceptance_evidence"
        env = item.get("environment")
        if env not in ("live", "substitute"):
            return "go_incomplete_acceptance_evidence"
        if env == "substitute":
            sub_scope = item.get("substitute_scope")
            if type(sub_scope) is not str or not sub_scope.strip():
                return "go_incomplete_acceptance_evidence"
        if item["met"] is False:
            any_unmet = True
    if any_unmet:
        return "go_unmet_acceptance_criterion"

    fals = receipt.get("falsification")
    if type(fals) is not dict or set(fals.keys()) != FALSIFICATION_KEYS:
        return "go_missing_falsification"
    if type(fals.get("expected_if_wrong")) is not str or not fals["expected_if_wrong"].strip():
        return "go_missing_falsification"
    if type(fals.get("observed")) is not str or not fals["observed"].strip():
        return "go_missing_falsification"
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
        go_ev_err = validate_go_observation_evidence(receipt)
        if go_ev_err is not None:
            latest = ("CHANGES_REQUIRED", go_ev_err, None)
        else:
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

cmd_merge() {
  local repo=""
  local pr_num=""

  while [ $# -gt 0 ]; do
    case "$1" in
      --repo)
        require_flag_value "$1" "$#" "${2-}"
        repo="$2"
        shift 2
        ;;
      --pr)
        require_flag_value "$1" "$#" "${2-}"
        pr_num="$2"
        shift 2
        ;;
      -h|--help)
        usage
        ;;
      *)
        echo "error: unknown argument for merge" >&2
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
    echo "error: merge requires numeric --pr" >&2
    usage
  fi

  local ver_out ver_rc
  set +e
  ver_out="$(cmd_verify --repo "$repo" --pr "$pr_num")"
  ver_rc=$?
  set -e
  printf '%s\n' "$ver_out"
  if [ "$ver_rc" -ne 0 ]; then
    exit "$ver_rc"
  fi

  local verified_head
  verified_head="$(printf '%s' "$ver_out" | sed -n 's/^STATE=APPROVED .* head=\([0-9a-f]\{40\}\) base=.*/\1/p')"
  if ! is_hex40 "$verified_head"; then
    echo "STATE=UNOBSERVABLE reason=verified_head_unavailable"
    exit 1
  fi

  if gh pr merge "$pr_num" --repo "$repo" --squash --match-head-commit "$verified_head"; then
    exit 0
  fi
  echo "STATE=UNOBSERVABLE reason=merge_failed"
  exit 1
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
  merge)
    cmd_merge "$@"
    ;;
  -h|--help)
    usage
    ;;
  *)
    echo "error: first argument must be 'request', 'status', 'verify', or 'merge'" >&2
    usage
    ;;
esac
