#!/usr/bin/env bash
set -euo pipefail

# Canonical Review Gate CLI (request / verify split)
# Contract:
#   - request: send only (never a verdict).
#       exit 0 = sent (stdout: single line "REQUEST_SENT request_id=... repo=... pr=... head=...")
#       exit 1 = unobservable (herdr missing / target missing / send failure)
#       exit 2 = usage error
#     (No other exit codes; internal failure codes appear only on stderr.)
#   - verify: verdict check only (reads ASTRA_VERDICT marker bound to current HEAD).
#       exit 0 = 확인됨
#       exit 1 = 관측 불가 (missing / expired / head mismatch / request_id mismatch / fetch error)
#       exit 2 = usage error
#       exit 3 = 확인 안 됨
#
# Direct Astra model invocation is unavailable; never invoke Astra directly or
# add new credentials here.

DEFAULT_TARGET="product-main"

usage() {
  cat <<'EOF' >&2
Usage:
  scripts/request-astra-review.sh request --pr <num-or-branch> --scope <text> --acceptance <text> [--repo OWNER/REPO] [--head <40-hex>] [--target AGENT] [--dry-run]
  scripts/request-astra-review.sh request <pr-or-branch> <scope> <acceptance>
  scripts/request-astra-review.sh verify --pr <num> [--repo OWNER/REPO] [--head <40-hex>] [--request-id <id>] [--comments-file <path>]

Exit codes:
  request: 0=sent (not a verdict), 1=unobservable, 2=usage error
  verify:  0=confirmed, 1=unobservable, 2=usage error, 3=not confirmed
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
  if [ -z "$next_val" ] || [[ "$next_val" == -* ]]; then
    echo "error: ${flag} value cannot be empty or another flag: ${next_val}" >&2
    usage
  fi
}

trim_ws() {
  python3 -c 'import sys; print(" ".join(sys.argv[1].split()), end="")' "$1"
}

escape_quoted() {
  python3 -c 'import sys; s = " ".join(sys.argv[1].split()); print(s.replace("\\", "\\\\").replace("\"", "\\\""), end="")' "$1"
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

generate_request_id() {
  python3 -c 'import datetime, secrets; ts = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ"); print("astra-review-" + ts + "-" + secrets.token_hex(4), end="")'
}

cmd_request() {
  local repo=""
  local target="$DEFAULT_TARGET"
  local pr_or_branch=""
  local head_sha=""
  local scope=""
  local acceptance=""
  local dry_run=0
  local used_pr_flag=0
  local used_scope_flag=0
  local used_acceptance_flag=0
  local -a positional=()

  while [ $# -gt 0 ]; do
    case "$1" in
      --repo)
        require_flag_value "$1" "$#" "${2-}"
        repo="$2"
        shift 2
        ;;
      --target)
        require_flag_value "$1" "$#" "${2-}"
        target="$2"
        shift 2
        ;;
      --pr)
        require_flag_value "$1" "$#" "${2-}"
        pr_or_branch="$2"
        used_pr_flag=1
        shift 2
        ;;
      --head)
        require_flag_value "$1" "$#" "${2-}"
        head_sha="$2"
        shift 2
        ;;
      --scope)
        require_flag_value "$1" "$#" "${2-}"
        scope="$2"
        used_scope_flag=1
        shift 2
        ;;
      --acceptance)
        require_flag_value "$1" "$#" "${2-}"
        acceptance="$2"
        used_acceptance_flag=1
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
        echo "error: unknown flag: $1" >&2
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
    pr_or_branch="${positional[0]}"
    scope="${positional[1]}"
    acceptance="${positional[2]}"
  fi

  if [ -z "$repo" ]; then
    repo="$(detect_repo)"
  fi
  if [ -z "$(trim_ws "$pr_or_branch")" ] && [ "$used_pr_flag" -eq 0 ]; then
    pr_or_branch="$(git rev-parse --abbrev-ref HEAD 2>/dev/null || true)"
  fi
  if [ -z "$head_sha" ]; then
    head_sha="$(git rev-parse HEAD 2>/dev/null || true)"
  fi

  local repo_clean target_clean pr_clean head_clean scope_clean acceptance_clean
  repo_clean="$(trim_ws "$repo")"
  target_clean="$(trim_ws "$target")"
  pr_clean="$(trim_ws "$pr_or_branch")"
  head_clean="$(trim_ws "$head_sha" | tr '[:upper:]' '[:lower:]')"
  scope_clean="$(trim_ws "$scope")"
  acceptance_clean="$(trim_ws "$acceptance")"

  if [ -z "$repo_clean" ] || [ -z "$target_clean" ] || [ -z "$pr_clean" ] || [ -z "$scope_clean" ] || [ -z "$acceptance_clean" ]; then
    echo "error: repo, target, pr/branch, scope, and acceptance summary must be non-empty" >&2
    usage
  fi
  if ! is_hex40 "$head_clean"; then
    echo "error: head must be a 40-character hex commit SHA: ${head_clean}" >&2
    usage
  fi

  local request_id scope_escaped acceptance_escaped prompt
  request_id="$(generate_request_id)"
  scope_escaped="$(escape_quoted "$scope_clean")"
  acceptance_escaped="$(escape_quoted "$acceptance_clean")"
  prompt="[ASTRA-REVIEW] request_id=${request_id} repo=${repo_clean} pr=${pr_clean} head=${head_clean} 범위=\"${scope_escaped}\" 수용시험=\"${acceptance_escaped}\" 회신형식=\"ASTRA_VERDICT request_id=${request_id} head=${head_clean} 판정=확인됨|확인 안 됨\""

  if [ "$dry_run" -eq 1 ]; then
    # Preview only: zero verdict words on stdout, never usable as a merge gate.
    printf 'DRY_RUN request_id=%s repo=%s pr=%s head=%s\n' "$request_id" "$repo_clean" "$pr_clean" "$head_clean"
    exit 0
  fi

  if ! command -v herdr >/dev/null 2>&1; then
    echo "error: herdr CLI not found in PATH (internal_code=127)" >&2
    exit 1
  fi

  local output rc
  if output="$(herdr agent prompt "$target_clean" "$prompt" 2>&1)"; then
    # Strict single-line stdout with zero verdict words.
    printf 'REQUEST_SENT request_id=%s repo=%s pr=%s head=%s\n' "$request_id" "$repo_clean" "$pr_clean" "$head_clean"
    exit 0
  else
    rc=$?
    echo "error: herdr send failed target=${target_clean} pr=${pr_clean} request_id=${request_id} internal_code=${rc}" >&2
    if [ -n "$output" ]; then
      printf '%s\n' "$output" >&2
    fi
    exit 1
  fi
}

cmd_verify() {
  local repo=""
  local pr_num=""
  local head_sha=""
  local request_id=""
  local comments_file=""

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
      --head)
        require_flag_value "$1" "$#" "${2-}"
        head_sha="$2"
        shift 2
        ;;
      --request-id)
        require_flag_value "$1" "$#" "${2-}"
        request_id="$2"
        shift 2
        ;;
      --comments-file)
        require_flag_value "$1" "$#" "${2-}"
        comments_file="$2"
        shift 2
        ;;
      -h|--help)
        usage
        ;;
      *)
        echo "error: unknown argument for verify: $1" >&2
        usage
        ;;
    esac
  done

  if [ -z "$repo" ]; then
    repo="$(detect_repo)"
  fi
  if [ -z "$head_sha" ]; then
    head_sha="$(git rev-parse HEAD 2>/dev/null || true)"
  fi

  local repo_clean pr_clean head_clean req_clean
  repo_clean="$(trim_ws "$repo")"
  pr_clean="$(trim_ws "$pr_num")"
  head_clean="$(trim_ws "$head_sha" | tr '[:upper:]' '[:lower:]')"
  req_clean="$(trim_ws "$request_id")"

  if [ -z "$repo_clean" ] || ! [[ "$pr_clean" =~ ^[0-9]+$ ]]; then
    echo "error: verify requires numeric --pr and non-empty --repo" >&2
    usage
  fi
  if ! is_hex40 "$head_clean"; then
    echo "error: head must be a 40-character hex commit SHA: ${head_clean}" >&2
    usage
  fi

  local raw_comments=""
  if [ -n "$comments_file" ]; then
    if [ ! -f "$comments_file" ]; then
      echo "error: comments file not found: ${comments_file}" >&2
      exit 1
    fi
    raw_comments="$(cat "$comments_file")"
  else
    if ! command -v gh >/dev/null 2>&1; then
      echo "error: gh CLI not found in PATH" >&2
      exit 1
    fi
    if ! raw_comments="$(gh api --paginate "repos/${repo_clean}/issues/${pr_clean}/comments" 2>&1)"; then
      echo "error: failed to fetch PR comments for ${repo_clean}#${pr_clean}" >&2
      printf '%s\n' "$raw_comments" >&2
      exit 1
    fi
  fi

  local result rc
  set +e
  result="$(python3 - "$head_clean" "$req_clean" <<'PY' "$raw_comments"
import json, re, sys

target_head = sys.argv[1].lower()
target_req = sys.argv[2]
raw = sys.argv[3]

bodies = []
stripped = raw.strip()
if stripped.startswith("[") or stripped.startswith("{"):
    try:
        parsed = json.loads(stripped)
        if isinstance(parsed, list):
            for item in parsed:
                if isinstance(item, dict) and isinstance(item.get("body"), str):
                    bodies.append(item["body"])
        elif isinstance(parsed, dict) and isinstance(parsed.get("body"), str):
            bodies.append(parsed["body"])
    except Exception:
        bodies.append(raw)
else:
    bodies.append(raw)

pattern = re.compile(
    r"ASTRA_VERDICT\s+request_id=([^\s]+)\s+head=([0-9a-fA-F]{40})\s+판정=(확인됨|확인 안 됨)"
)

latest = None
for body in bodies:
    for m in pattern.finditer(body):
        rid, h, v = m.group(1), m.group(2).lower(), m.group(3)
        if h != target_head:
            continue
        if target_req and rid != target_req:
            continue
        latest = (rid, h, v)

if latest is None:
    print("UNOBSERVABLE")
    sys.exit(1)

rid, h, v = latest
if v == "확인됨":
    print(f"VERDICT=확인됨 request_id={rid} head={h}")
    sys.exit(0)
else:
    print(f"VERDICT=확인 안 됨 request_id={rid} head={h}")
    sys.exit(3)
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
  verify)
    cmd_verify "$@"
    ;;
  -h|--help)
    usage
    ;;
  *)
    echo "error: first argument must be 'request' or 'verify': ${SUBCMD}" >&2
    usage
    ;;
esac
