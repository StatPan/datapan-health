#!/usr/bin/env bash
set -euo pipefail

# Canonical Review Gate CLI (request / verify split)
# Contract:
#   - request: send only (never a verdict).
#       exit 0 = sent (stdout: single line "REQUEST_SENT request_id=... repo=... pr=... head=...")
#       exit 1 = unobservable (herdr missing / target missing / send failure)
#       exit 2 = usage error
#     (No other exit codes; internal failure codes appear only on stderr.
#      Combined stdout+stderr must contain zero verdict words.)
#   - verify: verdict check only (reads exact full-line ASTRA_VERDICT marker
#     bound to remote actual PR HEAD and within TTL).
#       exit 0 = confirmed
#       exit 1 = unobservable (missing / expired / head mismatch / request_id mismatch / fetch error)
#       exit 2 = usage error
#       exit 3 = not confirmed
#
# Direct Astra model invocation is unavailable; never invoke Astra directly or
# add new credentials here.

DEFAULT_TARGET="product-main"
DEFAULT_MAX_AGE_HOURS="72"

TMP_COMMENTS=""
cleanup() {
  if [ -n "$TMP_COMMENTS" ] && [ -f "$TMP_COMMENTS" ]; then
    rm -f "$TMP_COMMENTS"
  fi
}
trap cleanup EXIT

usage() {
  cat <<'EOF' >&2
Usage:
  scripts/request-astra-review.sh request --pr <num-or-branch> --scope <text> --acceptance <text> [--repo OWNER/REPO] [--head <40-hex>] [--target AGENT] [--dry-run]
  scripts/request-astra-review.sh request <pr-or-branch> <scope> <acceptance>
  scripts/request-astra-review.sh verify --pr <num> [--repo OWNER/REPO] [--head <40-hex>] [--request-id <id>] [--max-age-hours <int>] [--now <rfc3339>] [--comments-file <path>]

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
    echo "error: ${flag} value cannot be empty or start with '-'" >&2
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

is_valid_repo() {
  [[ "$1" =~ ^[A-Za-z0-9._-]+/[A-Za-z0-9._-]+$ ]]
}

is_valid_target() {
  [[ "$1" =~ ^[A-Za-z0-9._:-]{1,64}$ ]]
}

is_valid_request_pr() {
  [[ "$1" =~ ^[A-Za-z0-9._/-]{1,128}$ ]] && [[ "$1" != *".."* ]]
}

is_valid_verify_pr() {
  [[ "$1" =~ ^[0-9]+$ ]]
}

is_valid_request_id() {
  [[ "$1" =~ ^[A-Za-z0-9._:-]{1,128}$ ]]
}

is_positive_int() {
  [[ "$1" =~ ^[1-9][0-9]*$ ]]
}

is_valid_rfc3339() {
  python3 -c '
import datetime, sys
s = sys.argv[1]
if not s:
    sys.exit(1)
norm = s[:-1] + "+00:00" if s.endswith("Z") else s
try:
    dt = datetime.datetime.fromisoformat(norm)
except ValueError:
    sys.exit(1)
if dt.tzinfo is None:
    sys.exit(1)
' "$1" >/dev/null 2>&1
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
  local used_positional=0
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
  if ! is_valid_target "$target"; then
    echo "error: invalid --target format" >&2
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

  local head_clean
  head_clean="$(printf '%s' "$head_sha" | tr '[:upper:]' '[:lower:]')"

  local request_id scope_escaped acceptance_escaped prompt
  request_id="$(generate_request_id)"
  if ! is_valid_request_id "$request_id"; then
    echo "error: generated invalid request_id" >&2
    exit 1
  fi
  scope_escaped="$(escape_quoted "$scope_clean")"
  acceptance_escaped="$(escape_quoted "$acceptance_clean")"
  prompt="[ASTRA-REVIEW] request_id=${request_id} repo=${repo} pr=${pr_or_branch} head=${head_clean} 범위=\"${scope_escaped}\" 수용시험=\"${acceptance_escaped}\" 회신형식=\"ASTRA_VERDICT request_id=${request_id} head=${head_clean} 판정=확인됨|확인 안 됨\""

  if [ "$dry_run" -eq 1 ]; then
    # Preview only: zero verdict words across combined stdout+stderr, never usable as a merge gate.
    printf 'DRY_RUN request_id=%s repo=%s pr=%s head=%s\n' "$request_id" "$repo" "$pr_or_branch" "$head_clean"
    exit 0
  fi

  if ! command -v herdr >/dev/null 2>&1; then
    echo "error: herdr CLI not found in PATH (internal_code=127)" >&2
    exit 1
  fi

  local rc
  if herdr agent prompt "$target" "$prompt" >/dev/null 2>&1; then
    # Strict single-line stdout with zero verdict words.
    printf 'REQUEST_SENT request_id=%s repo=%s pr=%s head=%s\n' "$request_id" "$repo" "$pr_or_branch" "$head_clean"
    exit 0
  else
    rc=$?
    # Do NOT echo raw herdr output; it may contain verdict words.
    echo "error: herdr send failed target=${target} pr=${pr_or_branch} request_id=${request_id} internal_code=${rc}" >&2
    exit 1
  fi
}

cmd_verify() {
  local repo=""
  local pr_num=""
  local head_sha=""
  local request_id=""
  local comments_file=""
  local max_age_hours="$DEFAULT_MAX_AGE_HOURS"
  local now_iso=""
  local used_head_flag=0
  local used_request_id_flag=0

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
        used_head_flag=1
        shift 2
        ;;
      --request-id)
        require_flag_value "$1" "$#" "${2-}"
        request_id="$2"
        used_request_id_flag=1
        shift 2
        ;;
      --comments-file)
        require_flag_value "$1" "$#" "${2-}"
        comments_file="$2"
        shift 2
        ;;
      --max-age-hours)
        require_flag_value "$1" "$#" "${2-}"
        max_age_hours="$2"
        shift 2
        ;;
      --now)
        require_flag_value "$1" "$#" "${2-}"
        now_iso="$2"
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
  if ! is_valid_verify_pr "$pr_num"; then
    echo "error: verify requires numeric --pr" >&2
    usage
  fi
  if [ "$used_head_flag" -eq 1 ] && ! is_hex40 "$head_sha"; then
    echo "error: --head must be a 40-character hex commit SHA" >&2
    usage
  fi
  if [ "$used_request_id_flag" -eq 1 ] && ! is_valid_request_id "$request_id"; then
    echo "error: invalid --request-id format" >&2
    usage
  fi
  if ! is_positive_int "$max_age_hours"; then
    echo "error: --max-age-hours must be a positive integer" >&2
    usage
  fi
  if [ -n "$now_iso" ] && ! is_valid_rfc3339 "$now_iso"; then
    echo "error: --now must be a timezone-aware RFC3339 timestamp" >&2
    usage
  fi

  local caller_head=""
  if [ "$used_head_flag" -eq 1 ]; then
    caller_head="$(printf '%s' "$head_sha" | tr '[:upper:]' '[:lower:]')"
  fi

  local target_head=""
  TMP_COMMENTS="$(mktemp)"

  if [ -n "$comments_file" ]; then
    if [ ! -f "$comments_file" ]; then
      echo "UNOBSERVABLE"
      echo "error: comments file not found" >&2
      exit 1
    fi
    cp "$comments_file" "$TMP_COMMENTS"
    if [ -n "$caller_head" ]; then
      target_head="$caller_head"
    else
      target_head="$(git rev-parse HEAD 2>/dev/null || true)"
      if ! is_hex40 "$target_head"; then
        echo "UNOBSERVABLE"
        echo "error: unable to determine target head commit SHA" >&2
        exit 1
      fi
      target_head="$(printf '%s' "$target_head" | tr '[:upper:]' '[:lower:]')"
    fi
  else
    if ! command -v gh >/dev/null 2>&1; then
      echo "UNOBSERVABLE"
      echo "error: gh CLI not found in PATH" >&2
      exit 1
    fi

    # Always query the remote actual PR head SHA in live mode.
    local remote_head=""
    if ! remote_head="$(gh api "repos/${repo}/pulls/${pr_num}" --jq '.head.sha' 2>/dev/null)"; then
      echo "UNOBSERVABLE"
      echo "error: failed to fetch remote PR head for ${repo}#${pr_num}" >&2
      exit 1
    fi
    remote_head="$(printf '%s' "$remote_head" | tr -d '\r\n ' | tr '[:upper:]' '[:lower:]')"
    if ! is_hex40 "$remote_head"; then
      echo "UNOBSERVABLE"
      echo "error: remote PR head for ${repo}#${pr_num} is not a valid 40-hex SHA" >&2
      exit 1
    fi
    if [ -n "$caller_head" ] && [ "$caller_head" != "$remote_head" ]; then
      echo "UNOBSERVABLE"
      echo "error: caller --head does not match remote PR head for ${repo}#${pr_num}" >&2
      exit 1
    fi
    target_head="$remote_head"

    if ! gh api --paginate --slurp "repos/${repo}/issues/${pr_num}/comments" >"$TMP_COMMENTS" 2>/dev/null; then
      echo "UNOBSERVABLE"
      echo "error: failed to fetch PR comments for ${repo}#${pr_num}" >&2
      exit 1
    fi
  fi

  local result rc
  set +e
  result="$(python3 - "$target_head" "$request_id" "$max_age_hours" "$now_iso" "$TMP_COMMENTS" <<'PY'
import datetime, json, re, sys

target_head = sys.argv[1].lower()
target_req = sys.argv[2]
max_age_hours = int(sys.argv[3])
now_arg = sys.argv[4]
comments_path = sys.argv[5]

if now_arg:
    now_norm = now_arg[:-1] + "+00:00" if now_arg.endswith("Z") else now_arg
    now = datetime.datetime.fromisoformat(now_norm).astimezone(datetime.timezone.utc)
else:
    now = datetime.datetime.now(datetime.timezone.utc)

earliest = now - datetime.timedelta(hours=max_age_hours)
latest_allowed = now + datetime.timedelta(minutes=5)

with open(comments_path, "r", encoding="utf-8") as f:
    raw = f.read()
try:
    parsed = json.loads(raw)
except Exception:
    print("UNOBSERVABLE")
    sys.exit(1)

items = []
if isinstance(parsed, dict):
    items = [parsed]
elif isinstance(parsed, list):
    for elem in parsed:
        if isinstance(elem, list):
            items.extend(elem)
        else:
            items.append(elem)
else:
    print("UNOBSERVABLE")
    sys.exit(1)

def parse_ts(comment):
    ts_str = comment.get("created_at") or comment.get("updated_at")
    if not isinstance(ts_str, str) or not ts_str.strip():
        return None
    s = ts_str.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    try:
        dt = datetime.datetime.fromisoformat(s)
    except ValueError:
        return None
    if dt.tzinfo is None:
        return None
    return dt.astimezone(datetime.timezone.utc)

line_re = re.compile(
    r"ASTRA_VERDICT request_id=([A-Za-z0-9._:-]{1,128}) head=([0-9a-fA-F]{40}) 판정=(확인됨|확인 안 됨)"
)

matches = []
order_idx = 0
for item in items:
    if not isinstance(item, dict):
        continue
    body = item.get("body")
    if not isinstance(body, str):
        continue
    ts = parse_ts(item)
    for line in body.splitlines():
        order_idx += 1
        m = line_re.fullmatch(line.strip())
        if not m:
            continue
        rid, h, v = m.group(1), m.group(2).lower(), m.group(3)
        if h != target_head:
            continue
        if target_req and rid != target_req:
            continue
        if ts is None or ts < earliest or ts > latest_allowed:
            continue
        matches.append((ts, order_idx, rid, h, v))

if not matches:
    print("UNOBSERVABLE")
    sys.exit(1)

matches.sort(key=lambda x: (x[0], x[1]))
_, _, rid, h, v = matches[-1]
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
    echo "error: first argument must be 'request' or 'verify'" >&2
    usage
    ;;
esac
