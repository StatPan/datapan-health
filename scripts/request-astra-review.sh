#!/usr/bin/env bash
set -euo pipefail

# Request an Astra code review via herdr -> product-main.
# Direct Astra model invocation is unavailable in this environment; never invoke
# Astra directly or add new credentials here.
#
# Note: This script submits the review request and prints a unique REQUEST_ID.
# Verdict collection is a separate verification step against product-main's
# [Astra 리뷰 판정] reply before merge.

REPO="StatPan/datapan-health"
TARGET="product-main"
PR_OR_BRANCH=""
SCOPE=""
ACCEPTANCE=""
DRY_RUN=0
USED_PR_FLAG=0
USED_SCOPE_FLAG=0
USED_ACCEPTANCE_FLAG=0

usage() {
  cat <<'EOF' >&2
Usage:
  scripts/request-astra-review.sh --pr <num-or-branch> --scope <text> --acceptance <text> [--repo OWNER/REPO] [--target AGENT] [--dry-run]
  scripts/request-astra-review.sh <pr-or-branch> <scope> <acceptance>

Defaults:
  --repo    StatPan/datapan-health
  --target  product-main
  --pr      current git branch (when omitted)

Notes:
  - Do not mix positional arguments with --pr / --scope / --acceptance flags.
  - Flag values cannot start with '-'.
  - Allowed verdict vocabulary: 확인됨 / 확인 안 됨 / 관측 불가
  - Verdict collection is verified separately via product-main's reply matching REQUEST_ID.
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
  python3 -c 'import sys; s = sys.argv[1]; print(" ".join(s.split()), end="")' "$1"
}

escape_quoted() {
  python3 -c 'import sys; s = " ".join(sys.argv[1].split()); print(s.replace("\\", "\\\\").replace("\"", "\\\""), end="")' "$1"
}

generate_request_id() {
  python3 -c 'import datetime, secrets; ts = datetime.datetime.now(datetime.timezone.utc).strftime("%Y%m%dT%H%M%SZ"); print("astra-review-" + ts + "-" + secrets.token_hex(4), end="")'
}

POSITIONAL=()
while [ $# -gt 0 ]; do
  case "$1" in
    --repo)
      require_flag_value "$1" "$#" "${2-}"
      REPO="$2"
      shift 2
      ;;
    --target)
      require_flag_value "$1" "$#" "${2-}"
      TARGET="$2"
      shift 2
      ;;
    --pr)
      require_flag_value "$1" "$#" "${2-}"
      PR_OR_BRANCH="$2"
      USED_PR_FLAG=1
      shift 2
      ;;
    --scope)
      require_flag_value "$1" "$#" "${2-}"
      SCOPE="$2"
      USED_SCOPE_FLAG=1
      shift 2
      ;;
    --acceptance)
      require_flag_value "$1" "$#" "${2-}"
      ACCEPTANCE="$2"
      USED_ACCEPTANCE_FLAG=1
      shift 2
      ;;
    --dry-run)
      DRY_RUN=1
      shift
      ;;
    -h|--help)
      usage
      ;;
    --)
      shift
      POSITIONAL+=("$@")
      break
      ;;
    -*)
      echo "error: unknown flag: $1" >&2
      usage
      ;;
    *)
      POSITIONAL+=("$1")
      shift
      ;;
  esac
done

if [ "${#POSITIONAL[@]}" -gt 0 ]; then
  if [ "$USED_PR_FLAG" -eq 1 ] || [ "$USED_SCOPE_FLAG" -eq 1 ] || [ "$USED_ACCEPTANCE_FLAG" -eq 1 ]; then
    echo "error: cannot mix positional arguments with --pr/--scope/--acceptance flags" >&2
    usage
  fi
  if [ "${#POSITIONAL[@]}" -ne 3 ]; then
    echo "error: positional form requires exactly 3 arguments: <pr-or-branch> <scope> <acceptance>" >&2
    usage
  fi
  PR_OR_BRANCH="${POSITIONAL[0]}"
  SCOPE="${POSITIONAL[1]}"
  ACCEPTANCE="${POSITIONAL[2]}"
fi

if [ -z "$(trim_ws "$PR_OR_BRANCH")" ] && [ "$USED_PR_FLAG" -eq 0 ]; then
  PR_OR_BRANCH="$(git rev-parse --abbrev-ref HEAD 2>/dev/null || true)"
fi

REPO_CLEAN="$(trim_ws "$REPO")"
TARGET_CLEAN="$(trim_ws "$TARGET")"
PR_CLEAN="$(trim_ws "$PR_OR_BRANCH")"
SCOPE_CLEAN="$(trim_ws "$SCOPE")"
ACCEPTANCE_CLEAN="$(trim_ws "$ACCEPTANCE")"

if [ -z "$REPO_CLEAN" ] || [ -z "$TARGET_CLEAN" ] || [ -z "$PR_CLEAN" ] || [ -z "$SCOPE_CLEAN" ] || [ -z "$ACCEPTANCE_CLEAN" ]; then
  echo "error: repo, target, pr/branch, scope, and acceptance summary must be non-empty" >&2
  usage
fi

REQUEST_ID="$(generate_request_id)"
SCOPE_ESCAPED="$(escape_quoted "$SCOPE_CLEAN")"
ACCEPTANCE_ESCAPED="$(escape_quoted "$ACCEPTANCE_CLEAN")"
PROMPT="[ASTRA-REVIEW] request_id=${REQUEST_ID} repo=${REPO_CLEAN} pr=${PR_CLEAN} 범위=\"${SCOPE_ESCAPED}\" 수용시험=\"${ACCEPTANCE_ESCAPED}\" 판정어휘=확인됨|확인 안 됨|관측 불가"

if [ "$DRY_RUN" -eq 1 ]; then
  printf 'REQUEST_ID=%s\n' "$REQUEST_ID"
  printf 'DRY_RUN target=%s prompt=%s\n' "$TARGET_CLEAN" "$PROMPT"
  exit 0
fi

if ! command -v herdr >/dev/null 2>&1; then
  echo "error: herdr CLI not found in PATH" >&2
  exit 127
fi

# Propagate exact exit code; transmission failure must never be treated as pass.
if OUTPUT="$(herdr agent prompt "$TARGET_CLEAN" "$PROMPT" 2>&1)"; then
  echo "REQUEST_ID=${REQUEST_ID}"
  echo "ASTRA_REVIEW_REQUEST_SENT target=${TARGET_CLEAN} pr=${PR_CLEAN} request_id=${REQUEST_ID}"
  if [ -n "$OUTPUT" ]; then
    printf '%s\n' "$OUTPUT"
  fi
  exit 0
else
  RC=$?
  echo "REQUEST_ID=${REQUEST_ID}" >&2
  echo "ASTRA_REVIEW_REQUEST_FAILED target=${TARGET_CLEAN} pr=${PR_CLEAN} request_id=${REQUEST_ID} exit_code=${RC}" >&2
  if [ -n "$OUTPUT" ]; then
    printf '%s\n' "$OUTPUT" >&2
  fi
  exit "$RC"
fi
