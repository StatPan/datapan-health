#!/usr/bin/env bash
set -euo pipefail

# Request an Astra code review via herdr -> product-main.
# Direct Astra model invocation is unavailable in this environment; never invoke
# Astra directly or add new credentials here.

REPO="StatPan/datapan-health"
TARGET="product-main"
PR_OR_BRANCH=""
SCOPE=""
ACCEPTANCE=""
DRY_RUN=0

usage() {
  cat <<'EOF' >&2
Usage:
  scripts/request-astra-review.sh --pr <num-or-branch> --scope <text> --acceptance <text> [--repo OWNER/REPO] [--target AGENT] [--dry-run]
  scripts/request-astra-review.sh <pr-or-branch> <scope> <acceptance>

Defaults:
  --repo    StatPan/datapan-health
  --target  product-main
  --pr      current git branch (when omitted)

Allowed verdict vocabulary: 확인됨 / 확인 안 됨 / 관측 불가
EOF
  exit 2
}

POSITIONAL=()
while [ $# -gt 0 ]; do
  case "$1" in
    --repo)
      [ $# -ge 2 ] || usage
      REPO="$2"
      shift 2
      ;;
    --target)
      [ $# -ge 2 ] || usage
      TARGET="$2"
      shift 2
      ;;
    --pr)
      [ $# -ge 2 ] || usage
      PR_OR_BRANCH="$2"
      shift 2
      ;;
    --scope)
      [ $# -ge 2 ] || usage
      SCOPE="$2"
      shift 2
      ;;
    --acceptance)
      [ $# -ge 2 ] || usage
      ACCEPTANCE="$2"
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
  [ "${#POSITIONAL[@]}" -eq 3 ] || usage
  [ -z "$PR_OR_BRANCH" ] && PR_OR_BRANCH="${POSITIONAL[0]}"
  [ -z "$SCOPE" ] && SCOPE="${POSITIONAL[1]}"
  [ -z "$ACCEPTANCE" ] && ACCEPTANCE="${POSITIONAL[2]}"
fi

if [ -z "$PR_OR_BRANCH" ]; then
  PR_OR_BRANCH="$(git rev-parse --abbrev-ref HEAD 2>/dev/null || true)"
fi

if [ -z "$PR_OR_BRANCH" ] || [ -z "$SCOPE" ] || [ -z "$ACCEPTANCE" ]; then
  echo "error: pr/branch, scope, and acceptance summary are required" >&2
  usage
fi

# Keep single-line prompt formatting clean for herdr submission.
SCOPE_ONE_LINE="$(printf '%s' "$SCOPE" | tr '\r\n' '  ')"
ACCEPTANCE_ONE_LINE="$(printf '%s' "$ACCEPTANCE" | tr '\r\n' '  ')"
PROMPT="[ASTRA-REVIEW] repo=${REPO} pr=${PR_OR_BRANCH} 범위=${SCOPE_ONE_LINE} 수용시험=${ACCEPTANCE_ONE_LINE} 판정어휘=확인됨|확인 안 됨|관측 불가"

if [ "$DRY_RUN" -eq 1 ]; then
  printf 'DRY_RUN target=%s prompt=%s\n' "$TARGET" "$PROMPT"
  exit 0
fi

if ! command -v herdr >/dev/null 2>&1; then
  echo "error: herdr CLI not found in PATH" >&2
  exit 127
fi

# Propagate exact exit code; transmission failure must never be treated as pass.
if OUTPUT="$(herdr agent prompt "$TARGET" "$PROMPT" 2>&1)"; then
  echo "ASTRA_REVIEW_REQUEST_SENT target=${TARGET} pr=${PR_OR_BRANCH}"
  if [ -n "$OUTPUT" ]; then
    printf '%s\n' "$OUTPUT"
  fi
  exit 0
else
  RC=$?
  echo "ASTRA_REVIEW_REQUEST_FAILED target=${TARGET} pr=${PR_OR_BRANCH} exit_code=${RC}" >&2
  if [ -n "$OUTPUT" ]; then
    printf '%s\n' "$OUTPUT" >&2
  fi
  exit "$RC"
fi
