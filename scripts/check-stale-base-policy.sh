#!/usr/bin/env bash
set -euo pipefail

# Portable CI guard: blocks pull requests whose base commit is missing gate
# policy updates that landed on the live base branch tip.
# Shared contract for StatPan repositories using gira finish_review_policy.
#
# Exit codes:
#   0 = BASE_POLICY_CURRENT (no gate policy drift between --base-sha and --live-base-sha)
#   1 = STALE_BASE_POLICY_DRIFT or fail-closed error (commit unavailable)
#   2 = usage error

BASE_SHA=""
LIVE_BASE_SHA=""
REPO_DIR="."

usage() {
  cat <<'EOF' >&2
Usage:
  scripts/check-stale-base-policy.sh --base-sha <40-hex> --live-base-sha <40-hex> [--repo-dir <path>]
EOF
  exit 2
}

while [ $# -gt 0 ]; do
  case "$1" in
    --base-sha)
      [ $# -ge 2 ] || usage
      BASE_SHA="$2"
      shift 2
      ;;
    --live-base-sha)
      [ $# -ge 2 ] || usage
      LIVE_BASE_SHA="$2"
      shift 2
      ;;
    --repo-dir)
      [ $# -ge 2 ] || usage
      REPO_DIR="$2"
      shift 2
      ;;
    -h|--help)
      usage
      ;;
    *)
      echo "error: unknown argument: $1" >&2
      usage
      ;;
  esac
done

is_hex40() {
  [[ "$1" =~ ^[0-9a-fA-F]{40}$ ]]
}

if ! is_hex40 "$BASE_SHA" || ! is_hex40 "$LIVE_BASE_SHA"; then
  echo "error: --base-sha and --live-base-sha must be 40-character hex commit SHAs" >&2
  usage
fi

BASE_SHA="$(printf '%s' "$BASE_SHA" | tr '[:upper:]' '[:lower:]')"
LIVE_BASE_SHA="$(printf '%s' "$LIVE_BASE_SHA" | tr '[:upper:]' '[:lower:]')"

if ! git -C "$REPO_DIR" cat-file -e "${BASE_SHA}^{commit}" 2>/dev/null; then
  echo "error: base commit not found in git object db: ${BASE_SHA}" >&2
  exit 1
fi
if ! git -C "$REPO_DIR" cat-file -e "${LIVE_BASE_SHA}^{commit}" 2>/dev/null; then
  echo "error: live base commit not found in git object db: ${LIVE_BASE_SHA}" >&2
  exit 1
fi

if [ "$BASE_SHA" = "$LIVE_BASE_SHA" ]; then
  echo "BASE_POLICY_CURRENT"
  exit 0
fi

CHANGED="$(git -C "$REPO_DIR" diff --name-only "${BASE_SHA}..${LIVE_BASE_SHA}" -- .gira/config.yaml config/independent-review-gate.v1.json | tr '\n' ',' | sed 's/,$//')"
if [ -n "$CHANGED" ]; then
  echo "STALE_BASE_POLICY_DRIFT changed=${CHANGED}"
  exit 1
fi

echo "BASE_POLICY_CURRENT"
exit 0
