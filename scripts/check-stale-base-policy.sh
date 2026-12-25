#!/usr/bin/env bash
set -euo pipefail

# Canonical portable CI guard: blocks pull requests whose base commit policy
# blobs differ from the live base branch tip.
# Shared contract for StatPan repositories using gira finish_review_policy.
# Role: second line of defense alongside gira's engine-level base-tip check.
#
# Comparison method: direct Git blob OID comparison (handles non-linear history
# and missing/deleted files unambiguously).
#
# Watched files:
#   - .gira/config.yaml
#   - config/independent-review-gate.v1.json
#
# Exit codes:
#   0 = BASE_POLICY_CURRENT (both watched policy blob OIDs match exactly)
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

WATCHED_FILES=(
  ".gira/config.yaml"
  "config/independent-review-gate.v1.json"
)

CHANGED=""
for f in "${WATCHED_FILES[@]}"; do
  oid_base="$(git -C "$REPO_DIR" rev-parse --verify --quiet "${BASE_SHA}:${f}" 2>/dev/null || echo "__MISSING__")"
  oid_live="$(git -C "$REPO_DIR" rev-parse --verify --quiet "${LIVE_BASE_SHA}:${f}" 2>/dev/null || echo "__MISSING__")"
  if [ "$oid_base" != "$oid_live" ]; then
    if [ -n "$CHANGED" ]; then
      CHANGED="${CHANGED},${f}"
    else
      CHANGED="${f}"
    fi
  fi
done

if [ -n "$CHANGED" ]; then
  echo "STALE_BASE_POLICY_DRIFT changed=${CHANGED}"
  exit 1
fi

echo "BASE_POLICY_CURRENT"
exit 0
