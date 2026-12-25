#!/usr/bin/env bash
set -euo pipefail

# Fail-closed PR base binding guard, separate from policy drift:
#   1. the PR base commit is the live remote base branch tip;
#   2. the base and head commits exist in the local object database;
#   3. the PR base commit is an ancestor of the PR head commit.
# This deliberately does not inspect policy files. The canonical
# check-stale-base-policy.sh guard only checks watched policy blobs and
# permits unrelated base commits; this guard rejects any moved base tip.
#
# Exit codes:
#   0 = BASE_BINDING_CURRENT
#   1 = stale, non-ancestor, missing object/ref, or git failure (fail closed)
#   2 = usage error

BASE_SHA=""
HEAD_SHA=""
BASE_REF=""
REPO_DIR="."

usage() {
  cat <<'EOF' >&2
Usage:
  scripts/check-review-base-binding.sh --base-sha <40-hex> --head-sha <40-hex> --base-ref <branch> [--repo-dir <path>]
EOF
  exit 2
}

is_hex40() {
  [[ "$1" =~ ^[0-9a-fA-F]{40}$ ]]
}

valid_base_ref() {
  [[ -n "$1" && "$1" != -* && ! "$1" =~ [[:space:]] && ! "$1" =~ [[:cntrl:]] ]]
}

while [ $# -gt 0 ]; do
  case "$1" in
    --base-sha)
      [ $# -ge 2 ] || usage
      BASE_SHA="$2"
      shift 2
      ;;
    --head-sha)
      [ $# -ge 2 ] || usage
      HEAD_SHA="$2"
      shift 2
      ;;
    --base-ref)
      [ $# -ge 2 ] || usage
      BASE_REF="$2"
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

if ! is_hex40 "$BASE_SHA" || ! is_hex40 "$HEAD_SHA"; then
  echo "error: --base-sha and --head-sha must be 40-character hex commit SHAs" >&2
  exit 2
fi
if ! valid_base_ref "$BASE_REF"; then
  echo "error: --base-ref must be a non-empty branch name without whitespace or control characters" >&2
  exit 2
fi

BASE_SHA="$(printf '%s' "$BASE_SHA" | tr '[:upper:]' '[:lower:]')"
HEAD_SHA="$(printf '%s' "$HEAD_SHA" | tr '[:upper:]' '[:lower:]')"

if ! git -C "$REPO_DIR" cat-file -e "${BASE_SHA}^{commit}" 2>/dev/null; then
  echo "BASE_BINDING_MISSING base_commit=${BASE_SHA}" >&2
  exit 1
fi
if ! git -C "$REPO_DIR" cat-file -e "${HEAD_SHA}^{commit}" 2>/dev/null; then
  echo "BASE_BINDING_MISSING head_commit=${HEAD_SHA}" >&2
  exit 1
fi

live_ref="refs/remotes/origin/${BASE_REF}"
if ! live_base_sha="$(git -C "$REPO_DIR" rev-parse --verify --quiet "${live_ref}^{commit}" 2>/dev/null)"; then
  echo "BASE_BINDING_MISSING live_ref=${live_ref}" >&2
  exit 1
fi
live_base_sha="$(printf '%s' "$live_base_sha" | tr '[:upper:]' '[:lower:]')"
if ! is_hex40 "$live_base_sha"; then
  echo "BASE_BINDING_MISSING live_ref_sha=${live_ref}" >&2
  exit 1
fi

if [ "$live_base_sha" != "$BASE_SHA" ]; then
  echo "BASE_BINDING_STALE base=${BASE_SHA} live_base=${live_base_sha} ref=${BASE_REF}" >&2
  exit 1
fi

if ! git -C "$REPO_DIR" merge-base --is-ancestor "$BASE_SHA" "$HEAD_SHA" 2>/dev/null; then
  echo "BASE_BINDING_NOT_ANCESTOR base=${BASE_SHA} head=${HEAD_SHA}" >&2
  exit 1
fi

echo "BASE_BINDING_CURRENT base=${BASE_SHA} head=${HEAD_SHA} ref=${BASE_REF}"
exit 0
