#!/usr/bin/env bash
set -euo pipefail

# Never let inherited Git metadata or configuration redirect operations to the original worktree
# or another object store.
unset GIT_DIR GIT_WORK_TREE GIT_INDEX_FILE GIT_COMMON_DIR GIT_OBJECT_DIRECTORY GIT_ALTERNATE_OBJECT_DIRECTORIES \
  GIT_NAMESPACE GIT_SHALLOW_FILE GIT_CEILING_DIRECTORIES GIT_DISCOVERY_ACROSS_FILESYSTEM \
  GIT_REPLACE_REF_BASE GIT_NO_REPLACE_OBJECTS GIT_GRAFT_FILE GIT_QUARANTINE_PATH \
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
#       non-shallow full clone root --workdir outside the original worktree, with its own physical
#       .git directory (no symlinked or hardlinked Git metadata, including the index), a complete
#       intact local object database verified offline with git fsck --full, and a physical object
#       store (no symlinked/hardlinked objects), no borrowed object alternates, no partial/promisor
#       clone configuration or markers, no legacy .git/info/grafts metadata, no extra/untracked/
#       ignored files, tracked regular file and symlink contents and modes matching the unfiltered
#       HEAD tree, no Git replacement refs, and no inherited Git environment overrides. Effective
#       Gira state/output paths (default or --state-root, physically resolved including relative
#       and symlink paths, plus reported dry-run artifact paths) must stay outside the caller and
#       reviewer checkouts and their Git metadata. The original worktree and linked
#       worktrees sharing its Git metadata are rejected. Resolves the remote PR via `gh pr view`,
#       requires the clone HEAD to equal the remote PR head, runs
#       `gira run start --verify-local --dry-run --json` and validates manifest.run_id, work_dir
#       (canonical clone path), repo, ticket, role, pull_request, head_sha, base_sha, and base_ref
#       against the resolved PR before `--apply --verify-local --exec --from-preview FILE`. The
#       preview pins the local workdir files, prompt, and state storage paths so apply rechecks
#       them after the final remote lookup and refuses before any write or execution if any
#       changed. Never retry without preview binding.
#       The reviewer returns evidence in the local run result only; it does not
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
#   - verify: thin local adapter to authoritative actual `gira ticket finish <ticket>
#     --dry-run --json` (ticket resolved from the PR closing issue reference). Runs from an
#     isolated empty directory, fails closed on exact ticket/repo/PR/head/base binding against
#     the remote PR and caller flags, and maps only Gira's `.review_evidence` status/blocker.
#     It does not inspect other result sections, does not parse policy or receipts, and is not
#     a second validator. Gira `docs/finish-review-policy.md` is the sole receipt contract;
#     CI receipt verification belongs to the Data-owned byte-identical Python verifier to be
#     imported later under #197. No fixture or file bypass; remote `gh` observations only.
#     Failure reasons preserve Gira's exact names: review_required_but_absent,
#     review_policy_stale_base, review_policy_invalid, review_policy_not_configured,
#     recorded_review_invalid, recorded_review_stale, and related blockers; blocker findings
#     map to recorded_review_blocked / review_changes_requested (exit 3).
#     exit 0 = STATE=APPROVED ... (review_evidence accepted by Gira)
#     exit 1 = STATE=UNOBSERVABLE reason=...
#     exit 2 = usage error
#     exit 3 = STATE=CHANGES_REQUIRED reason=...
#   Merge/finish is intentionally NOT implemented here: there is no direct GitHub merge bypass.
#   Use preflight `verify`, then `gira ticket finish <ticket> --repo OWNER/REPO
#   --expect-head <verified-head> --dry-run`, and only after it passes run the same command
#   with `--apply`.

TMP_FILES=()
TMP_DIRS=()
TMP_LAST=""
TMP_LAST_DIR=""
cleanup() {
  local f d
  for f in "${TMP_FILES[@]-}"; do
    if [ -n "$f" ]; then
      rm -f -- "${f:?}"
    fi
  done
  for d in "${TMP_DIRS[@]-}"; do
    if [ -n "$d" ]; then
      rmdir -- "${d:?}"
    fi
  done
}

make_tmp() {
  local f
  f="$(mktemp)"
  TMP_FILES+=("$f")
  TMP_LAST="$f"
}

make_tmp_dir() {
  local d
  d="$(mktemp -d)"
  TMP_DIRS+=("$d")
  TMP_LAST_DIR="$d"
}
trap cleanup EXIT

usage() {
  cat <<'EOF' >&2
Usage:
  scripts/request-astra-review.sh request --pr <num-or-branch> --ticket <num> --workdir <isolated-clone> --scope <text> --acceptance <text> [--repo OWNER/REPO] [--head <40-hex>] [--request-id <id>] [--state-root <path>] [--dry-run]
  scripts/request-astra-review.sh request <pr-or-branch> <scope> <acceptance> --ticket <num> --workdir <isolated-clone> [--repo OWNER/REPO] [--dry-run]
  scripts/request-astra-review.sh status --run-id <id> [--state-root <path>]
  scripts/request-astra-review.sh verify --pr <num> [--repo OWNER/REPO] [--head <40-hex>] [--base-sha <40-hex>] [--base-ref <branch>]

  request requires an explicit issue ticket (`--ticket`) and a clean, independent full clone root
  (`--workdir`, exact remote PR HEAD, outside and not sharing Git metadata including the index or
  object storage with the original worktree, complete and intact local Git objects verified
  offline without partial/promisor clones, no legacy .git/info/grafts metadata, no extra/ignored
  files, tracked file and symlink contents/modes matching the unfiltered HEAD tree, no Git
  replacement refs). Effective Gira state/output paths (default or --state-root, physically
  resolved including relative and symlink paths) must stay outside the caller and reviewer
  checkouts and their Git metadata. The remote PR is resolved with
  `gh pr view`; Gira dry-run manifest fields must match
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
  local url url_rc
  set +e
  url="$(git remote get-url origin 2>/dev/null)"
  url_rc=$?
  set -e
  if [ "$url_rc" -ne 0 ]; then
    echo "error: could not inspect Git origin remote metadata" >&2
    return 1
  fi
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
  python3 - "$path" <<'PY'
import os, stat, sys

path = sys.argv[1]
try:
    real = os.path.realpath(path, strict=True)
    st = os.stat(real)
except (OSError, TypeError, ValueError):
    sys.exit(1)
# Shell command substitution strips trailing newlines, potentially selecting a sibling.
if not stat.S_ISDIR(st.st_mode) or "\n" in real or "\r" in real:
    sys.exit(1)
print(real, end="")
PY
}

# Fail closed unless the clone owns a physical object store with no symlinks or hardlinked files.
# Returns 2 for shared object storage, 1 for any inspection error, and prints a stable detail.
inspect_object_store() {
  local objects_dir="$1"
  python3 - "$objects_dir" <<'PY'
import os, stat, sys

root = sys.argv[1]


def fail(code, detail):
    print(detail, end="")
    sys.exit(code)


try:
    root_st = os.lstat(root)
except OSError:
    fail(1, "could not inspect objects directory")
except ValueError:
    fail(1, "invalid objects directory path")

if stat.S_ISLNK(root_st.st_mode):
    fail(2, "object directory is a symlink")
if not stat.S_ISDIR(root_st.st_mode):
    fail(1, "object store is not a directory")

stack = [root]
while stack:
    current = stack.pop()
    try:
        with os.scandir(current) as entries:
            children = list(entries)
    except OSError:
        fail(1, "could not read objects directory")
    for entry in children:
        try:
            st = entry.stat(follow_symlinks=False)
        except OSError:
            fail(1, "could not inspect object store entry")
        mode = st.st_mode
        if stat.S_ISLNK(mode):
            fail(2, "nested symlink in object store")
        if stat.S_ISDIR(mode):
            stack.append(entry.path)
            continue
        if entry.name.endswith(".promisor"):
            fail(3, "promisor pack marker in object store")
        if not stat.S_ISREG(mode):
            fail(1, "unexpected object store entry type")
        if st.st_nlink > 1:
            fail(2, "hardlinked object file in object store")
sys.exit(0)
PY
}

# Fail closed unless all physical clone metadata (excluding the separately inspected object store)
# is owned by this clone: no symlinked paths, hardlinked files such as a shared index, or other
# unsupported entries. Returns 2 for linked metadata, 1 for inspection errors, and prints a detail.
inspect_git_metadata() {
  local git_dir="$1"
  python3 - "$git_dir" <<'PY'
import os, stat, sys

root = sys.argv[1]


def fail(code, detail):
    print(detail, end="")
    sys.exit(code)


try:
    root_st = os.lstat(root)
except OSError:
    fail(1, "could not inspect Git metadata directory")
except ValueError:
    fail(1, "invalid Git metadata directory path")

if stat.S_ISLNK(root_st.st_mode):
    fail(2, "Git metadata directory is a symlink")
if not stat.S_ISDIR(root_st.st_mode):
    fail(1, "Git metadata path is not a directory")

stack = [(root, "")]
while stack:
    current, rel_base = stack.pop()
    try:
        with os.scandir(current) as iterator:
            children = list(iterator)
    except OSError:
        fail(1, "could not read Git metadata directory")
    for entry in children:
        rel = entry.name if not rel_base else rel_base + "/" + entry.name
        if current == root and entry.name == "objects":
            # The object store is inspected separately; do not walk it twice.
            continue
        try:
            st = entry.stat(follow_symlinks=False)
        except OSError:
            fail(1, "could not inspect Git metadata entry")
        mode = st.st_mode
        if stat.S_ISLNK(mode):
            fail(2, f"symlinked metadata: {rel}")
        if stat.S_ISDIR(mode):
            stack.append((entry.path, rel))
            continue
        if not stat.S_ISREG(mode):
            fail(1, f"unexpected Git metadata entry type: {rel}")
        if st.st_nlink > 1:
            fail(2, f"hardlinked metadata: {rel}")
sys.exit(0)
PY
}

# Fail closed unless every actual working-tree entry matches the unfiltered HEAD tree.
# Raw file/symlink bytes and modes are verified directly without git status, index content
# trust, or clone-local filters, and all extra files (including ignored ones) are rejected.
# The index is separately required to match HEAD only to preserve staged-change rejection.
# Returns 2 for a dirty/unsupported worktree, 1 for any inspection error, and prints a
# stable single-line detail.
inspect_clean_worktree() {
  local workdir="$1"
  python3 - "$workdir" <<'PY'
import hashlib, os, stat, subprocess, sys

root = os.fsencode(sys.argv[1])


def fail(code, detail):
    print(detail, end="")
    sys.exit(code)


def display(path):
    text = path.decode("utf-8", "backslashreplace")
    return (
        text.replace("\\", "\\\\")
        .replace("\n", "\\n")
        .replace("\r", "\\r")
        .replace("\t", "\\t")
    )


try:
    proc = subprocess.run(
        [
            "git",
            "--no-replace-objects",
            "-C",
            os.fsdecode(root),
            "ls-tree",
            "-r",
            "-z",
            "--full-tree",
            "HEAD",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        check=False,
    )
except OSError:
    fail(1, "could not inspect HEAD tree")
if proc.returncode != 0:
    fail(1, "could not inspect HEAD tree")

entries = {}
digest_alg = None
raw_tree = proc.stdout
try:
    records = raw_tree[:-1].split(b"\0") if raw_tree.endswith(b"\0") else None
except Exception:
    records = None
if not raw_tree:
    records = []
if records is None:
    fail(1, "invalid HEAD tree output")
for record in records:
    meta, sep, path = record.partition(b"\t")
    parts = meta.split(b" ")
    if not sep or not path or len(parts) != 3:
        fail(1, "invalid HEAD tree entry")
    mode, obj_type, oid = parts
    if mode == b"160000" or obj_type == b"commit":
        fail(2, f"unsupported tracked entry: {display(path)}")
    if mode not in (b"100644", b"100755", b"120000") or obj_type != b"blob":
        fail(1, f"invalid HEAD tree entry: {display(path)}")
    components = path.split(b"/")
    if path.startswith(b"/") or any(c in (b"", b".", b"..") for c in components):
        fail(1, f"invalid HEAD tree path: {display(path)}")
    if len(oid) not in (40, 64) or any(ch not in b"0123456789abcdef" for ch in oid):
        fail(1, f"invalid HEAD tree object id: {display(path)}")
    alg = "sha1" if len(oid) == 40 else "sha256"
    if digest_alg is None:
        digest_alg = alg
    elif digest_alg != alg:
        fail(1, "inconsistent HEAD tree object ids")
    if path in entries:
        fail(1, f"duplicate HEAD tree path: {display(path)}")
    entries[path] = (mode, oid)

try:
    root_st = os.lstat(root)
except OSError:
    fail(1, "could not inspect worktree root")
if stat.S_ISLNK(root_st.st_mode) or not stat.S_ISDIR(root_st.st_mode):
    fail(1, "worktree root is not a directory")


def blob_digest(file_path, rel, expected_exec):
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    try:
        fd = os.open(file_path, flags)
    except OSError:
        fail(1, f"could not read tracked file: {display(rel)}")
    try:
        try:
            st = os.fstat(fd)
        except OSError:
            fail(1, f"could not inspect tracked file: {display(rel)}")
        if not stat.S_ISREG(st.st_mode):
            fail(2, f"tracked entry type differs from HEAD: {display(rel)}")
        if bool(st.st_mode & stat.S_IXUSR) != expected_exec:
            fail(2, f"tracked file mode differs from HEAD: {display(rel)}")
        hasher = hashlib.new(digest_alg)
        hasher.update(b"blob %d\0" % st.st_size)
        total = 0
        while True:
            try:
                chunk = os.read(fd, 65536)
            except OSError:
                fail(1, f"could not read tracked file: {display(rel)}")
            if not chunk:
                break
            total += len(chunk)
            hasher.update(chunk)
        if total != st.st_size:
            fail(1, f"tracked file changed during inspection: {display(rel)}")
        return hasher.hexdigest().encode("ascii")
    finally:
        try:
            os.close(fd)
        except OSError:
            pass


def symlink_digest(file_path, rel):
    try:
        target = os.readlink(file_path)
    except OSError:
        fail(1, f"could not read tracked symlink: {display(rel)}")
    hasher = hashlib.new(digest_alg)
    hasher.update(b"blob %d\0" % len(target))
    hasher.update(target)
    return hasher.hexdigest().encode("ascii")


seen = set()
stack = [(root, b"")]
while stack:
    current, rel_base = stack.pop()
    try:
        with os.scandir(current) as iterator:
            children = list(iterator)
    except OSError:
        label = display(rel_base) if rel_base else "."
        fail(1, f"could not read worktree directory: {label}")
    for entry in children:
        name = entry.name
        if current == root and name == b".git":
            continue
        rel = name if not rel_base else rel_base + b"/" + name
        full = entry.path
        try:
            st = entry.stat(follow_symlinks=False)
        except OSError:
            fail(1, f"could not inspect worktree entry: {display(rel)}")
        mode = st.st_mode
        if stat.S_ISDIR(mode):
            if rel in entries:
                fail(2, f"tracked entry type differs from HEAD: {display(rel)}")
            stack.append((full, rel))
            continue
        expected = entries.get(rel)
        if expected is None:
            if stat.S_ISLNK(mode) or stat.S_ISREG(mode):
                fail(2, f"extra file in worktree: {display(rel)}")
            fail(2, f"unsupported worktree entry: {display(rel)}")
        expected_mode, expected_oid = expected
        if stat.S_ISLNK(mode):
            if expected_mode != b"120000":
                fail(2, f"tracked entry type differs from HEAD: {display(rel)}")
            actual_oid = symlink_digest(full, rel)
        elif stat.S_ISREG(mode):
            if expected_mode not in (b"100644", b"100755"):
                fail(2, f"tracked entry type differs from HEAD: {display(rel)}")
            actual_oid = blob_digest(full, rel, expected_mode == b"100755")
        else:
            fail(2, f"unsupported worktree entry: {display(rel)}")
        if actual_oid != expected_oid:
            kind = "symlink" if stat.S_ISLNK(mode) else "file"
            fail(2, f"tracked {kind} differs from HEAD: {display(rel)}")
        seen.add(rel)

if len(seen) != len(entries):
    missing = sorted(entries.keys() - seen)
    fail(2, f"tracked file missing: {display(missing[0])}")

# Preserve the staged-change guarantee without git status or filter invocation: the index
# must contain exactly the HEAD tree entries, with no staged additions/deletions/changes.
try:
    idx_proc = subprocess.run(
        [
            "git",
            "--no-replace-objects",
            "-C",
            os.fsdecode(root),
            "ls-files",
            "-s",
            "-z",
        ],
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        check=False,
    )
except OSError:
    fail(1, "could not inspect clone index")
if idx_proc.returncode != 0:
    fail(1, "could not inspect clone index")
raw_index = idx_proc.stdout
try:
    index_records = raw_index[:-1].split(b"\0") if raw_index.endswith(b"\0") else None
except Exception:
    index_records = None
if not raw_index:
    index_records = []
if index_records is None:
    fail(1, "invalid clone index output")
index_entries = {}
for record in index_records:
    meta, sep, path = record.partition(b"\t")
    parts = meta.split(b" ")
    if not sep or not path or len(parts) != 3:
        fail(1, "invalid clone index entry")
    mode, oid, stage = parts
    if stage != b"0" or mode not in (b"100644", b"100755", b"120000"):
        fail(2, f"index differs from HEAD: {display(path)}")
    if path in index_entries:
        fail(1, f"duplicate clone index path: {display(path)}")
    index_entries[path] = (mode, oid)
for path, expected in entries.items():
    if index_entries.get(path) != expected:
        fail(2, f"index differs from HEAD: {display(path)}")
for path in index_entries:
    if path not in entries:
        fail(2, f"index differs from HEAD: {display(path)}")
sys.exit(0)
PY
}

# Reject legacy Git graft metadata in the reviewer clone before any dispatch.
# Missing graft paths are allowed; any present entry or inspection error fails closed.
inspect_legacy_grafts() {
  local git_dir="$1"
  python3 - "$git_dir" <<'PY'
import errno, os, sys

path = os.path.join(sys.argv[1], "info", "grafts")
try:
    os.lstat(path)
except OSError as exc:
    if exc.errno in (errno.ENOENT, errno.ENOTDIR):
        sys.exit(0)
    print("could not inspect clone legacy .git/info/grafts", end="")
    sys.exit(1)
print("legacy .git/info/grafts are not allowed", end="")
sys.exit(1)
PY
}

# Validate Gira effective state/output paths outside both checkouts and Git metadata.
# Resolve an explicit trimmed --state-root (~/relative once) or Gira's `config storage
# --json` runtime_state_root surface, pin it via --state-root for preview and apply, and
# strictly check ancestors/run dirs plus the five required dry-run manifest artifact paths.
inspect_gira_state_paths() {
  local mode="$1"
  local state_root_arg="$2"
  local run_id="$3"
  local manifest_file="$4"
  shift 4
  python3 - "$mode" "$state_root_arg" "$run_id" "$manifest_file" "$@" <<'PY'
import errno, json, os, subprocess, sys
ARTIFACTS = ("manifest_path", "prompt_path", "event_log_path", "stderr_log_path", "result_path")
STATE_FILES = ("manifest.json", "prompt.json", "events.jsonl", "stderr.log", "result.md")
CONFIG_ERR = "could not inspect Gira default state root configuration"
OUTSIDE_ERR = "Gira state/output path must stay outside caller and reviewer checkouts and Git metadata"

class Invalid(Exception):
    pass

def esc(text):
    return text.replace("\\", "\\\\").replace("\n", "\\n").replace("\r", "\\r").replace("\t", "\\t")

def bad(path):
    return Invalid(f"could not resolve Gira state path {esc(path)}")

def default_state_root():
    try:
        proc = subprocess.run(["gira", "config", "storage", "--json"], capture_output=True, text=True, check=False)
        report = json.loads(proc.stdout) if proc.returncode == 0 else None
        surfaces = report.get("surfaces") if isinstance(report, dict) and not report.get("warnings") else None
        hits = [s for s in surfaces if isinstance(s, dict) and s.get("name") == "runtime_state_root"] if isinstance(surfaces, list) else []
        path = hits[0].get("path") if len(hits) == 1 else None
    except (OSError, TypeError, ValueError) as exc:
        raise Invalid(CONFIG_ERR) from exc
    if not isinstance(path, str) or not os.path.isabs(path) or "\n" in path or "\r" in path:
        raise Invalid(CONFIG_ERR)
    return path

def explicit_root(value, env):
    value = value.strip()
    if not value:
        raise bad(value)
    if value == "~" or value.startswith("~/"):
        home = env.get("HOME", "")
        if not os.path.isabs(home):
            raise bad(value)
        value = home + value[1:]
    if not os.path.isabs(value):
        value = os.path.join(os.getcwd(), value)
    value = os.path.normpath(value)
    if "\n" in value or "\r" in value:
        raise bad(value)
    return value

def resolve_strict(path):
    probe, tail = path, []
    while True:
        try:
            os.lstat(probe)
        except OSError as exc:
            if exc.errno not in (errno.ENOENT, errno.ENOTDIR):
                raise bad(path) from exc
            parent, name = os.path.split(probe)
            if not name or parent == probe:
                raise bad(path) from exc
            tail.append(name)
            probe = parent
            continue
        try:
            resolved = os.path.realpath(probe, strict=True)
        except (OSError, RuntimeError) as exc:
            raise bad(path) from exc
        if os.path.isdir(resolved) and not os.access(resolved, os.R_OK | os.X_OK):
            raise Invalid(f"could not resolve Gira state path {esc(path)} (unreadable)")
        if tail and not os.path.isdir(resolved):
            raise bad(path)
        if tail:
            resolved = os.path.normpath(os.path.join(resolved, *reversed(tail)))
        if "\n" in resolved or "\r" in resolved:
            raise bad(path)
        return resolved, not tail

def reject_inside(path, protected):
    for root in protected:
        if root == "/" or path == root or path.startswith(root + "/"):
            raise Invalid(OUTSIDE_ERR)

def validate_root(root_arg, run_id, protected, env):
    raw = explicit_root(root_arg, env) if root_arg != "" else default_state_root()
    raw = os.path.normpath(raw)
    root, existed = resolve_strict(raw)
    reject_inside(root, protected)
    if existed and not os.path.isdir(root):
        raise Invalid(f"Gira state path is not a directory: {esc(raw)}")
    runs = os.path.join(root, "runs")
    run_dir = os.path.join(runs, run_id)
    for index, directory in enumerate((runs, run_dir)):
        resolved, existed = resolve_strict(directory)
        reject_inside(resolved, protected)
        if existed and not os.path.isdir(resolved):
            raise Invalid(f"Gira state path is not a directory: {esc(directory)}")
        if index == 1 and existed:
            raise Invalid(f"Gira run directory already exists: {esc(resolved)}")
    for name in STATE_FILES:
        resolved, _ = resolve_strict(os.path.join(run_dir, name))
        reject_inside(resolved, protected)
    return root

def validate_manifest(manifest_file, protected):
    try:
        with open(manifest_file, "r", encoding="utf-8") as handle:
            data = json.load(handle)
    except Exception as exc:
        raise Invalid("could not inspect Gira dry-run run artifact paths") from exc
    manifest = data.get("manifest") if isinstance(data, dict) else None
    if not isinstance(manifest, dict):
        raise Invalid("could not inspect Gira dry-run run artifact paths")
    for field in ARTIFACTS:
        if field not in manifest:
            raise Invalid(f"missing or invalid Gira dry-run run artifact path: {field}")
        value = manifest[field]
        if not isinstance(value, str) or not os.path.isabs(value) or "\n" in value or "\r" in value:
            raise Invalid(f"invalid Gira dry-run run artifact path: {field}")
        resolved, _ = resolve_strict(os.path.normpath(value))
        reject_inside(resolved, protected)

def main(argv):
    if len(argv) < 4:
        print("invalid_state_validator_arguments", end="")
        return 1
    mode, root_arg, run_id, manifest_file = argv[0:4]
    protected = [os.path.normpath(value) for value in argv[4:] if value]
    if not protected:
        print("could not inspect caller and reviewer Git roots", end="")
        return 1
    try:
        if mode == "root":
            print(validate_root(root_arg, run_id, protected, os.environ), end="")
        elif mode == "manifest":
            validate_manifest(manifest_file, protected)
        else:
            raise Invalid("invalid Gira state validation mode")
    except Invalid as exc:
        print(str(exc), end="")
        return 1
    return 0

if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
PY
}

CALLER_CHECKOUT_REAL=""
CALLER_GIT_DIR_REAL=""
CALLER_GIT_COMMON_REAL=""
REVIEWER_CHECKOUT_REAL=""
REVIEWER_GIT_DIR_REAL=""
ISOLATED_WORKDIR=""
validate_isolated_workdir() {
  # Keep every validation command offline, including Git versions predating GIT_NO_LAZY_FETCH.
  local -x GIT_ALLOW_PROTOCOL='' GIT_NO_LAZY_FETCH=1 GIT_TERMINAL_PROMPT=0
  local raw="$1"
  local work_real orig_real orig_common work_common orig_git work_git
  if ! work_real="$(resolve_physical_dir "$raw")"; then
    echo "error: --workdir must be an existing directory" >&2
    usage
  fi

  local orig_top_raw orig_top_rc
  set +e
  orig_top_raw="$(git rev-parse --show-toplevel 2>/dev/null)"
  orig_top_rc=$?
  set -e
  if [ "$orig_top_rc" -ne 0 ] || [ -z "$orig_top_raw" ]; then
    echo "error: could not inspect original worktree Git metadata (git rev-parse --show-toplevel failed)" >&2
    exit 1
  fi
  if ! orig_real="$(resolve_physical_dir "$orig_top_raw")"; then
    echo "error: could not resolve the original worktree Git metadata" >&2
    exit 1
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
  if [ -L "$work_real/.git" ] || [ ! -d "$work_real/.git" ]; then
    echo "error: --workdir must be a full git clone root with a physical .git directory" >&2
    usage
  fi

  local work_top work_top_raw work_top_rc
  set +e
  work_top_raw="$(git -C "$work_real" rev-parse --show-toplevel 2>/dev/null)"
  work_top_rc=$?
  set -e
  if [ "$work_top_rc" -ne 0 ] || [ -z "$work_top_raw" ]; then
    echo "error: could not inspect clone root Git metadata (git rev-parse --show-toplevel failed)" >&2
    exit 1
  fi
  if ! work_top="$(resolve_physical_dir "$work_top_raw")"; then
    echo "error: could not resolve clone root Git metadata" >&2
    exit 1
  fi
  if [ "$work_top" != "$work_real" ]; then
    echo "error: --workdir must be the git clone root, not a subdirectory" >&2
    usage
  fi

  local orig_common_raw work_common_raw orig_common_rc work_common_rc
  local orig_git_raw work_git_raw orig_git_rc work_git_rc
  set +e
  orig_common_raw="$(git -C "$orig_real" rev-parse --path-format=absolute --git-common-dir 2>/dev/null)"
  orig_common_rc=$?
  work_common_raw="$(git -C "$work_real" rev-parse --path-format=absolute --git-common-dir 2>/dev/null)"
  work_common_rc=$?
  orig_git_raw="$(git -C "$orig_real" rev-parse --path-format=absolute --git-dir 2>/dev/null)"
  orig_git_rc=$?
  work_git_raw="$(git -C "$work_real" rev-parse --path-format=absolute --git-dir 2>/dev/null)"
  work_git_rc=$?
  set -e
  if [ "$orig_common_rc" -ne 0 ] || [ -z "$orig_common_raw" ]; then
    echo "error: could not inspect original worktree Git common metadata (git rev-parse --git-common-dir failed)" >&2
    exit 1
  fi
  if [ "$work_common_rc" -ne 0 ] || [ -z "$work_common_raw" ]; then
    echo "error: could not inspect clone Git common metadata (git rev-parse --git-common-dir failed)" >&2
    exit 1
  fi
  if [ "$orig_git_rc" -ne 0 ] || [ -z "$orig_git_raw" ]; then
    echo "error: could not inspect original worktree Git metadata (git rev-parse --git-dir failed)" >&2
    exit 1
  fi
  if [ "$work_git_rc" -ne 0 ] || [ -z "$work_git_raw" ]; then
    echo "error: could not inspect clone Git metadata (git rev-parse --git-dir failed)" >&2
    exit 1
  fi
  if ! orig_common="$(resolve_physical_dir "$orig_common_raw")"; then
    echo "error: could not resolve original worktree Git common metadata" >&2
    exit 1
  fi
  if ! work_common="$(resolve_physical_dir "$work_common_raw")"; then
    echo "error: could not resolve clone Git common metadata" >&2
    exit 1
  fi
  if ! orig_git="$(resolve_physical_dir "$orig_git_raw")"; then
    echo "error: could not resolve original worktree Git metadata" >&2
    exit 1
  fi
  if ! work_git="$(resolve_physical_dir "$work_git_raw")"; then
    echo "error: could not resolve clone Git metadata" >&2
    exit 1
  fi
  if [ "$orig_common" = "$work_common" ]; then
    echo "error: --workdir must be a full clone, not a linked worktree sharing the original Git metadata" >&2
    usage
  fi

  local expected_common
  if ! expected_common="$(resolve_physical_dir "$work_real/.git")"; then
    echo "error: could not resolve clone Git metadata directory" >&2
    exit 1
  fi
  if [ "$work_common" != "$expected_common" ]; then
    echo "error: --workdir must be a full clone with its own physical Git metadata directory" >&2
    usage
  fi

  local graft_detail graft_rc
  set +e
  graft_detail="$(inspect_legacy_grafts "$expected_common")"
  graft_rc=$?
  set -e
  if [ "$graft_rc" -ne 0 ]; then
    echo "error: --workdir rejected (${graft_detail:-legacy_grafts})" >&2
    exit 1
  fi

  local meta_detail meta_rc
  set +e
  meta_detail="$(inspect_git_metadata "$work_real/.git")"
  meta_rc=$?
  set -e
  if [ "$meta_rc" -ne 0 ]; then
    if [ "$meta_rc" -eq 2 ]; then
      echo "error: --workdir must not share or link Git metadata with another repository (${meta_detail:-linked_metadata})" >&2
      usage
    fi
    echo "error: could not inspect clone Git metadata (${meta_detail:-inspection_failed})" >&2
    exit 1
  fi

  # Check effective keys, including included and worktree configuration. Only exit 1 means no match.
  if git --no-replace-objects -C "$work_real" config --includes --name-only --get-regexp \
      '^(extensions\.partialclone(filter)?|remote\..*\.(promisor|partialclonefilter))$' >/dev/null 2>&1; then
    echo "error: --workdir must not be a partial or promisor clone" >&2
    usage
  elif [ "$?" -ne 1 ]; then
    echo "error: could not inspect clone partial clone metadata" >&2
    exit 1
  fi

  local replace_refs replace_rc
  set +e
  replace_refs="$(git -C "$work_real" for-each-ref --format='%(refname)' refs/replace 2>/dev/null)"
  replace_rc=$?
  set -e
  if [ "$replace_rc" -ne 0 ]; then
    echo "error: could not inspect clone replacement refs (git for-each-ref failed)" >&2
    exit 1
  fi
  if [ -n "$replace_refs" ]; then
    echo "error: --workdir must be a clean clone (Git replacement refs are not allowed)" >&2
    usage
  fi

  local index_flags index_status entry tag conceal_reason
  set +e
  index_flags="$(git -C "$work_real" ls-files -v 2>/dev/null)"
  index_status=$?
  set -e
  if [ "$index_status" -ne 0 ]; then
    echo "error: could not inspect clone index flags (git ls-files failed)" >&2
    exit 1
  fi
  if [ -n "$index_flags" ]; then
    while IFS= read -r entry; do
      if [ -n "$entry" ]; then
        tag="${entry:0:1}"
        if [ "$tag" != "H" ]; then
          case "$tag" in
            h) conceal_reason="assume-unchanged" ;;
            S) conceal_reason="skip-worktree" ;;
            s) conceal_reason="skip-worktree and assume-unchanged" ;;
            *) conceal_reason="unexpected index tag ${tag}" ;;
          esac
          echo "error: --workdir must be a clean clone (index flags conceal tracked state: ${conceal_reason})" >&2
          usage
        fi
      fi
    done <<< "$index_flags"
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

  local obj_detail obj_rc
  set +e
  obj_detail="$(inspect_object_store "$work_real/.git/objects")"
  obj_rc=$?
  set -e
  if [ "$obj_rc" -ne 0 ]; then
    if [ "$obj_rc" -eq 3 ]; then
      echo "error: --workdir must not be a partial or promisor clone (${obj_detail:-promisor_marker})" >&2
      usage
    fi
    if [ "$obj_rc" -eq 2 ]; then
      echo "error: --workdir must not share object storage with another repository (${obj_detail:-shared_object_storage})" >&2
      usage
    fi
    echo "error: could not inspect clone object store (${obj_detail:-inspection_failed})" >&2
    exit 1
  fi

  if ! git --no-replace-objects -C "$work_real" fsck --full --no-progress >/dev/null 2>&1; then
    echo "error: could not inspect clone object integrity (git fsck --full failed)" >&2
    exit 1
  fi

  local tree_detail tree_rc
  set +e
  tree_detail="$(inspect_clean_worktree "$work_real")"
  tree_rc=$?
  set -e
  if [ "$tree_rc" -ne 0 ]; then
    if [ "$tree_rc" -eq 2 ]; then
      echo "error: --workdir must be a clean clone (${tree_detail:-dirty_worktree})" >&2
      usage
    fi
    echo "error: could not inspect clone cleanliness (${tree_detail:-inspection_failed})" >&2
    exit 1
  fi
  CALLER_CHECKOUT_REAL="$orig_real"
  CALLER_GIT_DIR_REAL="$orig_git"
  CALLER_GIT_COMMON_REAL="$orig_common"
  REVIEWER_CHECKOUT_REAL="$work_real"
  REVIEWER_GIT_DIR_REAL="$work_git"
  ISOLATED_WORKDIR="$work_real"
}

cmd_request() {
  # Even config inspection can otherwise write an upgrade notice into an unchecked XDG root.
  local -x GIRA_DISABLE_UPDATE_NOTICE=1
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
    local branch_raw branch_rc
    set +e
    branch_raw="$(git rev-parse --abbrev-ref HEAD 2>/dev/null)"
    branch_rc=$?
    set -e
    if [ "$branch_rc" -ne 0 ] || [ -z "$branch_raw" ]; then
      echo "error: could not inspect current git branch metadata" >&2
      exit 1
    fi
    pr_or_branch="$branch_raw"
  fi
  if [ -z "$head_sha" ] && [ "$dry_run" -eq 1 ]; then
    local head_raw head_rc
    set +e
    head_raw="$(git rev-parse HEAD 2>/dev/null)"
    head_rc=$?
    set -e
    if [ "$head_rc" -ne 0 ] || [ -z "$head_raw" ]; then
      echo "error: could not inspect current git HEAD metadata" >&2
      exit 1
    fi
    head_sha="$head_raw"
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

  local -a protected_git_roots=(
    "$CALLER_CHECKOUT_REAL"
    "$CALLER_GIT_DIR_REAL"
    "$CALLER_GIT_COMMON_REAL"
    "$REVIEWER_CHECKOUT_REAL"
    "$REVIEWER_GIT_DIR_REAL"
  )
  local state_result state_rc
  set +e
  state_result="$(inspect_gira_state_paths root "$state_root" "$request_id" "" "${protected_git_roots[@]}")"
  state_rc=$?
  set -e
  if [ "$state_rc" -ne 0 ]; then
    echo "error: ${state_result:-Gira state/output path validation failed}" >&2
    exit 1
  fi
  state_root="$state_result"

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
  base_cmd+=(--state-root "$state_root" --workdir "$ISOLATED_WORKDIR" --verify-local)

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
if manifest_work_dir != workdir or not os.path.isabs(workdir):
    print("work_dir_mismatch")
    sys.exit(1)
if os.path.realpath(manifest_work_dir) != workdir:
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

  set +e
  state_detail="$(inspect_gira_state_paths manifest "" "$request_id" "$dryrun_tmp" "${protected_git_roots[@]}")"
  state_rc=$?
  set -e
  if [ "$state_rc" -ne 0 ]; then
    echo "error: ${state_detail:-Gira state/output path validation failed} repo=${repo} pr=${pr_or_branch} request_id=${request_id}" >&2
    exit 1
  fi

  if "${base_cmd[@]}" --apply --exec --json --from-preview "$dryrun_tmp" >/dev/null 2>&1; then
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

resolve_review_ticket() {
  local pr_tmp="$1"
  local repo="$2"
  local pr_num="$3"
  python3 - "$pr_tmp" "$repo" "$pr_num" <<'PY'
import json, re, sys

pr_path, repo, pr_num_raw = sys.argv[1:4]
pr_num = int(pr_num_raw)
try:
    with open(pr_path, "r", encoding="utf-8") as f:
        pr = json.load(f)
except Exception:
    sys.exit(1)
if not isinstance(pr, dict):
    sys.exit(1)

def allowed_issue(number):
    return number > 0 and number != pr_num

body = pr.get("body") if type(pr.get("body")) is str else ""
closing = re.compile(
    r"(?i)\b(?:close[sd]?|fix(?:e[sd])?|resolve[sd]?)\b\s*:?\s*"
    r"(?:([A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+))?(?:#|\s+)([1-9][0-9]*)\b"
)
for match in closing.finditer(body):
    ref_repo = match.group(1)
    if ref_repo and ref_repo.lower() != repo.lower():
        continue
    number = int(match.group(2))
    if allowed_issue(number):
        print(number)
        sys.exit(0)

head = pr.get("head") if isinstance(pr.get("head"), dict) else {}
head_ref = head.get("ref") if type(head.get("ref")) is str else ""
branch_match = re.fullmatch(r"issue-([1-9][0-9]*)(?:-[A-Za-z0-9._-]+)?", head_ref.strip(), re.I)
if branch_match:
    number = int(branch_match.group(1))
    if allowed_issue(number):
        print(number)
        sys.exit(0)
sys.exit(1)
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

  local target_head="" target_base_sha="" target_base_ref=""

  if ! command -v gh >/dev/null 2>&1; then
    echo "STATE=UNOBSERVABLE reason=gh_missing"
    exit 1
  fi
  if ! command -v gira >/dev/null 2>&1; then
    echo "STATE=UNOBSERVABLE reason=gira_missing"
    exit 1
  fi

  make_tmp
  local pr_tmp="$TMP_LAST"
  if ! gh api "repos/${repo}/pulls/${pr_num}" >"$pr_tmp" 2>/dev/null; then
    echo "STATE=UNOBSERVABLE reason=pr_metadata_unavailable"
    exit 1
  fi

  local meta_out
  if ! meta_out="$(python3 - "$pr_tmp" "$pr_num" <<'PY'
import json, re, sys
try:
    with open(sys.argv[1], encoding="utf-8") as f:
        pr = json.load(f)
except (OSError, ValueError):
    sys.exit(1)
if not isinstance(pr, dict) or type(pr.get("number")) is not int or pr["number"] != int(sys.argv[2]):
    sys.exit(1)
if not isinstance(pr.get("head"), dict) or not isinstance(pr.get("base"), dict):
    sys.exit(1)
head = pr["head"].get("sha")
base = pr["base"]
base_sha = base.get("sha")
base_ref = base.get("ref")
hex40 = re.compile(r"^[0-9a-fA-F]{40}$")
if not isinstance(head, str) or not hex40.fullmatch(head):
    sys.exit(1)
if not isinstance(base_sha, str) or not hex40.fullmatch(base_sha):
    sys.exit(1)
if not isinstance(base_ref, str) or not base_ref or re.search(r"[\s\x00-\x1f\x7f]", base_ref):
    sys.exit(1)
print(f"{head.lower()}\t{base_sha.lower()}\t{base_ref}")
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

  local gira_ticket=""
  if ! gira_ticket="$(resolve_review_ticket "$pr_tmp" "$repo" "$pr_num")" || [ -z "$gira_ticket" ]; then
    make_tmp
    local closing_tmp="$TMP_LAST"
    if gh pr view "$pr_num" --repo "$repo" --json closingIssuesReferences >"$closing_tmp" 2>/dev/null; then
      if ! gira_ticket="$(python3 - "$closing_tmp" "$pr_num" <<'PY'
import json, sys
path, pr_num_raw = sys.argv[1:3]
pr_num = int(pr_num_raw)
try:
    with open(path, "r", encoding="utf-8") as f:
        data = json.load(f)
except Exception:
    sys.exit(1)
refs = data.get("closingIssuesReferences") if isinstance(data, dict) else None
if not isinstance(refs, list):
    sys.exit(1)
for ref in refs:
    if not isinstance(ref, dict):
        sys.exit(1)
    number = ref.get("number")
    if type(number) is not int or number <= 0 or number == pr_num:
        continue
    print(number)
    sys.exit(0)
sys.exit(1)
PY
)"; then
        gira_ticket=""
      fi
    fi
  fi
  if ! is_valid_positive_int "$gira_ticket"; then
    echo "STATE=UNOBSERVABLE reason=review_evidence_unavailable"
    exit 1
  fi

  # Local verify is a thin adapter to the authoritative real Gira dry-run.
  # Run from an empty directory so local checkout config can never influence it.
  make_tmp
  local gira_out_tmp="$TMP_LAST"
  make_tmp_dir
  local gira_cwd="$TMP_LAST_DIR"
  local gira_rc=0
  set +e
  (cd "$gira_cwd" && gira ticket finish "$gira_ticket" --repo "$repo" --expect-head "$target_head" --dry-run --json >"$gira_out_tmp" 2>/dev/null)
  gira_rc=$?
  set -e
  if [ "$gira_rc" -ne 0 ]; then
    echo "STATE=UNOBSERVABLE reason=review_evidence_unavailable"
    exit 1
  fi

  local result rc
  set +e
  result="$(python3 - "$repo" "$pr_num" "$gira_ticket" "$target_head" "$target_base_sha" "$target_base_ref" "$gira_out_tmp" <<'PY'
import json, re, sys

repo, pr_num_raw, ticket_raw, target_head, target_base_sha, target_base_ref, result_path = sys.argv[1:]
pr_num = int(pr_num_raw)
ticket = int(ticket_raw)
target_head = target_head.strip().lower()
target_base_sha = target_base_sha.strip().lower()
HEX40 = re.compile(r"^[0-9a-fA-F]{40}$")
SAFE_VALUE = re.compile(r"^[A-Za-z0-9._:@/-]+$")
SAFE_BLOCKER = re.compile(r"^[a-z][a-z0-9_]*$")
CHANGES_REQUIRED_BLOCKERS = {"recorded_review_blocked", "review_changes_requested"}
# Health requires recorded independent evidence, even if finish permits another route.


def fail(state, reason, code):
    print(f"STATE={state} reason={reason}")
    sys.exit(code)


try:
    with open(result_path, "r", encoding="utf-8") as f:
        gira = json.load(f)
except Exception:
    fail("UNOBSERVABLE", "review_evidence_unavailable", 1)

if not isinstance(gira, dict) or gira.get("dry_run") is not True:
    fail("UNOBSERVABLE", "review_evidence_unavailable", 1)

gira_repo = gira.get("repo")
if type(gira_repo) is not str or gira_repo.strip().lower() != repo.strip().lower():
    fail("UNOBSERVABLE", "review_evidence_unavailable", 1)
if type(gira.get("issue")) is not int or gira.get("issue") != ticket:
    fail("UNOBSERVABLE", "review_evidence_unavailable", 1)
if type(gira.get("pr_number")) is not int or gira.get("pr_number") != pr_num:
    fail("UNOBSERVABLE", "review_evidence_unavailable", 1)

evidence = gira.get("review_evidence")
if not isinstance(evidence, dict):
    fail("UNOBSERVABLE", "review_evidence_unavailable", 1)

head = evidence.get("head_sha")
if type(head) is not str or not HEX40.fullmatch(head.strip()):
    fail("UNOBSERVABLE", "review_evidence_unavailable", 1)
if head.strip().lower() != target_head:
    fail("UNOBSERVABLE", "review_evidence_unavailable", 1)

base = evidence.get("base_sha")
if type(base) is not str or not HEX40.fullmatch(base.strip()):
    fail("UNOBSERVABLE", "review_evidence_unavailable", 1)
if base.strip().lower() != target_base_sha:
    fail("UNOBSERVABLE", "review_evidence_unavailable", 1)

blocker_raw = evidence.get("blocker")
blocker = "" if blocker_raw is None else blocker_raw
if type(blocker) is not str or (blocker and not SAFE_BLOCKER.fullmatch(blocker)):
    fail("UNOBSERVABLE", "review_evidence_unavailable", 1)

status = evidence.get("status")

if blocker:
    if blocker in CHANGES_REQUIRED_BLOCKERS:
        fail("CHANGES_REQUIRED", blocker, 3)
    fail("UNOBSERVABLE", blocker, 1)

if status == "independent_recorded" and evidence.get("base_tip_sha") == target_base_sha:
    # Gira exposes the observed branch here, not in review_evidence. Never
    # equate readiness.ready with approval, or equal SHAs with equal branches.
    readiness = gira.get("readiness")
    binding = readiness.get("pull_request") if isinstance(readiness, dict) else None
    if not isinstance(binding, dict) or binding.get("base_ref_name") != target_base_ref:
        fail("UNOBSERVABLE", "base_ref_mismatch", 1)
    if (binding.get("available") is not True or type(binding.get("number")) is not int
            or binding["number"] != pr_num or binding.get("head_sha") != target_head
            or binding.get("base_sha") != target_base_sha):
        fail("UNOBSERVABLE", "review_evidence_unavailable", 1)
    review_id = evidence.get("review_id")
    recorder = evidence.get("recorder")
    reviewer_id = evidence.get("reviewer_id")
    if type(review_id) is not int or review_id <= 0:
        fail("UNOBSERVABLE", "review_evidence_unavailable", 1)
    if type(recorder) is not str or not recorder.strip() or not SAFE_VALUE.fullmatch(recorder.strip()):
        fail("UNOBSERVABLE", "review_evidence_unavailable", 1)
    if type(reviewer_id) is not str or not reviewer_id.strip() or not SAFE_VALUE.fullmatch(reviewer_id.strip()):
        fail("UNOBSERVABLE", "review_evidence_unavailable", 1)
    print(f"STATE=APPROVED review_id={review_id} recorder={recorder.strip()} reviewer_id={reviewer_id.strip()} head={target_head} base={target_base_sha}")
    sys.exit(0)

fail("UNOBSERVABLE", "review_evidence_unavailable", 1)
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
