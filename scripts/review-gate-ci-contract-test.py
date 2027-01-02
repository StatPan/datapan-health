#!/usr/bin/env python3
"""Offline contract tests for the Health PR review-gate CI wiring (#197).

The tests read .github/workflows/ci.yaml as text and execute the extracted
aggregate gate step against fixture environments. They make no network calls
and require only the Python standard library.
"""

from __future__ import annotations

import hashlib
import os
import re
import subprocess
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = ROOT / ".github" / "workflows" / "ci.yaml"

UPSTREAM_HASH_PINS = {
    "scripts/ops/independent_review_gate.py": "16cf63852e9a4a339c25b8b120a1151b7cd3642f2e5bbc0e493820e1696d2969",
    "scripts/ops/test_independent_review_gate.py": "e501244793990ad58864ee9d4582897c8291c23e965fe0c35e70f072dc196d7b",
    "config/independent-review-gate.v1.schema.json": "74a4eadbab06695502ba6b3fd1e08bb232f91f9b40e42fd6daeabcbe8b409fb3",
    "scripts/check-stale-base-policy.sh": "8fe3dfc87df4d986636bdea136dde4a2285c14380cb946c3eaedd9c48bfb11a1",
    "scripts/check-review-base-binding.sh": "8a7d74032e67ce126941c9afe53bbb443f315e776c5b89a4cc0ae0e8cd41108a",
    "scripts/test_review_base_binding.py": "044ad8752795b2d866b4dbe96fb79e26689972ccf1cf5815d13c9d05be113eca",
}

PASS = 0
FAIL = 0


def workflow_action_uses(workflow: str) -> list[str]:
    """Return every action reference from workflow `uses:` keys, including list items."""
    return re.findall(r"^\s*(?:-\s+)?uses:\s*([^\s#]+)", workflow, re.MULTILINE)


def unpinned_action_uses(uses: list[str]) -> list[str]:
    """Return action references that are not pinned to a 40-hex commit SHA."""
    unpinned: list[str] = []
    for use in uses:
        if "@" not in use:
            unpinned.append(use)
            continue
        _, ref = use.rsplit("@", 1)
        if not re.fullmatch(r"[0-9a-f]{40}", ref):
            unpinned.append(use)
    return unpinned


def check(condition: bool, name: str, detail: str = "") -> None:
    global PASS, FAIL
    if condition:
        PASS += 1
        print(f"PASS: {name}")
        return
    FAIL += 1
    suffix = f" ({detail})" if detail else ""
    print(f"FAIL: {name}{suffix}")


def job_block(workflow: str, name: str) -> str:
    lines = workflow.splitlines()
    marker = f"  {name}:"
    try:
        start = lines.index(marker)
    except ValueError:
        return ""
    collected = [lines[start]]
    for line in lines[start + 1 :]:
        if re.match(r"^  [A-Za-z0-9_-]+:\s*$", line):
            break
        if line and not line.startswith(" "):
            break
        collected.append(line)
    return "\n".join(collected)


def step_run(job: str, step_name: str) -> str:
    lines = job.splitlines()
    step_marker = f"      - name: {step_name}"
    try:
        start = lines.index(step_marker)
    except ValueError:
        return ""
    for index in range(start + 1, len(lines)):
        line = lines[index]
        match = re.match(r"^(\s*)run:\s*\|\s*$", line)
        if not match:
            if re.match(r"^\s*- name:", line):
                return ""
            continue
        run_indent = len(match.group(1))
        content_indent = run_indent + 2
        content: list[str] = []
        for body_line in lines[index + 1 :]:
            if not body_line.strip():
                content.append("")
                continue
            leading = len(body_line) - len(body_line.lstrip(" "))
            if leading < content_indent:
                break
            content.append(body_line[content_indent:])
        return "\n".join(content).rstrip() + "\n"
    return ""


def permissions_map(job: str) -> dict[str, str]:
    lines = job.splitlines()
    values: dict[str, str] = {}
    in_permissions = False
    for line in lines:
        if re.match(r"^    permissions:\s*$", line):
            in_permissions = True
            continue
        if not in_permissions:
            continue
        match = re.match(r"^      ([A-Za-z0-9_-]+):\s*(\S+)\s*$", line)
        if match:
            values[match.group(1)] = match.group(2)
            continue
        if line and not line.startswith("      "):
            break
    return values


def run_aggregate(script: str, overrides: dict[str, str]) -> subprocess.CompletedProcess[str]:
    env = {
        "PATH": os.environ.get("PATH", ""),
        "EVENT_NAME": "pull_request",
        "REASON": "selective",
        "DOCS_ONLY": "false",
        "RUN_FULL": "false",
        "RES_CHANGES": "success",
        "RES_REVIEW_GATE": "success",
        "RES_REVIEW_GATE_BASE": "success",
        "RES_REVIEW_GATE_VERIFY": "success",
        "RES_GOVERNANCE": "skipped",
        "RES_GO_TESTS": "success",
        "RES_POSTGRES_INTEGRATION": "success",
        "RES_GO_RACE_SHARDS": "success",
        "RES_GO_RACE_VERIFY": "success",
        "RES_DOCKER": "success",
        "RES_DIAGNOSTICS": "success",
    }
    env.update(overrides)
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", delete=False) as summary:
        summary_path = summary.name
    env["GITHUB_STEP_SUMMARY"] = summary_path
    try:
        return subprocess.run(
            ["bash", "-c", script],
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
    finally:
        try:
            os.unlink(summary_path)
        except OSError:
            pass


def main() -> int:
    workflow = WORKFLOW.read_text(encoding="utf-8")
    jobs = {
        name: job_block(workflow, name)
        for name in (
            "review-gate",
            "review-gate-base",
            "review-gate-verify",
            "go",
        )
    }

    # Pull-request trigger events and pinned actions.
    on_lines: list[str] = []
    in_on = False
    for line in workflow.splitlines():
        if line == "on:":
            in_on = True
            continue
        if in_on:
            if line and not line.startswith(" "):
                break
            on_lines.append(line)
    on_text = "\n".join(on_lines)
    check("pull_request:" in on_text, "CI exposes pull_request trigger")
    types_match = re.search(r"^\s+types:\s*\[([^\]]+)\]", on_text, re.MULTILINE)
    trigger_types = {
        item.strip()
        for item in (types_match.group(1).split(",") if types_match else [])
        if item.strip()
    }
    check(
        {"opened", "synchronize", "reopened", "labeled", "unlabeled"}.issubset(
            trigger_types
        ),
        "pull_request trigger reevaluates code and label changes",
        f"types={sorted(trigger_types)}",
    )
    probe_uses = workflow_action_uses(
        "    steps:\n"
        "      - uses: actions/checkout@v4\n"
        "      - uses: actions/setup-go@" + "1" * 40 + "\n"
    )
    check(
        len(probe_uses) == 2
        and unpinned_action_uses(probe_uses) == ["actions/checkout@v4"],
        "action pin matcher recognizes list-item uses and detects tag refs",
        f"uses={probe_uses} unpinned={unpinned_action_uses(probe_uses)}",
    )
    uses = workflow_action_uses(workflow)
    check(len(uses) > 0, "workflow declares action uses entries", f"count={len(uses)}")
    unpinned_uses = unpinned_action_uses(uses)
    check(
        not unpinned_uses,
        "all workflow actions are pinned to full SHAs",
        f"count={len(uses)} unpinned={','.join(unpinned_uses)}",
    )

    # Conformance lane invokes the new contract test itself.
    check(
        "python3 -B scripts/review-gate-ci-contract-test.py" in jobs["review-gate"],
        "review-gate conformance job runs the CI contract test",
    )

    # Base binding and policy drift are separate steps and fail closed.
    base = jobs["review-gate-base"]
    check(
        "if: github.event_name == 'pull_request'" in base,
        "review-gate-base runs only on pull_request",
    )
    check("fetch-depth: 0" in base, "review-gate-base fetches full history")
    base_permissions = permissions_map(base)
    check(
        base_permissions == {"contents": "read"},
        "review-gate-base has contents read-only permission",
        str(base_permissions),
    )
    check(
        "bash scripts/check-review-base-binding.sh" in base
        and '--base-sha "$BASE_SHA"' in base
        and '--head-sha "$HEAD_SHA"' in base
        and '--base-ref "$BASE_REF"' in base,
        "review-gate-base invokes the live base binding guard with explicit inputs",
    )
    check(
        "BASE_SHA: ${{ github.event.pull_request.base.sha }}" in base
        and "HEAD_SHA: ${{ github.event.pull_request.head.sha }}" in base
        and "BASE_REF: ${{ github.base_ref }}" in base,
        "review-gate-base binds guard inputs to the workflow event",
    )
    check(
        'git rev-parse --verify "refs/remotes/origin/${BASE_REF}^{commit}"' in base,
        "review-gate-base resolves the live remote base ref",
    )
    check(
        'git cat-file tree "${sha}^{tree}"' in base
        and 'git cat-file blob "${sha}:${path}"' in base
        and ".gira/config.yaml" in base
        and "config/independent-review-gate.v1.json" in base,
        "review-gate-base fails closed on missing trees or mandatory policy blobs",
    )
    check(
        "bash scripts/check-stale-base-policy.sh --base-sha \"$BASE_SHA\" --live-base-sha \"$LIVE_BASE_SHA\""
        in base,
        "review-gate-base runs canonical policy drift guard separately",
    )
    base_binding_step = step_run(base, "Check live base equality and head ancestry")
    policy_step = step_run(base, "Check stale base review policy drift")
    check(
        bool(base_binding_step)
        and bool(policy_step)
        and "bash scripts/check-review-base-binding.sh" in base_binding_step
        and "bash scripts/check-stale-base-policy.sh" not in base_binding_step
        and "bash scripts/check-stale-base-policy.sh" in policy_step
        and "bash scripts/check-review-base-binding.sh" not in policy_step,
        "review-gate-base runs base binding and policy drift in distinct steps",
    )
    check(
        "continue-on-error" not in base,
        "review-gate-base does not mask binding or policy failures",
    )

    # Trusted verifier is extracted from the PR base and receives explicit args.
    verify = jobs["review-gate-verify"]
    check(
        "if: github.event_name == 'pull_request'" in verify,
        "review-gate-verify runs only on pull_request",
    )
    check("fetch-depth: 0" in verify, "review-gate-verify fetches full history")
    verify_permissions = permissions_map(verify)
    check(
        verify_permissions
        == {"contents": "read", "issues": "read", "pull-requests": "read"},
        "review-gate-verify has read-only contents/issues/pull-requests permissions",
        str(verify_permissions),
    )
    check(
        'git show "${BASE_SHA}:scripts/ops/independent_review_gate.py"' in verify
        and '> "$RUNNER_TEMP/trusted_independent_review_gate.py"' in verify
        and 'test -s "$RUNNER_TEMP/trusted_independent_review_gate.py"' in verify,
        "review-gate-verify writes a non-empty trusted verifier copy",
    )
    extraction_env = re.search(
        r"Extract trusted verifier from the PR base commit.*?(?=      - name:)",
        verify,
        re.S,
    )
    extract_text = extraction_env.group(0) if extraction_env else ""
    check(
        "BASE_SHA: ${{ github.event.pull_request.base.sha }}" in extract_text,
        "trusted verifier extraction is bound to the PR base commit",
    )
    verify_step = step_run(
        verify, "Require an independent review receipt for this head"
    )
    check(
        "        env:\n          GH_TOKEN: ${{ github.token }}\n        run: |" in verify,
        "review-gate-verify passes GH_TOKEN through the environment",
    )
    check(
        "GH_TOKEN" not in verify_step and "github.token" not in verify_step,
        "review-gate-verify keeps GH_TOKEN out of inline shell",
    )
    check(
        "python3 -B \"$RUNNER_TEMP/trusted_independent_review_gate.py\" verify"
        in verify_step,
        "review-gate-verify executes the trusted verifier",
    )
    check(
        "scripts/ops/independent_review_gate.py verify" not in verify_step,
        "review-gate-verify does not execute a PR-controlled verifier path",
    )
    check(
        '--pr "${{ github.event.pull_request.number }}"' in verify_step
        and '--repo "${{ github.repository }}"' in verify_step
        and '--expect-head "${{ github.event.pull_request.head.sha }}"'
        in verify_step,
        "review-gate-verify passes explicit repo, PR, and event head arguments",
    )
    check(
        "continue-on-error" not in verify,
        "review-gate-verify does not mask verifier failures",
    )

    # Aggregate go check propagates base/verify job results, including exit 1/3.
    go_job = jobs["go"]
    needs_match = re.search(
        r"^    needs:\s*\[([^\]]+)\]", go_job, re.MULTILINE
    )
    needs = {
        item.strip()
        for item in (needs_match.group(1).split(",") if needs_match else [])
        if item.strip()
    }
    check(
        {
            "changes",
            "review-gate",
            "review-gate-base",
            "review-gate-verify",
            "governance",
            "go-tests",
            "postgres-integration",
            "docker-smoke",
            "diagnostics",
        }.issubset(needs),
        "aggregate go job depends on all required lanes",
        str(sorted(needs)),
    )
    check("if: always()" in go_job, "aggregate go job runs even when lanes fail")
    aggregate_script = step_run(go_job, "Evaluate selective CI gate")
    check(bool(aggregate_script), "aggregate gate step script is extractable")
    check(
        "RES_REVIEW_GATE_BASE: ${{ needs.review-gate-base.result }}" in go_job
        and "RES_REVIEW_GATE_VERIFY: ${{ needs.review-gate-verify.result }}"
        in go_job,
        "aggregate gate receives review-gate base and verify results",
    )
    check(
        "RES_POSTGRES_INTEGRATION: ${{ needs.postgres-integration.result }}"
        in go_job
        and '"postgres-integration:$RES_POSTGRES_INTEGRATION"' in aggregate_script,
        "aggregate gate receives and evaluates the PostgreSQL integration result",
    )
    check(
        "continue-on-error" not in go_job,
        "aggregate gate does not mask dependency failures",
    )

    if aggregate_script:
        cases = [
            (
                "pull_request_all_success",
                {},
                0,
                "",
            ),
            (
                "pull_request_verify_exit1_or_exit3_fails",
                {"RES_REVIEW_GATE_VERIFY": "failure"},
                1,
                "review-gate-verify job failed: failure",
            ),
            (
                "pull_request_base_failure_fails",
                {"RES_REVIEW_GATE_BASE": "failure"},
                1,
                "review-gate-base job failed: failure",
            ),
            (
                "pull_request_verify_skipped_fails",
                {"RES_REVIEW_GATE_VERIFY": "skipped"},
                1,
                "review-gate-verify job failed: skipped",
            ),
            (
                "push_skipped_gates_pass",
                {
                    "EVENT_NAME": "push",
                    "RES_REVIEW_GATE_BASE": "skipped",
                    "RES_REVIEW_GATE_VERIFY": "skipped",
                },
                0,
                "",
            ),
            (
                "push_non_skipped_verify_fails",
                {
                    "EVENT_NAME": "push",
                    "RES_REVIEW_GATE_BASE": "skipped",
                    "RES_REVIEW_GATE_VERIFY": "success",
                },
                1,
                "pull-request-only review gates must be skipped",
            ),
            (
                "pull_request_test_failure_fails",
                {"RES_GO_TESTS": "failure"},
                1,
                "job go-tests did not succeed: failure",
            ),
            (
                "postgres_integration_failure_fails",
                {"RES_POSTGRES_INTEGRATION": "failure"},
                1,
                "job postgres-integration did not succeed: failure",
            ),
            (
                "postgres_integration_cancelled_fails",
                {"RES_POSTGRES_INTEGRATION": "cancelled"},
                1,
                "job postgres-integration did not succeed: cancelled",
            ),
            (
                "pull_request_race_shards_failure_fails",
                {"RES_GO_RACE_SHARDS": "failure"},
                1,
                "job go-race-health-shards did not succeed: failure",
            ),
            (
                "pull_request_race_shard_verify_failure_fails",
                {"RES_GO_RACE_VERIFY": "failure"},
                1,
                "job go-race-health-shard-verify did not succeed: failure",
            ),
            (
                "pull_request_race_shards_skipped_pass",
                {"RES_GO_RACE_SHARDS": "skipped", "RES_GO_RACE_VERIFY": "skipped"},
                0,
                "",
            ),
            (
                "docs_only_skipped_lanes_pass",
                {
                    "REASON": "docs_only",
                    "DOCS_ONLY": "true",
                    "RES_GOVERNANCE": "skipped",
                    "RES_GO_TESTS": "skipped",
                    "RES_POSTGRES_INTEGRATION": "skipped",
                    "RES_GO_RACE_SHARDS": "skipped",
                    "RES_GO_RACE_VERIFY": "skipped",
                    "RES_DOCKER": "skipped",
                    "RES_DIAGNOSTICS": "skipped",
                },
                0,
                "",
            ),
        ]
        for name, overrides, expected_rc, expected_stderr in cases:
            result = run_aggregate(aggregate_script, overrides)
            check(
                result.returncode == expected_rc,
                f"aggregate step {name} exits {expected_rc}",
                f"rc={result.returncode} stderr={result.stderr.strip()}",
            )
            if expected_stderr:
                check(
                    expected_stderr in result.stderr,
                    f"aggregate step {name} reports diagnostic",
                    result.stderr.strip(),
                )

    # Imported upstream copies stay byte-identical to the pinned verified source.
    for relative, expected in UPSTREAM_HASH_PINS.items():
        path = ROOT / relative
        try:
            digest = hashlib.sha256(path.read_bytes()).hexdigest()
        except OSError as exc:
            check(False, f"pinned file readable: {relative}", str(exc))
            continue
        check(
            digest == expected,
            f"pinned upstream digest matches: {relative}",
            f"got={digest}",
        )

    print(f"SUMMARY: PASS={PASS} FAIL={FAIL}")
    return 1 if FAIL else 0


if __name__ == "__main__":
    raise SystemExit(main())
