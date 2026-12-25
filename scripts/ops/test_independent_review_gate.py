#!/usr/bin/env python3
"""Conformance suite for the repository-local independent review gate.

Runs with the standard library only and exits non-zero on any failure, so CI
can execute it as a dedicated check.  Every fixture is injected through the
evaluation function; the operational CLI exposes no file-override flags.
"""

from __future__ import annotations

import contextlib
import io
import json
import os
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

import independent_review_gate as gate  # noqa: E402

REPO = "StatPan/datapan-data"
HEAD = "a" * 40
BASE = "b" * 40
OLD_HEAD = "c" * 40
PR_NUMBER = 1692
CRITERIA = (
    "the command exits zero",
    "the observed row count is three",
)

CASES: list[tuple[str, object]] = []


def case(func):
    CASES.append((func.__name__, func))
    return func


def policy(
    recorders: tuple[str, ...] = ("StatPan",), branches: tuple[str, ...] = ("main",)
) -> gate.Policy:
    return gate.Policy(allowed_recorders=recorders, allowed_base_branches=branches)


def make_pr(
    *,
    number: int = PR_NUMBER,
    head: str = HEAD,
    base: str = BASE,
    base_ref: str = "main",
    body: str | None = "Closes #1691",
) -> dict[str, object]:
    return {
        "number": number,
        "head": {"sha": head},
        "base": {"sha": base, "ref": base_ref, "repo": {"full_name": REPO}},
        "body": body,
    }


def ac_finding(index: int, **overrides: object) -> dict[str, object]:
    summary = (
        f"condition={CRITERIA[index - 1]}\n"
        "command=uv run python -m app --check\n"
        "input=fixture-input\n"
        "observed=exit 0; output has 3 rows\n"
        "environment=real\n"
        "counter=if broken, exit 1 and 0 rows would appear\n"
    )
    finding: dict[str, object] = {
        "id": f"AC-{index}",
        "severity": "non_blocking",
        "status": "open",
        "summary": summary,
        "evidence_refs": [f"https://example.test/evidence/ac{index}"],
    }
    finding.update(overrides)
    return finding


def make_receipt(**overrides: object) -> dict[str, object]:
    receipt: dict[str, object] = {
        "schema_version": gate.RECEIPT_SCHEMA,
        "repository": REPO,
        "pull_request": PR_NUMBER,
        "head_sha": HEAD,
        "base_ref": "main",
        "base_sha": BASE,
        "verdict": "GO",
        "reviewer": {
            "id": "reviewer-run-1",
            "kind": "ai",
            "run_ref": "https://example.test/runs/reviewer-1",
        },
        "implementer": {
            "id": "implementer-run-1",
            "kind": "ai",
            "run_ref": "https://example.test/runs/implementer-1",
        },
        "recorder": "StatPan",
        "independent": True,
        "evidence_refs": ["https://example.test/evidence/1"],
        "findings": [ac_finding(1), ac_finding(2)],
        "limitations": ["실제 엔드포인트와 실제 입력으로 확인했다."],
    }
    receipt.update(overrides)
    return receipt


def make_review(
    receipt: dict[str, object] | None = None,
    *,
    review_id: int = 100,
    state: str = "COMMENTED",
    login: str = "StatPan",
    commit: str = HEAD,
    submitted: str = "2026-12-23T10:00:00Z",
    body: str | None = None,
) -> dict[str, object]:
    if body is None:
        payload = receipt if receipt is not None else make_receipt()
        body = gate.RECEIPT_MARKER + "\n" + json.dumps(payload, ensure_ascii=False)
    return {
        "id": review_id,
        "state": state,
        "commit_id": commit,
        "body": body,
        "submitted_at": submitted,
        "user": {"login": login},
    }


def evaluate(
    *,
    pr: dict[str, object] | None = None,
    reviews: object | None = None,
    policy_value: gate.Policy | None = None,
    policy_error: str | None = None,
    criteria: list[str] | None = None,
) -> gate.GateResult:
    return gate.evaluate_pr_gate(
        repo=REPO,
        pr=pr if pr is not None else make_pr(),
        reviews=reviews if reviews is not None else [make_review()],
        policy=policy_value if policy_value is not None else policy(),
        policy_error=policy_error,
        acceptance_criteria=list(CRITERIA) if criteria is None else criteria,
    )


def expect(result: gate.GateResult, code: int, reason: str) -> None:
    assert result.code == code, (
        f"expected code {code}, got {result.code} ({result.reason})"
    )
    assert result.reason == reason, f"expected reason {reason}, got {result.reason}"


def forbidden_words_present(text: str) -> bool:
    return any(word in text for word in gate.FORBIDDEN_REQUEST_WORDS)


class _Patched:
    def __init__(self, **replacements: object) -> None:
        self.replacements = replacements
        self.originals: dict[str, object] = {}

    def __enter__(self) -> None:
        for name, value in self.replacements.items():
            self.originals[name] = getattr(gate, name)
            setattr(gate, name, value)
        return None

    def __exit__(self, *_exc: object) -> None:
        for name, value in self.originals.items():
            setattr(gate, name, value)


def run_cli(arguments: list[str]) -> tuple[int, str, str]:
    stdout = io.StringIO()
    stderr = io.StringIO()
    with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
        code = gate.main(arguments)
    return code, stdout.getvalue(), stderr.getvalue()


# ---------------------------------------------------------------------------
# Policy parsing
# ---------------------------------------------------------------------------


@case
def policy_valid() -> None:
    parsed, error = gate.parse_policy(
        json.dumps(
            {
                "schema_version": gate.POLICY_SCHEMA,
                "policy": gate.POLICY_VALUE,
                "allowed_recorders": ["StatPan"],
                "allowed_base_branches": ["main"],
            }
        )
    )
    assert error is None and parsed is not None
    assert parsed.allowed_recorders == ("StatPan",)


@case
def policy_unknown_field_is_ignored_like_gira() -> None:
    parsed, error = gate.parse_policy(
        json.dumps(
            {
                "schema_version": gate.POLICY_SCHEMA,
                "policy": gate.POLICY_VALUE,
                "allowed_recorders": ["StatPan"],
                "allowed_base_branches": ["main"],
                "extra": True,
            }
        )
    )
    assert error is None and parsed is not None


@case
def policy_missing_field_rejected() -> None:
    _, error = gate.parse_policy(
        json.dumps(
            {
                "schema_version": gate.POLICY_SCHEMA,
                "policy": gate.POLICY_VALUE,
                "allowed_recorders": ["StatPan"],
            }
        )
    )
    assert error == "policy_invalid_fields"


@case
def policy_wrong_schema_rejected() -> None:
    _, error = gate.parse_policy(
        json.dumps(
            {
                "schema_version": "independent-review-gate/v2",
                "policy": gate.POLICY_VALUE,
                "allowed_recorders": ["StatPan"],
                "allowed_base_branches": ["main"],
            }
        )
    )
    assert error == "policy_invalid_schema_version"


@case
def policy_wrong_policy_value_rejected() -> None:
    _, error = gate.parse_policy(
        json.dumps(
            {
                "schema_version": gate.POLICY_SCHEMA,
                "policy": "none",
                "allowed_recorders": ["StatPan"],
                "allowed_base_branches": ["main"],
            }
        )
    )
    assert error == "policy_invalid_policy"


@case
def policy_invalid_login_rejected() -> None:
    _, error = gate.parse_policy(
        json.dumps(
            {
                "schema_version": gate.POLICY_SCHEMA,
                "policy": gate.POLICY_VALUE,
                "allowed_recorders": ["-bad-"],
                "allowed_base_branches": ["main"],
            }
        )
    )
    assert error == "policy_invalid_recorders"


@case
def policy_duplicate_login_rejected_case_insensitively() -> None:
    _, error = gate.parse_policy(
        json.dumps(
            {
                "schema_version": gate.POLICY_SCHEMA,
                "policy": gate.POLICY_VALUE,
                "allowed_recorders": ["StatPan", "statpan"],
                "allowed_base_branches": ["main"],
            }
        )
    )
    assert error == "policy_duplicate_recorders"


@case
def policy_repeated_key_rejected() -> None:
    _, error = gate.parse_policy(
        '{"schema_version": "independent-review-gate/v1", '
        '"policy": "required_or_recorded_independent", '
        '"allowed_recorders": ["StatPan"], '
        '"allowed_base_branches": ["main"], '
        '"allowed_recorders": ["SomeoneElse"]}'
    )
    assert error == "policy_duplicate_keys"


@case
def policy_repeated_key_rejected_inside_nested_object() -> None:
    _, error = gate.parse_policy(
        '{"schema_version": "independent-review-gate/v1", '
        '"policy": "required_or_recorded_independent", '
        '"allowed_recorders": ["StatPan"], '
        '"allowed_base_branches": ["main"], '
        '"extra": {"a": 1, "a": 2}}'
    )
    assert error == "policy_duplicate_keys"


@case
def policy_case_varying_duplicate_key_rejected() -> None:
    _, error = gate.parse_policy(
        '{"schema_version": "independent-review-gate/v1", '
        '"policy": "required_or_recorded_independent", '
        '"allowed_recorders": ["StatPan"], '
        '"allowed_base_branches": ["main"], '
        '"Policy": "required_or_recorded_independent"}'
    )
    assert error == "policy_duplicate_keys"


@case
def policy_non_ascii_key_rejected() -> None:
    _, error = gate.parse_policy(
        '{"schema_version": "independent-review-gate/v1", '
        '"policy": "required_or_recorded_independent", '
        '"allowed_recorders": ["StatPan"], '
        '"allowed_base_branches": ["main"], '
        '"메모": "설명"}'
    )
    assert error == "policy_invalid_keys"


@case
def policy_schema_version_type_mismatch_rejected() -> None:
    _, error = gate.parse_policy(
        json.dumps(
            {
                "schema_version": 1,
                "policy": gate.POLICY_VALUE,
                "allowed_recorders": ["StatPan"],
                "allowed_base_branches": ["main"],
            }
        )
    )
    assert error == "policy_invalid_schema_version"


@case
def policy_recorders_type_mismatch_rejected() -> None:
    _, error = gate.parse_policy(
        json.dumps(
            {
                "schema_version": gate.POLICY_SCHEMA,
                "policy": gate.POLICY_VALUE,
                "allowed_recorders": "StatPan",
                "allowed_base_branches": ["main"],
            }
        )
    )
    assert error == "policy_invalid_recorders"


@case
def policy_branches_type_mismatch_rejected() -> None:
    _, error = gate.parse_policy(
        json.dumps(
            {
                "schema_version": gate.POLICY_SCHEMA,
                "policy": gate.POLICY_VALUE,
                "allowed_recorders": ["StatPan"],
                "allowed_base_branches": {"main": True},
            }
        )
    )
    assert error == "policy_invalid_branches"


@case
def policy_empty_branch_rejected() -> None:
    _, error = gate.parse_policy(
        json.dumps(
            {
                "schema_version": gate.POLICY_SCHEMA,
                "policy": gate.POLICY_VALUE,
                "allowed_recorders": ["StatPan"],
                "allowed_base_branches": [""],
            }
        )
    )
    assert error == "policy_invalid_branches"


@case
def policy_empty_recorders_rejected() -> None:
    _, error = gate.parse_policy(
        json.dumps(
            {
                "schema_version": gate.POLICY_SCHEMA,
                "policy": gate.POLICY_VALUE,
                "allowed_recorders": [],
                "allowed_base_branches": ["main"],
            }
        )
    )
    assert error == "policy_invalid_recorders"


@case
def policy_empty_branches_rejected() -> None:
    _, error = gate.parse_policy(
        json.dumps(
            {
                "schema_version": gate.POLICY_SCHEMA,
                "policy": gate.POLICY_VALUE,
                "allowed_recorders": ["StatPan"],
                "allowed_base_branches": [],
            }
        )
    )
    assert error == "policy_invalid_branches"


# ---------------------------------------------------------------------------
# Gate outcomes
# ---------------------------------------------------------------------------


@case
def current_go_confirmed() -> None:
    expect(evaluate(), gate.EXIT_CONFIRMED, "recorded_review_go")


@case
def no_review_is_unobservable() -> None:
    expect(evaluate(reviews=[]), gate.EXIT_UNOBSERVABLE, "recorded_review_absent")


@case
def untrusted_recorder_is_ignored() -> None:
    review = make_review(login="SomeoneElse")
    expect(evaluate(reviews=[review]), gate.EXIT_UNOBSERVABLE, "recorded_review_absent")


@case
def policy_unreadable_is_unobservable() -> None:
    expect(
        evaluate(policy_error="policy_unreadable"),
        gate.EXIT_UNOBSERVABLE,
        "policy_unreadable",
    )


@case
def invalid_pr_binding_is_unobservable() -> None:
    pr = make_pr(head="not-a-sha")
    expect(evaluate(pr=pr), gate.EXIT_UNOBSERVABLE, "pr_binding_unreadable")


@case
def invalid_review_payload_is_unobservable() -> None:
    expect(
        evaluate(reviews="not-a-list"),
        gate.EXIT_UNOBSERVABLE,
        "review_evidence_unreadable",
    )


@case
def relevant_review_without_timestamp_is_unobservable() -> None:
    review = make_review(submitted="not-a-time")
    expect(
        evaluate(reviews=[review]), gate.EXIT_UNOBSERVABLE, "review_evidence_unreadable"
    )


@case
def active_changes_requested_blocks() -> None:
    blocked = {
        "id": 90,
        "state": "CHANGES_REQUESTED",
        "commit_id": HEAD,
        "body": "",
        "submitted_at": "2026-12-23T09:00:00Z",
        "user": {"login": "StatPan"},
    }
    expect(
        evaluate(reviews=[blocked, make_review()]),
        gate.EXIT_REJECTED,
        "changes_requested",
    )


@case
def later_dismissal_clears_changes_requested() -> None:
    blocked = {
        "id": 90,
        "state": "CHANGES_REQUESTED",
        "commit_id": HEAD,
        "body": "",
        "submitted_at": "2026-12-23T09:00:00Z",
        "user": {"login": "StatPan"},
    }
    dismissed = {
        "id": 91,
        "state": "DISMISSED",
        "commit_id": HEAD,
        "body": "",
        "submitted_at": "2026-12-23T09:30:00Z",
        "user": {"login": "StatPan"},
    }
    expect(
        evaluate(reviews=[blocked, dismissed, make_review()]),
        gate.EXIT_CONFIRMED,
        "recorded_review_go",
    )


@case
def go_with_open_blocking_is_invalid() -> None:
    receipt = make_receipt(
        findings=[
            ac_finding(1),
            ac_finding(2),
            {
                "id": "F1",
                "severity": "blocking",
                "status": "open",
                "summary": "깨진 동작",
                "evidence_refs": [],
            },
        ]
    )
    expect(
        evaluate(reviews=[make_review(receipt)]),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )


@case
def blocked_without_open_blocking_is_invalid() -> None:
    receipt = make_receipt(verdict="BLOCKED")
    expect(
        evaluate(reviews=[make_review(receipt)]),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )


@case
def current_blocked_is_rejected() -> None:
    receipt = make_receipt(
        verdict="BLOCKED",
        findings=[
            ac_finding(1),
            ac_finding(2),
            {
                "id": "F1",
                "severity": "blocking",
                "status": "open",
                "summary": "깨진 동작",
                "evidence_refs": [],
            },
        ],
    )
    expect(
        evaluate(reviews=[make_review(receipt)]),
        gate.EXIT_REJECTED,
        "recorded_review_blocked",
    )


@case
def stale_head_is_unobservable() -> None:
    receipt = make_receipt(head_sha=OLD_HEAD)
    review = make_review(receipt, commit=OLD_HEAD)
    expect(evaluate(reviews=[review]), gate.EXIT_UNOBSERVABLE, "recorded_review_stale")


@case
def stale_base_is_unobservable() -> None:
    receipt = make_receipt(base_sha="d" * 40)
    expect(
        evaluate(reviews=[make_review(receipt)]),
        gate.EXIT_UNOBSERVABLE,
        "recorded_review_stale",
    )


@case
def stale_base_ref_is_unobservable() -> None:
    receipt = make_receipt(base_ref="release")
    expect(
        evaluate(reviews=[make_review(receipt)]),
        gate.EXIT_UNOBSERVABLE,
        "recorded_review_stale",
    )


@case
def stale_go_does_not_override_current_go() -> None:
    old = make_review(
        make_receipt(head_sha=OLD_HEAD),
        review_id=50,
        commit=OLD_HEAD,
        submitted="2026-12-23T08:00:00Z",
    )
    expect(
        evaluate(reviews=[old, make_review()]),
        gate.EXIT_CONFIRMED,
        "recorded_review_go",
    )


@case
def receipt_as_approved_review_is_invalid() -> None:
    expect(
        evaluate(reviews=[make_review(state="APPROVED")]),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )


@case
def review_commit_mismatch_is_invalid() -> None:
    expect(
        evaluate(reviews=[make_review(commit=OLD_HEAD)]),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )


@case
def unknown_receipt_field_is_invalid() -> None:
    receipt = make_receipt(extra="x")
    expect(
        evaluate(reviews=[make_review(receipt)]),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )


@case
def trailing_json_is_invalid() -> None:
    body = gate.RECEIPT_MARKER + "\n" + json.dumps(make_receipt()) + "\n{}"
    expect(
        evaluate(reviews=[make_review(body=body)]),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )


@case
def non_https_evidence_is_invalid() -> None:
    receipt = make_receipt(evidence_refs=["http://example.test/evidence"])
    expect(
        evaluate(reviews=[make_review(receipt)]),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )


@case
def userinfo_evidence_is_invalid() -> None:
    receipt = make_receipt(evidence_refs=["https://user@example.test/evidence"])
    expect(
        evaluate(reviews=[make_review(receipt)]),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )


@case
def empty_limitations_is_invalid() -> None:
    receipt = make_receipt(limitations=[" "])
    expect(
        evaluate(reviews=[make_review(receipt)]),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )


@case
def empty_evidence_refs_is_invalid() -> None:
    receipt = make_receipt(evidence_refs=[])
    expect(
        evaluate(reviews=[make_review(receipt)]),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )


@case
def duplicate_finding_ids_are_invalid() -> None:
    finding = {
        "id": "F1",
        "severity": "non_blocking",
        "status": "open",
        "summary": "메모",
        "evidence_refs": [],
    }
    receipt = make_receipt(
        findings=[ac_finding(1), ac_finding(2), finding, dict(finding)]
    )
    expect(
        evaluate(reviews=[make_review(receipt)]),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )


@case
def resolved_finding_without_evidence_is_invalid() -> None:
    finding = {
        "id": "F1",
        "severity": "blocking",
        "status": "resolved",
        "summary": "메모",
        "evidence_refs": [],
    }
    receipt = make_receipt(findings=[ac_finding(1), ac_finding(2), finding])
    expect(
        evaluate(reviews=[make_review(receipt)]),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )


@case
def same_reviewer_and_implementer_id_is_invalid() -> None:
    receipt = make_receipt(
        reviewer={"id": "same", "kind": "ai", "run_ref": "https://example.test/r/1"},
        implementer={"id": "SAME", "kind": "ai", "run_ref": "https://example.test/i/1"},
    )
    expect(
        evaluate(reviews=[make_review(receipt)]),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )


@case
def same_run_ref_is_invalid() -> None:
    receipt = make_receipt(
        reviewer={"id": "r1", "kind": "ai", "run_ref": "https://example.test/run"},
        implementer={"id": "i1", "kind": "ai", "run_ref": "https://example.test/RUN"},
    )
    expect(
        evaluate(reviews=[make_review(receipt)]),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )


@case
def invalid_identity_kind_is_invalid() -> None:
    receipt = make_receipt(
        reviewer={"id": "r1", "kind": "robot", "run_ref": "https://example.test/r/1"}
    )
    expect(
        evaluate(reviews=[make_review(receipt)]),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )


@case
def duplicate_supersedes_is_invalid() -> None:
    receipt = make_receipt(supersedes_review_ids=[1, 1])
    expect(
        evaluate(reviews=[make_review(receipt)]),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )


@case
def negative_supersedes_is_invalid() -> None:
    receipt = make_receipt(supersedes_review_ids=[0])
    expect(
        evaluate(reviews=[make_review(receipt)]),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )


@case
def recorder_mismatch_is_invalid() -> None:
    receipt = make_receipt(recorder="other-user")
    expect(
        evaluate(reviews=[make_review(receipt)]),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )


@case
def repository_mismatch_is_invalid() -> None:
    receipt = make_receipt(repository="StatPan/other")
    expect(
        evaluate(reviews=[make_review(receipt)]),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )


@case
def pull_request_mismatch_is_invalid() -> None:
    receipt = make_receipt(pull_request=1)
    expect(
        evaluate(reviews=[make_review(receipt)]),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )


@case
def open_blocking_finding_persists_across_later_go() -> None:
    blocked_receipt = make_receipt(
        verdict="BLOCKED",
        findings=[
            ac_finding(1),
            ac_finding(2),
            {
                "id": "F1",
                "severity": "blocking",
                "status": "open",
                "summary": "깨진 동작",
                "evidence_refs": [],
            },
        ],
    )
    blocked = make_review(
        blocked_receipt, review_id=100, submitted="2026-12-23T09:00:00Z"
    )
    later_go = make_review(
        make_receipt(), review_id=200, submitted="2026-12-23T10:00:00Z"
    )
    expect(
        evaluate(reviews=[blocked, later_go]),
        gate.EXIT_REJECTED,
        "recorded_review_blocked",
    )


@case
def resolution_with_evidence_clears_blocking_finding() -> None:
    blocked_receipt = make_receipt(
        verdict="BLOCKED",
        findings=[
            ac_finding(1),
            ac_finding(2),
            {
                "id": "F1",
                "severity": "blocking",
                "status": "open",
                "summary": "깨진 동작",
                "evidence_refs": [],
            },
        ],
    )
    resolve_receipt = make_receipt(
        findings=[
            ac_finding(1),
            ac_finding(2),
            {
                "id": "F1",
                "severity": "blocking",
                "status": "resolved",
                "summary": "수정 후 재현 불가 확인",
                "evidence_refs": ["https://example.test/evidence/fix"],
            },
        ]
    )
    blocked = make_review(
        blocked_receipt, review_id=100, submitted="2026-12-23T09:00:00Z"
    )
    resolved = make_review(
        resolve_receipt, review_id=200, submitted="2026-12-23T10:00:00Z"
    )
    expect(
        evaluate(reviews=[blocked, resolved]), gate.EXIT_CONFIRMED, "recorded_review_go"
    )


@case
def malformed_receipt_persists_until_superseded() -> None:
    malformed = make_review(
        make_receipt(extra="x"), review_id=100, submitted="2026-12-23T09:00:00Z"
    )
    later_go = make_review(
        make_receipt(), review_id=200, submitted="2026-12-23T10:00:00Z"
    )
    expect(
        evaluate(reviews=[malformed, later_go]),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )

    superseding = make_review(
        make_receipt(supersedes_review_ids=[100]),
        review_id=300,
        submitted="2026-12-23T11:00:00Z",
    )
    expect(
        evaluate(reviews=[malformed, superseding]),
        gate.EXIT_CONFIRMED,
        "recorded_review_go",
    )


@case
def superseding_another_recorders_review_is_invalid() -> None:
    foreign = make_review(make_receipt(extra="x"), review_id=100, login="someone-else")
    superseding = make_review(make_receipt(supersedes_review_ids=[100]), review_id=200)
    expect(
        evaluate(reviews=[foreign, superseding]),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )


@case
def base_branch_not_allowed_is_rejected() -> None:
    expect(
        evaluate(policy_value=policy(branches=("release",))),
        gate.EXIT_REJECTED,
        "policy_base_branch_not_allowed",
    )


@case
def go_without_acceptance_evidence_is_invalid() -> None:
    receipt = make_receipt(findings=[])
    expect(
        evaluate(reviews=[make_review(receipt)]),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )


@case
def go_without_full_acceptance_coverage_is_invalid() -> None:
    receipt = make_receipt(findings=[ac_finding(1)])
    expect(
        evaluate(reviews=[make_review(receipt)]),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )


@case
def go_with_mismatched_acceptance_condition_is_invalid() -> None:
    mismatch = ac_finding(
        1,
        summary=(
            "condition=a different condition\n"
            "command=uv run python -m app --check\n"
            "observed=exit 0\n"
            "environment=real\n"
            "counter=exit 1 would appear\n"
        ),
    )
    receipt = make_receipt(findings=[mismatch, ac_finding(2)])
    expect(
        evaluate(reviews=[make_review(receipt)]),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )


@case
def go_without_acceptance_evidence_refs_is_invalid() -> None:
    receipt = make_receipt(findings=[ac_finding(1, evidence_refs=[]), ac_finding(2)])
    expect(
        evaluate(reviews=[make_review(receipt)]),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )


@case
def go_without_observed_output_is_invalid() -> None:
    missing = ac_finding(
        1,
        summary=(
            f"condition={CRITERIA[0]}\n"
            "command=uv run python -m app --check\n"
            "environment=real\n"
            "counter=exit 1 would appear\n"
        ),
    )
    receipt = make_receipt(findings=[missing, ac_finding(2)])
    expect(
        evaluate(reviews=[make_review(receipt)]),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )


@case
def go_with_substitute_environment_without_scope_is_invalid() -> None:
    substitute = ac_finding(
        1,
        summary=(
            f"condition={CRITERIA[0]}\n"
            "command=uv run python -m app --check\n"
            "observed=exit 0\n"
            "environment=substitute\n"
            "counter=exit 1 would appear\n"
        ),
    )
    receipt = make_receipt(findings=[substitute, ac_finding(2)])
    expect(
        evaluate(reviews=[make_review(receipt)]),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )


@case
def go_with_substitute_environment_and_scope_is_confirmed() -> None:
    substitute = ac_finding(
        1,
        summary=(
            f"condition={CRITERIA[0]}\n"
            "command=uv run python -m app --check\n"
            "observed=exit 0 on the staging copy\n"
            "environment=substitute\n"
            "scope=staging copy only; production endpoint not observed\n"
            "counter=exit 1 would appear\n"
        ),
    )
    receipt = make_receipt(findings=[substitute, ac_finding(2)])
    expect(
        evaluate(reviews=[make_review(receipt)]),
        gate.EXIT_CONFIRMED,
        "recorded_review_go",
    )


@case
def unavailable_acceptance_criteria_is_unobservable() -> None:
    expect(
        evaluate(criteria=[]),
        gate.EXIT_UNOBSERVABLE,
        "acceptance_criteria_unavailable",
    )


@case
def blank_acceptance_criteria_is_unobservable() -> None:
    expect(
        evaluate(criteria=[""]),
        gate.EXIT_UNOBSERVABLE,
        "acceptance_criteria_unavailable",
    )


@case
def open_blocking_acceptance_condition_is_rejected() -> None:
    receipt = make_receipt(
        verdict="BLOCKED",
        findings=[
            ac_finding(1, severity="blocking", status="open"),
            ac_finding(2),
        ],
    )
    expect(
        evaluate(reviews=[make_review(receipt)]),
        gate.EXIT_REJECTED,
        "recorded_review_blocked",
    )


@case
def non_blocking_resolved_without_prior_open_is_a_noop_like_gira() -> None:
    # Issue #1713: gira skips non-blocking findings, so a receipt whose
    # acceptance item is non_blocking+resolved without an earlier open is
    # valid for gira.  The repository gate must agree instead of marking it
    # malformed.
    receipt = make_receipt(
        findings=[
            ac_finding(1, severity="non_blocking", status="resolved"),
            ac_finding(2),
        ]
    )
    expect(
        evaluate(reviews=[make_review(receipt)]),
        gate.EXIT_CONFIRMED,
        "recorded_review_go",
    )


@case
def non_blocking_resolved_cannot_close_a_blocking_open_like_gira() -> None:
    blocked_receipt = make_receipt(
        verdict="BLOCKED",
        findings=[
            ac_finding(1, severity="blocking", status="open"),
            ac_finding(2),
        ],
    )
    resolve_receipt = make_receipt(
        findings=[
            ac_finding(1, severity="non_blocking", status="resolved"),
            ac_finding(2),
        ]
    )
    expect(
        evaluate(
            reviews=[
                make_review(
                    blocked_receipt, review_id=100, submitted="2026-12-23T09:00:00Z"
                ),
                make_review(
                    resolve_receipt, review_id=200, submitted="2026-12-23T10:00:00Z"
                ),
            ]
        ),
        gate.EXIT_REJECTED,
        "recorded_review_blocked",
    )


@case
def blocking_resolved_cannot_close_a_non_blocking_open_like_gira() -> None:
    prior_receipt = make_receipt(findings=[ac_finding(1), ac_finding(2)])
    resolve_receipt = make_receipt(
        findings=[
            ac_finding(1, severity="blocking", status="resolved"),
            ac_finding(2),
        ]
    )
    expect(
        evaluate(
            reviews=[
                make_review(
                    prior_receipt, review_id=100, submitted="2026-12-23T09:00:00Z"
                ),
                make_review(
                    resolve_receipt, review_id=200, submitted="2026-12-23T10:00:00Z"
                ),
            ]
        ),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )


@case
def go_with_non_blocking_resolved_item_still_covers_acceptance_evidence() -> None:
    covered = make_receipt(
        reviewer={
            "id": "reviewer-run-2",
            "kind": "ai",
            "run_ref": "https://example.test/runs/reviewer-2",
        },
        findings=[
            ac_finding(1, severity="non_blocking", status="resolved"),
            ac_finding(2),
        ],
    )
    blocked = make_receipt(
        verdict="BLOCKED",
        reviewer={
            "id": "reviewer-run-3",
            "kind": "ai",
            "run_ref": "https://example.test/runs/reviewer-3",
        },
        findings=[ac_finding(1, severity="blocking", status="open"), ac_finding(2)],
    )
    resolve_receipt = make_receipt(
        reviewer={
            "id": "reviewer-run-3",
            "kind": "ai",
            "run_ref": "https://example.test/runs/reviewer-3",
        },
        findings=[ac_finding(1, severity="blocking", status="resolved"), ac_finding(2)],
    )
    expect(
        evaluate(
            reviews=[
                make_review(covered, review_id=100, submitted="2026-12-23T09:00:00Z"),
                make_review(blocked, review_id=200, submitted="2026-12-23T10:00:00Z"),
                make_review(
                    resolve_receipt, review_id=300, submitted="2026-12-23T11:00:00Z"
                ),
            ]
        ),
        gate.EXIT_CONFIRMED,
        "recorded_review_go",
    )


@case
def blocking_resolved_without_prior_open_is_still_invalid() -> None:
    receipt = make_receipt(
        findings=[
            ac_finding(1, severity="blocking", status="resolved"),
            ac_finding(2),
        ]
    )
    expect(
        evaluate(reviews=[make_review(receipt)]),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )


@case
def resolving_an_acceptance_condition_allows_go() -> None:
    blocked_receipt = make_receipt(
        verdict="BLOCKED",
        findings=[
            ac_finding(1, severity="blocking", status="open"),
            ac_finding(2),
        ],
    )
    resolved_receipt = make_receipt(
        findings=[
            ac_finding(1, severity="blocking", status="resolved"),
            ac_finding(2),
        ]
    )
    blocked = make_review(
        blocked_receipt, review_id=100, submitted="2026-12-23T09:00:00Z"
    )
    resolved = make_review(
        resolved_receipt, review_id=200, submitted="2026-12-23T10:00:00Z"
    )
    expect(
        evaluate(reviews=[blocked, resolved]),
        gate.EXIT_CONFIRMED,
        "recorded_review_go",
    )


@case
def parse_acceptance_criteria_extracts_checked_and_unchecked_items() -> None:
    body = (
        "## Goal\n- [ ] not a criterion\n"
        "## Acceptance Criteria\n"
        "- [ ] first condition\n"
        "- [x] second condition\n"
        "## Notes\n"
        "- [ ] outside the section\n"
    )
    assert gate.parse_acceptance_criteria(body) == [
        "first condition",
        "second condition",
    ]


@case
def parse_acceptance_criteria_requires_a_heading() -> None:
    assert gate.parse_acceptance_criteria("- [ ] orphan item\n") == []


@case
def repository_policy_file_parses() -> None:
    root = Path(__file__).resolve().parents[2]
    raw = (root / gate.POLICY_PATH).read_text(encoding="utf-8")
    parsed, error = gate.parse_policy(raw)
    assert error is None and parsed is not None
    assert parsed.allowed_base_branches == ("main",)


@case
def repository_schema_constants_match_the_gate() -> None:
    root = Path(__file__).resolve().parents[2]
    schema = json.loads(
        (root / "config/independent-review-gate.v1.schema.json").read_text(
            encoding="utf-8"
        )
    )
    properties = schema["properties"]
    assert properties["schema_version"]["const"] == gate.POLICY_SCHEMA
    assert properties["policy"]["const"] == gate.POLICY_VALUE
    assert set(schema["required"]) == {
        "schema_version",
        "policy",
        "allowed_recorders",
        "allowed_base_branches",
    }


# ---------------------------------------------------------------------------
# CLI boundaries
# ---------------------------------------------------------------------------


@case
def verify_rejects_file_override_flags() -> None:
    code, _stdout, _stderr = run_cli(
        ["verify", "--pr", "1", "--pr-head-file", "/tmp/pr.json"]
    )
    assert code == gate.EXIT_USAGE


@case
def verify_rejects_caller_supplied_head() -> None:
    code, _stdout, _stderr = run_cli(["verify", "--pr", "1", "--head", HEAD])
    assert code == gate.EXIT_USAGE


@case
def verify_rejects_comments_file_flag() -> None:
    code, _stdout, _stderr = run_cli(
        ["verify", "--pr", "1", "--comments-file", "/tmp/comments.json"]
    )
    assert code == gate.EXIT_USAGE


@case
def request_dry_run_is_single_line_without_verdict_words() -> None:
    with _Patched(
        resolve_repo=lambda _given: REPO, fetch_pr=lambda _repo, _ref: make_pr()
    ):
        code, stdout, stderr = run_cli(
            [
                "request",
                "--pr",
                str(PR_NUMBER),
                "--ticket",
                "1691",
                "--implementer-run-id",
                "impl-run-9",
                "--scope",
                "review gate",
                "--acceptance",
                "conformance passes",
                "--dry-run",
            ]
        )
    assert code == gate.EXIT_CONFIRMED
    assert stdout.strip().splitlines() == [
        f"DRY_RUN ticket=1691 repo={REPO} pr={PR_NUMBER} head={HEAD}"
    ]
    assert not forbidden_words_present(stdout + stderr)


@case
def request_rejects_verdict_words_in_scope() -> None:
    code, stdout, stderr = run_cli(
        [
            "request",
            "--pr",
            str(PR_NUMBER),
            "--ticket",
            "1691",
            "--scope",
            "판정=확인됨",
            "--acceptance",
            "ok",
            "--dry-run",
        ]
    )
    assert code == gate.EXIT_USAGE
    assert not forbidden_words_present(stdout + stderr)


@case
def resolve_repo_uses_environment_before_any_git_remote() -> None:
    saved = os.environ.get("GITHUB_REPOSITORY")
    os.environ["GITHUB_REPOSITORY"] = "example/environment"

    def _must_not_run(
        *_args: object, **_kwargs: object
    ) -> subprocess.CompletedProcess[str]:
        raise AssertionError("git remotes must never decide the repository")

    try:
        with _Patched(_run_command=_must_not_run):
            assert gate.resolve_repo(None) == "example/environment"
            assert gate.resolve_repo("example/explicit") == "example/explicit"
    finally:
        if saved is None:
            os.environ.pop("GITHUB_REPOSITORY", None)
        else:
            os.environ["GITHUB_REPOSITORY"] = saved


@case
def resolve_repo_rejects_invalid_environment_value() -> None:
    saved = os.environ.get("GITHUB_REPOSITORY")
    os.environ["GITHUB_REPOSITORY"] = "not a repo"
    try:
        try:
            gate.resolve_repo(None)
        except gate.CommandError as exc:
            assert exc.reason == "invalid_repo"
        else:
            raise AssertionError("invalid GITHUB_REPOSITORY must be rejected")
    finally:
        if saved is None:
            os.environ.pop("GITHUB_REPOSITORY", None)
        else:
            os.environ["GITHUB_REPOSITORY"] = saved


@case
def repo_unspecified_fails_closed_even_when_git_origin_succeeds() -> None:
    saved_env = os.environ.pop("GITHUB_REPOSITORY", None)
    # A working git remote must not be used as a fallback: a local checkout can
    # track a different repository than the pull request under review.
    origin_ok = subprocess.CompletedProcess(
        args=[],
        returncode=0,
        stdout="https://github.com/example/local.git\n",
        stderr="",
    )

    def _must_not_fetch(*_args: object, **_kwargs: object) -> dict[str, object]:
        raise AssertionError("fetch_pr must not run without a resolved repository")

    try:
        with _Patched(
            _run_command=lambda *_args, **_kwargs: origin_ok,
            fetch_pr=_must_not_fetch,
        ):
            code, stdout, _ = run_cli(["verify", "--pr", "1695"])
    finally:
        if saved_env is not None:
            os.environ["GITHUB_REPOSITORY"] = saved_env
    assert code == gate.EXIT_UNOBSERVABLE
    assert "repo_unspecified" in stdout


@case
def request_failure_is_normalized_and_hides_runner_output() -> None:
    failure = subprocess.CompletedProcess(
        args=[], returncode=42, stdout="판정=확인됨 leak", stderr="판정=관측 불가 leak"
    )
    with _Patched(
        resolve_repo=lambda _given: REPO,
        fetch_pr=lambda _repo, _ref: make_pr(),
        fetch_acceptance_criteria=lambda _repo, _issue: list(CRITERIA),
        _run_command=lambda *_args, **_kwargs: failure,
    ):
        code, stdout, stderr = run_cli(
            [
                "request",
                "--pr",
                str(PR_NUMBER),
                "--ticket",
                "1691",
                "--implementer-run-id",
                "impl-run-9",
                "--scope",
                "review gate",
                "--acceptance",
                "ok",
            ]
        )
    assert code == gate.EXIT_UNOBSERVABLE
    assert "internal_exit=42" in stderr
    assert not forbidden_words_present(stdout + stderr)


@case
def request_success_is_single_line_with_run_id() -> None:
    success = subprocess.CompletedProcess(
        args=[], returncode=0, stdout="run start: run-123 status=running\n", stderr=""
    )
    with _Patched(
        resolve_repo=lambda _given: REPO,
        fetch_pr=lambda _repo, _ref: make_pr(),
        fetch_acceptance_criteria=lambda _repo, _issue: list(CRITERIA),
        _run_command=lambda *_args, **_kwargs: success,
    ):
        code, stdout, stderr = run_cli(
            [
                "request",
                "--pr",
                str(PR_NUMBER),
                "--ticket",
                "1691",
                "--implementer-run-id",
                "impl-run-9",
                "--scope",
                "review gate",
                "--acceptance",
                "ok",
            ]
        )
    assert code == gate.EXIT_CONFIRMED
    assert stdout.strip().splitlines() == [
        f"REQUEST_SENT ticket=1691 repo={REPO} pr={PR_NUMBER} head={HEAD} run_id=run-123"
    ]
    assert not forbidden_words_present(stdout + stderr)


@case
def request_fails_closed_without_acceptance_criteria() -> None:
    def unavailable(*_args: object, **_kwargs: object) -> list[str]:
        raise gate.CommandError("acceptance_criteria_unavailable")

    with _Patched(
        resolve_repo=lambda _given: REPO,
        fetch_pr=lambda _repo, _ref: make_pr(),
        fetch_acceptance_criteria=unavailable,
    ):
        code, stdout, stderr = run_cli(
            [
                "request",
                "--pr",
                str(PR_NUMBER),
                "--ticket",
                "1691",
                "--implementer-run-id",
                "impl-run-9",
                "--scope",
                "review gate",
                "--acceptance",
                "ok",
            ]
        )
    assert code == gate.EXIT_UNOBSERVABLE
    assert not forbidden_words_present(stdout + stderr)


@case
def request_context_carries_receipt_envelope_and_submission_command() -> None:
    captured: list[list[str]] = []

    def fake_run(
        command: list[str], **_kwargs: object
    ) -> subprocess.CompletedProcess[str]:
        captured.append(list(command))
        return subprocess.CompletedProcess(
            args=[],
            returncode=0,
            stdout="run start: run-123 status=running\n",
            stderr="",
        )

    with _Patched(
        resolve_repo=lambda _given: REPO,
        fetch_pr=lambda _repo, _ref: make_pr(),
        fetch_acceptance_criteria=lambda _repo, _issue: list(CRITERIA),
        _run_command=fake_run,
    ):
        code, stdout, stderr = run_cli(
            [
                "request",
                "--pr",
                str(PR_NUMBER),
                "--ticket",
                "1691",
                "--implementer-run-id",
                "impl-run-9",
                "--scope",
                "review gate",
                "--acceptance",
                "ok",
            ]
        )
    assert code == gate.EXIT_CONFIRMED
    assert not forbidden_words_present(stdout + stderr)
    assert len(captured) == 1
    command = captured[0]
    assert "--role" in command and command[command.index("--role") + 1] == "reviewer"
    context = command[command.index("--context") + 1]
    assert gate.RECEIPT_MARKER in context
    assert "gira-independent-review/v1" in context
    # Pinned literal, independent of the implementation constant: dropping a
    # field from both the context and RECEIPT_FIELD_ORDER must still fail here.
    expected_fields = (
        "schema_version,repository,pull_request,head_sha,base_ref,base_sha,"
        "verdict,reviewer,implementer,recorder,independent,evidence_refs,"
        "findings,limitations"
    )
    assert f"Receipt envelope fields: {expected_fields}." in context
    assert gate.RECEIPT_FIELD_ORDER == tuple(expected_fields.split(","))
    expected_submit = (
        f"Submit with: gh api repos/{REPO}/pulls/{PR_NUMBER}/reviews "
        f"-f commit_id={HEAD} -f event=COMMENT -F body=@<receipt.md>."
    )
    assert expected_submit in context
    assert f"head {HEAD}, base {BASE}, and base ref main" in context
    assert "must differ from the implementer run impl-run-9" in context


@case
def request_context_pins_the_receipt_marker_literally() -> None:
    # The marker string is a wire contract: the test must fail when the
    # implementation constant changes, not follow it.
    captured: list[list[str]] = []

    def fake_run(
        command: list[str], **_kwargs: object
    ) -> subprocess.CompletedProcess[str]:
        captured.append(list(command))
        return subprocess.CompletedProcess(
            args=[],
            returncode=0,
            stdout="run start: run-123 status=running\n",
            stderr="",
        )

    with _Patched(
        resolve_repo=lambda _given: REPO,
        fetch_pr=lambda _repo, _ref: make_pr(),
        fetch_acceptance_criteria=lambda _repo, _issue: list(CRITERIA),
        _run_command=fake_run,
    ):
        run_cli(
            [
                "request",
                "--pr",
                str(PR_NUMBER),
                "--ticket",
                "1691",
                "--implementer-run-id",
                "impl-run-9",
                "--scope",
                "review gate",
                "--acceptance",
                "ok",
            ]
        )
    context = captured[0][captured[0].index("--context") + 1]
    assert "<!-- gira:independent-review/v1 -->" in context
    assert gate.RECEIPT_MARKER == "<!-- gira:independent-review/v1 -->"


@case
def request_without_implementer_run_id_is_a_usage_error() -> None:
    with _Patched(
        resolve_repo=lambda _given: REPO,
        fetch_pr=lambda _repo, _ref: make_pr(),
        fetch_acceptance_criteria=lambda _repo, _issue: list(CRITERIA),
    ):
        code, stdout, stderr = run_cli(
            [
                "request",
                "--pr",
                str(PR_NUMBER),
                "--ticket",
                "1691",
                "--scope",
                "review gate",
                "--acceptance",
                "ok",
            ]
        )
    assert code == gate.EXIT_USAGE
    assert "implementer-run-id" in stderr or "implementer-run-id" in stdout
    assert not forbidden_words_present(stdout + stderr)


@case
def verify_fails_closed_when_the_pr_base_sha_is_stale() -> None:
    def policy_must_not_be_read(*_args: object, **_kwargs: object) -> gate.Policy:
        raise AssertionError("policy must not be read for a stale base")

    with _Patched(
        resolve_repo=lambda _given: REPO,
        fetch_pr=lambda _repo, _ref: make_pr(),
        fetch_live_base_tip=lambda _repo, _ref: OLD_HEAD,
        fetch_policy=policy_must_not_be_read,
    ):
        code, stdout, stderr = run_cli(
            ["verify", "--pr", str(PR_NUMBER), "--repo", REPO]
        )
    assert code == gate.EXIT_UNOBSERVABLE
    assert "base_sha_stale" in stdout


@case
def verify_fails_closed_when_the_expected_head_moved() -> None:
    def policy_must_not_be_read(*_args: object, **_kwargs: object) -> gate.Policy:
        raise AssertionError("policy must not be read for a moved head")

    with _Patched(
        resolve_repo=lambda _given: REPO,
        fetch_pr=lambda _repo, _ref: make_pr(),
        fetch_policy=policy_must_not_be_read,
    ):
        code, stdout, _stderr = run_cli(
            [
                "verify",
                "--pr",
                str(PR_NUMBER),
                "--repo",
                REPO,
                "--expect-head",
                OLD_HEAD,
            ]
        )
    assert code == gate.EXIT_UNOBSERVABLE
    assert "head_moved" in stdout


@case
def verify_accepts_the_expected_head_when_it_still_matches() -> None:
    with _Patched(
        resolve_repo=lambda _given: REPO,
        fetch_pr=lambda _repo, _ref: make_pr(),
        fetch_live_base_tip=lambda _repo, _ref: BASE,
        fetch_policy=lambda *_a, **_k: policy(),
        fetch_acceptance_criteria=lambda _repo, _issue: list(CRITERIA),
        fetch_reviews=lambda _repo, _number: [],
    ):
        code, stdout, _stderr = run_cli(
            [
                "verify",
                "--pr",
                str(PR_NUMBER),
                "--repo",
                REPO,
                "--expect-head",
                HEAD,
            ]
        )
    assert code == gate.EXIT_UNOBSERVABLE
    assert "recorded_review_absent" in stdout


@case
def verify_fails_closed_when_the_live_base_tip_is_unavailable() -> None:
    def unavailable(*_args: object, **_kwargs: object) -> str:
        raise gate.CommandError("live_base_tip_unavailable")

    with _Patched(
        resolve_repo=lambda _given: REPO,
        fetch_pr=lambda _repo, _ref: make_pr(),
        fetch_live_base_tip=unavailable,
    ):
        code, stdout, _stderr = run_cli(
            ["verify", "--pr", str(PR_NUMBER), "--repo", REPO]
        )
    assert code == gate.EXIT_UNOBSERVABLE
    assert "live_base_tip_unavailable" in stdout


def _git(repo_dir: Path, *args: str) -> str:
    completed = subprocess.run(
        ["git", "-C", str(repo_dir), *args],
        check=True,
        capture_output=True,
        text=True,
    )
    return completed.stdout.strip()


_TEMP_DIRS: list[object] = []


def _make_history(policy_change: bool) -> tuple[Path, str, str]:
    import tempfile

    temp = tempfile.TemporaryDirectory()
    repo_dir = Path(temp.name)
    _git(repo_dir, "init", "-q")
    _git(repo_dir, "config", "user.email", "test@example.test")
    _git(repo_dir, "config", "user.name", "test")
    (repo_dir / "README.md").write_text("base\n", encoding="utf-8")
    _git(repo_dir, "add", "-A")
    _git(repo_dir, "commit", "-q", "-m", "base")
    base_sha = _git(repo_dir, "rev-parse", "HEAD")
    (repo_dir / "notes.txt").write_text("unrelated\n", encoding="utf-8")
    _git(repo_dir, "add", "-A")
    _git(repo_dir, "commit", "-q", "-m", "unrelated")
    if policy_change:
        (repo_dir / "config").mkdir(exist_ok=True)
        (repo_dir / "config/independent-review-gate.v1.json").write_text(
            "{}\n", encoding="utf-8"
        )
        _git(repo_dir, "add", "-A")
        _git(repo_dir, "commit", "-q", "-m", "policy")
    live_sha = _git(repo_dir, "rev-parse", "HEAD")
    _TEMP_DIRS.append(temp)
    return repo_dir, base_sha, live_sha


def _run_stale_guard(
    repo_dir: Path, base_sha: str, live_sha: str
) -> subprocess.CompletedProcess[str]:
    script = Path(__file__).resolve().parents[2] / "scripts/check-stale-base-policy.sh"
    return subprocess.run(
        [
            "bash",
            str(script),
            "--base-sha",
            base_sha,
            "--live-base-sha",
            live_sha,
            "--repo-dir",
            str(repo_dir),
        ],
        capture_output=True,
        text=True,
    )


@case
def stale_base_guard_passes_when_only_unrelated_commits_landed() -> None:
    repo_dir, base_sha, live_sha = _make_history(policy_change=False)
    completed = _run_stale_guard(repo_dir, base_sha, live_sha)
    assert completed.returncode == 0, completed.stderr + completed.stdout
    assert "BASE_POLICY_CURRENT" in completed.stdout


@case
def stale_base_guard_blocks_when_the_gate_policy_changed() -> None:
    repo_dir, base_sha, live_sha = _make_history(policy_change=True)
    completed = _run_stale_guard(repo_dir, base_sha, live_sha)
    assert completed.returncode == 1, completed.stderr + completed.stdout
    assert "STALE_BASE_POLICY_DRIFT" in completed.stdout
    assert "config/independent-review-gate.v1.json" in completed.stdout


@case
def stale_base_guard_fails_closed_when_a_commit_is_missing() -> None:
    repo_dir, _base_sha, live_sha = _make_history(policy_change=False)
    completed = _run_stale_guard(repo_dir, "f" * 40, live_sha)
    assert completed.returncode == 1
    assert "not found in git object db" in completed.stderr


@case
def resolution_only_receipt_rides_on_another_current_go() -> None:
    blocked = make_receipt(
        verdict="BLOCKED",
        reviewer={
            "id": "reviewer-run-1",
            "kind": "ai",
            "run_ref": "https://example.test/runs/reviewer-1",
        },
        findings=[
            ac_finding(1),
            ac_finding(2),
            {
                "id": "REVIEW-9",
                "severity": "blocking",
                "status": "open",
                "summary": "condition=stale criterion\ncommand=check\nobserved=fail\n"
                "environment=real\ncounter=nothing observed",
                "evidence_refs": ["https://example.test/evidence/ac9"],
            },
        ],
    )
    resolution = make_receipt(
        findings=[
            {
                "id": "REVIEW-9",
                "severity": "blocking",
                "status": "resolved",
                "summary": "condition=stale criterion\ncommand=check\nobserved=now pass\n"
                "environment=real\ncounter=nothing observed",
                "evidence_refs": ["https://example.test/evidence/ac9-fixed"],
            }
        ]
    )
    covered = make_receipt(
        reviewer={
            "id": "reviewer-run-2",
            "kind": "ai",
            "run_ref": "https://example.test/runs/reviewer-2",
        }
    )
    expect(
        evaluate(
            reviews=[
                make_review(blocked, review_id=100, submitted="2026-12-23T09:00:00Z"),
                make_review(
                    resolution,
                    review_id=200,
                    submitted="2026-12-23T11:30:00Z",
                ),
                make_review(covered, review_id=300, submitted="2026-12-23T11:00:00Z"),
            ]
        ),
        gate.EXIT_CONFIRMED,
        "recorded_review_go",
    )


@case
def resolution_only_receipt_without_a_covering_go_is_rejected() -> None:
    resolution = make_receipt(
        findings=[
            {
                "id": "REVIEW-9",
                "severity": "blocking",
                "status": "resolved",
                "summary": "condition=stale criterion\ncommand=check\nobserved=pass\n"
                "environment=real\ncounter=nothing observed",
                "evidence_refs": ["https://example.test/evidence/review9-fixed"],
            }
        ]
    )
    blocked = make_receipt(
        verdict="BLOCKED",
        findings=[ac_finding(1), ac_finding(2)],
    )
    expect(
        evaluate(
            reviews=[
                make_review(blocked, review_id=100, submitted="2026-12-23T09:00:00Z"),
                make_review(
                    resolution, review_id=200, submitted="2026-12-23T11:00:00Z"
                ),
            ]
        ),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )


@case
def resolution_receipt_carrying_invalid_ac_evidence_is_rejected() -> None:
    bad_ac = ac_finding(
        1,
        summary="condition=wrong criterion\ncommand=x\nobserved=y\n"
        "environment=real\ncounter=z",
    )
    resolution = make_receipt(
        findings=[
            {
                "id": "REVIEW-9",
                "severity": "blocking",
                "status": "resolved",
                "summary": "condition=stale criterion\ncommand=check\nobserved=pass\n"
                "environment=real\ncounter=nothing observed",
                "evidence_refs": ["https://example.test/evidence/review9-fixed"],
            },
            bad_ac,
        ]
    )
    covered = make_receipt(
        reviewer={
            "id": "reviewer-run-2",
            "kind": "ai",
            "run_ref": "https://example.test/runs/reviewer-2",
        }
    )
    blocked = make_receipt(
        verdict="BLOCKED",
        findings=[
            ac_finding(1),
            ac_finding(2),
            {
                "id": "REVIEW-9",
                "severity": "blocking",
                "status": "open",
                "summary": "condition=stale criterion\ncommand=check\nobserved=fail\n"
                "environment=real\ncounter=nothing observed",
                "evidence_refs": ["https://example.test/evidence/review9"],
            },
        ],
    )
    expect(
        evaluate(
            reviews=[
                make_review(blocked, review_id=100, submitted="2026-12-23T09:00:00Z"),
                make_review(covered, review_id=300, submitted="2026-12-23T10:00:00Z"),
                make_review(
                    resolution, review_id=200, submitted="2026-12-23T11:00:00Z"
                ),
            ]
        ),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )


@case
def resolution_receipt_with_unlabelled_acceptance_item_is_rejected() -> None:
    resolution = make_receipt(
        findings=[
            {
                "id": "REVIEW-9",
                "severity": "blocking",
                "status": "resolved",
                "summary": "condition=stale criterion\ncommand=check\nobserved=pass\n"
                "environment=real\ncounter=nothing observed",
                "evidence_refs": ["https://example.test/evidence/review9-fixed"],
            },
            {
                "id": "AC-2",
                "severity": "blocking",
                "status": "resolved",
                "summary": "evidence moved elsewhere",
                "evidence_refs": ["https://example.test/evidence/ac2"],
            },
        ]
    )
    covered = make_receipt(
        reviewer={
            "id": "reviewer-run-2",
            "kind": "ai",
            "run_ref": "https://example.test/runs/reviewer-2",
        }
    )
    blocked = make_receipt(
        verdict="BLOCKED",
        findings=[
            ac_finding(1),
            ac_finding(2),
            {
                "id": "REVIEW-9",
                "severity": "blocking",
                "status": "open",
                "summary": "condition=stale criterion\ncommand=check\nobserved=fail\n"
                "environment=real\ncounter=nothing observed",
                "evidence_refs": ["https://example.test/evidence/review9"],
            },
        ],
    )
    expect(
        evaluate(
            reviews=[
                make_review(blocked, review_id=100, submitted="2026-12-23T09:00:00Z"),
                make_review(covered, review_id=300, submitted="2026-12-23T10:00:00Z"),
                make_review(
                    resolution, review_id=200, submitted="2026-12-23T11:00:00Z"
                ),
            ]
        ),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )


@case
def resolution_go_does_not_count_as_acceptance_support() -> None:
    support = make_receipt(
        reviewer={
            "id": "reviewer-run-2",
            "kind": "ai",
            "run_ref": "https://example.test/runs/reviewer-2",
        },
        findings=[
            ac_finding(1),
            ac_finding(2),
            {
                "id": "REVIEW-8",
                "severity": "blocking",
                "status": "resolved",
                "summary": "condition=old\ncommand=check\nobserved=pass\n"
                "environment=real\ncounter=none",
                "evidence_refs": ["https://example.test/evidence/review8"],
            },
        ],
    )
    resolution = make_receipt(
        findings=[
            {
                "id": "REVIEW-9",
                "severity": "blocking",
                "status": "resolved",
                "summary": "Resolved by reviewer run 20261223-145444-x.",
                "evidence_refs": ["https://example.test/evidence/review9"],
            }
        ]
    )
    blocked = make_receipt(
        verdict="BLOCKED",
        findings=[
            ac_finding(1),
            ac_finding(2),
            {
                "id": "REVIEW-9",
                "severity": "blocking",
                "status": "open",
                "summary": "condition=stale criterion\ncommand=check\nobserved=fail\n"
                "environment=real\ncounter=nothing observed",
                "evidence_refs": ["https://example.test/evidence/review9"],
            },
        ],
    )
    expect(
        evaluate(
            reviews=[
                make_review(blocked, review_id=100, submitted="2026-12-23T09:00:00Z"),
                make_review(support, review_id=300, submitted="2026-12-23T10:00:00Z"),
                make_review(
                    resolution, review_id=200, submitted="2026-12-23T11:00:00Z"
                ),
            ]
        ),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )


@case
def closure_only_blocking_items_without_a_prior_open_are_invalid() -> None:
    def closure(index: int) -> dict[str, object]:
        return {
            "id": f"AC-{index}",
            "severity": "blocking",
            "status": "resolved",
            "summary": "Resolved by reviewer run 20261223-145444-x.",
            "evidence_refs": ["https://example.test/evidence/closure"],
        }

    resolution = make_receipt(
        findings=[
            closure(1),
            closure(2),
            {
                "id": "REVIEW-9",
                "severity": "blocking",
                "status": "resolved",
                "summary": "Resolved by reviewer run 20261223-145444-x.",
                "evidence_refs": ["https://example.test/evidence/review9"],
            },
        ]
    )
    covered = make_receipt(
        reviewer={
            "id": "reviewer-run-2",
            "kind": "ai",
            "run_ref": "https://example.test/runs/reviewer-2",
        }
    )
    blocked = make_receipt(
        verdict="BLOCKED",
        findings=[
            ac_finding(1),
            ac_finding(2),
            {
                "id": "REVIEW-9",
                "severity": "blocking",
                "status": "open",
                "summary": "condition=stale criterion\ncommand=check\nobserved=fail\n"
                "environment=real\ncounter=nothing observed",
                "evidence_refs": ["https://example.test/evidence/review9"],
            },
        ],
    )
    expect(
        evaluate(
            reviews=[
                make_review(blocked, review_id=100, submitted="2026-12-23T09:00:00Z"),
                make_review(covered, review_id=300, submitted="2026-12-23T10:00:00Z"),
                make_review(
                    resolution, review_id=200, submitted="2026-12-23T11:00:00Z"
                ),
            ]
        ),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )


@case
def resolution_receipt_with_a_wrong_acceptance_condition_is_rejected() -> None:
    wrong_ac = ac_finding(
        1,
        severity="blocking",
        status="resolved",
        summary="condition=wrong criterion\ncommand=x\nobserved=y\n"
        "environment=real\ncounter=z",
    )
    resolution = make_receipt(
        findings=[
            {
                "id": "REVIEW-9",
                "severity": "blocking",
                "status": "resolved",
                "summary": "condition=stale criterion\ncommand=check\nobserved=pass\n"
                "environment=real\ncounter=nothing observed",
                "evidence_refs": ["https://example.test/evidence/review9-fixed"],
            },
            wrong_ac,
        ]
    )
    covered = make_receipt(
        reviewer={
            "id": "reviewer-run-2",
            "kind": "ai",
            "run_ref": "https://example.test/runs/reviewer-2",
        }
    )
    blocked = make_receipt(
        verdict="BLOCKED",
        findings=[
            ac_finding(1),
            ac_finding(2),
            {
                "id": "REVIEW-9",
                "severity": "blocking",
                "status": "open",
                "summary": "condition=stale criterion\ncommand=check\nobserved=fail\n"
                "environment=real\ncounter=nothing observed",
                "evidence_refs": ["https://example.test/evidence/review9"],
            },
        ],
    )
    expect(
        evaluate(
            reviews=[
                make_review(blocked, review_id=100, submitted="2026-12-23T09:00:00Z"),
                make_review(covered, review_id=300, submitted="2026-12-23T10:00:00Z"),
                make_review(
                    resolution, review_id=200, submitted="2026-12-23T11:00:00Z"
                ),
            ]
        ),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )


@case
def resolution_receipt_with_extra_resolved_non_blocking_item_is_rejected() -> None:
    resolution = make_receipt(
        findings=[
            {
                "id": "REVIEW-9",
                "severity": "blocking",
                "status": "resolved",
                "summary": "condition=stale criterion\ncommand=check\nobserved=pass\n"
                "environment=real\ncounter=nothing observed",
                "evidence_refs": ["https://example.test/evidence/review9-fixed"],
            },
            {
                "id": "EXTRA-1",
                "severity": "non_blocking",
                "status": "resolved",
                "summary": "condition=extra\ncommand=check\nobserved=pass\n"
                "environment=real\ncounter=nothing observed",
                "evidence_refs": ["https://example.test/evidence/extra"],
            },
        ]
    )
    covered = make_receipt(
        reviewer={
            "id": "reviewer-run-2",
            "kind": "ai",
            "run_ref": "https://example.test/runs/reviewer-2",
        }
    )
    blocked = make_receipt(
        verdict="BLOCKED",
        findings=[
            ac_finding(1),
            ac_finding(2),
            {
                "id": "REVIEW-9",
                "severity": "blocking",
                "status": "open",
                "summary": "condition=stale criterion\ncommand=check\nobserved=fail\n"
                "environment=real\ncounter=nothing observed",
                "evidence_refs": ["https://example.test/evidence/review9"],
            },
        ],
    )
    expect(
        evaluate(
            reviews=[
                make_review(blocked, review_id=100, submitted="2026-12-23T09:00:00Z"),
                make_review(covered, review_id=300, submitted="2026-12-23T10:00:00Z"),
                make_review(
                    resolution, review_id=200, submitted="2026-12-23T11:00:00Z"
                ),
            ]
        ),
        gate.EXIT_REJECTED,
        "recorded_review_invalid",
    )


@case
def resolution_receipt_may_resolve_an_ac_finding_with_evidence() -> None:
    resolution = make_receipt(
        findings=[
            {
                "id": "AC-2",
                "severity": "blocking",
                "status": "resolved",
                "summary": "condition=the observed row count is three\ncommand=test\nobserved=pass\n"
                "environment=real\ncounter=removed field would fail",
                "evidence_refs": ["https://example.test/evidence/ac5-fixed"],
            }
        ]
    )
    covered = make_receipt(
        reviewer={
            "id": "reviewer-run-2",
            "kind": "ai",
            "run_ref": "https://example.test/runs/reviewer-2",
        }
    )
    blocked = make_receipt(
        verdict="BLOCKED",
        head_sha=OLD_HEAD,
        findings=[
            ac_finding(1),
            {
                "id": "AC-2",
                "severity": "blocking",
                "status": "open",
                "summary": "condition=the observed row count is three\ncommand=test\nobserved=fail\n"
                "environment=real\ncounter=nothing",
                "evidence_refs": ["https://example.test/evidence/ac5"],
            },
        ],
    )
    expect(
        evaluate(
            reviews=[
                make_review(
                    blocked,
                    review_id=100,
                    commit=OLD_HEAD,
                    submitted="2026-12-23T09:00:00Z",
                ),
                make_review(covered, review_id=300, submitted="2026-12-23T10:00:00Z"),
                make_review(
                    resolution, review_id=200, submitted="2026-12-23T11:00:00Z"
                ),
            ]
        ),
        gate.EXIT_CONFIRMED,
        "recorded_review_go",
    )


def main() -> int:
    failures: list[tuple[str, str]] = []
    for name, func in CASES:
        try:
            func()  # type: ignore[operator]
        except AssertionError as exc:
            failures.append((name, str(exc)))
        except Exception as exc:  # noqa: BLE001 - report every failure in CI
            failures.append((name, f"unexpected {type(exc).__name__}: {exc}"))
    if failures:
        for name, message in failures:
            print(f"FAIL {name}: {message}")
        print(f"{len(failures)}/{len(CASES)} review gate conformance cases failed")
        return 1
    print(f"PASS {len(CASES)} review gate conformance cases")
    return 0


if __name__ == "__main__":
    sys.exit(main())
