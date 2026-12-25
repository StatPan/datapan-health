#!/usr/bin/env python3
"""Repository-local independent review gate.

The merge gate accepts only a Gira ``gira-independent-review/v1`` receipt
submitted as a GitHub ``COMMENTED`` pull-request review, bound to the current
PR head/base, under a policy read from the immutable PR base commit.

Independence is execution-level: the reviewer and implementer run IDs and run
references must differ.  ``allowed_recorders`` is a submission hygiene
allow-list, not proof of independence.

``request`` and ``verify`` are separate commands.  A successful ``request``
only proves transmission; only ``verify`` exit 0 is a merge gate pass.
"""

from __future__ import annotations

import argparse
import base64
import json
import os
import re
import subprocess
import sys
import urllib.parse
from dataclasses import dataclass
from datetime import UTC, datetime

POLICY_PATH = "config/independent-review-gate.v1.json"
POLICY_SCHEMA = "independent-review-gate/v1"
POLICY_VALUE = "required_or_recorded_independent"
RECEIPT_SCHEMA = "gira-independent-review/v1"
RECEIPT_MARKER = "<!-- gira:independent-review/v1 -->"

CONFIRMED = "확인됨"
REJECTED = "확인 안 됨"
UNOBSERVABLE = "관측 불가"

EXIT_CONFIRMED = 0
EXIT_UNOBSERVABLE = 1
EXIT_USAGE = 2
EXIT_REJECTED = 3

LOGIN_RE = re.compile(r"^[A-Za-z0-9](?:[A-Za-z0-9-]{0,37}[A-Za-z0-9])?$")
BRANCH_RE = re.compile(r"^[A-Za-z0-9._-][A-Za-z0-9._/-]{0,127}$")
SHA_RE = re.compile(r"^[0-9a-fA-F]{40}$")
REPO_RE = re.compile(r"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+$")

RECEIPT_FIELD_ORDER = (
    "schema_version",
    "repository",
    "pull_request",
    "head_sha",
    "base_ref",
    "base_sha",
    "verdict",
    "reviewer",
    "implementer",
    "recorder",
    "independent",
    "evidence_refs",
    "findings",
    "limitations",
)

RECEIPT_KEYS = {
    "schema_version",
    "repository",
    "pull_request",
    "head_sha",
    "base_ref",
    "base_sha",
    "verdict",
    "reviewer",
    "implementer",
    "recorder",
    "independent",
    "evidence_refs",
    "findings",
    "supersedes_review_ids",
    "limitations",
}
IDENTITY_KEYS = {"id", "kind", "run_ref"}
FINDING_KEYS = {"id", "severity", "status", "summary", "evidence_refs"}

# Request output must never carry a review verdict word.  These are also
# rejected inside --scope/--acceptance so caller-provided text cannot leak one.
FORBIDDEN_REQUEST_WORDS = ("확인됨", "확인 안 됨", "관측 불가", "판정")

AC_ID_RE = re.compile(r"^AC-(\d+)$", re.IGNORECASE)
GIRA_CLOSURE_RE = re.compile(r"^Resolved by reviewer run \S+\.?$", re.IGNORECASE)
CRITERIA_HEADING_RE = re.compile(
    r"^#{1,6}\s*(?:acceptance criteria|acceptance conditions|수용 기준|수용 조건|인수 기준|인수 조건)\s*$",
    re.IGNORECASE,
)
CHECKBOX_RE = re.compile(r"^\s*[-*]\s*\[[ xX]\]\s*(.+?)\s*$")


@dataclass(frozen=True)
class Policy:
    allowed_recorders: tuple[str, ...]
    allowed_base_branches: tuple[str, ...]

    @property
    def trusted_logins(self) -> frozenset[str]:
        return frozenset(login.lower() for login in self.allowed_recorders)


@dataclass(frozen=True)
class GateResult:
    code: int
    verdict: str | None
    reason: str
    pr_number: int | None = None
    head_sha: str | None = None

    def line(self) -> str:
        fields: list[str] = []
        if self.pr_number is not None:
            fields.append(f"pr={self.pr_number}")
        if self.head_sha:
            fields.append(f"head={self.head_sha}")
        fields.append(f"reason={self.reason}")
        detail = " ".join(fields)
        if self.verdict is None:
            return detail
        return f"{self.verdict} ({detail})"


def _is_str(value: object) -> bool:
    return isinstance(value, str)


def _is_int(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _trimmed(value: object) -> str:
    return value.strip() if isinstance(value, str) else ""


def _same_text(left: object, right: object) -> bool:
    return _trimmed(left).lower() == _trimmed(right).lower()


# ---------------------------------------------------------------------------
# Policy
# ---------------------------------------------------------------------------


class _DuplicateKey(ValueError):
    """Raised when the policy JSON repeats a key at the same level."""


class _NonAsciiKey(ValueError):
    """Raised when a policy JSON key is outside ASCII."""


def _reject_duplicate_keys(pairs: list[tuple[str, object]]) -> dict:
    data: dict = {}
    seen: set[str] = set()
    for key, value in pairs:
        if not key.isascii():
            raise _NonAsciiKey(key)
        # Gira rejects case-varying duplicates ("policy" vs "Policy") before
        # decoding, so the pre-check must fold the same way.
        folded = key.lower()
        if folded in seen:
            raise _DuplicateKey(key)
        seen.add(folded)
        data[key] = value
    return data


def parse_policy(raw: str | bytes) -> tuple[Policy | None, str | None]:
    """Parse and strictly validate the base-commit policy file."""

    try:
        text = raw.decode("utf-8") if isinstance(raw, bytes) else raw
    except UnicodeDecodeError:
        return None, "policy_unreadable"
    try:
        data = json.loads(text, object_pairs_hook=_reject_duplicate_keys)
    except _DuplicateKey:
        # Gira rejects repeated keys instead of letting the last one win;
        # accepting them here would make the pre-check laxer than the gate.
        return None, "policy_duplicate_keys"
    except _NonAsciiKey:
        return None, "policy_invalid_keys"
    except json.JSONDecodeError:
        return None, "policy_unreadable"
    if not isinstance(data, dict):
        return None, "policy_invalid"
    required = {
        "schema_version",
        "policy",
        "allowed_recorders",
        "allowed_base_branches",
    }
    # Gira ignores unknown keys; mirror that so a local pre-check never
    # rejects a gate file the authoritative finish gate accepts.
    if not required.issubset(data):
        return None, "policy_invalid_fields"
    if data.get("schema_version") != POLICY_SCHEMA:
        return None, "policy_invalid_schema_version"
    if data.get("policy") != POLICY_VALUE:
        return None, "policy_invalid_policy"

    recorders = data.get("allowed_recorders")
    if not isinstance(recorders, list) or not recorders:
        return None, "policy_invalid_recorders"
    for item in recorders:
        if not isinstance(item, str) or not LOGIN_RE.match(item):
            return None, "policy_invalid_recorders"
    if len({item.lower() for item in recorders}) != len(recorders):
        return None, "policy_duplicate_recorders"

    branches = data.get("allowed_base_branches")
    if not isinstance(branches, list) or not branches:
        return None, "policy_invalid_branches"
    for item in branches:
        if not isinstance(item, str) or not item.strip():
            return None, "policy_invalid_branches"

    return Policy(
        allowed_recorders=tuple(recorders),
        allowed_base_branches=tuple(branches),
    ), None


# ---------------------------------------------------------------------------
# Receipt decoding and validation
# ---------------------------------------------------------------------------


def decode_receipt(body: str) -> tuple[dict[str, object] | None, bool, str | None]:
    """Return (receipt, marked, error) for an exact Gira v1 receipt body."""

    trimmed = body.strip()
    if not trimmed.startswith(RECEIPT_MARKER):
        return None, False, None
    remainder = trimmed[len(RECEIPT_MARKER) :].strip()
    try:
        receipt = json.loads(remainder)
    except json.JSONDecodeError:
        return None, True, "receipt_json_invalid"
    if not isinstance(receipt, dict):
        return None, True, "receipt_not_object"
    if set(receipt) - RECEIPT_KEYS:
        return None, True, "receipt_unknown_fields"
    return receipt, True, None


def _valid_evidence_refs(refs: object) -> bool:
    if not isinstance(refs, list) or not refs:
        return False
    for ref in refs:
        if not isinstance(ref, str):
            return False
        value = ref.strip()
        if not value:
            return False
        try:
            parsed = urllib.parse.urlsplit(value)
            host = parsed.hostname
        except ValueError:
            return False
        if parsed.scheme != "https" or not host:
            return False
        if parsed.username is not None or parsed.password is not None:
            return False
    return True


def _non_empty_strings(values: object) -> bool:
    return (
        isinstance(values, list)
        and bool(values)
        and all(isinstance(item, str) and item.strip() for item in values)
    )


def _validate_identity(value: object) -> bool:
    if not isinstance(value, dict):
        return False
    if set(value) - IDENTITY_KEYS:
        return False
    if not _trimmed(value.get("id")):
        return False
    if value.get("kind") not in ("human", "ai"):
        return False
    if not _trimmed(value.get("run_ref")):
        return False
    return True


def _validate_receipt_history(
    *,
    repo: str,
    pr_number: int,
    policy: Policy,
    recorder: str,
    receipt: dict[str, object],
) -> str | None:
    if receipt.get("schema_version") != RECEIPT_SCHEMA:
        return "receipt_schema_version"
    repository = _trimmed(receipt.get("repository"))
    if not REPO_RE.match(repository) or repository.lower() != repo.lower():
        return "receipt_repository"
    if not _is_int(receipt.get("pull_request")) or receipt["pull_request"] != pr_number:
        return "receipt_pull_request"
    for field in ("head_sha", "base_sha"):
        value = _trimmed(receipt.get(field))
        if not SHA_RE.match(value):
            return f"receipt_{field}"
    if not _trimmed(receipt.get("base_ref")):
        return "receipt_base_ref"

    if not _same_text(receipt.get("recorder"), recorder):
        return "receipt_recorder"
    if recorder.lower() not in policy.trusted_logins:
        return "receipt_recorder_untrusted"

    if receipt.get("independent") is not True:
        return "receipt_independent"
    reviewer = receipt.get("reviewer")
    implementer = receipt.get("implementer")
    if not _validate_identity(reviewer) or not _validate_identity(implementer):
        return "receipt_identity"
    assert isinstance(reviewer, dict) and isinstance(implementer, dict)
    if _same_text(reviewer.get("id"), implementer.get("id")):
        return "receipt_run_id_not_distinct"
    if _same_text(reviewer.get("run_ref"), implementer.get("run_ref")):
        return "receipt_run_ref_not_distinct"

    if receipt.get("verdict") not in ("GO", "BLOCKED"):
        return "receipt_verdict"
    if not _valid_evidence_refs(receipt.get("evidence_refs")):
        return "receipt_evidence_refs"
    if not _non_empty_strings(receipt.get("limitations")):
        return "receipt_limitations"

    findings = receipt.get("findings", [])
    if not isinstance(findings, list):
        return "receipt_findings"
    seen: set[str] = set()
    has_open_blocking = False
    for finding in findings:
        if not isinstance(finding, dict):
            return "receipt_finding"
        if set(finding) - FINDING_KEYS:
            return "receipt_finding_unknown_fields"
        finding_id = _trimmed(finding.get("id"))
        if not finding_id or not _trimmed(finding.get("summary")):
            return "receipt_finding_incomplete"
        if finding.get("severity") not in ("blocking", "non_blocking"):
            return "receipt_finding_severity"
        if finding.get("status") not in ("open", "resolved"):
            return "receipt_finding_status"
        if finding_id in seen:
            return "receipt_finding_duplicate_id"
        seen.add(finding_id)
        if finding.get("status") == "resolved" and not _valid_evidence_refs(
            finding.get("evidence_refs")
        ):
            return "receipt_finding_resolved_evidence"
        if finding.get("severity") == "blocking" and finding.get("status") == "open":
            has_open_blocking = True
    if receipt.get("verdict") == "GO" and has_open_blocking:
        return "receipt_go_with_open_blocking"
    if receipt.get("verdict") == "BLOCKED" and not has_open_blocking:
        return "receipt_blocked_without_open_blocking"

    supersedes = receipt.get("supersedes_review_ids", [])
    if not isinstance(supersedes, list):
        return "receipt_supersedes"
    seen_superseded: set[int] = set()
    for review_id in supersedes:
        if not _is_int(review_id) or review_id <= 0:
            return "receipt_supersedes_id"
        if review_id in seen_superseded:
            return "receipt_supersedes_duplicate"
        seen_superseded.add(review_id)
    return None


def _parse_timestamp(value: object) -> datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return parsed.replace(tzinfo=UTC)
    return parsed.astimezone(UTC)


def _review_login(review: dict[str, object]) -> str:
    user = review.get("user")
    if not isinstance(user, dict):
        return ""
    return _trimmed(user.get("login"))


def _review_state(review: dict[str, object]) -> str:
    return _trimmed(review.get("state")).upper()


# ---------------------------------------------------------------------------
# Gate evaluation
# ---------------------------------------------------------------------------


def _pr_binding(pr: object) -> tuple[int, str, str, str] | None:
    if not isinstance(pr, dict):
        return None
    number = pr.get("number")
    head = pr.get("head")
    base = pr.get("base")
    if not isinstance(head, dict) or not isinstance(base, dict):
        return None
    head_sha = _trimmed(head.get("sha"))
    base_sha = _trimmed(base.get("sha"))
    base_ref = _trimmed(base.get("ref"))
    if not _is_int(number) or number <= 0:
        return None
    if not SHA_RE.match(head_sha) or not SHA_RE.match(base_sha) or not base_ref:
        return None
    return number, head_sha.lower(), base_sha.lower(), base_ref


def parse_acceptance_criteria(body: str) -> list[str]:
    """Extract checkbox acceptance criteria from an issue or PR body."""

    criteria: list[str] = []
    in_section = False
    for line in body.replace("\r\n", "\n").replace("\r", "\n").split("\n"):
        if re.match(r"^#{1,6}\s", line.strip()):
            if in_section:
                break
            in_section = bool(CRITERIA_HEADING_RE.match(line.strip()))
            continue
        if not in_section:
            continue
        match = CHECKBOX_RE.match(line)
        if match:
            criteria.append(match.group(1).strip())
    return criteria


def _normalize_criterion(value: str) -> str:
    return (
        re.sub(r"\s+", " ", value.replace("`", "").replace("*", "").replace("_", ""))
        .strip()
        .lower()
    )


def _labeled_value(summary: str, label: str) -> str:
    match = re.search(
        rf"(?mi)^\s*{re.escape(label)}\s*=\s*(.+?)\s*$",
        summary,
    )
    return match.group(1).strip() if match else ""


def acceptance_evidence_status(
    receipt: dict[str, object], criteria: list[str]
) -> tuple[str | None, bool]:
    """Require one AC-<n> finding per criterion with observed behaviour evidence."""

    findings = receipt.get("findings", [])
    if not isinstance(findings, list):
        return "acceptance_evidence_invalid", False
    by_index: dict[int, dict[str, object]] = {}
    for finding in findings:
        if not isinstance(finding, dict):
            return "acceptance_evidence_invalid", False
        match = AC_ID_RE.match(_trimmed(finding.get("id")))
        if not match:
            continue
        if finding.get("status") == "resolved" and GIRA_CLOSURE_RE.match(
            _trimmed(finding.get("summary"))
        ):
            # Gira writes "Resolved by reviewer run <id>." for closure items.
            # Those carry no criterion evidence, so they close the finding but
            # must not be counted as acceptance evidence (coverage stays
            # missing and the resolution-receipt exception can apply).
            continue
        index = int(match.group(1))
        if index in by_index:
            return "acceptance_evidence_duplicate", False
        by_index[index] = finding
    if set(by_index) != set(range(1, len(criteria) + 1)):
        return "acceptance_evidence_coverage", False

    all_satisfied = True
    for index, criterion in enumerate(criteria, 1):
        finding = by_index[index]
        summary = _trimmed(finding.get("summary"))
        if not summary or _normalize_criterion(criterion) not in _normalize_criterion(
            summary
        ):
            return "acceptance_condition_mismatch", False
        if not _valid_evidence_refs(finding.get("evidence_refs")):
            return "acceptance_evidence_missing", False
        for label in ("observed", "environment", "counter"):
            if not _labeled_value(summary, label):
                return f"acceptance_{label}_missing", False
        if not (_labeled_value(summary, "command") or _labeled_value(summary, "input")):
            return "acceptance_execution_missing", False
        environment = _labeled_value(summary, "environment").lower()
        if not (environment.startswith("real") or environment.startswith("substitute")):
            return "acceptance_environment_invalid", False
        if environment.startswith("substitute") and not _labeled_value(
            summary, "scope"
        ):
            return "acceptance_scope_missing", False
        if finding.get("severity") == "blocking" and finding.get("status") == "open":
            all_satisfied = False
    return None, all_satisfied


def _acceptance_items_are_valid(
    receipt: dict[str, object], criteria: list[str]
) -> bool:
    """Validate the acceptance items a receipt actually carries.

    Coverage may be waived for a resolution receipt, but an item that claims
    acceptance evidence must still be correct: a wrong condition or a missing
    label is an error, not a gap.
    """
    findings = receipt.get("findings", [])
    if not isinstance(findings, list):
        return False
    for finding in findings:
        if not isinstance(finding, dict):
            return False
        match = AC_ID_RE.match(_trimmed(finding.get("id")))
        if not match:
            continue
        summary = _trimmed(finding.get("summary"))
        if not _labeled_value(summary, "condition"):
            # Only Gira's closure wording may omit the criterion text.
            if GIRA_CLOSURE_RE.match(summary):
                continue
            return False
        index = int(match.group(1))
        if index < 1 or index > len(criteria):
            return False
        if _normalize_criterion(criteria[index - 1]) not in _normalize_criterion(
            summary
        ):
            return False
        if not _valid_evidence_refs(finding.get("evidence_refs")):
            return False
        for label in ("observed", "environment", "counter"):
            if not _labeled_value(summary, label):
                return False
        if not (_labeled_value(summary, "command") or _labeled_value(summary, "input")):
            return False
        environment = _labeled_value(summary, "environment").lower()
        if not (environment.startswith("real") or environment.startswith("substitute")):
            return False
        if environment.startswith("substitute") and not _labeled_value(
            summary, "scope"
        ):
            return False
    return True


def _current_acceptance_covered(
    *,
    repo: str,
    pr_number: int,
    policy: Policy,
    ordered: list[tuple[datetime, int, dict[str, object]]],
    trusted: set[str],
    head_sha: str,
    base_sha: str,
    base_ref: str,
    criteria: list[str],
) -> bool:
    """True when some current-head trusted GO receipt carries full acceptance evidence.

    Gira resolves earlier reviewer findings with follow-up receipts that carry
    only the resolved findings.  Those receipts cannot repeat every AC item, so
    acceptance coverage is satisfied by any current-head GO receipt.
    """

    for _, _, review in ordered:
        receipt, marked, decode_error = decode_receipt(
            review.get("body") if isinstance(review.get("body"), str) else ""
        )
        if not marked or decode_error is not None or not isinstance(receipt, dict):
            continue
        if _review_login(review).lower() not in trusted:
            continue
        if _review_state(review) != "COMMENTED":
            continue
        if not _same_text(review.get("commit_id"), receipt.get("head_sha")):
            continue
        if not (
            _same_text(receipt.get("head_sha"), head_sha)
            and _same_text(receipt.get("base_sha"), base_sha)
            and _trimmed(receipt.get("base_ref")) == base_ref
        ):
            continue
        if receipt.get("verdict") != "GO":
            continue
        findings = receipt.get("findings")
        if not isinstance(findings, list):
            continue
        if any(
            isinstance(item, dict)
            and item.get("status") == "resolved"
            and item.get("severity") == "blocking"
            for item in findings
        ):
            # A GO that closes blocking findings is a resolution receipt, not
            # the acceptance-evidence GO the exception leans on.  A
            # non-blocking resolved item is ignored by both evaluators and
            # does not disqualify a full acceptance-evidence GO.
            continue
        if (
            _validate_receipt_history(
                repo=repo,
                pr_number=pr_number,
                policy=policy,
                recorder=_review_login(review),
                receipt=receipt,
            )
            is not None
        ):
            continue
        error, satisfied = acceptance_evidence_status(receipt, criteria)
        if error is None and satisfied:
            return True
    return False


def _pure_resolution_receipt(
    items: list[object],
    recorder: str,
    reviewer_ident: str,
    open_findings: frozenset[tuple[str, str, str]] | set[tuple[str, str, str]],
) -> bool:
    """True when every item resolves a previously open blocking finding.

    The acceptance-evidence exception exists only for receipts whose items are
    resolutions of the same reviewer's earlier open blocking findings. Any
    other item (for example a non-blocking AC item) widens the exception past
    the documented contract, so the full evidence check must stay in force.
    """
    if not items:
        return False
    for item in items:
        if not isinstance(item, dict):
            return False
        if item.get("severity") != "blocking":
            return False
        if item.get("status") != "resolved":
            return False
        if GIRA_CLOSURE_RE.match(_trimmed(item.get("summary"))):
            # Closure-only item (Gira writes "Resolved by reviewer run <id>.").
            # It records that a finding closed and carries no criterion
            # evidence, so it needs no open finding of its own to be present.
            continue
        key = (recorder, reviewer_ident.lower(), _trimmed(item.get("id")))
        if key not in open_findings:
            return False
    return True


def evaluate_pr_gate(
    *,
    repo: str,
    pr: object,
    reviews: object,
    policy: Policy | None,
    policy_error: str | None = None,
    acceptance_criteria: list[str] | None = None,
) -> GateResult:
    """Evaluate a PR against the policy using already-fetched GitHub data."""

    binding = _pr_binding(pr)
    if policy_error is not None or policy is None:
        return GateResult(
            EXIT_UNOBSERVABLE, UNOBSERVABLE, policy_error or "policy_unreadable"
        )
    if binding is None:
        return GateResult(EXIT_UNOBSERVABLE, UNOBSERVABLE, "pr_binding_unreadable")
    number, head_sha, base_sha, base_ref = binding
    if (
        not isinstance(acceptance_criteria, list)
        or not acceptance_criteria
        or not all(
            isinstance(criterion, str) and criterion.strip()
            for criterion in acceptance_criteria
        )
    ):
        return GateResult(
            EXIT_UNOBSERVABLE,
            UNOBSERVABLE,
            "acceptance_criteria_unavailable",
            number,
            head_sha,
        )

    if not isinstance(reviews, list):
        return GateResult(
            EXIT_UNOBSERVABLE,
            UNOBSERVABLE,
            "review_evidence_unreadable",
            number,
            head_sha,
        )

    ordered: list[tuple[datetime, int, dict[str, object]]] = []
    for review in reviews:
        if not isinstance(review, dict):
            return GateResult(
                EXIT_UNOBSERVABLE,
                UNOBSERVABLE,
                "review_evidence_unreadable",
                number,
                head_sha,
            )
        body = review.get("body")
        body_text = body if isinstance(body, str) else ""
        state = _review_state(review)
        if state not in {
            "APPROVED",
            "CHANGES_REQUESTED",
            "DISMISSED",
        } and not body_text.strip().startswith(RECEIPT_MARKER):
            continue
        review_id = review.get("id")
        if not _is_int(review_id) or review_id <= 0:
            return GateResult(
                EXIT_UNOBSERVABLE,
                UNOBSERVABLE,
                "review_evidence_unreadable",
                number,
                head_sha,
            )
        submitted = _parse_timestamp(review.get("submitted_at"))
        if submitted is None:
            return GateResult(
                EXIT_UNOBSERVABLE,
                UNOBSERVABLE,
                "review_evidence_unreadable",
                number,
                head_sha,
            )
        ordered.append((submitted, review_id, review))
    ordered.sort(key=lambda item: (item[0], item[1]))

    latest_state: dict[str, str] = {}
    for _, _, review in ordered:
        state = _review_state(review)
        if state not in {"APPROVED", "CHANGES_REQUESTED", "DISMISSED"}:
            continue
        login = _review_login(review)
        if not login:
            if state == "CHANGES_REQUESTED":
                return GateResult(
                    EXIT_REJECTED, REJECTED, "changes_requested", number, head_sha
                )
            continue
        latest_state[login.lower()] = state
    if any(state == "CHANGES_REQUESTED" for state in latest_state.values()):
        return GateResult(
            EXIT_REJECTED, REJECTED, "changes_requested", number, head_sha
        )

    if not policy.allowed_recorders:
        return GateResult(
            EXIT_REJECTED, REJECTED, "policy_denies_all_recorders", number, head_sha
        )
    if base_ref not in policy.allowed_base_branches:
        return GateResult(
            EXIT_REJECTED, REJECTED, "policy_base_branch_not_allowed", number, head_sha
        )

    trusted = policy.trusted_logins
    acceptance_covered_elsewhere = _current_acceptance_covered(
        repo=repo,
        pr_number=number,
        policy=policy,
        ordered=ordered,
        trusted=trusted,
        head_sha=head_sha,
        base_sha=base_sha,
        base_ref=base_ref,
        criteria=acceptance_criteria,
    )
    unresolved_malformed: dict[int, str] = {}
    unresolved_findings: set[tuple[str, str, str]] = set()
    unresolved_findings_all: set[tuple[str, str, str]] = set()
    decision: str | None = None
    stale = False

    for _, review_id, review in ordered:
        body = review.get("body")
        receipt, marked, decode_error = decode_receipt(
            body if isinstance(body, str) else ""
        )
        if not marked:
            continue
        login = _review_login(review)
        recorder = login.lower()
        if recorder not in trusted:
            continue

        if (
            decode_error is not None
            or _review_state(review) != "COMMENTED"
            or not _same_text(
                review.get("commit_id"),
                receipt.get("head_sha") if isinstance(receipt, dict) else "",
            )
        ):
            unresolved_malformed[review_id] = recorder
            decision = "invalid"
            continue
        assert isinstance(receipt, dict)
        if (
            _validate_receipt_history(
                repo=repo,
                pr_number=number,
                policy=policy,
                recorder=login,
                receipt=receipt,
            )
            is not None
        ):
            unresolved_malformed[review_id] = recorder
            decision = "invalid"
            continue

        current = (
            _same_text(receipt.get("head_sha"), head_sha)
            and _same_text(receipt.get("base_sha"), base_sha)
            and _trimmed(receipt.get("base_ref")) == base_ref
        )
        if not current:
            stale = True

        all_acceptance_satisfied = False
        if current:
            acceptance_error, all_acceptance_satisfied = acceptance_evidence_status(
                receipt, acceptance_criteria
            )
            receipt_findings = receipt.get("findings")
            findings_list = (
                receipt_findings if isinstance(receipt_findings, list) else []
            )
            has_resolution = any(
                isinstance(item, dict) and item.get("status") == "resolved"
                for item in findings_list
            )
            # The resolution-receipt exception is only for receipts whose every
            # item resolves a previously open blocking finding of the same
            # reviewer. Extra resolved items (for example a non-blocking AC
            # item) would widen the exception beyond the documented scope, so
            # they keep the full evidence check in force.
            reviewer_block = receipt.get("reviewer")
            reviewer_ident = (
                _trimmed(reviewer_block.get("id"))
                if isinstance(reviewer_block, dict)
                else ""
            )

            if (
                acceptance_error == "acceptance_evidence_coverage"
                and acceptance_covered_elsewhere
                and has_resolution
                and _pure_resolution_receipt(
                    findings_list, recorder, reviewer_ident, unresolved_findings_all
                )
                and _acceptance_items_are_valid(receipt, acceptance_criteria)
            ):
                # Resolution-only receipt: another current-head GO carries the
                # per-criterion evidence this repository requires.
                all_acceptance_satisfied = True
                acceptance_error = None
            if acceptance_error is not None:
                unresolved_malformed[review_id] = recorder
                decision = "invalid"
                continue

        staged_malformed = dict(unresolved_malformed)
        staged_findings = set(unresolved_findings)
        staged_findings_all = set(unresolved_findings_all)
        invalid = False

        supersedes = receipt.get("supersedes_review_ids", [])
        assert isinstance(supersedes, list)
        for superseded_id in supersedes:
            owner = staged_malformed.get(superseded_id)
            if owner != recorder:
                invalid = True
                break
        if not invalid:
            for superseded_id in supersedes:
                staged_malformed.pop(superseded_id, None)

            findings = receipt.get("findings", [])
            assert isinstance(findings, list)
            reviewer = receipt.get("reviewer")
            reviewer_id = (
                _trimmed(reviewer.get("id")) if isinstance(reviewer, dict) else ""
            )
            for finding in findings:
                assert isinstance(finding, dict)
                key = (recorder, reviewer_id.lower(), _trimmed(finding.get("id")))
                # Gira's receipt validator ignores non-blocking findings
                # entirely (issue #1713).  Match it: non-blocking open and
                # resolved items neither block nor close anything, so both
                # evaluators agree on every receipt set.  Only blocking open
                # findings are tracked and only a blocking resolved item may
                # close one this recorder and reviewer left open.
                if finding.get("severity") != "blocking":
                    continue
                if finding.get("status") == "open":
                    staged_findings_all.add(key)
                    staged_findings.add(key)
                    continue
                if key not in staged_findings_all:
                    invalid = True
                    break
                staged_findings_all.discard(key)
                staged_findings.discard(key)

        if invalid:
            unresolved_malformed[review_id] = recorder
            decision = "invalid"
            continue

        unresolved_malformed = staged_malformed
        unresolved_findings = staged_findings
        unresolved_findings_all = staged_findings_all

        if receipt.get("verdict") == "BLOCKED":
            if current:
                decision = "blocked"
            continue
        if current:
            decision = "go" if all_acceptance_satisfied else "acceptance_unsatisfied"

    if unresolved_malformed:
        return GateResult(
            EXIT_REJECTED, REJECTED, "recorded_review_invalid", number, head_sha
        )
    if unresolved_findings:
        return GateResult(
            EXIT_REJECTED, REJECTED, "recorded_review_blocked", number, head_sha
        )
    if decision == "invalid":
        return GateResult(
            EXIT_REJECTED, REJECTED, "recorded_review_invalid", number, head_sha
        )
    if decision == "acceptance_unsatisfied":
        return GateResult(
            EXIT_REJECTED,
            REJECTED,
            "acceptance_condition_unsatisfied",
            number,
            head_sha,
        )
    if decision == "blocked":
        return GateResult(
            EXIT_REJECTED, REJECTED, "recorded_review_blocked", number, head_sha
        )
    if decision == "go":
        return GateResult(
            EXIT_CONFIRMED, CONFIRMED, "recorded_review_go", number, head_sha
        )
    if stale:
        return GateResult(
            EXIT_UNOBSERVABLE, UNOBSERVABLE, "recorded_review_stale", number, head_sha
        )
    return GateResult(
        EXIT_UNOBSERVABLE, UNOBSERVABLE, "recorded_review_absent", number, head_sha
    )


# ---------------------------------------------------------------------------
# GitHub access (operations paths only; tests inject fixtures instead)
# ---------------------------------------------------------------------------


class CommandError(RuntimeError):
    def __init__(self, reason: str, exit_code: int | None = None) -> None:
        super().__init__(reason)
        self.reason = reason
        self.exit_code = exit_code


def _run_command(
    command: list[str], *, timeout: int = 60
) -> subprocess.CompletedProcess[str]:
    try:
        return subprocess.run(
            command, capture_output=True, text=True, timeout=timeout, check=False
        )
    except FileNotFoundError as exc:
        raise CommandError("command_missing") from exc
    except subprocess.TimeoutExpired as exc:
        raise CommandError("command_timeout") from exc


def _gh_json(arguments: list[str]) -> object:
    completed = _run_command(["gh", "api", *arguments])
    if completed.returncode != 0:
        raise CommandError("github_read_failed", completed.returncode)
    try:
        return json.loads(completed.stdout)
    except json.JSONDecodeError as exc:
        raise CommandError("github_response_invalid") from exc


def _gh_pages(arguments: list[str]) -> list[object]:
    payload = _gh_json(["--paginate", "--slurp", *arguments])
    pages = payload if isinstance(payload, list) else [payload]
    flattened: list[object] = []
    for page in pages:
        if isinstance(page, list):
            flattened.extend(page)
        else:
            flattened.append(page)
    return flattened


def resolve_repo(given: str | None) -> str:
    if given:
        if not REPO_RE.match(given):
            raise CommandError("invalid_repo")
        return given
    # Only an explicit argument or the CI-provided environment may name the
    # repository. A local git remote is not consulted: a checkout can track a
    # different repository than the pull request under review.
    candidate = os.environ.get("GITHUB_REPOSITORY", "").strip()
    if not candidate:
        return ""
    if not REPO_RE.match(candidate):
        raise CommandError("invalid_repo")
    return candidate


def fetch_pr(repo: str, reference: str) -> dict[str, object]:
    if reference.isdigit():
        payload = _gh_json([f"repos/{repo}/pulls/{int(reference)}"])
        if not isinstance(payload, dict):
            raise CommandError("github_response_invalid")
        return payload
    if not BRANCH_RE.match(reference):
        raise CommandError("invalid_pr_reference")
    owner = repo.split("/", 1)[0]
    branch = urllib.parse.quote(reference, safe="")
    matches = _gh_pages([f"repos/{repo}/pulls?head={owner}:{branch}&state=open"])
    open_prs = [item for item in matches if isinstance(item, dict)]
    if len(open_prs) != 1:
        raise CommandError("pr_not_found_or_ambiguous")
    return open_prs[0]


def fetch_reviews(repo: str, number: int) -> list[object]:
    return _gh_pages([f"repos/{repo}/pulls/{number}/reviews"])


def fetch_live_base_tip(repo: str, base_ref: str) -> str:
    """Return the current tip of the base branch.

    Gira resolves the finish policy at the pull request base commit. A base
    commit that is behind the live branch tip may predate a gate policy change,
    so the pre-check refuses to evaluate against a stale base.
    """

    if not BRANCH_RE.match(base_ref):
        raise CommandError("base_ref_invalid")
    try:
        payload = _gh_json([f"repos/{repo}/git/ref/heads/{base_ref}"])
    except CommandError as exc:
        raise CommandError("live_base_tip_unavailable") from exc
    obj = payload.get("object") if isinstance(payload, dict) else None
    sha = _trimmed(obj.get("sha")) if isinstance(obj, dict) else ""
    if not SHA_RE.match(sha):
        raise CommandError("live_base_tip_unavailable")
    return str(sha).lower()


def fetch_policy(repo: str, base_sha: str) -> Policy:
    if not SHA_RE.match(base_sha):
        raise CommandError("pr_binding_unreadable")
    try:
        payload = _gh_json([f"repos/{repo}/contents/{POLICY_PATH}?ref={base_sha}"])
    except CommandError as exc:
        raise CommandError("policy_unreadable") from exc
    if not isinstance(payload, dict):
        raise CommandError("policy_unreadable")
    if payload.get("encoding") != "base64" or not _is_str(payload.get("content")):
        raise CommandError("policy_unreadable")
    try:
        raw = base64.b64decode(str(payload["content"]), validate=False)
    except (ValueError, TypeError) as exc:
        raise CommandError("policy_unreadable") from exc
    policy, error = parse_policy(raw)
    if policy is None:
        raise CommandError(error or "policy_unreadable")
    return policy


def fetch_acceptance_criteria(repo: str, issue_number: int) -> list[str]:
    try:
        payload = _gh_json([f"repos/{repo}/issues/{issue_number}"])
    except CommandError as exc:
        raise CommandError("acceptance_criteria_unavailable") from exc
    body = payload.get("body") if isinstance(payload, dict) else None
    criteria = parse_acceptance_criteria(body if isinstance(body, str) else "")
    if not criteria:
        raise CommandError("acceptance_criteria_unavailable")
    return criteria


# ---------------------------------------------------------------------------
# Commands
# ---------------------------------------------------------------------------


def _verify_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="verify-independent-review",
        description="Merge gate for a base-bound independent review receipt.",
        allow_abbrev=False,
    )
    parser.add_argument(
        "--pr", required=True, help="Pull request number or head branch name."
    )
    parser.add_argument(
        "--repo",
        default=None,
        help=(
            "OWNER/REPO. When omitted, GITHUB_REPOSITORY is used in CI; if that "
            "is also unset the command fails closed with repo_unspecified. The "
            "git origin is never read."
        ),
    )
    parser.add_argument(
        "--expect-head",
        default=None,
        help=(
            "Fail closed when the PR head moved away from this commit, so a "
            "re-run of an old workflow run cannot judge a newer head."
        ),
    )
    return parser


def _request_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="request-independent-review",
        description="Start an in-repository independent reviewer run. Receipt transmission is not approval.",
        allow_abbrev=False,
    )
    parser.add_argument(
        "--pr", required=True, help="Pull request number or head branch name."
    )
    parser.add_argument("--scope", required=True, help="What the review covers.")
    parser.add_argument(
        "--acceptance", required=True, help="Acceptance criteria to verify."
    )
    parser.add_argument(
        "--ticket",
        type=int,
        default=None,
        help="Linked issue number; derived from the PR body when omitted.",
    )
    parser.add_argument(
        "--implementer-run-id",
        required=True,
        help=(
            "Implementation execution ID for independence checking. Required: "
            "an unspecified value would let the reviewer record a receipt that "
            "cannot be checked for independence."
        ),
    )
    parser.add_argument(
        "--repo",
        default=None,
        help=(
            "OWNER/REPO. When omitted, GITHUB_REPOSITORY is used in CI; if that "
            "is also unset the command fails closed with repo_unspecified. The "
            "git origin is never read."
        ),
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print the plan without starting a reviewer run.",
    )
    return parser


def _sanitize_inline(value: str) -> str:
    return re.sub(
        r"\s+", " ", value.replace("\r", " ").replace("\n", " ").replace("\t", " ")
    ).strip()


def _contains_forbidden_word(value: str) -> bool:
    return any(word in value for word in FORBIDDEN_REQUEST_WORDS)


def _linked_ticket(pr: dict[str, object]) -> int | None:
    body = pr.get("body")
    if not isinstance(body, str):
        return None
    found = re.findall(r"(?:Closes|Fixes|Resolves)\s+#(\d+)", body, flags=re.IGNORECASE)
    unique = sorted({int(item) for item in found})
    return unique[0] if len(unique) == 1 else None


def cmd_verify(arguments: list[str]) -> int:
    try:
        args = _verify_parser().parse_args(arguments)
    except SystemExit as exc:
        return EXIT_USAGE if exc.code != 0 else EXIT_CONFIRMED
    try:
        repo = resolve_repo(args.repo)
        if not repo:
            # Never guess a repository: an empty value would query a bogus
            # path and quietly inspect the wrong repository elsewhere.
            raise CommandError("repo_unspecified")
        pr = fetch_pr(repo, args.pr)
        binding = _pr_binding(pr)
        if binding is None:
            raise CommandError("pr_binding_unreadable")
        number, head_sha, base_sha, base_ref = binding
        if args.expect_head and args.expect_head.strip().lower() != head_sha.lower():
            raise CommandError("head_moved")
        if fetch_live_base_tip(repo, base_ref) != base_sha:
            raise CommandError("base_sha_stale")
        linked_issue = _linked_ticket(pr)
        if linked_issue is None:
            raise CommandError("linked_issue_unavailable")
        policy = fetch_policy(repo, base_sha)
        criteria = fetch_acceptance_criteria(repo, linked_issue)
        reviews = fetch_reviews(repo, number)
    except CommandError as exc:
        result = GateResult(
            EXIT_UNOBSERVABLE,
            UNOBSERVABLE,
            exc.reason,
        )
        print(result.line())
        return EXIT_UNOBSERVABLE

    result = evaluate_pr_gate(
        repo=repo,
        pr=pr,
        reviews=reviews,
        policy=policy,
        acceptance_criteria=criteria,
    )
    print(result.line())
    return result.code


def cmd_request(arguments: list[str]) -> int:
    try:
        args = _request_parser().parse_args(arguments)
    except SystemExit as exc:
        return EXIT_USAGE if exc.code != 0 else EXIT_CONFIRMED

    scope = _sanitize_inline(args.scope)
    acceptance = _sanitize_inline(args.acceptance)
    if (
        not scope
        or not acceptance
        or _contains_forbidden_word(scope)
        or _contains_forbidden_word(acceptance)
    ):
        print("ERROR: invalid --scope or --acceptance value", file=sys.stderr)
        return EXIT_USAGE
    if args.ticket is not None and args.ticket <= 0:
        print("ERROR: --ticket must be a positive integer", file=sys.stderr)
        return EXIT_USAGE

    try:
        repo = resolve_repo(args.repo)
        if not repo:
            # Never guess a repository: an empty value would query a bogus
            # path and quietly inspect the wrong repository elsewhere.
            raise CommandError("repo_unspecified")
        pr = fetch_pr(repo, args.pr)
    except CommandError as exc:
        code = (
            EXIT_USAGE
            if exc.reason in {"invalid_repo", "invalid_pr_reference"}
            else EXIT_UNOBSERVABLE
        )
        print(f"ERROR: request_resolution_failed reason={exc.reason}", file=sys.stderr)
        return code

    binding = _pr_binding(pr)
    if binding is None:
        print(
            "ERROR: request_resolution_failed reason=pr_binding_unreadable",
            file=sys.stderr,
        )
        return EXIT_UNOBSERVABLE
    number, head_sha, _base_sha, _base_ref = binding

    ticket = args.ticket if args.ticket is not None else _linked_ticket(pr)
    if ticket is None:
        print(
            "ERROR: --ticket is required when the PR body has no single linked issue",
            file=sys.stderr,
        )
        return EXIT_USAGE

    if args.dry_run:
        print(f"DRY_RUN ticket={ticket} repo={repo} pr={number} head={head_sha}")
        return EXIT_CONFIRMED

    try:
        criteria = fetch_acceptance_criteria(repo, ticket)
    except CommandError as exc:
        print(
            f"ERROR: acceptance_criteria_unavailable reason={exc.reason}",
            file=sys.stderr,
        )
        return EXIT_UNOBSERVABLE

    implementer = _sanitize_inline(args.implementer_run_id)
    criteria_brief = " | ".join(
        f"{index}) {criterion}" for index, criterion in enumerate(criteria, 1)
    )
    context = (
        f"PR #{number} head {head_sha}. Implementer run: {implementer}. "
        f"Scope: {scope}. Acceptance: {acceptance}. "
        f"Issue acceptance criteria: {criteria_brief}. "
        "Run the review in a different execution from the implementer and record both run IDs. "
        "For each criterion, add a finding with id AC-1..AC-N whose summary contains the criterion "
        "and labelled lines: command= or input=, observed=, environment=real|substitute, counter=. "
        "Add scope= when environment=substitute. Attach at least one https evidence ref per criterion. "
        "A GO verdict is invalid unless every criterion is observed satisfied. "
        "Submit the result as one COMMENTED pull-request review whose body is the marker "
        f"{RECEIPT_MARKER} followed by exactly one JSON object of the gira-independent-review/v1 "
        f"envelope. Receipt envelope fields: {','.join(RECEIPT_FIELD_ORDER)}. "
        f"Bind it to the reviewed head {head_sha}, base {_base_sha}, and base ref {_base_ref}. "
        "Use your own reviewer run id and run ref, which must "
        f"differ from the implementer run {implementer}. "
        f"Submit with: gh api repos/{repo}/pulls/{number}/reviews -f commit_id={head_sha} "
        "-f event=COMMENT -F body=@<receipt.md>. The commit_id pins the review to the "
        "reviewed head; gh pr review cannot send it, so it is not sufficient here. "
        "Posting your own review does not modify repository files; do not edit, commit, or push code."
    )
    command = [
        "gira",
        "run",
        "start",
        str(ticket),
        "--repo",
        repo,
        "--role",
        "reviewer",
        "--apply",
        "--exec",
        "--context",
        context,
    ]
    try:
        completed = _run_command(command, timeout=120)
    except CommandError as exc:
        print(f"ERROR: reviewer_run_start_failed reason={exc.reason}", file=sys.stderr)
        return EXIT_UNOBSERVABLE
    if completed.returncode != 0:
        print(
            f"ERROR: reviewer_run_start_failed internal_exit={completed.returncode}",
            file=sys.stderr,
        )
        return EXIT_UNOBSERVABLE

    match = re.search(r"run start:\s+(\S+)\s+status=", completed.stdout)
    run_id = match.group(1) if match else "unknown"
    print(
        f"REQUEST_SENT ticket={ticket} repo={repo} pr={number} head={head_sha} run_id={run_id}"
    )
    return EXIT_CONFIRMED


def main(arguments: list[str]) -> int:
    if not arguments:
        print("usage: independent_review_gate.py {request,verify} ...", file=sys.stderr)
        return EXIT_USAGE
    command, rest = arguments[0], arguments[1:]
    if command == "verify":
        return cmd_verify(rest)
    if command == "request":
        return cmd_request(rest)
    print(f"ERROR: unknown command: {command}", file=sys.stderr)
    return EXIT_USAGE


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
