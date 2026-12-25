#!/usr/bin/env python3
"""Classify changed files into selective CI job flags for StatPan/datapan-health.

Fail-closed design:
- --force-full (push to main, schedule, workflow_dispatch, ci:full label) runs full suite.
- Empty changed-file list or any unrecognized non-doc path runs full suite.
- Pure docs-only PRs skip heavy Go, Docker, archive-smoke, and diagnostics jobs.
- Required check gate job (`go`) always runs via `if: always()`.
"""
from __future__ import annotations

import argparse
import json
import pathlib
import sys
from typing import Iterable

FULL_TRIGGER_EXACT = {
    "go.mod",
    "go.sum",
    "Makefile",
    ".github/workflows/ci.yaml",
    "scripts/ci-select-scope.py",
    "scripts/ci-select-scope-test.py",
}

PURE_DOC_EXACT = {
    "README.md",
    "AGENTS.md",
    ".gitignore",
    ".dockerignore",
}

GOVERNANCE_DOC_EXACT = {
    "LICENSE",
    "NOTICE",
    "SECURITY.md",
    "THIRD_PARTY_NOTICES.md",
    "TRADEMARKS.md",
    "CONTRIBUTING.md",
}

GOVERNANCE_SCRIPT_EXACT = {
    "scripts/check-governance.sh",
    "scripts/check-private-vulnerability-reporting.sh",
    "scripts/check-private-vulnerability-reporting-test.sh",
    "scripts/check-runtime-publication-workflow.sh",
    "scripts/check-go-build-info.sh",
    "scripts/check-go-build-info-test.sh",
    "scripts/request-astra-review.sh",
    "scripts/test-request-astra-review.sh",
    "scripts/check-stale-base-policy.sh",
    "scripts/check-stale-base-policy-ci-precondition-test.sh",
}

GOVERNANCE_SCRIPT_PREFIXES = (
    "scripts/release-",
    "scripts/write-release-",
    "scripts/verify-release-",
    "scripts/test-runtime-",
    "release/",
    ".github/workflows/",
)

DOCKER_EXACT = {
    "Dockerfile",
    "compose.yaml",
    "scripts/image-smoke.sh",
    "scripts/verify-runtime-dependencies.sh",
}

DOCKER_PREFIXES = (
    "docker/",
    "release/",
)

DIAGNOSTICS_PREFIXES = (
    "cmd/health-compatibility/",
    "cmd/health-assertion-compatibility/",
    "cmd/health-correlation/",
    "cmd/health-diagnosis-project/",
    "cmd/health-diagnosis-doctor/",
    "cmd/health-schedule-coverage/",
    "testdata/correlation/",
    "config/",
    "schemas/",
)

FULL_GO_PACKAGE_PREFIXES = (
    "internal/health/",
    "schemas/",
    "config/",
    "testdata/",
)

FULL_GO_SCRIPT_EXACT = {
    "scripts/qa-liveness-e2e.sh",
    "scripts/generate-liveness-targets.py",
    "scripts/prepare-smoke-fixtures.py",
    "scripts/write-runtime-inventory.py",
    "scripts/build-release-oci.sh",
    "scripts/smoke.sh",
    "scripts/hf-publish-smoke.sh",
}


def normalize_path(raw: str) -> str:
    path = raw.strip().replace("\\", "/")
    while path.startswith("./"):
        path = path[2:]
    return path


def full_result(reason: str, file_count: int) -> dict[str, object]:
    return {
        "reason": reason,
        "file_count": file_count,
        "run_full": True,
        "docs_only": False,
        "run_governance": True,
        "run_go_unit": True,
        "run_go_race": True,
        "run_docker": True,
        "run_archive_smoke": True,
        "run_diagnostics": True,
        "run_visual": True,
        "go_test_packages": "./...",
    }


def package_pattern_for_go_path(path: str) -> str | None:
    if any(path.startswith(prefix) for prefix in FULL_GO_PACKAGE_PREFIXES):
        return "./..."
    parts = path.split("/")
    if len(parts) >= 3 and parts[0] in ("internal", "cmd"):
        return f"./{parts[0]}/{parts[1]}/..."
    if path.endswith(".go"):
        return "./..."
    return None


def classify(paths: Iterable[str], force_full: bool = False) -> dict[str, object]:
    cleaned = sorted({normalize_path(p) for p in paths if normalize_path(p)})
    if force_full:
        return full_result("force_full", len(cleaned))
    if not cleaned:
        return full_result("empty_diff_fail_closed", 0)

    run_governance = False
    run_go_unit = False
    run_docker = False
    run_archive_smoke = False
    run_diagnostics = False
    run_visual = False
    saw_non_doc = False
    go_packages: set[str] = set()
    need_all_go_packages = False

    for path in cleaned:
        if path in FULL_TRIGGER_EXACT:
            return full_result(f"core_file:{path}", len(cleaned))

        matched = False

        # Pure documentation and repository metadata files
        if path in PURE_DOC_EXACT or path.startswith("dataset-card/"):
            matched = True
        elif path.startswith("docs/evidence/"):
            matched = True
            run_visual = True
        elif path.startswith("docs/"):
            matched = True

        # Root governance/legal documents trigger lightweight governance check only
        if path in GOVERNANCE_DOC_EXACT:
            matched = True
            run_governance = True

        # Governance and release-contract scripts/workflows
        if path in GOVERNANCE_SCRIPT_EXACT or path.startswith(GOVERNANCE_SCRIPT_PREFIXES):
            matched = True
            saw_non_doc = True
            run_governance = True

        # Docker / runtime image inputs
        if path in DOCKER_EXACT or path.startswith(DOCKER_PREFIXES):
            matched = True
            saw_non_doc = True
            run_docker = True

        # Archive package / CLI
        if path.startswith("internal/archive/") or path.startswith("cmd/health-archive/"):
            matched = True
            saw_non_doc = True
            run_archive_smoke = True
            run_go_unit = True
            go_packages.add("./internal/archive/..." if path.startswith("internal/archive/") else "./cmd/health-archive/...")

        # Diagnostics / compatibility / schedule-coverage inputs
        if path.startswith(DIAGNOSTICS_PREFIXES):
            matched = True
            saw_non_doc = True
            run_diagnostics = True
            run_go_unit = True
            pkg = package_pattern_for_go_path(path)
            if pkg == "./...":
                need_all_go_packages = True
            elif pkg:
                go_packages.add(pkg)
            else:
                need_all_go_packages = True

        # HTML / visual templates under internal/health
        if path.startswith("internal/health/") and "html" in pathlib.Path(path).name.lower():
            matched = True
            saw_non_doc = True
            run_visual = True
            run_go_unit = True
            need_all_go_packages = True

        # Other Go code, tests, schemas, config, testdata, and Go QA scripts
        if path in FULL_GO_SCRIPT_EXACT:
            matched = True
            saw_non_doc = True
            run_go_unit = True
            need_all_go_packages = True
        elif path.startswith(("internal/", "cmd/", "schemas/", "config/", "testdata/")):
            matched = True
            saw_non_doc = True
            run_go_unit = True
            pkg = package_pattern_for_go_path(path)
            if pkg == "./..." or pkg is None:
                need_all_go_packages = True
            else:
                go_packages.add(pkg)

        if not matched:
            return full_result(f"unrecognized_path:{path}", len(cleaned))

    if run_go_unit:
        if need_all_go_packages or not go_packages:
            go_test_packages = "./..."
        else:
            go_test_packages = " ".join(sorted(go_packages))
    else:
        go_test_packages = ""

    docs_only = not saw_non_doc and not run_go_unit and not run_docker and not run_archive_smoke and not run_diagnostics
    if docs_only:
        reason = "docs_only"
    else:
        reason = "selective"

    return {
        "reason": reason,
        "file_count": len(cleaned),
        "run_full": False,
        "docs_only": docs_only,
        "run_governance": run_governance,
        "run_go_unit": run_go_unit,
        "run_go_race": False,
        "run_docker": run_docker,
        "run_archive_smoke": run_archive_smoke,
        "run_diagnostics": run_diagnostics,
        "run_visual": run_visual,
        "go_test_packages": go_test_packages,
    }


def write_github_output(output_path: str, result: dict[str, object]) -> None:
    lines: list[str] = []
    for key, value in result.items():
        if isinstance(value, bool):
            encoded = "true" if value else "false"
        else:
            encoded = str(value)
        lines.append(f"{key}={encoded}\n")
    with open(output_path, "a", encoding="utf-8") as fh:
        fh.writelines(lines)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Select CI checks based on changed files.")
    parser.add_argument("--event", default="", help="GitHub event name (informational).")
    parser.add_argument("--force-full", action="store_true", help="Force full CI suite.")
    parser.add_argument("--files-file", default="", help="Path to newline-delimited changed file list.")
    parser.add_argument("--github-output", default="", help="Path to GITHUB_OUTPUT file.")
    args = parser.parse_args(argv)

    if args.files_file:
        text = pathlib.Path(args.files_file).read_text(encoding="utf-8")
        paths = text.splitlines()
    elif args.force_full:
        paths = []
    else:
        paths = sys.stdin.read().splitlines()

    result = classify(paths, force_full=args.force_full)
    if args.github_output:
        write_github_output(args.github_output, result)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
