#!/usr/bin/env python3
"""Conformance tests for scripts/check-review-base-binding.sh.

The guard is intentionally separate from check-stale-base-policy.sh:
unrelated commits advancing the base branch leave policy blobs unchanged
(drift guard returns 0) but must still fail the live base binding guard.
"""

from __future__ import annotations

import os
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BINDING = ROOT / "scripts" / "check-review-base-binding.sh"
DRIFT = ROOT / "scripts" / "check-stale-base-policy.sh"


def git(repo: Path, *args: str) -> str:
    env = {
        **os.environ,
        "GIT_AUTHOR_NAME": "Review Gate Test",
        "GIT_AUTHOR_EMAIL": "review-gate-test@example.invalid",
        "GIT_COMMITTER_NAME": "Review Gate Test",
        "GIT_COMMITTER_EMAIL": "review-gate-test@example.invalid",
    }
    completed = subprocess.run(
        ["git", "-C", str(repo), *args],
        check=True,
        capture_output=True,
        text=True,
        env=env,
    )
    return completed.stdout.strip()


def write(repo: Path, relative: str, content: str) -> None:
    path = repo / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")


def commit(repo: Path, message: str) -> str:
    git(repo, "add", "-A")
    git(repo, "commit", "-m", message)
    return git(repo, "rev-parse", "HEAD")


class ReviewBaseBindingTest(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = tempfile.TemporaryDirectory(prefix="review-base-binding-")
        self.repo = Path(self._tmp.name)
        git(self.repo, "init", "-b", "master")
        write(self.repo, "README.md", "base\n")
        write(
            self.repo,
            ".gira/config.yaml",
            "finish_review_policy: required_or_recorded_independent\n",
        )
        write(
            self.repo,
            "config/independent-review-gate.v1.json",
            '{"schema_version":"independent-review-gate/v1","policy":"required_or_recorded_independent",'
            '"allowed_recorders":["StatPan"],"allowed_base_branches":["main"]}\n',
        )
        self.root = commit(self.repo, "root")
        git(self.repo, "checkout", "-b", "pr-base")
        write(self.repo, "pr.txt", "base\n")
        self.base = commit(self.repo, "pr base")
        git(self.repo, "checkout", "-b", "live-unrelated")
        write(self.repo, "unrelated.txt", "unrelated\n")
        self.live_unrelated = commit(self.repo, "unrelated live commit")
        git(self.repo, "checkout", "-b", "head-current", "pr-base")
        write(self.repo, "head.txt", "current\n")
        self.head_current = commit(self.repo, "current head")
        git(self.repo, "checkout", "-b", "head-unrelated", "master")
        write(self.repo, "other.txt", "other\n")
        self.head_unrelated = commit(self.repo, "unrelated head")
        self.set_live_tip("main", self.base)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def set_live_tip(self, ref: str, sha: str) -> None:
        git(self.repo, "update-ref", f"refs/remotes/origin/{ref}", sha)

    def run_binding(self, *args: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            ["bash", str(BINDING), "--repo-dir", str(self.repo), *args],
            capture_output=True,
            text=True,
        )

    def run_drift(self, base: str, live: str) -> subprocess.CompletedProcess[str]:
        return subprocess.run(
            [
                "bash",
                str(DRIFT),
                "--base-sha",
                base,
                "--live-base-sha",
                live,
                "--repo-dir",
                str(self.repo),
            ],
            capture_output=True,
            text=True,
        )

    def test_current_base_and_descendant_head_pass(self) -> None:
        result = self.run_binding(
            "--base-sha",
            self.base,
            "--head-sha",
            self.head_current,
            "--base-ref",
            "main",
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("BASE_BINDING_CURRENT", result.stdout)

    def test_unrelated_live_commit_fails_binding_but_passes_policy_drift(self) -> None:
        self.set_live_tip("main", self.live_unrelated)
        drift = self.run_drift(self.base, self.live_unrelated)
        self.assertEqual(drift.returncode, 0, drift.stderr)
        self.assertIn("BASE_POLICY_CURRENT", drift.stdout)
        binding = self.run_binding(
            "--base-sha",
            self.base,
            "--head-sha",
            self.head_current,
            "--base-ref",
            "main",
        )
        self.assertEqual(binding.returncode, 1)
        self.assertIn("BASE_BINDING_STALE", binding.stderr)

    def test_head_not_descendant_of_base_fails(self) -> None:
        result = self.run_binding(
            "--base-sha",
            self.base,
            "--head-sha",
            self.head_unrelated,
            "--base-ref",
            "main",
        )
        self.assertEqual(result.returncode, 1)
        self.assertIn("BASE_BINDING_NOT_ANCESTOR", result.stderr)

    def test_missing_live_ref_fails_closed(self) -> None:
        result = self.run_binding(
            "--base-sha",
            self.base,
            "--head-sha",
            self.head_current,
            "--base-ref",
            "missing",
        )
        self.assertEqual(result.returncode, 1)
        self.assertIn("BASE_BINDING_MISSING", result.stderr)

    def test_missing_base_commit_fails_closed(self) -> None:
        result = self.run_binding(
            "--base-sha",
            "f" * 40,
            "--head-sha",
            self.head_current,
            "--base-ref",
            "main",
        )
        self.assertEqual(result.returncode, 1)
        self.assertIn("BASE_BINDING_MISSING", result.stderr)

    def test_missing_head_commit_fails_closed(self) -> None:
        result = self.run_binding(
            "--base-sha", self.base, "--head-sha", "e" * 40, "--base-ref", "main"
        )
        self.assertEqual(result.returncode, 1)
        self.assertIn("BASE_BINDING_MISSING", result.stderr)

    def test_usage_error_returns_two(self) -> None:
        result = self.run_binding("--base-sha", "not-a-sha")
        self.assertEqual(result.returncode, 2)


if __name__ == "__main__":
    unittest.main()
