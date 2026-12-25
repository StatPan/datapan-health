#!/usr/bin/env python3
"""Unit tests for scripts/ci-select-scope.py."""
from __future__ import annotations

import importlib.util
import pathlib
import sys
import unittest

SCRIPT_PATH = pathlib.Path(__file__).with_name("ci-select-scope.py")
SPEC = importlib.util.spec_from_file_location("ci_select_scope", SCRIPT_PATH)
assert SPEC and SPEC.loader
MOD = importlib.util.module_from_spec(SPEC)
sys.modules["ci_select_scope"] = MOD
SPEC.loader.exec_module(MOD)


class CISelectScopeTest(unittest.TestCase):
    def test_docs_only_skips_heavy_checks(self) -> None:
        res = MOD.classify(["docs/public-status-api.md", "README.md"])
        self.assertFalse(res["run_full"])
        self.assertTrue(res["docs_only"])
        self.assertFalse(res["run_go_unit"])
        self.assertFalse(res["run_go_race"])
        self.assertFalse(res["run_docker"])
        self.assertFalse(res["run_archive_smoke"])
        self.assertFalse(res["run_diagnostics"])
        self.assertFalse(res["run_governance"])
        self.assertFalse(res["run_visual"])

    def test_docs_evidence_triggers_visual_only(self) -> None:
        res = MOD.classify(["docs/evidence/status-desktop.png"])
        self.assertTrue(res["docs_only"])
        self.assertTrue(res["run_visual"])
        self.assertFalse(res["run_go_unit"])
        self.assertFalse(res["run_docker"])

    def test_archive_change_is_scoped(self) -> None:
        res = MOD.classify(["internal/archive/archive.go"])
        self.assertFalse(res["run_full"])
        self.assertTrue(res["run_go_unit"])
        self.assertTrue(res["run_archive_smoke"])
        self.assertEqual(res["go_test_packages"], "./internal/archive/...")
        self.assertFalse(res["run_docker"])
        self.assertFalse(res["run_go_race"])
        self.assertFalse(res["run_diagnostics"])

    def test_health_change_runs_full_go_without_docker_or_race(self) -> None:
        res = MOD.classify(["internal/health/liveness_api.go"])
        self.assertFalse(res["run_full"])
        self.assertTrue(res["run_go_unit"])
        self.assertEqual(res["go_test_packages"], "./...")
        self.assertFalse(res["run_docker"])
        self.assertFalse(res["run_go_race"])
        self.assertFalse(res["run_diagnostics"])

    def test_docker_only_change(self) -> None:
        res = MOD.classify(["Dockerfile"])
        self.assertFalse(res["run_full"])
        self.assertTrue(res["run_docker"])
        self.assertFalse(res["run_go_unit"])
        self.assertFalse(res["run_go_race"])

    def test_governance_script_only(self) -> None:
        res = MOD.classify(["scripts/release-governance-smoke.sh"])
        self.assertFalse(res["run_full"])
        self.assertTrue(res["run_governance"])
        self.assertFalse(res["run_docker"])
        self.assertFalse(res["run_go_unit"])

    def test_review_gate_scripts_classified_as_governance(self) -> None:
        for path in ("scripts/request-astra-review.sh", "scripts/test-request-astra-review.sh",
                     "scripts/check-stale-base-policy.sh", "scripts/check-stale-base-policy-ci-precondition-test.sh"):
            res = MOD.classify([path])
            self.assertFalse(res["run_full"], f"expected scoped CI for {path}")
            self.assertTrue(res["run_governance"])
            self.assertFalse(res["run_docker"])
            self.assertFalse(res["run_go_unit"])

    def test_governance_root_doc_runs_lightweight_governance_only(self) -> None:
        res = MOD.classify(["SECURITY.md"])
        self.assertTrue(res["docs_only"])
        self.assertTrue(res["run_governance"])
        self.assertFalse(res["run_go_unit"])
        self.assertFalse(res["run_docker"])

    def test_core_files_and_force_full(self) -> None:
        for path in ("go.mod", "Makefile", ".github/workflows/ci.yaml", "scripts/ci-select-scope.py"):
            res = MOD.classify([path])
            self.assertTrue(res["run_full"], f"expected run_full for {path}")
            self.assertTrue(res["run_go_race"])
            self.assertTrue(res["run_docker"])
            self.assertTrue(res["run_diagnostics"])
        forced = MOD.classify(["docs/public-status-api.md"], force_full=True)
        self.assertTrue(forced["run_full"])
        self.assertEqual(forced["reason"], "force_full")

    def test_empty_and_unknown_fail_closed(self) -> None:
        empty = MOD.classify([])
        self.assertTrue(empty["run_full"])
        self.assertEqual(empty["reason"], "empty_diff_fail_closed")
        unknown = MOD.classify(["some/new/unknown-file.txt"])
        self.assertTrue(unknown["run_full"])
        self.assertTrue(str(unknown["reason"]).startswith("unrecognized_path:"))

    def test_diagnostics_and_schema_changes(self) -> None:
        res = MOD.classify(["schemas/datapan.health-liveness-list.v1.schema.json"])
        self.assertFalse(res["run_full"])
        self.assertTrue(res["run_diagnostics"])
        self.assertTrue(res["run_go_unit"])
        self.assertEqual(res["go_test_packages"], "./...")
        self.assertFalse(res["run_docker"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
