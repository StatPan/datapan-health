package main

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
)

func TestRunRefusesNonManualMainBeforeReadingCredential(t *testing.T) {
	for _, variables := range []map[string]string{
		{"GITHUB_EVENT_NAME": "schedule", "GITHUB_REPOSITORY": "StatPan/datapan-health", "GITHUB_REF": "refs/heads/main"},
		{"GITHUB_EVENT_NAME": "workflow_dispatch", "GITHUB_REPOSITORY": "different/datapan-health", "GITHUB_REF": "refs/heads/main"},
		{"GITHUB_EVENT_NAME": "workflow_dispatch", "GITHUB_REPOSITORY": "StatPan/datapan-health", "GITHUB_REF": "refs/heads/feature"},
		{"GITHUB_EVENT_NAME": "workflow_dispatch", "GITHUB_REPOSITORY": "StatPan/datapan-health", "GITHUB_REF": "refs/heads/main", "GITHUB_RUN_ATTEMPT": "2"},
		{"GITHUB_EVENT_NAME": "workflow_dispatch", "GITHUB_REPOSITORY": "statpan/datapan-health", "GITHUB_REF": "refs/heads/main"},
		{"GITHUB_EVENT_NAME": "workflow_dispatch", "GITHUB_REPOSITORY": "StatPan/datapan-health", "GITHUB_REF": "refs/heads/MAIN"},
	} {
		getenv := func(name string) string {
			value, ok := variables[name]
			if !ok {
				t.Fatalf("unexpected environment lookup: %s", name)
			}
			return value
		}
		err := run(context.Background(), []string{"--registry-dir", t.TempDir()}, getenv)
		if err == nil || !strings.Contains(err.Error(), "manual datapan-health main workflow") {
			t.Fatalf("unexpected workflow check: %v", err)
		}
	}
}

func TestCandidateCheckDoesNotReadEnvironmentOrCreateOutput(t *testing.T) {
	root := t.TempDir()
	getenv := func(name string) string {
		t.Fatalf("unexpected environment lookup: %s", name)
		return ""
	}
	err := run(context.Background(), []string{"--check-candidate", "--registry-dir", root}, getenv)
	if err == nil || !strings.Contains(err.Error(), "manifest.json") {
		t.Fatalf("missing manifest result: %v", err)
	}
	for _, extra := range [][]string{
		{"--output-dir", filepath.Join(root, "artifact")}, {"--datapan-cli", "/bin/true"}, {"--shard-index", "1"},
	} {
		err := run(context.Background(), append([]string{"--check-candidate", "--registry-dir", root}, extra...), getenv)
		if err == nil || !strings.Contains(err.Error(), "invalid health registry producer arguments") {
			t.Fatalf("candidate-only accepted unsupported arguments: %v", err)
		}
	}
}

func TestInternalWorkerCannotBypassManualMainCheck(t *testing.T) {
	args := []string{"internal-observe-pinned-shard", "/bin/true", "/does-not-exist", "/also-absent"}
	for _, given := range []string{"schedule", ""} {
		err := run(context.Background(), args, func(name string) string {
			if name != "GITHUB_EVENT_NAME" {
				t.Fatalf("unexpected environment lookup: %s", name)
			}
			return given
		})
		if err == nil || !strings.Contains(err.Error(), "manual datapan-health main workflow") {
			t.Fatalf("wrong internal worker rejection: %v", err)
		}
	}
}
