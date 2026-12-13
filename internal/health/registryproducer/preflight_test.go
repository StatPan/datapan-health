package registryproducer

import (
	"bytes"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"
)

func TestKeylessPreflightNotLiveEvidence(t *testing.T) {
	plans, err := verifyPlan(reviewedPlan)
	if err != nil {
		t.Fatal(err)
	}
	candidate := Candidate{plans: plans}
	checked := time.Date(2026, 12, 13, 0, 0, 0, 0, time.UTC)
	var b bytes.Buffer
	if err := encodePreflight(&b, candidate, strings.Repeat("a", 40), "123", strings.Repeat("b", 64), checked); err != nil {
		t.Fatal(err)
	}
	var report preflightReport
	if json.Unmarshal(b.Bytes(), &report) != nil || report.Schema != "datapan.health-registry-preflight.v1" || report.RunID != "health-preflight-gha-123-1" || report.Admissible || report.Plan != planSHA || report.Candidate != CandidateRevision {
		t.Fatal("incorrect preflight identity")
	}
	for _, forbidden := range []string{"observed_at", "completed_at", "health-run-gha-", "verified", "https://", SecretEnvironment} {
		if strings.Contains(b.String(), forbidden) {
			t.Fatalf("unexpected %s in skip report", forbidden)
		}
	}
	if bytes.Count(b.Bytes(), []byte(`"request_started":false`)) != 8 || bytes.Count(b.Bytes(), []byte(`"response_observed":false`)) != 8 || !bytes.Contains(b.Bytes(), []byte(`"admissible":false`)) {
		t.Fatal("missing negative evidence")
	}
	for i, shard := range report.Shards {
		if shard.Index != i || shard.Digest != plans[i].ShardDigest || !shard.CheckedAt.Equal(checked) || shard.State != "skipped" || shard.Reason != "credential_unavailable" || shard.RequestStarted || shard.ResponseObserved {
			t.Errorf("invalid shard %d", i)
		}
	}
	candidate.plans[7] = plans[0]
	b.Reset()
	if encodePreflight(&b, candidate, "", "", "", checked) == nil || b.Len() != 0 {
		t.Fatal("exported partial or conflicting membership")
	}
}

func TestPreflightRejectsInvalidContextBeforeInputAndNeverLooksUpKey(t *testing.T) {
	env := map[string]string{"GITHUB_EVENT_NAME": "schedule", "GITHUB_REPOSITORY": producerRepo, "GITHUB_REF": "refs/heads/main", "GITHUB_RUN_ATTEMPT": "1", "GITHUB_SHA": strings.Repeat("a", 40), "GITHUB_RUN_ID": "123"}
	for key, value := range map[string]string{"GITHUB_EVENT_NAME": "pull_request", "GITHUB_REPOSITORY": "fork", "GITHUB_REF": "refs/heads/other", "GITHUB_RUN_ATTEMPT": "2", "GITHUB_SHA": "short", "GITHUB_RUN_ID": "0"} {
		var b bytes.Buffer
		err := WritePreflight(&b, "", "", func(k string) string {
			if k == key {
				return value
			}
			v, ok := env[k]
			if !ok {
				t.Fatal("unexpected environment lookup")
			}
			return v
		})
		if err == nil || err.Error() != "invalid preflight identity" || b.Len() != 0 {
			t.Errorf("did not reject %s", key)
		}
	}
	for _, event := range []string{"schedule", "workflow_dispatch"} {
		env["GITHUB_EVENT_NAME"] = event
		var b bytes.Buffer
		err := WritePreflight(&b, t.TempDir(), "", func(k string) string {
			if _, ok := env[k]; !ok {
				t.Fatal("unexpected environment lookup")
			}
			return env[k]
		})
		if err == nil || err.Error() == "invalid preflight identity" || b.Len() != 0 {
			t.Fatal("missing checkout must fail without bytes")
		}
	}
}

func TestPreflightWorkflowIsolation(t *testing.T) {
	raw, err := os.ReadFile("../../../.github/workflows/registry-observation-preflight.yml")
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	if strings.Contains(text, "\nconcurrency:") || !strings.Contains(text, "github.run_attempt == 1\n    concurrency:\n      group: registry-keyless-preflight\n      cancel-in-progress: false\n") {
		t.Fatal("only eligible main first-attempt jobs may enter the preflight queue")
	}
	for _, token := range []string{"secrets.", SecretEnvironment, "./cmd/health-registry-producer", "health-registry-observation-", "overwrite:", "retention-days:"} {
		if strings.Contains(text, token) {
			t.Fatalf("unexpected preflight workflow token %s", token)
		}
	}
	for _, token := range []string{"ref: " + CandidateRevision, "contents: read", "env -i ", "github.run_attempt == 1", "./cmd/health-registry-preflight", "test \"$version\" = " + observeCapableRelease, "sha256sum --check --status", "sha256sum \"$RUNNER_TEMP/preflight.json\"", "if-no-files-found: error"} {
		if !strings.Contains(text, token) {
			t.Fatalf("missing %s", token)
		}
	}
}
