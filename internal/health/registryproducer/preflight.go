package registryproducer

import (
	"encoding/json"
	"errors"
	"io"
	"regexp"
	"time"

	"github.com/StatPan/datapan-health/config"
)

// Deliberately distinct from a live run, including the ID namespace and
// checked_at clock. There is no observed_at or path to Registry admission.
type preflightReport struct {
	Schema     string            `json:"schema_version"`
	Repository string            `json:"producer_repository"`
	Revision   string            `json:"producer_revision"`
	RunID      string            `json:"preflight_id"`
	Candidate  string            `json:"registry_revision"`
	Manifest   string            `json:"manifest_sha256"`
	Source     string            `json:"source_registry_sha256"`
	Plan       string            `json:"plan_sha256"`
	Selection  string            `json:"selection_sha256"`
	Admission  string            `json:"admission_policy_sha256"`
	CLIRelease string            `json:"cli_release"`
	CLIHash    string            `json:"cli_binary_sha256"`
	Admissible bool              `json:"admissible"`
	Shards     [8]preflightShard `json:"shards"`
}

type preflightShard struct {
	Index            int       `json:"shard_index"`
	Digest           string    `json:"membership_digest"`
	CheckedAt        time.Time `json:"checked_at"`
	State            string    `json:"terminal_state"`
	Reason           string    `json:"reason"`
	RequestStarted   bool      `json:"request_started"`
	ResponseObserved bool      `json:"response_observed"`
}

var preflightRevision = regexp.MustCompile(`^[0-9a-f]{40}$`)
var preflightRun = regexp.MustCompile(`^[1-9][0-9]{0,19}$`)

// WritePreflight verifies the materialized candidate and the CLI bytes. The
// CLI is never invoked. A missing or changed input produces no skip evidence.
func WritePreflight(out io.Writer, root, cli string, getenv func(string) string) error {
	event := getenv("GITHUB_EVENT_NAME")
	revision, id := getenv("GITHUB_SHA"), getenv("GITHUB_RUN_ID")
	if (event != "schedule" && event != "workflow_dispatch") || getenv("GITHUB_REPOSITORY") != producerRepo || getenv("GITHUB_REF") != "refs/heads/main" || getenv("GITHUB_RUN_ATTEMPT") != "1" || !preflightRevision.MatchString(revision) || !preflightRun.MatchString(id) {
		return errors.New("invalid preflight identity")
	}
	candidate, err := VerifyCandidate(root)
	if err != nil {
		return err
	}
	pin, err := reviewedReleasePin(config.RegistryProducerRuntimeLock())
	if err != nil {
		return err
	}
	if err := verifyCLIFile(cli, pin.BinarySHA256); err != nil {
		return err
	}
	return encodePreflight(out, candidate, revision, id, pin.BinarySHA256, time.Now().UTC())
}

func encodePreflight(out io.Writer, candidate Candidate, revision, id, cliHash string, checked time.Time) error {
	report := preflightReport{
		Schema: "datapan.health-registry-preflight.v1", Repository: producerRepo,
		Revision: revision, RunID: "health-preflight-gha-" + id + "-1",
		Candidate: CandidateRevision, Manifest: manifestSHA, Source: sourceSHA,
		Plan: planSHA, Selection: selectionSHA, Admission: admissionSHA,
		CLIRelease: observeCapableRelease, CLIHash: cliHash,
	}
	expected, err := verifyPlan(reviewedPlan)
	if err != nil || candidate.plans != expected {
		return errors.New("invalid preflight membership")
	}
	for i, plan := range candidate.plans {
		report.Shards[i] = preflightShard{Index: i, Digest: plan.ShardDigest, CheckedAt: checked, State: "skipped", Reason: "credential_unavailable"}
	}
	return json.NewEncoder(out).Encode(report)
}
