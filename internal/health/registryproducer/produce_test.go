package registryproducer

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/StatPan/datapan-health/config"
	"github.com/StatPan/datapan-health/internal/health"
	"github.com/StatPan/datapan-health/internal/runtimebundle"
)

const fixtureKey = "synthetic-secret-not-for-export"

func TestMain(m *testing.M) {
	if len(os.Args) >= 2 && os.Args[1] == "health" {
		os.Exit(fixtureCLI(os.Args[1:]))
	}
	if len(os.Args) == 2 && os.Args[1] == "fixture-runner-worker" {
		os.Exit(fixtureRunnerWorker())
	}
	os.Exit(m.Run())
}

func fixtureRunnerWorker() int {
	plans, err := verifyPlan(reviewedPlan)
	index, indexErr := strconv.Atoi(os.Getenv(shardEnvPrefix + "SHARD_INDEX"))
	if err != nil || indexErr != nil || index < 0 || index >= len(plans) || os.Getenv(shardEnvPrefix+"SHARD_DIGEST") != plans[index].ShardDigest || os.Getenv(shardEnvPrefix+"OPERATION_COUNT") != "1" {
		return 1
	}
	self, err := os.Executable()
	if err != nil {
		return 1
	}
	cli, err := os.Open(self)
	if err != nil {
		return 1
	}
	defer cli.Close()
	if observeCLI(context.Background(), cli, os.Getenv("FIXTURE_PLAN"), os.Getenv(SecretEnvironment), plans[index]) != nil {
		return 1
	}
	return 0
}

func fixtureCLI(args []string) int {
	if len(args) != 8 || args[0] != "health" || args[1] != "observe" || args[2] != "--plan" || args[4] != "--plan-sha256" || args[5] != planSHA || args[6] != "--shard-index" || os.Getenv(SecretEnvironment) != fixtureKey || len(os.Environ()) != 1 {
		return 1
	}
	data, err := os.ReadFile(args[3])
	if err != nil || !bytes.Equal(data, reviewedPlan) {
		return 1
	}
	plans, err := verifyPlan(data)
	index, indexErr := strconv.Atoi(args[7])
	if err != nil || indexErr != nil || index < 0 || index >= len(plans) {
		return 1
	}
	// Deliberately write the synthetic key to stderr: the Health wrapper
	// must discard it, and no response or diagnostic string may be exported.
	_, _ = os.Stderr.WriteString(fixtureKey)
	if json.NewEncoder(os.Stdout).Encode(fixtureReceipt(plans[index])) != nil {
		return 1
	}
	return 0
}

func fixtureReceipt(shard health.ObservationShardPlan) map[string]any {
	return map[string]any{
		"schema_version": "datapan.health-static-observation.v1", "plan_sha256": planSHA,
		"shard_index": shard.Index, "membership_digest": shard.ShardDigest,
		"request_started": true, "response_observed": true, "terminal_state": "verified",
	}
}

func fixtureCandidate(t *testing.T) Candidate {
	t.Helper()
	plans, err := verifyPlan(reviewedPlan)
	if err != nil {
		t.Fatal(err)
	}
	return Candidate{
		registry: health.ObservationRunRegistry{SourceRevision: CandidateRevision, SourceSHA256: sourceSHA, ManifestSHA256: manifestSHA, PolicySHA256: admissionSHA},
		plans:    plans,
	}
}

func TestCLIReceiptRequiresExactSemanticVerification(t *testing.T) {
	shard := fixtureCandidate(t).plans[7]
	receipt, err := json.Marshal(fixtureReceipt(shard))
	if err != nil {
		t.Fatal(err)
	}
	for name, data := range map[string]string{
		"verified":        string(receipt),
		"transport only":  `{"status":200}`,
		"unknown":         strings.Replace(string(receipt), `"verified"`, `"unknown"`, 1),
		"not dispatched":  strings.Replace(string(receipt), `"request_started":true`, `"request_started":false`, 1),
		"not observed":    strings.Replace(string(receipt), `"response_observed":true`, `"response_observed":false`, 1),
		"mismatched plan": strings.Replace(string(receipt), planSHA, strings.Repeat("0", 64), 1),
		"mismatched slot": strings.Replace(string(receipt), `"shard_index":7`, `"shard_index":0`, 1),
		"duplicate":       `{"terminal_state":"verified",` + string(receipt[1:]),
		"extra":           `{"provider_body":"` + fixtureKey + `",` + string(receipt[1:]),
		"trailing":        string(receipt) + `{"terminal_state":"verified"}`,
	} {
		t.Run(name, func(t *testing.T) {
			var got limitedReceipt
			if _, err := got.Write([]byte(data)); err != nil {
				t.Fatal(err)
			}
			if got.verified(shard) != (name == "verified") {
				t.Fatal("unexpected observation acceptance")
			}
		})
	}
	var bounded limitedReceipt
	if _, err := bounded.Write(make([]byte, maxCLIReceipt+1)); err == nil {
		t.Fatal("oversized CLI output accepted")
	}
}

func TestOfflineRunnerHandoff(t *testing.T) {
	candidate := fixtureCandidate(t)
	stage := t.TempDir()
	plan := filepath.Join(stage, "plan.json")
	if err := os.WriteFile(plan, reviewedPlan, 0o600); err != nil {
		t.Fatal(err)
	}
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	revision := strings.Repeat("a", 40)
	runner := health.BoundedObservationRunner{
		Producer: health.ObservationRunProducer{Repository: producerRepo, Revision: revision}, Registry: candidate.registry,
		BatchSize: 1, MaxParallel: 1, Timeout: operationTimeout, OutputRoot: stage,
		Command: health.ObservationCommandSpec{Path: executable, Args: []string{"fixture-runner-worker"}, Environment: []string{"FIXTURE_PLAN=" + plan, SecretEnvironment + "=" + fixtureKey}},
		Binding: health.ObservationBindingGuard{Expected: candidate.registry, BindingVerifiedAt: now, ReferenceAt: now, MaxAge: freshness},
	}
	runID := "health-run-offline-test"
	run, err := runner.Run(context.Background(), runID, candidate.plans[:])
	if err != nil {
		t.Fatal(err)
	}
	runRoot := filepath.Join(stage, runID)
	aggregate, err := os.ReadFile(filepath.Join(runRoot, "receipt.json"))
	if err != nil {
		t.Fatal(err)
	}
	handoff, err := verifiedHandoff(aggregate, runRoot, candidate, revision, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	output := filepath.Join(t.TempDir(), "artifact")
	if err := exportHandoff(output, stage, handoff); err != nil {
		t.Fatal(err)
	}
	if err := exportHandoff(output, stage, handoff); err == nil {
		t.Fatal("existing output was overwritten")
	}
	if handoff.Aggregate.Path != "runs/"+runID+".json" || len(handoff.Shards) != 8 {
		t.Fatal("wrong Registry handoff layout")
	}
	for _, artifact := range append([]health.HandoffArtifact{handoff.Aggregate}, handoff.Shards...) {
		data, err := os.ReadFile(filepath.Join(output, artifact.Path))
		if err != nil || digest(data) != artifact.SHA256 || bytes.Contains(data, []byte(fixtureKey)) || bytes.Contains(data, []byte("apis.data.go.kr")) {
			t.Fatal("producer artifact is not redacted and SHA-bound")
		}
	}
	oldest := run.Shards[0].ObservedAt
	if _, err := verifiedHandoff(aggregate, runRoot, candidate, revision, oldest.Add(freshness)); err != nil {
		t.Fatalf("600-second boundary rejected: %v", err)
	}
	if _, err := verifiedHandoff(aggregate, runRoot, candidate, revision, oldest.Add(freshness+time.Nanosecond)); err == nil {
		t.Fatal("stale oldest shard accepted")
	}
	if _, err := verifiedHandoff(aggregate, runRoot, candidate, revision, now); err == nil {
		t.Fatal("future shard accepted")
	}
	if _, err := verifiedHandoff(aggregate, runRoot, candidate, strings.Repeat("b", 40), time.Now().UTC()); err == nil {
		t.Fatal("wrong producer revision accepted")
	}
	if err := os.WriteFile(filepath.Join(runRoot, run.Shards[0].ReceiptPath), []byte("tampered"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := verifiedHandoff(aggregate, runRoot, candidate, revision, time.Now().UTC()); err == nil {
		t.Fatal("tampered shard bytes accepted")
	}
}

func TestMissingTransportCannotRunOrWrite(t *testing.T) {
	output := filepath.Join(t.TempDir(), "artifact")
	err := Produce(context.Background(), fixtureCandidate(t), strings.Repeat("a", 40), "health-run-blocked-1", output, "/bin/true", "/bin/true", fixtureKey)
	if !errors.Is(err, ErrTransportUnavailable) {
		t.Fatalf("missing reviewed transport: %v", err)
	}
	if _, err := os.Stat(output); !errors.Is(err, os.ErrNotExist) {
		t.Fatal("a blocked run wrote output")
	}
}

func TestObserveCapableReleaseAndBinaryMatch(t *testing.T) {
	if runtime.GOOS != "linux" || runtime.GOARCH != "amd64" {
		t.Skip("manual workflow runs only on Linux amd64")
	}
	// Verify the actual embedded lock first. Construct only the negative
	// cases in memory so the test catches drift from the approved version.
	var lock runtimebundle.Lock
	if err := json.Unmarshal([]byte(config.RegistryProducerRuntimeLock()), &lock); err != nil {
		t.Fatal(err)
	}
	lockWithRelease := func(version string) string {
		lock.CLI.Release = version
		data, err := json.Marshal(lock)
		if err != nil {
			t.Fatal(err)
		}
		return string(data)
	}
	pin, err := reviewedReleasePin(config.RegistryProducerRuntimeLock())
	if err != nil || !digestPattern.MatchString(pin.BinarySHA256) {
		t.Fatalf("checked-in observe-capable lock rejected: %v", err)
	}
	for _, raw := range []string{lockWithRelease("v0.1.40"), lockWithRelease("v0.1.42"), lockWithRelease("v0.1.43"), "{}", `{"extra":true,` + lockWithRelease(observeCapableRelease)[1:]} {
		if _, err := reviewedReleasePin(raw); !errors.Is(err, ErrTransportUnavailable) {
			t.Fatalf("unapproved release lock accepted: %v", err)
		}
	}
	binary := filepath.Join(t.TempDir(), "offline-bytes")
	payload := []byte("offline fixture (never executed)")
	if err := os.WriteFile(binary, payload, 0o500); err != nil {
		t.Fatal(err)
	}
	if err := verifyCLIFile(binary, digest(payload)); err != nil {
		t.Fatal(err)
	}
	if err := verifyCLIFile(binary, pin.BinarySHA256); !errors.Is(err, ErrTransportUnavailable) {
		t.Fatalf("binary that differs from pin accepted: %v", err)
	}
	alias := binary + ".symlink"
	if err := os.Symlink(binary, alias); err != nil {
		t.Fatal(err)
	}
	if err := verifyCLIFile(alias, digest(payload)); !errors.Is(err, ErrTransportUnavailable) {
		t.Fatalf("symlinked binary accepted: %v", err)
	}
}

func TestVerifiedInodeNotReplacementIsExecuted(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("producer descriptor execution requires /proc")
	}
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	binary, err := os.ReadFile(self)
	if err != nil {
		t.Fatal(err)
	}
	work := t.TempDir()
	path, replacement, plan := filepath.Join(work, "datapan"), filepath.Join(work, "replacement"), filepath.Join(work, "plan.json")
	for file, bytes := range map[string][]byte{path: binary, plan: reviewedPlan, replacement: []byte("#!/bin/sh\nexit 99\n")} {
		if err := os.WriteFile(file, bytes, 0o500); err != nil {
			t.Fatal(err)
		}
	}
	verified, err := openVerifiedCLI(path, digest(binary))
	if err != nil {
		t.Fatal(err)
	}
	defer verified.Close()
	if err := os.Rename(replacement, path); err != nil {
		t.Fatal(err)
	}
	if err := observeCLI(context.Background(), verified, plan, fixtureKey, fixtureCandidate(t).plans[0]); err != nil {
		t.Fatalf("path replacement displaced the verified inode: %v", err)
	}
}
