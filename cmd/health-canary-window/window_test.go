package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/StatPan/datapan-health/internal/health"
	"github.com/StatPan/datapan-health/internal/runtimebundle"
)

const configPath = "../../config/canaries.json"
const cliRelease = "v0.1.40"

var asOf = time.Date(2026, 12, 13, 12, 0, 0, 0, time.UTC)

// The checked-in pinned CLI fixture used an injected transport. It is wire
// evidence for parser tests only, never real provider evidence.
func fixture(t *testing.T, id int, offset time.Duration) health.Receipt {
	t.Helper()
	r, err := health.ReadReceipt("../../testdata/receipts/cli-catalog/v0.1.40-registry-45b9d38a-op01.json")
	if err != nil {
		t.Fatal(err)
	}
	r.ProbeID = fmt.Sprintf("12345678-1234-4567-89ab-%012d", id)
	r.ObservedAt = asOf.Add(offset)
	return r
}

func jsonl(t *testing.T, receipts ...health.Receipt) string {
	t.Helper()
	var b bytes.Buffer
	for _, r := range receipts {
		if err := json.NewEncoder(&b).Encode(r); err != nil {
			t.Fatal(err)
		}
	}
	return b.String()
}

func summarize(t *testing.T, raw string) windowReport {
	t.Helper()
	cfg, err := health.LoadCanaryConfig(configPath)
	if err != nil {
		t.Fatal(err)
	}
	r, err := readWindow(strings.NewReader(raw), cfg, cliRelease, asOf)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestWindowBoundsAndEvidenceKinds(t *testing.T) {
	success := fixture(t, 1, -24*time.Hour)
	failed := fixture(t, 2, -time.Hour)
	// The upstream status can be HTTP 200 even when the CLI assessment fails.
	failed.Assessment = health.Assessment{Outcome: "unhealthy", Category: "provider_failure", ReasonCode: "provider_failure"}
	indeterminate := fixture(t, 3, -time.Nanosecond)
	indeterminate.Assessment = health.Assessment{Outcome: "indeterminate", Category: "indeterminate", ReasonCode: "indeterminate"}
	unconfirmed := fixture(t, 4, -time.Minute)
	unconfirmed.Observation = health.Observation{MaxLevel: "L0", DataPresence: "not_observed", SchemaStatus: "not_observed", FreshnessStatus: "not_observed"}
	unconfirmed.Assessment = health.Assessment{Outcome: "unhealthy", Category: "transport_failure", ReasonCode: "transport_failure"}
	skipped := unconfirmed
	skipped.ProbeID = fixture(t, 5, -time.Minute).ProbeID
	skipped.Execution.Attempted = false
	skipped.Execution.RequestBudget = 0
	skipped.Assessment = health.Assessment{Outcome: "skipped", Category: "credential_missing", ReasonCode: "missing_auth"}
	missing := unconfirmed
	missing.ProbeID = fixture(t, 6, -time.Minute).ProbeID
	missing.Execution.CLIVersion = "scheduler-receiptless-fallback"
	missing.Assessment = health.Assessment{Outcome: "indeterminate", Category: "timeout", ReasonCode: "scheduler_timeout_without_cli_receipt"}
	before := fixture(t, 7, -24*time.Hour-time.Nanosecond)
	end := fixture(t, 8, 0)
	future := fixture(t, 9, time.Second)
	r := summarize(t, jsonl(t, success, failed, indeterminate, unconfirmed, skipped, missing, before, end, future))
	if r.ObservedAttempts != 3 || r.CLIReportedAttempts != 4 || r.SuccessfulObservations != 1 || r.FailedObservations != 1 || r.UnknownObservations != 1 || r.UnconfirmedAttempts != 1 || r.SkippedReceipts != 1 || r.MissingCLIReceipts != 1 || r.BeforeWindowRows != 1 || r.AtOrAfterAsOfRows != 2 || r.Coverage != "partial" {
		t.Fatalf("unexpected evidence: %+v", r)
	}
	if r.RegistryRevision != success.Registry.DatasetRevision || !r.StartInclusive.Equal(asOf.Add(-24*time.Hour)) || !r.EndExclusive.Equal(asOf) {
		t.Fatalf("wrong window binding: %+v", r)
	}
}

func TestWindowRestartReplayAndConflicts(t *testing.T) {
	a := fixture(t, 1, -time.Hour)
	replay := a
	replay.ObservedAt = a.ObservedAt.In(time.FixedZone("offset", -5*3600))
	replay.Execution.SafeParameterNames = []string{a.Execution.SafeParameterNames[1], a.Execution.SafeParameterNames[0]}
	b := fixture(t, 2, -time.Hour)
	conflict := b
	conflict.ObservedAt = asOf.Add(time.Nanosecond)
	c := fixture(t, 3, -time.Hour)
	mismatched := c
	mismatched.Policy = nil
	for _, rows := range [][]health.Receipt{{a, b, c, replay, conflict, mismatched, b}, {conflict, b, mismatched, c, b, replay, a}} {
		r := summarize(t, jsonl(t, rows...))
		if r.DuplicateRows != 1 || r.ConflictingIDs != 2 || r.SuccessfulObservations != 1 || r.ObservedAttempts != 1 || r.AtOrAfterAsOfRows != 1 {
			t.Fatalf("restart replay or conflicting ID mishandled: %+v", r)
		}
	}
}

func TestWindowCutoverAndUnmarkedGaps(t *testing.T) {
	old := fixture(t, 1, -time.Hour)
	old.Registry.DatasetRevision = strings.Repeat("a", 40)
	policy := fixture(t, 2, -time.Hour)
	policy.Policy.Version++
	wrongManifest := fixture(t, 3, -time.Hour)
	wrongManifest.Registry.ManifestSHA256 = strings.Repeat("b", 64)
	wrongOperation := fixture(t, 4, -time.Hour)
	wrongOperation.Operation.EndpointPath = "/other"
	mock := fixture(t, 5, -time.Hour)
	mock.Execution.CLIVersion = "mock-cli"
	spec := fixture(t, 6, -time.Hour)
	spec.Execution.CLIVersion = "spec-only"
	contradictory := fixture(t, 7, -time.Hour)
	contradictory.Execution.Attempted = false
	liveness := `{"schema_version":"datapan.health-liveness.v1","state":"healthy"}` + "\n"
	cutover := jsonl(t, old, policy, wrongManifest, wrongOperation, mock, spec, contradictory) + liveness
	r := summarize(t, cutover)
	if r.MismatchedReceipts != 4 || r.OtherExecutionReceipts != 3 || r.MalformedRows != 1 || r.ObservedAttempts != 0 || r.SuccessfulObservations != 0 || r.Coverage != "unknown" {
		t.Fatalf("non-evidence treated as observation: %+v", r)
	}
	current := fixture(t, 8, -time.Minute)
	if r := summarize(t, cutover+jsonl(t, current)); r.ObservedAttempts != 1 || r.Coverage != "partial" {
		t.Fatalf("one current row does not prove uninterrupted coverage: %+v", r)
	}
	if r := summarize(t, ""); r.Coverage != "unknown" || r.ObservedAttempts != 0 {
		t.Fatalf("empty input does not prove no attempts: %+v", r)
	}
}

func TestWindowMalformedRowsDoNotStopRead(t *testing.T) {
	valid := jsonl(t, fixture(t, 1, -time.Hour))
	duplicateKey := strings.Replace(valid, `"attempted":true`, `"attempted":false,"attempted":true`, 1)
	raw := "{bad syntax}\n" + duplicateKey + strings.Repeat("x", 2*maxReceiptBytes) + "\n" +
		strings.Replace(valid, `"credentials_removed":true`, `"credentials_removed":false`, 1) + strings.TrimSpace(valid)
	r := summarize(t, raw)
	if r.MalformedRows != 4 || r.ObservedAttempts != 1 || r.SuccessfulObservations != 1 {
		t.Fatalf("unexpected malformed row handling: %+v", r)
	}
}

func TestCommandRedactionAndRequiredInputs(t *testing.T) {
	r := fixture(t, 1, -time.Minute)
	lock, err := runtimebundle.ReadLock("../../config/runtime-dependencies.json")
	if err != nil {
		t.Fatal(err)
	}
	r.Execution.CLIVersion = lock.CLI.Release
	r.Observation.ProviderCode = "fixture-provider-code"
	r.Assessment.NextActions = []string{"https://example.invalid/?key=fixture-secret"}
	file := filepath.Join(t.TempDir(), "fixture-private-path.jsonl")
	if err := os.WriteFile(file, []byte(jsonl(t, r)+`{"secret":"fixture-invalid"}`+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	flags := []string{"-canaries", configPath, "-receipts", file, "-as-of", asOf.Format(time.RFC3339Nano)}
	if code := run(flags, &stdout, &stderr); code != 0 || stderr.Len() != 0 {
		t.Fatalf("run failed: %d %s", code, &stderr)
	}
	var report windowReport
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil || report.SuccessfulObservations != 1 || report.MalformedRows != 1 {
		t.Fatalf("unexpected readback: %v %+v", err, report)
	}
	for _, s := range []string{"https://", "fixture-", r.ProbeID, r.Operation.EndpointHost, r.Operation.EndpointPath, r.Operation.DatasetID, r.Operation.OperationKey} {
		if strings.Contains(stdout.String(), s) {
			t.Fatal("readback contains receipt detail")
		}
	}
	for _, args := range [][]string{
		flags[:4],
		{"-receipts", "-", "-as-of", asOf.Format(time.RFC3339)},
		{"-receipts", file, "-as-of", "2026-12-13T12:00:00+00:00"},
		{"-unexpected-fixture-secret"},
		{"-canaries", configPath, "-receipts", file + ".missing", "-as-of", asOf.Format(time.RFC3339)},
		{"-canaries", configPath, "-receipts", filepath.Dir(file), "-as-of", asOf.Format(time.RFC3339)},
	} {
		stdout.Reset()
		stderr.Reset()
		if code := run(args, &stdout, &stderr); code == 0 || stdout.Len() != 0 || stderr.Len() == 0 || strings.Contains(stderr.String(), "fixture-") {
			t.Fatalf("unexpected errors or echoed input: status=%d", code)
		}
	}
}

func TestWindowReadErrorDoesNotProduceCounts(t *testing.T) {
	cfg, err := health.LoadCanaryConfig(configPath)
	if err != nil {
		t.Fatal(err)
	}
	fault := errors.New("private filesystem details")
	src := io.MultiReader(strings.NewReader(jsonl(t, fixture(t, 1, -time.Minute))), errorReader{fault})
	if r, err := readWindow(src, cfg, cliRelease, asOf); r != (windowReport{}) || !errors.Is(err, fault) {
		t.Fatal("read error must not produce a report")
	}
}

type errorReader struct{ err error }

func (r errorReader) Read([]byte) (int, error) { return 0, r.err }
