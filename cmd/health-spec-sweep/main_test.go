package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/StatPan/datapan-health/internal/health"
	"github.com/StatPan/datapan-health/schemas"
)

func livenessPage(generatedAt string, offset, total int, hasMore bool, next any, ids ...string) string {
	entries := make([]map[string]any, 0, len(ids))
	for _, id := range ids {
		entries = append(entries, map[string]any{
			"dataset_id":  id,
			"status":      "operational",
			"http_status": 200,
			"reason":      "",
		})
	}
	payload := map[string]any{
		"generated_at": generatedAt,
		"pagination": map[string]any{
			"total":       total,
			"limit":       500,
			"offset":      offset,
			"returned":    len(entries),
			"has_more":    hasMore,
			"next_offset": next,
		},
		"entries": entries,
	}
	b, _ := json.Marshal(payload)
	return string(b)
}

func TestFetchLivenessHTTP400PaginationIsPartial(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery != "" {
			http.Error(w, "bad query", http.StatusBadRequest)
			return
		}
		_, _ = w.Write([]byte(livenessPage("2026-12-23T08:00:00Z", 0, 1, false, nil, "data_go_kr:1")))
	}))
	defer server.Close()

	var calls atomic.Int64
	var exceptions []health.ExceptionQueueItem
	res := fetchLiveness(server.Client(), server.URL, health.RetryPolicy{MaxRetries: 0}, &calls, &exceptions)
	if res.Complete {
		t.Fatal("HTTP 400 pagination must not be treated as complete")
	}
	if res.Reason != health.InputReasonHTTP400Pagination {
		t.Fatalf("reason=%q want=%q", res.Reason, health.InputReasonHTTP400Pagination)
	}
	if res.GeneratedAtFirst != "2026-12-23T08:00:00Z" || res.GeneratedAtLast != "2026-12-23T08:00:00Z" {
		t.Fatalf("unexpected generated_at fields: %+v", res)
	}
	if !res.Observations["data_go_kr:1"].Present {
		t.Fatalf("expected first-page observation retained for partial evidence: %+v", res.Observations)
	}
	if res.Err == nil || !strings.Contains(res.Err.Error(), "joined first 1 entries only") {
		t.Fatalf("expected partial error, got %v", res.Err)
	}
	if len(exceptions) == 0 || exceptions[0].ExceptionType != health.ExceptionTypeRouteConstraint {
		t.Fatalf("expected route_constraint exception, got %+v", exceptions)
	}
	for _, exc := range exceptions {
		if strings.Contains(exc.ReproduceCmd, "?") || strings.Contains(exc.ReproduceCmd, "limit=") || strings.Contains(exc.ReproduceCmd, "offset=") {
			t.Fatalf("reproduce_cmd leaked raw query URL: %s", exc.ReproduceCmd)
		}
	}
}

func TestFetchLivenessCompletePagination(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		offset := r.URL.Query().Get("offset")
		switch offset {
		case "0":
			_, _ = w.Write([]byte(livenessPage("2026-12-23T08:00:00Z", 0, 2, true, 1, "data_go_kr:1")))
		case "1":
			_, _ = w.Write([]byte(livenessPage("2026-12-23T08:00:00Z", 1, 2, false, nil, "data_go_kr:2")))
		default:
			http.Error(w, "unexpected offset", http.StatusBadRequest)
		}
	}))
	defer server.Close()

	var calls atomic.Int64
	var exceptions []health.ExceptionQueueItem
	res := fetchLiveness(server.Client(), server.URL, health.RetryPolicy{MaxRetries: 0}, &calls, &exceptions)
	if !res.Complete || res.Reason != "" || res.Pages != 2 || res.Err != nil || !res.GeneratedAtConsistent {
		t.Fatalf("unexpected result: %+v", res)
	}
	if !res.Observations["data_go_kr:1"].Present || !res.Observations["data_go_kr:2"].Present {
		t.Fatalf("missing paginated observations: %+v", res.Observations)
	}
	if len(exceptions) != 0 {
		t.Fatalf("unexpected exceptions: %+v", exceptions)
	}
}

func TestFetchLivenessRejectsMalformedAndInconsistentPages(t *testing.T) {
	cases := []struct {
		name       string
		handler    func(w http.ResponseWriter, r *http.Request)
		wantReason string
	}{
		{
			name: "malformed entry",
			handler: func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(`{"generated_at":"t","pagination":{"total":1,"limit":500,"offset":0,"returned":1,"has_more":false,"next_offset":null},"entries":[{"dataset_id":""}]}`))
			},
			wantReason: health.InputReasonParseFailed,
		},
		{
			name: "returned mismatch",
			handler: func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(`{"generated_at":"t","pagination":{"total":2,"limit":500,"offset":0,"returned":2,"has_more":false,"next_offset":null},"entries":[{"dataset_id":"data_go_kr:1"}]}`))
			},
			wantReason: health.InputReasonParseFailed,
		},
		{
			name: "next offset mismatch",
			handler: func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(livenessPage("t", 0, 2, true, 2, "data_go_kr:1")))
			},
			wantReason: health.InputReasonParseFailed,
		},
		{
			name: "offset mismatch",
			handler: func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(livenessPage("t", 1, 2, false, nil, "data_go_kr:1")))
			},
			wantReason: health.InputReasonParseFailed,
		},
		{
			name: "final count mismatch",
			handler: func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(livenessPage("t", 0, 2, false, nil, "data_go_kr:1")))
			},
			wantReason: health.InputReasonIncompletePage,
		},
		{
			name: "duplicate dataset across pages",
			handler: func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Get("offset") == "0" {
					_, _ = w.Write([]byte(livenessPage("t", 0, 2, true, 1, "data_go_kr:1")))
					return
				}
				_, _ = w.Write([]byte(livenessPage("t", 1, 2, false, nil, "data_go_kr:1")))
			},
			wantReason: health.InputReasonParseFailed,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(tc.handler))
			defer server.Close()
			var calls atomic.Int64
			var exceptions []health.ExceptionQueueItem
			res := fetchLiveness(server.Client(), server.URL, health.RetryPolicy{MaxRetries: 0}, &calls, &exceptions)
			if res.Complete || res.Reason != tc.wantReason {
				t.Fatalf("complete=%v reason=%q err=%v wantReason=%q", res.Complete, res.Reason, res.Err, tc.wantReason)
			}
		})
	}
}

func TestFetchLivenessGeneratedAtMismatchCaveat(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("offset") == "0" {
			_, _ = w.Write([]byte(livenessPage("2026-12-23T08:00:00Z", 0, 2, true, 1, "data_go_kr:1")))
			return
		}
		_, _ = w.Write([]byte(livenessPage("2026-12-23T08:05:00Z", 1, 2, false, nil, "data_go_kr:2")))
	}))
	defer server.Close()
	var calls atomic.Int64
	var exceptions []health.ExceptionQueueItem
	res := fetchLiveness(server.Client(), server.URL, health.RetryPolicy{MaxRetries: 0}, &calls, &exceptions)
	if !res.Complete || res.GeneratedAtConsistent || res.GeneratedAtFirst != "2026-12-23T08:00:00Z" || res.GeneratedAtLast != "2026-12-23T08:05:00Z" {
		t.Fatalf("generated_at caveat missing: %+v", res)
	}
	inv := health.SpecSweepInventory{GeneratedAt: "2026-12-23T08:00:00Z", Entries: []health.DatasetSpecInput{
		{ID: "data_go_kr:1", Source: "data_go_kr", UpdateCadence: "hourly", Status: "active", OperationsCount: 1, LastUpdatedAt: "2026-12-23T07:00:00Z"},
		{ID: "data_go_kr:2", Source: "data_go_kr", UpdateCadence: "hourly", Status: "active", OperationsCount: 1, LastUpdatedAt: "2026-12-23T07:00:00Z"},
	}}
	consistent := res.GeneratedAtConsistent
	inputs := health.SpecSweepInputs{
		LivenessRequested: true, LivenessComplete: res.Complete, LivenessPages: res.Pages,
		LivenessGeneratedAtFirst: res.GeneratedAtFirst, LivenessGeneratedAtLast: res.GeneratedAtLast,
		LivenessGeneratedAtConsistent: &consistent,
		DependenciesRequested:         true, DependenciesComplete: true, ReprobeDisabled: true,
	}
	report := health.RunSpecSweepWithInputs(inv, nil, res.Observations, health.SpecSweepCanarySummary{Total: 1, Operational: 1}, nil, 5, nil,
		health.RetryPolicy{}, nil, time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC), time.Millisecond, 1, health.SpecAutomationScheduled, inputs)
	if report.Summary.InputCompleteness == nil || report.Summary.InputCompleteness.Status != health.InputStatusPartial || report.Summary.InputCompleteness.LivenessReason != health.InputReasonPageGeneratedAtMismatch {
		t.Fatalf("differing page generated_at caveat not recorded: %+v", report.Summary.InputCompleteness)
	}
}

func TestReprobePreflightURLDefectNotCountedAsAttempted(t *testing.T) {
	liveness := map[string]health.DatasetLiveObservation{
		"data_go_kr:1": {Present: true, Status: health.LivenessStatusDegraded},
	}
	targets := map[string]targetMeta{
		"data_go_kr:1": {URL: "https://api.example/with space", Host: "api.example"},
	}
	var calls atomic.Int64
	reprobeDegraded(liveness, targets, 1, time.Second, &calls)
	obs := liveness["data_go_kr:1"]
	if !obs.ReprobeAttempted || obs.ReprobeExecuted || obs.ReprobeClass != health.ReprobeClassURLDefect {
		t.Fatalf("preflight URL defect flags wrong: %+v", obs)
	}
	inv := health.SpecSweepInventory{Entries: []health.DatasetSpecInput{
		{ID: "data_go_kr:1", Source: "data_go_kr", UpdateCadence: "hourly", Status: "active", OperationsCount: 1, LastUpdatedAt: "2026-12-23T08:00:00Z"},
	}}
	report := health.RunSpecSweep(inv, nil, liveness, health.SpecSweepCanarySummary{Total: 1, Operational: 1}, nil, 5, nil,
		health.RetryPolicy{}, nil, time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC), time.Millisecond, 0, health.SpecAutomationScheduled)
	if report.Summary.ReprobeSummary.URLDefect != 1 || report.Summary.ReprobeSummary.Attempted != 0 {
		t.Fatalf("preflight defect miscounted as actual reprobe: %+v", report.Summary.ReprobeSummary)
	}
	if report.Summary.StalledBasis.ConnectionFailure != 0 || report.Summary.VerdictCounts.Stalled != 0 ||
		report.Summary.VerdictCounts.ProvisionalStalled != 1 || report.Summary.ProvisionalBreakdown.DegradedNotReprobedStalled != 1 {
		t.Fatalf("preflight defect promoted to confirmed stall/connection failure: %+v / %+v", report.Summary.VerdictCounts, report.Summary.StalledBasis)
	}
	if len(report.Entries) != 1 {
		t.Fatalf("expected one evaluated entry, got %d", len(report.Entries))
	}
	entry := report.Entries[0]
	if entry.Confirmed || !entry.Provisional || entry.StalledBasis == nil || *entry.StalledBasis != health.StalledBasisDegradedNotReprobe {
		t.Fatalf("preflight defect not provisional degraded observation: %+v", entry)
	}
	for _, defect := range entry.DefectCodes {
		if defect == health.SpecDefectEndpointUnreachable || defect == health.SpecDefectSchemaMismatch {
			t.Fatalf("preflight defect produced confirmed defect %q: %+v", defect, entry)
		}
	}
}

func TestRunOnceHTTP400PaginationFailsClosed(t *testing.T) {
	livenessServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery != "" {
			http.Error(w, "bad query", http.StatusBadRequest)
			return
		}
		_, _ = w.Write([]byte(livenessPage("2026-12-23T08:00:00Z", 0, 1, false, nil, "data_go_kr:1")))
	}))
	defer livenessServer.Close()
	depsServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"operations":[{"operation_id":"op1","observed_at":"2026-12-23T08:00:00Z","observation_state":"observed","incident_state":"none","availability":"operational","consecutive_failures":0}]}`))
	}))
	defer depsServer.Close()

	dir := t.TempDir()
	inventoryPath := filepath.Join(dir, "inventory.json")
	now := time.Now().UTC()
	inventory := map[string]any{
		"schema_version": "datapan.health-coverage-inventory.v1",
		"generated_at":   now.Format(time.RFC3339),
		"entries": []map[string]any{{
			"id":               "data_go_kr:1",
			"source":           "data_go_kr",
			"update_cadence":   "hourly",
			"status":           "active",
			"operations_count": 1,
			"last_updated_at":  now.Add(-time.Hour).Format(time.RFC3339),
		}},
	}
	inventoryBytes, _ := json.Marshal(inventory)
	if err := os.WriteFile(inventoryPath, inventoryBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	outPath := filepath.Join(dir, "summary.json")
	gatePath := filepath.Join(dir, "gate.json")
	excPath := filepath.Join(dir, "exceptions.json")

	passed, err := runOnce(
		inventoryPath, "", "", "", "", livenessServer.URL, depsServer.URL,
		outPath, "", excPath, gatePath, "",
		false, 1, time.Second, 5,
		health.RetryPolicy{MaxRetries: 0}, false,
		health.DefaultSpecSweepGatePolicy(), health.SpecAutomationScheduled,
	)
	if err != nil {
		t.Fatalf("runOnce error: %v", err)
	}
	if passed {
		t.Fatal("partial liveness sweep must not report passed")
	}
	for _, canonical := range []string{outPath, excPath, gatePath} {
		if _, statErr := os.Stat(canonical); !os.IsNotExist(statErr) {
			t.Fatalf("failed first run must not create canonical output %s: %v", canonical, statErr)
		}
	}
	summaryBytes, err := os.ReadFile(failedOutputPath(outPath))
	if err != nil {
		t.Fatal(err)
	}
	if err := schemas.ValidateHealthSpecSweepV1(summaryBytes); err != nil {
		t.Fatalf("summary schema invalid: %v", err)
	}
	var doc health.SpecSweepDocument
	if err := json.Unmarshal(summaryBytes, &doc); err != nil {
		t.Fatal(err)
	}
	if doc.InputCompleteness == nil || doc.InputCompleteness.Status != health.InputStatusPartial || doc.InputCompleteness.LivenessReason != health.InputReasonHTTP400Pagination {
		t.Fatalf("unexpected input completeness: %+v", doc.InputCompleteness)
	}
	if doc.LivenessSummary.FetchComplete || doc.LivenessSummary.Unjoined != 0 {
		// one entry was present in the partial first page, but fetch is still partial.
		t.Fatalf("unexpected liveness summary: %+v", doc.LivenessSummary)
	}
	if len(doc.FailedSources) == 0 {
		t.Fatal("partial liveness input must populate failed_sources")
	}
	gateBytes, err := os.ReadFile(failedOutputPath(gatePath))
	if err != nil {
		t.Fatal(err)
	}
	var gate health.SpecSweepGateResult
	if err := json.Unmarshal(gateBytes, &gate); err != nil {
		t.Fatal(err)
	}
	if gate.Passed {
		t.Fatalf("partial run gate passed: %+v", gate)
	}
	excBytes, err := os.ReadFile(failedOutputPath(excPath))
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(excBytes), "bad query") {
		t.Fatalf("exception queue leaked raw upstream body: %s", excBytes)
	}
	var queue health.ExceptionQueueDocument
	if err := json.Unmarshal(excBytes, &queue); err != nil {
		t.Fatal(err)
	}
	for _, item := range queue.Items {
		if strings.Contains(item.ReproduceCmd, "?") || strings.Contains(item.ReproduceCmd, "limit=") || strings.Contains(item.ReproduceCmd, "offset=") {
			t.Fatalf("reproduce command leaked query URL: %s", item.ReproduceCmd)
		}
		if item.LastResponseRaw != "" && item.LastResponseRaw != health.RedactedUpstreamPayloadPlaceholder {
			t.Fatalf("last_response_raw not static placeholder: %q", item.LastResponseRaw)
		}
	}
}

func TestFetchLivenessRequiresGeneratedAtOnEveryPage(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("offset") {
		case "0":
			_, _ = w.Write([]byte(livenessPage("2026-12-23T08:00:00Z", 0, 3, true, 1, "data_go_kr:1")))
		case "1":
			_, _ = w.Write([]byte(livenessPage("", 1, 3, true, 2, "data_go_kr:2")))
		case "2":
			_, _ = w.Write([]byte(livenessPage("2026-12-23T08:10:00Z", 2, 3, false, nil, "data_go_kr:3")))
		default:
			http.Error(w, "unexpected offset", http.StatusBadRequest)
		}
	}))
	defer server.Close()
	var calls atomic.Int64
	var exceptions []health.ExceptionQueueItem
	res := fetchLiveness(server.Client(), server.URL, health.RetryPolicy{MaxRetries: 0}, &calls, &exceptions)
	if res.Complete || res.Reason != health.InputReasonPageGeneratedAtMismatch {
		t.Fatalf("missing page generated_at must fail completeness: %+v", res)
	}
	if res.Err == nil || !strings.Contains(res.Err.Error(), "missing generated_at") {
		t.Fatalf("missing generated_at diagnostic absent: %v", res.Err)
	}
}

func TestFetchDependenciesRejectsMalformedOperationObjects(t *testing.T) {
	validOp := `{"operation_id":"dpr-op-00000001","observation_state":"current","raw_observation_state":"succeeded","incident_state":"operational","consecutive_failure_threshold":2,"pending_count":0,"availability":"operational"}`
	cases := []struct {
		name       string
		body       string
		wantOK     bool
		wantReason string
	}{
		{name: "empty operation object", body: `{"operations":[{}]}`, wantReason: health.InputReasonParseFailed},
		{name: "missing operation id", body: `{"operations":[{"observation_state":"current","incident_state":"operational","availability":"operational"}]}`, wantReason: health.InputReasonParseFailed},
		{name: "missing observation state", body: `{"operations":[{"operation_id":"op1","incident_state":"operational","availability":"operational"}]}`, wantReason: health.InputReasonParseFailed},
		{name: "missing incident state", body: `{"operations":[{"operation_id":"op1","observation_state":"current","availability":"operational"}]}`, wantReason: health.InputReasonParseFailed},
		{name: "invalid availability", body: `{"operations":[{"operation_id":"op1","observation_state":"current","incident_state":"operational","availability":"green"}]}`, wantReason: health.InputReasonParseFailed},
		{name: "duplicate operation id", body: `{"operations":[` + validOp + `,` + validOp + `]}`, wantReason: health.InputReasonParseFailed},
		{name: "no operations", body: `{"operations":[]}`, wantReason: health.InputReasonNoObservations},
		{name: "valid real schema operation", body: `{"schema_version":"datapan.dependency-observation.v1","generated_at":"2026-12-23T14:00:05Z","operations":[` + validOp + `]}`, wantOK: true},
		{name: "valid legacy operation fixture", body: `{"operations":[{"operation_id":"op1","observed_at":"2026-12-23T08:00:00Z","observation_state":"observed","incident_state":"none","availability":"operational","consecutive_failures":0}]}`, wantOK: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(tc.body))
			}))
			defer server.Close()
			var calls atomic.Int64
			var exceptions []health.ExceptionQueueItem
			res := fetchDependencies(server.Client(), server.URL, health.RetryPolicy{MaxRetries: 0}, &calls, &exceptions)
			if tc.wantOK {
				if !res.Complete || res.Err != nil || res.Summary.Total != 1 || res.Summary.Operational != 1 {
					t.Fatalf("valid dependency response rejected: %+v", res)
				}
				return
			}
			if res.Complete || res.Err == nil || res.Reason != tc.wantReason || res.Summary.Total != 0 || len(res.Details) != 0 {
				t.Fatalf("malformed dependency response accepted/failed wrong: %+v", res)
			}
		})
	}
}

func writeSingleDatasetInventory(t *testing.T, dir string, now time.Time) string {
	t.Helper()
	path := filepath.Join(dir, "inventory.json")
	inventory := map[string]any{
		"schema_version": "datapan.health-coverage-inventory.v1",
		"generated_at":   now.Format(time.RFC3339),
		"entries": []map[string]any{{
			"id":               "data_go_kr:1",
			"source":           "data_go_kr",
			"update_cadence":   "hourly",
			"status":           "active",
			"operations_count": 1,
			"last_updated_at":  now.Add(-time.Hour).Format(time.RFC3339),
		}},
	}
	raw, err := json.Marshal(inventory)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestFailedRefreshPreservesLastGoodOutputsAndWritesDiagnostic(t *testing.T) {
	const dependencyBody = `{"operations":[{"operation_id":"op1","observed_at":"2026-12-23T08:00:00Z","observation_state":"observed","incident_state":"none","availability":"operational","consecutive_failures":0}]}`
	var failLiveness atomic.Bool
	livenessServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if failLiveness.Load() {
			_, _ = w.Write([]byte(livenessPage("", 0, 1, false, nil, "data_go_kr:1")))
			return
		}
		_, _ = w.Write([]byte(livenessPage("2026-12-23T08:00:00Z", 0, 1, false, nil, "data_go_kr:1")))
	}))
	defer livenessServer.Close()
	dependenciesServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(dependencyBody))
	}))
	defer dependenciesServer.Close()

	now := time.Now().UTC()
	dir := t.TempDir()
	inventoryPath := writeSingleDatasetInventory(t, dir, now)
	outPath := filepath.Join(dir, "summary.json")
	entriesPath := filepath.Join(dir, "entries.ndjson")
	excPath := filepath.Join(dir, "exception-queue.json")
	gatePath := filepath.Join(dir, "gate.json")
	gatePolicy := health.DefaultSpecSweepGatePolicy()
	run := func(policy health.SpecSweepGatePolicy) (bool, error) {
		return runOnce(
			inventoryPath, "", "", "", "", livenessServer.URL, dependenciesServer.URL,
			outPath, entriesPath, excPath, gatePath, "",
			false, 1, time.Second, 5,
			health.RetryPolicy{MaxRetries: 0}, true, policy, health.SpecAutomationScheduled,
		)
	}

	passed, err := run(gatePolicy)
	if err != nil || !passed {
		t.Fatalf("initial good run failed: passed=%v err=%v", passed, err)
	}
	canonical := map[string][]byte{}
	for _, path := range []string{outPath, entriesPath, excPath, gatePath} {
		data, readErr := os.ReadFile(path)
		if readErr != nil {
			t.Fatalf("initial good run missing canonical %s: %v", path, readErr)
		}
		canonical[path] = data
	}

	// Partial liveness evidence must fail without replacing the last good files.
	failLiveness.Store(true)
	passed, err = run(gatePolicy)
	if err != nil {
		t.Fatalf("failed refresh returned error: %v", err)
	}
	if passed {
		t.Fatal("missing-generated-at refresh unexpectedly passed")
	}
	for _, path := range []string{outPath, entriesPath, excPath, gatePath} {
		data, readErr := os.ReadFile(path)
		if readErr != nil || string(data) != string(canonical[path]) {
			t.Fatalf("failed refresh replaced canonical output %s: err=%v", path, readErr)
		}
		if _, diagErr := os.ReadFile(failedOutputPath(path)); diagErr != nil {
			t.Fatalf("failed refresh did not preserve diagnostic %s: %v", failedOutputPath(path), diagErr)
		}
	}
	failedSummaryBytes, err := os.ReadFile(failedOutputPath(outPath))
	if err != nil {
		t.Fatal(err)
	}
	var failedSummary health.SpecSweepDocument
	if err := json.Unmarshal(failedSummaryBytes, &failedSummary); err != nil {
		t.Fatal(err)
	}
	if failedSummary.InputCompleteness == nil || failedSummary.InputCompleteness.Status != health.InputStatusPartial ||
		failedSummary.InputCompleteness.LivenessReason != health.InputReasonPageGeneratedAtMismatch {
		t.Fatalf("diagnostic summary missing partial generation reason: %+v", failedSummary.InputCompleteness)
	}
	failedGateBytes, err := os.ReadFile(failedOutputPath(gatePath))
	if err != nil {
		t.Fatal(err)
	}
	var failedGate health.SpecSweepGateResult
	if err := json.Unmarshal(failedGateBytes, &failedGate); err != nil {
		t.Fatal(err)
	}
	if failedGate.Passed {
		t.Fatalf("diagnostic gate unexpectedly passed: %+v", failedGate)
	}

	// A complete-input gate failure must also preserve the prior good files.
	failLiveness.Store(false)
	failingGatePolicy := gatePolicy
	failingGatePolicy.MinJudgedRatePct = -1
	passed, err = run(failingGatePolicy)
	if err != nil {
		t.Fatalf("gate-failed refresh returned error: %v", err)
	}
	if passed {
		t.Fatal("negative gate policy unexpectedly passed")
	}
	for path, want := range canonical {
		data, readErr := os.ReadFile(path)
		if readErr != nil || string(data) != string(want) {
			t.Fatalf("gate-failed refresh replaced canonical output %s: err=%v", path, readErr)
		}
	}
	gateFailedSummaryBytes, err := os.ReadFile(failedOutputPath(outPath))
	if err != nil {
		t.Fatal(err)
	}
	var gateFailedSummary health.SpecSweepDocument
	if err := json.Unmarshal(gateFailedSummaryBytes, &gateFailedSummary); err != nil {
		t.Fatal(err)
	}
	if gateFailedSummary.InputCompleteness == nil || gateFailedSummary.InputCompleteness.Status != health.InputStatusComplete {
		t.Fatalf("gate-failure diagnostic should preserve complete summary separately: %+v", gateFailedSummary.InputCompleteness)
	}
	gateFailureGateBytes, err := os.ReadFile(failedOutputPath(gatePath))
	if err != nil {
		t.Fatal(err)
	}
	var gateFailureGate health.SpecSweepGateResult
	if err := json.Unmarshal(gateFailureGateBytes, &gateFailureGate); err != nil {
		t.Fatal(err)
	}
	if gateFailureGate.Passed || len(gateFailureGate.FailedChecks) == 0 ||
		!strings.Contains(strings.Join(gateFailureGate.FailedChecks, ";"), "outside [0,100]") {
		t.Fatalf("gate-failure diagnostic missing out-of-range policy failure: %+v", gateFailureGate)
	}
}
