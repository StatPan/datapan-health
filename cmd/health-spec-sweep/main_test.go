package main

import (
	"encoding/json"
	"errors"
	"math"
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

func freshTimestamp(age time.Duration) string {
	return time.Now().UTC().Add(-age).Format(time.RFC3339Nano)
}

func livenessPage(generatedAt string, offset, total int, hasMore bool, next any, ids ...string) string {
	return livenessPageWithLastCheckedAt(generatedAt, generatedAt, offset, total, hasMore, next, ids...)
}

func livenessPageWithLastCheckedAt(generatedAt, lastCheckedAt string, offset, total int, hasMore bool, next any, ids ...string) string {
	entries := make([]map[string]any, 0, len(ids))
	for _, id := range ids {
		entry := livenessEntry(id)
		entry["last_checked_at"] = lastCheckedAt
		entries = append(entries, entry)
	}
	return livenessPageJSON(generatedAt, offset, total, hasMore, next, entries)
}

func livenessPageWithoutLastCheckedAt(generatedAt string, offset, total int, hasMore bool, next any, ids ...string) string {
	entries := make([]map[string]any, 0, len(ids))
	for _, id := range ids {
		entries = append(entries, livenessEntry(id))
	}
	return livenessPageJSON(generatedAt, offset, total, hasMore, next, entries)
}

func livenessPageWithRawLastCheckedAt(generatedAt string, lastCheckedAt any, offset, total int, hasMore bool, next any, ids ...string) string {
	entries := make([]map[string]any, 0, len(ids))
	for _, id := range ids {
		entry := livenessEntry(id)
		entry["last_checked_at"] = lastCheckedAt
		entries = append(entries, entry)
	}
	return livenessPageJSON(generatedAt, offset, total, hasMore, next, entries)
}

func livenessEntry(id string) map[string]any {
	return map[string]any{
		"dataset_id":  id,
		"status":      "operational",
		"http_status": 200,
		"reason":      "",
	}
}

func livenessPageJSON(generatedAt string, offset, total int, hasMore bool, next any, entries []map[string]any) string {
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

func dependencyOperation(id string) map[string]any {
	return map[string]any{
		"operation_id":                  id,
		"observed_at":                   freshTimestamp(time.Minute),
		"observation_state":             "current",
		"raw_observation_state":         "succeeded",
		"incident_state":                "operational",
		"consecutive_failure_threshold": 2,
		"pending_count":                 0,
		"availability":                  "operational",
		"diagnosis": map[string]any{
			"code":                   "unknown",
			"determination":          "unknown",
			"accountable_party":      "unknown",
			"recommended_action_ids": []string{},
			"avoid_action_ids":       []string{},
		},
	}
}

func dependencyDocumentAt(ids []string, generatedAt string, mutate func([]map[string]any)) string {
	operations := make([]map[string]any, 0, len(ids))
	for _, id := range ids {
		op := dependencyOperation(id)
		op["observed_at"] = generatedAt
		operations = append(operations, op)
	}
	if mutate != nil {
		mutate(operations)
	}
	payload := map[string]any{
		"schema_version": "datapan.dependency-observation.v1",
		"generated_at":   generatedAt,
		"scope": map[string]any{
			"kind":         "external_dependency_observations",
			"canary_count": len(operations),
			"coverage":     "not_datapan_service_sla_or_catalog_coverage",
		},
		"operations": operations,
	}
	raw, _ := json.Marshal(payload)
	return string(raw)
}

func dependencyDocument(ids []string, mutate func([]map[string]any)) string {
	return dependencyDocumentAt(ids, time.Now().UTC().Format(time.RFC3339Nano), mutate)
}

func validDependencyDocument() string {
	return dependencyDocument(health.ExpectedDependencyOperationIDs(), nil)
}

func TestFetchLivenessHTTP400PaginationIsPartial(t *testing.T) {
	generatedAt := freshTimestamp(time.Minute)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery != "" {
			http.Error(w, "bad query", http.StatusBadRequest)
			return
		}
		_, _ = w.Write([]byte(livenessPage(generatedAt, 0, 1, false, nil, "data_go_kr:1")))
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
	if res.GeneratedAtFirst != generatedAt || res.GeneratedAtLast != generatedAt {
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
	generatedAt := freshTimestamp(time.Minute)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		offset := r.URL.Query().Get("offset")
		switch offset {
		case "0":
			_, _ = w.Write([]byte(livenessPage(generatedAt, 0, 2, true, 1, "data_go_kr:1")))
		case "1":
			_, _ = w.Write([]byte(livenessPage(generatedAt, 1, 2, false, nil, "data_go_kr:2")))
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
				generatedAt := freshTimestamp(time.Minute)
				_, _ = w.Write([]byte(livenessPage(generatedAt, 0, 2, false, nil, "data_go_kr:1")))
			},
			wantReason: health.InputReasonIncompletePage,
		},
		{
			name: "duplicate dataset across pages",
			handler: func(w http.ResponseWriter, r *http.Request) {
				generatedAt := freshTimestamp(time.Minute)
				if r.URL.Query().Get("offset") == "0" {
					_, _ = w.Write([]byte(livenessPage(generatedAt, 0, 2, true, 1, "data_go_kr:1")))
					return
				}
				_, _ = w.Write([]byte(livenessPage(generatedAt, 1, 2, false, nil, "data_go_kr:1")))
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
	generatedAtFirst := freshTimestamp(2 * time.Minute)
	generatedAtLast := freshTimestamp(time.Minute)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("offset") == "0" {
			_, _ = w.Write([]byte(livenessPage(generatedAtFirst, 0, 2, true, 1, "data_go_kr:1")))
			return
		}
		_, _ = w.Write([]byte(livenessPage(generatedAtLast, 1, 2, false, nil, "data_go_kr:2")))
	}))
	defer server.Close()
	var calls atomic.Int64
	var exceptions []health.ExceptionQueueItem
	res := fetchLiveness(server.Client(), server.URL, health.RetryPolicy{MaxRetries: 0}, &calls, &exceptions)
	if !res.Complete || res.GeneratedAtConsistent || res.GeneratedAtFirst != generatedAtFirst || res.GeneratedAtLast != generatedAtLast {
		t.Fatalf("generated_at caveat missing: %+v", res)
	}
	now := time.Now().UTC()
	inv := health.SpecSweepInventory{GeneratedAt: now.Add(-2 * time.Minute).Format(time.RFC3339), Entries: []health.DatasetSpecInput{
		{ID: "data_go_kr:1", Source: "data_go_kr", UpdateCadence: "hourly", Status: "active", OperationsCount: 1, LastUpdatedAt: now.Add(-time.Hour).Format(time.RFC3339)},
		{ID: "data_go_kr:2", Source: "data_go_kr", UpdateCadence: "hourly", Status: "active", OperationsCount: 1, LastUpdatedAt: now.Add(-time.Hour).Format(time.RFC3339)},
	}}
	consistent := res.GeneratedAtConsistent
	inputs := health.SpecSweepInputs{
		LivenessRequested: true, LivenessComplete: res.Complete, LivenessPages: res.Pages,
		LivenessGeneratedAtFirst: res.GeneratedAtFirst, LivenessGeneratedAtLast: res.GeneratedAtLast,
		LivenessGeneratedAtConsistent: &consistent,
		DependenciesRequested:         true, DependenciesComplete: true, ReprobeDisabled: true,
	}
	report := health.RunSpecSweepWithInputs(inv, nil, res.Observations, health.SpecSweepCanarySummary{Total: 1, Operational: 1}, nil, 5, nil,
		health.RetryPolicy{}, nil, now, time.Millisecond, 1, health.SpecAutomationScheduled, inputs)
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
	generatedAt := freshTimestamp(time.Minute)
	livenessServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.RawQuery != "" {
			http.Error(w, "bad query", http.StatusBadRequest)
			return
		}
		_, _ = w.Write([]byte(livenessPage(generatedAt, 0, 1, false, nil, "data_go_kr:1")))
	}))
	defer livenessServer.Close()
	depsServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(validDependencyDocument()))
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
	generatedAt := freshTimestamp(time.Minute)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("offset") {
		case "0":
			_, _ = w.Write([]byte(livenessPage(generatedAt, 0, 3, true, 1, "data_go_kr:1")))
		case "1":
			_, _ = w.Write([]byte(livenessPageWithLastCheckedAt("", generatedAt, 1, 3, true, 2, "data_go_kr:2")))
		case "2":
			_, _ = w.Write([]byte(livenessPage(generatedAt, 2, 3, false, nil, "data_go_kr:3")))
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
	expectedIDs := health.ExpectedDependencyOperationIDs()
	validBody := validDependencyDocument()
	truncated := dependencyDocument(expectedIDs[:1], nil)
	missingObserved := dependencyDocument(expectedIDs, func(ops []map[string]any) {
		delete(ops[0], "observed_at")
	})
	futureObserved := dependencyDocument(expectedIDs, func(ops []map[string]any) {
		ops[0]["observed_at"] = time.Now().UTC().Add(time.Minute).Format(time.RFC3339Nano)
	})
	invalidIncident := dependencyDocument(expectedIDs, func(ops []map[string]any) {
		ops[0]["incident_state"] = "invalid-incident"
	})
	wrongID := dependencyDocument(expectedIDs, func(ops []map[string]any) {
		ops[0]["operation_id"] = "dpr-op-99999999"
	})
	duplicateID := dependencyDocument(expectedIDs, func(ops []map[string]any) {
		ops[1]["operation_id"] = ops[0]["operation_id"]
	})
	futureGeneratedAt := dependencyDocumentAt(expectedIDs, "2099-01-01T00:00:00Z", nil)
	notObservedWithTimestamp := dependencyDocument(expectedIDs, func(ops []map[string]any) {
		ops[0]["observation_state"] = "not_observed"
		ops[0]["raw_observation_state"] = "unknown"
		ops[0]["incident_state"] = "unknown"
		ops[0]["pending_count"] = 0
		ops[0]["availability"] = "unknown"
	})
	cases := []struct {
		name       string
		body       string
		wantOK     bool
		wantReason string
	}{
		{name: "empty operation object", body: `{"operations":[{}]}`, wantReason: health.InputReasonParseFailed},
		{name: "no operations", body: `{"operations":[]}`, wantReason: health.InputReasonNoObservations},
		{name: "valid full contract", body: validBody, wantOK: true},
		{name: "truncated operation set", body: truncated, wantReason: health.InputReasonParseFailed},
		{name: "wrong operation id", body: wrongID, wantReason: health.InputReasonParseFailed},
		{name: "duplicate operation id", body: duplicateID, wantReason: health.InputReasonParseFailed},
		{name: "missing observation timestamp", body: missingObserved, wantReason: health.InputReasonParseFailed},
		{name: "observation after generated_at", body: futureObserved, wantReason: health.InputReasonParseFailed},
		{name: "invalid incident state", body: invalidIncident, wantReason: health.InputReasonParseFailed},
		{name: "future generated_at", body: futureGeneratedAt, wantReason: health.InputReasonParseFailed},
		{name: "not_observed with observed_at", body: notObservedWithTimestamp, wantReason: health.InputReasonParseFailed},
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
				if !res.Complete || res.Err != nil || res.Summary.Total != len(expectedIDs) || res.Summary.Operational != len(expectedIDs) {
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

func writeDatasetInventory(t *testing.T, dir string, now time.Time, ids ...string) string {
	t.Helper()
	path := filepath.Join(dir, "inventory.json")
	entries := make([]map[string]any, 0, len(ids))
	for _, id := range ids {
		entries = append(entries, map[string]any{
			"id":               id,
			"source":           "data_go_kr",
			"update_cadence":   "hourly",
			"status":           "active",
			"operations_count": 1,
			"last_updated_at":  now.Add(-time.Hour).Format(time.RFC3339),
		})
	}
	inventory := map[string]any{
		"schema_version":         "datapan.health-coverage-inventory.v1",
		"generated_at":           now.Format(time.RFC3339),
		"source_registry_sha256": strings.Repeat("a", 64),
		"entries":                entries,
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

func writeSingleDatasetInventory(t *testing.T, dir string, now time.Time) string {
	t.Helper()
	return writeDatasetInventory(t, dir, now, "data_go_kr:1")
}

func TestFailedRefreshPreservesLastGoodOutputsAndWritesDiagnostic(t *testing.T) {
	dependencyBody := validDependencyDocument()
	generatedAt := freshTimestamp(time.Minute)
	var failLiveness atomic.Bool
	livenessServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if failLiveness.Load() {
			_, _ = w.Write([]byte(livenessPageWithLastCheckedAt("", generatedAt, 0, 1, false, nil, "data_go_kr:1")))
			return
		}
		_, _ = w.Write([]byte(livenessPage(generatedAt, 0, 1, false, nil, "data_go_kr:1")))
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
	run := func(policy health.SpecSweepGatePolicy, enforce bool) (bool, error) {
		return runOnce(
			inventoryPath, "", "", "", "", livenessServer.URL, dependenciesServer.URL,
			outPath, entriesPath, excPath, gatePath, "",
			false, 1, time.Second, 5,
			health.RetryPolicy{MaxRetries: 0}, enforce, policy, health.SpecAutomationScheduled,
		)
	}

	passed, err := run(gatePolicy, true)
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
	passed, err = run(gatePolicy, true)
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
	passed, err = run(failingGatePolicy, true)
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
	if gateFailedSummary.DashboardAggregate != nil {
		t.Fatal("failed configured gate retained dashboard figures in diagnostic summary")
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
	// A complete diagnostic can finish successfully without being publishable.
	raw, err := os.ReadFile(inventoryPath)
	if err != nil {
		t.Fatal(err)
	}
	withoutSpec := strings.Replace(string(raw), `"operations_count":1`, `"operations_count":0`, 1)
	if err := os.WriteFile(inventoryPath, []byte(withoutSpec), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, enforce := range []bool{true, false} {
		ok, err := run(gatePolicy, enforce)
		if err != nil || ok == enforce {
			t.Errorf("enforce=%v: success=%v err=%v", enforce, ok, err)
		}
		gate, err := os.ReadFile(failedOutputPath(gatePath))
		if err != nil {
			t.Fatalf("missing threshold diagnostic: %v", err)
		}
		var diagGate health.SpecSweepGateResult
		if err := json.Unmarshal(gate, &diagGate); err != nil ||
			!strings.Contains(strings.Join(diagGate.FailedChecks, ";"), "gate_judged_population=0 <= 0") {
			t.Fatalf("missing threshold diagnostic: %s", gate)
		}
		diagnostic, err := os.ReadFile(failedOutputPath(outPath))
		if err != nil || strings.Contains(string(diagnostic), `"dashboard_aggregate"`) {
			t.Fatal("missing or publishable diagnostic")
		}
		for path, want := range canonical {
			if got, err := os.ReadFile(path); err != nil || string(got) != string(want) {
				t.Fatalf("enforce=%v: canonical changed: %s", enforce, path)
			}
		}
	}
}

func TestFetchLivenessRejectsNonTimestampGeneratedAt(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(livenessPageWithLastCheckedAt("invalid-timestamp", freshTimestamp(time.Minute), 0, 1, false, nil, "data_go_kr:1")))
	}))
	defer server.Close()
	var calls atomic.Int64
	var exceptions []health.ExceptionQueueItem
	res := fetchLiveness(server.Client(), server.URL, health.RetryPolicy{MaxRetries: 0}, &calls, &exceptions)
	if res.Complete || res.Reason != health.InputReasonParseFailed || res.Err == nil {
		t.Fatalf("invalid liveness timestamp accepted: %+v", res)
	}
	if res.GeneratedAtFirst != "" || res.GeneratedAtLast != "" {
		t.Fatalf("invalid liveness timestamp echoed into evidence: %+v", res)
	}
}

func TestRunOnceIOFailurePreservesEntireCanonicalSnapshot(t *testing.T) {
	generatedAt := freshTimestamp(time.Minute)
	livenessServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(livenessPage(generatedAt, 0, 1, false, nil, "data_go_kr:1")))
	}))
	defer livenessServer.Close()
	dependenciesServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(validDependencyDocument()))
	}))
	defer dependenciesServer.Close()

	dir := t.TempDir()
	now := time.Now().UTC()
	inventoryPath := writeSingleDatasetInventory(t, dir, now)
	outPath := filepath.Join(dir, "summary.json")
	entriesPath := filepath.Join(dir, "entries.ndjson")
	excPath := filepath.Join(dir, "queue.json")
	gatePath := filepath.Join(dir, "gate.json")
	run := func() (bool, error) {
		return runOnce(
			inventoryPath, "", "", "", "", livenessServer.URL, dependenciesServer.URL,
			outPath, entriesPath, excPath, gatePath, "",
			false, 1, time.Second, 5,
			health.RetryPolicy{MaxRetries: 0}, true, health.DefaultSpecSweepGatePolicy(), health.SpecAutomationScheduled,
		)
	}
	if passed, err := run(); err != nil || !passed {
		t.Fatalf("initial run failed: passed=%v err=%v", passed, err)
	}
	paths := []string{outPath, entriesPath, excPath, gatePath}
	canonical := make(map[string]string, len(paths))
	for _, path := range paths {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		canonical[path] = string(raw)
	}
	// Force staging failure on the third output after earlier temp files were
	// staged; no canonical target may be replaced.
	if err := os.Mkdir(entriesPath+".tmp", 0o755); err != nil {
		t.Fatal(err)
	}
	passed, err := run()
	if err == nil || passed {
		t.Fatalf("I/O failure unexpectedly succeeded: passed=%v err=%v", passed, err)
	}
	for _, path := range paths {
		raw, readErr := os.ReadFile(path)
		if readErr != nil || string(raw) != canonical[path] {
			t.Fatalf("I/O failure changed canonical output %s: err=%v", path, readErr)
		}
	}
	if _, statErr := os.Stat(outPath + ".tmp"); !os.IsNotExist(statErr) {
		t.Fatalf("staged temp summary left behind: %v", statErr)
	}
	if _, statErr := os.Stat(excPath + ".tmp"); !os.IsNotExist(statErr) {
		t.Fatalf("staged temp queue left behind: %v", statErr)
	}
}

func TestNonfiniteGatePolicyStillWritesGateDiagnostic(t *testing.T) {
	generatedAt := freshTimestamp(time.Minute)
	livenessServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(livenessPage(generatedAt, 0, 1, false, nil, "data_go_kr:1")))
	}))
	defer livenessServer.Close()
	dependenciesServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(validDependencyDocument()))
	}))
	defer dependenciesServer.Close()

	for _, tc := range []struct {
		name  string
		value float64
		want  string
	}{
		{name: "NaN", value: math.NaN(), want: "NaN"},
		{name: "positive infinity", value: math.Inf(1), want: "+Inf"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			now := time.Now().UTC()
			inventoryPath := writeSingleDatasetInventory(t, dir, now)
			outPath := filepath.Join(dir, "summary.json")
			entriesPath := filepath.Join(dir, "entries.ndjson")
			excPath := filepath.Join(dir, "queue.json")
			gatePath := filepath.Join(dir, "gate.json")
			policy := health.DefaultSpecSweepGatePolicy()
			policy.MinJudgedRatePct = tc.value
			passed, err := runOnce(
				inventoryPath, "", "", "", "", livenessServer.URL, dependenciesServer.URL,
				outPath, entriesPath, excPath, gatePath, "",
				false, 1, time.Second, 5,
				health.RetryPolicy{MaxRetries: 0}, true, policy, health.SpecAutomationScheduled,
			)
			if err != nil || passed {
				t.Fatalf("nonfinite gate run wrong result: passed=%v err=%v", passed, err)
			}
			for _, path := range []string{outPath, entriesPath, excPath, gatePath} {
				if _, readErr := os.ReadFile(failedOutputPath(path)); readErr != nil {
					t.Fatalf("failed gate diagnostic missing %s: %v", failedOutputPath(path), readErr)
				}
			}
			gateBytes, readErr := os.ReadFile(failedOutputPath(gatePath))
			if readErr != nil {
				t.Fatal(readErr)
			}
			var gate health.SpecSweepGateResult
			if err := json.Unmarshal(gateBytes, &gate); err != nil {
				t.Fatalf("gate diagnostic not decodable: %v body=%s", err, gateBytes)
			}
			if gate.Passed || !strings.Contains(strings.Join(gate.FailedChecks, ";"), tc.want) {
				t.Fatalf("gate diagnostic lost nonfinite failure: %+v body=%s", gate, gateBytes)
			}
		})
	}
}

func TestFetchLivenessRejectsFutureGeneratedAt(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(livenessPageWithLastCheckedAt("2099-01-01T00:00:00Z", freshTimestamp(time.Minute), 0, 1, false, nil, "data_go_kr:1")))
	}))
	defer server.Close()
	var calls atomic.Int64
	var exceptions []health.ExceptionQueueItem
	res := fetchLiveness(server.Client(), server.URL, health.RetryPolicy{MaxRetries: 0}, &calls, &exceptions)
	if res.Complete || res.Reason != health.InputReasonParseFailed || res.Err == nil {
		t.Fatalf("future liveness timestamp accepted: %+v", res)
	}
}

func sweepDirNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}

func assertFileContentAndMode(t *testing.T, path, wantContent string, wantMode os.FileMode) {
	t.Helper()
	info, err := os.Lstat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	if !info.Mode().IsRegular() {
		t.Fatalf("%s is not a regular file: %v", path, info.Mode())
	}
	if got := info.Mode().Perm(); got != wantMode {
		t.Fatalf("%s mode=%o want=%o", path, got, wantMode)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) != wantContent {
		t.Fatalf("%s content=%q want=%q", path, string(raw), wantContent)
	}
}

func assertPathAbsent(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Lstat(path); !os.IsNotExist(err) {
		t.Fatalf("expected %s absent, stat err=%v", path, err)
	}
}

func TestCommitSweepOutputsRejectsConflictingAliasAndNonregularPaths(t *testing.T) {
	t.Run("duplicate target", func(t *testing.T) {
		dir := t.TempDir()
		target := filepath.Join(dir, "summary.json")
		err := commitSweepOutputs([]sweepOutput{
			{name: "summary", target: target, content: []byte("one")},
			{name: "queue", target: target, content: []byte("two")},
		})
		if err == nil {
			t.Fatal("duplicate target accepted")
		}
		assertPathAbsent(t, target)
		assertPathAbsent(t, target+".tmp")
		if names := sweepDirNames(t, dir); len(names) != 0 {
			t.Fatalf("duplicate planning wrote files: %v", names)
		}
	})

	t.Run("cleaned alias target", func(t *testing.T) {
		dir := t.TempDir()
		target := filepath.Join(dir, "summary.json")
		alias := filepath.Join(dir, "missing", "..", "summary.json")
		if err := commitSweepOutputs([]sweepOutput{
			{name: "summary", target: target, content: []byte("one")},
			{name: "queue", target: alias, content: []byte("two")},
		}); err == nil {
			t.Fatal("cleaned target alias accepted")
		}
		if names := sweepDirNames(t, dir); len(names) != 0 {
			t.Fatalf("alias planning wrote files: %v", names)
		}
	})

	t.Run("target collides with another staging path", func(t *testing.T) {
		dir := t.TempDir()
		target := filepath.Join(dir, "a.json")
		otherTarget := target + ".tmp"
		if err := commitSweepOutputs([]sweepOutput{
			{name: "a", target: target, content: []byte("a")},
			{name: "b", target: otherTarget, content: []byte("b")},
		}); err == nil {
			t.Fatal("target/staging collision accepted")
		}
		assertPathAbsent(t, target)
		assertPathAbsent(t, otherTarget)
		assertPathAbsent(t, otherTarget+".tmp")
	})

	t.Run("symlink directory alias", func(t *testing.T) {
		dir := t.TempDir()
		realDir := filepath.Join(dir, "real")
		if err := os.Mkdir(realDir, 0o755); err != nil {
			t.Fatal(err)
		}
		linkDir := filepath.Join(dir, "link")
		if err := os.Symlink(realDir, linkDir); err != nil {
			t.Fatal(err)
		}
		if err := commitSweepOutputs([]sweepOutput{
			{name: "summary", target: filepath.Join(realDir, "summary.json"), content: []byte("one")},
			{name: "queue", target: filepath.Join(linkDir, "summary.json"), content: []byte("two")},
		}); err == nil {
			t.Fatal("symlink directory alias accepted")
		}
		if names := sweepDirNames(t, realDir); len(names) != 0 {
			t.Fatalf("symlink alias wrote files: %v", names)
		}
	})

	t.Run("hardlink target alias", func(t *testing.T) {
		dir := t.TempDir()
		first := filepath.Join(dir, "a.json")
		second := filepath.Join(dir, "b.json")
		if err := os.WriteFile(first, []byte("old-a"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Link(first, second); err != nil {
			t.Fatal(err)
		}
		if err := commitSweepOutputs([]sweepOutput{
			{name: "a", target: first, content: []byte("new-a")},
			{name: "b", target: second, content: []byte("new-b")},
		}); err == nil {
			t.Fatal("hardlinked target alias accepted")
		}
		assertFileContentAndMode(t, first, "old-a", 0o600)
		assertFileContentAndMode(t, second, "old-a", 0o600)
		if names := sweepDirNames(t, dir); len(names) != 2 {
			t.Fatalf("hardlink alias left artifacts: %v", names)
		}
	})

	t.Run("nonregular directory and symlink targets", func(t *testing.T) {
		dir := t.TempDir()
		dirTarget := filepath.Join(dir, "dir.json")
		if err := os.Mkdir(dirTarget, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := commitSweepOutputs([]sweepOutput{{name: "summary", target: dirTarget, content: []byte("new")}}); err == nil {
			t.Fatal("directory target accepted")
		}
		if info, err := os.Lstat(dirTarget); err != nil || !info.IsDir() {
			t.Fatalf("directory target changed: info=%v err=%v", info, err)
		}
		victim := filepath.Join(dir, "victim.json")
		if err := os.WriteFile(victim, []byte("victim"), 0o600); err != nil {
			t.Fatal(err)
		}
		linkTarget := filepath.Join(dir, "link.json")
		if err := os.Symlink(victim, linkTarget); err != nil {
			t.Fatal(err)
		}
		if err := commitSweepOutputs([]sweepOutput{{name: "summary", target: linkTarget, content: []byte("new")}}); err == nil {
			t.Fatal("symlink target accepted")
		}
		assertFileContentAndMode(t, victim, "victim", 0o600)
		if info, err := os.Lstat(linkTarget); err != nil || info.Mode()&os.ModeSymlink == 0 {
			t.Fatalf("symlink target changed: info=%v err=%v", info, err)
		}
	})

	t.Run("existing staging paths are never overwritten", func(t *testing.T) {
		dir := t.TempDir()
		target := filepath.Join(dir, "summary.json")
		if err := os.WriteFile(target, []byte("old"), 0o600); err != nil {
			t.Fatal(err)
		}
		staging := target + ".tmp"
		if err := os.WriteFile(staging, []byte("keep-temp"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := commitSweepOutputs([]sweepOutput{{name: "summary", target: target, content: []byte("new")}}); err == nil {
			t.Fatal("existing staging file overwritten")
		}
		assertFileContentAndMode(t, target, "old", 0o600)
		assertFileContentAndMode(t, staging, "keep-temp", 0o600)
		if names := sweepDirNames(t, dir); len(names) != 2 {
			t.Fatalf("staging rejection left artifacts: %v", names)
		}

		victim := filepath.Join(dir, "victim.json")
		if err := os.WriteFile(victim, []byte("victim"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(staging); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(victim, staging); err != nil {
			t.Fatal(err)
		}
		if err := commitSweepOutputs([]sweepOutput{{name: "summary", target: target, content: []byte("new")}}); err == nil {
			t.Fatal("symlink staging path accepted")
		}
		assertFileContentAndMode(t, target, "old", 0o600)
		assertFileContentAndMode(t, victim, "victim", 0o600)
		if info, err := os.Lstat(staging); err != nil || info.Mode()&os.ModeSymlink == 0 {
			t.Fatalf("symlink staging path changed: info=%v err=%v", info, err)
		}
	})
}

func TestCommitSweepOutputsPreservesPermissionsAndCleansArtifacts(t *testing.T) {
	dir := t.TempDir()
	existing := filepath.Join(dir, "summary.json")
	if err := os.WriteFile(existing, []byte("old"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(existing, 0o640); err != nil {
		t.Fatal(err)
	}
	fresh := filepath.Join(dir, "queue.json")
	if err := commitSweepOutputs([]sweepOutput{
		{name: "summary", target: existing, content: []byte("new-summary")},
		{name: "queue", target: fresh, content: []byte("new-queue")},
	}); err != nil {
		t.Fatalf("valid commit failed: %v", err)
	}
	assertFileContentAndMode(t, existing, "new-summary", 0o640)
	raw, err := os.ReadFile(fresh)
	if err != nil || string(raw) != "new-queue" {
		t.Fatalf("fresh output wrong: content=%q err=%v", string(raw), err)
	}
	names := sweepDirNames(t, dir)
	if len(names) != 2 || names[0] == "" || names[1] == "" {
		t.Fatalf("commit left temporary or rollback artifacts: %v", names)
	}
	for _, name := range names {
		if strings.Contains(name, ".tmp") || strings.Contains(name, ".rollback-") {
			t.Fatalf("commit left artifact %q: %v", name, names)
		}
	}
}

func TestCommitSweepOutputsRollsBackFromPrivateHardlinks(t *testing.T) {
	t.Run("restores existing target and removes new target", func(t *testing.T) {
		dir := t.TempDir()
		existingA := filepath.Join(dir, "a.json")
		existingB := filepath.Join(dir, "b.json")
		absentC := filepath.Join(dir, "c.json")
		if err := os.WriteFile(existingA, []byte("old-a"), 0o640); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(existingA, 0o640); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(existingB, []byte("old-b"), 0o600); err != nil {
			t.Fatal(err)
		}
		originalRename := renameCommittedSweepOutput
		defer func() { renameCommittedSweepOutput = originalRename }()
		calls := 0
		renameCommittedSweepOutput = func(oldPath, newPath string) error {
			calls++
			if calls == 2 {
				return errors.New("injected commit rename failure")
			}
			return os.Rename(oldPath, newPath)
		}
		err := commitSweepOutputs([]sweepOutput{
			{name: "a", target: existingA, content: []byte("new-a")},
			{name: "b", target: existingB, content: []byte("new-b")},
			{name: "c", target: absentC, content: []byte("new-c")},
		})
		if err == nil {
			t.Fatal("injected commit failure succeeded")
		}
		if calls != 2 {
			t.Fatalf("commit attempts=%d want=2", calls)
		}
		assertFileContentAndMode(t, existingA, "old-a", 0o640)
		assertFileContentAndMode(t, existingB, "old-b", 0o600)
		assertPathAbsent(t, absentC)
		names := sweepDirNames(t, dir)
		for _, name := range names {
			if name != "a.json" && name != "b.json" {
				t.Fatalf("failed commit left artifact %q: %v", name, names)
			}
		}
	})

	t.Run("removes newly created prior target", func(t *testing.T) {
		dir := t.TempDir()
		newFirst := filepath.Join(dir, "new-first.json")
		existingSecond := filepath.Join(dir, "existing-second.json")
		if err := os.WriteFile(existingSecond, []byte("old-second"), 0o600); err != nil {
			t.Fatal(err)
		}
		originalRename := renameCommittedSweepOutput
		defer func() { renameCommittedSweepOutput = originalRename }()
		calls := 0
		renameCommittedSweepOutput = func(oldPath, newPath string) error {
			calls++
			if calls == 2 {
				return errors.New("injected commit rename failure")
			}
			return os.Rename(oldPath, newPath)
		}
		if err := commitSweepOutputs([]sweepOutput{
			{name: "first", target: newFirst, content: []byte("new-first")},
			{name: "second", target: existingSecond, content: []byte("new-second")},
		}); err == nil {
			t.Fatal("injected commit failure succeeded")
		}
		assertPathAbsent(t, newFirst)
		assertFileContentAndMode(t, existingSecond, "old-second", 0o600)
		if names := sweepDirNames(t, dir); len(names) != 1 || names[0] != "existing-second.json" {
			t.Fatalf("rollback left artifacts: %v", names)
		}
	})
}

func TestFetchLivenessRejectsStaleGenerationAndObservedTimes(t *testing.T) {
	fresh := freshTimestamp(time.Minute)
	old := freshTimestamp(14 * 24 * time.Hour)
	withinDay := freshTimestamp(23 * time.Hour)
	cases := []struct {
		name         string
		body         string
		wantComplete bool
	}{
		{
			name:         "fresh generation and observed time",
			body:         livenessPageWithLastCheckedAt(fresh, fresh, 0, 1, false, nil, "data_go_kr:1"),
			wantComplete: true,
		},
		{
			name: "stale generation",
			body: livenessPage(old, 0, 1, false, nil, "data_go_kr:1"),
		},
		{
			name: "stale observed time with fresh generation",
			body: livenessPageWithLastCheckedAt(fresh, old, 0, 1, false, nil, "data_go_kr:1"),
		},
		{
			name:         "within 24h generation and observed time",
			body:         livenessPageWithLastCheckedAt(withinDay, withinDay, 0, 1, false, nil, "data_go_kr:1"),
			wantComplete: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(tc.body))
			}))
			defer server.Close()
			var calls atomic.Int64
			var exceptions []health.ExceptionQueueItem
			res := fetchLiveness(server.Client(), server.URL, health.RetryPolicy{MaxRetries: 0}, &calls, &exceptions)
			if tc.wantComplete {
				if !res.Complete || res.Reason != "" || res.Err != nil {
					t.Fatalf("fresh liveness rejected: %+v", res)
				}
				return
			}
			if res.Complete || res.Reason != health.InputReasonParseFailed || res.Err == nil {
				t.Fatalf("stale liveness accepted/failed wrong: %+v", res)
			}
		})
	}
}

func TestFetchLivenessRequiresValidObservationTimeAndChronology(t *testing.T) {
	now := time.Now().UTC()
	pageGeneratedAt := now.Add(-130 * time.Minute)
	postGenerationAt := pageGeneratedAt.Add(119 * time.Minute)
	beforeGenerationAt := pageGeneratedAt.Add(-time.Minute)
	edgePageGeneratedAt := now.Add(-2 * time.Minute)
	edgePostGenerationAt := edgePageGeneratedAt.Add(time.Nanosecond)

	invalidCases := []struct {
		name        string
		body        string
		wantErrPart string
	}{
		{
			name:        "missing last_checked_at",
			body:        livenessPageWithoutLastCheckedAt(pageGeneratedAt.Format(time.RFC3339Nano), 0, 1, false, nil, "data_go_kr:1"),
			wantErrPart: "missing last_checked_at",
		},
		{
			name:        "null last_checked_at",
			body:        livenessPageWithRawLastCheckedAt(pageGeneratedAt.Format(time.RFC3339Nano), nil, 0, 1, false, nil, "data_go_kr:1"),
			wantErrPart: "missing last_checked_at",
		},
		{
			name:        "blank last_checked_at",
			body:        livenessPageWithRawLastCheckedAt(pageGeneratedAt.Format(time.RFC3339Nano), "", 0, 1, false, nil, "data_go_kr:1"),
			wantErrPart: "blank last_checked_at",
		},
		{
			name:        "whitespace only last_checked_at",
			body:        livenessPageWithRawLastCheckedAt(pageGeneratedAt.Format(time.RFC3339Nano), "   ", 0, 1, false, nil, "data_go_kr:1"),
			wantErrPart: "blank last_checked_at",
		},
		{
			name:        "malformed last_checked_at",
			body:        livenessPageWithLastCheckedAt(pageGeneratedAt.Format(time.RFC3339Nano), "not-a-timestamp", 0, 1, false, nil, "data_go_kr:1"),
			wantErrPart: "malformed last_checked_at",
		},
		{
			name:        "non-string last_checked_at",
			body:        livenessPageWithRawLastCheckedAt(pageGeneratedAt.Format(time.RFC3339Nano), 1700000000, 0, 1, false, nil, "data_go_kr:1"),
			wantErrPart: "malformed liveness entry",
		},
		{
			name:        "observation 119 minutes after page generation",
			body:        livenessPageWithLastCheckedAt(pageGeneratedAt.Format(time.RFC3339Nano), postGenerationAt.Format(time.RFC3339Nano), 0, 1, false, nil, "data_go_kr:1"),
			wantErrPart: "after page generated_at",
		},
		{
			name:        "observation one nanosecond after page generation",
			body:        livenessPageWithLastCheckedAt(edgePageGeneratedAt.Format(time.RFC3339Nano), edgePostGenerationAt.Format(time.RFC3339Nano), 0, 1, false, nil, "data_go_kr:1"),
			wantErrPart: "after page generated_at",
		},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(tc.body))
			}))
			defer server.Close()
			var calls atomic.Int64
			var exceptions []health.ExceptionQueueItem
			res := fetchLiveness(server.Client(), server.URL, health.RetryPolicy{MaxRetries: 0}, &calls, &exceptions)
			if res.Complete || res.Reason != health.InputReasonParseFailed || res.Err == nil {
				t.Fatalf("invalid liveness observation accepted/failed wrong: %+v", res)
			}
			if !strings.Contains(res.Err.Error(), tc.wantErrPart) {
				t.Fatalf("error=%q does not contain %q", res.Err.Error(), tc.wantErrPart)
			}
			if len(res.Observations) != 0 {
				t.Fatalf("invalid liveness observation retained entries: %+v", res.Observations)
			}
		})
	}

	validCases := []struct {
		name        string
		generatedAt string
		lastChecked string
	}{
		{
			name:        "observation equal to page generation",
			generatedAt: pageGeneratedAt.Format(time.RFC3339Nano),
			lastChecked: pageGeneratedAt.Format(time.RFC3339Nano),
		},
		{
			name:        "observation before page generation",
			generatedAt: pageGeneratedAt.Format(time.RFC3339Nano),
			lastChecked: beforeGenerationAt.Format(time.RFC3339Nano),
		},
		{
			name:        "padded timestamps normalized",
			generatedAt: " " + pageGeneratedAt.Format(time.RFC3339Nano) + " ",
			lastChecked: " " + beforeGenerationAt.Format(time.RFC3339Nano) + " ",
		},
	}
	for _, tc := range validCases {
		t.Run(tc.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(livenessPageWithLastCheckedAt(tc.generatedAt, tc.lastChecked, 0, 1, false, nil, "data_go_kr:1")))
			}))
			defer server.Close()
			var calls atomic.Int64
			var exceptions []health.ExceptionQueueItem
			res := fetchLiveness(server.Client(), server.URL, health.RetryPolicy{MaxRetries: 0}, &calls, &exceptions)
			if !res.Complete || res.Reason != "" || res.Err != nil {
				t.Fatalf("valid liveness observation rejected: %+v", res)
			}
			obs := res.Observations["data_go_kr:1"]
			if !obs.Present || obs.Status != health.LivenessStatusOperational || obs.HTTPStatus != 200 {
				t.Fatalf("valid liveness observation not retained: %+v", res.Observations)
			}
			if len(exceptions) != 0 {
				t.Fatalf("valid liveness observation produced exceptions: %+v", exceptions)
			}
		})
	}
}

func TestFetchDependenciesRejectsStaleGenerationAndObservedTimes(t *testing.T) {
	ids := health.ExpectedDependencyOperationIDs()
	fresh := time.Now().UTC().Add(-time.Minute).Format(time.RFC3339Nano)
	old := freshTimestamp(14 * 24 * time.Hour)
	withinDay := freshTimestamp(23 * time.Hour)
	cases := []struct {
		name         string
		body         string
		wantComplete bool
	}{
		{
			name:         "fresh generation and observed times",
			body:         dependencyDocumentAt(ids, fresh, nil),
			wantComplete: true,
		},
		{
			name: "stale generation",
			body: dependencyDocumentAt(ids, old, nil),
		},
		{
			name: "stale observed time with fresh generation",
			body: dependencyDocumentAt(ids, fresh, func(ops []map[string]any) {
				ops[0]["observed_at"] = old
			}),
		},
		{
			name:         "within 24h generation and observed times",
			body:         dependencyDocumentAt(ids, withinDay, nil),
			wantComplete: true,
		},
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
			if tc.wantComplete {
				if !res.Complete || res.Err != nil || res.Reason != "" || res.Summary.Total != len(ids) {
					t.Fatalf("fresh dependency document rejected: %+v", res)
				}
				return
			}
			if res.Complete || res.Reason != health.InputReasonParseFailed || res.Err == nil || res.Summary.Total != 0 || len(res.Details) != 0 {
				t.Fatalf("stale dependency document accepted/failed wrong: %+v", res)
			}
		})
	}
}

func TestRunOnceStaleInputsPreserveCanonicalAndWriteDiagnostics(t *testing.T) {
	dir := t.TempDir()
	inventoryPath := writeSingleDatasetInventory(t, dir, time.Now().UTC())
	outPath := filepath.Join(dir, "summary.json")
	entriesPath := filepath.Join(dir, "entries.ndjson")
	excPath := filepath.Join(dir, "queue.json")
	gatePath := filepath.Join(dir, "gate.json")
	paths := []string{outPath, entriesPath, excPath, gatePath}

	var staleLivenessGen, staleLivenessObs, staleDepsGen, staleDepsObs atomic.Bool
	reset := func() {
		staleLivenessGen.Store(false)
		staleLivenessObs.Store(false)
		staleDepsGen.Store(false)
		staleDepsObs.Store(false)
	}
	livenessServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fresh := freshTimestamp(time.Minute)
		old := freshTimestamp(14 * 24 * time.Hour)
		switch {
		case staleLivenessGen.Load():
			_, _ = w.Write([]byte(livenessPage(old, 0, 1, false, nil, "data_go_kr:1")))
		case staleLivenessObs.Load():
			_, _ = w.Write([]byte(livenessPageWithLastCheckedAt(fresh, old, 0, 1, false, nil, "data_go_kr:1")))
		default:
			_, _ = w.Write([]byte(livenessPageWithLastCheckedAt(fresh, fresh, 0, 1, false, nil, "data_go_kr:1")))
		}
	}))
	defer livenessServer.Close()
	dependenciesServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ids := health.ExpectedDependencyOperationIDs()
		fresh := time.Now().UTC().Format(time.RFC3339Nano)
		old := freshTimestamp(14 * 24 * time.Hour)
		switch {
		case staleDepsGen.Load():
			_, _ = w.Write([]byte(dependencyDocumentAt(ids, old, nil)))
		case staleDepsObs.Load():
			_, _ = w.Write([]byte(dependencyDocumentAt(ids, fresh, func(ops []map[string]any) {
				ops[0]["observed_at"] = old
			})))
		default:
			_, _ = w.Write([]byte(dependencyDocumentAt(ids, fresh, nil)))
		}
	}))
	defer dependenciesServer.Close()

	run := func() (bool, error) {
		return runOnce(
			inventoryPath, "", "", "", "", livenessServer.URL, dependenciesServer.URL,
			outPath, entriesPath, excPath, gatePath, "",
			false, 1, time.Second, 5,
			health.RetryPolicy{MaxRetries: 0}, true, health.DefaultSpecSweepGatePolicy(), health.SpecAutomationScheduled,
		)
	}

	reset()
	passed, err := run()
	if err != nil || !passed {
		t.Fatalf("fresh prime run failed: passed=%v err=%v", passed, err)
	}
	canonical := make(map[string]string, len(paths))
	for _, path := range paths {
		raw, readErr := os.ReadFile(path)
		if readErr != nil {
			t.Fatalf("fresh prime missing canonical %s: %v", path, readErr)
		}
		canonical[path] = string(raw)
	}

	cases := []struct {
		name               string
		set                func()
		wantLivenessReason string
		wantDepsReason     string
	}{
		{
			name:               "stale liveness generation",
			set:                func() { staleLivenessGen.Store(true) },
			wantLivenessReason: health.InputReasonParseFailed,
		},
		{
			name:               "stale liveness observed time",
			set:                func() { staleLivenessObs.Store(true) },
			wantLivenessReason: health.InputReasonParseFailed,
		},
		{
			name:           "stale dependency generation",
			set:            func() { staleDepsGen.Store(true) },
			wantDepsReason: health.InputReasonParseFailed,
		},
		{
			name:           "stale dependency observed time",
			set:            func() { staleDepsObs.Store(true) },
			wantDepsReason: health.InputReasonParseFailed,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reset()
			tc.set()
			defer reset()
			passed, err := run()
			if err != nil {
				t.Fatalf("stale refresh returned error instead of diagnostics: %v", err)
			}
			if passed {
				t.Fatal("stale refresh unexpectedly passed")
			}
			for _, path := range paths {
				raw, readErr := os.ReadFile(path)
				if readErr != nil || string(raw) != canonical[path] {
					t.Fatalf("stale refresh replaced canonical output %s: err=%v", path, readErr)
				}
				if _, diagErr := os.Stat(failedOutputPath(path)); diagErr != nil {
					t.Fatalf("stale refresh missing diagnostic %s: %v", failedOutputPath(path), diagErr)
				}
			}
			failedSummaryBytes, readErr := os.ReadFile(failedOutputPath(outPath))
			if readErr != nil {
				t.Fatal(readErr)
			}
			if err := schemas.ValidateHealthSpecSweepV1(failedSummaryBytes); err != nil {
				t.Fatalf("stale diagnostic summary schema invalid: %v", err)
			}
			var failedSummary health.SpecSweepDocument
			if err := json.Unmarshal(failedSummaryBytes, &failedSummary); err != nil {
				t.Fatal(err)
			}
			if failedSummary.InputCompleteness == nil || failedSummary.InputCompleteness.Status != health.InputStatusPartial {
				t.Fatalf("stale diagnostic completeness wrong: %+v", failedSummary.InputCompleteness)
			}
			ic := failedSummary.InputCompleteness
			if tc.wantLivenessReason != "" && (ic.LivenessComplete || ic.LivenessReason != tc.wantLivenessReason) {
				t.Fatalf("stale liveness diagnostic wrong: %+v", ic)
			}
			if tc.wantDepsReason != "" && (ic.DependenciesComplete || ic.DependenciesReason != tc.wantDepsReason) {
				t.Fatalf("stale dependency diagnostic wrong: %+v", ic)
			}
			failedGateBytes, readErr := os.ReadFile(failedOutputPath(gatePath))
			if readErr != nil {
				t.Fatal(readErr)
			}
			var failedGate health.SpecSweepGateResult
			if err := json.Unmarshal(failedGateBytes, &failedGate); err != nil {
				t.Fatalf("stale gate diagnostic not decodable: %v", err)
			}
			if failedGate.Passed || len(failedGate.FailedChecks) == 0 {
				t.Fatalf("stale gate diagnostic unexpectedly passed: %+v", failedGate)
			}
		})
	}

	reset()
	passed, err = run()
	if err != nil || !passed {
		t.Fatalf("fresh recovery control failed: passed=%v err=%v", passed, err)
	}
	gateBytes, err := os.ReadFile(gatePath)
	if err != nil {
		t.Fatal(err)
	}
	var gate health.SpecSweepGateResult
	if err := json.Unmarshal(gateBytes, &gate); err != nil {
		t.Fatal(err)
	}
	if !gate.Passed || len(gate.FailedChecks) != 0 {
		t.Fatalf("fresh recovery gate did not pass: %+v", gate)
	}
}

func TestRunOnceRequiresValidLivenessObservationTimesAcrossPages(t *testing.T) {
	ids := []string{"data_go_kr:1", "data_go_kr:2", "data_go_kr:3"}
	now := time.Now().UTC()
	pageGeneratedAt := now.Add(-130 * time.Minute).Format(time.RFC3339Nano)
	postGenerationAt := now.Add(-11 * time.Minute).Format(time.RFC3339Nano)
	cases := []struct {
		name     string
		pageFor  func(offset int, id string, hasMore bool, next any) string
		wantPass bool
	}{
		{
			name: "missing observation times across three pages",
			pageFor: func(offset int, id string, hasMore bool, next any) string {
				return livenessPageWithoutLastCheckedAt(pageGeneratedAt, offset, len(ids), hasMore, next, id)
			},
		},
		{
			name: "null observation times across three pages",
			pageFor: func(offset int, id string, hasMore bool, next any) string {
				return livenessPageWithRawLastCheckedAt(pageGeneratedAt, nil, offset, len(ids), hasMore, next, id)
			},
		},
		{
			name: "blank observation times across three pages",
			pageFor: func(offset int, id string, hasMore bool, next any) string {
				return livenessPageWithLastCheckedAt(pageGeneratedAt, "", offset, len(ids), hasMore, next, id)
			},
		},
		{
			name: "malformed observation times across three pages",
			pageFor: func(offset int, id string, hasMore bool, next any) string {
				return livenessPageWithLastCheckedAt(pageGeneratedAt, "not-a-timestamp", offset, len(ids), hasMore, next, id)
			},
		},
		{
			name: "post-generation observation times across three pages",
			pageFor: func(offset int, id string, hasMore bool, next any) string {
				return livenessPageWithLastCheckedAt(pageGeneratedAt, postGenerationAt, offset, len(ids), hasMore, next, id)
			},
		},
		{
			name: "valid observation times across three pages",
			pageFor: func(offset int, id string, hasMore bool, next any) string {
				return livenessPageWithLastCheckedAt(pageGeneratedAt, pageGeneratedAt, offset, len(ids), hasMore, next, id)
			},
			wantPass: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			inventoryPath := writeDatasetInventory(t, dir, time.Now().UTC(), ids...)
			pages := make([]string, len(ids))
			for offset, id := range ids {
				hasMore := offset < len(ids)-1
				var next any
				if hasMore {
					next = offset + 1
				}
				pages[offset] = tc.pageFor(offset, id, hasMore, next)
			}
			livenessServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Query().Get("offset") {
				case "0":
					_, _ = w.Write([]byte(pages[0]))
				case "1":
					_, _ = w.Write([]byte(pages[1]))
				case "2":
					_, _ = w.Write([]byte(pages[2]))
				default:
					http.Error(w, "unexpected offset", http.StatusBadRequest)
				}
			}))
			defer livenessServer.Close()
			dependenciesServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(validDependencyDocument()))
			}))
			defer dependenciesServer.Close()

			outPath := filepath.Join(dir, "summary.json")
			entriesPath := filepath.Join(dir, "entries.ndjson")
			excPath := filepath.Join(dir, "queue.json")
			gatePath := filepath.Join(dir, "gate.json")
			passed, err := runOnce(
				inventoryPath, "", "", "", "", livenessServer.URL, dependenciesServer.URL,
				outPath, entriesPath, excPath, gatePath, "",
				false, 1, time.Second, 5,
				health.RetryPolicy{MaxRetries: 0}, true, health.DefaultSpecSweepGatePolicy(), health.SpecAutomationScheduled,
			)
			if err != nil {
				t.Fatalf("runOnce returned error instead of diagnostics: %v", err)
			}
			if tc.wantPass {
				if !passed {
					diagnostic, _ := os.ReadFile(failedOutputPath(outPath))
					t.Fatalf("valid three-page liveness feed failed: summary=%s", diagnostic)
				}
				summaryBytes, readErr := os.ReadFile(outPath)
				if readErr != nil {
					t.Fatal(readErr)
				}
				if err := schemas.ValidateHealthSpecSweepV1(summaryBytes); err != nil {
					t.Fatalf("valid summary schema invalid: %v", err)
				}
				var doc health.SpecSweepDocument
				if err := json.Unmarshal(summaryBytes, &doc); err != nil {
					t.Fatal(err)
				}
				ic := doc.InputCompleteness
				if ic == nil || ic.Status != health.InputStatusComplete || !ic.LivenessComplete {
					t.Fatalf("valid liveness inputs not complete: %+v", ic)
				}
				if doc.LivenessSummary.Joined != len(ids) || doc.LivenessSummary.Expected != len(ids) ||
					doc.LivenessSummary.Unjoined != 0 || doc.LivenessSummary.Operational != len(ids) {
					t.Fatalf("valid liveness observations not joined: %+v", doc.LivenessSummary)
				}
				gateBytes, readErr := os.ReadFile(gatePath)
				if readErr != nil {
					t.Fatal(readErr)
				}
				var gate health.SpecSweepGateResult
				if err := json.Unmarshal(gateBytes, &gate); err != nil {
					t.Fatal(err)
				}
				if !gate.Passed || len(gate.FailedChecks) != 0 {
					t.Fatalf("valid three-page liveness feed gate did not pass: %+v", gate)
				}
				return
			}

			if passed {
				t.Fatal("invalid liveness observation times unexpectedly passed")
			}
			for _, canonical := range []string{outPath, entriesPath, excPath, gatePath} {
				if _, statErr := os.Stat(canonical); !os.IsNotExist(statErr) {
					t.Fatalf("failed first run created canonical output %s: %v", canonical, statErr)
				}
			}
			summaryBytes, readErr := os.ReadFile(failedOutputPath(outPath))
			if readErr != nil {
				t.Fatal(readErr)
			}
			if err := schemas.ValidateHealthSpecSweepV1(summaryBytes); err != nil {
				t.Fatalf("failed diagnostic summary schema invalid: %v", err)
			}
			var doc health.SpecSweepDocument
			if err := json.Unmarshal(summaryBytes, &doc); err != nil {
				t.Fatal(err)
			}
			ic := doc.InputCompleteness
			if ic == nil || ic.Status != health.InputStatusPartial || ic.LivenessComplete || ic.LivenessReason != health.InputReasonParseFailed {
				t.Fatalf("invalid liveness observation diagnostics wrong: %+v", ic)
			}
			if doc.LivenessSummary.Joined != 0 || doc.LivenessSummary.FetchComplete {
				t.Fatalf("invalid liveness observations were joined: %+v", doc.LivenessSummary)
			}
			gateBytes, readErr := os.ReadFile(failedOutputPath(gatePath))
			if readErr != nil {
				t.Fatal(readErr)
			}
			var gate health.SpecSweepGateResult
			if err := json.Unmarshal(gateBytes, &gate); err != nil {
				t.Fatal(err)
			}
			if gate.Passed || len(gate.FailedChecks) == 0 {
				t.Fatalf("invalid liveness observation gate diagnostics wrong: %+v", gate)
			}
		})
	}
}

func TestFetchLivenessRejectsInvalidStatusEnum(t *testing.T) {
	generatedAt := freshTimestamp(time.Minute)
	checkedAt := freshTimestamp(2 * time.Minute)
	validStatuses := []string{
		health.LivenessStatusOperational,
		health.LivenessStatusSpecBroken,
		health.LivenessStatusDegraded,
		health.LivenessStatusPending,
	}
	ids := []string{"data_go_kr:1", "data_go_kr:2", "data_go_kr:3", "data_go_kr:4"}
	t.Run("schema statuses", func(t *testing.T) {
		entries := make([]map[string]any, 0, len(validStatuses))
		for i, status := range validStatuses {
			entry := livenessEntry(ids[i])
			entry["status"] = status
			entry["last_checked_at"] = checkedAt
			entries = append(entries, entry)
		}
		body := livenessPageJSON(generatedAt, 0, len(entries), false, nil, entries)
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = w.Write([]byte(body))
		}))
		defer server.Close()
		var calls atomic.Int64
		var exceptions []health.ExceptionQueueItem
		res := fetchLiveness(server.Client(), server.URL, health.RetryPolicy{MaxRetries: 0}, &calls, &exceptions)
		if !res.Complete || res.Err != nil || res.Reason != "" {
			t.Fatalf("schema-valid liveness statuses rejected: %+v", res)
		}
		for i, id := range ids {
			obs := res.Observations[id]
			if !obs.Present || obs.Status != validStatuses[i] {
				t.Fatalf("liveness status %q not preserved: %+v", validStatuses[i], obs)
			}
		}
	})

	invalidCases := []string{"", "unknown", "healthy", "PENDING", " operational", "operational "}
	for i, status := range invalidCases {
		t.Run("invalid status "+status, func(t *testing.T) {
			valid := livenessEntry(ids[0])
			valid["last_checked_at"] = checkedAt
			invalid := livenessEntry(ids[1])
			invalid["status"] = status
			invalid["last_checked_at"] = checkedAt
			body := livenessPageJSON(generatedAt, 0, 2, false, nil, []map[string]any{invalid, valid})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(body))
			}))
			defer server.Close()
			var calls atomic.Int64
			var exceptions []health.ExceptionQueueItem
			res := fetchLiveness(server.Client(), server.URL, health.RetryPolicy{MaxRetries: 0}, &calls, &exceptions)
			if res.Complete || res.Reason != health.InputReasonParseFailed || res.Err == nil || len(res.Observations) != 0 {
				t.Fatalf("invalid liveness status %d accepted/failed wrong: %+v", i, res)
			}
			if !strings.Contains(res.Err.Error(), "invalid status") {
				t.Fatalf("invalid status %d error=%q does not identify status admission", i, res.Err.Error())
			}
		})
	}
}

func TestFetchLivenessAcceptsSchemaValidPendingWithoutObservation(t *testing.T) {
	now := time.Now().UTC()
	generatedAt := now.Add(-time.Minute).Format(time.RFC3339Nano)
	observedAt := now.Add(-2 * time.Minute).Format(time.RFC3339Nano)

	entry := func(id, status string, lastChecked any) map[string]any {
		item := livenessEntry(id)
		item["status"] = status
		item["last_checked_at"] = lastChecked
		return item
	}
	body := livenessPageJSON(generatedAt, 0, 3, false, nil, []map[string]any{
		entry("data_go_kr:1", health.LivenessStatusOperational, observedAt),
		entry("data_go_kr:2", health.LivenessStatusPending, ""),
		entry("data_go_kr:3", health.LivenessStatusDegraded, observedAt),
	})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(body))
	}))
	defer server.Close()
	var calls atomic.Int64
	var exceptions []health.ExceptionQueueItem
	res := fetchLiveness(server.Client(), server.URL, health.RetryPolicy{MaxRetries: 0}, &calls, &exceptions)
	if !res.Complete || res.Err != nil || res.Reason != "" || res.Pages != 1 {
		t.Fatalf("schema-valid pending page rejected: %+v", res)
	}
	if len(exceptions) != 0 {
		t.Fatalf("schema-valid pending page produced exceptions: %+v", exceptions)
	}
	if obs := res.Observations["data_go_kr:1"]; !obs.Present || obs.Status != health.LivenessStatusOperational {
		t.Fatalf("valid operational peer lost: %+v", obs)
	}
	if obs := res.Observations["data_go_kr:2"]; !obs.Present || obs.Status != health.LivenessStatusPending {
		t.Fatalf("pending observation not preserved distinctly: %+v", obs)
	}
	if obs := res.Observations["data_go_kr:3"]; !obs.Present || obs.Status != health.LivenessStatusDegraded {
		t.Fatalf("valid degraded peer lost: %+v", obs)
	}

	controls := []struct {
		name  string
		entry map[string]any
	}{
		{name: "missing clock", entry: func() map[string]any {
			item := livenessEntry("data_go_kr:2")
			item["status"] = health.LivenessStatusPending
			return item
		}()},
		{name: "null clock", entry: entry("data_go_kr:2", health.LivenessStatusPending, nil)},
		{name: "whitespace-only clock", entry: entry("data_go_kr:2", health.LivenessStatusPending, "   ")},
		{name: "malformed clock", entry: entry("data_go_kr:2", health.LivenessStatusPending, "not-a-timestamp")},
		{name: "non-string clock", entry: entry("data_go_kr:2", health.LivenessStatusPending, 1700000000)},
		{name: "stale clock", entry: entry("data_go_kr:2", health.LivenessStatusPending, now.Add(-25*time.Hour).Format(time.RFC3339Nano))},
		{name: "future clock beyond skew", entry: entry("data_go_kr:2", health.LivenessStatusPending, now.Add(6*time.Minute).Format(time.RFC3339Nano))},
		{name: "clock after page generation", entry: entry("data_go_kr:2", health.LivenessStatusPending, now.Add(-30*time.Second).Format(time.RFC3339Nano))},
	}
	for _, tc := range controls {
		t.Run(tc.name, func(t *testing.T) {
			valid := entry("data_go_kr:1", health.LivenessStatusOperational, observedAt)
			page := livenessPageJSON(generatedAt, 0, 2, false, nil, []map[string]any{tc.entry, valid})
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = w.Write([]byte(page))
			}))
			defer server.Close()
			var calls atomic.Int64
			var exceptions []health.ExceptionQueueItem
			res := fetchLiveness(server.Client(), server.URL, health.RetryPolicy{MaxRetries: 0}, &calls, &exceptions)
			if res.Complete || res.Reason != health.InputReasonParseFailed || res.Err == nil || len(res.Observations) != 0 {
				t.Fatalf("invalid pending clock accepted/failed wrong: %+v", res)
			}
		})
	}
}

func TestRunOncePreservesPendingDistinctionWithValidPeers(t *testing.T) {
	ids := []string{"data_go_kr:1", "data_go_kr:2", "data_go_kr:3"}
	now := time.Now().UTC()
	generatedAt := now.Add(-time.Minute).Format(time.RFC3339Nano)
	observedAt := now.Add(-2 * time.Minute).Format(time.RFC3339Nano)
	entries := make([]map[string]any, 0, len(ids))
	for i, id := range ids {
		item := livenessEntry(id)
		item["last_checked_at"] = observedAt
		if i == 1 {
			item["status"] = health.LivenessStatusPending
			item["last_checked_at"] = ""
		}
		entries = append(entries, item)
	}
	page := livenessPageJSON(generatedAt, 0, len(entries), false, nil, entries)
	livenessServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(page))
	}))
	defer livenessServer.Close()
	dependenciesServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(validDependencyDocument()))
	}))
	defer dependenciesServer.Close()

	dir := t.TempDir()
	inventoryPath := writeDatasetInventory(t, dir, now, ids...)
	outPath := filepath.Join(dir, "summary.json")
	entriesPath := filepath.Join(dir, "entries.ndjson")
	excPath := filepath.Join(dir, "queue.json")
	gatePath := filepath.Join(dir, "gate.json")
	passed, err := runOnce(
		inventoryPath, "", "", "", "", livenessServer.URL, dependenciesServer.URL,
		outPath, entriesPath, excPath, gatePath, "",
		false, 1, time.Second, 5,
		health.RetryPolicy{MaxRetries: 0}, true, health.DefaultSpecSweepGatePolicy(), health.SpecAutomationScheduled,
	)
	if err != nil || !passed {
		t.Fatalf("pending page with valid peers failed: passed=%v err=%v", passed, err)
	}
	summaryBytes, err := os.ReadFile(outPath)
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
	if doc.InputCompleteness == nil || doc.InputCompleteness.Status != health.InputStatusComplete || !doc.InputCompleteness.LivenessComplete {
		t.Fatalf("fetched pending page completeness wrong: %+v", doc.InputCompleteness)
	}
	ls := doc.LivenessSummary
	if ls.Joined != len(ids) || ls.Expected != len(ids) || ls.Unjoined != 0 ||
		ls.Operational != 2 || ls.Pending != 1 || ls.Degraded != 0 || ls.SpecBroken != 0 || !ls.FetchComplete {
		t.Fatalf("pending observation misclassified: %+v", ls)
	}
	gateBytes, err := os.ReadFile(gatePath)
	if err != nil {
		t.Fatal(err)
	}
	var gate health.SpecSweepGateResult
	if err := json.Unmarshal(gateBytes, &gate); err != nil {
		t.Fatal(err)
	}
	if !gate.Passed {
		t.Fatalf("pending observation page gate failed: %+v", gate)
	}
}

func TestCrossStateDiagnosticAliasPreservesCanonicalOutputs(t *testing.T) {
	dir := t.TempDir()
	inventoryPath := writeSingleDatasetInventory(t, dir, time.Now().UTC())
	generatedAt := freshTimestamp(time.Minute)
	livenessServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(livenessPageWithLastCheckedAt(generatedAt, generatedAt, 0, 1, false, nil, "data_go_kr:1")))
	}))
	defer livenessServer.Close()
	dependencyBody := validDependencyDocument()
	dependenciesServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(dependencyBody))
	}))
	defer dependenciesServer.Close()

	outPath := filepath.Join(dir, "summary.json")
	entriesPath := filepath.Join(dir, "entries.ndjson")
	excPath := filepath.Join(dir, "queue.json")
	gatePath := outPath + ".failed"
	canonicalPaths := []string{outPath, entriesPath, excPath, gatePath}
	run := func(policy health.SpecSweepGatePolicy) (bool, error) {
		return runOnce(
			inventoryPath, "", "", "", "", livenessServer.URL, dependenciesServer.URL,
			outPath, entriesPath, excPath, gatePath, "",
			false, 1, time.Second, 5,
			health.RetryPolicy{MaxRetries: 0}, true, policy, health.SpecAutomationScheduled,
		)
	}

	passed, err := run(health.DefaultSpecSweepGatePolicy())
	if err != nil || !passed {
		t.Fatalf("cross-state prime run failed: passed=%v err=%v", passed, err)
	}
	canonical := make(map[string]string, len(canonicalPaths))
	for _, path := range canonicalPaths {
		raw, readErr := os.ReadFile(path)
		if readErr != nil {
			t.Fatalf("cross-state prime missing canonical %s: %v", path, readErr)
		}
		canonical[path] = string(raw)
	}
	var primedGate health.SpecSweepGateResult
	if err := json.Unmarshal([]byte(canonical[gatePath]), &primedGate); err != nil || !primedGate.Passed {
		t.Fatalf("cross-state prime gate artifact wrong: gate=%+v err=%v", primedGate, err)
	}

	rejected := health.DefaultSpecSweepGatePolicy()
	rejected.MinJudgedRatePct = -1
	passed, err = run(rejected)
	if err == nil || passed {
		t.Fatalf("cross-state failed refresh accepted: passed=%v err=%v", passed, err)
	}
	if !strings.Contains(err.Error(), "protected canonical output") {
		t.Fatalf("cross-state rejection missing protected canonical diagnostic: %v", err)
	}
	for _, path := range canonicalPaths {
		raw, readErr := os.ReadFile(path)
		if readErr != nil || string(raw) != canonical[path] {
			t.Fatalf("cross-state rejected refresh replaced canonical output %s: err=%v", path, readErr)
		}
	}
	assertPathAbsent(t, entriesPath+".failed")
	assertPathAbsent(t, outPath+".failed.failed")

	t.Run("staging path also cannot alias protected canonical output", func(t *testing.T) {
		stageDir := t.TempDir()
		protectedCanonical := filepath.Join(stageDir, "summary.failed.tmp")
		if err := os.WriteFile(protectedCanonical, []byte("guard"), 0o600); err != nil {
			t.Fatal(err)
		}
		diagTarget := filepath.Join(stageDir, "summary.failed")
		err := commitSweepOutputsWithProtected(
			[]sweepOutput{{name: "summary", target: diagTarget, content: []byte("diag")}},
			[]string{protectedCanonical},
		)
		if err == nil {
			t.Fatal("diagnostic staging path aliasing protected canonical output was accepted")
		}
		assertFileContentAndMode(t, protectedCanonical, "guard", 0o600)
		assertPathAbsent(t, diagTarget)
	})
}

func TestDeliveryEvidenceFailurePreservesLastGoodOutputs(t *testing.T) {
	now := time.Now().UTC()
	dir := t.TempDir()
	inventoryPath := writeDatasetInventory(t, dir, now, "data_go_kr:1")
	generatedAt := freshTimestamp(time.Minute)
	livenessServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(livenessPageWithLastCheckedAt(generatedAt, generatedAt, 0, 1, false, nil, "data_go_kr:1")))
	}))
	defer livenessServer.Close()
	dependenciesServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(validDependencyDocument()))
	}))
	defer dependenciesServer.Close()

	outPath := filepath.Join(dir, "summary.json")
	entriesPath := filepath.Join(dir, "entries.ndjson")
	excPath := filepath.Join(dir, "exception-queue.json")
	gatePath := filepath.Join(dir, "gate.json")
	paths := []string{outPath, entriesPath, excPath, gatePath}
	run := func() (bool, error) {
		return runOnce(
			inventoryPath, "", "", "", "", livenessServer.URL, dependenciesServer.URL,
			outPath, entriesPath, excPath, gatePath, "",
			false, 1, time.Second, 5,
			health.RetryPolicy{MaxRetries: 0}, true,
			health.DefaultSpecSweepGatePolicy(), health.SpecAutomationScheduled,
		)
	}

	passed, err := run()
	if err != nil || !passed {
		t.Fatalf("initial good run failed: passed=%v err=%v", passed, err)
	}
	canonical := map[string]string{}
	for _, path := range paths {
		raw, readErr := os.ReadFile(path)
		if readErr != nil {
			t.Fatalf("initial good run missing %s: %v", path, readErr)
		}
		canonical[path] = string(raw)
	}
	var goodSummary health.SpecSweepDocument
	if err := json.Unmarshal([]byte(canonical[outPath]), &goodSummary); err != nil {
		t.Fatal(err)
	}
	if goodSummary.DashboardAggregate == nil {
		t.Fatal("initial good summary missing dashboard aggregate")
	}
	if _, err := health.SpecSweepDashboardFigures(goodSummary, time.Now().UTC()); err != nil {
		t.Fatalf("initial good dashboard evidence invalid: %v", err)
	}

	// Same healthy entry, but delivery provenance (source registry digest) is
	// now missing. The old numeric gate would still pass; the delivery evidence
	// check must preserve the last good canonical outputs.
	invalidInventory := map[string]any{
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
	invalidBytes, err := json.Marshal(invalidInventory)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(inventoryPath, invalidBytes, 0o600); err != nil {
		t.Fatal(err)
	}

	passed, err = run()
	if err != nil {
		t.Fatalf("delivery-invalid refresh returned error instead of diagnostics: %v", err)
	}
	if passed {
		t.Fatal("delivery-invalid refresh reported passed")
	}
	for _, path := range paths {
		raw, readErr := os.ReadFile(path)
		if readErr != nil || string(raw) != canonical[path] {
			t.Fatalf("delivery-invalid refresh replaced canonical %s: err=%v", path, readErr)
		}
	}
	failedSummaryBytes, err := os.ReadFile(failedOutputPath(outPath))
	if err != nil {
		t.Fatal(err)
	}
	if err := schemas.ValidateHealthSpecSweepV1(failedSummaryBytes); err != nil {
		t.Fatalf("failed diagnostic summary schema invalid: %v", err)
	}
	var failedSummary health.SpecSweepDocument
	if err := json.Unmarshal(failedSummaryBytes, &failedSummary); err != nil {
		t.Fatal(err)
	}
	if failedSummary.DashboardAggregate != nil {
		t.Fatalf("delivery-invalid diagnostic exposed dashboard aggregate: %+v", failedSummary.DashboardAggregate)
	}
	if _, err := health.SpecSweepDashboardFigures(failedSummary, time.Now().UTC()); err == nil {
		t.Fatal("delivery-invalid diagnostic exposed valid dashboard figures")
	}
}
