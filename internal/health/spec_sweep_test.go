package health

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/StatPan/datapan-health/schemas"
)

func TestParseUpdateCadence(t *testing.T) {
	cases := []struct {
		raw  string
		want time.Duration
		ok   bool
	}{
		{"hourly", time.Hour, true},
		{"매시간", time.Hour, true},
		{"6h", 6 * time.Hour, true},
		{"daily", 24 * time.Hour, true},
		{"일간", 24 * time.Hour, true},
		{"weekly", 7 * 24 * time.Hour, true},
		{"주간", 7 * 24 * time.Hour, true},
		{"monthly", 31 * 24 * time.Hour, true},
		{"월간", 31 * 24 * time.Hour, true},
		{"quarterly", 92 * 24 * time.Hour, true},
		{"분기", 92 * 24 * time.Hour, true},
		{"semi_annual", 183 * 24 * time.Hour, true},
		{"yearly", 366 * 24 * time.Hour, true},
		{"연간", 366 * 24 * time.Hour, true},
		{"12h", 12 * time.Hour, true},
		{"14d", 14 * 24 * time.Hour, true},
		{"unobserved", 0, false},
		{"unscheduled", 0, false},
		{"irregular", 0, false},
		{"수시", 0, false},
		{"", 0, false},
	}
	for _, tc := range cases {
		got, ok := ParseUpdateCadence(tc.raw)
		if ok != tc.ok || got != tc.want {
			t.Fatalf("ParseUpdateCadence(%q) = (%v, %v), want (%v, %v)", tc.raw, got, ok, tc.want, tc.ok)
		}
	}
}

func TestClassifyReprobeResponse(t *testing.T) {
	if got := ClassifyReprobeResponse(200, `<errMsg>SERVICE_KEY_IS_NOT_REGISTERED_ERROR</errMsg>`, nil, true); got != ReprobeClassKeyRequired {
		t.Fatalf("expected key_required for service key error, got %s", got)
	}
	if got := ClassifyReprobeResponse(401, `unauthorized`, nil, true); got != ReprobeClassKeyRequired {
		t.Fatalf("expected key_required for 401, got %s", got)
	}
	if got := ClassifyReprobeResponse(403, `Access Denied - Cloudflare`, nil, true); got != ReprobeClassProbeBlocked {
		t.Fatalf("expected probe_blocked for WAF 403, got %s", got)
	}
	if got := ClassifyReprobeResponse(200, `{"ok":true}`, nil, true); got != ReprobeClassProbeBlocked {
		t.Fatalf("expected probe_blocked when re-probe succeeds after prior degraded, got %s", got)
	}
	if got := ClassifyReprobeResponse(500, `internal error`, nil, true); got != ReprobeClassNoResponse {
		t.Fatalf("expected no_response for 500, got %s", got)
	}
	if got := ClassifyReprobeResponse(0, "", errors.New("timeout"), true); got != ReprobeClassNoResponse {
		t.Fatalf("expected no_response for transport error, got %s", got)
	}
}

func TestEvaluateDatasetSpecDirectVerdictsAndReprobeSplit(t *testing.T) {
	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)

	t.Run("key_required is not treated as failure", func(t *testing.T) {
		res := EvaluateDatasetSpec(
			DatasetSpecInput{ID: "data_go_kr:200", Source: "data_go_kr", UpdateCadence: "unobserved", Status: "active", OperationsCount: 1, LastUpdatedAt: "2026-08-01"},
			DatasetSpecEnrichment{},
			false,
			DatasetLiveObservation{Present: true, Status: LivenessStatusDegraded, ReprobeAttempted: true, ReprobeClass: ReprobeClassKeyRequired},
			now,
		)
		if res.Verdict != SpecVerdictHealthy || res.ReprobeClass != ReprobeClassKeyRequired || res.PrimaryReason != "key_required_fresh_within_threshold" {
			t.Fatalf("expected healthy key_required, got %+v", res)
		}
	})

	t.Run("probe_blocked is not treated as no_response failure", func(t *testing.T) {
		res := EvaluateDatasetSpec(
			DatasetSpecInput{ID: "data_go_kr:201", Source: "data_go_kr", UpdateCadence: "unobserved", Status: "active", OperationsCount: 1, LastUpdatedAt: "2026-08-01"},
			DatasetSpecEnrichment{},
			false,
			DatasetLiveObservation{Present: true, Status: LivenessStatusDegraded, ReprobeAttempted: true, ReprobeClass: ReprobeClassProbeBlocked},
			now,
		)
		if res.Verdict != SpecVerdictHealthy || res.ReprobeClass != ReprobeClassProbeBlocked {
			t.Fatalf("expected healthy probe_blocked, got %+v", res)
		}
	})

	t.Run("no_response is stalled", func(t *testing.T) {
		res := EvaluateDatasetSpec(
			DatasetSpecInput{ID: "data_go_kr:202", Source: "data_go_kr", UpdateCadence: "daily", Status: "active", OperationsCount: 1, LastUpdatedAt: "2026-12-23"},
			DatasetSpecEnrichment{},
			false,
			DatasetLiveObservation{Present: true, Status: LivenessStatusDegraded, ReprobeAttempted: true, ReprobeClass: ReprobeClassNoResponse},
			now,
		)
		if res.Verdict != SpecVerdictStalled || res.PrimaryReason != ReprobeClassNoResponse {
			t.Fatalf("expected stalled no_response, got %+v", res)
		}
	})

	t.Run("missing values record explicit root causes", func(t *testing.T) {
		cand := EvaluateDatasetSpec(
			DatasetSpecInput{ID: "ecos", Source: "ecos", UpdateCadence: "unscheduled", Status: "candidate", OperationsCount: 0, LastUpdatedAt: ""},
			DatasetSpecEnrichment{},
			false,
			DatasetLiveObservation{},
			now,
		)
		if cand.Verdict != SpecVerdictMissingValue || cand.MissingCause == nil || *cand.MissingCause != MissingCauseSourceCandidateNoMetadata {
			t.Fatalf("expected source_candidate_no_metadata, got %+v", cand)
		}

		noOps := EvaluateDatasetSpec(
			DatasetSpecInput{ID: "data_go_kr:104", Source: "data_go_kr", UpdateCadence: "unobserved", Status: "active", OperationsCount: 0, LastUpdatedAt: "2026-10-01"},
			DatasetSpecEnrichment{},
			false,
			DatasetLiveObservation{},
			now,
		)
		if noOps.Verdict != SpecVerdictMissingValue || noOps.MissingCause == nil || *noOps.MissingCause != MissingCauseNoOperationSpec {
			t.Fatalf("expected no_operation_spec, got %+v", noOps)
		}
	})
}

func TestRedactExceptionRaw(t *testing.T) {
	raw := "Authorization: Bearer secret-token-123&serviceKey=abcdef&api_key=xyz"
	out := RedactExceptionRaw(raw)
	if strings.Contains(out, "secret-token-123") || strings.Contains(out, "abcdef") || strings.Contains(out, "xyz") {
		t.Fatalf("secret leaked in redacted payload: %s", out)
	}
}

func TestRunSpecSweepTriageBaselineAndHTTPHandlers(t *testing.T) {
	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	inv := SpecSweepInventory{
		SchemaVersion:        "datapan.health-coverage-inventory.v1",
		GeneratedAt:          "2026-12-23T02:20:00Z",
		SourceRegistrySHA256: strings.Repeat("a", 64),
		Entries: []DatasetSpecInput{
			{ID: "data_go_kr:1", Source: "data_go_kr", UpdateCadence: "daily", Status: "active", OperationsCount: 1, LastUpdatedAt: "2026-12-23"},
			{ID: "data_go_kr:2", Source: "data_go_kr", UpdateCadence: "unobserved", Status: "active", OperationsCount: 1, LastUpdatedAt: "2026-08-01"},
			{ID: "data_go_kr:3", Source: "data_go_kr", UpdateCadence: "unobserved", Status: "active", OperationsCount: 1, LastUpdatedAt: "2026-08-01"},
			{ID: "data_go_kr:4", Source: "data_go_kr", UpdateCadence: "unobserved", Status: "deleted", OperationsCount: 1, LastUpdatedAt: "2024-01-01"},
			{ID: "ecos", Source: "ecos", UpdateCadence: "unscheduled", Status: "candidate", OperationsCount: 0, LastUpdatedAt: ""},
		},
	}
	liveness := map[string]DatasetLiveObservation{
		"data_go_kr:2": {Present: true, Status: LivenessStatusDegraded, ReprobeAttempted: true, ReprobeClass: ReprobeClassKeyRequired},
		"data_go_kr:3": {Present: true, Status: LivenessStatusDegraded, ReprobeAttempted: true, ReprobeClass: ReprobeClassNoResponse},
	}
	transportExc := []ExceptionQueueItem{
		{
			ID:              "route:liveness:pagination-query",
			ExceptionType:   ExceptionTypeRouteConstraint,
			Target:          "https://status.statpan.com/datapan/v1/liveness",
			Cause:           "edge blocks query string",
			Input:           map[string]any{"http_status": 400},
			ReproduceCmd:    "curl -i -sS https://status.statpan.com/datapan/v1/liveness?limit=500&offset=0",
			LastResponseRaw: `{"message":"invalid query"}`,
			RetryAttempts:   1,
			RetryIntervalMS: 500,
			Owner:           PlatformHandoffOwner,
		},
	}
	canaryDetails := []CanaryLiveStatus{
		{OperationID: "dpr-op-00000004", Availability: "degraded", ConsecutiveFailures: 3}, // below threshold 5 -> observe only
		{OperationID: "dpr-op-00000008", Availability: "degraded", ConsecutiveFailures: 6}, // >= threshold 5 -> escalate
	}
	baseline := &SpecSweepBaselineInput{GeneratedAt: "2026-12-23T09:00:00Z", Healthy: 1, Stalled: 3, DeclaredCount: 0}

	report := RunSpecSweep(
		inv, nil, liveness,
		SpecSweepCanarySummary{Total: 2, Degraded: 2},
		canaryDetails, 5, transportExc,
		RetryPolicy{MaxRetries: 3, RetryIntervalMS: 500},
		baseline, now, 12*time.Millisecond, 5, SpecAutomationScheduled,
	)

	s := report.Summary
	if s.ReprobeSummary.KeyRequired != 1 || s.ReprobeSummary.NoResponse != 1 {
		t.Fatalf("unexpected reprobe summary: %+v", s.ReprobeSummary)
	}
	if s.CanarySummary.Escalated != 1 {
		t.Fatalf("expected exactly 1 escalated canary, got %+v", s.CanarySummary)
	}
	if s.ExceptionQueueSummary.ByType.RouteConstraint != 1 || s.ExceptionQueueSummary.ByType.RegistryHandoff != 2 || s.ExceptionQueueSummary.ByType.CanaryEscalated != 1 || s.ExceptionQueueSummary.ByType.NoResponse != 1 {
		t.Fatalf("unexpected triaged queue counts: %+v", s.ExceptionQueueSummary.ByType)
	}
	if s.BaselineComparison == nil || s.BaselineComparison.CurrentDeclaredCadence != 1 {
		t.Fatalf("unexpected baseline comparison: %+v", s.BaselineComparison)
	}
	if s.AutomationStatus != SpecAutomationScheduled {
		t.Fatalf("expected scheduled automation status, got %s", s.AutomationStatus)
	}

	summaryBytes, err := json.Marshal(s)
	if err != nil {
		t.Fatalf("marshal summary: %v", err)
	}
	if err := schemas.ValidateHealthSpecSweepV1(summaryBytes); err != nil {
		t.Fatalf("summary failed schema validation: %v", err)
	}
	if strings.Contains(strings.ToLower(string(summaryBytes)), "unverified") || strings.Contains(string(summaryBytes), "미확인") {
		t.Fatalf("summary leaked forbidden label: %s", string(summaryBytes))
	}

	tmpDir := t.TempDir()
	summaryPath := filepath.Join(tmpDir, "summary.json")
	entriesPath := filepath.Join(tmpDir, "entries.ndjson")
	if err := os.WriteFile(summaryPath, summaryBytes, 0o600); err != nil {
		t.Fatalf("write summary: %v", err)
	}
	var lines []string
	for _, e := range report.Entries {
		b, _ := json.Marshal(e)
		lines = append(lines, string(b))
	}
	if err := os.WriteFile(entriesPath, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatalf("write entries: %v", err)
	}

	handler, err := NewPublicStatusHandler(staticStatusSource{}, []string{"https://status.statpan.com"})
	if err != nil {
		t.Fatalf("NewPublicStatusHandler: %v", err)
	}
	handler.WithSpecSweepSource(NewFileSpecSweepSource(summaryPath, entriesPath))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/datapan/v1/coverage", nil))
	if rec.Code != http.StatusOK || schemas.ValidateHealthSpecSweepV1(rec.Body.Bytes()) != nil {
		t.Fatalf("/datapan/v1/coverage failed: %d %s", rec.Code, rec.Body.String())
	}

	lookupRec := httptest.NewRecorder()
	handler.ServeHTTP(lookupRec, httptest.NewRequest(http.MethodGet, "/datapan/v1/coverage/lookup?dataset_ids=data_go_kr:2,3,unknown-id", nil))
	if lookupRec.Code != http.StatusOK || schemas.ValidateHealthCoverageLookupV1(lookupRec.Body.Bytes()) != nil {
		t.Fatalf("/datapan/v1/coverage/lookup failed: %d %s", lookupRec.Code, lookupRec.Body.String())
	}

	emptyHandler, _ := NewPublicStatusHandler(staticStatusSource{}, []string{"https://status.statpan.com"})
	emptyRec := httptest.NewRecorder()
	emptyHandler.ServeHTTP(emptyRec, httptest.NewRequest(http.MethodGet, "/datapan/v1/coverage", nil))
	if emptyRec.Code != http.StatusOK || schemas.ValidateHealthSpecSweepV1(emptyRec.Body.Bytes()) != nil {
		t.Fatalf("default unavailable summary failed: %d %s", emptyRec.Code, emptyRec.Body.String())
	}
}

type staticStatusSource struct{}

func (staticStatusSource) Snapshot(context.Context) (PublicStatusDocument, error) {
	return PublicStatusDocument{}, nil
}
