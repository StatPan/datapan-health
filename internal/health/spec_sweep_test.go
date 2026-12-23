package health

import (
	"context"
	"encoding/json"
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

func TestEvaluateDatasetSpecDirectVerdicts(t *testing.T) {
	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)

	t.Run("declared cadence fresh is healthy", func(t *testing.T) {
		res := EvaluateDatasetSpec(
			DatasetSpecInput{ID: "data_go_kr:100", Source: "data_go_kr", UpdateCadence: "daily", Status: "active", OperationsCount: 2, LastUpdatedAt: "2026-12-22"},
			DatasetSpecEnrichment{HasEndpointURL: true, HasResponseSchema: true, OperationsCount: 2},
			true,
			DatasetLiveObservation{Present: true, Status: LivenessStatusOperational, HTTPStatus: 200, Reason: "HTTP_200_OK"},
			now,
		)
		if res.Verdict != SpecVerdictHealthy || !res.FreshnessVerified || res.LabelKO != "정상" || res.CadenceSource != CadenceSourceDeclared {
			t.Fatalf("unexpected verdict: %+v", res)
		}
		if res.MissingCause != nil || len(res.DefectCodes) != 0 {
			t.Fatalf("expected clean healthy verdict, got %+v", res)
		}
	})

	t.Run("declared cadence older than 2x is stalled", func(t *testing.T) {
		res := EvaluateDatasetSpec(
			DatasetSpecInput{ID: "data_go_kr:101", Source: "data_go_kr", UpdateCadence: "daily", Status: "active", OperationsCount: 1, LastUpdatedAt: "2026-12-19"},
			DatasetSpecEnrichment{HasEndpointURL: true, HasResponseSchema: true, OperationsCount: 1},
			true,
			DatasetLiveObservation{},
			now,
		)
		if res.Verdict != SpecVerdictStalled || res.LabelKO != "정체" || res.PrimaryReason != "stalled_beyond_threshold" {
			t.Fatalf("unexpected stalled verdict: %+v", res)
		}
	})

	t.Run("missing cadence still judges directly via 365d fallback", func(t *testing.T) {
		fresh := EvaluateDatasetSpec(
			DatasetSpecInput{ID: "data_go_kr:102", Source: "data_go_kr", UpdateCadence: "unobserved", Status: "active", OperationsCount: 3, LastUpdatedAt: "2026-06-01"},
			DatasetSpecEnrichment{HasEndpointURL: true, HasResponseSchema: false, OperationsCount: 3},
			true,
			DatasetLiveObservation{Present: true, Status: LivenessStatusOperational, Reason: "AUTH_GATE_OK"},
			now,
		)
		if fresh.Verdict != SpecVerdictHealthy || fresh.LabelKO != "정상" || fresh.CadenceSource != CadenceSourceDefaultFallback {
			t.Fatalf("expected healthy via 365d fallback, got %+v", fresh)
		}

		stale := EvaluateDatasetSpec(
			DatasetSpecInput{ID: "data_go_kr:103", Source: "data_go_kr", UpdateCadence: "unobserved", Status: "active", OperationsCount: 3, LastUpdatedAt: "2025-01-01"},
			DatasetSpecEnrichment{HasEndpointURL: true, HasResponseSchema: true, OperationsCount: 3},
			true,
			DatasetLiveObservation{},
			now,
		)
		if stale.Verdict != SpecVerdictStalled || stale.LabelKO != "정체" || stale.CadenceSource != CadenceSourceDefaultFallback {
			t.Fatalf("expected stalled via 365d fallback, got %+v", stale)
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
		if cand.Verdict != SpecVerdictMissingValue || cand.LabelKO != "값 없음" || cand.MissingCause == nil || *cand.MissingCause != MissingCauseSourceCandidateNoMetadata {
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

		noDate := EvaluateDatasetSpec(
			DatasetSpecInput{ID: "data_go_kr:105", Source: "data_go_kr", UpdateCadence: "daily", Status: "active", OperationsCount: 1, LastUpdatedAt: ""},
			DatasetSpecEnrichment{},
			false,
			DatasetLiveObservation{},
			now,
		)
		if noDate.Verdict != SpecVerdictMissingValue || noDate.MissingCause == nil || *noDate.MissingCause != MissingCauseMissingUpdatedAt {
			t.Fatalf("expected missing_updated_at, got %+v", noDate)
		}
	})

	t.Run("deleted and live failures judge stalled immediately", func(t *testing.T) {
		del := EvaluateDatasetSpec(
			DatasetSpecInput{ID: "data_go_kr:106", Source: "data_go_kr", UpdateCadence: "daily", Status: "deleted", OperationsCount: 1, LastUpdatedAt: "2026-12-23"},
			DatasetSpecEnrichment{},
			false,
			DatasetLiveObservation{},
			now,
		)
		if del.Verdict != SpecVerdictStalled || del.PrimaryReason != SpecDefectSourceDeleted {
			t.Fatalf("expected source_deleted stalled, got %+v", del)
		}

		broken := EvaluateDatasetSpec(
			DatasetSpecInput{ID: "data_go_kr:107", Source: "data_go_kr", UpdateCadence: "daily", Status: "active", OperationsCount: 1, LastUpdatedAt: "2026-12-23"},
			DatasetSpecEnrichment{},
			false,
			DatasetLiveObservation{Present: true, Status: LivenessStatusSpecBroken, HTTPStatus: 404, Reason: "HTTP_404"},
			now,
		)
		if broken.Verdict != SpecVerdictStalled || broken.PrimaryReason != SpecDefectSchemaMismatch {
			t.Fatalf("expected schema_mismatch stalled, got %+v", broken)
		}

		degraded := EvaluateDatasetSpec(
			DatasetSpecInput{ID: "data_go_kr:108", Source: "data_go_kr", UpdateCadence: "daily", Status: "active", OperationsCount: 1, LastUpdatedAt: "2026-12-23"},
			DatasetSpecEnrichment{},
			false,
			DatasetLiveObservation{Present: true, Status: LivenessStatusDegraded, HTTPStatus: 503, Reason: "HTTP_503"},
			now,
		)
		if degraded.Verdict != SpecVerdictStalled || degraded.PrimaryReason != SpecDefectEndpointUnreachable {
			t.Fatalf("expected endpoint_unreachable stalled, got %+v", degraded)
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

func TestRunSpecSweepExceptionQueueAndHTTPHandlers(t *testing.T) {
	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	inv := SpecSweepInventory{
		SchemaVersion:        "datapan.health-coverage-inventory.v1",
		GeneratedAt:          "2026-12-23T02:20:00Z",
		SourceRegistrySHA256: strings.Repeat("a", 64),
		Entries: []DatasetSpecInput{
			{ID: "data_go_kr:1", Source: "data_go_kr", UpdateCadence: "unobserved", Status: "active", OperationsCount: 1, LastUpdatedAt: "2026-10-01"},
			{ID: "data_go_kr:2", Source: "data_go_kr", UpdateCadence: "unobserved", Status: "active", OperationsCount: 1, LastUpdatedAt: "2024-01-01"},
			{ID: "data_go_kr:3", Source: "data_go_kr", UpdateCadence: "unobserved", Status: "active", OperationsCount: 0, LastUpdatedAt: "2026-10-01"},
			{ID: "ecos", Source: "ecos", UpdateCadence: "unscheduled", Status: "candidate", OperationsCount: 0, LastUpdatedAt: ""},
		},
	}
	transportExc := []ExceptionQueueItem{
		{
			ID:              "gateway:liveness:pagination-query",
			ExceptionType:   ExceptionTypeGatewayQueryRejected,
			Target:          "https://status.statpan.com/datapan/v1/liveness",
			Cause:           "HTTP 400",
			Input:           map[string]any{"url": "https://status.statpan.com/datapan/v1/liveness?limit=500&offset=0"},
			ReproduceCmd:    "curl -i -sS https://status.statpan.com/datapan/v1/liveness?limit=500&offset=0",
			LastResponseRaw: `{"message":"invalid query"}`,
			RetryAttempts:   1,
			RetryIntervalMS: 500,
			Owner:           ExceptionQueueOwner,
		},
	}
	canaryDetails := []CanaryLiveStatus{
		{OperationID: "dpr-op-00000004", ObservationState: "current", Availability: "degraded", IncidentState: "confirmed", RawJSON: `{"operation_id":"dpr-op-00000004"}`},
	}

	report := RunSpecSweep(
		inv, nil, map[string]DatasetLiveObservation{},
		SpecSweepCanarySummary{Total: 1, Degraded: 1},
		canaryDetails, transportExc,
		RetryPolicy{MaxRetries: 3, RetryIntervalMS: 500},
		now, 12*time.Millisecond, 3, SpecAutomationManualPending,
	)

	s := report.Summary
	if s.TotalDatasets != 4 || s.VerdictCounts.Healthy != 1 || s.VerdictCounts.Stalled != 1 || s.VerdictCounts.MissingValue != 2 {
		t.Fatalf("unexpected verdict counts: %+v", s)
	}
	if s.MissingValueCauses.NoOperationSpec != 1 || s.MissingValueCauses.SourceCandidateNoMetadata != 1 {
		t.Fatalf("unexpected missing causes: %+v", s.MissingValueCauses)
	}
	if s.ExceptionQueueSummary.Total != 3 || s.ExceptionQueueSummary.Owner != "product-main" {
		t.Fatalf("unexpected exception queue summary: %+v", s.ExceptionQueueSummary)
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

	// GET /datapan/v1/coverage
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/datapan/v1/coverage", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/datapan/v1/coverage status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if err := schemas.ValidateHealthSpecSweepV1(rec.Body.Bytes()); err != nil {
		t.Fatalf("HTTP coverage schema invalid: %v", err)
	}

	// GET /datapan/v1/coverage/lookup
	lookupRec := httptest.NewRecorder()
	handler.ServeHTTP(lookupRec, httptest.NewRequest(http.MethodGet, "/datapan/v1/coverage/lookup?dataset_ids=data_go_kr:1,3,unknown-id", nil))
	if lookupRec.Code != http.StatusOK {
		t.Fatalf("/datapan/v1/coverage/lookup status = %d, body = %s", lookupRec.Code, lookupRec.Body.String())
	}
	if err := schemas.ValidateHealthCoverageLookupV1(lookupRec.Body.Bytes()); err != nil {
		t.Fatalf("HTTP lookup schema invalid: %v", err)
	}
	bodyLower := strings.ToLower(lookupRec.Body.String())
	if strings.Contains(bodyLower, "unverified") || strings.Contains(lookupRec.Body.String(), "미확인") {
		t.Fatalf("lookup leaked forbidden label: %s", lookupRec.Body.String())
	}

	var lookupDoc CoverageLookupDocument
	if err := json.Unmarshal(lookupRec.Body.Bytes(), &lookupDoc); err != nil {
		t.Fatalf("unmarshal lookup: %v", err)
	}
	if lookupDoc.Results[0].Verdict != SpecVerdictHealthy || lookupDoc.Results[1].Verdict != SpecVerdictMissingValue || lookupDoc.Results[2].Verdict != SpecVerdictMissingValue {
		t.Fatalf("unexpected lookup verdicts: %+v", lookupDoc.Results)
	}

	// Default unavailable summary stays schema-valid with sweep_not_loaded cause
	emptyHandler, _ := NewPublicStatusHandler(staticStatusSource{}, []string{"https://status.statpan.com"})
	emptyRec := httptest.NewRecorder()
	emptyHandler.ServeHTTP(emptyRec, httptest.NewRequest(http.MethodGet, "/datapan/v1/coverage", nil))
	if emptyRec.Code != http.StatusOK {
		t.Fatalf("expected 200 coverage summary, got %d", emptyRec.Code)
	}
	if err := schemas.ValidateHealthSpecSweepV1(emptyRec.Body.Bytes()); err != nil {
		t.Fatalf("default unavailable summary failed schema validation: %v", err)
	}
}

type staticStatusSource struct{}

func (staticStatusSource) Snapshot(context.Context) (PublicStatusDocument, error) {
	return PublicStatusDocument{}, nil
}
