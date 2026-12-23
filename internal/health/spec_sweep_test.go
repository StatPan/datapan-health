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

func TestEvaluateDatasetSpecUniversalRules(t *testing.T) {
	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)

	t.Run("complete fresh spec is healthy", func(t *testing.T) {
		res := EvaluateDatasetSpec(
			DatasetSpecInput{
				ID:              "data_go_kr:100",
				Source:          "data_go_kr",
				UpdateCadence:   "daily",
				Status:          "active",
				OperationsCount: 2,
				LastUpdatedAt:   "2026-12-22",
			},
			DatasetSpecEnrichment{HasEndpointURL: true, HasResponseSchema: true, OperationsCount: 2},
			true,
			DatasetLiveObservation{Present: true, Status: LivenessStatusOperational, HTTPStatus: 200, Reason: "HTTP_200_OK"},
			now,
		)
		if res.Verdict != SpecVerdictHealthy || !res.FreshnessVerified || res.LabelKO != "정상" {
			t.Fatalf("unexpected verdict: %+v", res)
		}
		if len(res.DefectCodes) != 0 || res.PrimaryDefect != nil {
			t.Fatalf("expected zero defects, got %+v", res)
		}
		if res.CadenceHours == nil || *res.CadenceHours != 24 || res.StallThresholdHours == nil || *res.StallThresholdHours != 48 {
			t.Fatalf("unexpected cadence thresholds: %+v", res)
		}
	})

	t.Run("complete spec older than 2x cadence is stalled", func(t *testing.T) {
		res := EvaluateDatasetSpec(
			DatasetSpecInput{
				ID:              "data_go_kr:101",
				Source:          "data_go_kr",
				UpdateCadence:   "daily",
				Status:          "active",
				OperationsCount: 1,
				LastUpdatedAt:   "2026-12-19",
			},
			DatasetSpecEnrichment{HasEndpointURL: true, HasResponseSchema: true, OperationsCount: 1},
			true,
			DatasetLiveObservation{},
			now,
		)
		if res.Verdict != SpecVerdictStalled || res.FreshnessVerified || res.LabelKO != "정체" || res.PrimaryReason != "stalled_beyond_2x_cadence" {
			t.Fatalf("unexpected stalled verdict: %+v", res)
		}
	})

	t.Run("missing cadence stays unverified and never healthy", func(t *testing.T) {
		res := EvaluateDatasetSpec(
			DatasetSpecInput{
				ID:              "data_go_kr:102",
				Source:          "data_go_kr",
				UpdateCadence:   "unobserved",
				Status:          "active",
				OperationsCount: 3,
				LastUpdatedAt:   "2026-12-23",
			},
			DatasetSpecEnrichment{HasEndpointURL: true, HasResponseSchema: false, OperationsCount: 3},
			true,
			DatasetLiveObservation{Present: true, Status: LivenessStatusOperational, Reason: "AUTH_GATE_OK"},
			now,
		)
		if res.Verdict != SpecVerdictUnverified || res.FreshnessVerified || res.LabelKO != "미확인" {
			t.Fatalf("expected unverified, got %+v", res)
		}
		if res.PrimaryDefect == nil || *res.PrimaryDefect != SpecDefectMissingCadence {
			t.Fatalf("expected missing_cadence primary defect, got %+v", res)
		}
		joined := strings.Join(res.DefectCodes, ",")
		for _, want := range []string{SpecDefectMissingCadence, SpecDefectMissingSchema, SpecDefectMissingKey} {
			if !strings.Contains(joined, want) {
				t.Fatalf("expected defect %s in %v", want, res.DefectCodes)
			}
		}
	})

	t.Run("no operations marks no_spec and unverified", func(t *testing.T) {
		res := EvaluateDatasetSpec(
			DatasetSpecInput{
				ID:              "ecos",
				Source:          "ecos",
				UpdateCadence:   "unscheduled",
				Status:          "candidate",
				OperationsCount: 0,
				LastUpdatedAt:   "",
			},
			DatasetSpecEnrichment{},
			false,
			DatasetLiveObservation{},
			now,
		)
		if res.Verdict != SpecVerdictUnverified || res.PrimaryDefect == nil || *res.PrimaryDefect != SpecDefectNoSpec {
			t.Fatalf("expected no_spec unverified, got %+v", res)
		}
	})

	t.Run("liveness spec_broken and degraded emit typed defects", func(t *testing.T) {
		broken := EvaluateDatasetSpec(
			DatasetSpecInput{ID: "data_go_kr:103", Source: "data_go_kr", UpdateCadence: "daily", Status: "active", OperationsCount: 1, LastUpdatedAt: "2026-12-23"},
			DatasetSpecEnrichment{HasEndpointURL: true, HasResponseSchema: true, OperationsCount: 1},
			true,
			DatasetLiveObservation{Present: true, Status: LivenessStatusSpecBroken, HTTPStatus: 404, Reason: "HTTP_404"},
			now,
		)
		if broken.Verdict != SpecVerdictStalled || broken.PrimaryReason != SpecDefectSchemaMismatch {
			t.Fatalf("expected schema_mismatch stalled, got %+v", broken)
		}

		degraded := EvaluateDatasetSpec(
			DatasetSpecInput{ID: "data_go_kr:104", Source: "data_go_kr", UpdateCadence: "daily", Status: "active", OperationsCount: 1, LastUpdatedAt: "2026-12-23"},
			DatasetSpecEnrichment{HasEndpointURL: true, HasResponseSchema: true, OperationsCount: 1},
			true,
			DatasetLiveObservation{Present: true, Status: LivenessStatusDegraded, HTTPStatus: 503, Reason: "HTTP_503"},
			now,
		)
		if degraded.Verdict != SpecVerdictStalled || degraded.PrimaryReason != SpecDefectEndpointUnreachable {
			t.Fatalf("expected endpoint_unreachable stalled, got %+v", degraded)
		}
	})
}

func TestRunSpecSweepAndHTTPHandlers(t *testing.T) {
	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	inv := SpecSweepInventory{
		SchemaVersion:        "datapan.health-coverage-inventory.v1",
		GeneratedAt:          "2026-12-23T02:20:00Z",
		SourceRegistrySHA256: strings.Repeat("a", 64),
		Entries: []DatasetSpecInput{
			{ID: "data_go_kr:1", Source: "data_go_kr", UpdateCadence: "daily", Status: "active", OperationsCount: 1, LastUpdatedAt: "2026-12-23"},
			{ID: "data_go_kr:2", Source: "data_go_kr", UpdateCadence: "daily", Status: "active", OperationsCount: 1, LastUpdatedAt: "2026-12-18"},
			{ID: "data_go_kr:3", Source: "data_go_kr", UpdateCadence: "unobserved", Status: "active", OperationsCount: 2, LastUpdatedAt: "2026-12-23"},
			{ID: "ecos", Source: "ecos", UpdateCadence: "unscheduled", Status: "candidate", OperationsCount: 0, LastUpdatedAt: ""},
		},
	}

	report := RunSpecSweep(inv, nil, map[string]DatasetLiveObservation{}, SpecSweepCanarySummary{Total: 10, Operational: 6, Degraded: 4}, now, 12*time.Millisecond, 2, SpecAutomationManualPending)
	s := report.Summary
	if s.TotalDatasets != 4 || s.VerdictCounts.Healthy != 1 || s.VerdictCounts.Stalled != 1 || s.VerdictCounts.Unverified != 2 {
		t.Fatalf("unexpected verdict counts: %+v", s)
	}
	if s.CoveragePct != 50 || s.UnverifiedPct != 50 || s.UnverifiedCountedAsHealthy {
		t.Fatalf("unexpected coverage summary: %+v", s)
	}
	if len(s.FailedSources) != 1 || s.FailedSources[0] != "ecos" {
		t.Fatalf("unexpected failed sources: %+v", s.FailedSources)
	}

	summaryBytes, err := json.Marshal(s)
	if err != nil {
		t.Fatalf("marshal summary: %v", err)
	}
	if err := schemas.ValidateHealthSpecSweepV1(summaryBytes); err != nil {
		t.Fatalf("summary failed schema validation: %v", err)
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
	req := httptest.NewRequest(http.MethodGet, "/datapan/v1/coverage", nil)
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("/datapan/v1/coverage status = %d, body = %s", rec.Code, rec.Body.String())
	}
	if err := schemas.ValidateHealthSpecSweepV1(rec.Body.Bytes()); err != nil {
		t.Fatalf("HTTP coverage schema invalid: %v", err)
	}
	lower := strings.ToLower(rec.Body.String())
	for _, forbidden := range []string{"password", "service_key", "postgres://", "authorization", "dsn"} {
		if strings.Contains(lower, forbidden) {
			t.Fatalf("forbidden secret marker %q leaked in coverage response", forbidden)
		}
	}

	// GET /datapan/v1/coverage/lookup batch
	lookupReq := httptest.NewRequest(http.MethodGet, "/datapan/v1/coverage/lookup?dataset_ids=data_go_kr:1,3,unknown-id", nil)
	lookupRec := httptest.NewRecorder()
	handler.ServeHTTP(lookupRec, lookupReq)
	if lookupRec.Code != http.StatusOK {
		t.Fatalf("/datapan/v1/coverage/lookup status = %d, body = %s", lookupRec.Code, lookupRec.Body.String())
	}
	if err := schemas.ValidateHealthCoverageLookupV1(lookupRec.Body.Bytes()); err != nil {
		t.Fatalf("HTTP lookup schema invalid: %v", err)
	}
	var lookupDoc CoverageLookupDocument
	if err := json.Unmarshal(lookupRec.Body.Bytes(), &lookupDoc); err != nil {
		t.Fatalf("unmarshal lookup: %v", err)
	}
	if len(lookupDoc.Results) != 3 {
		t.Fatalf("expected 3 results, got %d", len(lookupDoc.Results))
	}
	if lookupDoc.Results[0].Verdict != SpecVerdictHealthy {
		t.Fatalf("expected data_go_kr:1 healthy, got %+v", lookupDoc.Results[0])
	}
	if lookupDoc.Results[1].Verdict != SpecVerdictUnverified || lookupDoc.Results[1].FreshnessVerified {
		t.Fatalf("expected 3 (data_go_kr:3) unverified, got %+v", lookupDoc.Results[1])
	}
	if lookupDoc.Results[2].Verdict != SpecVerdictUnverified || lookupDoc.Results[2].PrimaryReason != SpecDefectNoSpec {
		t.Fatalf("expected unknown-id fail-closed unverified/no_spec, got %+v", lookupDoc.Results[2])
	}

	// Invalid lookup query returns 400
	badReq := httptest.NewRequest(http.MethodGet, "/datapan/v1/coverage/lookup?dataset_id=a&dataset_ids=b", nil)
	badRec := httptest.NewRecorder()
	handler.ServeHTTP(badRec, badReq)
	if badRec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 on conflicting params, got %d", badRec.Code)
	}

	// Default unavailable summary when source is nil stays fail-closed
	emptyHandler, _ := NewPublicStatusHandler(staticStatusSource{}, []string{"https://status.statpan.com"})
	emptyRec := httptest.NewRecorder()
	emptyHandler.ServeHTTP(emptyRec, httptest.NewRequest(http.MethodGet, "/datapan/v1/coverage", nil))
	if emptyRec.Code != http.StatusOK {
		t.Fatalf("expected 200 fail-closed coverage summary, got %d", emptyRec.Code)
	}
	if err := schemas.ValidateHealthSpecSweepV1(emptyRec.Body.Bytes()); err != nil {
		t.Fatalf("default unavailable summary failed schema validation: %v", err)
	}
}

type staticStatusSource struct{}

func (staticStatusSource) Snapshot(context.Context) (PublicStatusDocument, error) {
	return PublicStatusDocument{}, nil
}
