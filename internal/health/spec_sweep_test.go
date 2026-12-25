package health

import (
	"context"
	"encoding/json"
	"errors"
	"math"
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
		{"추정:실시간", time.Hour, true},
		{"추정:수시", 0, false},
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

func TestValidateEndpointURL(t *testing.T) {
	if reason, ok := ValidateEndpointURL("https://apis.data.go.kr/foo/bar"); !ok || reason != "" {
		t.Fatalf("expected valid URL, got ok=%v reason=%s", ok, reason)
	}
	if _, ok := ValidateEndpointURL("https://apis.data.go.kr/foo bar"); ok {
		t.Fatal("expected whitespace URL to fail")
	}
	if _, ok := ValidateEndpointURL("ftp://apis.data.go.kr/foo"); ok {
		t.Fatal("expected non-http scheme to fail")
	}
	if _, ok := ValidateEndpointURL("https://apis.data.go.kr:99999/foo"); ok {
		t.Fatal("expected invalid port to fail")
	}
	if _, ok := ValidateEndpointURL(""); ok {
		t.Fatal("expected empty URL to fail")
	}
}

// TestReprobeMisclassificationRegression locks all 20+ real misclassified cases
// reported from the 2026-12-23 exception queue audit so none can regress to
// `probe_blocked` without explicit WAF/access-denied evidence.
func TestReprobeMisclassificationRegression(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   string
		err    error
		want   string
	}{
		// 12x HTTP 200 + business error code 99
		{"json code 99", 200, `{"header":{"resultCode":"99","resultMsg":"Common Error"}}`, nil, ReprobeClassBusinessError},
		{"xml code 99", 200, `<?xml version="1.0"?><rfcOpenApi><header><resultCode>99</resultCode><resultMsg /></header></rfcOpenApi>`, nil, ReprobeClassBusinessError},
		// 5x HTTP 200 + required parameter error
		{"xml code 10", 200, `<response><header><resultCode>10</resultCode><resultMsg>INVALID REQUEST PARAMETER ERROR.</resultMsg></header></response>`, nil, ReprobeClassRequestBuildDefect},
		{"tbAllSumperfuel code 10", 200, `<tbAllSumperfuel5mResponse><header><resultCode>10</resultCode><resultMsg>INVALID REQUEST PARAMETER ERROR.</resultMsg></header></tbAllSumperfuel5mResponse>`, nil, ReprobeClassRequestBuildDefect},
		// 3x general HTTP 400 (no WAF evidence)
		{"http 400 html", 400, `<!DOCTYPE html><html><head><title>400 Bad Request</title></head></html>`, nil, ReprobeClassRequestBuildDefect},
		{"http 400 plain", 400, `bad request`, nil, ReprobeClassRequestBuildDefect},
		// HTML webpage on HTTP 200
		{"http 200 html webpage", 200, `<!DOCTYPE html><html lang="ko"><head><title>국립농산물품질관리원 국가공유자원 활용</title></head></html>`, nil, ReprobeClassEndpointHTMLRedirect},
		// Missing endpoint path on HTTP 404
		{"http 404", 404, ``, nil, ReprobeClassSchemaMismatch},
		// Auth-key missing (NOT failure)
		{"service key error", 200, `<errMsg>SERVICE_KEY_IS_NOT_REGISTERED_ERROR</errMsg>`, nil, ReprobeClassKeyRequired},
		{"http 401", 401, `unauthorized`, nil, ReprobeClassKeyRequired},
		// Genuine WAF/access-denied block
		{"cloudflare block", 403, `Access Denied - Cloudflare Ray ID`, nil, ReprobeClassProbeBlocked},
		{"waf 429", 429, `too many requests`, nil, ReprobeClassProbeBlocked},
		// DNS vs transport no_response vs 500
		{"dns lookup failure", 0, ``, errors.New(`dial tcp: lookup openapi.coast.kr: server misbehaving`), ReprobeClassDNSError},
		{"timeout no_response", 0, ``, errors.New(`context deadline exceeded`), ReprobeClassNoResponse},
		{"http 500", 500, `internal server error`, nil, ReprobeClassNoResponse},
		// Clean HTTP 200 API response
		{"clean json ok", 200, `{"response":{"header":{"resultCode":"00","resultMsg":"NORMAL SERVICE."}}}`, nil, ReprobeClassNone},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := ClassifyReprobeResponse(tc.status, tc.body, tc.err)
			if got != tc.want {
				t.Fatalf("ClassifyReprobeResponse(%d, ...) = %q, want %q", tc.status, got, tc.want)
			}
		})
	}
}

func TestRunSpecSweepProviderGroupingMetricsAndBasis(t *testing.T) {
	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	inv := SpecSweepInventory{
		SchemaVersion:        "datapan.health-coverage-inventory.v1",
		GeneratedAt:          "2026-12-23T02:20:00Z",
		SourceRegistrySHA256: strings.Repeat("a", 64),
		Provenance: SpecSweepProvenance{
			InventoryCommitSHA:   strings.Repeat("c", 40),
			InventoryGeneratedAt: "2026-12-23T02:20:00Z",
			InventoryFilePath:    "data/health-coverage-inventory.json",
			InventoryFileSHA256:  strings.Repeat("d", 64),
		},
		Entries: []DatasetSpecInput{
			{ID: "data_go_kr:1", Source: "data_go_kr", Organization: "의령군", UpdateCadence: "unobserved", Status: "active", OperationsCount: 1, LastUpdatedAt: "2026-10-01"},
			{ID: "data_go_kr:2", Source: "data_go_kr", Organization: "의령군", UpdateCadence: "unobserved", Status: "active", OperationsCount: 1, LastUpdatedAt: "2026-10-01"},
			{ID: "data_go_kr:3", Source: "data_go_kr", Organization: "거제시", UpdateCadence: "unobserved", Status: "active", OperationsCount: 1, LastUpdatedAt: "2026-10-01"},
			{ID: "data_go_kr:4", Source: "data_go_kr", Organization: "테스트", UpdateCadence: "daily", Status: "active", OperationsCount: 1, LastUpdatedAt: "2026-12-19"},
			{ID: "data_go_kr:5", Source: "data_go_kr", Organization: "테스트", UpdateCadence: "unobserved", Status: "deleted", OperationsCount: 1, LastUpdatedAt: "2024-01-01"},
			{ID: "data_go_kr:6", Source: "data_go_kr", Organization: "테스트", UpdateCadence: "unobserved", Status: "active", OperationsCount: 0, LastUpdatedAt: "2026-10-01"},
		},
	}
	liveness := map[string]DatasetLiveObservation{
		"data_go_kr:1": {Present: true, Status: LivenessStatusDegraded, Host: "data.uiryeong.go.kr", Organization: "경상남도 의령군", ReprobeAttempted: true, ReprobeExecuted: true, ReprobeClass: ReprobeClassNoResponse, ReprobeError: "timeout"},
		"data_go_kr:2": {Present: true, Status: LivenessStatusDegraded, Host: "data.uiryeong.go.kr", Organization: "경상남도 의령군", ReprobeAttempted: true, ReprobeExecuted: true, ReprobeClass: ReprobeClassNoResponse, ReprobeError: "timeout"},
		"data_go_kr:3": {Present: true, Status: LivenessStatusDegraded, Host: "data.geoje.go.kr", Organization: "경상남도 거제시", ReprobeAttempted: true, ReprobeExecuted: true, ReprobeClass: ReprobeClassBusinessError, ReprobeStatus: 200, ReprobeRaw: `{"header":{"resultCode":"99"}}`},
	}
	report := RunSpecSweep(
		inv, nil, liveness,
		SpecSweepCanarySummary{Total: 10, Operational: 6, Degraded: 4},
		[]CanaryLiveStatus{{OperationID: "dpr-op-00000004", Availability: "degraded", ConsecutiveFailures: 2}},
		5,
		nil,
		RetryPolicy{MaxRetries: 3, RetryIntervalMS: 500},
		&SpecSweepBaselineInput{GeneratedAt: "2026-12-23T09:00:00Z", Healthy: 1, Stalled: 4, DeclaredCount: 0},
		now, 20*time.Millisecond, 3, SpecAutomationScheduled,
	)

	s := report.Summary
	// Verify stalled_basis sum == verdict_counts.stalled
	basisSum := s.StalledBasis.DeclaredCadence + s.StalledBasis.Fallback365d + s.StalledBasis.ConnectionFailure + s.StalledBasis.SourceDeleted + s.StalledBasis.SchemaMismatch
	if basisSum != s.VerdictCounts.Stalled {
		t.Fatalf("stalled_basis sum %d != stalled %d", basisSum, s.VerdictCounts.Stalled)
	}
	if s.StalledBasis.ConnectionFailure != 2 || s.StalledBasis.DeclaredCadence != 1 || s.StalledBasis.SourceDeleted != 1 {
		t.Fatalf("unexpected stalled_basis: %+v", s.StalledBasis)
	}
	// Verify provider grouping: 2 uiryeong -> 1 provider incident
	if len(s.ProviderIncidents) != 2 || s.ProviderIncidents[0].Host != "data.uiryeong.go.kr" || s.ProviderIncidents[0].AffectedCount != 2 {
		t.Fatalf("unexpected provider_incidents: %+v", s.ProviderIncidents)
	}
	// Verify separated metrics
	if s.Metrics.ActualAvailabilityPct != nil || s.Metrics.ActualAvailabilityStatus != ActualAvailabilityNotComputable {
		t.Fatalf("actual availability must be not_computable: %+v", s.Metrics)
	}
	if s.Provenance.InventoryCommitSHA != strings.Repeat("c", 40) || s.Provenance.InventoryGeneratedAt != "2026-12-23T02:20:00Z" || s.Provenance.InventoryFilePath != "data/health-coverage-inventory.json" || s.Provenance.InventoryFileSHA256 != strings.Repeat("d", 64) || s.Provenance.SweptAt != now.UTC().Format(time.RFC3339) {
		t.Fatalf("unexpected provenance: %+v", s.Provenance)
	}
	if s.ReprobeSummary.ProbeBlocked != 0 || s.ReprobeSummary.BusinessError != 1 || s.ReprobeSummary.NoResponse != 2 {
		t.Fatalf("unexpected reprobe_summary: %+v", s.ReprobeSummary)
	}

	summaryBytes, err := json.Marshal(s)
	if err != nil {
		t.Fatalf("marshal summary: %v", err)
	}
	if err := schemas.ValidateHealthSpecSweepV1(summaryBytes); err != nil {
		t.Fatalf("summary schema invalid: %v", err)
	}
	if strings.Contains(strings.ToLower(string(summaryBytes)), "unverified") || strings.Contains(string(summaryBytes), "미확인") {
		t.Fatalf("forbidden string leaked in summary: %s", string(summaryBytes))
	}

	tmpDir := t.TempDir()
	summaryPath := filepath.Join(tmpDir, "summary.json")
	entriesPath := filepath.Join(tmpDir, "entries.ndjson")
	_ = os.WriteFile(summaryPath, summaryBytes, 0o600)
	var lines []string
	for _, e := range report.Entries {
		b, _ := json.Marshal(e)
		lines = append(lines, string(b))
	}
	_ = os.WriteFile(entriesPath, []byte(strings.Join(lines, "\n")+"\n"), 0o600)

	handler, _ := NewPublicStatusHandler(staticStatusSource{}, []string{"https://status.statpan.com"})
	handler.WithSpecSweepSource(NewFileSpecSweepSource(summaryPath, entriesPath))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/datapan/v1/coverage", nil))
	if rec.Code != http.StatusOK || schemas.ValidateHealthSpecSweepV1(rec.Body.Bytes()) != nil {
		t.Fatalf("/datapan/v1/coverage failed: %d %s", rec.Code, rec.Body.String())
	}

	lookupRec := httptest.NewRecorder()
	handler.ServeHTTP(lookupRec, httptest.NewRequest(http.MethodGet, "/datapan/v1/coverage/lookup?dataset_ids=data_go_kr:1,3,unknown-id", nil))
	if lookupRec.Code != http.StatusOK || schemas.ValidateHealthCoverageLookupV1(lookupRec.Body.Bytes()) != nil {
		t.Fatalf("/datapan/v1/coverage/lookup failed: %d %s", lookupRec.Code, lookupRec.Body.String())
	}
	var lookup CoverageLookupDocument
	if err := json.Unmarshal(lookupRec.Body.Bytes(), &lookup); err != nil {
		t.Fatalf("decode lookup: %v", err)
	}
	lookupByID := map[string]DatasetSweepResult{}
	for _, item := range lookup.Results {
		lookupByID[item.DatasetID] = item
	}
	if got := lookupByID["data_go_kr:1"]; !got.Confirmed || got.EvidenceState != "confirmed" || got.Provisional {
		t.Fatalf("confirmed lookup mislabeled: %+v", got)
	}
	if got := lookupByID["data_go_kr:3"]; got.Confirmed || got.EvidenceState != "provisional" || !got.Provisional {
		t.Fatalf("provisional lookup labeled as confirmed: %+v", got)
	}
	if got := lookupByID["unknown-id"]; got.Confirmed || got.EvidenceState != "missing_value" || got.Verdict != SpecVerdictMissingValue {
		t.Fatalf("missing lookup evidence state wrong: %+v", got)
	}

	emptyHandler, _ := NewPublicStatusHandler(staticStatusSource{}, []string{"https://status.statpan.com"})
	emptyRec := httptest.NewRecorder()
	emptyHandler.ServeHTTP(emptyRec, httptest.NewRequest(http.MethodGet, "/datapan/v1/coverage", nil))
	if emptyRec.Code != http.StatusOK || schemas.ValidateHealthSpecSweepV1(emptyRec.Body.Bytes()) != nil {
		t.Fatalf("default summary failed: %d %s", emptyRec.Code, emptyRec.Body.String())
	}
}

func TestEvaluateSpecSweepGate(t *testing.T) {
	policy := DefaultSpecSweepGatePolicy()
	good := SpecSweepDocument{
		GeneratedAt:               "2026-12-23T09:40:00Z",
		TotalDatasets:             100,
		UnregisteredNotTarget:     0,
		ProvisionalEstimate:       4,
		DirectBlocked:             0,
		GateJudgedPopulation:      96,
		GateConfirmedRatio:        100,
		FullCatalogConfirmedRatio: 96,
		JudgedCount:               96,
		JudgedPct:                 96,
		Metrics: SpecSweepMetrics{
			JudgedRatePct:             96,
			HealthyRatePct:            56,
			StalledRatePct:            40,
			MissingValueRatePct:       0,
			ConfirmedJudgedCount:      96,
			ConfirmedJudgedRatePct:    96,
			ProvisionalJudgedCount:    4,
			ProvisionalJudgedRatePct:  4,
			ConfirmedHealthyCount:     56,
			ConfirmedHealthyRatePct:   56,
			ConfirmedStalledCount:     40,
			ConfirmedStalledRatePct:   40,
			ProvisionalHealthyCount:   4,
			ProvisionalHealthyRatePct: 4,
			ProvisionalStalledCount:   0,
			ProvisionalStalledRatePct: 0,
		},
		ProvisionalBreakdown:  SpecSweepProvisionalBreakdown{Fallback365dHealthy: 4, Reasons: []string{"fallback_365d_healthy"}},
		DirectRecheck:         SpecSweepDirectRecheckSummary{Performed: false, Status: DirectRecheckNotPerformed, NoDirectRecheckReason: DirectRecheckReasonDisabled, MetadataFallbackCount: 4},
		ExceptionQueueSummary: ExceptionQueueSummary{ByType: ExceptionQueueByType{HTTPRetryExhausted: 0}},
		VerdictCounts:         SpecSweepVerdictCounts{Healthy: 56, Stalled: 40, MissingValue: 0, ProvisionalHealthy: 4},
		StalledBasis:          SpecSweepStalledBasis{DeclaredCadence: 5, ConnectionFailure: 35},
		MissingValueCauses:    SpecSweepMissingCauses{},
		CadenceBreakdown:      SpecSweepCadenceBreakdown{Declared: 96, Fallback365d: 4},
		BySource: []SpecSweepSourceSummary{{
			Source: "data_go_kr", Total: 100, Judged: 96, Healthy: 56, Stalled: 40,
			MissingValue: 0, ProvisionalJudged: 4, ProvisionalHealthy: 4, ProvisionalStalled: 0,
			JudgedPct: 96, Failed: false,
		}},
		FailedSources:   []string{},
		CanarySummary:   SpecSweepCanarySummary{Total: 10, Operational: 10, Escalated: 0},
		ReprobeSummary:  SpecSweepReprobeSummary{URLDefect: 0, ProbeBlocked: 0},
		LivenessSummary: SpecSweepLivenessSummary{Joined: 100, Expected: 100, Unjoined: 0, Operational: 100, FetchComplete: true},
		InputCompleteness: &SpecSweepInputCompleteness{
			Status: InputStatusComplete, LivenessRequested: true, LivenessComplete: true,
			LivenessGeneratedAtFirst: "2026-12-23T09:00:00Z", LivenessGeneratedAtLast: "2026-12-23T09:00:00Z", LivenessGeneratedAtConsistent: true,
			DependenciesRequested: true, DependenciesComplete: true,
		},
	}
	if res := EvaluateSpecSweepGate(good, policy); !res.Passed || len(res.FailedChecks) != 0 {
		t.Fatalf("expected gate pass, got %+v", res)
	}

	bad := SpecSweepDocument{
		GeneratedAt:               "2026-12-23T09:40:00Z",
		TotalDatasets:             100,
		UnregisteredNotTarget:     0,
		ProvisionalEstimate:       0,
		DirectBlocked:             0,
		GateJudgedPopulation:      100,
		GateConfirmedRatio:        90,
		FullCatalogConfirmedRatio: 90,
		JudgedCount:               90,
		JudgedPct:                 90,
		Metrics: SpecSweepMetrics{
			JudgedRatePct:             90.0,
			HealthyRatePct:            30,
			StalledRatePct:            60,
			MissingValueRatePct:       10,
			LiveReprobeScopePct:       1,
			ConfirmedJudgedCount:      90,
			ConfirmedJudgedRatePct:    90,
			ProvisionalJudgedCount:    0,
			ProvisionalJudgedRatePct:  0,
			ConfirmedHealthyCount:     30,
			ConfirmedHealthyRatePct:   30,
			ConfirmedStalledCount:     60,
			ConfirmedStalledRatePct:   60,
			ProvisionalHealthyCount:   0,
			ProvisionalHealthyRatePct: 0,
			ProvisionalStalledCount:   0,
			ProvisionalStalledRatePct: 0,
		},
		ProvisionalBreakdown:  SpecSweepProvisionalBreakdown{Reasons: []string{}},
		DirectRecheck:         SpecSweepDirectRecheckSummary{Performed: true, Status: DirectRecheckPerformed},
		ExceptionQueueSummary: ExceptionQueueSummary{Total: 3, ByType: ExceptionQueueByType{HTTPRetryExhausted: 1, CanaryEscalated: 2}},
		CanarySummary:         SpecSweepCanarySummary{Total: 10, Escalated: 2},
		VerdictCounts:         SpecSweepVerdictCounts{Healthy: 30, Stalled: 60, MissingValue: 10},
		StalledBasis:          SpecSweepStalledBasis{ConnectionFailure: 60},
		MissingValueCauses:    SpecSweepMissingCauses{MissingUpdatedAt: 10},
		CadenceBreakdown:      SpecSweepCadenceBreakdown{Declared: 30, None: 70},
		BySource: []SpecSweepSourceSummary{{
			Source: "data_go_kr", Total: 100, Judged: 90, Healthy: 30, Stalled: 60,
			MissingValue: 10, JudgedPct: 90, Failed: false,
		}},
		FailedSources:   []string{},
		ReprobeSummary:  SpecSweepReprobeSummary{Attempted: 1, URLDefect: 2, ProbeBlocked: 1},
		LivenessSummary: SpecSweepLivenessSummary{Joined: 10, Expected: 100, Unjoined: 90, Operational: 10, FetchComplete: true},
		InputCompleteness: &SpecSweepInputCompleteness{
			Status: InputStatusComplete, LivenessRequested: true, LivenessComplete: true,
			LivenessGeneratedAtFirst: "2026-12-23T09:00:00Z", LivenessGeneratedAtLast: "2026-12-23T09:00:00Z", LivenessGeneratedAtConsistent: true,
			DependenciesRequested: true, DependenciesComplete: true,
		},
	}
	res := EvaluateSpecSweepGate(bad, policy)
	if res.Passed || len(res.FailedChecks) != 6 {
		t.Fatalf("expected 6 failed checks, got %+v", res)
	}
}

func consistentGateDoc() SpecSweepDocument {
	return SpecSweepDocument{
		GeneratedAt:               "2026-12-23T09:40:00Z",
		TotalDatasets:             100,
		UnregisteredNotTarget:     0,
		ProvisionalEstimate:       4,
		DirectBlocked:             0,
		GateJudgedPopulation:      96,
		GateConfirmedRatio:        100,
		FullCatalogConfirmedRatio: 96,
		JudgedCount:               96,
		JudgedPct:                 96,
		Metrics: SpecSweepMetrics{
			JudgedRatePct:             96,
			HealthyRatePct:            56,
			StalledRatePct:            40,
			MissingValueRatePct:       0,
			ConfirmedJudgedCount:      96,
			ConfirmedJudgedRatePct:    96,
			ProvisionalJudgedCount:    4,
			ProvisionalJudgedRatePct:  4,
			ConfirmedHealthyCount:     56,
			ConfirmedHealthyRatePct:   56,
			ConfirmedStalledCount:     40,
			ConfirmedStalledRatePct:   40,
			ProvisionalHealthyCount:   4,
			ProvisionalHealthyRatePct: 4,
			ProvisionalStalledCount:   0,
			ProvisionalStalledRatePct: 0,
		},
		ProvisionalBreakdown:  SpecSweepProvisionalBreakdown{Fallback365dHealthy: 4, Reasons: []string{"fallback_365d_healthy"}},
		DirectRecheck:         SpecSweepDirectRecheckSummary{Performed: false, Status: DirectRecheckNotPerformed, NoDirectRecheckReason: DirectRecheckReasonDisabled, MetadataFallbackCount: 4},
		ExceptionQueueSummary: ExceptionQueueSummary{Total: 0, ByType: ExceptionQueueByType{}},
		VerdictCounts:         SpecSweepVerdictCounts{Healthy: 56, Stalled: 40, MissingValue: 0, ProvisionalHealthy: 4},
		StalledBasis:          SpecSweepStalledBasis{DeclaredCadence: 5, ConnectionFailure: 35},
		MissingValueCauses:    SpecSweepMissingCauses{},
		CadenceBreakdown:      SpecSweepCadenceBreakdown{Declared: 96, Fallback365d: 4},
		BySource: []SpecSweepSourceSummary{{
			Source: "data_go_kr", Total: 100, Judged: 96, Healthy: 56, Stalled: 40,
			MissingValue: 0, ProvisionalJudged: 4, ProvisionalHealthy: 4, ProvisionalStalled: 0,
			JudgedPct: 96, Failed: false,
		}},
		FailedSources:   []string{},
		CanarySummary:   SpecSweepCanarySummary{Total: 10, Operational: 10, Escalated: 0},
		ReprobeSummary:  SpecSweepReprobeSummary{URLDefect: 0, ProbeBlocked: 0},
		LivenessSummary: SpecSweepLivenessSummary{Joined: 100, Expected: 100, Unjoined: 0, Operational: 100, FetchComplete: true},
		InputCompleteness: &SpecSweepInputCompleteness{
			Status: InputStatusComplete, LivenessRequested: true, LivenessComplete: true,
			LivenessGeneratedAtFirst: "2026-12-23T09:00:00Z", LivenessGeneratedAtLast: "2026-12-23T09:00:00Z", LivenessGeneratedAtConsistent: true,
			DependenciesRequested: true, DependenciesComplete: true,
		},
	}
}

func TestGateUnroundedThresholdNaNConfirmedOnlyAndReconciliation(t *testing.T) {
	policy := DefaultSpecSweepGatePolicy()
	if res := EvaluateSpecSweepGate(consistentGateDoc(), policy); !res.Passed {
		t.Fatalf("consistent fixture must pass: %+v", res)
	}

	unrounded := consistentGateDoc()
	unrounded.TotalDatasets = 12490
	unrounded.UnregisteredNotTarget = 0
	unrounded.ProvisionalEstimate = 0
	unrounded.DirectBlocked = 0
	unrounded.GateJudgedPopulation = 12490
	unrounded.GateConfirmedRatio = roundPct2(11865, 12490)
	unrounded.FullCatalogConfirmedRatio = roundPct2(11865, 12490)
	unrounded.JudgedCount = 11865
	unrounded.JudgedPct = 95
	unrounded.Metrics = SpecSweepMetrics{
		JudgedRatePct: 95, HealthyRatePct: 95, StalledRatePct: 0, MissingValueRatePct: 5,
		ConfirmedJudgedCount: 11865, ConfirmedJudgedRatePct: 95,
		ProvisionalJudgedCount: 0, ProvisionalJudgedRatePct: 0,
		ConfirmedHealthyCount: 11865, ConfirmedHealthyRatePct: 95,
		ConfirmedStalledCount: 0, ConfirmedStalledRatePct: 0,
		ProvisionalHealthyCount: 0, ProvisionalHealthyRatePct: 0,
		ProvisionalStalledCount: 0, ProvisionalStalledRatePct: 0,
	}
	unrounded.ProvisionalBreakdown = SpecSweepProvisionalBreakdown{Reasons: []string{}}
	unrounded.DirectRecheck = SpecSweepDirectRecheckSummary{Performed: false, Status: DirectRecheckNotPerformed, NoDirectRecheckReason: DirectRecheckReasonDisabled}
	unrounded.VerdictCounts = SpecSweepVerdictCounts{Healthy: 11865, MissingValue: 625}
	unrounded.StalledBasis = SpecSweepStalledBasis{}
	unrounded.MissingValueCauses = SpecSweepMissingCauses{MissingUpdatedAt: 625}
	unrounded.CadenceBreakdown = SpecSweepCadenceBreakdown{Declared: 11865, None: 625}
	unrounded.BySource = []SpecSweepSourceSummary{{
		Source: "data_go_kr", Total: 12490, Judged: 11865, Healthy: 11865,
		MissingValue: 625, JudgedPct: 95, Failed: false,
	}}
	unrounded.LivenessSummary = SpecSweepLivenessSummary{Joined: 12490, Expected: 12490, Unjoined: 0, Operational: 12490, FetchComplete: true}
	res := EvaluateSpecSweepGate(unrounded, policy)
	checks := strings.Join(res.FailedChecks, ";")
	if res.Passed || len(res.FailedChecks) != 1 || !strings.Contains(checks, "gate_confirmed_ratio=11865/12490 (94.9960%) < min=95.00%") {
		t.Fatalf("94.996%% must fail unrounded 95%% threshold (even though it rounds to 95): %+v", res)
	}

	nanPolicy := DefaultSpecSweepGatePolicy()
	nanPolicy.MinJudgedRatePct = math.NaN()
	nanRes := EvaluateSpecSweepGate(consistentGateDoc(), nanPolicy)
	if nanRes.Passed || !strings.Contains(strings.Join(nanRes.FailedChecks, ";"), "policy.min_judged_rate_pct=NaN is not finite") {
		t.Fatalf("NaN threshold not rejected: %+v", nanRes)
	}
	nanMetric := consistentGateDoc()
	nanMetric.Metrics.JudgedRatePct = math.NaN()
	nanMetricRes := EvaluateSpecSweepGate(nanMetric, policy)
	if nanMetricRes.Passed || !strings.Contains(strings.Join(nanMetricRes.FailedChecks, ";"), "metrics.judged_rate_pct=NaN is not finite") {
		t.Fatalf("NaN metric not rejected: %+v", nanMetricRes)
	}

	mixed := consistentGateDoc()
	mixed.JudgedCount = 100
	mixed.JudgedPct = 100
	mixed.Metrics.ConfirmedJudgedCount = 100
	mixed.Metrics.ConfirmedJudgedRatePct = 100
	mixed.Metrics.JudgedRatePct = 100
	mixed.VerdictCounts.Healthy = 60
	mixed.BySource[0].Healthy = 60
	mixed.BySource[0].Judged = 100
	mixed.BySource[0].JudgedPct = 100
	mixedRes := EvaluateSpecSweepGate(mixed, policy)
	mixedChecks := strings.Join(mixedRes.FailedChecks, ";")
	if mixedRes.Passed || !strings.Contains(mixedChecks, "verdict_counts.healthy=60 != metrics.confirmed_healthy_count=56") {
		t.Fatalf("mixing provisional into unqualified healthy not rejected: %+v", mixedRes)
	}

	sourceMismatch := consistentGateDoc()
	sourceMismatch.BySource[0].Healthy = 55
	sourceMismatch.BySource[0].Stalled = 41
	sourceRes := EvaluateSpecSweepGate(sourceMismatch, policy)
	if sourceRes.Passed || !strings.Contains(strings.Join(sourceRes.FailedChecks, ";"), "by_source confirmed/missing/unregistered sums=(55,41,0,0) != verdicts=(56,40,0,0)") {
		t.Fatalf("source breakdown mismatch not rejected: %+v", sourceRes)
	}

	providerMismatch := consistentGateDoc()
	providerMismatch.ExceptionQueueSummary = ExceptionQueueSummary{Total: 2, ByType: ExceptionQueueByType{ProviderNoResponse: 2}}
	providerMismatch.ProviderIncidents = []ProviderIncident{{
		Host: "api.example", Organization: "org", ErrorType: ExceptionTypeProviderNoResponse,
		AffectedCount: 1, SampleDatasetIDs: []string{"data_go_kr:1"},
	}}
	providerRes := EvaluateSpecSweepGate(providerMismatch, policy)
	if providerRes.Passed || !strings.Contains(strings.Join(providerRes.FailedChecks, ";"), "provider_incidents.provider_no_response_affected_sum=1 != exception_queue_summary.by_type=2") {
		t.Fatalf("provider breakdown mismatch not rejected: %+v", providerRes)
	}

	provisionalOnly := consistentGateDoc()
	provisionalOnly.TotalDatasets = 1
	provisionalOnly.UnregisteredNotTarget = 0
	provisionalOnly.ProvisionalEstimate = 1
	provisionalOnly.DirectBlocked = 0
	provisionalOnly.GateJudgedPopulation = 0
	provisionalOnly.GateConfirmedRatio = 0
	provisionalOnly.FullCatalogConfirmedRatio = 0
	provisionalOnly.JudgedCount = 0
	provisionalOnly.JudgedPct = 0
	provisionalOnly.Metrics = SpecSweepMetrics{
		JudgedRatePct: 0, HealthyRatePct: 0, StalledRatePct: 0, MissingValueRatePct: 0,
		ConfirmedJudgedCount: 0, ConfirmedJudgedRatePct: 0,
		ProvisionalJudgedCount: 1, ProvisionalJudgedRatePct: 100,
		ConfirmedHealthyCount: 0, ConfirmedHealthyRatePct: 0,
		ConfirmedStalledCount: 0, ConfirmedStalledRatePct: 0,
		ProvisionalHealthyCount: 1, ProvisionalHealthyRatePct: 100,
		ProvisionalStalledCount: 0, ProvisionalStalledRatePct: 0,
	}
	provisionalOnly.ProvisionalBreakdown = SpecSweepProvisionalBreakdown{
		InferredCadenceHealthy: 1,
		Reasons:                []string{"inferred_cadence_healthy"},
	}
	provisionalOnly.DirectRecheck = SpecSweepDirectRecheckSummary{
		Performed: false, Status: DirectRecheckNotPerformed, NoDirectRecheckReason: DirectRecheckReasonDisabled,
	}
	provisionalOnly.ExceptionQueueSummary = ExceptionQueueSummary{Total: 0, ByType: ExceptionQueueByType{}}
	provisionalOnly.VerdictCounts = SpecSweepVerdictCounts{ProvisionalHealthy: 1}
	provisionalOnly.StalledBasis = SpecSweepStalledBasis{}
	provisionalOnly.MissingValueCauses = SpecSweepMissingCauses{}
	provisionalOnly.CadenceBreakdown = SpecSweepCadenceBreakdown{Inferred: 1}
	provisionalOnly.BySource = []SpecSweepSourceSummary{{
		Source: "data_go_kr", Total: 1, Judged: 0, MissingValue: 0,
		ProvisionalJudged: 1, ProvisionalHealthy: 1, ProvisionalStalled: 0,
		JudgedPct: 0, Failed: false,
	}}
	provisionalOnly.FailedSources = []string{}
	provisionalOnly.CanarySummary = SpecSweepCanarySummary{Total: 1, Operational: 1, Escalated: 0}
	provisionalOnly.ReprobeSummary = SpecSweepReprobeSummary{}
	provisionalOnly.LivenessSummary = SpecSweepLivenessSummary{Joined: 1, Expected: 1, Unjoined: 0, Operational: 1, FetchComplete: true}
	provisionalOnly.InputCompleteness = &SpecSweepInputCompleteness{
		Status: InputStatusComplete, LivenessRequested: true, LivenessComplete: true,
		LivenessGeneratedAtFirst: "2026-12-23T09:00:00Z", LivenessGeneratedAtLast: "2026-12-23T09:00:00Z", LivenessGeneratedAtConsistent: true,
		DependenciesRequested: true, DependenciesComplete: true,
	}
	defaultProvisional := EvaluateSpecSweepGate(provisionalOnly, policy)
	if defaultProvisional.Passed || len(defaultProvisional.FailedChecks) != 1 ||
		!strings.Contains(defaultProvisional.FailedChecks[0], "gate_judged_population=0 <= 0") {
		t.Fatalf("provisional-only fixture must fail with no gate-judged population: %+v", defaultProvisional)
	}
	negativePolicy := policy
	negativePolicy.MinJudgedRatePct = -1
	negativeRes := EvaluateSpecSweepGate(provisionalOnly, negativePolicy)
	if negativeRes.Passed || len(negativeRes.FailedChecks) != 1 ||
		!strings.Contains(strings.Join(negativeRes.FailedChecks, ";"), "policy.min_judged_rate_pct=-1 is outside [0,100]") {
		t.Fatalf("negative minimum bypassed confirmed coverage gate: %+v", negativeRes)
	}
}

func TestRunSpecSweepDistinguishesInferredFallbackProvisional(t *testing.T) {
	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	inv := SpecSweepInventory{
		GeneratedAt: now.Format(time.RFC3339),
		Entries: []DatasetSpecInput{
			{ID: "data_go_kr:1", Source: "data_go_kr", UpdateCadence: "hourly", Status: "active", OperationsCount: 1, LastUpdatedAt: now.Add(-time.Hour).Format(time.RFC3339)},
			{ID: "data_go_kr:2", Source: "data_go_kr", UpdateCadence: "추정:실시간", Status: "active", OperationsCount: 1, LastUpdatedAt: now.Add(-time.Hour).Format(time.RFC3339)},
			{ID: "data_go_kr:3", Source: "data_go_kr", UpdateCadence: "수시", Status: "active", OperationsCount: 1, LastUpdatedAt: now.Add(-time.Hour).Format(time.RFC3339)},
			{ID: "data_go_kr:4", Source: "data_go_kr", UpdateCadence: "추정:실시간", Status: "active", OperationsCount: 1, LastUpdatedAt: now.Add(-10 * 24 * time.Hour).Format(time.RFC3339)},
			{ID: "data_go_kr:5", Source: "data_go_kr", UpdateCadence: "hourly", Status: "active", OperationsCount: 1, LastUpdatedAt: now.Add(-10 * 24 * time.Hour).Format(time.RFC3339)},
		},
	}
	liveness := map[string]DatasetLiveObservation{
		"data_go_kr:1": {Present: true, Status: LivenessStatusOperational},
	}
	report := RunSpecSweep(inv, nil, liveness, SpecSweepCanarySummary{Total: 10, Operational: 10}, nil, 5, nil,
		RetryPolicy{MaxRetries: 3, RetryIntervalMS: 100}, nil, now, time.Millisecond, 1, SpecAutomationScheduled)
	s := report.Summary

	byID := map[string]DatasetSweepResult{}
	for _, item := range report.Entries {
		byID[item.DatasetID] = item
	}
	if byID["data_go_kr:1"].CadenceSource != CadenceSourceDeclared || byID["data_go_kr:1"].Provisional || !byID["data_go_kr:1"].FreshnessVerified {
		t.Fatalf("declared healthy mislabeled: %+v", byID["data_go_kr:1"])
	}
	if byID["data_go_kr:2"].CadenceSource != CadenceSourceInferred || !byID["data_go_kr:2"].Provisional || byID["data_go_kr:2"].FreshnessVerified {
		t.Fatalf("inferred healthy promoted: %+v", byID["data_go_kr:2"])
	}
	if byID["data_go_kr:3"].CadenceSource != CadenceSourceDefaultFallback || !byID["data_go_kr:3"].Provisional || byID["data_go_kr:3"].FreshnessVerified {
		t.Fatalf("fallback healthy promoted: %+v", byID["data_go_kr:3"])
	}
	if byID["data_go_kr:4"].StalledBasis == nil || *byID["data_go_kr:4"].StalledBasis != StalledBasisInferredCadence || !byID["data_go_kr:4"].Provisional {
		t.Fatalf("inferred stall mislabeled: %+v", byID["data_go_kr:4"])
	}
	if byID["data_go_kr:5"].StalledBasis == nil || *byID["data_go_kr:5"].StalledBasis != StalledBasisDeclaredCadence || byID["data_go_kr:5"].Provisional {
		t.Fatalf("declared stall mislabeled: %+v", byID["data_go_kr:5"])
	}

	if s.CadenceBreakdown != (SpecSweepCadenceBreakdown{Declared: 2, Inferred: 2, Fallback365d: 1}) {
		t.Fatalf("unexpected cadence_breakdown: %+v", s.CadenceBreakdown)
	}
	if s.StalledBasis != (SpecSweepStalledBasis{DeclaredCadence: 1}) {
		t.Fatalf("unexpected confirmed stalled_basis: %+v", s.StalledBasis)
	}
	if s.VerdictCounts != (SpecSweepVerdictCounts{Healthy: 1, Stalled: 1, ProvisionalHealthy: 2, ProvisionalStalled: 1}) {
		t.Fatalf("unexpected confirmed/provisional verdict_counts: %+v", s.VerdictCounts)
	}
	m := s.Metrics
	if m.ConfirmedHealthyCount != 1 || m.ConfirmedStalledCount != 1 || m.ProvisionalHealthyCount != 2 || m.ConfirmedJudgedCount != 2 || m.ProvisionalJudgedCount != 3 || m.ProvisionalStalledCount != 1 {
		t.Fatalf("provisional counts not separated: %+v", m)
	}
	if m.ConfirmedHealthyRatePct != 20 || m.ConfirmedStalledRatePct != 20 || m.ProvisionalHealthyRatePct != 40 || m.ConfirmedJudgedRatePct != 40 || m.ProvisionalJudgedRatePct != 60 || m.ProvisionalStalledRatePct != 20 {
		t.Fatalf("provisional rates wrong: %+v", m)
	}
	if s.ProvisionalBreakdown.InferredCadenceHealthy != 1 || s.ProvisionalBreakdown.InferredCadenceStalled != 1 || s.ProvisionalBreakdown.Fallback365dHealthy != 1 {
		t.Fatalf("provisional per-basis counts wrong: %+v", s.ProvisionalBreakdown)
	}
	if len(s.ProvisionalBreakdown.Reasons) != 3 {
		t.Fatalf("provisional reasons missing: %+v", s.ProvisionalBreakdown)
	}
	if s.DirectRecheck.Performed || s.DirectRecheck.Status != DirectRecheckNotPerformed || s.DirectRecheck.NoDirectRecheckReason != DirectRecheckReasonNotRequested || s.DirectRecheck.MetadataFallbackCount != 1 || s.DirectRecheck.MissingAuthorizationCount != 0 {
		t.Fatalf("direct recheck summary wrong: %+v", s.DirectRecheck)
	}
	gate := EvaluateSpecSweepGate(s, DefaultSpecSweepGatePolicy())
	if !gate.Passed || gate.GateJudgedPopulation != 2 || gate.GateConfirmedRatio != 100 || gate.FullCatalogConfirmedRatio != 40 {
		t.Fatalf("provisional estimates must stay out of the gate denominator while full-catalog ratio is reported separately: %+v", gate)
	}
	summaryBytes, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	if err := schemas.ValidateHealthSpecSweepV1(summaryBytes); err != nil {
		t.Fatalf("summary schema invalid: %v", err)
	}
}

func TestNonExecutedReprobeAttemptCannotConfirmConnectionOrSchema(t *testing.T) {
	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	for _, class := range []string{ReprobeClassURLDefect, ReprobeClassNoResponse, ReprobeClassSchemaMismatch} {
		res := EvaluateDatasetSpec(DatasetSpecInput{
			ID: "data_go_kr:1", Source: "data_go_kr", UpdateCadence: "hourly", Status: "active",
			OperationsCount: 1, LastUpdatedAt: now.Add(-time.Hour).Format(time.RFC3339),
		}, DatasetSpecEnrichment{}, false, DatasetLiveObservation{
			Present: true, Status: LivenessStatusDegraded, Host: "api.example",
			ReprobeAttempted: true, ReprobeExecuted: false, ReprobeClass: class,
		}, now)
		if !res.Provisional || res.Confirmed || res.Verdict != SpecVerdictStalled || res.StalledBasis == nil || *res.StalledBasis != StalledBasisDegradedNotReprobe {
			t.Fatalf("non-executed %s attempt became confirmed evidence: %+v", class, res)
		}
		for _, code := range res.DefectCodes {
			if code == SpecDefectEndpointUnreachable || code == SpecDefectSchemaMismatch {
				t.Fatalf("non-executed %s attempt added confirmed defect %q: %+v", class, code, res)
			}
		}
	}
}

func TestDegradedNotReprobedIsDistinctFromConnectionFailure(t *testing.T) {
	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	inv := SpecSweepInventory{Entries: []DatasetSpecInput{
		{ID: "data_go_kr:1", Source: "data_go_kr", UpdateCadence: "hourly", Status: "active", OperationsCount: 1, LastUpdatedAt: now.Add(-time.Hour).Format(time.RFC3339)},
	}}
	liveness := map[string]DatasetLiveObservation{
		"data_go_kr:1": {Present: true, Status: LivenessStatusDegraded, Host: "api.example"},
	}
	report := RunSpecSweep(inv, nil, liveness, SpecSweepCanarySummary{Total: 1, Operational: 1}, nil, 5, nil,
		RetryPolicy{MaxRetries: 3, RetryIntervalMS: 100}, nil, now, time.Millisecond, 1, SpecAutomationScheduled)
	s := report.Summary
	if s.StalledBasis.DegradedNotReprobed != 0 || s.StalledBasis.ConnectionFailure != 0 || s.VerdictCounts.Stalled != 0 || s.VerdictCounts.ProvisionalStalled != 1 {
		t.Fatalf("unreprobed degraded leaked into confirmed basis/verdicts: basis=%+v verdicts=%+v", s.StalledBasis, s.VerdictCounts)
	}
	if s.ReprobeSummary.Attempted != 0 || s.ReprobeSummary.Skipped != 1 {
		t.Fatalf("reprobe skipped not separated: %+v", s.ReprobeSummary)
	}
	entry := report.Entries[0]
	if entry.PrimaryReason != StalledBasisDegradedNotReprobe || entry.ReprobeClass != ReprobeClassNone || !entry.Provisional {
		t.Fatalf("unreprobed degraded reason/class/provisional wrong: %+v", entry)
	}
	if s.Metrics.ConfirmedStalledCount != 0 || s.Metrics.ProvisionalStalledCount != 1 || s.ProvisionalBreakdown.DegradedNotReprobedStalled != 1 {
		t.Fatalf("unreprobed degraded leaked into confirmed stall: metrics=%+v pb=%+v", s.Metrics, s.ProvisionalBreakdown)
	}

	reprobed := DatasetLiveObservation{
		Present: true, Status: LivenessStatusDegraded, Host: "api.example",
		ReprobeAttempted: true, ReprobeExecuted: true, ReprobeClass: ReprobeClassNoResponse, ReprobeStatus: 500,
	}
	report2 := RunSpecSweep(inv, nil, map[string]DatasetLiveObservation{"data_go_kr:1": reprobed},
		SpecSweepCanarySummary{Total: 1, Operational: 1}, nil, 5, nil,
		RetryPolicy{MaxRetries: 3, RetryIntervalMS: 100}, nil, now, time.Millisecond, 1, SpecAutomationScheduled)
	s2 := report2.Summary
	if s2.StalledBasis.ConnectionFailure != 1 || s2.StalledBasis.DegradedNotReprobed != 0 || s2.ReprobeSummary.Attempted != 1 || s2.ReprobeSummary.Skipped != 0 || s2.ReprobeSummary.NoResponse != 1 {
		t.Fatalf("real reprobe not distinguished: basis=%+v reprobe=%+v", s2.StalledBasis, s2.ReprobeSummary)
	}
}

func TestIncompleteInputsFailClosed(t *testing.T) {
	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	inv := SpecSweepInventory{Entries: []DatasetSpecInput{
		{ID: "data_go_kr:1", Source: "data_go_kr", UpdateCadence: "hourly", Status: "active", OperationsCount: 1, LastUpdatedAt: now.Add(-time.Hour).Format(time.RFC3339)},
		{ID: "data_go_kr:2", Source: "data_go_kr", UpdateCadence: "hourly", Status: "active", OperationsCount: 1, LastUpdatedAt: now.Add(-time.Hour).Format(time.RFC3339)},
	}}
	liveness := map[string]DatasetLiveObservation{
		"data_go_kr:1": {Present: true, Status: LivenessStatusOperational},
	}
	inputs := SpecSweepInputs{
		LivenessRequested:     true,
		LivenessComplete:      false,
		LivenessPages:         1,
		LivenessReason:        InputReasonHTTP400Pagination,
		DependenciesRequested: true,
		DependenciesComplete:  true,
	}
	report := RunSpecSweepWithInputs(inv, nil, liveness, SpecSweepCanarySummary{Total: 10, Operational: 10}, nil, 5, nil,
		RetryPolicy{MaxRetries: 3}, nil, now, time.Millisecond, 1, SpecAutomationScheduled, inputs)
	s := report.Summary
	if s.InputCompleteness == nil || s.InputCompleteness.Status != InputStatusPartial || s.InputCompleteness.LivenessReason != InputReasonHTTP400Pagination {
		t.Fatalf("partial input not recorded: %+v", s.InputCompleteness)
	}
	if s.LivenessSummary.FetchComplete || s.LivenessSummary.Expected != 2 || s.LivenessSummary.Unjoined != 1 {
		t.Fatalf("partial liveness claim wrong: %+v", s.LivenessSummary)
	}
	if len(s.FailedSources) == 0 || s.FailedSources[0] != "data_go_kr" {
		t.Fatalf("partial input failed_sources empty: %+v", s.FailedSources)
	}
	gate := EvaluateSpecSweepGate(s, DefaultSpecSweepGatePolicy())
	if gate.Passed {
		t.Fatalf("partial input passed gate: %+v", gate)
	}
	joined := strings.Join(gate.FailedChecks, ";")
	if !strings.Contains(joined, "input_completeness=partial") || !strings.Contains(joined, "failed_sources=") {
		t.Fatalf("gate missing partial checks: %s", joined)
	}
	summaryBytes, _ := json.Marshal(s)
	if err := schemas.ValidateHealthSpecSweepV1(summaryBytes); err != nil {
		t.Fatalf("partial summary schema invalid: %v", err)
	}
}

func TestEvaluateTestsNoSpecInvalidTimestampAndAuthGate(t *testing.T) {
	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	noSpec := EvaluateDatasetSpec(DatasetSpecInput{
		ID: "data_go_kr:1", Source: "data_go_kr", UpdateCadence: "hourly", Status: "active",
		OperationsCount: 0, LastUpdatedAt: now.Add(-time.Hour).Format(time.RFC3339),
	}, DatasetSpecEnrichment{OperationsCount: 1, HasEndpointURL: false}, true, DatasetLiveObservation{}, now)
	if noSpec.Verdict == SpecVerdictHealthy || noSpec.MissingCause == nil || *noSpec.MissingCause != MissingCauseNoOperationSpec {
		t.Fatalf("no_spec with timestamp went healthy: %+v", noSpec)
	}
	invalidTS := EvaluateDatasetSpec(DatasetSpecInput{
		ID: "data_go_kr:2", Source: "data_go_kr", UpdateCadence: "hourly", Status: "active",
		OperationsCount: 1, LastUpdatedAt: "not-a-timestamp-secret",
	}, DatasetSpecEnrichment{}, false, DatasetLiveObservation{}, now)
	if invalidTS.Verdict != SpecVerdictMissingValue || invalidTS.LastUpdatedAt != nil {
		t.Fatalf("invalid last_updated_at echoed: %+v", invalidTS)
	}
	authOK := EvaluateDatasetSpec(DatasetSpecInput{
		ID: "data_go_kr:3", Source: "data_go_kr", UpdateCadence: "hourly", Status: "active",
		OperationsCount: 1, LastUpdatedAt: now.Add(-time.Hour).Format(time.RFC3339),
	}, DatasetSpecEnrichment{}, false, DatasetLiveObservation{Present: true, Status: LivenessStatusOperational, Reason: "AUTH_GATE_OK", HTTPStatus: 401}, now)
	for _, code := range authOK.DefectCodes {
		if code == SpecDefectMissingKey {
			t.Fatalf("operational auth gate got missing_key defect: %+v", authOK)
		}
	}
}

func TestExceptionQueueRedactionDoesNotLeakRawSecretsOrErrors(t *testing.T) {
	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	inv := SpecSweepInventory{Entries: []DatasetSpecInput{
		{ID: "data_go_kr:1", Source: "data_go_kr", UpdateCadence: "hourly", Status: "active", OperationsCount: 1, LastUpdatedAt: now.Add(-time.Hour).Format(time.RFC3339)},
	}}
	obs := DatasetLiveObservation{
		Present: true, Status: LivenessStatusDegraded, Host: "api.example", Organization: "org",
		ReprobeAttempted: true, ReprobeExecuted: true, ReprobeClass: ReprobeClassNoResponse, ReprobeStatus: 0,
		ReprobeError: `Get "https://api.example/x?serviceKey=REVIEW_SECRET_MARKER&x=1": dial tcp: i/o timeout`,
		ReprobeRaw:   "token=REVIEW_SECRET_MARKER body",
	}
	report := RunSpecSweep(inv, nil, map[string]DatasetLiveObservation{"data_go_kr:1": obs},
		SpecSweepCanarySummary{Total: 1, Operational: 1}, nil, 5, nil,
		RetryPolicy{MaxRetries: 3, RetryIntervalMS: 100}, nil, now, time.Millisecond, 1, SpecAutomationScheduled)
	payload, err := json.Marshal(report.ExceptionQueue)
	if err != nil {
		t.Fatal(err)
	}
	text := string(payload)
	if strings.Contains(text, "REVIEW_SECRET_MARKER") || strings.Contains(text, "i/o timeout") || strings.Contains(strings.ToLower(text), "servicekey=") {
		t.Fatalf("exception queue leaked raw secret/error: %s", text)
	}
	summary, _ := json.Marshal(report.Summary)
	if strings.Contains(string(summary), "REVIEW_SECRET_MARKER") {
		t.Fatalf("summary leaked secret: %s", summary)
	}
}

func TestCorruptSummaryReturns503(t *testing.T) {
	dir := t.TempDir()
	badSummary := filepath.Join(dir, "summary.json")
	if err := os.WriteFile(badSummary, []byte(`{"schema_version":"datapan.health-spec-sweep.v1"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	handler, _ := NewPublicStatusHandler(staticStatusSource{}, []string{"https://status.statpan.com"})
	handler.WithSpecSweepSource(NewFileSpecSweepSource(badSummary, ""))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/datapan/v1/coverage", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("corrupt summary code=%d want=503 body=%s", rec.Code, rec.Body.String())
	}
}

func TestGateRejectsImpossibleTotalsAndZeroLiveCoverage(t *testing.T) {
	policy := DefaultSpecSweepGatePolicy()
	base := SpecSweepDocument{
		GeneratedAt:   "2026-12-23T12:00:00Z",
		TotalDatasets: 10,
		JudgedCount:   0,
		JudgedPct:     0,
		Metrics: SpecSweepMetrics{
			JudgedRatePct: 0,
		},
		VerdictCounts:     SpecSweepVerdictCounts{Healthy: 99, Stalled: 0, MissingValue: 0},
		CadenceBreakdown:  SpecSweepCadenceBreakdown{None: 10},
		InputCompleteness: &SpecSweepInputCompleteness{Status: InputStatusComplete},
	}
	impossible := EvaluateSpecSweepGate(base, policy)
	if impossible.Passed || !strings.Contains(strings.Join(impossible.FailedChecks, ";"), "verdict_counts_sum=99 != total_datasets=10") {
		t.Fatalf("impossible totals passed: %+v", impossible)
	}
	zeroLive := SpecSweepDocument{
		GeneratedAt:   "2026-12-23T12:00:00Z",
		TotalDatasets: 3,
		JudgedCount:   3,
		JudgedPct:     100,
		Metrics: SpecSweepMetrics{
			JudgedRatePct:             100,
			ConfirmedJudgedCount:      3,
			ConfirmedJudgedRatePct:    100,
			ConfirmedHealthyCount:     3,
			ConfirmedHealthyRatePct:   100,
			ConfirmedStalledCount:     0,
			ConfirmedStalledRatePct:   0,
			ProvisionalJudgedRatePct:  0,
			ProvisionalHealthyRatePct: 0,
			ProvisionalStalledRatePct: 0,
		},
		VerdictCounts:      SpecSweepVerdictCounts{Healthy: 3},
		StalledBasis:       SpecSweepStalledBasis{},
		MissingValueCauses: SpecSweepMissingCauses{},
		CadenceBreakdown:   SpecSweepCadenceBreakdown{Declared: 3},
		FailedSources:      []string{"data_go_kr"},
		LivenessSummary:    SpecSweepLivenessSummary{Joined: 0, Expected: 3, Unjoined: 3, FetchComplete: true},
		CanarySummary:      SpecSweepCanarySummary{Total: 0},
		InputCompleteness: &SpecSweepInputCompleteness{
			Status: InputStatusComplete, LivenessRequested: true, LivenessComplete: true,
			DependenciesRequested: true, DependenciesComplete: true,
		},
	}
	res := EvaluateSpecSweepGate(zeroLive, policy)
	checks := strings.Join(res.FailedChecks, ";")
	if res.Passed || !strings.Contains(checks, "liveness_joined=0") || !strings.Contains(checks, "canary_total=0") || !strings.Contains(checks, "failed_sources=1") {
		t.Fatalf("zero-live/failed-sources gate did not fail closed: %+v", res)
	}
}

func threeDatasetSweepSummary(t *testing.T, now time.Time) SpecSweepDocument {
	t.Helper()
	inv := SpecSweepInventory{
		SchemaVersion:        "datapan.health-coverage-inventory.v1",
		GeneratedAt:          now.Add(-time.Minute).Format(time.RFC3339),
		SourceRegistrySHA256: strings.Repeat("a", 64),
		Provenance: SpecSweepProvenance{
			InventoryCommitSHA:   strings.Repeat("c", 40),
			InventoryGeneratedAt: now.Add(-time.Minute).Format(time.RFC3339),
			InventoryFilePath:    "data/health-coverage-inventory.json",
			InventoryFileSHA256:  strings.Repeat("d", 64),
		},
		Entries: []DatasetSpecInput{
			{ID: "data_go_kr:1", Source: "data_go_kr", UpdateCadence: "hourly", Status: "active", OperationsCount: 1, LastUpdatedAt: now.Add(-time.Hour).Format(time.RFC3339)},
			{ID: "data_go_kr:2", Source: "data_go_kr", UpdateCadence: "hourly", Status: "active", OperationsCount: 1, LastUpdatedAt: now.Add(-time.Hour).Format(time.RFC3339)},
			{ID: "data_go_kr:3", Source: "data_go_kr", UpdateCadence: "hourly", Status: "active", OperationsCount: 1, LastUpdatedAt: now.Add(-time.Hour).Format(time.RFC3339)},
		},
	}
	liveness := map[string]DatasetLiveObservation{
		"data_go_kr:1": {Present: true, Status: LivenessStatusOperational, Reason: "HTTP_401_AUTH"},
		"data_go_kr:2": {Present: true, Status: LivenessStatusSpecBroken, Reason: "HTTP_404"},
		"data_go_kr:3": {Present: true, Status: LivenessStatusDegraded, Reason: "HTTP_500"},
	}
	report := RunSpecSweep(inv, nil, liveness, SpecSweepCanarySummary{Total: 10, Operational: 10}, nil, 5, nil,
		RetryPolicy{MaxRetries: 0}, nil, now, time.Millisecond, 1, SpecAutomationScheduled)
	report.Summary.InputCompleteness = &SpecSweepInputCompleteness{
		Status: InputStatusComplete, LivenessRequested: true, LivenessComplete: true, LivenessPages: 1,
		LivenessGeneratedAtFirst: now.Format(time.RFC3339), LivenessGeneratedAtLast: now.Format(time.RFC3339),
		LivenessGeneratedAtConsistent: true, DependenciesRequested: true, DependenciesComplete: true,
	}
	return report.Summary
}

func TestLivenessSummaryConsistencyGateAndServe(t *testing.T) {
	now := time.Now().UTC()
	mixedLiveness := func(joined int) SpecSweepLivenessSummary {
		operational := joined / 3
		specBroken := (joined - operational) / 2
		degraded := joined - operational - specBroken
		return SpecSweepLivenessSummary{
			Joined: joined, Expected: joined, Unjoined: 0,
			Operational: operational, SpecBroken: specBroken, Degraded: degraded, Pending: 0,
			AuthGated: joined / 2, FetchComplete: true,
		}
	}
	maxInt := int(^uint(0) >> 1)
	cases := []struct {
		name       string
		build      func(joined int) SpecSweepLivenessSummary
		valid      bool
		schemaSafe bool
	}{
		{
			name:       "valid mixed",
			build:      mixedLiveness,
			valid:      true,
			schemaSafe: true,
		},
		{
			name: "under classified",
			build: func(joined int) SpecSweepLivenessSummary {
				ls := mixedLiveness(joined)
				ls.Operational--
				return ls
			},
			schemaSafe: true,
		},
		{
			name: "over classified",
			build: func(joined int) SpecSweepLivenessSummary {
				ls := mixedLiveness(joined)
				ls.Operational++
				return ls
			},
			schemaSafe: true,
		},
		{
			name: "zero classified",
			build: func(joined int) SpecSweepLivenessSummary {
				return SpecSweepLivenessSummary{Joined: joined, Expected: joined, Unjoined: 0, FetchComplete: true}
			},
			schemaSafe: true,
		},
		{
			name: "negative classified",
			build: func(joined int) SpecSweepLivenessSummary {
				ls := mixedLiveness(joined)
				removed := ls.Operational + 1
				ls.Operational = -1
				ls.Pending = removed
				return ls
			},
			schemaSafe: false,
		},
		{
			name: "overflow classified",
			build: func(joined int) SpecSweepLivenessSummary {
				return SpecSweepLivenessSummary{
					Joined: joined, Expected: joined, Unjoined: 0,
					Operational: maxInt, SpecBroken: maxInt, Degraded: joined + 2,
					Pending: 0, AuthGated: 0, FetchComplete: true,
				}
			},
			schemaSafe: true,
		},
		{
			name: "auth gated over nonpending",
			build: func(joined int) SpecSweepLivenessSummary {
				ls := mixedLiveness(joined)
				ls.AuthGated = joined + 1
				return ls
			},
			schemaSafe: true,
		},
		{
			name: "all pending",
			build: func(joined int) SpecSweepLivenessSummary {
				return SpecSweepLivenessSummary{
					Joined: joined, Expected: joined, Unjoined: 0, Pending: joined, FetchComplete: true,
				}
			},
			schemaSafe: true,
		},
		{
			name: "expected mismatch",
			build: func(joined int) SpecSweepLivenessSummary {
				ls := mixedLiveness(joined)
				ls.Expected = joined + 1
				ls.Unjoined = 1
				return ls
			},
			schemaSafe: true,
		},
		{
			name: "unjoined mismatch",
			build: func(joined int) SpecSweepLivenessSummary {
				ls := mixedLiveness(joined)
				ls.Unjoined = 1
				return ls
			},
			schemaSafe: true,
		},
		{
			name: "joined over expected",
			build: func(joined int) SpecSweepLivenessSummary {
				ls := mixedLiveness(joined + 1)
				ls.Expected = joined
				return ls
			},
			schemaSafe: true,
		},
	}

	rawBase := consistentGateDoc()
	publicBase := threeDatasetSweepSummary(t, now)
	if publicBase.TotalDatasets != 3 || publicBase.LivenessSummary.Operational != 1 ||
		publicBase.LivenessSummary.SpecBroken != 1 || publicBase.LivenessSummary.Degraded != 1 {
		t.Fatalf("truthful three-dataset fixture drifted: %+v", publicBase.LivenessSummary)
	}
	policy := DefaultSpecSweepGatePolicy()
	policy.MinJudgedRatePct = 0

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Run("raw gate", func(t *testing.T) {
				doc := rawBase
				doc.LivenessSummary = tc.build(doc.TotalDatasets)
				res := EvaluateSpecSweepGate(doc, policy)
				if res.Passed != tc.valid {
					t.Fatalf("gate passed=%v want=%v checks=%v", res.Passed, tc.valid, res.FailedChecks)
				}
			})
			t.Run("public normalize", func(t *testing.T) {
				doc := cloneSpecSweepDocument(publicBase)
				doc.LivenessSummary = tc.build(doc.TotalDatasets)
				if err := normalizeServedSummary(&doc, now); err != nil {
					t.Fatalf("normalize summary: %v", err)
				}
				ic := doc.InputCompleteness
				if ic == nil {
					t.Fatal("input completeness missing")
				}
				if tc.valid {
					if ic.Status != InputStatusComplete || !ic.LivenessComplete || !doc.LivenessSummary.FetchComplete {
						t.Fatalf("valid summary served incomplete: %+v %+v", ic, doc.LivenessSummary)
					}
				} else if ic.Status == InputStatusComplete || ic.LivenessComplete || doc.LivenessSummary.FetchComplete {
					t.Fatalf("inconsistent summary served complete: %+v %+v", ic, doc.LivenessSummary)
				}
			})
			t.Run("public handler", func(t *testing.T) {
				doc := cloneSpecSweepDocument(publicBase)
				doc.LivenessSummary = tc.build(doc.TotalDatasets)
				summaryPath, entriesPath := writeSpecSweepFixtureFiles(t, t.TempDir(), doc, nil)
				rec := serveCoverageHandler(t, summaryPath, entriesPath, "/datapan/v1/coverage")
				if !tc.schemaSafe {
					if rec.Code == http.StatusOK {
						var served SpecSweepDocument
						if err := json.Unmarshal(rec.Body.Bytes(), &served); err != nil {
							t.Fatal(err)
						}
						if served.InputCompleteness == nil || served.InputCompleteness.Status == InputStatusComplete ||
							served.InputCompleteness.LivenessComplete || served.LivenessSummary.FetchComplete {
							t.Fatalf("schema-admissible inconsistent summary served complete: %s", rec.Body.String())
						}
					} else if rec.Code != http.StatusServiceUnavailable {
						t.Fatalf("unexpected rejected status HTTP=%d body=%s", rec.Code, rec.Body.String())
					}
					return
				}
				if rec.Code != http.StatusOK || schemas.ValidateHealthSpecSweepV1(rec.Body.Bytes()) != nil {
					t.Fatalf("public summary response failed: HTTP=%d body=%s", rec.Code, rec.Body.String())
				}
				var served SpecSweepDocument
				if err := json.Unmarshal(rec.Body.Bytes(), &served); err != nil {
					t.Fatal(err)
				}
				if tc.valid {
					if served.InputCompleteness == nil || served.InputCompleteness.Status != InputStatusComplete ||
						!served.InputCompleteness.LivenessComplete || !served.LivenessSummary.FetchComplete {
						t.Fatalf("valid summary served incomplete: %+v %+v", served.InputCompleteness, served.LivenessSummary)
					}
				} else if served.InputCompleteness == nil || served.InputCompleteness.Status != InputStatusPartial ||
					served.InputCompleteness.LivenessComplete || served.LivenessSummary.FetchComplete {
					t.Fatalf("inconsistent summary served complete: %+v %+v", served.InputCompleteness, served.LivenessSummary)
				}
			})
		})
	}
}

func TestGateConfirmedRateNotMixedAndCompleteness(t *testing.T) {
	policy := DefaultSpecSweepGatePolicy()
	live := SpecSweepDocument{
		GeneratedAt:               "2026-12-23T12:00:00Z",
		TotalDatasets:             12490,
		UnregisteredNotTarget:     473,
		ProvisionalEstimate:       358,
		DirectBlocked:             0,
		GateJudgedPopulation:      11659,
		GateConfirmedRatio:        100,
		FullCatalogConfirmedRatio: 93.35,
		JudgedCount:               11659,
		JudgedPct:                 93.35,
		Metrics: SpecSweepMetrics{
			JudgedRatePct:             93.35,
			HealthyRatePct:            20.41,
			StalledRatePct:            72.94,
			MissingValueRatePct:       0,
			ConfirmedJudgedCount:      11659,
			ConfirmedJudgedRatePct:    93.35,
			ProvisionalJudgedCount:    358,
			ProvisionalJudgedRatePct:  2.87,
			ConfirmedHealthyCount:     2549,
			ConfirmedHealthyRatePct:   20.41,
			ConfirmedStalledCount:     9110,
			ConfirmedStalledRatePct:   72.94,
			ProvisionalHealthyCount:   280,
			ProvisionalHealthyRatePct: 2.24,
			ProvisionalStalledCount:   78,
			ProvisionalStalledRatePct: 0.62,
		},
		ProvisionalBreakdown: SpecSweepProvisionalBreakdown{InferredCadenceHealthy: 280, InferredCadenceStalled: 78, Reasons: []string{"inferred_cadence_healthy", "inferred_cadence_stalled"}},
		DirectRecheck:        SpecSweepDirectRecheckSummary{Status: DirectRecheckNotPerformed, NoDirectRecheckReason: DirectRecheckReasonDisabled},
		VerdictCounts:        SpecSweepVerdictCounts{Healthy: 2549, Stalled: 9110, UnregisteredNotTarget: 473, ProvisionalHealthy: 280, ProvisionalStalled: 78},
		StalledBasis:         SpecSweepStalledBasis{DeclaredCadence: 9000, ConnectionFailure: 110},
		MissingValueCauses:   SpecSweepMissingCauses{NoOperationSpec: 473},
		CadenceBreakdown:     SpecSweepCadenceBreakdown{Declared: 11659, Inferred: 358, None: 473},
		BySource: []SpecSweepSourceSummary{{
			Source: "data_go_kr", Total: 12490, Judged: 11659, Healthy: 2549, Stalled: 9110,
			UnregisteredNotTarget: 473, ProvisionalJudged: 358, ProvisionalHealthy: 280, ProvisionalStalled: 78,
			JudgedPct: 93.35, Failed: false,
		}},
		FailedSources:   []string{},
		LivenessSummary: SpecSweepLivenessSummary{Joined: 100, Expected: 12490, Unjoined: 12390, Operational: 100, FetchComplete: true},
		CanarySummary:   SpecSweepCanarySummary{Total: 10},
		InputCompleteness: &SpecSweepInputCompleteness{
			Status: InputStatusComplete, LivenessRequested: true, LivenessComplete: true,
			LivenessGeneratedAtFirst: "t", LivenessGeneratedAtLast: "t", LivenessGeneratedAtConsistent: true,
			DependenciesRequested: true, DependenciesComplete: true,
		},
	}
	res := EvaluateSpecSweepGate(live, policy)
	liveChecks := strings.Join(res.FailedChecks, ";")
	if res.Passed || strings.Contains(liveChecks, "gate_confirmed_ratio=") ||
		!strings.Contains(liveChecks, "connection_failure=110 > max=50") ||
		res.GateJudgedPopulation != 11659 || res.FullCatalogConfirmedRatio != 93.35 {
		t.Fatalf("gate must use judgeable population while preserving existing thresholds and full-catalog ratio: %+v", res)
	}
	incomplete := live
	incomplete.InputCompleteness = &SpecSweepInputCompleteness{
		Status: InputStatusComplete, LivenessRequested: true, LivenessComplete: false,
		DependenciesRequested: true, DependenciesComplete: true,
	}
	// Even with a comfortable confirmed rate, incomplete flags must fail closed.
	confirmedGood := SpecSweepDocument{
		GeneratedAt: "2026-12-23T12:00:00Z", TotalDatasets: 100, UnregisteredNotTarget: 0, ProvisionalEstimate: 0, DirectBlocked: 0,
		GateJudgedPopulation: 100, GateConfirmedRatio: 100, FullCatalogConfirmedRatio: 100,
		JudgedCount: 100, JudgedPct: 100,
		Metrics: SpecSweepMetrics{
			JudgedRatePct: 100, ConfirmedJudgedCount: 100, ConfirmedJudgedRatePct: 100,
			ConfirmedHealthyCount: 100, ConfirmedHealthyRatePct: 100,
		},
		VerdictCounts:    SpecSweepVerdictCounts{Healthy: 100},
		CadenceBreakdown: SpecSweepCadenceBreakdown{Declared: 100},
		LivenessSummary:  SpecSweepLivenessSummary{Joined: 100, Expected: 100, Unjoined: 0, Operational: 100, FetchComplete: false},
		CanarySummary:    SpecSweepCanarySummary{Total: 10},
		InputCompleteness: &SpecSweepInputCompleteness{
			Status: InputStatusComplete, LivenessRequested: true, LivenessComplete: false,
			DependenciesRequested: true, DependenciesComplete: true,
		},
	}
	bad := EvaluateSpecSweepGate(confirmedGood, policy)
	checks := strings.Join(bad.FailedChecks, ";")
	if bad.Passed || !strings.Contains(checks, "input_completeness.liveness_incomplete=true") {
		t.Fatalf("incomplete flags passed or missing failure: %+v", bad)
	}
	_ = incomplete
}

func TestSpecBrokenUnconfirmedIsNotConfirmedSchemaMismatch(t *testing.T) {
	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	for _, reason := range []string{"NO_OPENAPI_SERVICE", "HTTP_404"} {
		res := EvaluateDatasetSpec(DatasetSpecInput{
			ID: "data_go_kr:1", Source: "data_go_kr", UpdateCadence: "hourly", Status: "active",
			OperationsCount: 1, LastUpdatedAt: now.Add(-time.Hour).Format(time.RFC3339),
		}, DatasetSpecEnrichment{}, false, DatasetLiveObservation{Present: true, Status: LivenessStatusSpecBroken, Reason: reason}, now)
		if res.Verdict != SpecVerdictStalled || res.StalledBasis == nil || *res.StalledBasis != StalledBasisSpecBrokenUnconfirmed || !res.Provisional {
			t.Fatalf("spec_broken %s classified as confirmed schema mismatch: %+v", reason, res)
		}
		for _, code := range res.DefectCodes {
			if code == SpecDefectSchemaMismatch {
				t.Fatalf("unconfirmed spec_broken %s added schema_mismatch defect: %+v", reason, res)
			}
		}
	}
	confirmed := EvaluateDatasetSpec(DatasetSpecInput{
		ID: "data_go_kr:2", Source: "data_go_kr", UpdateCadence: "hourly", Status: "active",
		OperationsCount: 1, LastUpdatedAt: now.Add(-time.Hour).Format(time.RFC3339),
	}, DatasetSpecEnrichment{}, false, DatasetLiveObservation{Present: true, Status: LivenessStatusDegraded, Reason: "x", ReprobeAttempted: true, ReprobeExecuted: true, ReprobeClass: ReprobeClassSchemaMismatch}, now)
	if confirmed.Provisional || confirmed.StalledBasis == nil || *confirmed.StalledBasis != StalledBasisSchemaMismatch {
		t.Fatalf("direct schema mismatch not confirmed: %+v", confirmed)
	}
	deleted := EvaluateDatasetSpec(DatasetSpecInput{
		ID: "data_go_kr:3", Source: "data_go_kr", UpdateCadence: "hourly", Status: "deleted",
		OperationsCount: 1, LastUpdatedAt: now.Add(-time.Hour).Format(time.RFC3339),
	}, DatasetSpecEnrichment{}, false, DatasetLiveObservation{Present: true, Status: LivenessStatusSpecBroken, Reason: "HTTP_404"}, now)
	if deleted.StalledBasis == nil || *deleted.StalledBasis != StalledBasisSourceDeleted {
		t.Fatalf("deletion priority lost: %+v", deleted)
	}
}

func TestCadenceIsInferredBoolWithoutPrefix(t *testing.T) {
	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	res := EvaluateDatasetSpec(DatasetSpecInput{
		ID: "data_go_kr:1", Source: "data_go_kr", UpdateCadence: "hourly", CadenceIsInferred: true,
		Status: "active", OperationsCount: 1, LastUpdatedAt: now.Add(-time.Hour).Format(time.RFC3339),
	}, DatasetSpecEnrichment{}, false, DatasetLiveObservation{}, now)
	if res.CadenceSource != CadenceSourceInferred || !res.Provisional || res.FreshnessVerified {
		t.Fatalf("cadence_is_inferred bool ignored: %+v", res)
	}
}

func TestExceptionQueueReplacesRawPayloadWithStaticPlaceholder(t *testing.T) {
	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	const marker = "SYNTHETIC_ROW_MARKER_9381"
	inv := SpecSweepInventory{Entries: []DatasetSpecInput{
		{ID: "data_go_kr:1", Source: "data_go_kr", UpdateCadence: "hourly", Status: "active", OperationsCount: 1, LastUpdatedAt: now.Add(-time.Hour).Format(time.RFC3339)},
	}}
	obs := DatasetLiveObservation{
		Present: true, Status: LivenessStatusDegraded, Host: "api.example",
		ReprobeAttempted: true, ReprobeExecuted: true, ReprobeClass: ReprobeClassNoResponse,
		ReprobeError: `Get "https://api.example/x?serviceKey=` + marker + `": dial tcp timeout` + marker,
		ReprobeRaw:   `{"rows":[{"value":"` + marker + `"}]}`,
	}
	canaries := []CanaryLiveStatus{{
		OperationID: "op1", Availability: "degraded", ConsecutiveFailures: 9, RawJSON: `{"rows":[{"value":"` + marker + `"}]}`,
	}}
	transport := []ExceptionQueueItem{{
		ID: "http:liveness:0", ExceptionType: ExceptionTypeHTTPRetryExhausted, Target: "https://status.example",
		Cause: "upstream body " + marker, LastResponseRaw: `{"rows":[{"value":"` + marker + `"}]}`,
	}}
	report := RunSpecSweep(inv, nil, map[string]DatasetLiveObservation{"data_go_kr:1": obs},
		SpecSweepCanarySummary{Total: 1, Operational: 0, Degraded: 1}, canaries, 5, transport,
		RetryPolicy{MaxRetries: 3, RetryIntervalMS: 100}, nil, now, time.Millisecond, 1, SpecAutomationScheduled)
	payload, err := json.Marshal(report.ExceptionQueue)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(payload), marker) {
		t.Fatalf("synthetic arbitrary row marker leaked: %s", payload)
	}
	for _, item := range report.ExceptionQueue.Items {
		if item.LastResponseRaw != "" && item.LastResponseRaw != RedactedUpstreamPayloadPlaceholder {
			t.Fatalf("last_response_raw not static placeholder: %q", item.LastResponseRaw)
		}
	}
	if !strings.Contains(string(payload), RedactedUpstreamPayloadPlaceholder) {
		t.Fatalf("expected static placeholder retained in last_response_raw: %s", payload)
	}
}

func TestLookupNormalizesContradictoryEvidenceAndRedactsText(t *testing.T) {
	const (
		provMarker    = "LOOKUP_PROV_QUERY_SECRET"
		missingMarker = "LOOKUP_MISSING_QUERY_SECRET"
		stalledMarker = "LOOKUP_STALLED_QUERY_SECRET"
	)
	missingCause := MissingCauseNoOperationSpec
	missingDefect := SpecDefectNoSpec
	stalledBasis := StalledBasisDegradedNotReprobe
	items := []DatasetSweepResult{
		{
			DatasetID: "data_go_kr:lookup-prov", Source: "data_go_kr", Verdict: SpecVerdictHealthy, LabelKO: "정상",
			FreshnessVerified: true, Provisional: true, Confirmed: true, EvidenceState: "confirmed",
			PrimaryReason: "fresh?serviceKey=" + provMarker + "&extra=value", ReprobeClass: ReprobeClassNone,
			DefectCodes: []string{}, CadenceSource: CadenceSourceInferred,
		},
		{
			DatasetID: "data_go_kr:lookup-missing", Source: "data_go_kr", Verdict: SpecVerdictMissingValue, LabelKO: "정상",
			FreshnessVerified: true, Provisional: false, Confirmed: true, EvidenceState: "confirmed",
			PrimaryReason: "missing?marker=" + missingMarker, MissingCause: &missingCause, ReprobeClass: ReprobeClassNone,
			PrimaryDefect: &missingDefect, DefectCodes: []string{SpecDefectNoSpec}, CadenceSource: CadenceSourceNone,
		},
		{
			DatasetID: "data_go_kr:lookup-stalled", Source: "data_go_kr", Verdict: SpecVerdictStalled, LabelKO: "정상",
			FreshnessVerified: true, Provisional: true, Confirmed: true, EvidenceState: "confirmed",
			PrimaryReason: "degraded?q=" + stalledMarker, StalledBasis: &stalledBasis, ReprobeClass: ReprobeClassNone,
			DefectCodes: []string{SpecDefectEndpointUnreachable}, CadenceSource: CadenceSourceNone,
		},
	}
	dir := t.TempDir()
	entriesPath := filepath.Join(dir, "entries.ndjson")
	var lines []string
	for _, item := range items {
		raw, err := json.Marshal(item)
		if err != nil {
			t.Fatal(err)
		}
		lines = append(lines, string(raw))
	}
	if err := os.WriteFile(entriesPath, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	handler, _ := NewPublicStatusHandler(staticStatusSource{}, []string{"https://status.statpan.com"})
	handler.WithSpecSweepSource(NewFileSpecSweepSource("", entriesPath))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/datapan/v1/coverage/lookup?dataset_ids=data_go_kr:lookup-prov,data_go_kr:lookup-missing,data_go_kr:lookup-stalled", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("lookup status=%d body=%s", rec.Code, rec.Body.String())
	}
	if err := schemas.ValidateHealthCoverageLookupV1(rec.Body.Bytes()); err != nil {
		t.Fatalf("lookup schema invalid: %v body=%s", err, rec.Body.String())
	}
	body := rec.Body.String()
	for _, marker := range []string{provMarker, missingMarker, stalledMarker} {
		if strings.Contains(body, marker) {
			t.Fatalf("lookup leaked marker %q: %s", marker, body)
		}
	}
	var doc CoverageLookupDocument
	if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	byID := map[string]DatasetSweepResult{}
	for _, item := range doc.Results {
		byID[item.DatasetID] = item
	}
	for id, wantState := range map[string]string{
		"data_go_kr:lookup-prov":    "provisional",
		"data_go_kr:lookup-missing": "missing_value",
		"data_go_kr:lookup-stalled": "provisional",
	} {
		got, ok := byID[id]
		if !ok {
			t.Fatalf("missing lookup row %s: %+v", id, doc.Results)
		}
		if got.Confirmed || got.FreshnessVerified || got.EvidenceState != wantState {
			t.Fatalf("contradictory lookup row %s not normalized: %+v", id, got)
		}
	}
	if got := byID["data_go_kr:lookup-missing"]; got.LabelKO != "값 없음" || got.Provisional {
		t.Fatalf("missing row label/provisional contradict evidence: %+v", got)
	}
	if got := byID["data_go_kr:lookup-prov"]; !got.Provisional {
		t.Fatalf("provisional healthy row lost provisional flag: %+v", got)
	}
}

func TestCandidateSourceProfilesExcludedFromAggregationAndLookup(t *testing.T) {
	now := time.Date(2026, 12, 23, 9, 0, 0, 0, time.UTC)
	active := DatasetSpecInput{
		ID: "data_go_kr:active-real", Source: "data_go_kr", UpdateCadence: "hourly", Status: "active",
		SweepEligibility: "included", OperationsCount: 1, LastUpdatedAt: now.Add(-time.Hour).Format(time.RFC3339),
	}
	deleted := DatasetSpecInput{
		ID: "data_go_kr:deleted-real", Source: "data_go_kr", UpdateCadence: "hourly", Status: "deleted",
		SweepEligibility: "excluded_deleted", OperationsCount: 1, LastUpdatedAt: now.Add(-48 * time.Hour).Format(time.RFC3339),
	}
	candidate := DatasetSpecInput{
		ID: "candidate_profile_alpha", Source: "candidate_profile_alpha", UpdateCadence: "추정:수시",
		CadenceIsInferred: true, Status: "candidate", SweepEligibility: "excluded_candidate",
		OperationsCount: 0, LastUpdatedAt: now.Add(-24 * time.Hour).Format(time.RFC3339),
	}
	otherCandidates := []DatasetSpecInput{
		candidate,
		{ID: "candidate_profile_beta", Source: "candidate_profile_beta", Status: "candidate", SweepEligibility: "excluded_candidate", UpdateCadence: "추정:수시"},
		{ID: "candidate_profile_gamma", Source: "candidate_profile_gamma", Status: "candidate", SweepEligibility: "excluded_candidate", UpdateCadence: "추정:수시"},
		{ID: "candidate_profile_delta", Source: "candidate_profile_delta", Status: "candidate", SweepEligibility: "excluded_candidate", UpdateCadence: "추정:수시"},
	}
	liveness := map[string]DatasetLiveObservation{
		"data_go_kr:active-real":  {Present: true, Status: LivenessStatusOperational},
		"data_go_kr:deleted-real": {Present: true, Status: LivenessStatusOperational},
		candidate.ID:              {Present: true, Status: LivenessStatusDegraded},
	}
	cases := []struct {
		name string
		inv  SpecSweepInventory
	}{
		{"legacy candidate rows in entries", SpecSweepInventory{Entries: []DatasetSpecInput{active, deleted, candidate}}},
		{"current candidate_sources separate", SpecSweepInventory{Entries: []DatasetSpecInput{active, deleted}, CandidateSources: otherCandidates}},
		{"mixed legacy and current no double subtraction", SpecSweepInventory{Entries: []DatasetSpecInput{active, deleted, candidate}, CandidateSources: otherCandidates}},
	}
	var mixedReport SpecSweepReport
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			report := RunSpecSweep(tc.inv, nil, liveness, SpecSweepCanarySummary{Total: 10, Operational: 10}, nil, 5, nil,
				RetryPolicy{MaxRetries: 0}, nil, now, time.Millisecond, 2, SpecAutomationScheduled)
			s := report.Summary
			if s.TotalDatasets != 2 || len(report.Entries) != 2 {
				t.Fatalf("candidate profiles not excluded/double-subtracted: total=%d entries=%d", s.TotalDatasets, len(report.Entries))
			}
			if s.VerdictCounts.Healthy != 1 || s.VerdictCounts.Stalled != 1 || s.VerdictCounts.MissingValue != 0 {
				t.Fatalf("unexpected verdicts after candidate exclusion: %+v", s.VerdictCounts)
			}
			if s.StalledBasis.SourceDeleted != 1 {
				t.Fatalf("real deleted dataset excluded or misclassified: %+v", s.StalledBasis)
			}
			if s.LivenessSummary.Joined != 2 || s.LivenessSummary.Expected != 2 {
				t.Fatalf("candidate liveness joined into totals: %+v", s.LivenessSummary)
			}
			if s.CadenceBreakdown.Inferred != 0 {
				t.Fatalf("candidate inferred cadence leaked into summary: %+v", s.CadenceBreakdown)
			}
			for _, item := range report.Entries {
				if item.DatasetID == candidate.ID {
					t.Fatalf("candidate entry emitted in sweep: %+v", item)
				}
			}
			for _, source := range s.BySource {
				if source.Source == candidate.Source || source.Source == otherCandidates[1].Source {
					t.Fatalf("candidate source leaked into by_source: %+v", source)
				}
			}
			payload, _ := json.Marshal(report.ExceptionQueue)
			if strings.Contains(string(payload), candidate.ID) {
				t.Fatalf("candidate leaked into exception queue: %s", payload)
			}
			if gate := EvaluateSpecSweepGate(s, DefaultSpecSweepGatePolicy()); !gate.Passed {
				t.Fatalf("candidate exclusion should leave a gate-passing two-real-dataset sweep: %+v", gate)
			}
			if tc.name == cases[2].name {
				mixedReport = report
			}
		})
	}

	dir := t.TempDir()
	entriesPath := filepath.Join(dir, "entries.ndjson")
	var lines []string
	for _, item := range mixedReport.Entries {
		raw, _ := json.Marshal(item)
		lines = append(lines, string(raw))
	}
	entriesData := []byte(strings.Join(lines, "\n") + "\n")
	if err := os.WriteFile(entriesPath, entriesData, 0o600); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(entriesData), candidate.ID) {
		t.Fatalf("candidate profile leaked into lookup entries artifact: %s", entriesData)
	}
	lookup, err := NewFileSpecSweepSource("", entriesPath).Lookup(context.Background(), []string{candidate.ID, "data_go_kr:active-real", "data_go_kr:deleted-real"}, now)
	if err != nil {
		t.Fatal(err)
	}
	if len(lookup.Results) != 3 {
		t.Fatalf("unexpected lookup rows: %+v", lookup.Results)
	}
	if got := lookup.Results[0]; got.DatasetID != candidate.ID || got.Source != "" || got.EvidenceState != "missing_value" || got.Confirmed {
		t.Fatalf("candidate query did not resolve as absent synthetic missing row: %+v", got)
	}
	if got := lookup.Results[1]; got.Confirmed != true || got.EvidenceState != "confirmed" {
		t.Fatalf("real active lookup row damaged: %+v", got)
	}
	if got := lookup.Results[2]; got.Confirmed != true || got.StalledBasis == nil || *got.StalledBasis != StalledBasisSourceDeleted {
		t.Fatalf("real deleted lookup row damaged: %+v", got)
	}
}

func TestRedactExceptionRaw(t *testing.T) {
	raw := "Authorization: Bearer secret-token-123&serviceKey=abcdef&api_key=xyz"
	out := RedactExceptionRaw(raw)
	if strings.Contains(out, "secret-token-123") || strings.Contains(out, "abcdef") || strings.Contains(out, "xyz") {
		t.Fatalf("secret leaked in redacted payload: %s", out)
	}
}

type staticStatusSource struct{}

func (staticStatusSource) Snapshot(context.Context) (PublicStatusDocument, error) {
	return PublicStatusDocument{}, nil
}

func buildFreshSweepSummary(t *testing.T, now time.Time) (SpecSweepDocument, []DatasetSweepResult) {
	t.Helper()
	inv := SpecSweepInventory{
		SchemaVersion:        "datapan.health-coverage-inventory.v1",
		GeneratedAt:          now.Add(-time.Minute).Format(time.RFC3339),
		SourceRegistrySHA256: strings.Repeat("a", 64),
		Provenance: SpecSweepProvenance{
			InventoryCommitSHA:   strings.Repeat("c", 40),
			InventoryGeneratedAt: now.Add(-time.Minute).Format(time.RFC3339),
			InventoryFilePath:    "data/health-coverage-inventory.json",
			InventoryFileSHA256:  strings.Repeat("d", 64),
		},
		Entries: []DatasetSpecInput{{
			ID: "data_go_kr:1", Source: "data_go_kr", UpdateCadence: "hourly", Status: "active",
			OperationsCount: 1, LastUpdatedAt: now.Add(-time.Hour).Format(time.RFC3339),
		}},
	}
	liveness := map[string]DatasetLiveObservation{
		"data_go_kr:1": {Present: true, Status: LivenessStatusOperational},
	}
	report := RunSpecSweep(inv, nil, liveness, SpecSweepCanarySummary{Total: 10, Operational: 10}, nil, 5, nil,
		RetryPolicy{MaxRetries: 0}, nil, now, time.Millisecond, 1, SpecAutomationScheduled)
	report.Summary.InputCompleteness = &SpecSweepInputCompleteness{
		Status: InputStatusComplete, LivenessRequested: true, LivenessComplete: true, LivenessPages: 1,
		LivenessGeneratedAtFirst: now.Format(time.RFC3339), LivenessGeneratedAtLast: now.Format(time.RFC3339),
		LivenessGeneratedAtConsistent: true, DependenciesRequested: true, DependenciesComplete: true,
	}
	return report.Summary, report.Entries
}

func TestSummaryServeRejectsInconsistentPageTimes(t *testing.T) {
	now := time.Now().UTC()
	stamp := now.Format(time.RFC3339)
	date := now.Format(time.DateOnly)
	for _, tc := range []struct {
		name, first, last string
		consistent        bool
	}{
		{"different endpoints", now.Add(-time.Minute).Format(time.RFC3339), stamp, true},
		{"invalid timestamp", "invalid", "invalid", true},
		{"date only", date, date, true},
		{"missing timestamp", "", "", true},
		{"intermediate mismatch", stamp, stamp, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			doc, _ := buildFreshSweepSummary(t, now)
			ic := doc.InputCompleteness
			ic.LivenessPages = 3
			ic.LivenessGeneratedAtFirst = tc.first
			ic.LivenessGeneratedAtLast = tc.last
			ic.LivenessGeneratedAtConsistent = tc.consistent
			if err := normalizeServedSummary(&doc, now); err != nil {
				t.Fatal(err)
			}
			if ic.Status != InputStatusPartial || ic.LivenessComplete || ic.LivenessGeneratedAtConsistent || doc.LivenessSummary.FetchComplete {
				t.Fatalf("inconsistent pages served as complete: %+v", ic)
			}
		})
	}
}

func TestSummaryServeNormalizesProvenanceAndMarksStale(t *testing.T) {
	now := time.Now().UTC()
	summary, _ := buildFreshSweepSummary(t, now)

	freshPath := filepath.Join(t.TempDir(), "summary.json")
	freshBytes, err := json.Marshal(summary)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(freshPath, freshBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	handler, _ := NewPublicStatusHandler(staticStatusSource{}, []string{"https://status.statpan.com"})
	handler.WithSpecSweepSource(NewFileSpecSweepSource(freshPath, ""))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/datapan/v1/coverage", nil))
	if rec.Code != http.StatusOK || schemas.ValidateHealthSpecSweepV1(rec.Body.Bytes()) != nil {
		t.Fatalf("fresh summary failed: HTTP=%d body=%s", rec.Code, rec.Body.String())
	}
	var freshDoc SpecSweepDocument
	if err := json.Unmarshal(rec.Body.Bytes(), &freshDoc); err != nil {
		t.Fatal(err)
	}
	if freshDoc.Stale || freshDoc.InputCompleteness == nil || freshDoc.InputCompleteness.Status != InputStatusComplete {
		t.Fatalf("fresh summary incorrectly marked stale: %+v", freshDoc)
	}

	// The same process must notice stale data even when refreshes stop.
	cached := NewFileSpecSweepSource(freshPath, "")
	if first, err := cached.loadSummaryAt(now); err != nil || first.Stale {
		t.Fatalf("initial cached summary: stale=%t err=%v", first.Stale, err)
	}
	aged, err := cached.loadSummaryAt(now.Add(maxSpecSweepSummaryAge + time.Minute))
	if err != nil || !aged.Stale || aged.InputCompleteness == nil || aged.InputCompleteness.Status != InputStatusPartial {
		t.Fatalf("cached summary did not expire: stale=%t err=%v", aged.Stale, err)
	}

	// Tamper with untrusted provenance text and make the sweep timestamp old.
	tampered := summary
	tampered.GeneratedAt = "2020-01-01T00:00:00Z"
	tampered.SourceRegistrySHA256 = "synthetic_source_marker"
	tampered.InventoryGeneratedAt = "synthetic_time_marker"
	tampered.Provenance = SpecSweepProvenance{
		InventoryCommitSHA:   "synthetic_commit_marker",
		InventoryGeneratedAt: "synthetic_inventory_time_marker",
		InventoryFilePath:    "synthetic_summary_marker",
		InventoryFileSHA256:  "synthetic_sha_marker",
		SweptAt:              tampered.GeneratedAt,
	}
	if tampered.InputCompleteness != nil {
		tampered.InputCompleteness.Status = InputStatusComplete
	}
	tamperedPath := filepath.Join(t.TempDir(), "summary.json")
	tamperedBytes, err := json.Marshal(tampered)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tamperedPath, tamperedBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	handler.WithSpecSweepSource(NewFileSpecSweepSource(tamperedPath, ""))
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/datapan/v1/coverage", nil))
	if rec.Code != http.StatusOK || schemas.ValidateHealthSpecSweepV1(rec.Body.Bytes()) != nil {
		t.Fatalf("stale summary normalization failed: HTTP=%d body=%s", rec.Code, rec.Body.String())
	}
	for _, marker := range []string{"synthetic_summary_marker", "synthetic_commit_marker", "synthetic_inventory_time_marker", "synthetic_sha_marker", "synthetic_source_marker", "synthetic_time_marker"} {
		if strings.Contains(rec.Body.String(), marker) {
			t.Fatalf("summary served untrusted provenance marker %q: %s", marker, rec.Body.String())
		}
	}
	var staleDoc SpecSweepDocument
	if err := json.Unmarshal(rec.Body.Bytes(), &staleDoc); err != nil {
		t.Fatal(err)
	}
	if !staleDoc.Stale || staleDoc.StaleReason != summaryStaleReason ||
		staleDoc.InputCompleteness == nil || staleDoc.InputCompleteness.Status != InputStatusPartial {
		t.Fatalf("stale summary not marked stale/partial: %+v", staleDoc)
	}
	if staleDoc.Provenance.InventoryFilePath != "" {
		t.Fatalf("unsafe provenance path retained: %+v", staleDoc.Provenance)
	}

	future := summary
	future.GeneratedAt = "2099-01-01T00:00:00Z"
	future.Provenance.SweptAt = future.GeneratedAt
	futurePath := filepath.Join(t.TempDir(), "summary.json")
	futureBytes, _ := json.Marshal(future)
	if err := os.WriteFile(futurePath, futureBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	handler.WithSpecSweepSource(NewFileSpecSweepSource(futurePath, ""))
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/datapan/v1/coverage", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("future summary not rejected: HTTP=%d body=%s", rec.Code, rec.Body.String())
	}
}

func TestLookupNormalizesUntrustedTimestampAndSourceEvidence(t *testing.T) {
	now := time.Now().UTC()
	summary, _ := buildFreshSweepSummary(t, now)
	summaryPath := filepath.Join(t.TempDir(), "summary.json")
	summaryBytes, err := json.Marshal(summary)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(summaryPath, summaryBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	validUpdated := now.Add(-time.Hour).Format(time.RFC3339)
	invalidUpdated := "invalid-timestamp"
	futureUpdated := "2099-01-01T00:00:00Z"
	declaredHours := 24.0
	declaredThreshold := 48.0
	rows := []DatasetSweepResult{
		{
			DatasetID: "review-no-time", Source: "synthetic_payload_marker", Verdict: SpecVerdictHealthy, LabelKO: "정상",
			FreshnessVerified: true, Provisional: false, Confirmed: true, EvidenceState: "confirmed",
			PrimaryReason: "https://review.fixture.invalid/sample?tag=reason_marker", ReprobeClass: ReprobeClassNone,
			DefectCodes: []string{}, CadenceSource: CadenceSourceDeclared,
		},
		{
			DatasetID: "review-invalid-time", Source: "data_go_kr", Verdict: SpecVerdictHealthy, LabelKO: "정상",
			FreshnessVerified: true, Provisional: false, Confirmed: true, EvidenceState: "confirmed",
			PrimaryReason: "fresh_within_threshold", ReprobeClass: ReprobeClassNone,
			DefectCodes: []string{}, CadenceSource: CadenceSourceDeclared, LastUpdatedAt: &invalidUpdated,
		},
		{
			DatasetID: "review-future-time", Source: "data_go_kr", Verdict: SpecVerdictHealthy, LabelKO: "정상",
			FreshnessVerified: true, Provisional: false, Confirmed: true, EvidenceState: "confirmed",
			PrimaryReason: "fresh_within_threshold", ReprobeClass: ReprobeClassNone,
			DefectCodes: []string{}, CadenceSource: CadenceSourceDeclared, LastUpdatedAt: &futureUpdated,
		},
		{
			DatasetID: "review-marker-source", Source: "synthetic_payload_marker", Verdict: SpecVerdictHealthy, LabelKO: "정상",
			FreshnessVerified: true, Provisional: false, Confirmed: true, EvidenceState: "confirmed",
			PrimaryReason: "fresh_within_threshold", ReprobeClass: ReprobeClassNone,
			DefectCodes: []string{}, CadenceSource: CadenceSourceDeclared, LastUpdatedAt: &validUpdated,
		},
		{
			DatasetID: "review-valid", Source: "data_go_kr", Verdict: SpecVerdictHealthy, LabelKO: "정상",
			FreshnessVerified: true, Provisional: false, Confirmed: true, EvidenceState: "confirmed",
			PrimaryReason: "fresh_within_threshold", ReprobeClass: ReprobeClassNone,
			DefectCodes: []string{}, CadenceSource: CadenceSourceDeclared, LastUpdatedAt: &validUpdated,
			CadenceHours: &declaredHours, StallThresholdHours: &declaredThreshold,
		},
	}
	entriesPath := filepath.Join(t.TempDir(), "entries.ndjson")
	var lines []string
	for _, row := range rows {
		raw, err := json.Marshal(row)
		if err != nil {
			t.Fatal(err)
		}
		lines = append(lines, string(raw))
	}
	if err := os.WriteFile(entriesPath, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	handler, _ := NewPublicStatusHandler(staticStatusSource{}, []string{"https://status.statpan.com"})
	handler.WithSpecSweepSource(NewFileSpecSweepSource(summaryPath, entriesPath))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/datapan/v1/coverage/lookup?dataset_ids=review-no-time,review-invalid-time,review-future-time,review-marker-source,review-valid", nil))
	if rec.Code != http.StatusOK || schemas.ValidateHealthCoverageLookupV1(rec.Body.Bytes()) != nil {
		t.Fatalf("lookup failed: HTTP=%d body=%s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	for _, marker := range []string{"synthetic_payload_marker", "reason_marker", "invalid-timestamp", "2099-01-01T00:00:00Z"} {
		if strings.Contains(body, marker) {
			t.Fatalf("lookup leaked untrusted marker %q: %s", marker, body)
		}
	}
	var doc CoverageLookupDocument
	if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	byID := map[string]DatasetSweepResult{}
	for _, item := range doc.Results {
		byID[item.DatasetID] = item
	}
	for _, id := range []string{"review-no-time", "review-invalid-time", "review-future-time", "review-marker-source"} {
		got := byID[id]
		if got.Confirmed || !got.Provisional || got.EvidenceState != "provisional" || got.FreshnessVerified {
			t.Fatalf("untrusted lookup row %s remained confirmed/fresh: %+v", id, got)
		}
		if (id == "review-no-time" || id == "review-marker-source") && got.Source != "" {
			t.Fatalf("rejected lookup source %s was not cleared: %+v", id, got)
		}
		if id != "review-marker-source" && got.LastUpdatedAt != nil {
			t.Fatalf("invalid lookup timestamp %s was not cleared: %+v", id, got)
		}
	}
	if byID["review-valid"].Confirmed != true || byID["review-valid"].FreshnessVerified != true ||
		byID["review-valid"].Source != "data_go_kr" || byID["review-valid"].LastUpdatedAt == nil {
		t.Fatalf("valid real-data lookup row semantics changed: %+v", byID["review-valid"])
	}

	// A stale summary must also be visibly stale on lookup responses.
	staleSummary := summary
	staleSummary.GeneratedAt = "2020-01-01T00:00:00Z"
	staleSummary.Provenance.SweptAt = staleSummary.GeneratedAt
	stalePath := filepath.Join(t.TempDir(), "summary.json")
	staleBytes, _ := json.Marshal(staleSummary)
	if err := os.WriteFile(stalePath, staleBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	handler.WithSpecSweepSource(NewFileSpecSweepSource(stalePath, entriesPath))
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/datapan/v1/coverage/lookup?dataset_ids=review-valid", nil))
	if rec.Code != http.StatusOK || schemas.ValidateHealthCoverageLookupV1(rec.Body.Bytes()) != nil {
		t.Fatalf("stale lookup failed: HTTP=%d body=%s", rec.Code, rec.Body.String())
	}
	var staleLookup CoverageLookupDocument
	if err := json.Unmarshal(rec.Body.Bytes(), &staleLookup); err != nil {
		t.Fatal(err)
	}
	if !staleLookup.SweepStale || staleLookup.SweepStaleReason != summaryStaleReason {
		t.Fatalf("lookup from stale summary lacks stale indication: %+v", staleLookup)
	}

	// Even without a readable summary, a non-contract source marker is not
	// echoed or treated as confirmed evidence.
	handler.WithSpecSweepSource(NewFileSpecSweepSource("", entriesPath))
	rec = httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/datapan/v1/coverage/lookup?dataset_ids=review-marker-source,review-valid", nil))
	if rec.Code != http.StatusOK || schemas.ValidateHealthCoverageLookupV1(rec.Body.Bytes()) != nil {
		t.Fatalf("entries-only lookup failed: HTTP=%d body=%s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "synthetic_payload_marker") {
		t.Fatalf("entries-only lookup echoed marker source: %s", rec.Body.String())
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	for _, item := range doc.Results {
		if item.DatasetID == "review-marker-source" && (item.Source != "" || item.Confirmed || !item.Provisional) {
			t.Fatalf("entries-only marker source remained trusted: %+v", item)
		}
		if item.DatasetID == "review-valid" && (item.Source != "data_go_kr" || !item.Confirmed) {
			t.Fatalf("entries-only valid source damaged: %+v", item)
		}
	}
}

func writeSpecSweepFixtureFiles(t *testing.T, dir string, summary SpecSweepDocument, entries []DatasetSweepResult) (string, string) {
	t.Helper()
	summaryPath := filepath.Join(dir, "summary.json")
	summaryBytes, err := json.Marshal(summary)
	if err != nil {
		t.Fatalf("marshal summary: %v", err)
	}
	if err := os.WriteFile(summaryPath, summaryBytes, 0o600); err != nil {
		t.Fatalf("write summary: %v", err)
	}
	entriesPath := filepath.Join(dir, "entries.ndjson")
	lines := make([]string, 0, len(entries))
	for _, entry := range entries {
		raw, err := json.Marshal(entry)
		if err != nil {
			t.Fatalf("marshal entry: %v", err)
		}
		lines = append(lines, string(raw))
	}
	if err := os.WriteFile(entriesPath, []byte(strings.Join(lines, "\n")+"\n"), 0o600); err != nil {
		t.Fatalf("write entries: %v", err)
	}
	return summaryPath, entriesPath
}

func serveCoverageHandler(t *testing.T, summaryPath, entriesPath, target string) *httptest.ResponseRecorder {
	t.Helper()
	handler, _ := NewPublicStatusHandler(staticStatusSource{}, []string{"https://status.statpan.com"})
	handler.WithSpecSweepSource(NewFileSpecSweepSource(summaryPath, entriesPath))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, target, nil))
	return rec
}

func TestSummaryServeSanitizesAllUntrustedTextFields(t *testing.T) {
	now := time.Now().UTC()
	const marker = "SYNTHETIC_SUMMARY_TEXT_MARKER_188"
	summary, _ := buildFreshSweepSummary(t, now)
	summary.SourceRegistrySHA256 = marker
	summary.InventoryGeneratedAt = marker
	summary.BySource[0].Source = marker
	summary.FailedSources = []string{marker}
	summary.Metrics.ActualAvailabilityReason = marker
	summary.InputCompleteness.LivenessReason = marker
	summary.InputCompleteness.DependenciesReason = marker
	summary.ProvisionalBreakdown.Reasons = []string{marker, "fallback_365d_healthy"}
	summary.DirectRecheck.NoDirectRecheckReason = marker
	summary.ProviderIncidents = []ProviderIncident{{
		Host:             "https://" + marker + ".example/path?q=1",
		Organization:     "org_" + marker,
		ErrorType:        ExceptionTypeProviderNoResponse,
		AffectedCount:    1,
		SampleDatasetIDs: []string{marker, "data_go_kr:valid-sample-1"},
	}}
	summaryPath, entriesPath := writeSpecSweepFixtureFiles(t, t.TempDir(), summary, nil)
	rec := serveCoverageHandler(t, summaryPath, entriesPath, "/datapan/v1/coverage")
	if rec.Code != http.StatusOK || schemas.ValidateHealthSpecSweepV1(rec.Body.Bytes()) != nil {
		t.Fatalf("sanitized summary failed: HTTP=%d body=%s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	if strings.Contains(body, marker) {
		t.Fatalf("summary leaked synthetic text marker: %s", body)
	}
	var doc SpecSweepDocument
	if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	if doc.SourceRegistrySHA256 != "" || doc.InventoryGeneratedAt != "" {
		t.Fatalf("untrusted digest/time retained: %+v", doc)
	}
	if len(doc.BySource) != 1 || doc.BySource[0].Source != "unknown" || doc.BySource[0].Total != 1 {
		t.Fatalf("untrusted source name not safely canonicalized with counts retained: %+v", doc.BySource)
	}
	if len(doc.FailedSources) != 1 || doc.FailedSources[0] != "unknown" {
		t.Fatalf("untrusted failed source retained: %+v", doc.FailedSources)
	}
	if doc.Metrics.ActualAvailabilityReason != redactedReasonPlaceholder {
		t.Fatalf("untrusted availability reason retained: %q", doc.Metrics.ActualAvailabilityReason)
	}
	if doc.InputCompleteness.LivenessReason != "" || doc.InputCompleteness.DependenciesReason != "" {
		t.Fatalf("untrusted input reason retained: %+v", doc.InputCompleteness)
	}
	if len(doc.ProvisionalBreakdown.Reasons) != 1 || doc.ProvisionalBreakdown.Reasons[0] != "fallback_365d_healthy" {
		t.Fatalf("provisional reasons not filtered: %+v", doc.ProvisionalBreakdown.Reasons)
	}
	if doc.DirectRecheck.NoDirectRecheckReason != DirectRecheckReasonNotRecorded {
		t.Fatalf("untrusted direct recheck reason retained: %q", doc.DirectRecheck.NoDirectRecheckReason)
	}
	if len(doc.ProviderIncidents) != 1 || doc.ProviderIncidents[0].Host != "unknown-host" ||
		doc.ProviderIncidents[0].Organization != "" ||
		len(doc.ProviderIncidents[0].SampleDatasetIDs) != 1 ||
		doc.ProviderIncidents[0].SampleDatasetIDs[0] != "data_go_kr:valid-sample-1" {
		t.Fatalf("provider incident text not sanitized: %+v", doc.ProviderIncidents)
	}

	clean, _ := buildFreshSweepSummary(t, now)
	cleanPath, cleanEntries := writeSpecSweepFixtureFiles(t, t.TempDir(), clean, nil)
	cleanRec := serveCoverageHandler(t, cleanPath, cleanEntries, "/datapan/v1/coverage")
	if cleanRec.Code != http.StatusOK || schemas.ValidateHealthSpecSweepV1(cleanRec.Body.Bytes()) != nil {
		t.Fatalf("clean summary failed: HTTP=%d body=%s", cleanRec.Code, cleanRec.Body.String())
	}
	var cleanDoc SpecSweepDocument
	if err := json.Unmarshal(cleanRec.Body.Bytes(), &cleanDoc); err != nil {
		t.Fatal(err)
	}
	if cleanDoc.BySource[0].Source != "data_go_kr" || cleanDoc.Metrics.ActualAvailabilityReason != availabilityReasonProbes ||
		cleanDoc.DirectRecheck.NoDirectRecheckReason != DirectRecheckReasonNotRequested {
		t.Fatalf("legitimate summary fields were over-redacted: %+v", cleanDoc)
	}
}

func TestLookupFreshnessReconcilesDeclaredCadence(t *testing.T) {
	now := time.Now().UTC()
	summary, _ := buildFreshSweepSummary(t, now)
	floatPtr := func(v float64) *float64 { return &v }
	strPtr := func(v string) *string { return &v }
	recent := now.Add(-time.Hour).Format(time.RFC3339)
	old := now.Add(-5 * 365 * 24 * time.Hour).Format(time.RFC3339)
	cadence := 24.0
	threshold := 48.0
	declaredBasis := StalledBasisDeclaredCadence
	rows := []DatasetSweepResult{
		{
			DatasetID: "review-daily-fresh", Source: "data_go_kr", Verdict: SpecVerdictHealthy, LabelKO: "정상",
			FreshnessVerified: true, Confirmed: true, EvidenceState: "confirmed",
			PrimaryReason: "fresh_within_threshold", ReprobeClass: ReprobeClassNone, DefectCodes: []string{},
			CadenceSource: CadenceSourceDeclared, CadenceHours: floatPtr(cadence),
			StallThresholdHours: floatPtr(threshold), LastUpdatedAt: strPtr(recent),
		},
		{
			DatasetID: "review-daily-old", Source: "data_go_kr", Verdict: SpecVerdictHealthy, LabelKO: "정상",
			FreshnessVerified: true, Confirmed: true, EvidenceState: "confirmed",
			PrimaryReason: "fresh_within_threshold", ReprobeClass: ReprobeClassNone, DefectCodes: []string{},
			CadenceSource: CadenceSourceDeclared, CadenceHours: floatPtr(cadence),
			StallThresholdHours: floatPtr(threshold), LastUpdatedAt: strPtr(old),
		},
		{
			DatasetID: "review-daily-no-cadence", Source: "data_go_kr", Verdict: SpecVerdictHealthy, LabelKO: "정상",
			FreshnessVerified: true, Confirmed: true, EvidenceState: "confirmed",
			PrimaryReason: "fresh_within_threshold", ReprobeClass: ReprobeClassNone, DefectCodes: []string{},
			CadenceSource: CadenceSourceDeclared, LastUpdatedAt: strPtr(recent),
		},
		{
			DatasetID: "review-stalled-old", Source: "data_go_kr", Verdict: SpecVerdictStalled, LabelKO: "정체",
			FreshnessVerified: false, Confirmed: true, EvidenceState: "confirmed",
			PrimaryReason: "stalled_beyond_threshold", StalledBasis: strPtr(declaredBasis),
			ReprobeClass: ReprobeClassNone, DefectCodes: []string{}, CadenceSource: CadenceSourceDeclared,
			CadenceHours: floatPtr(cadence), StallThresholdHours: floatPtr(threshold), LastUpdatedAt: strPtr(old),
		},
		{
			DatasetID: "review-stalled-recent", Source: "data_go_kr", Verdict: SpecVerdictStalled, LabelKO: "정체",
			FreshnessVerified: false, Confirmed: true, EvidenceState: "confirmed",
			PrimaryReason: "stalled_beyond_threshold", StalledBasis: strPtr(declaredBasis),
			ReprobeClass: ReprobeClassNone, DefectCodes: []string{}, CadenceSource: CadenceSourceDeclared,
			CadenceHours: floatPtr(cadence), StallThresholdHours: floatPtr(threshold), LastUpdatedAt: strPtr(recent),
		},
		{
			DatasetID: "review-confirmed-false", Source: "data_go_kr", Verdict: SpecVerdictHealthy, LabelKO: "정상",
			FreshnessVerified: true, Confirmed: false, EvidenceState: "confirmed",
			PrimaryReason: "fresh_within_threshold", ReprobeClass: ReprobeClassNone, DefectCodes: []string{},
			CadenceSource: CadenceSourceDeclared, CadenceHours: floatPtr(cadence),
			StallThresholdHours: floatPtr(threshold), LastUpdatedAt: strPtr(recent),
		},
	}
	summaryPath, entriesPath := writeSpecSweepFixtureFiles(t, t.TempDir(), summary, rows)
	rec := serveCoverageHandler(t, summaryPath, entriesPath,
		"/datapan/v1/coverage/lookup?dataset_ids=review-daily-fresh,review-daily-old,review-daily-no-cadence,review-stalled-old,review-stalled-recent,review-confirmed-false")
	if rec.Code != http.StatusOK || schemas.ValidateHealthCoverageLookupV1(rec.Body.Bytes()) != nil {
		t.Fatalf("lookup failed: HTTP=%d body=%s", rec.Code, rec.Body.String())
	}
	var doc CoverageLookupDocument
	if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	byID := map[string]DatasetSweepResult{}
	for _, item := range doc.Results {
		byID[item.DatasetID] = item
	}
	if got := byID["review-daily-fresh"]; !got.Confirmed || got.Provisional || !got.FreshnessVerified || got.EvidenceState != "confirmed" {
		t.Fatalf("legitimate fresh daily row was demoted: %+v", got)
	}
	for _, id := range []string{"review-daily-old", "review-daily-no-cadence"} {
		got := byID[id]
		if got.Confirmed || !got.Provisional || got.FreshnessVerified || got.EvidenceState != "provisional" {
			t.Fatalf("stale or unverifiable declared healthy row served confirmed/fresh: %s %+v", id, got)
		}
	}
	if got := byID["review-stalled-old"]; !got.Confirmed || got.Provisional || got.FreshnessVerified || got.EvidenceState != "confirmed" {
		t.Fatalf("legitimate confirmed declared stall was demoted: %+v", got)
	}
	if got := byID["review-stalled-recent"]; got.Confirmed || !got.Provisional || got.EvidenceState != "provisional" {
		t.Fatalf("recent stalled row outside its cadence evidence served confirmed: %+v", got)
	}
	if got := byID["review-confirmed-false"]; got.Confirmed || !got.Provisional || got.FreshnessVerified || got.EvidenceState != "provisional" {
		t.Fatalf("unconfirmed row was promoted to confirmed/fresh: %+v", got)
	}
}

func TestLookupRejectsInvalidOrFutureSummary(t *testing.T) {
	now := time.Now().UTC()
	summary, _ := buildFreshSweepSummary(t, now)
	summary.GeneratedAt = "2099-01-01T00:00:00Z"
	summary.Provenance.SweptAt = summary.GeneratedAt
	cadence := 24.0
	threshold := 48.0
	recent := now.Add(-time.Hour).Format(time.RFC3339)
	rows := []DatasetSweepResult{{
		DatasetID: "review-future", Source: "data_go_kr", Verdict: SpecVerdictHealthy, LabelKO: "정상",
		FreshnessVerified: true, Confirmed: true, EvidenceState: "confirmed",
		PrimaryReason: "fresh_within_threshold", ReprobeClass: ReprobeClassNone, DefectCodes: []string{},
		CadenceSource: CadenceSourceDeclared, CadenceHours: &cadence, StallThresholdHours: &threshold,
		LastUpdatedAt: &recent,
	}}
	summaryPath, entriesPath := writeSpecSweepFixtureFiles(t, t.TempDir(), summary, rows)
	if rec := serveCoverageHandler(t, summaryPath, entriesPath, "/datapan/v1/coverage"); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("future summary route code=%d want 503", rec.Code)
	}
	rec := serveCoverageHandler(t, summaryPath, entriesPath, "/datapan/v1/coverage/lookup?dataset_ids=review-future")
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("lookup with rejected summary served HTTP=%d body=%s", rec.Code, rec.Body.String())
	}
	if strings.Contains(rec.Body.String(), "review-future") || strings.Contains(rec.Body.String(), `"confirmed":true`) {
		t.Fatalf("rejected summary lookup leaked confirmed entry: %s", rec.Body.String())
	}
}

func TestSummaryAndLookupMarkStaleLivenessInputAndCache(t *testing.T) {
	now := time.Now().UTC()
	summary, entries := buildFreshSweepSummary(t, now)
	recentLiveness := now.Add(-(23*time.Hour + 50*time.Minute)).Format(time.RFC3339)
	summary.GeneratedAt = now.Format(time.RFC3339)
	summary.Provenance.SweptAt = summary.GeneratedAt
	summary.InputCompleteness.Status = InputStatusComplete
	summary.InputCompleteness.LivenessRequested = true
	summary.InputCompleteness.LivenessComplete = true
	summary.InputCompleteness.LivenessPages = 2
	summary.InputCompleteness.LivenessGeneratedAtFirst = recentLiveness
	summary.InputCompleteness.LivenessGeneratedAtLast = recentLiveness
	summary.InputCompleteness.LivenessGeneratedAtConsistent = true
	summary.InputCompleteness.DependenciesRequested = true
	summary.InputCompleteness.DependenciesComplete = true
	summary.LivenessSummary.FetchComplete = true
	summaryPath, _ := writeSpecSweepFixtureFiles(t, t.TempDir(), summary, nil)

	src := NewFileSpecSweepSource(summaryPath, "")
	first, err := src.loadSummaryAt(now)
	if err != nil || first.Stale || first.InputCompleteness.Status != InputStatusComplete {
		t.Fatalf("fresh summary with recent liveness input mislabeled: stale=%t err=%v ic=%+v", first.Stale, err, first.InputCompleteness)
	}
	second, err := src.loadSummaryAt(now.Add(25 * time.Minute))
	if err != nil || !second.Stale || second.StaleReason != inputLivenessStaleReason ||
		second.InputCompleteness.Status != InputStatusPartial {
		t.Fatalf("cached summary did not become stale as liveness input aged: stale=%t reason=%q err=%v ic=%+v",
			second.Stale, second.StaleReason, err, second.InputCompleteness)
	}

	oldLiveness := now.Add(-14 * 24 * time.Hour).Format(time.RFC3339)
	summary.InputCompleteness.LivenessGeneratedAtFirst = oldLiveness
	summary.InputCompleteness.LivenessGeneratedAtLast = oldLiveness
	handler, _ := NewPublicStatusHandler(staticStatusSource{}, []string{"https://status.statpan.com"})
	oldSummaryPath, oldEntriesPath := writeSpecSweepFixtureFiles(t, t.TempDir(), summary, entries)
	handler.WithSpecSweepSource(NewFileSpecSweepSource(oldSummaryPath, oldEntriesPath))
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/datapan/v1/coverage", nil))
	if rec.Code != http.StatusOK || schemas.ValidateHealthSpecSweepV1(rec.Body.Bytes()) != nil {
		t.Fatalf("stale input summary failed: HTTP=%d body=%s", rec.Code, rec.Body.String())
	}
	var served SpecSweepDocument
	if err := json.Unmarshal(rec.Body.Bytes(), &served); err != nil {
		t.Fatal(err)
	}
	if !served.Stale || served.StaleReason != inputLivenessStaleReason ||
		served.InputCompleteness.Status != InputStatusPartial {
		t.Fatalf("14-day-old liveness input served fresh/complete: %+v", served)
	}
	lookupRec := httptest.NewRecorder()
	handler.ServeHTTP(lookupRec, httptest.NewRequest(http.MethodGet, "/datapan/v1/coverage/lookup?dataset_ids=data_go_kr:1", nil))
	if lookupRec.Code != http.StatusOK || schemas.ValidateHealthCoverageLookupV1(lookupRec.Body.Bytes()) != nil {
		t.Fatalf("stale lookup failed: HTTP=%d body=%s", lookupRec.Code, lookupRec.Body.String())
	}
	var lookup CoverageLookupDocument
	if err := json.Unmarshal(lookupRec.Body.Bytes(), &lookup); err != nil {
		t.Fatal(err)
	}
	if !lookup.SweepStale || lookup.SweepStaleReason != inputLivenessStaleReason {
		t.Fatalf("lookup from stale input summary lacks stale indication: %+v", lookup)
	}

	cadence := 24.0
	threshold := 48.0
	nearBoundary := now.Add(-47 * time.Hour).Format(time.RFC3339)
	entryRows := []DatasetSweepResult{{
		DatasetID: "review-cache-row", Source: "data_go_kr", Verdict: SpecVerdictHealthy, LabelKO: "정상",
		FreshnessVerified: true, Confirmed: true, EvidenceState: "confirmed",
		PrimaryReason: "fresh_within_threshold", ReprobeClass: ReprobeClassNone, DefectCodes: []string{},
		CadenceSource: CadenceSourceDeclared, CadenceHours: &cadence, StallThresholdHours: &threshold,
		LastUpdatedAt: &nearBoundary,
	}}
	_, cacheEntriesPath := writeSpecSweepFixtureFiles(t, t.TempDir(), summary, entryRows)
	entrySource := NewFileSpecSweepSource("", cacheEntriesPath)
	freshLookup, err := entrySource.Lookup(context.Background(), []string{"review-cache-row"}, now)
	if err != nil || len(freshLookup.Results) != 1 {
		t.Fatalf("cache boundary fresh lookup err=%v results=%+v", err, freshLookup.Results)
	}
	if got := freshLookup.Results[0]; !got.Confirmed || !got.FreshnessVerified || got.Provisional {
		t.Fatalf("within-threshold cached entry demoted: %+v", got)
	}
	agedLookup, err := entrySource.Lookup(context.Background(), []string{"review-cache-row"}, now.Add(2*time.Hour))
	if err != nil || len(agedLookup.Results) != 1 {
		t.Fatalf("cache boundary aged lookup err=%v results=%+v", err, agedLookup.Results)
	}
	if got := agedLookup.Results[0]; got.Confirmed || !got.Provisional || got.FreshnessVerified || got.EvidenceState != "provisional" {
		t.Fatalf("cached entry did not expire past its cadence threshold: %+v", got)
	}
}

func assertLookupMatchesSweepEntry(t *testing.T, want, got DatasetSweepResult) {
	t.Helper()
	strPtr := func(v *string) string {
		if v == nil {
			return "<nil>"
		}
		return *v
	}
	delta := func() string {
		return "sweep=" + want.DatasetID + " lookup=" + got.DatasetID +
			" verdict=" + want.Verdict + "/" + got.Verdict +
			" confirmed=" + boolText(want.Confirmed) + "/" + boolText(got.Confirmed) +
			" provisional=" + boolText(want.Provisional) + "/" + boolText(got.Provisional) +
			" fresh=" + boolText(want.FreshnessVerified) + "/" + boolText(got.FreshnessVerified) +
			" evidence=" + want.EvidenceState + "/" + got.EvidenceState +
			" reason=" + want.PrimaryReason + "/" + got.PrimaryReason +
			" cause=" + strPtr(want.MissingCause) + "/" + strPtr(got.MissingCause) +
			" basis=" + strPtr(want.StalledBasis) + "/" + strPtr(got.StalledBasis) +
			" updated=" + strPtr(want.LastUpdatedAt) + "/" + strPtr(got.LastUpdatedAt)
	}
	if got.Verdict != want.Verdict || got.Confirmed != want.Confirmed ||
		got.Provisional != want.Provisional || got.FreshnessVerified != want.FreshnessVerified ||
		got.EvidenceState != want.EvidenceState || got.PrimaryReason != want.PrimaryReason ||
		got.CadenceSource != want.CadenceSource ||
		strPtr(got.MissingCause) != strPtr(want.MissingCause) ||
		strPtr(got.StalledBasis) != strPtr(want.StalledBasis) ||
		strPtr(got.LastUpdatedAt) != strPtr(want.LastUpdatedAt) {
		t.Fatalf("lookup evidence disagrees with sweep entry: %s", delta())
	}
}

func boolText(v bool) string {
	if v {
		return "true"
	}
	return "false"
}

func TestFutureInventoryDatesCannotInflateConfirmedCoverage(t *testing.T) {
	now := time.Now().UTC()
	future := now.Add(14 * 24 * time.Hour).Format(time.RFC3339)
	stamp := now.Format(time.RFC3339)
	inv := SpecSweepInventory{
		SchemaVersion:        "datapan.health-coverage-inventory.v1",
		GeneratedAt:          now.Add(-time.Minute).Format(time.RFC3339),
		SourceRegistrySHA256: strings.Repeat("a", 64),
		Entries: []DatasetSpecInput{
			{ID: "data_go_kr:1", Source: "data_go_kr", UpdateCadence: "daily", Status: "active", OperationsCount: 1, LastUpdatedAt: future},
			{ID: "data_go_kr:2", Source: "data_go_kr", UpdateCadence: "daily", Status: "active", OperationsCount: 1, LastUpdatedAt: future},
			{ID: "data_go_kr:3", Source: "data_go_kr", UpdateCadence: "daily", Status: "active", OperationsCount: 1, LastUpdatedAt: future},
		},
	}
	liveness := map[string]DatasetLiveObservation{
		"data_go_kr:1": {Present: true, Status: LivenessStatusOperational},
		"data_go_kr:2": {Present: true, Status: LivenessStatusOperational},
		"data_go_kr:3": {Present: true, Status: LivenessStatusOperational},
	}
	inputs := SpecSweepInputs{
		LivenessRequested: true, LivenessComplete: true, LivenessPages: 3,
		LivenessGeneratedAtFirst: stamp, LivenessGeneratedAtLast: stamp,
		DependenciesRequested: true, DependenciesComplete: true,
	}
	report := RunSpecSweepWithInputs(inv, nil, liveness, SpecSweepCanarySummary{Total: 10, Operational: 10}, nil, 5, nil,
		RetryPolicy{MaxRetries: 0}, nil, now, time.Millisecond, 1, SpecAutomationScheduled, inputs)
	s := report.Summary
	if s.Metrics.ConfirmedHealthyCount != 0 || s.Metrics.ConfirmedJudgedCount != 0 ||
		s.Metrics.ProvisionalHealthyCount != 0 || s.VerdictCounts.Healthy != 0 ||
		s.VerdictCounts.MissingValue != 3 || s.MissingValueCauses.MissingUpdatedAt != 3 {
		t.Fatalf("14-day future inventory dates inflated confirmed coverage: metrics=%+v verdicts=%+v causes=%+v", s.Metrics, s.VerdictCounts, s.MissingValueCauses)
	}
	for _, entry := range report.Entries {
		if entry.Verdict != SpecVerdictMissingValue || entry.Confirmed || entry.Provisional || entry.FreshnessVerified ||
			entry.MissingCause == nil || *entry.MissingCause != MissingCauseMissingUpdatedAt || entry.LastUpdatedAt != nil {
			t.Fatalf("future-dated entry was trusted as coverage: %+v", entry)
		}
	}
	summaryBytes, err := json.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	if err := schemas.ValidateHealthSpecSweepV1(summaryBytes); err != nil {
		t.Fatalf("future-dated summary schema invalid: %v", err)
	}
	if gate := EvaluateSpecSweepGate(s, DefaultSpecSweepGatePolicy()); gate.Passed ||
		!strings.Contains(strings.Join(gate.FailedChecks, ";"), "gate_confirmed_ratio=0/3") {
		t.Fatalf("future-dated coverage passed gate: %+v", gate)
	}

	summaryPath, entriesPath := writeSpecSweepFixtureFiles(t, t.TempDir(), s, report.Entries)
	rec := serveCoverageHandler(t, summaryPath, entriesPath, "/datapan/v1/coverage")
	if rec.Code != http.StatusOK || schemas.ValidateHealthSpecSweepV1(rec.Body.Bytes()) != nil {
		t.Fatalf("summary route failed: HTTP=%d body=%s", rec.Code, rec.Body.String())
	}
	var served SpecSweepDocument
	if err := json.Unmarshal(rec.Body.Bytes(), &served); err != nil {
		t.Fatal(err)
	}
	if served.Metrics.ConfirmedHealthyCount != 0 || served.Metrics.ConfirmedJudgedCount != 0 ||
		EvaluateSpecSweepGate(served, DefaultSpecSweepGatePolicy()).Passed {
		t.Fatalf("served summary trusted future dates: %+v", served.Metrics)
	}

	lookupRec := serveCoverageHandler(t, summaryPath, entriesPath,
		"/datapan/v1/coverage/lookup?dataset_ids=data_go_kr:1,data_go_kr:2,data_go_kr:3")
	if lookupRec.Code != http.StatusOK || schemas.ValidateHealthCoverageLookupV1(lookupRec.Body.Bytes()) != nil {
		t.Fatalf("lookup route failed: HTTP=%d body=%s", lookupRec.Code, lookupRec.Body.String())
	}
	var lookup CoverageLookupDocument
	if err := json.Unmarshal(lookupRec.Body.Bytes(), &lookup); err != nil {
		t.Fatal(err)
	}
	if len(lookup.Results) != len(report.Entries) {
		t.Fatalf("lookup row count=%d want %d", len(lookup.Results), len(report.Entries))
	}
	byID := map[string]DatasetSweepResult{}
	for _, item := range lookup.Results {
		byID[item.DatasetID] = item
	}
	for _, want := range report.Entries {
		got, ok := byID[want.DatasetID]
		if !ok {
			t.Fatalf("lookup missing %s", want.DatasetID)
		}
		assertLookupMatchesSweepEntry(t, want, got)
	}

	// A positive current control proves the rejection is specific to future dates.
	currentInv := inv
	currentInv.Entries = nil
	for i := 1; i <= 3; i++ {
		currentInv.Entries = append(currentInv.Entries, DatasetSpecInput{
			ID: "data_go_kr:current-" + string(rune('0'+i)), Source: "data_go_kr",
			UpdateCadence: "daily", Status: "active", OperationsCount: 1,
			LastUpdatedAt: now.Add(-time.Hour).Format(time.RFC3339),
		})
	}
	currentLive := map[string]DatasetLiveObservation{}
	for _, entry := range currentInv.Entries {
		currentLive[entry.ID] = DatasetLiveObservation{Present: true, Status: LivenessStatusOperational}
	}
	currentReport := RunSpecSweepWithInputs(currentInv, nil, currentLive, SpecSweepCanarySummary{Total: 10, Operational: 10}, nil, 5, nil,
		RetryPolicy{MaxRetries: 0}, nil, now, time.Millisecond, 3, SpecAutomationScheduled, inputs)
	if gate := EvaluateSpecSweepGate(currentReport.Summary, DefaultSpecSweepGatePolicy()); !gate.Passed ||
		currentReport.Summary.Metrics.ConfirmedHealthyCount != 3 {
		t.Fatalf("current-timestamp positive control failed: gate=%+v metrics=%+v", gate, currentReport.Summary.Metrics)
	}
}

func TestDateOnlyUpdateAtUTCMidnight(t *testing.T) {
	const raw = "2027-01-01"
	parsed, ok := parseDatasetUpdatedAt(raw)
	midnight := time.Date(2027, 1, 1, 0, 0, 0, 0, time.UTC)
	if !ok || updatedAtWithinFutureBound(raw, parsed, midnight.Add(-time.Nanosecond)) ||
		!updatedAtWithinFutureBound(raw, parsed, midnight) {
		t.Fatal("date-only evidence must become admissible at UTC midnight")
	}
}

func TestSweepRejectsInvalidLivenessStatus(t *testing.T) {
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	inv := SpecSweepInventory{
		SchemaVersion:        "datapan.health-coverage-inventory.v1",
		GeneratedAt:          now.Add(-time.Minute).Format(time.RFC3339),
		SourceRegistrySHA256: strings.Repeat("a", 64),
		Entries: []DatasetSpecInput{{
			ID: "data_go_kr:1", Source: "data_go_kr", UpdateCadence: "daily", Status: "active",
			OperationsCount: 1, LastUpdatedAt: now.Add(-time.Hour).Format(time.RFC3339),
		}},
	}
	inputs := SpecSweepInputs{
		LivenessRequested: true, LivenessComplete: true, LivenessPages: 1,
		LivenessGeneratedAtFirst: now.Format(time.RFC3339), LivenessGeneratedAtLast: now.Format(time.RFC3339),
		DependenciesRequested: true, DependenciesComplete: true,
	}
	report := RunSpecSweepWithInputs(inv, nil,
		map[string]DatasetLiveObservation{"data_go_kr:1": {Present: true, Status: "unknown"}},
		SpecSweepCanarySummary{Total: 10, Operational: 10}, nil, 5, nil,
		RetryPolicy{MaxRetries: 0}, nil, now, time.Millisecond, 1, SpecAutomationScheduled, inputs)
	ic := report.Summary.InputCompleteness
	if ic == nil || ic.Status != InputStatusPartial || ic.LivenessComplete || ic.LivenessReason != InputReasonParseFailed {
		t.Fatalf("invalid liveness status not rejected: %+v", ic)
	}
	ls := report.Summary.LivenessSummary
	if ls.Joined != 0 || ls.Operational != 0 || ls.Expected != 1 || ls.Unjoined != 1 || ls.FetchComplete {
		t.Fatalf("invalid liveness status counted as joined: %+v", ls)
	}
	if gate := EvaluateSpecSweepGate(report.Summary, DefaultSpecSweepGatePolicy()); gate.Passed {
		t.Fatalf("invalid liveness status passed gate: %+v", gate)
	}
}

func TestPendingObservationIsNotExecutedEvidence(t *testing.T) {
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	inv := SpecSweepInventory{
		SchemaVersion:        "datapan.health-coverage-inventory.v1",
		GeneratedAt:          now.Add(-time.Minute).Format(time.RFC3339),
		SourceRegistrySHA256: strings.Repeat("a", 64),
		Entries: []DatasetSpecInput{{
			ID: "data_go_kr:1", Source: "data_go_kr", UpdateCadence: "daily", Status: "active",
			OperationsCount: 1, LastUpdatedAt: now.Add(-time.Hour).Format(time.RFC3339),
		}},
	}
	inputs := SpecSweepInputs{
		LivenessRequested: true, LivenessComplete: true, LivenessPages: 1,
		LivenessGeneratedAtFirst: now.Format(time.RFC3339), LivenessGeneratedAtLast: now.Format(time.RFC3339),
		DependenciesRequested: true, DependenciesComplete: true,
	}
	report := RunSpecSweepWithInputs(inv, nil,
		map[string]DatasetLiveObservation{"data_go_kr:1": {Present: true, Status: LivenessStatusPending, Reason: "HTTP_401_AUTH"}},
		SpecSweepCanarySummary{Total: 10, Operational: 10}, nil, 5, nil,
		RetryPolicy{MaxRetries: 0}, nil, now, time.Millisecond, 1, SpecAutomationScheduled, inputs)
	if ic := report.Summary.InputCompleteness; ic == nil || ic.LivenessComplete || ic.LivenessReason != InputReasonNoObservations {
		t.Error("all-pending feed must not establish observed liveness")
	}
	doc := consistentGateDoc()
	doc.LivenessSummary.Pending = doc.LivenessSummary.Joined
	doc.LivenessSummary.Operational = 0
	if EvaluateSpecSweepGate(doc, DefaultSpecSweepGatePolicy()).Passed {
		t.Error("all-pending snapshot passed gate")
	}
	ls := report.Summary.LivenessSummary
	if ls.Joined != 1 || ls.Pending != 1 || ls.Operational != 0 || ls.Degraded != 0 || ls.SpecBroken != 0 || ls.AuthGated != 0 {
		t.Fatalf("pending observation counted as executed evidence: %+v", ls)
	}
	if report.Summary.DefectCounts.MissingKey != 0 {
		t.Fatalf("pending observation implied missing key defect: %+v", report.Summary.DefectCounts)
	}
}

func TestSummaryServeAllowsCLIClockSkewWithoutWeakeningChronology(t *testing.T) {
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	fixture := func() SpecSweepDocument {
		doc, _ := buildFreshSweepSummary(t, now)
		doc.GeneratedAt = now.Format(time.RFC3339)
		doc.Provenance.SweptAt = doc.GeneratedAt
		return doc
	}

	accepted := []struct {
		name   string
		offset time.Duration
	}{
		{name: "within past", offset: -time.Minute},
		{name: "four minutes ahead", offset: 4 * time.Minute},
		{name: "five minute inclusive bound", offset: 5 * time.Minute},
	}
	for _, tc := range accepted {
		t.Run(tc.name, func(t *testing.T) {
			doc := fixture()
			stamp := now.Add(tc.offset).Format(time.RFC3339Nano)
			doc.InputCompleteness.LivenessPages = 2
			doc.InputCompleteness.LivenessGeneratedAtFirst = stamp
			doc.InputCompleteness.LivenessGeneratedAtLast = stamp
			doc.InputCompleteness.LivenessGeneratedAtConsistent = true
			if err := normalizeServedSummary(&doc, now); err != nil {
				t.Fatal(err)
			}
			ic := doc.InputCompleteness
			if ic.Status != InputStatusComplete || !ic.LivenessComplete || !ic.LivenessGeneratedAtConsistent ||
				ic.LivenessGeneratedAtFirst != stamp || ic.LivenessGeneratedAtLast != stamp ||
				!doc.LivenessSummary.FetchComplete || doc.Stale {
				t.Fatalf("CLI-accepted page skew rejected by public coverage: %+v stale=%v", ic, doc.Stale)
			}
		})
	}

	rejected := []struct {
		name                string
		first, last         string
		wantFirst, wantLast string
	}{
		{
			name:      "beyond five minute bound",
			first:     now.Add(5*time.Minute + time.Nanosecond).Format(time.RFC3339Nano),
			last:      now.Add(5*time.Minute + time.Nanosecond).Format(time.RFC3339Nano),
			wantFirst: "",
			wantLast:  "",
		},
		{
			name:      "mixed within and beyond bound",
			first:     now.Add(4 * time.Minute).Format(time.RFC3339Nano),
			last:      now.Add(5*time.Minute + time.Nanosecond).Format(time.RFC3339Nano),
			wantFirst: now.Add(4 * time.Minute).Format(time.RFC3339Nano),
			wantLast:  "",
		},
		{
			name:      "mismatched timestamps within bound",
			first:     now.Add(3 * time.Minute).Format(time.RFC3339Nano),
			last:      now.Add(4 * time.Minute).Format(time.RFC3339Nano),
			wantFirst: now.Add(3 * time.Minute).Format(time.RFC3339Nano),
			wantLast:  now.Add(4 * time.Minute).Format(time.RFC3339Nano),
		},
	}
	for _, tc := range rejected {
		t.Run(tc.name, func(t *testing.T) {
			doc := fixture()
			doc.InputCompleteness.LivenessPages = 2
			doc.InputCompleteness.LivenessGeneratedAtFirst = tc.first
			doc.InputCompleteness.LivenessGeneratedAtLast = tc.last
			doc.InputCompleteness.LivenessGeneratedAtConsistent = true
			if err := normalizeServedSummary(&doc, now); err != nil {
				t.Fatal(err)
			}
			ic := doc.InputCompleteness
			if ic.Status != InputStatusPartial || ic.LivenessComplete || ic.LivenessGeneratedAtConsistent || doc.LivenessSummary.FetchComplete {
				t.Fatalf("invalid chronological page times served complete: %+v", ic)
			}
			if ic.LivenessGeneratedAtFirst != tc.wantFirst || ic.LivenessGeneratedAtLast != tc.wantLast {
				t.Fatalf("chronological page timestamps normalized wrong: got (%q, %q) want (%q, %q)",
					ic.LivenessGeneratedAtFirst, ic.LivenessGeneratedAtLast, tc.wantFirst, tc.wantLast)
			}
		})
	}
}

func TestFutureUpdatedAtBoundariesMatchLookup(t *testing.T) {
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	missing := MissingCauseMissingUpdatedAt
	cases := []struct {
		name            string
		raw             string
		wantVerdict     string
		wantConfirmed   bool
		wantFresh       bool
		wantProvisional bool
		wantCause       *string
		wantTimestamp   bool
	}{
		{"recent past", now.Add(-time.Hour).Format(time.RFC3339), SpecVerdictHealthy, true, true, false, nil, true},
		{"future skew inclusive bound", now.Add(5 * time.Minute).Format(time.RFC3339), SpecVerdictHealthy, true, true, false, nil, true},
		{"future skew beyond bound", now.Add(5*time.Minute + time.Second).Format(time.RFC3339), SpecVerdictMissingValue, false, false, false, &missing, false},
		{"date-only today", now.Format(time.DateOnly), SpecVerdictHealthy, true, true, false, nil, true},
		{"date-only tomorrow", now.Add(24 * time.Hour).Format(time.DateOnly), SpecVerdictMissingValue, false, false, false, &missing, false},
		{"date-only day after tomorrow", now.Add(48 * time.Hour).Format(time.DateOnly), SpecVerdictMissingValue, false, false, false, &missing, false},
		{"far future", now.Add(14 * 24 * time.Hour).Format(time.RFC3339), SpecVerdictMissingValue, false, false, false, &missing, false},
		{"stale past beyond cadence", now.Add(-49 * time.Hour).Format(time.RFC3339), SpecVerdictStalled, true, false, false, nil, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			entry := DatasetSpecInput{
				ID: "data_go_kr:1", Source: "data_go_kr", UpdateCadence: "daily", Status: "active",
				OperationsCount: 1, LastUpdatedAt: tc.raw,
			}
			inv := SpecSweepInventory{
				SchemaVersion:        "datapan.health-coverage-inventory.v1",
				GeneratedAt:          now.Add(-time.Minute).Format(time.RFC3339),
				SourceRegistrySHA256: strings.Repeat("a", 64),
				Entries:              []DatasetSpecInput{entry},
			}
			liveness := map[string]DatasetLiveObservation{
				entry.ID: {Present: true, Status: LivenessStatusOperational},
			}
			inputs := SpecSweepInputs{
				LivenessRequested: true, LivenessComplete: true, LivenessPages: 1,
				LivenessGeneratedAtFirst: now.Format(time.RFC3339), LivenessGeneratedAtLast: now.Format(time.RFC3339),
				DependenciesRequested: true, DependenciesComplete: true,
			}
			report := RunSpecSweepWithInputs(inv, nil, liveness, SpecSweepCanarySummary{Total: 10, Operational: 10}, nil, 5, nil,
				RetryPolicy{MaxRetries: 0}, nil, now, time.Millisecond, 1, SpecAutomationScheduled, inputs)
			got := report.Entries[0]
			if got.Verdict != tc.wantVerdict || got.Confirmed != tc.wantConfirmed ||
				got.FreshnessVerified != tc.wantFresh || got.Provisional != tc.wantProvisional {
				t.Fatalf("unexpected verdict state for %q: %+v", tc.raw, got)
			}
			if tc.wantCause == nil {
				if got.MissingCause != nil {
					t.Fatalf("unexpected missing cause for %q: %+v", tc.raw, got)
				}
			} else if got.MissingCause == nil || *got.MissingCause != *tc.wantCause {
				t.Fatalf("missing cause for %q = %v want %q", tc.raw, got.MissingCause, *tc.wantCause)
			}
			if tc.wantTimestamp {
				if got.LastUpdatedAt == nil || *got.LastUpdatedAt != strings.TrimSpace(tc.raw) {
					t.Fatalf("credible timestamp for %q was discarded: %+v", tc.raw, got)
				}
			} else if got.LastUpdatedAt != nil {
				t.Fatalf("untrusted future timestamp for %q was retained: %+v", tc.raw, got)
			}
			summaryPath, entriesPath := writeSpecSweepFixtureFiles(t, t.TempDir(), report.Summary, report.Entries)
			lookup, err := NewFileSpecSweepSource(summaryPath, entriesPath).Lookup(context.Background(), []string{entry.ID}, now)
			if err != nil || len(lookup.Results) != 1 {
				t.Fatalf("boundary lookup failed: err=%v results=%+v", err, lookup.Results)
			}
			assertLookupMatchesSweepEntry(t, got, lookup.Results[0])
		})
	}
}
