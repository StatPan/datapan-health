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
		"data_go_kr:1": {Present: true, Status: LivenessStatusDegraded, Host: "data.uiryeong.go.kr", Organization: "경상남도 의령군", ReprobeAttempted: true, ReprobeClass: ReprobeClassNoResponse, ReprobeError: "timeout"},
		"data_go_kr:2": {Present: true, Status: LivenessStatusDegraded, Host: "data.uiryeong.go.kr", Organization: "경상남도 의령군", ReprobeAttempted: true, ReprobeClass: ReprobeClassNoResponse, ReprobeError: "timeout"},
		"data_go_kr:3": {Present: true, Status: LivenessStatusDegraded, Host: "data.geoje.go.kr", Organization: "경상남도 거제시", ReprobeAttempted: true, ReprobeClass: ReprobeClassBusinessError, ReprobeStatus: 200, ReprobeRaw: `{"header":{"resultCode":"99"}}`},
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
		GeneratedAt:           "2026-12-23T09:40:00Z",
		Metrics:               SpecSweepMetrics{JudgedRatePct: 96.18},
		ExceptionQueueSummary: ExceptionQueueSummary{ByType: ExceptionQueueByType{HTTPRetryExhausted: 0}},
		CanarySummary:         SpecSweepCanarySummary{Escalated: 0},
		ReprobeSummary:        SpecSweepReprobeSummary{URLDefect: 0, ProbeBlocked: 0},
		StalledBasis:          SpecSweepStalledBasis{ConnectionFailure: 35},
	}
	if res := EvaluateSpecSweepGate(good, policy); !res.Passed || len(res.FailedChecks) != 0 {
		t.Fatalf("expected gate pass, got %+v", res)
	}

	bad := SpecSweepDocument{
		GeneratedAt:           "2026-12-23T09:40:00Z",
		Metrics:               SpecSweepMetrics{JudgedRatePct: 90.0},
		ExceptionQueueSummary: ExceptionQueueSummary{ByType: ExceptionQueueByType{HTTPRetryExhausted: 1}},
		CanarySummary:         SpecSweepCanarySummary{Escalated: 2},
		ReprobeSummary:        SpecSweepReprobeSummary{URLDefect: 2, ProbeBlocked: 1},
		StalledBasis:          SpecSweepStalledBasis{ConnectionFailure: 60},
	}
	res := EvaluateSpecSweepGate(bad, policy)
	if res.Passed || len(res.FailedChecks) != 6 {
		t.Fatalf("expected 6 failed checks, got %+v", res)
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
