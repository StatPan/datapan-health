package health

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/StatPan/datapan-health/schemas"
	"github.com/andybalholm/brotli"
)

func strPtr(s string) *string { return &s }
func i64Ptr(v int64) *int64   { return &v }

func makeHealthyPipelineReceipt(now time.Time) *PipelineFreshnessReceipt {
	collect := now.Add(-2 * time.Hour).Format(time.RFC3339)
	project := now.Add(-1 * time.Hour).Format(time.RFC3339)
	dataDate := now.Add(-24 * time.Hour).Format("2006-01-02")
	recentTS := now.Add(-2 * time.Hour).Format(time.RFC3339)
	return &PipelineFreshnessReceipt{
		SchemaVersion: PipelineFreshnessReceiptSchemaVersion,
		ReportedAt:    now.Add(-5 * time.Minute).Format(time.RFC3339),
		Domains: []PipelineDomainReceipt{
			{Domain: "fsc", ScheduleState: PipelineScheduleActive, LastCollectOKAt: strPtr(collect), LastProjectOKAt: strPtr(project), LatestDataDate: strPtr(dataDate), ProjectedRowsPositive: true, LastContentChangedAt: strPtr(recentTS), MaxDataTimestamp: strPtr(recentTS), RowCount: i64Ptr(1200), PreviousRowCount: i64Ptr(1190), RedactedNote: "none"},
			{Domain: "macro", ScheduleState: PipelineScheduleActive, LastCollectOKAt: strPtr(collect), LastProjectOKAt: strPtr(project), LatestDataDate: strPtr(dataDate), ProjectedRowsPositive: true, LastContentChangedAt: strPtr(recentTS), MaxDataTimestamp: strPtr(recentTS), RowCount: i64Ptr(300), PreviousRowCount: i64Ptr(295), RedactedNote: "none"},
			{Domain: "camping", ScheduleState: PipelineScheduleActive, LastCollectOKAt: strPtr(collect), LastProjectOKAt: strPtr(project), LatestDataDate: strPtr(dataDate), ProjectedRowsPositive: true, LastContentChangedAt: strPtr(recentTS), MaxDataTimestamp: strPtr(recentTS), RowCount: i64Ptr(4200), PreviousRowCount: i64Ptr(4198), RedactedNote: "none"},
			{Domain: "weather", ScheduleState: PipelineScheduleActive, LastCollectOKAt: strPtr(collect), LastProjectOKAt: strPtr(project), LatestDataDate: strPtr(now.Format("2006-01-02")), ProjectedRowsPositive: true, LastContentChangedAt: strPtr(recentTS), MaxDataTimestamp: strPtr(recentTS), RowCount: i64Ptr(840), PreviousRowCount: i64Ptr(810), RedactedNote: "none"},
			{Domain: "assembly", ScheduleState: PipelineSchedulePaused, LastCollectOKAt: nil, LastProjectOKAt: nil, LatestDataDate: nil, ProjectedRowsPositive: false, RedactedNote: "paused_by_policy"},
		},
	}
}

func assertValidPipelineStatus(t *testing.T, doc PipelineFreshnessStatusDocument) {
	t.Helper()
	raw, err := json.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal status: %v", err)
	}
	if err := schemas.ValidatePipelineFreshnessStatusV1(raw); err != nil {
		t.Fatalf("ValidatePipelineFreshnessStatusV1 failed: %v\njson=%s", err, string(raw))
	}
}

func TestPipelineFreshnessHealthyAndPaused(t *testing.T) {
	now := time.Date(2026, 12, 23, 3, 0, 0, 0, time.UTC)
	doc := EvaluatePipelineFreshness(makeHealthyPipelineReceipt(now), nil, now)
	assertValidPipelineStatus(t, doc)
	if doc.ReceiptState != PipelineReceiptStateFresh || doc.OverallState != PipelineOverallHealthy || !doc.GatePassed {
		t.Fatalf("unexpected state: receipt=%s overall=%s gate=%v blocked=%v", doc.ReceiptState, doc.OverallState, doc.GatePassed, doc.BlockedDomains)
	}
	if doc.Summary.Healthy != 4 || doc.Summary.Paused != 1 || doc.Summary.Warn != 0 || doc.Summary.Critical != 0 || doc.Summary.Unknown != 0 {
		t.Fatalf("unexpected summary: %+v", doc.Summary)
	}
}

func TestPipelineFreshnessDetectsProjectionStalledAndLag(t *testing.T) {
	now := time.Date(2026, 12, 23, 3, 0, 0, 0, time.UTC)
	receipt := makeHealthyPipelineReceipt(now)
	// fsc: Prefect collect succeeded 1h ago, DB projection stuck in September -> critical projection_stalled
	receipt.Domains[0].LastCollectOKAt = strPtr(now.Add(-1 * time.Hour).Format(time.RFC3339))
	receipt.Domains[0].LastProjectOKAt = strPtr("2026-09-15T00:00:00Z")
	receipt.Domains[0].LatestDataDate = strPtr("2026-09-14")
	// macro: collect 1h ago, project 9h ago (> 6h warn lag) -> warn projection_lag
	receipt.Domains[1].LastCollectOKAt = strPtr(now.Add(-1 * time.Hour).Format(time.RFC3339))
	receipt.Domains[1].LastProjectOKAt = strPtr(now.Add(-9 * time.Hour).Format(time.RFC3339))

	doc := EvaluatePipelineFreshness(receipt, nil, now)
	assertValidPipelineStatus(t, doc)
	if doc.OverallState != PipelineOverallCritical || doc.GatePassed {
		t.Fatalf("expected critical/blocked overall state, got %s gate=%v", doc.OverallState, doc.GatePassed)
	}
	byDomain := map[string]PipelineDomainStatus{}
	for _, d := range doc.Domains {
		byDomain[d.Domain] = d
	}
	if byDomain["fsc"].State != PipelineStateProjectionStalled || byDomain["fsc"].Severity != PipelineSeverityCritical {
		t.Fatalf("expected fsc projection_stalled/critical, got %+v", byDomain["fsc"])
	}
	if byDomain["macro"].State != PipelineStateProjectionLag || byDomain["macro"].Severity != PipelineSeverityWarn {
		t.Fatalf("expected macro projection_lag/warn, got %+v", byDomain["macro"])
	}
}

func TestPipelineFreshnessDetectsDataDateStalledAndEmptyRows(t *testing.T) {
	now := time.Date(2026, 12, 23, 3, 0, 0, 0, time.UTC)
	receipt := makeHealthyPipelineReceipt(now)
	// fsc: collect & project both recent, but latest_data_date is 10 days old -> critical data_date_stalled
	receipt.Domains[0].LatestDataDate = strPtr(now.Add(-10 * 24 * time.Hour).Format("2006-01-02"))
	// camping: fresh timestamps and date, but projected_rows_positive=false -> warn data_date_stalled
	receipt.Domains[2].ProjectedRowsPositive = false

	doc := EvaluatePipelineFreshness(receipt, nil, now)
	assertValidPipelineStatus(t, doc)
	byDomain := map[string]PipelineDomainStatus{}
	for _, d := range doc.Domains {
		byDomain[d.Domain] = d
	}
	if byDomain["fsc"].State != PipelineStateDataDateStalled || byDomain["fsc"].Severity != PipelineSeverityCritical {
		t.Fatalf("expected fsc data_date_stalled/critical, got %+v", byDomain["fsc"])
	}
	if byDomain["camping"].State != PipelineStateDataDateStalled || byDomain["camping"].Severity != PipelineSeverityWarn || byDomain["camping"].Reason != "projected_rows_empty" {
		t.Fatalf("expected camping projected_rows_empty/warn, got %+v", byDomain["camping"])
	}
}

func TestPipelineFreshnessReceiptStaleAndFailClosed(t *testing.T) {
	now := time.Date(2026, 12, 23, 3, 0, 0, 0, time.UTC)
	staleReceipt := makeHealthyPipelineReceipt(now)
	staleReceipt.ReportedAt = now.Add(-45 * time.Minute).Format(time.RFC3339)
	docStale := EvaluatePipelineFreshness(staleReceipt, nil, now)
	assertValidPipelineStatus(t, docStale)
	if docStale.ReceiptState != PipelineReceiptStateStale || docStale.OverallState != PipelineOverallDegraded || docStale.GatePassed {
		t.Fatalf("expected stale/degraded/blocked, got %s/%s gate=%v", docStale.ReceiptState, docStale.OverallState, docStale.GatePassed)
	}

	docMissing := EvaluatePipelineFreshness(nil, ErrPipelineReceiptUnavailable, now)
	assertValidPipelineStatus(t, docMissing)
	if docMissing.ReceiptState != PipelineReceiptStateUnavailable || docMissing.OverallState != PipelineOverallUnknown || docMissing.Summary.Unknown != 5 || docMissing.GatePassed {
		t.Fatalf("expected unavailable/unknown(5)/blocked, got %+v", docMissing)
	}

	tmp := filepath.Join(t.TempDir(), "receipt.json")
	if err := os.WriteFile(tmp, []byte(`{"schema_version":"datapan.pipeline-freshness-receipt.v1","reported_at":"2026-12-23T02:55:00Z","db_dsn":"postgres://secret","domains":[]}`), 0600); err != nil {
		t.Fatalf("write temp receipt: %v", err)
	}
	src := NewFilePipelineFreshnessSource(tmp)
	_, err := src.Receipt(t.Context())
	if err != ErrPipelineReceiptInvalid {
		t.Fatalf("expected ErrPipelineReceiptInvalid for extra secret field, got %v", err)
	}
	docInvalid := EvaluatePipelineFreshness(nil, err, now)
	assertValidPipelineStatus(t, docInvalid)
	if docInvalid.ReceiptState != PipelineReceiptStateInvalid || docInvalid.Summary.Unknown != 5 || docInvalid.GatePassed {
		t.Fatalf("expected invalid/unknown(5)/blocked, got %+v", docInvalid)
	}
}

func TestPipelineFreshnessHTTPEndpointContract(t *testing.T) {
	now := time.Now().UTC()
	receipt := makeHealthyPipelineReceipt(now)
	pubSource := livenessTestPublicSource{
		doc: PublicStatusDocument{SchemaVersion: PublicStatusSchemaVersion, GeneratedAt: now, Operations: []PublicOperationStatus{}},
	}
	handler, err := NewPublicStatusHandler(pubSource, []string{"https://datapan.statpan.com"})
	if err != nil {
		t.Fatalf("NewPublicStatusHandler: %v", err)
	}
	handler.WithPipelineFreshnessSource(StaticPipelineFreshnessSource{Doc: receipt})

	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/datapan/v1/pipelines", nil)
	req.Header.Set("Origin", "https://datapan.statpan.com")
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /datapan/v1/pipelines status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("Access-Control-Allow-Origin") != "https://datapan.statpan.com" {
		t.Fatalf("missing CORS header")
	}
	if rec.Header().Get("Vary") != "Origin, Accept, Accept-Encoding" {
		t.Fatalf("unexpected Vary=%q", rec.Header().Get("Vary"))
	}
	if err := schemas.ValidatePipelineFreshnessStatusV1(rec.Body.Bytes()); err != nil {
		t.Fatalf("schema validation failed: %v", err)
	}
	rawBody := rec.Body.Bytes()

	recGz := httptest.NewRecorder()
	reqGz := httptest.NewRequest(http.MethodGet, "/datapan/v1/pipelines", nil)
	reqGz.Header.Set("Accept-Encoding", "gzip")
	handler.ServeHTTP(recGz, reqGz)
	if recGz.Code != http.StatusOK || recGz.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("gzip failed: code=%d enc=%q", recGz.Code, recGz.Header().Get("Content-Encoding"))
	}
	gr, err := gzip.NewReader(bytes.NewReader(recGz.Body.Bytes()))
	if err != nil {
		t.Fatalf("gzip.NewReader: %v", err)
	}
	decodedGz, _ := io.ReadAll(gr)
	_ = gr.Close()
	if !bytes.Equal(decodedGz, rawBody) {
		t.Fatalf("gzip payload mismatch")
	}
	rec304 := httptest.NewRecorder()
	req304 := httptest.NewRequest(http.MethodGet, "/datapan/v1/pipelines", nil)
	req304.Header.Set("Accept-Encoding", "gzip")
	req304.Header.Set("If-None-Match", recGz.Header().Get("ETag"))
	handler.ServeHTTP(rec304, req304)
	if rec304.Code != http.StatusNotModified {
		t.Fatalf("expected 304, got %d", rec304.Code)
	}

	recBr := httptest.NewRecorder()
	reqBr := httptest.NewRequest(http.MethodGet, "/datapan/v1/pipelines", nil)
	reqBr.Header.Set("Accept-Encoding", "br")
	handler.ServeHTTP(recBr, reqBr)
	if recBr.Code != http.StatusOK || recBr.Header().Get("Content-Encoding") != "br" {
		t.Fatalf("br failed: code=%d enc=%q", recBr.Code, recBr.Header().Get("Content-Encoding"))
	}
	decodedBr, _ := io.ReadAll(brotli.NewReader(bytes.NewReader(recBr.Body.Bytes())))
	if !bytes.Equal(decodedBr, rawBody) {
		t.Fatalf("br payload mismatch")
	}

	recQ := httptest.NewRecorder()
	handler.ServeHTTP(recQ, httptest.NewRequest(http.MethodGet, "/datapan/v1/pipelines?domain=fsc", nil))
	if recQ.Code != http.StatusNotFound {
		t.Fatalf("expected 404 on query string, got %d", recQ.Code)
	}

	emptyHandler, err := NewPublicStatusHandler(pubSource, []string{"https://datapan.statpan.com"})
	if err != nil {
		t.Fatalf("NewPublicStatusHandler: %v", err)
	}
	recUnconf := httptest.NewRecorder()
	emptyHandler.ServeHTTP(recUnconf, httptest.NewRequest(http.MethodGet, "/datapan/v1/pipelines", nil))
	if recUnconf.Code != http.StatusOK {
		t.Fatalf("expected 200 fail-closed unknown, got %d", recUnconf.Code)
	}
	var unconf PipelineFreshnessStatusDocument
	if err := json.Unmarshal(recUnconf.Body.Bytes(), &unconf); err != nil {
		t.Fatalf("unmarshal unconfigured: %v", err)
	}
	if unconf.ReceiptState != PipelineReceiptStateUnavailable || unconf.OverallState != PipelineOverallUnknown || unconf.Summary.Unknown != 5 || unconf.GatePassed {
		t.Fatalf("unexpected unconfigured response: %+v", unconf)
	}
}
