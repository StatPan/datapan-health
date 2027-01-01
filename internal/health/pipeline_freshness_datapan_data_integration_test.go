package health

import (
	"bytes"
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

const pipelineFreshnessFixtureDir = "../../testdata/pipeline-freshness"

// writeDatapanDataFixture writes one real exporter fixture after shifting its
// source timestamps relative to a fixed anchor to the test clock. The receipt
// shape and every content value come unchanged from the datapan-data
// export_pipeline_freshness.py fixture.
func writeDatapanDataFixture(t *testing.T, fixtureName string, now time.Time, reportedAge time.Duration) string {
	t.Helper()
	raw := mustRead(t, filepath.Join(pipelineFreshnessFixtureDir, fixtureName))
	if err := schemas.ValidatePipelineFreshnessReceiptV1(raw); err != nil {
		t.Fatalf("raw fixture %s invalid: %v", fixtureName, err)
	}

	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var doc map[string]any
	if err := dec.Decode(&doc); err != nil {
		t.Fatalf("decode fixture %s: %v", fixtureName, err)
	}
	anchorText, ok := doc["reported_at"].(string)
	if !ok {
		t.Fatalf("fixture %s missing reported_at", fixtureName)
	}
	anchor, err := time.Parse(time.RFC3339, anchorText)
	if err != nil {
		t.Fatalf("parse fixture reported_at %q: %v", anchorText, err)
	}
	targetReported := now.UTC().Add(-reportedAge)
	delta := targetReported.Sub(anchor.UTC())
	doc["reported_at"] = targetReported.Format(time.RFC3339)

	domains, ok := doc["domains"].([]any)
	if !ok {
		t.Fatalf("fixture %s missing domains", fixtureName)
	}
	anchorDate := time.Date(anchor.UTC().Year(), anchor.UTC().Month(), anchor.UTC().Day(), 0, 0, 0, 0, time.UTC)
	targetDate := time.Date(targetReported.Year(), targetReported.Month(), targetReported.Day(), 0, 0, 0, 0, time.UTC)
	for _, rawDomain := range domains {
		domain, ok := rawDomain.(map[string]any)
		if !ok {
			t.Fatalf("fixture %s domain entry is not an object", fixtureName)
		}
		for _, field := range []string{
			"last_collect_ok_at",
			"last_project_ok_at",
			"last_content_changed_at",
			"max_data_timestamp",
		} {
			value, ok := domain[field].(string)
			if !ok {
				continue
			}
			parsed, err := time.Parse(time.RFC3339, value)
			if err != nil {
				t.Fatalf("parse fixture %s.%s %q: %v", fixtureName, field, value, err)
			}
			domain[field] = parsed.Add(delta).UTC().Format(time.RFC3339)
		}
		if dateText, ok := domain["latest_data_date"].(string); ok {
			parsedDate, err := time.Parse("2006-01-02", dateText)
			if err != nil {
				t.Fatalf("parse fixture %s.latest_data_date %q: %v", fixtureName, dateText, err)
			}
			ageDays := int(anchorDate.Sub(parsedDate).Hours() / 24)
			domain["latest_data_date"] = targetDate.AddDate(0, 0, -ageDays).Format("2006-01-02")
		}
	}

	normalized, err := json.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal normalized fixture %s: %v", fixtureName, err)
	}
	normalized = append(normalized, '\n')
	if err := schemas.ValidatePipelineFreshnessReceiptV1(normalized); err != nil {
		t.Fatalf("normalized fixture %s invalid: %v", fixtureName, err)
	}

	path := filepath.Join(t.TempDir(), "pipeline-freshness-receipt.v1.json")
	if err := os.WriteFile(path, normalized, 0o600); err != nil {
		t.Fatalf("write normalized fixture: %v", err)
	}
	return path
}

func newPipelineHTTPHandler(t *testing.T, pipelineSource PipelineFreshnessSource, services ServiceStatusDocument) *PublicStatusHandler {
	t.Helper()
	now := time.Now().UTC()
	pubSource := livenessTestPublicSource{
		doc: PublicStatusDocument{
			SchemaVersion: PublicStatusSchemaVersion,
			GeneratedAt:   now,
			Operations:    []PublicOperationStatus{},
		},
	}
	handler, err := NewPublicStatusHandler(pubSource, []string{"https://datapan.statpan.com"})
	if err != nil {
		t.Fatalf("NewPublicStatusHandler: %v", err)
	}
	if pipelineSource != nil {
		handler.WithPipelineFreshnessSource(pipelineSource)
	}
	handler.WithServiceStatusSource(StaticOwnedServiceStatusSource{Doc: services})
	return handler
}

func TestDatapanDataExporterFixturesMatchStrictShape(t *testing.T) {
	topLevelKeys := map[string]bool{
		"schema_version": true,
		"reported_at":    true,
		"domains":        true,
	}
	domainKeys := map[string]bool{
		"domain":                  true,
		"schedule_state":          true,
		"last_collect_ok_at":      true,
		"last_project_ok_at":      true,
		"latest_data_date":        true,
		"projected_rows_positive": true,
		"content_sha256":          true,
		"previous_content_sha256": true,
		"last_content_changed_at": true,
		"max_data_timestamp":      true,
		"row_count":               true,
		"previous_row_count":      true,
		"redacted_note":           true,
	}

	for _, fixtureName := range []string{"fresh.json", "unprojected-rows.json", "missing-projection.json"} {
		t.Run(fixtureName, func(t *testing.T) {
			raw := mustRead(t, filepath.Join(pipelineFreshnessFixtureDir, fixtureName))
			if err := schemas.ValidatePipelineFreshnessReceiptV1(raw); err != nil {
				t.Fatalf("ValidatePipelineFreshnessReceiptV1: %v", err)
			}
			dec := json.NewDecoder(bytes.NewReader(raw))
			dec.UseNumber()
			var doc map[string]any
			if err := dec.Decode(&doc); err != nil {
				t.Fatalf("decode fixture: %v", err)
			}
			if len(doc) != len(topLevelKeys) {
				t.Fatalf("top-level keys=%v, want exact %v", doc, topLevelKeys)
			}
			for key := range topLevelKeys {
				if _, ok := doc[key]; !ok {
					t.Fatalf("missing top-level key %q", key)
				}
			}
			domains, ok := doc["domains"].([]any)
			if !ok || len(domains) != len(trackedPipelineDomains) {
				t.Fatalf("domains=%T len=%d, want five tracked domains", doc["domains"], len(domains))
			}
			seen := make(map[string]bool, len(domains))
			for _, rawDomain := range domains {
				entry, ok := rawDomain.(map[string]any)
				if !ok || len(entry) != len(domainKeys) {
					t.Fatalf("domain entry keys=%v, want %d exact exporter keys", rawDomain, len(domainKeys))
				}
				for key := range domainKeys {
					if _, ok := entry[key]; !ok {
						t.Fatalf("domain entry missing exporter key %q", key)
					}
				}
				domain, _ := entry["domain"].(string)
				seen[domain] = true
			}
			for _, domain := range trackedPipelineDomains {
				if !seen[domain] {
					t.Fatalf("fixture missing tracked domain %q", domain)
				}
			}
		})
	}

	var fresh PipelineFreshnessReceipt
	if err := json.Unmarshal(mustRead(t, filepath.Join(pipelineFreshnessFixtureDir, "fresh.json")), &fresh); err != nil {
		t.Fatalf("decode fresh fixture: %v", err)
	}
	for _, domain := range fresh.Domains {
		if domain.Domain == "weather" {
			if domain.LastProjectOKAt == nil || *domain.LastProjectOKAt != "2026-12-26T01:30:00Z" {
				t.Fatalf("weather last_project_ok_at=%v, want apply-20261226T0130Z slot", domain.LastProjectOKAt)
			}
		}
	}
}

func TestDatapanDataFreshReceiptAndHealthyServiceAxisPassGate(t *testing.T) {
	now := time.Now().UTC()
	path := writeDatapanDataFixture(t, "fresh.json", now, 5*time.Minute)
	handler := newPipelineHTTPHandler(t, NewFilePipelineFreshnessSource(path), makeHealthyOwnedServicesDoc(now))

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/datapan/v1/pipelines", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /datapan/v1/pipelines status=%d body=%s", rec.Code, rec.Body.String())
	}
	if err := schemas.ValidatePipelineFreshnessStatusV1(rec.Body.Bytes()); err != nil {
		t.Fatalf("pipeline status schema: %v", err)
	}
	var status PipelineFreshnessStatusDocument
	if err := json.Unmarshal(rec.Body.Bytes(), &status); err != nil {
		t.Fatalf("decode pipeline status: %v", err)
	}
	if status.ReceiptState != PipelineReceiptStateFresh || status.OverallState != PipelineOverallHealthy || !status.GatePassed || status.Summary.Healthy != len(trackedPipelineDomains) {
		t.Fatalf("unexpected fresh pipeline status: receipt=%s overall=%s gate=%v summary=%+v blocked=%v", status.ReceiptState, status.OverallState, status.GatePassed, status.Summary, status.BlockedDomains)
	}

	for _, target := range []string{
		"/datapan/v1/pipelines/gate",
		"/datapan/v1/pipelines/gate?domains=weather,camping",
	} {
		t.Run(target, func(t *testing.T) {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, target, nil))
			if rec.Code != http.StatusOK {
				t.Fatalf("GET %s status=%d body=%s", target, rec.Code, rec.Body.String())
			}
			if got := rec.Header().Get("Cache-Control"); got != "no-store" {
				t.Fatalf("Cache-Control=%q, want no-store", got)
			}
			if err := schemas.ValidatePipelineReleaseGateV1(rec.Body.Bytes()); err != nil {
				t.Fatalf("gate schema: %v", err)
			}
			var gate PipelineReleaseGateDocument
			if err := json.Unmarshal(rec.Body.Bytes(), &gate); err != nil {
				t.Fatalf("decode gate: %v", err)
			}
			if !gate.GatePassed || gate.FailureAxis != "none" || !gate.ServiceAxis.Passed || !gate.DataAxis.Passed {
				t.Fatalf("unexpected gate result: %+v", gate)
			}
		})
	}
}

func TestPublicPipelinesRouteNegotiatesReleaseGateAndMissingReceiptIsUnknownNot404(t *testing.T) {
	now := time.Now().UTC()
	missingPath := filepath.Join(t.TempDir(), "pipeline-freshness-receipt.v1.json")
	handler := newPipelineHTTPHandler(t, NewFilePipelineFreshnessSource(missingPath), makeHealthyOwnedServicesDoc(now))

	// The public status edge exposes only /datapan/v1/pipelines (exact path,
	// no query). With the release-gate media type, a missing receipt must yield
	// the same fail-closed 503 verdict document rather than a 404.
	gateReq := httptest.NewRequest(http.MethodGet, "/datapan/v1/pipelines", nil)
	gateReq.Header.Set("Accept", PipelineReleaseGateMediaType)
	gateRec := httptest.NewRecorder()
	handler.ServeHTTP(gateRec, gateReq)
	if gateRec.Code != http.StatusServiceUnavailable {
		t.Fatalf("GET /datapan/v1/pipelines (gate Accept) status=%d body=%s, want 503", gateRec.Code, gateRec.Body.String())
	}
	if got := gateRec.Header().Get("Cache-Control"); got != "no-store" {
		t.Fatalf("Cache-Control=%q, want no-store", got)
	}
	if got := gateRec.Header().Get("Vary"); !strings.Contains(got, "Accept") {
		t.Fatalf("Vary=%q, want Accept", got)
	}
	if err := schemas.ValidatePipelineReleaseGateV1(gateRec.Body.Bytes()); err != nil {
		t.Fatalf("gate schema: %v", err)
	}
	var gate PipelineReleaseGateDocument
	if err := json.Unmarshal(gateRec.Body.Bytes(), &gate); err != nil {
		t.Fatalf("decode gate: %v", err)
	}
	if gate.GatePassed || gate.FailureAxis != "data_only" || gate.ReceiptState != PipelineReceiptStateUnavailable ||
		!gate.ServiceAxis.Passed || gate.DataAxis.Passed {
		t.Fatalf("unexpected missing-receipt gate: %+v", gate)
	}
	for _, domain := range trackedPipelineDomains {
		if gate.Reasons[domain] != "unknown:receipt_unavailable" {
			t.Fatalf("gate reason[%s]=%q, want unknown:receipt_unavailable", domain, gate.Reasons[domain])
		}
	}

	headReq := httptest.NewRequest(http.MethodHead, "/datapan/v1/pipelines", nil)
	headReq.Header.Set("Accept", PipelineReleaseGateMediaType)
	headRec := httptest.NewRecorder()
	handler.ServeHTTP(headRec, headReq)
	if headRec.Code != http.StatusServiceUnavailable || headRec.Body.Len() != 0 {
		t.Fatalf("HEAD /datapan/v1/pipelines (gate Accept) status=%d body_len=%d, want 503 empty body", headRec.Code, headRec.Body.Len())
	}

	corruptPath := filepath.Join(t.TempDir(), "pipeline-freshness-receipt.v1.json")
	if err := os.WriteFile(corruptPath, []byte(`{"schema_version":"datapan.pipeline-freshness-receipt.v1"`), 0o600); err != nil {
		t.Fatalf("write corrupt receipt: %v", err)
	}
	corruptHandler := newPipelineHTTPHandler(t, NewFilePipelineFreshnessSource(corruptPath), makeHealthyOwnedServicesDoc(now))
	corruptReq := httptest.NewRequest(http.MethodGet, "/datapan/v1/pipelines", nil)
	corruptReq.Header.Set("Accept", PipelineReleaseGateMediaType)
	corruptRec := httptest.NewRecorder()
	corruptHandler.ServeHTTP(corruptRec, corruptReq)
	if corruptRec.Code != http.StatusServiceUnavailable {
		t.Fatalf("GET /datapan/v1/pipelines (gate Accept, corrupt) status=%d body=%s, want 503", corruptRec.Code, corruptRec.Body.String())
	}
	if err := schemas.ValidatePipelineReleaseGateV1(corruptRec.Body.Bytes()); err != nil {
		t.Fatalf("corrupt gate schema: %v", err)
	}
	var corruptGate PipelineReleaseGateDocument
	if err := json.Unmarshal(corruptRec.Body.Bytes(), &corruptGate); err != nil {
		t.Fatalf("decode corrupt gate: %v", err)
	}
	if corruptGate.GatePassed || corruptGate.ReceiptState != PipelineReceiptStateInvalid {
		t.Fatalf("unexpected corrupt-receipt gate: %+v", corruptGate)
	}
	for _, domain := range trackedPipelineDomains {
		if corruptGate.Reasons[domain] != "unknown:receipt_invalid" {
			t.Fatalf("corrupt gate reason[%s]=%q, want unknown:receipt_invalid", domain, corruptGate.Reasons[domain])
		}
	}

	// The default public representation remains the pipeline status document,
	// which already reports the same unknown state instead of 404.
	for _, accept := range []string{"", "application/json", "*/*", PipelineReleaseGateMediaType + ";q=0"} {
		req := httptest.NewRequest(http.MethodGet, "/datapan/v1/pipelines", nil)
		if accept != "" {
			req.Header.Set("Accept", accept)
		}
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /datapan/v1/pipelines Accept=%q status=%d body=%s, want 200", accept, rec.Code, rec.Body.String())
		}
		if got := rec.Header().Get("Vary"); !strings.Contains(got, "Accept") {
			t.Fatalf("Vary=%q, want Accept", got)
		}
		if err := schemas.ValidatePipelineFreshnessStatusV1(rec.Body.Bytes()); err != nil {
			t.Fatalf("status schema: %v", err)
		}
		var status PipelineFreshnessStatusDocument
		if err := json.Unmarshal(rec.Body.Bytes(), &status); err != nil {
			t.Fatalf("decode status: %v", err)
		}
		if status.ReceiptState != PipelineReceiptStateUnavailable || status.OverallState != PipelineOverallUnknown || status.GatePassed {
			t.Fatalf("unexpected status: receipt=%s overall=%s gate=%v", status.ReceiptState, status.OverallState, status.GatePassed)
		}
	}

	// With a fresh receipt the same negotiated request returns the passing
	// gate document and the existing internal gate route stays unchanged.
	freshPath := writeDatapanDataFixture(t, "fresh.json", now, 5*time.Minute)
	freshHandler := newPipelineHTTPHandler(t, NewFilePipelineFreshnessSource(freshPath), makeHealthyOwnedServicesDoc(now))
	freshReq := httptest.NewRequest(http.MethodGet, "/datapan/v1/pipelines", nil)
	freshReq.Header.Set("Accept", PipelineReleaseGateMediaType)
	freshRec := httptest.NewRecorder()
	freshHandler.ServeHTTP(freshRec, freshReq)
	if freshRec.Code != http.StatusOK {
		t.Fatalf("GET /datapan/v1/pipelines (gate Accept, fresh) status=%d body=%s, want 200", freshRec.Code, freshRec.Body.String())
	}
	if err := schemas.ValidatePipelineReleaseGateV1(freshRec.Body.Bytes()); err != nil {
		t.Fatalf("fresh gate schema: %v", err)
	}
	var freshGate PipelineReleaseGateDocument
	if err := json.Unmarshal(freshRec.Body.Bytes(), &freshGate); err != nil {
		t.Fatalf("decode fresh gate: %v", err)
	}
	if !freshGate.GatePassed || freshGate.FailureAxis != "none" {
		t.Fatalf("unexpected fresh gate: %+v", freshGate)
	}
}

func TestDatapanDataReceiptFailuresBlockOnlyDataAxis(t *testing.T) {
	now := time.Now().UTC()
	healthyServices := makeHealthyOwnedServicesDoc(now)

	cases := []struct {
		name              string
		fixture           string
		reportedAge       time.Duration
		missing           bool
		corrupt           bool
		wantReceiptState  string
		wantOverallState  string
		wantBlockedReason string
	}{
		{
			name:              "stale",
			fixture:           "fresh.json",
			reportedAge:       45 * time.Minute,
			wantReceiptState:  PipelineReceiptStateStale,
			wantOverallState:  PipelineOverallDegraded,
			wantBlockedReason: "stale:receipt_stale",
		},
		{
			name:              "missing",
			missing:           true,
			wantReceiptState:  PipelineReceiptStateUnavailable,
			wantOverallState:  PipelineOverallUnknown,
			wantBlockedReason: "unknown:receipt_unavailable",
		},
		{
			name:              "corrupt_json",
			corrupt:           true,
			wantReceiptState:  PipelineReceiptStateInvalid,
			wantOverallState:  PipelineOverallUnknown,
			wantBlockedReason: "unknown:receipt_invalid",
		},
		{
			name:              "unprojected_rows",
			fixture:           "unprojected-rows.json",
			reportedAge:       5 * time.Minute,
			wantReceiptState:  PipelineReceiptStateFresh,
			wantOverallState:  PipelineOverallCritical,
			wantBlockedReason: "data_date_stalled:latest_data_date_missing",
		},
		{
			name:              "missing_projection",
			fixture:           "missing-projection.json",
			reportedAge:       5 * time.Minute,
			wantReceiptState:  PipelineReceiptStateFresh,
			wantOverallState:  PipelineOverallCritical,
			wantBlockedReason: "projection_stalled:projection_never_completed_after_collect",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var path string
			switch {
			case tc.missing:
				path = filepath.Join(t.TempDir(), "pipeline-freshness-receipt.v1.json")
			case tc.corrupt:
				path = filepath.Join(t.TempDir(), "pipeline-freshness-receipt.v1.json")
				if err := os.WriteFile(path, []byte(`{"schema_version":"datapan.pipeline-freshness-receipt.v1"`), 0o600); err != nil {
					t.Fatalf("write corrupt fixture: %v", err)
				}
			default:
				path = writeDatapanDataFixture(t, tc.fixture, now, tc.reportedAge)
			}
			handler := newPipelineHTTPHandler(t, NewFilePipelineFreshnessSource(path), healthyServices)

			statusRec := httptest.NewRecorder()
			handler.ServeHTTP(statusRec, httptest.NewRequest(http.MethodGet, "/datapan/v1/pipelines", nil))
			if statusRec.Code != http.StatusOK {
				t.Fatalf("GET /datapan/v1/pipelines status=%d body=%s", statusRec.Code, statusRec.Body.String())
			}
			if err := schemas.ValidatePipelineFreshnessStatusV1(statusRec.Body.Bytes()); err != nil {
				t.Fatalf("pipeline status schema: %v", err)
			}
			var status PipelineFreshnessStatusDocument
			if err := json.Unmarshal(statusRec.Body.Bytes(), &status); err != nil {
				t.Fatalf("decode pipeline status: %v", err)
			}
			if status.ReceiptState != tc.wantReceiptState || status.OverallState != tc.wantOverallState || status.GatePassed {
				t.Fatalf("unexpected pipeline state: receipt=%s overall=%s gate=%v, want receipt=%s overall=%s gate=false", status.ReceiptState, status.OverallState, status.GatePassed, tc.wantReceiptState, tc.wantOverallState)
			}

			gateRec := httptest.NewRecorder()
			handler.ServeHTTP(gateRec, httptest.NewRequest(http.MethodGet, "/datapan/v1/pipelines/gate?domains=weather,camping", nil))
			if gateRec.Code != http.StatusServiceUnavailable {
				t.Fatalf("GET gate status=%d body=%s, want 503", gateRec.Code, gateRec.Body.String())
			}
			if got := gateRec.Header().Get("Cache-Control"); got != "no-store" {
				t.Fatalf("Cache-Control=%q, want no-store", got)
			}
			if err := schemas.ValidatePipelineReleaseGateV1(gateRec.Body.Bytes()); err != nil {
				t.Fatalf("gate schema: %v", err)
			}
			var gate PipelineReleaseGateDocument
			if err := json.Unmarshal(gateRec.Body.Bytes(), &gate); err != nil {
				t.Fatalf("decode gate: %v", err)
			}
			if gate.GatePassed || gate.FailureAxis != "data_only" || !gate.ServiceAxis.Passed || gate.DataAxis.Passed {
				t.Fatalf("unexpected fail-closed gate: %+v", gate)
			}
			for _, domain := range []string{"weather", "camping"} {
				if gate.Reasons[domain] != tc.wantBlockedReason {
					t.Fatalf("gate reason[%s]=%q, want %q", domain, gate.Reasons[domain], tc.wantBlockedReason)
				}
			}
			if len(gate.ServiceAxis.BlockedServices) != 0 || len(gate.DataAxis.BlockedDomains) != 2 {
				t.Fatalf("unexpected blocked axes: services=%v domains=%v", gate.ServiceAxis.BlockedServices, gate.DataAxis.BlockedDomains)
			}
		})
	}
}

func TestDatapanDataHealthyDataWithServiceAxisFailureIsServiceOnly(t *testing.T) {
	now := time.Now().UTC()
	path := writeDatapanDataFixture(t, "fresh.json", now, 5*time.Minute)
	services := makeHealthyOwnedServicesDoc(now)
	services.Services[2].State = "degraded" // dataset-api
	handler := newPipelineHTTPHandler(t, NewFilePipelineFreshnessSource(path), services)

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/datapan/v1/pipelines/gate?domains=weather,camping&services=dataset-api", nil))
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("GET gate status=%d body=%s, want 503", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Cache-Control"); got != "no-store" {
		t.Fatalf("Cache-Control=%q, want no-store", got)
	}
	if err := schemas.ValidatePipelineReleaseGateV1(rec.Body.Bytes()); err != nil {
		t.Fatalf("gate schema: %v", err)
	}
	var gate PipelineReleaseGateDocument
	if err := json.Unmarshal(rec.Body.Bytes(), &gate); err != nil {
		t.Fatalf("decode gate: %v", err)
	}
	if gate.GatePassed || gate.FailureAxis != "service_only" || gate.ServiceAxis.Passed || !gate.DataAxis.Passed {
		t.Fatalf("unexpected service-only gate: %+v", gate)
	}
	if len(gate.ServiceAxis.BlockedServices) != 1 || gate.ServiceAxis.BlockedServices[0] != "dataset-api" {
		t.Fatalf("blocked services=%v, want [dataset-api]", gate.ServiceAxis.BlockedServices)
	}
	if reasons := gate.ServiceAxis.Reasons["dataset-api"]; !strings.HasPrefix(reasons, "degraded") {
		t.Fatalf("dataset-api reason=%q, want degraded", reasons)
	}
	if len(gate.DataAxis.BlockedDomains) != 0 {
		t.Fatalf("blocked data domains=%v, want none", gate.DataAxis.BlockedDomains)
	}
}
