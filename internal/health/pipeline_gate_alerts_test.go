package health

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/StatPan/datapan-health/schemas"
)

type recordingPipelinePusher struct {
	summaries []Summary
}

func (r *recordingPipelinePusher) Push(_ context.Context, s Summary) error {
	r.summaries = append(r.summaries, s)
	return nil
}

func TestWeatherForecastFreezeSinceDec20TriggersAlertAndBlocksGate(t *testing.T) {
	now := time.Date(2026, 12, 23, 3, 0, 0, 0, time.UTC) // 2026-12-23 12:00 KST
	receipt := makeHealthyPipelineReceipt(now)
	sameHash := strings.Repeat("a", 64)

	// Simulate real incident: weather job ran & exited 0 just 5 min ago,
	// yet forecast watermark & content froze at 2026-12-20T00:00:00Z (75.0h > 12h!).
	for i := range receipt.Domains {
		if receipt.Domains[i].Domain == "weather" {
			receipt.Domains[i].LastCollectOKAt = strPtr("2026-12-23T02:55:00Z")
			receipt.Domains[i].LastProjectOKAt = strPtr("2026-12-23T02:56:00Z")
			receipt.Domains[i].LatestDataDate = strPtr("2026-12-20")
			receipt.Domains[i].MaxDataTimestamp = strPtr("2026-12-20T00:00:00Z")
			receipt.Domains[i].LastContentChangedAt = strPtr("2026-12-20T00:00:00Z")
			receipt.Domains[i].ContentSHA256 = strPtr(sameHash)
			receipt.Domains[i].PreviousContentSHA256 = strPtr(sameHash)
			receipt.Domains[i].RowCount = i64Ptr(840)
			receipt.Domains[i].PreviousRowCount = i64Ptr(840)
		}
		if receipt.Domains[i].Domain == "camping" {
			receipt.Domains[i].LastCollectOKAt = strPtr("2026-12-23T02:00:00Z")
			receipt.Domains[i].LastProjectOKAt = strPtr("2026-09-15T00:00:00Z")
			receipt.Domains[i].LatestDataDate = strPtr("2026-09-14")
			receipt.Domains[i].MaxDataTimestamp = strPtr("2026-09-14T23:59:59Z")
			receipt.Domains[i].LastContentChangedAt = strPtr("2026-09-14T23:59:59Z")
		}
	}

	status := EvaluatePipelineFreshness(receipt, nil, now)
	assertValidPipelineStatus(t, status)

	byDomain := map[string]PipelineDomainStatus{}
	for _, d := range status.Domains {
		byDomain[d.Domain] = d
	}

	w := byDomain["weather"]
	if w.State != PipelineStateContentStalled || w.Severity != PipelineSeverityCritical {
		t.Fatalf("expected weather content_stalled/critical even when collect/project succeeded, got %+v", w)
	}
	if w.StallThresholdHours != 12 || w.ExpectedRefreshHours != 6 {
		t.Fatalf("expected weather 6h/12h policy, got refresh=%dh stall=%dh", w.ExpectedRefreshHours, w.StallThresholdHours)
	}
	if w.ContentStallHours == nil || *w.ContentStallHours != 75.0 {
		t.Fatalf("expected weather content_stall_hours=75.0, got %v", w.ContentStallHours)
	}
	if w.ContentAdvanced == nil || *w.ContentAdvanced {
		t.Fatalf("expected weather content_advanced=false, got %v", w.ContentAdvanced)
	}

	// 2. Active Gatus push sends failure alert for pipeline_weather
	pusher := &recordingPipelinePusher{}
	if err := PushPipelineAlertsToGatus(t.Context(), pusher, status); err != nil {
		t.Fatalf("PushPipelineAlertsToGatus: %v", err)
	}
	foundWeatherAlert := false
	for _, s := range pusher.summaries {
		if s.EndpointKey == "pipeline_weather" {
			foundWeatherAlert = true
			if s.Success || s.ErrorClass != "content_stalled:content_watermark_stalled" {
				t.Fatalf("unexpected pipeline_weather Gatus summary: %+v", s)
			}
		}
	}
	if !foundWeatherAlert {
		t.Fatalf("missing pipeline_weather push in Gatus summaries")
	}

	// 3. Active webhook receives human-readable alert payload
	var gotWebhook PipelineWebhookAlertPayload
	hookSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&gotWebhook); err != nil {
			t.Errorf("decode webhook: %v", err)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer hookSrv.Close()

	sent, err := SendPipelineWebhookAlert(t.Context(), hookSrv.Client(), hookSrv.URL, status)
	if err != nil || !sent {
		t.Fatalf("SendPipelineWebhookAlert sent=%v err=%v", sent, err)
	}
	if !strings.Contains(gotWebhook.Text, "[CRITICAL] weather: content_stalled") || !strings.Contains(gotWebhook.Text, "stall=75.0h > 12h") {
		t.Fatalf("unexpected webhook alert text:\n%s", gotWebhook.Text)
	}

	// 4. Release gate API blocks weather,camping (HTTP 503) and allows healthy macro (HTTP 200)
	pubSource := livenessTestPublicSource{
		doc: PublicStatusDocument{SchemaVersion: PublicStatusSchemaVersion, GeneratedAt: now, Operations: []PublicOperationStatus{}},
	}
	handler, err := NewPublicStatusHandler(pubSource, []string{"https://datapan.statpan.com"})
	if err != nil {
		t.Fatalf("NewPublicStatusHandler: %v", err)
	}
	handler.WithPipelineFreshnessSource(StaticPipelineFreshnessSource{Doc: receipt})

	// Use direct gate evaluation to assert exact frozen-clock semantics
	gateBlocked := EvaluatePipelineReleaseGate(status, []string{"camping", "weather"})
	gateRaw, _ := json.Marshal(gateBlocked)
	if err := schemas.ValidatePipelineReleaseGateV1(gateRaw); err != nil {
		t.Fatalf("ValidatePipelineReleaseGateV1(blocked) failed: %v", err)
	}
	if gateBlocked.GatePassed || len(gateBlocked.BlockedDomains) != 2 {
		t.Fatalf("expected camping & weather blocked, got %+v", gateBlocked)
	}
	gateMacro := EvaluatePipelineReleaseGate(status, []string{"macro"})
	if !gateMacro.GatePassed {
		t.Fatalf("expected healthy macro gate pass, got %+v", gateMacro)
	}

	// Verify HTTP handler gate endpoint returns 503 on stalled live clock and 400 on invalid domains
	recBlock := httptest.NewRecorder()
	handler.ServeHTTP(recBlock, httptest.NewRequest(http.MethodGet, "/datapan/v1/pipelines/gate?domains=weather,camping", nil))
	if recBlock.Code != http.StatusServiceUnavailable || recBlock.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("expected HTTP 503 no-store on stalled gate, got code=%d cc=%q", recBlock.Code, recBlock.Header().Get("Cache-Control"))
	}
	recBad := httptest.NewRecorder()
	handler.ServeHTTP(recBad, httptest.NewRequest(http.MethodGet, "/datapan/v1/pipelines/gate?domains=unknown_domain", nil))
	if recBad.Code != http.StatusBadRequest {
		t.Fatalf("expected HTTP 400 on invalid gate domain, got %d", recBad.Code)
	}
}

func TestPipelineContentHashUnchangedBlocksWithoutTimestamp(t *testing.T) {
	now := time.Date(2026, 12, 23, 3, 0, 0, 0, time.UTC)
	receipt := makeHealthyPipelineReceipt(now)
	sameHash := strings.Repeat("b", 64)
	for i := range receipt.Domains {
		if receipt.Domains[i].Domain == "weather" {
			receipt.Domains[i].LastContentChangedAt = nil
			receipt.Domains[i].MaxDataTimestamp = nil
			receipt.Domains[i].ContentSHA256 = strPtr(sameHash)
			receipt.Domains[i].PreviousContentSHA256 = strPtr(sameHash)
			receipt.Domains[i].RowCount = i64Ptr(500)
			receipt.Domains[i].PreviousRowCount = i64Ptr(500)
		}
	}
	status := EvaluatePipelineFreshness(receipt, nil, now)
	assertValidPipelineStatus(t, status)
	for _, d := range status.Domains {
		if d.Domain == "weather" {
			if d.State != PipelineStateContentStalled || d.Reason != "content_hash_unchanged" {
				t.Fatalf("expected content_hash_unchanged, got %+v", d)
			}
			return
		}
	}
	t.Fatal("weather domain missing")
}

func TestPipelineWebhookSkippedWhenHealthy(t *testing.T) {
	now := time.Date(2026, 12, 23, 3, 0, 0, 0, time.UTC)
	status := EvaluatePipelineFreshness(makeHealthyPipelineReceipt(now), nil, now)
	called := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		called = true
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()
	sent, err := SendPipelineWebhookAlert(t.Context(), srv.Client(), srv.URL, status)
	if err != nil || sent || called {
		t.Fatalf("expected no webhook call when healthy, got sent=%v called=%v err=%v", sent, called, err)
	}
}
