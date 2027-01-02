package health

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/StatPan/datapan-health/schemas"
)

type staticSelfReadiness struct {
	ready bool
	err   error
}

func (s staticSelfReadiness) Snapshot(context.Context) (HealthSelfReadiness, error) {
	if s.err != nil {
		return HealthSelfReadiness{}, s.err
	}
	return HealthSelfReadiness{Ready: s.ready}, nil
}

func makeHealthyOwnedServicesDoc(now time.Time) ServiceStatusDocument {
	id40 := strings.Repeat("a", 40)
	return ServiceStatusDocument{
		SchemaVersion: ServiceStatusSchemaVersion,
		GeneratedAt:   now,
		Scope:         "datapan_owned_services",
		Services: []PublicServiceStatus{
			{ServiceID: "datapan-health", Owner: "datapan-health", SurfaceKind: "health_self", PublicSurface: DefaultHealthPublicURL, State: "operational", ObservedAt: now, CheckID: "health-self-immutable-deployment", DeploymentIdentity: id40},
			{ServiceID: "datapan-web-atlas", Owner: "datapan", SurfaceKind: "web_delivery", PublicSurface: DefaultWebAtlasURL, State: "operational", ObservedAt: now, CheckID: "datapan-web-immutable-release", DeploymentIdentity: id40},
			{ServiceID: "dataset-api", Owner: "datapan-data", SurfaceKind: "dataset_api", PublicSurface: DefaultDatasetAPIBaseURL + "/healthz", State: "operational", ObservedAt: now, CheckID: "dataset-api-immutable-deployment", DeploymentIdentity: id40},
			{ServiceID: "registry-distribution", Owner: "datapan-registry", SurfaceKind: "registry_distribution", PublicSurface: DefaultRegistryManifestURL, State: "operational", ObservedAt: now, CheckID: "registry-distribution-artifact", DeploymentIdentity: id40},
		},
	}
}

func TestOwnedServiceProberAllFourOperationalAndCached(t *testing.T) {
	var hits atomic.Int32
	rev := strings.Repeat("c", 40)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		switch r.URL.Path {
		case "/healthz":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"ok","service":"datapan-api","app_version":"0.1.1","service_contract":"datapan-dataset-api-service/v1"}`))
		case "/v1/gateway/health":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"ok","spec_schema_version":"datapan.api-spec.v1","rights_policy_version":"datapan.zone-policy.v1","fail_closed":true,"specs_dir_configured":true,"sources_loaded":2}`))
		case "/web/":
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			_, _ = w.Write([]byte(`<!doctype html><html><head><title>Datapan</title><script src="/assets/index-abc.js"></script></head></html>`))
		case "/manifest.json":
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.Header().Set("X-Repo-Commit", rev)
			_, _ = w.Write([]byte(`{"schema_version":"datapan.release-manifest.v1","artifacts":[]}`))
		default:
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer srv.Close()

	src, err := NewLiveOwnedServiceStatusSource(OwnedServiceProbeConfig{
		DatasetAPIBaseURL:   srv.URL,
		WebAtlasURL:         srv.URL + "/web/",
		RegistryManifestURL: srv.URL + "/manifest.json",
		HealthPublicURL:     srv.URL + "/datapan/",
		HealthBuildRevision: rev,
		HealthReadiness:     staticSelfReadiness{ready: true},
		CacheTTL:            30 * time.Second,
	}, srv.Client())
	if err != nil {
		t.Fatalf("NewLiveOwnedServiceStatusSource: %v", err)
	}

	doc, rep, err := src.ProbeReport(t.Context())
	if err != nil {
		t.Fatalf("ProbeReport: %v", err)
	}
	raw, _ := json.Marshal(doc)
	if err := schemas.ValidateServiceStatusV1(raw); err != nil {
		t.Fatalf("ValidateServiceStatusV1: %v", err)
	}
	for _, sv := range doc.Services {
		if sv.State != "operational" || sv.DeploymentIdentity == "" {
			t.Fatalf("expected operational with identity for %s, got %+v", sv.ServiceID, sv)
		}
	}
	if len(rep.Services) != 4 {
		t.Fatalf("expected 4 report entries, got %d", len(rep.Services))
	}
	firstHits := hits.Load()
	if _, err := src.Snapshot(t.Context()); err != nil {
		t.Fatalf("cached Snapshot: %v", err)
	}
	if hits.Load() != firstHits {
		t.Fatalf("expected cached Snapshot not to re-hit upstream (%d -> %d)", firstHits, hits.Load())
	}
}

func TestOwnedServiceProberDegradedAndMissingSelfRevision(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/healthz":
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"ok","service":"datapan-api","app_version":"0.1.1","service_contract":"datapan-dataset-api-service/v1"}`))
		case "/v1/gateway/health":
			// fail_closed=false violates API contract -> degraded!
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"ok","spec_schema_version":"datapan.api-spec.v1","rights_policy_version":"datapan.zone-policy.v1","fail_closed":false,"specs_dir_configured":true,"sources_loaded":0}`))
		case "/web/":
			w.WriteHeader(http.StatusServiceUnavailable)
		case "/manifest.json":
			w.Header().Set("Content-Type", "text/plain")
			w.Header().Set("X-Repo-Commit", strings.Repeat("d", 40))
			_, _ = w.Write([]byte(`{"broken":true}`))
		}
	}))
	defer srv.Close()

	src, _ := NewLiveOwnedServiceStatusSource(OwnedServiceProbeConfig{
		DatasetAPIBaseURL:   srv.URL,
		WebAtlasURL:         srv.URL + "/web/",
		RegistryManifestURL: srv.URL + "/manifest.json",
		HealthBuildRevision: "unknown",
	}, srv.Client())
	doc, _, err := src.ProbeReport(t.Context())
	if err != nil {
		t.Fatalf("ProbeReport: %v", err)
	}
	byID := map[string]PublicServiceStatus{}
	for _, s := range doc.Services {
		byID[s.ServiceID] = s
	}
	if byID["dataset-api"].State != "degraded" {
		t.Fatalf("expected dataset-api degraded on fail_closed=false, got %+v", byID["dataset-api"])
	}
	if byID["datapan-web-atlas"].State != "unknown" {
		t.Fatalf("expected web 503 with no identity to be unknown, got %+v", byID["datapan-web-atlas"])
	}
	if byID["registry-distribution"].State != "degraded" {
		t.Fatalf("expected registry invalid schema degraded, got %+v", byID["registry-distribution"])
	}
	if byID["datapan-health"].State != "unknown" || byID["datapan-health"].UnknownReason != "deployment_identity_unavailable" {
		t.Fatalf("expected health missing revision unknown, got %+v", byID["datapan-health"])
	}
}

func TestDualAxisReleaseGateDistinguishesBothAxes(t *testing.T) {
	now := time.Date(2026, 12, 23, 3, 0, 0, 0, time.UTC)
	healthySvc := makeHealthyOwnedServicesDoc(now)
	badSvc := makeHealthyOwnedServicesDoc(now)
	badSvc.Services[2].State = "degraded" // dataset-api

	healthyData := EvaluatePipelineFreshness(makeHealthyPipelineReceipt(now), nil, now)
	stalledReceipt := makeHealthyPipelineReceipt(now)
	for i := range stalledReceipt.Domains {
		if stalledReceipt.Domains[i].Domain == "weather" {
			stalledReceipt.Domains[i].MaxDataTimestamp = strPtr("2026-12-20T00:00:00Z")
		}
	}
	badData := EvaluatePipelineFreshness(stalledReceipt, nil, now)

	cases := []struct {
		name     string
		svc      ServiceStatusDocument
		data     PipelineFreshnessStatusDocument
		wantPass bool
		wantAxis string
	}{
		{"none", healthySvc, healthyData, true, "none"},
		{"service_only", badSvc, healthyData, false, "service_only"},
		{"data_only", healthySvc, badData, false, "data_only"},
		{"both", badSvc, badData, false, "both"},
	}
	for _, tc := range cases {
		gate := EvaluateDualAxisReleaseGate(&tc.svc, nil, tc.data, []string{"weather", "macro"})
		raw, _ := json.Marshal(gate)
		if err := schemas.ValidatePipelineReleaseGateV1(raw); err != nil {
			t.Fatalf("%s: schema error: %v", tc.name, err)
		}
		if gate.GatePassed != tc.wantPass || gate.FailureAxis != tc.wantAxis {
			t.Fatalf("%s: got pass=%v axis=%s, want pass=%v axis=%s", tc.name, gate.GatePassed, gate.FailureAxis, tc.wantPass, tc.wantAxis)
		}
	}

	// Also verify HTTP /datapan/v1/pipelines/gate returns 200 when both axes pass
	pubSource := livenessTestPublicSource{doc: PublicStatusDocument{SchemaVersion: PublicStatusSchemaVersion, GeneratedAt: now, Operations: []PublicOperationStatus{}}}
	h, err := NewPublicStatusHandler(pubSource, []string{"https://datapan.statpan.com"})
	if err != nil {
		t.Fatalf("NewPublicStatusHandler: %v", err)
	}
	h.WithServiceStatusSource(StaticOwnedServiceStatusSource{Doc: healthySvc})
	h.WithPipelineFreshnessSource(StaticPipelineFreshnessSource{Doc: makeHealthyPipelineReceipt(time.Now().UTC())})

	recOK := httptest.NewRecorder()
	h.ServeHTTP(recOK, httptest.NewRequest(http.MethodGet, "/datapan/v1/pipelines/gate?domains=macro&services=dataset-api", nil))
	if recOK.Code != http.StatusOK {
		t.Fatalf("expected 200 on healthy dual-axis gate, got %d body=%s", recOK.Code, recOK.Body.String())
	}
}

func TestServicesHTMLSeparatesDataFreshnessAxis(t *testing.T) {
	now := time.Now().UTC()
	metadata := RegistryAPIMetadata{
		SchemaVersion:    RegistryAPIMetadataSchemaVersion,
		RegistryRevision: strings.Repeat("1", 40),
		Counts:           RegistryAPIMetadataCounts{APIEntities: 1, APIOperations: 1, MatchedHealthCanaries: 0},
		APIs:             []RegistryAPIMetadataAPI{},
	}
	pubSource := livenessTestPublicSource{doc: PublicStatusDocument{SchemaVersion: PublicStatusSchemaVersion, GeneratedAt: now, Operations: []PublicOperationStatus{}}}
	h := &PublicStatusHandler{
		source:        pubSource,
		services:      StaticOwnedServiceStatusSource{Doc: makeHealthyOwnedServicesDoc(now)},
		origins:       map[string]bool{"https://datapan.statpan.com": true},
		registry:      &metadata,
		livenessCache: newLivenessResponseCache(),
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/datapan/services/", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /datapan/services/ status=%d", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		"Datapan 서비스 상태",
		"데이터 갱신 상태",
		"data-chip-unobserved",
		"확인 못 함",
		"실제로 응답하는지, 약속한 형식과 배포된 버전이 맞는지 확인한 결과입니다.",
		"날씨 예보",
		"캠핑",
		"금융",
		"거시",
		"국회",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("expected %q in separated /datapan/services/ HTML", want)
		}
	}
}
