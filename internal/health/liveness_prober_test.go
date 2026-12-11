package health

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"
)

func TestValidateLivenessEndpointURLBlocksPrivateAndNonHTTP(t *testing.T) {
	cases := []struct {
		url     string
		wantErr bool
	}{
		{"https://apis.data.go.kr/1360000/VilageFcstInfoService_2.0/getVilageFcst", false},
		{"http://openapi.q-net.or.kr/api/service/rest/InquiryStatSVC/getGradSiPassList", false},
		{"http://localhost:8080/health", true},
		{"http://127.0.0.1/status", true},
		{"http://10.0.0.5/internal", true},
		{"http://192.168.1.10/admin", true},
		{"http://169.254.169.254/latest/meta-data/", true},
		{"https://user:pass@apis.data.go.kr/test", true},
		{"ftp://apis.data.go.kr/file", true},
		{"https://apis.data.go.kr:9999/test", true},
	}
	for _, tc := range cases {
		_, err := ValidateLivenessEndpointURL(tc.url)
		if (err != nil) != tc.wantErr {
			t.Fatalf("ValidateLivenessEndpointURL(%q) err=%v wantErr=%v", tc.url, err, tc.wantErr)
		}
	}
}

func TestClassifyLivenessResponseDeterministically(t *testing.T) {
	tests := []struct {
		name       string
		status     int
		body       string
		err        error
		wantStatus string
		wantReason string
	}{
		{
			name:       "data.go.kr SERVICE_KEY_IS_NULL on 401 is operational auth gate",
			status:     401,
			body:       `<?xml version="1.0"?><OpenAPI_ServiceResponse><cmmMsgHeader><errMsg>SERVICE_KEY_IS_NULL</errMsg><returnReasonCode>20</returnReasonCode></cmmMsgHeader></OpenAPI_ServiceResponse>`,
			wantStatus: LivenessStatusOperational,
			wantReason: "AUTH_GATE_OK",
		},
		{
			name:       "data.go.kr NO_OPENAPI_SERVICE_ERROR is spec_broken",
			status:     400,
			body:       `<?xml version="1.0"?><OpenAPI_ServiceResponse><cmmMsgHeader><errMsg>NO_OPENAPI_SERVICE_ERROR</errMsg><returnReasonCode>12</returnReasonCode></cmmMsgHeader></OpenAPI_ServiceResponse>`,
			wantStatus: LivenessStatusSpecBroken,
			wantReason: "NO_OPENAPI_SERVICE",
		},
		{
			name:       "invalid request parameter XML on 200 is operational param gate",
			status:     200,
			body:       `<Response><error><resultMsg>INVALID REQUEST PARAMETER ERROR.</resultMsg><resultCode>10</resultCode></error></Response>`,
			wantStatus: LivenessStatusOperational,
			wantReason: "PARAM_GATE_OK",
		},
		{
			name:       "HTTP 503 is degraded",
			status:     503,
			body:       "Service Unavailable",
			wantStatus: LivenessStatusDegraded,
			wantReason: "HTTP_503",
		},
		{
			name:       "HTTP 404 is spec_broken",
			status:     404,
			body:       "Not Found",
			wantStatus: LivenessStatusSpecBroken,
			wantReason: "HTTP_404",
		},
		{
			name:       "HTTP 405 POST-only endpoint is operational",
			status:     405,
			body:       "Method Not Allowed",
			wantStatus: LivenessStatusOperational,
			wantReason: "HTTP_405_POST_ONLY",
		},
		{
			name:       "timeout error is degraded TIMEOUT",
			err:        context.DeadlineExceeded,
			wantStatus: LivenessStatusDegraded,
			wantReason: "TIMEOUT",
		},
	}
	for _, tc := range tests {
		gotStatus, gotReason := ClassifyLivenessResponse(tc.status, tc.body, tc.err)
		if gotStatus != tc.wantStatus || gotReason != tc.wantReason {
			t.Fatalf("%s: got (%s, %s), want (%s, %s)", tc.name, gotStatus, gotReason, tc.wantStatus, tc.wantReason)
		}
	}
}

func TestLivenessProberSweepAndAtomicPersistence(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/ok":
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`<OpenAPI_ServiceResponse><cmmMsgHeader><errMsg>SERVICE_KEY_IS_NULL</errMsg></cmmMsgHeader></OpenAPI_ServiceResponse>`))
		case "/broken":
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`<OpenAPI_ServiceResponse><cmmMsgHeader><errMsg>NO_OPENAPI_SERVICE_ERROR</errMsg></cmmMsgHeader></OpenAPI_ServiceResponse>`))
		default:
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer srv.Close()

	targets := LivenessTargetsDocument{
		SchemaVersion:               LivenessTargetsSchemaVersion,
		GeneratedAt:                 "2026-12-11T06:00:00Z",
		RegistrySnapshotDate:        "2026-12-11T05:50:00Z",
		TotalRestDatasetsInRegistry: 7311,
		Targets: []LivenessTarget{
			{DatasetID: "15084084", Title: "기상청 단기예보", Organization: "기상청", RequestCount: 70680, EndpointURL: srv.URL + "/ok", Host: "example-ok.kr"},
			{DatasetID: "15094808", Title: "금융위 주식시세", Organization: "금융위원회", RequestCount: 9225, EndpointURL: srv.URL + "/broken", Host: "example-broken.kr"},
			{DatasetID: "15052669", Title: "울산 BIS", Organization: "울산광역시", RequestCount: 500, EndpointURL: srv.URL + "/down", Host: "example-down.kr"},
		},
	}

	prober := NewLivenessProber(LivenessProberConfig{
		Workers:        3,
		RequestTimeout: 2 * time.Second,
		GatewayGap:     1 * time.Millisecond,
		PerHostGap:     1 * time.Millisecond,
		HTTPClient:     srv.Client(),
	})

	snap1 := prober.RunSweep(context.Background(), targets, nil)
	if snap1.Summary.TotalMonitored != 3 || snap1.Summary.Operational != 1 || snap1.Summary.SpecBroken != 1 || snap1.Summary.Degraded != 1 {
		t.Fatalf("unexpected sweep1 summary: %+v", snap1.Summary)
	}
	if snap1.ProberVersion != LivenessProberVersion {
		t.Fatalf("expected prober_version=%q, got %q", LivenessProberVersion, snap1.ProberVersion)
	}
	if snap1.RegistrySnapshotDate != "2026-12-11T05:50:00Z" {
		t.Fatalf("expected registry_snapshot_date=%q, got %q", "2026-12-11T05:50:00Z", snap1.RegistrySnapshotDate)
	}
	if _, err := time.Parse(time.RFC3339, snap1.RegistrySnapshotDate); err != nil {
		t.Fatalf("registry_snapshot_date not RFC3339: %v", err)
	}

	// Second sweep appends history and updates rolling metrics
	snap2 := prober.RunSweep(context.Background(), targets, &snap1)
	if len(snap2.Entries[0].History) != 2 || snap2.Entries[0].UptimePct != 100.0 {
		t.Fatalf("unexpected rolling history: %+v", snap2.Entries[0])
	}
	if snap2.Entries[1].ConsecutiveFailures != 2 {
		t.Fatalf("expected 2 consecutive failures for broken spec, got %d", snap2.Entries[1].ConsecutiveFailures)
	}

	statePath := filepath.Join(t.TempDir(), "liveness-state.json")
	if err := SaveLivenessSnapshotAtomic(statePath, snap2); err != nil {
		t.Fatalf("SaveLivenessSnapshotAtomic failed: %v", err)
	}
	source := NewFileLivenessSource(statePath)
	loaded, err := source.Snapshot(context.Background())
	if err != nil {
		t.Fatalf("FileLivenessSource.Snapshot failed: %v", err)
	}
	if loaded.Summary.TotalMonitored != 3 || loaded.Entries[0].DatasetID != "15084084" || loaded.ProberVersion != LivenessProberVersion || loaded.RegistrySnapshotDate != "2026-12-11T05:50:00Z" {
		t.Fatalf("loaded snapshot mismatch: %+v (prober=%q snap_date=%q)", loaded.Summary, loaded.ProberVersion, loaded.RegistrySnapshotDate)
	}
}
