package health

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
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
		{"http://127.0.0.1./status", true},
		{"http://[::ffff:127.0.0.1]/status", true},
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
	transport := livenessRoundTripFunc(func(r *http.Request) (*http.Response, error) {
		switch r.URL.Path {
		case "/ok":
			return livenessTestResponse(http.StatusUnauthorized, "SERVICE_KEY_IS_NULL"), nil
		case "/broken":
			return livenessTestResponse(http.StatusBadRequest, "NO_OPENAPI_SERVICE_ERROR"), nil
		default:
			return livenessTestResponse(http.StatusServiceUnavailable, ""), nil
		}
	})

	targets := LivenessTargetsDocument{
		SchemaVersion:               LivenessTargetsSchemaVersion,
		GeneratedAt:                 "2026-12-11T06:00:00Z",
		RegistrySnapshotDate:        "2026-12-11T05:50:00Z",
		TotalRestDatasetsInRegistry: 7311,
		Targets: []LivenessTarget{
			{DatasetID: "15084084", Title: "기상청 단기예보", Organization: "기상청", RequestCount: 70680, EndpointURL: "https://example-ok.kr/ok", Host: "example-ok.kr"},
			{DatasetID: "15094808", Title: "금융위 주식시세", Organization: "금융위원회", RequestCount: 9225, EndpointURL: "https://example-broken.kr/broken", Host: "example-broken.kr"},
			{DatasetID: "15052669", Title: "울산 BIS", Organization: "울산광역시", RequestCount: 500, EndpointURL: "https://example-down.kr/down", Host: "example-down.kr"},
		},
	}

	prober := NewLivenessProber(LivenessProberConfig{
		Workers:        3,
		RequestTimeout: 2 * time.Second,
		GatewayGap:     1 * time.Millisecond,
		PerHostGap:     1 * time.Millisecond,
		HTTPClient:     &http.Client{Transport: transport},
	})

	var snap2 LivenessSnapshot
	synctest.Test(t, func(t *testing.T) {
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

		// Second sweep appends history and updates rolling metrics.
		snap2 = prober.RunSweep(context.Background(), targets, &snap1)
		if len(snap2.Entries[0].History) != 2 || snap2.Entries[0].UptimePct != 100.0 {
			t.Fatalf("unexpected rolling history: %+v", snap2.Entries[0])
		}
		if snap2.Entries[1].ConsecutiveFailures != 2 {
			t.Fatalf("expected 2 consecutive failures for broken spec, got %d", snap2.Entries[1].ConsecutiveFailures)
		}
	})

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

type livenessRoundTripFunc func(*http.Request) (*http.Response, error)

func (f livenessRoundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func livenessTestResponse(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(body))}
}

func TestLivenessPacingDefaultsAndOverrides(t *testing.T) {
	for _, tc := range []struct {
		name          string
		gateway, host time.Duration
		wantGateway   time.Duration
		wantHost      time.Duration
	}{
		{"defaults", 0, 0, time.Second, time.Second},
		{"subsecond", time.Millisecond, 999 * time.Millisecond, time.Second, time.Second},
		{"negative", -time.Hour, -time.Second, time.Second, time.Second},
		{"stricter", 2 * time.Second, 1500 * time.Millisecond, 2 * time.Second, 1500 * time.Millisecond},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				p := newHostPacer(tc.gateway, tc.host)
				for host, want := range map[string]time.Duration{"apis.data.go.kr": tc.wantGateway, "other.example": tc.wantHost} {
					start := time.Now()
					for range 2 {
						release, err := p.acquire(context.Background(), host)
						if err != nil {
							t.Fatal(err)
						}
						release()
					}
					if elapsed := time.Since(start); elapsed != want {
						t.Errorf("%s: pacing = %v, want %v", host, elapsed, want)
					}
				}
			})
		})
	}
}

func TestLivenessConcurrentStartsUseDestinationAndDoNotCatchUp(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		starts := make(chan time.Duration, 4)
		finish := make(chan LivenessHistoryPoint, 4)
		transport := livenessRoundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.URL.Hostname() != "other.example" {
				starts <- time.Since(start)
				// The first request's delayed send/headers must not let queued
				// callers bunch up when it finally completes.
				if r.URL.Path == "/slow" {
					time.Sleep(3500 * time.Millisecond)
				}
			}
			return livenessTestResponse(http.StatusOK, ""), nil
		})
		p := NewLivenessProber(LivenessProberConfig{GatewayGap: time.Millisecond, HTTPClient: &http.Client{Transport: transport}})
		launch := func(rawURL, declaredHost string) {
			go func() {
				finish <- p.probeOne(context.Background(), LivenessTarget{EndpointURL: rawURL, Host: declaredHost})
			}()
		}
		launch("https://APIS.DATA.GO.KR.:8443/slow", "spoof-1.example")
		if got := <-starts; got != 0 {
			t.Fatalf("first dispatch at %v, want 0", got)
		}
		launch("http://apis.data.go.kr/next", "spoof-2.example")
		launch("https://apis.data.go.kr:443/next", "spoof-3.example")
		launch("https://other.example/", "apis.data.go.kr")
		if got := <-finish; got.Status != LivenessStatusOperational || time.Since(start) != 0 {
			t.Fatalf("unrelated destination waited: %+v at %v", got, time.Since(start))
		}
		for _, want := range []time.Duration{4500 * time.Millisecond, 5500 * time.Millisecond} {
			if got := <-starts; got != want {
				t.Errorf("dispatch at %v, want %v", got, want)
			}
		}
		for range 3 {
			if got := <-finish; got.Status != LivenessStatusOperational {
				t.Errorf("probe failed: %+v", got)
			}
		}
		if len(starts) != 0 {
			t.Fatal("unexpected extra request")
		}
	})
}

func TestLivenessRedirectsPacedWithoutSpendingNetworkBudget(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var trace []string
		transport := livenessRoundTripFunc(func(r *http.Request) (*http.Response, error) {
			deadline, ok := r.Context().Deadline()
			if !ok {
				t.Fatal("network attempt had no timeout")
			}
			trace = append(trace, fmt.Sprintf("%s %v %v", livenessDestinationHost(r.URL), time.Since(start), time.Until(deadline)))
			time.Sleep(10 * time.Millisecond)
			resp := livenessTestResponse(http.StatusFound, "")
			switch r.URL.Path {
			case "/start":
				resp.Header.Set("Location", "http://OTHER.example.:8080/return")
			case "/return":
				resp.Header.Set("Location", "https://apis.data.go.kr/final")
			default:
				resp.StatusCode = http.StatusOK
			}
			return resp, nil
		})
		p := NewLivenessProber(LivenessProberConfig{
			RequestTimeout: 50 * time.Millisecond,
			HTTPClient:     &http.Client{Transport: transport, Timeout: 45 * time.Millisecond},
		})
		got := p.probeOne(context.Background(), LivenessTarget{EndpointURL: "https://APIS.DATA.GO.KR./start"})
		if got.Status != LivenessStatusOperational || got.LatencyMS != 30 || time.Since(start) != 1020*time.Millisecond {
			t.Fatalf("redirect wait affected latency or timeout: %+v at %v", got, time.Since(start))
		}
		want := "apis.data.go.kr 0s 45ms, other.example 10ms 35ms, apis.data.go.kr 1.01s 25ms"
		if got := strings.Join(trace, ", "); got != want {
			t.Errorf("attempt trace = %s, want %s", got, want)
		}
	})
}

func TestLivenessCancellationDuringRedirectDoesNotConsumeSlot(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var starts []time.Duration
		transport := livenessRoundTripFunc(func(r *http.Request) (*http.Response, error) {
			starts = append(starts, time.Since(start))
			if r.URL.Path == "/redirect" {
				resp := livenessTestResponse(http.StatusFound, "")
				resp.Header.Set("Location", "/final")
				return resp, nil
			}
			return livenessTestResponse(http.StatusOK, ""), nil
		})
		p := NewLivenessProber(LivenessProberConfig{HTTPClient: &http.Client{Transport: transport}})
		target := LivenessTarget{EndpointURL: "https://example.com/redirect"}
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
		defer cancel()
		if got := p.probeOne(ctx, target); got.Reason != "CANCELLED" || got.LatencyMS != 0 || len(starts) != 1 || time.Since(start) != 30*time.Millisecond {
			t.Fatalf("queued cancellation: %+v at %v, sends %v", got, time.Since(start), starts)
		}
		target.EndpointURL = "https://example.com/final"
		if got := p.probeOne(ctx, target); got.Reason != "CANCELLED" || len(starts) != 1 {
			t.Fatalf("pre-cancelled probe sent a request: %+v, sends %v", got, starts)
		}
		if got := p.probeOne(context.Background(), target); got.Status != LivenessStatusOperational || len(starts) != 2 || starts[1] != time.Second {
			t.Fatalf("cancelled probe delayed next slot: %+v, sends %v", got, starts)
		}
	})
}

func TestLivenessUnsafeRedirectNeverReachesTransport(t *testing.T) {
	attempts := 0
	transport := livenessRoundTripFunc(func(r *http.Request) (*http.Response, error) {
		attempts++
		resp := livenessTestResponse(http.StatusFound, "")
		resp.Header.Set("Location", "http://127.0.0.1./private")
		return resp, nil
	})
	p := NewLivenessProber(LivenessProberConfig{HTTPClient: &http.Client{Transport: transport}})
	if got := p.probeOne(context.Background(), LivenessTarget{EndpointURL: "https://example.com/redirect"}); got.Status != LivenessStatusDegraded || attempts != 1 {
		t.Fatalf("unsafe redirect: %+v, attempts %d", got, attempts)
	}
}

func TestLivenessProductionTransportDoesNotReplayRequests(t *testing.T) {
	transport := NewSSRFProtectedHTTPClient(time.Second).Transport.(*http.Transport)
	if !transport.DisableKeepAlives || !transport.Protocols.HTTP1() || transport.Protocols.HTTP2() || transport.Protocols.UnencryptedHTTP2() || transport.DialContext == nil || transport.Proxy != nil {
		t.Fatal("liveness client must use direct, protected, fresh HTTP/1 connections")
	}
	synctest.Test(t, func(t *testing.T) {
		client := NewSSRFProtectedHTTPClient(time.Second)
		// Exercise the real HTTP/1 transport with an in-memory connection.
		// No listener, DNS, or network write is necessary.
		var dials atomic.Int32
		attempts := make(chan struct{}, 4)
		client.Transport.(*http.Transport).DialContext = func(context.Context, string, string) (net.Conn, error) {
			n := dials.Add(1)
			peer, remote := net.Pipe()
			go func() {
				defer remote.Close()
				reader := bufio.NewReader(remote)
				for i := 0; i < 2; i++ {
					if _, err := http.ReadRequest(reader); err != nil {
						return
					}
					attempts <- struct{}{}
					if n != 1 || i != 0 {
						return // connection lost after the request arrived
					}
					_, _ = io.WriteString(remote, "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
				}
			}()
			return peer, nil
		}
		p := NewLivenessProber(LivenessProberConfig{HTTPClient: client})
		target := LivenessTarget{EndpointURL: "http://example.com/status"}
		if got := p.probeOne(context.Background(), target); got.Status != LivenessStatusOperational {
			t.Fatalf("first probe: %+v", got)
		}
		if got := p.probeOne(context.Background(), target); got.Status != LivenessStatusDegraded || dials.Load() != 2 || len(attempts) != 2 {
			t.Fatalf("failed probe was replayed: %+v, dials %d, sends %d", got, dials.Load(), len(attempts))
		}
	})
}

func TestLivenessRedirectKeepsCumulativeNetworkTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		attempts := 0
		transport := livenessRoundTripFunc(func(r *http.Request) (*http.Response, error) {
			attempts++
			if attempts == 1 {
				time.Sleep(20 * time.Millisecond)
				resp := livenessTestResponse(http.StatusFound, "")
				resp.Header.Set("Location", "/final")
				return resp, nil
			}
			<-r.Context().Done()
			return nil, r.Context().Err()
		})
		p := NewLivenessProber(LivenessProberConfig{RequestTimeout: 50 * time.Millisecond, HTTPClient: &http.Client{Transport: transport}})
		start := time.Now()
		got := p.probeOne(context.Background(), LivenessTarget{EndpointURL: "https://example.com/start"})
		if got.Reason != "TIMEOUT" || got.LatencyMS != 50 || attempts != 2 || time.Since(start) != 1050*time.Millisecond {
			t.Fatalf("network budget was reset or charged for pacing: %+v, sends %d, wall %v", got, attempts, time.Since(start))
		}
	})
}

func TestHostPacerAdaptiveBackoffOn429(t *testing.T) {
	pacer := newHostPacer(MinLivenessHostGap, MinLivenessHostGap)
	host := "apis.data.go.kr"
	if got := pacer.currentGapLocked(host, nil); got != MinLivenessHostGap {
		t.Fatalf("initial gap=%v want %v", got, MinLivenessHostGap)
	}
	pacer.reportOutcome(host, true)
	pacer.mu.Lock()
	afterOne := pacer.currentGapLocked(host, pacer.hosts[host])
	pacer.mu.Unlock()
	if afterOne != 2*MinLivenessHostGap {
		t.Fatalf("gap after first 429=%v want %v", afterOne, 2*MinLivenessHostGap)
	}
	for i := 0; i < 10; i++ {
		pacer.reportOutcome(host, true)
	}
	pacer.mu.Lock()
	capped := pacer.currentGapLocked(host, pacer.hosts[host])
	pacer.mu.Unlock()
	if capped != MaxLivenessBackoffGap {
		t.Fatalf("capped gap=%v want %v", capped, MaxLivenessBackoffGap)
	}
	for i := 0; i < 5; i++ {
		pacer.reportOutcome(host, false)
	}
	pacer.mu.Lock()
	steppedDown := pacer.currentGapLocked(host, pacer.hosts[host])
	pacer.mu.Unlock()
	if steppedDown != MaxLivenessBackoffGap/2 {
		t.Fatalf("gap after 5 clean=%v want %v", steppedDown, MaxLivenessBackoffGap/2)
	}
}

func TestRunSweepWithProgressEmitsIncrementalSnapshots(t *testing.T) {
	transport := livenessRoundTripFunc(func(r *http.Request) (*http.Response, error) {
		return livenessTestResponse(http.StatusUnauthorized, "SERVICE_KEY_IS_NULL"), nil
	})
	targets := LivenessTargetsDocument{
		SchemaVersion:               LivenessTargetsSchemaVersion,
		GeneratedAt:                 "2026-12-16T00:00:00Z",
		TotalRestDatasetsInRegistry: 3,
		Targets: []LivenessTarget{
			{DatasetID: "15000001", Title: "A", EndpointURL: "https://example-a.kr/a", Host: "example-a.kr"},
			{DatasetID: "15000002", Title: "B", EndpointURL: "https://example-b.kr/b", Host: "example-b.kr"},
			{DatasetID: "15000003", Title: "C", EndpointURL: "https://example-c.kr/c", Host: "example-c.kr"},
		},
	}
	prober := NewLivenessProber(LivenessProberConfig{
		Workers:        1,
		RequestTimeout: 2 * time.Second,
		HTTPClient:     &http.Client{Transport: transport},
	})
	var progressSnapshots []LivenessSnapshot
	final := prober.RunSweepWithProgress(context.Background(), targets, nil, 1, func(partial LivenessSnapshot) {
		progressSnapshots = append(progressSnapshots, partial)
	})
	if len(progressSnapshots) != 2 {
		t.Fatalf("expected 2 intermediate progress callbacks for 3 targets with every=1, got %d", len(progressSnapshots))
	}
	if progressSnapshots[0].Summary.TotalMonitored != 3 || progressSnapshots[0].Summary.Pending != 2 {
		t.Fatalf("unexpected first partial summary: %+v", progressSnapshots[0].Summary)
	}
	if progressSnapshots[1].Summary.Operational != 2 || progressSnapshots[1].Summary.Pending != 1 {
		t.Fatalf("unexpected second partial summary: %+v", progressSnapshots[1].Summary)
	}
	if final.Summary.Operational != 3 || final.Summary.Pending != 0 {
		t.Fatalf("unexpected final summary: %+v", final.Summary)
	}
}
