package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptrace"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestExactCommittedList(t *testing.T) {
	m, err := loadManifest(listName, reviewedList)
	if err != nil || m.RegistrySHA256 != registrySHA256 || len(m.Targets) != 15 {
		t.Fatalf("load reviewed list: %d targets, %v", len(m.Targets), err)
	}
	for _, choice := range []string{"", "./" + listName, "../" + listName, "/" + listName, "https://apis.data.go.kr/test", listName + "\n"} {
		var out bytes.Buffer
		if err := run([]string{choice}, &out); err == nil || out.Len() != 0 {
			t.Fatalf("unexpected output for invalid choice %q", choice)
		}
	}
	changed := bytes.Replace(reviewedList, []byte(m.Targets[0].URL), []byte("https://apis.data.go.kr/Other/Valid/Path"), 1)
	if _, err := loadManifest(listName, changed); err == nil {
		t.Fatal("accepted an otherwise valid replacement path")
	}
	if err := run([]string{listName, "extra"}, io.Discard); err == nil {
		t.Fatal("accepted extra argument")
	}
}

func TestTargetValidation(t *testing.T) {
	for _, url := range []string{
		"http://apis.data.go.kr/a", "https://apis.data.go.kr", "https://apis.data.go.kr:443/a",
		"https://apis.data.go.kr./a", "https://apis.data.go.kr.example/a", "https://other@apis.data.go.kr/a",
		"https://apis.data.go.kr/a?", "https://apis.data.go.kr/a?k=secret", "https://apis.data.go.kr/a#",
		"https://apis.data.go.kr/a/../b", "https://apis.data.go.kr/a%2Fb", "https://apis.data.go.kr//a",
	} {
		if err := validateTargets([]target{{"12345678", url}}); err == nil {
			t.Errorf("accepted invalid target %q", url)
		}
	}
	a := target{"12345678", "https://apis.data.go.kr/a"}
	for _, targets := range [][]target{nil, make([]target, 51), {a, {a.DatasetID, a.URL + "b"}}, {a, {"87654321", a.URL}}, {{"not-an-id", a.URL}}} {
		if err := validateTargets(targets); err == nil {
			t.Error("accepted missing, oversized, duplicate or invalid identities")
		}
	}
}

func TestGeneratorClassification(t *testing.T) {
	for _, tc := range []struct {
		status int
		body   string
		admit  bool
		reason string
	}{
		{403, "no_openapi_service_error SERVICE_KEY_IS_NULL", false, "stale_no_openapi_service"},
		{404, "service_is_not_found", false, "stale_no_openapi_service"},
		{404, "SERVICE_KEY_IS_NULL", false, "stale_http_404"},
		{410, "", false, "stale_http_410"},
		{200, "<h1>404 NOT FOUND</h1>", false, "stale_html_404"},
		{201, "Page not found", false, "stale_html_404"},
		{202, "존재하지 않는", false, "stale_html_404"},
		{200, "SERVICE_KEY_IS_NULL", true, "http_200"},
		{201, "", true, "http_201"},
		{202, "", true, "http_202"},
		{204, "", true, "http_204"},
		{401, "", true, "http_401_gate"},
		{403, "", true, "http_403_gate"},
		{405, "", true, "http_405_gate"},
		{400, "service_key_is_null", true, "http_400_gate"},
		{400, "service_key_is_not_registered", true, "http_400_gate"},
		{500, "invalid_request_parameter", false, "held_http_500_server_error"},
		{400, "invalid request parameter", true, "http_400_gate"},
		{400, "no_mandatory_request_parameters", true, "http_400_gate"},
		{503, "", false, "held_http_503_server_error"},
		{429, "", false, "rejected_http_429"},
		{206, "", false, "rejected_http_206"},
	} {
		if admitted, reason := classify(tc.status, tc.body); admitted != tc.admit || reason != tc.reason {
			t.Errorf("%d %q: got %t %q; want %t %q", tc.status, tc.body, admitted, reason, tc.admit, tc.reason)
		}
	}
}

func TestProbeTransportDirectAndOneShot(t *testing.T) {
	transport := probeTransport(context.Background())
	if transport.Proxy != nil || !transport.DisableKeepAlives || !transport.DisableCompression || !transport.Protocols.HTTP1() || transport.Protocols.HTTP2() || transport.Protocols.UnencryptedHTTP2() {
		t.Fatal("transport enabled proxying, reused connections, compression, or protocol retries")
	}
}

func TestObserveSequentialRedactedReceipts(t *testing.T) {
	m, err := loadManifest(listName, reviewedList)
	if err != nil {
		t.Fatal(err)
	}
	m.Targets = m.Targets[:3]
	var events []string
	var requests []*http.Request
	const confidential = "confidential-fixture-value"
	body := &trackedBody{Reader: strings.NewReader(strings.Repeat("x", 2048) + "SERVICE_IS_NOT_FOUND" + confidential)}
	redirectBody := &trackedBody{Reader: strings.NewReader("SERVICE_KEY_IS_NULL" + confidential)}
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		requests = append(requests, req)
		events = append(events, req.URL.String())
		if req.Method != http.MethodGet || req.URL.RawQuery != "" || req.URL.User != nil || req.Body != nil || req.Header.Get("Authorization") != "" || req.Header.Get("Cookie") != "" || req.Header.Get("Proxy-Authorization") != "" {
			t.Fatal("request is not a credential-free GET")
		}
		deadline, ok := req.Context().Deadline()
		if remaining := time.Until(deadline); !ok || remaining <= 0 || remaining > 10*time.Second {
			t.Fatalf("invalid hard deadline: %v", remaining)
		}
		switch len(requests) {
		case 1:
			return &http.Response{StatusCode: 200, Body: body}, nil
		case 2:
			return &http.Response{StatusCode: 302, Header: http.Header{"Location": {"https://other.invalid/?key=" + confidential}}, Body: redirectBody}, nil
		default:
			return nil, errors.New(confidential)
		}
	})
	results := observe(m, transport, func(d time.Duration) {
		if d != time.Second {
			t.Fatalf("invalid spacing %v", d)
		}
		events = append(events, "wait")
	})
	if !reflect.DeepEqual(events, []string{m.Targets[0].URL, "wait", m.Targets[1].URL, "wait", m.Targets[2].URL}) {
		t.Fatalf("unexpected attempts or spacing: %v", events)
	}
	for _, req := range requests {
		if req.Context().Err() == nil {
			t.Fatal("request context not released")
		}
	}
	if body.read != 2048 || !body.closed || redirectBody.read != 0 || !redirectBody.closed {
		t.Fatal("body prefix cap, redirect refusal or closure not enforced")
	}
	wantClass := []string{"2xx", "3xx", "no_response"}
	wantReason := []string{"http_200", "rejected_http_302", "net_error:transport"}
	for i, r := range results {
		if r.target != m.Targets[i] || r.RegistrySHA256 != registrySHA256 || r.ObservedAt.Location() != time.UTC || r.ObservedAt.IsZero() || r.LatencyMS < 0 || r.StatusClass != wantClass[i] || r.Reason != wantReason[i] || r.Admitted != (i == 0) {
			t.Errorf("unexpected receipt: %+v", r)
		}
	}
	raw, err := json.Marshal(results)
	if err != nil || bytes.Contains(raw, []byte(confidential)) {
		t.Fatalf("failed to serialize redacted receipts: %v", err)
	}
	var parsed []map[string]any
	if err := json.Unmarshal(raw, &parsed); err != nil {
		t.Fatal(err)
	}
	wantKeys := []string{"admitted", "dataset_id", "latency_ms", "observed_at", "reason", "registry_sha256", "status_class", "url"}
	for _, row := range parsed {
		var keys []string
		for key := range row {
			keys = append(keys, key)
		}
		slices.Sort(keys)
		if !slices.Equal(keys, wantKeys) {
			t.Errorf("unexpected receipt keys: %v", keys)
		}
	}
}

type trackedBody struct {
	io.Reader
	read   int
	closed bool
}

func (b *trackedBody) Read(p []byte) (int, error) {
	n, err := b.Reader.Read(p)
	b.read += n
	return n, err
}

func (b *trackedBody) Close() error { b.closed = true; return nil }

type readFunc func([]byte) (int, error)

func (f readFunc) Read(p []byte) (int, error) { return f(p) }

func TestTimeoutReceiptPhaseAndRedaction(t *testing.T) {
	m, err := loadManifest(listName, reviewedList)
	if err != nil {
		t.Fatal(err)
	}
	m.Targets = m.Targets[:1]
	const host = "private-name.invalid"
	const addr = "192.0.2.17:443"
	const detail = "private-error-detail"
	timeout := errors.Join(context.DeadlineExceeded, errors.New(detail))
	hooks := []func(*httptrace.ClientTrace){
		func(trace *httptrace.ClientTrace) { trace.DNSStart(httptrace.DNSStartInfo{Host: host}) },
		func(trace *httptrace.ClientTrace) { trace.ConnectStart("tcp", addr) },
		func(trace *httptrace.ClientTrace) { trace.ConnectDone("tcp", addr, nil) },
		func(trace *httptrace.ClientTrace) { trace.GotConn(httptrace.GotConnInfo{}) },
		func(trace *httptrace.ClientTrace) { trace.WroteRequest(httptrace.WroteRequestInfo{}) },
	}
	for i, want := range []string{"unknown", "dns", "connect", "tls", "request_write", "headers"} {
		t.Run(want, func(t *testing.T) {
			results := observe(m, roundTripFunc(func(req *http.Request) (*http.Response, error) {
				trace := httptrace.ContextClientTrace(req.Context())
				for _, hook := range hooks[:i] {
					hook(trace)
				}
				if i >= 2 {
					// A failed late competing address attempt must not regress progress.
					trace.ConnectStart("tcp", addr)
					trace.ConnectDone("tcp", addr, timeout)
				}
				if i == 4 {
					trace.WroteRequest(httptrace.WroteRequestInfo{Err: timeout})
				}
				return nil, timeout
			}), func(time.Duration) { t.Fatal("unexpected wait for single target") })
			if got := results[0]; got.Admitted || got.Reason != timeoutReason || got.StatusClass != "no_response" || got.TimeoutPhase != want {
				t.Fatalf("unexpected timeout receipt: %+v", got)
			}
			raw, err := json.Marshal(results)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Contains(raw, []byte(`"timeout_phase":"`+want+`"`)) ||
				bytes.Contains(raw, []byte(host)) || bytes.Contains(raw, []byte(addr)) || bytes.Contains(raw, []byte(detail)) {
				t.Fatal("timeout phase missing or diagnostic values leaked")
			}
		})
	}
}

func TestProbeBodyDeadlinePreservesHold(t *testing.T) {
	for _, tc := range []struct {
		status        int
		reason, phase string
	}{
		{200, timeoutReason, "body"},
		{404, "stale_http_404", ""},
		{410, "stale_http_410", ""},
	} {
		ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
		transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: tc.status, Body: io.NopCloser(readFunc(func(p []byte) (int, error) {
				<-req.Context().Done()
				return copy(p, "SERVICE_KEY_IS_NULL fixture-body"), req.Context().Err()
			}))}, nil
		})
		status, admitted, reason, phase := probe(ctx, transport, "https://apis.data.go.kr/one")
		cancel()
		if status != tc.status || admitted || reason != tc.reason || phase != tc.phase {
			t.Errorf("body deadline incorrectly classified: %d %t %q %q", status, admitted, reason, phase)
		}
	}
}

func TestProbeRejectsUnsupportedEncodingAndUnexpectedStatus(t *testing.T) {
	for _, tc := range []struct {
		status   int
		encoding []string
		reason   string
	}{
		{200, []string{"gzip"}, "unsupported_content_encoding"},
		{200, []string{"identity", "gzip"}, "unsupported_content_encoding"},
		{404, []string{"gzip"}, "stale_http_404"},
		{101, nil, "rejected_unexpected_status"},
		{600, nil, "rejected_unexpected_status"},
	} {
		body := &trackedBody{Reader: strings.NewReader("SERVICE_KEY_IS_NULL")}
		transport := roundTripFunc(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: tc.status, Header: http.Header{"Content-Encoding": tc.encoding}, Body: body}, nil
		})
		status, admitted, reason, phase := probe(context.Background(), transport, "https://apis.data.go.kr/one")
		if status != tc.status || admitted || reason != tc.reason || phase != "" || body.read != 0 || !body.closed {
			t.Errorf("unexpected result for %+v: %d %t %q %q (read %d, closed %t)", tc, status, admitted, reason, phase, body.read, body.closed)
		}
	}
}
