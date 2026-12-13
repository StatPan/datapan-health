package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func reviewedTargets(t *testing.T) []target {
	t.Helper()
	targets, ok := parseManifest(manifest)
	if !ok {
		t.Fatal("committed manifest failed validation")
	}
	return targets
}

func TestManifestIsClosed(t *testing.T) {
	reviewedTargets(t)
	for name, data := range map[string]string{
		"foreign host":    strings.Replace(string(manifest), `"version": 1`, `"version": 1, "host": "evil.invalid"`, 1),
		"arbitrary path":  strings.Replace(string(manifest), `"type": "fc"`, `"type": "fc", "url": "arbitrary.grib2"`, 1),
		"slash injection": strings.Replace(string(manifest), `"oper"`, `"oper/../x"`, 1),
		"wrong step":      strings.Replace(string(manifest), `360`, `240`, 1),
		"wrong type":      strings.Replace(string(manifest), `"ep"`, `"pf"`, 1),
		"duplicate":       `{"version":1,"targets":[{"model":"aifs-single","resolution":"0p25","stream":"oper","type":"fc","step_hours":360},{"model":"aifs-single","resolution":"0p25","stream":"oper","type":"fc","step_hours":360}]}`,
		"trailing value":  string(manifest) + ` {}`,
	} {
		t.Run(name, func(t *testing.T) {
			if _, ok := parseManifest([]byte(data)); ok {
				t.Fatal("unreviewed manifest accepted")
			}
		})
	}
}

func parseTime(t *testing.T, value string) time.Time {
	t.Helper()
	out, err := time.Parse(time.RFC3339Nano, value)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func TestEligibleUTCAndExactProviderPaths(t *testing.T) {
	for now, want := range map[string]string{
		"2026-12-13T07:59:59.999999999Z": "2026-12-12T12:00:00Z",
		"2026-12-13T08:00:00Z":           "2026-12-13T00:00:00Z",
		"2026-12-13T19:59:59Z":           "2026-12-13T00:00:00Z",
		"2026-12-14T05:00:00+09:00":      "2026-12-13T12:00:00Z",
		"2027-01-01T00:00:00Z":           "2026-12-31T12:00:00Z",
	} {
		got := eligibleRun(parseTime(t, now))
		if got != parseTime(t, want) {
			t.Errorf("%s: got %s, want %s", now, got, want)
		}
	}
	targets := reviewedTargets(t)
	for _, test := range []struct {
		target target
		run    string
		want   string
	}{
		{targets[0], "2026-12-13T00:00:00Z", "https://data.ecmwf.int/forecasts/20261213/00z/aifs-single/0p25/oper/20261213000000-360h-oper-fc.index"},
		{targets[0], "2026-12-13T12:00:00Z", "https://data.ecmwf.int/forecasts/20261213/12z/aifs-single/0p25/oper/20261213120000-360h-oper-fc.index"},
		{targets[1], "2026-12-13T00:00:00Z", "https://data.ecmwf.int/forecasts/20261213/00z/aifs-ens/0p25/enfo/20261213000000-360h-enfo-ep.index"},
		{targets[1], "2026-12-13T12:00:00Z", "https://data.ecmwf.int/forecasts/20261213/12z/aifs-ens/0p25/enfo/20261213120000-360h-enfo-ep.index"},
	} {
		if got := indexURL(test.target, parseTime(t, test.run)); got != test.want {
			t.Errorf("got %s, want %s", got, test.want)
		}
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return f(req) }

func fakeResponse(status int, body string) *http.Response {
	return &http.Response{StatusCode: status, Body: io.NopCloser(strings.NewReader(body)), Header: make(http.Header), ContentLength: int64(len(body))}
}

const singleRow = `{"date":"20261213","time":"1200","stream":"oper","type":"fc","step":"360","param":"private-row-marker","_offset":0,"_length":103}`
const ensRow = `{"date":"20261213","time":"1200","stream":"enfo","type":"ep","step":"336-360","param":"tpg1","_offset":42,"_length":103}`

func TestObservationBudgetAndReceiptRedaction(t *testing.T) {
	targets := reviewedTargets(t)
	now := parseTime(t, "2026-12-13T20:00:00Z")
	latest := eligibleRun(now)
	var sequence []string
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.Method != http.MethodGet || req.URL.Scheme != "https" || req.URL.Host != "data.ecmwf.int" ||
			req.URL.User != nil || req.URL.RawQuery != "" || req.URL.Fragment != "" || len(req.Header) != 0 || req.Body != nil {
			t.Fatalf("request boundary violated: %#v", req)
		}
		sequence = append(sequence, req.URL.String())
		switch req.URL.String() {
		case indexURL(targets[0], latest):
			return fakeResponse(http.StatusOK, singleRow), nil
		case indexURL(targets[1], latest), indexURL(targets[1], latest.Add(-cycleInterval)):
			return fakeResponse(http.StatusNotFound, "private-body-marker"), nil
		default:
			t.Fatalf("unexpected request: %s", req.URL)
			return nil, nil
		}
	})
	out := observe(transport, targets, now, func(delay time.Duration) {
		if delay < time.Second {
			t.Fatal("spacing below one second")
		}
		sequence = append(sequence, "wait")
	})
	wantSequence := []string{indexURL(targets[0], latest), "wait", indexURL(targets[1], latest), "wait", indexURL(targets[1], latest.Add(-cycleInterval))}
	if fmt.Sprint(sequence) != fmt.Sprint(wantSequence) {
		t.Fatalf("unexpected request sequence: %v", sequence)
	}
	wantHTTPClass := []string{"2xx", "4xx", "4xx"}
	for i, wantClass := range []string{"index_identity_ok", "not_found", "not_found"} {
		if out[i].Class != wantClass || out[i].HTTPClass != wantHTTPClass[i] || out[i].TargetSHA256 != fmt.Sprintf("%x", sha256.Sum256([]byte(sequence[i*2]))) ||
			out[i].ObservedAt.Location() != time.UTC || out[i].Run.Location() != time.UTC || out[i].Step != 360 || out[i].LatencyMS < 0 ||
			out[i].Product != []string{"ecmwf.aifs-single.oper.fc.0p25", "ecmwf.aifs-ens.enfo.ep.0p25", "ecmwf.aifs-ens.enfo.ep.0p25"}[i] {
			t.Errorf("unexpected receipt: %+v", out[i])
		}
	}
	data, err := json.Marshal(out)
	if err != nil || bytes.Contains(data, []byte("private-")) || bytes.Contains(data, []byte("https")) || bytes.Contains(data, []byte(".index")) {
		t.Fatalf("receipt leaked an endpoint or provider content: %s", data)
	}
}

func TestResponseBoundaries(t *testing.T) {
	targets := reviewedTargets(t)
	run := parseTime(t, "2026-12-13T12:00:00Z")
	for _, test := range []struct {
		name, class, body, encoding string
		reason                      validationReason
		status, contentLength       int
		product                     int
	}{
		{name: "single", class: "index_identity_ok", body: singleRow},
		{name: "ENS bucket", class: "index_identity_ok", body: strings.Replace(ensRow, "336-360", "312-336", 1) + "\n" + ensRow + "\n", product: 1},
		{name: "wrong product identity", reason: reasonWrongProduct, class: "unexpected_index", body: singleRow, product: 1},
		{name: "wrong date", reason: reasonWrongRun, class: "unexpected_index", body: strings.Replace(singleRow, "20261213", "20261212", 1)},
		{name: "wrong cycle", reason: reasonWrongRun, class: "unexpected_index", body: strings.Replace(singleRow, "1200", "0000", 1)},
		{name: "wrong step", reason: reasonWrongStep, class: "unexpected_index", body: strings.Replace(singleRow, "360", "336", 1)},
		{name: "ENS horizon absent", reason: reasonMissingHorizon, class: "unexpected_index", body: strings.Replace(ensRow, "336-360", "312-336", 1), product: 1},
		{name: "missing offset", reason: reasonMissingMetadata, class: "unexpected_index", body: strings.Replace(singleRow, `"_offset":0,`, "", 1)},
		{name: "missing product metadata", reason: reasonMissingMetadata, class: "unexpected_index", body: strings.Replace(singleRow, `"stream":"oper",`, "", 1)},
		{name: "null length", reason: reasonInvalidByteRange, class: "unexpected_index", body: strings.Replace(singleRow, `"_length":103`, `"_length":null`, 1)},
		{name: "invalid length", reason: reasonInvalidByteRange, class: "unexpected_index", body: strings.Replace(singleRow, `"_length":103`, `"_length":0`, 1)},
		{name: "invalid length type", reason: reasonInvalidRow, class: "unexpected_index", body: strings.Replace(singleRow, `"_length":103`, `"_length":"private-length-marker"`, 1)},
		{name: "empty", reason: reasonEmptyIndex, class: "unexpected_index"},
		{name: "malformed late row", reason: reasonInvalidRow, class: "unexpected_index", body: singleRow + "\nGRIB"},
		{name: "row cap", reason: reasonRowTooLarge, class: "unexpected_index", body: singleRow + strings.Repeat(" ", maxRowBytes)},
		{name: "declared over cap", reason: reasonBodyTooLarge, class: "response_too_large", contentLength: maxIndexBytes + 1},
		{name: "stream over cap", reason: reasonBodyTooLarge, class: "response_too_large", body: strings.Repeat("x", maxIndexBytes+1), contentLength: -1},
		{name: "encoding", reason: reasonUnsupportedEncoding, class: "unexpected_encoding", encoding: "private-encoding-marker", body: singleRow},
		{name: "partial", class: "unexpected_status", status: http.StatusPartialContent},
		{name: "rate limit", class: "rate_limited", status: http.StatusTooManyRequests},
		{name: "server error", class: "upstream_error", status: http.StatusBadGateway},
	} {
		t.Run(test.name, func(t *testing.T) {
			transport := roundTripFunc(func(*http.Request) (*http.Response, error) {
				status := test.status
				if status == 0 {
					status = http.StatusOK
				}
				resp := fakeResponse(status, test.body)
				if test.contentLength != 0 {
					resp.ContentLength = int64(test.contentLength)
				}
				if test.encoding != "" {
					resp.Header.Set("Content-Encoding", test.encoding)
				}
				return resp, nil
			})
			got := observeIndex(transport, targets[test.product], run)
			if got.Class != test.class || got.Reason != test.reason {
				t.Errorf("got %s/%s, want %s/%s", got.Class, got.Reason, test.class, test.reason)
			}
			data, err := json.Marshal(got)
			if err != nil || bytes.Contains(data, []byte("private-")) || bytes.Contains(data, []byte("https://")) ||
				bytes.Contains(data, []byte(`"reason":`)) != (test.reason != "") {
				t.Fatal("receipt serialization must omit raw data and absent reasons")
			}
		})
	}
}

func TestTransportRedirectProxyTimeoutAndHeaderCap(t *testing.T) {
	if requestTimeout != 10*time.Second {
		t.Fatal("the hard request deadline must be ten seconds")
	}
	t.Setenv("HTTPS_PROXY", "http://127.0.0.1:1")
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/redirect":
			w.Header().Set("Location", "/must-not-follow")
			w.WriteHeader(http.StatusFound)
		case "/slow":
			w.WriteHeader(http.StatusOK)
			w.(http.Flusher).Flush()
			<-req.Context().Done()
		case "/header":
			w.Header().Set("X-Padding", strings.Repeat("x", 2*maxHeaderBytes))
		default:
			t.Error("unexpected follow-up request")
		}
	}))
	defer server.Close()
	transport := directTransport{tlsConfig: server.Client().Transport.(*http.Transport).TLSClientConfig.Clone()}
	fixtureTarget := reviewedTargets(t)[0]
	run := parseTime(t, "2026-12-13T12:00:00Z")
	ctx, cancel := context.WithTimeout(t.Context(), requestTimeout)
	defer cancel()
	if status, class, reason := checkIndex(ctx, transport, server.URL+"/redirect", fixtureTarget, run); status != 302 || class != "redirect_blocked" || reason != "" {
		t.Fatalf("redirect classification: %d %s", status, class)
	}
	if status, class, reason := checkIndex(ctx, transport, server.URL+"/header", fixtureTarget, run); status != 0 || class != "transport_error" || reason != "" {
		t.Fatalf("over-cap header classification: %d %s", status, class)
	}
	slowCtx, cancelSlow := context.WithTimeout(t.Context(), 500*time.Millisecond)
	defer cancelSlow()
	if status, class, reason := checkIndex(slowCtx, transport, server.URL+"/slow", fixtureTarget, run); status != 200 || class != "timeout" || reason != "" {
		t.Fatalf("body timeout classification: %d %s", status, class)
	}
}

func TestOnly404AllowsFallback(t *testing.T) {
	var calls int
	transport := roundTripFunc(func(*http.Request) (*http.Response, error) {
		calls++
		return nil, errors.New("redact transport diagnostic")
	})
	out := observe(transport, reviewedTargets(t), time.Now(), func(time.Duration) {})
	if calls != 2 || len(out) != 2 || out[0].Class != "transport_error" || out[1].Class != "transport_error" {
		t.Fatalf("unexpected retries: calls=%d receipts=%+v", calls, out)
	}
}

// delayedEOF returns the last bytes with a clean EOF, not a network error.
type delayedEOF struct{ body string }

func (r delayedEOF) Read(p []byte) (int, error) {
	time.Sleep(requestTimeout + time.Nanosecond)
	return copy(p, r.body), io.EOF
}

func TestBodyDeadlineOverridesCleanEOF(t *testing.T) {
	for name, body := range map[string]string{"empty": "", "valid": singleRow} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
					resp := fakeResponse(http.StatusOK, body)
					resp.Body = io.NopCloser(delayedEOF{body})
					return resp, nil
				})
				got := observeIndex(transport, reviewedTargets(t)[0], parseTime(t, "2026-12-13T12:00:00Z"))
				if got.HTTPClass != "2xx" || got.Class != "timeout" || got.Reason != "" {
					t.Fatalf("late body: %s %s %s", got.HTTPClass, got.Class, got.Reason)
				}
			})
		})
	}
}
