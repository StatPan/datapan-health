// Command preadmission-check produces redacted pre-admission evidence, not a
// public status or data freshness verdict. It accepts no external target files.
package main

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"os"
	"regexp"
	"slices"
	"strings"
	"sync/atomic"
	"time"
)

const (
	listName       = "reviewed-data-go-kr.json"
	listSHA256     = "a5eb8814490951767c06e53c936f66cc2ab4685de85c7a898312f64ce0189b0a"
	registrySHA256 = "6eb07efbbfa345b0a21ede2ac0a75f3795f8ea3c12781fffc25604d389e719f9"
	maxTargets     = 50
	bodyPrefixSize = 2048
	requestTimeout = 10 * time.Second
	requestSpacing = time.Second
)

//go:embed reviewed-data-go-kr.json
var reviewedList []byte

var (
	validDatasetID = regexp.MustCompile(`^[0-9]{8}$`)
	validURL       = regexp.MustCompile(`^https://apis\.data\.go\.kr(/[A-Za-z0-9_-]+)+$`)
)

type target struct {
	DatasetID string `json:"dataset_id"`
	URL       string `json:"url"`
}

type manifest struct {
	RegistrySHA256 string   `json:"registry_sha256"`
	Targets        []target `json:"targets"`
}

type receipt struct {
	target
	ObservedAt     time.Time `json:"observed_at"`
	StatusClass    string    `json:"status_class"`
	LatencyMS      int64     `json:"latency_ms"`
	RegistrySHA256 string    `json:"registry_sha256"`
	Admitted       bool      `json:"admitted"`
	Reason         string    `json:"reason"`
	// Last observed request stage, not a diagnosis of the timeout's cause.
	TimeoutPhase string `json:"timeout_phase,omitempty"`
}

func loadManifest(choice string, raw []byte) (manifest, error) {
	var m manifest
	if choice != listName {
		return m, errors.New("select the exact committed target list")
	}
	digest := sha256.Sum256(raw)
	if hex.EncodeToString(digest[:]) != listSHA256 {
		return m, errors.New("committed target list digest mismatch")
	}
	if json.Unmarshal(raw, &m) != nil || m.RegistrySHA256 != registrySHA256 {
		return m, errors.New("invalid committed target list or Registry digest")
	}
	return m, validateTargets(m.Targets)
}

func validateTargets(targets []target) error {
	if len(targets) == 0 || len(targets) > maxTargets {
		return errors.New("invalid target count")
	}
	ids := make(map[string]bool, len(targets))
	urls := make(map[string]bool, len(targets))
	for _, t := range targets {
		if !validDatasetID.MatchString(t.DatasetID) || !validURL.MatchString(t.URL) {
			return errors.New("invalid dataset ID or HTTPS target URL")
		}
		if ids[t.DatasetID] || urls[t.URL] {
			return errors.New("duplicate dataset ID or target URL")
		}
		ids[t.DatasetID], urls[t.URL] = true, true
	}
	return nil
}

type directProbeTransport struct{}

func (directProbeTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return probeTransport(req.Context()).RoundTrip(req)
}

func probeTransport(ctx context.Context) *http.Transport {
	// A fresh connection per target prevents retry on a stale reused connection.
	// HTTP/1 only also rules out HTTP/2 stream retry. A nil Proxy means direct.
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	return &http.Transport{
		Protocols: protocols, DisableKeepAlives: true, DisableCompression: true,
		MaxResponseHeaderBytes: 64 * 1024,
		// Transport can detach its dial context from the request deadline. Use
		// the original context for DNS, TCP and TLS, and cap all socket I/O.
		DialTLSContext: func(_ context.Context, network, addr string) (net.Conn, error) {
			dialer := tls.Dialer{Config: &tls.Config{MinVersion: tls.VersionTLS12}}
			conn, err := dialer.DialContext(ctx, network, addr)
			if err != nil {
				return nil, err
			}
			if deadline, ok := ctx.Deadline(); ok {
				if err := conn.SetDeadline(deadline); err != nil {
					conn.Close()
					return nil, err
				}
			}
			return conn, nil
		},
	}
}

type requestPhase uint32

const (
	phaseUnknown requestPhase = iota
	phaseDNS
	phaseConnect
	phaseTLS
	phaseWrite
	phaseHeaders
)

func (p requestPhase) String() string {
	switch p {
	case phaseDNS:
		return "dns"
	case phaseConnect:
		return "connect"
	case phaseTLS:
		return "tls"
	case phaseWrite:
		return "request_write"
	case phaseHeaders:
		return "headers"
	default:
		return "unknown"
	}
}

type probeProgress struct{ phase atomic.Uint32 }

func (p *probeProgress) advance(next requestPhase) {
	// Address attempts may overlap, and hooks can outlive RoundTrip.
	// A later callback from an earlier phase must not roll progress back.
	for old := p.phase.Load(); old < uint32(next); old = p.phase.Load() {
		if p.phase.CompareAndSwap(old, uint32(next)) {
			return
		}
	}
}

func (p *probeProgress) trace() *httptrace.ClientTrace {
	return &httptrace.ClientTrace{
		DNSStart:     func(httptrace.DNSStartInfo) { p.advance(phaseDNS) },
		ConnectStart: func(string, string) { p.advance(phaseConnect) },
		ConnectDone: func(_, _ string, err error) {
			// Our tls.Dialer performs the handshake before returning, so
			// Transport's TLS trace hooks do not bracket this handshake.
			if err == nil {
				p.advance(phaseTLS)
			}
		},
		GotConn: func(httptrace.GotConnInfo) { p.advance(phaseWrite) },
		WroteRequest: func(info httptrace.WroteRequestInfo) {
			if info.Err == nil {
				p.advance(phaseHeaders)
			}
		},
	}
}

const timeoutReason = "net_error:timeout"

func probe(ctx context.Context, transport http.RoundTripper, url string) (int, bool, string, string) {
	var progress probeProgress
	req, err := http.NewRequestWithContext(httptrace.WithClientTrace(ctx, progress.trace()), http.MethodGet, url, nil)
	if err != nil {
		return 0, false, "net_error:request", ""
	}
	req.Header.Set("Accept", "application/xml, application/json, text/xml, */*;q=0.5")
	req.Header.Set("Accept-Encoding", "identity")
	// RoundTrip performs one transaction. No client redirect or cookie handling.
	resp, err := transport.RoundTrip(req)
	if err != nil {
		reason := networkReason(ctx, err, "transport")
		if reason == timeoutReason {
			return 0, false, reason, requestPhase(progress.phase.Load()).String()
		}
		return 0, false, reason, ""
	}
	defer resp.Body.Close()
	status := resp.StatusCode
	if status >= 300 && status < 400 {
		// Do not read a Location header or use a redirect body as route evidence.
		return status, false, fmt.Sprintf("rejected_http_%d", status), ""
	}
	if status < 200 || status >= 600 {
		return status, false, "rejected_unexpected_status", ""
	}
	if encodings := resp.Header.Values("Content-Encoding"); len(encodings) > 0 &&
		(len(encodings) != 1 || !strings.EqualFold(strings.TrimSpace(encodings[0]), "identity")) {
		if status == 404 || status == 410 {
			return status, false, fmt.Sprintf("stale_http_%d", status), ""
		}
		return status, false, "unsupported_content_encoding", ""
	}
	// Only this in-memory prefix is examined. Never log or persist it.
	prefix, err := io.ReadAll(io.LimitReader(resp.Body, bodyPrefixSize))
	if err != nil {
		if status == 404 || status == 410 {
			return status, false, fmt.Sprintf("stale_http_%d", status), ""
		}
		reason := networkReason(ctx, err, "body_read")
		if reason == timeoutReason {
			return status, false, reason, "body"
		}
		return status, false, reason, ""
	}
	admitted, reason := classify(status, string(prefix))
	return status, admitted, reason, ""
}

func networkReason(ctx context.Context, err error, fallback string) string {
	var netErr net.Error
	if errors.Is(ctx.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) ||
		(errors.As(err, &netErr) && netErr.Timeout()) {
		return timeoutReason
	}
	// Never include URLs, response content, or raw transport errors.
	return "net_error:" + fallback
}

// Match the stale markers, soft 404 and service gates in the generator. This
// checker is for new pins: a transient server error cannot establish a route,
// even if a gateway includes a service-gate marker in its error response.
func classify(status int, prefix string) (bool, string) {
	upper := strings.ToUpper(prefix)
	switch {
	case strings.Contains(upper, "NO_OPENAPI_SERVICE_ERROR"), strings.Contains(upper, "SERVICE_IS_NOT_FOUND"):
		return false, "stale_no_openapi_service"
	case status == 404 || status == 410:
		return false, fmt.Sprintf("stale_http_%d", status)
	case status == 200 || status == 201 || status == 202 || status == 204:
		lower := strings.ToLower(prefix)
		if strings.Contains(lower, "404 not found") || strings.Contains(lower, "page not found") || strings.Contains(prefix, "존재하지 않는") {
			return false, "stale_html_404"
		}
		return true, fmt.Sprintf("http_%d", status)
	case status >= 500:
		return false, fmt.Sprintf("held_http_%d_server_error", status)
	case status == 401 || status == 403 || status == 405 || slices.ContainsFunc([]string{
		"SERVICE_KEY_IS_NULL", "SERVICE_KEY_IS_NOT_REGISTERED", "INVALID_REQUEST_PARAMETER",
		"INVALID REQUEST PARAMETER", "NO_MANDATORY_REQUEST_PARAMETERS",
	}, func(marker string) bool { return strings.Contains(upper, marker) }):
		return true, fmt.Sprintf("http_%d_gate", status)
	default:
		return false, fmt.Sprintf("rejected_http_%d", status)
	}
}

func statusClass(status int) string {
	switch {
	case status == 0:
		return "no_response"
	case status >= 100 && status < 600:
		return fmt.Sprintf("%dxx", status/100)
	default:
		return "other"
	}
}

func observe(m manifest, transport http.RoundTripper, wait func(time.Duration)) []receipt {
	receipts := make([]receipt, 0, len(m.Targets))
	for i, t := range m.Targets {
		if i > 0 {
			// Space completed transactions, not only their starts.
			wait(requestSpacing)
		}
		start := time.Now()
		ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
		status, admitted, reason, phase := probe(ctx, transport, t.URL)
		cancel()
		receipts = append(receipts, receipt{
			target: t, ObservedAt: time.Now().UTC(), StatusClass: statusClass(status),
			LatencyMS: time.Since(start).Milliseconds(), RegistrySHA256: m.RegistrySHA256,
			Admitted: admitted, Reason: reason, TimeoutPhase: phase,
		})
	}
	return receipts
}

func run(args []string, output io.Writer) error {
	if len(args) != 1 {
		return errors.New("provide exactly one committed target list name")
	}
	m, err := loadManifest(args[0], reviewedList)
	if err != nil {
		return err
	}
	if err := json.NewEncoder(output).Encode(observe(m, directProbeTransport{}, time.Sleep)); err != nil {
		return errors.New("could not write redacted receipts")
	}
	return nil
}

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
