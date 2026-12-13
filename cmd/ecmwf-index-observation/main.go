// ECMWF index observation is an isolated manual probe, not a forecast collector.
package main

import (
	"bytes"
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
	"os"
	"strconv"
	"strings"
	"time"
)

const (
	origin          = "https://data.ecmwf.int/forecasts"
	publicationLag  = 8 * time.Hour // Conservative allowance for the 360-hour objects; not an upstream SLA.
	cycleInterval   = 12 * time.Hour
	requestInterval = time.Second
	requestTimeout  = 10 * time.Second
	maxIndexBytes   = 256 << 10
	maxHeaderBytes  = 16 << 10
	maxRowBytes     = 4 << 10
)

//go:embed targets.v1.json
var manifest []byte

type target struct {
	Model      string `json:"model"`
	Resolution string `json:"resolution"`
	Stream     string `json:"stream"`
	Type       string `json:"type"`
	Step       int    `json:"step_hours"`
}

func parseManifest(data []byte) ([]target, bool) {
	var list struct {
		Version int      `json:"version"`
		Targets []target `json:"targets"`
	}
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if dec.Decode(&list) != nil || dec.Decode(new(any)) != io.EOF || list.Version != 1 || len(list.Targets) != 2 {
		return nil, false
	}
	seen := make(map[string]bool, len(list.Targets))
	for _, t := range list.Targets {
		switch t.Model {
		case "aifs-single":
			if t.Stream != "oper" || t.Type != "fc" {
				return nil, false
			}
		case "aifs-ens":
			if t.Stream != "enfo" || t.Type != "ep" {
				return nil, false
			}
		default:
			return nil, false
		}
		if t.Resolution != "0p25" || t.Step != 360 || seen[t.Model] {
			return nil, false
		}
		seen[t.Model] = true
	}
	return list.Targets, true
}

func eligibleRun(now time.Time) time.Time {
	return now.UTC().Add(-publicationLag).Truncate(cycleInterval)
}

// ecmwf-opendata's HOURLY_PATTERN + get_parts suffix, with the ep end-step bucket.
// Only called with manifest-validated products and a derived 00Z/12Z UTC run.
func indexURL(t target, run time.Time) string {
	return fmt.Sprintf("%s/%s/%sz/%s/%s/%s/%s-%dh-%s-%s.index", origin,
		run.Format("20060102"), run.Format("15"), t.Model, t.Resolution, t.Stream,
		run.Format("20060102150405"), t.Step, t.Stream, t.Type)
}

// validationReason contains only fixed codes; it never carries provider data.
type validationReason string

const (
	reasonEmptyIndex          validationReason = "empty_index"
	reasonRowTooLarge         validationReason = "row_too_large"
	reasonInvalidRow          validationReason = "invalid_row"
	reasonMissingMetadata     validationReason = "missing_metadata"
	reasonInvalidByteRange    validationReason = "invalid_byte_range"
	reasonWrongRun            validationReason = "run_mismatch"
	reasonWrongProduct        validationReason = "product_mismatch"
	reasonWrongStep           validationReason = "step_mismatch"
	reasonMissingHorizon      validationReason = "horizon_missing"
	reasonUnsupportedEncoding validationReason = "unsupported_encoding"
	reasonBodyTooLarge        validationReason = "body_too_large"
)

type receipt struct {
	TargetSHA256 string           `json:"target_sha256"`
	ObservedAt   time.Time        `json:"observed_at_utc"`
	HTTPClass    string           `json:"http_class"`
	Class        string           `json:"class"`
	Reason       validationReason `json:"reason,omitempty"`
	LatencyMS    int64            `json:"latency_ms"`
	Product      string           `json:"product"`
	Run          time.Time        `json:"run_utc"`
	Step         int              `json:"step_hours"`
}

type directTransport struct{ tlsConfig *tls.Config }

func (d directTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	// One RoundTrip has no redirect or cookie handling. HTTP/1 on a fresh
	// connection also prevents retries on reused connections or streams.
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	transport := &http.Transport{
		Protocols:              protocols,
		Proxy:                  nil, // Ignore proxy environment variables.
		DisableCompression:     true,
		DisableKeepAlives:      true,
		MaxResponseHeaderBytes: maxHeaderBytes,
		DialTLSContext: func(_ context.Context, network, addr string) (net.Conn, error) {
			// Transport can detach its dial context from the request deadline.
			ctx := req.Context()
			dialer := tls.Dialer{Config: d.tlsConfig}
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
	return transport.RoundTrip(req)
}

func observe(transport http.RoundTripper, targets []target, now time.Time, wait func(time.Duration)) []receipt {
	latest := eligibleRun(now)
	out := make([]receipt, 0, len(targets)*2)
	probe := func(t target, run time.Time) string {
		if len(out) > 0 {
			// Wait after the prior response, so even fast failures can't burst.
			wait(requestInterval)
		}
		r := observeIndex(transport, t, run)
		out = append(out, r)
		return r.Class
	}
	for _, t := range targets {
		if probe(t, latest) == "not_found" {
			probe(t, latest.Add(-cycleInterval))
		}
	}
	return out
}

func observeIndex(transport http.RoundTripper, t target, run time.Time) receipt {
	endpoint := indexURL(t, run)
	digest := sha256.Sum256([]byte(endpoint))
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), requestTimeout)
	defer cancel()
	status, class, reason := checkIndex(ctx, transport, endpoint, t, run)
	return receipt{
		TargetSHA256: hex.EncodeToString(digest[:]), ObservedAt: start.UTC(), HTTPClass: httpClass(status),
		Class: class, Reason: reason, LatencyMS: time.Since(start).Milliseconds(),
		Product: strings.Join([]string{"ecmwf", t.Model, t.Stream, t.Type, t.Resolution}, "."), Run: run, Step: t.Step,
	}
}

func checkIndex(ctx context.Context, transport http.RoundTripper, endpoint string, t target, run time.Time) (int, string, validationReason) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return 0, "request_invalid", ""
	}
	resp, err := transport.RoundTrip(req)
	if err != nil {
		return 0, errorClass(ctx, err, "transport_error"), ""
	}
	defer resp.Body.Close()
	status := resp.StatusCode
	switch {
	case status == http.StatusNotFound:
		return status, "not_found", ""
	case status == http.StatusTooManyRequests:
		return status, "rate_limited", ""
	case status >= 300 && status < 400:
		return status, "redirect_blocked", ""
	case status >= 500 && status < 600:
		return status, "upstream_error", ""
	case status != http.StatusOK:
		return status, "unexpected_status", ""
	}
	if resp.ContentLength > maxIndexBytes {
		return status, "response_too_large", reasonBodyTooLarge
	}
	if values := resp.Header.Values("Content-Encoding"); len(values) != 0 &&
		(len(values) != 1 || !strings.EqualFold(values[0], "identity")) {
		return status, "unexpected_encoding", reasonUnsupportedEncoding
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxIndexBytes+1))
	// A transport can finish with clean EOF even as the request expires.
	// Check the absolute budget before accepting or classifying any body.
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return status, "timeout", ""
	}
	if err != nil {
		return status, errorClass(ctx, err, "read_error"), ""
	}
	if len(body) > maxIndexBytes {
		return status, "response_too_large", reasonBodyTooLarge
	}
	if reason := validateIndex(body, t, run); reason != "" {
		return status, "unexpected_index", reason
	}
	return status, "index_identity_ok", ""
}

func httpClass(status int) string {
	if status == 0 {
		return "no_response"
	}
	if status >= 100 && status < 600 {
		return fmt.Sprintf("%dxx", status/100)
	}
	return "other"
}

func errorClass(ctx context.Context, err error, fallback string) string {
	var timeout net.Error
	if errors.Is(ctx.Err(), context.DeadlineExceeded) || (errors.As(err, &timeout) && timeout.Timeout()) {
		return "timeout"
	}
	return fallback
}

func validateIndex(body []byte, t target, run time.Time) validationReason {
	// MARS fields are strings; the byte offset and length are integers. Ignore
	// extra provider fields without logging or retaining any part of the body.
	expectedDate := run.Format("20060102")
	var hasEndStep bool
	body = bytes.TrimSuffix(body, []byte("\n"))
	if len(body) == 0 {
		return reasonEmptyIndex
	}
	for line := range bytes.SplitSeq(body, []byte("\n")) {
		var row struct {
			Date   string `json:"date"`
			Time   string `json:"time"`
			Stream string `json:"stream"`
			Type   string `json:"type"`
			Step   string `json:"step"`
			Param  string `json:"param"`
			Offset *int64 `json:"_offset"`
			Length int64  `json:"_length"`
		}
		if len(line) > maxRowBytes {
			return reasonRowTooLarge
		}
		if json.Unmarshal(line, &row) != nil {
			return reasonInvalidRow
		}
		if row.Date == "" || row.Time == "" || row.Stream == "" || row.Type == "" || row.Step == "" ||
			row.Param == "" || row.Offset == nil {
			return reasonMissingMetadata
		}
		if *row.Offset < 0 || row.Length <= 0 {
			return reasonInvalidByteRange
		}
		if row.Date != expectedDate || !matchesRunTime(row.Time, run) {
			return reasonWrongRun
		}
		if row.Stream != t.Stream || row.Type != t.Type {
			return reasonWrongProduct
		}
		end, ok := rowEndStep(row.Step, t)
		if !ok {
			return reasonWrongStep
		}
		hasEndStep = hasEndStep || end == t.Step
	}
	if !hasEndStep {
		return reasonMissingHorizon
	}
	return ""
}

func matchesRunTime(value string, run time.Time) bool {
	return value == run.Format("1504") || (run.Hour() == 0 && value == "0")
}

func rowEndStep(value string, t target) (int, bool) {
	startText, endText, interval := strings.Cut(value, "-")
	if !interval {
		endText = startText
	}
	end, err := strconv.Atoi(endText)
	if err != nil || strconv.Itoa(end) != endText || end <= 0 || end > t.Step {
		return 0, false
	}
	if interval {
		start, err := strconv.Atoi(startText)
		if err != nil || strconv.Itoa(start) != startText || start < 0 || start >= end {
			return 0, false
		}
	}
	// ENS probability index objects bucket multiple steps; Single files don't.
	return end, t.Model == "aifs-ens" || end == t.Step
}

func main() {
	targets, ok := parseManifest(manifest)
	if !ok || len(os.Args) != 1 {
		fmt.Fprintln(os.Stderr, "ECMWF observation requires the committed manifest and no arguments")
		os.Exit(1)
	}
	transport := directTransport{tlsConfig: &tls.Config{MinVersion: tls.VersionTLS12}}
	result := observe(transport, targets, time.Now(), time.Sleep)
	if err := json.NewEncoder(os.Stdout).Encode(result); err != nil {
		fmt.Fprintln(os.Stderr, "could not write redacted ECMWF receipts")
		os.Exit(1)
	}
}
