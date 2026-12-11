package health

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	LivenessTargetsSchemaVersion  = "datapan.health-liveness-targets.v1"
	LivenessSnapshotSchemaVersion = "datapan.health-liveness.v1"
	LivenessProberVersion         = "liveness-prober/v1.1"

	LivenessStatusOperational = "operational"
	LivenessStatusSpecBroken  = "spec_broken"
	LivenessStatusDegraded    = "degraded"
	LivenessStatusPending     = "pending"

	maxLivenessHistoryPoints = 30
	maxLivenessBodyReadBytes = 4096
	maxLivenessRedirects     = 3
	maxLivenessTargetsFile   = 8 * 1024 * 1024
	maxLivenessStateFile     = 32 * 1024 * 1024
)

type LivenessTargetsDocument struct {
	SchemaVersion               string           `json:"schema_version"`
	GeneratedAt                 string           `json:"generated_at"`
	RegistrySnapshotDate        string           `json:"registry_snapshot_date,omitempty"`
	SourceRegistrySHA256        string           `json:"source_registry_sha256"`
	TotalRestDatasetsInRegistry int              `json:"total_rest_datasets_in_registry"`
	Targets                     []LivenessTarget `json:"targets"`
}

type LivenessTarget struct {
	DatasetID     string `json:"dataset_id"`
	Title         string `json:"title"`
	Organization  string `json:"organization"`
	Category      string `json:"category"`
	OperationName string `json:"operation_name"`
	RequestCount  int    `json:"request_count"`
	EndpointURL   string `json:"endpoint_url"`
	Host          string `json:"host"`
}

type LivenessHistoryPoint struct {
	CheckedAt  string `json:"checked_at"`
	Status     string `json:"status"`
	HTTPStatus int    `json:"http_status"`
	LatencyMS  int    `json:"latency_ms"`
	Reason     string `json:"reason"`
}

type LivenessEntry struct {
	DatasetID           string                 `json:"dataset_id"`
	Title               string                 `json:"title"`
	Organization        string                 `json:"organization"`
	Category            string                 `json:"category"`
	OperationName       string                 `json:"operation_name"`
	RequestCount        int                    `json:"request_count"`
	Host                string                 `json:"host"`
	ProbeTier           string                 `json:"probe_tier"` // "l2_endpoint" or "l1_data"
	Status              string                 `json:"status"`     // operational | spec_broken | degraded | pending
	HTTPStatus          int                    `json:"http_status"`
	Reason              string                 `json:"reason"`
	LatencyMS           int                    `json:"latency_ms"`
	AvgLatencyMS        int                    `json:"avg_latency_ms"`
	UptimePct           float64                `json:"uptime_pct"`
	ConsecutiveFailures int                    `json:"consecutive_failures"`
	LastCheckedAt       string                 `json:"last_checked_at"`
	History             []LivenessHistoryPoint `json:"history"`
}

type LivenessSummary struct {
	TotalMonitored     int     `json:"total_monitored"`
	TotalRestInCatalog int     `json:"total_rest_in_catalog"`
	Operational        int     `json:"operational"`
	SpecBroken         int     `json:"spec_broken"`
	Degraded           int     `json:"degraded"`
	Pending            int     `json:"pending"`
	OperationalPct     float64 `json:"operational_pct"`
	AvgLatencyMS       int     `json:"avg_latency_ms"`
}

type LivenessSnapshot struct {
	SchemaVersion        string          `json:"schema_version"`
	ProberVersion        string          `json:"prober_version"`
	RegistrySnapshotDate string          `json:"registry_snapshot_date,omitempty"`
	GeneratedAt          string          `json:"generated_at"`
	SweepDuration        int             `json:"sweep_duration_ms"`
	Summary              LivenessSummary `json:"summary"`
	Entries              []LivenessEntry `json:"entries"`
}

type LivenessSnapshotSource interface {
	Snapshot(context.Context) (LivenessSnapshot, error)
}

type StaticLivenessSource struct {
	Doc LivenessSnapshot
	Err error
}

func (s StaticLivenessSource) Snapshot(context.Context) (LivenessSnapshot, error) {
	if s.Err != nil {
		return LivenessSnapshot{}, s.Err
	}
	return s.Doc, nil
}

// FileLivenessSource serves atomic snapshots written by health-scheduler or health-liveness,
// caching parsed results by file mtime + size for high-throughput read serving.
type FileLivenessSource struct {
	path   string
	mu     sync.RWMutex
	modAt  time.Time
	size   int64
	cached LivenessSnapshot
	loaded bool
}

func NewFileLivenessSource(path string) *FileLivenessSource {
	return &FileLivenessSource{path: strings.TrimSpace(path)}
}

func (s *FileLivenessSource) Snapshot(context.Context) (LivenessSnapshot, error) {
	if s.path == "" {
		return LivenessSnapshot{}, errors.New("liveness state path not configured")
	}
	info, err := os.Stat(s.path)
	if err != nil {
		return LivenessSnapshot{}, err
	}
	if info.Size() > maxLivenessStateFile {
		return LivenessSnapshot{}, errors.New("liveness state file exceeds size limit")
	}
	s.mu.RLock()
	if s.loaded && info.ModTime().Equal(s.modAt) && info.Size() == s.size {
		snap := s.cached
		s.mu.RUnlock()
		return snap, nil
	}
	s.mu.RUnlock()

	raw, err := os.ReadFile(s.path)
	if err != nil {
		return LivenessSnapshot{}, err
	}
	var snap LivenessSnapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		return LivenessSnapshot{}, err
	}
	if snap.SchemaVersion != LivenessSnapshotSchemaVersion {
		return LivenessSnapshot{}, errors.New("unexpected liveness snapshot schema_version")
	}
	s.mu.Lock()
	s.modAt = info.ModTime()
	s.size = info.Size()
	s.cached = snap
	s.loaded = true
	s.mu.Unlock()
	return snap, nil
}

func isPrivateOrReservedIP(ip net.IP) bool {
	if ip == nil {
		return true
	}
	return ip.IsLoopback() ||
		ip.IsPrivate() ||
		ip.IsLinkLocalUnicast() ||
		ip.IsLinkLocalMulticast() ||
		ip.IsMulticast() ||
		ip.IsUnspecified()
}

func ValidateLivenessEndpointURL(raw string) (*url.URL, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || len(trimmed) > 512 {
		return nil, errors.New("endpoint URL is empty or too long")
	}
	u, err := url.Parse(trimmed)
	if err != nil {
		return nil, err
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, errors.New("endpoint URL must use http or https")
	}
	if u.User != nil {
		return nil, errors.New("endpoint URL must not contain userinfo")
	}
	host := strings.ToLower(strings.TrimSpace(u.Hostname()))
	if host == "" || host == "localhost" || strings.HasSuffix(host, ".local") || strings.HasSuffix(host, ".internal") || !strings.Contains(host, ".") {
		return nil, errors.New("endpoint host must be a public domain")
	}
	if ip := net.ParseIP(host); ip != nil && isPrivateOrReservedIP(ip) {
		return nil, errors.New("endpoint IP must not be private or loopback")
	}
	if p := u.Port(); p != "" {
		portNum, convErr := strconv.Atoi(p)
		if convErr != nil || (portNum != 80 && portNum != 443 && portNum != 8080 && portNum != 8443) {
			return nil, errors.New("endpoint port not allowed")
		}
	}
	return u, nil
}

func LoadLivenessTargets(path string) (LivenessTargetsDocument, error) {
	info, err := os.Stat(path)
	if err != nil {
		return LivenessTargetsDocument{}, err
	}
	if info.Size() > maxLivenessTargetsFile {
		return LivenessTargetsDocument{}, errors.New("liveness targets file exceeds size limit")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return LivenessTargetsDocument{}, err
	}
	var doc LivenessTargetsDocument
	if err := json.Unmarshal(raw, &doc); err != nil {
		return LivenessTargetsDocument{}, err
	}
	if doc.SchemaVersion != LivenessTargetsSchemaVersion {
		return LivenessTargetsDocument{}, fmt.Errorf("unexpected liveness targets schema: %q", doc.SchemaVersion)
	}
	seen := make(map[string]struct{}, len(doc.Targets))
	valid := make([]LivenessTarget, 0, len(doc.Targets))
	for _, t := range doc.Targets {
		if t.DatasetID == "" {
			continue
		}
		if _, dup := seen[t.DatasetID]; dup {
			continue
		}
		u, uErr := ValidateLivenessEndpointURL(t.EndpointURL)
		if uErr != nil {
			continue
		}
		t.Host = strings.ToLower(u.Hostname())
		seen[t.DatasetID] = struct{}{}
		valid = append(valid, t)
	}
	doc.Targets = valid
	return doc, nil
}

func ClassifyLivenessResponse(httpStatus int, body string, reqErr error) (status string, reason string) {
	if reqErr != nil {
		lowerErr := strings.ToLower(reqErr.Error())
		switch {
		case errors.Is(reqErr, context.DeadlineExceeded) || strings.Contains(lowerErr, "timeout") || strings.Contains(lowerErr, "deadline"):
			return LivenessStatusDegraded, "TIMEOUT"
		case strings.Contains(lowerErr, "no such host") || strings.Contains(lowerErr, "dns"):
			return LivenessStatusDegraded, "DNS_ERROR"
		case strings.Contains(lowerErr, "tls") || strings.Contains(lowerErr, "x509") || strings.Contains(lowerErr, "certificate"):
			return LivenessStatusDegraded, "TLS_ERROR"
		case strings.Contains(lowerErr, "refused"):
			return LivenessStatusDegraded, "CONN_REFUSED"
		default:
			return LivenessStatusDegraded, "NET_ERROR"
		}
	}

	upper := strings.ToUpper(body)

	// 1. Explicit spec/path deprecation or missing service
	if strings.Contains(upper, "NO_OPENAPI_SERVICE_ERROR") || strings.Contains(upper, "SERVICE_IS_NOT_FOUND") {
		return LivenessStatusSpecBroken, "NO_OPENAPI_SERVICE"
	}
	if httpStatus == http.StatusNotFound || httpStatus == http.StatusGone {
		return LivenessStatusSpecBroken, fmt.Sprintf("HTTP_%d", httpStatus)
	}

	// 2. Recognized public-API auth / parameter gates (proves endpoint & routing are alive)
	if strings.Contains(upper, "SERVICE_KEY_IS_NULL") ||
		strings.Contains(upper, "SERVICE_KEY_IS_NOT_REGISTERED") ||
		strings.Contains(upper, "UNREGISTERED_IP_ERROR") ||
		strings.Contains(upper, "LIMITED_NUMBER_OF_SERVICE_REQUESTS_EXCEEDS_ERROR") ||
		strings.Contains(upper, "SERVICE_ACCESS_DENIED") {
		return LivenessStatusOperational, "AUTH_GATE_OK"
	}
	if strings.Contains(upper, "INVALID_REQUEST_PARAMETER") ||
		strings.Contains(upper, "INVALID REQUEST PARAMETER") ||
		strings.Contains(upper, "NO_MANDATORY_REQUEST_PARAMETERS") ||
		strings.Contains(upper, "NODATA_ERROR") ||
		strings.Contains(upper, "NORMAL_SERVICE") ||
		strings.Contains(upper, "NORMAL SERVICE") {
		return LivenessStatusOperational, "PARAM_GATE_OK"
	}

	// 3. Explicit upstream backend/DB failure codes even on HTTP 200
	if strings.Contains(upper, "APPLICATION_ERROR") ||
		strings.Contains(upper, "DB_ERROR") ||
		strings.Contains(upper, "SERVICETIMEOUT_ERROR") ||
		strings.Contains(upper, "DEADLINE_EXCEEDED") ||
		strings.Contains(upper, "HTTP_ERROR") {
		return LivenessStatusDegraded, "UPSTREAM_ERROR"
	}

	// 4. HTTP status classes
	switch {
	case httpStatus >= 500:
		return LivenessStatusDegraded, fmt.Sprintf("HTTP_%d", httpStatus)
	case httpStatus == http.StatusTooManyRequests:
		return LivenessStatusDegraded, "RATE_LIMITED"
	case httpStatus == http.StatusUnauthorized || httpStatus == http.StatusForbidden:
		return LivenessStatusOperational, fmt.Sprintf("HTTP_%d_AUTH", httpStatus)
	case httpStatus == http.StatusMethodNotAllowed:
		return LivenessStatusOperational, "HTTP_405_POST_ONLY"
	case httpStatus >= 200 && httpStatus < 300:
		lower := strings.ToLower(body)
		if strings.Contains(lower, "404 not found") || strings.Contains(lower, "page not found") || strings.Contains(body, "존재하지 않는") {
			return LivenessStatusSpecBroken, "HTML_NOT_FOUND"
		}
		return LivenessStatusOperational, fmt.Sprintf("HTTP_%d_OK", httpStatus)
	case httpStatus == http.StatusBadRequest:
		return LivenessStatusDegraded, "HTTP_400"
	default:
		return LivenessStatusDegraded, fmt.Sprintf("HTTP_%d", httpStatus)
	}
}

type hostPacer struct {
	mu          sync.Mutex
	nextAllowed map[string]time.Time
	gatewayGap  time.Duration
	defaultGap  time.Duration
}

func newHostPacer(gatewayGap, defaultGap time.Duration) *hostPacer {
	if gatewayGap <= 0 {
		gatewayGap = 250 * time.Millisecond
	}
	if defaultGap <= 0 {
		defaultGap = 800 * time.Millisecond
	}
	return &hostPacer{
		nextAllowed: make(map[string]time.Time),
		gatewayGap:  gatewayGap,
		defaultGap:  defaultGap,
	}
}

func (p *hostPacer) wait(ctx context.Context, host string) error {
	gap := p.defaultGap
	if host == "apis.data.go.kr" {
		gap = p.gatewayGap
	}
	p.mu.Lock()
	now := time.Now()
	slot := p.nextAllowed[host]
	if slot.Before(now) {
		slot = now
	}
	p.nextAllowed[host] = slot.Add(gap)
	delay := slot.Sub(now)
	p.mu.Unlock()

	if delay <= 0 {
		return nil
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

type LivenessProberConfig struct {
	Workers        int
	RequestTimeout time.Duration
	GatewayGap     time.Duration
	PerHostGap     time.Duration
	HTTPClient     *http.Client // optional override for tests
	UserAgent      string
}

type LivenessProber struct {
	client  *http.Client
	workers int
	timeout time.Duration
	pacer   *hostPacer
	ua      string
}

func NewSSRFProtectedHTTPClient(timeout time.Duration) *http.Client {
	if timeout <= 0 {
		timeout = 6 * time.Second
	}
	dialer := &net.Dialer{
		Timeout:   4 * time.Second,
		KeepAlive: 30 * time.Second,
		Control: func(network, address string, c syscall.RawConn) error {
			host, _, err := net.SplitHostPort(address)
			if err != nil {
				return errors.New("invalid dial address")
			}
			ip := net.ParseIP(host)
			if isPrivateOrReservedIP(ip) {
				return errors.New("blocked private or reserved IP")
			}
			return nil
		},
	}
	transport := &http.Transport{
		DialContext:           dialer.DialContext,
		MaxIdleConns:          32,
		MaxIdleConnsPerHost:   8,
		IdleConnTimeout:       30 * time.Second,
		TLSHandshakeTimeout:   4 * time.Second,
		ResponseHeaderTimeout: timeout,
		ForceAttemptHTTP2:     false,
	}
	return &http.Client{
		Transport: transport,
		Timeout:   timeout,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= maxLivenessRedirects {
				return errors.New("too many redirects")
			}
			if _, err := ValidateLivenessEndpointURL(req.URL.String()); err != nil {
				return err
			}
			return nil
		},
	}
}

func NewLivenessProber(cfg LivenessProberConfig) *LivenessProber {
	workers := cfg.Workers
	if workers <= 0 {
		workers = 8
	}
	if workers > 16 {
		workers = 16
	}
	timeout := cfg.RequestTimeout
	if timeout <= 0 {
		timeout = 6 * time.Second
	}
	client := cfg.HTTPClient
	if client == nil {
		client = NewSSRFProtectedHTTPClient(timeout)
	}
	ua := strings.TrimSpace(cfg.UserAgent)
	if ua == "" {
		ua = "DatapanHealth/1.0 (+https://status.statpan.com/datapan/)"
	}
	return &LivenessProber{
		client:  client,
		workers: workers,
		timeout: timeout,
		pacer:   newHostPacer(cfg.GatewayGap, cfg.PerHostGap),
		ua:      ua,
	}
}

func (p *LivenessProber) probeOne(ctx context.Context, target LivenessTarget) LivenessHistoryPoint {
	if err := p.pacer.wait(ctx, target.Host); err != nil {
		return LivenessHistoryPoint{
			CheckedAt: time.Now().UTC().Format(time.RFC3339),
			Status:    LivenessStatusDegraded,
			Reason:    "CANCELLED",
		}
	}
	reqCtx, cancel := context.WithTimeout(ctx, p.timeout)
	defer cancel()

	t0 := time.Now()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, target.EndpointURL, nil)
	if err != nil {
		return LivenessHistoryPoint{
			CheckedAt: time.Now().UTC().Format(time.RFC3339),
			Status:    LivenessStatusDegraded,
			Reason:    "BAD_REQUEST",
		}
	}
	req.Header.Set("User-Agent", p.ua)
	req.Header.Set("Accept", "application/xml, application/json, text/xml, */*;q=0.5")

	resp, reqErr := p.client.Do(req)
	latencyMS := int(time.Since(t0).Milliseconds())
	if latencyMS < 0 {
		latencyMS = 0
	}
	checkedAt := time.Now().UTC().Format(time.RFC3339)

	if reqErr != nil {
		status, reason := ClassifyLivenessResponse(0, "", reqErr)
		return LivenessHistoryPoint{
			CheckedAt:  checkedAt,
			Status:     status,
			HTTPStatus: 0,
			LatencyMS:  latencyMS,
			Reason:     reason,
		}
	}
	defer resp.Body.Close()
	snippetBytes, _ := io.ReadAll(io.LimitReader(resp.Body, maxLivenessBodyReadBytes))
	status, reason := ClassifyLivenessResponse(resp.StatusCode, string(snippetBytes), nil)
	return LivenessHistoryPoint{
		CheckedAt:  checkedAt,
		Status:     status,
		HTTPStatus: resp.StatusCode,
		LatencyMS:  latencyMS,
		Reason:     reason,
	}
}

// RunSweep probes all targets concurrently under bounded per-host pacing,
// merges rolling 30-point history from prev (if present), and returns a complete snapshot.
func (p *LivenessProber) RunSweep(ctx context.Context, targetsDoc LivenessTargetsDocument, prev *LivenessSnapshot) LivenessSnapshot {
	start := time.Now()
	prevByID := make(map[string]LivenessEntry)
	if prev != nil {
		for _, e := range prev.Entries {
			prevByID[e.DatasetID] = e
		}
	}

	results := make([]LivenessEntry, len(targetsDoc.Targets))
	jobs := make(chan int, len(targetsDoc.Targets))
	for i := range targetsDoc.Targets {
		jobs <- i
	}
	close(jobs)

	var wg sync.WaitGroup
	workerCount := p.workers
	if len(targetsDoc.Targets) < workerCount {
		workerCount = len(targetsDoc.Targets)
	}
	if workerCount < 1 {
		workerCount = 1
	}

	for w := 0; w < workerCount; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range jobs {
				if ctx.Err() != nil {
					return
				}
				target := targetsDoc.Targets[idx]
				pt := p.probeOne(ctx, target)

				var hist []LivenessHistoryPoint
				if prior, ok := prevByID[target.DatasetID]; ok && len(prior.History) > 0 {
					hist = append(hist, prior.History...)
				}
				hist = append(hist, pt)
				if len(hist) > maxLivenessHistoryPoints {
					hist = hist[len(hist)-maxLivenessHistoryPoints:]
				}
				results[idx] = buildLivenessEntry(target, hist)
			}
		}()
	}
	wg.Wait()

	// Fill any skipped entries (e.g., context canceled) from prior state or pending
	for i, t := range targetsDoc.Targets {
		if results[i].DatasetID == "" {
			if prior, ok := prevByID[t.DatasetID]; ok {
				results[i] = prior
			} else {
				results[i] = buildLivenessEntry(t, nil)
			}
		}
	}

	snap := BuildLivenessSnapshot(results, targetsDoc.TotalRestDatasetsInRegistry, int(time.Since(start).Milliseconds()), time.Now().UTC())
	snapDate := strings.TrimSpace(targetsDoc.RegistrySnapshotDate)
	if snapDate == "" {
		snapDate = strings.TrimSpace(targetsDoc.GeneratedAt)
	}
	snap.RegistrySnapshotDate = snapDate
	return snap
}

func buildLivenessEntry(target LivenessTarget, history []LivenessHistoryPoint) LivenessEntry {
	entry := LivenessEntry{
		DatasetID:     target.DatasetID,
		Title:         target.Title,
		Organization:  target.Organization,
		Category:      target.Category,
		OperationName: target.OperationName,
		RequestCount:  target.RequestCount,
		Host:          target.Host,
		ProbeTier:     "l2_endpoint",
		Status:        LivenessStatusPending,
		History:       history,
	}
	if len(history) == 0 {
		return entry
	}
	latest := history[len(history)-1]
	entry.Status = latest.Status
	entry.HTTPStatus = latest.HTTPStatus
	entry.Reason = latest.Reason
	entry.LatencyMS = latest.LatencyMS
	entry.LastCheckedAt = latest.CheckedAt

	okCount := 0
	latSum := 0
	latCount := 0
	for _, h := range history {
		if h.Status == LivenessStatusOperational {
			okCount++
		}
		if h.LatencyMS > 0 {
			latSum += h.LatencyMS
			latCount++
		}
	}
	entry.UptimePct = math.Round((float64(okCount)/float64(len(history)))*1000) / 10
	if latCount > 0 {
		entry.AvgLatencyMS = latSum / latCount
	}
	consec := 0
	for i := len(history) - 1; i >= 0; i-- {
		if history[i].Status == LivenessStatusOperational {
			break
		}
		consec++
	}
	entry.ConsecutiveFailures = consec
	return entry
}

func BuildLivenessSnapshot(entries []LivenessEntry, totalRestCatalog int, sweepDurationMS int, generatedAt time.Time) LivenessSnapshot {
	sorted := make([]LivenessEntry, len(entries))
	copy(sorted, entries)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].RequestCount != sorted[j].RequestCount {
			return sorted[i].RequestCount > sorted[j].RequestCount
		}
		return sorted[i].DatasetID < sorted[j].DatasetID
	})

	summary := LivenessSummary{
		TotalMonitored:     len(sorted),
		TotalRestInCatalog: totalRestCatalog,
	}
	latSum := 0
	latCount := 0
	for _, e := range sorted {
		switch e.Status {
		case LivenessStatusOperational:
			summary.Operational++
		case LivenessStatusSpecBroken:
			summary.SpecBroken++
		case LivenessStatusDegraded:
			summary.Degraded++
		default:
			summary.Pending++
		}
		if e.Status == LivenessStatusOperational && e.LatencyMS > 0 {
			latSum += e.LatencyMS
			latCount++
		}
	}
	checked := summary.Operational + summary.SpecBroken + summary.Degraded
	if checked > 0 {
		summary.OperationalPct = math.Round((float64(summary.Operational)/float64(checked))*1000) / 10
	}
	if latCount > 0 {
		summary.AvgLatencyMS = latSum / latCount
	}

	return LivenessSnapshot{
		SchemaVersion: LivenessSnapshotSchemaVersion,
		ProberVersion: LivenessProberVersion,
		GeneratedAt:   generatedAt.UTC().Format(time.RFC3339),
		SweepDuration: sweepDurationMS,
		Summary:       summary,
		Entries:       sorted,
	}
}

func SaveLivenessSnapshotAtomic(path string, snap LivenessSnapshot) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	encoded, err := json.Marshal(snap)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".liveness-state-*.tmp")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpPath)
		}
	}()
	if _, err := tmp.Write(encoded); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Chmod(tmpPath, 0o644); err != nil {
		return err
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func LoadLivenessSnapshotFile(path string) (*LivenessSnapshot, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var snap LivenessSnapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		return nil, err
	}
	if snap.SchemaVersion != LivenessSnapshotSchemaVersion {
		return nil, errors.New("unexpected liveness snapshot schema")
	}
	return &snap, nil
}

// HTTPLivenessSource reads LivenessSnapshot JSON from scheduler's private HTTP endpoint
// (e.g., http://scheduler:8081/liveness) with bounded caching so public-status needs zero extra volume mounts.
type HTTPLivenessSource struct {
	endpoint string
	client   *http.Client
	ttl      time.Duration

	mu        sync.RWMutex
	cached    LivenessSnapshot
	fetchedAt time.Time
	hasCache  bool
}

func NewHTTPLivenessSource(endpoint string, timeout, ttl time.Duration) *HTTPLivenessSource {
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	if ttl <= 0 {
		ttl = 15 * time.Second
	}
	return &HTTPLivenessSource{
		endpoint: strings.TrimSpace(endpoint),
		client:   &http.Client{Timeout: timeout},
		ttl:      ttl,
	}
}

func (s *HTTPLivenessSource) Snapshot(ctx context.Context) (LivenessSnapshot, error) {
	if s.endpoint == "" {
		return LivenessSnapshot{}, errors.New("liveness HTTP endpoint not configured")
	}
	s.mu.RLock()
	if s.hasCache && time.Since(s.fetchedAt) < s.ttl {
		snap := s.cached
		s.mu.RUnlock()
		return snap, nil
	}
	s.mu.RUnlock()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.endpoint, nil)
	if err != nil {
		return LivenessSnapshot{}, err
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return LivenessSnapshot{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return LivenessSnapshot{}, fmt.Errorf("liveness upstream HTTP %d", resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxLivenessStateFile))
	if err != nil {
		return LivenessSnapshot{}, err
	}
	var snap LivenessSnapshot
	if err := json.Unmarshal(raw, &snap); err != nil {
		return LivenessSnapshot{}, err
	}
	if snap.SchemaVersion != LivenessSnapshotSchemaVersion {
		return LivenessSnapshot{}, errors.New("unexpected liveness snapshot schema")
	}
	s.mu.Lock()
	s.cached = snap
	s.fetchedAt = time.Now()
	s.hasCache = true
	s.mu.Unlock()
	return snap, nil
}
