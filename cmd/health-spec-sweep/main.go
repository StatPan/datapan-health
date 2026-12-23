package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/StatPan/datapan-health/internal/health"
	"github.com/StatPan/datapan-health/schemas"
)

type rawRegistryEntry struct {
	ID         string `json:"id"`
	Operations []struct {
		Endpoint       string `json:"endpoint"`
		RequestParams  []any  `json:"request_params"`
		ResponseParams []any  `json:"response_params"`
	} `json:"operations"`
	Source struct {
		Raw struct {
			EndpointURL   string `json:"end_point_url"`
			IsDeleted     string `json:"is_deleted"`
			IsListDeleted string `json:"is_list_deleted"`
		} `json:"raw"`
	} `json:"source"`
}

func loadRegistryEnrichment(path string) (map[string]health.DatasetSpecEnrichment, error) {
	if strings.TrimSpace(path) == "" {
		return nil, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var rawEntries []rawRegistryEntry
	if err := json.Unmarshal(data, &rawEntries); err != nil {
		return nil, err
	}
	out := make(map[string]health.DatasetSpecEnrichment, len(rawEntries))
	for _, item := range rawEntries {
		id := strings.TrimSpace(item.ID)
		if id == "" {
			continue
		}
		enrich := health.DatasetSpecEnrichment{
			OperationsCount: len(item.Operations),
			HasEndpointURL:  strings.TrimSpace(item.Source.Raw.EndpointURL) != "",
			SourceDeleted:   strings.EqualFold(item.Source.Raw.IsDeleted, "Y") || strings.EqualFold(item.Source.Raw.IsListDeleted, "Y"),
		}
		for _, op := range item.Operations {
			if strings.TrimSpace(op.Endpoint) != "" {
				enrich.HasEndpointURL = true
			}
			if len(op.ResponseParams) > 0 {
				enrich.HasResponseSchema = true
			}
			if len(op.RequestParams) > 0 {
				enrich.HasRequestParams = true
			}
		}
		out["data_go_kr:"+id] = enrich
	}
	return out, nil
}

type targetMeta struct {
	URL          string
	Host         string
	Organization string
}

func loadTargetURLs(path string) map[string]targetMeta {
	urls := map[string]targetMeta{}
	if strings.TrimSpace(path) == "" {
		return urls
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return urls
	}
	var doc struct {
		Targets []struct {
			DatasetID    string `json:"dataset_id"`
			EndpointURL  string `json:"endpoint_url"`
			Host         string `json:"host"`
			Organization string `json:"organization"`
		} `json:"targets"`
	}
	if err := json.Unmarshal(data, &doc); err != nil {
		return urls
	}
	for _, t := range doc.Targets {
		id := strings.TrimSpace(t.DatasetID)
		u := t.EndpointURL
		if id != "" && u != "" {
			meta := targetMeta{
				URL:          u,
				Host:         strings.TrimSpace(strings.ToLower(t.Host)),
				Organization: strings.TrimSpace(t.Organization),
			}
			urls[id] = meta
			urls["data_go_kr:"+id] = meta
		}
	}
	return urls
}

func loadBaseline(path string) (*health.SpecSweepBaselineInput, error) {
	if strings.TrimSpace(path) == "" {
		return nil, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var doc struct {
		GeneratedAt   string `json:"generated_at"`
		VerdictCounts struct {
			Healthy int `json:"healthy"`
			Stalled int `json:"stalled"`
		} `json:"verdict_counts"`
		CadenceBreakdown *struct {
			Declared int `json:"declared"`
		} `json:"cadence_breakdown"`
	}
	if err := json.Unmarshal(data, &doc); err != nil {
		return nil, err
	}
	declared := 0
	if doc.CadenceBreakdown != nil {
		declared = doc.CadenceBreakdown.Declared
	}
	return &health.SpecSweepBaselineInput{
		GeneratedAt:   doc.GeneratedAt,
		Healthy:       doc.VerdictCounts.Healthy,
		Stalled:       doc.VerdictCounts.Stalled,
		DeclaredCount: declared,
	}, nil
}

func httpGetWithRetry(client *http.Client, reqURL string, maxRetries int, interval time.Duration, httpCalls *atomic.Int64) (int, []byte, int, error) {
	if maxRetries < 0 {
		maxRetries = 0
	}
	var lastStatus int
	var lastBody []byte
	var lastErr error
	attempts := 0
	for attempt := 0; attempt <= maxRetries; attempt++ {
		if attempt > 0 && interval > 0 {
			time.Sleep(interval)
		}
		attempts++
		httpCalls.Add(1)
		resp, err := client.Get(reqURL)
		if err != nil {
			lastErr = err
			continue
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, 16*1024*1024))
		resp.Body.Close()
		lastStatus = resp.StatusCode
		lastBody = body
		if readErr != nil {
			lastErr = readErr
			continue
		}
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500 {
			lastErr = fmt.Errorf("HTTP %d", resp.StatusCode)
			continue
		}
		// Never retry 4xx (including edge route constraints).
		return resp.StatusCode, body, attempts, nil
	}
	return lastStatus, lastBody, attempts, lastErr
}

func parseLivenessEntries(body []byte, out map[string]health.DatasetLiveObservation) (bool, *int, int, error) {
	var page struct {
		Pagination struct {
			HasMore    bool `json:"has_more"`
			NextOffset *int `json:"next_offset"`
		} `json:"pagination"`
		Entries []json.RawMessage `json:"entries"`
	}
	if err := json.Unmarshal(body, &page); err != nil {
		return false, nil, 0, err
	}
	for _, rawEntry := range page.Entries {
		var e struct {
			DatasetID  string `json:"dataset_id"`
			Status     string `json:"status"`
			HTTPStatus int    `json:"http_status"`
			Reason     string `json:"reason"`
		}
		if err := json.Unmarshal(rawEntry, &e); err != nil {
			continue
		}
		id := strings.TrimSpace(e.DatasetID)
		if id == "" {
			continue
		}
		obs := health.DatasetLiveObservation{
			Present:    true,
			Status:     strings.TrimSpace(e.Status),
			HTTPStatus: e.HTTPStatus,
			Reason:     strings.TrimSpace(e.Reason),
			RawSummary: string(rawEntry),
		}
		out[id] = obs
		out["data_go_kr:"+id] = obs
	}
	return page.Pagination.HasMore, page.Pagination.NextOffset, len(page.Entries), nil
}

func fetchLiveness(client *http.Client, baseURL string, policy health.RetryPolicy, httpCalls *atomic.Int64, exceptions *[]health.ExceptionQueueItem) (map[string]health.DatasetLiveObservation, error) {
	out := make(map[string]health.DatasetLiveObservation, 8000)
	if strings.TrimSpace(baseURL) == "" {
		return out, nil
	}
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	interval := time.Duration(policy.RetryIntervalMS) * time.Millisecond
	offset := 0
	const limit = 500
	for {
		reqURL := fmt.Sprintf("%s?limit=%d&offset=%d", base, limit, offset)
		status, body, attempts, err := httpGetWithRetry(client, reqURL, policy.MaxRetries, interval, httpCalls)
		if err != nil {
			*exceptions = append(*exceptions, health.ExceptionQueueItem{
				ID:              fmt.Sprintf("http:liveness:%d", offset),
				ExceptionType:   health.ExceptionTypeHTTPRetryExhausted,
				Target:          reqURL,
				Cause:           fmt.Sprintf("liveness fetch exhausted %d attempts: %v", attempts, err),
				Input:           map[string]any{"url": reqURL, "limit": limit, "offset": offset, "http_status": status},
				ReproduceCmd:    fmt.Sprintf("curl -i -sS %q", reqURL),
				LastResponseRaw: string(body),
				RetryAttempts:   attempts,
				RetryIntervalMS: policy.RetryIntervalMS,
				Owner:           health.ExceptionQueueOwner,
			})
			return out, err
		}
		if status == http.StatusBadRequest && offset == 0 {
			// Edge gateway blocks query strings — classify as route_constraint with zero retries.
			*exceptions = append(*exceptions, health.ExceptionQueueItem{
				ID:              "route:liveness:pagination-query",
				ExceptionType:   health.ExceptionTypeRouteConstraint,
				Target:          base,
				Cause:           "edge gateway blocks query string (?limit=&offset=) with HTTP 400",
				Input:           map[string]any{"url": reqURL, "limit": limit, "offset": offset, "http_status": status},
				ReproduceCmd:    fmt.Sprintf("curl -i -sS %q", reqURL),
				LastResponseRaw: string(body),
				RetryAttempts:   attempts,
				RetryIntervalMS: policy.RetryIntervalMS,
				Owner:           health.PlatformHandoffOwner,
			})
			bareStatus, bareBody, bareAttempts, bareErr := httpGetWithRetry(client, base, policy.MaxRetries, interval, httpCalls)
			if bareErr != nil || bareStatus != http.StatusOK {
				*exceptions = append(*exceptions, health.ExceptionQueueItem{
					ID:              "http:liveness:bare-fallback",
					ExceptionType:   health.ExceptionTypeHTTPRetryExhausted,
					Target:          base,
					Cause:           fmt.Sprintf("liveness bare fallback failed: status=%d err=%v", bareStatus, bareErr),
					Input:           map[string]any{"url": base, "http_status": bareStatus},
					ReproduceCmd:    fmt.Sprintf("curl -i -sS %q", base),
					LastResponseRaw: string(bareBody),
					RetryAttempts:   bareAttempts,
					RetryIntervalMS: policy.RetryIntervalMS,
					Owner:           health.ExceptionQueueOwner,
				})
				return out, fmt.Errorf("liveness HTTP %d (bare fallback HTTP %d)", status, bareStatus)
			}
			_, _, count, parseErr := parseLivenessEntries(bareBody, out)
			if parseErr != nil {
				return out, parseErr
			}
			return out, fmt.Errorf("route constraint: edge rejected pagination query (HTTP 400); joined first %d entries only", count)
		}
		if status != http.StatusOK {
			*exceptions = append(*exceptions, health.ExceptionQueueItem{
				ID:              fmt.Sprintf("http:liveness:status:%d", offset),
				ExceptionType:   health.ExceptionTypeHTTPRetryExhausted,
				Target:          reqURL,
				Cause:           fmt.Sprintf("unexpected HTTP status %d", status),
				Input:           map[string]any{"url": reqURL, "http_status": status},
				ReproduceCmd:    fmt.Sprintf("curl -i -sS %q", reqURL),
				LastResponseRaw: string(body),
				RetryAttempts:   attempts,
				RetryIntervalMS: policy.RetryIntervalMS,
				Owner:           health.ExceptionQueueOwner,
			})
			return out, fmt.Errorf("liveness HTTP %d", status)
		}
		hasMore, nextOffset, count, parseErr := parseLivenessEntries(body, out)
		if parseErr != nil {
			return out, parseErr
		}
		if !hasMore || nextOffset == nil || count == 0 {
			break
		}
		offset = *nextOffset
		if offset > 100000 {
			break
		}
	}
	return out, nil
}

func reprobeDegraded(liveness map[string]health.DatasetLiveObservation, targetURLs map[string]targetMeta, concurrency int, timeout time.Duration, httpCalls *atomic.Int64) {
	if concurrency < 1 {
		concurrency = 1
	}
	if timeout <= 0 {
		timeout = 6 * time.Second
	}
	seen := map[string]bool{}
	var ids []string
	for k, obs := range liveness {
		if !strings.HasPrefix(k, "data_go_kr:") || obs.Status != health.LivenessStatusDegraded {
			continue
		}
		if !seen[k] {
			seen[k] = true
			ids = append(ids, k)
		}
	}
	if len(ids) == 0 {
		return
	}

	client := &http.Client{Timeout: timeout}
	sem := make(chan struct{}, concurrency)
	var mu sync.Mutex
	var wg sync.WaitGroup

	for _, fullID := range ids {
		meta, ok := targetURLs[fullID]
		if !ok {
			meta, ok = targetURLs[strings.TrimPrefix(fullID, "data_go_kr:")]
		}
		if !ok || meta.URL == "" {
			continue
		}
		wg.Add(1)
		sem <- struct{}{}
		go func(id string, m targetMeta) {
			defer wg.Done()
			defer func() { <-sem }()

			// Pre-check URL syntax, whitespace, scheme, host, and port BEFORE calling.
			if reason, valid := health.ValidateEndpointURL(m.URL); !valid {
				mu.Lock()
				obs := liveness[id]
				obs.Host = m.Host
				obs.Organization = m.Organization
				obs.ReprobeAttempted = true
				obs.ReprobeClass = health.ReprobeClassURLDefect
				obs.ReprobeError = reason
				obs.ReprobeRaw = reason
				liveness[id] = obs
				liveness[strings.TrimPrefix(id, "data_go_kr:")] = obs
				mu.Unlock()
				return
			}

			req, err := http.NewRequest(http.MethodGet, m.URL, nil)
			if err != nil {
				mu.Lock()
				obs := liveness[id]
				obs.Host = m.Host
				obs.Organization = m.Organization
				obs.ReprobeAttempted = true
				obs.ReprobeClass = health.ReprobeClassURLDefect
				obs.ReprobeError = err.Error()
				obs.ReprobeRaw = err.Error()
				liveness[id] = obs
				liveness[strings.TrimPrefix(id, "data_go_kr:")] = obs
				mu.Unlock()
				return
			}
			req.Header.Set("User-Agent", "Mozilla/5.0 (compatible; DatapanHealthSweep/1.0)")
			req.Header.Set("Accept", "application/json, application/xml, text/xml, */*")

			httpCalls.Add(1)
			resp, doErr := client.Do(req)
			statusCode := 0
			bodyStr := ""
			if doErr == nil {
				statusCode = resp.StatusCode
				b, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
				resp.Body.Close()
				bodyStr = string(b)
			}
			cls := health.ClassifyReprobeResponse(statusCode, bodyStr, doErr)
			errMsg := ""
			if doErr != nil {
				errMsg = doErr.Error()
			}
			rawSummary := bodyStr
			if rawSummary == "" && errMsg != "" {
				rawSummary = errMsg
			}

			mu.Lock()
			obs := liveness[id]
			obs.Host = m.Host
			obs.Organization = m.Organization
			obs.ReprobeAttempted = true
			obs.ReprobeClass = cls
			obs.ReprobeStatus = statusCode
			obs.ReprobeError = errMsg
			obs.ReprobeRaw = rawSummary
			liveness[id] = obs
			liveness[strings.TrimPrefix(id, "data_go_kr:")] = obs
			mu.Unlock()
		}(fullID, meta)
	}
	wg.Wait()
}

func fetchDependencies(client *http.Client, depsURL string, policy health.RetryPolicy, httpCalls *atomic.Int64, exceptions *[]health.ExceptionQueueItem) (health.SpecSweepCanarySummary, []health.CanaryLiveStatus, error) {
	var summary health.SpecSweepCanarySummary
	if strings.TrimSpace(depsURL) == "" {
		return summary, nil, nil
	}
	target := strings.TrimSpace(depsURL)
	interval := time.Duration(policy.RetryIntervalMS) * time.Millisecond
	status, body, attempts, err := httpGetWithRetry(client, target, policy.MaxRetries, interval, httpCalls)
	if err != nil || status != http.StatusOK {
		*exceptions = append(*exceptions, health.ExceptionQueueItem{
			ID:              "http:dependencies",
			ExceptionType:   health.ExceptionTypeHTTPRetryExhausted,
			Target:          target,
			Cause:           fmt.Sprintf("dependencies fetch failed: status=%d err=%v", status, err),
			Input:           map[string]any{"url": target, "http_status": status},
			ReproduceCmd:    fmt.Sprintf("curl -i -sS %q", target),
			LastResponseRaw: string(body),
			RetryAttempts:   attempts,
			RetryIntervalMS: policy.RetryIntervalMS,
			Owner:           health.ExceptionQueueOwner,
		})
		return summary, nil, fmt.Errorf("dependencies HTTP %d err=%v", status, err)
	}
	var doc struct {
		Operations []json.RawMessage `json:"operations"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		return summary, nil, err
	}
	summary.Total = len(doc.Operations)
	details := make([]health.CanaryLiveStatus, 0, len(doc.Operations))
	for _, rawOp := range doc.Operations {
		var op struct {
			OperationID         string `json:"operation_id"`
			ObservedAt          string `json:"observed_at"`
			ObservationState    string `json:"observation_state"`
			IncidentState       string `json:"incident_state"`
			PendingCount        int    `json:"pending_count"`
			ConsecutiveFailures int    `json:"consecutive_failures"`
			Availability        string `json:"availability"`
		}
		if err := json.Unmarshal(rawOp, &op); err != nil {
			continue
		}
		details = append(details, health.CanaryLiveStatus{
			OperationID:         op.OperationID,
			ObservationState:    op.ObservationState,
			Availability:        op.Availability,
			IncidentState:       op.IncidentState,
			PendingCount:        op.PendingCount,
			ConsecutiveFailures: op.ConsecutiveFailures,
			ObservedAt:          op.ObservedAt,
			RawJSON:             string(rawOp),
		})
		if op.ObservationState == "not_observed" || op.Availability == "" {
			summary.MissingValue++
		} else if op.Availability == "operational" {
			summary.Operational++
		} else {
			summary.Degraded++
		}
	}
	return summary, details, nil
}

func writeAtomic(path string, content []byte) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, content, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func runOnce(
	inventoryPath, inventoryCommitSHA, inventorySourcePath, registryRawPath, livenessTargetsPath, livenessURL, dependenciesURL string,
	outPath, outEntriesPath, outExceptionQueuePath, outGatePath, baselinePath string,
	reprobeEnabled bool, reprobeConcurrency int, reprobeTimeout time.Duration,
	canaryEscalateThreshold int,
	policy health.RetryPolicy,
	enforceGate bool,
	gatePolicy health.SpecSweepGatePolicy,
	automationStatus string,
) (bool, error) {
	started := time.Now()
	invBytes, err := os.ReadFile(inventoryPath)
	if err != nil {
		return false, fmt.Errorf("reading inventory: %w", err)
	}
	var inv health.SpecSweepInventory
	if err := json.Unmarshal(invBytes, &inv); err != nil {
		return false, fmt.Errorf("parsing inventory: %w", err)
	}
	invSum := sha256.Sum256(invBytes)
	displayPath := strings.TrimSpace(inventorySourcePath)
	if displayPath == "" {
		displayPath = strings.TrimSpace(inventoryPath)
	}
	inv.Provenance = health.SpecSweepProvenance{
		InventoryCommitSHA:   strings.TrimSpace(inventoryCommitSHA),
		InventoryGeneratedAt: strings.TrimSpace(inv.GeneratedAt),
		InventoryFilePath:    displayPath,
		InventoryFileSHA256:  hex.EncodeToString(invSum[:]),
	}
	enrichment, err := loadRegistryEnrichment(registryRawPath)
	if err != nil {
		return false, fmt.Errorf("loading registry enrichment: %w", err)
	}
	baseline, err := loadBaseline(baselinePath)
	if err != nil {
		return false, fmt.Errorf("loading baseline: %w", err)
	}

	client := &http.Client{Timeout: 30 * time.Second}
	var httpCalls atomic.Int64
	var transportExceptions []health.ExceptionQueueItem

	livenessMap, liveErr := fetchLiveness(client, livenessURL, policy, &httpCalls, &transportExceptions)
	if liveErr != nil {
		fmt.Fprintf(os.Stderr, "warning: liveness fetch notice: %v\n", liveErr)
	}
	if reprobeEnabled && len(livenessMap) > 0 {
		targetURLs := loadTargetURLs(livenessTargetsPath)
		reprobeDegraded(livenessMap, targetURLs, reprobeConcurrency, reprobeTimeout, &httpCalls)
	}

	canarySummary, canaryDetails, canaryErr := fetchDependencies(client, dependenciesURL, policy, &httpCalls, &transportExceptions)
	if canaryErr != nil {
		fmt.Fprintf(os.Stderr, "warning: dependencies fetch notice: %v\n", canaryErr)
	}

	now := time.Now().UTC()
	report := health.RunSpecSweep(
		inv, enrichment, livenessMap,
		canarySummary, canaryDetails, canaryEscalateThreshold,
		transportExceptions, policy, baseline,
		now, time.Since(started), int(httpCalls.Load()), automationStatus,
	)

	summaryJSON, err := json.MarshalIndent(report.Summary, "", "  ")
	if err != nil {
		return false, fmt.Errorf("marshaling summary: %w", err)
	}
	if err := schemas.ValidateHealthSpecSweepV1(summaryJSON); err != nil {
		return false, fmt.Errorf("summary failed schema validation: %w", err)
	}

	if strings.TrimSpace(outPath) != "" {
		if err := writeAtomic(outPath, append(summaryJSON, '\n')); err != nil {
			return false, fmt.Errorf("writing summary: %w", err)
		}
	}
	if strings.TrimSpace(outExceptionQueuePath) != "" {
		excJSON, mErr := json.MarshalIndent(report.ExceptionQueue, "", "  ")
		if mErr != nil {
			return false, fmt.Errorf("marshaling exception queue: %w", mErr)
		}
		if err := writeAtomic(outExceptionQueuePath, append(excJSON, '\n')); err != nil {
			return false, fmt.Errorf("writing exception queue: %w", err)
		}
	}
	if strings.TrimSpace(outEntriesPath) != "" {
		if err := os.MkdirAll(filepath.Dir(outEntriesPath), 0o755); err != nil {
			return false, fmt.Errorf("creating entries directory: %w", err)
		}
		tmp := outEntriesPath + ".tmp"
		f, err := os.Create(tmp)
		if err != nil {
			return false, fmt.Errorf("creating entries file: %w", err)
		}
		w := bufio.NewWriter(f)
		for _, item := range report.Entries {
			line, mErr := json.Marshal(item)
			if mErr != nil {
				f.Close()
				return false, fmt.Errorf("marshaling entry: %w", mErr)
			}
			_, _ = w.Write(line)
			_ = w.WriteByte('\n')
		}
		if err := w.Flush(); err != nil {
			f.Close()
			return false, fmt.Errorf("flushing entries file: %w", err)
		}
		_ = f.Close()
		if err := os.Rename(tmp, outEntriesPath); err != nil {
			return false, fmt.Errorf("renaming entries file: %w", err)
		}
	}

	gate := health.EvaluateSpecSweepGate(report.Summary, gatePolicy)
	if strings.TrimSpace(outGatePath) != "" {
		gateJSON, mErr := json.MarshalIndent(gate, "", "  ")
		if mErr != nil {
			return false, fmt.Errorf("marshaling gate result: %w", mErr)
		}
		if err := writeAtomic(outGatePath, append(gateJSON, '\n')); err != nil {
			return false, fmt.Errorf("writing gate result: %w", err)
		}
	}

	fmt.Println(string(summaryJSON))
	if enforceGate && !gate.Passed {
		fmt.Fprintf(os.Stderr, "GATE FAILED: %s\n", strings.Join(gate.FailedChecks, "; "))
		return false, nil
	}
	return true, nil
}

func main() {
	inventoryPath := flag.String("inventory", "", "path to health-coverage-inventory.json (required)")
	inventoryCommitSHA := flag.String("inventory-commit-sha", "", "optional full commit SHA of the Registry inventory snapshot")
	inventorySourcePath := flag.String("inventory-source-path", "", "optional logical snapshot path recorded in provenance (defaults to -inventory)")
	registryRawPath := flag.String("registry-raw", "", "optional path to data-go-kr.registry.json for endpoint/schema completeness")
	livenessTargetsPath := flag.String("liveness-targets", "config/liveness-targets.v1.json", "path to liveness-targets.v1.json for endpoint URLs during re-probe")
	livenessURL := flag.String("liveness-url", "", "optional live /datapan/v1/liveness URL to join HTTP reachability")
	dependenciesURL := flag.String("dependencies-url", "", "optional live /datapan/v1/dependencies URL to join canary summary")
	outPath := flag.String("out", "", "optional output path for redacted summary JSON (datapan.health-spec-sweep.v1)")
	outEntriesPath := flag.String("out-entries", "", "optional output path for per-dataset NDJSON verdicts")
	outExceptionQueuePath := flag.String("out-exception-queue", "", "optional output path for structured exception queue JSON")
	outGatePath := flag.String("out-gate", "", "optional output path for pass/fail gate result JSON")
	baselinePath := flag.String("baseline-summary", "", "optional prior summary JSON path for side-by-side stalled comparison")
	reprobeEnabled := flag.Bool("reprobe-degraded", false, "re-probe degraded endpoints to classify root causes")
	reprobeConcurrency := flag.Int("reprobe-concurrency", 16, "concurrency for degraded endpoint re-probes")
	reprobeTimeout := flag.Duration("reprobe-timeout", 6*time.Second, "per-endpoint timeout for degraded re-probes")
	canaryEscalateThreshold := flag.Int("canary-escalate-threshold", health.DefaultCanaryEscalateThreshold, "consecutive failures required before escalating a canary to the exception queue")
	maxRetries := flag.Int("max-retries", 3, "mechanical HTTP retry count on transport/5xx/429 errors")
	retryInterval := flag.Duration("retry-interval", time.Second, "delay between mechanical HTTP retries")
	enforceGate := flag.Bool("enforce-gate", false, "exit 1 when the spec-sweep gate thresholds fail")
	defaultGate := health.DefaultSpecSweepGatePolicy()
	gateMinJudged := flag.Float64("gate-min-judged-pct", defaultGate.MinJudgedRatePct, "minimum judged_rate_pct required to pass gate")
	gateMaxURLDefects := flag.Int("gate-max-url-defects", defaultGate.MaxURLDefects, "maximum url_defect count allowed to pass gate")
	gateMaxProbeBlocked := flag.Int("gate-max-probe-blocked", defaultGate.MaxProbeBlocked, "maximum probe_blocked count allowed to pass gate")
	gateMaxConnFailures := flag.Int("gate-max-connection-failures", defaultGate.MaxConnectionFailures, "maximum connection_failure stalled count allowed to pass gate")
	interval := flag.Duration("interval", 0, "optional periodic sweep interval (e.g. 6h); runs continuously when > 0")
	automationStatus := flag.String("automation-status", "", "automation status metadata (defaults to scheduled when -interval > 0)")
	flag.Parse()

	if strings.TrimSpace(*inventoryPath) == "" {
		fmt.Fprintln(os.Stderr, "error: -inventory is required")
		os.Exit(2)
	}

	resolvedAuto := strings.TrimSpace(*automationStatus)
	if resolvedAuto == "" {
		if *interval > 0 {
			resolvedAuto = health.SpecAutomationScheduled
		} else {
			resolvedAuto = health.SpecAutomationManualPending
		}
	}

	policy := health.RetryPolicy{
		MaxRetries:      *maxRetries,
		RetryIntervalMS: retryInterval.Milliseconds(),
	}
	if policy.MaxRetries < 0 {
		policy.MaxRetries = 0
	}
	if policy.RetryIntervalMS < 0 {
		policy.RetryIntervalMS = 0
	}

	gatePolicy := health.SpecSweepGatePolicy{
		MinJudgedRatePct:      *gateMinJudged,
		MaxHTTPRetryExhausted: defaultGate.MaxHTTPRetryExhausted,
		MaxCanaryEscalated:    defaultGate.MaxCanaryEscalated,
		MaxURLDefects:         *gateMaxURLDefects,
		MaxProbeBlocked:       *gateMaxProbeBlocked,
		MaxConnectionFailures: *gateMaxConnFailures,
	}

	exec := func() (bool, error) {
		return runOnce(
			*inventoryPath, *inventoryCommitSHA, *inventorySourcePath, *registryRawPath, *livenessTargetsPath, *livenessURL, *dependenciesURL,
			*outPath, *outEntriesPath, *outExceptionQueuePath, *outGatePath, *baselinePath,
			*reprobeEnabled, *reprobeConcurrency, *reprobeTimeout,
			*canaryEscalateThreshold, policy, *enforceGate, gatePolicy, resolvedAuto,
		)
	}

	passed, err := exec()
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
	if !passed && *interval <= 0 {
		os.Exit(1)
	}
	if *interval > 0 {
		ticker := time.NewTicker(*interval)
		defer ticker.Stop()
		for range ticker.C {
			if _, err := exec(); err != nil {
				fmt.Fprintf(os.Stderr, "error (periodic sweep): %v\n", err)
			}
		}
	}
}
