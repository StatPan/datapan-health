package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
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

func httpGetWithRetry(client *http.Client, reqURL string, maxRetries int, interval time.Duration, httpCalls *int) (int, []byte, int, error) {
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
		*httpCalls++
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

func fetchLiveness(client *http.Client, baseURL string, policy health.RetryPolicy, httpCalls *int, exceptions *[]health.ExceptionQueueItem) (map[string]health.DatasetLiveObservation, error) {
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
			*exceptions = append(*exceptions, health.ExceptionQueueItem{
				ID:              "gateway:liveness:pagination-query",
				ExceptionType:   health.ExceptionTypeGatewayQueryRejected,
				Target:          base,
				Cause:           "gateway rejected pagination query parameters with HTTP 400",
				Input:           map[string]any{"url": reqURL, "limit": limit, "offset": offset, "http_status": status},
				ReproduceCmd:    fmt.Sprintf("curl -i -sS %q", reqURL),
				LastResponseRaw: string(body),
				RetryAttempts:   attempts,
				RetryIntervalMS: policy.RetryIntervalMS,
				Owner:           health.ExceptionQueueOwner,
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
			return out, fmt.Errorf("gateway rejected pagination query (HTTP 400); joined first %d entries only", count)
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

func fetchDependencies(client *http.Client, depsURL string, policy health.RetryPolicy, httpCalls *int, exceptions *[]health.ExceptionQueueItem) (health.SpecSweepCanarySummary, []health.CanaryLiveStatus, error) {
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
			OperationID      string `json:"operation_id"`
			ObservedAt       string `json:"observed_at"`
			ObservationState string `json:"observation_state"`
			IncidentState    string `json:"incident_state"`
			Availability     string `json:"availability"`
		}
		if err := json.Unmarshal(rawOp, &op); err != nil {
			continue
		}
		details = append(details, health.CanaryLiveStatus{
			OperationID:      op.OperationID,
			ObservationState: op.ObservationState,
			Availability:     op.Availability,
			IncidentState:    op.IncidentState,
			ObservedAt:       op.ObservedAt,
			RawJSON:          string(rawOp),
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

func main() {
	inventoryPath := flag.String("inventory", "", "path to health-coverage-inventory.json (required)")
	registryRawPath := flag.String("registry-raw", "", "optional path to data-go-kr.registry.json for endpoint/schema completeness")
	livenessURL := flag.String("liveness-url", "", "optional live /datapan/v1/liveness URL to join HTTP reachability")
	dependenciesURL := flag.String("dependencies-url", "", "optional live /datapan/v1/dependencies URL to join canary summary")
	outPath := flag.String("out", "", "optional output path for redacted summary JSON (datapan.health-spec-sweep.v1)")
	outEntriesPath := flag.String("out-entries", "", "optional output path for per-dataset NDJSON verdicts")
	outExceptionQueuePath := flag.String("out-exception-queue", "", "optional output path for structured exception queue JSON (for product-main)")
	maxRetries := flag.Int("max-retries", 3, "mechanical HTTP retry count on transport/5xx/429 errors")
	retryInterval := flag.Duration("retry-interval", time.Second, "delay between mechanical HTTP retries")
	automationStatus := flag.String("automation-status", health.SpecAutomationManualPending, "automation status metadata")
	flag.Parse()

	if strings.TrimSpace(*inventoryPath) == "" {
		fmt.Fprintln(os.Stderr, "error: -inventory is required")
		os.Exit(2)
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

	started := time.Now()
	invBytes, err := os.ReadFile(*inventoryPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error reading inventory: %v\n", err)
		os.Exit(1)
	}
	var inv health.SpecSweepInventory
	if err := json.Unmarshal(invBytes, &inv); err != nil {
		fmt.Fprintf(os.Stderr, "error parsing inventory: %v\n", err)
		os.Exit(1)
	}

	enrichment, err := loadRegistryEnrichment(*registryRawPath)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error loading registry enrichment: %v\n", err)
		os.Exit(1)
	}

	client := &http.Client{Timeout: 30 * time.Second}
	httpCalls := 0
	var transportExceptions []health.ExceptionQueueItem

	livenessMap, liveErr := fetchLiveness(client, *livenessURL, policy, &httpCalls, &transportExceptions)
	if liveErr != nil {
		fmt.Fprintf(os.Stderr, "warning: liveness fetch notice: %v\n", liveErr)
	}
	canarySummary, canaryDetails, canaryErr := fetchDependencies(client, *dependenciesURL, policy, &httpCalls, &transportExceptions)
	if canaryErr != nil {
		fmt.Fprintf(os.Stderr, "warning: dependencies fetch notice: %v\n", canaryErr)
	}

	now := time.Now().UTC()
	report := health.RunSpecSweep(inv, enrichment, livenessMap, canarySummary, canaryDetails, transportExceptions, policy, now, time.Since(started), httpCalls, *automationStatus)

	summaryJSON, err := json.MarshalIndent(report.Summary, "", "  ")
	if err != nil {
		fmt.Fprintf(os.Stderr, "error marshaling summary: %v\n", err)
		os.Exit(1)
	}
	if err := schemas.ValidateHealthSpecSweepV1(summaryJSON); err != nil {
		fmt.Fprintf(os.Stderr, "error: summary failed schema validation: %v\n", err)
		os.Exit(1)
	}

	if strings.TrimSpace(*outPath) != "" {
		if err := os.MkdirAll(filepath.Dir(*outPath), 0o755); err != nil {
			fmt.Fprintf(os.Stderr, "error creating output directory: %v\n", err)
			os.Exit(1)
		}
		if err := os.WriteFile(*outPath, append(summaryJSON, '\n'), 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "error writing summary: %v\n", err)
			os.Exit(1)
		}
	}

	if strings.TrimSpace(*outExceptionQueuePath) != "" {
		if err := os.MkdirAll(filepath.Dir(*outExceptionQueuePath), 0o755); err != nil {
			fmt.Fprintf(os.Stderr, "error creating exception queue directory: %v\n", err)
			os.Exit(1)
		}
		excJSON, mErr := json.MarshalIndent(report.ExceptionQueue, "", "  ")
		if mErr != nil {
			fmt.Fprintf(os.Stderr, "error marshaling exception queue: %v\n", mErr)
			os.Exit(1)
		}
		if err := os.WriteFile(*outExceptionQueuePath, append(excJSON, '\n'), 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "error writing exception queue: %v\n", err)
			os.Exit(1)
		}
	}

	if strings.TrimSpace(*outEntriesPath) != "" {
		if err := os.MkdirAll(filepath.Dir(*outEntriesPath), 0o755); err != nil {
			fmt.Fprintf(os.Stderr, "error creating entries directory: %v\n", err)
			os.Exit(1)
		}
		f, err := os.Create(*outEntriesPath)
		if err != nil {
			fmt.Fprintf(os.Stderr, "error creating entries file: %v\n", err)
			os.Exit(1)
		}
		w := bufio.NewWriter(f)
		for _, item := range report.Entries {
			line, mErr := json.Marshal(item)
			if mErr != nil {
				f.Close()
				fmt.Fprintf(os.Stderr, "error marshaling entry: %v\n", mErr)
				os.Exit(1)
			}
			_, _ = w.Write(line)
			_ = w.WriteByte('\n')
		}
		if err := w.Flush(); err != nil {
			f.Close()
			fmt.Fprintf(os.Stderr, "error flushing entries file: %v\n", err)
			os.Exit(1)
		}
		_ = f.Close()
	}

	fmt.Println(string(summaryJSON))
}
