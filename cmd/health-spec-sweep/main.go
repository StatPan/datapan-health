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
	"net/url"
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

func loadTargetURLs(path string) (map[string]targetMeta, error) {
	urls := map[string]targetMeta{}
	if strings.TrimSpace(path) == "" {
		return urls, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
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
		return nil, err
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
	return urls, nil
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

func safeReproduceCurl(raw string) string {
	parsed, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || parsed == nil || parsed.Scheme == "" || parsed.Host == "" {
		return "curl -i -sS <redacted-url>"
	}
	parsed.RawQuery = ""
	parsed.ForceQuery = false
	parsed.Fragment = ""
	parsed.User = nil
	return fmt.Sprintf("curl -i -sS %q", parsed.String())
}

type livenessPageInfo struct {
	Total       int
	Limit       int
	Offset      int
	Returned    int
	HasMore     bool
	NextOffset  *int
	GeneratedAt string
}

func parseLivenessEntriesPage(body []byte, expectedOffset int, seen map[string]bool, out map[string]health.DatasetLiveObservation) (livenessPageInfo, error) {
	var page struct {
		GeneratedAt string `json:"generated_at"`
		Pagination  *struct {
			Total      *int  `json:"total"`
			Limit      *int  `json:"limit"`
			Offset     *int  `json:"offset"`
			Returned   *int  `json:"returned"`
			HasMore    *bool `json:"has_more"`
			NextOffset *int  `json:"next_offset"`
		} `json:"pagination"`
		Entries *[]json.RawMessage `json:"entries"`
	}
	if err := json.Unmarshal(body, &page); err != nil {
		return livenessPageInfo{}, fmt.Errorf("malformed liveness page: %w", err)
	}
	if page.Pagination == nil || page.Pagination.Total == nil || page.Pagination.Limit == nil ||
		page.Pagination.Offset == nil || page.Pagination.Returned == nil || page.Pagination.HasMore == nil {
		return livenessPageInfo{}, fmt.Errorf("malformed liveness pagination metadata")
	}
	if page.Entries == nil {
		return livenessPageInfo{}, fmt.Errorf("malformed liveness entries list")
	}
	info := livenessPageInfo{
		Total:       *page.Pagination.Total,
		Limit:       *page.Pagination.Limit,
		Offset:      *page.Pagination.Offset,
		Returned:    *page.Pagination.Returned,
		HasMore:     *page.Pagination.HasMore,
		NextOffset:  page.Pagination.NextOffset,
		GeneratedAt: strings.TrimSpace(page.GeneratedAt),
	}
	if info.Total < 0 || info.Limit < 1 || info.Limit > 500 || info.Offset < 0 || info.Offset > 100000 || info.Returned < 0 || info.Returned > 500 || info.Returned > info.Limit {
		return livenessPageInfo{}, fmt.Errorf("invalid liveness pagination bounds")
	}
	if expectedOffset >= 0 && info.Offset != expectedOffset {
		return livenessPageInfo{}, fmt.Errorf("liveness page offset %d != expected %d", info.Offset, expectedOffset)
	}
	entries := *page.Entries
	if info.Returned != len(entries) {
		return livenessPageInfo{}, fmt.Errorf("liveness returned %d != entries %d", info.Returned, len(entries))
	}
	if info.NextOffset != nil && *info.NextOffset != info.Offset+info.Returned {
		return livenessPageInfo{}, fmt.Errorf("liveness next_offset %d != offset+returned %d", *info.NextOffset, info.Offset+info.Returned)
	}
	if info.HasMore && (info.NextOffset == nil || info.Returned == 0) {
		return livenessPageInfo{}, fmt.Errorf("liveness has_more without next_offset/returned progress")
	}
	for _, rawEntry := range entries {
		var e struct {
			DatasetID  string `json:"dataset_id"`
			Status     string `json:"status"`
			HTTPStatus int    `json:"http_status"`
			Reason     string `json:"reason"`
		}
		if err := json.Unmarshal(rawEntry, &e); err != nil {
			return livenessPageInfo{}, fmt.Errorf("malformed liveness entry: %w", err)
		}
		id := strings.TrimSpace(e.DatasetID)
		if id == "" {
			return livenessPageInfo{}, fmt.Errorf("liveness entry missing dataset_id")
		}
		if seen != nil {
			if seen[id] {
				return livenessPageInfo{}, fmt.Errorf("duplicate liveness dataset_id %q", id)
			}
			seen[id] = true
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
	return info, nil
}

func parseLivenessEntries(body []byte, out map[string]health.DatasetLiveObservation) (bool, *int, int, error) {
	info, err := parseLivenessEntriesPage(body, -1, map[string]bool{}, out)
	if err != nil {
		return false, nil, 0, err
	}
	return info.HasMore, info.NextOffset, info.Returned, nil
}

type livenessFetchResult struct {
	Observations          map[string]health.DatasetLiveObservation
	Complete              bool
	Pages                 int
	Reason                string
	Err                   error
	GeneratedAtFirst      string
	GeneratedAtLast       string
	GeneratedAtConsistent bool
}

func fetchLiveness(client *http.Client, baseURL string, policy health.RetryPolicy, httpCalls *atomic.Int64, exceptions *[]health.ExceptionQueueItem) livenessFetchResult {
	result := livenessFetchResult{
		Observations:          make(map[string]health.DatasetLiveObservation, 8000),
		GeneratedAtConsistent: true,
	}
	if strings.TrimSpace(baseURL) == "" {
		return result
	}
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	interval := time.Duration(policy.RetryIntervalMS) * time.Millisecond
	offset := 0
	const limit = 500
	const maxPages = 1000
	seen := map[string]bool{}
	totalExpected := -1
	fetchedCount := 0
	for pages := 0; ; pages++ {
		if pages >= maxPages {
			result.Reason = health.InputReasonIncompletePage
			result.Err = fmt.Errorf("liveness pagination exceeded %d pages", maxPages)
			return result
		}
		reqURL := fmt.Sprintf("%s?limit=%d&offset=%d", base, limit, offset)
		status, body, attempts, err := httpGetWithRetry(client, reqURL, policy.MaxRetries, interval, httpCalls)
		if err != nil {
			*exceptions = append(*exceptions, health.ExceptionQueueItem{
				ID:              fmt.Sprintf("http:liveness:%d", offset),
				ExceptionType:   health.ExceptionTypeHTTPRetryExhausted,
				Target:          base,
				Cause:           fmt.Sprintf("liveness fetch exhausted %d attempts at offset %d", attempts, offset),
				Input:           map[string]any{"limit": limit, "offset": offset, "http_status": status},
				ReproduceCmd:    safeReproduceCurl(base),
				LastResponseRaw: string(body),
				RetryAttempts:   attempts,
				RetryIntervalMS: policy.RetryIntervalMS,
				Owner:           health.ExceptionQueueOwner,
			})
			result.Reason = health.InputReasonFetchFailed
			result.Err = err
			return result
		}
		if status == http.StatusBadRequest && offset == 0 {
			// Edge gateway blocks query strings — classify as route_constraint with zero retries.
			*exceptions = append(*exceptions, health.ExceptionQueueItem{
				ID:              "route:liveness:pagination-query",
				ExceptionType:   health.ExceptionTypeRouteConstraint,
				Target:          base,
				Cause:           "edge gateway blocks query string (?limit=&offset=) with HTTP 400",
				Input:           map[string]any{"limit": limit, "offset": offset, "http_status": status},
				ReproduceCmd:    safeReproduceCurl(base),
				LastResponseRaw: string(body),
				RetryAttempts:   attempts,
				RetryIntervalMS: policy.RetryIntervalMS,
				Owner:           health.PlatformHandoffOwner,
			})
			bareStatus, bareBody, bareAttempts, bareErr := httpGetWithRetry(client, base, policy.MaxRetries, interval, httpCalls)
			result.Reason = health.InputReasonHTTP400Pagination
			if bareErr != nil || bareStatus != http.StatusOK {
				*exceptions = append(*exceptions, health.ExceptionQueueItem{
					ID:              "http:liveness:bare-fallback",
					ExceptionType:   health.ExceptionTypeHTTPRetryExhausted,
					Target:          base,
					Cause:           fmt.Sprintf("liveness bare fallback failed: status=%d", bareStatus),
					Input:           map[string]any{"http_status": bareStatus},
					ReproduceCmd:    safeReproduceCurl(base),
					LastResponseRaw: string(bareBody),
					RetryAttempts:   bareAttempts,
					RetryIntervalMS: policy.RetryIntervalMS,
					Owner:           health.ExceptionQueueOwner,
				})
				result.Err = fmt.Errorf("liveness HTTP %d (bare fallback HTTP %d)", status, bareStatus)
				return result
			}
			info, parseErr := parseLivenessEntriesPage(bareBody, -1, seen, result.Observations)
			if parseErr != nil {
				result.Reason = health.InputReasonParseFailed
				result.Err = parseErr
				return result
			}
			if info.GeneratedAt == "" {
				result.Reason = health.InputReasonPageGeneratedAtMismatch
				result.Err = fmt.Errorf("liveness bare fallback page missing generated_at")
				return result
			}
			result.GeneratedAtFirst = info.GeneratedAt
			result.GeneratedAtLast = info.GeneratedAt
			result.Pages = 1
			result.Err = fmt.Errorf("route constraint: edge rejected pagination query (HTTP 400); joined first %d entries only", info.Returned)
			return result
		}
		if status != http.StatusOK {
			*exceptions = append(*exceptions, health.ExceptionQueueItem{
				ID:              fmt.Sprintf("http:liveness:status:%d", offset),
				ExceptionType:   health.ExceptionTypeHTTPRetryExhausted,
				Target:          base,
				Cause:           fmt.Sprintf("unexpected HTTP status %d at offset %d", status, offset),
				Input:           map[string]any{"limit": limit, "offset": offset, "http_status": status},
				ReproduceCmd:    safeReproduceCurl(base),
				LastResponseRaw: string(body),
				RetryAttempts:   attempts,
				RetryIntervalMS: policy.RetryIntervalMS,
				Owner:           health.ExceptionQueueOwner,
			})
			result.Reason = fmt.Sprintf("http_status_%d", status)
			result.Err = fmt.Errorf("liveness HTTP %d", status)
			return result
		}
		info, parseErr := parseLivenessEntriesPage(body, offset, seen, result.Observations)
		if parseErr != nil {
			result.Reason = health.InputReasonParseFailed
			result.Err = parseErr
			return result
		}
		result.Pages++
		if info.GeneratedAt == "" {
			result.Reason = health.InputReasonPageGeneratedAtMismatch
			result.Err = fmt.Errorf("liveness page at offset %d missing generated_at", offset)
			return result
		}
		if result.GeneratedAtFirst == "" {
			result.GeneratedAtFirst = info.GeneratedAt
		}
		result.GeneratedAtLast = info.GeneratedAt
		if result.GeneratedAtFirst != result.GeneratedAtLast {
			result.GeneratedAtConsistent = false
		}
		if totalExpected < 0 {
			totalExpected = info.Total
		} else if info.Total != totalExpected {
			result.Reason = health.InputReasonIncompletePage
			result.Err = fmt.Errorf("liveness total changed from %d to %d", totalExpected, info.Total)
			return result
		}
		fetchedCount += info.Returned
		if fetchedCount > totalExpected {
			result.Reason = health.InputReasonIncompletePage
			result.Err = fmt.Errorf("liveness fetched %d entries > total %d", fetchedCount, totalExpected)
			return result
		}
		if !info.HasMore {
			if fetchedCount != totalExpected {
				result.Reason = health.InputReasonIncompletePage
				result.Err = fmt.Errorf("liveness fetched %d entries != total %d", fetchedCount, totalExpected)
				return result
			}
			result.Complete = true
			return result
		}
		if info.NextOffset == nil || info.Returned == 0 || *info.NextOffset != offset+info.Returned || *info.NextOffset > 100000 {
			result.Reason = health.InputReasonIncompletePage
			result.Err = fmt.Errorf("liveness pagination incomplete at offset %d", offset)
			return result
		}
		offset = *info.NextOffset
	}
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
			mu.Lock()
			obsExecuted := liveness[id]
			obsExecuted.ReprobeAttempted = true
			obsExecuted.ReprobeExecuted = true
			liveness[id] = obsExecuted
			liveness[strings.TrimPrefix(id, "data_go_kr:")] = obsExecuted
			mu.Unlock()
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
			obs.ReprobeExecuted = true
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

type dependenciesFetchResult struct {
	Summary  health.SpecSweepCanarySummary
	Details  []health.CanaryLiveStatus
	Complete bool
	Reason   string
	Err      error
}

func fetchDependencies(client *http.Client, depsURL string, policy health.RetryPolicy, httpCalls *atomic.Int64, exceptions *[]health.ExceptionQueueItem) dependenciesFetchResult {
	var result dependenciesFetchResult
	if strings.TrimSpace(depsURL) == "" {
		return result
	}
	target := strings.TrimSpace(depsURL)
	interval := time.Duration(policy.RetryIntervalMS) * time.Millisecond
	status, body, attempts, err := httpGetWithRetry(client, target, policy.MaxRetries, interval, httpCalls)
	if err != nil || status != http.StatusOK {
		*exceptions = append(*exceptions, health.ExceptionQueueItem{
			ID:              "http:dependencies",
			ExceptionType:   health.ExceptionTypeHTTPRetryExhausted,
			Target:          target,
			Cause:           fmt.Sprintf("dependencies fetch failed: status=%d", status),
			Input:           map[string]any{"http_status": status},
			ReproduceCmd:    safeReproduceCurl(target),
			LastResponseRaw: string(body),
			RetryAttempts:   attempts,
			RetryIntervalMS: policy.RetryIntervalMS,
			Owner:           health.ExceptionQueueOwner,
		})
		result.Reason = health.InputReasonFetchFailed
		if status > 0 {
			result.Reason = fmt.Sprintf("http_status_%d", status)
		}
		result.Err = fmt.Errorf("dependencies HTTP %d", status)
		return result
	}
	var doc struct {
		Operations []json.RawMessage `json:"operations"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		result.Reason = health.InputReasonParseFailed
		result.Err = err
		return result
	}
	if len(doc.Operations) == 0 {
		result.Reason = health.InputReasonNoObservations
		result.Err = fmt.Errorf("dependencies response has no operations")
		return result
	}
	summary := health.SpecSweepCanarySummary{}
	details := make([]health.CanaryLiveStatus, 0, len(doc.Operations))
	seenIDs := map[string]bool{}
	for index, rawOp := range doc.Operations {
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
			result.Reason = health.InputReasonParseFailed
			result.Err = fmt.Errorf("parsing dependency operation %d: %w", index, err)
			return result
		}
		op.OperationID = strings.TrimSpace(op.OperationID)
		op.ObservedAt = strings.TrimSpace(op.ObservedAt)
		op.ObservationState = strings.TrimSpace(op.ObservationState)
		op.IncidentState = strings.TrimSpace(op.IncidentState)
		op.Availability = strings.TrimSpace(op.Availability)
		if op.OperationID == "" {
			result.Reason = health.InputReasonParseFailed
			result.Err = fmt.Errorf("dependency operation %d missing operation_id", index)
			return result
		}
		if seenIDs[op.OperationID] {
			result.Reason = health.InputReasonParseFailed
			result.Err = fmt.Errorf("dependency operation %d duplicate operation_id %q", index, op.OperationID)
			return result
		}
		seenIDs[op.OperationID] = true
		switch op.ObservationState {
		case "current", "stale", "not_observed", "observed":
		default:
			result.Reason = health.InputReasonParseFailed
			result.Err = fmt.Errorf("dependency operation %q invalid observation_state %q", op.OperationID, op.ObservationState)
			return result
		}
		if op.IncidentState == "" {
			result.Reason = health.InputReasonParseFailed
			result.Err = fmt.Errorf("dependency operation %q missing incident_state", op.OperationID)
			return result
		}
		switch op.Availability {
		case "operational", "degraded", "unknown":
		default:
			result.Reason = health.InputReasonParseFailed
			result.Err = fmt.Errorf("dependency operation %q invalid availability %q", op.OperationID, op.Availability)
			return result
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
		if op.ObservationState == "not_observed" || op.ObservationState == "stale" || op.Availability == "unknown" {
			summary.MissingValue++
		} else if op.Availability == "operational" {
			summary.Operational++
		} else {
			summary.Degraded++
		}
	}
	summary.Total = len(doc.Operations)
	result.Summary = summary
	result.Details = details
	result.Complete = true
	return result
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

// failedOutputPath keeps diagnostic evidence for a failed/partial refresh
// separate from the canonical path holding the last good sweep output.
func failedOutputPath(path string) string {
	if strings.TrimSpace(path) == "" {
		return ""
	}
	return path + ".failed"
}

func writeEntriesFile(path string, entries []health.DatasetSweepResult) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("creating entries directory: %w", err)
	}
	tmp := path + ".tmp"
	f, err := os.Create(tmp)
	if err != nil {
		return fmt.Errorf("creating entries file: %w", err)
	}
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmp)
		}
	}()
	w := bufio.NewWriter(f)
	for _, item := range entries {
		line, mErr := json.Marshal(item)
		if mErr != nil {
			_ = f.Close()
			return fmt.Errorf("marshaling entry: %w", mErr)
		}
		if _, wErr := w.Write(line); wErr != nil {
			_ = f.Close()
			return fmt.Errorf("writing entry: %w", wErr)
		}
		if wErr := w.WriteByte('\n'); wErr != nil {
			_ = f.Close()
			return fmt.Errorf("writing entry newline: %w", wErr)
		}
	}
	if err := w.Flush(); err != nil {
		_ = f.Close()
		return fmt.Errorf("flushing entries file: %w", err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("closing entries file: %w", err)
	}
	if err := os.Rename(tmp, path); err != nil {
		return fmt.Errorf("renaming entries file: %w", err)
	}
	cleanup = false
	return nil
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

	livenessResult := fetchLiveness(client, livenessURL, policy, &httpCalls, &transportExceptions)
	if livenessResult.Err != nil {
		fmt.Fprintf(os.Stderr, "warning: liveness fetch notice: %v\n", livenessResult.Err)
	}
	if reprobeEnabled && len(livenessResult.Observations) > 0 {
		targetURLs, err := loadTargetURLs(livenessTargetsPath)
		if err != nil {
			return false, fmt.Errorf("loading liveness targets for re-probe: %w", err)
		}
		reprobeDegraded(livenessResult.Observations, targetURLs, reprobeConcurrency, reprobeTimeout, &httpCalls)
	}

	dependenciesResult := fetchDependencies(client, dependenciesURL, policy, &httpCalls, &transportExceptions)
	if dependenciesResult.Err != nil {
		fmt.Fprintf(os.Stderr, "warning: dependencies fetch notice: %v\n", dependenciesResult.Err)
	}

	now := time.Now().UTC()
	genConsistent := livenessResult.GeneratedAtConsistent
	inputs := health.SpecSweepInputs{
		LivenessRequested:             strings.TrimSpace(livenessURL) != "",
		LivenessComplete:              livenessResult.Complete,
		LivenessPages:                 livenessResult.Pages,
		LivenessReason:                livenessResult.Reason,
		LivenessGeneratedAtFirst:      livenessResult.GeneratedAtFirst,
		LivenessGeneratedAtLast:       livenessResult.GeneratedAtLast,
		LivenessGeneratedAtConsistent: &genConsistent,
		DependenciesRequested:         strings.TrimSpace(dependenciesURL) != "",
		DependenciesComplete:          dependenciesResult.Complete,
		DependenciesReason:            dependenciesResult.Reason,
		ReprobeRequested:              reprobeEnabled,
		ReprobeDisabled:               !reprobeEnabled,
	}
	report := health.RunSpecSweepWithInputs(
		inv, enrichment, livenessResult.Observations,
		dependenciesResult.Summary, dependenciesResult.Details, canaryEscalateThreshold,
		transportExceptions, policy, baseline,
		now, time.Since(started), int(httpCalls.Load()), automationStatus, inputs,
	)

	summaryJSON, err := json.MarshalIndent(report.Summary, "", "  ")
	if err != nil {
		return false, fmt.Errorf("marshaling summary: %w", err)
	}
	if err := schemas.ValidateHealthSpecSweepV1(summaryJSON); err != nil {
		return false, fmt.Errorf("summary failed schema validation: %w", err)
	}

	gate := health.EvaluateSpecSweepGate(report.Summary, gatePolicy)
	inputsComplete := report.Summary.InputCompleteness == nil || report.Summary.InputCompleteness.Status == health.InputStatusComplete
	// Only a complete, gate-passing sweep may promote outputs to canonical
	// paths. A failed or partial refresh writes diagnostics to *.failed so it
	// never replaces previously good outputs.
	promoteOutputs := inputsComplete && gate.Passed
	targetPath := func(path string) string {
		if strings.TrimSpace(path) == "" {
			return ""
		}
		if promoteOutputs {
			return path
		}
		return failedOutputPath(path)
	}

	if target := targetPath(outPath); target != "" {
		if err := writeAtomic(target, append(summaryJSON, '\n')); err != nil {
			return false, fmt.Errorf("writing summary: %w", err)
		}
	}
	if target := targetPath(outExceptionQueuePath); target != "" {
		excJSON, mErr := json.MarshalIndent(report.ExceptionQueue, "", "  ")
		if mErr != nil {
			return false, fmt.Errorf("marshaling exception queue: %w", mErr)
		}
		if err := writeAtomic(target, append(excJSON, '\n')); err != nil {
			return false, fmt.Errorf("writing exception queue: %w", err)
		}
	}
	if target := targetPath(outEntriesPath); target != "" {
		if err := writeEntriesFile(target, report.Entries); err != nil {
			return false, fmt.Errorf("writing entries: %w", err)
		}
	}
	if target := targetPath(outGatePath); target != "" {
		gateJSON, mErr := json.MarshalIndent(gate, "", "  ")
		if mErr != nil {
			return false, fmt.Errorf("marshaling gate result: %w", mErr)
		}
		if err := writeAtomic(target, append(gateJSON, '\n')); err != nil {
			return false, fmt.Errorf("writing gate result: %w", err)
		}
	}

	fmt.Println(string(summaryJSON))
	if enforceGate && !gate.Passed {
		fmt.Fprintf(os.Stderr, "GATE FAILED: %s\n", strings.Join(gate.FailedChecks, "; "))
		return false, nil
	}
	if !inputsComplete {
		status := "missing"
		if report.Summary.InputCompleteness != nil {
			status = report.Summary.InputCompleteness.Status
		}
		fmt.Fprintf(os.Stderr, "INCOMPLETE INPUTS: status=%s\n", status)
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
	outPath := flag.String("out", "", "optional canonical output path for redacted summary JSON (datapan.health-spec-sweep.v1); failed/partial runs write <path>.failed instead of replacing good output")
	outEntriesPath := flag.String("out-entries", "", "optional canonical output path for per-dataset NDJSON verdicts; failed/partial runs write <path>.failed")
	outExceptionQueuePath := flag.String("out-exception-queue", "", "optional canonical output path for structured exception queue JSON; failed/partial runs write <path>.failed")
	outGatePath := flag.String("out-gate", "", "optional canonical output path for pass/fail gate result JSON; failed/partial runs write <path>.failed")
	baselinePath := flag.String("baseline-summary", "", "optional prior summary JSON path for side-by-side stalled comparison")
	reprobeEnabled := flag.Bool("reprobe-degraded", false, "re-probe degraded endpoints to classify root causes")
	reprobeConcurrency := flag.Int("reprobe-concurrency", 16, "concurrency for degraded endpoint re-probes")
	reprobeTimeout := flag.Duration("reprobe-timeout", 6*time.Second, "per-endpoint timeout for degraded re-probes")
	canaryEscalateThreshold := flag.Int("canary-escalate-threshold", health.DefaultCanaryEscalateThreshold, "consecutive failures required before escalating a canary to the exception queue")
	maxRetries := flag.Int("max-retries", 3, "mechanical HTTP retry count on transport/5xx/429 errors")
	retryInterval := flag.Duration("retry-interval", time.Second, "delay between mechanical HTTP retries")
	enforceGate := flag.Bool("enforce-gate", false, "exit 1 when the spec-sweep gate thresholds fail")
	defaultGate := health.DefaultSpecSweepGatePolicy()
	gateMinJudged := flag.Float64("gate-min-judged-pct", defaultGate.MinJudgedRatePct, "minimum unrounded confirmed judged ratio percentage required to pass gate, in [0,100] (provisional outcomes excluded; non-finite or out-of-range values rejected)")
	gateMaxURLDefects := flag.Int("gate-max-url-defects", defaultGate.MaxURLDefects, "maximum url_defect count allowed to pass gate")
	gateMaxProbeBlocked := flag.Int("gate-max-probe-blocked", defaultGate.MaxProbeBlocked, "maximum probe_blocked count allowed to pass gate")
	gateMaxConnFailures := flag.Int("gate-max-connection-failures", defaultGate.MaxConnectionFailures, "maximum confirmed connection_failure stalled count allowed to pass gate")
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
