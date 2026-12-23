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

func fetchLiveness(client *http.Client, baseURL string, httpCalls *int) (map[string]health.DatasetLiveObservation, error) {
	if strings.TrimSpace(baseURL) == "" {
		return map[string]health.DatasetLiveObservation{}, nil
	}
	out := make(map[string]health.DatasetLiveObservation, 8000)
	base := strings.TrimRight(strings.TrimSpace(baseURL), "/")
	offset := 0
	const limit = 500
	for {
		reqURL := fmt.Sprintf("%s?limit=%d&offset=%d", base, limit, offset)
		*httpCalls++
		resp, err := client.Get(reqURL)
		if err != nil {
			return out, err
		}
		body, readErr := io.ReadAll(io.LimitReader(resp.Body, 16*1024*1024))
		resp.Body.Close()
		if readErr != nil {
			return out, readErr
		}
		if resp.StatusCode != http.StatusOK {
			if offset == 0 && resp.StatusCode == http.StatusBadRequest {
				// Some public gateways reject query strings on /datapan/v1/liveness.
				// Fall back to a single bare GET to capture the first page.
				*httpCalls++
				bareResp, bareErr := client.Get(base)
				if bareErr != nil {
					return out, bareErr
				}
				bareBody, bareReadErr := io.ReadAll(io.LimitReader(bareResp.Body, 16*1024*1024))
				bareResp.Body.Close()
				if bareReadErr != nil {
					return out, bareReadErr
				}
				if bareResp.StatusCode != http.StatusOK {
					return out, fmt.Errorf("liveness HTTP %d (bare fallback HTTP %d)", resp.StatusCode, bareResp.StatusCode)
				}
				var barePage struct {
					Entries []struct {
						DatasetID  string `json:"dataset_id"`
						Status     string `json:"status"`
						HTTPStatus int    `json:"http_status"`
						Reason     string `json:"reason"`
					} `json:"entries"`
				}
				if err := json.Unmarshal(bareBody, &barePage); err != nil {
					return out, err
				}
				for _, e := range barePage.Entries {
					id := strings.TrimSpace(e.DatasetID)
					if id == "" {
						continue
					}
					obs := health.DatasetLiveObservation{
						Present:    true,
						Status:     strings.TrimSpace(e.Status),
						HTTPStatus: e.HTTPStatus,
						Reason:     strings.TrimSpace(e.Reason),
					}
					out[id] = obs
					out["data_go_kr:"+id] = obs
				}
				return out, fmt.Errorf("gateway rejected pagination query (HTTP 400); joined first %d entries only", len(barePage.Entries))
			}
			return out, fmt.Errorf("liveness HTTP %d", resp.StatusCode)
		}
		var page struct {
			Pagination struct {
				HasMore    bool `json:"has_more"`
				NextOffset *int `json:"next_offset"`
			} `json:"pagination"`
			Entries []struct {
				DatasetID  string `json:"dataset_id"`
				Status     string `json:"status"`
				HTTPStatus int    `json:"http_status"`
				Reason     string `json:"reason"`
			} `json:"entries"`
		}
		if err := json.Unmarshal(body, &page); err != nil {
			return out, err
		}
		for _, e := range page.Entries {
			id := strings.TrimSpace(e.DatasetID)
			if id == "" {
				continue
			}
			obs := health.DatasetLiveObservation{
				Present:    true,
				Status:     strings.TrimSpace(e.Status),
				HTTPStatus: e.HTTPStatus,
				Reason:     strings.TrimSpace(e.Reason),
			}
			out[id] = obs
			out["data_go_kr:"+id] = obs
		}
		if !page.Pagination.HasMore || page.Pagination.NextOffset == nil || len(page.Entries) == 0 {
			break
		}
		offset = *page.Pagination.NextOffset
		if offset > 100000 {
			break
		}
	}
	return out, nil
}

func fetchDependencies(client *http.Client, depsURL string, httpCalls *int) (health.SpecSweepCanarySummary, error) {
	var summary health.SpecSweepCanarySummary
	if strings.TrimSpace(depsURL) == "" {
		return summary, nil
	}
	*httpCalls++
	resp, err := client.Get(strings.TrimSpace(depsURL))
	if err != nil {
		return summary, err
	}
	body, readErr := io.ReadAll(io.LimitReader(resp.Body, 4*1024*1024))
	resp.Body.Close()
	if readErr != nil {
		return summary, readErr
	}
	if resp.StatusCode != http.StatusOK {
		return summary, fmt.Errorf("dependencies HTTP %d", resp.StatusCode)
	}
	var doc struct {
		Operations []struct {
			ObservationState string `json:"observation_state"`
			Availability     string `json:"availability"`
		} `json:"operations"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		return summary, err
	}
	summary.Total = len(doc.Operations)
	for _, op := range doc.Operations {
		if op.ObservationState == "not_observed" || op.Availability == "unknown" {
			summary.Unobserved++
		} else if op.Availability == "operational" {
			summary.Operational++
		} else {
			summary.Degraded++
		}
	}
	return summary, nil
}

func main() {
	inventoryPath := flag.String("inventory", "", "path to health-coverage-inventory.json (required)")
	registryRawPath := flag.String("registry-raw", "", "optional path to data-go-kr.registry.json for endpoint/schema completeness")
	livenessURL := flag.String("liveness-url", "", "optional live /datapan/v1/liveness URL to join HTTP reachability")
	dependenciesURL := flag.String("dependencies-url", "", "optional live /datapan/v1/dependencies URL to join canary summary")
	outPath := flag.String("out", "", "optional output path for redacted summary JSON (datapan.health-spec-sweep.v1)")
	outEntriesPath := flag.String("out-entries", "", "optional output path for per-dataset NDJSON verdicts")
	automationStatus := flag.String("automation-status", health.SpecAutomationManualPending, "automation status metadata")
	flag.Parse()

	if strings.TrimSpace(*inventoryPath) == "" {
		fmt.Fprintln(os.Stderr, "error: -inventory is required")
		os.Exit(2)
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

	livenessMap, liveErr := fetchLiveness(client, *livenessURL, &httpCalls)
	if liveErr != nil {
		fmt.Fprintf(os.Stderr, "warning: liveness fetch failed: %v\n", liveErr)
	}
	canarySummary, canaryErr := fetchDependencies(client, *dependenciesURL, &httpCalls)
	if canaryErr != nil {
		fmt.Fprintf(os.Stderr, "warning: dependencies fetch failed: %v\n", canaryErr)
	}

	now := time.Now().UTC()
	report := health.RunSpecSweep(inv, enrichment, livenessMap, canarySummary, now, time.Since(started), httpCalls, *automationStatus)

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
