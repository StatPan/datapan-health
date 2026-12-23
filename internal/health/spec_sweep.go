package health

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/StatPan/datapan-health/schemas"
)

const (
	SpecSweepSchemaVersion      = "datapan.health-spec-sweep.v1"
	CoverageLookupSchemaVersion = "datapan.health-coverage-lookup.v1"

	SpecVerdictHealthy    = "healthy"
	SpecVerdictStalled    = "stalled"
	SpecVerdictUnverified = "unverified"

	SpecDefectSourceDeleted       = "source_deleted"
	SpecDefectNoSpec              = "no_spec"
	SpecDefectMissingCadence      = "missing_cadence"
	SpecDefectMissingUpdatedAt    = "missing_updated_at"
	SpecDefectMissingSchema       = "missing_schema"
	SpecDefectMissingKey          = "missing_key"
	SpecDefectEndpointUnreachable = "endpoint_unreachable"
	SpecDefectSchemaMismatch      = "schema_mismatch"

	SpecAutomationScheduled     = "scheduled"
	SpecAutomationManualPending = "manual_pending_schedule_wiring"
	SpecAutomationUnavailable   = "unavailable"

	maxCoverageLookupIDs        = 100
	maxSpecSweepStateFileBytes  = 4 * 1024 * 1024
	maxSpecSweepEntriesFileSize = 64 * 1024 * 1024
	coverageCacheControl        = "public, max-age=30, stale-if-error=60"
)

var (
	coverageDatasetIDPattern = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)
	defectPriorityOrder      = []string{
		SpecDefectSourceDeleted,
		SpecDefectNoSpec,
		SpecDefectEndpointUnreachable,
		SpecDefectSchemaMismatch,
		SpecDefectMissingCadence,
		SpecDefectMissingUpdatedAt,
		SpecDefectMissingSchema,
		SpecDefectMissingKey,
	}

	ErrCoverageQueryInvalid = errors.New("invalid coverage lookup query")
)

// SpecSweepInventory represents the Registry coverage inventory input
// (`datapan.health-coverage-inventory.v1`).
type SpecSweepInventory struct {
	SchemaVersion        string              `json:"schema_version"`
	GeneratedAt          string              `json:"generated_at"`
	SourceRegistrySHA256 string              `json:"source_registry_sha256"`
	Entries              []DatasetSpecInput  `json:"entries"`
}

// DatasetSpecInput contains the spec fields for a single dataset evaluated by
// the universal spec-driven evaluator. No per-dataset code branching exists.
type DatasetSpecInput struct {
	ID              string `json:"id"`
	Source          string `json:"source"`
	UpdateCadence   string `json:"update_cadence"`
	Status          string `json:"status"`
	OperationsCount int    `json:"operations_count"`
	LastUpdatedAt   string `json:"last_updated_at"`
	HealthProbed    bool   `json:"health_probed"`
}

// DatasetSpecEnrichment holds optional spec completeness facts extracted from
// the raw source catalog (`data-go-kr.registry.json`).
type DatasetSpecEnrichment struct {
	HasEndpointURL    bool
	HasResponseSchema bool
	HasRequestParams  bool
	OperationsCount   int
	AuthRequired      bool
	AuthKnown         bool
	SourceDeleted     bool
}

// DatasetLiveObservation holds live reachability/gate observations joined by
// dataset ID from Health's liveness sweep snapshot.
type DatasetLiveObservation struct {
	Present    bool
	Status     string
	HTTPStatus int
	Reason     string
}

// SpecSweepVerdictCounts aggregates top-level mutually exclusive verdicts.
type SpecSweepVerdictCounts struct {
	Healthy    int `json:"healthy"`
	Stalled    int `json:"stalled"`
	Unverified int `json:"unverified"`
}

// SpecSweepDefectCounts counts every typed spec defect across the catalog.
type SpecSweepDefectCounts struct {
	SourceDeleted       int `json:"source_deleted"`
	NoSpec              int `json:"no_spec"`
	MissingCadence      int `json:"missing_cadence"`
	MissingUpdatedAt    int `json:"missing_updated_at"`
	MissingSchema       int `json:"missing_schema"`
	MissingKey          int `json:"missing_key"`
	EndpointUnreachable int `json:"endpoint_unreachable"`
	SchemaMismatch      int `json:"schema_mismatch"`
}

func (c *SpecSweepDefectCounts) add(code string) {
	switch code {
	case SpecDefectSourceDeleted:
		c.SourceDeleted++
	case SpecDefectNoSpec:
		c.NoSpec++
	case SpecDefectMissingCadence:
		c.MissingCadence++
	case SpecDefectMissingUpdatedAt:
		c.MissingUpdatedAt++
	case SpecDefectMissingSchema:
		c.MissingSchema++
	case SpecDefectMissingKey:
		c.MissingKey++
	case SpecDefectEndpointUnreachable:
		c.EndpointUnreachable++
	case SpecDefectSchemaMismatch:
		c.SchemaMismatch++
	}
}

// SpecSweepSourceSummary captures coverage and verdict distribution per source.
type SpecSweepSourceSummary struct {
	Source       string  `json:"source"`
	Total        int     `json:"total"`
	SpecComplete int     `json:"spec_complete"`
	Healthy      int     `json:"healthy"`
	Stalled      int     `json:"stalled"`
	Unverified   int     `json:"unverified"`
	CoveragePct  float64 `json:"coverage_pct"`
	Failed       bool    `json:"failed"`
}

// SpecSweepCanarySummary summarizes the joined 10-canary observation status.
type SpecSweepCanarySummary struct {
	Total       int `json:"total"`
	Operational int `json:"operational"`
	Degraded    int `json:"degraded"`
	Unobserved  int `json:"unobserved"`
}

// SpecSweepLivenessSummary summarizes the joined live liveness observations.
type SpecSweepLivenessSummary struct {
	Joined      int `json:"joined"`
	Operational int `json:"operational"`
	SpecBroken  int `json:"spec_broken"`
	Degraded    int `json:"degraded"`
	Pending     int `json:"pending"`
	AuthGated   int `json:"auth_gated"`
}

// DatasetSweepResult is the universal evaluator output for one dataset.
type DatasetSweepResult struct {
	DatasetID           string   `json:"dataset_id"`
	Source              string   `json:"source"`
	Verdict             string   `json:"verdict"`
	LabelKO             string   `json:"label_ko"`
	FreshnessVerified   bool     `json:"freshness_verified"`
	PrimaryReason       string   `json:"primary_reason"`
	PrimaryDefect       *string  `json:"primary_defect"`
	DefectCodes         []string `json:"defect_codes"`
	CadenceHours        *float64 `json:"cadence_hours"`
	StallThresholdHours *float64 `json:"stall_threshold_hours"`
	LastUpdatedAt       *string  `json:"last_updated_at"`
}

// SpecSweepDocument is the redacted public summary returned by
// `GET /datapan/v1/coverage` and emitted by `cmd/health-spec-sweep`.
type SpecSweepDocument struct {
	SchemaVersion              string                   `json:"schema_version"`
	GeneratedAt                string                   `json:"generated_at"`
	InventoryGeneratedAt       string                   `json:"inventory_generated_at"`
	SourceRegistrySHA256       string                   `json:"source_registry_sha256"`
	TotalDatasets              int                      `json:"total_datasets"`
	SpecCompleteCount          int                      `json:"spec_complete_count"`
	CoveragePct                float64                  `json:"coverage_pct"`
	UnverifiedPct              float64                  `json:"unverified_pct"`
	UnverifiedCountedAsHealthy bool                     `json:"unverified_counted_as_healthy"`
	VerdictCounts              SpecSweepVerdictCounts   `json:"verdict_counts"`
	DefectCounts               SpecSweepDefectCounts    `json:"defect_counts"`
	PrimaryDefectCounts        SpecSweepDefectCounts    `json:"primary_defect_counts"`
	BySource                   []SpecSweepSourceSummary `json:"by_source"`
	FailedSources              []string                 `json:"failed_sources"`
	CanarySummary              SpecSweepCanarySummary   `json:"canary_summary"`
	LivenessSummary            SpecSweepLivenessSummary `json:"liveness_summary"`
	SweepDurationMS            int64                    `json:"sweep_duration_ms"`
	HTTPCallCount              int                      `json:"http_call_count"`
	AutomationStatus           string                   `json:"automation_status"`
}

// SpecSweepReport bundles the redacted summary with per-dataset results.
type SpecSweepReport struct {
	Summary SpecSweepDocument
	Entries []DatasetSweepResult
}

// CoverageLookupDocument is returned by `GET /datapan/v1/coverage/lookup`.
type CoverageLookupDocument struct {
	SchemaVersion              string               `json:"schema_version"`
	GeneratedAt                string               `json:"generated_at"`
	SweepGeneratedAt           *string              `json:"sweep_generated_at"`
	UnverifiedCountedAsHealthy bool                 `json:"unverified_counted_as_healthy"`
	Results                    []DatasetSweepResult `json:"results"`
}

// ParseUpdateCadence normalizes source update cadence strings into a concrete
// duration. Unknown, irregular, unobserved, or unscheduled values return false
// so the evaluator classifies them as `missing_cadence` instead of guessing.
func ParseUpdateCadence(raw string) (time.Duration, bool) {
	v := strings.TrimSpace(strings.ToLower(raw))
	if v == "" {
		return 0, false
	}
	switch v {
	case "realtime", "real-time", "hourly", "1h", "매시간", "시간별", "실시간":
		return time.Hour, true
	case "6h", "6hourly", "6시간":
		return 6 * time.Hour, true
	case "daily", "1d", "일간", "매일", "1일", "일별":
		return 24 * time.Hour, true
	case "weekly", "1w", "주간", "매주", "1주", "주별":
		return 7 * 24 * time.Hour, true
	case "monthly", "1m", "월간", "매월", "1개월", "월별":
		return 31 * 24 * time.Hour, true
	case "quarterly", "quarter", "분기", "분기별", "3개월":
		return 92 * 24 * time.Hour, true
	case "semi_annual", "semiannual", "반기", "반기별", "6개월":
		return 183 * 24 * time.Hour, true
	case "yearly", "annual", "1y", "년간", "연간", "매년", "1년", "연별":
		return 366 * 24 * time.Hour, true
	case "irregular", "수시", "비정기", "unobserved", "unscheduled", "unknown", "none", "null":
		return 0, false
	}
	if strings.HasSuffix(v, "h") {
		if n, err := strconv.Atoi(strings.TrimSuffix(v, "h")); err == nil && n > 0 && n <= 24*366 {
			return time.Duration(n) * time.Hour, true
		}
	}
	if strings.HasSuffix(v, "d") {
		if n, err := strconv.Atoi(strings.TrimSuffix(v, "d")); err == nil && n > 0 && n <= 3660 {
			return time.Duration(n) * 24 * time.Hour, true
		}
	}
	return 0, false
}

func parseDatasetUpdatedAt(raw string) (time.Time, bool) {
	v := strings.TrimSpace(raw)
	if v == "" {
		return time.Time{}, false
	}
	for _, layout := range []string{time.RFC3339, "2006-01-02T15:04:05", "2006-01-02 15:04:05", "2006-01-02"} {
		if t, err := time.Parse(layout, v); err == nil {
			if layout == "2006-01-02" {
				// Date-only values represent end-of-day UTC so same-day updates are not falsely penalized.
				return t.UTC().Add(23*time.Hour + 59*time.Minute + 59*time.Second), true
			}
			return t.UTC(), true
		}
	}
	return time.Time{}, false
}

func isAuthGateReason(reason string) bool {
	switch strings.ToUpper(strings.TrimSpace(reason)) {
	case "AUTH_GATE_OK", "HTTP_401_AUTH", "HTTP_403_AUTH":
		return true
	default:
		return false
	}
}

func verdictLabelKO(verdict string) string {
	switch verdict {
	case SpecVerdictHealthy:
		return "정상"
	case SpecVerdictStalled:
		return "정체"
	default:
		return "미확인"
	}
}

func roundPct2(num, denom int) float64 {
	if denom <= 0 || num <= 0 {
		return 0
	}
	val := (float64(num) / float64(denom)) * 100.0
	if val > 100 {
		val = 100
	}
	return math.Round(val*100) / 100
}

// EvaluateDatasetSpec runs the single universal spec-driven evaluator for one
// dataset. It checks every defect independently, picks a deterministic primary
// defect, and guarantees unverified entries are never marked healthy.
func EvaluateDatasetSpec(entry DatasetSpecInput, enrich DatasetSpecEnrichment, hasEnrich bool, obs DatasetLiveObservation, now time.Time) DatasetSweepResult {
	defectSet := map[string]bool{}
	defects := make([]string, 0, 4)
	addDefect := func(code string) {
		if !defectSet[code] {
			defectSet[code] = true
			defects = append(defects, code)
		}
	}

	statusLower := strings.TrimSpace(strings.ToLower(entry.Status))
	if statusLower == "deleted" || enrich.SourceDeleted {
		addDefect(SpecDefectSourceDeleted)
	}

	opCount := entry.OperationsCount
	if hasEnrich && enrich.OperationsCount > opCount {
		opCount = enrich.OperationsCount
	}
	if opCount <= 0 || (hasEnrich && !enrich.HasEndpointURL && entry.OperationsCount == 0) {
		addDefect(SpecDefectNoSpec)
	}

	cadence, cadenceOK := ParseUpdateCadence(entry.UpdateCadence)
	if !cadenceOK {
		addDefect(SpecDefectMissingCadence)
	}

	updatedAt, updatedOK := parseDatasetUpdatedAt(entry.LastUpdatedAt)
	if !updatedOK {
		addDefect(SpecDefectMissingUpdatedAt)
	}

	if hasEnrich && !enrich.HasResponseSchema {
		addDefect(SpecDefectMissingSchema)
	}

	if (enrich.AuthKnown && enrich.AuthRequired) || (obs.Present && isAuthGateReason(obs.Reason)) {
		addDefect(SpecDefectMissingKey)
	}

	if obs.Present {
		switch obs.Status {
		case LivenessStatusDegraded:
			addDefect(SpecDefectEndpointUnreachable)
		case LivenessStatusSpecBroken:
			addDefect(SpecDefectSchemaMismatch)
		}
	}

	var primaryDefect *string
	for _, code := range defectPriorityOrder {
		if defectSet[code] {
			c := code
			primaryDefect = &c
			break
		}
	}

	var cadenceHours *float64
	var stallHours *float64
	if cadenceOK {
		ch := math.Round(cadence.Hours()*100) / 100
		sh := math.Round((cadence*2).Hours()*100) / 100
		cadenceHours = &ch
		stallHours = &sh
	}
	var lastUpdatedPtr *string
	if trimmed := strings.TrimSpace(entry.LastUpdatedAt); trimmed != "" {
		lastUpdatedPtr = &trimmed
	}

	// Deterministic verdict rules:
	// - Without spec (operations), cadence, or updated_at, freshness cannot be
	//   evaluated -> always `unverified` (never `healthy`).
	// - With complete spec inputs, source deletion / unreachable endpoint /
	//   schema mismatch / age > 2×cadence -> `stalled`.
	// - Otherwise -> `healthy`.
	verdict := SpecVerdictUnverified
	reason := "spec_incomplete"
	if defectSet[SpecDefectNoSpec] || defectSet[SpecDefectMissingCadence] || defectSet[SpecDefectMissingUpdatedAt] {
		verdict = SpecVerdictUnverified
		if primaryDefect != nil {
			reason = *primaryDefect
		}
	} else if defectSet[SpecDefectSourceDeleted] {
		verdict = SpecVerdictStalled
		reason = SpecDefectSourceDeleted
	} else if defectSet[SpecDefectEndpointUnreachable] {
		verdict = SpecVerdictStalled
		reason = SpecDefectEndpointUnreachable
	} else if defectSet[SpecDefectSchemaMismatch] {
		verdict = SpecVerdictStalled
		reason = SpecDefectSchemaMismatch
	} else {
		age := now.UTC().Sub(updatedAt)
		if age > 2*cadence {
			verdict = SpecVerdictStalled
			reason = "stalled_beyond_2x_cadence"
		} else {
			verdict = SpecVerdictHealthy
			reason = "fresh_within_cadence"
		}
	}

	sort.Slice(defects, func(i, j int) bool {
		return defectPriorityIndex(defects[i]) < defectPriorityIndex(defects[j])
	})

	return DatasetSweepResult{
		DatasetID:           strings.TrimSpace(entry.ID),
		Source:              strings.TrimSpace(entry.Source),
		Verdict:             verdict,
		LabelKO:             verdictLabelKO(verdict),
		FreshnessVerified:   verdict == SpecVerdictHealthy,
		PrimaryReason:       reason,
		PrimaryDefect:       primaryDefect,
		DefectCodes:         defects,
		CadenceHours:        cadenceHours,
		StallThresholdHours: stallHours,
		LastUpdatedAt:       lastUpdatedPtr,
	}
}

func defectPriorityIndex(code string) int {
	for i, c := range defectPriorityOrder {
		if c == code {
			return i
		}
	}
	return len(defectPriorityOrder)
}

// RunSpecSweep evaluates every dataset in inventory using the single universal
// evaluator and produces both the redacted summary and per-dataset verdicts.
func RunSpecSweep(
	inventory SpecSweepInventory,
	enrichment map[string]DatasetSpecEnrichment,
	liveness map[string]DatasetLiveObservation,
	canarySummary SpecSweepCanarySummary,
	now time.Time,
	duration time.Duration,
	httpCalls int,
	automationStatus string,
) SpecSweepReport {
	if automationStatus != SpecAutomationScheduled && automationStatus != SpecAutomationManualPending && automationStatus != SpecAutomationUnavailable {
		automationStatus = SpecAutomationManualPending
	}

	results := make([]DatasetSweepResult, 0, len(inventory.Entries))
	var verdicts SpecSweepVerdictCounts
	var allDefects SpecSweepDefectCounts
	var primaryDefects SpecSweepDefectCounts
	var liveSummary SpecSweepLivenessSummary

	sourceMap := map[string]*SpecSweepSourceSummary{}
	for _, entry := range inventory.Entries {
		enrich, hasEnrich := enrichment[entry.ID]
		obs := liveness[entry.ID]
		if !obs.Present && strings.HasPrefix(entry.ID, "data_go_kr:") {
			obs = liveness[strings.TrimPrefix(entry.ID, "data_go_kr:")]
		}
		if obs.Present {
			liveSummary.Joined++
			switch obs.Status {
			case LivenessStatusOperational:
				liveSummary.Operational++
			case LivenessStatusSpecBroken:
				liveSummary.SpecBroken++
			case LivenessStatusDegraded:
				liveSummary.Degraded++
			case LivenessStatusPending:
				liveSummary.Pending++
			}
			if isAuthGateReason(obs.Reason) {
				liveSummary.AuthGated++
			}
		}

		res := EvaluateDatasetSpec(entry, enrich, hasEnrich, obs, now)
		results = append(results, res)

		switch res.Verdict {
		case SpecVerdictHealthy:
			verdicts.Healthy++
		case SpecVerdictStalled:
			verdicts.Stalled++
		default:
			verdicts.Unverified++
		}
		for _, code := range res.DefectCodes {
			allDefects.add(code)
		}
		if res.PrimaryDefect != nil {
			primaryDefects.add(*res.PrimaryDefect)
		}

		srcKey := res.Source
		if srcKey == "" {
			srcKey = "unknown"
		}
		ss, ok := sourceMap[srcKey]
		if !ok {
			ss = &SpecSweepSourceSummary{Source: srcKey}
			sourceMap[srcKey] = ss
		}
		ss.Total++
		switch res.Verdict {
		case SpecVerdictHealthy:
			ss.Healthy++
			ss.SpecComplete++
		case SpecVerdictStalled:
			ss.Stalled++
			ss.SpecComplete++
		default:
			ss.Unverified++
		}
	}

	sources := make([]SpecSweepSourceSummary, 0, len(sourceMap))
	failedSources := make([]string, 0)
	for _, ss := range sourceMap {
		ss.CoveragePct = roundPct2(ss.SpecComplete, ss.Total)
		ss.Failed = ss.Total > 0 && ss.SpecComplete == 0
		if ss.Failed {
			failedSources = append(failedSources, ss.Source)
		}
		sources = append(sources, *ss)
	}
	sort.Slice(sources, func(i, j int) bool {
		if sources[i].Total != sources[j].Total {
			return sources[i].Total > sources[j].Total
		}
		return sources[i].Source < sources[j].Source
	})
	sort.Strings(failedSources)

	total := len(results)
	specComplete := verdicts.Healthy + verdicts.Stalled
	durMS := duration.Milliseconds()
	if durMS < 0 {
		durMS = 0
	}

	return SpecSweepReport{
		Summary: SpecSweepDocument{
			SchemaVersion:              SpecSweepSchemaVersion,
			GeneratedAt:                now.UTC().Format(time.RFC3339),
			InventoryGeneratedAt:       strings.TrimSpace(inventory.GeneratedAt),
			SourceRegistrySHA256:       strings.TrimSpace(inventory.SourceRegistrySHA256),
			TotalDatasets:              total,
			SpecCompleteCount:          specComplete,
			CoveragePct:                roundPct2(specComplete, total),
			UnverifiedPct:              roundPct2(verdicts.Unverified, total),
			UnverifiedCountedAsHealthy: false,
			VerdictCounts:              verdicts,
			DefectCounts:               allDefects,
			PrimaryDefectCounts:        primaryDefects,
			BySource:                   sources,
			FailedSources:              failedSources,
			CanarySummary:              canarySummary,
			LivenessSummary:            liveSummary,
			SweepDurationMS:            durMS,
			HTTPCallCount:              httpCalls,
			AutomationStatus:           automationStatus,
		},
		Entries: results,
	}
}

// SpecSweepSource provides read-only access to the latest full-catalog spec
// sweep summary and optional per-dataset lookup table.
type SpecSweepSource interface {
	Summary(ctx context.Context) (SpecSweepDocument, error)
	Lookup(ctx context.Context, datasetIDs []string, now time.Time) (CoverageLookupDocument, error)
}

// FileSpecSweepSource loads the redacted summary JSON (and optional NDJSON
// entries file) produced by `cmd/health-spec-sweep`, caching by file mtime.
type FileSpecSweepSource struct {
	summaryPath string
	entriesPath string

	mu            sync.Mutex
	summaryMtime  time.Time
	cachedSummary SpecSweepDocument
	hasSummary    bool
	entriesMtime  time.Time
	cachedEntries map[string]DatasetSweepResult
}

func NewFileSpecSweepSource(summaryPath, entriesPath string) *FileSpecSweepSource {
	return &FileSpecSweepSource{
		summaryPath: strings.TrimSpace(summaryPath),
		entriesPath: strings.TrimSpace(entriesPath),
	}
}

func defaultUnavailableSpecSweep(totalRegistered int, now time.Time) SpecSweepDocument {
	if totalRegistered < 0 {
		totalRegistered = 0
	}
	return SpecSweepDocument{
		SchemaVersion:              SpecSweepSchemaVersion,
		GeneratedAt:                now.UTC().Format(time.RFC3339),
		InventoryGeneratedAt:       "",
		SourceRegistrySHA256:       "",
		TotalDatasets:              totalRegistered,
		SpecCompleteCount:          0,
		CoveragePct:                0,
		UnverifiedPct:              roundPct2(totalRegistered, totalRegistered),
		UnverifiedCountedAsHealthy: false,
		VerdictCounts:              SpecSweepVerdictCounts{Unverified: totalRegistered},
		DefectCounts:               SpecSweepDefectCounts{NoSpec: totalRegistered},
		PrimaryDefectCounts:        SpecSweepDefectCounts{NoSpec: totalRegistered},
		BySource:                   []SpecSweepSourceSummary{},
		FailedSources:              []string{},
		CanarySummary:              SpecSweepCanarySummary{},
		LivenessSummary:            SpecSweepLivenessSummary{},
		SweepDurationMS:            0,
		HTTPCallCount:              0,
		AutomationStatus:           SpecAutomationUnavailable,
	}
}

func (s *FileSpecSweepSource) loadSummary() (SpecSweepDocument, error) {
	if s == nil || s.summaryPath == "" {
		return SpecSweepDocument{}, errors.New("spec sweep summary path not configured")
	}
	info, err := os.Stat(s.summaryPath)
	if err != nil {
		return SpecSweepDocument{}, err
	}
	if info.Size() > maxSpecSweepStateFileBytes {
		return SpecSweepDocument{}, errors.New("spec sweep summary exceeds maximum size")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.hasSummary && !info.ModTime().After(s.summaryMtime) {
		return s.cachedSummary, nil
	}
	data, err := os.ReadFile(s.summaryPath)
	if err != nil {
		return SpecSweepDocument{}, err
	}
	if err := schemas.ValidateHealthSpecSweepV1(data); err != nil {
		return SpecSweepDocument{}, err
	}
	var doc SpecSweepDocument
	if err := json.Unmarshal(data, &doc); err != nil {
		return SpecSweepDocument{}, err
	}
	s.cachedSummary = doc
	s.summaryMtime = info.ModTime()
	s.hasSummary = true
	return doc, nil
}

func (s *FileSpecSweepSource) loadEntries() map[string]DatasetSweepResult {
	if s == nil || s.entriesPath == "" {
		return nil
	}
	info, err := os.Stat(s.entriesPath)
	if err != nil || info.Size() > maxSpecSweepEntriesFileSize {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.cachedEntries != nil && !info.ModTime().After(s.entriesMtime) {
		return s.cachedEntries
	}
	f, err := os.Open(s.entriesPath)
	if err != nil {
		return nil
	}
	defer f.Close()
	table := make(map[string]DatasetSweepResult, 13000)
	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 512*1024)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}
		var item DatasetSweepResult
		if err := json.Unmarshal([]byte(line), &item); err != nil || item.DatasetID == "" {
			continue
		}
		table[item.DatasetID] = item
		if strings.HasPrefix(item.DatasetID, "data_go_kr:") {
			table[strings.TrimPrefix(item.DatasetID, "data_go_kr:")] = item
		}
	}
	if scanner.Err() != nil {
		return nil
	}
	s.cachedEntries = table
	s.entriesMtime = info.ModTime()
	return table
}

func (s *FileSpecSweepSource) Summary(ctx context.Context) (SpecSweepDocument, error) {
	_ = ctx
	return s.loadSummary()
}

func (s *FileSpecSweepSource) Lookup(ctx context.Context, datasetIDs []string, now time.Time) (CoverageLookupDocument, error) {
	_ = ctx
	var sweepGeneratedAt *string
	if doc, err := s.loadSummary(); err == nil && doc.GeneratedAt != "" {
		ts := doc.GeneratedAt
		sweepGeneratedAt = &ts
	}
	entries := s.loadEntries()
	results := make([]DatasetSweepResult, 0, len(datasetIDs))
	for _, id := range datasetIDs {
		if entries != nil {
			if hit, ok := entries[id]; ok {
				results = append(results, hit)
				continue
			}
			if hit, ok := entries["data_go_kr:"+id]; ok {
				results = append(results, hit)
				continue
			}
		}
		noSpec := SpecDefectNoSpec
		results = append(results, DatasetSweepResult{
			DatasetID:         id,
			Source:            "",
			Verdict:           SpecVerdictUnverified,
			LabelKO:           verdictLabelKO(SpecVerdictUnverified),
			FreshnessVerified: false,
			PrimaryReason:     SpecDefectNoSpec,
			PrimaryDefect:     &noSpec,
			DefectCodes:       []string{SpecDefectNoSpec},
		})
	}
	return CoverageLookupDocument{
		SchemaVersion:              CoverageLookupSchemaVersion,
		GeneratedAt:                now.UTC().Format(time.RFC3339),
		SweepGeneratedAt:           sweepGeneratedAt,
		UnverifiedCountedAsHealthy: false,
		Results:                    results,
	}, nil
}

func parseCoverageLookupQuery(u *url.URL) ([]string, error) {
	if u == nil || u.RawQuery == "" {
		return nil, fmt.Errorf("%w: dataset_id or dataset_ids is required", ErrCoverageQueryInvalid)
	}
	q, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return nil, fmt.Errorf("%w: malformed query", ErrCoverageQueryInvalid)
	}
	for key, vals := range q {
		if len(vals) != 1 {
			return nil, fmt.Errorf("%w: duplicate parameter %s", ErrCoverageQueryInvalid, key)
		}
		if key != "dataset_id" && key != "dataset_ids" {
			return nil, fmt.Errorf("%w: unsupported parameter %s", ErrCoverageQueryInvalid, key)
		}
	}
	single, hasSingle := q["dataset_id"]
	multi, hasMulti := q["dataset_ids"]
	if hasSingle && hasMulti {
		return nil, fmt.Errorf("%w: specify either dataset_id or dataset_ids", ErrCoverageQueryInvalid)
	}
	rawIDs := make([]string, 0, 1)
	if hasSingle {
		id := strings.TrimSpace(single[0])
		if id != "" {
			rawIDs = append(rawIDs, id)
		}
	} else if hasMulti {
		for _, part := range strings.Split(multi[0], ",") {
			if trimmed := strings.TrimSpace(part); trimmed != "" {
				rawIDs = append(rawIDs, trimmed)
			}
		}
	}
	if len(rawIDs) == 0 || len(rawIDs) > maxCoverageLookupIDs {
		return nil, fmt.Errorf("%w: dataset id count must be between 1 and %d", ErrCoverageQueryInvalid, maxCoverageLookupIDs)
	}
	out := make([]string, 0, len(rawIDs))
	seen := make(map[string]bool, len(rawIDs))
	for _, id := range rawIDs {
		if !coverageDatasetIDPattern.MatchString(id) {
			return nil, fmt.Errorf("%w: invalid dataset id", ErrCoverageQueryInvalid)
		}
		if !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	return out, nil
}

func (h *PublicStatusHandler) serveCoverageJSON(w http.ResponseWriter, r *http.Request) {
	now := time.Now().UTC()
	var doc SpecSweepDocument
	if h.specSweep != nil {
		if loaded, err := h.specSweep.Summary(r.Context()); err == nil {
			doc = loaded
		} else {
			doc = defaultUnavailableSpecSweep(0, now)
		}
	} else {
		doc = defaultUnavailableSpecSweep(0, now)
	}
	data, err := json.Marshal(doc)
	if err != nil || schemas.ValidateHealthSpecSweepV1(data) != nil {
		writePublicError(w, http.StatusServiceUnavailable)
		return
	}
	writeCoverageJSONResponse(w, r, data)
}

func (h *PublicStatusHandler) serveCoverageLookupJSON(w http.ResponseWriter, r *http.Request) {
	ids, err := parseCoverageLookupQuery(r.URL)
	if err != nil {
		writePublicError(w, http.StatusBadRequest)
		return
	}
	now := time.Now().UTC()
	var doc CoverageLookupDocument
	if h.specSweep != nil {
		doc, err = h.specSweep.Lookup(r.Context(), ids, now)
		if err != nil {
			writePublicError(w, http.StatusServiceUnavailable)
			return
		}
	} else {
		var empty FileSpecSweepSource
		doc, _ = empty.Lookup(r.Context(), ids, now)
	}
	data, err := json.Marshal(doc)
	if err != nil || schemas.ValidateHealthCoverageLookupV1(data) != nil {
		writePublicError(w, http.StatusServiceUnavailable)
		return
	}
	writeCoverageJSONResponse(w, r, data)
}

func writeCoverageJSONResponse(w http.ResponseWriter, r *http.Request, data []byte) {
	data = append(data, '\n')
	sum := sha256.Sum256(data)
	etag := `"sha256-` + hex.EncodeToString(sum[:]) + `"`
	w.Header().Set("Cache-Control", coverageCacheControl)
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("ETag", etag)
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if r.Header.Get("If-None-Match") == etag {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
	if r.Method == http.MethodHead {
		w.WriteHeader(http.StatusOK)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(data)
}
