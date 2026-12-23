package health

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/StatPan/datapan-health/schemas"
)

const (
	PipelineFreshnessReceiptSchemaVersion = "datapan.pipeline-freshness-receipt.v1"
	PipelineFreshnessStatusSchemaVersion  = "datapan.pipeline-freshness-status.v1"

	PipelineReceiptStateFresh       = "fresh"
	PipelineReceiptStateStale       = "stale"
	PipelineReceiptStateUnavailable = "unavailable"
	PipelineReceiptStateInvalid     = "invalid"

	PipelineOverallHealthy  = "healthy"
	PipelineOverallDegraded = "degraded"
	PipelineOverallCritical = "critical"
	PipelineOverallUnknown  = "unknown"

	PipelineStateHealthy           = "healthy"
	PipelineStateProjectionLag     = "projection_lag"
	PipelineStateProjectionStalled = "projection_stalled"
	PipelineStateDataDateStalled   = "data_date_stalled"
	PipelineStateStale             = "stale"
	PipelineStatePaused            = "paused"
	PipelineStateUnknown           = "unknown"

	PipelineSeverityOK       = "ok"
	PipelineSeverityWarn     = "warn"
	PipelineSeverityCritical = "critical"
	PipelineSeverityUnknown  = "unknown"

	PipelineScheduleActive = "active"
	PipelineSchedulePaused = "paused_by_policy"

	maxPipelineReceiptFileBytes = 1 * 1024 * 1024
	pipelineReceiptHeartbeatTTL = 30 * time.Minute
	pipelineCacheControl        = "public, max-age=30, stale-if-error=60"
)

var (
	trackedPipelineDomains = []string{"assembly", "camping", "fsc", "macro"}

	ErrPipelineReceiptUnavailable = errors.New("pipeline freshness receipt unavailable")
	ErrPipelineReceiptInvalid     = errors.New("pipeline freshness receipt invalid")
)

type pipelineDomainThreshold struct {
	warnLag         time.Duration
	criticalLag     time.Duration
	staleSuccess    time.Duration
	warnDataAgeDays int
	critDataAgeDays int
}

var pipelineDomainThresholds = map[string]pipelineDomainThreshold{
	"fsc": {
		warnLag:         6 * time.Hour,
		criticalLag:     24 * time.Hour,
		staleSuccess:    36 * time.Hour,
		warnDataAgeDays: 4,
		critDataAgeDays: 7,
	},
	"macro": {
		warnLag:         6 * time.Hour,
		criticalLag:     24 * time.Hour,
		staleSuccess:    36 * time.Hour,
		warnDataAgeDays: 3,
		critDataAgeDays: 7,
	},
	"camping": {
		warnLag:         12 * time.Hour,
		criticalLag:     48 * time.Hour,
		staleSuccess:    72 * time.Hour,
		warnDataAgeDays: 7,
		critDataAgeDays: 14,
	},
	"assembly": {
		warnLag:         6 * time.Hour,
		criticalLag:     24 * time.Hour,
		staleSuccess:    36 * time.Hour,
		warnDataAgeDays: 4,
		critDataAgeDays: 7,
	},
}

// PipelineDomainReceipt is the redacted per-domain summary emitted by the
// internal collector/projector. It deliberately contains no DB DSN, SQL,
// bucket URI, credentials, or raw rows.
type PipelineDomainReceipt struct {
	Domain                string  `json:"domain"`
	ScheduleState         string  `json:"schedule_state"`
	LastCollectOKAt       *string `json:"last_collect_ok_at"`
	LastProjectOKAt       *string `json:"last_project_ok_at"`
	LatestDataDate        *string `json:"latest_data_date"`
	ProjectedRowsPositive bool    `json:"projected_rows_positive"`
	RedactedNote          string  `json:"redacted_note,omitempty"`
}

type PipelineFreshnessReceipt struct {
	SchemaVersion string                  `json:"schema_version"`
	ReportedAt    string                  `json:"reported_at"`
	Domains       []PipelineDomainReceipt `json:"domains"`
}

type PipelineFreshnessSummary struct {
	TotalDomains int `json:"total_domains"`
	Healthy      int `json:"healthy"`
	Warn         int `json:"warn"`
	Critical     int `json:"critical"`
	Paused       int `json:"paused"`
	Unknown      int `json:"unknown"`
}

type PipelineDomainStatus struct {
	Domain                string   `json:"domain"`
	ScheduleState         string   `json:"schedule_state"`
	State                 string   `json:"state"`
	Severity              string   `json:"severity"`
	Reason                string   `json:"reason"`
	LastCollectOKAt       *string  `json:"last_collect_ok_at"`
	LastProjectOKAt       *string  `json:"last_project_ok_at"`
	LatestDataDate        *string  `json:"latest_data_date"`
	ProjectedRowsPositive *bool    `json:"projected_rows_positive"`
	ProjectionLagHours    *float64 `json:"projection_lag_hours"`
	DataAgeDays           *int     `json:"data_age_days"`
}

type PipelineFreshnessStatusDocument struct {
	SchemaVersion     string                   `json:"schema_version"`
	GeneratedAt       string                   `json:"generated_at"`
	ReceiptReportedAt *string                  `json:"receipt_reported_at"`
	ReceiptState      string                   `json:"receipt_state"`
	OverallState      string                   `json:"overall_state"`
	Summary           PipelineFreshnessSummary `json:"summary"`
	Domains           []PipelineDomainStatus   `json:"domains"`
}

type PipelineFreshnessSource interface {
	Receipt(context.Context) (*PipelineFreshnessReceipt, error)
}

type StaticPipelineFreshnessSource struct {
	Doc *PipelineFreshnessReceipt
	Err error
}

func (s StaticPipelineFreshnessSource) Receipt(context.Context) (*PipelineFreshnessReceipt, error) {
	if s.Err != nil {
		return nil, s.Err
	}
	if s.Doc == nil {
		return nil, ErrPipelineReceiptUnavailable
	}
	raw, err := json.Marshal(s.Doc)
	if err != nil {
		return nil, ErrPipelineReceiptInvalid
	}
	if schemas.ValidatePipelineFreshnessReceiptV1(raw) != nil {
		return nil, ErrPipelineReceiptInvalid
	}
	var copyDoc PipelineFreshnessReceipt
	if err := json.Unmarshal(raw, &copyDoc); err != nil {
		return nil, ErrPipelineReceiptInvalid
	}
	return &copyDoc, nil
}

// FilePipelineFreshnessSource reads a redacted JSON receipt written atomically
// by the internal collector/projector, caching parsed output by mtime + size.
type FilePipelineFreshnessSource struct {
	path   string
	mu     sync.RWMutex
	modAt  time.Time
	size   int64
	cached *PipelineFreshnessReceipt
	loaded bool
}

func NewFilePipelineFreshnessSource(path string) *FilePipelineFreshnessSource {
	return &FilePipelineFreshnessSource{path: strings.TrimSpace(path)}
}

func (s *FilePipelineFreshnessSource) Receipt(context.Context) (*PipelineFreshnessReceipt, error) {
	if s.path == "" {
		return nil, ErrPipelineReceiptUnavailable
	}
	info, err := os.Stat(s.path)
	if err != nil {
		return nil, ErrPipelineReceiptUnavailable
	}
	if info.Size() > maxPipelineReceiptFileBytes {
		return nil, ErrPipelineReceiptInvalid
	}
	s.mu.RLock()
	if s.loaded && info.ModTime().Equal(s.modAt) && info.Size() == s.size {
		doc := s.cached
		s.mu.RUnlock()
		return doc, nil
	}
	s.mu.RUnlock()

	raw, err := os.ReadFile(s.path)
	if err != nil {
		return nil, ErrPipelineReceiptUnavailable
	}
	if schemas.ValidatePipelineFreshnessReceiptV1(raw) != nil {
		return nil, ErrPipelineReceiptInvalid
	}
	var doc PipelineFreshnessReceipt
	if err := json.Unmarshal(raw, &doc); err != nil {
		return nil, ErrPipelineReceiptInvalid
	}
	seen := make(map[string]bool, len(doc.Domains))
	for _, d := range doc.Domains {
		if seen[d.Domain] {
			return nil, ErrPipelineReceiptInvalid
		}
		seen[d.Domain] = true
	}

	s.mu.Lock()
	s.modAt = info.ModTime()
	s.size = info.Size()
	s.cached = &doc
	s.loaded = true
	s.mu.Unlock()
	return &doc, nil
}

func parseOptionalRFC3339(raw *string) (time.Time, bool) {
	if raw == nil || strings.TrimSpace(*raw) == "" {
		return time.Time{}, false
	}
	ts, err := time.Parse(time.RFC3339, strings.TrimSpace(*raw))
	if err != nil {
		return time.Time{}, false
	}
	return ts.UTC(), true
}

func parseOptionalDataDate(raw *string) (time.Time, bool) {
	if raw == nil || strings.TrimSpace(*raw) == "" {
		return time.Time{}, false
	}
	ts, err := time.Parse("2006-01-02", strings.TrimSpace(*raw))
	if err != nil {
		return time.Time{}, false
	}
	return ts.UTC(), true
}

func unknownPipelineDomainStatus(domain, reason string) PipelineDomainStatus {
	return PipelineDomainStatus{
		Domain:        domain,
		ScheduleState: "unknown",
		State:         PipelineStateUnknown,
		Severity:      PipelineSeverityUnknown,
		Reason:        reason,
	}
}

// EvaluatePipelineFreshness deterministically evaluates all four tracked
// domains against the redacted receipt and threshold policy, failing closed
// when receipt evidence is missing, invalid, or stale.
func EvaluatePipelineFreshness(receipt *PipelineFreshnessReceipt, receiptErr error, now time.Time) PipelineFreshnessStatusDocument {
	nowUTC := now.UTC()
	doc := PipelineFreshnessStatusDocument{
		SchemaVersion: PipelineFreshnessStatusSchemaVersion,
		GeneratedAt:   nowUTC.Format(time.RFC3339),
		Domains:       make([]PipelineDomainStatus, 0, len(trackedPipelineDomains)),
	}

	if receiptErr != nil || receipt == nil {
		reason := "receipt_unavailable"
		doc.ReceiptState = PipelineReceiptStateUnavailable
		if errors.Is(receiptErr, ErrPipelineReceiptInvalid) {
			doc.ReceiptState = PipelineReceiptStateInvalid
			reason = "receipt_invalid"
		}
		for _, domain := range trackedPipelineDomains {
			doc.Domains = append(doc.Domains, unknownPipelineDomainStatus(domain, reason))
		}
		doc.Summary = summarizePipelineDomains(doc.Domains)
		doc.OverallState = PipelineOverallUnknown
		return doc
	}

	reportedAt, okReported := parseOptionalRFC3339(&receipt.ReportedAt)
	if !okReported || reportedAt.After(nowUTC.Add(5*time.Minute)) {
		doc.ReceiptState = PipelineReceiptStateInvalid
		for _, domain := range trackedPipelineDomains {
			doc.Domains = append(doc.Domains, unknownPipelineDomainStatus(domain, "receipt_invalid_timestamp"))
		}
		doc.Summary = summarizePipelineDomains(doc.Domains)
		doc.OverallState = PipelineOverallUnknown
		return doc
	}

	reportedStr := reportedAt.Format(time.RFC3339)
	doc.ReceiptReportedAt = &reportedStr
	receiptStale := nowUTC.Sub(reportedAt) > pipelineReceiptHeartbeatTTL
	if receiptStale {
		doc.ReceiptState = PipelineReceiptStateStale
	} else {
		doc.ReceiptState = PipelineReceiptStateFresh
	}

	byDomain := make(map[string]PipelineDomainReceipt, len(receipt.Domains))
	for _, entry := range receipt.Domains {
		byDomain[entry.Domain] = entry
	}

	for _, domain := range trackedPipelineDomains {
		entry, exists := byDomain[domain]
		if !exists {
			doc.Domains = append(doc.Domains, unknownPipelineDomainStatus(domain, "domain_missing_from_receipt"))
			continue
		}
		doc.Domains = append(doc.Domains, evaluatePipelineDomain(entry, receiptStale, nowUTC))
	}

	doc.Summary = summarizePipelineDomains(doc.Domains)
	doc.OverallState = computePipelineOverallState(doc.Summary)
	return doc
}

func evaluatePipelineDomain(entry PipelineDomainReceipt, receiptStale bool, now time.Time) PipelineDomainStatus {
	rowsPos := entry.ProjectedRowsPositive
	st := PipelineDomainStatus{
		Domain:                entry.Domain,
		ScheduleState:         entry.ScheduleState,
		LastCollectOKAt:       entry.LastCollectOKAt,
		LastProjectOKAt:       entry.LastProjectOKAt,
		LatestDataDate:        entry.LatestDataDate,
		ProjectedRowsPositive: &rowsPos,
	}

	collectAt, hasCollect := parseOptionalRFC3339(entry.LastCollectOKAt)
	projectAt, hasProject := parseOptionalRFC3339(entry.LastProjectOKAt)
	if hasCollect && hasProject {
		lag := collectAt.Sub(projectAt)
		if lag < 0 {
			lag = 0
		}
		lagHours := math.Round(lag.Hours()*10) / 10
		st.ProjectionLagHours = &lagHours
	}

	if dataDate, hasDataDate := parseOptionalDataDate(entry.LatestDataDate); hasDataDate {
		today := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
		ageDays := int(today.Sub(dataDate).Hours() / 24)
		if ageDays < 0 {
			ageDays = 0
		}
		st.DataAgeDays = &ageDays
	}

	if entry.ScheduleState == PipelineSchedulePaused {
		st.State = PipelineStatePaused
		st.Severity = PipelineSeverityOK
		st.Reason = "paused_by_policy"
		return st
	}

	if receiptStale {
		st.State = PipelineStateStale
		st.Severity = PipelineSeverityWarn
		st.Reason = "receipt_stale"
		return st
	}

	th := pipelineDomainThresholds[entry.Domain]

	// 1. Collection succeeded while DB projection is missing or critically lagged.
	if hasCollect {
		if !hasProject {
			st.State = PipelineStateProjectionStalled
			st.Severity = PipelineSeverityCritical
			st.Reason = "projection_never_completed_after_collect"
			return st
		}
		lag := collectAt.Sub(projectAt)
		if lag > th.criticalLag {
			st.State = PipelineStateProjectionStalled
			st.Severity = PipelineSeverityCritical
			st.Reason = "projection_stalled"
			return st
		}
		if lag > th.warnLag {
			st.State = PipelineStateProjectionLag
			st.Severity = PipelineSeverityWarn
			st.Reason = "projection_lag"
			return st
		}
	}

	// 2. Data date freshness or zero projected rows.
	if st.DataAgeDays == nil {
		st.State = PipelineStateDataDateStalled
		st.Severity = PipelineSeverityCritical
		st.Reason = "latest_data_date_missing"
		return st
	}
	if *st.DataAgeDays > th.critDataAgeDays {
		st.State = PipelineStateDataDateStalled
		st.Severity = PipelineSeverityCritical
		st.Reason = "data_date_stalled_critical"
		return st
	}
	if *st.DataAgeDays > th.warnDataAgeDays {
		st.State = PipelineStateDataDateStalled
		st.Severity = PipelineSeverityWarn
		st.Reason = "data_date_stalled_warn"
		return st
	}
	if !entry.ProjectedRowsPositive {
		st.State = PipelineStateDataDateStalled
		st.Severity = PipelineSeverityWarn
		st.Reason = "projected_rows_empty"
		return st
	}

	// 3. Stale last successful collect/project timestamps.
	if !hasCollect || now.Sub(collectAt) > th.staleSuccess {
		st.State = PipelineStateStale
		st.Severity = PipelineSeverityWarn
		st.Reason = "collect_stale"
		return st
	}
	if !hasProject || now.Sub(projectAt) > th.staleSuccess {
		st.State = PipelineStateStale
		st.Severity = PipelineSeverityWarn
		st.Reason = "project_stale"
		return st
	}

	st.State = PipelineStateHealthy
	st.Severity = PipelineSeverityOK
	st.Reason = "healthy"
	return st
}

func summarizePipelineDomains(domains []PipelineDomainStatus) PipelineFreshnessSummary {
	summary := PipelineFreshnessSummary{TotalDomains: len(domains)}
	for _, d := range domains {
		switch d.State {
		case PipelineStateHealthy:
			summary.Healthy++
		case PipelineStatePaused:
			summary.Paused++
		case PipelineStateUnknown:
			summary.Unknown++
		default:
			if d.Severity == PipelineSeverityCritical {
				summary.Critical++
			} else {
				summary.Warn++
			}
		}
	}
	return summary
}

func computePipelineOverallState(summary PipelineFreshnessSummary) string {
	switch {
	case summary.Critical > 0:
		return PipelineOverallCritical
	case summary.Warn > 0:
		return PipelineOverallDegraded
	case summary.Unknown > 0:
		return PipelineOverallUnknown
	default:
		return PipelineOverallHealthy
	}
}

func (h *PublicStatusHandler) servePipelinesJSON(w http.ResponseWriter, r *http.Request) {
	var receipt *PipelineFreshnessReceipt
	var receiptErr error
	if h.pipelines == nil {
		receiptErr = ErrPipelineReceiptUnavailable
	} else {
		receipt, receiptErr = h.pipelines.Receipt(r.Context())
	}
	doc := EvaluatePipelineFreshness(receipt, receiptErr, time.Now().UTC())
	raw, err := json.Marshal(doc)
	if err != nil || schemas.ValidatePipelineFreshnessStatusV1(raw) != nil {
		writePublicError(w, http.StatusServiceUnavailable)
		return
	}
	raw = append(raw, '\n')

	encoding := negotiateContentEncoding(r.Header.Get("Accept-Encoding"))
	mergeVary(w.Header(), "Accept-Encoding")
	encoded, err := compressPayload(raw, encoding)
	if err != nil {
		writePublicError(w, http.StatusServiceUnavailable)
		return
	}
	etag := computeEncodedETag(encoded, encoding)

	w.Header().Set("Cache-Control", pipelineCacheControl)
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("ETag", etag)
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if encoding != "" {
		w.Header().Set("Content-Encoding", encoding)
	}
	if ifNoneMatchMatches(r.Header.Get("If-None-Match"), etag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(encoded)))
	if r.Method == http.MethodHead {
		w.WriteHeader(http.StatusOK)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(encoded)
}
