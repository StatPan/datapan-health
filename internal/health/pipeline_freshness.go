package health

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"mime"
	"net/http"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/StatPan/datapan-health/schemas"
)

const (
	PipelineFreshnessReceiptSchemaVersion = "datapan.pipeline-freshness-receipt.v1"
	PipelineFreshnessStatusSchemaVersion  = "datapan.pipeline-freshness-status.v1"
	PipelineReleaseGateSchemaVersion      = "datapan.pipeline-release-gate.v1"

	// PipelineReleaseGateMediaType selects the release-gate document from the
	// already-public /datapan/v1/pipelines route via Accept negotiation. Public
	// ingress allowlists expose only that exact path and reject query arguments,
	// so content negotiation gives public callers the same fail-closed verdict
	// without widening the public path surface.
	PipelineReleaseGateMediaType = "application/vnd.datapan.pipeline-release-gate.v1+json"

	PipelineReceiptStateFresh       = "fresh"
	PipelineReceiptStateStale       = "stale"
	PipelineReceiptStateUnavailable = "unavailable"
	PipelineReceiptStateInvalid     = "invalid"

	PipelineOverallHealthy  = "healthy"
	PipelineOverallDegraded = "degraded"
	PipelineOverallCritical = "critical"
	PipelineOverallUnknown  = "unknown"

	PipelineStateHealthy                = "healthy"
	PipelineStateContentStalled         = "content_stalled"
	PipelineStateProjectionLag          = "projection_lag"
	PipelineStateProjectionStalled      = "projection_stalled"
	PipelineStateDataDateStalled        = "data_date_stalled"
	PipelineStateStale                  = "stale"
	PipelineStatePaused                 = "paused"
	PipelineStateAwaitingFirstExecution = "awaiting_first_execution"
	PipelineStateUnknown                = "unknown"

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
	trackedPipelineDomains = []string{"assembly", "camping", "fsc", "macro", "weather"}

	ErrPipelineReceiptUnavailable = errors.New("pipeline freshness receipt unavailable")
	ErrPipelineReceiptInvalid     = errors.New("pipeline freshness receipt invalid")
	ErrPipelineGateQueryInvalid   = errors.New("invalid pipeline gate query")
)

type pipelineDomainThreshold struct {
	expectedRefresh time.Duration
	contentStall    time.Duration // 2 * expectedRefresh
	warnLag         time.Duration
	criticalLag     time.Duration
	staleSuccess    time.Duration
	warnDataAgeDays int
	critDataAgeDays int
}

var pipelineDomainThresholds = map[string]pipelineDomainThreshold{
	"weather": {
		expectedRefresh: 6 * time.Hour,
		contentStall:    12 * time.Hour,
		warnLag:         3 * time.Hour,
		criticalLag:     12 * time.Hour,
		staleSuccess:    12 * time.Hour,
		warnDataAgeDays: 1,
		critDataAgeDays: 2,
	},
	"fsc": {
		expectedRefresh: 24 * time.Hour,
		contentStall:    48 * time.Hour,
		warnLag:         6 * time.Hour,
		criticalLag:     24 * time.Hour,
		staleSuccess:    36 * time.Hour,
		warnDataAgeDays: 4,
		critDataAgeDays: 7,
	},
	"macro": {
		expectedRefresh: 24 * time.Hour,
		contentStall:    48 * time.Hour,
		warnLag:         6 * time.Hour,
		criticalLag:     24 * time.Hour,
		staleSuccess:    36 * time.Hour,
		warnDataAgeDays: 3,
		critDataAgeDays: 7,
	},
	"camping": {
		expectedRefresh: 24 * time.Hour,
		contentStall:    48 * time.Hour,
		warnLag:         12 * time.Hour,
		criticalLag:     48 * time.Hour,
		staleSuccess:    72 * time.Hour,
		warnDataAgeDays: 7,
		critDataAgeDays: 14,
	},
	"assembly": {
		expectedRefresh: 24 * time.Hour,
		contentStall:    48 * time.Hour,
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
	ContentSHA256         *string `json:"content_sha256,omitempty"`
	PreviousContentSHA256 *string `json:"previous_content_sha256,omitempty"`
	LastContentChangedAt  *string `json:"last_content_changed_at,omitempty"`
	MaxDataTimestamp      *string `json:"max_data_timestamp,omitempty"`
	RowCount              *int64  `json:"row_count,omitempty"`
	PreviousRowCount      *int64  `json:"previous_row_count,omitempty"`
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
	Domain                 string   `json:"domain"`
	ScheduleState          string   `json:"schedule_state"`
	ObservationStartedAt   *string  `json:"observation_started_at"`
	PreStartHistoryUnknown bool     `json:"pre_start_history_unknown"`
	ObservationPeriodShort bool     `json:"observation_period_short"`
	ExpectedRefreshHours   int      `json:"expected_refresh_hours"`
	StallThresholdHours    int      `json:"stall_threshold_hours"`
	State                  string   `json:"state"`
	Severity               string   `json:"severity"`
	Reason                 string   `json:"reason"`
	ContentAdvanced        *bool    `json:"content_advanced"`
	ContentStallHours      *float64 `json:"content_stall_hours"`
	LastContentChangedAt   *string  `json:"last_content_changed_at"`
	MaxDataTimestamp       *string  `json:"max_data_timestamp"`
	RowCount               *int64   `json:"row_count"`
	LastCollectOKAt        *string  `json:"last_collect_ok_at"`
	LastProjectOKAt        *string  `json:"last_project_ok_at"`
	LatestDataDate         *string  `json:"latest_data_date"`
	ProjectedRowsPositive  *bool    `json:"projected_rows_positive"`
	ProjectionLagHours     *float64 `json:"projection_lag_hours"`
	DataAgeDays            *int     `json:"data_age_days"`
}

type PipelineFreshnessStatusDocument struct {
	SchemaVersion     string                   `json:"schema_version"`
	GeneratedAt       string                   `json:"generated_at"`
	ReceiptReportedAt *string                  `json:"receipt_reported_at"`
	ReceiptState      string                   `json:"receipt_state"`
	OverallState      string                   `json:"overall_state"`
	GatePassed        bool                     `json:"gate_passed"`
	BlockedDomains    []string                 `json:"blocked_domains"`
	Summary           PipelineFreshnessSummary `json:"summary"`
	Domains           []PipelineDomainStatus   `json:"domains"`
}

type PipelineGateServiceAxis struct {
	Passed            bool              `json:"passed"`
	RequestedServices []string          `json:"requested_services"`
	BlockedServices   []string          `json:"blocked_services"`
	Reasons           map[string]string `json:"reasons"`
}

type PipelineGateDataAxis struct {
	Passed           bool              `json:"passed"`
	RequestedDomains []string          `json:"requested_domains"`
	BlockedDomains   []string          `json:"blocked_domains"`
	Reasons          map[string]string `json:"reasons"`
}

type PipelineReleaseGateDocument struct {
	SchemaVersion    string                  `json:"schema_version"`
	GeneratedAt      string                  `json:"generated_at"`
	ReceiptState     string                  `json:"receipt_state"`
	GatePassed       bool                    `json:"gate_passed"`
	FailureAxis      string                  `json:"failure_axis"`
	ServiceAxis      PipelineGateServiceAxis `json:"service_axis"`
	DataAxis         PipelineGateDataAxis    `json:"data_axis"`
	RequestedDomains []string                `json:"requested_domains"`
	BlockedDomains   []string                `json:"blocked_domains"`
	Reasons          map[string]string       `json:"reasons"`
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
	th := pipelineDomainThresholds[domain]
	return PipelineDomainStatus{
		Domain:               domain,
		ScheduleState:        "unknown",
		ExpectedRefreshHours: int(th.expectedRefresh.Hours()),
		StallThresholdHours:  int(th.contentStall.Hours()),
		State:                PipelineStateUnknown,
		Severity:             PipelineSeverityUnknown,
		Reason:               reason,
	}
}

func isValidPipelineDomain(name string) bool {
	_, ok := pipelineDomainThresholds[name]
	return ok
}

// ParsePipelineGateDomains parses an optional comma-separated domains filter.
// Empty input means all tracked domains.
func ParsePipelineGateDomains(raw string) ([]string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		out := make([]string, len(trackedPipelineDomains))
		copy(out, trackedPipelineDomains)
		return out, nil
	}
	seen := make(map[string]bool)
	var domains []string
	for _, part := range strings.Split(trimmed, ",") {
		d := strings.TrimSpace(part)
		if !isValidPipelineDomain(d) || seen[d] {
			return nil, ErrPipelineGateQueryInvalid
		}
		seen[d] = true
		domains = append(domains, d)
	}
	sort.Strings(domains)
	return domains, nil
}

// ParsePipelineGateServices parses an optional comma-separated owned service
// IDs filter. Empty input means all four owned Datapan services.
func ParsePipelineGateServices(raw string) ([]string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		out := make([]string, len(trackedOwnedServiceIDs))
		copy(out, trackedOwnedServiceIDs)
		return out, nil
	}
	allowed := map[string]bool{
		"datapan-health":        true,
		"datapan-web-atlas":     true,
		"dataset-api":           true,
		"registry-distribution": true,
	}
	seen := make(map[string]bool)
	var services []string
	for _, part := range strings.Split(trimmed, ",") {
		s := strings.TrimSpace(part)
		if !allowed[s] || seen[s] {
			return nil, ErrPipelineGateQueryInvalid
		}
		seen[s] = true
		services = append(services, s)
	}
	sort.Strings(services)
	return services, nil
}

func parsePipelineGateQuery(u *url.URL) (domains []string, services []string, err error) {
	if u == nil || u.RawQuery == "" {
		d, _ := ParsePipelineGateDomains("")
		s, _ := ParsePipelineGateServices("")
		return d, s, nil
	}
	q, parseErr := url.ParseQuery(u.RawQuery)
	if parseErr != nil {
		return nil, nil, ErrPipelineGateQueryInvalid
	}
	for k, vals := range q {
		if (k != "domains" && k != "services") || len(vals) != 1 {
			return nil, nil, ErrPipelineGateQueryInvalid
		}
	}
	domains, err = ParsePipelineGateDomains(q.Get("domains"))
	if err != nil {
		return nil, nil, err
	}
	services, err = ParsePipelineGateServices(q.Get("services"))
	if err != nil {
		return nil, nil, err
	}
	return domains, services, nil
}

// EvaluatePipelineFreshness deterministically evaluates all tracked domains
// against content-advancement and HF-to-DB projection thresholds, failing
// closed when evidence is missing, invalid, or stale.
func EvaluatePipelineFreshness(receipt *PipelineFreshnessReceipt, receiptErr error, now time.Time) PipelineFreshnessStatusDocument {
	nowUTC := now.UTC()
	doc := PipelineFreshnessStatusDocument{
		SchemaVersion:  PipelineFreshnessStatusSchemaVersion,
		GeneratedAt:    nowUTC.Format(time.RFC3339),
		BlockedDomains: []string{},
		Domains:        make([]PipelineDomainStatus, 0, len(trackedPipelineDomains)),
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
		doc.BlockedDomains = blockedPipelineDomains(doc.Domains)
		doc.GatePassed = len(doc.BlockedDomains) == 0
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
		doc.BlockedDomains = blockedPipelineDomains(doc.Domains)
		doc.GatePassed = len(doc.BlockedDomains) == 0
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
	doc.BlockedDomains = blockedPipelineDomains(doc.Domains)
	doc.GatePassed = len(doc.BlockedDomains) == 0
	return doc
}

func blockedPipelineDomains(domains []PipelineDomainStatus) []string {
	blocked := []string{}
	for _, d := range domains {
		if d.State != PipelineStateHealthy && d.State != PipelineStatePaused {
			blocked = append(blocked, d.Domain)
		}
	}
	return blocked
}

func EvaluatePipelineReleaseGate(status PipelineFreshnessStatusDocument, requestedDomains []string) PipelineReleaseGateDocument {
	return EvaluateDualAxisReleaseGate(nil, nil, status, requestedDomains)
}

// EvaluateDualAxisReleaseGate evaluates service availability (service_axis)
// and upstream data freshness (data_axis) independently so release callers can
// distinguish "our API is down" from "upstream data stalled".
func EvaluateDualAxisReleaseGate(services *ServiceStatusDocument, requestedServices []string, status PipelineFreshnessStatusDocument, requestedDomains []string) PipelineReleaseGateDocument {
	if len(requestedDomains) == 0 {
		requestedDomains = append([]string(nil), trackedPipelineDomains...)
	}
	byDomain := make(map[string]PipelineDomainStatus, len(status.Domains))
	for _, d := range status.Domains {
		byDomain[d.Domain] = d
	}
	receiptBlocked := status.ReceiptState != PipelineReceiptStateFresh
	blockedDomains := []string{}
	dataReasons := make(map[string]string)
	for _, name := range requestedDomains {
		d, ok := byDomain[name]
		if !ok {
			blockedDomains = append(blockedDomains, name)
			dataReasons[name] = "domain_missing"
			continue
		}
		if receiptBlocked {
			blockedDomains = append(blockedDomains, name)
			if d.State != PipelineStateHealthy && d.State != PipelineStatePaused {
				dataReasons[name] = d.State + ":" + d.Reason
			} else {
				receiptState := status.ReceiptState
				if receiptState == "" {
					receiptState = PipelineReceiptStateInvalid
				}
				dataReasons[name] = "unknown:receipt_" + receiptState
			}
			continue
		}
		if d.State != PipelineStateHealthy && d.State != PipelineStatePaused {
			blockedDomains = append(blockedDomains, name)
			dataReasons[name] = d.State + ":" + d.Reason
		}
	}
	sort.Strings(blockedDomains)
	dataPassed := len(blockedDomains) == 0

	serviceAxis := PipelineGateServiceAxis{
		Passed:            true,
		RequestedServices: []string{},
		BlockedServices:   []string{},
		Reasons:           map[string]string{},
	}
	if services != nil {
		if len(requestedServices) == 0 {
			requestedServices = append([]string(nil), trackedOwnedServiceIDs...)
		}
		serviceAxis.RequestedServices = requestedServices
		byService := make(map[string]PublicServiceStatus, len(services.Services))
		for _, sv := range services.Services {
			byService[sv.ServiceID] = sv
		}
		for _, name := range requestedServices {
			sv, ok := byService[name]
			if !ok {
				serviceAxis.BlockedServices = append(serviceAxis.BlockedServices, name)
				serviceAxis.Reasons[name] = "service_missing"
				continue
			}
			if sv.State != "operational" {
				reason := sv.State
				if sv.UnknownReason != "" {
					reason += ":" + sv.UnknownReason
				}
				serviceAxis.BlockedServices = append(serviceAxis.BlockedServices, name)
				serviceAxis.Reasons[name] = reason
			}
		}
		sort.Strings(serviceAxis.BlockedServices)
		serviceAxis.Passed = len(serviceAxis.BlockedServices) == 0
	}

	failureAxis := "none"
	switch {
	case !serviceAxis.Passed && !dataPassed:
		failureAxis = "both"
	case !serviceAxis.Passed:
		failureAxis = "service_only"
	case !dataPassed:
		failureAxis = "data_only"
	}

	return PipelineReleaseGateDocument{
		SchemaVersion: PipelineReleaseGateSchemaVersion,
		GeneratedAt:   status.GeneratedAt,
		ReceiptState:  status.ReceiptState,
		GatePassed:    serviceAxis.Passed && dataPassed,
		FailureAxis:   failureAxis,
		ServiceAxis:   serviceAxis,
		DataAxis: PipelineGateDataAxis{
			Passed:           dataPassed,
			RequestedDomains: requestedDomains,
			BlockedDomains:   blockedDomains,
			Reasons:          dataReasons,
		},
		RequestedDomains: requestedDomains,
		BlockedDomains:   blockedDomains,
		Reasons:          dataReasons,
	}
}

func evaluatePipelineDomain(entry PipelineDomainReceipt, receiptStale bool, now time.Time) PipelineDomainStatus {
	th := pipelineDomainThresholds[entry.Domain]
	rowsPos := entry.ProjectedRowsPositive
	st := PipelineDomainStatus{
		Domain:                entry.Domain,
		ScheduleState:         entry.ScheduleState,
		ExpectedRefreshHours:  int(th.expectedRefresh.Hours()),
		StallThresholdHours:   int(th.contentStall.Hours()),
		LastContentChangedAt:  entry.LastContentChangedAt,
		MaxDataTimestamp:      entry.MaxDataTimestamp,
		RowCount:              entry.RowCount,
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

	// Compute content stall age from max_data_timestamp and last_content_changed_at.
	maxDataTS, hasMaxDataTS := parseOptionalRFC3339(entry.MaxDataTimestamp)
	lastChangedAt, hasLastChanged := parseOptionalRFC3339(entry.LastContentChangedAt)
	var worstStall time.Duration
	hasStallMeasure := false
	if hasMaxDataTS {
		d := now.Sub(maxDataTS)
		if d < 0 {
			d = 0
		}
		worstStall = d
		hasStallMeasure = true
	}
	if hasLastChanged {
		d := now.Sub(lastChangedAt)
		if d < 0 {
			d = 0
		}
		if !hasStallMeasure || d > worstStall {
			worstStall = d
			hasStallMeasure = true
		}
	}
	if hasStallMeasure {
		stallHours := math.Round(worstStall.Hours()*10) / 10
		st.ContentStallHours = &stallHours
	}

	// Determine whether content actually advanced compared to prior run.
	hasBothHashes := entry.ContentSHA256 != nil && *entry.ContentSHA256 != "" &&
		entry.PreviousContentSHA256 != nil && *entry.PreviousContentSHA256 != ""
	hasBothRows := entry.RowCount != nil && entry.PreviousRowCount != nil
	if hasBothHashes {
		adv := *entry.ContentSHA256 != *entry.PreviousContentSHA256
		st.ContentAdvanced = &adv
	} else if hasBothRows {
		adv := *entry.RowCount != *entry.PreviousRowCount
		st.ContentAdvanced = &adv
	} else if hasStallMeasure {
		adv := worstStall <= th.contentStall
		st.ContentAdvanced = &adv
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

	// 1. Content-advancement check takes precedence over execution success!
	// Even if collect/project exited 0 minutes ago, frozen content is CRITICAL.
	if hasMaxDataTS && now.Sub(maxDataTS) > th.contentStall {
		st.State = PipelineStateContentStalled
		st.Severity = PipelineSeverityCritical
		st.Reason = "content_watermark_stalled"
		return st
	}
	if hasLastChanged && now.Sub(lastChangedAt) > th.contentStall {
		st.State = PipelineStateContentStalled
		st.Severity = PipelineSeverityCritical
		st.Reason = "content_unchanged_beyond_threshold"
		return st
	}
	if hasBothHashes && *entry.ContentSHA256 == *entry.PreviousContentSHA256 {
		rowsUnchanged := !hasBothRows || *entry.RowCount == *entry.PreviousRowCount
		if rowsUnchanged && (!hasLastChanged || now.Sub(lastChangedAt) > th.contentStall) {
			st.State = PipelineStateContentStalled
			st.Severity = PipelineSeverityCritical
			st.Reason = "content_hash_unchanged"
			return st
		}
	}

	// 2. Collection succeeded while DB projection is missing or lagged.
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

	// 3. Data date freshness or zero projected rows.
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

	// 4. Stale last successful collect/project timestamps.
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
		case PipelineStateAwaitingFirstExecution, PipelineStateUnknown:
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

func wantsPipelineReleaseGate(r *http.Request) bool {
	for _, part := range strings.Split(r.Header.Get("Accept"), ",") {
		mediaType, params, err := mime.ParseMediaType(strings.TrimSpace(part))
		if err != nil || !strings.EqualFold(mediaType, PipelineReleaseGateMediaType) {
			continue
		}
		if rawQ, ok := params["q"]; ok {
			quality, parseErr := strconv.ParseFloat(rawQ, 64)
			if parseErr != nil || quality <= 0 {
				continue
			}
		}
		return true
	}
	return false
}

func (h *PublicStatusHandler) evaluatePipelineFreshness(ctx context.Context, now time.Time) PipelineFreshnessStatusDocument {
	if h.jobJudgments != nil {
		records, err := h.jobJudgments.LoadFreshness(ctx, now.UTC())
		if err != nil {
			return EvaluatePipelineJobFreshness(nil, err, now.UTC())
		}
		return EvaluatePipelineJobFreshness(records, nil, now.UTC())
	}
	var receipt *PipelineFreshnessReceipt
	var receiptErr error
	if h.pipelines == nil {
		receiptErr = ErrPipelineReceiptUnavailable
	} else {
		receipt, receiptErr = h.pipelines.Receipt(ctx)
	}
	return EvaluatePipelineFreshness(receipt, receiptErr, now.UTC())
}

func (h *PublicStatusHandler) servePipelinesJSON(w http.ResponseWriter, r *http.Request) {
	doc := h.evaluatePipelineFreshness(r.Context(), time.Now().UTC())
	raw, err := json.Marshal(doc)
	if err != nil || schemas.ValidatePipelineFreshnessStatusV1(raw) != nil {
		writePublicError(w, http.StatusServiceUnavailable)
		return
	}
	raw = append(raw, '\n')

	mergeVary(w.Header(), "Accept")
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

func (h *PublicStatusHandler) servePipelineGateJSON(w http.ResponseWriter, r *http.Request) {
	requestedDomains, requestedServices, qErr := parsePipelineGateQuery(r.URL)
	if qErr != nil {
		writePublicError(w, http.StatusBadRequest)
		return
	}
	status := h.evaluatePipelineFreshness(r.Context(), time.Now().UTC())
	var svcDoc *ServiceStatusDocument
	if h.services != nil {
		if sd, sErr := h.services.Snapshot(r.Context()); sErr == nil {
			svcDoc = &sd
		} else {
			empty := ServiceStatusDocument{SchemaVersion: ServiceStatusSchemaVersion, GeneratedAt: time.Now().UTC(), Scope: "datapan_owned_services"}
			svcDoc = &empty
		}
	}
	gate := EvaluateDualAxisReleaseGate(svcDoc, requestedServices, status, requestedDomains)
	raw, err := json.Marshal(gate)
	if err != nil || schemas.ValidatePipelineReleaseGateV1(raw) != nil {
		writePublicError(w, http.StatusServiceUnavailable)
		return
	}
	raw = append(raw, '\n')

	if r.URL.Path == "/datapan/v1/pipelines" {
		mergeVary(w.Header(), "Accept")
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
	httpStatus := http.StatusOK
	if !gate.GatePassed {
		httpStatus = http.StatusServiceUnavailable
	}
	if r.Method == http.MethodHead {
		w.WriteHeader(httpStatus)
		return
	}
	w.WriteHeader(httpStatus)
	_, _ = w.Write(raw)
}

func (h *PublicStatusHandler) servePipelineJobHistoryJSON(w http.ResponseWriter, r *http.Request) {
	now := time.Now().UTC()
	query, err := ParsePipelineJobHistoryQuery(r.URL.Query(), now)
	if err != nil {
		writePublicError(w, http.StatusBadRequest)
		return
	}
	if h.jobJudgments == nil {
		writePublicError(w, http.StatusServiceUnavailable)
		return
	}
	records, err := h.jobJudgments.LoadHistory(r.Context(), query)
	if err != nil {
		if errors.Is(err, ErrPipelineHistoryTooBroad) || errors.Is(err, ErrPipelineHistoryQueryInvalid) {
			writePublicError(w, http.StatusBadRequest)
			return
		}
		writePublicError(w, http.StatusServiceUnavailable)
		return
	}
	doc := EvaluatePipelineJobHistory(query, records, now)
	raw, err := json.Marshal(doc)
	if err != nil || schemas.ValidatePipelineJobHistoryV1(raw) != nil {
		writePublicError(w, http.StatusServiceUnavailable)
		return
	}
	raw = append(raw, '\n')
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.Header().Set("Content-Length", strconv.Itoa(len(raw)))
	if r.Method == http.MethodHead {
		w.WriteHeader(http.StatusOK)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(raw)
}
