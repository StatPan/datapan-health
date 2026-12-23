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
	ExceptionQueueSchemaVersion = "datapan.health-exception-queue.v1"

	SpecVerdictHealthy      = "healthy"
	SpecVerdictStalled      = "stalled"
	SpecVerdictMissingValue = "missing_value"

	StalledBasisDeclaredCadence   = "declared_cadence"
	StalledBasisFallback365d      = "fallback_365d"
	StalledBasisConnectionFailure = "connection_failure"
	StalledBasisSourceDeleted     = "source_deleted"
	StalledBasisSchemaMismatch    = "schema_mismatch"

	MissingCauseNoOperationSpec           = "no_operation_spec"
	MissingCauseSourceCandidateNoMetadata = "source_candidate_no_metadata"
	MissingCauseMissingUpdatedAt          = "missing_updated_at"
	MissingCauseSweepNotLoaded            = "sweep_not_loaded"

	ReprobeClassNone                 = "none"
	ReprobeClassKeyRequired          = "key_required"
	ReprobeClassRequestBuildDefect   = "request_build_defect"
	ReprobeClassBusinessError        = "business_error"
	ReprobeClassEndpointHTMLRedirect = "endpoint_html_redirect"
	ReprobeClassSchemaMismatch       = "schema_mismatch"
	ReprobeClassProbeBlocked         = "probe_blocked"
	ReprobeClassURLDefect            = "url_defect"
	ReprobeClassDNSError             = "dns_error"
	ReprobeClassNoResponse           = "no_response"

	CadenceSourceDeclared        = "declared"
	CadenceSourceDefaultFallback = "default_fallback_365d"
	CadenceSourceNone            = "none"

	DefaultFallbackCadenceDays     = 365
	DefaultCanaryEscalateThreshold = 5

	SpecDefectSourceDeleted       = "source_deleted"
	SpecDefectNoSpec              = "no_spec"
	SpecDefectMissingCadence      = "missing_cadence"
	SpecDefectMissingUpdatedAt    = "missing_updated_at"
	SpecDefectMissingSchema       = "missing_schema"
	SpecDefectMissingKey          = "missing_key"
	SpecDefectEndpointUnreachable = "endpoint_unreachable"
	SpecDefectSchemaMismatch      = "schema_mismatch"

	ExceptionTypeRouteConstraint       = "route_constraint"
	ExceptionTypeHTTPRetryExhausted    = "http_retry_exhausted"
	ExceptionTypeProviderNoResponse    = "provider_no_response"
	ExceptionTypeProviderDNSError      = "provider_dns_error"
	ExceptionTypeProviderBusinessError = "provider_business_error"
	ExceptionTypeRequestBuildDefect    = "request_build_defect"
	ExceptionTypeEndpointHTMLRedirect  = "endpoint_html_redirect"
	ExceptionTypeSchemaMismatch        = "schema_mismatch"
	ExceptionTypeProbeBlocked          = "probe_blocked"
	ExceptionTypeURLDefect             = "url_defect"
	ExceptionTypeCanaryEscalated       = "canary_escalated"
	ExceptionTypeRegistryHandoff       = "registry_handoff"

	ExceptionQueueOwner  = "product-main"
	RegistryHandoffOwner = "datapan-registry"
	PlatformHandoffOwner = "platform-main"

	SpecAutomationScheduled     = "scheduled"
	SpecAutomationManualPending = "manual_pending_schedule_wiring"
	SpecAutomationUnavailable   = "unavailable"

	ActualAvailabilityNotComputable = "not_computable"

	maxCoverageLookupIDs        = 100
	maxSpecSweepStateFileBytes  = 4 * 1024 * 1024
	maxSpecSweepEntriesFileSize = 64 * 1024 * 1024
	maxExceptionRawBytes        = 4096
	coverageCacheControl        = "public, max-age=30, stale-if-error=60"
)

var (
	coverageDatasetIDPattern = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)
	secretRedactPattern      = regexp.MustCompile(`(?i)(bearer\s+[A-Za-z0-9._~+/=-]+|servicekey=[^&\s"']+|api[_-]?key=[^&\s"']+|token=[^&\s"']+)`)
	xmlResultCodePattern     = regexp.MustCompile(`(?i)<resultcode>\s*([^<\s]+)\s*</resultcode>`)
	jsonResultCodePattern    = regexp.MustCompile(`(?i)"resultcode"\s*:\s*"?([^",\s}]+)"?`)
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

	authKeyMarkers = []string{
		"service_key_is_not_registered",
		"no_openapi_service_key",
		"unregistered_key",
		"servicekey is not registered",
		"service_key",
		"servicekey",
		"authkey",
		"apikey",
		"missing api key",
		"unauthorized",
		"인증키",
		"승인되지 않은 키",
		"서비스키",
		"등록되지 않은 서비스키",
		"키가 등록",
	}

	requestParamErrorMarkers = []string{
		"invalid request parameter",
		"invalid_request_parameter",
		"missing required parameter",
		"required parameter",
		"필수 파라미터",
		"필수 요청",
		"요청 파라미터 오류",
		"잘못된 요청 파라미터",
		"<resultcode>10</resultcode>",
		`"resultcode":"10"`,
		`"resultcode": "10"`,
	}

	probeBlockMarkers = []string{
		"cloudflare",
		"cf-ray",
		"access denied",
		"captcha",
		"waf",
		"bot detection",
		"방화벽",
		"접근이 거부",
		"비정상적인 접근",
		"차단되었습니다",
	}

	businessErrorMarkers = []string{
		"common error",
		"<returnreasoncode>",
		"<errmsg>",
		`"resultmsg":"error"`,
		"service access denied error",
		"application error",
		"database error",
	}

	ErrCoverageQueryInvalid = errors.New("invalid coverage lookup query")
)

// SpecSweepProvenance identifies the exact inventory snapshot and sweep run time
// that produced a sweep summary so numbers remain reproducible and auditable.
type SpecSweepProvenance struct {
	InventoryCommitSHA   string `json:"inventory_commit_sha"`
	InventoryGeneratedAt string `json:"inventory_generated_at"`
	InventoryFilePath    string `json:"inventory_file_path"`
	InventoryFileSHA256  string `json:"inventory_file_sha256"`
	SweptAt              string `json:"swept_at"`
}

// SpecSweepInventory represents the Registry coverage inventory input.
type SpecSweepInventory struct {
	SchemaVersion        string              `json:"schema_version"`
	GeneratedAt          string              `json:"generated_at"`
	SourceRegistrySHA256 string              `json:"source_registry_sha256"`
	Provenance           SpecSweepProvenance `json:"provenance,omitempty"`
	Entries              []DatasetSpecInput  `json:"entries"`
}

// DatasetSpecInput contains the spec fields for a single dataset.
type DatasetSpecInput struct {
	ID              string `json:"id"`
	Source          string `json:"source"`
	Organization    string `json:"organization"`
	UpdateCadence   string `json:"update_cadence"`
	Status          string `json:"status"`
	OperationsCount int    `json:"operations_count"`
	LastUpdatedAt   string `json:"last_updated_at"`
	HealthProbed    bool   `json:"health_probed"`
}

// DatasetSpecEnrichment holds optional spec completeness facts extracted from
// the raw source catalog.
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
// dataset ID plus optional re-probe result and provider metadata.
type DatasetLiveObservation struct {
	Present          bool
	Status           string
	HTTPStatus       int
	Reason           string
	Host             string
	Organization     string
	RawSummary       string
	ReprobeAttempted bool
	ReprobeClass     string
	ReprobeStatus    int
	ReprobeError     string
	ReprobeRaw       string
}

// CanaryLiveStatus captures the observed state of one Gatus canary operation.
type CanaryLiveStatus struct {
	OperationID         string
	ObservationState    string
	Availability        string
	IncidentState       string
	PendingCount        int
	ConsecutiveFailures int
	ObservedAt          string
	RawJSON             string
}

// RetryPolicy records the mechanical retry parameters used during a sweep.
type RetryPolicy struct {
	MaxRetries      int   `json:"max_retries"`
	RetryIntervalMS int64 `json:"retry_interval_ms"`
}

// SpecSweepMetrics separates evaluation rate, healthy/stalled/missing rates,
// live re-probe scope, and actual availability (marked not_computable when
// end-to-end authenticated probes are absent).
type SpecSweepMetrics struct {
	JudgedRatePct            float64  `json:"judged_rate_pct"`
	HealthyRatePct           float64  `json:"healthy_rate_pct"`
	StalledRatePct           float64  `json:"stalled_rate_pct"`
	MissingValueRatePct      float64  `json:"missing_value_rate_pct"`
	LiveReprobeScopeCount    int      `json:"live_reprobe_scope_count"`
	LiveReprobeScopePct      float64  `json:"live_reprobe_scope_pct"`
	ActualAvailabilityPct    *float64 `json:"actual_availability_pct"`
	ActualAvailabilityStatus string   `json:"actual_availability_status"`
	ActualAvailabilityReason string   `json:"actual_availability_reason"`
}

// SpecSweepVerdictCounts aggregates mutually exclusive direct verdicts.
type SpecSweepVerdictCounts struct {
	Healthy      int `json:"healthy"`
	Stalled      int `json:"stalled"`
	MissingValue int `json:"missing_value"`
}

// SpecSweepStalledBasis breaks down every stalled dataset by its exact basis
// so declared cadence, 365-day fallback, and connection failures never mix.
type SpecSweepStalledBasis struct {
	DeclaredCadence   int `json:"declared_cadence"`
	Fallback365d      int `json:"fallback_365d"`
	ConnectionFailure int `json:"connection_failure"`
	SourceDeleted     int `json:"source_deleted"`
	SchemaMismatch    int `json:"schema_mismatch"`
}

func (b *SpecSweepStalledBasis) add(basis string) {
	switch basis {
	case StalledBasisDeclaredCadence:
		b.DeclaredCadence++
	case StalledBasisFallback365d:
		b.Fallback365d++
	case StalledBasisConnectionFailure:
		b.ConnectionFailure++
	case StalledBasisSourceDeleted:
		b.SourceDeleted++
	case StalledBasisSchemaMismatch:
		b.SchemaMismatch++
	}
}

// SpecSweepMissingCauses breaks down why datasets lacked sufficient values.
type SpecSweepMissingCauses struct {
	NoOperationSpec           int `json:"no_operation_spec"`
	SourceCandidateNoMetadata int `json:"source_candidate_no_metadata"`
	MissingUpdatedAt          int `json:"missing_updated_at"`
	SweepNotLoaded            int `json:"sweep_not_loaded"`
}

func (m *SpecSweepMissingCauses) add(cause string) {
	switch cause {
	case MissingCauseNoOperationSpec:
		m.NoOperationSpec++
	case MissingCauseSourceCandidateNoMetadata:
		m.SourceCandidateNoMetadata++
	case MissingCauseMissingUpdatedAt:
		m.MissingUpdatedAt++
	case MissingCauseSweepNotLoaded:
		m.SweepNotLoaded++
	}
}

// SpecSweepCadenceBreakdown counts declared vs 365-day fallback vs none.
type SpecSweepCadenceBreakdown struct {
	Declared     int `json:"declared"`
	Fallback365d int `json:"fallback_365d"`
	None         int `json:"none"`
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
	Judged       int     `json:"judged"`
	Healthy      int     `json:"healthy"`
	Stalled      int     `json:"stalled"`
	MissingValue int     `json:"missing_value"`
	JudgedPct    float64 `json:"judged_pct"`
	Failed       bool    `json:"failed"`
}

// ProviderIncident groups upstream failures sharing the same host & error type
// so one server outage produces one incident rather than N duplicate tickets.
type ProviderIncident struct {
	Host             string   `json:"host"`
	Organization     string   `json:"organization"`
	ErrorType        string   `json:"error_type"`
	AffectedCount    int      `json:"affected_count"`
	SampleDatasetIDs []string `json:"sample_dataset_ids"`
}

// ExceptionQueueByType counts queued exceptions by action class.
type ExceptionQueueByType struct {
	RouteConstraint       int `json:"route_constraint"`
	HTTPRetryExhausted    int `json:"http_retry_exhausted"`
	ProviderNoResponse    int `json:"provider_no_response"`
	ProviderDNSError      int `json:"provider_dns_error"`
	ProviderBusinessError int `json:"provider_business_error"`
	RequestBuildDefect    int `json:"request_build_defect"`
	EndpointHTMLRedirect  int `json:"endpoint_html_redirect"`
	SchemaMismatch        int `json:"schema_mismatch"`
	ProbeBlocked          int `json:"probe_blocked"`
	URLDefect             int `json:"url_defect"`
	CanaryEscalated       int `json:"canary_escalated"`
	RegistryHandoff       int `json:"registry_handoff"`
}

func (b *ExceptionQueueByType) add(t string) {
	switch t {
	case ExceptionTypeRouteConstraint:
		b.RouteConstraint++
	case ExceptionTypeHTTPRetryExhausted:
		b.HTTPRetryExhausted++
	case ExceptionTypeProviderNoResponse:
		b.ProviderNoResponse++
	case ExceptionTypeProviderDNSError:
		b.ProviderDNSError++
	case ExceptionTypeProviderBusinessError:
		b.ProviderBusinessError++
	case ExceptionTypeRequestBuildDefect:
		b.RequestBuildDefect++
	case ExceptionTypeEndpointHTMLRedirect:
		b.EndpointHTMLRedirect++
	case ExceptionTypeSchemaMismatch:
		b.SchemaMismatch++
	case ExceptionTypeProbeBlocked:
		b.ProbeBlocked++
	case ExceptionTypeURLDefect:
		b.URLDefect++
	case ExceptionTypeCanaryEscalated:
		b.CanaryEscalated++
	case ExceptionTypeRegistryHandoff:
		b.RegistryHandoff++
	}
}

// ExceptionQueueSummary is the redacted public summary of the exception queue.
type ExceptionQueueSummary struct {
	Total  int                  `json:"total"`
	Owner  string               `json:"owner"`
	ByType ExceptionQueueByType `json:"by_type"`
}

// ExceptionQueueItem captures one routed exception with cause, input,
// reproduction command, and redacted last response body.
type ExceptionQueueItem struct {
	ID              string         `json:"id"`
	ExceptionType   string         `json:"exception_type"`
	Target          string         `json:"target"`
	Cause           string         `json:"cause"`
	Input           map[string]any `json:"input"`
	ReproduceCmd    string         `json:"reproduce_cmd"`
	LastResponseRaw string         `json:"last_response_raw"`
	RetryAttempts   int            `json:"retry_attempts"`
	RetryIntervalMS int64          `json:"retry_interval_ms"`
	Owner           string         `json:"owner"`
	CreatedAt       string         `json:"created_at"`
}

// ExceptionQueueDocument is written locally/privately for automated triage.
type ExceptionQueueDocument struct {
	SchemaVersion string               `json:"schema_version"`
	GeneratedAt   string               `json:"generated_at"`
	Owner         string               `json:"owner"`
	RetryPolicy   RetryPolicy          `json:"retry_policy"`
	Total         int                  `json:"total"`
	ByType        ExceptionQueueByType `json:"by_type"`
	Items         []ExceptionQueueItem `json:"items"`
}

// SpecSweepReprobeSummary summarizes live body-first re-probe classification counts.
type SpecSweepReprobeSummary struct {
	Attempted            int `json:"attempted"`
	KeyRequired          int `json:"key_required"`
	RequestBuildDefect   int `json:"request_build_defect"`
	BusinessError        int `json:"business_error"`
	EndpointHTMLRedirect int `json:"endpoint_html_redirect"`
	SchemaMismatch       int `json:"schema_mismatch"`
	ProbeBlocked         int `json:"probe_blocked"`
	URLDefect            int `json:"url_defect"`
	DNSError             int `json:"dns_error"`
	NoResponse           int `json:"no_response"`
}

// SpecSweepCanarySummary summarizes the joined 10-canary observation status.
type SpecSweepCanarySummary struct {
	Total             int `json:"total"`
	Operational       int `json:"operational"`
	Degraded          int `json:"degraded"`
	MissingValue      int `json:"missing_value"`
	Escalated         int `json:"escalated"`
	EscalateThreshold int `json:"escalate_threshold"`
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

// SpecSweepBaselineComparison puts a prior sweep side by side with the current sweep.
type SpecSweepBaselineComparison struct {
	BaselineGeneratedAt     string `json:"baseline_generated_at"`
	BaselineHealthy         int    `json:"baseline_healthy"`
	CurrentHealthy          int    `json:"current_healthy"`
	HealthyDelta            int    `json:"healthy_delta"`
	BaselineStalled         int    `json:"baseline_stalled"`
	CurrentStalled          int    `json:"current_stalled"`
	StalledDelta            int    `json:"stalled_delta"`
	BaselineDeclaredCadence int    `json:"baseline_declared_cadence"`
	CurrentDeclaredCadence  int    `json:"current_declared_cadence"`
}

// SpecSweepBaselineInput holds the minimal fields read from a prior summary JSON.
type SpecSweepBaselineInput struct {
	GeneratedAt   string
	Healthy       int
	Stalled       int
	DeclaredCount int
}

// DatasetSweepResult is the universal evaluator output for one dataset.
type DatasetSweepResult struct {
	DatasetID           string   `json:"dataset_id"`
	Source              string   `json:"source"`
	Verdict             string   `json:"verdict"`
	LabelKO             string   `json:"label_ko"`
	FreshnessVerified   bool     `json:"freshness_verified"`
	PrimaryReason       string   `json:"primary_reason"`
	StalledBasis        *string  `json:"stalled_basis"`
	MissingCause        *string  `json:"missing_cause"`
	ReprobeClass        string   `json:"reprobe_class"`
	PrimaryDefect       *string  `json:"primary_defect"`
	DefectCodes         []string `json:"defect_codes"`
	CadenceSource       string   `json:"cadence_source"`
	CadenceHours        *float64 `json:"cadence_hours"`
	StallThresholdHours *float64 `json:"stall_threshold_hours"`
	LastUpdatedAt       *string  `json:"last_updated_at"`
}

// SpecSweepDocument is the redacted public summary returned by
// `GET /datapan/v1/coverage` and emitted by `cmd/health-spec-sweep`.
type SpecSweepDocument struct {
	SchemaVersion         string                       `json:"schema_version"`
	GeneratedAt           string                       `json:"generated_at"`
	InventoryGeneratedAt  string                       `json:"inventory_generated_at"`
	SourceRegistrySHA256  string                       `json:"source_registry_sha256"`
	Provenance            SpecSweepProvenance          `json:"provenance"`
	TotalDatasets         int                          `json:"total_datasets"`
	JudgedCount           int                          `json:"judged_count"`
	JudgedPct             float64                      `json:"judged_pct"`
	Metrics               SpecSweepMetrics             `json:"metrics"`
	FallbackCadenceDays   int                          `json:"fallback_cadence_days"`
	RetryPolicy           RetryPolicy                  `json:"retry_policy"`
	VerdictCounts         SpecSweepVerdictCounts       `json:"verdict_counts"`
	StalledBasis          SpecSweepStalledBasis        `json:"stalled_basis"`
	MissingValueCauses    SpecSweepMissingCauses       `json:"missing_value_causes"`
	CadenceBreakdown      SpecSweepCadenceBreakdown    `json:"cadence_breakdown"`
	DefectCounts          SpecSweepDefectCounts        `json:"defect_counts"`
	BySource              []SpecSweepSourceSummary     `json:"by_source"`
	FailedSources         []string                     `json:"failed_sources"`
	ProviderIncidents     []ProviderIncident           `json:"provider_incidents"`
	ExceptionQueueSummary ExceptionQueueSummary        `json:"exception_queue_summary"`
	ReprobeSummary        SpecSweepReprobeSummary      `json:"reprobe_summary"`
	CanarySummary         SpecSweepCanarySummary       `json:"canary_summary"`
	LivenessSummary       SpecSweepLivenessSummary     `json:"liveness_summary"`
	BaselineComparison    *SpecSweepBaselineComparison `json:"baseline_comparison"`
	SweepDurationMS       int64                        `json:"sweep_duration_ms"`
	HTTPCallCount         int                          `json:"http_call_count"`
	AutomationStatus      string                       `json:"automation_status"`
}

// SpecSweepReport bundles the redacted summary, per-dataset verdicts, and the
// structured exception queue.
type SpecSweepReport struct {
	Summary        SpecSweepDocument
	Entries        []DatasetSweepResult
	ExceptionQueue ExceptionQueueDocument
}

// CoverageLookupDocument is returned by `GET /datapan/v1/coverage/lookup`.
type CoverageLookupDocument struct {
	SchemaVersion    string               `json:"schema_version"`
	GeneratedAt      string               `json:"generated_at"`
	SweepGeneratedAt *string              `json:"sweep_generated_at"`
	Results          []DatasetSweepResult `json:"results"`
}

// ValidateEndpointURL checks syntax, whitespace, protocol, host, and port
// BEFORE blaming an upstream provider for a network failure.
func ValidateEndpointURL(rawURL string) (string, bool) {
	if rawURL == "" {
		return "empty_url", false
	}
	if strings.TrimSpace(rawURL) != rawURL || strings.ContainsAny(rawURL, " \t\r\n") {
		return "whitespace_in_url", false
	}
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return "malformed_url", false
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return "unsupported_scheme:" + parsed.Scheme, false
	}
	if parsed.Hostname() == "" {
		return "missing_host", false
	}
	if port := parsed.Port(); port != "" {
		p, pErr := strconv.Atoi(port)
		if pErr != nil || p < 1 || p > 65535 {
			return "invalid_port:" + port, false
		}
	}
	return "", true
}

func isDNSErrorString(errText string) bool {
	lower := strings.ToLower(errText)
	return strings.Contains(lower, "no such host") ||
		strings.Contains(lower, "server misbehaving") ||
		strings.Contains(lower, "dial tcp: lookup ") ||
		strings.Contains(lower, "dns")
}

func hasNonZeroResultCode(lowerBody string) bool {
	for _, re := range []*regexp.Regexp{xmlResultCodePattern, jsonResultCodePattern} {
		if m := re.FindStringSubmatch(lowerBody); len(m) == 2 {
			code := strings.TrimSpace(m[1])
			switch code {
			case "0", "00", "000", "0000", "info-000", "ok", "success":
				continue
			case "10":
				// Handled as request_build_defect before business_error.
				continue
			default:
				return true
			}
		}
	}
	return false
}

// ClassifyReprobeResponse inspects the response BODY FIRST before HTTP status:
//   - Transport DNS failure -> dns_error; other transport error -> no_response
//   - Auth-key missing in body or 401 -> key_required (NOT a failure)
//   - Required parameter error in body -> request_build_defect
//   - Explicit WAF/access-denied/captcha evidence or 403/406/429 -> probe_blocked
//   - General HTTP 400 -> request_build_defect
//   - HTTP 404/410 -> schema_mismatch
//   - HTTP 200 with business error code (e.g. code 99) -> business_error
//   - HTTP 200 with general HTML webpage -> endpoint_html_redirect
//   - HTTP 5xx or 0 -> no_response
//   - Clean HTTP 2xx/3xx API response -> none
func ClassifyReprobeResponse(statusCode int, body string, probeErr error) string {
	if probeErr != nil {
		if isDNSErrorString(probeErr.Error()) {
			return ReprobeClassDNSError
		}
		return ReprobeClassNoResponse
	}
	lower := strings.ToLower(body)

	// 1. Auth-key missing (body-first, then 401).
	for _, marker := range authKeyMarkers {
		if strings.Contains(lower, marker) {
			return ReprobeClassKeyRequired
		}
	}
	if statusCode == http.StatusUnauthorized {
		return ReprobeClassKeyRequired
	}

	// 2. Required parameter error (our request builder defect, NOT probe block).
	for _, marker := range requestParamErrorMarkers {
		if strings.Contains(lower, marker) {
			return ReprobeClassRequestBuildDefect
		}
	}

	// 3. Explicit WAF / bot / access-denied block evidence ONLY.
	for _, marker := range probeBlockMarkers {
		if strings.Contains(lower, marker) {
			return ReprobeClassProbeBlocked
		}
	}
	if statusCode == http.StatusForbidden || statusCode == http.StatusNotAcceptable || statusCode == http.StatusTooManyRequests {
		return ReprobeClassProbeBlocked
	}

	// 4. General HTTP 400 without WAF evidence -> request_build_defect.
	if statusCode == http.StatusBadRequest {
		return ReprobeClassRequestBuildDefect
	}

	// 5. Missing endpoint path (404/410) -> schema_mismatch.
	if statusCode == http.StatusNotFound || statusCode == http.StatusGone {
		return ReprobeClassSchemaMismatch
	}

	// 6. Server error / zero status -> no_response.
	if statusCode >= 500 || statusCode == 0 {
		return ReprobeClassNoResponse
	}

	// 7. HTTP 200 + API business error code (e.g. code 99 / Common Error).
	if statusCode == http.StatusOK {
		if hasNonZeroResultCode(lower) {
			return ReprobeClassBusinessError
		}
		for _, marker := range businessErrorMarkers {
			if strings.Contains(lower, marker) {
				return ReprobeClassBusinessError
			}
		}
		// 8. HTTP 200 + general HTML webpage -> endpoint/redirect verification needed.
		if strings.Contains(lower, "<!doctype html") || strings.Contains(lower, "<html") {
			return ReprobeClassEndpointHTMLRedirect
		}
	}

	return ReprobeClassNone
}

// RedactExceptionRaw truncates and scrubs potential secrets from captured error
// payloads before placing them in the exception queue.
func RedactExceptionRaw(raw string) string {
	scrubbed := secretRedactPattern.ReplaceAllString(raw, "[REDACTED]")
	if len(scrubbed) > maxExceptionRawBytes {
		return scrubbed[:maxExceptionRawBytes] + "...[truncated]"
	}
	return scrubbed
}

// ParseUpdateCadence normalizes source update cadence strings into a concrete
// duration.
func ParseUpdateCadence(raw string) (time.Duration, bool) {
	v := strings.TrimSpace(strings.ToLower(raw))
	v = strings.TrimSpace(strings.TrimPrefix(v, "추정:"))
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
		return "값 없음"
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

// EvaluateDatasetSpec directly evaluates one dataset into `healthy`, `stalled`
// (with exact `stalled_basis`), or `missing_value` (with `missing_cause`).
func EvaluateDatasetSpec(entry DatasetSpecInput, enrich DatasetSpecEnrichment, hasEnrich bool, obs DatasetLiveObservation, now time.Time) DatasetSweepResult {
	defectSet := map[string]bool{}
	defects := make([]string, 0, 4)
	addDefect := func(code string) {
		if !defectSet[code] {
			defectSet[code] = true
			defects = append(defects, code)
		}
	}

	reprobeClass := ReprobeClassNone
	if obs.ReprobeAttempted && obs.ReprobeClass != "" {
		reprobeClass = obs.ReprobeClass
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

	if (enrich.AuthKnown && enrich.AuthRequired) || (obs.Present && isAuthGateReason(obs.Reason)) || reprobeClass == ReprobeClassKeyRequired {
		addDefect(SpecDefectMissingKey)
	}

	isConnectionFail := reprobeClass == ReprobeClassNoResponse || reprobeClass == ReprobeClassDNSError || reprobeClass == ReprobeClassURLDefect
	isSchemaMismatch := reprobeClass == ReprobeClassSchemaMismatch || (obs.Present && obs.Status == LivenessStatusSpecBroken)

	if isConnectionFail || (obs.Present && obs.Status == LivenessStatusDegraded && !obs.ReprobeAttempted) {
		addDefect(SpecDefectEndpointUnreachable)
	}
	if isSchemaMismatch {
		addDefect(SpecDefectSchemaMismatch)
	}

	var primaryDefect *string
	for _, code := range defectPriorityOrder {
		if defectSet[code] {
			c := code
			primaryDefect = &c
			break
		}
	}

	var lastUpdatedPtr *string
	if trimmed := strings.TrimSpace(entry.LastUpdatedAt); trimmed != "" {
		lastUpdatedPtr = &trimmed
	}

	cadenceSource := CadenceSourceNone
	var cadenceHours *float64
	var stallHours *float64
	var missingCause *string
	var stalledBasis *string
	verdict := SpecVerdictMissingValue
	reason := ""

	setBasis := func(b string) {
		v := b
		stalledBasis = &v
	}

	switch {
	case defectSet[SpecDefectSourceDeleted]:
		verdict = SpecVerdictStalled
		reason = SpecDefectSourceDeleted
		setBasis(StalledBasisSourceDeleted)
	case opCount <= 0 && !updatedOK:
		c := MissingCauseSourceCandidateNoMetadata
		missingCause = &c
		verdict = SpecVerdictMissingValue
		reason = c
	case opCount <= 0:
		c := MissingCauseNoOperationSpec
		missingCause = &c
		verdict = SpecVerdictMissingValue
		reason = c
	case !updatedOK:
		c := MissingCauseMissingUpdatedAt
		missingCause = &c
		verdict = SpecVerdictMissingValue
		reason = c
	case isConnectionFail || (obs.Present && obs.Status == LivenessStatusDegraded && !obs.ReprobeAttempted):
		verdict = SpecVerdictStalled
		if reprobeClass != ReprobeClassNone {
			reason = reprobeClass
		} else {
			reason = ReprobeClassNoResponse
		}
		setBasis(StalledBasisConnectionFailure)
	case isSchemaMismatch:
		verdict = SpecVerdictStalled
		reason = SpecDefectSchemaMismatch
		setBasis(StalledBasisSchemaMismatch)
	default:
		var threshold time.Duration
		var basis string
		if cadenceOK {
			cadenceSource = CadenceSourceDeclared
			basis = StalledBasisDeclaredCadence
			ch := math.Round(cadence.Hours()*100) / 100
			th := math.Round((cadence*2).Hours()*100) / 100
			cadenceHours = &ch
			stallHours = &th
			threshold = 2 * cadence
		} else {
			cadenceSource = CadenceSourceDefaultFallback
			basis = StalledBasisFallback365d
			th := float64(DefaultFallbackCadenceDays * 24)
			stallHours = &th
			threshold = time.Duration(DefaultFallbackCadenceDays) * 24 * time.Hour
		}
		if now.UTC().Sub(updatedAt) > threshold {
			verdict = SpecVerdictStalled
			setBasis(basis)
			if reprobeClass != ReprobeClassNone {
				reason = reprobeClass + "_stalled_beyond_threshold"
			} else {
				reason = "stalled_beyond_threshold"
			}
		} else {
			verdict = SpecVerdictHealthy
			if reprobeClass != ReprobeClassNone {
				reason = reprobeClass + "_fresh_within_threshold"
			} else {
				reason = "fresh_within_threshold"
			}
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
		StalledBasis:        stalledBasis,
		MissingCause:        missingCause,
		ReprobeClass:        reprobeClass,
		PrimaryDefect:       primaryDefect,
		DefectCodes:         defects,
		CadenceSource:       cadenceSource,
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

type providerGroupKey struct {
	host      string
	errorType string
}

type providerGroupAgg struct {
	host         string
	organization string
	errorType    string
	count        int
	datasetIDs   []string
	lastCause    string
	lastRaw      string
	retryCount   int
}

// RunSpecSweep evaluates every dataset, groups upstream provider failures by
// host, separates metrics honestly, and splits stalled verdicts by basis.
func RunSpecSweep(
	inventory SpecSweepInventory,
	enrichment map[string]DatasetSpecEnrichment,
	liveness map[string]DatasetLiveObservation,
	canarySummary SpecSweepCanarySummary,
	canaryDetails []CanaryLiveStatus,
	canaryEscalateThreshold int,
	transportExceptions []ExceptionQueueItem,
	retryPolicy RetryPolicy,
	baseline *SpecSweepBaselineInput,
	now time.Time,
	duration time.Duration,
	httpCalls int,
	automationStatus string,
) SpecSweepReport {
	if canaryEscalateThreshold < 1 {
		canaryEscalateThreshold = DefaultCanaryEscalateThreshold
	}
	canarySummary.EscalateThreshold = canaryEscalateThreshold
	canarySummary.Escalated = 0

	if automationStatus != SpecAutomationScheduled && automationStatus != SpecAutomationManualPending && automationStatus != SpecAutomationUnavailable {
		automationStatus = SpecAutomationManualPending
	}
	nowStr := now.UTC().Format(time.RFC3339)

	results := make([]DatasetSweepResult, 0, len(inventory.Entries))
	var verdicts SpecSweepVerdictCounts
	var stalledBasis SpecSweepStalledBasis
	var missingCauses SpecSweepMissingCauses
	var cadenceBreakdown SpecSweepCadenceBreakdown
	var allDefects SpecSweepDefectCounts
	var liveSummary SpecSweepLivenessSummary
	var reprobeSummary SpecSweepReprobeSummary

	excItems := make([]ExceptionQueueItem, 0, len(transportExceptions)+len(canaryDetails)+64)
	var excByType ExceptionQueueByType
	pushExc := func(item ExceptionQueueItem) {
		if item.Owner == "" {
			item.Owner = ExceptionQueueOwner
		}
		if item.CreatedAt == "" {
			item.CreatedAt = nowStr
		}
		item.LastResponseRaw = RedactExceptionRaw(item.LastResponseRaw)
		excByType.add(item.ExceptionType)
		excItems = append(excItems, item)
	}

	for _, te := range transportExceptions {
		pushExc(te)
	}
	for _, cd := range canaryDetails {
		if cd.Availability != "operational" && cd.ConsecutiveFailures >= canaryEscalateThreshold {
			canarySummary.Escalated++
			pushExc(ExceptionQueueItem{
				ID:            "canary:" + cd.OperationID,
				ExceptionType: ExceptionTypeCanaryEscalated,
				Target:        cd.OperationID,
				Cause:         fmt.Sprintf("canary degraded consecutive_failures=%d >= threshold=%d", cd.ConsecutiveFailures, canaryEscalateThreshold),
				Input: map[string]any{
					"operation_id":         cd.OperationID,
					"observation_state":    cd.ObservationState,
					"consecutive_failures": cd.ConsecutiveFailures,
					"observed_at":          cd.ObservedAt,
				},
				ReproduceCmd:    fmt.Sprintf("curl -sS https://status.statpan.com/datapan/v1/dependencies | jq '.operations[] | select(.operation_id==\"%s\")'", cd.OperationID),
				LastResponseRaw: cd.RawJSON,
				RetryAttempts:   0,
				RetryIntervalMS: retryPolicy.RetryIntervalMS,
				Owner:           ExceptionQueueOwner,
				CreatedAt:       nowStr,
			})
		}
	}

	providerGroups := map[providerGroupKey]*providerGroupAgg{}
	recordProvider := func(host, org, errType, datasetID, cause, raw string, retries int) {
		h := strings.TrimSpace(strings.ToLower(host))
		if h == "" {
			h = "unknown-host"
		}
		k := providerGroupKey{host: h, errorType: errType}
		g, ok := providerGroups[k]
		if !ok {
			g = &providerGroupAgg{
				host:         h,
				organization: strings.TrimSpace(org),
				errorType:    errType,
				retryCount:   retries,
			}
			providerGroups[k] = g
		}
		if g.organization == "" && strings.TrimSpace(org) != "" {
			g.organization = strings.TrimSpace(org)
		}
		g.count++
		if len(g.datasetIDs) < 20 {
			g.datasetIDs = append(g.datasetIDs, datasetID)
		}
		if g.lastCause == "" {
			g.lastCause = cause
		}
		if g.lastRaw == "" {
			g.lastRaw = raw
		}
	}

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
		if obs.ReprobeAttempted {
			reprobeSummary.Attempted++
			switch obs.ReprobeClass {
			case ReprobeClassKeyRequired:
				reprobeSummary.KeyRequired++
			case ReprobeClassRequestBuildDefect:
				reprobeSummary.RequestBuildDefect++
			case ReprobeClassBusinessError:
				reprobeSummary.BusinessError++
			case ReprobeClassEndpointHTMLRedirect:
				reprobeSummary.EndpointHTMLRedirect++
			case ReprobeClassSchemaMismatch:
				reprobeSummary.SchemaMismatch++
			case ReprobeClassProbeBlocked:
				reprobeSummary.ProbeBlocked++
			case ReprobeClassURLDefect:
				reprobeSummary.URLDefect++
			case ReprobeClassDNSError:
				reprobeSummary.DNSError++
			case ReprobeClassNoResponse:
				reprobeSummary.NoResponse++
			}
		}

		res := EvaluateDatasetSpec(entry, enrich, hasEnrich, obs, now)
		results = append(results, res)

		switch res.Verdict {
		case SpecVerdictHealthy:
			verdicts.Healthy++
		case SpecVerdictStalled:
			verdicts.Stalled++
			if res.StalledBasis != nil {
				stalledBasis.add(*res.StalledBasis)
			}
		default:
			verdicts.MissingValue++
			if res.MissingCause != nil {
				missingCauses.add(*res.MissingCause)
			}
		}
		switch res.CadenceSource {
		case CadenceSourceDeclared:
			cadenceBreakdown.Declared++
		case CadenceSourceDefaultFallback:
			cadenceBreakdown.Fallback365d++
		default:
			cadenceBreakdown.None++
		}
		for _, code := range res.DefectCodes {
			allDefects.add(code)
		}

		org := obs.Organization
		if org == "" {
			org = entry.Organization
		}

		switch {
		case res.PrimaryReason == SpecDefectSourceDeleted:
			pushExc(ExceptionQueueItem{
				ID:              "registry:deleted:" + res.DatasetID,
				ExceptionType:   ExceptionTypeRegistryHandoff,
				Target:          res.DatasetID,
				Cause:           "source_deleted (handed off to datapan-registry)",
				Input:           map[string]any{"dataset_id": res.DatasetID, "source": res.Source, "last_updated_at": entry.LastUpdatedAt},
				ReproduceCmd:    fmt.Sprintf("jq '.entries[] | select(.id==\"%s\")' /tmp/health-coverage-inventory-20261223.json", res.DatasetID),
				LastResponseRaw: fmt.Sprintf("status=%s operations_count=%d last_updated_at=%s", entry.Status, entry.OperationsCount, entry.LastUpdatedAt),
				RetryAttempts:   0,
				RetryIntervalMS: retryPolicy.RetryIntervalMS,
				Owner:           RegistryHandoffOwner,
			})
		case res.MissingCause != nil && *res.MissingCause == MissingCauseSourceCandidateNoMetadata:
			pushExc(ExceptionQueueItem{
				ID:              "registry:candidate:" + res.DatasetID,
				ExceptionType:   ExceptionTypeRegistryHandoff,
				Target:          res.DatasetID,
				Cause:           "source_candidate_no_metadata (handed off to datapan-registry)",
				Input:           map[string]any{"dataset_id": res.DatasetID, "source": res.Source, "status": entry.Status},
				ReproduceCmd:    fmt.Sprintf("jq '.entries[] | select(.id==\"%s\")' /tmp/health-coverage-inventory-20261223.json", res.DatasetID),
				LastResponseRaw: fmt.Sprintf("status=%s operations_count=%d last_updated_at=%s", entry.Status, entry.OperationsCount, entry.LastUpdatedAt),
				RetryAttempts:   0,
				RetryIntervalMS: retryPolicy.RetryIntervalMS,
				Owner:           RegistryHandoffOwner,
			})
		case res.ReprobeClass == ReprobeClassNoResponse:
			recordProvider(obs.Host, org, ExceptionTypeProviderNoResponse, res.DatasetID,
				fmt.Sprintf("provider no_response: prior_reason=%s reprobe_status=%d reprobe_err=%s", obs.Reason, obs.ReprobeStatus, obs.ReprobeError),
				obs.ReprobeRaw, retryPolicy.MaxRetries)
		case res.ReprobeClass == ReprobeClassDNSError:
			recordProvider(obs.Host, org, ExceptionTypeProviderDNSError, res.DatasetID,
				fmt.Sprintf("provider dns_error: %s", obs.ReprobeError),
				obs.ReprobeRaw, 0)
		case res.ReprobeClass == ReprobeClassBusinessError:
			recordProvider(obs.Host, org, ExceptionTypeProviderBusinessError, res.DatasetID,
				fmt.Sprintf("provider business_error on HTTP %d", obs.ReprobeStatus),
				obs.ReprobeRaw, 0)
		case res.ReprobeClass == ReprobeClassRequestBuildDefect:
			pushExc(ExceptionQueueItem{
				ID:              "req_defect:" + res.DatasetID,
				ExceptionType:   ExceptionTypeRequestBuildDefect,
				Target:          res.DatasetID,
				Cause:           fmt.Sprintf("request parameter/400 defect: reprobe_status=%d", obs.ReprobeStatus),
				Input:           map[string]any{"dataset_id": res.DatasetID, "host": obs.Host, "reprobe_status": obs.ReprobeStatus},
				ReproduceCmd:    fmt.Sprintf("curl -sS https://status.statpan.com/datapan/v1/liveness/%s", strings.TrimPrefix(res.DatasetID, "data_go_kr:")),
				LastResponseRaw: obs.ReprobeRaw,
				RetryAttempts:   0,
				RetryIntervalMS: retryPolicy.RetryIntervalMS,
				Owner:           ExceptionQueueOwner,
			})
		case res.ReprobeClass == ReprobeClassEndpointHTMLRedirect:
			pushExc(ExceptionQueueItem{
				ID:              "html_redirect:" + res.DatasetID,
				ExceptionType:   ExceptionTypeEndpointHTMLRedirect,
				Target:          res.DatasetID,
				Cause:           "endpoint returned HTTP 200 HTML webpage instead of API payload",
				Input:           map[string]any{"dataset_id": res.DatasetID, "host": obs.Host, "reprobe_status": obs.ReprobeStatus},
				ReproduceCmd:    fmt.Sprintf("curl -sS https://status.statpan.com/datapan/v1/liveness/%s", strings.TrimPrefix(res.DatasetID, "data_go_kr:")),
				LastResponseRaw: obs.ReprobeRaw,
				RetryAttempts:   0,
				RetryIntervalMS: retryPolicy.RetryIntervalMS,
				Owner:           ExceptionQueueOwner,
			})
		case res.ReprobeClass == ReprobeClassSchemaMismatch:
			pushExc(ExceptionQueueItem{
				ID:              "schema:" + res.DatasetID,
				ExceptionType:   ExceptionTypeSchemaMismatch,
				Target:          res.DatasetID,
				Cause:           fmt.Sprintf("missing endpoint path: reprobe_status=%d", obs.ReprobeStatus),
				Input:           map[string]any{"dataset_id": res.DatasetID, "host": obs.Host, "reprobe_status": obs.ReprobeStatus},
				ReproduceCmd:    fmt.Sprintf("curl -sS https://status.statpan.com/datapan/v1/liveness/%s", strings.TrimPrefix(res.DatasetID, "data_go_kr:")),
				LastResponseRaw: obs.ReprobeRaw,
				RetryAttempts:   0,
				RetryIntervalMS: retryPolicy.RetryIntervalMS,
				Owner:           ExceptionQueueOwner,
			})
		case res.ReprobeClass == ReprobeClassProbeBlocked:
			pushExc(ExceptionQueueItem{
				ID:              "probe_blocked:" + res.DatasetID,
				ExceptionType:   ExceptionTypeProbeBlocked,
				Target:          res.DatasetID,
				Cause:           fmt.Sprintf("explicit WAF/access-denied block: reprobe_status=%d", obs.ReprobeStatus),
				Input:           map[string]any{"dataset_id": res.DatasetID, "host": obs.Host, "reprobe_status": obs.ReprobeStatus},
				ReproduceCmd:    fmt.Sprintf("curl -sS https://status.statpan.com/datapan/v1/liveness/%s", strings.TrimPrefix(res.DatasetID, "data_go_kr:")),
				LastResponseRaw: obs.ReprobeRaw,
				RetryAttempts:   0,
				RetryIntervalMS: retryPolicy.RetryIntervalMS,
				Owner:           ExceptionQueueOwner,
			})
		case res.ReprobeClass == ReprobeClassURLDefect:
			pushExc(ExceptionQueueItem{
				ID:              "url_defect:" + res.DatasetID,
				ExceptionType:   ExceptionTypeURLDefect,
				Target:          res.DatasetID,
				Cause:           fmt.Sprintf("invalid endpoint URL before request: %s", obs.ReprobeError),
				Input:           map[string]any{"dataset_id": res.DatasetID, "host": obs.Host},
				ReproduceCmd:    fmt.Sprintf("jq '.targets[] | select(.dataset_id==\"%s\")' config/liveness-targets.v1.json", strings.TrimPrefix(res.DatasetID, "data_go_kr:")),
				LastResponseRaw: obs.ReprobeRaw,
				RetryAttempts:   0,
				RetryIntervalMS: retryPolicy.RetryIntervalMS,
				Owner:           RegistryHandoffOwner,
			})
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
			ss.Judged++
		case SpecVerdictStalled:
			ss.Stalled++
			ss.Judged++
		default:
			ss.MissingValue++
		}
	}

	// Emit grouped provider incidents sorted by affected count descending.
	providerIncidents := make([]ProviderIncident, 0, len(providerGroups))
	for _, g := range providerGroups {
		providerIncidents = append(providerIncidents, ProviderIncident{
			Host:             g.host,
			Organization:     g.organization,
			ErrorType:        g.errorType,
			AffectedCount:    g.count,
			SampleDatasetIDs: g.datasetIDs,
		})
	}
	sort.Slice(providerIncidents, func(i, j int) bool {
		if providerIncidents[i].AffectedCount != providerIncidents[j].AffectedCount {
			return providerIncidents[i].AffectedCount > providerIncidents[j].AffectedCount
		}
		if providerIncidents[i].Host != providerIncidents[j].Host {
			return providerIncidents[i].Host < providerIncidents[j].Host
		}
		return providerIncidents[i].ErrorType < providerIncidents[j].ErrorType
	})
	for _, inc := range providerIncidents {
		g := providerGroups[providerGroupKey{host: inc.Host, errorType: inc.ErrorType}]
		pushExc(ExceptionQueueItem{
			ID:            fmt.Sprintf("%s:%s", inc.ErrorType, inc.Host),
			ExceptionType: inc.ErrorType,
			Target:        inc.Host,
			Cause:         fmt.Sprintf("%s (%s): %d datasets affected — %s", inc.Host, inc.Organization, inc.AffectedCount, g.lastCause),
			Input: map[string]any{
				"host":               inc.Host,
				"organization":       inc.Organization,
				"affected_count":     inc.AffectedCount,
				"sample_dataset_ids": inc.SampleDatasetIDs,
			},
			ReproduceCmd:    fmt.Sprintf("curl -sS https://status.statpan.com/datapan/v1/liveness/%s", strings.TrimPrefix(inc.SampleDatasetIDs[0], "data_go_kr:")),
			LastResponseRaw: g.lastRaw,
			RetryAttempts:   g.retryCount,
			RetryIntervalMS: retryPolicy.RetryIntervalMS,
			Owner:           ExceptionQueueOwner,
		})
	}

	sources := make([]SpecSweepSourceSummary, 0, len(sourceMap))
	failedSources := make([]string, 0)
	for _, ss := range sourceMap {
		ss.JudgedPct = roundPct2(ss.Judged, ss.Total)
		ss.Failed = ss.Total > 0 && ss.Judged == 0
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

	var comparison *SpecSweepBaselineComparison
	if baseline != nil {
		comparison = &SpecSweepBaselineComparison{
			BaselineGeneratedAt:     baseline.GeneratedAt,
			BaselineHealthy:         baseline.Healthy,
			CurrentHealthy:          verdicts.Healthy,
			HealthyDelta:            verdicts.Healthy - baseline.Healthy,
			BaselineStalled:         baseline.Stalled,
			CurrentStalled:          verdicts.Stalled,
			StalledDelta:            verdicts.Stalled - baseline.Stalled,
			BaselineDeclaredCadence: baseline.DeclaredCount,
			CurrentDeclaredCadence:  cadenceBreakdown.Declared,
		}
	}

	total := len(results)
	judged := verdicts.Healthy + verdicts.Stalled
	durMS := duration.Milliseconds()
	if durMS < 0 {
		durMS = 0
	}

	metrics := SpecSweepMetrics{
		JudgedRatePct:            roundPct2(judged, total),
		HealthyRatePct:           roundPct2(verdicts.Healthy, total),
		StalledRatePct:           roundPct2(verdicts.Stalled, total),
		MissingValueRatePct:      roundPct2(verdicts.MissingValue, total),
		LiveReprobeScopeCount:    reprobeSummary.Attempted,
		LiveReprobeScopePct:      roundPct2(reprobeSummary.Attempted, total),
		ActualAvailabilityPct:    nil,
		ActualAvailabilityStatus: ActualAvailabilityNotComputable,
		ActualAvailabilityReason: "authenticated end-to-end payload probes are not wired across full catalog",
	}

	excDoc := ExceptionQueueDocument{
		SchemaVersion: ExceptionQueueSchemaVersion,
		GeneratedAt:   nowStr,
		Owner:         ExceptionQueueOwner,
		RetryPolicy:   retryPolicy,
		Total:         len(excItems),
		ByType:        excByType,
		Items:         excItems,
	}

	prov := inventory.Provenance
	if strings.TrimSpace(prov.InventoryGeneratedAt) == "" {
		prov.InventoryGeneratedAt = strings.TrimSpace(inventory.GeneratedAt)
	}
	prov.SweptAt = nowStr

	return SpecSweepReport{
		Summary: SpecSweepDocument{
			SchemaVersion:        SpecSweepSchemaVersion,
			GeneratedAt:          nowStr,
			InventoryGeneratedAt: strings.TrimSpace(inventory.GeneratedAt),
			SourceRegistrySHA256: strings.TrimSpace(inventory.SourceRegistrySHA256),
			Provenance:           prov,
			TotalDatasets:        total,
			JudgedCount:          judged,
			JudgedPct:            roundPct2(judged, total),
			Metrics:              metrics,
			FallbackCadenceDays:  DefaultFallbackCadenceDays,
			RetryPolicy:          retryPolicy,
			VerdictCounts:        verdicts,
			StalledBasis:         stalledBasis,
			MissingValueCauses:   missingCauses,
			CadenceBreakdown:     cadenceBreakdown,
			DefectCounts:         allDefects,
			BySource:             sources,
			FailedSources:        failedSources,
			ProviderIncidents:    providerIncidents,
			ExceptionQueueSummary: ExceptionQueueSummary{
				Total:  len(excItems),
				Owner:  ExceptionQueueOwner,
				ByType: excByType,
			},
			ReprobeSummary:     reprobeSummary,
			CanarySummary:      canarySummary,
			LivenessSummary:    liveSummary,
			BaselineComparison: comparison,
			SweepDurationMS:    durMS,
			HTTPCallCount:      httpCalls,
			AutomationStatus:   automationStatus,
		},
		Entries:        results,
		ExceptionQueue: excDoc,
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
	nowStr := now.UTC().Format(time.RFC3339)
	return SpecSweepDocument{
		SchemaVersion:        SpecSweepSchemaVersion,
		GeneratedAt:          nowStr,
		InventoryGeneratedAt: "",
		SourceRegistrySHA256: "",
		Provenance:           SpecSweepProvenance{SweptAt: nowStr},
		TotalDatasets:        totalRegistered,
		JudgedCount:          0,
		JudgedPct:            0,
		Metrics: SpecSweepMetrics{
			MissingValueRatePct:      roundPct2(totalRegistered, totalRegistered),
			ActualAvailabilityPct:    nil,
			ActualAvailabilityStatus: ActualAvailabilityNotComputable,
			ActualAvailabilityReason: "sweep report not loaded",
		},
		FallbackCadenceDays: DefaultFallbackCadenceDays,
		RetryPolicy:         RetryPolicy{MaxRetries: 3, RetryIntervalMS: 1000},
		VerdictCounts:       SpecSweepVerdictCounts{MissingValue: totalRegistered},
		StalledBasis:        SpecSweepStalledBasis{},
		MissingValueCauses:  SpecSweepMissingCauses{SweepNotLoaded: totalRegistered},
		CadenceBreakdown:    SpecSweepCadenceBreakdown{None: totalRegistered},
		DefectCounts:        SpecSweepDefectCounts{NoSpec: totalRegistered},
		BySource:            []SpecSweepSourceSummary{},
		FailedSources:       []string{},
		ProviderIncidents:   []ProviderIncident{},
		ExceptionQueueSummary: ExceptionQueueSummary{
			Total: 0,
			Owner: ExceptionQueueOwner,
		},
		ReprobeSummary:     SpecSweepReprobeSummary{},
		CanarySummary:      SpecSweepCanarySummary{EscalateThreshold: DefaultCanaryEscalateThreshold},
		LivenessSummary:    SpecSweepLivenessSummary{},
		BaselineComparison: nil,
		SweepDurationMS:    0,
		HTTPCallCount:      0,
		AutomationStatus:   SpecAutomationUnavailable,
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
		cause := MissingCauseNoOperationSpec
		if entries == nil {
			cause = MissingCauseSweepNotLoaded
		}
		results = append(results, DatasetSweepResult{
			DatasetID:         id,
			Source:            "",
			Verdict:           SpecVerdictMissingValue,
			LabelKO:           verdictLabelKO(SpecVerdictMissingValue),
			FreshnessVerified: false,
			PrimaryReason:     cause,
			MissingCause:      &cause,
			ReprobeClass:      ReprobeClassNone,
			PrimaryDefect:     &noSpec,
			DefectCodes:       []string{SpecDefectNoSpec},
			CadenceSource:     CadenceSourceNone,
		})
	}
	return CoverageLookupDocument{
		SchemaVersion:    CoverageLookupSchemaVersion,
		GeneratedAt:      now.UTC().Format(time.RFC3339),
		SweepGeneratedAt: sweepGeneratedAt,
		Results:          results,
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

// SpecSweepGatePolicy defines the numeric pass/fail thresholds enforced by
// `health-spec-sweep -enforce-gate` and the scheduled CI workflow.
type SpecSweepGatePolicy struct {
	MinJudgedRatePct      float64 `json:"min_judged_rate_pct"`
	MaxHTTPRetryExhausted int     `json:"max_http_retry_exhausted"`
	MaxCanaryEscalated    int     `json:"max_canary_escalated"`
	MaxURLDefects         int     `json:"max_url_defects"`
	MaxProbeBlocked       int     `json:"max_probe_blocked"`
	MaxConnectionFailures int     `json:"max_connection_failures"`
}

// DefaultSpecSweepGatePolicy returns the default pass/fail gate thresholds.
func DefaultSpecSweepGatePolicy() SpecSweepGatePolicy {
	return SpecSweepGatePolicy{
		MinJudgedRatePct:      95.0,
		MaxHTTPRetryExhausted: 0,
		MaxCanaryEscalated:    0,
		MaxURLDefects:         0,
		MaxProbeBlocked:       0,
		MaxConnectionFailures: 50,
	}
}

// SpecSweepGateResult captures the deterministic pass/fail verdict of one sweep.
type SpecSweepGateResult struct {
	Passed       bool                `json:"passed"`
	GeneratedAt  string              `json:"generated_at"`
	FailedChecks []string            `json:"failed_checks"`
	Policy       SpecSweepGatePolicy `json:"policy"`
}

// EvaluateSpecSweepGate evaluates a completed SpecSweepDocument against numeric
// pass/fail thresholds. Any violation sets Passed=false and records the reason.
func EvaluateSpecSweepGate(doc SpecSweepDocument, policy SpecSweepGatePolicy) SpecSweepGateResult {
	failed := make([]string, 0)
	if doc.Metrics.JudgedRatePct < policy.MinJudgedRatePct {
		failed = append(failed, fmt.Sprintf("judged_rate_pct=%.2f < min=%.2f", doc.Metrics.JudgedRatePct, policy.MinJudgedRatePct))
	}
	if doc.ExceptionQueueSummary.ByType.HTTPRetryExhausted > policy.MaxHTTPRetryExhausted {
		failed = append(failed, fmt.Sprintf("http_retry_exhausted=%d > max=%d", doc.ExceptionQueueSummary.ByType.HTTPRetryExhausted, policy.MaxHTTPRetryExhausted))
	}
	if doc.CanarySummary.Escalated > policy.MaxCanaryEscalated {
		failed = append(failed, fmt.Sprintf("canary_escalated=%d > max=%d", doc.CanarySummary.Escalated, policy.MaxCanaryEscalated))
	}
	if doc.ReprobeSummary.URLDefect > policy.MaxURLDefects {
		failed = append(failed, fmt.Sprintf("url_defect_count=%d > max=%d", doc.ReprobeSummary.URLDefect, policy.MaxURLDefects))
	}
	if doc.ReprobeSummary.ProbeBlocked > policy.MaxProbeBlocked {
		failed = append(failed, fmt.Sprintf("probe_blocked=%d > max=%d", doc.ReprobeSummary.ProbeBlocked, policy.MaxProbeBlocked))
	}
	if doc.StalledBasis.ConnectionFailure > policy.MaxConnectionFailures {
		failed = append(failed, fmt.Sprintf("connection_failure=%d > max=%d", doc.StalledBasis.ConnectionFailure, policy.MaxConnectionFailures))
	}
	return SpecSweepGateResult{
		Passed:       len(failed) == 0,
		GeneratedAt:  doc.GeneratedAt,
		FailedChecks: failed,
		Policy:       policy,
	}
}
