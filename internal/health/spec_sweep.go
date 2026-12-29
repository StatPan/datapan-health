package health

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/StatPan/datapan-health/schemas"
)

const (
	SpecSweepSchemaVersion      = "datapan.health-spec-sweep.v1"
	CoverageLookupSchemaVersion = "datapan.health-coverage-lookup.v1"
	ExceptionQueueSchemaVersion = "datapan.health-exception-queue.v1"

	SpecVerdictHealthy               = "healthy"
	SpecVerdictStalled               = "stalled"
	SpecVerdictMissingValue          = "missing_value"
	SpecVerdictUnregisteredNotTarget = "unregistered_not_target"

	StalledBasisDeclaredCadence       = "declared_cadence"
	StalledBasisInferredCadence       = "inferred_cadence"
	StalledBasisFallback365d          = "fallback_365d"
	StalledBasisDegradedNotReprobe    = "degraded_not_reprobed"
	StalledBasisSpecBrokenUnconfirmed = "spec_broken_unconfirmed"
	StalledBasisConnectionFailure     = "connection_failure"
	StalledBasisSourceDeleted         = "source_deleted"
	StalledBasisSchemaMismatch        = "schema_mismatch"

	MissingCauseNoOperationSpec           = "no_operation_spec"
	MissingCauseSourceCandidateNoMetadata = "source_candidate_no_metadata"
	MissingCauseMissingUpdatedAt          = "missing_updated_at"
	MissingCauseSweepNotLoaded            = "sweep_not_loaded"
	MissingCauseNotInSweep                = "not_in_sweep"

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
	CadenceSourceInferred        = "inferred"
	CadenceSourceDefaultFallback = "default_fallback_365d"
	CadenceSourceNone            = "none"

	InputStatusComplete    = "complete"
	InputStatusPartial     = "partial"
	InputStatusUnavailable = "unavailable"

	InputReasonHTTP400Pagination       = "http_400_pagination"
	InputReasonFetchFailed             = "fetch_failed"
	InputReasonParseFailed             = "parse_failed"
	InputReasonIncompletePage          = "incomplete_pagination"
	InputReasonNoObservations          = "no_observations"
	InputReasonPageGeneratedAtMismatch = "page_generated_at_mismatch"

	DirectRecheckPerformed                   = "performed"
	DirectRecheckNotPerformed                = "not_performed"
	DirectRecheckReasonDisabled              = "disabled"
	DirectRecheckReasonNotRequested          = "not_requested"
	DirectRecheckReasonLivenessIncomplete    = "liveness_incomplete"
	DirectRecheckReasonSkippedWithoutAttempt = "skipped_without_attempt"
	DirectRecheckReasonNotRecorded           = "not_recorded"

	RedactedUpstreamPayloadPlaceholder = "[redacted upstream payload]"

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
	maxSpecSweepEntryLineBytes  = 512 * 1024
	maxExceptionRawBytes        = 4096
	coverageCacheControl        = "public, max-age=30, stale-if-error=60"
	maxSpecSweepSummaryAge      = 24 * time.Hour
	summaryStaleReason          = "summary_generated_at_older_than_24h"
	inputLivenessStaleReason    = "liveness_generated_at_older_than_24h"
	availabilityReasonProbes    = "authenticated end-to-end payload probes are not wired across full catalog"
	availabilityReasonNotLoaded = "sweep report not loaded"
	redactedReasonPlaceholder   = "redacted_reason"
	maxLookupCadenceHours       = 3660 * 24
)

var (
	coverageDatasetIDPattern = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)
	secretRedactPattern      = regexp.MustCompile(`(?i)(bearer\s+[A-Za-z0-9._~+/=-]+|servicekey=[^&\s"']+|api[_-]?key=[^&\s"']+|token=[^&\s"']+|secret=[^&\s"']+)`)
	queryValueRedactPattern  = regexp.MustCompile(`(?i)([?&][a-z0-9_.-]+=)[^&\s"'<>]+`)
	safeLookupSourcePattern  = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)
	safeHostPattern          = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?)*$`)
	safeOrganizationPattern  = regexp.MustCompile(`^[\p{L}\p{N} .,()·&-]{0,256}$`)
	httpStatusReasonPattern  = regexp.MustCompile(`^http_status_[0-9]{3}$`)
	sha256HexPattern         = regexp.MustCompile(`^[0-9a-f]{64}$`)
	commitHexPattern         = regexp.MustCompile(`^[0-9a-f]{40}(?:[0-9a-f]{24})?$`)
	safeInventoryPathPattern = regexp.MustCompile(`^[A-Za-z0-9._/-]{1,512}$`)
	inventoryBasePattern     = regexp.MustCompile(`(?i)^[a-z0-9._-]*inventory[a-z0-9._-]*\.json$`)
	knownSummarySourceIDs    = map[string]bool{
		"data_go_kr": true, "ecos": true, "kosis": true, "open_assembly": true,
		"seoul_open_data": true, "unknown": true,
	}
	knownInputReasons = map[string]bool{
		InputReasonHTTP400Pagination: true, InputReasonFetchFailed: true, InputReasonParseFailed: true,
		InputReasonIncompletePage: true, InputReasonNoObservations: true, InputReasonPageGeneratedAtMismatch: true,
	}
	knownProvisionalReasons = map[string]bool{
		"inferred_cadence_healthy": true, "inferred_cadence_stalled": true,
		"fallback_365d_healthy": true, "fallback_365d_stalled": true,
		"degraded_not_reprobed_stalled": true, "spec_broken_unconfirmed_stalled": true,
	}
	knownDirectRecheckReasons = map[string]bool{
		DirectRecheckReasonDisabled: true, DirectRecheckReasonNotRequested: true,
		DirectRecheckReasonLivenessIncomplete: true, DirectRecheckReasonSkippedWithoutAttempt: true,
		DirectRecheckReasonNotRecorded: true,
	}
	knownAvailabilityReasons = map[string]bool{
		availabilityReasonProbes: true, availabilityReasonNotLoaded: true,
	}
	validStalledBases = map[string]bool{
		StalledBasisDeclaredCadence: true, StalledBasisInferredCadence: true, StalledBasisFallback365d: true,
		StalledBasisDegradedNotReprobe: true, StalledBasisSpecBrokenUnconfirmed: true,
		StalledBasisConnectionFailure: true, StalledBasisSourceDeleted: true, StalledBasisSchemaMismatch: true,
	}
	validMissingCauses = map[string]bool{
		MissingCauseNoOperationSpec: true, MissingCauseSourceCandidateNoMetadata: true,
		MissingCauseMissingUpdatedAt: true, MissingCauseSweepNotLoaded: true,
		MissingCauseNotInSweep: true,
	}
	validDefectCodes = map[string]bool{
		SpecDefectSourceDeleted: true, SpecDefectNoSpec: true, SpecDefectMissingCadence: true,
		SpecDefectMissingUpdatedAt: true, SpecDefectMissingSchema: true, SpecDefectMissingKey: true,
		SpecDefectEndpointUnreachable: true, SpecDefectSchemaMismatch: true,
	}
	validReprobeClasses = map[string]bool{
		ReprobeClassNone: true, ReprobeClassKeyRequired: true, ReprobeClassRequestBuildDefect: true,
		ReprobeClassBusinessError: true, ReprobeClassEndpointHTMLRedirect: true, ReprobeClassSchemaMismatch: true,
		ReprobeClassProbeBlocked: true, ReprobeClassURLDefect: true, ReprobeClassDNSError: true, ReprobeClassNoResponse: true,
	}
	validCadenceSources = map[string]bool{
		CadenceSourceDeclared: true, CadenceSourceInferred: true, CadenceSourceDefaultFallback: true, CadenceSourceNone: true,
	}
	xmlResultCodePattern  = regexp.MustCompile(`(?i)<resultcode>\s*([^<\s]+)\s*</resultcode>`)
	jsonResultCodePattern = regexp.MustCompile(`(?i)"resultcode"\s*:\s*"?([^",\s}]+)"?`)
	defectPriorityOrder   = []string{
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
// CandidateSources are source profiles that are intentionally excluded from the
// sweep; legacy inventories may instead carry those profiles inside Entries.
type SpecSweepInventory struct {
	SchemaVersion        string              `json:"schema_version"`
	GeneratedAt          string              `json:"generated_at"`
	SourceRegistrySHA256 string              `json:"source_registry_sha256"`
	Provenance           SpecSweepProvenance `json:"provenance,omitempty"`
	Entries              []DatasetSpecInput  `json:"entries"`
	CandidateSources     []DatasetSpecInput  `json:"candidate_sources,omitempty"`
}

// DatasetSpecInput contains the spec fields for a single dataset.
type DatasetSpecInput struct {
	ID                string `json:"id"`
	Source            string `json:"source"`
	Organization      string `json:"organization"`
	UpdateCadence     string `json:"update_cadence"`
	CadenceIsInferred bool   `json:"cadence_is_inferred"`
	Status            string `json:"status"`
	SweepEligibility  string `json:"sweep_eligibility"`
	OperationsCount   int    `json:"operations_count"`
	LastUpdatedAt     string `json:"last_updated_at"`
	HealthProbed      bool   `json:"health_probed"`
}

// sweepEligibleEntries excludes legacy candidate source profiles that older
// inventories embedded in entries. Current inventories (which keep those
// profiles in candidate_sources and out of entries) are naturally unchanged,
// so filtering never subtracts the same profiles twice. Real deleted datasets
// keep their source_deleted verdict and are deliberately not excluded here.
func sweepEligibleEntries(entries []DatasetSpecInput) []DatasetSpecInput {
	eligible := make([]DatasetSpecInput, 0, len(entries))
	for _, entry := range entries {
		if entry.Status == "deleted" {
			eligible = append(eligible, entry)
			continue
		}
		if entry.Status == "candidate" || entry.SweepEligibility == "excluded_candidate" {
			continue
		}
		eligible = append(eligible, entry)
	}
	return eligible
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

// ValidLivenessStatus reports whether status is admitted by the pinned
// datapan.health-liveness-list.v1 entry status enum.
func ValidLivenessStatus(status string) bool {
	switch status {
	case LivenessStatusOperational, LivenessStatusSpecBroken, LivenessStatusDegraded, LivenessStatusPending:
		return true
	default:
		return false
	}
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
	ReprobeExecuted  bool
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
	JudgedRatePct             float64  `json:"judged_rate_pct"`
	HealthyRatePct            float64  `json:"healthy_rate_pct"`
	StalledRatePct            float64  `json:"stalled_rate_pct"`
	MissingValueRatePct       float64  `json:"missing_value_rate_pct"`
	ConfirmedJudgedCount      int      `json:"confirmed_judged_count"`
	ConfirmedJudgedRatePct    float64  `json:"confirmed_judged_rate_pct"`
	ProvisionalJudgedCount    int      `json:"provisional_judged_count"`
	ProvisionalJudgedRatePct  float64  `json:"provisional_judged_rate_pct"`
	ConfirmedHealthyCount     int      `json:"confirmed_healthy_count"`
	ConfirmedHealthyRatePct   float64  `json:"confirmed_healthy_rate_pct"`
	ConfirmedStalledCount     int      `json:"confirmed_stalled_count"`
	ConfirmedStalledRatePct   float64  `json:"confirmed_stalled_rate_pct"`
	ProvisionalHealthyCount   int      `json:"provisional_healthy_count"`
	ProvisionalHealthyRatePct float64  `json:"provisional_healthy_rate_pct"`
	ProvisionalStalledCount   int      `json:"provisional_stalled_count"`
	ProvisionalStalledRatePct float64  `json:"provisional_stalled_rate_pct"`
	LiveReprobeScopeCount     int      `json:"live_reprobe_scope_count"`
	LiveReprobeScopePct       float64  `json:"live_reprobe_scope_pct"`
	ActualAvailabilityPct     *float64 `json:"actual_availability_pct"`
	ActualAvailabilityStatus  string   `json:"actual_availability_status"`
	ActualAvailabilityReason  string   `json:"actual_availability_reason"`
}

// SpecSweepInputCompleteness records whether every requested live input was
// fetched completely so a partial sweep can never present itself as complete.
type SpecSweepInputCompleteness struct {
	Status                        string `json:"status"`
	LivenessRequested             bool   `json:"liveness_requested"`
	LivenessComplete              bool   `json:"liveness_complete"`
	LivenessPages                 int    `json:"liveness_pages"`
	LivenessReason                string `json:"liveness_reason"`
	LivenessGeneratedAtFirst      string `json:"liveness_generated_at_first"`
	LivenessGeneratedAtLast       string `json:"liveness_generated_at_last"`
	LivenessGeneratedAtConsistent bool   `json:"liveness_generated_at_consistent"`
	DependenciesRequested         bool   `json:"dependencies_requested"`
	DependenciesComplete          bool   `json:"dependencies_complete"`
	DependenciesReason            string `json:"dependencies_reason"`
}

// SpecSweepProvisionalBreakdown keeps provisional verdict counts and reasons
// separately named per basis so they are never reported as confirmed.
type SpecSweepProvisionalBreakdown struct {
	InferredCadenceHealthy       int      `json:"inferred_cadence_healthy"`
	InferredCadenceStalled       int      `json:"inferred_cadence_stalled"`
	Fallback365dHealthy          int      `json:"fallback_365d_healthy"`
	Fallback365dStalled          int      `json:"fallback_365d_stalled"`
	DegradedNotReprobedStalled   int      `json:"degraded_not_reprobed_stalled"`
	SpecBrokenUnconfirmedStalled int      `json:"spec_broken_unconfirmed_stalled"`
	Reasons                      []string `json:"reasons"`
}

// SpecSweepDirectRecheckSummary explicitly states whether direct payload
// rechecks ran and why not, separating metadata fallback from missing auth.
type SpecSweepDirectRecheckSummary struct {
	Performed                 bool   `json:"performed"`
	Status                    string `json:"status"`
	NoDirectRecheckReason     string `json:"no_direct_recheck_reason"`
	MetadataFallbackCount     int    `json:"metadata_fallback_count"`
	MissingAuthorizationCount int    `json:"missing_authorization_count"`
}

// SpecSweepInputs carries verified fetch-completeness facts from the CLI into
// the summary builder without changing the original RunSpecSweep signature.
type SpecSweepInputs struct {
	LivenessRequested             bool
	LivenessComplete              bool
	LivenessPages                 int
	LivenessReason                string
	LivenessGeneratedAtFirst      string
	LivenessGeneratedAtLast       string
	LivenessGeneratedAtConsistent *bool
	DependenciesRequested         bool
	DependenciesComplete          bool
	DependenciesReason            string
	ReprobeRequested              bool
	ReprobeDisabled               bool
}

// SpecSweepVerdictCounts aggregates mutually exclusive confirmed verdicts and
// separately named provisional verdicts. Unqualified healthy/stalled are
// confirmed-only; provisional outcomes remain explicit and never mixed in.
type SpecSweepVerdictCounts struct {
	Healthy               int `json:"healthy"`
	Stalled               int `json:"stalled"`
	MissingValue          int `json:"missing_value"`
	UnregisteredNotTarget int `json:"unregistered_not_target"`
	ProvisionalHealthy    int `json:"provisional_healthy"`
	ProvisionalStalled    int `json:"provisional_stalled"`
}

// SpecSweepStalledBasis breaks down confirmed stalled datasets by their exact
// basis. Provisional stalled basis counts live in provisional_breakdown.
type SpecSweepStalledBasis struct {
	DeclaredCadence       int `json:"declared_cadence"`
	InferredCadence       int `json:"inferred_cadence"`
	Fallback365d          int `json:"fallback_365d"`
	DegradedNotReprobed   int `json:"degraded_not_reprobed"`
	SpecBrokenUnconfirmed int `json:"spec_broken_unconfirmed"`
	ConnectionFailure     int `json:"connection_failure"`
	SourceDeleted         int `json:"source_deleted"`
	SchemaMismatch        int `json:"schema_mismatch"`
}

func (b *SpecSweepStalledBasis) add(basis string) {
	switch basis {
	case StalledBasisDeclaredCadence:
		b.DeclaredCadence++
	case StalledBasisInferredCadence:
		b.InferredCadence++
	case StalledBasisFallback365d:
		b.Fallback365d++
	case StalledBasisDegradedNotReprobe:
		b.DegradedNotReprobed++
	case StalledBasisSpecBrokenUnconfirmed:
		b.SpecBrokenUnconfirmed++
	case StalledBasisConnectionFailure:
		b.ConnectionFailure++
	case StalledBasisSourceDeleted:
		b.SourceDeleted++
	case StalledBasisSchemaMismatch:
		b.SchemaMismatch++
	}
}

func (b SpecSweepStalledBasis) total() int {
	return b.DeclaredCadence + b.InferredCadence + b.Fallback365d + b.DegradedNotReprobed + b.SpecBrokenUnconfirmed + b.ConnectionFailure + b.SourceDeleted + b.SchemaMismatch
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
	Inferred     int `json:"inferred"`
	Fallback365d int `json:"fallback_365d"`
	None         int `json:"none"`
}

func (c SpecSweepCadenceBreakdown) total() int {
	return c.Declared + c.Inferred + c.Fallback365d + c.None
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

// SpecSweepSourceSummary captures confirmed coverage/verdict distribution per
// source plus explicitly named provisional counts.
type SpecSweepSourceSummary struct {
	Source                string  `json:"source"`
	Total                 int     `json:"total"`
	Judged                int     `json:"judged"`
	Healthy               int     `json:"healthy"`
	Stalled               int     `json:"stalled"`
	MissingValue          int     `json:"missing_value"`
	UnregisteredNotTarget int     `json:"unregistered_not_target"`
	ProvisionalJudged     int     `json:"provisional_judged"`
	ProvisionalHealthy    int     `json:"provisional_healthy"`
	ProvisionalStalled    int     `json:"provisional_stalled"`
	JudgedPct             float64 `json:"judged_pct"`
	Failed                bool    `json:"failed"`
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
	Skipped              int `json:"skipped"`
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
	Joined        int  `json:"joined"`
	Expected      int  `json:"expected"`
	Unjoined      int  `json:"unjoined"`
	FetchComplete bool `json:"fetch_complete"`
	Operational   int  `json:"operational"`
	SpecBroken    int  `json:"spec_broken"`
	Degraded      int  `json:"degraded"`
	Pending       int  `json:"pending"`
	AuthGated     int  `json:"auth_gated"`
}

// livenessSummaryConsistencyFailures verifies the liveness summary's
// arithmetic without ever summing untrusted ints that could overflow into a
// false match. Both the raw sweep gate and the public serving boundary use
// this exact check so expected/total/unjoined and classified/auth-gated counts
// stay reconciled in every advertised summary.
func livenessSummaryConsistencyFailures(l SpecSweepLivenessSummary, totalDatasets int, requireObserved bool) []string {
	failed := make([]string, 0)
	counts := []struct {
		name  string
		value int
	}{
		{"liveness_summary.joined", l.Joined},
		{"liveness_summary.expected", l.Expected},
		{"liveness_summary.unjoined", l.Unjoined},
		{"liveness_summary.operational", l.Operational},
		{"liveness_summary.spec_broken", l.SpecBroken},
		{"liveness_summary.degraded", l.Degraded},
		{"liveness_summary.pending", l.Pending},
		{"liveness_summary.auth_gated", l.AuthGated},
	}
	for _, c := range counts {
		if c.value < 0 {
			failed = append(failed, fmt.Sprintf("%s=%d is negative", c.name, c.value))
		}
	}
	if len(failed) != 0 {
		return failed
	}
	if l.Expected != totalDatasets {
		failed = append(failed, fmt.Sprintf("liveness_expected=%d != total_datasets=%d", l.Expected, totalDatasets))
	}
	if l.Joined > l.Expected {
		failed = append(failed, fmt.Sprintf("liveness_joined=%d > expected=%d", l.Joined, l.Expected))
	} else if l.Unjoined != l.Expected-l.Joined {
		failed = append(failed, fmt.Sprintf("liveness_unjoined=%d != expected-joined=%d", l.Unjoined, l.Expected-l.Joined))
	}
	// Subtract nonnegative classes from the remaining budget so a corrupt
	// summary cannot wrap an integer sum back to the expected count.
	remaining := l.Joined
	for _, count := range []int{l.Operational, l.SpecBroken, l.Degraded} {
		remaining -= count
		if remaining < 0 {
			break
		}
	}
	if remaining != l.Pending {
		failed = append(failed, fmt.Sprintf("liveness_classified=%d+%d+%d+%d != joined=%d",
			l.Operational, l.SpecBroken, l.Degraded, l.Pending, l.Joined))
	} else if l.AuthGated > l.Joined-l.Pending {
		failed = append(failed, fmt.Sprintf("liveness_auth_gated=%d > nonpending=%d", l.AuthGated, l.Joined-l.Pending))
	}
	if requireObserved {
		if l.Joined == 0 {
			failed = append(failed, "liveness_joined=0")
		} else if l.Pending >= l.Joined {
			failed = append(failed, "liveness_observed=0")
		}
	}
	return failed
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
	Provisional         bool     `json:"provisional"`
	Confirmed           bool     `json:"confirmed"`
	EvidenceState       string   `json:"evidence_state"`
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
	// ReprobeAttempted records the executed HTTP probe attempt (never request
	// intent or preflight URL defects) so summary probe claims can be
	// reconciled against private entry evidence.
	ReprobeAttempted bool `json:"reprobe_attempted,omitempty"`
}

// SpecSweepDocument is the redacted public summary returned by
// `GET /datapan/v1/coverage` and emitted by `cmd/health-spec-sweep`.
type SpecSweepDocument struct {
	SchemaVersion             string                        `json:"schema_version"`
	GeneratedAt               string                        `json:"generated_at"`
	InventoryGeneratedAt      string                        `json:"inventory_generated_at"`
	SourceRegistrySHA256      string                        `json:"source_registry_sha256"`
	EntriesSHA256             string                        `json:"entries_sha256,omitempty"`
	Provenance                SpecSweepProvenance           `json:"provenance"`
	Stale                     bool                          `json:"stale,omitempty"`
	StaleReason               string                        `json:"stale_reason,omitempty"`
	InputCompleteness         *SpecSweepInputCompleteness   `json:"input_completeness,omitempty"`
	ProvisionalBreakdown      SpecSweepProvisionalBreakdown `json:"provisional_breakdown"`
	DirectRecheck             SpecSweepDirectRecheckSummary `json:"direct_recheck"`
	DashboardAggregate        *SpecSweepDashboardAggregate  `json:"dashboard_aggregate,omitempty"`
	TotalDatasets             int                           `json:"total_datasets"`
	UnregisteredNotTarget     int                           `json:"unregistered_not_target"`
	ProvisionalEstimate       int                           `json:"provisional_estimate"`
	DirectBlocked             int                           `json:"direct_blocked"`
	GateJudgedPopulation      int                           `json:"gate_judged_population"`
	GateConfirmedRatio        float64                       `json:"gate_confirmed_ratio"`
	FullCatalogConfirmedRatio float64                       `json:"full_catalog_confirmed_ratio"`
	JudgedCount               int                           `json:"judged_count"`
	JudgedPct                 float64                       `json:"judged_pct"`
	Metrics                   SpecSweepMetrics              `json:"metrics"`
	FallbackCadenceDays       int                           `json:"fallback_cadence_days"`
	RetryPolicy               RetryPolicy                   `json:"retry_policy"`
	VerdictCounts             SpecSweepVerdictCounts        `json:"verdict_counts"`
	StalledBasis              SpecSweepStalledBasis         `json:"stalled_basis"`
	MissingValueCauses        SpecSweepMissingCauses        `json:"missing_value_causes"`
	CadenceBreakdown          SpecSweepCadenceBreakdown     `json:"cadence_breakdown"`
	DefectCounts              SpecSweepDefectCounts         `json:"defect_counts"`
	BySource                  []SpecSweepSourceSummary      `json:"by_source"`
	FailedSources             []string                      `json:"failed_sources"`
	ProviderIncidents         []ProviderIncident            `json:"provider_incidents"`
	ExceptionQueueSummary     ExceptionQueueSummary         `json:"exception_queue_summary"`
	ReprobeSummary            SpecSweepReprobeSummary       `json:"reprobe_summary"`
	CanarySummary             SpecSweepCanarySummary        `json:"canary_summary"`
	LivenessSummary           SpecSweepLivenessSummary      `json:"liveness_summary"`
	BaselineComparison        *SpecSweepBaselineComparison  `json:"baseline_comparison"`
	SweepDurationMS           int64                         `json:"sweep_duration_ms"`
	HTTPCallCount             int                           `json:"http_call_count"`
	AutomationStatus          string                        `json:"automation_status"`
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
	SweepStale       bool                 `json:"sweep_stale,omitempty"`
	SweepStaleReason string               `json:"sweep_stale_reason,omitempty"`
	Results          []DatasetSweepResult `json:"results"`
}

// ExpectedDependencyOperationIDs returns the reviewed canonical dependency
// operation identities from the Health compatibility bindings. The dependency
// observation schema owns cardinality; this set makes an otherwise-valid but
// truncated or substituted operation list fail closed.
func ExpectedDependencyOperationIDs() []string {
	ids := make([]string, 0, len(expectedDiagnosticServiceBindings))
	for id := range expectedDiagnosticServiceBindings {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return ids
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
	scrubbed = queryValueRedactPattern.ReplaceAllString(scrubbed, "${1}[REDACTED]")
	if len(scrubbed) > maxExceptionRawBytes {
		return scrubbed[:maxExceptionRawBytes] + "...[truncated]"
	}
	return scrubbed
}

func redactArtifactString(s string) string {
	return RedactExceptionRaw(s)
}

func redactArtifactAny(v any) any {
	switch typed := v.(type) {
	case string:
		return redactArtifactString(typed)
	case []string:
		out := make([]string, len(typed))
		for i, item := range typed {
			out[i] = redactArtifactString(item)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(typed))
		for k, item := range typed {
			out[k] = redactArtifactAny(item)
		}
		return out
	default:
		return v
	}
}

// ParseUpdateCadenceWithSource distinguishes a declared cadence from an
// explicitly inferred cadence so inferred values are never labeled declared.
func ParseUpdateCadenceWithSource(raw string) (time.Duration, string, bool) {
	trimmed := strings.TrimSpace(raw)
	lower := strings.ToLower(trimmed)
	inferred := strings.HasPrefix(lower, "추정:")
	dur, ok := ParseUpdateCadence(raw)
	if !ok {
		return 0, CadenceSourceNone, false
	}
	if inferred {
		return dur, CadenceSourceInferred, true
	}
	return dur, CadenceSourceDeclared, true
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

// Date-only updates are parsed as end-of-day UTC. Accept today's date,
// but never apply timestamp clock skew to a later calendar day.
func updatedAtWithinFutureBound(raw string, parsed, now time.Time) bool {
	if len(strings.TrimSpace(raw)) == len(time.DateOnly) {
		return parsed.Before(now.UTC().Truncate(24 * time.Hour).Add(24 * time.Hour))
	}
	return !parsed.After(now.UTC().Add(5 * time.Minute))
}

func isAuthGateReason(reason string) bool {
	switch strings.ToUpper(strings.TrimSpace(reason)) {
	case "AUTH_GATE_OK", "HTTP_401_AUTH", "HTTP_403_AUTH":
		return true
	default:
		return false
	}
}

func evidenceStateFor(verdict string, provisional bool) string {
	if verdict == SpecVerdictUnregisteredNotTarget {
		return SpecVerdictUnregisteredNotTarget
	}
	if verdict == SpecVerdictMissingValue {
		return "missing_value"
	}
	if provisional {
		return "provisional"
	}
	return "confirmed"
}

func verdictLabelKO(verdict string) string {
	switch verdict {
	case SpecVerdictHealthy:
		return "정상"
	case SpecVerdictStalled:
		return "정체"
	case SpecVerdictUnregisteredNotTarget:
		return "미등록/비대상"
	default:
		return "값 없음"
	}
}

func isFiniteFloat(v float64) bool {
	return !math.IsNaN(v) && !math.IsInf(v, 0)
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

// specSweepSourceFailed reports whether a source produced no judgeable
// outcome. A source containing only unregistered_not_target rows is excluded
// from the judgeable population and is not a failed source; partial liveness
// input still fails closed.
func specSweepSourceFailed(ss SpecSweepSourceSummary, livenessIncomplete bool) bool {
	if ss.Total <= 0 {
		return false
	}
	if livenessIncomplete {
		return true
	}
	if ss.UnregisteredNotTarget == ss.Total {
		return false
	}
	return ss.Judged == 0 && ss.ProvisionalJudged == 0
}

// reprobeExecutionObserved reports whether this observation issued an actual
// HTTP re-probe attempt (the same condition used for summary classification).
func reprobeExecutionObserved(obs DatasetLiveObservation) bool {
	return obs.ReprobeAttempted && obs.ReprobeExecuted && obs.ReprobeClass != ReprobeClassURLDefect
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

	// Only a reprobe whose HTTP call actually executed can provide direct
	// evidence of connection failure or schema mismatch. A preflight URL
	// defect is still reported (and queued) as url_defect, but it must never
	// be promoted to confirmed connection/schema evidence.
	reprobeClass := ReprobeClassNone
	if obs.ReprobeExecuted && obs.ReprobeClass != "" {
		reprobeClass = obs.ReprobeClass
	}
	reportedReprobeClass := reprobeClass
	if reportedReprobeClass == ReprobeClassNone && obs.ReprobeAttempted && obs.ReprobeClass == ReprobeClassURLDefect {
		reportedReprobeClass = ReprobeClassURLDefect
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

	cadence, parsedCadenceSource, cadenceOK := ParseUpdateCadenceWithSource(entry.UpdateCadence)
	if cadenceOK && entry.CadenceIsInferred {
		parsedCadenceSource = CadenceSourceInferred
	}
	if !cadenceOK {
		addDefect(SpecDefectMissingCadence)
	}

	updatedAt, updatedOK := parseDatasetUpdatedAt(entry.LastUpdatedAt)
	if updatedOK && !updatedAtWithinFutureBound(entry.LastUpdatedAt, updatedAt, now) {
		updatedOK = false
	}
	if !updatedOK {
		addDefect(SpecDefectMissingUpdatedAt)
	}

	if hasEnrich && !enrich.HasResponseSchema {
		addDefect(SpecDefectMissingSchema)
	}

	obsAuthReason := strings.ToUpper(strings.TrimSpace(obs.Reason))
	executedLiveness := obs.Present && ValidLivenessStatus(obs.Status) && obs.Status != LivenessStatusPending
	if (enrich.AuthKnown && enrich.AuthRequired) || (executedLiveness && (obsAuthReason == "HTTP_401_AUTH" || obsAuthReason == "HTTP_403_AUTH")) || reprobeClass == ReprobeClassKeyRequired {
		addDefect(SpecDefectMissingKey)
	}

	isConnectionFail := reprobeClass == ReprobeClassNoResponse || reprobeClass == ReprobeClassDNSError || reprobeClass == ReprobeClassURLDefect
	unreprobedDegraded := obs.Present && obs.Status == LivenessStatusDegraded && !obs.ReprobeExecuted
	directSchemaMismatch := reprobeClass == ReprobeClassSchemaMismatch
	unconfirmedSpecBroken := obs.Present && obs.Status == LivenessStatusSpecBroken && !directSchemaMismatch
	isSchemaMismatch := directSchemaMismatch

	if isConnectionFail {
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
	if updatedOK {
		if trimmed := strings.TrimSpace(entry.LastUpdatedAt); trimmed != "" {
			lastUpdatedPtr = &trimmed
		}
	}

	cadenceSource := CadenceSourceNone
	var cadenceHours *float64
	var stallHours *float64
	var missingCause *string
	var stalledBasis *string
	verdict := SpecVerdictMissingValue
	provisional := false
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
	case defectSet[SpecDefectNoSpec]:
		c := MissingCauseNoOperationSpec
		missingCause = &c
		verdict = SpecVerdictUnregisteredNotTarget
		reason = MissingCauseNoOperationSpec
	case !updatedOK:
		c := MissingCauseMissingUpdatedAt
		missingCause = &c
		verdict = SpecVerdictMissingValue
		reason = c
	case isConnectionFail:
		verdict = SpecVerdictStalled
		reason = reprobeClass
		setBasis(StalledBasisConnectionFailure)
	case unreprobedDegraded:
		verdict = SpecVerdictStalled
		provisional = true
		reason = StalledBasisDegradedNotReprobe
		setBasis(StalledBasisDegradedNotReprobe)
	case unconfirmedSpecBroken:
		verdict = SpecVerdictStalled
		provisional = true
		reason = StalledBasisSpecBrokenUnconfirmed
		setBasis(StalledBasisSpecBrokenUnconfirmed)
	case isSchemaMismatch:
		verdict = SpecVerdictStalled
		reason = SpecDefectSchemaMismatch
		setBasis(StalledBasisSchemaMismatch)
	default:
		var threshold time.Duration
		var basis string
		if cadenceOK {
			cadenceSource = parsedCadenceSource
			if cadenceSource == CadenceSourceInferred {
				basis = StalledBasisInferredCadence
			} else {
				basis = StalledBasisDeclaredCadence
			}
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
		provisional = cadenceSource != CadenceSourceDeclared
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

	// Unqualified summary counts and rates are confirmed-only. Provisional
	// outcomes are reported separately in verdict_counts.provisional_*,
	// provisional_breakdown, and metrics.provisional_* fields.
	return DatasetSweepResult{
		DatasetID:           strings.TrimSpace(entry.ID),
		Source:              strings.TrimSpace(entry.Source),
		Verdict:             verdict,
		LabelKO:             verdictLabelKO(verdict),
		FreshnessVerified:   verdict == SpecVerdictHealthy && !provisional && cadenceSource == CadenceSourceDeclared,
		Provisional:         provisional,
		Confirmed:           (verdict == SpecVerdictHealthy || verdict == SpecVerdictStalled) && !provisional,
		EvidenceState:       evidenceStateFor(verdict, provisional),
		PrimaryReason:       reason,
		StalledBasis:        stalledBasis,
		MissingCause:        missingCause,
		ReprobeClass:        reportedReprobeClass,
		PrimaryDefect:       primaryDefect,
		DefectCodes:         defects,
		CadenceSource:       cadenceSource,
		CadenceHours:        cadenceHours,
		StallThresholdHours: stallHours,
		LastUpdatedAt:       lastUpdatedPtr,
		ReprobeAttempted:    reprobeExecutionObserved(obs),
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
	inputs := SpecSweepInputs{
		LivenessRequested:     len(liveness) > 0,
		LivenessComplete:      true,
		DependenciesRequested: canarySummary.Total > 0 || len(canaryDetails) > 0,
		DependenciesComplete:  true,
	}
	return RunSpecSweepWithInputs(inventory, enrichment, liveness, canarySummary, canaryDetails,
		canaryEscalateThreshold, transportExceptions, retryPolicy, baseline, now, duration, httpCalls, automationStatus, inputs)
}

// RunSpecSweepWithInputs is RunSpecSweep plus explicit live-input completeness
// so HTTP failures or partial pagination fail closed instead of looking full.
func RunSpecSweepWithInputs(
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
	inputs SpecSweepInputs,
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

	entries := sweepEligibleEntries(inventory.Entries)
	results := make([]DatasetSweepResult, 0, len(entries))
	var verdicts SpecSweepVerdictCounts
	var stalledBasis SpecSweepStalledBasis
	var missingCauses SpecSweepMissingCauses
	var cadenceBreakdown SpecSweepCadenceBreakdown
	var allDefects SpecSweepDefectCounts
	var liveSummary SpecSweepLivenessSummary
	invalidLivenessStatus := false
	var reprobeSummary SpecSweepReprobeSummary
	confirmedJudged := 0
	provisionalJudged := 0
	confirmedHealthy := 0
	confirmedStalled := 0
	provisionalHealthy := 0
	provisionalStalled := 0
	unregisteredNotTarget := 0
	var provisionalBreakdown SpecSweepProvisionalBreakdown
	provisionalReasonSet := map[string]bool{}

	excItems := make([]ExceptionQueueItem, 0, len(transportExceptions)+len(canaryDetails)+64)
	var excByType ExceptionQueueByType
	pushExc := func(item ExceptionQueueItem) {
		if item.Owner == "" {
			item.Owner = ExceptionQueueOwner
		}
		if item.CreatedAt == "" {
			item.CreatedAt = nowStr
		}
		item.Target = redactArtifactString(item.Target)
		item.Cause = redactArtifactString(item.Cause)
		item.ReproduceCmd = redactArtifactString(item.ReproduceCmd)
		if strings.TrimSpace(item.LastResponseRaw) != "" {
			item.LastResponseRaw = RedactedUpstreamPayloadPlaceholder
		}
		if item.Input != nil {
			if redacted, ok := redactArtifactAny(item.Input).(map[string]any); ok {
				item.Input = redacted
			}
		}
		excByType.add(item.ExceptionType)
		excItems = append(excItems, item)
	}

	for _, te := range transportExceptions {
		// Caller-supplied transport exceptions are untrusted at the artifact
		// boundary; keep only the bounded classification, never raw errors.
		te.Cause = "transport exception: " + te.ExceptionType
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
	for _, entry := range entries {
		enrich, hasEnrich := enrichment[entry.ID]
		obs := liveness[entry.ID]
		if !obs.Present && strings.HasPrefix(entry.ID, "data_go_kr:") {
			obs = liveness[strings.TrimPrefix(entry.ID, "data_go_kr:")]
		}
		if obs.Present {
			if !ValidLivenessStatus(obs.Status) {
				invalidLivenessStatus = true
			} else {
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
				if obs.Status != LivenessStatusPending && isAuthGateReason(obs.Reason) {
					liveSummary.AuthGated++
				}
			}
		}
		if obs.ReprobeAttempted {
			if obs.ReprobeClass == ReprobeClassURLDefect {
				reprobeSummary.URLDefect++
			}
			// A preflight failure never issued client.Do and therefore is not
			// an actual reprobe attempt.
			if reprobeExecutionObserved(obs) {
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
				case ReprobeClassDNSError:
					reprobeSummary.DNSError++
				case ReprobeClassNoResponse:
					reprobeSummary.NoResponse++
				}
			}
		} else if obs.Present && obs.Status == LivenessStatusDegraded {
			reprobeSummary.Skipped++
		}

		res := EvaluateDatasetSpec(entry, enrich, hasEnrich, obs, now)
		results = append(results, res)

		switch res.Verdict {
		case SpecVerdictHealthy:
			if res.Provisional {
				verdicts.ProvisionalHealthy++
				provisionalHealthy++
				provisionalJudged++
				switch res.CadenceSource {
				case CadenceSourceInferred:
					provisionalBreakdown.InferredCadenceHealthy++
					provisionalReasonSet["inferred_cadence_healthy"] = true
				case CadenceSourceDefaultFallback:
					provisionalBreakdown.Fallback365dHealthy++
					provisionalReasonSet["fallback_365d_healthy"] = true
				}
			} else {
				verdicts.Healthy++
				confirmedHealthy++
				confirmedJudged++
			}
		case SpecVerdictStalled:
			if res.Provisional {
				verdicts.ProvisionalStalled++
				provisionalStalled++
				provisionalJudged++
				basis := ""
				if res.StalledBasis != nil {
					basis = *res.StalledBasis
				}
				switch basis {
				case StalledBasisInferredCadence:
					provisionalBreakdown.InferredCadenceStalled++
					provisionalReasonSet["inferred_cadence_stalled"] = true
				case StalledBasisFallback365d:
					provisionalBreakdown.Fallback365dStalled++
					provisionalReasonSet["fallback_365d_stalled"] = true
				case StalledBasisDegradedNotReprobe:
					provisionalBreakdown.DegradedNotReprobedStalled++
					provisionalReasonSet["degraded_not_reprobed_stalled"] = true
				case StalledBasisSpecBrokenUnconfirmed:
					provisionalBreakdown.SpecBrokenUnconfirmedStalled++
					provisionalReasonSet["spec_broken_unconfirmed_stalled"] = true
				}
			} else {
				verdicts.Stalled++
				confirmedStalled++
				confirmedJudged++
				if res.StalledBasis != nil {
					stalledBasis.add(*res.StalledBasis)
				}
			}
		case SpecVerdictUnregisteredNotTarget:
			verdicts.UnregisteredNotTarget++
			unregisteredNotTarget++
			missingCauses.NoOperationSpec++
		default:
			verdicts.MissingValue++
			if res.MissingCause != nil {
				missingCauses.add(*res.MissingCause)
			}
		}
		switch res.CadenceSource {
		case CadenceSourceDeclared:
			cadenceBreakdown.Declared++
		case CadenceSourceInferred:
			cadenceBreakdown.Inferred++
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
		safeUpdatedAt := "invalid"
		if parsedUpdatedAt, ok := parseDatasetUpdatedAt(entry.LastUpdatedAt); ok &&
			updatedAtWithinFutureBound(entry.LastUpdatedAt, parsedUpdatedAt, now) {
			safeUpdatedAt = strings.TrimSpace(entry.LastUpdatedAt)
		}

		switch {
		case res.PrimaryReason == SpecDefectSourceDeleted:
			pushExc(ExceptionQueueItem{
				ID:              "registry:deleted:" + res.DatasetID,
				ExceptionType:   ExceptionTypeRegistryHandoff,
				Target:          res.DatasetID,
				Cause:           "source_deleted (handed off to datapan-registry)",
				Input:           map[string]any{"dataset_id": res.DatasetID, "source": res.Source, "last_updated_at": safeUpdatedAt},
				ReproduceCmd:    fmt.Sprintf("jq '.entries[] | select(.id==\"%s\")' /tmp/health-coverage-inventory-20261223.json", res.DatasetID),
				LastResponseRaw: fmt.Sprintf("status=%s operations_count=%d last_updated_at=%s", entry.Status, entry.OperationsCount, safeUpdatedAt),
				RetryAttempts:   0,
				RetryIntervalMS: retryPolicy.RetryIntervalMS,
				Owner:           RegistryHandoffOwner,
			})
		case res.Verdict == SpecVerdictUnregisteredNotTarget && res.LastUpdatedAt == nil:
			pushExc(ExceptionQueueItem{
				ID:              "registry:candidate:" + res.DatasetID,
				ExceptionType:   ExceptionTypeRegistryHandoff,
				Target:          res.DatasetID,
				Cause:           "unregistered_not_target without metadata (handed off to datapan-registry)",
				Input:           map[string]any{"dataset_id": res.DatasetID, "source": res.Source, "status": entry.Status},
				ReproduceCmd:    fmt.Sprintf("jq '.entries[] | select(.id==\"%s\")' /tmp/health-coverage-inventory-20261223.json", res.DatasetID),
				LastResponseRaw: fmt.Sprintf("status=%s operations_count=%d last_updated_at=%s", entry.Status, entry.OperationsCount, safeUpdatedAt),
				RetryAttempts:   0,
				RetryIntervalMS: retryPolicy.RetryIntervalMS,
				Owner:           RegistryHandoffOwner,
			})
		case res.ReprobeClass == ReprobeClassNoResponse:
			recordProvider(obs.Host, org, ExceptionTypeProviderNoResponse, res.DatasetID,
				fmt.Sprintf("provider no_response: prior_reason=%s reprobe_status=%d", obs.Reason, obs.ReprobeStatus),
				obs.ReprobeRaw, retryPolicy.MaxRetries)
		case res.ReprobeClass == ReprobeClassDNSError:
			recordProvider(obs.Host, org, ExceptionTypeProviderDNSError, res.DatasetID,
				"provider dns_error",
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
				Cause:           "invalid endpoint URL before request",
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
			if res.Provisional {
				ss.ProvisionalHealthy++
				ss.ProvisionalJudged++
			} else {
				ss.Healthy++
				ss.Judged++
			}
		case SpecVerdictStalled:
			if res.Provisional {
				ss.ProvisionalStalled++
				ss.ProvisionalJudged++
			} else {
				ss.Stalled++
				ss.Judged++
			}
		case SpecVerdictUnregisteredNotTarget:
			ss.UnregisteredNotTarget++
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

	total := len(results)
	livenessComplete := inputs.LivenessComplete
	livenessReason := strings.TrimSpace(inputs.LivenessReason)
	generatedAtFirst := strings.TrimSpace(inputs.LivenessGeneratedAtFirst)
	generatedAtLast := strings.TrimSpace(inputs.LivenessGeneratedAtLast)
	generatedAtConsistent := true
	if inputs.LivenessGeneratedAtConsistent != nil {
		generatedAtConsistent = *inputs.LivenessGeneratedAtConsistent
	} else if generatedAtFirst != "" && generatedAtLast != "" && generatedAtFirst != generatedAtLast {
		generatedAtConsistent = false
	}
	if inputs.LivenessRequested && livenessComplete && invalidLivenessStatus {
		livenessComplete = false
		livenessReason = InputReasonParseFailed
	}
	if inputs.LivenessRequested && livenessComplete && total > 0 && liveSummary.Joined <= liveSummary.Pending {
		livenessComplete = false
		livenessReason = InputReasonNoObservations
	}
	if inputs.LivenessRequested && livenessComplete && !generatedAtConsistent {
		livenessComplete = false
		livenessReason = InputReasonPageGeneratedAtMismatch
	}
	dependenciesComplete := inputs.DependenciesComplete
	dependenciesReason := strings.TrimSpace(inputs.DependenciesReason)
	if inputs.DependenciesRequested && dependenciesComplete && canarySummary.Total == 0 {
		dependenciesComplete = false
		dependenciesReason = InputReasonNoObservations
	}
	inputStatus := InputStatusComplete
	if (inputs.LivenessRequested && !livenessComplete) || (inputs.DependenciesRequested && !dependenciesComplete) {
		inputStatus = InputStatusPartial
	}
	liveSummary.Expected = total
	liveSummary.Unjoined = total - liveSummary.Joined
	if liveSummary.Unjoined < 0 {
		liveSummary.Unjoined = 0
	}
	liveSummary.FetchComplete = inputs.LivenessRequested && livenessComplete

	sources := make([]SpecSweepSourceSummary, 0, len(sourceMap))
	failedSources := make([]string, 0)
	livenessIncomplete := inputs.LivenessRequested && !livenessComplete
	for _, ss := range sourceMap {
		ss.JudgedPct = roundPct2(ss.Judged, ss.Total)
		ss.Failed = specSweepSourceFailed(*ss, livenessIncomplete)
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

	judged := verdicts.Healthy + verdicts.Stalled
	provisionalEstimate := provisionalBreakdown.InferredCadenceHealthy + provisionalBreakdown.InferredCadenceStalled +
		provisionalBreakdown.Fallback365dHealthy + provisionalBreakdown.Fallback365dStalled
	directBlocked := provisionalBreakdown.DegradedNotReprobedStalled + provisionalBreakdown.SpecBrokenUnconfirmedStalled
	gateJudgedPopulation := total - unregisteredNotTarget - provisionalEstimate
	gateConfirmedRatio := 0.0
	fullCatalogConfirmedRatio := 0.0
	if gateJudgedPopulation > 0 {
		gateConfirmedRatio = roundPct2(judged, gateJudgedPopulation)
	}
	if total > 0 {
		fullCatalogConfirmedRatio = roundPct2(judged, total)
	}
	durMS := duration.Milliseconds()
	if durMS < 0 {
		durMS = 0
	}
	provisionalBreakdown.Reasons = make([]string, 0, len(provisionalReasonSet))
	for reason := range provisionalReasonSet {
		provisionalBreakdown.Reasons = append(provisionalBreakdown.Reasons, reason)
	}
	sort.Strings(provisionalBreakdown.Reasons)

	directPerformed := reprobeSummary.Attempted > 0
	directStatus := DirectRecheckNotPerformed
	directReason := ""
	if directPerformed {
		directStatus = DirectRecheckPerformed
	} else {
		switch {
		case inputs.ReprobeDisabled:
			directReason = DirectRecheckReasonDisabled
		case !inputs.ReprobeRequested:
			directReason = DirectRecheckReasonNotRequested
		case inputs.LivenessRequested && !livenessComplete:
			directReason = DirectRecheckReasonLivenessIncomplete
		case reprobeSummary.Skipped > 0:
			directReason = DirectRecheckReasonSkippedWithoutAttempt
		default:
			directReason = DirectRecheckReasonNotRecorded
		}
	}
	directRecheck := SpecSweepDirectRecheckSummary{
		Performed:                 directPerformed,
		Status:                    directStatus,
		NoDirectRecheckReason:     directReason,
		MetadataFallbackCount:     cadenceBreakdown.Fallback365d,
		MissingAuthorizationCount: reprobeSummary.KeyRequired,
	}

	metrics := SpecSweepMetrics{
		JudgedRatePct:             roundPct2(judged, total),
		HealthyRatePct:            roundPct2(verdicts.Healthy, total),
		StalledRatePct:            roundPct2(verdicts.Stalled, total),
		MissingValueRatePct:       roundPct2(verdicts.MissingValue, total),
		ConfirmedJudgedCount:      confirmedJudged,
		ConfirmedJudgedRatePct:    roundPct2(confirmedJudged, total),
		ProvisionalJudgedCount:    provisionalJudged,
		ProvisionalJudgedRatePct:  roundPct2(provisionalJudged, total),
		ConfirmedHealthyCount:     confirmedHealthy,
		ConfirmedHealthyRatePct:   roundPct2(confirmedHealthy, total),
		ConfirmedStalledCount:     confirmedStalled,
		ConfirmedStalledRatePct:   roundPct2(confirmedStalled, total),
		ProvisionalHealthyCount:   provisionalHealthy,
		ProvisionalHealthyRatePct: roundPct2(provisionalHealthy, total),
		ProvisionalStalledCount:   provisionalStalled,
		ProvisionalStalledRatePct: roundPct2(provisionalStalled, total),
		LiveReprobeScopeCount:     reprobeSummary.Attempted,
		LiveReprobeScopePct:       roundPct2(reprobeSummary.Attempted, total),
		ActualAvailabilityPct:     nil,
		ActualAvailabilityStatus:  ActualAvailabilityNotComputable,
		ActualAvailabilityReason:  availabilityReasonProbes,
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

	report := SpecSweepReport{
		Summary: SpecSweepDocument{
			SchemaVersion:        SpecSweepSchemaVersion,
			GeneratedAt:          nowStr,
			InventoryGeneratedAt: strings.TrimSpace(inventory.GeneratedAt),
			SourceRegistrySHA256: strings.TrimSpace(inventory.SourceRegistrySHA256),
			Provenance:           prov,
			InputCompleteness: &SpecSweepInputCompleteness{
				Status:                        inputStatus,
				LivenessRequested:             inputs.LivenessRequested,
				LivenessComplete:              livenessComplete,
				LivenessPages:                 inputs.LivenessPages,
				LivenessReason:                livenessReason,
				LivenessGeneratedAtFirst:      generatedAtFirst,
				LivenessGeneratedAtLast:       generatedAtLast,
				LivenessGeneratedAtConsistent: generatedAtConsistent,
				DependenciesRequested:         inputs.DependenciesRequested,
				DependenciesComplete:          dependenciesComplete,
				DependenciesReason:            dependenciesReason,
			},
			ProvisionalBreakdown:      provisionalBreakdown,
			DirectRecheck:             directRecheck,
			TotalDatasets:             total,
			UnregisteredNotTarget:     unregisteredNotTarget,
			ProvisionalEstimate:       provisionalEstimate,
			DirectBlocked:             directBlocked,
			GateJudgedPopulation:      gateJudgedPopulation,
			GateConfirmedRatio:        gateConfirmedRatio,
			FullCatalogConfirmedRatio: fullCatalogConfirmedRatio,
			JudgedCount:               judged,
			JudgedPct:                 roundPct2(judged, total),
			Metrics:                   metrics,
			FallbackCadenceDays:       DefaultFallbackCadenceDays,
			RetryPolicy:               retryPolicy,
			VerdictCounts:             verdicts,
			StalledBasis:              stalledBasis,
			MissingValueCauses:        missingCauses,
			CadenceBreakdown:          cadenceBreakdown,
			DefectCounts:              allDefects,
			BySource:                  sources,
			FailedSources:             failedSources,
			ProviderIncidents:         providerIncidents,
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
	// Bind the exact private NDJSON bytes written for this generation to the
	// summary so delivery candidates can reject foreign entry snapshots.
	if entriesSHA, digestErr := SpecSweepEntriesSHA256(results); digestErr == nil {
		report.Summary.EntriesSHA256 = entriesSHA
	}
	// Derive the dashboard aggregate at generation time from the exact same
	// in-memory entries so serving never rescans per-dataset NDJSON. If the
	// evidence cannot be classified consistently, leave it absent (fail closed).
	if aggregate, aggErr := BuildSpecSweepDashboardAggregate(report.Summary, results); aggErr == nil {
		report.Summary.DashboardAggregate = &aggregate
	}
	return report
}

// SpecSweepSource provides read-only access to the latest full-catalog spec
// sweep summary and optional per-dataset lookup table.
type SpecSweepSource interface {
	Summary(ctx context.Context) (SpecSweepDocument, error)
	Lookup(ctx context.Context, datasetIDs []string, now time.Time) (CoverageLookupDocument, error)
}

// specSweepFileVersion identifies one complete file snapshot. It is a cache
// key and never a substitute for re-reading and hashing the current bytes:
// same-mtime and same-size rewrites must invalidate or fail closed.
type specSweepFileVersion struct {
	size            int64
	modTimeUnixNano int64
	inode           uint64
	device          uint64
	sha256          string
}

func specSweepFileVersionFor(info os.FileInfo, size int64, digest string) specSweepFileVersion {
	version := specSweepFileVersion{
		size:            size,
		modTimeUnixNano: info.ModTime().UnixNano(),
		sha256:          digest,
	}
	if stat, ok := info.Sys().(*syscall.Stat_t); ok {
		version.inode = uint64(stat.Ino)
		version.device = uint64(stat.Dev)
	}
	return version
}

func sameSpecSweepFileStat(before, after os.FileInfo) bool {
	return os.SameFile(before, after) &&
		before.Size() == after.Size() &&
		before.ModTime().Equal(after.ModTime())
}

func specSweepSHA256Hex(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// FileSpecSweepSource loads the redacted summary JSON (and optional NDJSON
// entries file) produced by `cmd/health-spec-sweep`. Every load re-hashes the
// current file bytes; parsed results are cached by content digest plus file
// size/inode/device/mtime, and paired summary/entries must match entries_sha256.
type FileSpecSweepSource struct {
	summaryPath string
	entriesPath string

	mu             sync.Mutex
	summaryVersion specSweepFileVersion
	cachedSummary  SpecSweepDocument
	hasSummary     bool
	entriesVersion specSweepFileVersion
	cachedEntries  map[string]DatasetSweepResult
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
		InputCompleteness: &SpecSweepInputCompleteness{
			Status: InputStatusUnavailable,
		},
		ProvisionalBreakdown: SpecSweepProvisionalBreakdown{Reasons: []string{}},
		DirectRecheck: SpecSweepDirectRecheckSummary{
			Performed:             false,
			Status:                DirectRecheckNotPerformed,
			NoDirectRecheckReason: DirectRecheckReasonNotRecorded,
		},
		TotalDatasets:             totalRegistered,
		UnregisteredNotTarget:     0,
		ProvisionalEstimate:       0,
		DirectBlocked:             0,
		GateJudgedPopulation:      totalRegistered,
		GateConfirmedRatio:        0,
		FullCatalogConfirmedRatio: 0,
		JudgedCount:               0,
		JudgedPct:                 0,
		Metrics: SpecSweepMetrics{
			MissingValueRatePct:      roundPct2(totalRegistered, totalRegistered),
			ActualAvailabilityPct:    nil,
			ActualAvailabilityStatus: ActualAvailabilityNotComputable,
			ActualAvailabilityReason: availabilityReasonNotLoaded,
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
		LivenessSummary:    SpecSweepLivenessSummary{Expected: totalRegistered, Unjoined: totalRegistered},
		BaselineComparison: nil,
		SweepDurationMS:    0,
		HTTPCallCount:      0,
		AutomationStatus:   SpecAutomationUnavailable,
	}
}

func sanitizeServedInventoryPath(raw string) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || !safeInventoryPathPattern.MatchString(trimmed) || strings.Contains(trimmed, "..") {
		return ""
	}
	base := trimmed
	if idx := strings.LastIndex(base, "/"); idx >= 0 {
		base = base[idx+1:]
	}
	if !inventoryBasePattern.MatchString(base) {
		return ""
	}
	return trimmed
}

func sanitizeServedTimestamp(raw string, now time.Time) string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || len(trimmed) > 64 {
		return ""
	}
	parsed, ok := parseDatasetUpdatedAt(trimmed)
	if !ok {
		return ""
	}
	if !updatedAtWithinFutureBound(trimmed, parsed, now) {
		return ""
	}
	return trimmed
}

func sanitizeServedHex(raw string, pattern *regexp.Regexp) string {
	trimmed := strings.TrimSpace(raw)
	if !pattern.MatchString(trimmed) {
		return ""
	}
	return trimmed
}

func sanitizeServedSourceName(raw string) string {
	trimmed := strings.TrimSpace(redactArtifactString(raw))
	if knownSummarySourceIDs[trimmed] {
		return trimmed
	}
	return "unknown"
}

func sanitizeServedInputReason(raw string) string {
	trimmed := strings.TrimSpace(redactArtifactString(raw))
	if knownInputReasons[trimmed] || httpStatusReasonPattern.MatchString(trimmed) {
		return trimmed
	}
	return ""
}

func sanitizeServedAvailabilityReason(raw string) string {
	trimmed := strings.TrimSpace(redactArtifactString(raw))
	if knownAvailabilityReasons[trimmed] {
		return trimmed
	}
	return redactedReasonPlaceholder
}

func sanitizeServedHost(raw string) string {
	trimmed := strings.ToLower(strings.TrimSpace(redactArtifactString(raw)))
	if safeHostPattern.MatchString(trimmed) {
		return trimmed
	}
	return "unknown-host"
}

func sanitizeServedOrganization(raw string) string {
	trimmed := strings.TrimSpace(redactArtifactString(raw))
	if safeOrganizationPattern.MatchString(trimmed) {
		return trimmed
	}
	return ""
}

func sanitizeServedSampleDatasetIDs(rawIDs []string) []string {
	out := make([]string, 0, len(rawIDs))
	seen := map[string]bool{}
	for _, raw := range rawIDs {
		id := strings.TrimSpace(redactArtifactString(raw))
		if id == "" || len(id) > 128 || strings.TrimSpace(id) != id {
			continue
		}
		prefix, _, hasPrefix := strings.Cut(id, ":")
		if !hasPrefix || !knownSummarySourceIDs[prefix] || !coverageDatasetIDPattern.MatchString(id) {
			continue
		}
		if seen[id] {
			continue
		}
		seen[id] = true
		out = append(out, id)
		if len(out) >= 20 {
			break
		}
	}
	return out
}

// normalizeServedSummary validates the untrusted summary file at the public
// serving boundary: reject future/invalid sweep clocks, remove non-contract
// provenance text, flag stale snapshots, and never advertise a stale snapshot
// as complete.
func normalizeServedSummary(doc *SpecSweepDocument, now time.Time) error {
	if doc == nil {
		return errors.New("spec sweep summary is empty")
	}
	// Remember whether the original aggregate evidence was valid before any
	// serving normalization can repair malformed provenance or stale markers.
	rawDashboardValid := false
	if doc.DashboardAggregate != nil {
		rawDashboardValid = ValidateSpecSweepDeliveryEvidence(*doc, now) == nil
	}
	nowUTC := now.UTC()
	generatedAt, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(doc.GeneratedAt))
	if err != nil || generatedAt.IsZero() {
		return errors.New("spec sweep generated_at is invalid")
	}
	if generatedAt.After(nowUTC.Add(5 * time.Minute)) {
		return errors.New("spec sweep generated_at is in the future")
	}
	doc.SourceRegistrySHA256 = sanitizeServedHex(doc.SourceRegistrySHA256, sha256HexPattern)
	doc.EntriesSHA256 = sanitizeServedHex(doc.EntriesSHA256, sha256HexPattern)
	doc.InventoryGeneratedAt = sanitizeServedTimestamp(doc.InventoryGeneratedAt, now)
	doc.Provenance.InventoryCommitSHA = sanitizeServedHex(doc.Provenance.InventoryCommitSHA, commitHexPattern)
	doc.Provenance.InventoryGeneratedAt = sanitizeServedTimestamp(doc.Provenance.InventoryGeneratedAt, now)
	doc.Provenance.InventoryFilePath = sanitizeServedInventoryPath(doc.Provenance.InventoryFilePath)
	doc.Provenance.InventoryFileSHA256 = sanitizeServedHex(doc.Provenance.InventoryFileSHA256, sha256HexPattern)
	if sweptAt := strings.TrimSpace(doc.Provenance.SweptAt); sweptAt != "" {
		parsed, parseErr := time.Parse(time.RFC3339Nano, sweptAt)
		if parseErr != nil || parsed.IsZero() || parsed.After(nowUTC.Add(5*time.Minute)) {
			return errors.New("spec sweep provenance swept_at is invalid")
		}
		if parsed.Before(generatedAt) {
			doc.Provenance.SweptAt = doc.GeneratedAt
		} else {
			doc.Provenance.SweptAt = sweptAt
		}
	}
	if doc.BaselineComparison != nil {
		doc.BaselineComparison.BaselineGeneratedAt = sanitizeServedTimestamp(doc.BaselineComparison.BaselineGeneratedAt, now)
	}
	for i := range doc.BySource {
		doc.BySource[i].Source = sanitizeServedSourceName(doc.BySource[i].Source)
	}
	failedSources := make([]string, 0, len(doc.FailedSources))
	failedSeen := map[string]bool{}
	for _, raw := range doc.FailedSources {
		source := sanitizeServedSourceName(raw)
		if !failedSeen[source] {
			failedSeen[source] = true
			failedSources = append(failedSources, source)
		}
	}
	doc.FailedSources = failedSources
	for i := range doc.ProviderIncidents {
		inc := &doc.ProviderIncidents[i]
		inc.Host = sanitizeServedHost(inc.Host)
		inc.Organization = sanitizeServedOrganization(inc.Organization)
		inc.SampleDatasetIDs = sanitizeServedSampleDatasetIDs(inc.SampleDatasetIDs)
	}
	doc.Metrics.ActualAvailabilityReason = sanitizeServedAvailabilityReason(doc.Metrics.ActualAvailabilityReason)
	provisionalReasons := make([]string, 0, len(doc.ProvisionalBreakdown.Reasons))
	provisionalSeen := map[string]bool{}
	for _, raw := range doc.ProvisionalBreakdown.Reasons {
		reason := strings.TrimSpace(redactArtifactString(raw))
		if knownProvisionalReasons[reason] && !provisionalSeen[reason] {
			provisionalSeen[reason] = true
			provisionalReasons = append(provisionalReasons, reason)
		}
	}
	sort.Strings(provisionalReasons)
	doc.ProvisionalBreakdown.Reasons = provisionalReasons
	if doc.DirectRecheck.Performed {
		doc.DirectRecheck.NoDirectRecheckReason = ""
	} else if !knownDirectRecheckReasons[strings.TrimSpace(redactArtifactString(doc.DirectRecheck.NoDirectRecheckReason))] {
		doc.DirectRecheck.NoDirectRecheckReason = DirectRecheckReasonNotRecorded
	}
	livenessInputStale := false
	livenessProblems := livenessSummaryConsistencyFailures(doc.LivenessSummary, doc.TotalDatasets,
		doc.InputCompleteness != nil && doc.InputCompleteness.LivenessRequested)
	if len(livenessProblems) > 0 {
		doc.LivenessSummary.FetchComplete = false
	}
	if doc.InputCompleteness != nil {
		ic := doc.InputCompleteness
		ic.LivenessReason = sanitizeServedInputReason(ic.LivenessReason)
		ic.DependenciesReason = sanitizeServedInputReason(ic.DependenciesReason)
		if len(livenessProblems) > 0 {
			ic.LivenessComplete = false
			if ic.LivenessRequested && ic.LivenessReason == "" {
				if doc.LivenessSummary.Joined == 0 || doc.LivenessSummary.Joined <= doc.LivenessSummary.Pending {
					ic.LivenessReason = InputReasonNoObservations
				} else {
					ic.LivenessReason = InputReasonParseFailed
				}
			}
			if ic.Status == InputStatusComplete {
				ic.Status = InputStatusPartial
			}
		}
		if ic.DependenciesRequested && ic.DependenciesComplete && doc.CanarySummary.Total == 0 {
			ic.DependenciesComplete = false
			if ic.DependenciesReason == "" {
				ic.DependenciesReason = InputReasonNoObservations
			}
		}
		// Page generation requires an instant, unlike date-only dataset updates.
		// Accept the same bounded source clock skew as the CLI input gate, while
		// still requiring equal first/last page times and rejecting stale pages.
		pageTime := func(raw string) string {
			value := strings.TrimSpace(raw)
			parsed, err := time.Parse(time.RFC3339Nano, value)
			if err != nil || parsed.IsZero() || parsed.After(nowUTC.Add(5*time.Minute)) {
				return ""
			}
			return value
		}
		ic.LivenessGeneratedAtFirst = pageTime(ic.LivenessGeneratedAtFirst)
		ic.LivenessGeneratedAtLast = pageTime(ic.LivenessGeneratedAtLast)
		// Equal endpoints cannot override a mismatch observed on an intermediate page.
		if ic.LivenessRequested {
			if ic.LivenessGeneratedAtFirst == "" || ic.LivenessGeneratedAtFirst != ic.LivenessGeneratedAtLast {
				ic.LivenessGeneratedAtConsistent = false
			}
			if !ic.LivenessGeneratedAtConsistent || ic.LivenessPages < 1 || !doc.LivenessSummary.FetchComplete {
				ic.LivenessComplete = false
			}
			for _, raw := range []string{ic.LivenessGeneratedAtFirst, ic.LivenessGeneratedAtLast} {
				if raw == "" {
					continue
				}
				if parsed, parseErr := time.Parse(time.RFC3339Nano, raw); parseErr == nil &&
					!parsed.IsZero() && nowUTC.Sub(parsed) > maxSpecSweepSummaryAge {
					livenessInputStale = true
				}
			}
		}
		doc.LivenessSummary.FetchComplete = ic.LivenessRequested && ic.LivenessComplete
		if ic.Status == InputStatusComplete && ((ic.LivenessRequested && !ic.LivenessComplete) || (ic.DependenciesRequested && !ic.DependenciesComplete)) {
			ic.Status = InputStatusPartial
		}
	}
	staleReason := ""
	if nowUTC.Sub(generatedAt) > maxSpecSweepSummaryAge {
		staleReason = summaryStaleReason
	} else if livenessInputStale {
		staleReason = inputLivenessStaleReason
	}
	doc.Stale = staleReason != ""
	doc.StaleReason = staleReason
	if doc.Stale && doc.InputCompleteness != nil && doc.InputCompleteness.Status == InputStatusComplete {
		doc.InputCompleteness.Status = InputStatusPartial
	}
	if doc.DashboardAggregate != nil {
		if !rawDashboardValid {
			doc.DashboardAggregate = nil
		} else if err := ValidateSpecSweepDeliveryEvidence(*doc, now); err != nil {
			doc.DashboardAggregate = nil
		}
	}
	return nil
}

func cloneSpecSweepDocument(in SpecSweepDocument) SpecSweepDocument {
	out := in
	if in.InputCompleteness != nil {
		ic := *in.InputCompleteness
		out.InputCompleteness = &ic
	}
	if in.BaselineComparison != nil {
		bc := *in.BaselineComparison
		out.BaselineComparison = &bc
	}
	out.DashboardAggregate = cloneSpecSweepDashboardAggregate(in.DashboardAggregate)
	if in.ProvisionalBreakdown.Reasons != nil {
		out.ProvisionalBreakdown.Reasons = append([]string{}, in.ProvisionalBreakdown.Reasons...)
	}
	if in.BySource != nil {
		out.BySource = append([]SpecSweepSourceSummary{}, in.BySource...)
	}
	if in.FailedSources != nil {
		out.FailedSources = append([]string{}, in.FailedSources...)
	}
	if in.ProviderIncidents != nil {
		incidents := make([]ProviderIncident, len(in.ProviderIncidents))
		for i, inc := range in.ProviderIncidents {
			incidents[i] = inc
			if inc.SampleDatasetIDs != nil {
				incidents[i].SampleDatasetIDs = append([]string{}, inc.SampleDatasetIDs...)
			}
		}
		out.ProviderIncidents = incidents
	}
	return out
}

func readSpecSweepSummarySnapshot(path string) ([]byte, specSweepFileVersion, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, specSweepFileVersion{}, err
	}
	defer f.Close()
	before, err := f.Stat()
	if err != nil {
		return nil, specSweepFileVersion{}, err
	}
	if before.Size() > maxSpecSweepStateFileBytes {
		return nil, specSweepFileVersion{}, errors.New("spec sweep summary exceeds maximum size")
	}
	data, err := io.ReadAll(io.LimitReader(f, maxSpecSweepStateFileBytes+1))
	if err != nil {
		return nil, specSweepFileVersion{}, err
	}
	if int64(len(data)) > maxSpecSweepStateFileBytes {
		return nil, specSweepFileVersion{}, errors.New("spec sweep summary exceeds maximum size")
	}
	after, err := f.Stat()
	if err != nil {
		return nil, specSweepFileVersion{}, err
	}
	if !sameSpecSweepFileStat(before, after) || after.Size() != int64(len(data)) {
		return nil, specSweepFileVersion{}, errors.New("spec sweep summary changed while reading")
	}
	return data, specSweepFileVersionFor(after, int64(len(data)), specSweepSHA256Hex(data)), nil
}

func hashSpecSweepEntriesSnapshot(path string) (specSweepFileVersion, error) {
	f, err := os.Open(path)
	if err != nil {
		return specSweepFileVersion{}, err
	}
	defer f.Close()
	before, err := f.Stat()
	if err != nil {
		return specSweepFileVersion{}, err
	}
	if before.Size() > maxSpecSweepEntriesFileSize {
		return specSweepFileVersion{}, errors.New("spec sweep entries exceeds maximum size")
	}
	hasher := sha256.New()
	written, err := io.CopyBuffer(hasher, io.LimitReader(f, maxSpecSweepEntriesFileSize+1), make([]byte, 32*1024))
	if err != nil {
		return specSweepFileVersion{}, err
	}
	if written > maxSpecSweepEntriesFileSize {
		return specSweepFileVersion{}, errors.New("spec sweep entries exceeds maximum size")
	}
	after, err := f.Stat()
	if err != nil {
		return specSweepFileVersion{}, err
	}
	if !sameSpecSweepFileStat(before, after) || after.Size() != written {
		return specSweepFileVersion{}, errors.New("spec sweep entries changed while reading")
	}
	return specSweepFileVersionFor(after, written, hex.EncodeToString(hasher.Sum(nil))), nil
}

func parseSpecSweepEntriesSnapshot(path string) (map[string]DatasetSweepResult, specSweepFileVersion, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, specSweepFileVersion{}, err
	}
	defer f.Close()
	before, err := f.Stat()
	if err != nil {
		return nil, specSweepFileVersion{}, err
	}
	if before.Size() > maxSpecSweepEntriesFileSize {
		return nil, specSweepFileVersion{}, errors.New("spec sweep entries exceeds maximum size")
	}
	hasher := sha256.New()
	reader := bufio.NewReaderSize(io.TeeReader(f, hasher), 64*1024)
	table := make(map[string]DatasetSweepResult, 13000)
	seen := make(map[string]struct{}, 13000)
	var total int64
	lineNumber := 0
	for {
		rawLine, readErr := reader.ReadBytes('\n')
		if len(rawLine) > 0 {
			total += int64(len(rawLine))
			if total > maxSpecSweepEntriesFileSize {
				return nil, specSweepFileVersion{}, errors.New("spec sweep entries exceeds maximum size")
			}
			lineNumber++
			if len(rawLine) > maxSpecSweepEntryLineBytes {
				return nil, specSweepFileVersion{}, fmt.Errorf("spec sweep entries line %d exceeds maximum line size", lineNumber)
			}
			if rawLine[len(rawLine)-1] != '\n' {
				if readErr == io.EOF || readErr == nil {
					return nil, specSweepFileVersion{}, fmt.Errorf("spec sweep entries line %d is truncated", lineNumber)
				}
				return nil, specSweepFileVersion{}, fmt.Errorf("spec sweep entries line %d read: %w", lineNumber, readErr)
			}
			line := rawLine[:len(rawLine)-1]
			if len(strings.TrimSpace(string(line))) == 0 {
				return nil, specSweepFileVersion{}, fmt.Errorf("spec sweep entries line %d is blank", lineNumber)
			}
			var item DatasetSweepResult
			if unmarshalErr := json.Unmarshal(line, &item); unmarshalErr != nil {
				return nil, specSweepFileVersion{}, fmt.Errorf("spec sweep entries line %d is malformed: %w", lineNumber, unmarshalErr)
			}
			key := redactArtifactString(strings.TrimSpace(item.DatasetID))
			if key == "" {
				return nil, specSweepFileVersion{}, fmt.Errorf("spec sweep entries line %d has empty dataset_id", lineNumber)
			}
			if _, duplicated := seen[key]; duplicated {
				return nil, specSweepFileVersion{}, fmt.Errorf("spec sweep entries line %d duplicates dataset_id", lineNumber)
			}
			seen[key] = struct{}{}
			// Keep raw rows cached; summary-relative normalization runs per request
			// so cached evidence cannot outlive its timestamp or cadence window.
			item.DatasetID = key
			table[key] = item
			if strings.HasPrefix(key, "data_go_kr:") {
				table[strings.TrimPrefix(key, "data_go_kr:")] = item
			}
		}
		if readErr == io.EOF {
			break
		}
		if readErr != nil {
			return nil, specSweepFileVersion{}, fmt.Errorf("spec sweep entries read: %w", readErr)
		}
	}
	after, err := f.Stat()
	if err != nil {
		return nil, specSweepFileVersion{}, err
	}
	if !sameSpecSweepFileStat(before, after) || after.Size() != total {
		return nil, specSweepFileVersion{}, errors.New("spec sweep entries changed while reading")
	}
	version := specSweepFileVersionFor(after, total, hex.EncodeToString(hasher.Sum(nil)))
	return table, version, nil
}

func (s *FileSpecSweepSource) loadSummaryRaw() (SpecSweepDocument, error) {
	if s == nil || s.summaryPath == "" {
		return SpecSweepDocument{}, errors.New("spec sweep summary path not configured")
	}
	data, version, err := readSpecSweepSummarySnapshot(s.summaryPath)
	if err != nil {
		return SpecSweepDocument{}, err
	}
	s.mu.Lock()
	if s.hasSummary && s.summaryVersion == version {
		// Re-normalize a clone on every load: freshness and stale state move
		// with the request clock even while the file itself is unchanged.
		cached := cloneSpecSweepDocument(s.cachedSummary)
		s.mu.Unlock()
		return cached, nil
	}
	s.mu.Unlock()
	if validateErr := schemas.ValidateHealthSpecSweepV1(data); validateErr != nil {
		return SpecSweepDocument{}, validateErr
	}
	var raw SpecSweepDocument
	if unmarshalErr := json.Unmarshal(data, &raw); unmarshalErr != nil {
		return SpecSweepDocument{}, unmarshalErr
	}
	s.mu.Lock()
	s.cachedSummary = cloneSpecSweepDocument(raw)
	s.summaryVersion = version
	s.hasSummary = true
	s.mu.Unlock()
	return raw, nil
}

func (s *FileSpecSweepSource) loadSummaryPairAt(now time.Time) (SpecSweepDocument, map[string]DatasetSweepResult, error) {
	doc, err := s.loadSummaryRaw()
	if err != nil {
		return SpecSweepDocument{}, nil, err
	}
	if err := normalizeServedSummary(&doc, now); err != nil {
		return SpecSweepDocument{}, nil, err
	}
	if doc.ProvisionalBreakdown.Reasons == nil {
		doc.ProvisionalBreakdown.Reasons = []string{}
	}
	if doc.DirectRecheck.Status == "" {
		doc.DirectRecheck.Status = DirectRecheckNotPerformed
		doc.DirectRecheck.NoDirectRecheckReason = DirectRecheckReasonNotRecorded
	}
	var entries map[string]DatasetSweepResult
	if s.entriesPath != "" {
		expectedSHA := strings.TrimSpace(doc.EntriesSHA256)
		if !sha256HexPattern.MatchString(expectedSHA) {
			return SpecSweepDocument{}, nil, errors.New("spec sweep summary entries_sha256 is missing or invalid")
		}
		entries, err = s.loadEntries(expectedSHA)
		if err != nil {
			return SpecSweepDocument{}, nil, err
		}
	}
	return doc, entries, nil
}

func (s *FileSpecSweepSource) loadSummaryAt(now time.Time) (SpecSweepDocument, error) {
	doc, _, err := s.loadSummaryPairAt(now)
	return doc, err
}

func (s *FileSpecSweepSource) loadEntries(expectedSHA string) (map[string]DatasetSweepResult, error) {
	if s == nil || s.entriesPath == "" {
		return nil, nil
	}
	snapshot, err := hashSpecSweepEntriesSnapshot(s.entriesPath)
	if err != nil {
		return nil, err
	}
	expectedSHA = strings.TrimSpace(expectedSHA)
	if expectedSHA != "" {
		if !sha256HexPattern.MatchString(expectedSHA) {
			return nil, errors.New("spec sweep entries_sha256 is invalid")
		}
		if snapshot.sha256 != expectedSHA {
			return nil, errors.New("spec sweep entries digest does not match summary")
		}
	}
	s.mu.Lock()
	if s.cachedEntries != nil && s.entriesVersion == snapshot {
		cached := s.cachedEntries
		s.mu.Unlock()
		return cached, nil
	}
	s.mu.Unlock()
	parsed, parsedVersion, err := parseSpecSweepEntriesSnapshot(s.entriesPath)
	if err != nil {
		return nil, err
	}
	if expectedSHA != "" && parsedVersion.sha256 != expectedSHA {
		return nil, errors.New("spec sweep entries digest does not match summary")
	}
	s.mu.Lock()
	s.cachedEntries = parsed
	s.entriesVersion = parsedVersion
	s.mu.Unlock()
	return parsed, nil
}

func (s *FileSpecSweepSource) loadSummary() (SpecSweepDocument, error) {
	return s.loadSummaryAt(time.Now().UTC())
}

func (s *FileSpecSweepSource) Summary(ctx context.Context) (SpecSweepDocument, error) {
	_ = ctx
	return s.loadSummary()
}

func redactStringPtr(value *string) *string {
	if value == nil {
		return nil
	}
	redacted := redactArtifactString(*value)
	return &redacted
}

func isKnownLookupPrimaryReason(reason string) bool {
	switch reason {
	case SpecDefectSourceDeleted, SpecDefectNoSpec, SpecDefectMissingCadence, SpecDefectMissingUpdatedAt,
		SpecDefectMissingSchema, SpecDefectMissingKey, SpecDefectEndpointUnreachable, SpecDefectSchemaMismatch,
		MissingCauseNoOperationSpec, MissingCauseSourceCandidateNoMetadata, MissingCauseSweepNotLoaded, MissingCauseNotInSweep,
		StalledBasisDegradedNotReprobe, StalledBasisSpecBrokenUnconfirmed,
		"stalled_beyond_threshold", "fresh_within_threshold",
		ReprobeClassKeyRequired, ReprobeClassRequestBuildDefect, ReprobeClassBusinessError,
		ReprobeClassEndpointHTMLRedirect, ReprobeClassProbeBlocked, ReprobeClassURLDefect,
		ReprobeClassDNSError, ReprobeClassNoResponse:
		return true
	}
	for _, suffix := range []string{"_stalled_beyond_threshold", "_fresh_within_threshold"} {
		if strings.HasSuffix(reason, suffix) {
			prefix := strings.TrimSuffix(reason, suffix)
			switch prefix {
			case ReprobeClassKeyRequired, ReprobeClassRequestBuildDefect, ReprobeClassBusinessError,
				ReprobeClassEndpointHTMLRedirect, ReprobeClassSchemaMismatch, ReprobeClassProbeBlocked,
				ReprobeClassDNSError, ReprobeClassNoResponse:
				return true
			}
		}
	}
	return false
}

func sanitizeLookupPrimaryReason(reason string) string {
	if isKnownLookupPrimaryReason(reason) {
		return reason
	}
	return redactedReasonPlaceholder
}

func sanitizeLookupEnumPtr(value *string, allowed map[string]bool) *string {
	if value == nil {
		return nil
	}
	cleaned := strings.TrimSpace(redactArtifactString(*value))
	if !allowed[cleaned] {
		return nil
	}
	return &cleaned
}

func validLookupUpdatedAt(raw string, now time.Time) (string, bool) {
	trimmed := strings.TrimSpace(redactArtifactString(raw))
	if trimmed == "" || len(trimmed) > 64 {
		return "", false
	}
	parsed, ok := parseDatasetUpdatedAt(trimmed)
	if !ok {
		return "", false
	}
	if !updatedAtWithinFutureBound(trimmed, parsed, now) {
		return "", false
	}
	return trimmed, true
}

func lookupStallThreshold(item DatasetSweepResult) (time.Duration, bool) {
	thresholds := make([]float64, 0, 2)
	if item.CadenceHours != nil && isFiniteFloat(*item.CadenceHours) &&
		*item.CadenceHours > 0 && *item.CadenceHours <= maxLookupCadenceHours {
		thresholds = append(thresholds, *item.CadenceHours*2)
	}
	if item.StallThresholdHours != nil && isFiniteFloat(*item.StallThresholdHours) &&
		*item.StallThresholdHours > 0 && *item.StallThresholdHours <= 2*maxLookupCadenceHours {
		thresholds = append(thresholds, *item.StallThresholdHours)
	}
	if len(thresholds) == 0 {
		return 0, false
	}
	// Use the most conservative stated threshold so a tampered value cannot
	// inflate the freshness window.
	hours := thresholds[0]
	for _, value := range thresholds[1:] {
		if value < hours {
			hours = value
		}
	}
	return time.Duration(hours * float64(time.Hour)), true
}

func cloneDatasetSweepResult(in DatasetSweepResult) DatasetSweepResult {
	out := in
	if in.StalledBasis != nil {
		v := *in.StalledBasis
		out.StalledBasis = &v
	}
	if in.MissingCause != nil {
		v := *in.MissingCause
		out.MissingCause = &v
	}
	if in.PrimaryDefect != nil {
		v := *in.PrimaryDefect
		out.PrimaryDefect = &v
	}
	if in.DefectCodes != nil {
		out.DefectCodes = append([]string{}, in.DefectCodes...)
	}
	if in.CadenceHours != nil {
		v := *in.CadenceHours
		out.CadenceHours = &v
	}
	if in.StallThresholdHours != nil {
		v := *in.StallThresholdHours
		out.StallThresholdHours = &v
	}
	if in.LastUpdatedAt != nil {
		v := *in.LastUpdatedAt
		out.LastUpdatedAt = &v
	}
	return out
}

func normalizeLookupEvidence(item *DatasetSweepResult) {
	normalizeLookupEvidenceFor(item, nil, time.Now().UTC())
}

// normalizeLookupEvidenceFor treats entry files as untrusted at the public
// lookup boundary. It canonicalizes enum/free-text fields, rejects future or
// malformed timestamps, and (when a summary is available) retains only
// sources declared by that summary. A healthy/stalled row without credible
// timestamp/cadence evidence is provisional, never confirmed/fresh.
func normalizeLookupEvidenceFor(item *DatasetSweepResult, allowedSources map[string]bool, now time.Time) {
	if item == nil {
		return
	}
	item.DatasetID = redactArtifactString(strings.TrimSpace(item.DatasetID))
	item.Source = strings.TrimSpace(redactArtifactString(item.Source))
	sourceRejected := false
	if !safeLookupSourcePattern.MatchString(item.Source) {
		sourceRejected = item.Source != ""
		item.Source = ""
	}
	if allowedSources == nil && item.Source != "" && item.Source != "data_go_kr" {
		sourceRejected = true
		item.Source = ""
	}
	if allowedSources != nil && !allowedSources[item.Source] {
		sourceRejected = sourceRejected || item.Source != ""
		item.Source = ""
	}
	item.PrimaryReason = sanitizeLookupPrimaryReason(redactArtifactString(item.PrimaryReason))
	item.ReprobeClass = strings.TrimSpace(redactArtifactString(item.ReprobeClass))
	if !validReprobeClasses[item.ReprobeClass] {
		item.ReprobeClass = ReprobeClassNone
	}
	// Private producer evidence must never leak through the public lookup.
	item.ReprobeAttempted = false
	item.CadenceSource = strings.TrimSpace(redactArtifactString(item.CadenceSource))
	if !validCadenceSources[item.CadenceSource] {
		item.CadenceSource = CadenceSourceNone
	}
	item.StalledBasis = sanitizeLookupEnumPtr(item.StalledBasis, validStalledBases)
	item.MissingCause = sanitizeLookupEnumPtr(item.MissingCause, validMissingCauses)
	item.PrimaryDefect = sanitizeLookupEnumPtr(item.PrimaryDefect, validDefectCodes)
	if item.DefectCodes != nil {
		cleaned := make([]string, 0, len(item.DefectCodes))
		for _, code := range item.DefectCodes {
			code = strings.TrimSpace(redactArtifactString(code))
			if validDefectCodes[code] {
				cleaned = append(cleaned, code)
			}
		}
		item.DefectCodes = cleaned
	}
	if item.CadenceHours != nil && (!isFiniteFloat(*item.CadenceHours) || *item.CadenceHours <= 0 || *item.CadenceHours > maxLookupCadenceHours) {
		item.CadenceHours = nil
	}
	if item.StallThresholdHours != nil && (!isFiniteFloat(*item.StallThresholdHours) || *item.StallThresholdHours <= 0 || *item.StallThresholdHours > 2*maxLookupCadenceHours) {
		item.StallThresholdHours = nil
	}

	validTimestamp := false
	var updatedAt time.Time
	if item.LastUpdatedAt != nil {
		if cleaned, ok := validLookupUpdatedAt(*item.LastUpdatedAt, now); ok {
			if parsed, parseOK := parseDatasetUpdatedAt(cleaned); parseOK {
				item.LastUpdatedAt = &cleaned
				updatedAt = parsed
				validTimestamp = true
			} else {
				item.LastUpdatedAt = nil
			}
		} else {
			item.LastUpdatedAt = nil
		}
	}

	snapshotConfirmed := item.Confirmed
	snapshotFresh := item.FreshnessVerified
	sourceDeletedStalled := item.Verdict == SpecVerdictStalled && item.StalledBasis != nil && *item.StalledBasis == StalledBasisSourceDeleted
	if item.Verdict == SpecVerdictUnregisteredNotTarget {
		item.Provisional = false
		item.Confirmed = false
		item.FreshnessVerified = false
		item.EvidenceState = SpecVerdictUnregisteredNotTarget
		item.LabelKO = verdictLabelKO(item.Verdict)
		return
	}
	knownVerdict := item.Verdict == SpecVerdictHealthy || item.Verdict == SpecVerdictStalled
	if item.Verdict == SpecVerdictMissingValue || !knownVerdict {
		item.Provisional = false
		item.Confirmed = false
		item.FreshnessVerified = false
		item.EvidenceState = "missing_value"
		item.LabelKO = verdictLabelKO(item.Verdict)
		return
	}

	threshold, thresholdKnown := lookupStallThreshold(*item)
	withinCadence := thresholdKnown && validTimestamp && now.UTC().Sub(updatedAt) <= threshold
	provisional := item.Provisional || item.EvidenceState == "provisional" || !snapshotConfirmed || sourceRejected ||
		item.CadenceSource == CadenceSourceInferred || item.CadenceSource == CadenceSourceDefaultFallback
	if item.Verdict == SpecVerdictHealthy {
		if item.CadenceSource != CadenceSourceDeclared || !withinCadence {
			provisional = true
		}
	}
	if item.StalledBasis != nil {
		switch *item.StalledBasis {
		case StalledBasisInferredCadence, StalledBasisFallback365d, StalledBasisDegradedNotReprobe, StalledBasisSpecBrokenUnconfirmed:
			provisional = true
		case StalledBasisDeclaredCadence:
			if item.CadenceSource != CadenceSourceDeclared || !thresholdKnown || !validTimestamp || withinCadence {
				provisional = true
			}
		}
	}
	if !validTimestamp && !sourceDeletedStalled {
		provisional = true
	}
	item.Provisional = provisional
	item.Confirmed = !provisional
	item.EvidenceState = evidenceStateFor(item.Verdict, provisional)
	item.FreshnessVerified = !provisional && snapshotFresh && item.Verdict == SpecVerdictHealthy &&
		item.CadenceSource == CadenceSourceDeclared && validTimestamp && withinCadence
	item.LabelKO = verdictLabelKO(item.Verdict)
}

func (s *FileSpecSweepSource) Lookup(ctx context.Context, datasetIDs []string, now time.Time) (CoverageLookupDocument, error) {
	_ = ctx
	var sweepGeneratedAt *string
	var allowedSources map[string]bool
	var sweepStale bool
	var sweepStaleReason string
	var entries map[string]DatasetSweepResult
	if s != nil && strings.TrimSpace(s.summaryPath) != "" {
		doc, pairedEntries, err := s.loadSummaryPairAt(now)
		if err != nil {
			return CoverageLookupDocument{}, err
		}
		if doc.GeneratedAt != "" {
			ts := doc.GeneratedAt
			sweepGeneratedAt = &ts
		}
		allowedSources = make(map[string]bool)
		for _, src := range doc.BySource {
			if src.Source != "" {
				allowedSources[src.Source] = true
			}
		}
		for _, src := range doc.FailedSources {
			if src != "" {
				allowedSources[src] = true
			}
		}
		sweepStale = doc.Stale
		sweepStaleReason = doc.StaleReason
		entries = pairedEntries
	} else if s != nil && strings.TrimSpace(s.entriesPath) != "" {
		loaded, err := s.loadEntries("")
		if err != nil {
			return CoverageLookupDocument{}, err
		}
		entries = loaded
	}
	results := make([]DatasetSweepResult, 0, len(datasetIDs))
	for _, id := range datasetIDs {
		if entries != nil {
			if hit, ok := entries[id]; ok {
				item := cloneDatasetSweepResult(hit)
				normalizeLookupEvidenceFor(&item, allowedSources, now)
				results = append(results, item)
				continue
			}
			if hit, ok := entries["data_go_kr:"+id]; ok {
				item := cloneDatasetSweepResult(hit)
				normalizeLookupEvidenceFor(&item, allowedSources, now)
				results = append(results, item)
				continue
			}
		}
		cause := MissingCauseNotInSweep
		if entries == nil {
			cause = MissingCauseSweepNotLoaded
		}
		results = append(results, DatasetSweepResult{
			DatasetID:         id,
			Source:            "",
			Verdict:           SpecVerdictMissingValue,
			LabelKO:           verdictLabelKO(SpecVerdictMissingValue),
			FreshnessVerified: false,
			Provisional:       false,
			Confirmed:         false,
			EvidenceState:     "missing_value",
			PrimaryReason:     cause,
			MissingCause:      &cause,
			ReprobeClass:      ReprobeClassNone,
			PrimaryDefect:     nil,
			DefectCodes:       []string{},
			CadenceSource:     CadenceSourceNone,
		})
	}
	return CoverageLookupDocument{
		SchemaVersion:    CoverageLookupSchemaVersion,
		GeneratedAt:      now.UTC().Format(time.RFC3339),
		SweepGeneratedAt: sweepGeneratedAt,
		SweepStale:       sweepStale,
		SweepStaleReason: sweepStaleReason,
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
			writePublicError(w, http.StatusServiceUnavailable)
			return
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
	Passed                    bool                `json:"passed"`
	GeneratedAt               string              `json:"generated_at"`
	FailedChecks              []string            `json:"failed_checks"`
	Policy                    SpecSweepGatePolicy `json:"policy"`
	GateJudgedPopulation      int                 `json:"gate_judged_population"`
	GateConfirmedCount        int                 `json:"gate_confirmed_count"`
	GateConfirmedRatio        float64             `json:"gate_confirmed_ratio"`
	FullCatalogConfirmedRatio float64             `json:"full_catalog_confirmed_ratio"`
	UnregisteredNotTarget     int                 `json:"unregistered_not_target"`
	ProvisionalEstimate       int                 `json:"provisional_estimate"`
	DirectBlocked             int                 `json:"direct_blocked"`
}

// EvaluateSpecSweepGate evaluates a completed SpecSweepDocument against numeric
// pass/fail thresholds and fail-closed arithmetic/input-completeness invariants.
// Any violation sets Passed=false and records the reason.
func EvaluateSpecSweepGate(doc SpecSweepDocument, policy SpecSweepGatePolicy) SpecSweepGateResult {
	failed := make([]string, 0)
	if doc.TotalDatasets <= 0 {
		failed = append(failed, fmt.Sprintf("total_datasets=%d <= 0", doc.TotalDatasets))
	}
	if !isFiniteFloat(policy.MinJudgedRatePct) {
		failed = append(failed, fmt.Sprintf("policy.min_judged_rate_pct=%v is not finite", policy.MinJudgedRatePct))
	} else if policy.MinJudgedRatePct < 0 || policy.MinJudgedRatePct > 100 {
		failed = append(failed, fmt.Sprintf("policy.min_judged_rate_pct=%v is outside [0,100]", policy.MinJudgedRatePct))
	} else if doc.TotalDatasets > 0 {
		// Compare the unrounded confirmed ratio over the gate-judged
		// population (catalog total minus unregistered_not_target and
		// provisional estimates). A value that merely rounds to the threshold
		// must still fail.
		if doc.GateJudgedPopulation <= 0 {
			failed = append(failed, fmt.Sprintf("gate_judged_population=%d <= 0", doc.GateJudgedPopulation))
		} else if float64(doc.Metrics.ConfirmedJudgedCount)*100 < policy.MinJudgedRatePct*float64(doc.GateJudgedPopulation) {
			ratio := float64(doc.Metrics.ConfirmedJudgedCount) / float64(doc.GateJudgedPopulation) * 100
			failed = append(failed, fmt.Sprintf("gate_confirmed_ratio=%d/%d (%.4f%%) < min=%.2f%%", doc.Metrics.ConfirmedJudgedCount, doc.GateJudgedPopulation, ratio, policy.MinJudgedRatePct))
		}
	}
	rateChecks := []struct {
		name  string
		value float64
	}{
		{"judged_pct", doc.JudgedPct},
		{"metrics.judged_rate_pct", doc.Metrics.JudgedRatePct},
		{"metrics.healthy_rate_pct", doc.Metrics.HealthyRatePct},
		{"metrics.stalled_rate_pct", doc.Metrics.StalledRatePct},
		{"metrics.missing_value_rate_pct", doc.Metrics.MissingValueRatePct},
		{"metrics.confirmed_judged_rate_pct", doc.Metrics.ConfirmedJudgedRatePct},
		{"metrics.provisional_judged_rate_pct", doc.Metrics.ProvisionalJudgedRatePct},
		{"metrics.confirmed_healthy_rate_pct", doc.Metrics.ConfirmedHealthyRatePct},
		{"metrics.confirmed_stalled_rate_pct", doc.Metrics.ConfirmedStalledRatePct},
		{"metrics.provisional_healthy_rate_pct", doc.Metrics.ProvisionalHealthyRatePct},
		{"metrics.provisional_stalled_rate_pct", doc.Metrics.ProvisionalStalledRatePct},
		{"metrics.live_reprobe_scope_pct", doc.Metrics.LiveReprobeScopePct},
		{"gate_confirmed_ratio", doc.GateConfirmedRatio},
		{"full_catalog_confirmed_ratio", doc.FullCatalogConfirmedRatio},
	}
	for _, rc := range rateChecks {
		if !isFiniteFloat(rc.value) {
			failed = append(failed, fmt.Sprintf("%s=%v is not finite", rc.name, rc.value))
		}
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
	checkNonNegative := func(name string, value int) {
		if value < 0 {
			failed = append(failed, fmt.Sprintf("%s=%d is negative", name, value))
		}
	}
	type intCheck struct {
		name  string
		value int
	}
	checkInts := func(checks []intCheck) {
		for _, c := range checks {
			checkNonNegative(c.name, c.value)
		}
	}
	vc := doc.VerdictCounts
	m := doc.Metrics
	checkNonNegative("verdict_counts.healthy", vc.Healthy)
	checkNonNegative("verdict_counts.stalled", vc.Stalled)
	checkNonNegative("verdict_counts.missing_value", vc.MissingValue)
	checkNonNegative("verdict_counts.unregistered_not_target", vc.UnregisteredNotTarget)
	checkNonNegative("verdict_counts.provisional_healthy", vc.ProvisionalHealthy)
	checkNonNegative("verdict_counts.provisional_stalled", vc.ProvisionalStalled)
	checkNonNegative("unregistered_not_target", doc.UnregisteredNotTarget)
	checkNonNegative("provisional_estimate", doc.ProvisionalEstimate)
	checkNonNegative("direct_blocked", doc.DirectBlocked)
	checkNonNegative("gate_judged_population", doc.GateJudgedPopulation)
	checkNonNegative("judged_count", doc.JudgedCount)
	checkNonNegative("total_datasets", doc.TotalDatasets)
	checkNonNegative("metrics.confirmed_judged_count", m.ConfirmedJudgedCount)
	checkNonNegative("metrics.provisional_judged_count", m.ProvisionalJudgedCount)
	checkNonNegative("metrics.confirmed_healthy_count", m.ConfirmedHealthyCount)
	checkNonNegative("metrics.confirmed_stalled_count", m.ConfirmedStalledCount)
	checkNonNegative("metrics.provisional_healthy_count", m.ProvisionalHealthyCount)
	checkNonNegative("metrics.provisional_stalled_count", m.ProvisionalStalledCount)
	verdictSum := vc.Healthy + vc.Stalled + vc.MissingValue + vc.UnregisteredNotTarget + vc.ProvisionalHealthy + vc.ProvisionalStalled
	if verdictSum != doc.TotalDatasets {
		failed = append(failed, fmt.Sprintf("verdict_counts_sum=%d != total_datasets=%d", verdictSum, doc.TotalDatasets))
	}
	if doc.UnregisteredNotTarget != vc.UnregisteredNotTarget {
		failed = append(failed, fmt.Sprintf("unregistered_not_target=%d != verdict_counts.unregistered_not_target=%d", doc.UnregisteredNotTarget, vc.UnregisteredNotTarget))
	}
	if vc.Healthy != m.ConfirmedHealthyCount {
		failed = append(failed, fmt.Sprintf("verdict_counts.healthy=%d != metrics.confirmed_healthy_count=%d", vc.Healthy, m.ConfirmedHealthyCount))
	}
	if vc.Stalled != m.ConfirmedStalledCount {
		failed = append(failed, fmt.Sprintf("verdict_counts.stalled=%d != metrics.confirmed_stalled_count=%d", vc.Stalled, m.ConfirmedStalledCount))
	}
	if vc.ProvisionalHealthy != m.ProvisionalHealthyCount {
		failed = append(failed, fmt.Sprintf("verdict_counts.provisional_healthy=%d != metrics.provisional_healthy_count=%d", vc.ProvisionalHealthy, m.ProvisionalHealthyCount))
	}
	if vc.ProvisionalStalled != m.ProvisionalStalledCount {
		failed = append(failed, fmt.Sprintf("verdict_counts.provisional_stalled=%d != metrics.provisional_stalled_count=%d", vc.ProvisionalStalled, m.ProvisionalStalledCount))
	}
	confirmedJudgedSum := vc.Healthy + vc.Stalled
	if doc.JudgedCount != confirmedJudgedSum {
		failed = append(failed, fmt.Sprintf("judged_count=%d != healthy+stalled=%d", doc.JudgedCount, confirmedJudgedSum))
	}
	if m.ConfirmedJudgedCount != doc.JudgedCount {
		failed = append(failed, fmt.Sprintf("metrics.confirmed_judged_count=%d != judged_count=%d", m.ConfirmedJudgedCount, doc.JudgedCount))
	}
	if m.ConfirmedJudgedCount != m.ConfirmedHealthyCount+m.ConfirmedStalledCount {
		failed = append(failed, fmt.Sprintf("confirmed_judged=%d != confirmed_healthy+confirmed_stalled=%d", m.ConfirmedJudgedCount, m.ConfirmedHealthyCount+m.ConfirmedStalledCount))
	}
	if m.ProvisionalJudgedCount != m.ProvisionalHealthyCount+m.ProvisionalStalledCount {
		failed = append(failed, fmt.Sprintf("provisional_judged=%d != provisional_healthy+provisional_stalled=%d", m.ProvisionalJudgedCount, m.ProvisionalHealthyCount+m.ProvisionalStalledCount))
	}
	if m.ProvisionalJudgedCount != vc.ProvisionalHealthy+vc.ProvisionalStalled {
		failed = append(failed, fmt.Sprintf("metrics.provisional_judged_count=%d != verdict provisional sum=%d", m.ProvisionalJudgedCount, vc.ProvisionalHealthy+vc.ProvisionalStalled))
	}
	if doc.JudgedCount+m.ProvisionalJudgedCount+vc.MissingValue+vc.UnregisteredNotTarget != doc.TotalDatasets {
		failed = append(failed, fmt.Sprintf("confirmed+provisional+missing+unregistered=%d != total_datasets=%d", doc.JudgedCount+m.ProvisionalJudgedCount+vc.MissingValue+vc.UnregisteredNotTarget, doc.TotalDatasets))
	}
	sb := doc.StalledBasis
	checkInts([]intCheck{
		{"stalled_basis.declared_cadence", sb.DeclaredCadence},
		{"stalled_basis.inferred_cadence", sb.InferredCadence},
		{"stalled_basis.fallback_365d", sb.Fallback365d},
		{"stalled_basis.degraded_not_reprobed", sb.DegradedNotReprobed},
		{"stalled_basis.spec_broken_unconfirmed", sb.SpecBrokenUnconfirmed},
		{"stalled_basis.connection_failure", sb.ConnectionFailure},
		{"stalled_basis.source_deleted", sb.SourceDeleted},
		{"stalled_basis.schema_mismatch", sb.SchemaMismatch},
	})
	if sb.InferredCadence+sb.Fallback365d+sb.DegradedNotReprobed+sb.SpecBrokenUnconfirmed != 0 {
		failed = append(failed, fmt.Sprintf("stalled_basis contains provisional-only bases: inferred=%d fallback=%d degraded=%d spec_broken=%d", sb.InferredCadence, sb.Fallback365d, sb.DegradedNotReprobed, sb.SpecBrokenUnconfirmed))
	}
	if sb.total() != vc.Stalled {
		failed = append(failed, fmt.Sprintf("stalled_basis_sum=%d != stalled=%d", sb.total(), vc.Stalled))
	}
	mc := doc.MissingValueCauses
	checkNonNegative("missing_value_causes.no_operation_spec", mc.NoOperationSpec)
	checkNonNegative("missing_value_causes.source_candidate_no_metadata", mc.SourceCandidateNoMetadata)
	checkNonNegative("missing_value_causes.missing_updated_at", mc.MissingUpdatedAt)
	checkNonNegative("missing_value_causes.sweep_not_loaded", mc.SweepNotLoaded)
	if mc.NoOperationSpec != vc.UnregisteredNotTarget {
		failed = append(failed, fmt.Sprintf("missing_value_causes.no_operation_spec=%d != unregistered_not_target=%d", mc.NoOperationSpec, vc.UnregisteredNotTarget))
	}
	missingSum := mc.SourceCandidateNoMetadata + mc.MissingUpdatedAt + mc.SweepNotLoaded
	if missingSum != vc.MissingValue {
		failed = append(failed, fmt.Sprintf("missing_value_causes_sum=%d != missing_value=%d", missingSum, vc.MissingValue))
	}
	cb := doc.CadenceBreakdown
	checkInts([]intCheck{
		{"cadence_breakdown.declared", cb.Declared},
		{"cadence_breakdown.inferred", cb.Inferred},
		{"cadence_breakdown.fallback_365d", cb.Fallback365d},
		{"cadence_breakdown.none", cb.None},
	})
	if cb.total() != doc.TotalDatasets {
		failed = append(failed, fmt.Sprintf("cadence_breakdown_sum=%d != total_datasets=%d", cb.total(), doc.TotalDatasets))
	}
	pb := doc.ProvisionalBreakdown
	checkInts([]intCheck{
		{"provisional_breakdown.inferred_cadence_healthy", pb.InferredCadenceHealthy},
		{"provisional_breakdown.inferred_cadence_stalled", pb.InferredCadenceStalled},
		{"provisional_breakdown.fallback_365d_healthy", pb.Fallback365dHealthy},
		{"provisional_breakdown.fallback_365d_stalled", pb.Fallback365dStalled},
		{"provisional_breakdown.degraded_not_reprobed_stalled", pb.DegradedNotReprobedStalled},
		{"provisional_breakdown.spec_broken_unconfirmed_stalled", pb.SpecBrokenUnconfirmedStalled},
	})
	pbHealthy := pb.InferredCadenceHealthy + pb.Fallback365dHealthy
	if pbHealthy != m.ProvisionalHealthyCount {
		failed = append(failed, fmt.Sprintf("provisional_breakdown_healthy_sum=%d != provisional_healthy=%d", pbHealthy, m.ProvisionalHealthyCount))
	}
	pbStalled := pb.InferredCadenceStalled + pb.Fallback365dStalled + pb.DegradedNotReprobedStalled + pb.SpecBrokenUnconfirmedStalled
	if pbStalled != m.ProvisionalStalledCount {
		failed = append(failed, fmt.Sprintf("provisional_breakdown_stalled_sum=%d != provisional_stalled=%d", pbStalled, m.ProvisionalStalledCount))
	}
	if pb.InferredCadenceHealthy+pb.InferredCadenceStalled != cb.Inferred {
		failed = append(failed, fmt.Sprintf("provisional_breakdown_inferred_sum=%d != cadence_breakdown.inferred=%d", pb.InferredCadenceHealthy+pb.InferredCadenceStalled, cb.Inferred))
	}
	if pb.Fallback365dHealthy+pb.Fallback365dStalled != cb.Fallback365d {
		failed = append(failed, fmt.Sprintf("provisional_breakdown_fallback_sum=%d != cadence_breakdown.fallback_365d=%d", pb.Fallback365dHealthy+pb.Fallback365dStalled, cb.Fallback365d))
	}
	provisionalEstimate := pb.InferredCadenceHealthy + pb.InferredCadenceStalled + pb.Fallback365dHealthy + pb.Fallback365dStalled
	directBlocked := pb.DegradedNotReprobedStalled + pb.SpecBrokenUnconfirmedStalled
	if doc.ProvisionalEstimate != provisionalEstimate {
		failed = append(failed, fmt.Sprintf("provisional_estimate=%d != provisional_breakdown=%d", doc.ProvisionalEstimate, provisionalEstimate))
	}
	if doc.DirectBlocked != directBlocked {
		failed = append(failed, fmt.Sprintf("direct_blocked=%d != provisional_breakdown=%d", doc.DirectBlocked, directBlocked))
	}
	if provisionalEstimate+directBlocked != vc.ProvisionalHealthy+vc.ProvisionalStalled {
		failed = append(failed, fmt.Sprintf("provisional_partition=%d != provisional_verdicts=%d", provisionalEstimate+directBlocked, vc.ProvisionalHealthy+vc.ProvisionalStalled))
	}
	expectedGatePopulation := doc.TotalDatasets - vc.UnregisteredNotTarget - provisionalEstimate
	if doc.GateJudgedPopulation != expectedGatePopulation {
		failed = append(failed, fmt.Sprintf("gate_judged_population=%d != total-unregistered-provisional_estimate=%d", doc.GateJudgedPopulation, expectedGatePopulation))
	}
	if doc.GateJudgedPopulation != m.ConfirmedJudgedCount+directBlocked+vc.MissingValue {
		failed = append(failed, fmt.Sprintf("gate_judged_population=%d != confirmed+direct_blocked+missing=%d", doc.GateJudgedPopulation, m.ConfirmedJudgedCount+directBlocked+vc.MissingValue))
	}
	if doc.GateJudgedPopulation > 0 {
		if expected := roundPct2(m.ConfirmedJudgedCount, doc.GateJudgedPopulation); math.Abs(doc.GateConfirmedRatio-expected) > 0.01 {
			failed = append(failed, fmt.Sprintf("gate_confirmed_ratio=%.2f != recomputed=%.2f", doc.GateConfirmedRatio, expected))
		}
	}
	if doc.TotalDatasets > 0 {
		if expected := roundPct2(m.ConfirmedJudgedCount, doc.TotalDatasets); math.Abs(doc.FullCatalogConfirmedRatio-expected) > 0.01 {
			failed = append(failed, fmt.Sprintf("full_catalog_confirmed_ratio=%.2f != recomputed=%.2f", doc.FullCatalogConfirmedRatio, expected))
		}
	}
	reasonPairs := []struct {
		name  string
		count int
	}{
		{"inferred_cadence_healthy", pb.InferredCadenceHealthy},
		{"inferred_cadence_stalled", pb.InferredCadenceStalled},
		{"fallback_365d_healthy", pb.Fallback365dHealthy},
		{"fallback_365d_stalled", pb.Fallback365dStalled},
		{"degraded_not_reprobed_stalled", pb.DegradedNotReprobedStalled},
		{"spec_broken_unconfirmed_stalled", pb.SpecBrokenUnconfirmedStalled},
	}
	reasonSeen := map[string]bool{}
	knownReason := map[string]bool{}
	for _, rp := range reasonPairs {
		knownReason[rp.name] = true
	}
	for _, reason := range pb.Reasons {
		if reason == "" || !knownReason[reason] {
			failed = append(failed, fmt.Sprintf("provisional_breakdown.reasons contains unknown reason %q", reason))
			continue
		}
		if reasonSeen[reason] {
			failed = append(failed, fmt.Sprintf("provisional_breakdown.reasons contains duplicate reason %q", reason))
			continue
		}
		reasonSeen[reason] = true
	}
	for _, rp := range reasonPairs {
		if rp.count > 0 && !reasonSeen[rp.name] {
			failed = append(failed, fmt.Sprintf("provisional_breakdown.reasons missing %q for count=%d", rp.name, rp.count))
		}
		if rp.count == 0 && reasonSeen[rp.name] {
			failed = append(failed, fmt.Sprintf("provisional_breakdown.reasons has %q for count=0", rp.name))
		}
	}
	dr := doc.DirectRecheck
	if dr.MetadataFallbackCount != cb.Fallback365d {
		failed = append(failed, fmt.Sprintf("direct_recheck.metadata_fallback_count=%d != fallback_365d=%d", dr.MetadataFallbackCount, cb.Fallback365d))
	}
	if dr.MissingAuthorizationCount != doc.ReprobeSummary.KeyRequired {
		failed = append(failed, fmt.Sprintf("direct_recheck.missing_authorization_count=%d != reprobe_summary.key_required=%d", dr.MissingAuthorizationCount, doc.ReprobeSummary.KeyRequired))
	}
	if dr.Performed != (doc.ReprobeSummary.Attempted > 0) {
		failed = append(failed, fmt.Sprintf("direct_recheck.performed=%v != actual_reprobes>0 (%v)", dr.Performed, doc.ReprobeSummary.Attempted > 0))
	}
	if dr.Performed {
		if dr.Status != DirectRecheckPerformed {
			failed = append(failed, fmt.Sprintf("direct_recheck.status=%q != %q", dr.Status, DirectRecheckPerformed))
		}
		if dr.NoDirectRecheckReason != "" {
			failed = append(failed, fmt.Sprintf("direct_recheck.no_direct_recheck_reason=%q must be empty when performed", dr.NoDirectRecheckReason))
		}
	} else {
		if dr.Status != DirectRecheckNotPerformed {
			failed = append(failed, fmt.Sprintf("direct_recheck.status=%q != %q", dr.Status, DirectRecheckNotPerformed))
		}
		switch dr.NoDirectRecheckReason {
		case DirectRecheckReasonDisabled, DirectRecheckReasonNotRequested, DirectRecheckReasonLivenessIncomplete, DirectRecheckReasonSkippedWithoutAttempt, DirectRecheckReasonNotRecorded:
		default:
			failed = append(failed, fmt.Sprintf("direct_recheck.no_direct_recheck_reason=%q is invalid", dr.NoDirectRecheckReason))
		}
	}
	rs := doc.ReprobeSummary
	checkInts([]intCheck{
		{"reprobe_summary.attempted", rs.Attempted},
		{"reprobe_summary.skipped", rs.Skipped},
		{"reprobe_summary.key_required", rs.KeyRequired},
		{"reprobe_summary.request_build_defect", rs.RequestBuildDefect},
		{"reprobe_summary.business_error", rs.BusinessError},
		{"reprobe_summary.endpoint_html_redirect", rs.EndpointHTMLRedirect},
		{"reprobe_summary.schema_mismatch", rs.SchemaMismatch},
		{"reprobe_summary.probe_blocked", rs.ProbeBlocked},
		{"reprobe_summary.url_defect", rs.URLDefect},
		{"reprobe_summary.dns_error", rs.DNSError},
		{"reprobe_summary.no_response", rs.NoResponse},
	})
	actualClassSum := rs.KeyRequired + rs.RequestBuildDefect + rs.BusinessError + rs.EndpointHTMLRedirect + rs.SchemaMismatch + rs.ProbeBlocked + rs.DNSError + rs.NoResponse
	if actualClassSum > rs.Attempted {
		failed = append(failed, fmt.Sprintf("reprobe_class_sum=%d > attempted=%d", actualClassSum, rs.Attempted))
	}
	eq := doc.ExceptionQueueSummary
	et := eq.ByType
	queueTypeSum := et.RouteConstraint + et.HTTPRetryExhausted + et.ProviderNoResponse + et.ProviderDNSError + et.ProviderBusinessError + et.RequestBuildDefect + et.EndpointHTMLRedirect + et.SchemaMismatch + et.ProbeBlocked + et.URLDefect + et.CanaryEscalated + et.RegistryHandoff
	checkInts([]intCheck{
		{"exception_queue_summary.by_type.route_constraint", et.RouteConstraint},
		{"exception_queue_summary.by_type.http_retry_exhausted", et.HTTPRetryExhausted},
		{"exception_queue_summary.by_type.provider_no_response", et.ProviderNoResponse},
		{"exception_queue_summary.by_type.provider_dns_error", et.ProviderDNSError},
		{"exception_queue_summary.by_type.provider_business_error", et.ProviderBusinessError},
		{"exception_queue_summary.by_type.request_build_defect", et.RequestBuildDefect},
		{"exception_queue_summary.by_type.endpoint_html_redirect", et.EndpointHTMLRedirect},
		{"exception_queue_summary.by_type.schema_mismatch", et.SchemaMismatch},
		{"exception_queue_summary.by_type.probe_blocked", et.ProbeBlocked},
		{"exception_queue_summary.by_type.url_defect", et.URLDefect},
		{"exception_queue_summary.by_type.canary_escalated", et.CanaryEscalated},
		{"exception_queue_summary.by_type.registry_handoff", et.RegistryHandoff},
	})
	checkNonNegative("exception_queue_summary.total", eq.Total)
	if queueTypeSum != eq.Total {
		failed = append(failed, fmt.Sprintf("exception_queue_by_type_sum=%d != total=%d", queueTypeSum, eq.Total))
	}
	providerTypes := []string{ExceptionTypeProviderNoResponse, ExceptionTypeProviderDNSError, ExceptionTypeProviderBusinessError}
	providerTypeCounts := map[string]int{
		ExceptionTypeProviderNoResponse:    et.ProviderNoResponse,
		ExceptionTypeProviderDNSError:      et.ProviderDNSError,
		ExceptionTypeProviderBusinessError: et.ProviderBusinessError,
	}
	incidentTypeCounts := map[string]int{}
	incidentKeys := map[string]bool{}
	incidentTotal := 0
	for i, inc := range doc.ProviderIncidents {
		if inc.Host == "" {
			failed = append(failed, fmt.Sprintf("provider_incidents[%d].host is empty", i))
		}
		if inc.ErrorType != ExceptionTypeProviderNoResponse && inc.ErrorType != ExceptionTypeProviderDNSError && inc.ErrorType != ExceptionTypeProviderBusinessError {
			failed = append(failed, fmt.Sprintf("provider_incidents[%d].error_type=%q is invalid", i, inc.ErrorType))
		}
		if inc.AffectedCount <= 0 {
			failed = append(failed, fmt.Sprintf("provider_incidents[%d].affected_count=%d <= 0", i, inc.AffectedCount))
		}
		if inc.AffectedCount > doc.TotalDatasets {
			failed = append(failed, fmt.Sprintf("provider_incidents[%d].affected_count=%d > total_datasets=%d", i, inc.AffectedCount, doc.TotalDatasets))
		}
		if len(inc.SampleDatasetIDs) == 0 || len(inc.SampleDatasetIDs) > inc.AffectedCount {
			failed = append(failed, fmt.Sprintf("provider_incidents[%d].sample_dataset_ids=%d invalid for affected_count=%d", i, len(inc.SampleDatasetIDs), inc.AffectedCount))
		}
		sampleSeen := map[string]bool{}
		for _, id := range inc.SampleDatasetIDs {
			if id == "" || sampleSeen[id] {
				failed = append(failed, fmt.Sprintf("provider_incidents[%d] has invalid/duplicate sample id %q", i, id))
			}
			sampleSeen[id] = true
		}
		key := inc.Host + "\x00" + inc.ErrorType
		if incidentKeys[key] {
			failed = append(failed, fmt.Sprintf("provider_incidents[%d] duplicates host/error_type %q/%q", i, inc.Host, inc.ErrorType))
		}
		incidentKeys[key] = true
		if inc.AffectedCount > 0 {
			incidentTypeCounts[inc.ErrorType] += inc.AffectedCount
			incidentTotal += inc.AffectedCount
		}
	}
	for _, typ := range providerTypes {
		queueCount := providerTypeCounts[typ]
		if incidentTypeCounts[typ] != queueCount {
			failed = append(failed, fmt.Sprintf("provider_incidents.%s_affected_sum=%d != exception_queue_summary.by_type=%d", typ, incidentTypeCounts[typ], queueCount))
		}
	}
	if incidentTotal != et.ProviderNoResponse+et.ProviderDNSError+et.ProviderBusinessError {
		failed = append(failed, fmt.Sprintf("provider_incidents_total=%d != provider_exception_queue_total=%d", incidentTotal, et.ProviderNoResponse+et.ProviderDNSError+et.ProviderBusinessError))
	}
	if doc.CanarySummary.Escalated != et.CanaryEscalated {
		failed = append(failed, fmt.Sprintf("canary_summary.escalated=%d != exception_queue_summary.by_type.canary_escalated=%d", doc.CanarySummary.Escalated, et.CanaryEscalated))
	}
	// Source breakdown must reconcile with the catalog-level confirmed and
	// provisional verdicts, including failed-source flags.
	sourceSeen := map[string]bool{}
	sourceFailed := map[string]bool{}
	var sourceTotal, sourceHealthy, sourceStalled, sourceMissing, sourceUnregistered, sourceJudged, sourceProvHealthy, sourceProvStalled, sourceProvJudged int
	livenessIncomplete := doc.InputCompleteness != nil && doc.InputCompleteness.LivenessRequested && !doc.InputCompleteness.LivenessComplete
	for i, ss := range doc.BySource {
		if ss.Source == "" || sourceSeen[ss.Source] {
			failed = append(failed, fmt.Sprintf("by_source[%d].source=%q is empty/duplicate", i, ss.Source))
		}
		sourceSeen[ss.Source] = true
		for _, c := range []intCheck{
			{"total", ss.Total},
			{"judged", ss.Judged},
			{"healthy", ss.Healthy},
			{"stalled", ss.Stalled},
			{"missing_value", ss.MissingValue},
			{"unregistered_not_target", ss.UnregisteredNotTarget},
			{"provisional_judged", ss.ProvisionalJudged},
			{"provisional_healthy", ss.ProvisionalHealthy},
			{"provisional_stalled", ss.ProvisionalStalled},
		} {
			checkNonNegative(fmt.Sprintf("by_source[%s].%s", ss.Source, c.name), c.value)
		}
		if ss.Total <= 0 {
			failed = append(failed, fmt.Sprintf("by_source[%s].total=%d <= 0", ss.Source, ss.Total))
		}
		if ss.Judged != ss.Healthy+ss.Stalled {
			failed = append(failed, fmt.Sprintf("by_source[%s].judged=%d != healthy+stalled=%d", ss.Source, ss.Judged, ss.Healthy+ss.Stalled))
		}
		if ss.ProvisionalJudged != ss.ProvisionalHealthy+ss.ProvisionalStalled {
			failed = append(failed, fmt.Sprintf("by_source[%s].provisional_judged=%d != provisional_healthy+provisional_stalled=%d", ss.Source, ss.ProvisionalJudged, ss.ProvisionalHealthy+ss.ProvisionalStalled))
		}
		if ss.Judged+ss.ProvisionalJudged+ss.MissingValue+ss.UnregisteredNotTarget != ss.Total {
			failed = append(failed, fmt.Sprintf("by_source[%s] verdict sum=%d != total=%d", ss.Source, ss.Judged+ss.ProvisionalJudged+ss.MissingValue+ss.UnregisteredNotTarget, ss.Total))
		}
		if !isFiniteFloat(ss.JudgedPct) {
			failed = append(failed, fmt.Sprintf("by_source[%s].judged_pct=%v is not finite", ss.Source, ss.JudgedPct))
		} else if ss.Total > 0 {
			if expected := roundPct2(ss.Judged, ss.Total); math.Abs(ss.JudgedPct-expected) > 0.01 {
				failed = append(failed, fmt.Sprintf("by_source[%s].judged_pct=%.2f != recomputed=%.2f", ss.Source, ss.JudgedPct, expected))
			}
		}
		expectedFailed := specSweepSourceFailed(ss, livenessIncomplete)
		if ss.Failed != expectedFailed {
			failed = append(failed, fmt.Sprintf("by_source[%s].failed=%v != expected=%v", ss.Source, ss.Failed, expectedFailed))
		}
		if ss.Failed {
			sourceFailed[ss.Source] = true
		}
		sourceTotal += ss.Total
		sourceHealthy += ss.Healthy
		sourceStalled += ss.Stalled
		sourceMissing += ss.MissingValue
		sourceUnregistered += ss.UnregisteredNotTarget
		sourceJudged += ss.Judged
		sourceProvHealthy += ss.ProvisionalHealthy
		sourceProvStalled += ss.ProvisionalStalled
		sourceProvJudged += ss.ProvisionalJudged
	}
	if sourceTotal != doc.TotalDatasets {
		failed = append(failed, fmt.Sprintf("by_source.total_sum=%d != total_datasets=%d", sourceTotal, doc.TotalDatasets))
	}
	if sourceHealthy != vc.Healthy || sourceStalled != vc.Stalled || sourceMissing != vc.MissingValue || sourceUnregistered != vc.UnregisteredNotTarget {
		failed = append(failed, fmt.Sprintf("by_source confirmed/missing/unregistered sums=(%d,%d,%d,%d) != verdicts=(%d,%d,%d,%d)", sourceHealthy, sourceStalled, sourceMissing, sourceUnregistered, vc.Healthy, vc.Stalled, vc.MissingValue, vc.UnregisteredNotTarget))
	}
	if sourceJudged != doc.JudgedCount || sourceJudged != m.ConfirmedJudgedCount {
		failed = append(failed, fmt.Sprintf("by_source.judged_sum=%d != judged_count=%d / confirmed_judged=%d", sourceJudged, doc.JudgedCount, m.ConfirmedJudgedCount))
	}
	if sourceProvHealthy != vc.ProvisionalHealthy || sourceProvStalled != vc.ProvisionalStalled || sourceProvJudged != m.ProvisionalJudgedCount {
		failed = append(failed, fmt.Sprintf("by_source provisional sums=(%d,%d,%d) != verdicts/metrics=(%d,%d,%d)", sourceProvHealthy, sourceProvStalled, sourceProvJudged, vc.ProvisionalHealthy, vc.ProvisionalStalled, m.ProvisionalJudgedCount))
	}
	listedFailed := map[string]bool{}
	for _, source := range doc.FailedSources {
		if listedFailed[source] {
			failed = append(failed, fmt.Sprintf("failed_sources contains duplicate %q", source))
			continue
		}
		listedFailed[source] = true
		if !sourceSeen[source] {
			failed = append(failed, fmt.Sprintf("failed_sources contains unknown source %q", source))
		} else if !sourceFailed[source] {
			failed = append(failed, fmt.Sprintf("failed_sources contains source %q whose failed=false", source))
		}
	}
	for _, ss := range doc.BySource {
		if ss.Failed && !listedFailed[ss.Source] {
			failed = append(failed, fmt.Sprintf("failed_sources missing failed source %q", ss.Source))
		}
	}
	if len(doc.FailedSources) > 0 {
		failed = append(failed, fmt.Sprintf("failed_sources=%d > max=0", len(doc.FailedSources)))
	}
	if doc.InputCompleteness == nil {
		failed = append(failed, "input_completeness=missing")
	} else {
		ic := doc.InputCompleteness
		if ic.Status != InputStatusComplete {
			failed = append(failed, fmt.Sprintf("input_completeness=%s", ic.Status))
		}
		if ic.LivenessRequested && !ic.LivenessComplete {
			failed = append(failed, "input_completeness.liveness_incomplete=true")
		}
		if ic.DependenciesRequested && !ic.DependenciesComplete {
			failed = append(failed, "input_completeness.dependencies_incomplete=true")
		}
		if !ic.LivenessRequested && ic.LivenessComplete {
			failed = append(failed, "input_completeness.liveness_complete_without_request=true")
		}
		if !ic.DependenciesRequested && ic.DependenciesComplete {
			failed = append(failed, "input_completeness.dependencies_complete_without_request=true")
		}
		if doc.LivenessSummary.FetchComplete != (ic.LivenessRequested && ic.LivenessComplete) {
			failed = append(failed, fmt.Sprintf("liveness_summary.fetch_complete=%v != requested_complete=%v", doc.LivenessSummary.FetchComplete, ic.LivenessRequested && ic.LivenessComplete))
		}
		if ic.LivenessGeneratedAtFirst != "" || ic.LivenessGeneratedAtLast != "" {
			consistent := ic.LivenessGeneratedAtFirst == ic.LivenessGeneratedAtLast
			if ic.LivenessGeneratedAtConsistent != consistent {
				failed = append(failed, fmt.Sprintf("input_completeness.liveness_generated_at_consistent=%v != observed=%v", ic.LivenessGeneratedAtConsistent, consistent))
			}
		}
		if !ic.LivenessGeneratedAtConsistent && (ic.LivenessGeneratedAtFirst != "" || ic.LivenessGeneratedAtLast != "") {
			failed = append(failed, "liveness_page_generated_at_inconsistent=true")
		}
	}
	ls := doc.LivenessSummary
	checkInts([]intCheck{
		{"canary_summary.total", doc.CanarySummary.Total},
		{"canary_summary.escalated", doc.CanarySummary.Escalated},
	})
	failed = append(failed, livenessSummaryConsistencyFailures(ls, doc.TotalDatasets, true)...)
	if doc.CanarySummary.Total == 0 {
		failed = append(failed, "canary_total=0")
	}
	if doc.TotalDatasets > 0 {
		if expected := roundPct2(doc.JudgedCount, doc.TotalDatasets); math.Abs(doc.JudgedPct-expected) > 0.01 {
			failed = append(failed, fmt.Sprintf("judged_pct=%.2f != recomputed=%.2f", doc.JudgedPct, expected))
		}
		if expected := roundPct2(doc.JudgedCount, doc.TotalDatasets); math.Abs(doc.Metrics.JudgedRatePct-expected) > 0.01 {
			failed = append(failed, fmt.Sprintf("metrics.judged_rate_pct=%.2f != recomputed=%.2f", doc.Metrics.JudgedRatePct, expected))
		}
		if expected := roundPct2(vc.Healthy, doc.TotalDatasets); math.Abs(doc.Metrics.HealthyRatePct-expected) > 0.01 {
			failed = append(failed, fmt.Sprintf("metrics.healthy_rate_pct=%.2f != recomputed confirmed=%.2f", doc.Metrics.HealthyRatePct, expected))
		}
		if expected := roundPct2(vc.Stalled, doc.TotalDatasets); math.Abs(doc.Metrics.StalledRatePct-expected) > 0.01 {
			failed = append(failed, fmt.Sprintf("metrics.stalled_rate_pct=%.2f != recomputed confirmed=%.2f", doc.Metrics.StalledRatePct, expected))
		}
		if expected := roundPct2(vc.MissingValue, doc.TotalDatasets); math.Abs(doc.Metrics.MissingValueRatePct-expected) > 0.01 {
			failed = append(failed, fmt.Sprintf("metrics.missing_value_rate_pct=%.2f != recomputed=%.2f", doc.Metrics.MissingValueRatePct, expected))
		}
		if expected := roundPct2(doc.Metrics.ConfirmedJudgedCount, doc.TotalDatasets); math.Abs(doc.Metrics.ConfirmedJudgedRatePct-expected) > 0.01 {
			failed = append(failed, fmt.Sprintf("metrics.confirmed_judged_rate_pct=%.2f != recomputed=%.2f", doc.Metrics.ConfirmedJudgedRatePct, expected))
		}
		if expected := roundPct2(doc.Metrics.ConfirmedHealthyCount, doc.TotalDatasets); math.Abs(doc.Metrics.ConfirmedHealthyRatePct-expected) > 0.01 {
			failed = append(failed, fmt.Sprintf("metrics.confirmed_healthy_rate_pct=%.2f != recomputed=%.2f", doc.Metrics.ConfirmedHealthyRatePct, expected))
		}
		if expected := roundPct2(doc.Metrics.ConfirmedStalledCount, doc.TotalDatasets); math.Abs(doc.Metrics.ConfirmedStalledRatePct-expected) > 0.01 {
			failed = append(failed, fmt.Sprintf("metrics.confirmed_stalled_rate_pct=%.2f != recomputed=%.2f", doc.Metrics.ConfirmedStalledRatePct, expected))
		}
		if expected := roundPct2(doc.Metrics.ProvisionalJudgedCount, doc.TotalDatasets); math.Abs(doc.Metrics.ProvisionalJudgedRatePct-expected) > 0.01 {
			failed = append(failed, fmt.Sprintf("metrics.provisional_judged_rate_pct=%.2f != recomputed=%.2f", doc.Metrics.ProvisionalJudgedRatePct, expected))
		}
		if expected := roundPct2(doc.Metrics.ProvisionalHealthyCount, doc.TotalDatasets); math.Abs(doc.Metrics.ProvisionalHealthyRatePct-expected) > 0.01 {
			failed = append(failed, fmt.Sprintf("metrics.provisional_healthy_rate_pct=%.2f != recomputed=%.2f", doc.Metrics.ProvisionalHealthyRatePct, expected))
		}
		if expected := roundPct2(doc.Metrics.ProvisionalStalledCount, doc.TotalDatasets); math.Abs(doc.Metrics.ProvisionalStalledRatePct-expected) > 0.01 {
			failed = append(failed, fmt.Sprintf("metrics.provisional_stalled_rate_pct=%.2f != recomputed=%.2f", doc.Metrics.ProvisionalStalledRatePct, expected))
		}
		if expected := roundPct2(doc.ReprobeSummary.Attempted, doc.TotalDatasets); math.Abs(doc.Metrics.LiveReprobeScopePct-expected) > 0.01 {
			failed = append(failed, fmt.Sprintf("metrics.live_reprobe_scope_pct=%.2f != recomputed=%.2f", doc.Metrics.LiveReprobeScopePct, expected))
		}
	}
	return SpecSweepGateResult{
		Passed:                    len(failed) == 0,
		GeneratedAt:               doc.GeneratedAt,
		FailedChecks:              failed,
		Policy:                    policy,
		GateJudgedPopulation:      doc.GateJudgedPopulation,
		GateConfirmedCount:        doc.Metrics.ConfirmedJudgedCount,
		GateConfirmedRatio:        doc.GateConfirmedRatio,
		FullCatalogConfirmedRatio: doc.FullCatalogConfirmedRatio,
		UnregisteredNotTarget:     doc.UnregisteredNotTarget,
		ProvisionalEstimate:       doc.ProvisionalEstimate,
		DirectBlocked:             doc.DirectBlocked,
	}
}
