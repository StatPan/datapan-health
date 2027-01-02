package health

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/StatPan/datapan-health/schemas"
)

const (
	PipelineJobJudgmentSchemaVersion = "datapan.job-judgment/v1"
	PipelineJobHistorySchemaVersion  = "datapan.pipeline-job-history.v1"

	pipelineJobOutcomeSuccess   = "success"
	pipelineJobOutcomeFailed    = "failed"
	pipelineJobOutcomeCancelled = "cancelled"
	pipelineJobOutcomeScheduled = "scheduled"
	pipelineJobOutcomeMissing   = "missing"
	pipelineJobOutcomeUnknown   = "unknown"

	pipelineStorageVerified      = "verified"
	pipelineStorageMissing       = "missing"
	pipelineStorageMismatch      = "mismatch"
	pipelineStorageNotApplicable = "not_applicable"
	pipelineStorageUnknown       = "unknown"

	pipelineScheduleApprovedActive = "active"
	pipelineScheduleApprovedPaused = "paused"

	pipelineLifecycleRegisteredPaused = "registered_paused"
	pipelineLifecycleActivated        = "activated"
	pipelineLifecyclePausedExpected   = "paused_expected"

	pipelineVerdictHealthy                             = "healthy"
	pipelineVerdictPendingActivation                   = "pending_activation"
	pipelineVerdictAwaitingFirstExecution              = "awaiting_first_execution"
	pipelineVerdictPausedExpected                      = "paused_expected"
	pipelineVerdictPausedUnexpected                    = "paused_unexpected"
	pipelineVerdictExecutionFailed                     = "execution_failed"
	pipelineVerdictExecutionCancelled                  = "execution_cancelled"
	pipelineVerdictExecutionMissing                    = "execution_missing"
	pipelineVerdictExecutionScheduled                  = "execution_scheduled"
	pipelineVerdictExecutionUnknown                    = "execution_unknown"
	pipelineVerdictExecutionSucceededStorageMissing    = "execution_succeeded_storage_missing"
	pipelineVerdictExecutionSucceededZeroRows          = "execution_succeeded_zero_rows"
	pipelineVerdictExecutionSucceededIncompleteOutputs = "execution_succeeded_incomplete_outputs"
	pipelineVerdictCompletenessUnknown                 = "storage_completeness_unknown"
	pipelineVerdictStorageMismatch                     = "storage_mismatch"
	pipelineVerdictStorageNotApplicable                = "storage_not_applicable"
	pipelineVerdictStorageUnknown                      = "storage_unknown"
	pipelineVerdictStorageVerifiedExecutionUnknown     = "storage_verified_execution_unknown"
	pipelineVerdictDataDateStalled                     = "data_date_stalled"
	pipelineVerdictDataDateMissing                     = "data_date_missing"
	pipelineVerdictDataDateBaselineMissing             = "data_date_baseline_missing"
	pipelineReasonDataDateBaselineOutsideCoverage      = "data_date_baseline_outside_coverage"
	pipelineReasonRecoveryStorageUnverifiedOutside     = "recovery_storage_unverified_outside_coverage"
	pipelineVerdictStale                               = "stale"
	pipelineVerdictInvalid                             = "invalid"
	pipelineVerdictRecordMissing                       = "record_missing"
	pipelineVerdictRecovered                           = "recovered"
	pipelineVerdictScheduleHistoryUnknown              = "schedule_history_unknown"
	pipelineVerdictRecoveryLinkMissing                 = "recovery_link_missing"
	pipelineVerdictRecoveryLinkMismatch                = "recovery_link_mismatch"
	pipelineVerdictRecoveryStorageUnverified           = "recovery_storage_unverified"
	pipelineVerdictRecoveryScopeUnknown                = "recovery_scope_unknown"
	pipelineVerdictMissingExecutionFilled              = "missing_execution_filled"

	pipelineFailureProviderRateLimited   = "provider_rate_limited"
	pipelineFailureProviderUnavailable   = "provider_unavailable"
	pipelineFailureProviderTimeout       = "provider_timeout"
	pipelineFailureProviderContractError = "provider_contract_error"
	pipelineFailureRunnerTimeout         = "runner_timeout"
	pipelineFailureRunnerInterrupted     = "runner_interrupted"
	pipelineFailureRunnerError           = "runner_error"
	pipelineFailureStorageMissing        = "storage_missing"
	pipelineFailureStorageMismatch       = "storage_mismatch"
	pipelineFailureZeroRows              = "zero_rows"
	pipelineFailureIncompleteOutputs     = "incomplete_outputs"
	pipelineFailureScheduleMissing       = "schedule_missing"
	pipelineFailureUnknown               = "unknown"

	maxPipelineHistoryWindow     = 31 * 24 * time.Hour
	maxPipelineHistoryEvents     = 200
	defaultPipelineHistoryEvents = 100
	maxPipelineHistoryRows       = 5000
	maxPipelineJudgmentBytes     = 32 * 1024
)

var (
	ErrPipelineJobJudgmentInvalid  = errors.New("pipeline job judgment invalid")
	ErrPipelineJudgmentUnavailable = errors.New("pipeline job judgment history unavailable")
	ErrPipelineHistoryQueryInvalid = errors.New("invalid pipeline history query")
	ErrPipelineHistoryTooBroad     = errors.New("pipeline history query too broad")

	pipelineJobIdentifierPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._:-]{0,127}$`)
	pipelineJobNamePattern       = regexp.MustCompile(`^[a-z][a-z0-9_]{1,127}$`)
	pipelineJobDomainPattern     = regexp.MustCompile(`^[a-z][a-z0-9_]{1,63}$`)
	pipelineJobSlotPattern       = regexp.MustCompile(`^[0-9]{8}T[0-9]{4}Z$`)
	pipelineJobSHA256Pattern     = regexp.MustCompile(`^[0-9a-f]{64}$`)
	pipelineJobDatePattern       = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}$`)
	pipelineFailureReasonPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9 _,-]{0,159}$`)
)

type pipelineJobSchedulePeriod struct {
	cron          string
	timezone      string
	effectiveFrom time.Time
	effectiveTo   *time.Time // exclusive; nil means open-ended
}

type pipelineJobDefinition struct {
	domain             string
	paused             bool
	expectedOutputs    int
	referenceCycleStep int           // hours; 0 means the scheduled time is the target reference time
	referenceCycleLag  time.Duration // lag from scheduled run time to the source reference cycle
	schedules          []pipelineJobSchedulePeriod
}

// pipelineScheduleHistoryStart is the earliest time for which the pinned
// schedule history is known. Read-only Prefect metadata observed on
// 2027-01-02 shows all 27 scheduled deployments created on 2026-12-23 around
// 07:20 UTC; before that point the schedule history is unknown and must be
// reported as unknown rather than evaluated against the current cron.
var pipelineScheduleHistoryStart = time.Date(2026, 12, 23, 7, 21, 0, 0, time.UTC)

// Prefect auto-scheduled flow runs show research_paper_collection on
// 2026-12-24..29 at 06:00 UTC and from 2026-12-30 at 06:23 UTC; the other 26
// jobs kept one time-of-day throughout the observed 2026-12-23..2027-01-02
// period. The schedule row was recreated for all deployments on 2026-12-30
// with the same cron/timezone except for this documented research change.
var pipelineResearchNewScheduleFrom = time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC)

func pipelineSingleSchedule(cron, timezone string) []pipelineJobSchedulePeriod {
	return []pipelineJobSchedulePeriod{{
		cron:          cron,
		timezone:      timezone,
		effectiveFrom: pipelineScheduleHistoryStart,
	}}
}

func pipelineRecoverySchedule() []pipelineJobSchedulePeriod {
	oldEnd := pipelineResearchNewScheduleFrom
	return []pipelineJobSchedulePeriod{
		{
			cron:          "0 6 * * *",
			timezone:      "UTC",
			effectiveFrom: pipelineScheduleHistoryStart,
			effectiveTo:   &oldEnd,
		},
		{
			cron:          "23 6 * * *",
			timezone:      "UTC",
			effectiveFrom: pipelineResearchNewScheduleFrom,
		},
	}
}

func (d pipelineJobDefinition) currentSchedule() pipelineJobSchedulePeriod {
	if len(d.schedules) == 0 {
		return pipelineJobSchedulePeriod{}
	}
	return d.schedules[len(d.schedules)-1]
}

func (d pipelineJobDefinition) scheduleAt(t time.Time) (pipelineJobSchedulePeriod, bool) {
	t = t.UTC()
	for _, period := range d.schedules {
		if t.Before(period.effectiveFrom) {
			continue
		}
		if period.effectiveTo != nil && !t.Before(*period.effectiveTo) {
			continue
		}
		return period, true
	}
	return pipelineJobSchedulePeriod{}, false
}

func (d pipelineJobDefinition) historyKnownFrom() time.Time {
	if len(d.schedules) == 0 {
		return time.Time{}
	}
	earliest := d.schedules[0].effectiveFrom
	for _, period := range d.schedules[1:] {
		if period.effectiveFrom.Before(earliest) {
			earliest = period.effectiveFrom
		}
	}
	return earliest
}

// pipelineScheduledJobDefinitions is the pinned 27-job scheduled population.
// Schedule-less observe jobs are deliberately absent from this map and are
// ignored by the reader/evaluator. The three paused jobs never count as
// healthy or failed.
var pipelineScheduledJobDefinitions = map[string]pipelineJobDefinition{
	// assembly
	"peti_disclosure": {domain: "assembly", expectedOutputs: 1, schedules: pipelineSingleSchedule("0 16 * * 0", "UTC")},
	// legal
	"legal_lawpy_surface": {domain: "legal", expectedOutputs: 1, schedules: pipelineSingleSchedule("15 3 * * *", "Asia/Seoul")},
	// camping
	"camping_api_facade_contract":              {domain: "camping", paused: true, expectedOutputs: 1, schedules: pipelineSingleSchedule("30 4 * * *", "Asia/Seoul")},
	"camping_gocamping_public_html_collection": {domain: "camping", expectedOutputs: 1, schedules: pipelineSingleSchedule("30 23 * * 0", "Asia/Seoul")},
	"camping_gocamping_raw_collection":         {domain: "camping", expectedOutputs: 1, schedules: pipelineSingleSchedule("20 4 * * *", "Asia/Seoul")},
	// fsc
	"fsc_bs_collection":                 {domain: "fsc", expectedOutputs: 1, schedules: pipelineSingleSchedule("0 17 * * 1-5", "Asia/Seoul")},
	"fsc_corp_outline_collection":       {domain: "fsc", expectedOutputs: 1, schedules: pipelineSingleSchedule("0 14 * * 1-5", "Asia/Seoul")},
	"fsc_inco_stat_collection":          {domain: "fsc", expectedOutputs: 1, schedules: pipelineSingleSchedule("0 16 * * 1-5", "Asia/Seoul")},
	"fsc_stock_market_index_collection": {domain: "fsc", expectedOutputs: 1, schedules: pipelineSingleSchedule("0 14 * * 1-5", "Asia/Seoul")},
	"fsc_stock_price_collection":        {domain: "fsc", expectedOutputs: 1, schedules: pipelineSingleSchedule("0 14 * * 2-6", "Asia/Seoul")},
	"fsc_summ_fina_stat_collection":     {domain: "fsc", expectedOutputs: 1, schedules: pipelineSingleSchedule("0 15 * * 1-5", "Asia/Seoul")},
	"krx_listed_info_collection":        {domain: "fsc", expectedOutputs: 1, schedules: pipelineSingleSchedule("0 6 * * 1-5", "Asia/Seoul")},
	"yfinance_stock_price_collection":   {domain: "fsc", expectedOutputs: 1, schedules: pipelineSingleSchedule("0 2 * * *", "Asia/Seoul")},
	// macro
	"china_nbs_macro_collection":          {domain: "macro", expectedOutputs: 1, schedules: pipelineSingleSchedule("30 9 * * *", "UTC")},
	"ecos_macro_collection":               {domain: "macro", expectedOutputs: 1, schedules: pipelineSingleSchedule("0 10 * * *", "UTC")},
	"fred_macro_collection":               {domain: "macro", expectedOutputs: 1, schedules: pipelineSingleSchedule("30 8 * * *", "UTC")},
	"kofia_market_flow_collection":        {domain: "macro", expectedOutputs: 1, schedules: pipelineSingleSchedule("0 19 * * 1-5", "UTC")},
	"kosis_industry_collection":           {domain: "macro", expectedOutputs: 1, schedules: pipelineSingleSchedule("0 9 28-31 * *", "Asia/Seoul")},
	"macro_daily_pulse":                   {domain: "macro", expectedOutputs: 1, schedules: pipelineSingleSchedule("0 20 * * 1-5", "Asia/Seoul")},
	"macro_regime_analysis":               {domain: "macro", paused: true, expectedOutputs: 1, schedules: pipelineSingleSchedule("0 21 * * 0", "Asia/Seoul")},
	"semiconductor_proxy_fred_collection": {domain: "macro", expectedOutputs: 1, schedules: pipelineSingleSchedule("40 8 * * *", "UTC")},
	"yfinance_macro_collection":           {domain: "macro", expectedOutputs: 1, schedules: pipelineSingleSchedule("0 8 * * 1-6", "Asia/Seoul")},
	// weather
	"weather_ecmwf_forecast_collection": {domain: "weather", expectedOutputs: 3, referenceCycleStep: 6, referenceCycleLag: 8*time.Hour + 30*time.Minute, schedules: pipelineSingleSchedule("30 2,8,14,20 * * *", "UTC")},
	"weather_ecmwf_publication_quality": {domain: "weather", paused: true, expectedOutputs: 1, schedules: pipelineSingleSchedule("0 3,9,15,21 * * *", "UTC")},
	// other agreed domains (history only; public 5-domain response stays fixed)
	"realestate_apt_trade_collection": {domain: "realestate", expectedOutputs: 1, schedules: pipelineSingleSchedule("0 6 10 * *", "UTC")},
	"research_paper_collection":       {domain: "research", expectedOutputs: 1, schedules: pipelineRecoverySchedule()},
	"support_program_collection":      {domain: "support", expectedOutputs: 1, schedules: pipelineSingleSchedule("0 1 * * *", "Asia/Seoul")},
}

var pipelineKnownJobDomains = map[string]bool{
	"assembly": true, "camping": true, "fsc": true, "macro": true, "weather": true,
	"legal": true, "realestate": true, "research": true, "support": true,
}

type PipelineJobExecution struct {
	FlowRunID     string
	StateName     string
	StateType     string
	Outcome       string
	ScheduledFor  *time.Time
	StartedAt     *time.Time
	EndedAt       *time.Time
	AutoScheduled *bool
}

type PipelineJobStorage struct {
	Status          string
	ReceiptKind     string
	ReceiptSHA256   string
	StoredAt        *time.Time
	Rows            *int64
	LocationClass   string
	ExpectedOutputs *int64
	CompleteOutputs *int64
	ZeroRowOutputs  *int64
}

type PipelineJobData struct {
	AsOf                *time.Time
	AsOfBasis           string
	RowCount            *int64
	ReferenceTimes      []time.Time
	ReferenceTimesKnown bool
	CollectionComplete  *bool
	CollectionStatus    string
	RowCountSharpDrop   *bool
	RowCountDropBasis   string
	DateGroups          []PipelineJobDateGroup
}

type PipelineJobSchedule struct {
	Cron             string
	Timezone         string
	ApprovedState    string
	DeploymentPaused bool
	ScheduleActive   bool
	Lifecycle        string
	ActivatedAt      *time.Time
}

type PipelineJobValidity struct {
	FreshnessValidUntil *time.Time
	GraceSeconds        *int64
	NextScheduledAt     *time.Time
}

type PipelineJobFailure struct {
	OriginalExecutionID string
	Classification      string
	Reason              string
}

type PipelineJobRecovery struct {
	RecoveryExecutionID        string
	OriginalFailureExecutionID string
	OriginalSlot               string
	OriginalSlotTime           time.Time
	StoredOriginalSlot         string
}

type PipelineJobJudgment struct {
	SchemaVersion    string
	JudgmentID       string
	Job              string
	FlowName         string
	DeploymentName   string
	Domain           string
	Slot             string
	SlotTime         time.Time
	ObservedAt       time.Time
	DeclaredVerdict  string
	Execution        PipelineJobExecution
	Storage          PipelineJobStorage
	Data             PipelineJobData
	Schedule         PipelineJobSchedule
	Validity         PipelineJobValidity
	Failure          *PipelineJobFailure
	Recovery         *PipelineJobRecovery
	Previous         *PipelineJobJudgment
	BaselineApproval *PipelineBaselineApproval
	merged           *pipelineMergedMetadata
}

type pipelineJobExecutionWire struct {
	FlowRunID     *string `json:"flow_run_id"`
	StateName     *string `json:"state_name"`
	StateType     *string `json:"state_type"`
	Outcome       string  `json:"outcome"`
	ScheduledFor  *string `json:"scheduled_for"`
	StartedAt     *string `json:"started_at"`
	EndedAt       *string `json:"ended_at"`
	AutoScheduled *bool   `json:"auto_scheduled"`
}

type pipelineJobStorageWire struct {
	Status          string  `json:"status"`
	ReceiptKind     *string `json:"receipt_kind"`
	ReceiptSHA256   *string `json:"receipt_sha256"`
	StoredAt        *string `json:"stored_at"`
	Rows            *int64  `json:"rows"`
	LocationClass   *string `json:"location_class"`
	ExpectedOutputs *int64  `json:"expected_outputs"`
	CompleteOutputs *int64  `json:"complete_outputs"`
	ZeroRowOutputs  *int64  `json:"zero_row_outputs"`
}

type pipelineJobDataWire struct {
	AsOf           *string   `json:"as_of"`
	AsOfBasis      *string   `json:"as_of_basis"`
	RowCount       *int64    `json:"row_count"`
	ReferenceTimes *[]string `json:"reference_times"`
}

type pipelineJobScheduleWire struct {
	Cron             string  `json:"cron"`
	Timezone         string  `json:"timezone"`
	ApprovedState    string  `json:"approved_state"`
	DeploymentPaused bool    `json:"deployment_paused"`
	ScheduleActive   bool    `json:"schedule_active"`
	Lifecycle        string  `json:"lifecycle"`
	ActivatedAt      *string `json:"activated_at"`
}

type pipelineJobValidityWire struct {
	FreshnessValidUntil *string `json:"freshness_valid_until"`
	GraceSeconds        *int64  `json:"grace_seconds"`
	NextScheduledAt     *string `json:"next_scheduled_at"`
}

type pipelineJobFailureWire struct {
	OriginalExecutionID string `json:"original_execution_id"`
	Classification      string `json:"classification"`
	Reason              string `json:"reason"`
}

type pipelineJobRecoveryWire struct {
	RecoveryExecutionID        string `json:"recovery_execution_id"`
	OriginalFailureExecutionID string `json:"original_failure_execution_id"`
	OriginalSlot               string `json:"original_slot"`
	StoredOriginalSlot         string `json:"stored_original_slot"`
}

type pipelineJobJudgmentWire struct {
	Schema         string                   `json:"schema"`
	JudgmentID     string                   `json:"judgment_id"`
	Job            string                   `json:"job"`
	FlowName       string                   `json:"flow_name"`
	DeploymentName string                   `json:"deployment_name"`
	Domain         string                   `json:"domain"`
	Slot           string                   `json:"slot"`
	ObservedAt     string                   `json:"observed_at"`
	Verdict        *string                  `json:"verdict"`
	Execution      pipelineJobExecutionWire `json:"execution"`
	Storage        pipelineJobStorageWire   `json:"storage"`
	Data           pipelineJobDataWire      `json:"data"`
	Schedule       pipelineJobScheduleWire  `json:"schedule"`
	Validity       pipelineJobValidityWire  `json:"validity"`
	Failure        *pipelineJobFailureWire  `json:"failure"`
	Recovery       *pipelineJobRecoveryWire `json:"recovery"`
}

func pipelineJudgmentInvalid(reason string) error {
	return fmt.Errorf("%w: %s", ErrPipelineJobJudgmentInvalid, reason)
}

func parsePipelineRFC3339UTC(raw string) (time.Time, bool) {
	value := strings.TrimSpace(raw)
	if value == "" {
		return time.Time{}, false
	}
	parsed, err := time.Parse(time.RFC3339, value)
	if err != nil {
		return time.Time{}, false
	}
	// Z, +00:00, and +09:00 notations of the same instant all normalize to the
	// same UTC timestamp before grouping, sorting, and interval comparison.
	return parsed.UTC(), true
}

func parseOptionalPipelineRFC3339UTC(raw *string) (*time.Time, error) {
	if raw == nil || strings.TrimSpace(*raw) == "" {
		return nil, nil
	}
	parsed, ok := parsePipelineRFC3339UTC(*raw)
	if !ok {
		return nil, pipelineJudgmentInvalid("invalid_timestamp")
	}
	return &parsed, nil
}

func parseOptionalPipelineDate(raw *string) (*time.Time, error) {
	if raw == nil || strings.TrimSpace(*raw) == "" {
		return nil, nil
	}
	value := strings.TrimSpace(*raw)
	if !pipelineJobDatePattern.MatchString(value) {
		return nil, pipelineJudgmentInvalid("invalid_date")
	}
	parsed, err := time.Parse("2006-01-02", value)
	if err != nil {
		return nil, pipelineJudgmentInvalid("invalid_date")
	}
	parsed = parsed.UTC()
	return &parsed, nil
}

func parsePipelineJobSlot(raw string) (time.Time, error) {
	if !pipelineJobSlotPattern.MatchString(raw) {
		return time.Time{}, pipelineJudgmentInvalid("invalid_slot")
	}
	parsed, err := time.Parse("20060102T1504Z", raw)
	if err != nil {
		return time.Time{}, pipelineJudgmentInvalid("invalid_slot")
	}
	return parsed.UTC(), nil
}

func normalizeOptionalPipelineString(raw *string) string {
	if raw == nil {
		return ""
	}
	return strings.TrimSpace(*raw)
}

func pipelineFailureClassifications() map[string]bool {
	return map[string]bool{
		pipelineFailureProviderRateLimited:   true,
		pipelineFailureProviderUnavailable:   true,
		pipelineFailureProviderTimeout:       true,
		pipelineFailureProviderContractError: true,
		pipelineFailureRunnerTimeout:         true,
		pipelineFailureRunnerInterrupted:     true,
		pipelineFailureRunnerError:           true,
		pipelineFailureStorageMissing:        true,
		pipelineFailureStorageMismatch:       true,
		pipelineFailureZeroRows:              true,
		pipelineFailureIncompleteOutputs:     true,
		pipelineFailureScheduleMissing:       true,
		pipelineFailureUnknown:               true,
	}
}

func validatePipelineJobAllowedStrings() map[string]bool {
	return map[string]bool{
		"publish": true, "domestic": true,
		"hf_bucket": true, "hf_dataset": true, "domestic_protected": true,
	}
}

func ParsePipelineJobJudgmentJSON(raw []byte) (*PipelineJobJudgment, error) {
	if len(raw) == 0 || len(raw) > 128*1024 {
		return nil, pipelineJudgmentInvalid("invalid_size")
	}
	if isPipelineJobJudgmentSchemaV2(raw) {
		return parsePipelineJobJudgmentV2JSON(raw)
	}
	if len(raw) > maxPipelineJudgmentBytes {
		return nil, pipelineJudgmentInvalid("invalid_size")
	}
	if err := schemas.ValidateJobJudgmentV1(raw); err != nil {
		return nil, pipelineJudgmentInvalid("schema")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var wire pipelineJobJudgmentWire
	if err := dec.Decode(&wire); err != nil {
		return nil, pipelineJudgmentInvalid("invalid_json")
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, pipelineJudgmentInvalid("invalid_json")
	}
	if wire.Schema != PipelineJobJudgmentSchemaVersion {
		return nil, pipelineJudgmentInvalid("invalid_schema")
	}
	if !pipelineJobIdentifierPattern.MatchString(wire.JudgmentID) {
		return nil, pipelineJudgmentInvalid("invalid_judgment_id")
	}
	if !pipelineJobNamePattern.MatchString(wire.Job) {
		return nil, pipelineJudgmentInvalid("invalid_job")
	}
	definition, knownJob := pipelineScheduledJobDefinitions[wire.Job]
	if !knownJob {
		return nil, pipelineJudgmentInvalid("unknown_job")
	}
	if !pipelineJobDomainPattern.MatchString(wire.Domain) || wire.Domain != definition.domain {
		return nil, pipelineJudgmentInvalid("invalid_domain")
	}
	if !wire.DomainAllowed() {
		return nil, pipelineJudgmentInvalid("invalid_domain")
	}
	if !pipelineJobIdentifierPattern.MatchString(wire.FlowName) || !pipelineJobIdentifierPattern.MatchString(wire.DeploymentName) {
		return nil, pipelineJudgmentInvalid("invalid_deployment_identity")
	}
	slotTime, err := parsePipelineJobSlot(wire.Slot)
	if err != nil {
		return nil, err
	}
	observedAt, ok := parsePipelineRFC3339UTC(wire.ObservedAt)
	if !ok {
		return nil, pipelineJudgmentInvalid("invalid_observed_at")
	}

	execution, err := parsePipelineJobExecutionWire(wire.Execution)
	if err != nil {
		return nil, err
	}
	storage, err := parsePipelineJobStorageWire(wire.Storage)
	if err != nil {
		return nil, err
	}
	data, err := parsePipelineJobDataWire(wire.Data)
	if err != nil {
		return nil, err
	}
	schedule, err := parsePipelineJobScheduleWire(wire.Schedule)
	if err != nil {
		return nil, err
	}
	if err := validatePipelineJobScheduleAgainstRoster(definition, slotTime, schedule); err != nil {
		return nil, err
	}
	validity, err := parsePipelineJobValidityWire(wire.Validity)
	if err != nil {
		return nil, err
	}
	failure, err := parsePipelineJobFailureWire(wire.Failure, execution)
	if err != nil {
		return nil, err
	}
	recovery, err := parsePipelineJobRecoveryWire(wire.Recovery, execution, failure, slotTime)
	if err != nil {
		return nil, err
	}
	return &PipelineJobJudgment{
		SchemaVersion:   PipelineJobJudgmentSchemaVersion,
		JudgmentID:      wire.JudgmentID,
		Job:             wire.Job,
		FlowName:        wire.FlowName,
		DeploymentName:  wire.DeploymentName,
		Domain:          wire.Domain,
		Slot:            wire.Slot,
		SlotTime:        slotTime,
		ObservedAt:      observedAt,
		DeclaredVerdict: normalizeOptionalPipelineString(wire.Verdict),
		Execution:       execution,
		Storage:         storage,
		Data:            data,
		Schedule:        schedule,
		Validity:        validity,
		Failure:         failure,
		Recovery:        recovery,
	}, nil
}

func (w pipelineJobJudgmentWire) DomainAllowed() bool {
	return pipelineKnownJobDomains[w.Domain]
}

func parsePipelineJobExecutionWire(wire pipelineJobExecutionWire) (PipelineJobExecution, error) {
	switch wire.Outcome {
	case pipelineJobOutcomeSuccess, pipelineJobOutcomeFailed, pipelineJobOutcomeCancelled,
		pipelineJobOutcomeScheduled, pipelineJobOutcomeMissing, pipelineJobOutcomeUnknown:
	default:
		return PipelineJobExecution{}, pipelineJudgmentInvalid("invalid_execution_outcome")
	}
	for _, value := range []*string{wire.FlowRunID, wire.StateName, wire.StateType} {
		if value != nil && len(*value) > 256 {
			return PipelineJobExecution{}, pipelineJudgmentInvalid("invalid_execution_field")
		}
	}
	scheduledFor, err := parseOptionalPipelineRFC3339UTC(wire.ScheduledFor)
	if err != nil {
		return PipelineJobExecution{}, err
	}
	startedAt, err := parseOptionalPipelineRFC3339UTC(wire.StartedAt)
	if err != nil {
		return PipelineJobExecution{}, err
	}
	endedAt, err := parseOptionalPipelineRFC3339UTC(wire.EndedAt)
	if err != nil {
		return PipelineJobExecution{}, err
	}
	if startedAt != nil && endedAt != nil && endedAt.Before(*startedAt) {
		return PipelineJobExecution{}, pipelineJudgmentInvalid("invalid_execution_times")
	}
	return PipelineJobExecution{
		FlowRunID:     normalizeOptionalPipelineString(wire.FlowRunID),
		StateName:     normalizeOptionalPipelineString(wire.StateName),
		StateType:     normalizeOptionalPipelineString(wire.StateType),
		Outcome:       wire.Outcome,
		ScheduledFor:  scheduledFor,
		StartedAt:     startedAt,
		EndedAt:       endedAt,
		AutoScheduled: wire.AutoScheduled,
	}, nil
}

func parsePipelineJobStorageWire(wire pipelineJobStorageWire) (PipelineJobStorage, error) {
	switch wire.Status {
	case pipelineStorageVerified, pipelineStorageMissing, pipelineStorageMismatch,
		pipelineStorageNotApplicable, pipelineStorageUnknown:
	default:
		return PipelineJobStorage{}, pipelineJudgmentInvalid("invalid_storage_status")
	}
	allowedStrings := validatePipelineJobAllowedStrings()
	receiptKind := normalizeOptionalPipelineString(wire.ReceiptKind)
	if receiptKind != "" && (receiptKind != "publish" && receiptKind != "domestic") {
		return PipelineJobStorage{}, pipelineJudgmentInvalid("invalid_storage_receipt_kind")
	}
	receiptSHA := normalizeOptionalPipelineString(wire.ReceiptSHA256)
	if receiptSHA != "" && !pipelineJobSHA256Pattern.MatchString(receiptSHA) {
		return PipelineJobStorage{}, pipelineJudgmentInvalid("invalid_storage_hash")
	}
	locationClass := normalizeOptionalPipelineString(wire.LocationClass)
	if locationClass != "" && !allowedStrings[locationClass] {
		return PipelineJobStorage{}, pipelineJudgmentInvalid("invalid_storage_location_class")
	}
	storedAt, err := parseOptionalPipelineRFC3339UTC(wire.StoredAt)
	if err != nil {
		return PipelineJobStorage{}, err
	}
	if wire.Rows != nil && *wire.Rows < 0 {
		return PipelineJobStorage{}, pipelineJudgmentInvalid("invalid_storage_rows")
	}
	if wire.Status == pipelineStorageVerified {
		if storedAt == nil || receiptSHA == "" || wire.Rows == nil || locationClass == "" {
			return PipelineJobStorage{}, pipelineJudgmentInvalid("incomplete_verified_storage")
		}
	}
	for _, value := range []*int64{wire.ExpectedOutputs, wire.CompleteOutputs, wire.ZeroRowOutputs} {
		if value != nil && *value < 0 {
			return PipelineJobStorage{}, pipelineJudgmentInvalid("invalid_storage_outputs")
		}
	}
	if wire.ExpectedOutputs != nil && *wire.ExpectedOutputs == 0 {
		return PipelineJobStorage{}, pipelineJudgmentInvalid("invalid_storage_outputs")
	}
	if wire.ExpectedOutputs != nil && wire.CompleteOutputs != nil && *wire.CompleteOutputs > *wire.ExpectedOutputs {
		return PipelineJobStorage{}, pipelineJudgmentInvalid("invalid_storage_outputs")
	}
	if wire.ExpectedOutputs != nil && wire.ZeroRowOutputs != nil && *wire.ZeroRowOutputs > *wire.ExpectedOutputs {
		return PipelineJobStorage{}, pipelineJudgmentInvalid("invalid_storage_outputs")
	}
	return PipelineJobStorage{
		Status:          wire.Status,
		ReceiptKind:     receiptKind,
		ReceiptSHA256:   receiptSHA,
		StoredAt:        storedAt,
		Rows:            wire.Rows,
		LocationClass:   locationClass,
		ExpectedOutputs: wire.ExpectedOutputs,
		CompleteOutputs: wire.CompleteOutputs,
		ZeroRowOutputs:  wire.ZeroRowOutputs,
	}, nil
}

func parsePipelineJobDataWire(wire pipelineJobDataWire) (PipelineJobData, error) {
	asOf, err := parseOptionalPipelineDate(wire.AsOf)
	if err != nil {
		return PipelineJobData{}, err
	}
	basis := normalizeOptionalPipelineString(wire.AsOfBasis)
	if len(basis) > 128 {
		return PipelineJobData{}, pipelineJudgmentInvalid("invalid_data_as_of_basis")
	}
	if wire.RowCount != nil && *wire.RowCount < 0 {
		return PipelineJobData{}, pipelineJudgmentInvalid("invalid_data_row_count")
	}
	data := PipelineJobData{AsOf: asOf, AsOfBasis: basis, RowCount: wire.RowCount}
	if wire.ReferenceTimes != nil {
		if len(*wire.ReferenceTimes) > 64 {
			return PipelineJobData{}, pipelineJudgmentInvalid("invalid_data_reference_times")
		}
		data.ReferenceTimesKnown = true
		seen := make(map[time.Time]bool, len(*wire.ReferenceTimes))
		for _, raw := range *wire.ReferenceTimes {
			parsed, ok := parsePipelineRFC3339UTC(raw)
			if !ok {
				return PipelineJobData{}, pipelineJudgmentInvalid("invalid_data_reference_times")
			}
			if seen[parsed] {
				return PipelineJobData{}, pipelineJudgmentInvalid("invalid_data_reference_times")
			}
			seen[parsed] = true
			data.ReferenceTimes = append(data.ReferenceTimes, parsed)
		}
	}
	return data, nil
}

func parsePipelineJobScheduleWire(wire pipelineJobScheduleWire) (PipelineJobSchedule, error) {
	if strings.TrimSpace(wire.Cron) == "" || len(wire.Cron) > 128 {
		return PipelineJobSchedule{}, pipelineJudgmentInvalid("invalid_schedule_cron")
	}
	if strings.TrimSpace(wire.Timezone) == "" || len(wire.Timezone) > 64 {
		return PipelineJobSchedule{}, pipelineJudgmentInvalid("invalid_schedule_timezone")
	}
	if wire.ApprovedState != pipelineScheduleApprovedActive && wire.ApprovedState != pipelineScheduleApprovedPaused {
		return PipelineJobSchedule{}, pipelineJudgmentInvalid("invalid_schedule_approved_state")
	}
	switch wire.Lifecycle {
	case pipelineLifecycleRegisteredPaused, pipelineLifecycleActivated, pipelineLifecyclePausedExpected:
	default:
		return PipelineJobSchedule{}, pipelineJudgmentInvalid("invalid_schedule_lifecycle")
	}
	activatedAt, err := parseOptionalPipelineRFC3339UTC(wire.ActivatedAt)
	if err != nil {
		return PipelineJobSchedule{}, err
	}
	if wire.Lifecycle == pipelineLifecycleActivated && activatedAt == nil {
		return PipelineJobSchedule{}, pipelineJudgmentInvalid("missing_activated_at")
	}
	return PipelineJobSchedule{
		Cron:             strings.TrimSpace(wire.Cron),
		Timezone:         strings.TrimSpace(wire.Timezone),
		ApprovedState:    wire.ApprovedState,
		DeploymentPaused: wire.DeploymentPaused,
		ScheduleActive:   wire.ScheduleActive,
		Lifecycle:        wire.Lifecycle,
		ActivatedAt:      activatedAt,
	}, nil
}

func parsePipelineJobValidityWire(wire pipelineJobValidityWire) (PipelineJobValidity, error) {
	validUntil, err := parseOptionalPipelineRFC3339UTC(wire.FreshnessValidUntil)
	if err != nil {
		return PipelineJobValidity{}, err
	}
	nextScheduled, err := parseOptionalPipelineRFC3339UTC(wire.NextScheduledAt)
	if err != nil {
		return PipelineJobValidity{}, err
	}
	if wire.GraceSeconds != nil && *wire.GraceSeconds < 0 {
		return PipelineJobValidity{}, pipelineJudgmentInvalid("invalid_grace_seconds")
	}
	return PipelineJobValidity{
		FreshnessValidUntil: validUntil,
		GraceSeconds:        wire.GraceSeconds,
		NextScheduledAt:     nextScheduled,
	}, nil
}

func parsePipelineJobFailureWire(wire *pipelineJobFailureWire, execution PipelineJobExecution) (*PipelineJobFailure, error) {
	if wire == nil {
		if execution.Outcome == pipelineJobOutcomeFailed || execution.Outcome == pipelineJobOutcomeCancelled {
			return nil, pipelineJudgmentInvalid("missing_failure_cause")
		}
		return nil, nil
	}
	originalID := strings.TrimSpace(wire.OriginalExecutionID)
	classification := strings.TrimSpace(wire.Classification)
	reason := strings.TrimSpace(wire.Reason)
	if !pipelineJobIdentifierPattern.MatchString(originalID) || execution.FlowRunID == "" || originalID != execution.FlowRunID {
		return nil, pipelineJudgmentInvalid("invalid_failure_original_execution_id")
	}
	if !pipelineFailureClassifications()[classification] {
		return nil, pipelineJudgmentInvalid("invalid_failure_classification")
	}
	if !pipelineFailureReasonPattern.MatchString(reason) {
		return nil, pipelineJudgmentInvalid("invalid_failure_reason")
	}
	return &PipelineJobFailure{OriginalExecutionID: originalID, Classification: classification, Reason: reason}, nil
}

func parsePipelineJobRecoveryWire(wire *pipelineJobRecoveryWire, execution PipelineJobExecution, failure *PipelineJobFailure, slotTime time.Time) (*PipelineJobRecovery, error) {
	if wire == nil {
		return nil, nil
	}
	if failure != nil {
		return nil, pipelineJudgmentInvalid("conflicting_failure_and_recovery")
	}
	if execution.Outcome != pipelineJobOutcomeSuccess {
		return nil, pipelineJudgmentInvalid("recovery_requires_success")
	}
	recoveryID := strings.TrimSpace(wire.RecoveryExecutionID)
	originalFailureID := strings.TrimSpace(wire.OriginalFailureExecutionID)
	originalSlot := strings.TrimSpace(wire.OriginalSlot)
	storedOriginalSlot := strings.TrimSpace(wire.StoredOriginalSlot)
	if !pipelineJobIdentifierPattern.MatchString(recoveryID) || execution.FlowRunID == "" || recoveryID != execution.FlowRunID {
		return nil, pipelineJudgmentInvalid("invalid_recovery_execution_id")
	}
	if originalFailureID != "" {
		if !pipelineJobIdentifierPattern.MatchString(originalFailureID) || originalFailureID == recoveryID {
			return nil, pipelineJudgmentInvalid("invalid_recovery_original_failure_id")
		}
	}
	originalSlotTime, err := parsePipelineJobSlot(originalSlot)
	if err != nil {
		return nil, pipelineJudgmentInvalid("invalid_recovery_original_slot")
	}
	if storedOriginalSlot != "" {
		if _, err := parsePipelineJobSlot(storedOriginalSlot); err != nil {
			return nil, pipelineJudgmentInvalid("invalid_recovery_stored_original_slot")
		}
	}
	return &PipelineJobRecovery{
		RecoveryExecutionID:        recoveryID,
		OriginalFailureExecutionID: originalFailureID,
		OriginalSlot:               originalSlot,
		OriginalSlotTime:           originalSlotTime,
		StoredOriginalSlot:         storedOriginalSlot,
	}, nil
}

func validatePipelineJobScheduleAgainstRoster(definition pipelineJobDefinition, slotTime time.Time, schedule PipelineJobSchedule) error {
	if period, ok := definition.scheduleAt(slotTime); ok {
		if schedule.Cron != period.cron || schedule.Timezone != period.timezone {
			return pipelineJudgmentInvalid("schedule_roster_mismatch")
		}
	} else {
		matchedAnyPeriod := false
		for _, period := range definition.schedules {
			if schedule.Cron == period.cron && schedule.Timezone == period.timezone {
				matchedAnyPeriod = true
				break
			}
		}
		if !matchedAnyPeriod {
			return pipelineJudgmentInvalid("schedule_roster_mismatch")
		}
	}
	if definition.paused {
		if schedule.ApprovedState != pipelineScheduleApprovedPaused || schedule.Lifecycle != pipelineLifecyclePausedExpected {
			return pipelineJudgmentInvalid("paused_schedule_mismatch")
		}
	} else {
		if schedule.ApprovedState != pipelineScheduleApprovedActive {
			return pipelineJudgmentInvalid("active_schedule_mismatch")
		}
		switch schedule.Lifecycle {
		case pipelineLifecycleRegisteredPaused:
			if !schedule.DeploymentPaused {
				return pipelineJudgmentInvalid("registered_paused_flag_mismatch")
			}
		case pipelineLifecycleActivated:
			if schedule.DeploymentPaused {
				return pipelineJudgmentInvalid("activated_paused_flag_mismatch")
			}
		case pipelineLifecyclePausedExpected:
			return pipelineJudgmentInvalid("active_schedule_paused_expected")
		}
	}
	return nil
}

// PipelineJobHistoryQuery is the bounded private history query. From and To
// are inclusive evaluation/observation timestamps.
type PipelineJobHistoryQuery struct {
	Domain string
	From   time.Time
	To     time.Time
	Limit  int
}

func ParsePipelineJobHistoryQuery(values url.Values, now time.Time) (PipelineJobHistoryQuery, error) {
	if len(values) == 0 {
		return PipelineJobHistoryQuery{}, ErrPipelineHistoryQueryInvalid
	}
	var domain, fromRaw, toRaw string
	limit := defaultPipelineHistoryEvents
	seen := map[string]bool{}
	for key, entries := range values {
		if len(entries) != 1 || seen[key] {
			return PipelineJobHistoryQuery{}, ErrPipelineHistoryQueryInvalid
		}
		seen[key] = true
		switch key {
		case "domain":
			domain = strings.TrimSpace(entries[0])
		case "from":
			fromRaw = strings.TrimSpace(entries[0])
		case "to":
			toRaw = strings.TrimSpace(entries[0])
		case "limit":
			parsed, err := strconvAtoiBounded(entries[0], 1, maxPipelineHistoryEvents)
			if err != nil {
				return PipelineJobHistoryQuery{}, ErrPipelineHistoryQueryInvalid
			}
			limit = parsed
		default:
			return PipelineJobHistoryQuery{}, ErrPipelineHistoryQueryInvalid
		}
	}
	if !pipelineJobDomainPattern.MatchString(domain) || !pipelineKnownJobDomains[domain] {
		return PipelineJobHistoryQuery{}, ErrPipelineHistoryQueryInvalid
	}
	if !seen["domain"] || !seen["from"] || !seen["to"] {
		return PipelineJobHistoryQuery{}, ErrPipelineHistoryQueryInvalid
	}
	from, err := time.Parse(time.RFC3339, fromRaw)
	if err != nil {
		return PipelineJobHistoryQuery{}, ErrPipelineHistoryQueryInvalid
	}
	to, err := time.Parse(time.RFC3339, toRaw)
	if err != nil {
		return PipelineJobHistoryQuery{}, ErrPipelineHistoryQueryInvalid
	}
	query, err := ValidatePipelineJobHistoryQuery(PipelineJobHistoryQuery{Domain: domain, From: from.UTC(), To: to.UTC(), Limit: limit}, now)
	if err != nil {
		return PipelineJobHistoryQuery{}, err
	}
	return query, nil
}

func ValidatePipelineJobHistoryQuery(query PipelineJobHistoryQuery, now time.Time) (PipelineJobHistoryQuery, error) {
	if !pipelineJobDomainPattern.MatchString(query.Domain) || !pipelineKnownJobDomains[query.Domain] {
		return PipelineJobHistoryQuery{}, ErrPipelineHistoryQueryInvalid
	}
	if query.From.IsZero() || query.To.IsZero() || !query.From.Before(query.To) {
		return PipelineJobHistoryQuery{}, ErrPipelineHistoryQueryInvalid
	}
	if query.To.Sub(query.From) > maxPipelineHistoryWindow {
		return PipelineJobHistoryQuery{}, ErrPipelineHistoryQueryInvalid
	}
	if now.IsZero() {
		return PipelineJobHistoryQuery{}, ErrPipelineHistoryQueryInvalid
	}
	if query.To.After(now.UTC().Add(5 * time.Minute)) {
		return PipelineJobHistoryQuery{}, ErrPipelineHistoryQueryInvalid
	}
	if query.Limit == 0 {
		query.Limit = defaultPipelineHistoryEvents
	}
	if query.Limit < 1 || query.Limit > maxPipelineHistoryEvents {
		return PipelineJobHistoryQuery{}, ErrPipelineHistoryQueryInvalid
	}
	query.From = query.From.UTC()
	query.To = query.To.UTC()
	return query, nil
}

func strconvAtoiBounded(raw string, min, max int) (int, error) {
	value := strings.TrimSpace(raw)
	if value == "" {
		return 0, ErrPipelineHistoryQueryInvalid
	}
	n := 0
	for _, r := range value {
		if r < '0' || r > '9' {
			return 0, ErrPipelineHistoryQueryInvalid
		}
		n = n*10 + int(r-'0')
		if n > max {
			return 0, ErrPipelineHistoryQueryInvalid
		}
	}
	if n < min {
		return 0, ErrPipelineHistoryQueryInvalid
	}
	return n, nil
}

func pipelineDomainJobs(domain string) []string {
	jobs := make([]string, 0, 8)
	for job, def := range pipelineScheduledJobDefinitions {
		if def.domain == domain {
			jobs = append(jobs, job)
		}
	}
	sort.Strings(jobs)
	return jobs
}

func pipelineScheduledPopulation() (active, paused int) {
	for _, def := range pipelineScheduledJobDefinitions {
		if def.paused {
			paused++
		} else {
			active++
		}
	}
	return active, paused
}

func pipelineKnownJob(job string) (pipelineJobDefinition, bool) {
	def, ok := pipelineScheduledJobDefinitions[job]
	return def, ok
}
