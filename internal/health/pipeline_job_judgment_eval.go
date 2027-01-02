package health

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"
)

const (
	pipelineJobStatusLookback     = 7 * 24 * time.Hour
	pipelineJobMissingGrace       = 2 * time.Hour
	pipelineJobLoadedCoverageBack = 48 * time.Hour
)

type pipelineJobVerdict struct {
	Verdict                     string
	State                       string
	Severity                    string
	Reason                      string
	OriginalVerdict             string
	Recovered                   bool
	LatestRecord                *PipelineJobJudgment
	Slots                       []pipelineSlotResult
	ExpectedSlots               int
	HealthySlots                int
	FailedSlots                 int
	ZeroRowSlots                int
	IncompleteSlots             int
	MissingRecordSlots          int
	UnknownSlots                int
	RecoveredSlots              int
	MissingExecutionFilledSlots int
	DataAdvanced                *bool
	PreStartHistoryUnknown      bool
	ObservationPeriodShort      bool
	ObservationStartedAt        time.Time
}

type pipelineSlotResult struct {
	Job                 string
	Domain              string
	Slot                string
	SlotTime            time.Time
	ObservedAt          time.Time
	Verdict             string
	State               string
	Severity            string
	Reason              string
	OriginalVerdict     string
	Recovered           bool
	Current             *PipelineJobJudgment
	Original            *PipelineJobJudgment
	ExpectedOutputs     *int64
	CompleteOutputs     *int64
	StorageRows         *int64
	DataAsOf            *string
	ExecutionOutcome    string
	StorageStatus       string
	RecoveryLink        string
	OriginalSlotStorage string
	ServiceReflection   string
	DataAdvanced        *bool
}

type pipelineJobEvaluation struct {
	Job        string
	Domain     string
	Paused     bool
	Verdict    pipelineJobVerdict
	Latest     *PipelineJobJudgment
	Executions []pipelineJobExecution
}

func (j pipelineJobEvaluation) publicStatus() (string, string, string, string) {
	return j.Verdict.State, j.Verdict.Severity, pipelinePublicReason(j.Verdict.Reason), j.Verdict.Verdict
}

// pipelinePublicReason maps v2 internal judgment reasons to the existing
// public freshness reason vocabulary at the same severity. Public reason
// wording stays unchanged until a separately approved schema change.
func pipelinePublicReason(reason string) string {
	switch reason {
	case v2ReasonPublicationWaiting:
		return "healthy"
	case v2ReasonPublicationOverdue:
		return "data_date_stalled_warn"
	case v2ReasonDataDateRegressed:
		return "data_date_stalled"
	case v2ReasonCollectionFailed:
		return "execution_failed"
	case v2ReasonCollectionIncompat, v2ReasonRowCountSharpDrop:
		return "incomplete_expected_outputs"
	case v2ReasonRowCountDropUnknown:
		return "storage_completeness_unknown"
	default:
		return reason
	}
}

// pipelineTargetReferenceTime derives the expected reference time inside the
// stored data for jobs whose schedule runs after a source cycle. A file that
// exists for the calendar date is not sufficient when the target reference
// time is absent from the data itself.
func pipelineTargetReferenceTime(definition pipelineJobDefinition, scheduled time.Time) time.Time {
	value := scheduled.UTC()
	if definition.referenceCycleStep <= 0 {
		return value
	}
	step := time.Duration(definition.referenceCycleStep) * time.Hour
	return value.Add(-definition.referenceCycleLag).Truncate(step)
}

func (r *PipelineJobJudgment) scheduledTime() time.Time {
	if r.Execution.ScheduledFor != nil {
		return r.Execution.ScheduledFor.UTC()
	}
	return r.SlotTime.UTC()
}

// evaluationSlotTime is the expected interval a judgment belongs to. A
// recovery judgment may have been executed later, but its explicit
// recovery.original_slot attaches it to the original interval.
func (r *PipelineJobJudgment) evaluationSlotTime(definition pipelineJobDefinition) time.Time {
	if r != nil && r.Recovery != nil {
		slot := r.Recovery.OriginalSlotTime.UTC()
		if definition.referenceCycleStep > 0 {
			return slot.Add(definition.referenceCycleLag).UTC()
		}
		return slot
	}
	return r.scheduledTime()
}

// slotLabelKey returns the stored slot identifier used to group records for an
// expected interval. For weather, slot is the reference cycle label (00Z)
// while execution.scheduled_for is the later run time (02:30Z); the slot label
// is therefore the canonical interval key.
func (r *PipelineJobJudgment) slotLabelKey() string {
	if r != nil && r.Recovery != nil {
		return r.Recovery.OriginalSlot
	}
	if r != nil {
		return r.Slot
	}
	return ""
}

func pipelineExpectedSlotKey(definition pipelineJobDefinition, scheduled time.Time) string {
	if definition.referenceCycleStep > 0 {
		return pipelineJobSlotTimeKey(pipelineTargetReferenceTime(definition, scheduled))
	}
	return pipelineJobSlotTimeKey(scheduled)
}

func pipelineJobSlotTimeKey(t time.Time) string {
	return t.UTC().Format("20060102T1504Z")
}

func pipelineVerdictFromExecution(record *PipelineJobJudgment, previousAsOf *time.Time, previousSlotDate time.Time, definition pipelineJobDefinition, now time.Time, v2Baselines ...*pipelineV2Baseline) (verdict, state, severity, reason string) {
	if record == nil {
		return pipelineVerdictInvalid, PipelineStateUnknown, PipelineSeverityUnknown, "judgment_missing"
	}
	if record.Execution.Outcome != pipelineJobOutcomeSuccess {
		switch record.Execution.Outcome {
		case pipelineJobOutcomeFailed:
			return pipelineVerdictExecutionFailed, PipelineStateProjectionStalled, PipelineSeverityCritical, "execution_failed"
		case pipelineJobOutcomeCancelled:
			return pipelineVerdictExecutionCancelled, PipelineStateProjectionStalled, PipelineSeverityWarn, "execution_cancelled"
		case pipelineJobOutcomeMissing:
			return pipelineVerdictExecutionMissing, PipelineStateUnknown, PipelineSeverityUnknown, "execution_missing"
		case pipelineJobOutcomeScheduled:
			return pipelineVerdictExecutionScheduled, PipelineStateUnknown, PipelineSeverityUnknown, "execution_scheduled"
		default:
			if record.Storage.Status == pipelineStorageVerified {
				return pipelineVerdictStorageVerifiedExecutionUnknown, PipelineStateUnknown, PipelineSeverityUnknown, "storage_verified_execution_unknown"
			}
			return pipelineVerdictExecutionUnknown, PipelineStateUnknown, PipelineSeverityUnknown, "execution_unknown"
		}
	}
	switch record.Storage.Status {
	case pipelineStorageMissing:
		return pipelineVerdictExecutionSucceededStorageMissing, PipelineStateProjectionStalled, PipelineSeverityCritical, "execution_succeeded_storage_missing"
	case pipelineStorageMismatch:
		return pipelineVerdictStorageMismatch, PipelineStateProjectionStalled, PipelineSeverityCritical, "storage_mismatch"
	case pipelineStorageNotApplicable:
		return pipelineVerdictStorageNotApplicable, PipelineStateUnknown, PipelineSeverityUnknown, "storage_not_applicable"
	case pipelineStorageUnknown:
		return pipelineVerdictStorageUnknown, PipelineStateUnknown, PipelineSeverityUnknown, "storage_unknown"
	case pipelineStorageVerified:
	default:
		return pipelineVerdictStorageUnknown, PipelineStateUnknown, PipelineSeverityUnknown, "storage_unknown"
	}

	expected := int64(definition.expectedOutputs)
	if expected <= 0 {
		expected = 1
	}
	if record.Storage.ExpectedOutputs != nil && *record.Storage.ExpectedOutputs != expected {
		return pipelineVerdictInvalid, PipelineStateUnknown, PipelineSeverityUnknown, "expected_outputs_mismatch"
	}
	if record.Storage.Rows != nil && *record.Storage.Rows == 0 {
		return pipelineVerdictExecutionSucceededZeroRows, PipelineStateProjectionStalled, PipelineSeverityCritical, "zero_row_expected_slot"
	}
	if record.Storage.ZeroRowOutputs != nil && *record.Storage.ZeroRowOutputs > 0 {
		if record.Storage.CompleteOutputs != nil && *record.Storage.CompleteOutputs == 0 {
			return pipelineVerdictExecutionSucceededZeroRows, PipelineStateProjectionStalled, PipelineSeverityCritical, "zero_row_expected_slot"
		}
		return pipelineVerdictExecutionSucceededIncompleteOutputs, PipelineStateProjectionStalled, PipelineSeverityCritical, "incomplete_expected_outputs"
	}
	complete := int64(0)
	if record.Storage.CompleteOutputs != nil {
		complete = *record.Storage.CompleteOutputs
	} else if expected == 1 {
		if record.Storage.Rows != nil && *record.Storage.Rows > 0 {
			complete = 1
		} else {
			complete = 0
		}
	} else {
		return pipelineVerdictCompletenessUnknown, PipelineStateUnknown, PipelineSeverityUnknown, "storage_completeness_unknown"
	}
	if complete < expected {
		if complete == 0 && record.Storage.Rows != nil && *record.Storage.Rows == 0 {
			return pipelineVerdictExecutionSucceededZeroRows, PipelineStateProjectionStalled, PipelineSeverityCritical, "zero_row_expected_slot"
		}
		return pipelineVerdictExecutionSucceededIncompleteOutputs, PipelineStateProjectionStalled, PipelineSeverityCritical, "incomplete_expected_outputs"
	}
	if definition.referenceCycleStep > 0 {
		target := pipelineTargetReferenceTime(definition, record.evaluationSlotTime(definition))
		if record.Recovery != nil {
			// A recovery record's original slot label is already the source
			// reference cycle.
			target = record.Recovery.OriginalSlotTime.UTC()
		}
		if !record.Data.ReferenceTimesKnown {
			return pipelineVerdictCompletenessUnknown, PipelineStateUnknown, PipelineSeverityUnknown, "reference_times_missing"
		}
		found := false
		for _, reference := range record.Data.ReferenceTimes {
			if reference.Equal(target) {
				found = true
				break
			}
		}
		if !found {
			return pipelineVerdictExecutionSucceededZeroRows, PipelineStateProjectionStalled, PipelineSeverityCritical, "target_reference_time_missing"
		}
	}
	if record.isV2() {
		var v2Baseline *pipelineV2Baseline
		if len(v2Baselines) > 0 {
			v2Baseline = v2Baselines[0]
		}
		return pipelineV2VerdictFromRecord(record, v2Baseline, now)
	}
	if record.Data.AsOf == nil {
		return pipelineVerdictDataDateMissing, PipelineStateUnknown, PipelineSeverityUnknown, "data_as_of_missing"
	}
	if previousAsOf == nil {
		return pipelineVerdictDataDateBaselineMissing, PipelineStateUnknown, PipelineSeverityUnknown, "data_date_baseline_missing"
	}
	currentDate := record.evaluationSlotTime(definition).UTC()
	if currentDate.Before(previousSlotDate) {
		return pipelineVerdictDataDateStalled, PipelineStateDataDateStalled, PipelineSeverityCritical, "data_date_stalled"
	}
	if record.Data.AsOf.Before(*previousAsOf) {
		return pipelineVerdictDataDateStalled, PipelineStateDataDateStalled, PipelineSeverityCritical, "data_date_stalled"
	}
	if currentDate.Truncate(24*time.Hour).After(previousSlotDate.Truncate(24*time.Hour)) && !record.Data.AsOf.After(*previousAsOf) {
		return pipelineVerdictDataDateStalled, PipelineStateDataDateStalled, PipelineSeverityCritical, "data_date_stalled"
	}
	return pipelineVerdictHealthy, PipelineStateHealthy, PipelineSeverityOK, "healthy"
}

func shouldCountMissingSlot(slotTime, now time.Time) bool {
	return !slotTime.Add(pipelineJobMissingGrace).After(now.UTC())
}

// pipelineJudgmentContentOrderKey is a deterministic semantic tie-breaker that
// deliberately excludes judgment_id, observation time, and observation
// ancestry. Equal-instant records must never derive meaning from judgment_id.
func pipelineJudgmentContentOrderKey(record PipelineJobJudgment) string {
	copyRecord := record
	copyRecord.JudgmentID = ""
	copyRecord.ObservedAt = time.Time{}
	copyRecord.Previous = nil
	raw, err := json.Marshal(copyRecord)
	if err != nil {
		return ""
	}
	return string(raw)
}

func sortedJobRecords(records []PipelineJobJudgment) []PipelineJobJudgment {
	out := append([]PipelineJobJudgment(nil), records...)
	sort.SliceStable(out, func(i, j int) bool {
		if !out[i].ObservedAt.Equal(out[j].ObservedAt) {
			return out[i].ObservedAt.Before(out[j].ObservedAt)
		}
		if out[i].Slot != out[j].Slot {
			return out[i].Slot < out[j].Slot
		}
		return pipelineJudgmentContentOrderKey(out[i]) < pipelineJudgmentContentOrderKey(out[j])
	})
	return out
}

// recordPrecedes reports strictly earlier observation time. Records at the
// same instant are one batch and never precede one another by judgment_id.
func recordPrecedes(a, b *PipelineJobJudgment) bool {
	if a == nil || b == nil {
		return false
	}
	return a.ObservedAt.Before(b.ObservedAt)
}

// pipelineRecoveryOriginalSlotExpected reports whether the original slot
// label names an expected interval for the job's effective schedule.
func pipelineRecoveryOriginalSlotExpected(job string, definition pipelineJobDefinition, slotTime time.Time) bool {
	slotTime = slotTime.UTC()
	if definition.referenceCycleStep > 0 {
		scheduled := slotTime.Add(definition.referenceCycleLag).UTC()
		period, ok := definition.scheduleAt(scheduled)
		if !ok {
			return false
		}
		spec, err := parsePipelineCron(period.cron)
		if err != nil {
			return false
		}
		location, err := time.LoadLocation(period.timezone)
		if err != nil {
			return false
		}
		if !spec.matches(scheduled.In(location)) {
			return false
		}
		return pipelineExpectedSlotKey(definition, scheduled) == pipelineJobSlotTimeKey(slotTime)
	}
	slots, _, err := pipelineExpectedSlots(job, slotTime, slotTime)
	if err != nil {
		return false
	}
	want := pipelineJobSlotTimeKey(slotTime)
	for _, slot := range slots {
		if pipelineExpectedSlotKey(definition, slot) == want {
			return true
		}
	}
	return false
}

func pipelineLoadedCoverageLower(from time.Time) time.Time {
	return from.UTC().Add(-pipelineJobLoadedCoverageBack)
}

// recoveryStorageConfirmed decides original-slot storage confirmation from
// evidence rather than timestamp ordering. A reused stored artifact normally
// predates the recovery execution that reused it, so stored_at only has to be
// a real receipt time: not before the original slot's expected scheduled time
// and not in the future. The receipt and the original-slot storage verdict
// (reference cycle/slot checks) remain required; a receiptless timestamp,
// including one copied from the original failure end time, is rejected.
func recoveryStorageConfirmed(rec *PipelineJobJudgment, definition pipelineJobDefinition, now time.Time) bool {
	if rec == nil || rec.Recovery == nil || rec.Storage.Status != pipelineStorageVerified {
		return false
	}
	if rec.Storage.ReceiptKind == "" || rec.Storage.ReceiptSHA256 == "" {
		return false
	}
	storedAt := rec.Storage.StoredAt
	if storedAt == nil {
		return false
	}
	originalScheduled := pipelineRecoveryExpectedScheduledTime(definition, rec.Recovery.OriginalSlotTime)
	if storedAt.Before(originalScheduled) {
		return false
	}
	upper := now.UTC()
	if rec.ObservedAt.UTC().Before(upper) {
		upper = rec.ObservedAt.UTC()
	}
	if storedAt.After(upper) {
		return false
	}
	return true
}

type pipelineRecoveryAssessment struct {
	Claim                   bool
	Fill                    bool
	LinkState               string
	StorageState            string
	Outcome                 string
	OriginalFailure         *PipelineJobJudgment
	OriginalFailureConflict bool
}

func pipelineObservationPeriodShort(definition pipelineJobDefinition, now time.Time) bool {
	if !pipelineScheduleStartKnown(definition) {
		return false
	}
	start := definition.historyKnownFrom().UTC()
	now = now.UTC()
	return !now.Before(start) && now.Before(start.Add(pipelineJobStatusLookback))
}

func evaluateActiveJob(job string, definition pipelineJobDefinition, allRecords []PipelineJobJudgment, from, to, now time.Time) pipelineJobEvaluation {
	ev := pipelineJobEvaluation{Job: job, Domain: definition.domain, Paused: definition.paused}
	cutoff := to.UTC()
	if now.UTC().Before(cutoff) {
		cutoff = now.UTC()
	}
	expectedFrom := from
	var activeSlots map[string]bool
	if due, ok, err := pipelineLatestDueExpectedSlot(job, definition, cutoff); err == nil && ok {
		expectedFrom = due
		activeSlots = map[string]bool{pipelineExpectedSlotKey(definition, due): true}
	}
	source := preparePipelineJobStateSourceWithActiveSlots(allRecords, job, definition, from, expectedFrom, cutoff, activeSlots)
	state := source.stateAt(cutoff)
	ev.Executions = state.Executions
	ev.Latest = state.Latest
	latest := state.Latest
	if !pipelineJobUsesMonthlyDueStatus(definition) && latest != nil && latest.ObservedAt.Before(now.UTC().Add(-pipelineJobStatusLookback)) {
		ev.Verdict = pipelineJobVerdict{
			Verdict:                pipelineVerdictStale,
			State:                  PipelineStateUnknown,
			Severity:               PipelineSeverityUnknown,
			Reason:                 "judgment_history_stale",
			OriginalVerdict:        pipelineVerdictStale,
			LatestRecord:           latest,
			PreStartHistoryUnknown: state.PreStartHistoryUnknown,
			ObservationPeriodShort: pipelineObservationPeriodShort(definition, now),
			ObservationStartedAt:   state.ObservationStart,
		}
		return ev
	}
	if state.Mode == pipelineJobStateModePending {
		ev.Verdict = pipelineJobVerdict{
			Verdict:         pipelineVerdictPendingActivation,
			State:           PipelineStatePaused,
			Severity:        PipelineSeverityOK,
			Reason:          "pending_activation",
			OriginalVerdict: pipelineVerdictPendingActivation,
			LatestRecord:    latest,
		}
		return ev
	}
	if state.ScheduleInvalid {
		ev.Verdict = pipelineJobVerdict{
			Verdict:  pipelineVerdictInvalid,
			State:    PipelineStateUnknown,
			Severity: PipelineSeverityUnknown,
			Reason:   "schedule_invalid",
		}
		return ev
	}
	if state.ScheduleUnknown {
		ev.Verdict = pipelineJobVerdict{
			Verdict:                pipelineVerdictScheduleHistoryUnknown,
			State:                  PipelineStateUnknown,
			Severity:               PipelineSeverityUnknown,
			Reason:                 "schedule_history_unknown",
			OriginalVerdict:        pipelineVerdictScheduleHistoryUnknown,
			LatestRecord:           latest,
			PreStartHistoryUnknown: state.PreStartHistoryUnknown,
			ObservationPeriodShort: pipelineObservationPeriodShort(definition, now),
			ObservationStartedAt:   state.ObservationStart,
		}
		return ev
	}
	if state.AwaitingFirstExecution {
		ev.Verdict = pipelineJobVerdict{
			Verdict:                pipelineVerdictAwaitingFirstExecution,
			State:                  PipelineStateAwaitingFirstExecution,
			Severity:               PipelineSeverityUnknown,
			Reason:                 "awaiting_first_execution",
			OriginalVerdict:        pipelineVerdictAwaitingFirstExecution,
			LatestRecord:           latest,
			PreStartHistoryUnknown: state.PreStartHistoryUnknown,
			ObservationPeriodShort: pipelineObservationPeriodShort(definition, now),
			ObservationStartedAt:   state.ObservationStart,
		}
		return ev
	}
	slots := make([]pipelineSlotResult, 0, len(state.Slots))
	for i := range state.Slots {
		if state.Slots[i].InFreshness {
			slots = append(slots, state.Slots[i].Result)
		}
	}
	counts := make(map[string]int, len(state.FreshnessCounts))
	for key, value := range state.FreshnessCounts {
		counts[key] = value
	}
	ev.Verdict = aggregateJobVerdict(job, definition, latest, slots, now, counts)
	ev.Verdict.PreStartHistoryUnknown = state.PreStartHistoryUnknown
	ev.Verdict.ObservationPeriodShort = pipelineObservationPeriodShort(definition, now)
	ev.Verdict.ObservationStartedAt = state.ObservationStart
	return ev
}

func recordFreshnessSlotCount(counts map[string]int, classification pipelineSlotClassification) {
	if classification.Claim {
		switch classification.Assessment.Outcome {
		case pipelineVerdictRecovered:
			counts["recovered"]++
			if classification.MissingByDeadline {
				counts["missing"]++
			}
		case pipelineVerdictMissingExecutionFilled:
			counts["filled"]++
			if classification.MissingByDeadline {
				counts["missing"]++
			}
		default:
			if classification.MissingByDeadline && !classification.HadEarlierFault {
				counts["missing"]++
			} else {
				counts["unknown"]++
			}
		}
		return
	}
	switch classification.Result.Verdict {
	case pipelineVerdictHealthy:
		counts["healthy"]++
	case pipelineVerdictRecoveryLinkMissing:
		if classification.MissingByDeadline && !classification.HadEarlierFault {
			counts["missing"]++
		} else {
			counts["unknown"]++
		}
	case pipelineVerdictExecutionSucceededZeroRows:
		counts["zero_rows"]++
	case pipelineVerdictExecutionSucceededIncompleteOutputs:
		counts["incomplete"]++
	case pipelineVerdictExecutionFailed, pipelineVerdictExecutionCancelled, pipelineVerdictExecutionSucceededStorageMissing, pipelineVerdictStorageMismatch:
		counts["failed"]++
	case pipelineVerdictDataDateStalled:
		counts["data_stalled"]++
	default:
		counts["unknown"]++
	}
}

func expectedOutputsValue(definition pipelineJobDefinition) *int64 {
	value := int64(definition.expectedOutputs)
	if value <= 0 {
		value = 1
	}
	return &value
}

func pipelineVerdictAggregatePriority(verdict, severity, reason string) int {
	switch verdict {
	case pipelineVerdictAwaitingFirstExecution:
		return 10
	case pipelineVerdictDataDateBaselineMissing:
		return 20
	}
	switch reason {
	case "awaiting_first_execution":
		return 10
	case "data_date_baseline_missing", pipelineReasonDataDateBaselineOutsideCoverage:
		return 20
	}
	switch severity {
	case PipelineSeverityCritical:
		return 50
	case PipelineSeverityUnknown:
		return 40
	case PipelineSeverityWarn:
		return 30
	default:
		return 0
	}
}

func aggregateJobVerdict(job string, definition pipelineJobDefinition, latest *PipelineJobJudgment, slots []pipelineSlotResult, now time.Time, counts map[string]int) pipelineJobVerdict {
	verdict := pipelineJobVerdict{
		Verdict:                     pipelineVerdictHealthy,
		State:                       PipelineStateHealthy,
		Severity:                    PipelineSeverityOK,
		Reason:                      "healthy",
		LatestRecord:                latest,
		Slots:                       slots,
		ExpectedSlots:               len(slots),
		HealthySlots:                counts["healthy"],
		FailedSlots:                 counts["failed"] + counts["zero_rows"] + counts["incomplete"] + counts["data_stalled"],
		ZeroRowSlots:                counts["zero_rows"],
		IncompleteSlots:             counts["incomplete"],
		MissingRecordSlots:          counts["missing"],
		UnknownSlots:                counts["unknown"] + counts["missing"],
		RecoveredSlots:              counts["recovered"],
		MissingExecutionFilledSlots: counts["filled"],
	}
	if len(slots) == 0 {
		verdict.Verdict = pipelineVerdictExecutionUnknown
		verdict.State = PipelineStateUnknown
		verdict.Severity = PipelineSeverityUnknown
		verdict.Reason = "no_expected_slot_in_window"
		return verdict
	}
	// Unresolved faults always take precedence so a later good or stale
	// judgment can never hide an earlier missed expected interval. A first-slot
	// baseline-missing unknown is below actual faults and recovery warnings,
	// while awaiting first execution stays above plain healthy.
	chosen := pipelineSlotResult{Verdict: pipelineVerdictHealthy, State: PipelineStateHealthy, Severity: PipelineSeverityOK, Reason: "healthy"}
	chosenPriority := pipelineVerdictAggregatePriority(chosen.Verdict, chosen.Severity, chosen.Reason)
	lastHealthyIndex := -1
	lastBaselineMissingIndex := -1
	for i, slot := range slots {
		if slot.Verdict == pipelineVerdictHealthy {
			lastHealthyIndex = i
		}
		if slot.Verdict == pipelineVerdictDataDateBaselineMissing {
			lastBaselineMissingIndex = i
		}
		if slot.Verdict == pipelineVerdictRecovered || slot.Verdict == pipelineVerdictMissingExecutionFilled || slot.Verdict == pipelineVerdictHealthy {
			continue
		}
		priority := pipelineVerdictAggregatePriority(slot.Verdict, slot.Severity, slot.Reason)
		if priority > chosenPriority {
			chosen = slot
			chosenPriority = priority
		}
	}
	if chosen.Verdict == pipelineVerdictDataDateBaselineMissing && lastHealthyIndex >= 0 && lastBaselineMissingIndex < lastHealthyIndex {
		// The first slot after a schedule start has no earlier date baseline,
		// so its baseline-missing unknown stays in history but does not keep
		// the current status unknown once a later slot confirms date advance.
		// A more recent baseline-missing slot still blocks this override.
		chosen = pipelineSlotResult{Verdict: pipelineVerdictHealthy, State: PipelineStateHealthy, Severity: PipelineSeverityOK, Reason: "healthy"}
		chosenPriority = pipelineVerdictAggregatePriority(chosen.Verdict, chosen.Severity, chosen.Reason)
	}
	if chosen.Verdict != pipelineVerdictHealthy && chosenPriority >= 30 {
		// Stale applies to the current judgment's validity, not historical
		// slot evaluations. If no unresolved critical/actual-unknown/warn slot
		// exists, the latest record validity decides; first-slot
		// baseline-missing stays below recovery warnings and is returned only
		// when no other slot state takes precedence.
		verdict.Verdict = chosen.Verdict
		verdict.State = chosen.State
		verdict.Severity = chosen.Severity
		verdict.Reason = chosen.Reason
		verdict.DataAdvanced = dataAdvancedForSlots(slots)
		return verdict
	}

	// Latest freshness validity check for activated daily/weekly schedules.
	// Monthly day-of-month jobs stay valid through the next expected slot's
	// grace deadline, which stateAt evaluates as the next due slot.
	if !pipelineJobUsesMonthlyDueStatus(definition) && latest != nil && latest.Schedule.Lifecycle == pipelineLifecycleActivated {
		if latest.Validity.FreshnessValidUntil == nil {
			verdict.Verdict = pipelineVerdictStale
			verdict.State = PipelineStateStale
			verdict.Severity = PipelineSeverityUnknown
			verdict.Reason = "freshness_valid_until_missing"
			return verdict
		}
		if now.UTC().After(latest.Validity.FreshnessValidUntil.UTC()) {
			verdict.Verdict = pipelineVerdictStale
			verdict.State = PipelineStateStale
			verdict.Severity = PipelineSeverityUnknown
			verdict.Reason = "freshness_expired"
			return verdict
		}
	}
	if counts["recovered"] > 0 {
		verdict.Verdict = pipelineVerdictRecovered
		verdict.State = PipelineStateProjectionStalled
		verdict.Severity = PipelineSeverityWarn
		verdict.Reason = "recovered_after_failure"
		verdict.DataAdvanced = dataAdvancedForSlots(slots)
		return verdict
	}
	if counts["filled"] > 0 {
		verdict.Verdict = pipelineVerdictMissingExecutionFilled
		verdict.State = PipelineStateProjectionStalled
		verdict.Severity = PipelineSeverityWarn
		verdict.Reason = "missing_execution_filled"
		verdict.DataAdvanced = dataAdvancedForSlots(slots)
		return verdict
	}
	if chosen.Verdict != pipelineVerdictHealthy {
		verdict.Verdict = chosen.Verdict
		verdict.State = chosen.State
		verdict.Severity = chosen.Severity
		verdict.Reason = chosen.Reason
	}
	verdict.DataAdvanced = dataAdvancedForSlots(slots)
	if verdict.DataAdvanced != nil && !*verdict.DataAdvanced && len(slots) > 0 {
		allWaiting := true
		for _, slot := range slots {
			if slot.Verdict != pipelineVerdictHealthy || slot.Reason != v2ReasonPublicationWaiting {
				allWaiting = false
				break
			}
		}
		if allWaiting {
			verdict.Reason = v2ReasonPublicationWaiting
		}
	}
	return verdict
}

func dataAdvancedForSlots(slots []pipelineSlotResult) *bool {
	hasFault := false
	hasLegacyHealthy := false
	v2Seen := false
	v2Advanced := false
	for _, slot := range slots {
		switch slot.Verdict {
		case pipelineVerdictHealthy:
			if slot.DataAdvanced != nil {
				v2Seen = true
				if *slot.DataAdvanced {
					v2Advanced = true
				}
			} else {
				hasLegacyHealthy = true
			}
		case pipelineVerdictRecovered, pipelineVerdictMissingExecutionFilled, pipelineVerdictDataDateStalled:
			hasFault = true
			hasLegacyHealthy = true
		}
	}
	if hasFault {
		value := false
		return &value
	}
	if v2Seen {
		if v2Advanced || hasLegacyHealthy {
			value := true
			return &value
		}
		value := false
		return &value
	}
	if hasLegacyHealthy {
		value := true
		return &value
	}
	return nil
}

func evaluatePausedJob(job string, definition pipelineJobDefinition) pipelineJobEvaluation {
	return pipelineJobEvaluation{
		Job:    job,
		Domain: definition.domain,
		Paused: true,
		Verdict: pipelineJobVerdict{
			Verdict:         pipelineVerdictPausedExpected,
			State:           PipelineStatePaused,
			Severity:        PipelineSeverityOK,
			Reason:          "paused_by_policy",
			OriginalVerdict: pipelineVerdictPausedExpected,
		},
	}
}

func jobDefinitionsForDomain(domain string) []string {
	jobs := make([]string, 0, 8)
	for job, def := range pipelineScheduledJobDefinitions {
		if def.domain == domain {
			jobs = append(jobs, job)
		}
	}
	sort.Strings(jobs)
	return jobs
}

func evaluateAllJobs(records []PipelineJobJudgment, from, to, now time.Time) map[string]pipelineJobEvaluation {
	result := map[string]pipelineJobEvaluation{}
	for job, def := range pipelineScheduledJobDefinitions {
		if def.paused {
			ev := evaluatePausedJob(job, def)
			result[job] = ev
			continue
		}
		result[job] = evaluateActiveJob(job, def, records, from, to, now)
	}
	return result
}

// pipelineJobReceiptStarted reports whether a job definition is active by the
// evaluation time: not paused by policy, schedule-history start known, and the
// schedule start already reached. Such jobs must contribute to receipt
// freshness even when the rolling query returns no row for them.
func pipelineJobReceiptStarted(definition pipelineJobDefinition, now time.Time) bool {
	if definition.paused || !pipelineScheduleStartKnown(definition) {
		return false
	}
	return !now.UTC().Before(definition.historyKnownFrom().UTC())
}

// pipelineMonthlyJobReceiptCurrent reports whether a started monthly job still
// has a current receipt within its monthly validity period. Before a first
// deadline-passed slot there is nothing to expire; afterwards at least one
// observed record must belong to a slot whose next expected slot's grace
// deadline has not yet passed.
func pipelineMonthlyJobReceiptCurrent(job string, definition pipelineJobDefinition, records []PipelineJobJudgment, now time.Time) bool {
	now = now.UTC()
	if _, ok, err := pipelineLatestDueExpectedSlot(job, definition, now); err != nil {
		return false
	} else if !ok {
		return true
	}
	for i := range records {
		rec := &records[i]
		if rec.Job != job || rec.ObservedAt.After(now) {
			continue
		}
		slot := rec.evaluationSlotTime(definition).UTC()
		next, ok, err := pipelineNextExpectedSlot(job, slot.Add(time.Nanosecond))
		if err != nil || !ok {
			continue
		}
		if now.Before(next.Add(pipelineJobMissingGrace)) {
			return true
		}
	}
	return false
}

// EvaluatePipelineJobFreshness builds the existing public pipeline freshness
// status document (unchanged schema) from per-job judgment history.
func EvaluatePipelineJobFreshness(records []PipelineJobJudgment, sourceErr error, now time.Time) PipelineFreshnessStatusDocument {
	now = now.UTC()
	from := now.Add(-pipelineJobStatusLookback)
	doc := PipelineFreshnessStatusDocument{
		SchemaVersion:     PipelineFreshnessStatusSchemaVersion,
		GeneratedAt:       now.Format(time.RFC3339),
		ReceiptState:      "fresh",
		ReceiptReportedAt: nil,
		Domains:           make([]PipelineDomainStatus, 0, len(trackedPipelineDomains)),
	}
	if sourceErr != nil {
		receiptState := "unavailable"
		if errors.Is(sourceErr, ErrPipelineJobJudgmentInvalid) {
			receiptState = "invalid"
		}
		doc.ReceiptState = receiptState
		reason := "judgment_history_unavailable"
		if receiptState == "invalid" {
			reason = "judgment_history_invalid"
		}
		for _, domain := range trackedPipelineDomains {
			doc.Domains = append(doc.Domains, unknownPipelineDomainStatus(domain, reason))
		}
		doc.Summary = summarizePipelineDomains(doc.Domains)
		doc.OverallState = computePipelineOverallState(doc.Summary)
		doc.BlockedDomains = blockedPipelineDomains(doc.Domains)
		doc.GatePassed = len(doc.BlockedDomains) == 0
		return doc
	}

	evals := evaluateAllJobs(records, from, now, now)
	activeDailyHeartbeat := false
	activeMonthlyHeartbeat := false
	for _, definition := range pipelineScheduledJobDefinitions {
		if !pipelineJobReceiptStarted(definition, now) {
			continue
		}
		if pipelineJobUsesMonthlyDueStatus(definition) {
			activeMonthlyHeartbeat = true
			continue
		}
		activeDailyHeartbeat = true
	}
	var latestObserved time.Time
	var latestActiveDaily time.Time
	observedAny := false
	for i := range records {
		rec := &records[i]
		if rec.ObservedAt.After(now) {
			continue
		}
		observed := rec.ObservedAt.UTC()
		if observed.After(latestObserved) {
			latestObserved = observed
			observedAny = true
		}
		definition, ok := pipelineScheduledJobDefinitions[rec.Job]
		if !ok || !pipelineJobReceiptStarted(definition, now) || pipelineJobUsesMonthlyDueStatus(definition) {
			continue
		}
		if observed.After(latestActiveDaily) {
			latestActiveDaily = observed
		}
	}
	if observedAny {
		formatted := latestObserved.UTC().Format(time.RFC3339)
		doc.ReceiptReportedAt = &formatted
	} else {
		doc.ReceiptState = "unavailable"
	}
	// When any started, non-paused daily/weekly job exists, only those records
	// determine receipt staleness. Missing daily/weekly rows (including rows
	// older than the loaded query window) are stale, not healthy, and monthly
	// records cannot hide them. Monthly-only operation uses each active monthly
	// job's due-slot validity through its next expected slot's grace deadline.
	receiptStale := false
	if observedAny {
		cutoff := now.Add(-pipelineJobStatusLookback)
		switch {
		case activeDailyHeartbeat:
			receiptStale = latestActiveDaily.IsZero() || latestActiveDaily.Before(cutoff)
		case activeMonthlyHeartbeat:
			for job, definition := range pipelineScheduledJobDefinitions {
				if !pipelineJobReceiptStarted(definition, now) || !pipelineJobUsesMonthlyDueStatus(definition) {
					continue
				}
				if !pipelineMonthlyJobReceiptCurrent(job, definition, records, now) {
					receiptStale = true
					break
				}
			}
		default:
			receiptStale = latestObserved.Before(cutoff)
		}
	}
	if receiptStale {
		doc.ReceiptState = "stale"
	}

	for _, domain := range trackedPipelineDomains {
		if receiptStale {
			doc.Domains = append(doc.Domains, unknownPipelineDomainStatus(domain, "judgment_history_stale"))
			continue
		}
		status := buildPipelineDomainStatus(domain, evals, now)
		doc.Domains = append(doc.Domains, status)
	}
	doc.Summary = summarizePipelineDomains(doc.Domains)
	doc.OverallState = computePipelineOverallState(doc.Summary)
	doc.BlockedDomains = blockedPipelineDomains(doc.Domains)
	doc.GatePassed = len(doc.BlockedDomains) == 0
	return doc
}

func buildPipelineDomainStatus(domain string, evals map[string]pipelineJobEvaluation, now time.Time) PipelineDomainStatus {
	jobs := jobDefinitionsForDomain(domain)
	if len(jobs) == 0 {
		return unknownPipelineDomainStatus(domain, "domain_not_found")
	}
	threshold := pipelineDomainThresholds[domain]
	if threshold.expectedRefresh == 0 {
		threshold = pipelineDomainThreshold{expectedRefresh: 24 * time.Hour, contentStall: 48 * time.Hour}
	}
	status := PipelineDomainStatus{
		Domain:                domain,
		ScheduleState:         "unknown",
		ExpectedRefreshHours:  int(threshold.expectedRefresh.Hours()),
		StallThresholdHours:   int(threshold.contentStall.Hours()),
		State:                 PipelineStateHealthy,
		Severity:              PipelineSeverityOK,
		Reason:                "healthy",
		ContentAdvanced:       nil,
		ContentStallHours:     nil,
		LastContentChangedAt:  nil,
		MaxDataTimestamp:      nil,
		RowCount:              nil,
		LastCollectOKAt:       nil,
		LastProjectOKAt:       nil,
		LatestDataDate:        nil,
		ProjectedRowsPositive: nil,
		ProjectionLagHours:    nil,
		DataAgeDays:           nil,
	}
	var chosen pipelineJobVerdict
	chosenSet := false
	chosenPriority := 0
	currentJobCount := 0
	var lastCollect time.Time
	var lastProject time.Time
	var latestDataDate *time.Time
	var totalRows int64
	rowsKnown := true
	activeJobs := 0
	pausedJobs := 0
	advancedFalse := false
	advancedTrue := false
	unknownProjection := false
	zeroProjection := false
	preStartUnknown := false
	observationShort := false
	var observationStart time.Time

	for _, job := range jobs {
		ev := evals[job]
		if ev.Paused {
			pausedJobs++
			continue
		}
		activeJobs++
		currentJobCount++
		verdict := ev.Verdict
		if verdict.PreStartHistoryUnknown {
			preStartUnknown = true
		}
		if verdict.ObservationPeriodShort {
			observationShort = true
		}
		if !verdict.ObservationStartedAt.IsZero() && (observationStart.IsZero() || verdict.ObservationStartedAt.Before(observationStart)) {
			observationStart = verdict.ObservationStartedAt.UTC()
		}
		priority := pipelineVerdictAggregatePriority(verdict.Verdict, verdict.Severity, verdict.Reason)
		if !chosenSet || priority > chosenPriority {
			chosen = verdict
			chosenSet = true
			chosenPriority = priority
		}
		if verdict.Verdict == pipelineVerdictPendingActivation || verdict.Verdict == pipelineVerdictPausedExpected {
			unknownProjection = true
		}
		if verdict.LatestRecord != nil {
			rec := verdict.LatestRecord
			if rec.Execution.Outcome == pipelineJobOutcomeSuccess {
				stamp := rec.Execution.EndedAt
				if stamp == nil {
					stamp = rec.Execution.StartedAt
				}
				if stamp != nil && stamp.After(lastCollect) {
					lastCollect = *stamp
				}
			}
			if rec.Storage.Status == pipelineStorageVerified {
				if rec.Storage.StoredAt != nil && rec.Storage.StoredAt.After(lastProject) {
					lastProject = *rec.Storage.StoredAt
				}
				if rec.Storage.Rows != nil {
					totalRows += *rec.Storage.Rows
					if *rec.Storage.Rows <= 0 {
						zeroProjection = true
					}
				} else {
					rowsKnown = false
				}
				if rec.Data.AsOf != nil {
					if latestDataDate == nil || rec.Data.AsOf.After(*latestDataDate) {
						copyDate := rec.Data.AsOf.UTC()
						latestDataDate = &copyDate
					}
				}
			} else if rec.Storage.Status == pipelineStorageMissing || rec.Storage.Status == pipelineStorageMismatch {
				zeroProjection = true
				rowsKnown = false
			} else {
				rowsKnown = false
				unknownProjection = true
			}
		} else if verdict.Verdict == pipelineVerdictPendingActivation {
			unknownProjection = true
		} else {
			rowsKnown = false
			unknownProjection = true
		}
		if verdict.DataAdvanced != nil {
			if *verdict.DataAdvanced {
				advancedTrue = true
			} else {
				advancedFalse = true
			}
		}
	}
	if activeJobs > 0 || pausedJobs > 0 {
		if activeJobs > 0 {
			status.ScheduleState = "active"
		} else {
			status.ScheduleState = "paused_by_policy"
		}
	}
	if chosenSet {
		status.State = chosen.State
		status.Severity = chosen.Severity
		status.Reason = pipelinePublicReason(chosen.Reason)
	}
	if pausedJobs == len(jobs) {
		status.State = PipelineStatePaused
		status.Severity = PipelineSeverityOK
		status.Reason = "paused_by_policy"
		status.ScheduleState = "paused_by_policy"
	}
	if !lastCollect.IsZero() {
		value := lastCollect.UTC().Format(time.RFC3339)
		status.LastCollectOKAt = &value
	}
	if !lastProject.IsZero() {
		value := lastProject.UTC().Format(time.RFC3339)
		status.LastProjectOKAt = &value
	}
	if latestDataDate != nil {
		value := latestDataDate.UTC().Format("2006-01-02")
		status.LatestDataDate = &value
		nowDate := time.Date(now.Year(), now.Month(), now.Day(), 0, 0, 0, 0, time.UTC)
		age := int(nowDate.Sub(*latestDataDate).Hours() / 24)
		if age < 0 {
			age = 0
		}
		status.DataAgeDays = &age
	}
	if rowsKnown && !unknownProjection && latestDataDate != nil {
		value := totalRows
		status.RowCount = &value
	}
	if zeroProjection {
		value := false
		status.ProjectedRowsPositive = &value
	} else if rowsKnown && !unknownProjection && totalRows > 0 {
		value := true
		status.ProjectedRowsPositive = &value
	}
	if advancedFalse {
		value := false
		status.ContentAdvanced = &value
	} else if advancedTrue && !unknownProjection {
		value := true
		status.ContentAdvanced = &value
	}
	if currentJobCount == 0 && pausedJobs < len(jobs) {
		status.State = PipelineStateUnknown
		status.Severity = PipelineSeverityUnknown
		status.Reason = "no_active_job"
	}
	if !observationStart.IsZero() {
		value := observationStart.UTC().Format(time.RFC3339)
		status.ObservationStartedAt = &value
	}
	status.PreStartHistoryUnknown = preStartUnknown
	status.ObservationPeriodShort = observationShort
	return status
}

func (r *PipelineJobJudgment) validateEvaluatedRecord() error {
	if r == nil {
		return pipelineJudgmentInvalid("nil")
	}
	if _, ok := pipelineScheduledJobDefinitions[r.Job]; !ok {
		return pipelineJudgmentInvalid("unknown_job")
	}
	if !pipelineKnownJobDomains[r.Domain] {
		return pipelineJudgmentInvalid("invalid_domain")
	}
	if r.JudgmentID == "" || r.Slot == "" || r.ObservedAt.IsZero() {
		return pipelineJudgmentInvalid("missing_identity")
	}
	return nil
}

// ValidatePipelineJobRecordForEvaluation is kept for sources that construct
// records programmatically (fixtures/tests) instead of JSON.
func ValidatePipelineJobRecordForEvaluation(r *PipelineJobJudgment) error {
	if err := r.validateEvaluatedRecord(); err != nil {
		return err
	}
	if r.Execution.Outcome == "" || r.Storage.Status == "" || r.Schedule.Lifecycle == "" {
		return pipelineJudgmentInvalid("incomplete_record")
	}
	return nil
}

func recordHasCompleteVerifiedStorage(record *PipelineJobJudgment, definition pipelineJobDefinition) bool {
	if record == nil || record.Execution.Outcome != pipelineJobOutcomeSuccess || record.Storage.Status != pipelineStorageVerified {
		return false
	}
	if record.Storage.Rows != nil && *record.Storage.Rows <= 0 {
		return false
	}
	expected := int64(definition.expectedOutputs)
	if expected <= 0 {
		expected = 1
	}
	complete := int64(0)
	if record.Storage.CompleteOutputs != nil {
		complete = *record.Storage.CompleteOutputs
	} else if expected == 1 && record.Storage.Rows != nil && *record.Storage.Rows > 0 {
		complete = 1
	}
	return complete >= expected
}

func fmtPipelineSlotCounts(verdict pipelineJobVerdict) string {
	return fmt.Sprintf("expected=%d healthy=%d failed=%d zero_rows=%d incomplete=%d missing_record=%d recovered=%d unknown=%d",
		verdict.ExpectedSlots, verdict.HealthySlots, verdict.FailedSlots, verdict.ZeroRowSlots,
		verdict.IncompleteSlots, verdict.MissingRecordSlots, verdict.RecoveredSlots, verdict.UnknownSlots)
}
