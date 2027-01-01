package health

import (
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
}

type pipelineSlotResult struct {
	Job              string
	Domain           string
	Slot             string
	SlotTime         time.Time
	ObservedAt       time.Time
	Verdict          string
	State            string
	Severity         string
	Reason           string
	OriginalVerdict  string
	Recovered        bool
	Current          *PipelineJobJudgment
	Original         *PipelineJobJudgment
	ExpectedOutputs  *int64
	CompleteOutputs  *int64
	StorageRows      *int64
	DataAsOf         *string
	ExecutionOutcome string
	StorageStatus    string
}

type pipelineJobEvaluation struct {
	Job     string
	Domain  string
	Paused  bool
	Verdict pipelineJobVerdict
	Latest  *PipelineJobJudgment
	Records []PipelineJobJudgment
}

func (j pipelineJobEvaluation) publicStatus() (string, string, string, string) {
	return j.Verdict.State, j.Verdict.Severity, j.Verdict.Reason, j.Verdict.Verdict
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

func pipelineVerdictFromExecution(record *PipelineJobJudgment, previousAsOf *time.Time, previousSlotDate time.Time, definition pipelineJobDefinition, now time.Time) (verdict, state, severity, reason string) {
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

func sortedJobRecords(records []PipelineJobJudgment) []PipelineJobJudgment {
	out := append([]PipelineJobJudgment(nil), records...)
	sort.SliceStable(out, func(i, j int) bool {
		if !out[i].ObservedAt.Equal(out[j].ObservedAt) {
			return out[i].ObservedAt.Before(out[j].ObservedAt)
		}
		if out[i].JudgmentID != out[j].JudgmentID {
			return out[i].JudgmentID < out[j].JudgmentID
		}
		return out[i].Slot < out[j].Slot
	})
	return out
}

func recordPrecedes(a, b *PipelineJobJudgment) bool {
	if a == nil || b == nil {
		return false
	}
	if !a.ObservedAt.Equal(b.ObservedAt) {
		return a.ObservedAt.Before(b.ObservedAt)
	}
	if a.JudgmentID != b.JudgmentID {
		return a.JudgmentID < b.JudgmentID
	}
	return false
}

// earlierNonHealthyVerdict returns the first non-healthy raw verdict observed
// before rec in the same slot. It is used both to preserve the original fault
// and to reject unexplained later success as recovery.
func earlierNonHealthyVerdict(rec *PipelineJobJudgment, slotRecords []PipelineJobJudgment, prevAsOf *time.Time, prevDate time.Time, definition pipelineJobDefinition, now time.Time) (string, bool) {
	for i := range slotRecords {
		other := &slotRecords[i]
		if other.JudgmentID == rec.JudgmentID && other.ObservedAt.Equal(rec.ObservedAt) {
			continue
		}
		if !recordPrecedes(other, rec) {
			continue
		}
		verdict, _, _, _ := pipelineVerdictFromExecution(other, prevAsOf, prevDate, definition, now)
		if isHistoricalFaultVerdict(verdict) {
			return verdict, true
		}
	}
	return "", false
}

// validRecoveryLink requires the explicit recovery_* linkage and a healthy
// success record that belongs to the original slot. If the referenced
// original failure judgment is present in the slot records, it must precede
// the recovery and must not itself be healthy. Explicit linkage is also
// accepted when the original failure predates the lookup window or the
// original interval was missing, as long as the recovery record names both
// the original failure execution and the original slot.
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

// recoveryStorageTimestampConsistent treats storage.stored_at only as a
// consistency signal: a valid stored result cannot be stamped before the
// recovery execution itself ended, and a copied original-failure end time is
// treated as unconfirmed while producer corrections are pending.
func storageTimestampConsistent(rec *PipelineJobJudgment, originalFailure *PipelineJobJudgment) bool {
	if rec == nil || rec.Storage.Status != pipelineStorageVerified {
		return false
	}
	storedAt := rec.Storage.StoredAt
	if storedAt == nil {
		return true
	}
	recEnd := rec.Execution.EndedAt
	if recEnd == nil {
		recEnd = rec.Execution.StartedAt
	}
	if recEnd != nil && storedAt.Before(*recEnd) {
		return false
	}
	if originalFailure != nil && originalFailure.Execution.EndedAt != nil && storedAt.Equal(*originalFailure.Execution.EndedAt) {
		if recEnd == nil || !storedAt.Equal(*recEnd) {
			return false
		}
	}
	return true
}

func recoveryStorageTimestampConsistent(rec *PipelineJobJudgment, originalFailure *PipelineJobJudgment) bool {
	if rec == nil || rec.Recovery == nil {
		return false
	}
	return storageTimestampConsistent(rec, originalFailure)
}

// isImplicitMissingExecutionFill recognizes a later run assigned to an
// expected original slot without any execution record by its missing deadline:
// the record carries the original slot label, its execution was scheduled for
// a different (later) time than the original expected run, no other execution
// exists in the slot (append-only repeat observations of the same fill run are
// allowed), it is inside loaded coverage, and original-slot storage is
// confirmed by the healthy unique-target verdict.
func isImplicitMissingExecutionFill(rec *PipelineJobJudgment, slotRecords []PipelineJobJudgment, slotKey string, expectedSlotTime time.Time, coverageLower time.Time, rawVerdict string) bool {
	if rec == nil || rec.Recovery != nil || rawVerdict != pipelineVerdictHealthy {
		return false
	}
	if rec.Slot != slotKey {
		return false
	}
	for i := range slotRecords {
		other := &slotRecords[i]
		if other.JudgmentID == rec.JudgmentID && other.ObservedAt.Equal(rec.ObservedAt) {
			continue
		}
		if other.Execution.FlowRunID == "" || other.Execution.FlowRunID != rec.Execution.FlowRunID ||
			!other.scheduledTime().Equal(rec.scheduledTime()) {
			return false
		}
		if other.Execution.Outcome != pipelineJobOutcomeSuccess && other.Execution.Outcome != pipelineJobOutcomeScheduled {
			return false
		}
	}
	if !rec.scheduledTime().After(expectedSlotTime.UTC()) {
		return false
	}
	if expectedSlotTime.Before(coverageLower) {
		return false
	}
	return storageTimestampConsistent(rec, nil)
}

type pipelineRecoveryAssessment struct {
	Claim           bool
	Fill            bool
	LinkState       string
	StorageState    string
	Outcome         string
	OriginalFailure *PipelineJobJudgment
}

// assessRecoveryRecord evaluates the three separate pieces of evidence:
// requested link (explicit recovery object matching an actual prior failure
// record, or an explicit missing-execution fill claim), original-slot storage
// confirmation, and service reflection (not inferable here, always unknown).
func assessRecoveryRecord(rec *PipelineJobJudgment, slotRecords []PipelineJobJudgment, slotKey string, prevAsOf *time.Time, prevDate time.Time, definition pipelineJobDefinition, now time.Time, coverageLower time.Time, rawVerdict string) pipelineRecoveryAssessment {
	assessment := pipelineRecoveryAssessment{LinkState: "none", StorageState: "not_applicable"}
	if rec == nil || rec.Recovery == nil {
		return assessment
	}
	assessment.Claim = true
	if rec.Execution.Outcome != pipelineJobOutcomeSuccess ||
		rec.Recovery.RecoveryExecutionID == "" || rec.Recovery.RecoveryExecutionID != rec.Execution.FlowRunID ||
		rec.Recovery.OriginalSlot != slotKey || !pipelineRecoveryOriginalSlotExpected(rec.Job, definition, rec.Recovery.OriginalSlotTime) {
		assessment.LinkState = "mismatch"
		assessment.Outcome = pipelineVerdictRecoveryLinkMismatch
		return assessment
	}
	claimedFailureID := rec.Recovery.OriginalFailureExecutionID
	if claimedFailureID == "" {
		// No failure link: this is only valid as a fill of an expected slot
		// that had no execution at all inside loaded coverage.
		for i := range slotRecords {
			other := &slotRecords[i]
			if other.JudgmentID == rec.JudgmentID && other.ObservedAt.Equal(rec.ObservedAt) {
				continue
			}
			// Append-only repeated observations of the same fill execution are
			// the same claim, not another execution in the slot.
			if other.Recovery != nil && other.Recovery.RecoveryExecutionID == rec.Recovery.RecoveryExecutionID {
				continue
			}
			assessment.LinkState = "mismatch"
			assessment.Outcome = pipelineVerdictRecoveryLinkMismatch
			return assessment
		}
		if rec.Recovery.OriginalSlotTime.Before(coverageLower) {
			assessment.LinkState = "scope_unknown"
			assessment.Outcome = pipelineVerdictRecoveryScopeUnknown
			return assessment
		}
		assessment.Fill = true
		assessment.LinkState = "confirmed"
	} else {
		if claimedFailureID == rec.Recovery.RecoveryExecutionID {
			assessment.LinkState = "mismatch"
			assessment.Outcome = pipelineVerdictRecoveryLinkMismatch
			return assessment
		}
		matchedFound := false
		matchedValid := false
		for i := range slotRecords {
			other := &slotRecords[i]
			if other.JudgmentID == rec.JudgmentID && other.ObservedAt.Equal(rec.ObservedAt) {
				continue
			}
			if other.Execution.FlowRunID != claimedFailureID {
				continue
			}
			matchedFound = true
			if !recordPrecedes(other, rec) {
				continue
			}
			verdict, _, _, _ := pipelineVerdictFromExecution(other, prevAsOf, prevDate, definition, now)
			if !isHistoricalFaultVerdict(verdict) {
				continue
			}
			matchedValid = true
			copyRec := *other
			assessment.OriginalFailure = &copyRec
			break
		}
		if !matchedFound {
			if rec.Recovery.OriginalSlotTime.Before(coverageLower) {
				assessment.LinkState = "scope_unknown"
				assessment.Outcome = pipelineVerdictRecoveryScopeUnknown
				return assessment
			}
			assessment.LinkState = "mismatch"
			assessment.Outcome = pipelineVerdictRecoveryLinkMismatch
			return assessment
		}
		if !matchedValid {
			assessment.LinkState = "mismatch"
			assessment.Outcome = pipelineVerdictRecoveryLinkMismatch
			return assessment
		}
		assessment.LinkState = "confirmed"
	}
	if rawVerdict != pipelineVerdictHealthy {
		assessment.StorageState = "unverified"
		assessment.Outcome = pipelineVerdictRecoveryStorageUnverified
		return assessment
	}
	if rec.Recovery.StoredOriginalSlot != "" && rec.Recovery.StoredOriginalSlot != rec.Recovery.OriginalSlot {
		assessment.StorageState = "unverified"
		assessment.Outcome = pipelineVerdictRecoveryStorageUnverified
		return assessment
	}
	if !recoveryStorageTimestampConsistent(rec, assessment.OriginalFailure) {
		assessment.StorageState = "unverified"
		assessment.Outcome = pipelineVerdictRecoveryStorageUnverified
		return assessment
	}
	assessment.StorageState = "confirmed"
	if assessment.Fill {
		assessment.Outcome = pipelineVerdictMissingExecutionFilled
	} else {
		assessment.Outcome = pipelineVerdictRecovered
	}
	return assessment
}

func recoverySlotOriginalVerdict(hadEarlierFault bool, earlierFaultVerdict string, assessment pipelineRecoveryAssessment, slotRecords []PipelineJobJudgment, rec *PipelineJobJudgment, prevAsOf *time.Time, prevDate time.Time, definition pipelineJobDefinition, now time.Time) string {
	if hadEarlierFault {
		return earlierFaultVerdict
	}
	if assessment.OriginalFailure != nil {
		verdict, _, _, _ := pipelineVerdictFromExecution(assessment.OriginalFailure, prevAsOf, prevDate, definition, now)
		if verdict != pipelineVerdictHealthy {
			return verdict
		}
	}
	for i := range slotRecords {
		other := &slotRecords[i]
		if rec != nil && other.JudgmentID == rec.JudgmentID && other.ObservedAt.Equal(rec.ObservedAt) {
			continue
		}
		if rec != nil && !recordPrecedes(other, rec) {
			continue
		}
		verdict, _, _, _ := pipelineVerdictFromExecution(other, prevAsOf, prevDate, definition, now)
		if verdict == pipelineVerdictHealthy {
			return pipelineVerdictHealthy
		}
	}
	return pipelineVerdictRecordMissing
}

func recordsByScheduledSlot(records []PipelineJobJudgment) map[string][]PipelineJobJudgment {
	grouped := map[string][]PipelineJobJudgment{}
	for _, rec := range records {
		key := rec.slotLabelKey()
		grouped[key] = append(grouped[key], rec)
	}
	for key := range grouped {
		grouped[key] = sortedJobRecords(grouped[key])
	}
	return grouped
}

func latestRecordForSlot(records []PipelineJobJudgment) *PipelineJobJudgment {
	if len(records) == 0 {
		return nil
	}
	sorted := sortedJobRecords(records)
	last := sorted[len(sorted)-1]
	return &last
}

func earliestRecordForSlot(records []PipelineJobJudgment) *PipelineJobJudgment {
	if len(records) == 0 {
		return nil
	}
	sorted := sortedJobRecords(records)
	first := sorted[0]
	return &first
}

func evaluateActiveJob(job string, definition pipelineJobDefinition, allRecords []PipelineJobJudgment, from, to, now time.Time) pipelineJobEvaluation {
	ev := pipelineJobEvaluation{Job: job, Domain: definition.domain, Paused: definition.paused}
	coverageLower := pipelineLoadedCoverageLower(from)
	var jobRecords []PipelineJobJudgment
	for _, rec := range allRecords {
		if rec.Job == job {
			jobRecords = append(jobRecords, rec)
		}
	}
	ev.Records = sortedJobRecords(jobRecords)
	latest := latestRecordForSlot(ev.Records)
	if latest != nil && latest.ObservedAt.Before(now.UTC().Add(-pipelineJobStatusLookback)) {
		ev.Latest = latest
		ev.Verdict = pipelineJobVerdict{
			Verdict:         pipelineVerdictStale,
			State:           PipelineStateUnknown,
			Severity:        PipelineSeverityUnknown,
			Reason:          "judgment_history_stale",
			OriginalVerdict: pipelineVerdictStale,
			LatestRecord:    latest,
		}
		return ev
	}
	if latest != nil && latest.Schedule.Lifecycle == pipelineLifecycleRegisteredPaused {
		ev.Latest = latest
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

	var activationStart *time.Time
	if latest != nil && latest.Schedule.Lifecycle == pipelineLifecycleActivated && latest.Schedule.ActivatedAt != nil {
		copyTime := latest.Schedule.ActivatedAt.UTC()
		activationStart = &copyTime
	}
	expectedSlots, unknownCoverage, err := pipelineExpectedSlots(job, from, to)
	if err != nil {
		ev.Latest = latest
		ev.Verdict = pipelineJobVerdict{
			Verdict:  pipelineVerdictInvalid,
			State:    PipelineStateUnknown,
			Severity: PipelineSeverityUnknown,
			Reason:   "schedule_invalid",
		}
		return ev
	}
	if unknownCoverage {
		ev.Latest = latest
		ev.Verdict = pipelineJobVerdict{
			Verdict:         pipelineVerdictScheduleHistoryUnknown,
			State:           PipelineStateUnknown,
			Severity:        PipelineSeverityUnknown,
			Reason:          "schedule_history_unknown",
			OriginalVerdict: pipelineVerdictScheduleHistoryUnknown,
			LatestRecord:    latest,
		}
		return ev
	}
	grouped := recordsByScheduledSlot(ev.Records)
	var lastGoodAsOf *time.Time
	var lastGoodSlotDate time.Time
	// Seed data-date advancement from the latest complete stored record
	// before this evaluation window so the first expected slot in the window
	// has a baseline instead of being falsely unknown on every rolling window.
	var baseline *PipelineJobJudgment
	for i := range ev.Records {
		rec := &ev.Records[i]
		if rec.evaluationSlotTime(definition).Before(from) && recordHasCompleteVerifiedStorage(rec, definition) && rec.Data.AsOf != nil {
			if baseline == nil || rec.ObservedAt.After(baseline.ObservedAt) {
				copyRec := *rec
				baseline = &copyRec
			}
		}
	}
	if baseline != nil {
		asOf := baseline.Data.AsOf.UTC()
		lastGoodAsOf = &asOf
		lastGoodSlotDate = baseline.evaluationSlotTime(definition).UTC()
	}
	slots := make([]pipelineSlotResult, 0, len(expectedSlots))
	seenSlotKeys := map[string]bool{}
	totalCounts := map[string]int{}

	for _, slotTime := range expectedSlots {
		if activationStart != nil && slotTime.Before(*activationStart) {
			continue
		}
		key := pipelineExpectedSlotKey(definition, slotTime)
		seenSlotKeys[key] = true
		slotRecords := grouped[key]
		if len(slotRecords) == 0 {
			if !shouldCountMissingSlot(slotTime, now) {
				continue
			}
			res := pipelineSlotResult{
				Job: job, Domain: definition.domain, Slot: key, SlotTime: slotTime.UTC(),
				ObservedAt: slotTime.Add(pipelineJobMissingGrace).UTC(),
				Verdict:    pipelineVerdictRecordMissing, State: PipelineStateUnknown,
				Severity: PipelineSeverityUnknown, Reason: "expected_slot_record_missing",
				OriginalVerdict: pipelineVerdictRecordMissing,
			}
			slots = append(slots, res)
			totalCounts["missing"]++
			continue
		}
		first := earliestRecordForSlot(slotRecords)
		latestSlot := latestRecordForSlot(slotRecords)
		if first == nil || latestSlot == nil {
			continue
		}
		// A slot record that is still registered-paused means the approved
		// schedule has not actually activated yet; it is not a miss.
		if latestSlot.Schedule.Lifecycle == pipelineLifecycleRegisteredPaused {
			continue
		}
		var prevAsOf *time.Time
		if lastGoodAsOf != nil {
			copyValue := *lastGoodAsOf
			prevAsOf = &copyValue
		}
		curVerdict, curState, curSeverity, curReason := pipelineVerdictFromExecution(latestSlot, prevAsOf, lastGoodSlotDate, definition, now)
		origVerdict, _, _, _ := pipelineVerdictFromExecution(first, prevAsOf, lastGoodSlotDate, definition, now)
		earlierFaultVerdict, hadEarlierFault := earlierNonHealthyVerdict(latestSlot, slotRecords, prevAsOf, lastGoodSlotDate, definition, now)
		deadline := slotTime.Add(pipelineJobMissingGrace)
		hadRecordByDeadline := false
		for _, slotRec := range slotRecords {
			if !slotRec.ObservedAt.After(deadline) && !slotRec.ObservedAt.After(now) {
				hadRecordByDeadline = true
				break
			}
		}
		lateMissing := !hadRecordByDeadline && !deadline.After(now)
		res := pipelineSlotResult{
			Job: job, Domain: definition.domain, Slot: key,
			SlotTime: slotTime.UTC(), ObservedAt: latestSlot.ObservedAt.UTC(),
			Verdict: curVerdict, State: curState, Severity: curSeverity, Reason: curReason,
			OriginalVerdict: origVerdict, Current: latestSlot, Original: first,
			ExecutionOutcome: latestSlot.Execution.Outcome, StorageStatus: latestSlot.Storage.Status,
		}
		if latestSlot.Data.AsOf != nil {
			value := latestSlot.Data.AsOf.Format("2006-01-02")
			res.DataAsOf = &value
		}
		if latestSlot.Storage.Rows != nil {
			copyRows := *latestSlot.Storage.Rows
			res.StorageRows = &copyRows
		}
		res.ExpectedOutputs = expectedOutputsValue(definition)
		if latestSlot.Storage.CompleteOutputs != nil {
			copyComplete := *latestSlot.Storage.CompleteOutputs
			res.CompleteOutputs = &copyComplete
		} else if definition.expectedOutputs == 1 && latestSlot.Storage.Rows != nil && *latestSlot.Storage.Rows > 0 {
			complete := int64(1)
			res.CompleteOutputs = &complete
		}
		assessment := assessRecoveryRecord(latestSlot, slotRecords, key, prevAsOf, lastGoodSlotDate, definition, now, coverageLower, curVerdict)
		if assessment.Claim {
			res.OriginalVerdict = recoverySlotOriginalVerdict(hadEarlierFault, earlierFaultVerdict, assessment, slotRecords, latestSlot, prevAsOf, lastGoodSlotDate, definition, now)
			res.Recovered = assessment.Outcome == pipelineVerdictRecovered
			switch assessment.Outcome {
			case pipelineVerdictRecovered, pipelineVerdictMissingExecutionFilled:
				res.Verdict = assessment.Outcome
				res.State = PipelineStateProjectionStalled
				res.Severity = PipelineSeverityWarn
				if assessment.Outcome == pipelineVerdictRecovered {
					res.Reason = "recovered_after_failure"
					totalCounts["recovered"]++
				} else {
					res.Reason = "missing_execution_filled"
					totalCounts["filled"]++
				}
				if lateMissing {
					totalCounts["missing"]++
				}
			default:
				res.Verdict = assessment.Outcome
				res.State = PipelineStateUnknown
				res.Severity = PipelineSeverityUnknown
				res.Reason = assessment.Outcome
				if lateMissing && !hadEarlierFault {
					totalCounts["missing"]++
				} else {
					totalCounts["unknown"]++
				}
			}
		} else if curVerdict == pipelineVerdictHealthy {
			if !hadEarlierFault && isImplicitMissingExecutionFill(latestSlot, slotRecords, key, slotTime, coverageLower, curVerdict) {
				res.Verdict = pipelineVerdictMissingExecutionFilled
				res.State = PipelineStateProjectionStalled
				res.Severity = PipelineSeverityWarn
				res.Reason = "missing_execution_filled"
				res.OriginalVerdict = pipelineVerdictRecordMissing
				res.Recovered = false
				totalCounts["filled"]++
				totalCounts["missing"]++
			} else if hadEarlierFault || lateMissing {
				res.Verdict = pipelineVerdictRecoveryLinkMissing
				res.State = PipelineStateUnknown
				res.Severity = PipelineSeverityUnknown
				res.Reason = "recovery_link_missing"
				if hadEarlierFault {
					res.OriginalVerdict = earlierFaultVerdict
				} else {
					res.OriginalVerdict = pipelineVerdictRecordMissing
				}
				if lateMissing && !hadEarlierFault {
					totalCounts["missing"]++
				} else {
					totalCounts["unknown"]++
				}
			} else {
				totalCounts["healthy"]++
			}
		} else {
			switch curVerdict {
			case pipelineVerdictExecutionSucceededZeroRows:
				totalCounts["zero_rows"]++
			case pipelineVerdictExecutionSucceededIncompleteOutputs:
				totalCounts["incomplete"]++
			case pipelineVerdictExecutionFailed, pipelineVerdictExecutionCancelled, pipelineVerdictExecutionSucceededStorageMissing, pipelineVerdictStorageMismatch:
				totalCounts["failed"]++
			case pipelineVerdictDataDateStalled:
				totalCounts["data_stalled"]++
			default:
				totalCounts["unknown"]++
			}
		}
		slots = append(slots, res)
		updateBaseline := res.Verdict != pipelineVerdictRecoveryLinkMissing
		if assessment.Claim {
			updateBaseline = assessment.Outcome == pipelineVerdictRecovered || assessment.Outcome == pipelineVerdictMissingExecutionFilled
		} else if res.Verdict == pipelineVerdictMissingExecutionFilled {
			updateBaseline = true
		}
		if updateBaseline && recordHasCompleteVerifiedStorage(latestSlot, definition) && latestSlot.Data.AsOf != nil {
			asOf := latestSlot.Data.AsOf.UTC()
			if lastGoodAsOf == nil || asOf.After(*lastGoodAsOf) {
				copyAsOf := asOf
				lastGoodAsOf = &copyAsOf
			}
			lastGoodSlotDate = latestSlot.evaluationSlotTime(definition).UTC()
		}
	}
	// Include observed slots which fall outside the cron grid (for example a
	// source cycle label) so they are still judged and visible in history.
	for key, slotRecords := range grouped {
		if seenSlotKeys[key] {
			continue
		}
		latestSlot := latestRecordForSlot(slotRecords)
		earliest := earliestRecordForSlot(slotRecords)
		if latestSlot == nil || earliest == nil || latestSlot.Schedule.Lifecycle == pipelineLifecycleRegisteredPaused {
			continue
		}
		slotTime := latestSlot.evaluationSlotTime(definition).UTC()
		if slotTime.Before(from) || slotTime.After(to) {
			continue
		}
		if _, known := definition.scheduleAt(slotTime); !known {
			continue
		}
		if activationStart != nil && slotTime.Before(*activationStart) {
			continue
		}
		deadline := slotTime.Add(pipelineJobMissingGrace)
		hadRecordByDeadline := false
		for _, slotRec := range slotRecords {
			if !slotRec.ObservedAt.After(deadline) && !slotRec.ObservedAt.After(now) {
				hadRecordByDeadline = true
				break
			}
		}
		lateMissing := !hadRecordByDeadline && !deadline.After(now)
		verdict, state, severity, reason := pipelineVerdictFromExecution(latestSlot, nil, time.Time{}, definition, now)
		origVerdict, _, _, _ := pipelineVerdictFromExecution(earliest, nil, time.Time{}, definition, now)
		earlierFaultVerdict, hadEarlierFault := earlierNonHealthyVerdict(latestSlot, slotRecords, nil, time.Time{}, definition, now)
		res := pipelineSlotResult{
			Job: job, Domain: definition.domain, Slot: key, SlotTime: slotTime,
			ObservedAt: latestSlot.ObservedAt.UTC(), Verdict: verdict, State: state,
			Severity: severity, Reason: reason, OriginalVerdict: origVerdict,
			Current: latestSlot, Original: earliest, ExecutionOutcome: latestSlot.Execution.Outcome,
			StorageStatus: latestSlot.Storage.Status,
		}
		assessment := assessRecoveryRecord(latestSlot, slotRecords, key, nil, time.Time{}, definition, now, coverageLower, verdict)
		if assessment.Claim {
			res.OriginalVerdict = recoverySlotOriginalVerdict(hadEarlierFault, earlierFaultVerdict, assessment, slotRecords, latestSlot, nil, time.Time{}, definition, now)
			res.Recovered = assessment.Outcome == pipelineVerdictRecovered
			switch assessment.Outcome {
			case pipelineVerdictRecovered, pipelineVerdictMissingExecutionFilled:
				res.Verdict = assessment.Outcome
				res.State = PipelineStateProjectionStalled
				res.Severity = PipelineSeverityWarn
				if assessment.Outcome == pipelineVerdictRecovered {
					res.Reason = "recovered_after_failure"
					totalCounts["recovered"]++
				} else {
					res.Reason = "missing_execution_filled"
					totalCounts["filled"]++
				}
				if lateMissing {
					totalCounts["missing"]++
				}
			default:
				res.Verdict = assessment.Outcome
				res.State = PipelineStateUnknown
				res.Severity = PipelineSeverityUnknown
				res.Reason = assessment.Outcome
				if lateMissing && !hadEarlierFault {
					totalCounts["missing"]++
				} else {
					totalCounts["unknown"]++
				}
			}
		} else if verdict == pipelineVerdictHealthy && (hadEarlierFault || lateMissing) {
			res.Verdict = pipelineVerdictRecoveryLinkMissing
			res.State = PipelineStateUnknown
			res.Severity = PipelineSeverityUnknown
			res.Reason = "recovery_link_missing"
			if hadEarlierFault {
				res.OriginalVerdict = earlierFaultVerdict
			} else {
				res.OriginalVerdict = pipelineVerdictRecordMissing
			}
			if lateMissing && !hadEarlierFault {
				totalCounts["missing"]++
			} else {
				totalCounts["unknown"]++
			}
		}
		slots = append(slots, res)
	}
	ev.Latest = latest
	ev.Verdict = aggregateJobVerdict(job, definition, latest, slots, now, totalCounts)
	return ev
}

func expectedOutputsValue(definition pipelineJobDefinition) *int64 {
	value := int64(definition.expectedOutputs)
	if value <= 0 {
		value = 1
	}
	return &value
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
	// judgment can never hide an earlier missed expected interval.
	rank := map[string]int{PipelineSeverityOK: 1, PipelineSeverityWarn: 2, PipelineSeverityUnknown: 3, PipelineSeverityCritical: 4}
	chosen := pipelineSlotResult{Verdict: pipelineVerdictHealthy, State: PipelineStateHealthy, Severity: PipelineSeverityOK, Reason: "healthy"}
	for _, slot := range slots {
		if slot.Verdict == pipelineVerdictRecovered || slot.Verdict == pipelineVerdictMissingExecutionFilled || slot.Verdict == pipelineVerdictHealthy {
			continue
		}
		if rank[slot.Severity] > rank[chosen.Severity] ||
			(rank[slot.Severity] == rank[chosen.Severity] && chosen.Verdict == pipelineVerdictHealthy) {
			chosen = slot
		}
	}
	if chosen.Verdict != pipelineVerdictHealthy {
		// Stale applies to the current judgment's validity, not historical
		// slot evaluations. If no unresolved critical/unknown/ warn slot
		// exists, the latest record validity decides.
		verdict.Verdict = chosen.Verdict
		verdict.State = chosen.State
		verdict.Severity = chosen.Severity
		verdict.Reason = chosen.Reason
		verdict.DataAdvanced = dataAdvancedForSlots(slots)
		return verdict
	}

	// Latest freshness validity check for activated schedules.
	if latest != nil && latest.Schedule.Lifecycle == pipelineLifecycleActivated {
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
	verdict.DataAdvanced = dataAdvancedForSlots(slots)
	return verdict
}

func dataAdvancedForSlots(slots []pipelineSlotResult) *bool {
	hasFault := false
	hasHealthy := false
	for _, slot := range slots {
		switch slot.Verdict {
		case pipelineVerdictHealthy:
			hasHealthy = true
		case pipelineVerdictRecovered, pipelineVerdictMissingExecutionFilled, pipelineVerdictDataDateStalled:
			hasFault = true
			hasHealthy = true
		}
	}
	if hasFault {
		value := false
		return &value
	}
	if hasHealthy {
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
	var latestObserved time.Time
	observedAny := false
	for job := range pipelineScheduledJobDefinitions {
		ev := evals[job]
		if ev.Latest != nil && ev.Latest.ObservedAt.After(latestObserved) {
			latestObserved = ev.Latest.ObservedAt
			observedAny = true
		}
		for _, rec := range ev.Records {
			if rec.ObservedAt.After(latestObserved) {
				latestObserved = rec.ObservedAt
				observedAny = true
			}
		}
	}
	if observedAny {
		formatted := latestObserved.UTC().Format(time.RFC3339)
		doc.ReceiptReportedAt = &formatted
	} else {
		doc.ReceiptState = "unavailable"
	}
	receiptStale := latestObserved.Before(now.Add(-7*24*time.Hour)) && observedAny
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
	rank := map[string]int{PipelineSeverityUnknown: 3, PipelineSeverityOK: 1, PipelineSeverityWarn: 2, PipelineSeverityCritical: 4}
	var chosen pipelineJobVerdict
	chosenSet := false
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

	for _, job := range jobs {
		ev := evals[job]
		if ev.Paused {
			pausedJobs++
			continue
		}
		activeJobs++
		currentJobCount++
		verdict := ev.Verdict
		if !chosenSet || rank[verdict.Severity] > rank[chosen.Severity] {
			chosen = verdict
			chosenSet = true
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
		status.Reason = chosen.Reason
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
	if currentJobCount == 0 {
		status.State = PipelineStateUnknown
		status.Severity = PipelineSeverityUnknown
		status.Reason = "no_active_job"
	}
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
