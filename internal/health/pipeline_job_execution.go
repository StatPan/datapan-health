package health

import (
	"reflect"
	"sort"
	"time"
)

// pipelineJobExecution is one execution identity (Prefect flow run) with its
// current state and chronological observations. All judgment consumers
// (freshness, history, summary counts, and the release gate) operate on this
// normalized list rather than raw append-only observation rows.
type pipelineJobExecution struct {
	Key                  string
	ExecutionID          string
	Current              PipelineJobJudgment
	EffectiveObservation PipelineJobJudgment
	EffectiveAt          time.Time
	Observations         []PipelineJobJudgment
	Transitions          []PipelineJobJudgment
}

func pipelineExecutionStateSame(a, b PipelineJobJudgment) bool {
	a.JudgmentID = ""
	b.JudgmentID = ""
	a.ObservedAt = time.Time{}
	b.ObservedAt = time.Time{}
	a.Previous = nil
	b.Previous = nil
	return reflect.DeepEqual(a, b)
}

type pipelineJobObservationKey struct {
	JudgmentID string
	ObservedAt int64
	Slot       string
}

// normalizePipelineJobExecutions filters observations once to the loaded
// coverage range and upper bound (never later than now or the requested
// window), groups them by execution identity, sorts each execution's
// observations chronologically, and returns executions sorted deterministically
// by current observation.
func normalizePipelineJobExecutions(records []PipelineJobJudgment, job string, from, to, now time.Time) []pipelineJobExecution {
	lower := pipelineLoadedCoverageLower(from)
	upper := to.UTC()
	if now.UTC().Before(upper) {
		upper = now.UTC()
	}
	seen := map[pipelineJobObservationKey]bool{}
	grouped := map[string][]PipelineJobJudgment{}
	for _, rec := range records {
		if rec.Job != job {
			continue
		}
		observed := rec.ObservedAt.UTC()
		if observed.Before(lower) || observed.After(upper) {
			continue
		}
		key := pipelineJobObservationKey{JudgmentID: rec.JudgmentID, ObservedAt: observed.UnixNano(), Slot: rec.Slot}
		if seen[key] {
			continue
		}
		seen[key] = true
		execKey := "judgment:" + rec.JudgmentID + "@" + observed.Format(time.RFC3339Nano)
		if id := rec.Execution.FlowRunID; id != "" {
			execKey = "run:" + id
		}
		grouped[execKey] = append(grouped[execKey], rec)
	}
	out := make([]pipelineJobExecution, 0, len(grouped))
	for key, observations := range grouped {
		sorted := sortedJobRecords(observations)
		if len(sorted) == 0 {
			continue
		}
		current := sorted[len(sorted)-1]
		transitions := make([]PipelineJobJudgment, 0, len(sorted))
		for i := range sorted {
			if i == 0 || !pipelineExecutionStateSame(sorted[i-1], sorted[i]) {
				transitions = append(transitions, sorted[i])
			}
		}
		effective := transitions[len(transitions)-1]
		out = append(out, pipelineJobExecution{
			Key:                  key,
			ExecutionID:          current.Execution.FlowRunID,
			Current:              current,
			EffectiveObservation: effective,
			EffectiveAt:          effective.ObservedAt.UTC(),
			Observations:         sorted,
			Transitions:          transitions,
		})
	}
	sort.SliceStable(out, func(i, j int) bool {
		if !out[i].EffectiveAt.Equal(out[j].EffectiveAt) {
			return out[i].EffectiveAt.Before(out[j].EffectiveAt)
		}
		a, b := out[i].EffectiveObservation, out[j].EffectiveObservation
		if a.JudgmentID != b.JudgmentID {
			return a.JudgmentID < b.JudgmentID
		}
		return out[i].Key < out[j].Key
	})
	return out
}

func latestPipelineJobExecution(executions []pipelineJobExecution) *pipelineJobExecution {
	if len(executions) == 0 {
		return nil
	}
	return &executions[len(executions)-1]
}

func groupPipelineJobExecutionsBySlot(executions []pipelineJobExecution) map[string][]pipelineJobExecution {
	grouped := map[string][]pipelineJobExecution{}
	for _, execution := range executions {
		key := execution.Current.slotLabelKey()
		grouped[key] = append(grouped[key], execution)
	}
	return grouped
}

func sortedPipelineSlotKeys(grouped map[string][]pipelineJobExecution) []string {
	keys := make([]string, 0, len(grouped))
	for key := range grouped {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func slotExecutionObservations(executions []pipelineJobExecution) []PipelineJobJudgment {
	observations := make([]PipelineJobJudgment, 0)
	for _, execution := range executions {
		observations = append(observations, execution.Observations...)
	}
	return sortedJobRecords(observations)
}

func earlierFaultBeforeTarget(observations []PipelineJobJudgment, target *PipelineJobJudgment, prevAsOf *time.Time, prevSlotDate time.Time, definition pipelineJobDefinition, now time.Time) (string, bool) {
	for i := range observations {
		other := &observations[i]
		if target != nil && other.JudgmentID == target.JudgmentID && other.ObservedAt.Equal(target.ObservedAt) {
			continue
		}
		if target != nil && !recordPrecedes(other, target) {
			continue
		}
		verdict, _, _, _ := pipelineVerdictFromExecution(other, prevAsOf, prevSlotDate, definition, now)
		if isHistoricalFaultVerdict(verdict) {
			return verdict, true
		}
	}
	return "", false
}

func pipelineRecoveryExpectedScheduledTime(definition pipelineJobDefinition, originalSlotTime time.Time) time.Time {
	if definition.referenceCycleStep > 0 {
		return originalSlotTime.UTC().Add(definition.referenceCycleLag)
	}
	return originalSlotTime.UTC()
}

func pipelineExecutionMatchesSlotKey(rec *PipelineJobJudgment, definition pipelineJobDefinition, slotKey string) bool {
	if rec == nil || rec.Recovery != nil {
		return true
	}
	return pipelineExpectedSlotKey(definition, rec.scheduledTime()) == slotKey
}

type pipelineSlotClassification struct {
	Result              pipelineSlotResult
	Claim               bool
	Assessment          pipelineRecoveryAssessment
	HadEarlierFault     bool
	EarlierFaultVerdict string
	MissingByDeadline   bool
	DeadlinePassed      bool
	SlotMismatch        bool
}

func classifyPipelineSlotExecutions(slotKey string, slotTime time.Time, executions []pipelineJobExecution, targetIndex int, prevAsOf *time.Time, prevSlotDate time.Time, definition pipelineJobDefinition, now time.Time, coverageLower time.Time) pipelineSlotClassification {
	classification := pipelineSlotClassification{}
	if len(executions) == 0 || targetIndex < 0 || targetIndex >= len(executions) {
		return classification
	}
	targetExecution := &executions[targetIndex]
	latest := &targetExecution.Current
	observations := slotExecutionObservations(executions)
	if len(observations) == 0 {
		observations = append(observations, *latest)
	}
	first := observations[0]
	deadline := slotTime.Add(pipelineJobMissingGrace)
	hadRecordByDeadline := false
	for i := range observations {
		if !observations[i].ObservedAt.After(deadline) {
			hadRecordByDeadline = true
			break
		}
	}
	classification.DeadlinePassed = !deadline.After(now.UTC())
	classification.MissingByDeadline = classification.DeadlinePassed && !hadRecordByDeadline

	curVerdict, curState, curSeverity, curReason := pipelineVerdictFromExecution(latest, prevAsOf, prevSlotDate, definition, now)
	origVerdict, _, _, _ := pipelineVerdictFromExecution(&first, prevAsOf, prevSlotDate, definition, now)
	effectiveTarget := &targetExecution.EffectiveObservation
	classification.EarlierFaultVerdict, classification.HadEarlierFault = earlierFaultBeforeTarget(observations, effectiveTarget, prevAsOf, prevSlotDate, definition, now)
	classification.SlotMismatch = curVerdict == pipelineVerdictHealthy && latest.Recovery == nil && !pipelineExecutionMatchesSlotKey(latest, definition, slotKey)

	res := pipelineSlotResult{
		Job: latest.Job, Domain: definition.domain, Slot: slotKey,
		SlotTime: slotTime.UTC(), ObservedAt: latest.ObservedAt.UTC(),
		Verdict: curVerdict, State: curState, Severity: curSeverity, Reason: curReason,
		OriginalVerdict: origVerdict, Current: latest, Original: &first,
		ExecutionOutcome: latest.Execution.Outcome, StorageStatus: latest.Storage.Status,
		RecoveryLink: "none", OriginalSlotStorage: "not_applicable", ServiceReflection: "not_applicable",
	}
	if latest.Data.AsOf != nil {
		value := latest.Data.AsOf.Format("2006-01-02")
		res.DataAsOf = &value
	}
	if latest.Storage.Rows != nil {
		copyRows := *latest.Storage.Rows
		res.StorageRows = &copyRows
	}
	res.ExpectedOutputs = expectedOutputsValue(definition)
	if latest.Storage.CompleteOutputs != nil {
		copyComplete := *latest.Storage.CompleteOutputs
		res.CompleteOutputs = &copyComplete
	} else if definition.expectedOutputs == 1 && latest.Storage.Rows != nil && *latest.Storage.Rows > 0 {
		complete := int64(1)
		res.CompleteOutputs = &complete
	}

	assessment := assessRecoveryExecution(targetExecution, executions, slotKey, prevAsOf, prevSlotDate, definition, now, coverageLower, curVerdict)
	classification.Claim = assessment.Claim
	classification.Assessment = assessment
	if assessment.Claim {
		res.OriginalVerdict = recoverySlotOriginalVerdictExec(classification.HadEarlierFault, classification.EarlierFaultVerdict, assessment, observations, effectiveTarget, prevAsOf, prevSlotDate, definition, now)
		res.Recovered = assessment.Outcome == pipelineVerdictRecovered
		res.RecoveryLink = assessment.LinkState
		res.OriginalSlotStorage = assessment.StorageState
		res.ServiceReflection = "unknown"
		switch assessment.Outcome {
		case pipelineVerdictRecovered, pipelineVerdictMissingExecutionFilled:
			res.Verdict = assessment.Outcome
			res.State = PipelineStateProjectionStalled
			res.Severity = PipelineSeverityWarn
			if assessment.Outcome == pipelineVerdictRecovered {
				res.Reason = "recovered_after_failure"
			} else {
				res.Reason = "missing_execution_filled"
			}
		default:
			res.Verdict = assessment.Outcome
			res.State = PipelineStateUnknown
			res.Severity = PipelineSeverityUnknown
			res.Reason = assessment.Outcome
		}
	} else if curVerdict == pipelineVerdictHealthy {
		if classification.HadEarlierFault || classification.MissingByDeadline || classification.SlotMismatch {
			res.Verdict = pipelineVerdictRecoveryLinkMissing
			res.State = PipelineStateUnknown
			res.Severity = PipelineSeverityUnknown
			res.Reason = "recovery_link_missing"
			res.RecoveryLink = "missing"
			res.OriginalSlotStorage = "unverified"
			res.ServiceReflection = "unknown"
			if classification.HadEarlierFault {
				res.OriginalVerdict = classification.EarlierFaultVerdict
			} else {
				res.OriginalVerdict = pipelineVerdictRecordMissing
			}
		}
	}
	classification.Result = res
	return classification
}

func assessRecoveryExecution(exec *pipelineJobExecution, executions []pipelineJobExecution, slotKey string, prevAsOf *time.Time, prevDate time.Time, definition pipelineJobDefinition, now time.Time, coverageLower time.Time, rawVerdict string) pipelineRecoveryAssessment {
	assessment := pipelineRecoveryAssessment{LinkState: "none", StorageState: "not_applicable"}
	if exec == nil {
		return assessment
	}
	rec := &exec.Current
	if rec.Recovery == nil {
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
	expectedScheduled := pipelineRecoveryExpectedScheduledTime(definition, rec.Recovery.OriginalSlotTime)
	if rec.scheduledTime().Before(expectedScheduled) || exec.EffectiveObservation.ObservedAt.Before(expectedScheduled) {
		assessment.LinkState = "mismatch"
		assessment.Outcome = pipelineVerdictRecoveryLinkMismatch
		return assessment
	}
	claimedFailureID := rec.Recovery.OriginalFailureExecutionID
	if claimedFailureID == "" {
		if len(executions) != 1 {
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
		for i := range executions {
			otherExec := &executions[i]
			if otherExec.Key == exec.Key {
				continue
			}
			if otherExec.ExecutionID != claimedFailureID && otherExec.Current.Execution.FlowRunID != claimedFailureID {
				continue
			}
			matchedFound = true
			other := &otherExec.Current
			currentVerdict, _, _, _ := pipelineVerdictFromExecution(other, prevAsOf, prevDate, definition, now)
			if !isHistoricalFaultVerdict(currentVerdict) {
				continue
			}
			var failureObservation *PipelineJobJudgment
			for i := range otherExec.Observations {
				obs := &otherExec.Observations[i]
				obsVerdict, _, _, _ := pipelineVerdictFromExecution(obs, prevAsOf, prevDate, definition, now)
				if !isHistoricalFaultVerdict(obsVerdict) {
					continue
				}
				copyObs := *obs
				failureObservation = &copyObs
				break
			}
			if failureObservation == nil || !recordPrecedes(failureObservation, &exec.EffectiveObservation) {
				continue
			}
			matchedValid = true
			assessment.OriginalFailure = failureObservation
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

func recoverySlotOriginalVerdictExec(hadEarlierFault bool, earlierFaultVerdict string, assessment pipelineRecoveryAssessment, observations []PipelineJobJudgment, rec *PipelineJobJudgment, prevAsOf *time.Time, prevDate time.Time, definition pipelineJobDefinition, now time.Time) string {
	if hadEarlierFault {
		return earlierFaultVerdict
	}
	if assessment.OriginalFailure != nil {
		verdict, _, _, _ := pipelineVerdictFromExecution(assessment.OriginalFailure, prevAsOf, prevDate, definition, now)
		if verdict != pipelineVerdictHealthy {
			return verdict
		}
	}
	for i := range observations {
		other := &observations[i]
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
