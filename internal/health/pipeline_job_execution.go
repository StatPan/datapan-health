package health

import (
	"sort"
	"time"
)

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

func pipelineObservationLess(a, b *PipelineJobJudgment) bool {
	if !a.ObservedAt.Equal(b.ObservedAt) {
		return a.ObservedAt.Before(b.ObservedAt)
	}
	return pipelineJudgmentContentOrderKey(*a) < pipelineJudgmentContentOrderKey(*b)
}

// earlierFaultBeforeTarget finds the earliest historical fault strictly before
// target. Same-instant observations are never ordered by judgment_id; if the
// earliest fault instant itself holds differing fault results, the original
// verdict is conflict-unknown rather than an arbitrary pick.
func earlierFaultBeforeTarget(executions []pipelineJobExecution, target *PipelineJobJudgment, prevAsOf *time.Time, prevSlotDate time.Time, definition pipelineJobDefinition, now time.Time, v2Baseline *pipelineV2Baseline) (string, bool) {
	var earliestTime time.Time
	verdicts := map[string]bool{}
	found := false
	for i := range executions {
		for j := range executions[i].Observations {
			other := &executions[i].Observations[j]
			if pipelineObservationIsMetadataUpdate(other) {
				continue
			}
			if target != nil && !other.ObservedAt.Before(target.ObservedAt) {
				continue
			}
			verdict, _, _, _ := pipelineVerdictFromExecution(other, prevAsOf, prevSlotDate, definition, now, v2Baseline)
			if !isHistoricalFaultVerdict(verdict) {
				continue
			}
			if !found || other.ObservedAt.Before(earliestTime) {
				earliestTime = other.ObservedAt
				verdicts = map[string]bool{verdict: true}
				found = true
				continue
			}
			if other.ObservedAt.Equal(earliestTime) {
				verdicts[verdict] = true
			}
		}
	}
	if !found {
		return "", false
	}
	if len(verdicts) != 1 {
		return pipelineVerdictExecutionUnknown, true
	}
	for verdict := range verdicts {
		return verdict, true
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
	Reconfirmation      bool
	Conflict            bool
	ConflictAt          time.Time
	ConflictRecordIDs   []string
}

// pipelineExecutionIsVerifiedReconfirmation reports whether an execution is a
// verified success for the same expected slot that can re-confirm an already
// recovered slot without downgrading it: success outcome with complete
// verified storage, normal healthy data judgment, and no recovery claim.
func pipelineExecutionIsVerifiedReconfirmation(execution *pipelineJobExecution, slotKey string, prevAsOf *time.Time, prevSlotDate time.Time, definition pipelineJobDefinition, now time.Time, v2Baseline *pipelineV2Baseline) bool {
	if execution == nil {
		return false
	}
	rec := execution.Current
	if rec.Execution.Outcome != pipelineJobOutcomeSuccess || rec.Recovery != nil {
		return false
	}
	if !recordHasCompleteVerifiedStorage(rec, definition) {
		return false
	}
	if !pipelineExecutionMatchesSlotKey(rec, definition, slotKey) {
		return false
	}
	verdict, _, _, _ := pipelineVerdictFromExecution(rec, prevAsOf, prevSlotDate, definition, now, v2Baseline)
	return verdict == pipelineVerdictHealthy
}

func classifyPipelineSlotExecutions(slotKey string, slotTime time.Time, executions []pipelineJobExecution, targetIndex int, prevAsOf *time.Time, prevSlotDate time.Time, definition pipelineJobDefinition, now time.Time, coverageLower time.Time, v2Baseline *pipelineV2Baseline) pipelineSlotClassification {
	base := classifyPipelineSlotExecutionBase(slotKey, slotTime, executions, targetIndex, prevAsOf, prevSlotDate, definition, now, coverageLower, v2Baseline)
	if base.Claim && base.Assessment.Outcome == pipelineVerdictRecovered {
		return base
	}
	if len(executions) == 0 || targetIndex <= 0 || targetIndex >= len(executions) {
		return base
	}
	target := &executions[targetIndex]
	rejectedSuccess := base.Claim &&
		base.Assessment.Outcome != pipelineVerdictRecovered &&
		base.Assessment.Outcome != pipelineVerdictMissingExecutionFilled &&
		target.Current.Execution.Outcome == pipelineJobOutcomeSuccess &&
		pipelineExecutionMatchesSlotKey(target.Current, definition, slotKey)
	if !rejectedSuccess &&
		!pipelineExecutionIsVerifiedReconfirmation(target, slotKey, prevAsOf, prevSlotDate, definition, now, v2Baseline) {
		return base
	}
	for i := targetIndex - 1; i >= 0; i-- {
		if pipelineExecutionIsVerifiedReconfirmation(&executions[i], slotKey, prevAsOf, prevSlotDate, definition, now, v2Baseline) {
			continue
		}
		candidate := classifyPipelineSlotExecutionBase(slotKey, slotTime, executions, i, prevAsOf, prevSlotDate, definition, now, coverageLower, v2Baseline)
		if !candidate.Claim || candidate.Assessment.Outcome != pipelineVerdictRecovered {
			break
		}
		if rejectedSuccess &&
			!pipelineObservationContentsEqual(executions[i].Current, target.Current) {
			break
		}
		result := candidate.Result
		result.ObservedAt = target.Current.ObservedAt.UTC()
		result.Current = target.Current
		result.ExecutionOutcome = target.Current.Execution.Outcome
		result.StorageStatus = target.Current.Storage.Status
		if target.Current.Storage.Rows != nil {
			rows := *target.Current.Storage.Rows
			result.StorageRows = &rows
		}
		if target.Current.Data.AsOf != nil {
			value := target.Current.Data.AsOf.Format("2006-01-02")
			result.DataAsOf = &value
		}
		if target.Current.Storage.CompleteOutputs != nil {
			complete := *target.Current.Storage.CompleteOutputs
			result.CompleteOutputs = &complete
		}
		candidate.Result = result
		candidate.Reconfirmation = true
		return candidate
	}
	return base
}

func classifyPipelineSlotExecutionBase(slotKey string, slotTime time.Time, executions []pipelineJobExecution, targetIndex int, prevAsOf *time.Time, prevSlotDate time.Time, definition pipelineJobDefinition, now time.Time, coverageLower time.Time, v2Baseline *pipelineV2Baseline) pipelineSlotClassification {
	classification := pipelineSlotClassification{}
	if len(executions) == 0 || targetIndex < 0 || targetIndex >= len(executions) {
		return classification
	}
	targetExecution := &executions[targetIndex]
	latest := targetExecution.Current
	var first *PipelineJobJudgment
	deadline := slotTime.Add(pipelineJobMissingGrace)
	hadRecordByDeadline := false
	for i := range executions {
		for j := range executions[i].Observations {
			obs := &executions[i].Observations[j]
			if pipelineObservationIsMetadataUpdate(obs) {
				continue
			}
			if !obs.ObservedAt.After(deadline) {
				hadRecordByDeadline = true
			}
			if first == nil || pipelineObservationLess(obs, first) {
				first = obs
			}
		}
	}
	if first == nil {
		first = latest
	}
	classification.DeadlinePassed = !deadline.After(now.UTC())
	classification.MissingByDeadline = classification.DeadlinePassed && !hadRecordByDeadline

	curVerdict, curState, curSeverity, curReason := pipelineVerdictFromExecution(latest, prevAsOf, prevSlotDate, definition, now, v2Baseline)
	origVerdict, _, _, _ := pipelineVerdictFromExecution(first, prevAsOf, prevSlotDate, definition, now, v2Baseline)
	baselineOutsideCoverage := prevAsOf == nil && !latest.isV2() && pipelineBaselineOutsideCoverage(latest.Job, definition, slotTime, coverageLower)
	effectiveTarget := targetExecution.EffectiveObservation
	classification.EarlierFaultVerdict, classification.HadEarlierFault = earlierFaultBeforeTarget(executions, effectiveTarget, prevAsOf, prevSlotDate, definition, now, v2Baseline)
	classification.SlotMismatch = curVerdict == pipelineVerdictHealthy && latest.Recovery == nil && !pipelineExecutionMatchesSlotKey(latest, definition, slotKey)

	res := pipelineSlotResult{
		Job: latest.Job, Domain: definition.domain, Slot: slotKey,
		SlotTime: slotTime.UTC(), ObservedAt: latest.ObservedAt.UTC(),
		Verdict: curVerdict, State: curState, Severity: curSeverity, Reason: curReason,
		OriginalVerdict: origVerdict, Current: latest, Original: first,
		ExecutionOutcome: latest.Execution.Outcome, StorageStatus: latest.Storage.Status,
		RecoveryLink: "none", OriginalSlotStorage: "not_applicable", ServiceReflection: "not_applicable",
	}
	if latest.Data.AsOf != nil {
		value := latest.Data.AsOf.Format("2006-01-02")
		res.DataAsOf = &value
	}
	if latest.isV2() {
		advanced := curVerdict == pipelineVerdictHealthy && curReason == "healthy"
		res.DataAdvanced = &advanced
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

	assessment := assessRecoveryExecution(targetExecution, executions, slotKey, prevAsOf, prevSlotDate, definition, now, coverageLower, curVerdict, v2Baseline)
	classification.Claim = assessment.Claim
	classification.Assessment = assessment
	if assessment.Claim {
		res.OriginalVerdict = recoverySlotOriginalVerdictExec(classification.HadEarlierFault, classification.EarlierFaultVerdict, assessment, executions, effectiveTarget, prevAsOf, prevSlotDate, definition, now, v2Baseline)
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
	if baselineOutsideCoverage {
		switch res.Verdict {
		case pipelineVerdictDataDateBaselineMissing:
			res.Reason = pipelineReasonDataDateBaselineOutsideCoverage
		case pipelineVerdictRecoveryStorageUnverified:
			if curVerdict == pipelineVerdictDataDateBaselineMissing {
				res.Reason = pipelineReasonRecoveryStorageUnverifiedOutside
			}
		}
	}
	classification.Result = res
	return classification
}

func recoveryAssessmentRank(assessment pipelineRecoveryAssessment) int {
	switch assessment.Outcome {
	case pipelineVerdictRecovered:
		return 0
	case pipelineVerdictMissingExecutionFilled:
		return 1
	default:
		return 2
	}
}

func assessRecoveryExecution(exec *pipelineJobExecution, executions []pipelineJobExecution, slotKey string, prevAsOf *time.Time, prevDate time.Time, definition pipelineJobDefinition, now time.Time, coverageLower time.Time, rawVerdict string, v2Baseline *pipelineV2Baseline) pipelineRecoveryAssessment {
	none := pipelineRecoveryAssessment{LinkState: "none", StorageState: "not_applicable"}
	if exec == nil || exec.Current == nil {
		return none
	}
	rec := exec.Current
	links := pipelineRecoveryLinksFor(rec)
	if len(links) == 0 {
		return none
	}
	best := none
	hasBest := false
	for i := range links {
		candidate := assessSingleRecoveryClaim(exec, rec, links[i], executions, slotKey, prevAsOf, prevDate, definition, now, coverageLower, rawVerdict, v2Baseline)
		if !hasBest || recoveryAssessmentRank(candidate) < recoveryAssessmentRank(best) {
			best = candidate
			hasBest = true
		}
	}
	return best
}

func assessSingleRecoveryClaim(exec *pipelineJobExecution, rec *PipelineJobJudgment, link pipelineMergedRecoveryLink, executions []pipelineJobExecution, slotKey string, prevAsOf *time.Time, prevDate time.Time, definition pipelineJobDefinition, now time.Time, coverageLower time.Time, rawVerdict string, v2Baseline *pipelineV2Baseline) pipelineRecoveryAssessment {
	assessment := pipelineRecoveryAssessment{Claim: true, LinkState: "none", StorageState: "not_applicable"}
	recovery := link.Recovery
	if rec.Execution.Outcome != pipelineJobOutcomeSuccess ||
		recovery.RecoveryExecutionID == "" || recovery.RecoveryExecutionID != link.ExecutionID ||
		recovery.OriginalSlot != slotKey || !pipelineRecoveryOriginalSlotExpected(rec.Job, definition, recovery.OriginalSlotTime) {
		assessment.LinkState = "mismatch"
		assessment.Outcome = pipelineVerdictRecoveryLinkMismatch
		return assessment
	}
	expectedScheduled := pipelineRecoveryExpectedScheduledTime(definition, recovery.OriginalSlotTime)
	if rec.scheduledTime().Before(expectedScheduled) || exec.EffectiveObservation.ObservedAt.Before(expectedScheduled) {
		assessment.LinkState = "mismatch"
		assessment.Outcome = pipelineVerdictRecoveryLinkMismatch
		return assessment
	}
	claimedFailureID := recovery.OriginalFailureExecutionID
	if claimedFailureID == "" {
		if pipelineExecutionSourceCount(executions) != 1 {
			assessment.LinkState = "mismatch"
			assessment.Outcome = pipelineVerdictRecoveryLinkMismatch
			return assessment
		}
		if recovery.OriginalSlotTime.Before(coverageLower) {
			assessment.LinkState = "scope_unknown"
			assessment.Outcome = pipelineVerdictRecoveryScopeUnknown
			return assessment
		}
		assessment.Fill = true
		assessment.LinkState = "confirmed"
	} else {
		if claimedFailureID == recovery.RecoveryExecutionID {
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
			if link.ExecutionID != "" &&
				(otherExec.ExecutionID == link.ExecutionID ||
					(otherExec.Current != nil && otherExec.Current.Execution.FlowRunID == link.ExecutionID)) {
				continue
			}
			if otherExec.ExecutionID != claimedFailureID &&
				(otherExec.Current == nil || otherExec.Current.Execution.FlowRunID != claimedFailureID) {
				continue
			}
			matchedFound = true
			selfConflicted := pipelineExecutionSelfConflictedBefore(otherExec, exec.EffectiveObservation.ObservedAt)
			other := otherExec.Current
			if other == nil {
				continue
			}
			currentVerdict, _, _, _ := pipelineVerdictFromExecution(other, prevAsOf, prevDate, definition, now, v2Baseline)
			if !isHistoricalFaultVerdict(currentVerdict) && !selfConflicted {
				continue
			}
			var failureObservation *PipelineJobJudgment
			for i := range otherExec.Observations {
				obs := &otherExec.Observations[i]
				if pipelineObservationIsMetadataUpdate(obs) || !recordPrecedes(obs, exec.EffectiveObservation) {
					continue
				}
				obsVerdict, _, _, _ := pipelineVerdictFromExecution(obs, prevAsOf, prevDate, definition, now, v2Baseline)
				if !isHistoricalFaultVerdict(obsVerdict) {
					continue
				}
				copyObs := *obs
				failureObservation = &copyObs
				break
			}
			if failureObservation == nil {
				continue
			}
			matchedValid = true
			assessment.OriginalFailure = failureObservation
			assessment.OriginalFailureConflict = selfConflicted
			break
		}
		if !matchedFound {
			if recovery.OriginalSlotTime.Before(coverageLower) {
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
	if recovery.StoredOriginalSlot != "" && recovery.StoredOriginalSlot != recovery.OriginalSlot {
		assessment.StorageState = "unverified"
		assessment.Outcome = pipelineVerdictRecoveryStorageUnverified
		return assessment
	}
	claimRec := *rec
	claimRec.Recovery = &recovery
	claimRec.merged = nil
	if !recoveryStorageConfirmed(&claimRec, definition, now) {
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

func recoverySlotOriginalVerdictExec(hadEarlierFault bool, earlierFaultVerdict string, assessment pipelineRecoveryAssessment, executions []pipelineJobExecution, rec *PipelineJobJudgment, prevAsOf *time.Time, prevDate time.Time, definition pipelineJobDefinition, now time.Time, v2Baseline *pipelineV2Baseline) string {
	if assessment.OriginalFailure != nil {
		if assessment.OriginalFailureConflict {
			return pipelineVerdictExecutionUnknown
		}
		verdict, _, _, _ := pipelineVerdictFromExecution(assessment.OriginalFailure, prevAsOf, prevDate, definition, now, v2Baseline)
		if verdict != pipelineVerdictHealthy {
			return verdict
		}
	}
	if hadEarlierFault {
		return earlierFaultVerdict
	}
	for i := range executions {
		for j := range executions[i].Observations {
			other := &executions[i].Observations[j]
			if pipelineObservationIsMetadataUpdate(other) {
				continue
			}
			if rec != nil && other.JudgmentID == rec.JudgmentID && other.ObservedAt.Equal(rec.ObservedAt) {
				continue
			}
			if rec != nil && !recordPrecedes(other, rec) {
				continue
			}
			verdict, _, _, _ := pipelineVerdictFromExecution(other, prevAsOf, prevDate, definition, now, v2Baseline)
			if verdict == pipelineVerdictHealthy {
				return pipelineVerdictHealthy
			}
		}
	}
	return pipelineVerdictRecordMissing
}
