package health

import (
	"sort"
	"time"
)

// Pipeline judgment principles (enforced centrally by this file and the state
// calculation in pipeline_job_state.go):
//
//  1. Re-observation is not new data. Observations are grouped by execution ID;
//     records without an execution ID are grouped by job, slot, and scheduled
//     time and identical content is one execution (never split by judgment ID).
//     Repeated unchanged observations collapse into one state transition and
//     do not change verdicts, counts, history, data-date stall judgment, or the
//     release gate.
//
//  2. A historical judgment uses only observations at or before its own time.
//     state(T) receives only the observation prefix up to T and computes every
//     slot verdict, baseline, recovery link, count, and freshness result from
//     that prefix alone; extending a query's end time cannot rewrite an earlier
//     state. A later observation that changes an earlier interval's meaning
//     produces a new transition at the later observation time.
//
//  3. Transition history's final state always equals the current state.
//     History walks actual observation timestamps and missing deadlines in
//     chronological order, evaluates state(T) once per instant, and records
//     only changed slot states (including a return to a prior state). Same-
//     instant observations are one batch and are never ordered by judgment_id;
//     judgment_id is used only for list output ordering. Distinct results at
//     one instant are conflict-unknown with original_verdict
//     execution_unknown; identical duplicates are not a conflict. A conflict
//     stays unknown across later ordinary success and clears only on a valid
//     recovery observed strictly after the conflict.
//
//  4. Input row order is irrelevant. Observations are sorted deterministically
//     by exact timestamp before grouping and every consumer shares state(T).
//
// Freshness, history events, summary counts, and the release gate consume the
// state calculation rather than raw observation rows.
type pipelineJobExecution struct {
	Key                  string
	ExecutionID          string
	Current              *PipelineJobJudgment
	EffectiveObservation *PipelineJobJudgment
	EffectiveAt          time.Time
	Observations         []PipelineJobJudgment
	Transitions          []PipelineJobJudgment
	sourceExecutionCount int
}

// isCheckOnlyObservation identifies a producer check-only run
// (verdict=not_applied with execution.outcome=unknown). It is neutral: it is
// not counted as healthy, recovered, or failed and never replaces a prior
// failure or recovery state.
func (r *PipelineJobJudgment) isCheckOnlyObservation() bool {
	return r != nil && r.DeclaredVerdict == "not_applied" &&
		r.Execution.Outcome == pipelineJobOutcomeUnknown &&
		r.Failure == nil && r.Recovery == nil
}

type pipelineJobObservationKey struct {
	JudgmentID string
	ObservedAt int64
	Slot       string
}

// pipelineExecutionGroupKey identifies one execution. Records with an
// execution ID group by it. Observations without an execution ID are not split
// by judgment ID into separate executions; they group by job, slot, and
// scheduled time so identical content at the same interval is one execution.
func pipelineExecutionGroupKey(rec *PipelineJobJudgment) string {
	if rec == nil {
		return ""
	}
	if id := rec.Execution.FlowRunID; id != "" {
		return "run:" + id
	}
	return "noid:" + rec.Job + "|" + rec.slotLabelKey() + "|" + rec.scheduledTime().UTC().Format(time.RFC3339Nano)
}

// normalizePipelineJobExecutions exposes the execution list at the query
// cutoff through the same state source used by freshness and history.
func normalizePipelineJobExecutions(records []PipelineJobJudgment, job string, from, to, now time.Time) []pipelineJobExecution {
	upper := to.UTC()
	if now.UTC().Before(upper) {
		upper = now.UTC()
	}
	definition, ok := pipelineScheduledJobDefinitions[job]
	if !ok {
		return nil
	}
	source := preparePipelineJobStateSource(records, job, definition, from, from, upper)
	state := source.stateAt(upper)
	out := make([]pipelineJobExecution, len(state.Executions))
	copy(out, state.Executions)
	return out
}

func sortPipelineJobExecutions(executions []pipelineJobExecution) {
	sort.SliceStable(executions, func(i, j int) bool {
		return pipelineExecutionOrderLess(executions[i], executions[j])
	})
}

// latestCompleteBaselineExecution selects the latest complete stored slot
// strictly before the judged slot. The judged slot and every execution of it
// (including recovery and retransmission) are excluded even when their
// observation was received after the query window started. Ordering by slot
// time (not by the latest observation time) keeps a repeated observation of an
// older execution from replacing a newer slot's data-date baseline.
func latestCompleteBaselineExecution(executions []pipelineJobExecution, definition pipelineJobDefinition, targetSlotKey string, before time.Time) *PipelineJobJudgment {
	var baseline *PipelineJobJudgment
	var baselineSlot, baselineEffective time.Time
	var baselineKey string
	for i := range executions {
		execution := &executions[i]
		rec := execution.Current
		if targetSlotKey != "" && rec.slotLabelKey() == targetSlotKey {
			continue
		}
		slotTime := rec.evaluationSlotTime(definition).UTC()
		if !slotTime.Before(before) || !recordHasCompleteVerifiedStorage(rec, definition) || rec.Data.AsOf == nil {
			continue
		}
		better := baseline == nil || slotTime.After(baselineSlot) ||
			(slotTime.Equal(baselineSlot) && (execution.EffectiveAt.After(baselineEffective) ||
				(execution.EffectiveAt.Equal(baselineEffective) && execution.Key > baselineKey)))
		if better {
			copyRec := *rec
			baseline = &copyRec
			baselineSlot = slotTime
			baselineEffective = execution.EffectiveAt
			baselineKey = execution.Key
		}
	}
	return baseline
}

func pipelineBaselineBeforeSlot(executions []pipelineJobExecution, definition pipelineJobDefinition, slotKey string, slotTime time.Time) (*time.Time, time.Time) {
	baseline := latestCompleteBaselineExecution(executions, definition, slotKey, slotTime)
	if baseline == nil || baseline.Data.AsOf == nil {
		return nil, time.Time{}
	}
	asOf := baseline.Data.AsOf.UTC()
	return &asOf, baseline.evaluationSlotTime(definition).UTC()
}

// pipelineBaselineOutsideCoverage reports whether an absent baseline cannot be
// distinguished from a prior healthy row that was not read because it fell
// before the loaded query coverage. Coverage is complete only when every
// earlier expected slot in the known schedule history is at or after the
// loaded lower bound.
func pipelineBaselineOutsideCoverage(job string, definition pipelineJobDefinition, slotTime, coverageLower time.Time) bool {
	if coverageLower.IsZero() {
		return true
	}
	historyStart := definition.historyKnownFrom()
	if historyStart.IsZero() || !slotTime.After(historyStart) {
		return false
	}
	end := coverageLower
	if slotTime.Before(end) {
		end = slotTime
	}
	if !end.After(historyStart) {
		return false
	}
	priorSlots, unknown, err := pipelineExpectedSlots(job, historyStart, end.Add(-time.Nanosecond))
	if err != nil || unknown {
		return true
	}
	return len(priorSlots) > 0
}

func pipelineSlotTimeForConflictSlot(executions []pipelineJobExecution, definition pipelineJobDefinition, slotKey string) (time.Time, bool) {
	for i := range executions {
		rec := executions[i].Current
		if rec != nil && rec.slotLabelKey() == slotKey {
			return rec.evaluationSlotTime(definition).UTC(), true
		}
	}
	parsed, err := time.Parse("20060102T1504Z", slotKey)
	if err != nil {
		return time.Time{}, false
	}
	if definition.referenceCycleStep > 0 {
		return parsed.Add(definition.referenceCycleLag).UTC(), true
	}
	return parsed.UTC(), true
}
