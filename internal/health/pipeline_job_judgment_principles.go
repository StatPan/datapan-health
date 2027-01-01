package health

import (
	"reflect"
	"sort"
	"time"
)

// Pipeline judgment principles (enforced centrally by this file):
//
//  1. Re-observation is not new data. After grouping by execution ID, repeated
//     observations of an unchanged state collapse into one state transition
//     (Transitions), the current state uses the first observation of that
//     state as its effective time, and the pre-window data-date baseline is
//     chosen by latest slot time rather than latest observation time. Adding
//     the same observation again therefore cannot change verdicts, data-date
//     stall judgment, history counts/events, or the release gate.
//
//  2. A historical judgment uses only observations at or before its own time.
//     pipelineExecutionSnapshotAt truncates every execution to a transition's
//     cutoff state before classification, so extending a query's end time
//     cannot change an already emitted transition, recovery link, or
//     original-slot storage confirmation.
//
//  3. Transition history's final state always equals the current state.
//     Transitions are derived strictly in chronological order and keep every
//     distinct adjacent state, including a return to a prior state such as
//     storage_unknown -> healthy -> storage_unknown.
//
//  4. Input row order is irrelevant. Observations and executions are sorted
//     deterministically before normalization, transition construction, slot
//     grouping, and classification; shuffled inputs yield identical output.
//
// Freshness, history events, summary counts, and the release gate consume
// these normalized executions and snapshots rather than raw observation rows.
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

// isCheckOnlyObservation identifies a producer check-only run
// (verdict=not_applied with execution.outcome=unknown). It is neutral: it is
// not counted as healthy, recovered, or failed and never replaces a prior
// failure or recovery state.
func (r *PipelineJobJudgment) isCheckOnlyObservation() bool {
	return r != nil && r.DeclaredVerdict == "not_applied" &&
		r.Execution.Outcome == pipelineJobOutcomeUnknown &&
		r.Failure == nil && r.Recovery == nil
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
		if rec.Job != job || rec.isCheckOnlyObservation() {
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
		if execution, ok := newPipelineJobExecution(key, observations); ok {
			out = append(out, execution)
		}
	}
	sortPipelineJobExecutions(out)
	return out
}

func newPipelineJobExecution(key string, observations []PipelineJobJudgment) (pipelineJobExecution, bool) {
	sorted := sortedJobRecords(observations)
	if len(sorted) == 0 {
		return pipelineJobExecution{}, false
	}
	current := sorted[len(sorted)-1]
	transitions := make([]PipelineJobJudgment, 0, len(sorted))
	for i := range sorted {
		if i == 0 || !pipelineExecutionStateSame(sorted[i-1], sorted[i]) {
			transitions = append(transitions, sorted[i])
		}
	}
	effective := transitions[len(transitions)-1]
	return pipelineJobExecution{
		Key:                  key,
		ExecutionID:          current.Execution.FlowRunID,
		Current:              current,
		EffectiveObservation: effective,
		EffectiveAt:          effective.ObservedAt.UTC(),
		Observations:         sorted,
		Transitions:          transitions,
	}, true
}

func sortPipelineJobExecutions(executions []pipelineJobExecution) {
	sort.SliceStable(executions, func(i, j int) bool {
		if !executions[i].EffectiveAt.Equal(executions[j].EffectiveAt) {
			return executions[i].EffectiveAt.Before(executions[j].EffectiveAt)
		}
		a, b := executions[i].EffectiveObservation, executions[j].EffectiveObservation
		if a.JudgmentID != b.JudgmentID {
			return a.JudgmentID < b.JudgmentID
		}
		return executions[i].Key < executions[j].Key
	})
}

// pipelineObservationAtOrBefore orders observations the same way as
// sortedJobRecords so snapshots are independent of input row order.
func pipelineObservationAtOrBefore(obs, cutoff PipelineJobJudgment) bool {
	if !obs.ObservedAt.Equal(cutoff.ObservedAt) {
		return obs.ObservedAt.Before(cutoff.ObservedAt)
	}
	if obs.JudgmentID != cutoff.JudgmentID {
		return obs.JudgmentID < cutoff.JudgmentID
	}
	return obs.Slot <= cutoff.Slot
}

// pipelineExecutionSnapshotAt reconstructs each execution using only
// observations at or before the cutoff state. Classifying a historical
// transition against this snapshot keeps the meaning of that transition
// independent of later observations in the same execution.
func pipelineExecutionSnapshotAt(executions []pipelineJobExecution, cutoff PipelineJobJudgment) []pipelineJobExecution {
	out := make([]pipelineJobExecution, 0, len(executions))
	for i := range executions {
		observations := make([]PipelineJobJudgment, 0, len(executions[i].Observations))
		for _, obs := range executions[i].Observations {
			if pipelineObservationAtOrBefore(obs, cutoff) {
				observations = append(observations, obs)
			}
		}
		if execution, ok := newPipelineJobExecution(executions[i].Key, observations); ok {
			out = append(out, execution)
		}
	}
	sortPipelineJobExecutions(out)
	return out
}

// latestCompleteBaselineExecution selects the latest complete stored slot
// before the window boundary. Ordering by slot time (not by the latest
// observation time) keeps a repeated observation of an older execution from
// replacing a newer slot's data-date baseline.
func latestCompleteBaselineExecution(executions []pipelineJobExecution, definition pipelineJobDefinition, before time.Time) *PipelineJobJudgment {
	var baseline *PipelineJobJudgment
	var baselineSlot, baselineEffective time.Time
	var baselineKey string
	for i := range executions {
		execution := &executions[i]
		rec := &execution.Current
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
