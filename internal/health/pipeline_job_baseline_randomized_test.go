package health

import (
	"fmt"
	"math/rand"
	"reflect"
	"sort"
	"testing"
	"time"
)

// legacyTestLatestCompleteBaselineExecution mirrors the pre-fix window-start
// baseline seed so randomized histories can compare old and new judgments.
func legacyTestLatestCompleteBaselineExecution(executions []pipelineJobExecution, definition pipelineJobDefinition, before time.Time) *PipelineJobJudgment {
	var baseline *PipelineJobJudgment
	var baselineSlot, baselineEffective time.Time
	var baselineKey string
	for i := range executions {
		execution := &executions[i]
		rec := execution.Current
		if rec == nil {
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

type legacyTestBaselineInput struct {
	prevAsOf     *time.Time
	prevSlotDate time.Time
}

type legacyTestBaselineOutcome struct {
	input  legacyTestBaselineInput
	result pipelineSlotResult
}

func legacyTestBaselineOutcomes(source *pipelineJobStateSource, state pipelineJobState, cutoff time.Time) map[string]legacyTestBaselineOutcome {
	grouped := groupPipelineJobExecutionsBySlot(state.Executions)
	baseline := legacyTestLatestCompleteBaselineExecution(state.Executions, source.Definition, source.WindowFrom)
	var lastGoodAsOf *time.Time
	var lastGoodSlotDate time.Time
	if baseline != nil {
		asOf := baseline.Data.AsOf.UTC()
		lastGoodAsOf = &asOf
		lastGoodSlotDate = baseline.evaluationSlotTime(source.Definition).UTC()
	}
	outcomes := make(map[string]legacyTestBaselineOutcome)
	for _, slot := range state.Slots {
		slotExecutions := grouped[slot.Key]
		if len(slotExecutions) == 0 {
			continue
		}
		var prevAsOf *time.Time
		if lastGoodAsOf != nil {
			copyValue := *lastGoodAsOf
			prevAsOf = &copyValue
		}
		input := legacyTestBaselineInput{prevAsOf: prevAsOf, prevSlotDate: lastGoodSlotDate}
		var slotConflict pipelineInstantConflict
		hasSlotConflict := false
		if source.conflicts != nil {
			slotConflict, hasSlotConflict = source.latestConflictAtOrBefore(slot.Key, cutoff)
		}
		classification := classifyPipelineSlotState(slot.Key, slot.SlotTime, slotExecutions, prevAsOf, lastGoodSlotDate, source.Definition, cutoff, source.LoadedLower, slotConflict, hasSlotConflict)
		outcomes[slot.Key] = legacyTestBaselineOutcome{input: input, result: classification.Result}

		updateBaseline := true
		if classification.Claim {
			switch classification.Assessment.Outcome {
			case pipelineVerdictRecovered, pipelineVerdictMissingExecutionFilled:
			default:
				updateBaseline = false
			}
		}
		latestRecord := slotExecutions[len(slotExecutions)-1].Current
		updateBaseline = updateBaseline && latestRecord != nil &&
			recordHasCompleteVerifiedStorage(latestRecord, source.Definition) && latestRecord.Data.AsOf != nil
		if classification.Result.Verdict == pipelineVerdictRecoveryLinkMissing || classification.Conflict {
			updateBaseline = false
		}
		if classification.Claim && classification.Assessment.Outcome != pipelineVerdictRecovered && classification.Assessment.Outcome != pipelineVerdictMissingExecutionFilled {
			updateBaseline = false
		}
		if updateBaseline {
			asOf := latestRecord.Data.AsOf.UTC()
			if lastGoodAsOf == nil || asOf.After(*lastGoodAsOf) {
				copyAsOf := asOf
				lastGoodAsOf = &copyAsOf
			}
			lastGoodSlotDate = latestRecord.evaluationSlotTime(source.Definition).UTC()
		}
	}
	return outcomes
}

func baselineTestResultCore(result pipelineSlotResult) string {
	value := struct {
		Verdict             string
		State               string
		Severity            string
		OriginalVerdict     string
		Recovered           bool
		ExecutionOutcome    string
		StorageStatus       string
		StorageRows         *int64
		ExpectedOutputs     *int64
		CompleteOutputs     *int64
		DataAsOf            *string
		RecoveryLink        string
		OriginalSlotStorage string
		ServiceReflection   string
	}{
		Verdict: result.Verdict, State: result.State, Severity: result.Severity,
		OriginalVerdict: result.OriginalVerdict, Recovered: result.Recovered,
		ExecutionOutcome: result.ExecutionOutcome, StorageStatus: result.StorageStatus,
		StorageRows: result.StorageRows, ExpectedOutputs: result.ExpectedOutputs,
		CompleteOutputs: result.CompleteOutputs, DataAsOf: result.DataAsOf,
		RecoveryLink: result.RecoveryLink, OriginalSlotStorage: result.OriginalSlotStorage,
		ServiceReflection: result.ServiceReflection,
	}
	return stringMustJSONNoTest(value)
}

func baselineTestAsOfFor(slotTime time.Time, backDays int) string {
	return slotTime.AddDate(0, 0, -backDays).Format("2006-01-02")
}

func baselineRandomizedHistory(t *testing.T, rng *rand.Rand, seed int, baseSlots []time.Time, includePreActivation bool) []PipelineJobJudgment {
	t.Helper()
	const (
		job    = "support_program_collection"
		domain = "support"
	)
	slots := make([]time.Time, 0, len(baseSlots)+1)
	if includePreActivation {
		slots = append(slots, baseSlots[0].Add(-48*time.Hour))
	}
	slots = append(slots, baseSlots...)
	rows := make([]PipelineJobJudgment, 0)
	recordIndex := 0
	makeRecord := func(tag string, slotTime, observed time.Time, outcome, asOf, failureRun string) PipelineJobJudgment {
		t.Helper()
		recordIndex++
		id := fmt.Sprintf("baseline-rand-%d-%s-%d", seed, tag, recordIndex)
		return baselineFixtureRecord(t, job, domain, "0 1 * * *", "Asia/Seoul", id, id+"-run", slotTime, observed, outcome, asOf, failureRun)
	}
	for slotIndex, slotTime := range slots {
		if includePreActivation && slotIndex == 0 {
			rows = append(rows, makeRecord("preact", slotTime, slotTime.Add(10*time.Minute), "success", baselineTestAsOfFor(slotTime, 0), ""))
			continue
		}
		switch rng.Intn(10) {
		case 0:
			// missing slot
		case 1, 2, 3:
			rows = append(rows, makeRecord("success", slotTime, slotTime.Add(10*time.Minute), "success", baselineTestAsOfFor(slotTime, rng.Intn(4)), ""))
		case 4:
			rows = append(rows, makeRecord("failed", slotTime, slotTime.Add(12*time.Minute), "failed", "", ""))
		case 5:
			failure := makeRecord("fail", slotTime, slotTime.Add(12*time.Minute), "failed", "", "")
			rows = append(rows, failure)
			rows = append(rows, makeRecord("recover", slotTime, slotTime.Add(25*time.Minute), "success", baselineTestAsOfFor(slotTime, rng.Intn(4)), failure.Execution.FlowRunID))
		case 6:
			failure := makeRecord("unlinked-fail", slotTime, slotTime.Add(12*time.Minute), "failed", "", "")
			rows = append(rows, failure)
			rows = append(rows, makeRecord("unlinked-success", slotTime, slotTime.Add(25*time.Minute), "success", baselineTestAsOfFor(slotTime, rng.Intn(4)), ""))
		case 7:
			asOf := baselineTestAsOfFor(slotTime, rng.Intn(3))
			observed := slotTime.Add(15 * time.Minute)
			first := makeRecord("conflict-a", slotTime, observed, "success", asOf, "")
			second := makeRecord("conflict-b", slotTime, observed, "success", asOf, "")
			rowsPtr := int64(101)
			second.Storage.Rows = &rowsPtr
			rows = append(rows, first, second)
		case 8:
			rows = append(rows, makeRecord("delayed", slotTime, slotTime.Add(35*time.Minute), "success", baselineTestAsOfFor(slotTime, rng.Intn(5)), ""))
		case 9:
			rows = append(rows, makeRecord("deep-regression", slotTime, slotTime.Add(10*time.Minute), "success", baselineTestAsOfFor(slotTime, 5), ""))
		}
	}
	return rows
}

func TestBaselineRandomizedLegacyComparison(t *testing.T) {
	const (
		job    = "support_program_collection"
		domain = "support"
	)
	definition := pipelineScheduledJobDefinitions[job]
	baseFirst := time.Date(2026, 12, 24, 16, 0, 0, 0, time.UTC)
	baseSlots := make([]time.Time, 5)
	for i := range baseSlots {
		baseSlots[i] = baseFirst.Add(time.Duration(i) * 24 * time.Hour)
	}
	cutoff := baseSlots[len(baseSlots)-1].Add(3 * time.Hour)
	activationStart := time.Date(2026, 12, 23, 7, 21, 0, 0, time.UTC)
	windows := []time.Time{
		baseSlots[0].Add(-12 * time.Hour),
		baseSlots[0].Add(time.Second),
		baseSlots[0].Add(5 * time.Minute),
		baseSlots[0].Add(45 * time.Minute),
		baseSlots[1].Add(-time.Hour),
		baseSlots[1].Add(time.Second),
		baseSlots[2].Add(-time.Hour),
		baseSlots[2].Add(5 * time.Minute),
	}
	earliestHistoryStart := baseSlots[0].Add(-72 * time.Hour)

	counts := map[string]int{}
	totalCompare := 0
	totalDifferences := 0
	for seed := 0; seed < 80; seed++ {
		rng := rand.New(rand.NewSource(20270102 + int64(seed)))
		includePreActivation := seed%3 == 0
		rows := baselineRandomizedHistory(t, rng, seed, baseSlots, includePreActivation)
		historyStart := earliestHistoryStart
		for i := range rows {
			slotTime := rows[i].evaluationSlotTime(definition).UTC()
			if slotTime.Before(historyStart) {
				historyStart = slotTime
			}
		}
		historyStart = historyStart.Add(-24 * time.Hour)
		earlySource := preparePipelineJobStateSource(rows, job, definition, historyStart, historyStart, cutoff)
		_ = earlySource.stateAt(historyStart)
		earlyState := earlySource.stateAt(cutoff)
		earlyOutcomes := legacyTestBaselineOutcomes(&earlySource, earlyState, cutoff)

		for windowIndex, windowFrom := range windows {
			source := preparePipelineJobStateSource(rows, job, definition, windowFrom, windowFrom, cutoff)
			_ = source.stateAt(windowFrom)
			state := source.stateAt(cutoff)
			legacyOutcomes := legacyTestBaselineOutcomes(&source, state, cutoff)
			grouped := groupPipelineJobExecutionsBySlot(state.Executions)
			var stateActivation *time.Time
			if state.Latest != nil && state.Latest.Schedule.Lifecycle == pipelineLifecycleActivated && state.Latest.Schedule.ActivatedAt != nil {
				copyActivation := state.Latest.Schedule.ActivatedAt.UTC()
				stateActivation = &copyActivation
			}
			newSnapshots, _ := source.computeSlotBaselines(grouped, cutoff, stateActivation)
			for _, slot := range state.Slots {
				if len(grouped[slot.Key]) == 0 {
					continue
				}
				legacy, ok := legacyOutcomes[slot.Key]
				if !ok {
					t.Fatalf("seed=%d window=%d slot=%s missing legacy outcome", seed, windowIndex, slot.Key)
				}
				totalCompare++
				newResult := state.SlotByKey[slot.Key].Classification.Result
				if pipelineSlotResultSignature(legacy.result) == pipelineSlotResultSignature(newResult) {
					continue
				}
				totalDifferences++
				category := "other"
				if !legacy.input.prevSlotDate.IsZero() && legacy.input.prevSlotDate.Equal(slot.SlotTime) {
					category = "self_reference_removed"
				} else if !legacy.input.prevSlotDate.IsZero() && legacy.input.prevSlotDate.Before(activationStart) {
					category = "query_window_influence_removed_pre_activation_seed"
				} else if earlyResult, ok := earlyOutcomes[slot.Key]; ok && baselineTestResultCore(earlyResult.result) == baselineTestResultCore(newResult) {
					category = "query_window_influence_removed"
				}
				counts[category]++
				newBaseline := newSnapshots[slot.SlotTime.UnixNano()]
				legacyBaselineSlot := "nil"
				if !legacy.input.prevSlotDate.IsZero() {
					legacyBaselineSlot = legacy.input.prevSlotDate.UTC().Format(time.RFC3339)
				}
				legacyBaselineAsOf := "nil"
				if legacy.input.prevAsOf != nil {
					legacyBaselineAsOf = legacy.input.prevAsOf.UTC().Format("2006-01-02")
				}
				newBaselineSlot := "nil"
				if !newBaseline.slotDate.IsZero() {
					newBaselineSlot = newBaseline.slotDate.UTC().Format(time.RFC3339)
				}
				newBaselineAsOf := "nil"
				if newBaseline.asOf != nil {
					newBaselineAsOf = newBaseline.asOf.UTC().Format("2006-01-02")
				}
				t.Logf("baseline_randomized_diff seed=%d preact=%t window=%d window_start=%s slot=%s category=%s old={verdict=%s state=%s reason=%s original=%s recovered=%t baseline_slot=%s baseline_as_of=%s} new={verdict=%s state=%s reason=%s original=%s recovered=%t baseline_slot=%s baseline_as_of=%s}",
					seed, includePreActivation, windowIndex, windowFrom.UTC().Format(time.RFC3339), slot.Key, category,
					legacy.result.Verdict, legacy.result.State, legacy.result.Reason, legacy.result.OriginalVerdict, legacy.result.Recovered, legacyBaselineSlot, legacyBaselineAsOf,
					newResult.Verdict, newResult.State, newResult.Reason, newResult.OriginalVerdict, newResult.Recovered, newBaselineSlot, newBaselineAsOf)
				if category == "other" {
					t.Errorf("unclassified baseline difference seed=%d window=%d slot=%s old=%+v new=%+v", seed, windowIndex, slot.Key, legacy.result, newResult)
				}
			}
		}
	}
	t.Logf("baseline_randomized_summary histories=80 windows=%d compared=%d differences=%d self_reference_removed=%d query_window_influence_removed=%d query_window_influence_removed_pre_activation_seed=%d other=%d",
		len(windows), totalCompare, totalDifferences, counts["self_reference_removed"], counts["query_window_influence_removed"], counts["query_window_influence_removed_pre_activation_seed"], counts["other"])
	if counts["other"] != 0 {
		t.Fatalf("baseline comparison produced unclassified differences: %d", counts["other"])
	}
	if totalDifferences == 0 || counts["self_reference_removed"] == 0 || (counts["query_window_influence_removed"]+counts["query_window_influence_removed_pre_activation_seed"]) == 0 {
		t.Fatalf("baseline comparison did not exercise both change reasons: %+v", counts)
	}
}

func baselineTimelineHistory(t *testing.T, rng *rand.Rand, seed int, baseSlots []time.Time, includePreActivation bool) ([]PipelineJobJudgment, map[string]int) {
	t.Helper()
	const (
		job    = "support_program_collection"
		domain = "support"
	)
	rows := baselineRandomizedHistory(t, rng, seed, baseSlots, includePreActivation)
	features := map[string]int{"late_recovery": 0, "moved_execution": 0, "conflict": 0}
	makeRecord := func(tag, suffix, runID string, slotTime, observed time.Time, outcome, asOf, failureRun string) PipelineJobJudgment {
		t.Helper()
		id := fmt.Sprintf("timeline-%d-%s-%s", seed, tag, suffix)
		if runID == "" {
			runID = id + "-run"
		}
		return baselineFixtureRecord(t, job, domain, "0 1 * * *", "Asia/Seoul", id, runID, slotTime, observed, outcome, asOf, failureRun)
	}
	// Same-instant conflict.
	conflictObserved := baseSlots[0].Add(5 * time.Minute)
	conflictAsOf := baselineTestAsOfFor(baseSlots[0], 0)
	conflictA := makeRecord("conflict", "a", "", baseSlots[0], conflictObserved, "success", conflictAsOf, "")
	conflictB := makeRecord("conflict", "b", "", baseSlots[0], conflictObserved, "success", conflictAsOf, "")
	rowsPtr := int64(101)
	conflictB.Storage.Rows = &rowsPtr
	rows = append(rows, conflictA, conflictB)
	features["conflict"]++
	// One execution observed against two different schedule slots: it moves
	// from the first slot group to the second when the later observation lands.
	movedRunID := fmt.Sprintf("timeline-%d-moved-run", seed)
	rows = append(rows,
		makeRecord("moved", "first", movedRunID, baseSlots[1], baseSlots[1].Add(10*time.Minute), "success", baselineTestAsOfFor(baseSlots[1], 0), ""),
		makeRecord("moved", "second", movedRunID, baseSlots[2], baseSlots[2].Add(10*time.Minute), "success", baselineTestAsOfFor(baseSlots[2], 0), ""),
	)
	features["moved_execution"]++
	// Recovery observed after the original slot's deadline.
	lateFailure := makeRecord("late", "failure", "", baseSlots[4], baseSlots[4].Add(8*time.Minute), "failed", "", "")
	lateRecovery := makeRecord("late", "recovery", "", baseSlots[4], baseSlots[4].Add(2*time.Hour+30*time.Minute), "success", baselineTestAsOfFor(baseSlots[4], 0), lateFailure.Execution.FlowRunID)
	rows = append(rows, lateFailure, lateRecovery)
	features["late_recovery"]++
	return rows, features
}

func baselineTimelinePoints(rows []PipelineJobJudgment, slots []time.Time, maxCutoff time.Time) []time.Time {
	byNano := map[int64]time.Time{}
	add := func(t time.Time) {
		t = t.UTC()
		if t.After(maxCutoff) {
			return
		}
		byNano[t.UnixNano()] = t
	}
	for i := range rows {
		observed := rows[i].ObservedAt.UTC()
		add(observed.Add(-time.Nanosecond))
		add(observed)
		add(observed.Add(time.Nanosecond))
	}
	for _, slotTime := range slots {
		deadline := slotTime.Add(pipelineJobMissingGrace)
		add(deadline.Add(-time.Nanosecond))
		add(deadline)
		add(deadline.Add(time.Nanosecond))
	}
	add(maxCutoff)
	points := make([]time.Time, 0, len(byNano))
	for _, point := range byNano {
		points = append(points, point)
	}
	sort.Slice(points, func(i, j int) bool { return points[i].Before(points[j]) })
	return points
}

func baselineStatesDiffer(cached, fresh pipelineJobState) (bool, string) {
	if len(cached.Slots) != len(fresh.Slots) || len(cached.SlotByKey) != len(fresh.SlotByKey) {
		return true, fmt.Sprintf("slot counts cached=%d keyed=%d fresh=%d keyed=%d",
			len(cached.Slots), len(cached.SlotByKey), len(fresh.Slots), len(fresh.SlotByKey))
	}
	for i := range cached.Slots {
		cachedEntry := cached.Slots[i]
		freshEntry := fresh.Slots[i]
		if cachedEntry.Key != freshEntry.Key || !cachedEntry.SlotTime.Equal(freshEntry.SlotTime) {
			return true, fmt.Sprintf("slot order cached=%s/%s fresh=%s/%s", cachedEntry.Key, cachedEntry.SlotTime, freshEntry.Key, freshEntry.SlotTime)
		}
		if !reflect.DeepEqual(cachedEntry.Classification, freshEntry.Classification) {
			return true, fmt.Sprintf("classification slot=%s cached=%s fresh=%s", cachedEntry.Key, pipelineSlotResultSignature(cachedEntry.Classification.Result), pipelineSlotResultSignature(freshEntry.Classification.Result))
		}
		freshByKey, ok := fresh.SlotByKey[cachedEntry.Key]
		if !ok {
			return true, fmt.Sprintf("fresh keyed slot missing slot=%s", cachedEntry.Key)
		}
		if !reflect.DeepEqual(cachedEntry.Classification, freshByKey.Classification) {
			return true, fmt.Sprintf("keyed classification slot=%s differs", cachedEntry.Key)
		}
	}
	return false, ""
}

func TestBaselineSlotCacheMatchesFreshAcrossTimeline(t *testing.T) {
	const (
		job    = "support_program_collection"
		domain = "support"
	)
	definition := pipelineScheduledJobDefinitions[job]
	baseFirst := time.Date(2026, 12, 24, 16, 0, 0, 0, time.UTC)
	baseSlots := make([]time.Time, 5)
	for i := range baseSlots {
		baseSlots[i] = baseFirst.Add(time.Duration(i) * 24 * time.Hour)
	}
	windowFrom := baseSlots[0].Add(-12 * time.Hour)
	maxCutoff := baseSlots[len(baseSlots)-1].Add(3 * time.Hour)
	features := map[string]int{}
	comparisons := 0
	differences := 0
	forwardCompared := 0
	deadlineBeforeCompared := 0
	deadlineAfterCompared := 0
	rewindCompared := 0
	rewindForwardCompared := 0
	repeatCompared := 0
	const histories = 40
	for seed := 0; seed < histories; seed++ {
		rng := rand.New(rand.NewSource(20270202 + int64(seed)))
		includePreActivation := seed%3 == 0
		rows, rowFeatures := baselineTimelineHistory(t, rng, seed, baseSlots, includePreActivation)
		for name, count := range rowFeatures {
			features[name] += count
		}
		slotsForDeadlines := append([]time.Time(nil), baseSlots...)
		if includePreActivation {
			slotsForDeadlines = append(slotsForDeadlines, baseSlots[0].Add(-48*time.Hour))
		}
		deadlineBeforeTimes := map[int64]bool{}
		deadlineAfterTimes := map[int64]bool{}
		for _, slotTime := range slotsForDeadlines {
			deadline := slotTime.Add(pipelineJobMissingGrace)
			deadlineBeforeTimes[deadline.Add(-time.Nanosecond).UnixNano()] = true
			deadlineAfterTimes[deadline.Add(time.Nanosecond).UnixNano()] = true
		}
		points := baselineTimelinePoints(rows, slotsForDeadlines, maxCutoff)
		cachedSource := preparePipelineJobStateSource(rows, job, definition, windowFrom, windowFrom, maxCutoff)
		newFreshSource := func() pipelineJobStateSource {
			return preparePipelineJobStateSource(rows, job, definition, windowFrom, windowFrom, maxCutoff)
		}
		compareAt := func(phase string, at time.Time) pipelineJobState {
			cachedState := cachedSource.stateAt(at)
			freshSource := newFreshSource()
			freshState := freshSource.stateAt(at)
			comparisons++
			if deadlineBeforeTimes[at.UnixNano()] {
				deadlineBeforeCompared++
			}
			if deadlineAfterTimes[at.UnixNano()] {
				deadlineAfterCompared++
			}
			switch phase {
			case "forward":
				forwardCompared++
			case "rewind":
				rewindCompared++
			case "rewind_forward":
				rewindForwardCompared++
			case "repeat":
				repeatCompared++
			}
			if differs, detail := baselineStatesDiffer(cachedState, freshState); differs {
				differences++
				t.Errorf("cache mismatch seed=%d phase=%s at=%s detail=%s", seed, phase, at.UTC().Format(time.RFC3339Nano), detail)
			}
			return cachedState
		}
		for _, at := range points {
			_ = compareAt("forward", at)
		}
		rewindAt := points[len(points)/2]
		_ = compareAt("rewind", rewindAt)
		_ = compareAt("rewind_forward", points[len(points)-1])
		_ = compareAt("repeat", points[len(points)-1])
	}
	t.Logf("baseline_cache_summary histories=%d comparisons=%d differences=%d forward=%d deadline_before=%d deadline_after=%d rewind=%d rewind_forward=%d repeat=%d conflict_histories=%d moved_execution_histories=%d late_recovery_histories=%d",
		histories, comparisons, differences, forwardCompared, deadlineBeforeCompared, deadlineAfterCompared, rewindCompared, rewindForwardCompared, repeatCompared,
		features["conflict"], features["moved_execution"], features["late_recovery"])
	if differences != 0 {
		t.Fatalf("cache reuse differed from fresh state in %d comparisons", differences)
	}
}
