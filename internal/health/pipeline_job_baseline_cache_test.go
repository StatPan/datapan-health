//go:build !race

package health

import (
	"fmt"
	"math/rand"
	"reflect"
	"sort"
	"testing"
	"time"
)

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
