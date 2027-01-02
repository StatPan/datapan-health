package health

import (
	"encoding/json"
	"reflect"
	"sort"
	"time"
)

// pipelineJobState is the single as-of state calculation for one job. Every
// judgment consumer (freshness/gate, history events, interval verdicts,
// recovery links, data-date baseline, and summary counts) is derived from a
// state computed by stateAt with only observations at or before its cutoff.
type pipelineJobStateSource struct {
	Job          string
	Definition   pipelineJobDefinition
	WindowFrom   time.Time
	ExpectedFrom time.Time
	LoadedLower  time.Time
	Executions   []pipelinePreparedExecution
	events       []pipelinePreparedEvent
	conflicts    map[string][]pipelineInstantConflict
	hasState     bool
	lastCutoff   time.Time
	eventCursor  int
	counts       []int
	active       []pipelineJobExecution
	activeByKey  map[string]pipelineJobExecution
	activeGroups map[string][]pipelineJobExecution
	slotVersions map[string]uint64
	slotCache    map[pipelineSlotClassificationCacheKey]pipelineSlotClassification

	scheduleStartKnown bool
	scheduleStart      time.Time
	baselineExecutions []pipelinePreparedExecution
	monthlyDueStatus   bool
}

// pipelineSlotClassificationCacheKey covers every input that can change a slot
// classification without its active execution group changing. now only matters
// through the missing-record deadline; stored-at recovery confirmation uses the
// observation time once the observation is active.
type pipelineSlotClassificationCacheKey struct {
	slotKey        string
	slotVersion    uint64
	deadlinePassed bool
	hasConflict    bool
	conflictAt     int64
	prevAsOfSet    bool
	prevAsOf       int64
	prevSlotDate   int64
	v2Key          string
}

type pipelinePreparedEvent struct {
	at               time.Time
	executionIndex   int
	observationIndex int
}

type pipelinePreparedSnapshot struct {
	Current              *PipelineJobJudgment
	EffectiveObservation *PipelineJobJudgment
	EffectiveAt          time.Time
	Transitions          []PipelineJobJudgment
}

type pipelinePreparedExecution struct {
	Key          string
	Observations []PipelineJobJudgment
	Snapshots    []pipelinePreparedSnapshot
}

// pipelineInstantConflict records a same-instant, same-slot batch whose
// distinct observed results disagree. JudgmentIDs are retained as evidence
// only; they never choose a winner or affect classification order.
type pipelineInstantConflict struct {
	At          time.Time
	JudgmentIDs []string
}

type pipelineConflictObservation struct {
	executionKey string
	record       *PipelineJobJudgment
}

type pipelineJobSlotState struct {
	Key               string
	SlotTime          time.Time
	Result            pipelineSlotResult
	Classification    pipelineSlotClassification
	ExpectedMissing   bool
	MissingByDeadline bool
	InFreshness       bool
}

type pipelineJobState struct {
	Job                    string
	Domain                 string
	WindowFrom             time.Time
	ExpectedFrom           time.Time
	Cutoff                 time.Time
	Mode                   string
	Latest                 *PipelineJobJudgment
	PendingRecord          *PipelineJobJudgment
	Executions             []pipelineJobExecution
	Slots                  []pipelineJobSlotState
	SlotByKey              map[string]pipelineJobSlotState
	Summary                PipelineJobSlotSummary
	FreshnessCounts        map[string]int
	ScheduleInvalid        bool
	ScheduleUnknown        bool
	ObservationStart       time.Time
	PreStartHistoryUnknown bool
	AwaitingFirstExecution bool
}

const (
	pipelineJobStateModePending = "pending_activation"
)

// preparePipelineJobStateSource filters and groups observations once, in a
// deterministic chronological order. stateAt still receives only the prefix at
// or before its own cutoff.
func preparePipelineJobStateSource(records []PipelineJobJudgment, job string, definition pipelineJobDefinition, windowFrom, expectedFrom, maxCutoff time.Time) pipelineJobStateSource {
	return preparePipelineJobStateSourceWithActiveSlots(records, job, definition, windowFrom, expectedFrom, maxCutoff, nil)
}

// preparePipelineJobStateSourceWithActiveSlots also admits explicitly selected
// monthly current-status slots as ordinary executions even when their
// observation predates the 48-hour loaded coverage. Those slots stay out of the
// query's rolling range and are selected one slot at a time by the source.
func preparePipelineJobStateSourceWithActiveSlots(records []PipelineJobJudgment, job string, definition pipelineJobDefinition, windowFrom, expectedFrom, maxCutoff time.Time, activeSlots map[string]bool) pipelineJobStateSource {
	windowFrom = windowFrom.UTC()
	expectedFrom = expectedFrom.UTC()
	loadedLower := pipelineLoadedCoverageLower(windowFrom)
	maxCutoff = maxCutoff.UTC()
	supportSlots := pipelinePriorBaselineSupportSlots(job, definition, windowFrom, expectedFrom, maxCutoff)
	relevant := make([]PipelineJobJudgment, 0)
	support := make([]PipelineJobJudgment, 0)
	for _, rec := range records {
		if rec.Job != job || rec.isCheckOnlyObservation() {
			continue
		}
		observed := rec.ObservedAt.UTC()
		if observed.After(maxCutoff) {
			continue
		}
		if !observed.Before(loadedLower) || activeSlots[rec.Slot] {
			relevant = append(relevant, rec)
			continue
		}
		if _, ok := supportSlots[rec.Slot]; ok {
			support = append(support, rec)
		}
	}
	executions, events := preparePipelineJobPreparedExecutions(relevant)
	supportExecutions, _ := preparePipelineJobPreparedExecutions(support)
	allPrepared := append(append([]pipelinePreparedExecution{}, executions...), supportExecutions...)
	source := pipelineJobStateSource{
		Job:                job,
		Definition:         definition,
		WindowFrom:         windowFrom,
		ExpectedFrom:       expectedFrom,
		LoadedLower:        loadedLower,
		Executions:         executions,
		events:             events,
		conflicts:          preparePipelineSlotConflicts(allPrepared),
		baselineExecutions: supportExecutions,
		monthlyDueStatus:   activeSlots != nil,
	}
	if pipelineScheduleStartKnown(definition) {
		source.scheduleStartKnown = true
		source.scheduleStart = definition.historyKnownFrom().UTC()
	}
	return source
}

func preparePipelineJobPreparedExecutions(records []PipelineJobJudgment) ([]pipelinePreparedExecution, []pipelinePreparedEvent) {
	relevant := sortedJobRecords(records)
	seen := map[pipelineJobObservationKey]bool{}
	grouped := map[string][]PipelineJobJudgment{}
	order := make([]string, 0)
	for i := range relevant {
		rec := relevant[i]
		observed := rec.ObservedAt.UTC()
		key := pipelineJobObservationKey{JudgmentID: rec.JudgmentID, ObservedAt: observed.UnixNano(), Slot: rec.Slot}
		if seen[key] {
			continue
		}
		seen[key] = true
		execKey := pipelineExecutionGroupKey(&rec)
		if _, ok := grouped[execKey]; !ok {
			order = append(order, execKey)
		}
		grouped[execKey] = append(grouped[execKey], rec)
	}
	sort.Strings(order)
	executions := make([]pipelinePreparedExecution, 0, len(order))
	for _, key := range order {
		observations := normalizeExecutionObservations(grouped[key])
		snapshots := make([]pipelinePreparedSnapshot, len(observations))
		transitions := make([]PipelineJobJudgment, 0, len(observations))
		effectiveIndex := 0
		var currentState PipelineJobJudgment
		for i := range observations {
			obs := observations[i]
			if i > 0 && pipelineObservationIsMetadataUpdate(&obs) {
				updated := currentState
				updated.Validity = obs.Validity
				updated.Schedule = obs.Schedule
				updated = combineStateEvidence(updated, obs)
				currentState = updated
			} else {
				if i == 0 || !pipelineExecutionStateSame(observations[effectiveIndex], observations[i]) {
					transitions = append(transitions, observations[i])
					effectiveIndex = i
				}
				currentState = observations[i]
			}
			currentCopy := currentState
			snapshots[i] = pipelinePreparedSnapshot{
				Current:              &currentCopy,
				EffectiveObservation: &observations[effectiveIndex],
				EffectiveAt:          observations[effectiveIndex].ObservedAt.UTC(),
				Transitions:          transitions,
			}
		}
		executions = append(executions, pipelinePreparedExecution{Key: key, Observations: observations, Snapshots: snapshots})
	}
	events := make([]pipelinePreparedEvent, 0)
	for i := range executions {
		for j := range executions[i].Observations {
			events = append(events, pipelinePreparedEvent{at: executions[i].Observations[j].ObservedAt.UTC(), executionIndex: i, observationIndex: j})
		}
	}
	sort.SliceStable(events, func(i, j int) bool {
		if !events[i].at.Equal(events[j].at) {
			return events[i].at.Before(events[j].at)
		}
		if events[i].executionIndex != events[j].executionIndex {
			return events[i].executionIndex < events[j].executionIndex
		}
		return events[i].observationIndex < events[j].observationIndex
	})
	return executions, events
}

// baselineSupportGroupsAt reconstructs the prepared support-slot executions
// visible at cutoff. These records seed only the date baseline; they are never
// included in state.Executions, state.Latest, slot plans, counts, or events.
func (s *pipelineJobStateSource) baselineSupportGroupsAt(cutoff time.Time) map[string][]pipelineJobExecution {
	if len(s.baselineExecutions) == 0 {
		return nil
	}
	grouped := make(map[string][]pipelineJobExecution)
	for i := range s.baselineExecutions {
		prepared := &s.baselineExecutions[i]
		count := 0
		for count < len(prepared.Observations) && !prepared.Observations[count].ObservedAt.After(cutoff) {
			count++
		}
		if count == 0 {
			continue
		}
		snapshot := prepared.Snapshots[count-1]
		current := snapshot.Current
		if current == nil {
			continue
		}
		slotKey := current.slotLabelKey()
		if slotKey == "" {
			continue
		}
		grouped[slotKey] = append(grouped[slotKey], pipelineJobExecution{
			Key:                  prepared.Key,
			ExecutionID:          current.Execution.FlowRunID,
			Current:              current,
			EffectiveObservation: snapshot.EffectiveObservation,
			EffectiveAt:          snapshot.EffectiveAt,
			Observations:         prepared.Observations[:count],
			Transitions:          snapshot.Transitions,
		})
	}
	for key := range grouped {
		group := grouped[key]
		sort.SliceStable(group, func(i, j int) bool {
			if !group[i].EffectiveAt.Equal(group[j].EffectiveAt) {
				return group[i].EffectiveAt.Before(group[j].EffectiveAt)
			}
			return group[i].Key < group[j].Key
		})
		grouped[key] = group
	}
	return grouped
}

func (s *pipelineJobStateSource) baselineGroupedAt(cutoff time.Time) map[string][]pipelineJobExecution {
	support := s.baselineSupportGroupsAt(cutoff)
	if len(support) == 0 {
		return s.activeGroups
	}
	grouped := make(map[string][]pipelineJobExecution, len(s.activeGroups)+len(support))
	for key, group := range s.activeGroups {
		grouped[key] = group
	}
	for key, group := range support {
		combined := append(append([]pipelineJobExecution(nil), grouped[key]...), group...)
		sort.SliceStable(combined, func(i, j int) bool {
			if !combined[i].EffectiveAt.Equal(combined[j].EffectiveAt) {
				return combined[i].EffectiveAt.Before(combined[j].EffectiveAt)
			}
			return combined[i].Key < combined[j].Key
		})
		grouped[key] = combined
	}
	return grouped
}

func pipelineExecutionOrderLess(a, b pipelineJobExecution) bool {
	if !a.EffectiveAt.Equal(b.EffectiveAt) {
		return a.EffectiveAt.Before(b.EffectiveAt)
	}
	return a.Key < b.Key
}

func (s *pipelineJobStateSource) advanceTo(cutoff time.Time) {
	cutoff = cutoff.UTC()
	if !s.hasState || cutoff.Before(s.lastCutoff) {
		s.hasState = true
		s.lastCutoff = time.Time{}
		s.eventCursor = 0
		s.counts = make([]int, len(s.Executions))
		s.active = make([]pipelineJobExecution, 0)
		s.activeByKey = make(map[string]pipelineJobExecution)
		s.activeGroups = make(map[string][]pipelineJobExecution)
		s.slotVersions = make(map[string]uint64)
		s.slotCache = make(map[pipelineSlotClassificationCacheKey]pipelineSlotClassification)
	} else if cutoff.Equal(s.lastCutoff) {
		return
	}
	affected := map[int]int{}
	for s.eventCursor < len(s.events) && !s.events[s.eventCursor].at.After(cutoff) {
		event := s.events[s.eventCursor]
		s.eventCursor++
		count := event.observationIndex + 1
		if count > s.counts[event.executionIndex] {
			s.counts[event.executionIndex] = count
			affected[event.executionIndex] = count
		}
	}
	for executionIndex, count := range affected {
		prepared := &s.Executions[executionIndex]
		snapshot := prepared.Snapshots[count-1]
		next := pipelineJobExecution{
			Key:                  prepared.Key,
			ExecutionID:          snapshot.Current.Execution.FlowRunID,
			Current:              snapshot.Current,
			EffectiveObservation: snapshot.EffectiveObservation,
			EffectiveAt:          snapshot.EffectiveAt,
			Observations:         prepared.Observations[:count],
			Transitions:          snapshot.Transitions,
		}
		newSlotKey := ""
		if next.Current != nil {
			newSlotKey = next.Current.slotLabelKey()
		}
		if old, exists := s.activeByKey[next.Key]; exists {
			oldSlotKey := ""
			if old.Current != nil {
				oldSlotKey = old.Current.slotLabelKey()
			}
			if oldSlotKey != "" {
				group := s.activeGroups[oldSlotKey]
				for i := range group {
					if group[i].Key == old.Key {
						copy(group[i:], group[i+1:])
						group = group[:len(group)-1]
						break
					}
				}
				if len(group) == 0 {
					delete(s.activeGroups, oldSlotKey)
				} else {
					s.activeGroups[oldSlotKey] = group
				}
			}
			if oldSlotKey != "" && oldSlotKey != newSlotKey {
				s.slotVersions[oldSlotKey]++
			}
			position := sort.Search(len(s.active), func(i int) bool {
				return !pipelineExecutionOrderLess(s.active[i], old)
			})
			if position < len(s.active) && s.active[position].Key == old.Key {
				copy(s.active[position:], s.active[position+1:])
				s.active = s.active[:len(s.active)-1]
			} else {
				for i := range s.active {
					if s.active[i].Key == old.Key {
						copy(s.active[i:], s.active[i+1:])
						s.active = s.active[:len(s.active)-1]
						break
					}
				}
			}
		}
		position := sort.Search(len(s.active), func(i int) bool {
			return !pipelineExecutionOrderLess(s.active[i], next)
		})
		s.active = append(s.active, pipelineJobExecution{})
		copy(s.active[position+1:], s.active[position:])
		s.active[position] = next
		s.activeByKey[next.Key] = next
		if newSlotKey != "" {
			group := s.activeGroups[newSlotKey]
			position := sort.Search(len(group), func(i int) bool {
				return !pipelineExecutionOrderLess(group[i], next)
			})
			group = append(group, pipelineJobExecution{})
			copy(group[position+1:], group[position:])
			group[position] = next
			s.activeGroups[newSlotKey] = group
			s.slotVersions[newSlotKey]++
		}
	}
	s.lastCutoff = cutoff
}

func (s *pipelineJobStateSource) stateAt(cutoff time.Time) pipelineJobState {
	cutoff = cutoff.UTC()
	state := pipelineJobState{
		Job:             s.Job,
		Domain:          s.Definition.domain,
		WindowFrom:      s.WindowFrom,
		ExpectedFrom:    s.ExpectedFrom,
		Cutoff:          cutoff,
		SlotByKey:       map[string]pipelineJobSlotState{},
		FreshnessCounts: map[string]int{},
	}
	s.advanceTo(cutoff)
	executions := s.active
	state.Executions = executions
	if latestExec := latestPipelineJobExecution(executions); latestExec != nil {
		latest := *latestExec.Current
		peers := make([]PipelineJobJudgment, 0, 1)
		for i := range executions {
			current := executions[i].Current
			if current == nil || !executions[i].EffectiveAt.Equal(latestExec.EffectiveAt) {
				continue
			}
			if current.slotLabelKey() != latest.slotLabelKey() {
				continue
			}
			peers = append(peers, *current)
		}
		if len(peers) > 0 {
			latest.Validity = mergeWorstValidity(peers)
			latest.Schedule = mergeWorstSchedule(peers)
		}
		state.Latest = &latest
	}

	var activationStart *time.Time
	if state.Latest != nil && state.Latest.Schedule.Lifecycle == pipelineLifecycleActivated && state.Latest.Schedule.ActivatedAt != nil {
		copyTime := state.Latest.Schedule.ActivatedAt.UTC()
		activationStart = &copyTime
	}

	grouped := s.activeGroups
	baselineSnapshots, cachedClassifications := s.computeSlotBaselines(s.baselineGroupedAt(cutoff), cutoff, activationStart)

	pendingCandidate := state.Latest != nil && state.Latest.Schedule.Lifecycle == pipelineLifecycleRegisteredPaused
	hasUnresolvedConflict := false
	if pendingCandidate {
		for slotKey, conflicts := range s.conflicts {
			var baselineAsOf *time.Time
			var baselineSlotDate time.Time
			var baselineV2 *pipelineV2Baseline
			slotExecutions := grouped[slotKey]
			if len(slotExecutions) > 0 && slotExecutions[len(slotExecutions)-1].Current != nil {
				slotTime, ok := pipelineSlotTimeForKey(s.Definition, slotKey)
				if !ok {
					slotTime = slotExecutions[len(slotExecutions)-1].Current.evaluationSlotTime(s.Definition).UTC()
				}
				if snapshot, ok := baselineSnapshots[slotTime.UnixNano()]; ok {
					baselineAsOf = snapshot.asOf
					baselineSlotDate = snapshot.slotDate
					baselineV2 = snapshot.v2
				}
			}
			for _, conflict := range conflicts {
				if conflict.At.After(cutoff) {
					continue
				}
				if !pipelineConflictResolvedByLaterRecovery(executions, conflict.At, slotKey, baselineAsOf, baselineSlotDate, s.Definition, cutoff, s.LoadedLower, baselineV2) {
					hasUnresolvedConflict = true
					break
				}
			}
			if hasUnresolvedConflict {
				break
			}
		}
	}
	if pendingCandidate && !hasUnresolvedConflict {
		state.Mode = pipelineJobStateModePending
		state.PendingRecord = state.Latest
		return state
	}
	if s.scheduleStartKnown {
		state.ObservationStart = s.scheduleStart
	}
	if !cutoff.Before(s.WindowFrom) {
		if !s.scheduleStartKnown {
			state.ScheduleUnknown = true
			state.Summary.Unknown++
			return state
		}
		if s.WindowFrom.Before(s.scheduleStart) {
			state.PreStartHistoryUnknown = true
		}
		if cutoff.Before(s.scheduleStart) {
			state.ScheduleUnknown = true
			state.Summary.Unknown++
			return state
		}
		checkFrom := s.WindowFrom
		if checkFrom.Before(s.scheduleStart) {
			checkFrom = s.scheduleStart
		}
		if _, unknown, err := pipelineExpectedSlots(s.Job, checkFrom, cutoff); err != nil {
			state.ScheduleInvalid = true
			return state
		} else if unknown {
			state.ScheduleUnknown = true
			state.Summary.Unknown++
			return state
		}
	}

	type slotPlan struct {
		key      string
		slotTime time.Time
	}
	plansByKey := map[string]slotPlan{}
	order := make([]slotPlan, 0)
	addPlan := func(key string, slotTime time.Time) {
		if _, exists := plansByKey[key]; exists {
			return
		}
		plan := slotPlan{key: key, slotTime: slotTime.UTC()}
		plansByKey[key] = plan
		order = append(order, plan)
	}

	expectedLower := s.ExpectedFrom
	if s.scheduleStartKnown && expectedLower.Before(s.scheduleStart) {
		expectedLower = s.scheduleStart
	}
	if !cutoff.Before(expectedLower) {
		expectedSlots, _, err := pipelineExpectedSlots(s.Job, expectedLower, cutoff)
		if err != nil {
			state.ScheduleInvalid = true
			return state
		}
		for _, slotTime := range expectedSlots {
			if s.scheduleStartKnown && slotTime.Before(s.scheduleStart) {
				continue
			}
			if activationStart != nil && slotTime.Before(*activationStart) {
				continue
			}
			addPlan(pipelineExpectedSlotKey(s.Definition, slotTime), slotTime)
		}
	}
	for _, key := range sortedPipelineSlotKeys(grouped) {
		if _, exists := plansByKey[key]; exists {
			continue
		}
		slotExecutions := grouped[key]
		if len(slotExecutions) == 0 {
			continue
		}
		slotTime := slotExecutions[len(slotExecutions)-1].Current.evaluationSlotTime(s.Definition).UTC()
		if _, known := s.Definition.scheduleAt(slotTime); !known {
			continue
		}
		if s.scheduleStartKnown && slotTime.Before(s.scheduleStart) {
			continue
		}
		if activationStart != nil && slotTime.Before(*activationStart) {
			continue
		}
		if s.monthlyDueStatus && slotTime.Before(s.ExpectedFrom) {
			continue
		}
		observedInWindow := false
		if !cutoff.Before(s.WindowFrom) {
			for i := range slotExecutions {
				for j := range slotExecutions[i].Transitions {
					obs := slotExecutions[i].Transitions[j]
					if !obs.ObservedAt.Before(s.WindowFrom) && !obs.ObservedAt.After(cutoff) {
						observedInWindow = true
						break
					}
				}
				if observedInWindow {
					break
				}
			}
		}
		slotInWindow := !slotTime.Before(s.WindowFrom) && !slotTime.After(cutoff)
		if !observedInWindow && !slotInWindow {
			continue
		}
		addPlan(key, slotTime)
	}
	sort.SliceStable(order, func(i, j int) bool {
		if !order[i].slotTime.Equal(order[j].slotTime) {
			return order[i].slotTime.Before(order[j].slotTime)
		}
		return order[i].key < order[j].key
	})

	coverageLower := s.LoadedLower

	for _, plan := range order {
		slotExecutions := grouped[plan.key]
		deadline := plan.slotTime.Add(pipelineJobMissingGrace)
		if len(slotExecutions) == 0 {
			if deadline.After(cutoff) || plan.slotTime.After(cutoff) {
				continue
			}
			res := pipelineSlotResult{
				Job: s.Job, Domain: s.Definition.domain, Slot: plan.key, SlotTime: plan.slotTime,
				ObservedAt: deadline, Verdict: pipelineVerdictRecordMissing, State: PipelineStateUnknown,
				Severity: PipelineSeverityUnknown, Reason: "expected_slot_record_missing",
				OriginalVerdict: pipelineVerdictRecordMissing,
				RecoveryLink:    "none", OriginalSlotStorage: "not_applicable", ServiceReflection: "not_applicable",
			}
			entry := pipelineJobSlotState{
				Key: plan.key, SlotTime: plan.slotTime, Result: res,
				Classification:    pipelineSlotClassification{DeadlinePassed: true, MissingByDeadline: true, Result: res},
				ExpectedMissing:   true,
				MissingByDeadline: true,
				InFreshness:       true,
			}
			state.Slots = append(state.Slots, entry)
			state.SlotByKey[plan.key] = entry
			state.Summary.Expected++
			state.Summary.MissingRecord++
			state.FreshnessCounts["missing"]++
			continue
		}
		snapshot := baselineSnapshots[plan.slotTime.UnixNano()]
		var classification pipelineSlotClassification
		if cached, ok := cachedClassifications[plan.key]; ok && cached.slotTime.Equal(plan.slotTime) {
			classification = cached.classification
		} else {
			var slotConflict pipelineInstantConflict
			hasSlotConflict := false
			if s.conflicts != nil {
				slotConflict, hasSlotConflict = s.latestConflictAtOrBefore(plan.key, cutoff)
			}
			classification = classifyPipelineSlotState(plan.key, plan.slotTime, slotExecutions, snapshot.asOf, snapshot.slotDate, s.Definition, cutoff, coverageLower, slotConflict, hasSlotConflict, snapshot.v2)
		}
		missingByDeadline := classification.MissingByDeadline && !deadline.After(cutoff) && !plan.slotTime.After(cutoff)
		if missingByDeadline {
			state.Summary.MissingRecord++
		}
		state.Summary.Expected++
		if classification.Claim {
			switch classification.Assessment.Outcome {
			case pipelineVerdictRecovered:
				if !missingByDeadline && classification.Result.OriginalVerdict != "" && classification.Result.OriginalVerdict != pipelineVerdictRecordMissing {
					countSlotSummaryCurrent(&state.Summary, classification.Result.OriginalVerdict)
				}
				state.Summary.Recovered++
			case pipelineVerdictMissingExecutionFilled:
				if !missingByDeadline && classification.Result.OriginalVerdict != "" && classification.Result.OriginalVerdict != pipelineVerdictRecordMissing {
					countSlotSummaryCurrent(&state.Summary, classification.Result.OriginalVerdict)
				}
				state.Summary.MissingExecutionFilled++
			default:
				state.Summary.Unknown++
			}
		} else if classification.Result.Verdict == pipelineVerdictHealthy {
			state.Summary.Healthy++
		} else {
			countSlotSummaryCurrent(&state.Summary, classification.Result.Verdict)
		}
		recordFreshnessSlotCount(state.FreshnessCounts, classification)
		entry := pipelineJobSlotState{
			Key:               plan.key,
			SlotTime:          plan.slotTime,
			Result:            classification.Result,
			Classification:    classification,
			MissingByDeadline: missingByDeadline,
			InFreshness:       true,
		}
		state.Slots = append(state.Slots, entry)
		state.SlotByKey[plan.key] = entry
	}
	if s.scheduleStartKnown && !cutoff.Before(s.WindowFrom) && !state.ScheduleUnknown &&
		!cutoff.Before(s.scheduleStart) && len(state.Slots) == 0 {
		if slot, ok, err := pipelineNextExpectedSlot(s.Job, s.scheduleStart); err == nil && ok &&
			cutoff.Before(slot.Add(pipelineJobMissingGrace)) {
			state.AwaitingFirstExecution = true
			state.Summary.Unknown++
		}
	}
	return state
}

// computeSlotBaselines classifies every loaded execution slot in chronological
// slot order and snapshots the accumulated baseline strictly before each slot
// time. Only slots strictly earlier than the judged slot contribute: the
// snapshot is recorded before the bucket of slots at that time is applied, so
// same-slot executions (including recovery and retransmission) never become
// their own baseline. Within earlier slots the baseline data date only grows
// (maximum of eligible earlier data dates) while the latest eligible slot time
// advances. The accumulation covers all loaded history up to the cutoff and is
// independent of the query window start.
func (s *pipelineJobStateSource) computeSlotBaselines(grouped map[string][]pipelineJobExecution, cutoff time.Time, activationStart *time.Time) (map[int64]pipelineBaselineState, map[string]pipelineCachedSlotClassification) {
	type slotGroup struct {
		key      string
		slotTime time.Time
	}
	groups := make([]slotGroup, 0, len(grouped))
	for _, key := range sortedPipelineSlotKeys(grouped) {
		slotExecutions := grouped[key]
		if len(slotExecutions) == 0 || slotExecutions[len(slotExecutions)-1].Current == nil {
			continue
		}
		slotTime, knownKey := pipelineSlotTimeForKey(s.Definition, key)
		if !knownKey {
			slotTime = slotExecutions[len(slotExecutions)-1].Current.evaluationSlotTime(s.Definition).UTC()
		}
		if _, known := s.Definition.scheduleAt(slotTime); !known {
			continue
		}
		if s.scheduleStartKnown && slotTime.Before(s.scheduleStart) {
			continue
		}
		if activationStart != nil && slotTime.Before(*activationStart) {
			continue
		}
		groups = append(groups, slotGroup{key: key, slotTime: slotTime})
	}
	sort.SliceStable(groups, func(i, j int) bool {
		if !groups[i].slotTime.Equal(groups[j].slotTime) {
			return groups[i].slotTime.Before(groups[j].slotTime)
		}
		return groups[i].key < groups[j].key
	})
	snapshots := make(map[int64]pipelineBaselineState, len(groups))
	classifications := make(map[string]pipelineCachedSlotClassification, len(groups))
	current := pipelineBaselineState{}
	for i := 0; i < len(groups); {
		slotTime := groups[i].slotTime
		snapshotKey := slotTime.UnixNano()
		// Baseline values are immutable snapshots: updates always allocate a new
		// asOf pointer instead of mutating the shared one.
		snapshot := current
		snapshots[snapshotKey] = snapshot
		next := current
		j := i
		for ; j < len(groups) && groups[j].slotTime.Equal(slotTime); j++ {
			group := groups[j]
			slotExecutions := grouped[group.key]
			var slotConflict pipelineInstantConflict
			hasSlotConflict := false
			if s.conflicts != nil {
				slotConflict, hasSlotConflict = s.latestConflictAtOrBefore(group.key, cutoff)
			}
			deadlinePassed := !slotTime.Add(pipelineJobMissingGrace).After(cutoff.UTC())
			cacheKey := pipelineSlotClassificationCacheKey{
				slotKey:        group.key,
				slotVersion:    s.slotVersions[group.key],
				deadlinePassed: deadlinePassed,
				hasConflict:    hasSlotConflict,
				prevAsOfSet:    snapshot.asOf != nil,
				prevSlotDate:   snapshot.slotDate.UnixNano(),
				v2Key:          snapshot.v2.fingerprint(),
			}
			if hasSlotConflict {
				cacheKey.conflictAt = slotConflict.At.UTC().UnixNano()
			}
			if snapshot.asOf != nil {
				cacheKey.prevAsOf = snapshot.asOf.UTC().UnixNano()
			}
			classification, cached := s.slotCache[cacheKey]
			if !cached {
				classification = classifyPipelineSlotState(group.key, slotTime, slotExecutions, snapshot.asOf, snapshot.slotDate, s.Definition, cutoff, s.LoadedLower, slotConflict, hasSlotConflict, snapshot.v2)
				s.slotCache[cacheKey] = classification
			}
			classifications[group.key] = pipelineCachedSlotClassification{slotTime: slotTime, classification: classification}
			if asOf, slotDate, ok := pipelineBaselineUpdateForSlot(classification, slotExecutions, s.Definition); ok {
				if next.asOf == nil || asOf.After(*next.asOf) {
					copyAsOf := asOf
					next.asOf = &copyAsOf
				}
				next.slotDate = slotDate
			}
			next.v2 = updatePipelineV2Baseline(next.v2, classification, slotExecutions, s.Definition)
		}
		current = next
		i = j
	}
	return snapshots, classifications
}

// classifyPipelineSlotState chooses the state of the slot from the complete
// batch of observations at the latest observation time. Same-time observations
// are never ordered by judgment_id. When a recovery and verified
// reconfirmations share one instant they merge to recovered. Distinct results
// at one instant are conflict-unknown (original_verdict execution_unknown)
// and remain conflict-unknown across later ordinary successes; only a valid
// recovery observed strictly after the conflict clears it.
func classifyPipelineSlotState(slotKey string, slotTime time.Time, executions []pipelineJobExecution, prevAsOf *time.Time, prevSlotDate time.Time, definition pipelineJobDefinition, now time.Time, coverageLower time.Time, conflict pipelineInstantConflict, hasConflict bool, v2Baseline *pipelineV2Baseline) pipelineSlotClassification {
	if len(executions) == 0 {
		return classifyPipelineSlotExecutions(slotKey, slotTime, executions, -1, prevAsOf, prevSlotDate, definition, now, coverageLower, v2Baseline)
	}
	if hasConflict && !pipelineConflictResolvedByLaterRecovery(executions, conflict.At, slotKey, prevAsOf, prevSlotDate, definition, now, coverageLower, v2Baseline) {
		classification := pipelineConflictSlotClassification(slotKey, slotTime, executions, definition, now)
		classification.ConflictAt = conflict.At
		classification.ConflictRecordIDs = append([]string(nil), conflict.JudgmentIDs...)
		return classification
	}
	maxEffective := executions[0].EffectiveAt
	for i := 1; i < len(executions); i++ {
		if executions[i].EffectiveAt.After(maxEffective) {
			maxEffective = executions[i].EffectiveAt
		}
	}
	batch := make([]int, 0, len(executions))
	for i := range executions {
		if executions[i].EffectiveAt.Equal(maxEffective) {
			batch = append(batch, i)
		}
	}
	if len(batch) == 1 {
		return classifyPipelineSlotExecutions(slotKey, slotTime, executions, batch[0], prevAsOf, prevSlotDate, definition, now, coverageLower, v2Baseline)
	}
	synthetic, ok := mergePipelineBatchExecutions(executions, batch)
	if !ok {
		return pipelineConflictSlotClassification(slotKey, slotTime, executions, definition, now)
	}
	batchSet := map[int]bool{}
	for _, idx := range batch {
		batchSet[idx] = true
	}
	reduced := make([]pipelineJobExecution, 0, len(executions)-len(batch)+1)
	for i := range executions {
		if !batchSet[i] {
			reduced = append(reduced, executions[i])
		}
	}
	reduced = append(reduced, synthetic)
	return classifyPipelineSlotExecutions(slotKey, slotTime, reduced, len(reduced)-1, prevAsOf, prevSlotDate, definition, now, coverageLower, v2Baseline)
}

// pipelineObservationComparison holds every observation field that takes part
// in judgment or its evidence. Identity fields (judgment_id, execution
// flow_run_id, failure original execution id), recovery linkage, execution
// timing metadata, schedule/validity metadata, and observation ancestry are
// excluded. Any added judgment input must be classified here; the comparison
// contract test fails when a source field is added without a decision.
type pipelineObservationComparison struct {
	SchemaVersion           string
	DeclaredVerdict         string
	BaselineApproval        *PipelineBaselineApproval
	ExecutionOutcome        string
	ExecutionScheduledFor   *time.Time
	StorageStatus           string
	StorageReceiptKind      string
	StorageReceiptSHA256    string
	StorageStoredAt         *time.Time
	StorageRows             *int64
	StorageLocationClass    string
	StorageExpectedOutputs  *int64
	StorageCompleteOutputs  *int64
	StorageZeroRowOutputs   *int64
	DataAsOf                *time.Time
	DataAsOfBasis           string
	DataRowCount            *int64
	DataReferenceTimes      []time.Time
	DataReferenceTimesKnown bool
	DataCollectionComplete  *bool
	DataCollectionStatus    string
	DataRowCountSharpDrop   *bool
	DataRowCountDropBasis   string
	DataDateGroups          []PipelineJobDateGroup
	FailureClassification   string
	FailureReason           string
}

func pipelineObservationComparisonOf(rec *PipelineJobJudgment) pipelineObservationComparison {
	if rec == nil {
		return pipelineObservationComparison{}
	}
	out := pipelineObservationComparison{
		SchemaVersion:           rec.SchemaVersion,
		DeclaredVerdict:         rec.DeclaredVerdict,
		BaselineApproval:        rec.BaselineApproval,
		ExecutionOutcome:        rec.Execution.Outcome,
		ExecutionScheduledFor:   rec.Execution.ScheduledFor,
		StorageStatus:           rec.Storage.Status,
		StorageReceiptKind:      rec.Storage.ReceiptKind,
		StorageReceiptSHA256:    rec.Storage.ReceiptSHA256,
		StorageStoredAt:         rec.Storage.StoredAt,
		StorageRows:             rec.Storage.Rows,
		StorageLocationClass:    rec.Storage.LocationClass,
		StorageExpectedOutputs:  rec.Storage.ExpectedOutputs,
		StorageCompleteOutputs:  rec.Storage.CompleteOutputs,
		StorageZeroRowOutputs:   rec.Storage.ZeroRowOutputs,
		DataAsOf:                rec.Data.AsOf,
		DataAsOfBasis:           rec.Data.AsOfBasis,
		DataRowCount:            rec.Data.RowCount,
		DataReferenceTimesKnown: rec.Data.ReferenceTimesKnown,
		DataCollectionComplete:  rec.Data.CollectionComplete,
		DataCollectionStatus:    rec.Data.CollectionStatus,
		DataRowCountSharpDrop:   rec.Data.RowCountSharpDrop,
		DataRowCountDropBasis:   rec.Data.RowCountDropBasis,
	}
	if len(rec.Data.ReferenceTimes) > 0 {
		out.DataReferenceTimes = append([]time.Time(nil), rec.Data.ReferenceTimes...)
	}
	if len(rec.Data.DateGroups) > 0 {
		out.DataDateGroups = append([]PipelineJobDateGroup(nil), rec.Data.DateGroups...)
	}
	if rec.Failure != nil {
		out.FailureClassification = rec.Failure.Classification
		out.FailureReason = rec.Failure.Reason
	}
	return out
}

func pipelineObservationContentsEqual(a, b *PipelineJobJudgment) bool {
	return reflect.DeepEqual(pipelineObservationComparisonOf(a), pipelineObservationComparisonOf(b))
}

// pipelineExecutionSelfConflictedBefore reports whether one execution number
// itself produced differing judgment contents at one instant strictly before
// the recovery observation. Conflicts between different execution numbers do
// not make the linked execution itself conflicted.
func pipelineExecutionSelfConflictedBefore(execution *pipelineJobExecution, before time.Time) bool {
	if execution == nil {
		return false
	}
	byTime := map[int64]pipelineObservationComparison{}
	for i := range execution.Observations {
		rec := &execution.Observations[i]
		if pipelineObservationIsMetadataUpdate(rec) || !rec.ObservedAt.Before(before) {
			continue
		}
		ns := rec.ObservedAt.UTC().UnixNano()
		current := pipelineObservationComparisonOf(rec)
		if prior, exists := byTime[ns]; exists && !reflect.DeepEqual(prior, current) {
			return true
		}
		byTime[ns] = current
	}
	return false
}

func pipelineInstantConflictAt(observations []pipelineConflictObservation) (bool, []string) {
	records := make([]PipelineJobJudgment, 0, len(observations))
	idSet := map[string]bool{}
	for i := range observations {
		rec := observations[i].record
		if rec == nil || rec.isCheckOnlyObservation() {
			continue
		}
		records = append(records, *rec)
		for _, id := range pipelineRecordJudgmentIDs(rec) {
			if id != "" {
				idSet[id] = true
			}
		}
	}
	if len(records) == 0 {
		return false, nil
	}
	merged := mergeSameInstantObservations(records)
	if !merged.Conflict {
		return false, nil
	}
	ids := make([]string, 0, len(idSet))
	for id := range idSet {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	return true, ids
}

func preparePipelineSlotConflicts(executions []pipelinePreparedExecution) map[string][]pipelineInstantConflict {
	buckets := map[string]map[int64][]pipelineConflictObservation{}
	for i := range executions {
		for j := range executions[i].Observations {
			record := &executions[i].Observations[j]
			if pipelineObservationIsMetadataUpdate(record) {
				continue
			}
			slotKey := record.slotLabelKey()
			byTime := buckets[slotKey]
			if byTime == nil {
				byTime = map[int64][]pipelineConflictObservation{}
				buckets[slotKey] = byTime
			}
			ns := record.ObservedAt.UTC().UnixNano()
			byTime[ns] = append(byTime[ns], pipelineConflictObservation{executionKey: executions[i].Key, record: record})
		}
	}
	out := map[string][]pipelineInstantConflict{}
	for slotKey, byTime := range buckets {
		times := make([]int64, 0, len(byTime))
		for ns := range byTime {
			times = append(times, ns)
		}
		sort.Slice(times, func(i, j int) bool { return times[i] < times[j] })
		for _, ns := range times {
			if conflict, ids := pipelineInstantConflictAt(byTime[ns]); conflict {
				out[slotKey] = append(out[slotKey], pipelineInstantConflict{At: time.Unix(0, ns).UTC(), JudgmentIDs: ids})
			}
		}
	}
	return out
}

func (s *pipelineJobStateSource) latestConflictAtOrBefore(slotKey string, cutoff time.Time) (pipelineInstantConflict, bool) {
	conflicts := s.conflicts[slotKey]
	if len(conflicts) == 0 {
		return pipelineInstantConflict{}, false
	}
	index := sort.Search(len(conflicts), func(i int) bool {
		return conflicts[i].At.After(cutoff)
	})
	if index == 0 {
		return pipelineInstantConflict{}, false
	}
	return conflicts[index-1], true
}

// pipelineConflictResolvedByLaterRecovery reports whether an explicit recovery
// observed strictly after the conflict instant carries a confirmed original
// failure link and confirmed original-slot storage. A same-instant recovery or
// a later ordinary success never resolves a conflict.
func pipelineConflictResolvedByLaterRecovery(executions []pipelineJobExecution, conflictAt time.Time, slotKey string, prevAsOf *time.Time, prevSlotDate time.Time, definition pipelineJobDefinition, now time.Time, coverageLower time.Time, v2Baselines ...*pipelineV2Baseline) bool {
	var v2Baseline *pipelineV2Baseline
	if len(v2Baselines) > 0 {
		v2Baseline = v2Baselines[0]
	}
	for i := range executions {
		exec := &executions[i]
		if exec.Current == nil || exec.Current.Recovery == nil || exec.EffectiveObservation == nil {
			continue
		}
		if !exec.EffectiveObservation.ObservedAt.After(conflictAt) {
			continue
		}
		rawVerdict, _, _, _ := pipelineVerdictFromExecution(exec.Current, prevAsOf, prevSlotDate, definition, now, v2Baseline)
		assessment := assessRecoveryExecution(exec, executions, slotKey, prevAsOf, prevSlotDate, definition, now, coverageLower, rawVerdict, v2Baseline)
		if assessment.Outcome == pipelineVerdictRecovered && assessment.LinkState == "confirmed" && assessment.StorageState == "confirmed" {
			return true
		}
	}
	return false
}

func pipelineConflictSlotClassification(slotKey string, slotTime time.Time, executions []pipelineJobExecution, definition pipelineJobDefinition, now time.Time) pipelineSlotClassification {
	deadline := slotTime.Add(pipelineJobMissingGrace)
	hadRecordByDeadline := false
	var observedAt time.Time
	for i := range executions {
		for j := range executions[i].Observations {
			if pipelineObservationIsMetadataUpdate(&executions[i].Observations[j]) {
				continue
			}
			obs := executions[i].Observations[j].ObservedAt
			if !obs.After(deadline) {
				hadRecordByDeadline = true
			}
			if obs.After(observedAt) {
				observedAt = obs
			}
		}
	}
	classification := pipelineSlotClassification{
		DeadlinePassed:    !deadline.After(now.UTC()),
		MissingByDeadline: !deadline.After(now.UTC()) && !hadRecordByDeadline,
		Conflict:          true,
	}
	job := ""
	if len(executions) > 0 {
		job = executions[0].Current.Job
	}
	res := pipelineSlotResult{
		Job: job, Domain: definition.domain, Slot: slotKey, SlotTime: slotTime.UTC(),
		ObservedAt: observedAt.UTC(), Verdict: pipelineVerdictExecutionUnknown,
		State: PipelineStateUnknown, Severity: PipelineSeverityUnknown,
		Reason: "conflicting_simultaneous_observations", OriginalVerdict: pipelineVerdictExecutionUnknown,
		RecoveryLink: "none", OriginalSlotStorage: "not_applicable", ServiceReflection: "not_applicable",
	}
	classification.Result = res
	return classification
}

func pipelineSlotResultSignature(result pipelineSlotResult) string {
	value := struct {
		Verdict             string
		State               string
		Severity            string
		Reason              string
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
		Verdict: result.Verdict, State: result.State, Severity: result.Severity, Reason: result.Reason,
		OriginalVerdict: result.OriginalVerdict, Recovered: result.Recovered,
		ExecutionOutcome: result.ExecutionOutcome, StorageStatus: result.StorageStatus,
		StorageRows: result.StorageRows, ExpectedOutputs: result.ExpectedOutputs, CompleteOutputs: result.CompleteOutputs,
		DataAsOf: result.DataAsOf, RecoveryLink: result.RecoveryLink,
		OriginalSlotStorage: result.OriginalSlotStorage, ServiceReflection: result.ServiceReflection,
	}
	return stringMustJSONNoTest(value)
}

func stringMustJSONNoTest(value any) string {
	raw, err := json.Marshal(value)
	if err != nil {
		return ""
	}
	return string(raw)
}
