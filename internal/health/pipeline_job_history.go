package health

import (
	"sort"
	"time"
)

type PipelineJobPopulation struct {
	ScheduledTotal  int  `json:"scheduled_total"`
	ScheduledActive int  `json:"scheduled_active"`
	ScheduledPaused int  `json:"scheduled_paused"`
	ObserveExcluded bool `json:"observe_excluded"`
}

type PipelineJobSlotSummary struct {
	Expected               int `json:"expected"`
	Healthy                int `json:"healthy"`
	Failed                 int `json:"failed"`
	ZeroRows               int `json:"zero_rows"`
	Incomplete             int `json:"incomplete"`
	MissingRecord          int `json:"missing_record"`
	Recovered              int `json:"recovered"`
	MissingExecutionFilled int `json:"missing_execution_filled"`
	Unknown                int `json:"unknown"`
}

type PipelineJobHistoryEvent struct {
	ObservedAt          string  `json:"observed_at"`
	Slot                string  `json:"slot"`
	Job                 string  `json:"job"`
	Domain              string  `json:"domain"`
	EventType           string  `json:"event_type"`
	Verdict             string  `json:"verdict"`
	OriginalVerdict     string  `json:"original_verdict"`
	Recovered           bool    `json:"recovered"`
	ExecutionOutcome    *string `json:"execution_outcome"`
	StorageStatus       *string `json:"storage_status"`
	StorageRows         *int64  `json:"storage_rows"`
	ExpectedOutputs     *int64  `json:"expected_outputs"`
	CompleteOutputs     *int64  `json:"complete_outputs"`
	DataAsOf            *string `json:"data_as_of"`
	RecoveryLink        string  `json:"recovery_link"`
	OriginalSlotStorage string  `json:"original_slot_storage"`
	ServiceReflection   string  `json:"service_reflection"`
}

type PipelineJobHistoryDocument struct {
	SchemaVersion string                    `json:"schema_version"`
	GeneratedAt   string                    `json:"generated_at"`
	Domain        string                    `json:"domain"`
	From          string                    `json:"from"`
	To            string                    `json:"to"`
	ScheduleState string                    `json:"schedule_state"`
	Population    PipelineJobPopulation     `json:"population"`
	SlotSummary   PipelineJobSlotSummary    `json:"slot_summary"`
	Events        []PipelineJobHistoryEvent `json:"events"`
	Truncated     bool                      `json:"truncated"`
}

func pipelinePopulation() PipelineJobPopulation {
	active, paused := pipelineScheduledPopulation()
	return PipelineJobPopulation{
		ScheduledTotal:  active + paused,
		ScheduledActive: active,
		ScheduledPaused: paused,
		ObserveExcluded: true,
	}
}

func pipelineHistoryEventType(verdict string) string {
	switch verdict {
	case pipelineVerdictHealthy:
		return "slot_healthy"
	case pipelineVerdictRecovered:
		return "slot_recovered"
	case pipelineVerdictMissingExecutionFilled:
		return "slot_missing_execution_filled"
	case pipelineVerdictExecutionFailed, pipelineVerdictExecutionCancelled:
		return "slot_execution_failed"
	case pipelineVerdictExecutionSucceededStorageMissing, pipelineVerdictStorageMismatch:
		return "slot_storage_missing"
	case pipelineVerdictExecutionSucceededZeroRows:
		return "slot_zero_rows"
	case pipelineVerdictExecutionSucceededIncompleteOutputs:
		return "slot_incomplete_outputs"
	case pipelineVerdictDataDateStalled:
		return "slot_data_date_stalled"
	case pipelineVerdictRecordMissing, pipelineVerdictExecutionMissing:
		return "slot_missing_record"
	case pipelineVerdictPendingActivation:
		return "pending_activation"
	default:
		return "slot_unknown"
	}
}

func isHistoricalFaultVerdict(verdict string) bool {
	switch verdict {
	case pipelineVerdictExecutionFailed, pipelineVerdictExecutionCancelled,
		pipelineVerdictExecutionSucceededStorageMissing, pipelineVerdictStorageMismatch,
		pipelineVerdictExecutionSucceededZeroRows, pipelineVerdictExecutionSucceededIncompleteOutputs,
		pipelineVerdictDataDateStalled:
		return true
	default:
		return false
	}
}

func slotEventFromRecord(eventTime time.Time, slot, job, domain string, record *PipelineJobJudgment, verdict, originalVerdict, eventType string, recovered bool) PipelineJobHistoryEvent {
	ev := PipelineJobHistoryEvent{
		ObservedAt:          eventTime.UTC().Format(time.RFC3339Nano),
		Slot:                slot,
		Job:                 job,
		Domain:              domain,
		EventType:           eventType,
		Verdict:             verdict,
		OriginalVerdict:     originalVerdict,
		Recovered:           recovered,
		RecoveryLink:        "none",
		OriginalSlotStorage: "not_applicable",
		ServiceReflection:   "not_applicable",
	}
	if record != nil {
		outcome := record.Execution.Outcome
		storageStatus := record.Storage.Status
		ev.ExecutionOutcome = &outcome
		ev.StorageStatus = &storageStatus
		if record.Storage.Rows != nil {
			rows := *record.Storage.Rows
			ev.StorageRows = &rows
		}
		if record.Data.AsOf != nil {
			asOf := record.Data.AsOf.UTC().Format("2006-01-02")
			ev.DataAsOf = &asOf
		}
		if definition, ok := pipelineScheduledJobDefinitions[record.Job]; ok {
			expected := int64(definition.expectedOutputs)
			if expected <= 0 {
				expected = 1
			}
			ev.ExpectedOutputs = &expected
			if record.Storage.CompleteOutputs != nil {
				complete := *record.Storage.CompleteOutputs
				ev.CompleteOutputs = &complete
			} else if expected == 1 && record.Storage.Rows != nil && *record.Storage.Rows > 0 {
				complete := int64(1)
				ev.CompleteOutputs = &complete
			}
		}
	}
	if originalVerdict == "" {
		ev.OriginalVerdict = verdict
	}
	return ev
}

func slotEventWithRecoveryDisplay(ev PipelineJobHistoryEvent, recoveryLink, storageState, serviceReflection string) PipelineJobHistoryEvent {
	if recoveryLink != "" {
		ev.RecoveryLink = recoveryLink
	}
	if storageState != "" {
		ev.OriginalSlotStorage = storageState
	}
	if serviceReflection != "" {
		ev.ServiceReflection = serviceReflection
	}
	return ev
}

type pipelineTimedHistoryEvent struct {
	at    time.Time
	event PipelineJobHistoryEvent
}

func historyStateSpecial(state pipelineJobState) string {
	if state.Mode == pipelineJobStateModePending {
		return pipelineJobStateModePending
	}
	if state.ScheduleUnknown {
		return "schedule_history_unknown"
	}
	if state.AwaitingFirstExecution {
		return "awaiting_first_execution"
	}
	return ""
}

func pipelineHistorySpecialEvent(at time.Time, state pipelineJobState, special string) (PipelineJobHistoryEvent, bool) {
	switch special {
	case pipelineJobStateModePending:
		record := state.PendingRecord
		if record == nil {
			record = state.Latest
		}
		if record == nil {
			return PipelineJobHistoryEvent{}, false
		}
		return slotEventFromRecord(at, record.Slot, state.Job, state.Domain, record, pipelineVerdictPendingActivation, pipelineVerdictPendingActivation, "pending_activation", false), true
	case "schedule_history_unknown":
		return slotEventFromRecord(at, pipelineJobSlotTimeKey(state.WindowFrom), state.Job, state.Domain, nil, pipelineVerdictScheduleHistoryUnknown, pipelineVerdictScheduleHistoryUnknown, "slot_unknown", false), true
	case "awaiting_first_execution":
		return slotEventFromRecord(at, pipelineJobSlotTimeKey(state.WindowFrom), state.Job, state.Domain, nil, pipelineVerdictAwaitingFirstExecution, pipelineVerdictAwaitingFirstExecution, "awaiting_first_execution", false), true
	default:
		return PipelineJobHistoryEvent{}, false
	}
}

func pipelineHistorySlotEvent(at time.Time, state pipelineJobState, entry pipelineJobSlotState) PipelineJobHistoryEvent {
	result := entry.Result
	record := result.Current
	emittedVerdict := result.Verdict
	eventType := pipelineHistoryEventType(emittedVerdict)
	ev := slotEventFromRecord(at, entry.Key, state.Job, state.Domain, record, emittedVerdict, result.OriginalVerdict, eventType, result.Recovered)
	ev = slotEventWithRecoveryDisplay(ev, result.RecoveryLink, result.OriginalSlotStorage, result.ServiceReflection)
	return ev
}

func EvaluatePipelineJobHistory(query PipelineJobHistoryQuery, records []PipelineJobJudgment, now time.Time) PipelineJobHistoryDocument {
	now = now.UTC()
	doc := PipelineJobHistoryDocument{
		SchemaVersion: PipelineJobHistorySchemaVersion,
		GeneratedAt:   now.Format(time.RFC3339Nano),
		Domain:        query.Domain,
		From:          query.From.UTC().Format(time.RFC3339Nano),
		To:            query.To.UTC().Format(time.RFC3339Nano),
		ScheduleState: "active",
		Population:    pipelinePopulation(),
		Events:        []PipelineJobHistoryEvent{},
	}
	maxCutoff := query.To.UTC()
	if now.Before(maxCutoff) {
		maxCutoff = now
	}
	jobs := jobDefinitionsForDomain(query.Domain)
	activeJobs := 0
	pausedJobs := 0
	timedEvents := make([]pipelineTimedHistoryEvent, 0)
	summary := PipelineJobSlotSummary{}

	for _, job := range jobs {
		definition := pipelineScheduledJobDefinitions[job]
		if definition.paused {
			pausedJobs++
			continue
		}
		activeJobs++
		windowFrom := query.From.UTC()
		expectedFrom := windowFrom.Add(-pipelineJobMissingGrace)
		source := preparePipelineJobStateSource(records, job, definition, windowFrom, expectedFrom, maxCutoff)
		if maxCutoff.Before(windowFrom) {
			finalState := source.stateAt(maxCutoff)
			if !finalState.ScheduleInvalid {
				addSummaryCounts(&summary, finalState.Summary)
			}
			continue
		}
		candidates := map[int64]time.Time{}
		addCandidate := func(t time.Time) {
			t = t.UTC()
			if t.Before(windowFrom) || t.After(maxCutoff) {
				return
			}
			candidates[t.UnixNano()] = t
		}
		addCandidate(windowFrom)
		addCandidate(maxCutoff)
		if pipelineScheduleStartKnown(definition) {
			addCandidate(definition.historyKnownFrom())
		}
		for i := range source.Executions {
			for j := range source.Executions[i].Observations {
				addCandidate(source.Executions[i].Observations[j].ObservedAt)
			}
		}
		if expectedSlots, _, err := pipelineExpectedSlots(job, expectedFrom, maxCutoff); err == nil {
			for _, slotTime := range expectedSlots {
				addCandidate(slotTime.Add(pipelineJobMissingGrace))
			}
		}
		candidateTimes := make([]time.Time, 0, len(candidates))
		for _, t := range candidates {
			candidateTimes = append(candidateTimes, t)
		}
		sort.Slice(candidateTimes, func(i, j int) bool { return candidateTimes[i].Before(candidateTimes[j]) })

		prevState := source.stateAt(windowFrom.Add(-time.Nanosecond))
		prevSpecial := historyStateSpecial(prevState)
		for _, at := range candidateTimes {
			newState := source.stateAt(at)
			newSpecial := historyStateSpecial(newState)
			if newSpecial != prevSpecial {
				if event, ok := pipelineHistorySpecialEvent(at, newState, newSpecial); ok {
					timedEvents = append(timedEvents, pipelineTimedHistoryEvent{at: at, event: event})
				}
			}
			keys := make([]string, 0, len(newState.SlotByKey))
			for key := range newState.SlotByKey {
				keys = append(keys, key)
			}
			sort.Strings(keys)
			for _, key := range keys {
				entry := newState.SlotByKey[key]
				if entry.Classification.Reconfirmation {
					continue
				}
				oldEntry, existed := prevState.SlotByKey[key]
				if existed && pipelineSlotResultSignature(oldEntry.Result) == pipelineSlotResultSignature(entry.Result) {
					continue
				}
				event := pipelineHistorySlotEvent(at, newState, entry)
				timedEvents = append(timedEvents, pipelineTimedHistoryEvent{at: at, event: event})
			}
			prevState = newState
			prevSpecial = newSpecial
		}
		finalState := source.stateAt(maxCutoff)
		if !finalState.ScheduleInvalid {
			addSummaryCounts(&summary, finalState.Summary)
		}
	}
	if activeJobs == 0 && pausedJobs > 0 {
		doc.ScheduleState = "paused_by_policy"
	}
	sort.SliceStable(timedEvents, func(i, j int) bool {
		if !timedEvents[i].at.Equal(timedEvents[j].at) {
			return timedEvents[i].at.Before(timedEvents[j].at)
		}
		a, b := timedEvents[i].event, timedEvents[j].event
		if a.Slot != b.Slot {
			return a.Slot < b.Slot
		}
		if a.Job != b.Job {
			return a.Job < b.Job
		}
		if a.EventType != b.EventType {
			return a.EventType < b.EventType
		}
		if a.Verdict != b.Verdict {
			return a.Verdict < b.Verdict
		}
		return a.ObservedAt < b.ObservedAt
	})
	events := make([]PipelineJobHistoryEvent, 0, len(timedEvents))
	for i := range timedEvents {
		events = append(events, timedEvents[i].event)
	}
	limit := query.Limit
	if limit <= 0 || limit > maxPipelineHistoryEvents {
		limit = defaultPipelineHistoryEvents
	}
	if len(events) > limit {
		events = events[:limit]
		doc.Truncated = true
	}
	doc.SlotSummary = summary
	doc.Events = events
	return doc
}

func addSummaryCounts(target *PipelineJobSlotSummary, source PipelineJobSlotSummary) {
	target.Expected += source.Expected
	target.Healthy += source.Healthy
	target.Failed += source.Failed
	target.ZeroRows += source.ZeroRows
	target.Incomplete += source.Incomplete
	target.MissingRecord += source.MissingRecord
	target.Recovered += source.Recovered
	target.MissingExecutionFilled += source.MissingExecutionFilled
	target.Unknown += source.Unknown
}

func countSlotSummaryCurrent(summary *PipelineJobSlotSummary, verdict string) {
	switch verdict {
	case pipelineVerdictExecutionFailed, pipelineVerdictExecutionCancelled,
		pipelineVerdictExecutionSucceededStorageMissing, pipelineVerdictStorageMismatch:
		summary.Failed++
	case pipelineVerdictExecutionSucceededZeroRows:
		summary.ZeroRows++
	case pipelineVerdictExecutionSucceededIncompleteOutputs:
		summary.Incomplete++
	case pipelineVerdictRecordMissing, pipelineVerdictExecutionMissing:
		summary.MissingRecord++
	case pipelineVerdictMissingExecutionFilled:
		summary.MissingExecutionFilled++
	default:
		summary.Unknown++
	}
}
