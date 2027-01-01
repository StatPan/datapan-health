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
		ObservedAt:          eventTime.UTC().Format(time.RFC3339),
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

type historySlotPlan struct {
	slotTime time.Time
	key      string
	records  []PipelineJobJudgment
}

type pipelineHistoryPlan struct {
	slotTime   time.Time
	key        string
	executions []pipelineJobExecution
}

type pipelineTimedHistoryEvent struct {
	at    time.Time
	event PipelineJobHistoryEvent
}

func EvaluatePipelineJobHistory(query PipelineJobHistoryQuery, records []PipelineJobJudgment, now time.Time) PipelineJobHistoryDocument {
	now = now.UTC()
	coverageLower := pipelineLoadedCoverageLower(query.From)
	doc := PipelineJobHistoryDocument{
		SchemaVersion: PipelineJobHistorySchemaVersion,
		GeneratedAt:   now.Format(time.RFC3339),
		Domain:        query.Domain,
		From:          query.From.UTC().Format(time.RFC3339),
		To:            query.To.UTC().Format(time.RFC3339),
		ScheduleState: "active",
		Population:    pipelinePopulation(),
		Events:        []PipelineJobHistoryEvent{},
	}
	jobs := jobDefinitionsForDomain(query.Domain)
	activeJobs := 0
	pausedJobs := 0
	events := make([]PipelineJobHistoryEvent, 0)
	summary := PipelineJobSlotSummary{}

	for _, job := range jobs {
		definition := pipelineScheduledJobDefinitions[job]
		if definition.paused {
			pausedJobs++
			continue
		}
		activeJobs++
		executions := normalizePipelineJobExecutions(records, job, query.From, query.To, now)
		latestExec := latestPipelineJobExecution(executions)
		var latest *PipelineJobJudgment
		if latestExec != nil {
			copyCurrent := latestExec.Current
			latest = &copyCurrent
		}
		if latest != nil && latest.Schedule.Lifecycle == pipelineLifecycleRegisteredPaused {
			if !latest.ObservedAt.Before(query.From) && !latest.ObservedAt.After(query.To) {
				events = append(events, slotEventFromRecord(latest.ObservedAt, latest.Slot, job, definition.domain, latest, pipelineVerdictPendingActivation, pipelineVerdictPendingActivation, "pending_activation", false))
			}
			continue
		}
		var activationStart *time.Time
		if latest != nil && latest.Schedule.Lifecycle == pipelineLifecycleActivated && latest.Schedule.ActivatedAt != nil {
			copyTime := latest.Schedule.ActivatedAt.UTC()
			activationStart = &copyTime
		}
		_, unknownCoverage, err := pipelineExpectedSlots(job, query.From, query.To)
		if err != nil {
			continue
		}
		expectedFrom := query.From.Add(-pipelineJobMissingGrace)
		if expectedFrom.Before(query.From) && expectedFrom.After(query.To) {
			expectedFrom = query.From
		}
		expectedSlots, _, err := pipelineExpectedSlots(job, expectedFrom, query.To)
		if err != nil {
			continue
		}
		if unknownCoverage {
			unknownAt := query.From.UTC()
			summary.Unknown++
			events = append(events, slotEventFromRecord(unknownAt, pipelineJobSlotTimeKey(unknownAt), job, definition.domain, nil, pipelineVerdictScheduleHistoryUnknown, pipelineVerdictScheduleHistoryUnknown, "slot_unknown", false))
		}
		grouped := groupPipelineJobExecutionsBySlot(executions)
		seen := map[string]bool{}

		var lastGoodAsOf *time.Time
		var lastGoodSlotDate time.Time
		var baseline *PipelineJobJudgment
		for i := range executions {
			rec := &executions[i].Current
			if rec.evaluationSlotTime(definition).Before(query.From) && recordHasCompleteVerifiedStorage(rec, definition) && rec.Data.AsOf != nil {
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

		plans := make([]pipelineHistoryPlan, 0, len(expectedSlots))
		for _, slotTime := range expectedSlots {
			if slotTime.Before(query.From) && slotTime.Add(pipelineJobMissingGrace).Before(query.From) {
				continue
			}
			if activationStart != nil && slotTime.Before(*activationStart) {
				continue
			}
			key := pipelineExpectedSlotKey(definition, slotTime)
			seen[key] = true
			plans = append(plans, pipelineHistoryPlan{slotTime: slotTime, key: key, executions: grouped[key]})
		}
		for _, key := range sortedPipelineSlotKeys(grouped) {
			if seen[key] {
				continue
			}
			slotExecutions := grouped[key]
			if len(slotExecutions) == 0 {
				continue
			}
			slotTime := slotExecutions[len(slotExecutions)-1].Current.evaluationSlotTime(definition).UTC()
			if _, known := definition.scheduleAt(slotTime); !known {
				continue
			}
			observedInWindow := false
			for i := range slotExecutions {
				for j := range slotExecutions[i].Observations {
					obs := slotExecutions[i].Observations[j]
					if !obs.ObservedAt.Before(query.From) && !obs.ObservedAt.After(query.To) && !obs.ObservedAt.After(now) {
						observedInWindow = true
						break
					}
				}
				if observedInWindow {
					break
				}
			}
			if !observedInWindow && (slotTime.Before(query.From) || slotTime.After(query.To)) {
				continue
			}
			if activationStart != nil && slotTime.Before(*activationStart) {
				continue
			}
			plans = append(plans, pipelineHistoryPlan{slotTime: slotTime, key: key, executions: slotExecutions})
		}
		sort.SliceStable(plans, func(i, j int) bool {
			if !plans[i].slotTime.Equal(plans[j].slotTime) {
				return plans[i].slotTime.Before(plans[j].slotTime)
			}
			return plans[i].key < plans[j].key
		})

		for _, plan := range plans {
			deadline := plan.slotTime.Add(pipelineJobMissingGrace)
			slotExecutions := plan.executions
			if len(slotExecutions) == 0 {
				if deadline.After(query.To) || deadline.After(now) || plan.slotTime.After(query.To) {
					continue
				}
				summary.Expected++
				summary.MissingRecord++
				if !deadline.Before(query.From) && !deadline.After(query.To) {
					events = append(events, slotEventFromRecord(deadline, plan.key, job, definition.domain, nil, pipelineVerdictRecordMissing, pipelineVerdictRecordMissing, "slot_missing_record", false))
				}
				continue
			}

			var prevAsOf *time.Time
			if lastGoodAsOf != nil {
				copyValue := *lastGoodAsOf
				prevAsOf = &copyValue
			}
			latestIdx := len(slotExecutions) - 1
			classification := classifyPipelineSlotExecutions(plan.key, plan.slotTime, slotExecutions, latestIdx, prevAsOf, lastGoodSlotDate, definition, now, coverageLower)

			missingByDeadline := classification.MissingByDeadline && !deadline.After(query.To) && !plan.slotTime.After(query.To)
			countedMissing := false
			slotEvents := make([]pipelineTimedHistoryEvent, 0)
			if missingByDeadline {
				summary.MissingRecord++
				countedMissing = true
				if !deadline.Before(query.From) && !deadline.After(query.To) {
					original := pipelineVerdictRecordMissing
					if classification.HadEarlierFault {
						original = classification.EarlierFaultVerdict
					}
					ev := slotEventFromRecord(deadline, plan.key, job, definition.domain, nil, pipelineVerdictRecordMissing, original, "slot_missing_record", false)
					slotEvents = append(slotEvents, pipelineTimedHistoryEvent{at: deadline, event: ev})
				}
			}

			for idx := range slotExecutions {
				execution := &slotExecutions[idx]
				executionClassification := classification
				if idx != latestIdx {
					executionClassification = classifyPipelineSlotExecutions(plan.key, plan.slotTime, slotExecutions, idx, prevAsOf, lastGoodSlotDate, definition, now, coverageLower)
				}
				seenExecutionEvents := map[string]bool{}
				for j := range execution.Observations {
					obs := execution.Observations[j]
					if obs.ObservedAt.Before(query.From) || obs.ObservedAt.After(query.To) || obs.ObservedAt.After(now) {
						continue
					}
					var emittedVerdict, originalVerdict, eventType string
					recovered := false
					displayLink, displayStorage, displayService := "none", "not_applicable", "not_applicable"
					if obs.Execution.Outcome == execution.Current.Execution.Outcome {
						emittedVerdict = executionClassification.Result.Verdict
						originalVerdict = executionClassification.Result.OriginalVerdict
						recovered = executionClassification.Result.Recovered
						eventType = pipelineHistoryEventType(emittedVerdict)
						displayLink = executionClassification.Result.RecoveryLink
						displayStorage = executionClassification.Result.OriginalSlotStorage
						displayService = executionClassification.Result.ServiceReflection
					} else {
						rawVerdict, _, _, _ := pipelineVerdictFromExecution(&obs, prevAsOf, lastGoodSlotDate, definition, now)
						emittedVerdict = rawVerdict
						originalVerdict = rawVerdict
						eventType = pipelineHistoryEventType(rawVerdict)
					}
					executionEventKey := eventType + "|" + emittedVerdict
					if seenExecutionEvents[executionEventKey] {
						continue
					}
					seenExecutionEvents[executionEventKey] = true
					ev := slotEventFromRecord(obs.ObservedAt, plan.key, job, definition.domain, &obs, emittedVerdict, originalVerdict, eventType, recovered)
					ev = slotEventWithRecoveryDisplay(ev, displayLink, displayStorage, displayService)
					slotEvents = append(slotEvents, pipelineTimedHistoryEvent{at: obs.ObservedAt, event: ev})
				}
			}
			sort.SliceStable(slotEvents, func(i, j int) bool {
				if !slotEvents[i].at.Equal(slotEvents[j].at) {
					return slotEvents[i].at.Before(slotEvents[j].at)
				}
				if slotEvents[i].event.EventType != slotEvents[j].event.EventType {
					return slotEvents[i].event.EventType < slotEvents[j].event.EventType
				}
				return slotEvents[i].event.Verdict < slotEvents[j].event.Verdict
			})
			lastEmittedKey := ""
			for _, timed := range slotEvents {
				key := timed.event.EventType + "|" + timed.event.Verdict
				if key == lastEmittedKey {
					continue
				}
				events = append(events, timed.event)
				lastEmittedKey = key
			}

			summary.Expected++
			updateBaseline := true
			if classification.Claim {
				switch classification.Assessment.Outcome {
				case pipelineVerdictRecovered:
					if !countedMissing && classification.Result.OriginalVerdict != "" && classification.Result.OriginalVerdict != pipelineVerdictRecordMissing {
						countSlotSummaryCurrent(&summary, classification.Result.OriginalVerdict)
					}
					summary.Recovered++
				case pipelineVerdictMissingExecutionFilled:
					if !countedMissing && classification.Result.OriginalVerdict != "" && classification.Result.OriginalVerdict != pipelineVerdictRecordMissing {
						countSlotSummaryCurrent(&summary, classification.Result.OriginalVerdict)
					}
					summary.MissingExecutionFilled++
				default:
					summary.Unknown++
					updateBaseline = false
				}
			} else if classification.Result.Verdict == pipelineVerdictHealthy {
				summary.Healthy++
			} else {
				countSlotSummaryCurrent(&summary, classification.Result.Verdict)
			}
			latestRecord := &slotExecutions[latestIdx].Current
			updateBaseline = updateBaseline && recordHasCompleteVerifiedStorage(latestRecord, definition) && latestRecord.Data.AsOf != nil
			if classification.Result.Verdict == pipelineVerdictRecoveryLinkMissing {
				updateBaseline = false
			}
			if classification.Claim {
				updateBaseline = updateBaseline && (classification.Assessment.Outcome == pipelineVerdictRecovered || classification.Assessment.Outcome == pipelineVerdictMissingExecutionFilled)
			}
			if updateBaseline {
				asOf := latestRecord.Data.AsOf.UTC()
				if lastGoodAsOf == nil || asOf.After(*lastGoodAsOf) {
					copyAsOf := asOf
					lastGoodAsOf = &copyAsOf
				}
				lastGoodSlotDate = latestRecord.evaluationSlotTime(definition).UTC()
			}
		}
	}
	if activeJobs == 0 && pausedJobs > 0 {
		doc.ScheduleState = "paused_by_policy"
	}
	sort.SliceStable(events, func(i, j int) bool {
		if events[i].ObservedAt != events[j].ObservedAt {
			return events[i].ObservedAt < events[j].ObservedAt
		}
		if events[i].Slot != events[j].Slot {
			return events[i].Slot < events[j].Slot
		}
		if events[i].Job != events[j].Job {
			return events[i].Job < events[j].Job
		}
		return events[i].EventType < events[j].EventType
	})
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
