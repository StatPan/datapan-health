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
		var jobRecords []PipelineJobJudgment
		for _, rec := range records {
			if rec.Job == job && !rec.ObservedAt.After(query.To) {
				jobRecords = append(jobRecords, rec)
			}
		}
		jobRecords = sortedJobRecords(jobRecords)
		latest := latestRecordForSlot(jobRecords)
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
		grouped := recordsByScheduledSlot(jobRecords)
		seen := map[string]bool{}
		var lastGoodAsOf *time.Time
		var lastGoodSlotDate time.Time
		var baseline *PipelineJobJudgment
		for i := range jobRecords {
			rec := &jobRecords[i]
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

		plans := make([]historySlotPlan, 0, len(expectedSlots))
		for _, slotTime := range expectedSlots {
			if slotTime.Before(query.From) && slotTime.Add(pipelineJobMissingGrace).Before(query.From) {
				continue
			}
			if activationStart != nil && slotTime.Before(*activationStart) {
				continue
			}
			key := pipelineExpectedSlotKey(definition, slotTime)
			seen[key] = true
			plans = append(plans, historySlotPlan{slotTime: slotTime, key: key, records: grouped[key]})
		}
		for key, slotRecords := range grouped {
			if seen[key] || len(slotRecords) == 0 {
				continue
			}
			lastRec := latestRecordForSlot(slotRecords)
			if lastRec == nil {
				continue
			}
			slotTime := lastRec.evaluationSlotTime(definition).UTC()
			if _, known := definition.scheduleAt(slotTime); !known {
				continue
			}
			observedInWindow := false
			for _, rec := range slotRecords {
				if !rec.ObservedAt.Before(query.From) && !rec.ObservedAt.After(query.To) && !rec.ObservedAt.After(now) {
					observedInWindow = true
					break
				}
			}
			if !observedInWindow && (slotTime.Before(query.From) || slotTime.After(query.To)) {
				continue
			}
			if activationStart != nil && slotTime.Before(*activationStart) {
				continue
			}
			plans = append(plans, historySlotPlan{slotTime: slotTime, key: key, records: slotRecords})
		}
		sort.SliceStable(plans, func(i, j int) bool { return plans[i].slotTime.Before(plans[j].slotTime) })

		for _, plan := range plans {
			deadline := plan.slotTime.Add(pipelineJobMissingGrace)
			slotRecords := plan.records
			originalFaultVerdict := ""
			countedOriginalFault := false
			lastEmittedKey := ""

			if len(slotRecords) == 0 {
				if deadline.After(query.To) || deadline.After(now) || plan.slotTime.After(query.To) {
					continue
				}
				summary.Expected++
				summary.MissingRecord++
				countedOriginalFault = true
				if !deadline.Before(query.From) && !deadline.After(query.To) {
					events = append(events, slotEventFromRecord(deadline, plan.key, job, definition.domain, nil, pipelineVerdictRecordMissing, pipelineVerdictRecordMissing, "slot_missing_record", false))
				}
				continue
			}

			// Seed original fault state from any actual fault observed before the
			// query window so an unlinked or recovered success inside the window
			// preserves the earlier failure state.
			for i := range slotRecords {
				rec := &slotRecords[i]
				if !rec.ObservedAt.Before(query.From) {
					continue
				}
				baseVerdict, _, _, _ := pipelineVerdictFromExecution(rec, lastGoodAsOf, lastGoodSlotDate, definition, now)
				if isHistoricalFaultVerdict(baseVerdict) {
					originalFaultVerdict = baseVerdict
					lastEmittedKey = pipelineHistoryEventType(baseVerdict) + "|" + baseVerdict
				}
			}

			// A record arriving after the missing deadline still leaves the
			// original expected interval missing until that later recovery.
			hadRecordByDeadline := false
			for _, rec := range slotRecords {
				if !rec.ObservedAt.After(deadline) && !rec.ObservedAt.After(query.To) && !rec.ObservedAt.After(now) {
					hadRecordByDeadline = true
				}
			}
			if !hadRecordByDeadline && !deadline.After(query.To) && !deadline.After(now) && !plan.slotTime.After(query.To) {
				if originalFaultVerdict == "" {
					originalFaultVerdict = pipelineVerdictRecordMissing
				}
				summary.MissingRecord++
				countedOriginalFault = true
				if !deadline.Before(query.From) && !deadline.After(query.To) {
					events = append(events, slotEventFromRecord(deadline, plan.key, job, definition.domain, nil, pipelineVerdictRecordMissing, originalFaultVerdict, "slot_missing_record", false))
					lastEmittedKey = "slot_missing_record|" + pipelineVerdictRecordMissing
				}
			}

			for i := range slotRecords {
				rec := slotRecords[i]
				if rec.ObservedAt.Before(query.From) || rec.ObservedAt.After(query.To) || rec.ObservedAt.After(now) {
					continue
				}
				verdict, _, _, _ := pipelineVerdictFromExecution(&rec, lastGoodAsOf, lastGoodSlotDate, definition, now)
				assessment := assessRecoveryRecord(&rec, slotRecords, plan.key, lastGoodAsOf, lastGoodSlotDate, definition, now, coverageLower, verdict)
				emittedVerdict := verdict
				recovered := false
				eventType := pipelineHistoryEventType(verdict)
				recoveryLink := "none"
				storageState := "not_applicable"
				serviceState := "not_applicable"
				if rec.Recovery != nil {
					recoveryLink = assessment.LinkState
					storageState = assessment.StorageState
					serviceState = "unknown"
					switch assessment.Outcome {
					case pipelineVerdictRecovered, pipelineVerdictMissingExecutionFilled:
						if originalFaultVerdict == "" {
							originalFaultVerdict = pipelineVerdictRecordMissing
						}
						emittedVerdict = assessment.Outcome
						recovered = assessment.Outcome == pipelineVerdictRecovered
						eventType = pipelineHistoryEventType(assessment.Outcome)
					default:
						if isHistoricalFaultVerdict(verdict) && originalFaultVerdict == "" {
							originalFaultVerdict = verdict
						}
						emittedVerdict = assessment.Outcome
						eventType = "slot_unknown"
					}
				} else if verdict == pipelineVerdictHealthy {
					if (originalFaultVerdict == "" || originalFaultVerdict == pipelineVerdictRecordMissing) && isImplicitMissingExecutionFill(&rec, slotRecords, plan.key, plan.slotTime, coverageLower, verdict) {
						if originalFaultVerdict == "" {
							originalFaultVerdict = pipelineVerdictRecordMissing
						}
						emittedVerdict = pipelineVerdictMissingExecutionFilled
						eventType = "slot_missing_execution_filled"
						recoveryLink = "none"
						storageState = "confirmed"
						serviceState = "unknown"
					} else if originalFaultVerdict != "" {
						emittedVerdict = pipelineVerdictRecoveryLinkMissing
						eventType = "slot_unknown"
						recoveryLink = "missing"
						storageState = "unverified"
						serviceState = "unknown"
					} else {
						lastEmittedKey = eventType + "|" + emittedVerdict
						continue
					}
				} else if isHistoricalFaultVerdict(verdict) && originalFaultVerdict == "" {
					originalFaultVerdict = verdict
				}
				key := eventType + "|" + emittedVerdict
				if key == lastEmittedKey {
					continue
				}
				original := originalFaultVerdict
				if original == "" {
					if rec.Recovery != nil {
						for j := range slotRecords {
							other := slotRecords[j]
							if other.JudgmentID == rec.JudgmentID && other.ObservedAt.Equal(rec.ObservedAt) {
								continue
							}
							if recordPrecedes(&other, &rec) {
								otherVerdict, _, _, _ := pipelineVerdictFromExecution(&other, lastGoodAsOf, lastGoodSlotDate, definition, now)
								if otherVerdict == pipelineVerdictHealthy {
									original = pipelineVerdictHealthy
									break
								}
							}
						}
					}
					if original == "" {
						original = emittedVerdict
					}
				}
				ev := slotEventFromRecord(rec.ObservedAt, plan.key, job, definition.domain, &rec, emittedVerdict, original, eventType, recovered)
				ev = slotEventWithRecoveryDisplay(ev, recoveryLink, storageState, serviceState)
				events = append(events, ev)
				lastEmittedKey = key
			}

			summary.Expected++
			latestSlot := latestRecordForSlot(slotRecords)
			if latestSlot == nil {
				summary.Unknown++
				continue
			}
			latestRaw, _, _, _ := pipelineVerdictFromExecution(latestSlot, lastGoodAsOf, lastGoodSlotDate, definition, now)
			latestAssessment := assessRecoveryRecord(latestSlot, slotRecords, plan.key, lastGoodAsOf, lastGoodSlotDate, definition, now, coverageLower, latestRaw)
			updateBaseline := recordHasCompleteVerifiedStorage(latestSlot, definition) && latestSlot.Data.AsOf != nil
			if latestAssessment.Claim {
				switch latestAssessment.Outcome {
				case pipelineVerdictRecovered:
					if originalFaultVerdict == "" {
						originalFaultVerdict = pipelineVerdictRecordMissing
					}
					if !countedOriginalFault && originalFaultVerdict != pipelineVerdictRecordMissing {
						countSlotSummaryCurrent(&summary, originalFaultVerdict)
					}
					summary.Recovered++
				case pipelineVerdictMissingExecutionFilled:
					if originalFaultVerdict == "" {
						originalFaultVerdict = pipelineVerdictRecordMissing
					}
					if !countedOriginalFault && originalFaultVerdict != pipelineVerdictRecordMissing {
						countSlotSummaryCurrent(&summary, originalFaultVerdict)
					}
					summary.MissingExecutionFilled++
				default:
					summary.Unknown++
					updateBaseline = false
				}
			} else if latestRaw == pipelineVerdictHealthy {
				if (originalFaultVerdict == "" || originalFaultVerdict == pipelineVerdictRecordMissing) && isImplicitMissingExecutionFill(latestSlot, slotRecords, plan.key, plan.slotTime, coverageLower, latestRaw) {
					if !countedOriginalFault && originalFaultVerdict == pipelineVerdictRecordMissing {
						countSlotSummaryCurrent(&summary, originalFaultVerdict)
					}
					summary.MissingExecutionFilled++
				} else if originalFaultVerdict != "" {
					summary.Unknown++
					updateBaseline = false
				} else {
					summary.Healthy++
				}
			} else {
				countSlotSummaryCurrent(&summary, latestRaw)
			}
			if updateBaseline {
				asOf := latestSlot.Data.AsOf.UTC()
				if lastGoodAsOf == nil || asOf.After(*lastGoodAsOf) {
					copyAsOf := asOf
					lastGoodAsOf = &copyAsOf
				}
				lastGoodSlotDate = latestSlot.evaluationSlotTime(definition).UTC()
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
