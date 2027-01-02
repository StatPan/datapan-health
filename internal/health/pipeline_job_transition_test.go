package health

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func transitionTime(t *testing.T, raw string) time.Time {
	t.Helper()
	parsed, err := time.Parse(time.RFC3339, raw)
	if err != nil {
		t.Fatalf("parse time %s: %v", raw, err)
	}
	return parsed.UTC()
}

func transitionFreshnessRecord(t *testing.T, date string) PipelineJobJudgment {
	t.Helper()
	slot := transitionTime(t, date+"T08:30:00Z")
	observed := transitionTime(t, date+"T08:50:00Z")
	return baselineFixtureRecord(t, "fred_macro_collection", "macro", "30 8 * * *", "UTC",
		"transition-fresh-"+date, "transition-fresh-run-"+date, slot, observed, "success", date, "")
}

func transitionDomain(t *testing.T, doc PipelineFreshnessStatusDocument, domain string) PipelineDomainStatus {
	t.Helper()
	for _, d := range doc.Domains {
		if d.Domain == domain {
			return d
		}
	}
	t.Fatalf("domain %s missing from status", domain)
	return PipelineDomainStatus{}
}

func transitionAlertLine(payload PipelineWebhookAlertPayload, domain string) string {
	for _, line := range payload.Alerts {
		if strings.Contains(line, " "+domain+": ") {
			return line
		}
	}
	return ""
}

func transitionGatus(t *testing.T, status PipelineFreshnessStatusDocument, domain string) Summary {
	t.Helper()
	pusher := &recordingPipelinePusher{}
	if err := PushPipelineAlertsToGatus(t.Context(), pusher, status); err != nil {
		t.Fatalf("PushPipelineAlertsToGatus: %v", err)
	}
	for _, summary := range pusher.summaries {
		if summary.EndpointKey == "pipeline_"+domain {
			return summary
		}
	}
	t.Fatalf("missing Gatus summary for %s", domain)
	return Summary{}
}

func transitionHistoryEvent(t *testing.T, history PipelineJobHistoryDocument, predicate func(PipelineJobHistoryEvent) bool) PipelineJobHistoryEvent {
	t.Helper()
	for _, event := range history.Events {
		if predicate(event) {
			return event
		}
	}
	t.Fatalf("history event not found in %+v", history.Events)
	return PipelineJobHistoryEvent{}
}

func transitionWeatherRecord(t *testing.T, scheduled time.Time, asOf, id string) PipelineJobJudgment {
	t.Helper()
	scheduled = scheduled.UTC()
	cycle := scheduled.Add(-(8*time.Hour + 30*time.Minute)).UTC().Truncate(6 * time.Hour)
	observed := scheduled.Add(20 * time.Minute)
	runID := "transition-weather-run-" + id
	var asOfValue any
	if asOf != "" {
		asOfValue = asOf
	}
	return parseSynthetic(t, map[string]any{
		"judgment_id":     "transition-weather-" + id,
		"job":             "weather_ecmwf_forecast_collection",
		"flow_name":       "datapan-job-weather_ecmwf_forecast_collection",
		"deployment_name": "weather_ecmwf_forecast_collection",
		"domain":          "weather",
		"slot":            cycle.Format("20060102T1504Z"),
		"observed_at":     observed.Format(time.RFC3339),
		"execution": map[string]any{
			"flow_run_id": runID, "state_name": "Completed", "state_type": "COMPLETED", "outcome": "success",
			"scheduled_for": scheduled.Format(time.RFC3339), "started_at": scheduled.Format(time.RFC3339),
			"ended_at": scheduled.Add(5 * time.Minute).Format(time.RFC3339), "auto_scheduled": true,
		},
		"storage": map[string]any{
			"status": "verified", "receipt_kind": "publish", "receipt_sha256": strings.Repeat("c", 64),
			"stored_at": observed.Add(-time.Minute).Format(time.RFC3339), "rows": int64(900),
			"location_class": "hf_bucket", "expected_outputs": int64(3), "complete_outputs": int64(3), "zero_row_outputs": int64(0),
		},
		"data": map[string]any{
			"as_of": asOfValue, "as_of_basis": "synthetic_unit", "row_count": int64(900),
			"reference_times": []string{cycle.Format(time.RFC3339)},
		},
		"schedule": map[string]any{
			"cron": "30 2,8,14,20 * * *", "timezone": "UTC", "approved_state": "active",
			"deployment_paused": false, "schedule_active": true, "lifecycle": "activated",
			"activated_at": "2026-12-23T07:21:00Z",
		},
		"validity": map[string]any{
			"freshness_valid_until": observed.Add(36 * time.Hour).Format(time.RFC3339),
			"grace_seconds":         int64(7200), "next_scheduled_at": scheduled.Add(6 * time.Hour).Format(time.RFC3339),
		},
	})
}

func TestTransitionStartSeparatesPreStartUnknownFromPostStartJudgment(t *testing.T) {
	start := transitionTime(t, "2026-12-23T07:21:00Z")

	t.Run("just_after_transition_before_first_slot", func(t *testing.T) {
		now := transitionTime(t, "2026-12-23T09:00:00Z")
		records := []PipelineJobJudgment{transitionFreshnessRecord(t, "2026-12-23")}
		doc := EvaluatePipelineJobFreshness(records, nil, now)
		validateStatusDocument(t, doc)
		assembly := transitionDomain(t, doc, "assembly")
		if assembly.State != PipelineStateAwaitingFirstExecution || assembly.Severity != PipelineSeverityUnknown || assembly.Reason != "awaiting_first_execution" {
			t.Fatalf("assembly should wait for first execution: %+v", assembly)
		}
		if assembly.ObservationStartedAt == nil || *assembly.ObservationStartedAt != start.Format(time.RFC3339) {
			t.Fatalf("assembly observation start=%v want %s", assembly.ObservationStartedAt, start.Format(time.RFC3339))
		}
		if !assembly.PreStartHistoryUnknown || !assembly.ObservationPeriodShort {
			t.Fatalf("assembly notes pre_start=%t short=%t want true/true", assembly.PreStartHistoryUnknown, assembly.ObservationPeriodShort)
		}
		if doc.GatePassed || doc.ReceiptState != PipelineReceiptStateFresh {
			t.Fatalf("gate/receipt unexpected: passed=%t receipt=%s", doc.GatePassed, doc.ReceiptState)
		}
		gate := EvaluatePipelineReleaseGate(doc, []string{"assembly"})
		if gate.GatePassed || gate.DataAxis.Reasons["assembly"] != "awaiting_first_execution:awaiting_first_execution" {
			t.Fatalf("gate=%+v", gate)
		}
		history := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "assembly", From: now.Add(-pipelineJobStatusLookback), To: now, Limit: 100}, records, now)
		validateHistoryDocument(t, history)
		preStart := transitionHistoryEvent(t, history, func(e PipelineJobHistoryEvent) bool {
			return e.Verdict == pipelineVerdictScheduleHistoryUnknown
		})
		if preStart.ObservedAt != now.Add(-pipelineJobStatusLookback).Format(time.RFC3339Nano) {
			t.Fatalf("pre-start marker observed_at=%s want window start", preStart.ObservedAt)
		}
		waiting := transitionHistoryEvent(t, history, func(e PipelineJobHistoryEvent) bool {
			return e.Verdict == pipelineVerdictAwaitingFirstExecution
		})
		if waiting.EventType != "awaiting_first_execution" || waiting.Slot != pipelineJobSlotTimeKey(now.Add(-pipelineJobStatusLookback)) {
			t.Fatalf("awaiting event=%+v", waiting)
		}
		payload, ok := BuildPipelineWebhookAlert(doc)
		if !ok {
			t.Fatal("expected webhook alert for awaiting domain")
		}
		line := transitionAlertLine(payload, "assembly")
		wantLine := "[UNKNOWN] assembly: awaiting_first_execution (awaiting_first_execution; notes=pre_start_history_unknown,observation_period_short)"
		if line != wantLine {
			t.Fatalf("webhook line=%q want %q", line, wantLine)
		}
		gatus := transitionGatus(t, doc, "assembly")
		if gatus.Success || gatus.ErrorClass != "awaiting_first_execution:awaiting_first_execution; notes=pre_start_history_unknown,observation_period_short" {
			t.Fatalf("gatus=%+v", gatus)
		}
	})

	t.Run("before_first_slot_later", func(t *testing.T) {
		now := transitionTime(t, "2026-12-27T15:00:00Z")
		records := []PipelineJobJudgment{transitionFreshnessRecord(t, "2026-12-27")}
		doc := EvaluatePipelineJobFreshness(records, nil, now)
		validateStatusDocument(t, doc)
		assembly := transitionDomain(t, doc, "assembly")
		if assembly.State != PipelineStateAwaitingFirstExecution || assembly.Reason != "awaiting_first_execution" {
			t.Fatalf("assembly still awaits first slot: %+v", assembly)
		}
		if !assembly.PreStartHistoryUnknown || !assembly.ObservationPeriodShort {
			t.Fatalf("assembly notes pre_start=%t short=%t want true/true", assembly.PreStartHistoryUnknown, assembly.ObservationPeriodShort)
		}
	})

	t.Run("first_run_failure_is_not_masked", func(t *testing.T) {
		now := transitionTime(t, "2026-12-27T17:00:00Z")
		slot := transitionTime(t, "2026-12-27T16:00:00Z")
		failure := baselineFixtureRecord(t, "peti_disclosure", "assembly", "0 16 * * 0", "UTC",
			"transition-assembly-fail", "transition-assembly-fail-run", slot, transitionTime(t, "2026-12-27T16:10:00Z"), "failed", "", "")
		records := []PipelineJobJudgment{failure}
		doc := EvaluatePipelineJobFreshness(records, nil, now)
		validateStatusDocument(t, doc)
		assembly := transitionDomain(t, doc, "assembly")
		if assembly.State != PipelineStateProjectionStalled || assembly.Severity != PipelineSeverityCritical || assembly.Reason != "execution_failed" {
			t.Fatalf("assembly failure hidden: %+v", assembly)
		}
		if !assembly.PreStartHistoryUnknown || !assembly.ObservationPeriodShort {
			t.Fatalf("assembly notes pre_start=%t short=%t want true/true", assembly.PreStartHistoryUnknown, assembly.ObservationPeriodShort)
		}
		ev := evaluateActiveJob("peti_disclosure", pipelineScheduledJobDefinitions["peti_disclosure"], records, now.Add(-pipelineJobStatusLookback), now, now)
		target := baselineTestSlotResult(t, ev, "20261227T1600Z")
		if target.Verdict != pipelineVerdictExecutionFailed || target.State != PipelineStateProjectionStalled || target.Reason != "execution_failed" {
			t.Fatalf("current slot=%+v", target)
		}
		history := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "assembly", From: now.Add(-pipelineJobStatusLookback), To: now, Limit: 100}, records, now)
		validateHistoryDocument(t, history)
		transitionHistoryEvent(t, history, func(e PipelineJobHistoryEvent) bool {
			return e.Verdict == pipelineVerdictScheduleHistoryUnknown
		})
		finalSlot := transitionHistoryEvent(t, history, func(e PipelineJobHistoryEvent) bool {
			return e.Slot == "20261227T1600Z" && e.Verdict == pipelineVerdictExecutionFailed
		})
		if finalSlot.EventType != "slot_execution_failed" || finalSlot.OriginalVerdict != pipelineVerdictExecutionFailed {
			t.Fatalf("history failure event=%+v", finalSlot)
		}
		payload, ok := BuildPipelineWebhookAlert(doc)
		if !ok {
			t.Fatal("expected failure webhook")
		}
		line := transitionAlertLine(payload, "assembly")
		wantLine := "[CRITICAL] assembly: projection_stalled (execution_failed; notes=pre_start_history_unknown,observation_period_short)"
		if line != wantLine {
			t.Fatalf("webhook line=%q want %q", line, wantLine)
		}
		gatus := transitionGatus(t, doc, "assembly")
		if gatus.Success || gatus.ErrorClass != "projection_stalled:execution_failed; notes=pre_start_history_unknown,observation_period_short" {
			t.Fatalf("gatus=%+v", gatus)
		}
		gate := EvaluatePipelineReleaseGate(doc, []string{"assembly"})
		if gate.GatePassed || gate.DataAxis.Reasons["assembly"] != "projection_stalled:execution_failed" {
			t.Fatalf("gate=%+v", gate)
		}
	})

	t.Run("post_start_stall_is_not_masked", func(t *testing.T) {
		now := transitionTime(t, "2026-12-25T12:00:00Z")
		firstSlot := transitionTime(t, "2026-12-23T19:20:00Z")
		secondSlot := transitionTime(t, "2026-12-24T19:20:00Z")
		first := baselineFixtureRecord(t, "camping_gocamping_raw_collection", "camping", "20 4 * * *", "Asia/Seoul",
			"transition-camping-stall-base", "transition-camping-stall-base-run", firstSlot, transitionTime(t, "2026-12-23T19:30:00Z"), "success", "2026-12-23", "")
		second := baselineFixtureRecord(t, "camping_gocamping_raw_collection", "camping", "20 4 * * *", "Asia/Seoul",
			"transition-camping-stall-target", "transition-camping-stall-target-run", secondSlot, transitionTime(t, "2026-12-24T19:30:00Z"), "success", "2026-12-23", "")
		records := []PipelineJobJudgment{first, second}
		doc := EvaluatePipelineJobFreshness(records, nil, now)
		validateStatusDocument(t, doc)
		camping := transitionDomain(t, doc, "camping")
		if camping.State != PipelineStateDataDateStalled || camping.Severity != PipelineSeverityCritical || camping.Reason != "data_date_stalled" {
			t.Fatalf("camping stall hidden: %+v", camping)
		}
		if !camping.PreStartHistoryUnknown || !camping.ObservationPeriodShort {
			t.Fatalf("camping notes pre_start=%t short=%t want true/true", camping.PreStartHistoryUnknown, camping.ObservationPeriodShort)
		}
		ev := evaluateActiveJob("camping_gocamping_raw_collection", pipelineScheduledJobDefinitions["camping_gocamping_raw_collection"], records, now.Add(-pipelineJobStatusLookback), now, now)
		target := baselineTestSlotResult(t, ev, "20261224T1920Z")
		if target.Verdict != pipelineVerdictDataDateStalled || target.State != PipelineStateDataDateStalled || target.Reason != "data_date_stalled" {
			t.Fatalf("current slot=%+v", target)
		}
		history := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "camping", From: now.Add(-pipelineJobStatusLookback), To: now, Limit: 100}, records, now)
		validateHistoryDocument(t, history)
		stallEvent := transitionHistoryEvent(t, history, func(e PipelineJobHistoryEvent) bool {
			return e.Slot == "20261224T1920Z" && e.Verdict == pipelineVerdictDataDateStalled
		})
		if stallEvent.EventType != "slot_data_date_stalled" || stallEvent.OriginalVerdict != pipelineVerdictDataDateStalled {
			t.Fatalf("history stall event=%+v", stallEvent)
		}
		payload, ok := BuildPipelineWebhookAlert(doc)
		if !ok {
			t.Fatal("expected stall webhook")
		}
		line := transitionAlertLine(payload, "camping")
		wantLine := "[CRITICAL] camping: data_date_stalled (data_date_stalled, data_date=2026-12-23; notes=pre_start_history_unknown,observation_period_short)"
		if line != wantLine {
			t.Fatalf("webhook line=%q want %q", line, wantLine)
		}
		gatus := transitionGatus(t, doc, "camping")
		if gatus.Success || gatus.ErrorClass != "data_date_stalled:data_date_stalled; notes=pre_start_history_unknown,observation_period_short" {
			t.Fatalf("gatus=%+v", gatus)
		}
		gate := EvaluatePipelineReleaseGate(doc, []string{"camping"})
		if gate.GatePassed || gate.DataAxis.Reasons["camping"] != "data_date_stalled:data_date_stalled" {
			t.Fatalf("gate=%+v", gate)
		}
	})

	t.Run("post_start_missing_is_not_masked", func(t *testing.T) {
		now := transitionTime(t, "2026-12-27T18:00:00Z")
		records := []PipelineJobJudgment{transitionFreshnessRecord(t, "2026-12-27")}
		doc := EvaluatePipelineJobFreshness(records, nil, now)
		validateStatusDocument(t, doc)
		assembly := transitionDomain(t, doc, "assembly")
		if assembly.State != PipelineStateUnknown || assembly.Severity != PipelineSeverityUnknown || assembly.Reason != "expected_slot_record_missing" {
			t.Fatalf("assembly missing hidden: %+v", assembly)
		}
		if !assembly.PreStartHistoryUnknown || !assembly.ObservationPeriodShort {
			t.Fatalf("assembly notes pre_start=%t short=%t want true/true", assembly.PreStartHistoryUnknown, assembly.ObservationPeriodShort)
		}
		ev := evaluateActiveJob("peti_disclosure", pipelineScheduledJobDefinitions["peti_disclosure"], records, now.Add(-pipelineJobStatusLookback), now, now)
		target := baselineTestSlotResult(t, ev, "20261227T1600Z")
		if target.Verdict != pipelineVerdictRecordMissing || target.Reason != "expected_slot_record_missing" {
			t.Fatalf("current missing slot=%+v", target)
		}
		history := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "assembly", From: now.Add(-pipelineJobStatusLookback), To: now, Limit: 100}, records, now)
		validateHistoryDocument(t, history)
		transitionHistoryEvent(t, history, func(e PipelineJobHistoryEvent) bool {
			return e.Verdict == pipelineVerdictScheduleHistoryUnknown
		})
		missingEvent := transitionHistoryEvent(t, history, func(e PipelineJobHistoryEvent) bool {
			return e.Slot == "20261227T1600Z" && e.Verdict == pipelineVerdictRecordMissing
		})
		if missingEvent.EventType != "slot_missing_record" || missingEvent.Verdict != pipelineVerdictRecordMissing {
			t.Fatalf("history missing event=%+v", missingEvent)
		}
		payload, ok := BuildPipelineWebhookAlert(doc)
		if !ok {
			t.Fatal("expected missing webhook")
		}
		line := transitionAlertLine(payload, "assembly")
		wantLine := "[UNKNOWN] assembly: unknown (expected_slot_record_missing; notes=pre_start_history_unknown,observation_period_short)"
		if line != wantLine {
			t.Fatalf("webhook line=%q want %q", line, wantLine)
		}
		gatus := transitionGatus(t, doc, "assembly")
		if gatus.Success || gatus.ErrorClass != "unknown:expected_slot_record_missing; notes=pre_start_history_unknown,observation_period_short" {
			t.Fatalf("gatus=%+v", gatus)
		}
		gate := EvaluatePipelineReleaseGate(doc, []string{"assembly"})
		if gate.GatePassed || gate.DataAxis.Reasons["assembly"] != "unknown:expected_slot_record_missing" {
			t.Fatalf("gate=%+v", gate)
		}
	})

	t.Run("day2_recovery_is_not_masked", func(t *testing.T) {
		now := transitionTime(t, "2026-12-26T12:00:00Z")
		slot1 := transitionTime(t, "2026-12-23T19:20:00Z")
		slot2 := transitionTime(t, "2026-12-24T19:20:00Z")
		slot3 := transitionTime(t, "2026-12-25T19:20:00Z")
		base1 := baselineFixtureRecord(t, "camping_gocamping_raw_collection", "camping", "20 4 * * *", "Asia/Seoul",
			"transition-camping-recovery-base1", "transition-camping-recovery-base1-run", slot1, transitionTime(t, "2026-12-23T19:30:00Z"), "success", "2026-12-23", "")
		base2 := baselineFixtureRecord(t, "camping_gocamping_raw_collection", "camping", "20 4 * * *", "Asia/Seoul",
			"transition-camping-recovery-base2", "transition-camping-recovery-base2-run", slot2, transitionTime(t, "2026-12-24T19:30:00Z"), "success", "2026-12-24", "")
		failure := baselineFixtureRecord(t, "camping_gocamping_raw_collection", "camping", "20 4 * * *", "Asia/Seoul",
			"transition-camping-recovery-fail", "transition-camping-recovery-fail-run", slot3, transitionTime(t, "2026-12-25T19:30:00Z"), "failed", "", "")
		recovery := baselineFixtureRecord(t, "camping_gocamping_raw_collection", "camping", "20 4 * * *", "Asia/Seoul",
			"transition-camping-recovery-ok", "transition-camping-recovery-ok-run", slot3, transitionTime(t, "2026-12-26T10:00:00Z"), "success", "2026-12-25", "transition-camping-recovery-fail-run")
		records := []PipelineJobJudgment{base1, base2, failure, recovery}
		doc := EvaluatePipelineJobFreshness(records, nil, now)
		validateStatusDocument(t, doc)
		camping := transitionDomain(t, doc, "camping")
		if camping.State != PipelineStateProjectionStalled || camping.Severity != PipelineSeverityWarn || camping.Reason != "recovered_after_failure" {
			t.Fatalf("camping recovery hidden: %+v", camping)
		}
		if !camping.PreStartHistoryUnknown || !camping.ObservationPeriodShort {
			t.Fatalf("camping notes pre_start=%t short=%t want true/true", camping.PreStartHistoryUnknown, camping.ObservationPeriodShort)
		}
		ev := evaluateActiveJob("camping_gocamping_raw_collection", pipelineScheduledJobDefinitions["camping_gocamping_raw_collection"], records, now.Add(-pipelineJobStatusLookback), now, now)
		target := baselineTestSlotResult(t, ev, "20261225T1920Z")
		if target.Verdict != pipelineVerdictRecovered || !target.Recovered || target.Reason != "recovered_after_failure" || target.OriginalVerdict != pipelineVerdictExecutionFailed {
			t.Fatalf("current recovery slot=%+v", target)
		}
		history := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "camping", From: now.Add(-pipelineJobStatusLookback), To: now, Limit: 100}, records, now)
		validateHistoryDocument(t, history)
		recoveryEvent := transitionHistoryEvent(t, history, func(e PipelineJobHistoryEvent) bool {
			return e.Slot == "20261225T1920Z" && e.Verdict == pipelineVerdictRecovered
		})
		if recoveryEvent.EventType != "slot_recovered" || !recoveryEvent.Recovered || recoveryEvent.OriginalVerdict != pipelineVerdictExecutionFailed {
			t.Fatalf("history recovery event=%+v", recoveryEvent)
		}
		payload, ok := BuildPipelineWebhookAlert(doc)
		if !ok {
			t.Fatal("expected recovery webhook")
		}
		line := transitionAlertLine(payload, "camping")
		wantLine := "[WARN] camping: projection_stalled (recovered_after_failure, data_date=2026-12-25; notes=pre_start_history_unknown,observation_period_short)"
		if line != wantLine {
			t.Fatalf("webhook line=%q want %q", line, wantLine)
		}
		gatus := transitionGatus(t, doc, "camping")
		if gatus.Success || gatus.ErrorClass != "projection_stalled:recovered_after_failure; notes=pre_start_history_unknown,observation_period_short" {
			t.Fatalf("gatus=%+v", gatus)
		}
		gate := EvaluatePipelineReleaseGate(doc, []string{"camping"})
		if gate.GatePassed || gate.DataAxis.Reasons["camping"] != "projection_stalled:recovered_after_failure" {
			t.Fatalf("gate=%+v", gate)
		}
	})
}

func TestTransitionSevenDayBoundaryFlags(t *testing.T) {
	start := transitionTime(t, "2026-12-23T07:21:00Z")
	slot := transitionTime(t, "2026-12-27T16:00:00Z")
	failure := baselineFixtureRecord(t, "peti_disclosure", "assembly", "0 16 * * 0", "UTC",
		"transition-boundary-fail", "transition-boundary-fail-run", slot, transitionTime(t, "2026-12-27T16:10:00Z"), "failed", "", "")
	records := []PipelineJobJudgment{failure}
	for _, tc := range []struct {
		name     string
		now      time.Time
		preStart bool
		short    bool
	}{
		{"one_second_before_seven_days", start.Add(pipelineJobStatusLookback - time.Second), true, true},
		{"exactly_seven_days", start.Add(pipelineJobStatusLookback), false, false},
		{"one_second_after_seven_days", start.Add(pipelineJobStatusLookback + time.Second), false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			doc := EvaluatePipelineJobFreshness(records, nil, tc.now)
			validateStatusDocument(t, doc)
			assembly := transitionDomain(t, doc, "assembly")
			if assembly.State != PipelineStateProjectionStalled || assembly.Reason != "execution_failed" {
				t.Fatalf("assembly at boundary=%+v", assembly)
			}
			if assembly.PreStartHistoryUnknown != tc.preStart || assembly.ObservationPeriodShort != tc.short {
				t.Fatalf("boundary flags pre_start=%t short=%t want %t/%t", assembly.PreStartHistoryUnknown, assembly.ObservationPeriodShort, tc.preStart, tc.short)
			}
			if assembly.ObservationStartedAt == nil || *assembly.ObservationStartedAt != start.Format(time.RFC3339) {
				t.Fatalf("boundary observation start=%v want %s", assembly.ObservationStartedAt, start.Format(time.RFC3339))
			}
		})
	}
}

func TestTransitionHealthySlotsCarryShortObservationInfo(t *testing.T) {
	slot1 := transitionTime(t, "2026-12-23T19:20:00Z")
	slot2 := transitionTime(t, "2026-12-24T19:20:00Z")
	first := baselineFixtureRecord(t, "camping_gocamping_raw_collection", "camping", "20 4 * * *", "Asia/Seoul",
		"transition-healthy-base", "transition-healthy-base-run", slot1, transitionTime(t, "2026-12-23T19:30:00Z"), "success", "2026-12-23", "")
	second := baselineFixtureRecord(t, "camping_gocamping_raw_collection", "camping", "20 4 * * *", "Asia/Seoul",
		"transition-healthy-target", "transition-healthy-target-run", slot2, transitionTime(t, "2026-12-24T19:30:00Z"), "success", "2026-12-24", "")
	now := transitionTime(t, "2026-12-24T20:00:00Z")
	ev := evaluateActiveJob("camping_gocamping_raw_collection", pipelineScheduledJobDefinitions["camping_gocamping_raw_collection"],
		[]PipelineJobJudgment{first, second}, transitionTime(t, "2026-12-24T12:00:00Z"), now, now)
	if ev.Verdict.Verdict != pipelineVerdictHealthy || ev.Verdict.State != PipelineStateHealthy || len(ev.Verdict.Slots) != 1 {
		t.Fatalf("healthy post-start slot evaluation=%+v", ev.Verdict)
	}
	if ev.Verdict.Slots[0].Verdict != pipelineVerdictHealthy || !ev.Verdict.ObservationPeriodShort || ev.Verdict.ObservationStartedAt.IsZero() {
		t.Fatalf("healthy slot missing short observation info: slot=%+v short=%t start=%s",
			ev.Verdict.Slots[0], ev.Verdict.ObservationPeriodShort, ev.Verdict.ObservationStartedAt)
	}
}

func TestTransitionScheduleChangePeriods(t *testing.T) {
	now := transitionTime(t, "2026-12-30T06:50:00Z")
	oldCron := "0 6 * * *"
	newCron := "23 6 * * *"
	slotTimes := []time.Time{
		transitionTime(t, "2026-12-24T06:00:00Z"),
		transitionTime(t, "2026-12-25T06:00:00Z"),
		transitionTime(t, "2026-12-26T06:00:00Z"),
		transitionTime(t, "2026-12-27T06:00:00Z"),
		transitionTime(t, "2026-12-28T06:00:00Z"),
		transitionTime(t, "2026-12-29T06:00:00Z"),
		transitionTime(t, "2026-12-30T06:23:00Z"),
	}
	records := make([]PipelineJobJudgment, 0, len(slotTimes))
	for i, slot := range slotTimes {
		cron := oldCron
		if i == len(slotTimes)-1 {
			cron = newCron
		}
		records = append(records, baselineFixtureRecord(t, "research_paper_collection", "research", cron, "UTC",
			fmt.Sprintf("transition-research-%d", i), fmt.Sprintf("transition-research-run-%d", i), slot, slot.Add(10*time.Minute), "success", slot.Format("2006-01-02"), ""))
	}
	def := pipelineScheduledJobDefinitions["research_paper_collection"]
	ev := evaluateActiveJob("research_paper_collection", def, records, now.Add(-pipelineJobStatusLookback), now, now)
	if !ev.Verdict.PreStartHistoryUnknown || !ev.Verdict.ObservationPeriodShort {
		t.Fatalf("research short/pre-start notes pre_start=%t short=%t", ev.Verdict.PreStartHistoryUnknown, ev.Verdict.ObservationPeriodShort)
	}
	oldLast := baselineTestSlotResult(t, ev, "20261229T0600Z")
	newFirst := baselineTestSlotResult(t, ev, "20261230T0623Z")
	if oldLast.Verdict != pipelineVerdictHealthy || newFirst.Verdict != pipelineVerdictHealthy {
		t.Fatalf("schedule-change slots old=%+v new=%+v", oldLast, newFirst)
	}
	wantKeys := map[string]bool{
		"20261224T0600Z": true, "20261225T0600Z": true, "20261226T0600Z": true,
		"20261227T0600Z": true, "20261228T0600Z": true, "20261229T0600Z": true, "20261230T0623Z": true,
	}
	if len(ev.Verdict.Slots) != len(wantKeys) {
		t.Fatalf("schedule-change slots=%d want %d: %+v", len(ev.Verdict.Slots), len(wantKeys), ev.Verdict.Slots)
	}
	for _, slot := range ev.Verdict.Slots {
		if !wantKeys[slot.Slot] {
			t.Fatalf("unexpected schedule-change slot %s in %+v", slot.Slot, ev.Verdict.Slots)
		}
	}
	history := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: now.Add(-pipelineJobStatusLookback), To: now, Limit: 100}, records, now)
	validateHistoryDocument(t, history)
	transitionHistoryEvent(t, history, func(e PipelineJobHistoryEvent) bool {
		return e.Verdict == pipelineVerdictScheduleHistoryUnknown
	})
	oldEvent := transitionHistoryEvent(t, history, func(e PipelineJobHistoryEvent) bool {
		return e.Slot == "20261229T0600Z" && e.Verdict == pipelineVerdictHealthy
	})
	newEvent := transitionHistoryEvent(t, history, func(e PipelineJobHistoryEvent) bool {
		return e.Slot == "20261230T0623Z" && e.Verdict == pipelineVerdictHealthy
	})
	if oldEvent.EventType != "slot_healthy" || newEvent.EventType != "slot_healthy" {
		t.Fatalf("schedule-change history old=%+v new=%+v", oldEvent, newEvent)
	}
	for _, event := range history.Events {
		if event.Slot == "20261230T0600Z" || event.Slot == "20261229T0623Z" {
			t.Fatalf("old/new cron boundary produced wrong slot event: %+v", event)
		}
	}
}

func TestTransitionMonthlyJobWaitingAndMissing(t *testing.T) {
	def := pipelineScheduledJobDefinitions["realestate_apt_trade_collection"]
	beforeFirst := transitionTime(t, "2026-12-29T20:00:00Z")
	evWaiting := evaluateActiveJob("realestate_apt_trade_collection", def, nil, beforeFirst.Add(-pipelineJobStatusLookback), beforeFirst, beforeFirst)
	if evWaiting.Verdict.Verdict != pipelineVerdictAwaitingFirstExecution || evWaiting.Verdict.State != PipelineStateAwaitingFirstExecution || evWaiting.Verdict.Reason != "awaiting_first_execution" {
		t.Fatalf("monthly before first slot=%+v", evWaiting.Verdict)
	}
	if !evWaiting.Verdict.PreStartHistoryUnknown || !evWaiting.Verdict.ObservationPeriodShort {
		t.Fatalf("monthly notes pre_start=%t short=%t", evWaiting.Verdict.PreStartHistoryUnknown, evWaiting.Verdict.ObservationPeriodShort)
	}
	waitHistory := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "realestate", From: beforeFirst.Add(-pipelineJobStatusLookback), To: beforeFirst, Limit: 100}, nil, beforeFirst)
	validateHistoryDocument(t, waitHistory)
	transitionHistoryEvent(t, waitHistory, func(e PipelineJobHistoryEvent) bool {
		return e.Verdict == pipelineVerdictAwaitingFirstExecution
	})
	afterDeadline := transitionTime(t, "2027-01-10T09:00:00Z")
	evMissing := evaluateActiveJob("realestate_apt_trade_collection", def, nil, afterDeadline.Add(-pipelineJobStatusLookback), afterDeadline, afterDeadline)
	if evMissing.Verdict.Verdict != pipelineVerdictRecordMissing || evMissing.Verdict.Reason != "expected_slot_record_missing" {
		t.Fatalf("monthly missing after first deadline=%+v", evMissing.Verdict)
	}
	if evMissing.Verdict.PreStartHistoryUnknown || evMissing.Verdict.ObservationPeriodShort {
		t.Fatalf("monthly full-observation flags pre_start=%t short=%t want false/false", evMissing.Verdict.PreStartHistoryUnknown, evMissing.Verdict.ObservationPeriodShort)
	}
	missingHistory := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "realestate", From: afterDeadline.Add(-pipelineJobStatusLookback), To: afterDeadline, Limit: 100}, nil, afterDeadline)
	validateHistoryDocument(t, missingHistory)
	transitionHistoryEvent(t, missingHistory, func(e PipelineJobHistoryEvent) bool {
		return e.Verdict == pipelineVerdictRecordMissing && e.Slot == "20270110T0600Z"
	})
	later := transitionTime(t, "2027-01-20T12:00:00Z")
	evNoSlot := evaluateActiveJob("realestate_apt_trade_collection", def, nil, later.Add(-pipelineJobStatusLookback), later, later)
	if evNoSlot.Verdict.Verdict != pipelineVerdictRecordMissing || evNoSlot.Verdict.Reason != "expected_slot_record_missing" {
		t.Fatalf("monthly missed due slot must stay missing through the month=%+v", evNoSlot.Verdict)
	}
	firstSlot := transitionTime(t, "2027-01-10T06:00:00Z")
	first := baselineFixtureRecord(t, "realestate_apt_trade_collection", "realestate", "0 6 10 * *", "UTC",
		"transition-monthly-first", "transition-monthly-first-run", firstSlot, transitionTime(t, "2027-01-10T06:10:00Z"), "success", "2027-01-10", "")
	firstNow := transitionTime(t, "2027-01-10T09:00:00Z")
	evFirst := evaluateActiveJob("realestate_apt_trade_collection", def, []PipelineJobJudgment{first}, firstNow.Add(-pipelineJobStatusLookback), firstNow, firstNow)
	if evFirst.Verdict.Verdict != pipelineVerdictDataDateBaselineMissing || evFirst.Verdict.State != PipelineStateUnknown || evFirst.Verdict.Reason != "data_date_baseline_missing" {
		t.Fatalf("monthly first successful slot with no baseline=%+v", evFirst.Verdict)
	}
	weekLater := transitionTime(t, "2027-01-15T12:00:00Z")
	evWeek := evaluateActiveJob("realestate_apt_trade_collection", def, []PipelineJobJudgment{first}, weekLater.Add(-pipelineJobStatusLookback), weekLater, weekLater)
	if evWeek.Verdict.Verdict != pipelineVerdictDataDateBaselineMissing || evWeek.Verdict.State != PipelineStateUnknown {
		t.Fatalf("monthly first slot inside window stays baseline-missing unknown: %+v", evWeek.Verdict)
	}
	nextMonth := transitionTime(t, "2027-02-10T06:00:00Z")
	second := baselineFixtureRecord(t, "realestate_apt_trade_collection", "realestate", "0 6 10 * *", "UTC",
		"transition-monthly-second", "transition-monthly-second-run", nextMonth, transitionTime(t, "2027-02-10T06:10:00Z"), "success", "2027-02-10", "")
	secondNow := transitionTime(t, "2027-02-10T09:00:00Z")
	evSecond := evaluateActiveJob("realestate_apt_trade_collection", def, []PipelineJobJudgment{first, second}, secondNow.Add(-pipelineJobStatusLookback), secondNow, secondNow)
	if evSecond.Verdict.Verdict != pipelineVerdictHealthy || evSecond.Verdict.State != PipelineStateHealthy || evSecond.Verdict.Reason != "healthy" {
		t.Fatalf("monthly next slot with prior-month baseline=%+v", evSecond.Verdict)
	}
	if evSecond.Verdict.ExpectedSlots != 1 || evSecond.Verdict.HealthySlots != 1 || evSecond.Verdict.UnknownSlots != 0 {
		t.Fatalf("prior-month baseline must not count as current slot: %+v", evSecond.Verdict)
	}
	monthHistory := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "realestate", From: secondNow.Add(-pipelineJobStatusLookback), To: secondNow, Limit: 100}, []PipelineJobJudgment{first, second}, secondNow)
	validateHistoryDocument(t, monthHistory)
	transitionHistoryEvent(t, monthHistory, func(e PipelineJobHistoryEvent) bool {
		return e.Slot == "20270210T0600Z" && e.Verdict == pipelineVerdictHealthy && e.EventType == "slot_healthy"
	})
	if monthHistory.SlotSummary.Expected != 1 || monthHistory.SlotSummary.Healthy != 1 || monthHistory.SlotSummary.Unknown != 0 {
		t.Fatalf("monthly history should count only current window slot: %+v", monthHistory.SlotSummary)
	}
}

func TestTransitionPausedJobsRemainPaused(t *testing.T) {
	pausedJobs := []string{"camping_api_facade_contract", "macro_regime_analysis", "weather_ecmwf_publication_quality"}
	now := transitionTime(t, "2026-12-23T09:00:00Z")
	evals := evaluateAllJobs(nil, now.Add(-pipelineJobStatusLookback), now, now)
	for _, job := range pausedJobs {
		def := pipelineScheduledJobDefinitions[job]
		if !def.paused {
			t.Fatalf("definition %s not paused", job)
		}
		ev := evals[job]
		if !ev.Paused || ev.Verdict.Verdict != pipelineVerdictPausedExpected || ev.Verdict.State != PipelineStatePaused || ev.Verdict.Severity != PipelineSeverityOK || ev.Verdict.Reason != "paused_by_policy" {
			t.Fatalf("paused job %s changed at transition: %+v", job, ev)
		}
		if ev.Verdict.PreStartHistoryUnknown || ev.Verdict.ObservationPeriodShort || !ev.Verdict.ObservationStartedAt.IsZero() {
			t.Fatalf("paused job %s gained observation notes: %+v", job, ev.Verdict)
		}
	}
	pop := pipelinePopulation()
	if pop.ScheduledTotal != 27 || pop.ScheduledActive != 24 || pop.ScheduledPaused != 3 || !pop.ObserveExcluded {
		t.Fatalf("population changed: %+v", pop)
	}
}

func TestTransitionUnknownScheduleStartStaysUnknown(t *testing.T) {
	original := pipelineScheduledJobDefinitions["peti_disclosure"]
	modified := original
	modified.schedules = make([]pipelineJobSchedulePeriod, len(original.schedules))
	copy(modified.schedules, original.schedules)
	for i := range modified.schedules {
		modified.schedules[i].effectiveFrom = time.Time{}
	}
	pipelineScheduledJobDefinitions["peti_disclosure"] = modified
	defer func() {
		pipelineScheduledJobDefinitions["peti_disclosure"] = original
	}()
	now := transitionTime(t, "2026-12-23T09:00:00Z")
	records := []PipelineJobJudgment{transitionFreshnessRecord(t, "2026-12-23")}
	doc := EvaluatePipelineJobFreshness(records, nil, now)
	validateStatusDocument(t, doc)
	assembly := transitionDomain(t, doc, "assembly")
	if assembly.State != PipelineStateUnknown || assembly.Severity != PipelineSeverityUnknown || assembly.Reason != "schedule_history_unknown" {
		t.Fatalf("unknown start job should remain unknown: %+v", assembly)
	}
	if assembly.ObservationStartedAt != nil || assembly.PreStartHistoryUnknown || assembly.ObservationPeriodShort {
		t.Fatalf("unknown start should not claim observation/start notes: %+v", assembly)
	}
	history := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "assembly", From: now.Add(-pipelineJobStatusLookback), To: now, Limit: 100}, records, now)
	validateHistoryDocument(t, history)
	transitionHistoryEvent(t, history, func(e PipelineJobHistoryEvent) bool {
		return e.Verdict == pipelineVerdictScheduleHistoryUnknown
	})
	for _, event := range history.Events {
		if event.Verdict == pipelineVerdictAwaitingFirstExecution {
			t.Fatalf("unknown start must not become awaiting first execution: %+v", event)
		}
	}
	payload, ok := BuildPipelineWebhookAlert(doc)
	if !ok {
		t.Fatal("expected unknown-start webhook")
	}
	line := transitionAlertLine(payload, "assembly")
	if line != "[UNKNOWN] assembly: unknown (schedule_history_unknown)" {
		t.Fatalf("unknown start webhook line=%q", line)
	}
	gatus := transitionGatus(t, doc, "assembly")
	if gatus.Success || gatus.ErrorClass != "unknown:schedule_history_unknown" {
		t.Fatalf("unknown start gatus=%+v", gatus)
	}
	gate := EvaluatePipelineReleaseGate(doc, []string{"assembly"})
	if gate.GatePassed || gate.DataAxis.Reasons["assembly"] != "unknown:schedule_history_unknown" {
		t.Fatalf("unknown start gate=%+v", gate)
	}
}

func TestTransitionLaterHealthyClearsLeadingBaselineMissingStatus(t *testing.T) {
	start := transitionTime(t, "2026-12-23T07:21:00Z")
	run := func(v string) time.Time { return transitionTime(t, v) }

	t.Run("same_day_second_run_healthy", func(t *testing.T) {
		records := []PipelineJobJudgment{
			transitionWeatherRecord(t, run("2026-12-23T08:30:00Z"), "2026-12-23", "day1-0830"),
			transitionWeatherRecord(t, run("2026-12-23T14:30:00Z"), "2026-12-23", "day1-1430"),
		}
		now := run("2026-12-23T15:00:00Z")
		doc := EvaluatePipelineJobFreshness(records, nil, now)
		validateStatusDocument(t, doc)
		weather := transitionDomain(t, doc, "weather")
		if weather.State != PipelineStateHealthy || weather.Severity != PipelineSeverityOK || weather.Reason != "healthy" {
			t.Fatalf("same-day second healthy run should clear leading baseline missing: %+v", weather)
		}
		if weather.ObservationStartedAt == nil || *weather.ObservationStartedAt != start.Format(time.RFC3339) || !weather.PreStartHistoryUnknown || !weather.ObservationPeriodShort {
			t.Fatalf("weather notes start=%v pre_start=%t short=%t", weather.ObservationStartedAt, weather.PreStartHistoryUnknown, weather.ObservationPeriodShort)
		}
		gate := EvaluatePipelineReleaseGate(doc, []string{"weather"})
		if !gate.GatePassed {
			t.Fatalf("healthy post-start weather should pass gate: %+v", gate)
		}
		history := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "weather", From: now.Add(-pipelineJobStatusLookback), To: now, Limit: 100}, records, now)
		validateHistoryDocument(t, history)
		firstSlot := transitionHistoryEvent(t, history, func(e PipelineJobHistoryEvent) bool {
			return e.Slot == "20261223T0000Z" && e.Verdict == pipelineVerdictDataDateBaselineMissing
		})
		if firstSlot.EventType != "slot_unknown" || firstSlot.OriginalVerdict != pipelineVerdictDataDateBaselineMissing {
			t.Fatalf("first slot baseline missing history changed: %+v", firstSlot)
		}
		transitionHistoryEvent(t, history, func(e PipelineJobHistoryEvent) bool {
			return e.Slot == "20261223T0600Z" && e.Verdict == pipelineVerdictHealthy && e.EventType == "slot_healthy"
		})
		if history.SlotSummary.Expected != 2 || history.SlotSummary.Healthy != 1 || history.SlotSummary.Unknown != 1 {
			t.Fatalf("history summary should keep first unknown and second healthy: %+v", history.SlotSummary)
		}
		if line := transitionAlertLine(mustBuildPipelineWebhook(t, doc), "weather"); line != "" {
			t.Fatalf("healthy weather should not alert: %q", line)
		}
		if summary := transitionGatus(t, doc, "weather"); !summary.Success || summary.ErrorClass != "" {
			t.Fatalf("healthy weather gatus=%+v", summary)
		}
	})

	t.Run("day2_date_advance_healthy_history_keeps_first_unknown", func(t *testing.T) {
		records := []PipelineJobJudgment{
			transitionWeatherRecord(t, run("2026-12-23T08:30:00Z"), "2026-12-23", "day1-0830"),
			transitionWeatherRecord(t, run("2026-12-23T14:30:00Z"), "2026-12-23", "day1-1430"),
			transitionWeatherRecord(t, run("2026-12-23T20:30:00Z"), "2026-12-23", "day1-2030"),
			transitionWeatherRecord(t, run("2026-12-24T02:30:00Z"), "2026-12-24", "day2-0230"),
			transitionWeatherRecord(t, run("2026-12-24T08:30:00Z"), "2026-12-24", "day2-0830"),
		}
		now := run("2026-12-24T09:00:00Z")
		doc := EvaluatePipelineJobFreshness(records, nil, now)
		validateStatusDocument(t, doc)
		weather := transitionDomain(t, doc, "weather")
		if weather.State != PipelineStateHealthy || weather.Severity != PipelineSeverityOK || weather.Reason != "healthy" {
			t.Fatalf("day2 healthy weather should be healthy: %+v", weather)
		}
		if !weather.PreStartHistoryUnknown || !weather.ObservationPeriodShort {
			t.Fatalf("weather notes pre_start=%t short=%t want true/true", weather.PreStartHistoryUnknown, weather.ObservationPeriodShort)
		}
		gate := EvaluatePipelineReleaseGate(doc, []string{"weather"})
		if !gate.GatePassed {
			t.Fatalf("healthy day2 weather gate=%+v", gate)
		}
		for _, blocked := range doc.BlockedDomains {
			if blocked == "weather" {
				t.Fatalf("healthy weather should not be blocked: %+v", doc.BlockedDomains)
			}
		}
		history := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "weather", From: now.Add(-pipelineJobStatusLookback), To: now, Limit: 100}, records, now)
		validateHistoryDocument(t, history)
		transitionHistoryEvent(t, history, func(e PipelineJobHistoryEvent) bool {
			return e.Slot == "20261223T0000Z" && e.Verdict == pipelineVerdictDataDateBaselineMissing
		})
		transitionHistoryEvent(t, history, func(e PipelineJobHistoryEvent) bool {
			return e.Slot == "20261223T1800Z" && e.Verdict == pipelineVerdictHealthy && e.EventType == "slot_healthy"
		})
		if history.SlotSummary.Expected != 5 || history.SlotSummary.Healthy != 4 || history.SlotSummary.Unknown != 1 {
			t.Fatalf("day2 history summary=%+v want expected=5 healthy=4 unknown=1", history.SlotSummary)
		}
	})

	t.Run("day2_date_stalled_blocks", func(t *testing.T) {
		records := []PipelineJobJudgment{
			transitionWeatherRecord(t, run("2026-12-23T08:30:00Z"), "2026-12-23", "day1-0830"),
			transitionWeatherRecord(t, run("2026-12-23T14:30:00Z"), "2026-12-23", "day1-1430"),
			transitionWeatherRecord(t, run("2026-12-23T20:30:00Z"), "2026-12-23", "day1-2030"),
			transitionWeatherRecord(t, run("2026-12-24T02:30:00Z"), "2026-12-23", "day2-stalled"),
		}
		now := run("2026-12-24T03:00:00Z")
		doc := EvaluatePipelineJobFreshness(records, nil, now)
		validateStatusDocument(t, doc)
		weather := transitionDomain(t, doc, "weather")
		if weather.State != PipelineStateDataDateStalled || weather.Severity != PipelineSeverityCritical || weather.Reason != "data_date_stalled" {
			t.Fatalf("day2 data stall should be critical: %+v", weather)
		}
		if !weather.PreStartHistoryUnknown || !weather.ObservationPeriodShort {
			t.Fatalf("stall notes pre_start=%t short=%t", weather.PreStartHistoryUnknown, weather.ObservationPeriodShort)
		}
		gate := EvaluatePipelineReleaseGate(doc, []string{"weather"})
		if gate.GatePassed || gate.DataAxis.Reasons["weather"] != "data_date_stalled:data_date_stalled" {
			t.Fatalf("stalled weather gate=%+v", gate)
		}
		if line := transitionAlertLine(mustBuildPipelineWebhook(t, doc), "weather"); !strings.HasPrefix(line, "[CRITICAL] weather: data_date_stalled (data_date_stalled") || !strings.Contains(line, "notes=pre_start_history_unknown,observation_period_short") {
			t.Fatalf("stalled weather webhook line=%q", line)
		}
		if summary := transitionGatus(t, doc, "weather"); summary.Success || summary.ErrorClass != "data_date_stalled:data_date_stalled; notes=pre_start_history_unknown,observation_period_short" {
			t.Fatalf("stalled weather gatus=%+v", summary)
		}
		history := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "weather", From: now.Add(-pipelineJobStatusLookback), To: now, Limit: 100}, records, now)
		validateHistoryDocument(t, history)
		transitionHistoryEvent(t, history, func(e PipelineJobHistoryEvent) bool {
			return e.Slot == "20261223T1800Z" && e.Verdict == pipelineVerdictDataDateStalled && e.EventType == "slot_data_date_stalled"
		})
	})

	t.Run("day2_healthy_then_day3_missing_date_blocks", func(t *testing.T) {
		records := []PipelineJobJudgment{
			transitionWeatherRecord(t, run("2026-12-23T08:30:00Z"), "2026-12-23", "day1-0830"),
			transitionWeatherRecord(t, run("2026-12-23T14:30:00Z"), "2026-12-23", "day1-1430"),
			transitionWeatherRecord(t, run("2026-12-23T20:30:00Z"), "2026-12-23", "day1-2030"),
			transitionWeatherRecord(t, run("2026-12-24T02:30:00Z"), "2026-12-24", "day2-0230"),
			transitionWeatherRecord(t, run("2026-12-24T08:30:00Z"), "2026-12-24", "day2-0830"),
			transitionWeatherRecord(t, run("2026-12-24T14:30:00Z"), "2026-12-24", "day2-1430"),
			transitionWeatherRecord(t, run("2026-12-24T20:30:00Z"), "2026-12-24", "day2-2030"),
			transitionWeatherRecord(t, run("2026-12-25T02:30:00Z"), "", "day3-no-date"),
		}
		now := run("2026-12-25T03:00:00Z")
		doc := EvaluatePipelineJobFreshness(records, nil, now)
		validateStatusDocument(t, doc)
		weather := transitionDomain(t, doc, "weather")
		if weather.State != PipelineStateUnknown || weather.Severity != PipelineSeverityUnknown || weather.Reason != "data_as_of_missing" {
			t.Fatalf("day3 missing date must not be covered by healthy: %+v", weather)
		}
		if !weather.PreStartHistoryUnknown || !weather.ObservationPeriodShort {
			t.Fatalf("day3 notes pre_start=%t short=%t", weather.PreStartHistoryUnknown, weather.ObservationPeriodShort)
		}
		gate := EvaluatePipelineReleaseGate(doc, []string{"weather"})
		if gate.GatePassed || gate.DataAxis.Reasons["weather"] != "unknown:data_as_of_missing" {
			t.Fatalf("day3 missing date gate=%+v", gate)
		}
		history := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "weather", From: now.Add(-pipelineJobStatusLookback), To: now, Limit: 100}, records, now)
		validateHistoryDocument(t, history)
		transitionHistoryEvent(t, history, func(e PipelineJobHistoryEvent) bool {
			return e.Slot == "20261224T1800Z" && e.Verdict == pipelineVerdictDataDateMissing
		})
	})
}

func mustBuildPipelineWebhook(t *testing.T, doc PipelineFreshnessStatusDocument) PipelineWebhookAlertPayload {
	t.Helper()
	payload, ok := BuildPipelineWebhookAlert(doc)
	if !ok {
		t.Fatal("expected webhook alert payload")
	}
	return payload
}

func TestTransitionAggregateMoreRecentBaselineMissingBlocksHealthy(t *testing.T) {
	def := pipelineScheduledJobDefinitions["peti_disclosure"]
	now := transitionTime(t, "2027-01-04T12:00:00Z")
	healthy := pipelineSlotResult{
		Slot: "20261227T1600Z", SlotTime: transitionTime(t, "2026-12-27T16:00:00Z"),
		Verdict: pipelineVerdictHealthy, State: PipelineStateHealthy, Severity: PipelineSeverityOK, Reason: "healthy",
	}
	baselineMissing := pipelineSlotResult{
		Slot: "20261220T1600Z", SlotTime: transitionTime(t, "2026-12-20T16:00:00Z"),
		Verdict: pipelineVerdictDataDateBaselineMissing, State: PipelineStateUnknown, Severity: PipelineSeverityUnknown, Reason: "data_date_baseline_missing",
	}
	moreRecentMissing := baselineMissing
	moreRecentMissing.Slot = "20270103T1600Z"
	moreRecentMissing.SlotTime = transitionTime(t, "2027-01-03T16:00:00Z")
	for _, tc := range []struct {
		name        string
		slots       []pipelineSlotResult
		counts      map[string]int
		wantVerdict string
		wantState   string
		wantReason  string
	}{
		{"leading_missing_then_healthy", []pipelineSlotResult{baselineMissing, healthy}, map[string]int{"unknown": 1, "healthy": 1}, pipelineVerdictHealthy, PipelineStateHealthy, "healthy"},
		{"only_leading_missing", []pipelineSlotResult{baselineMissing}, map[string]int{"unknown": 1}, pipelineVerdictDataDateBaselineMissing, PipelineStateUnknown, "data_date_baseline_missing"},
		{"healthy_then_more_recent_missing", []pipelineSlotResult{healthy, moreRecentMissing}, map[string]int{"healthy": 1, "unknown": 1}, pipelineVerdictDataDateBaselineMissing, PipelineStateUnknown, "data_date_baseline_missing"},
		{"leading_missing_healthy_then_more_recent_missing", []pipelineSlotResult{baselineMissing, healthy, moreRecentMissing}, map[string]int{"healthy": 1, "unknown": 2}, pipelineVerdictDataDateBaselineMissing, PipelineStateUnknown, "data_date_baseline_missing"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := aggregateJobVerdict("peti_disclosure", def, nil, tc.slots, now, tc.counts)
			if v.Verdict != tc.wantVerdict || v.State != tc.wantState || v.Reason != tc.wantReason {
				t.Fatalf("aggregate=%+v want verdict=%s state=%s reason=%s", v, tc.wantVerdict, tc.wantState, tc.wantReason)
			}
		})
	}
}

func TestTransitionHTMLAwaitingAndNotes(t *testing.T) {
	data := buildPublicHTMLDataFreshness(PipelineFreshnessStatusDocument{Domains: []PipelineDomainStatus{
		{
			Domain: "assembly", State: PipelineStateAwaitingFirstExecution, Severity: PipelineSeverityUnknown,
			Reason: "awaiting_first_execution", ExpectedRefreshHours: 24, StallThresholdHours: 48,
			PreStartHistoryUnknown: true, ObservationPeriodShort: true,
		},
		{
			Domain: "camping", State: PipelineStateHealthy, Severity: PipelineSeverityOK,
			Reason: "healthy", ExpectedRefreshHours: 24, StallThresholdHours: 48,
			PreStartHistoryUnknown: true, ObservationPeriodShort: true,
		},
	}})
	if len(data.Rows) != 2 {
		t.Fatalf("rows=%d want 2", len(data.Rows))
	}
	assembly := data.Rows[0]
	if assembly.StateLabel != "첫 실행 대기" || !strings.Contains(assembly.Detail, "아직 첫 수집 시각이 되지 않았습니다") ||
		!strings.Contains(assembly.Detail, "수집 시작 전 기록은 확인할 수 없음") || !strings.Contains(assembly.Detail, "기록을 모은 지 7일이 안 됨") {
		t.Fatalf("assembly html row=%+v", assembly)
	}
	camping := data.Rows[1]
	if camping.StateLabel != "정상 갱신" || !strings.Contains(camping.Detail, "수집 시작 전 기록은 확인할 수 없음") || !strings.Contains(camping.Detail, "기록을 모은 지 7일이 안 됨") {
		t.Fatalf("camping html row=%+v", camping)
	}
}
