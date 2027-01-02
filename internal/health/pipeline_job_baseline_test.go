package health

import (
	"strings"
	"testing"
	"time"
)

func baselineFixtureRecord(t *testing.T, job, domain, cron, timezone, id, runID string, slotTime, observed time.Time, outcome, asOf, failureRun string) PipelineJobJudgment {
	t.Helper()
	execution := map[string]any{
		"flow_run_id": runID, "state_name": "Completed", "state_type": "COMPLETED",
		"outcome": "success", "scheduled_for": slotTime.Format(time.RFC3339),
		"started_at": slotTime.Format(time.RFC3339), "ended_at": observed.Add(-time.Minute).Format(time.RFC3339),
		"auto_scheduled": true,
	}
	storage := map[string]any{
		"status": "verified", "receipt_kind": "publish", "receipt_sha256": strings.Repeat("e", 64),
		"stored_at": observed.Add(-time.Minute).Format(time.RFC3339), "rows": int64(100),
		"location_class": "hf_bucket", "expected_outputs": int64(1), "complete_outputs": int64(1),
		"zero_row_outputs": int64(0),
	}
	data := map[string]any{"as_of": asOf, "as_of_basis": "synthetic_unit", "row_count": int64(100)}
	overrides := map[string]any{
		"judgment_id": id, "job": job, "flow_name": job, "deployment_name": job, "domain": domain,
		"slot": pipelineSlotKey(slotTime), "observed_at": observed.UTC().Format(time.RFC3339),
		"execution": execution, "storage": storage, "data": data,
		"schedule": map[string]any{
			"cron": cron, "timezone": timezone, "approved_state": "active",
			"deployment_paused": false, "schedule_active": true, "lifecycle": "activated",
			"activated_at": "2026-12-23T07:21:00Z",
		},
		"validity": map[string]any{
			"freshness_valid_until": observed.Add(7 * 24 * time.Hour).UTC().Format(time.RFC3339),
			"grace_seconds":         int64(7200),
			"next_scheduled_at":     slotTime.Add(24 * time.Hour).UTC().Format(time.RFC3339),
		},
	}
	if outcome != "success" {
		execution["state_name"] = "Failed"
		execution["state_type"] = "FAILED"
		execution["outcome"] = "failed"
		overrides["storage"] = map[string]any{
			"status": "missing", "receipt_kind": "publish", "receipt_sha256": nil, "stored_at": nil,
			"rows": nil, "location_class": "hf_bucket", "expected_outputs": int64(1),
			"complete_outputs": nil, "zero_row_outputs": nil,
		}
		overrides["data"] = map[string]any{"as_of": nil, "as_of_basis": "synthetic_unit", "row_count": nil}
		overrides["failure"] = map[string]any{
			"original_execution_id": runID, "classification": "provider_contract_error", "reason": "hf_space_http_409",
		}
	}
	if failureRun != "" {
		overrides["recovery"] = map[string]any{
			"recovery_execution_id": runID, "original_failure_execution_id": failureRun,
			"original_slot": pipelineSlotKey(slotTime), "stored_original_slot": pipelineSlotKey(slotTime),
		}
	}
	return parseSynthetic(t, overrides)
}

func TestBaselineStrictlyEarlierSlotSharedByCurrentHistoryAndGate(t *testing.T) {
	rt := func(v string) time.Time {
		t.Helper()
		parsed, err := time.Parse(time.RFC3339, v)
		if err != nil {
			t.Fatalf("parse time %s: %v", v, err)
		}
		return parsed
	}
	const (
		job  = "peti_disclosure"
		slot = "20270103T1600Z"
	)
	makeRecord := func(id, runID string, slotTime, observed time.Time, outcome, asOf, failureRun string) PipelineJobJudgment {
		t.Helper()
		return baselineFixtureRecord(t, job, "assembly", "0 16 * * 0", "UTC", id, runID, slotTime, observed, outcome, asOf, failureRun)
	}
	baselineSlotTime := rt("2026-12-27T16:00:00Z")
	targetSlotTime := rt("2027-01-03T16:00:00Z")
	baseline := makeRecord("assembly-baseline", "assembly-baseline-run", baselineSlotTime,
		rt("2026-12-27T16:10:00Z"), "success", "2026-12-27", "")
	failure := makeRecord("assembly-failure", "assembly-failure-run", targetSlotTime,
		rt("2027-01-03T16:30:00Z"), "failed", "", "")
	recovery := makeRecord("assembly-recovery", "assembly-recovery-run", targetSlotTime,
		rt("2027-01-03T19:10:00Z"), "success", "2027-01-03", "assembly-failure-run")
	now := rt("2027-01-04T12:00:00Z")
	from := now.Add(-pipelineJobStatusLookback)
	definition := pipelineScheduledJobDefinitions[job]

	for _, tc := range []struct {
		name       string
		rows       []PipelineJobJudgment
		verdict    string
		state      string
		reason     string
		recovered  int
		gateReason string
	}{
		{
			name: "with_baseline", rows: []PipelineJobJudgment{baseline, failure, recovery},
			verdict: pipelineVerdictRecovered, state: PipelineStateProjectionStalled,
			reason: "recovered_after_failure", recovered: 1,
			gateReason: PipelineStateProjectionStalled + ":recovered_after_failure",
		},
		{
			name: "without_baseline", rows: []PipelineJobJudgment{failure, recovery},
			verdict: pipelineVerdictRecoveryStorageUnverified, state: PipelineStateUnknown,
			reason: pipelineVerdictRecoveryStorageUnverified, recovered: 0,
			gateReason: "unknown:" + pipelineVerdictRecoveryStorageUnverified,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hist := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "assembly", From: from, To: now, Limit: 100}, tc.rows, now)
			validateHistoryDocument(t, hist)
			if hist.SlotSummary.Recovered != tc.recovered || (tc.recovered == 0 && hist.SlotSummary.Healthy != 0) {
				t.Fatalf("history summary=%+v want recovered=%d", hist.SlotSummary, tc.recovered)
			}
			var finalEvent *PipelineJobHistoryEvent
			for i := range hist.Events {
				if hist.Events[i].Slot == slot {
					finalEvent = &hist.Events[i]
				}
			}
			if finalEvent == nil || finalEvent.Verdict != tc.verdict || finalEvent.Recovered != (tc.recovered == 1) {
				t.Fatalf("history final target event=%+v want verdict=%s recovered=%d", finalEvent, tc.verdict, tc.recovered)
			}
			ev := evaluateActiveJob(job, definition, tc.rows, from, now, now)
			var target *pipelineSlotResult
			for i := range ev.Verdict.Slots {
				if ev.Verdict.Slots[i].Slot == slot {
					candidate := ev.Verdict.Slots[i]
					target = &candidate
					break
				}
			}
			if target == nil || target.Verdict != tc.verdict || target.State != tc.state || target.Reason != tc.reason || target.Recovered != (tc.recovered == 1) {
				t.Fatalf("current slot=%+v want verdict=%s state=%s reason=%s recovered=%d", target, tc.verdict, tc.state, tc.reason, tc.recovered)
			}
			if finalEvent.Verdict != target.Verdict || finalEvent.OriginalVerdict != target.OriginalVerdict ||
				finalEvent.Recovered != target.Recovered || finalEvent.RecoveryLink != target.RecoveryLink ||
				finalEvent.OriginalSlotStorage != target.OriginalSlotStorage {
				t.Fatalf("current/history disagreed: current=%+v history=%+v", target, finalEvent)
			}
			doc := EvaluatePipelineJobFreshness(tc.rows, nil, now)
			validateStatusDocument(t, doc)
			var domain *PipelineDomainStatus
			for i := range doc.Domains {
				if doc.Domains[i].Domain == "assembly" {
					candidate := doc.Domains[i]
					domain = &candidate
					break
				}
			}
			if domain == nil || domain.State != tc.state || domain.Reason != tc.reason {
				t.Fatalf("freshness domain=%+v want state=%s reason=%s", domain, tc.state, tc.reason)
			}
			gate := EvaluatePipelineReleaseGate(doc, []string{"assembly"})
			if gate.GatePassed || gate.DataAxis.Reasons["assembly"] != tc.gateReason {
				t.Fatalf("gate=%+v want blocked reason=%s", gate, tc.gateReason)
			}
		})
	}
}

func TestBaselineQueryStartInvariantForSameLoadedHistory(t *testing.T) {
	rt := func(v string) time.Time {
		t.Helper()
		parsed, err := time.Parse(time.RFC3339, v)
		if err != nil {
			t.Fatalf("parse time %s: %v", v, err)
		}
		return parsed
	}
	const (
		job  = "support_program_collection"
		slot = "20270102T1600Z"
	)
	makeRecord := func(id, runID string, slotTime, observed time.Time, outcome, asOf, failureRun string) PipelineJobJudgment {
		t.Helper()
		return baselineFixtureRecord(t, job, "support", "0 1 * * *", "Asia/Seoul", id, runID, slotTime, observed, outcome, asOf, failureRun)
	}
	baselineSlotTime := rt("2027-01-01T16:00:00Z")
	targetSlotTime := rt("2027-01-02T16:00:00Z")
	baseline := makeRecord("support-baseline", "support-baseline-run", baselineSlotTime,
		rt("2027-01-01T16:10:00Z"), "success", "2027-01-01", "")
	failure := makeRecord("support-failure", "support-failure-run", targetSlotTime,
		rt("2027-01-02T16:30:00Z"), "failed", "", "")
	recovery := makeRecord("support-recovery", "support-recovery-run", targetSlotTime,
		rt("2027-01-02T19:10:00Z"), "success", "2027-01-02", "support-failure-run")
	now := rt("2027-01-02T20:00:00Z")
	definition := pipelineScheduledJobDefinitions[job]
	startTimes := []time.Time{
		rt("2027-01-02T15:59:59Z"),
		rt("2027-01-02T16:00:00Z"),
		rt("2027-01-02T16:00:01Z"),
	}
	for _, tc := range []struct {
		name      string
		rows      []PipelineJobJudgment
		want      string
		recovered bool
	}{
		{"with_baseline", []PipelineJobJudgment{baseline, failure, recovery}, pipelineVerdictRecovered, true},
		{"without_baseline", []PipelineJobJudgment{failure, recovery}, pipelineVerdictRecoveryStorageUnverified, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var reference string
			for _, start := range startTimes {
				ev := evaluateActiveJob(job, definition, tc.rows, start, now, now)
				var target *pipelineSlotResult
				for i := range ev.Verdict.Slots {
					if ev.Verdict.Slots[i].Slot == slot {
						candidate := ev.Verdict.Slots[i]
						target = &candidate
						break
					}
				}
				if target == nil {
					t.Fatalf("start=%s target slot missing", start.Format(time.RFC3339))
				}
				wantState := PipelineStateUnknown
				if tc.recovered {
					wantState = PipelineStateProjectionStalled
				}
				if target.Verdict != tc.want || target.Recovered != tc.recovered || target.State != wantState {
					t.Fatalf("start=%s target=%+v want verdict=%s recovered=%v", start.Format(time.RFC3339), target, tc.want, tc.recovered)
				}
				signature := pipelineSlotResultSignature(*target)
				if reference == "" {
					reference = signature
				} else if signature != reference {
					t.Fatalf("query start changed slot judgment: start=%s signature=%s reference=%s", start.Format(time.RFC3339), signature, reference)
				}
			}
		})
	}
}

func baselineTestSlotResult(t *testing.T, ev pipelineJobEvaluation, key string) pipelineSlotResult {
	t.Helper()
	for i := range ev.Verdict.Slots {
		if ev.Verdict.Slots[i].Slot == key {
			return ev.Verdict.Slots[i]
		}
	}
	t.Fatalf("slot %s missing from evaluation: %+v", key, ev.Verdict)
	return pipelineSlotResult{}
}

func TestBaselineDateRegressionUsesMaximumEarlierDataDate(t *testing.T) {
	rt := func(v string) time.Time {
		t.Helper()
		parsed, err := time.Parse(time.RFC3339, v)
		if err != nil {
			t.Fatalf("parse time %s: %v", v, err)
		}
		return parsed
	}
	const job = "support_program_collection"
	definition := pipelineScheduledJobDefinitions[job]
	record := func(id string, slotTime time.Time, asOf string) PipelineJobJudgment {
		t.Helper()
		return baselineFixtureRecord(t, job, "support", "0 1 * * *", "Asia/Seoul",
			id, id+"-run", slotTime, slotTime.Add(10*time.Minute), "success", asOf, "")
	}
	baseline := record("baseline-regression-base", rt("2026-12-26T16:00:00Z"), "2026-12-26")
	first := record("baseline-regression-first", rt("2026-12-27T16:00:00Z"), "2026-12-27")
	second := record("baseline-regression-second", rt("2026-12-28T16:00:00Z"), "2026-12-25")
	third := record("baseline-regression-third", rt("2026-12-29T16:00:00Z"), "2026-12-26")
	ev := evaluateActiveJob(job, definition, []PipelineJobJudgment{baseline, first, second, third},
		rt("2026-12-27T00:00:00Z"), rt("2026-12-29T20:00:00Z"), rt("2026-12-29T20:00:00Z"))
	firstSlot := baselineTestSlotResult(t, ev, "20261227T1600Z")
	secondSlot := baselineTestSlotResult(t, ev, "20261228T1600Z")
	thirdSlot := baselineTestSlotResult(t, ev, "20261229T1600Z")
	if firstSlot.Verdict != pipelineVerdictHealthy {
		t.Fatalf("first slot setup verdict=%s want healthy: %+v", firstSlot.Verdict, firstSlot)
	}
	if secondSlot.Verdict != pipelineVerdictDataDateStalled {
		t.Fatalf("regressed second slot verdict=%s want stalled: %+v", secondSlot.Verdict, secondSlot)
	}
	if thirdSlot.Verdict != pipelineVerdictDataDateStalled || thirdSlot.State != PipelineStateDataDateStalled {
		t.Fatalf("third slot must compare against maximum earlier data date and stay stalled: %+v", thirdSlot)
	}
	t.Logf("baseline_date_regression first=%s second=%s third=%s third_reason=%s",
		firstSlot.Verdict, secondSlot.Verdict, thirdSlot.Verdict, thirdSlot.Reason)
}

func TestBaselineExcludesIneligibleEarlierSlots(t *testing.T) {
	rt := func(v string) time.Time {
		t.Helper()
		parsed, err := time.Parse(time.RFC3339, v)
		if err != nil {
			t.Fatalf("parse time %s: %v", v, err)
		}
		return parsed
	}
	const job = "support_program_collection"
	definition := pipelineScheduledJobDefinitions[job]
	record := func(id, runID string, slotTime, observed time.Time, outcome, asOf, failureRun string) PipelineJobJudgment {
		t.Helper()
		return baselineFixtureRecord(t, job, "support", "0 1 * * *", "Asia/Seoul", id, runID, slotTime, observed, outcome, asOf, failureRun)
	}
	now := rt("2026-12-29T20:00:00Z")
	t.Run("conflict", func(t *testing.T) {
		badA := record("conflict-bad-a", "conflict-bad-run-a", rt("2026-12-28T16:00:00Z"), rt("2026-12-28T16:30:00Z"), "success", "2026-12-28", "")
		badB := badA
		badB.JudgmentID = "conflict-bad-b"
		badB.Execution.FlowRunID = "conflict-bad-run-b"
		rows := int64(101)
		badB.Storage.Rows = &rows
		next := record("conflict-next", "conflict-next-run", rt("2026-12-29T16:00:00Z"), rt("2026-12-29T16:10:00Z"), "success", "2026-12-29", "")
		ev := evaluateActiveJob(job, definition, []PipelineJobJudgment{badA, badB, next},
			rt("2026-12-27T00:00:00Z"), now, now)
		badSlot := baselineTestSlotResult(t, ev, "20261228T1600Z")
		if badSlot.Verdict != pipelineVerdictExecutionUnknown || badSlot.State != PipelineStateUnknown {
			t.Fatalf("conflict slot setup verdict=%s state=%s: %+v", badSlot.Verdict, badSlot.State, badSlot)
		}
		nextSlot := baselineTestSlotResult(t, ev, "20261229T1600Z")
		if nextSlot.Verdict != pipelineVerdictDataDateBaselineMissing || nextSlot.State != PipelineStateUnknown {
			t.Fatalf("conflict slot leaked into baseline: next=%+v", nextSlot)
		}
		t.Logf("baseline_excluded conflict next=%s next_reason=%s", nextSlot.Verdict, nextSlot.Reason)
	})
	t.Run("recovery_link_missing", func(t *testing.T) {
		baseline := record("linkmissing-base", "linkmissing-base-run", rt("2026-12-27T16:00:00Z"), rt("2026-12-27T16:10:00Z"), "success", "2026-12-27", "")
		failure := record("linkmissing-failure", "linkmissing-failure-run", rt("2026-12-28T16:00:00Z"), rt("2026-12-28T16:20:00Z"), "failed", "", "")
		unlinked := record("linkmissing-unlinked", "linkmissing-unlinked-run", rt("2026-12-28T16:00:00Z"), rt("2026-12-28T16:30:00Z"), "success", "2026-12-28", "")
		next := record("linkmissing-next", "linkmissing-next-run", rt("2026-12-29T16:00:00Z"), rt("2026-12-29T16:10:00Z"), "success", "2026-12-28", "")
		ev := evaluateActiveJob(job, definition, []PipelineJobJudgment{baseline, failure, unlinked, next},
			rt("2026-12-26T12:00:00Z"), now, now)
		badSlot := baselineTestSlotResult(t, ev, "20261228T1600Z")
		if badSlot.Verdict != pipelineVerdictRecoveryLinkMissing || badSlot.State != PipelineStateUnknown {
			t.Fatalf("recovery-link-missing slot setup verdict=%s state=%s: %+v", badSlot.Verdict, badSlot.State, badSlot)
		}
		nextSlot := baselineTestSlotResult(t, ev, "20261229T1600Z")
		if nextSlot.Verdict != pipelineVerdictHealthy {
			t.Fatalf("recovery-link-missing slot leaked into baseline: next=%+v", nextSlot)
		}
		t.Logf("baseline_excluded recovery_link_missing next=%s", nextSlot.Verdict)
	})
	t.Run("claim_unknown", func(t *testing.T) {
		failure := record("claimunknown-failure", "claimunknown-failure-run", rt("2026-12-28T16:00:00Z"), rt("2026-12-28T16:20:00Z"), "failed", "", "")
		recovery := record("claimunknown-recovery", "claimunknown-recovery-run", rt("2026-12-28T16:00:00Z"), rt("2026-12-28T16:30:00Z"), "success", "2026-12-28", "claimunknown-failure-run")
		next := record("claimunknown-next", "claimunknown-next-run", rt("2026-12-29T16:00:00Z"), rt("2026-12-29T16:10:00Z"), "success", "2026-12-29", "")
		ev := evaluateActiveJob(job, definition, []PipelineJobJudgment{failure, recovery, next},
			rt("2026-12-27T00:00:00Z"), now, now)
		badSlot := baselineTestSlotResult(t, ev, "20261228T1600Z")
		if badSlot.Verdict != pipelineVerdictRecoveryStorageUnverified || badSlot.State != PipelineStateUnknown {
			t.Fatalf("unknown claim slot setup verdict=%s state=%s: %+v", badSlot.Verdict, badSlot.State, badSlot)
		}
		nextSlot := baselineTestSlotResult(t, ev, "20261229T1600Z")
		if nextSlot.Verdict != pipelineVerdictDataDateBaselineMissing || nextSlot.State != PipelineStateUnknown {
			t.Fatalf("unknown claim slot leaked into baseline: next=%+v", nextSlot)
		}
		t.Logf("baseline_excluded claim_unknown next=%s next_reason=%s", nextSlot.Verdict, nextSlot.Reason)
	})
}

func TestBaselineExcludesPreActivationWindowSeed(t *testing.T) {
	rt := func(v string) time.Time {
		t.Helper()
		parsed, err := time.Parse(time.RFC3339, v)
		if err != nil {
			t.Fatalf("parse time %s: %v", v, err)
		}
		return parsed
	}
	const job = "support_program_collection"
	definition := pipelineScheduledJobDefinitions[job]
	// The fixture schedule activates at 2026-12-23T07:21:00Z. A complete slot
	// observed before activation must not seed the window-start baseline.
	preActivation := baselineFixtureRecord(t, job, "support", "0 1 * * *", "Asia/Seoul",
		"preactivation-seed", "preactivation-seed-run", rt("2026-12-22T16:00:00Z"), rt("2026-12-22T16:10:00Z"),
		"success", "2026-12-22", "")
	target := baselineFixtureRecord(t, job, "support", "0 1 * * *", "Asia/Seoul",
		"preactivation-target", "preactivation-target-run", rt("2026-12-24T16:00:00Z"), rt("2026-12-24T16:10:00Z"),
		"success", "2026-12-24", "")
	now := rt("2026-12-24T20:00:00Z")
	start := rt("2026-12-24T04:00:00Z")
	ev := evaluateActiveJob(job, definition, []PipelineJobJudgment{preActivation, target}, start, now, now)
	targetSlot := baselineTestSlotResult(t, ev, "20261224T1600Z")
	if targetSlot.Verdict != pipelineVerdictDataDateBaselineMissing || targetSlot.State != PipelineStateUnknown {
		t.Fatalf("pre-activation slot became baseline for start=%s: %+v", start.Format(time.RFC3339), targetSlot)
	}
	t.Logf("baseline_pre_activation_excluded start=%s verdict=%s reason=%s", start.Format(time.RFC3339), targetSlot.Verdict, targetSlot.Reason)
}

func TestHistoryQueryIncludingPreActivationStart(t *testing.T) {
	rt := func(v string) time.Time {
		t.Helper()
		parsed, err := time.Parse(time.RFC3339, v)
		if err != nil {
			t.Fatalf("parse time %s: %v", v, err)
		}
		return parsed
	}
	const job = "support_program_collection"
	definition := pipelineScheduledJobDefinitions[job]
	preActivation := baselineFixtureRecord(t, job, "support", "0 1 * * *", "Asia/Seoul",
		"history-preactivation-seed", "history-preactivation-seed-run", rt("2026-12-22T16:00:00Z"), rt("2026-12-22T16:10:00Z"),
		"success", "2026-12-22", "")
	target := baselineFixtureRecord(t, job, "support", "0 1 * * *", "Asia/Seoul",
		"history-preactivation-target", "history-preactivation-target-run", rt("2026-12-24T16:00:00Z"), rt("2026-12-24T16:10:00Z"),
		"success", "2026-12-24", "")
	rows := []PipelineJobJudgment{preActivation, target}
	now := rt("2026-12-24T20:00:00Z")
	earlyFrom := rt("2026-12-21T00:00:00Z")
	earlyHistory := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "support", From: earlyFrom, To: now, Limit: 100}, rows, now)
	validateHistoryDocument(t, earlyHistory)
	sawEarlySpecial := false
	var earlyTarget *PipelineJobHistoryEvent
	for i := range earlyHistory.Events {
		event := earlyHistory.Events[i]
		if event.Verdict == pipelineVerdictScheduleHistoryUnknown {
			sawEarlySpecial = true
		}
		if event.Slot == "20261224T1600Z" {
			copyEvent := event
			earlyTarget = &copyEvent
		}
	}
	if !sawEarlySpecial {
		t.Fatalf("early-start history missing pre-existing schedule_history_unknown marker: %+v", earlyHistory.Events)
	}
	if earlyTarget == nil || earlyTarget.Verdict != pipelineVerdictDataDateBaselineMissing {
		t.Fatalf("post-activation slot history should remain visible and baseline-missing: events=%+v", earlyHistory.Events)
	}
	afterFrom := rt("2026-12-24T04:00:00Z")
	afterHistory := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "support", From: afterFrom, To: now, Limit: 100}, rows, now)
	validateHistoryDocument(t, afterHistory)
	sawAfterSpecial := false
	var afterTarget *PipelineJobHistoryEvent
	for i := range afterHistory.Events {
		event := afterHistory.Events[i]
		if event.Verdict == pipelineVerdictScheduleHistoryUnknown {
			sawAfterSpecial = true
		}
		if event.Slot == "20261224T1600Z" {
			copyEvent := event
			afterTarget = &copyEvent
		}
	}
	if sawAfterSpecial {
		t.Fatalf("known-schedule-start history unexpectedly reported schedule_history_unknown: %+v", afterHistory.Events)
	}
	if afterTarget == nil || afterTarget.Verdict != earlyTarget.Verdict || afterTarget.EventType != earlyTarget.EventType {
		t.Fatalf("query start changed post-activation slot history: early=%+v after=%+v", earlyTarget, afterTarget)
	}
	earlyActive := evaluateActiveJob(job, definition, rows, earlyFrom, now, now)
	if !earlyActive.Verdict.PreStartHistoryUnknown || earlyActive.Verdict.ObservationStartedAt.IsZero() || len(earlyActive.Verdict.Slots) == 0 {
		t.Fatalf("early active job status lost post-start slots or pre-start marker: %+v", earlyActive.Verdict)
	}
	earlyActiveSlot := baselineTestSlotResult(t, earlyActive, "20261224T1600Z")
	if earlyActiveSlot.Verdict != afterTarget.Verdict {
		t.Fatalf("early active post-start slot differs from history: active=%+v history=%+v", earlyActiveSlot, afterTarget)
	}
	afterActive := evaluateActiveJob(job, definition, rows, afterFrom, now, now)
	afterActiveSlot := baselineTestSlotResult(t, afterActive, "20261224T1600Z")
	if afterActiveSlot.Verdict != afterTarget.Verdict {
		t.Fatalf("active/history post-activation disagreement: active=%+v history=%+v", afterActiveSlot, afterTarget)
	}
	t.Logf("history_preactivation_start early_events=%d early_summary=%+v early_target=%s/%s after_events=%d after_summary=%+v after_target=%s/%s early_active=%s/%d prestart=%t short=%t after_active=%s",
		len(earlyHistory.Events), earlyHistory.SlotSummary, earlyTarget.Verdict, earlyTarget.EventType,
		len(afterHistory.Events), afterHistory.SlotSummary, afterTarget.Verdict, afterTarget.EventType,
		earlyActive.Verdict.Verdict, len(earlyActive.Verdict.Slots), earlyActive.Verdict.PreStartHistoryUnknown, earlyActive.Verdict.ObservationPeriodShort, afterActiveSlot.Verdict)
}
