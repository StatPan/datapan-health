package health

import (
	"math/rand"
	"strings"
	"testing"
	"time"
)

func kosisBaselineRecord(t *testing.T) PipelineJobJudgment {
	t.Helper()
	return parseSynthetic(t, map[string]any{
		"judgment_id": "kosis-sequence-baseline", "job": "kosis_industry_collection",
		"flow_name": "datapan-job-kosis_industry_collection", "deployment_name": "kosis_industry_collection",
		"domain": "macro", "slot": "20261224T0000Z", "observed_at": "2026-12-24T00:10:00Z",
		"execution": map[string]any{
			"flow_run_id": "kosis-sequence-baseline-run", "state_name": "Completed", "state_type": "COMPLETED",
			"outcome": "success", "scheduled_for": "2026-12-24T00:00:00Z", "started_at": "2026-12-24T00:00:00Z",
			"ended_at": "2026-12-24T00:05:00Z", "auto_scheduled": true,
		},
		"storage": map[string]any{
			"status": "verified", "receipt_kind": "publish", "receipt_sha256": strings.Repeat("1", 64),
			"stored_at": "2026-12-24T00:09:00Z", "rows": int64(312), "location_class": "hf_bucket",
			"expected_outputs": int64(1), "complete_outputs": int64(1), "zero_row_outputs": int64(0),
		},
		"data": map[string]any{"as_of": "2026-12-24", "as_of_basis": "manifest.asof", "row_count": int64(312)},
		"schedule": map[string]any{
			"cron": "0 9 28-31 * *", "timezone": "Asia/Seoul", "approved_state": "active",
			"deployment_paused": false, "schedule_active": true, "lifecycle": "activated", "activated_at": "2026-12-23T07:21:00Z",
		},
		"validity": map[string]any{
			"freshness_valid_until": "2026-12-31T00:10:00Z", "grace_seconds": int64(7200),
			"next_scheduled_at": "2026-12-28T00:00:00Z",
		},
	})
}

func kosisCheckOnlyRecord(t *testing.T, runID, observedAt string) PipelineJobJudgment {
	t.Helper()
	return parseSynthetic(t, map[string]any{
		"judgment_id": "kosis-check-only-" + runID, "job": "kosis_industry_collection",
		"flow_name": "datapan-job-kosis_industry_collection", "deployment_name": "kosis_industry_collection",
		"domain": "macro", "slot": "20261231T0000Z", "observed_at": observedAt,
		"verdict": "not_applied",
		"execution": map[string]any{
			"flow_run_id": runID, "state_name": "Completed", "state_type": "COMPLETED",
			"outcome": "unknown", "scheduled_for": "2026-12-31T00:00:00Z", "started_at": observedAt,
			"ended_at": observedAt, "auto_scheduled": false,
		},
		"storage": map[string]any{
			"status": "verified", "receipt_kind": "publish", "receipt_sha256": strings.Repeat("2", 64),
			"stored_at": observedAt, "rows": int64(312), "location_class": "hf_bucket",
			"expected_outputs": int64(1), "complete_outputs": int64(1), "zero_row_outputs": int64(0),
		},
		"data": map[string]any{"as_of": "2026-12-31", "as_of_basis": "manifest.asof", "row_count": int64(312)},
		"schedule": map[string]any{
			"cron": "0 9 28-31 * *", "timezone": "Asia/Seoul", "approved_state": "active",
			"deployment_paused": false, "schedule_active": true, "lifecycle": "activated", "activated_at": "2026-12-23T07:21:00Z",
		},
		"validity": map[string]any{
			"freshness_valid_until": "2027-01-08T20:43:05Z", "grace_seconds": int64(7200),
			"next_scheduled_at": "2027-01-28T00:00:00Z",
		},
	})
}

// Provenance note for kosis-recovery-replay-sequence-20270101.reconstructed.json:
// this is reconstructed regression data, not raw flow-produced output. Only the
// check-only record matches the data evidence record; the failure, recovery,
// and three replay records were rebuilt by script from evidence summary
// values. The rebuilt rows' replay execution IDs, observation/execution
// timestamps, and rebuilt judgment hashes are locally generated test values;
// kosisBaselineRecord below is also synthetic. Raw stored flow records must be
// added later as a separate byte-preserving test; until then the
// production-to-reader integration is unconfirmed.
func TestKosisReconstructedSequenceCheckOnlyStorageReuseAndReconfirmation(t *testing.T) {
	records, _ := loadJobJudgmentFixture(t, "kosis-recovery-replay-sequence-20270101.reconstructed.json")
	if len(records) != 6 {
		t.Fatalf("reconstructed sequence fixture records=%d", len(records))
	}
	baseline := kosisBaselineRecord(t)
	def := pipelineScheduledJobDefinitions["kosis_industry_collection"]
	now := reviewFixedTime(t, "2027-01-01T21:00:00Z")
	from := now.Add(-pipelineJobStatusLookback)
	slotKey := "20261231T0000Z"
	findSlot := func(ev pipelineJobEvaluation) *pipelineSlotResult {
		for i := range ev.Verdict.Slots {
			if ev.Verdict.Slots[i].Slot == slotKey {
				return &ev.Verdict.Slots[i]
			}
		}
		return nil
	}
	evalRows := func(rows []PipelineJobJudgment) (pipelineJobEvaluation, PipelineJobHistoryDocument) {
		ev := evaluateActiveJob("kosis_industry_collection", def, rows, from, now, now)
		if ev.Verdict.Verdict == "" {
			t.Fatalf("evaluation verdict missing: %+v", ev)
		}
		hist := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "macro", From: from, To: now, Limit: 500}, rows, now)
		validateHistoryDocument(t, hist)
		return ev, hist
	}
	// ① failure: recovered stays 0.
	step1 := []PipelineJobJudgment{baseline, records[0]}
	_, hist1 := evalRows(step1)
	if hist1.SlotSummary.Recovered != 0 {
		t.Fatalf("failure step recovered=%d", hist1.SlotSummary.Recovered)
	}
	recoveredSequence := []int{hist1.SlotSummary.Recovered}
	// ② check-only (verdict=not_applied, outcome=unknown) is neutral, so the
	// slot remains failed and recovered stays 0.
	step12 := []PipelineJobJudgment{baseline, records[0], records[1]}
	ev12, hist12 := evalRows(step12)
	recoveredSequence = append(recoveredSequence, hist12.SlotSummary.Recovered)
	slot12 := findSlot(ev12)
	if slot12 == nil {
		t.Fatalf("step2 slot missing: %+v", ev12.Verdict)
	}
	if slot12.Verdict != pipelineVerdictExecutionFailed || ev12.Verdict.RecoveredSlots != 0 || hist12.SlotSummary.Recovered != 0 {
		t.Fatalf("check-only must not replace failure or count as recovery: slot=%+v eval=%+v history=%+v", slot12, ev12.Verdict, hist12.SlotSummary)
	}
	for _, event := range hist12.Events {
		if event.Slot == slotKey && event.Verdict == pipelineVerdictStorageVerifiedExecutionUnknown {
			t.Fatalf("check-only observation leaked as an execution event: %+v", event)
		}
	}
	// ③ stored-reuse recovery with stored_at before recovery execution end:
	// evidence confirms the reused stored artifact, so recovered becomes 1.
	step3 := append(append([]PipelineJobJudgment(nil), step12...), records[2])
	ev3, hist3 := evalRows(step3)
	slot3 := findSlot(ev3)
	if slot3 == nil || slot3.Verdict != pipelineVerdictRecovered || !slot3.Recovered || slot3.RecoveryLink != "confirmed" || slot3.OriginalSlotStorage != "confirmed" {
		t.Fatalf("stored-reuse recovery not confirmed: slot=%+v verdict=%+v", slot3, ev3.Verdict)
	}
	if ev3.Verdict.RecoveredSlots != 1 || hist3.SlotSummary.Recovered != 1 || hist3.SlotSummary.MissingExecutionFilled != 0 {
		t.Fatalf("stored-reuse recovery counts: eval=%+v history=%+v", ev3.Verdict, hist3.SlotSummary)
	}
	recoveredSequence = append(recoveredSequence, hist3.SlotSummary.Recovered)
	// ④ replay and concurrent re-confirmation successes without a new recovery
	// link keep the recovered state and count at 1.
	step4 := append(append([]PipelineJobJudgment(nil), step3...), records[3], records[4], records[5])
	ev4, hist4 := evalRows(step4)
	slot4 := findSlot(ev4)
	if slot4 == nil || slot4.Verdict != pipelineVerdictRecovered || !slot4.Recovered || slot4.RecoveryLink != "confirmed" || slot4.OriginalSlotStorage != "confirmed" {
		t.Fatalf("reconfirmation downgraded recovered slot: slot=%+v verdict=%+v", slot4, ev4.Verdict)
	}
	if ev4.Verdict.RecoveredSlots != 1 || hist4.SlotSummary.Recovered != 1 {
		t.Fatalf("reconfirmation changed recovered count: eval=%+v history=%+v", ev4.Verdict, hist4.SlotSummary)
	}
	recoveredSequence = append(recoveredSequence, hist4.SlotSummary.Recovered)
	if got := stringMustJSON(t, recoveredSequence); got != "[0,0,1,1]" {
		t.Fatalf("reconstructed sequence recovered counts=%s", got)
	}
	for _, event := range hist4.Events {
		if event.Slot == slotKey && (event.Verdict == pipelineVerdictRecoveryLinkMissing || event.Verdict == pipelineVerdictRecoveryStorageUnverified) {
			t.Fatalf("reconfirmation produced downgrade event: %+v", event)
		}
	}
	// A later check-only run is neutral and keeps the recovered state.
	extraCheck := kosisCheckOnlyRecord(t, "kosis-check-only-after-recovery", "2027-01-01T20:43:05Z")
	evCheck, _ := evalRows(append(append([]PipelineJobJudgment(nil), step4...), extraCheck))
	if slotCheck := findSlot(evCheck); slotCheck == nil || slotCheck.Verdict != pipelineVerdictRecovered || evCheck.Verdict.RecoveredSlots != 1 {
		t.Fatalf("check-only after recovery changed state: slot=%+v eval=%+v", slotCheck, evCheck.Verdict)
	}
	// A later failure or storage defect observed after recovery downgrades it.
	laterFailure := records[0]
	laterFailure.JudgmentID = "kosis-later-failure"
	laterFailure.Execution.FlowRunID = "kosis-later-failure-run"
	laterFailure.Failure = &PipelineJobFailure{OriginalExecutionID: "kosis-later-failure-run", Classification: "provider_unavailable", Reason: "collection failed source_http_error"}
	laterFailure.ObservedAt = reviewFixedTime(t, "2027-01-01T20:44:00Z")
	evFail, histFail := evalRows(append(append([]PipelineJobJudgment(nil), step4...), laterFailure))
	if slotFail := findSlot(evFail); slotFail == nil || slotFail.Verdict != pipelineVerdictExecutionFailed || slotFail.Recovered || evFail.Verdict.RecoveredSlots != 0 || histFail.SlotSummary.Recovered != 0 {
		t.Fatalf("later failure did not downgrade recovered slot: slot=%+v eval=%+v history=%+v", slotFail, evFail.Verdict, histFail.SlotSummary)
	}
	laterDefect := records[3]
	laterDefect.JudgmentID = "kosis-later-storage-defect"
	laterDefect.Execution.FlowRunID = "kosis-later-storage-defect-run"
	laterDefect.ObservedAt = reviewFixedTime(t, "2027-01-01T20:44:00Z")
	laterDefect.Storage.Status = pipelineStorageMissing
	laterDefect.Storage.StoredAt = nil
	laterDefect.Storage.ReceiptSHA256 = ""
	evDefect, histDefect := evalRows(append(append([]PipelineJobJudgment(nil), step4...), laterDefect))
	if slotDefect := findSlot(evDefect); slotDefect == nil || slotDefect.Verdict != pipelineVerdictExecutionSucceededStorageMissing || slotDefect.Recovered || evDefect.Verdict.RecoveredSlots != 0 || histDefect.SlotSummary.Recovered != 0 {
		t.Fatalf("later storage defect did not downgrade recovered slot: slot=%+v eval=%+v history=%+v", slotDefect, evDefect.Verdict, histDefect.SlotSummary)
	}
}

func TestIndependentBaselineReobservationGate(t *testing.T) {
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	now := rt("2027-01-04T01:00:00Z")
	from := now.Add(-pipelineJobStatusLookback)
	current := []PipelineJobJudgment{}
	var repeat PipelineJobJudgment
	for cycle := rt("2026-12-26T06:00:00Z"); ; cycle = cycle.Add(6 * time.Hour) {
		scheduled := cycle.Add(8*time.Hour + 30*time.Minute)
		observed := scheduled.Add(20 * time.Minute)
		if observed.After(now) {
			break
		}
		id := "ind-weather-" + cycle.Format("20060102T1504Z")
		asOf := scheduled.Format("2006-01-02")
		if scheduled.Equal(rt("2026-12-28T02:30:00Z")) {
			asOf = "2026-12-27"
		}
		rec := parseSynthetic(t, map[string]any{
			"judgment_id": id, "job": "weather_ecmwf_forecast_collection", "flow_name": "datapan-job-weather_ecmwf_forecast_collection", "deployment_name": "weather_ecmwf_forecast_collection", "domain": "weather",
			"slot": cycle.Format("20060102T1504Z"), "observed_at": observed.Format(time.RFC3339),
			"execution": map[string]any{"flow_run_id": id, "outcome": "success", "scheduled_for": scheduled.Format(time.RFC3339), "started_at": scheduled.Format(time.RFC3339), "ended_at": scheduled.Add(5 * time.Minute).Format(time.RFC3339), "auto_scheduled": true},
			"storage":   map[string]any{"status": "verified", "receipt_kind": "publish", "receipt_sha256": strings.Repeat("a", 64), "stored_at": observed.Add(-time.Minute).Format(time.RFC3339), "rows": 900, "location_class": "hf_bucket", "expected_outputs": 3, "complete_outputs": 3, "zero_row_outputs": 0},
			"data":      map[string]any{"as_of": asOf, "as_of_basis": "synthetic_unit", "row_count": 900, "reference_times": []string{cycle.Format(time.RFC3339)}},
			"schedule":  map[string]any{"cron": "30 2,8,14,20 * * *", "timezone": "UTC", "approved_state": "active", "deployment_paused": false, "schedule_active": true, "lifecycle": "activated", "activated_at": "2026-12-23T07:21:00Z"},
			"validity":  map[string]any{"freshness_valid_until": observed.Add(36 * time.Hour).Format(time.RFC3339), "grace_seconds": 7200, "next_scheduled_at": scheduled.Add(6 * time.Hour).Format(time.RFC3339)},
		})
		current = append(current, rec)
		if len(current) == 1 {
			repeat = rec
		}
	}
	repeat.JudgmentID = "ind-weather-baseline-reobserve"
	repeat.ObservedAt = rt("2026-12-27T23:00:00Z")
	variants := [][]PipelineJobJudgment{current, append(append([]PipelineJobJudgment{}, current...), repeat)}
	gates := []bool{}
	states := []string{}
	histories := []PipelineJobHistoryDocument{}
	for _, rows := range variants {
		doc := EvaluatePipelineJobFreshness(rows, nil, now)
		validateStatusDocument(t, doc)
		gate := EvaluatePipelineReleaseGate(doc, []string{"weather"})
		h := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "weather", From: from, To: now, Limit: 200}, rows, now)
		validateHistoryDocument(t, h)
		gates = append(gates, gate.GatePassed)
		for _, d := range doc.Domains {
			if d.Domain == "weather" {
				states = append(states, d.State+":"+d.Reason)
			}
		}
		histories = append(histories, h)
		t.Logf("gate=%v state=%v summary=%+v", gate.GatePassed, states[len(states)-1], h.SlotSummary)
	}
	if gates[0] != gates[1] || states[0] != states[1] || stringMustJSON(t, histories[0]) != stringMustJSON(t, histories[1]) {
		t.Fatalf("unchanged older execution reobservation changed verdict/gate/history: gates=%v states=%v", gates, states)
	}
}
func TestIndependentRepeatedTransition(t *testing.T) {
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	base := researchTestRecord(t, "20261225T0600Z", rt("2026-12-25T06:00:00Z"), rt("2026-12-25T06:40:00Z"), "ind-base", "success", "2026-12-25", 500, nil)
	pending := researchTestRecord(t, "20261226T0600Z", rt("2026-12-26T06:00:00Z"), rt("2026-12-26T06:15:00Z"), "ind-run", "success", "2026-12-26", 500, map[string]any{
		"judgment_id": "ind-storage-unknown",
		"storage":     map[string]any{"status": "unknown"},
		"data":        map[string]any{"as_of": nil, "as_of_basis": nil, "row_count": nil},
	})
	verified := researchTestRecord(t, "20261226T0600Z", rt("2026-12-26T06:00:00Z"), rt("2026-12-26T06:40:00Z"), "ind-run", "success", "2026-12-26", 500, nil)
	again := pending
	again.JudgmentID = "ind-storage-unknown-again"
	again.ObservedAt = rt("2026-12-26T06:50:00Z")
	from, to := rt("2026-12-26T00:00:00Z"), rt("2026-12-26T07:00:00Z")
	rows := []PipelineJobJudgment{again, base, verified, pending}
	h := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: to, Limit: 100}, rows, to)
	validateHistoryDocument(t, h)
	n := normalizePipelineJobExecutions(rows, "research_paper_collection", from, to, to)
	if len(n) != 2 || len(n[1].Transitions) != 3 {
		t.Fatalf("fixture normalization: executions=%d", len(n))
	}
	actual := []string{}
	for _, e := range h.Events {
		if e.Slot == "20261226T0600Z" {
			actual = append(actual, e.ObservedAt+" "+e.Verdict)
		}
	}
	t.Logf("normalized transitions=%d current=%s summary=%+v history=%v", len(n[1].Transitions), n[1].Current.Storage.Status, h.SlotSummary, actual)
	if len(actual) != 3 {
		t.Fatalf("three actual transitions (unknown, verified, unknown) expected, got %v", actual)
	}
}
func TestIndependentEarlierRecoveryTransitionMeaning(t *testing.T) {
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	base := researchTestRecord(t, "20261225T0600Z", rt("2026-12-25T06:00:00Z"), rt("2026-12-25T06:40:00Z"), "ind-rec-base", "success", "2026-12-25", 500, nil)
	failed := researchTestRecord(t, "20261226T0600Z", rt("2026-12-26T06:00:00Z"), rt("2026-12-26T06:40:00Z"), "ind-orig", "failed", "", 0, nil)
	done := researchTestRecord(t, "20261226T0900Z", rt("2026-12-26T09:00:00Z"), rt("2026-12-26T09:10:00Z"), "ind-recovery", "success", "2026-12-26", 500, map[string]any{
		"recovery": map[string]any{"recovery_execution_id": "ind-recovery", "original_failure_execution_id": "ind-orig", "original_slot": "20261226T0600Z", "stored_original_slot": "20261226T0600Z"},
	})
	later := researchTestRecord(t, "20261226T0900Z", rt("2026-12-26T09:00:00Z"), rt("2026-12-26T09:20:00Z"), "ind-recovery", "success", "2026-12-26", 500, map[string]any{
		"judgment_id": "ind-recovery-later",
		"storage":     map[string]any{"status": "unknown"},
		"data":        map[string]any{"as_of": nil, "as_of_basis": nil, "row_count": nil},
		"recovery":    map[string]any{"recovery_execution_id": "ind-recovery", "original_failure_execution_id": "ind-orig", "original_slot": "20261226T0600Z", "stored_original_slot": "20261226T0600Z"},
	})
	from := rt("2026-12-26T00:00:00Z")
	now := rt("2026-12-26T10:00:00Z")
	rows := []PipelineJobJudgment{base, failed, done, later}
	a := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: done.ObservedAt, Limit: 100}, rows, now)
	b := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: now, Limit: 100}, rows, now)
	validateHistoryDocument(t, a)
	validateHistoryDocument(t, b)
	lookup := func(h PipelineJobHistoryDocument) PipelineJobHistoryEvent {
		for _, e := range h.Events {
			if e.ObservedAt == done.ObservedAt.Format(time.RFC3339) {
				return e
			}
		}
		return PipelineJobHistoryEvent{}
	}
	short, long := lookup(a), lookup(b)
	t.Logf("short window verdict=%s link=%s storage=%s reflection=%s; long window verdict=%s link=%s storage=%s reflection=%s", short.Verdict, short.RecoveryLink, short.OriginalSlotStorage, short.ServiceReflection, long.Verdict, long.RecoveryLink, long.OriginalSlotStorage, long.ServiceReflection)
	if short.Verdict != pipelineVerdictRecovered || stringMustJSON(t, short) != stringMustJSON(t, long) {
		t.Fatalf("past recovery event is changed by later observation in same execution")
	}
}

func TestReview220JudgmentPrinciplesRandomizedAndBoundary(t *testing.T) {
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	now := rt("2027-01-01T21:00:00Z")
	from := now.Add(-pipelineJobStatusLookback)
	reconstructedRecords, _ := loadJobJudgmentFixture(t, "kosis-recovery-replay-sequence-20270101.reconstructed.json")
	kosisBaseline := kosisBaselineRecord(t)
	records := append([]PipelineJobJudgment{kosisBaseline}, reconstructedRecords...)

	// Research return-to-prior-state execution and recovery transition execution.
	researchBase := researchTestRecord(t, "20261227T0600Z", rt("2026-12-27T06:00:00Z"), rt("2026-12-27T06:40:00Z"), "rand-research-base", "success", "2026-12-27", 500, nil)
	pending := researchTestRecord(t, "20261228T0600Z", rt("2026-12-28T06:00:00Z"), rt("2026-12-28T06:15:00Z"), "rand-return-run", "success", "2026-12-28", 500, map[string]any{
		"judgment_id": "rand-pending", "storage": map[string]any{"status": "unknown"},
		"data": map[string]any{"as_of": nil, "as_of_basis": nil, "row_count": nil},
	})
	verified := researchTestRecord(t, "20261228T0600Z", rt("2026-12-28T06:00:00Z"), rt("2026-12-28T06:40:00Z"), "rand-return-run", "success", "2026-12-28", 500, map[string]any{"judgment_id": "rand-verified"})
	again := pending
	again.JudgmentID = "rand-pending-again"
	again.ObservedAt = rt("2026-12-28T06:50:00Z")
	researchFailed := researchTestRecord(t, "20261229T0600Z", rt("2026-12-29T06:00:00Z"), rt("2026-12-29T06:40:00Z"), "rand-rec-orig", "failed", "", 0, nil)
	recoveryDone := researchTestRecord(t, "20261229T0900Z", rt("2026-12-29T09:00:00Z"), rt("2026-12-29T09:10:00Z"), "rand-rec-run", "success", "2026-12-29", 500, map[string]any{
		"judgment_id": "rand-rec-done",
		"recovery": map[string]any{
			"recovery_execution_id": "rand-rec-run", "original_failure_execution_id": "rand-rec-orig",
			"original_slot": "20261229T0600Z", "stored_original_slot": "20261229T0600Z",
		},
	})
	recoveryLater := researchTestRecord(t, "20261229T0900Z", rt("2026-12-29T09:00:00Z"), rt("2026-12-29T09:20:00Z"), "rand-rec-run", "success", "2026-12-29", 500, map[string]any{
		"judgment_id": "rand-rec-later", "storage": map[string]any{"status": "unknown"},
		"data": map[string]any{"as_of": nil, "as_of_basis": nil, "row_count": nil},
		"recovery": map[string]any{
			"recovery_execution_id": "rand-rec-run", "original_failure_execution_id": "rand-rec-orig",
			"original_slot": "20261229T0600Z", "stored_original_slot": "20261229T0600Z",
		},
	})
	futureRecord := reconstructedRecords[0]
	futureRecord.JudgmentID = "rand-future-observation"
	futureRecord.ObservedAt = now.Add(time.Hour)
	records = append(records, researchBase, pending, verified, again, researchFailed, recoveryDone, recoveryLater, futureRecord)

	statusProjection := func(doc PipelineFreshnessStatusDocument) string {
		projection := doc
		projection.ReceiptReportedAt = nil
		return stringMustJSON(t, projection)
	}
	canonicalStatus := EvaluatePipelineJobFreshness(records, nil, now)
	canonicalGate := EvaluatePipelineReleaseGate(canonicalStatus, []string{"macro", "research", "weather"})
	histories := map[string]PipelineJobHistoryDocument{}
	for _, domain := range []string{"macro", "research", "weather"} {
		doc := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: domain, From: from, To: now, Limit: 500}, records, now)
		validateHistoryDocument(t, doc)
		histories[domain] = doc
	}
	projectionOf := func() string {
		return stringMustJSON(t, map[string]any{
			"status":   statusProjection(EvaluatePipelineJobFreshness(records, nil, now)),
			"gate":     stringMustJSON(t, EvaluatePipelineReleaseGate(EvaluatePipelineJobFreshness(records, nil, now), []string{"macro", "research", "weather"})),
			"macro":    stringMustJSON(t, EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "macro", From: from, To: now, Limit: 500}, records, now)),
			"research": stringMustJSON(t, EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: now, Limit: 500}, records, now)),
			"weather":  stringMustJSON(t, EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "weather", From: from, To: now, Limit: 500}, records, now)),
		})
	}
	canonical := projectionOf()
	// Principle 4: random input order does not change latest status, history,
	// counts, or gate.
	for seed := int64(1); seed <= 30; seed++ {
		shuffled := append([]PipelineJobJudgment(nil), records...)
		rng := rand.New(rand.NewSource(seed))
		rng.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
		records = shuffled
		if got := projectionOf(); got != canonical {
			t.Fatalf("seed %d shuffled order changed output", seed)
		}
		records = append([]PipelineJobJudgment(nil), shuffled...)
	}
	// Restore canonical order by re-reading the deterministic inputs.
	records = append([]PipelineJobJudgment{kosisBaseline}, reconstructedRecords...)
	records = append(records, researchBase, pending, verified, again, researchFailed, recoveryDone, recoveryLater, futureRecord)

	// Principle 1: re-observing unchanged states (even later) changes state,
	// data-date stall judgment, counts, history, or gate; only receipt time may
	// reflect the newer observation.
	repeated := append([]PipelineJobJudgment(nil), records...)
	for _, idx := range []int{1, 3, 4, 6} { // kosis failure, check-only, recovery, replay
		copyRecord := records[idx]
		copyRecord.JudgmentID = copyRecord.JudgmentID + "-repeat"
		copyRecord.ObservedAt = copyRecord.ObservedAt.Add(30 * time.Second)
		repeated = append(repeated, copyRecord)
	}
	for _, copyRecord := range []PipelineJobJudgment{pending, verified, again, recoveryDone, recoveryLater} {
		copyRecord.JudgmentID += "-repeat"
		copyRecord.ObservedAt = copyRecord.ObservedAt.Add(30 * time.Second)
		repeated = append(repeated, copyRecord)
	}
	repeatedStatus := EvaluatePipelineJobFreshness(repeated, nil, now)
	if statusProjection(repeatedStatus) != statusProjection(canonicalStatus) {
		t.Fatalf("reobservation changed freshness status: %s vs %s", statusProjection(repeatedStatus), statusProjection(canonicalStatus))
	}
	if stringMustJSON(t, EvaluatePipelineReleaseGate(repeatedStatus, []string{"macro", "research", "weather"})) != stringMustJSON(t, canonicalGate) {
		t.Fatalf("reobservation changed release gate")
	}
	for _, domain := range []string{"macro", "research", "weather"} {
		doc := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: domain, From: from, To: now, Limit: 500}, repeated, now)
		if stringMustJSON(t, doc) != stringMustJSON(t, histories[domain]) {
			t.Fatalf("reobservation changed %s history", domain)
		}
	}

	// Principle 2: extending the query end time does not change transitions
	// already emitted at or before the shorter boundary, including recovery
	// link and original-slot storage confirmation.
	macroFull := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "macro", From: from, To: now, Limit: 500}, records, now)
	validateHistoryDocument(t, macroFull)
	cutoffs := []time.Time{
		rt("2027-01-01T20:42:54Z"), rt("2027-01-01T20:42:56Z"), rt("2027-01-01T20:42:57Z"),
		rt("2027-01-01T20:42:58Z"), rt("2027-01-01T20:42:59Z"), rt("2027-01-01T20:43:00Z"),
	}
	sawRecovered := false
	for _, cutoff := range cutoffs {
		shortDoc := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "macro", From: from, To: cutoff, Limit: 500}, records, now)
		validateHistoryDocument(t, shortDoc)
		shortEvents, fullEvents := []string{}, []string{}
		for _, event := range shortDoc.Events {
			at, err := time.Parse(time.RFC3339, event.ObservedAt)
			if err != nil {
				t.Fatal(err)
			}
			if !at.After(cutoff) {
				shortEvents = append(shortEvents, stringMustJSON(t, event))
			}
		}
		for _, event := range macroFull.Events {
			at, err := time.Parse(time.RFC3339, event.ObservedAt)
			if err != nil {
				t.Fatal(err)
			}
			if !at.After(cutoff) {
				fullEvents = append(fullEvents, stringMustJSON(t, event))
			}
		}
		if strings.Join(shortEvents, "\n") != strings.Join(fullEvents, "\n") {
			shortSet, fullSet := map[string]bool{}, map[string]bool{}
			for _, event := range shortEvents {
				shortSet[event] = true
			}
			for _, event := range fullEvents {
				fullSet[event] = true
			}
			shortOnly, fullOnly := []string{}, []string{}
			for _, event := range shortEvents {
				if !fullSet[event] {
					shortOnly = append(shortOnly, event)
				}
			}
			for _, event := range fullEvents {
				if !shortSet[event] {
					fullOnly = append(fullOnly, event)
				}
			}
			if len(shortOnly) == 0 && len(fullOnly) == 0 {
				t.Fatalf("extending To reordered earlier events at %s", cutoff.Format(time.RFC3339))
			}
			t.Fatalf("extending To changed earlier events at %s: shortOnly=%v fullOnly=%v", cutoff.Format(time.RFC3339), shortOnly, fullOnly)
		}
		if cutoff.Equal(rt("2027-01-01T20:42:57Z")) {
			for _, event := range shortDoc.Events {
				if event.ObservedAt == "2027-01-01T20:42:57Z" && event.Verdict == pipelineVerdictRecovered &&
					event.RecoveryLink == "confirmed" && event.OriginalSlotStorage == "confirmed" {
					sawRecovered = true
				}
			}
		}
	}
	if !sawRecovered {
		t.Fatalf("recovery event at its own cutoff missing recovery/storage evidence: %+v", macroFull.Events)
	}

	// Principle 3: transition history's final state matches current state and
	// returning transitions are preserved.
	for _, execution := range normalizePipelineJobExecutions(records, "research_paper_collection", from, now, now) {
		if len(execution.Transitions) == 0 || !pipelineExecutionStateSame(execution.Transitions[len(execution.Transitions)-1], execution.Current) {
			t.Fatalf("last transition state differs from current state for %s", execution.Key)
		}
		if execution.ExecutionID == "rand-return-run" && len(execution.Transitions) != 3 {
			t.Fatalf("return transition not preserved: transitions=%d", len(execution.Transitions))
		}
	}
	for _, event := range histories["research"].Events {
		if event.Slot == "20261228T0600Z" && event.Verdict == pipelineVerdictStorageUnknown {
			researchEval := evaluateActiveJob("research_paper_collection", pipelineScheduledJobDefinitions["research_paper_collection"], records, from, now, now)
			for _, slot := range researchEval.Verdict.Slots {
				if slot.Slot == "20261228T0600Z" && slot.Verdict != pipelineVerdictStorageUnknown {
					t.Fatalf("history final event contradicts current slot verdict: event=%s slot=%s", event.Verdict, slot.Verdict)
				}
			}
		}
	}
}
