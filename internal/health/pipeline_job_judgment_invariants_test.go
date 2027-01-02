package health

import (
	"fmt"
	"math/rand"
	"reflect"
	"sort"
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
		if len(execution.Transitions) == 0 || !pipelineExecutionStateSame(execution.Transitions[len(execution.Transitions)-1], *execution.Current) {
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

func TestPipelineJudgmentTimestampOffsetNormalization(t *testing.T) {
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	slot := "20261226T0600Z"
	scheduled := rt("2026-12-26T06:00:00Z")
	now := rt("2026-12-26T07:00:00Z")
	from := rt("2026-12-26T00:00:00Z")
	variants := []struct {
		name       string
		observedAt string
		storedAt   string
	}{
		{"utc_z", "2026-12-26T06:40:00Z", "2026-12-26T06:35:00Z"},
		{"utc_offset", "2026-12-26T06:40:00+00:00", "2026-12-26T06:35:00+00:00"},
		{"kst_offset", "2026-12-26T15:40:00+09:00", "2026-12-26T15:35:00+09:00"},
	}
	var canonicalStatus string
	var canonicalHistory string
	for i, variant := range variants {
		record := researchTestRecord(t, slot, scheduled, rt("2026-12-26T06:40:00Z"), "offset-run-"+variant.name, "success", "2026-12-26", 500, map[string]any{
			"judgment_id": "offset-judgment-" + variant.name,
			"observed_at": variant.observedAt,
			"storage": map[string]any{
				"status": "verified", "receipt_kind": "publish", "receipt_sha256": strings.Repeat("c", 64),
				"stored_at": variant.storedAt, "rows": int64(500), "location_class": "hf_bucket",
				"expected_outputs": int64(1), "complete_outputs": int64(1), "zero_row_outputs": int64(0),
			},
			"data": map[string]any{"as_of": "2026-12-26", "as_of_basis": "synthetic_unit", "row_count": int64(500), "reference_times": []string{"2026-12-26T06:00:00+09:00"}},
		})
		if !record.ObservedAt.Equal(rt("2026-12-26T06:40:00Z")) || record.Storage.StoredAt == nil || !record.Storage.StoredAt.Equal(rt("2026-12-26T06:35:00Z")) {
			t.Fatalf("%s timestamp not normalized: observed=%s stored=%v", variant.name, record.ObservedAt, record.Storage.StoredAt)
		}
		if record.Data.ReferenceTimesKnown && (len(record.Data.ReferenceTimes) != 1 || !record.Data.ReferenceTimes[0].Equal(rt("2026-12-25T21:00:00Z"))) {
			t.Fatalf("%s reference time not normalized: %+v", variant.name, record.Data.ReferenceTimes)
		}
		status := EvaluatePipelineJobFreshness([]PipelineJobJudgment{record}, nil, now)
		validateStatusDocument(t, status)
		status.ReceiptReportedAt = nil
		history := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: now, Limit: 100}, []PipelineJobJudgment{record}, now)
		validateHistoryDocument(t, history)
		statusJSON, historyJSON := stringMustJSON(t, status), stringMustJSON(t, history)
		if i == 0 {
			canonicalStatus, canonicalHistory = statusJSON, historyJSON
			continue
		}
		if statusJSON != canonicalStatus || historyJSON != canonicalHistory {
			t.Fatalf("%s offset notation changed output:\nstatus=%s\nhistory=%s", variant.name, statusJSON, historyJSON)
		}
	}
}

func TestReviewerCrossSlotHistoricalBaseline(t *testing.T) {
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	base := researchTestRecord(t, "20261225T0600Z", rt("2026-12-25T06:00:00Z"), rt("2026-12-25T06:40:00Z"), "review-base", "success", "2026-12-25", 500, nil)
	target := researchTestRecord(t, "20261226T0600Z", rt("2026-12-26T06:00:00Z"), rt("2026-12-26T06:40:00Z"), "review-target", "success", "2026-12-26", 500, nil)
	later := researchTestRecord(t, "20261225T0600Z", rt("2026-12-25T06:00:00Z"), rt("2026-12-26T07:00:00Z"), "review-base", "success", "2026-12-25", 500, map[string]any{
		"judgment_id": "review-later-baseline-defect",
		"storage":     map[string]any{"status": "unknown"},
		"data":        map[string]any{"as_of": nil, "as_of_basis": nil, "row_count": nil},
	})
	rows := []PipelineJobJudgment{base, target, later}
	from, now := rt("2026-12-26T00:00:00Z"), rt("2026-12-26T07:30:00Z")
	short := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: target.ObservedAt, Limit: 100}, rows, now)
	long := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: now, Limit: 100}, rows, now)
	validateHistoryDocument(t, short)
	validateHistoryDocument(t, long)
	lookup := func(h PipelineJobHistoryDocument) PipelineJobHistoryEvent {
		for _, ev := range h.Events {
			if ev.Slot == target.Slot && ev.ObservedAt == target.ObservedAt.Format(time.RFC3339) {
				return ev
			}
		}
		return PipelineJobHistoryEvent{}
	}
	a, b := lookup(short), lookup(long)
	if a.Verdict != pipelineVerdictHealthy || !reflect.DeepEqual(a, b) {
		t.Fatalf("extending To retroactively changed prior-slot baseline and past transition: short=%+v long=%+v", a, b)
	}
	sawLaterBaselineTransition := false
	for _, ev := range long.Events {
		if ev.Slot == target.Slot && ev.ObservedAt == later.ObservedAt.Format(time.RFC3339) && ev.Verdict == pipelineVerdictDataDateBaselineMissing {
			sawLaterBaselineTransition = true
		}
	}
	if !sawLaterBaselineTransition {
		t.Fatalf("later baseline defect did not produce a new transition at its observation time: %+v", long.Events)
	}
}

func TestReviewerSameSecondHistoryFinalState(t *testing.T) {
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	base := researchTestRecord(t, "20261225T0600Z", rt("2026-12-25T06:00:00Z"), rt("2026-12-25T06:40:00Z"), "review-order-base", "success", "2026-12-25", 500, nil)
	pending := researchTestRecord(t, "20261226T0600Z", rt("2026-12-26T06:00:00Z"), rt("2026-12-26T06:40:00Z"), "review-order", "success", "2026-12-26", 500, map[string]any{
		"judgment_id": "a-storage-unknown",
		"observed_at": "2026-12-26T06:40:00.100Z",
		"storage":     map[string]any{"status": "unknown"},
		"data":        map[string]any{"as_of": nil, "as_of_basis": nil, "row_count": nil},
	})
	verified := researchTestRecord(t, "20261226T0600Z", rt("2026-12-26T06:00:00Z"), rt("2026-12-26T06:40:00Z"), "review-order", "success", "2026-12-26", 500, map[string]any{
		"judgment_id": "z-storage-verified",
		"observed_at": "2026-12-26T06:40:00.200Z",
	})
	from, now := rt("2026-12-26T00:00:00Z"), rt("2026-12-26T07:00:00Z")
	rows := []PipelineJobJudgment{base, pending, verified}
	h := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: now, Limit: 100}, rows, now)
	validateHistoryDocument(t, h)
	current := evaluateActiveJob("research_paper_collection", pipelineScheduledJobDefinitions["research_paper_collection"], rows, from, now, now)
	var events []string
	for _, ev := range h.Events {
		if ev.Slot == verified.Slot {
			events = append(events, ev.ObservedAt+" "+ev.Verdict)
		}
	}
	wantLast := verified.ObservedAt.UTC().Format(time.RFC3339Nano) + " " + current.Verdict.Verdict
	if len(events) != 2 || events[1] != wantLast || current.Verdict.Verdict != pipelineVerdictHealthy {
		t.Fatalf("chronological last history state does not match current state: events=%v wantLast=%s current=%s", events, wantLast, current.Verdict.Verdict)
	}
	if events[0] != pending.ObservedAt.UTC().Format(time.RFC3339Nano)+" "+pipelineVerdictStorageUnknown {
		t.Fatalf("subsecond first event not preserved: %v", events)
	}
}

func TestReviewerNoRunIDReobservation(t *testing.T) {
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	base := researchTestRecord(t, "20261225T0600Z", rt("2026-12-25T06:00:00Z"), rt("2026-12-25T06:40:00Z"), "review-noid-base", "success", "2026-12-25", 500, nil)
	scheduled := researchTestRecord(t, "20261226T0600Z", rt("2026-12-26T06:00:00Z"), rt("2026-12-26T06:40:00Z"), "review-noid", "success", "2026-12-26", 500, map[string]any{
		"judgment_id": "no-runid-first",
		"execution":   map[string]any{"outcome": "success", "scheduled_for": "2026-12-26T06:00:00Z", "started_at": "2026-12-26T06:00:00Z", "ended_at": "2026-12-26T06:05:00Z", "auto_scheduled": true},
	})
	again := researchTestRecord(t, "20261226T0600Z", rt("2026-12-26T06:00:00Z"), rt("2026-12-26T06:50:00Z"), "review-noid", "success", "2026-12-26", 500, map[string]any{
		"judgment_id": "no-runid-repeat",
		"execution":   map[string]any{"outcome": "success", "scheduled_for": "2026-12-26T06:00:00Z", "started_at": "2026-12-26T06:00:00Z", "ended_at": "2026-12-26T06:05:00Z", "auto_scheduled": true},
	})
	from, now := rt("2026-12-26T00:00:00Z"), rt("2026-12-26T07:00:00Z")
	h1 := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: now, Limit: 100}, []PipelineJobJudgment{base, scheduled}, now)
	h2 := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: now, Limit: 100}, []PipelineJobJudgment{base, scheduled, again}, now)
	validateHistoryDocument(t, h1)
	validateHistoryDocument(t, h2)
	if h1.SlotSummary.Recovered != h2.SlotSummary.Recovered || h1.SlotSummary.Healthy != h2.SlotSummary.Healthy {
		t.Fatalf("no-run-ID reobservation changed summary: %+v vs %+v", h1.SlotSummary, h2.SlotSummary)
	}
	if !reflect.DeepEqual(h1, h2) {
		t.Fatalf("reobserving same slot without run identifier changed history: before=%s after=%s", stringMustJSON(t, h1), stringMustJSON(t, h2))
	}
}

func TestReviewerSameInstantRecoveryBatchEvents(t *testing.T) {
	records, _ := loadJobJudgmentFixture(t, "kosis-recovery-replay-sequence-20270101.reconstructed.json")
	base := kosisBaselineRecord(t)
	now := reviewFixedTime(t, "2027-01-01T21:00:00Z")
	from := now.Add(-pipelineJobStatusLookback)
	end := *records[2].Execution.EndedAt
	recoveryObserved := records[2].ObservedAt
	run := func(name string, tweak func(i int, r *PipelineJobJudgment)) {
		rows := []PipelineJobJudgment{base}
		for i := range records {
			r := records[i]
			if i >= 1 {
				stored := end.Add(-3 * time.Second)
				r.Storage.StoredAt = &stored
			}
			if tweak != nil {
				tweak(i, &r)
			}
			rows = append(rows, r)
		}
		h := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "macro", From: from, To: now, Limit: 500}, rows, now)
		validateHistoryDocument(t, h)
		if h.SlotSummary.Recovered != 1 {
			t.Fatalf("%s recovered=%d summary=%+v", name, h.SlotSummary.Recovered, h.SlotSummary)
		}
		recoveredEvents := 0
		for _, ev := range h.Events {
			if ev.Slot != "20261231T0000Z" {
				continue
			}
			if ev.Verdict == pipelineVerdictRecovered {
				recoveredEvents++
			}
			if ev.Verdict == pipelineVerdictRecoveryLinkMissing {
				t.Fatalf("%s leaked recovery_link_missing event: %+v", name, ev)
			}
		}
		if recoveredEvents != 1 {
			t.Fatalf("%s recovered events=%d want 1: %+v", name, recoveredEvents, h.Events)
		}
	}
	run("distinct_seconds", nil)
	run("replay_same_instant_first", func(i int, r *PipelineJobJudgment) {
		if i == 3 {
			r.ObservedAt = recoveryObserved
			r.JudgmentID = "0000" + r.JudgmentID[4:]
		}
	})
	run("replay_same_instant_last", func(i int, r *PipelineJobJudgment) {
		if i == 3 {
			r.ObservedAt = recoveryObserved
			r.JudgmentID = "ffff" + r.JudgmentID[4:]
		}
	})
	run("replay_same_second_plus_300ms", func(i int, r *PipelineJobJudgment) {
		if i == 3 {
			r.ObservedAt = recoveryObserved.Add(300 * time.Millisecond)
		}
	})
	// A real earlier unlinked success stays visible as recovery_link_missing and
	// is followed by the later recovered transition.
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	baseResearch := researchTestRecord(t, "20261227T0600Z", rt("2026-12-27T06:00:00Z"), rt("2026-12-27T06:40:00Z"), "batch-base", "success", "2026-12-27", 500, nil)
	failed := researchTestRecord(t, "20261228T0600Z", rt("2026-12-28T06:00:00Z"), rt("2026-12-28T06:40:00Z"), "batch-orig", "failed", "", 0, nil)
	unlinked := researchTestRecord(t, "20261228T0600Z", rt("2026-12-28T06:00:00Z"), rt("2026-12-28T07:10:00Z"), "batch-unlinked", "success", "2026-12-28", 500, nil)
	recovery := researchTestRecord(t, "20261228T0600Z", rt("2026-12-28T06:00:00Z"), rt("2026-12-28T09:00:00Z"), "batch-recovery", "success", "2026-12-28", 500, map[string]any{
		"recovery": map[string]any{"recovery_execution_id": "batch-recovery", "original_failure_execution_id": "batch-orig", "original_slot": "20261228T0600Z", "stored_original_slot": "20261228T0600Z"},
	})
	ordered := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: rt("2026-12-28T00:00:00Z"), To: rt("2026-12-28T10:00:00Z"), Limit: 100}, []PipelineJobJudgment{baseResearch, failed, unlinked, recovery}, rt("2026-12-28T10:00:00Z"))
	validateHistoryDocument(t, ordered)
	var transitions []string
	for _, ev := range ordered.Events {
		if ev.Slot == "20261228T0600Z" {
			transitions = append(transitions, ev.Verdict)
		}
	}
	want := []string{pipelineVerdictExecutionFailed, pipelineVerdictRecoveryLinkMissing, pipelineVerdictRecovered}
	if !reflect.DeepEqual(transitions, want) {
		t.Fatalf("real earlier unlinked success transitions lost: got %v want %v", transitions, want)
	}
	// Contradictory same-instant results must stay unknown, not recovered.
	conflictRecovery := researchTestRecord(t, "20261228T0600Z", rt("2026-12-28T06:00:00Z"), rt("2026-12-28T09:00:00Z"), "batch-conflict-recovery", "success", "2026-12-28", 500, map[string]any{
		"recovery": map[string]any{"recovery_execution_id": "batch-conflict-recovery", "original_failure_execution_id": "batch-orig", "original_slot": "20261228T0600Z"},
	})
	conflictFailure := researchTestRecord(t, "20261228T0600Z", rt("2026-12-28T06:00:00Z"), rt("2026-12-28T09:00:00Z"), "batch-conflict-failure", "failed", "", 0, nil)
	conflictRows := []PipelineJobJudgment{baseResearch, failed, conflictRecovery, conflictFailure}
	conflictHistory := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: rt("2026-12-28T00:00:00Z"), To: rt("2026-12-28T10:00:00Z"), Limit: 100}, conflictRows, rt("2026-12-28T10:00:00Z"))
	validateHistoryDocument(t, conflictHistory)
	if conflictHistory.SlotSummary.Recovered != 0 {
		t.Fatalf("contradictory same-instant recovery was counted: %+v events=%+v", conflictHistory.SlotSummary, conflictHistory.Events)
	}
	conflictEval := evaluateActiveJob("research_paper_collection", pipelineScheduledJobDefinitions["research_paper_collection"], conflictRows, rt("2026-12-28T00:00:00Z"), rt("2026-12-28T10:00:00Z"), rt("2026-12-28T10:00:00Z"))
	if conflictEval.Verdict.RecoveredSlots != 0 {
		t.Fatalf("contradictory same-instant freshness counted recovery: %+v", conflictEval.Verdict)
	}
	for _, ev := range conflictHistory.Events {
		if ev.Slot == "20261228T0600Z" && ev.Verdict == pipelineVerdictRecovered {
			t.Fatalf("contradictory same-instant history emitted recovered: %+v", ev)
		}
	}
}

func TestRecoveryStorageEvidenceTimingSequenceAndRejections(t *testing.T) {
	records, _ := loadJobJudgmentFixture(t, "kosis-recovery-replay-sequence-20270101.reconstructed.json")
	baseline := kosisBaselineRecord(t)
	def := pipelineScheduledJobDefinitions["kosis_industry_collection"]
	now := reviewFixedTime(t, "2027-01-01T21:00:00Z")
	from := now.Add(-pipelineJobStatusLookback)
	slotKey := "20261231T0000Z"
	end := *records[2].Execution.EndedAt
	originalRecoveryStoredAt := *records[2].Storage.StoredAt
	findSlot := func(ev pipelineJobEvaluation) *pipelineSlotResult {
		for i := range ev.Verdict.Slots {
			if ev.Verdict.Slots[i].Slot == slotKey {
				return &ev.Verdict.Slots[i]
			}
		}
		return nil
	}
	cloneRows := func(offset time.Duration, tweak func(*[]PipelineJobJudgment)) []PipelineJobJudgment {
		rows := []PipelineJobJudgment{baseline}
		for i := range records {
			r := records[i]
			if i >= 1 {
				stored := end.Add(offset)
				r.Storage.StoredAt = &stored
			}
			rows = append(rows, r)
		}
		if tweak != nil {
			tweak(&rows)
		}
		return rows
	}
	for _, tc := range []struct {
		name   string
		offset time.Duration
	}{
		{"same_second", 0},
		{"stored_1s_before_end", -time.Second},
		{"stored_3s_before_end", -3 * time.Second},
		{"stored_10m_before_end", -10 * time.Minute},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rows := cloneRows(tc.offset, nil)
			recoveredSequence := []int{}
			for i := range records {
				prefix := append([]PipelineJobJudgment(nil), rows[:2+i]...)
				history := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "macro", From: from, To: now, Limit: 500}, prefix, now)
				validateHistoryDocument(t, history)
				recoveredSequence = append(recoveredSequence, history.SlotSummary.Recovered)
				eval := evaluateActiveJob("kosis_industry_collection", def, prefix, from, now, now)
				slot := findSlot(eval)
				if slot == nil {
					t.Fatalf("step %d slot missing", i)
				}
				if i >= 2 && (slot.Verdict != pipelineVerdictRecovered || !slot.Recovered || slot.RecoveryLink != "confirmed" || slot.OriginalSlotStorage != "confirmed") {
					t.Fatalf("step %d recovery evidence not preserved: slot=%+v", i, slot)
				}
			}
			if got := stringMustJSON(t, recoveredSequence); got != "[0,0,1,1,1,1]" {
				t.Fatalf("recovery sequence=%s want [0,0,1,1,1,1]", got)
			}
			if !rows[2].Storage.StoredAt.Equal(end.Add(tc.offset)) || !records[2].Storage.StoredAt.Equal(originalRecoveryStoredAt) {
				t.Fatalf("stored_at was mutated during evaluation: input=%v fixture=%v", rows[2].Storage.StoredAt, records[2].Storage.StoredAt)
			}
			finalHistory := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "macro", From: from, To: now, Limit: 500}, rows, now)
			validateHistoryDocument(t, finalHistory)
			recoveredEvents := 0
			for _, ev := range finalHistory.Events {
				if ev.Slot != slotKey {
					continue
				}
				if ev.Verdict == pipelineVerdictRecovered {
					recoveredEvents++
					if ev.RecoveryLink != "confirmed" || ev.OriginalSlotStorage != "confirmed" || !ev.Recovered {
						t.Fatalf("recovered event evidence mismatch: %+v", ev)
					}
				}
				if ev.Verdict == pipelineVerdictRecoveryLinkMissing || ev.Verdict == pipelineVerdictRecoveryStorageUnverified {
					t.Fatalf("recovery/replay emitted downgrade event: %+v", ev)
				}
			}
			if recoveredEvents != 1 {
				t.Fatalf("recovered events=%d want 1: %+v", recoveredEvents, finalHistory.Events)
			}
			// Explicit resend once and two concurrent resends keep recovered=1.
			resendRows := cloneRows(tc.offset, func(list *[]PipelineJobJudgment) {
				seq := append([]PipelineJobJudgment(nil), (*list)[:4]...)
				first := records[3]
				first.JudgmentID = "resend-once"
				first.Execution.FlowRunID = "resend-once-run"
				first.ObservedAt = end.Add(500 * time.Millisecond)
				seq = append(seq, first)
				for i := 0; i < 2; i++ {
					concurrent := records[3]
					concurrent.JudgmentID = "resend-concurrent-" + string(rune('a'+i))
					concurrent.Execution.FlowRunID = "resend-concurrent-run-" + string(rune('a'+i))
					concurrent.ObservedAt = end.Add(2 * time.Second)
					seq = append(seq, concurrent)
				}
				*list = seq
			})
			resendHistory := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "macro", From: from, To: now, Limit: 500}, resendRows, now)
			validateHistoryDocument(t, resendHistory)
			if resendHistory.SlotSummary.Recovered != 1 {
				t.Fatalf("resends changed recovered count: %+v", resendHistory.SlotSummary)
			}
			resendEval := evaluateActiveJob("kosis_industry_collection", def, resendRows, from, now, now)
			if slot := findSlot(resendEval); slot == nil || slot.Verdict != pipelineVerdictRecovered || !slot.Recovered {
				t.Fatalf("resends downgraded slot: %+v", slot)
			}
		})
	}
	// Rejection cases.
	t.Run("wrong_failure_id", func(t *testing.T) {
		rows := cloneRows(-3*time.Second, func(list *[]PipelineJobJudgment) {
			recovery := (*list)[3]
			recCopy := *recovery.Recovery
			recCopy.OriginalFailureExecutionID = "wrong-failure"
			recovery.Recovery = &recCopy
			(*list)[3] = recovery
		})
		hist := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "macro", From: from, To: now, Limit: 500}, rows, now)
		validateHistoryDocument(t, hist)
		eval := evaluateActiveJob("kosis_industry_collection", def, rows, from, now, now)
		if hist.SlotSummary.Recovered != 0 || eval.Verdict.RecoveredSlots != 0 {
			t.Fatalf("wrong failure ID accepted: history=%+v eval=%+v", hist.SlotSummary, eval.Verdict)
		}
	})
	t.Run("other_slot", func(t *testing.T) {
		rows := cloneRows(-3*time.Second, func(list *[]PipelineJobJudgment) {
			recovery := (*list)[3]
			recCopy := *recovery.Recovery
			recCopy.OriginalSlot = "20261230T0000Z"
			recovery.Recovery = &recCopy
			(*list)[3] = recovery
		})
		hist := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "macro", From: from, To: now, Limit: 500}, rows, now)
		validateHistoryDocument(t, hist)
		if hist.SlotSummary.Recovered != 0 {
			t.Fatalf("other-slot recovery accepted: %+v", hist.SlotSummary)
		}
	})
	t.Run("receipt_other_slot", func(t *testing.T) {
		rows := cloneRows(-3*time.Second, func(list *[]PipelineJobJudgment) {
			recovery := (*list)[3]
			recCopy := *recovery.Recovery
			recCopy.StoredOriginalSlot = "20261230T0000Z"
			recovery.Recovery = &recCopy
			(*list)[3] = recovery
		})
		hist := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "macro", From: from, To: now, Limit: 500}, rows, now)
		validateHistoryDocument(t, hist)
		eval := evaluateActiveJob("kosis_industry_collection", def, rows, from, now, now)
		if hist.SlotSummary.Recovered != 0 || eval.Verdict.RecoveredSlots != 0 {
			t.Fatalf("other-slot receipt accepted: history=%+v eval=%+v", hist.SlotSummary, eval.Verdict)
		}
	})
	t.Run("receiptless_copied_failure_end_and_recovery_end", func(t *testing.T) {
		for _, copied := range []time.Time{*records[0].Execution.EndedAt, end} {
			rows := cloneRows(0, func(list *[]PipelineJobJudgment) {
				recovery := (*list)[3]
				recovery.Storage.ReceiptKind = ""
				recovery.Storage.ReceiptSHA256 = ""
				stored := copied
				recovery.Storage.StoredAt = &stored
				(*list)[3] = recovery
			})
			hist := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "macro", From: from, To: now, Limit: 500}, rows, now)
			validateHistoryDocument(t, hist)
			eval := evaluateActiveJob("kosis_industry_collection", def, rows, from, now, now)
			if hist.SlotSummary.Recovered != 0 || eval.Verdict.RecoveredSlots != 0 {
				t.Fatalf("receiptless copied stored_at %s accepted: history=%+v eval=%+v", copied, hist.SlotSummary, eval.Verdict)
			}
		}
	})
	t.Run("standalone_healthy_is_not_recovery", func(t *testing.T) {
		rows := cloneRows(-3*time.Second, func(list *[]PipelineJobJudgment) {
			recovery := (*list)[3]
			recovery.Recovery = nil
			(*list)[3] = recovery
		})
		hist := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "macro", From: from, To: now, Limit: 500}, rows, now)
		validateHistoryDocument(t, hist)
		eval := evaluateActiveJob("kosis_industry_collection", def, rows, from, now, now)
		if hist.SlotSummary.Recovered != 0 || eval.Verdict.RecoveredSlots != 0 {
			t.Fatalf("standalone healthy counted as recovery: history=%+v eval=%+v", hist.SlotSummary, eval.Verdict)
		}
	})
	t.Run("missing_recheck_payload_result", func(t *testing.T) {
		rows := cloneRows(-3*time.Second, func(list *[]PipelineJobJudgment) {
			recovery := (*list)[3]
			recovery.Data.AsOf = nil
			(*list)[3] = recovery
		})
		hist := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "macro", From: from, To: now, Limit: 500}, rows, now)
		validateHistoryDocument(t, hist)
		eval := evaluateActiveJob("kosis_industry_collection", def, rows, from, now, now)
		if hist.SlotSummary.Recovered != 0 || eval.Verdict.RecoveredSlots != 0 {
			t.Fatalf("recovery without payload result accepted: history=%+v eval=%+v", hist.SlotSummary, eval.Verdict)
		}
	})
}

func formatOffsetTimestamp(t time.Time, variant int) string {
	switch variant % 3 {
	case 0:
		return t.UTC().Format(time.RFC3339Nano)
	case 1:
		return t.In(time.FixedZone("KST", 9*3600)).Format(time.RFC3339Nano)
	default:
		return t.UTC().Format("2006-01-02T15:04:05.999999999-07:00")
	}
}

func TestReviewerRandomizedStatePrefixAndOrderInvariance(t *testing.T) {
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	now := rt("2027-01-02T12:00:00Z")
	from := rt("2026-12-28T00:00:00Z")
	def := pipelineScheduledJobDefinitions["research_paper_collection"]
	slotSpecs := []struct {
		label     string
		scheduled string
	}{
		{"20261227T0600Z", "2026-12-27T06:00:00Z"},
		{"20261228T0600Z", "2026-12-28T06:00:00Z"},
		{"20261229T0600Z", "2026-12-29T06:00:00Z"},
		{"20261230T0623Z", "2026-12-30T06:23:00Z"},
		{"20261231T0623Z", "2026-12-31T06:23:00Z"},
		{"20270101T0623Z", "2027-01-01T06:23:00Z"},
	}
	build := func(seed int64) []PipelineJobJudgment {
		rng := rand.New(rand.NewSource(seed))
		records := make([]PipelineJobJudgment, 0)
		millis := func(base time.Time, slot int, step int) time.Time {
			return base.Add(time.Duration(rng.Intn(700)+100+step*100) * time.Millisecond)
		}
		baseline := researchTestRecord(t, slotSpecs[0].label, rt(slotSpecs[0].scheduled), millis(rt("2026-12-27T06:40:00Z"), 0, 0), "rand-base", "success", "2026-12-26", 500, map[string]any{
			"observed_at": formatOffsetTimestamp(millis(rt("2026-12-27T06:40:00Z"), 0, 0), int(seed)),
		})
		records = append(records, baseline)
		healthy1 := researchTestRecord(t, slotSpecs[1].label, rt(slotSpecs[1].scheduled), millis(rt("2026-12-28T06:40:00Z"), 1, 0), "rand-healthy", "success", "2026-12-28", 500, map[string]any{
			"observed_at": formatOffsetTimestamp(millis(rt("2026-12-28T06:40:00Z"), 1, 0), int(seed+1)),
		})
		records = append(records, healthy1)
		failed := researchTestRecord(t, slotSpecs[2].label, rt(slotSpecs[2].scheduled), millis(rt("2026-12-29T06:40:00Z"), 2, 0), "rand-fail", "failed", "", 0, map[string]any{
			"observed_at": formatOffsetTimestamp(millis(rt("2026-12-29T06:40:00Z"), 2, 0), int(seed+2)),
		})
		recoveryAt := rt("2026-12-29T09:00:00Z").Add(time.Duration(rng.Intn(800)+100) * time.Millisecond)
		recovery := researchTestRecord(t, slotSpecs[2].label, rt(slotSpecs[2].scheduled), recoveryAt, "rand-recovery", "success", "2026-12-29", 500, map[string]any{
			"observed_at": formatOffsetTimestamp(recoveryAt, int(seed)),
			"recovery": map[string]any{
				"recovery_execution_id": "rand-recovery", "original_failure_execution_id": "rand-fail",
				"original_slot": slotSpecs[2].label, "stored_original_slot": slotSpecs[2].label,
			},
			"storage": map[string]any{
				"status": "verified", "receipt_kind": "publish", "receipt_sha256": strings.Repeat("b", 64),
				"stored_at": recoveryAt.Add(-3 * time.Second).UTC().Format(time.RFC3339), "rows": int64(500), "location_class": "hf_bucket",
				"expected_outputs": int64(1), "complete_outputs": int64(1), "zero_row_outputs": int64(0),
			},
		})
		records = append(records, failed, recovery)
		replaySameInstant := recovery
		replaySameInstant.JudgmentID = "rand-replay-same-instant"
		replaySameInstant.Execution.FlowRunID = "rand-replay-same-instant-run"
		replaySameInstant.Recovery = nil
		replaySameInstant.Storage.ReceiptSHA256 = strings.Repeat("b", 64)
		replaySameInstant.Storage.StoredAt = recovery.Storage.StoredAt
		records = append(records, replaySameInstant)
		pending := researchTestRecord(t, slotSpecs[3].label, rt(slotSpecs[3].scheduled), millis(rt("2026-12-30T06:40:00Z"), 3, 0), "rand-return", "success", "2026-12-30", 500, map[string]any{
			"judgment_id": "rand-pending",
			"observed_at": formatOffsetTimestamp(millis(rt("2026-12-30T06:40:00Z"), 3, 0), int(seed+2)),
			"storage":     map[string]any{"status": "unknown"},
			"data":        map[string]any{"as_of": nil, "as_of_basis": nil, "row_count": nil},
		})
		verified := researchTestRecord(t, slotSpecs[3].label, rt(slotSpecs[3].scheduled), millis(rt("2026-12-30T06:40:00Z"), 3, 1), "rand-return", "success", "2026-12-30", 500, map[string]any{
			"judgment_id": "rand-verified",
			"observed_at": formatOffsetTimestamp(millis(rt("2026-12-30T06:40:00Z"), 3, 1), int(seed+1)),
		})
		again := pending
		again.JudgmentID = "rand-pending-again"
		again.ObservedAt = verified.ObservedAt.Add(100 * time.Millisecond)
		records = append(records, pending, verified, again)
		noRunID := researchTestRecord(t, slotSpecs[4].label, rt(slotSpecs[4].scheduled), millis(rt("2026-12-31T06:40:00Z"), 4, 0), "rand-noid", "success", "2026-12-31", 500, map[string]any{
			"judgment_id": "rand-noid-first",
			"observed_at": formatOffsetTimestamp(millis(rt("2026-12-31T06:40:00Z"), 4, 0), int(seed+1)),
			"execution":   map[string]any{"outcome": "success", "scheduled_for": slotSpecs[4].scheduled, "started_at": slotSpecs[4].scheduled, "ended_at": "2026-12-31T06:30:00Z", "auto_scheduled": true},
		})
		noRunIDRepeat := noRunID
		noRunIDRepeat.JudgmentID = "rand-noid-repeat"
		noRunIDRepeat.ObservedAt = noRunID.ObservedAt.Add(10 * time.Second)
		records = append(records, noRunID, noRunIDRepeat)
		lastHealthy := researchTestRecord(t, slotSpecs[5].label, rt(slotSpecs[5].scheduled), millis(rt("2027-01-01T06:40:00Z"), 5, 0), "rand-last", "success", "2027-01-01", 500, map[string]any{
			"observed_at": formatOffsetTimestamp(millis(rt("2027-01-01T06:40:00Z"), 5, 0), int(seed+2)),
		})
		records = append(records, lastHealthy)
		rng.Shuffle(len(records), func(i, j int) { records[i], records[j] = records[j], records[i] })
		return records
	}
	observationTimes := func(records []PipelineJobJudgment) []time.Time {
		seen := map[int64]time.Time{}
		for _, rec := range records {
			tm := rec.ObservedAt.UTC()
			if tm.Before(from) || tm.After(now) {
				continue
			}
			seen[tm.UnixNano()] = tm
		}
		timesList := make([]time.Time, 0, len(seen))
		for _, tm := range seen {
			timesList = append(timesList, tm)
		}
		sort.Slice(timesList, func(i, j int) bool { return timesList[i].Before(timesList[j]) })
		return timesList
	}
	eventsUpTo := func(doc PipelineJobHistoryDocument, cutoff time.Time) string {
		events := make([]PipelineJobHistoryEvent, 0)
		for _, ev := range doc.Events {
			at, err := time.Parse(time.RFC3339Nano, ev.ObservedAt)
			if err != nil {
				t.Fatal(err)
			}
			if !at.After(cutoff) {
				events = append(events, ev)
			}
		}
		return stringMustJSON(t, events)
	}
	for seed := int64(1); seed <= 6; seed++ {
		records := build(seed)
		longDoc := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: now, Limit: 500}, records, now)
		validateHistoryDocument(t, longDoc)
		canonicalStatus := EvaluatePipelineJobFreshness(records, nil, now)
		validateStatusDocument(t, canonicalStatus)
		canonicalStatus.ReceiptReportedAt = nil
		canonicalStatusJSON := stringMustJSON(t, canonicalStatus)
		canonicalHistoryJSON := stringMustJSON(t, longDoc)
		for _, cutoff := range observationTimes(records) {
			shortDoc := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: cutoff, Limit: 500}, records, now)
			validateHistoryDocument(t, shortDoc)
			if got, want := stringMustJSON(t, shortDoc.Events), eventsUpTo(longDoc, cutoff); got != want {
				t.Fatalf("seed %d cutoff %s short prefix differs from long prefix: short=%s long=%s", seed, cutoff.Format(time.RFC3339Nano), got, want)
			}
			source := preparePipelineJobStateSource(records, "research_paper_collection", def, from, from.Add(-pipelineJobMissingGrace), cutoff)
			state := source.stateAt(cutoff)
			for slotKey, slotState := range state.SlotByKey {
				var last *PipelineJobHistoryEvent
				for i := range shortDoc.Events {
					ev := &shortDoc.Events[i]
					if ev.Slot != slotKey {
						continue
					}
					at, err := time.Parse(time.RFC3339Nano, ev.ObservedAt)
					if err != nil {
						t.Fatal(err)
					}
					if !at.After(cutoff) {
						last = ev
					}
				}
				if last != nil && last.Verdict != slotState.Result.Verdict {
					t.Fatalf("seed %d cutoff %s slot %s last event %s != current %s", seed, cutoff.Format(time.RFC3339Nano), slotKey, last.Verdict, slotState.Result.Verdict)
				}
			}
		}
		// Re-observation with new judgment IDs at the same instants and content is neutral.
		repeated := append([]PipelineJobJudgment(nil), records...)
		rng := rand.New(rand.NewSource(seed + 100))
		for i := 0; i < 3 && i < len(records); i++ {
			idx := rng.Intn(len(records))
			clone := records[idx]
			clone.JudgmentID = clone.JudgmentID + "-reobserve"
			repeated = append(repeated, clone)
		}
		repeatedHistory := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: now, Limit: 500}, repeated, now)
		validateHistoryDocument(t, repeatedHistory)
		repeatedStatus := EvaluatePipelineJobFreshness(repeated, nil, now)
		validateStatusDocument(t, repeatedStatus)
		repeatedStatus.ReceiptReportedAt = nil
		if stringMustJSON(t, repeatedHistory) != canonicalHistoryJSON || stringMustJSON(t, repeatedStatus) != canonicalStatusJSON {
			t.Fatalf("seed %d re-observation changed history/status", seed)
		}
		// Shuffling input rows is neutral.
		for shuffleSeed := int64(1); shuffleSeed <= 4; shuffleSeed++ {
			shuffled := append([]PipelineJobJudgment(nil), records...)
			sr := rand.New(rand.NewSource(seed*10 + shuffleSeed))
			sr.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
			shuffledHistory := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: now, Limit: 500}, shuffled, now)
			validateHistoryDocument(t, shuffledHistory)
			shuffledStatus := EvaluatePipelineJobFreshness(shuffled, nil, now)
			validateStatusDocument(t, shuffledStatus)
			if stringMustJSON(t, shuffledHistory) != canonicalHistoryJSON {
				t.Fatalf("seed %d shuffle %d changed history", seed, shuffleSeed)
			}
			shuffledStatus.ReceiptReportedAt = nil
			if stringMustJSON(t, shuffledStatus) != canonicalStatusJSON {
				t.Fatalf("seed %d shuffle %d changed status", seed, shuffleSeed)
			}
		}
	}
}

type sameInstantResultKind int

const (
	sameInstantSuccess sameInstantResultKind = iota
	sameInstantFailed
	sameInstantCancelled
	sameInstantUnknownOutcome
	sameInstantStorageUnknown
)

func (k sameInstantResultKind) String() string {
	switch k {
	case sameInstantSuccess:
		return "success"
	case sameInstantFailed:
		return "failed"
	case sameInstantCancelled:
		return "cancelled"
	case sameInstantUnknownOutcome:
		return "unknown_outcome"
	case sameInstantStorageUnknown:
		return "storage_unknown"
	default:
		return "invalid"
	}
}

func sameInstantRecord(t *testing.T, slotLabel string, scheduledFor, observedAt time.Time, runID string, kind sameInstantResultKind) PipelineJobJudgment {
	t.Helper()
	switch kind {
	case sameInstantSuccess:
		return researchTestRecord(t, slotLabel, scheduledFor, observedAt, runID, "success", "2026-12-28", 500, nil)
	case sameInstantFailed:
		return researchTestRecord(t, slotLabel, scheduledFor, observedAt, runID, "failed", "", 0, nil)
	case sameInstantCancelled:
		return researchTestRecord(t, slotLabel, scheduledFor, observedAt, runID, "cancelled", "", 0, nil)
	case sameInstantUnknownOutcome:
		rec := researchTestRecord(t, slotLabel, scheduledFor, observedAt, runID, "success", "2026-12-28", 500, nil)
		rec.Execution.Outcome = pipelineJobOutcomeUnknown
		return rec
	case sameInstantStorageUnknown:
		return researchTestRecord(t, slotLabel, scheduledFor, observedAt, runID, "success", "2026-12-28", 500, map[string]any{
			"storage": map[string]any{
				"status": "unknown", "receipt_kind": "publish", "receipt_sha256": nil,
				"stored_at": nil, "rows": nil, "location_class": "hf_bucket",
				"expected_outputs": int64(1), "complete_outputs": nil, "zero_row_outputs": nil,
			},
		})
	default:
		t.Fatalf("unknown result kind %d", kind)
		return PipelineJobJudgment{}
	}
}

func sameInstantRecoveryRecord(t *testing.T, slotLabel string, scheduledFor, observedAt time.Time, runID, linkedFailureID string, storageUnknown bool) PipelineJobJudgment {
	t.Helper()
	extra := map[string]any{
		"recovery": map[string]any{
			"recovery_execution_id":         runID,
			"original_failure_execution_id": linkedFailureID,
			"original_slot":                 slotLabel,
			"stored_original_slot":          slotLabel,
		},
	}
	if storageUnknown {
		extra["storage"] = map[string]any{
			"status": "unknown", "receipt_kind": "publish", "receipt_sha256": nil,
			"stored_at": nil, "rows": nil, "location_class": "hf_bucket",
			"expected_outputs": int64(1), "complete_outputs": nil, "zero_row_outputs": nil,
		}
	}
	return researchTestRecord(t, slotLabel, scheduledFor, observedAt, runID, "success", "2026-12-28", 500, extra)
}

type sameInstantSlotSnapshot struct {
	Verdict      string
	State        string
	Severity     string
	Reason       string
	Original     string
	Recovered    bool
	RecoveryLink string
	StorageState string
	ServiceState string
	Conflict     bool
	ConflictAt   string
	ConflictIDs  []string
	HistoryLast  string
	HistoryOrig  string
	HistoryRecov bool
	HistoryCount int
	CurrentCount int
}

func sameInstantEvaluate(t *testing.T, rows []PipelineJobJudgment, from, to, now time.Time, slotKey string, inspectConflict bool) (PipelineJobHistoryDocument, sameInstantSlotSnapshot) {
	t.Helper()
	def := pipelineScheduledJobDefinitions["research_paper_collection"]
	ev := evaluateActiveJob("research_paper_collection", def, rows, from, to, now)
	var slot *pipelineSlotResult
	for i := range ev.Verdict.Slots {
		if ev.Verdict.Slots[i].Slot == slotKey {
			slot = &ev.Verdict.Slots[i]
			break
		}
	}
	if slot == nil {
		t.Fatalf("slot %s missing from evaluation: %+v", slotKey, ev.Verdict)
	}
	hist := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: to, Limit: 500}, rows, now)
	validateHistoryDocument(t, hist)
	var last *PipelineJobHistoryEvent
	for i := range hist.Events {
		if hist.Events[i].Slot == slotKey {
			last = &hist.Events[i]
		}
	}
	if last == nil {
		t.Fatalf("slot %s missing from history events: %+v", slotKey, hist.Events)
	}
	classification := pipelineSlotClassification{}
	if inspectConflict {
		source := preparePipelineJobStateSource(rows, "research_paper_collection", def, from, from, to)
		state := source.stateAt(to)
		entry, ok := state.SlotByKey[slotKey]
		if !ok {
			t.Fatalf("slot %s missing from state classification", slotKey)
		}
		classification = entry.Classification
	}
	out := sameInstantSlotSnapshot{
		Verdict: slot.Verdict, State: slot.State, Severity: slot.Severity, Reason: slot.Reason,
		Original: slot.OriginalVerdict, Recovered: slot.Recovered,
		RecoveryLink: slot.RecoveryLink, StorageState: slot.OriginalSlotStorage, ServiceState: slot.ServiceReflection,
		Conflict: classification.Conflict, ConflictAt: classification.ConflictAt.UTC().Format(time.RFC3339Nano),
		ConflictIDs: append([]string(nil), classification.ConflictRecordIDs...),
		HistoryLast: last.Verdict, HistoryOrig: last.OriginalVerdict, HistoryRecov: last.Recovered,
		HistoryCount: hist.SlotSummary.Recovered, CurrentCount: ev.Verdict.RecoveredSlots,
	}
	if out.Verdict != out.HistoryLast || out.Original != out.HistoryOrig || out.Recovered != out.HistoryRecov {
		t.Fatalf("current and history end disagree: current=%+v history=%+v", out, *last)
	}
	if out.HistoryCount != out.CurrentCount {
		t.Fatalf("history and current recovered counts disagree: history=%d current=%d slot=%+v", out.HistoryCount, out.CurrentCount, out)
	}
	if inspectConflict && len(out.ConflictIDs) > 0 {
		out.ConflictIDs = append([]string(nil), out.ConflictIDs...)
	}
	return hist, out
}

func TestConflictThenReplayStaysUnknownUntilLaterValidRecovery(t *testing.T) {
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	from := rt("2026-12-28T00:00:00Z")
	to := rt("2026-12-28T12:00:00Z")
	slotTime := rt("2026-12-28T06:00:00Z")
	slotKey := "20261228T0600Z"
	baseline := researchTestRecord(t, "20261227T0600Z", rt("2026-12-27T06:00:00Z"), rt("2026-12-27T06:40:00Z"), "rep-base", "success", "2026-12-27", 500, nil)
	orig := researchTestRecord(t, "20261228T0600Z", slotTime, rt("2026-12-28T06:40:00Z"), "rep-orig", "failed", "", 0, nil)
	conflictFail := researchTestRecord(t, "20261228T0600Z", slotTime, rt("2026-12-28T09:00:00Z"), "rep-conflict-fail", "failed", "", 0, nil)
	conflictFail.JudgmentID = "conflict-fail-id"
	conflictRecovery := sameInstantRecoveryRecord(t, "20261228T0600Z", slotTime, rt("2026-12-28T09:00:00Z"), "rep-conflict-recovery", "rep-orig", false)
	conflictRecovery.JudgmentID = "conflict-recovery-id"
	replay := researchTestRecord(t, "20261228T0600Z", slotTime, rt("2026-12-28T09:01:00Z"), "rep-replay", "success", "2026-12-28", 500, nil)
	replay.JudgmentID = "replay-id"
	rows := []PipelineJobJudgment{baseline, orig, conflictFail, conflictRecovery, replay}
	_, snap := sameInstantEvaluate(t, rows, from, to, to, slotKey, true)
	if snap.Verdict != pipelineVerdictExecutionUnknown || snap.Original != pipelineVerdictExecutionUnknown || snap.Reason != "conflicting_simultaneous_observations" || snap.Recovered || snap.HistoryCount != 0 || snap.CurrentCount != 0 {
		t.Fatalf("conflict followed by ordinary replay must stay conflict unknown: %+v", snap)
	}
	if !snap.Conflict || !reflect.DeepEqual(snap.ConflictIDs, []string{"conflict-fail-id", "conflict-recovery-id"}) {
		t.Fatalf("conflict evidence IDs must include every involved record: %+v", snap)
	}
	// A later ordinary success never heals a conflict either.
	ordinaryAfter := researchTestRecord(t, "20261228T0600Z", slotTime, rt("2026-12-28T09:02:00Z"), "rep-ordinary-after", "success", "2026-12-28", 500, nil)
	_, snapOrd := sameInstantEvaluate(t, append(append([]PipelineJobJudgment(nil), rows...), ordinaryAfter), from, to, to, slotKey, true)
	if snapOrd.Verdict != pipelineVerdictExecutionUnknown || snapOrd.Original != pipelineVerdictExecutionUnknown || snapOrd.Recovered || snapOrd.HistoryLast != snapOrd.Verdict {
		t.Fatalf("ordinary success after conflict must not promote: %+v", snapOrd)
	}
	// Invalid recoveries after the conflict (wrong failure ID, unverified storage) also do not resolve it.
	wrongLink := sameInstantRecoveryRecord(t, "20261228T0600Z", slotTime, rt("2026-12-28T09:05:00Z"), "rep-wrong-link", "missing-failure-id", false)
	_, snapWrong := sameInstantEvaluate(t, append(append([]PipelineJobJudgment(nil), rows...), wrongLink), from, to, to, slotKey, true)
	if snapWrong.Verdict != pipelineVerdictExecutionUnknown || snapWrong.Original != pipelineVerdictExecutionUnknown || snapWrong.Recovered || snapWrong.HistoryCount != 0 {
		t.Fatalf("wrong recovery link after conflict must stay unknown: %+v", snapWrong)
	}
	unverified := sameInstantRecoveryRecord(t, "20261228T0600Z", slotTime, rt("2026-12-28T09:06:00Z"), "rep-unverified", "rep-orig", true)
	_, snapUnverified := sameInstantEvaluate(t, append(append([]PipelineJobJudgment(nil), rows...), unverified), from, to, to, slotKey, true)
	if snapUnverified.Verdict != pipelineVerdictExecutionUnknown || snapUnverified.Original != pipelineVerdictExecutionUnknown || snapUnverified.Recovered || snapUnverified.HistoryCount != 0 {
		t.Fatalf("storage-unverified recovery after conflict must stay unknown: %+v", snapUnverified)
	}
	// A valid explicit recovery strictly after the conflict resolves it.
	valid := sameInstantRecoveryRecord(t, "20261228T0600Z", slotTime, rt("2026-12-28T09:10:00Z"), "rep-valid-after", "rep-orig", false)
	_, snapValid := sameInstantEvaluate(t, append(append([]PipelineJobJudgment(nil), rows...), valid), from, to, to, slotKey, true)
	if snapValid.Verdict != pipelineVerdictRecovered || snapValid.Original != pipelineVerdictExecutionFailed || !snapValid.Recovered || snapValid.HistoryCount != 1 || snapValid.CurrentCount != 1 {
		t.Fatalf("valid post-conflict recovery must resolve conflict to recovered: %+v", snapValid)
	}
}

func TestConflictOriginalVerdictUsesLinkedFailureIndependentOfJudgmentIDs(t *testing.T) {
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	from := rt("2026-12-28T00:00:00Z")
	to := rt("2026-12-28T12:00:00Z")
	slotTime := rt("2026-12-28T06:00:00Z")
	slotKey := "20261228T0600Z"
	baseline := researchTestRecord(t, "20261227T0600Z", rt("2026-12-27T06:00:00Z"), rt("2026-12-27T06:40:00Z"), "origv-base", "success", "2026-12-27", 500, nil)
	failed := researchTestRecord(t, "20261228T0600Z", slotTime, rt("2026-12-28T06:40:00Z"), "origv-failed-run", "failed", "", 0, nil)
	cancelled := researchTestRecord(t, "20261228T0600Z", slotTime, rt("2026-12-28T06:40:00Z"), "origv-cancelled-run", "cancelled", "", 0, nil)
	recovery := sameInstantRecoveryRecord(t, "20261228T0600Z", slotTime, rt("2026-12-28T09:00:00Z"), "origv-recovery-run", "origv-failed-run", false)
	for _, tc := range []struct {
		name     string
		linked   string
		wantOrig string
	}{
		{"linked_failed", "origv-failed-run", pipelineVerdictExecutionFailed},
		{"linked_cancelled", "origv-cancelled-run", pipelineVerdictExecutionCancelled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			recovery.Recovery.OriginalFailureExecutionID = tc.linked
			var reference PipelineJobHistoryDocument
			var referenceSnap sameInstantSlotSnapshot
			for idx, ids := range [][2]string{{"a-id", "z-id"}, {"z-id", "a-id"}} {
				f := failed
				c := cancelled
				f.JudgmentID = ids[0]
				c.JudgmentID = ids[1]
				rows := []PipelineJobJudgment{baseline, f, c, recovery}
				hist, snap := sameInstantEvaluate(t, rows, from, to, to, slotKey, true)
				if snap.Verdict != pipelineVerdictRecovered || snap.Original != tc.wantOrig || !snap.Recovered || snap.HistoryCount != 1 {
					t.Fatalf("ids=%v mismatch: %+v", ids, snap)
				}
				if idx == 0 {
					reference = hist
					referenceSnap = snap
				} else if !reflect.DeepEqual(hist, reference) || !reflect.DeepEqual(snap, referenceSnap) {
					t.Fatalf("swapping judgment IDs changed result: first=%+v second=%+v", referenceSnap, snap)
				}
			}
		})
	}
}

func generateSameInstantCombinations(types []sameInstantResultKind, size int) [][]sameInstantResultKind {
	var out [][]sameInstantResultKind
	var walk func(start int, current []sameInstantResultKind)
	walk = func(start int, current []sameInstantResultKind) {
		if len(current) == size {
			out = append(out, append([]sameInstantResultKind(nil), current...))
			return
		}
		for i := start; i < len(types); i++ {
			walk(i, append(current, types[i]))
		}
	}
	walk(0, []sameInstantResultKind{})
	return out
}

func TestSameInstantConflictMatrixAndJudgmentIDInvariance(t *testing.T) {
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	from := rt("2026-12-28T00:00:00Z")
	to := rt("2026-12-28T12:00:00Z")
	slotTime := rt("2026-12-28T06:00:00Z")
	slotKey := "20261228T0600Z"
	conflictAt := rt("2026-12-28T09:00:00Z")
	baseline := researchTestRecord(t, "20261227T0600Z", rt("2026-12-27T06:00:00Z"), rt("2026-12-27T06:40:00Z"), "matrix-base", "success", "2026-12-27", 500, nil)
	preFailure := researchTestRecord(t, "20261228T0600Z", slotTime, rt("2026-12-28T06:40:00Z"), "matrix-pre-fail", "failed", "", 0, nil)
	normalSuccess := researchTestRecord(t, "20261228T0600Z", slotTime, rt("2026-12-28T09:01:00Z"), "matrix-normal-success", "success", "2026-12-28", 500, nil)
	validRecovery := sameInstantRecoveryRecord(t, "20261228T0600Z", slotTime, rt("2026-12-28T10:00:00Z"), "matrix-valid-recovery", "matrix-pre-fail", false)
	wrongRecovery := sameInstantRecoveryRecord(t, "20261228T0600Z", slotTime, rt("2026-12-28T10:00:00Z"), "matrix-wrong-recovery", "missing-matrix-failure", false)
	unverifiedRecovery := sameInstantRecoveryRecord(t, "20261228T0600Z", slotTime, rt("2026-12-28T10:00:00Z"), "matrix-unverified-recovery", "matrix-pre-fail", true)
	types := []sameInstantResultKind{sameInstantSuccess, sameInstantFailed, sameInstantCancelled, sameInstantUnknownOutcome, sameInstantStorageUnknown}
	for _, size := range []int{2, 3} {
		for _, combo := range generateSameInstantCombinations(types, size) {
			distinct := map[sameInstantResultKind]bool{}
			for _, kind := range combo {
				distinct[kind] = true
			}
			expectConflict := len(distinct) > 1
			assignments := [][]string{}
			forward := make([]string, size)
			reverse := make([]string, size)
			for i := 0; i < size; i++ {
				forward[i] = fmt.Sprintf("judgment-a-%d", i)
				reverse[i] = fmt.Sprintf("judgment-z-%d", size-1-i)
			}
			assignments = append(assignments, forward, reverse)
			var reference map[string]sameInstantSlotSnapshot
			var referenceHistory map[string]PipelineJobHistoryDocument
			for assignIdx, ids := range assignments {
				baseRows := []PipelineJobJudgment{baseline, preFailure}
				for i, kind := range combo {
					rec := sameInstantRecord(t, "20261228T0600Z", slotTime, conflictAt, fmt.Sprintf("matrix-run-%d", i), kind)
					rec.JudgmentID = ids[i]
					baseRows = append(baseRows, rec)
				}
				scenarios := map[string][]PipelineJobJudgment{
					"conflict_only":    append([]PipelineJobJudgment(nil), baseRows...),
					"after_ordinary":   append(append([]PipelineJobJudgment(nil), baseRows...), normalSuccess),
					"after_valid":      append(append([]PipelineJobJudgment(nil), baseRows...), validRecovery),
					"after_wrong":      append(append([]PipelineJobJudgment(nil), baseRows...), wrongRecovery),
					"after_unverified": append(append([]PipelineJobJudgment(nil), baseRows...), unverifiedRecovery),
				}
				snaps := map[string]sameInstantSlotSnapshot{}
				histories := map[string]PipelineJobHistoryDocument{}
				for name, rows := range scenarios {
					hist, snap := sameInstantEvaluate(t, rows, from, to, to, slotKey, true)
					snaps[name] = snap
					histories[name] = hist
				}
				if expectConflict {
					for _, name := range []string{"conflict_only", "after_ordinary", "after_wrong", "after_unverified"} {
						snap := snaps[name]
						if snap.Verdict != pipelineVerdictExecutionUnknown || snap.Original != pipelineVerdictExecutionUnknown || snap.Reason != "conflicting_simultaneous_observations" || snap.Recovered || snap.HistoryCount != 0 || snap.CurrentCount != 0 {
							t.Fatalf("combo=%v ids=%v scenario=%s must stay conflict unknown: %+v", combo, ids, name, snap)
						}
						if !snap.Conflict || !reflect.DeepEqual(snap.ConflictIDs, append([]string(nil), ids...)) {
							// IDs are sorted in the classification evidence; sort expected the same way.
							want := append([]string(nil), ids...)
							sort.Strings(want)
							if !snap.Conflict || !reflect.DeepEqual(snap.ConflictIDs, want) {
								t.Fatalf("combo=%v scenario=%s conflict evidence IDs=%v want=%v conflict=%v", combo, name, snap.ConflictIDs, want, snap.Conflict)
							}
						}
					}
					validSnap := snaps["after_valid"]
					if validSnap.Verdict != pipelineVerdictRecovered || validSnap.Original != pipelineVerdictExecutionFailed || !validSnap.Recovered || validSnap.HistoryCount != 1 || validSnap.CurrentCount != 1 {
						t.Fatalf("combo=%v ids=%v valid post-conflict recovery failed: %+v", combo, ids, validSnap)
					}
				} else {
					baseSnap := snaps["conflict_only"]
					if baseSnap.Reason == "conflicting_simultaneous_observations" || baseSnap.Conflict || baseSnap.Original == pipelineVerdictExecutionUnknown && combo[0] != sameInstantUnknownOutcome {
						t.Fatalf("identical duplicate combo=%v must not be a conflict: %+v", combo, baseSnap)
					}
					for _, name := range []string{"after_ordinary", "after_wrong", "after_unverified"} {
						if snaps[name].Recovered || snaps[name].HistoryCount != 0 || snaps[name].CurrentCount != 0 {
							t.Fatalf("duplicate combo=%v ids=%v scenario=%s recovered unexpectedly: %+v", combo, ids, name, snaps[name])
						}
					}
					validSnap := snaps["after_valid"]
					if validSnap.Verdict != pipelineVerdictRecovered || validSnap.Original != pipelineVerdictExecutionFailed || !validSnap.Recovered || validSnap.HistoryCount != 1 || validSnap.CurrentCount != 1 {
						t.Fatalf("duplicate combo=%v ids=%v valid recovery failed: %+v", combo, ids, validSnap)
					}
				}
				if assignIdx == 0 {
					reference = snaps
					referenceHistory = histories
				} else {
					for name := range snaps {
						firstSnap := reference[name]
						secondSnap := snaps[name]
						firstSnap.ConflictIDs = nil
						secondSnap.ConflictIDs = nil
						if !reflect.DeepEqual(secondSnap, firstSnap) || !reflect.DeepEqual(histories[name], referenceHistory[name]) {
							t.Fatalf("judgment ID swap changed combo=%v scenario=%s: first=%+v second=%+v", combo, name, firstSnap, secondSnap)
						}
					}
				}
			}
		}
	}
}

func TestSameInstantIdenticalDuplicateSameExecutionIsNotConflict(t *testing.T) {
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	from := rt("2026-12-28T00:00:00Z")
	to := rt("2026-12-28T12:00:00Z")
	slotTime := rt("2026-12-28T06:00:00Z")
	slotKey := "20261228T0600Z"
	baseline := researchTestRecord(t, "20261227T0600Z", rt("2026-12-27T06:00:00Z"), rt("2026-12-27T06:40:00Z"), "dup-base", "success", "2026-12-27", 500, nil)
	rec1 := researchTestRecord(t, "20261228T0600Z", slotTime, rt("2026-12-28T07:00:00Z"), "dup-run", "success", "2026-12-28", 500, nil)
	rec2 := rec1
	rec1.JudgmentID = "dup-id-a"
	rec2.JudgmentID = "dup-id-z"
	_, snap := sameInstantEvaluate(t, []PipelineJobJudgment{baseline, rec1, rec2}, from, to, to, slotKey, true)
	if snap.Conflict || snap.Reason == "conflicting_simultaneous_observations" || snap.Verdict != pipelineVerdictHealthy || snap.Original != pipelineVerdictHealthy {
		t.Fatalf("identical duplicate same-execution result must not conflict: %+v", snap)
	}
}

func TestConflictEvidenceListsAllInvolvedRecordsAndPrefixIsStable(t *testing.T) {
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	from := rt("2026-12-28T00:00:00Z")
	end := rt("2026-12-28T12:00:00Z")
	slotTime := rt("2026-12-28T06:00:00Z")
	slotKey := "20261228T0600Z"
	baseline := researchTestRecord(t, "20261227T0600Z", rt("2026-12-27T06:00:00Z"), rt("2026-12-27T06:40:00Z"), "evidence-base", "success", "2026-12-27", 500, nil)
	orig := researchTestRecord(t, "20261228T0600Z", slotTime, rt("2026-12-28T06:40:00Z"), "evidence-orig", "failed", "", 0, nil)
	success := sameInstantRecord(t, "20261228T0600Z", slotTime, rt("2026-12-28T09:00:00Z"), "evidence-success", sameInstantSuccess)
	failed := sameInstantRecord(t, "20261228T0600Z", slotTime, rt("2026-12-28T09:00:00Z"), "evidence-failed", sameInstantFailed)
	cancelled := sameInstantRecord(t, "20261228T0600Z", slotTime, rt("2026-12-28T09:00:00Z"), "evidence-cancelled", sameInstantCancelled)
	success.JudgmentID = "evidence-id-c"
	failed.JudgmentID = "evidence-id-a"
	cancelled.JudgmentID = "evidence-id-b"
	replay := sameInstantRecord(t, "20261228T0600Z", slotTime, rt("2026-12-28T09:01:00Z"), "evidence-replay", sameInstantSuccess)
	recovery := sameInstantRecoveryRecord(t, "20261228T0600Z", slotTime, rt("2026-12-28T09:10:00Z"), "evidence-recovery", "evidence-orig", false)
	after := sameInstantRecord(t, "20261228T0600Z", slotTime, rt("2026-12-28T09:11:00Z"), "evidence-after", sameInstantSuccess)
	rows := []PipelineJobJudgment{baseline, orig, success, failed, cancelled, replay, recovery, after}
	_, snapConflict := sameInstantEvaluate(t, rows, from, rt("2026-12-28T09:01:00Z"), end, slotKey, true)
	if !snapConflict.Conflict || !reflect.DeepEqual(snapConflict.ConflictIDs, []string{"evidence-id-a", "evidence-id-b", "evidence-id-c"}) {
		t.Fatalf("three-way conflict must retain every involved record number: %+v", snapConflict)
	}
	_, snapRecovered := sameInstantEvaluate(t, rows, from, end, end, slotKey, true)
	if snapRecovered.Verdict != pipelineVerdictRecovered || !snapRecovered.Recovered || snapRecovered.Original != pipelineVerdictExecutionFailed {
		t.Fatalf("valid later recovery did not resolve conflict: %+v", snapRecovered)
	}
	full := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: end, Limit: 500}, rows, end)
	validateHistoryDocument(t, full)
	for _, cutoff := range []time.Time{
		rt("2026-12-28T06:40:00Z"), rt("2026-12-28T09:00:00Z"), rt("2026-12-28T09:01:00Z"),
		rt("2026-12-28T09:10:00Z"), rt("2026-12-28T09:11:00Z"),
	} {
		prefix := make([]PipelineJobJudgment, 0, len(rows))
		for _, rec := range rows {
			if !rec.ObservedAt.After(cutoff) {
				prefix = append(prefix, rec)
			}
		}
		short := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: cutoff, Limit: 500}, prefix, cutoff)
		validateHistoryDocument(t, short)
		if len(short.Events) > len(full.Events) || !reflect.DeepEqual(short.Events, full.Events[:len(short.Events)]) {
			t.Fatalf("cutoff %s short history is not a prefix of long history: short=%+v long=%+v", cutoff, short.Events, full.Events)
		}
	}
}

func reflectionStructFieldNames(value any) []string {
	t := reflect.TypeOf(value)
	names := make([]string, 0, t.NumField())
	for i := 0; i < t.NumField(); i++ {
		names = append(names, t.Field(i).Name)
	}
	sort.Strings(names)
	return names
}

func sameSortedStrings(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	ac := append([]string(nil), a...)
	bc := append([]string(nil), b...)
	sort.Strings(ac)
	sort.Strings(bc)
	return reflect.DeepEqual(ac, bc)
}

func TestObservationComparisonContractReflectsAllSourceFields(t *testing.T) {
	expectedComparison := []string{
		"SchemaVersion", "DeclaredVerdict", "ExecutionOutcome", "ExecutionScheduledFor",
		"StorageStatus", "StorageReceiptKind", "StorageReceiptSHA256", "StorageStoredAt",
		"StorageRows", "StorageLocationClass", "StorageExpectedOutputs", "StorageCompleteOutputs",
		"StorageZeroRowOutputs", "DataAsOf", "DataAsOfBasis", "DataRowCount", "DataReferenceTimes",
		"DataReferenceTimesKnown", "DataCollectionComplete", "DataCollectionStatus",
		"DataRowCountSharpDrop", "DataRowCountDropBasis", "DataDateGroups", "BaselineApproval",
		"FailureClassification", "FailureReason",
	}
	if got := reflectionStructFieldNames(pipelineObservationComparison{}); !sameSortedStrings(got, expectedComparison) {
		t.Fatalf("comparison fields changed: got=%v want=%v", got, expectedComparison)
	}
	expectedSource := map[string][]string{
		"PipelineJobJudgment": {
			"SchemaVersion", "JudgmentID", "Job", "FlowName", "DeploymentName", "Domain", "Slot", "SlotTime",
			"ObservedAt", "DeclaredVerdict", "Execution", "Storage", "Data", "Schedule",
			"Validity", "Failure", "Recovery", "Previous", "BaselineApproval", "merged",
		},
		"PipelineJobExecution": {
			"FlowRunID", "StateName", "StateType", "Outcome", "ScheduledFor", "StartedAt",
			"EndedAt", "AutoScheduled",
		},
		"PipelineJobStorage": {
			"Status", "ReceiptKind", "ReceiptSHA256", "StoredAt", "Rows", "LocationClass",
			"ExpectedOutputs", "CompleteOutputs", "ZeroRowOutputs",
		},
		"PipelineJobData": {
			"AsOf", "AsOfBasis", "RowCount", "ReferenceTimes", "ReferenceTimesKnown",
			"CollectionComplete", "CollectionStatus", "RowCountSharpDrop", "RowCountDropBasis", "DateGroups",
		},
		"PipelineJobFailure": {
			"OriginalExecutionID", "Classification", "Reason",
		},
		"PipelineJobRecovery": {
			"RecoveryExecutionID", "OriginalFailureExecutionID", "OriginalSlot",
			"OriginalSlotTime", "StoredOriginalSlot",
		},
		"PipelineJobSchedule": {
			"Cron", "Timezone", "ApprovedState", "DeploymentPaused", "ScheduleActive",
			"Lifecycle", "ActivatedAt",
		},
		"PipelineJobValidity": {
			"FreshnessValidUntil", "GraceSeconds", "NextScheduledAt",
		},
	}
	types := map[string]any{
		"PipelineJobJudgment":  PipelineJobJudgment{},
		"PipelineJobExecution": PipelineJobExecution{},
		"PipelineJobStorage":   PipelineJobStorage{},
		"PipelineJobData":      PipelineJobData{},
		"PipelineJobFailure":   PipelineJobFailure{},
		"PipelineJobRecovery":  PipelineJobRecovery{},
		"PipelineJobSchedule":  PipelineJobSchedule{},
		"PipelineJobValidity":  PipelineJobValidity{},
	}
	for name, value := range types {
		if got := reflectionStructFieldNames(value); !sameSortedStrings(got, expectedSource[name]) {
			t.Fatalf("%s fields changed; classify the new field in pipelineObservationComparisonOf or an explicit exclusion test: got=%v want=%v", name, got, expectedSource[name])
		}
	}
}

func comparisonSuccessPair(t *testing.T) (PipelineJobJudgment, PipelineJobJudgment) {
	t.Helper()
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	slotTime := rt("2026-12-28T06:00:00Z")
	observed := rt("2026-12-28T09:00:00Z")
	left := researchTestRecord(t, "20261228T0600Z", slotTime, observed, "cmp-left-run", "success", "2026-12-28", 500, nil)
	right := researchTestRecord(t, "20261228T0600Z", slotTime, observed, "cmp-right-run", "success", "2026-12-28", 500, nil)
	left.JudgmentID = "cmp-left-id"
	right.JudgmentID = "cmp-right-id"
	if !pipelineObservationContentsEqual(&left, &right) {
		t.Fatalf("base success pair must compare equal: left=%+v right=%+v", pipelineObservationComparisonOf(&left), pipelineObservationComparisonOf(&right))
	}
	return left, right
}

func comparisonFailurePair(t *testing.T) (PipelineJobJudgment, PipelineJobJudgment) {
	t.Helper()
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	slotTime := rt("2026-12-28T06:00:00Z")
	observed := rt("2026-12-28T09:00:00Z")
	left := researchTestRecord(t, "20261228T0600Z", slotTime, observed, "cmp-fail-left-run", "failed", "", 0, nil)
	right := researchTestRecord(t, "20261228T0600Z", slotTime, observed, "cmp-fail-right-run", "failed", "", 0, nil)
	left.JudgmentID = "cmp-fail-left-id"
	right.JudgmentID = "cmp-fail-right-id"
	if !pipelineObservationContentsEqual(&left, &right) {
		t.Fatalf("base failure pair must compare equal: left=%+v right=%+v", pipelineObservationComparisonOf(&left), pipelineObservationComparisonOf(&right))
	}
	return left, right
}

func TestObservationComparisonPerFieldConflictScenariosAndIDSwap(t *testing.T) {
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	from := rt("2026-12-28T00:00:00Z")
	to := rt("2026-12-28T12:00:00Z")
	slotTime := rt("2026-12-28T06:00:00Z")
	slotKey := "20261228T0600Z"
	conflictAt := rt("2026-12-28T09:00:00Z")
	baseline := researchTestRecord(t, "20261227T0600Z", rt("2026-12-27T06:00:00Z"), rt("2026-12-27T06:40:00Z"), "cmp-base", "success", "2026-12-27", 500, nil)
	preFailure := researchTestRecord(t, "20261228T0600Z", slotTime, rt("2026-12-28T06:40:00Z"), "cmp-pre-fail", "failed", "", 0, nil)
	normalSuccess := researchTestRecord(t, "20261228T0600Z", slotTime, rt("2026-12-28T09:01:00Z"), "cmp-normal", "success", "2026-12-28", 500, nil)
	validRecovery := sameInstantRecoveryRecord(t, "20261228T0600Z", slotTime, rt("2026-12-28T10:00:00Z"), "cmp-valid-rec", "cmp-pre-fail", false)
	wrongRecovery := sameInstantRecoveryRecord(t, "20261228T0600Z", slotTime, rt("2026-12-28T10:00:00Z"), "cmp-wrong-rec", "cmp-no-such-failure", false)
	ptrTime := func(v time.Time) *time.Time { return &v }
	ptrInt := func(v int64) *int64 { return &v }
	cases := map[string]func(t *testing.T) (PipelineJobJudgment, PipelineJobJudgment){
		"SchemaVersion": func(t *testing.T) (PipelineJobJudgment, PipelineJobJudgment) {
			l, r := comparisonSuccessPair(t)
			r.SchemaVersion = PipelineJobJudgmentSchemaVersionV2
			return l, r
		},
		"DeclaredVerdict": func(t *testing.T) (PipelineJobJudgment, PipelineJobJudgment) {
			l, r := comparisonSuccessPair(t)
			r.DeclaredVerdict = "applied"
			return l, r
		},
		"BaselineApproval": func(t *testing.T) (PipelineJobJudgment, PipelineJobJudgment) {
			l, r := comparisonSuccessPair(t)
			r.BaselineApproval = &PipelineBaselineApproval{Schema: PipelineBaselineApprovalSchemaV1}
			return l, r
		},
		"ExecutionOutcome": func(t *testing.T) (PipelineJobJudgment, PipelineJobJudgment) {
			l, r := comparisonSuccessPair(t)
			r.Execution.Outcome = pipelineJobOutcomeFailed
			return l, r
		},
		"ExecutionScheduledFor": func(t *testing.T) (PipelineJobJudgment, PipelineJobJudgment) {
			l, r := comparisonSuccessPair(t)
			r.Execution.ScheduledFor = ptrTime(conflictAt.Add(-time.Hour))
			return l, r
		},
		"StorageStatus": func(t *testing.T) (PipelineJobJudgment, PipelineJobJudgment) {
			l, r := comparisonSuccessPair(t)
			r.Storage.Status = pipelineStorageUnknown
			return l, r
		},
		"StorageReceiptKind": func(t *testing.T) (PipelineJobJudgment, PipelineJobJudgment) {
			l, r := comparisonSuccessPair(t)
			r.Storage.ReceiptKind = "other_receipt"
			return l, r
		},
		"StorageReceiptSHA256": func(t *testing.T) (PipelineJobJudgment, PipelineJobJudgment) {
			l, r := comparisonSuccessPair(t)
			r.Storage.ReceiptSHA256 = strings.Repeat("e", 64)
			return l, r
		},
		"StorageStoredAt": func(t *testing.T) (PipelineJobJudgment, PipelineJobJudgment) {
			l, r := comparisonSuccessPair(t)
			r.Storage.StoredAt = ptrTime(conflictAt.Add(-4 * time.Minute))
			return l, r
		},
		"StorageRows": func(t *testing.T) (PipelineJobJudgment, PipelineJobJudgment) {
			l, r := comparisonSuccessPair(t)
			r.Storage.Rows = ptrInt(501)
			return l, r
		},
		"StorageLocationClass": func(t *testing.T) (PipelineJobJudgment, PipelineJobJudgment) {
			l, r := comparisonSuccessPair(t)
			r.Storage.LocationClass = "other_location"
			return l, r
		},
		"StorageExpectedOutputs": func(t *testing.T) (PipelineJobJudgment, PipelineJobJudgment) {
			l, r := comparisonSuccessPair(t)
			r.Storage.ExpectedOutputs = ptrInt(2)
			return l, r
		},
		"StorageCompleteOutputs": func(t *testing.T) (PipelineJobJudgment, PipelineJobJudgment) {
			l, r := comparisonSuccessPair(t)
			r.Storage.CompleteOutputs = ptrInt(2)
			return l, r
		},
		"StorageZeroRowOutputs": func(t *testing.T) (PipelineJobJudgment, PipelineJobJudgment) {
			l, r := comparisonSuccessPair(t)
			r.Storage.ZeroRowOutputs = ptrInt(1)
			return l, r
		},
		"DataAsOf": func(t *testing.T) (PipelineJobJudgment, PipelineJobJudgment) {
			l, r := comparisonSuccessPair(t)
			stale := rt("2026-12-27T00:00:00Z")
			r.Data.AsOf = &stale
			return l, r
		},
		"DataAsOfBasis": func(t *testing.T) (PipelineJobJudgment, PipelineJobJudgment) {
			l, r := comparisonSuccessPair(t)
			r.Data.AsOfBasis = "other_basis"
			return l, r
		},
		"DataRowCount": func(t *testing.T) (PipelineJobJudgment, PipelineJobJudgment) {
			l, r := comparisonSuccessPair(t)
			r.Data.RowCount = ptrInt(501)
			return l, r
		},
		"DataReferenceTimes": func(t *testing.T) (PipelineJobJudgment, PipelineJobJudgment) {
			l, r := comparisonSuccessPair(t)
			r.Data.ReferenceTimes = []time.Time{conflictAt.Add(-time.Hour)}
			return l, r
		},
		"DataReferenceTimesKnown": func(t *testing.T) (PipelineJobJudgment, PipelineJobJudgment) {
			l, r := comparisonSuccessPair(t)
			r.Data.ReferenceTimesKnown = true
			return l, r
		},
		"DataCollectionComplete": func(t *testing.T) (PipelineJobJudgment, PipelineJobJudgment) {
			l, r := comparisonSuccessPair(t)
			value := true
			r.Data.CollectionComplete = &value
			return l, r
		},
		"DataCollectionStatus": func(t *testing.T) (PipelineJobJudgment, PipelineJobJudgment) {
			l, r := comparisonSuccessPair(t)
			r.Data.CollectionStatus = v2CollectionComplete
			return l, r
		},
		"DataRowCountSharpDrop": func(t *testing.T) (PipelineJobJudgment, PipelineJobJudgment) {
			l, r := comparisonSuccessPair(t)
			value := false
			r.Data.RowCountSharpDrop = &value
			return l, r
		},
		"DataRowCountDropBasis": func(t *testing.T) (PipelineJobJudgment, PipelineJobJudgment) {
			l, r := comparisonSuccessPair(t)
			r.Data.RowCountDropBasis = "compared with previous observation"
			return l, r
		},
		"DataDateGroups": func(t *testing.T) (PipelineJobJudgment, PipelineJobJudgment) {
			l, r := comparisonSuccessPair(t)
			r.Data.DateGroups = []PipelineJobDateGroup{{GroupKey: "g", Mode: v2ModeDate, Unit: v2UnitMonth}}
			return l, r
		},
		"FailureClassification": func(t *testing.T) (PipelineJobJudgment, PipelineJobJudgment) {
			l, r := comparisonFailurePair(t)
			r.Failure.Classification = "provider_timeout"
			return l, r
		},
		"FailureReason": func(t *testing.T) (PipelineJobJudgment, PipelineJobJudgment) {
			l, r := comparisonFailurePair(t)
			r.Failure.Reason = "other_reason"
			return l, r
		},
	}
	if got, want := len(cases), reflect.TypeOf(pipelineObservationComparison{}).NumField(); got != want {
		t.Fatalf("mutation cases=%d comparator fields=%d", got, want)
	}
	for field, build := range cases {
		t.Run(field, func(t *testing.T) {
			var reference map[string]sameInstantSlotSnapshot
			var referenceHistory map[string]PipelineJobHistoryDocument
			for assignIdx, ids := range [][2]string{{"cmp-swap-a", "cmp-swap-z"}, {"cmp-swap-z", "cmp-swap-a"}} {
				left, right := build(t)
				left.JudgmentID, right.JudgmentID = ids[0], ids[1]
				if pipelineObservationContentsEqual(&left, &right) {
					t.Fatalf("field %s mutation must differ from base", field)
				}
				baseRows := []PipelineJobJudgment{baseline, preFailure, left, right}
				scenarios := map[string][]PipelineJobJudgment{
					"none":      baseRows,
					"ordinary":  append(append([]PipelineJobJudgment(nil), baseRows...), normalSuccess),
					"valid":     append(append([]PipelineJobJudgment(nil), baseRows...), validRecovery),
					"wrong_rec": append(append([]PipelineJobJudgment(nil), baseRows...), wrongRecovery),
				}
				snaps := map[string]sameInstantSlotSnapshot{}
				histories := map[string]PipelineJobHistoryDocument{}
				for name, rows := range scenarios {
					hist, snap := sameInstantEvaluate(t, rows, from, to, to, slotKey, true)
					snaps[name] = snap
					histories[name] = hist
				}
				for _, name := range []string{"none", "ordinary", "wrong_rec"} {
					snap := snaps[name]
					wantIDs := []string{"cmp-swap-a", "cmp-swap-z"}
					if !snap.Conflict || !reflect.DeepEqual(snap.ConflictIDs, wantIDs) ||
						snap.Verdict != pipelineVerdictExecutionUnknown || snap.Original != pipelineVerdictExecutionUnknown ||
						snap.Recovered || snap.HistoryCount != 0 || snap.CurrentCount != 0 || snap.HistoryLast != snap.Verdict {
						t.Fatalf("field=%s scenario=%s must remain conflict unknown with all evidence IDs: %+v", field, name, snap)
					}
				}
				valid := snaps["valid"]
				if !valid.Recovered || valid.Verdict != pipelineVerdictRecovered || valid.Original != pipelineVerdictExecutionFailed || valid.HistoryCount != 1 || valid.CurrentCount != 1 {
					t.Fatalf("field=%s valid recovery failed: %+v", field, valid)
				}
				if assignIdx == 0 {
					reference = snaps
					referenceHistory = histories
				} else {
					for name := range snaps {
						if !reflect.DeepEqual(snaps[name], reference[name]) || !reflect.DeepEqual(histories[name], referenceHistory[name]) {
							t.Fatalf("field=%s scenario=%s changed after judgment ID swap: first=%+v second=%+v", field, name, reference[name], snaps[name])
						}
					}
				}
			}
		})
	}
}

func TestObservationComparisonExcludesIdentityAndRecoveryLink(t *testing.T) {
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	slotTime := rt("2026-12-28T06:00:00Z")
	observed := rt("2026-12-28T09:00:00Z")
	recovery := sameInstantRecoveryRecord(t, "20261228T0600Z", slotTime, observed, "same-resend-run", "earlier-failure", false)
	replay := recovery
	replay.JudgmentID = "same-resend-replay-id"
	replay.Recovery = nil
	replay.Execution.FlowRunID = "different-run-id"
	if !pipelineObservationContentsEqual(&recovery, &replay) {
		t.Fatalf("recovery link, execution id, and judgment id must be excluded from comparison: recovery=%+v replay=%+v", pipelineObservationComparisonOf(&recovery), pipelineObservationComparisonOf(&replay))
	}
}

func TestSameExecutionConflictLinkedRecoveryKeepsOriginalVerdictUnknown(t *testing.T) {
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	from := rt("2026-12-28T00:00:00Z")
	to := rt("2026-12-28T12:00:00Z")
	slotTime := rt("2026-12-28T06:00:00Z")
	slotKey := "20261228T0600Z"
	conflictAt := rt("2026-12-28T06:40:00Z")
	baseline := researchTestRecord(t, "20261227T0600Z", rt("2026-12-27T06:00:00Z"), rt("2026-12-27T06:40:00Z"), "self-base", "success", "2026-12-27", 500, nil)
	for _, tc := range []struct {
		name   string
		first  sameInstantResultKind
		second sameInstantResultKind
		runID  string
	}{
		{"failed_and_cancelled_same_execution", sameInstantFailed, sameInstantCancelled, "same-exec-fc-run"},
		{"failed_and_success_same_execution", sameInstantFailed, sameInstantSuccess, "same-exec-fs-run"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			first := sameInstantRecord(t, "20261228T0600Z", slotTime, conflictAt, tc.runID, tc.first)
			second := sameInstantRecord(t, "20261228T0600Z", slotTime, conflictAt, tc.runID, tc.second)
			first.JudgmentID = "self-conflict-id-a"
			second.JudgmentID = "self-conflict-id-z"
			recovery := sameInstantRecoveryRecord(t, "20261228T0600Z", slotTime, rt("2026-12-28T09:00:00Z"), "self-recovery-run", tc.runID, false)
			rows := []PipelineJobJudgment{baseline, first, second, recovery}
			hist, snap := sameInstantEvaluate(t, rows, from, to, to, slotKey, true)
			if snap.Verdict != pipelineVerdictRecovered || !snap.Recovered || snap.Original != pipelineVerdictExecutionUnknown || snap.HistoryCount != 1 || snap.CurrentCount != 1 {
				t.Fatalf("self-conflicted linked execution must recover with original verdict unknown: %+v", snap)
			}
			found := false
			for _, ev := range hist.Events {
				if ev.Slot == slotKey && ev.Verdict == pipelineVerdictRecovered {
					found = true
					if ev.OriginalVerdict != pipelineVerdictExecutionUnknown || !ev.Recovered {
						t.Fatalf("recovered event original verdict must stay conflict-unknown: %+v", ev)
					}
				}
			}
			if !found {
				t.Fatalf("missing recovered event: %+v", hist.Events)
			}
		})
	}
}

func mergedBatchEvidenceAt(t *testing.T, rows []PipelineJobJudgment, from, to, now time.Time, slotKey string) ([]string, []string, []pipelineMergedRecoveryLink) {
	t.Helper()
	def := pipelineScheduledJobDefinitions["research_paper_collection"]
	source := preparePipelineJobStateSource(rows, "research_paper_collection", def, from, from, now)
	state := source.stateAt(now)
	entry, ok := state.SlotByKey[slotKey]
	if !ok || entry.Result.Current == nil {
		t.Fatalf("slot %s missing result current: %+v", slotKey, state.SlotByKey)
	}
	return pipelineRecordJudgmentIDs(entry.Result.Current), pipelineRecordExecutionIDs(entry.Result.Current), pipelineRecoveryLinksFor(entry.Result.Current)
}

func TestIndependent16SameExecutionReplayMetadataKeepsMergedRecoveryEvidence(t *testing.T) {
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	from := rt("2026-12-28T00:00:00Z")
	slot := rt("2026-12-28T06:00:00Z")
	obs := rt("2026-12-28T09:00:00Z")
	end := rt("2026-12-28T12:00:00Z")
	slotKey := "20261228T0600Z"
	base := researchTestRecord(t, "20261227T0600Z", rt("2026-12-27T06:00:00Z"), rt("2026-12-27T06:40:00Z"), "ind16-base", "success", "2026-12-27", 500, nil)
	fail := researchTestRecord(t, "20261228T0600Z", slot, rt("2026-12-28T06:40:00Z"), "ind16-fail", "failed", "", 0, nil)
	recovery := sameInstantRecoveryRecord(t, slotKey, slot, obs, "ind16-recovery", "ind16-fail", false)
	recovery.JudgmentID = "ind16-recovery"
	replay := researchTestRecord(t, slotKey, slot, obs, "ind16-recovery", "success", "2026-12-28", 500, map[string]any{
		"judgment_id": "ind16-replay",
		"execution": map[string]any{
			"flow_run_id": "ind16-recovery", "state_name": "Verified", "state_type": "COMPLETED",
			"outcome": "success", "scheduled_for": slot.Format(time.RFC3339),
			"started_at": slot.Add(time.Second).Format(time.RFC3339),
			"ended_at":   slot.Add(6 * time.Minute).Format(time.RFC3339), "auto_scheduled": true,
		},
		"validity": map[string]any{
			"freshness_valid_until": "2027-01-16T00:00:00Z", "grace_seconds": int64(7200),
			"next_scheduled_at": slot.Add(24 * time.Hour).UTC().Format(time.RFC3339),
		},
	})
	if !pipelineObservationContentsEqual(&recovery, &replay) {
		t.Fatal("test fixture must exclude state name, timing metadata, and validity from content comparison")
	}
	orders := [][]PipelineJobJudgment{
		{base, fail, recovery, replay},
		{replay, base, fail, recovery},
		{fail, replay, recovery, base},
		{base, fail, recovery, replay, replay, recovery},
	}
	for i, rows := range orders {
		hist, snap := sameInstantEvaluate(t, rows, from, end, end, slotKey, true)
		if snap.Conflict || !snap.Recovered || snap.Verdict != pipelineVerdictRecovered || snap.Original != pipelineVerdictExecutionFailed ||
			snap.CurrentCount != 1 || snap.HistoryCount != 1 || snap.HistoryLast != pipelineVerdictRecovered || len(hist.Events) == 0 {
			t.Fatalf("order %d equal-content replay must keep recovery: %+v history=%+v", i, snap, hist.Events)
		}
		ids, execIDs, links := mergedBatchEvidenceAt(t, rows, from, end, end, slotKey)
		if !reflect.DeepEqual(ids, []string{"ind16-recovery", "ind16-replay"}) || !reflect.DeepEqual(execIDs, []string{"ind16-recovery"}) || len(links) != 1 {
			t.Fatalf("order %d merged lists lost evidence: ids=%v exec=%v links=%+v", i, ids, execIDs, links)
		}
	}
}

func TestIndependent16DistinctRecoveryClaimsSameContentMergeAndValidateEachLink(t *testing.T) {
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	from := rt("2026-12-28T00:00:00Z")
	slot := rt("2026-12-28T06:00:00Z")
	obs := rt("2026-12-28T09:00:00Z")
	end := rt("2026-12-28T12:00:00Z")
	slotKey := "20261228T0600Z"
	base := researchTestRecord(t, "20261227T0600Z", rt("2026-12-27T06:00:00Z"), rt("2026-12-27T06:40:00Z"), "ind16-base", "success", "2026-12-27", 500, nil)
	fail := researchTestRecord(t, "20261228T0600Z", slot, rt("2026-12-28T06:40:00Z"), "ind16-fail", "failed", "", 0, nil)
	recoveryA := sameInstantRecoveryRecord(t, slotKey, slot, obs, "ind16-recovery-a", "ind16-fail", false)
	recoveryB := sameInstantRecoveryRecord(t, slotKey, slot, obs, "ind16-recovery-b", "ind16-fail", false)
	recoveryA.JudgmentID = "ind16-judgment-a"
	recoveryB.JudgmentID = "ind16-judgment-b"
	if !pipelineObservationContentsEqual(&recoveryA, &recoveryB) {
		t.Fatal("two recovery claims with same content must compare equal")
	}
	for i, rows := range [][]PipelineJobJudgment{
		{base, fail, recoveryA, recoveryB},
		{recoveryB, base, fail, recoveryA},
		{recoveryA, recoveryB, fail, recoveryA, base},
	} {
		hist, snap := sameInstantEvaluate(t, rows, from, end, end, slotKey, true)
		if snap.Conflict || !snap.Recovered || snap.Verdict != pipelineVerdictRecovered || snap.Original != pipelineVerdictExecutionFailed ||
			snap.CurrentCount != 1 || snap.HistoryCount != 1 || snap.HistoryLast != pipelineVerdictRecovered || len(hist.Events) == 0 {
			t.Fatalf("order %d equal-content recoveries must merge to recovered 1: %+v history=%+v", i, snap, hist.Events)
		}
		ids, execIDs, links := mergedBatchEvidenceAt(t, rows, from, end, end, slotKey)
		wantExec := []string{"ind16-recovery-a", "ind16-recovery-b"}
		wantIDs := []string{"ind16-judgment-a", "ind16-judgment-b"}
		if !reflect.DeepEqual(ids, wantIDs) || !reflect.DeepEqual(execIDs, wantExec) || len(links) != 2 {
			t.Fatalf("order %d merged lists lost evidence: ids=%v exec=%v links=%+v", i, ids, execIDs, links)
		}
	}
	// One matching link and one wrong link with equal comparison content:
	// valid link recovers once, invalid link stays as evidence and never changes state.
	wrong := sameInstantRecoveryRecord(t, slotKey, slot, obs, "ind16-recovery-wrong", "ind16-missing-failure", false)
	wrong.JudgmentID = "ind16-judgment-wrong"
	if !pipelineObservationContentsEqual(&recoveryA, &wrong) {
		t.Fatal("wrong link differs only in recovery linkage excluded from content comparison")
	}
	rows := []PipelineJobJudgment{base, fail, wrong, recoveryA}
	_, snap := sameInstantEvaluate(t, rows, from, end, end, slotKey, true)
	if snap.Conflict || !snap.Recovered || snap.Verdict != pipelineVerdictRecovered || snap.CurrentCount != 1 || snap.HistoryCount != 1 {
		t.Fatalf("valid link among equal-content claims must recover once: %+v", snap)
	}
	ids, execIDs, links := mergedBatchEvidenceAt(t, rows, from, end, end, slotKey)
	if !reflect.DeepEqual(ids, []string{"ind16-judgment-a", "ind16-judgment-wrong"}) ||
		!reflect.DeepEqual(execIDs, []string{"ind16-recovery-a", "ind16-recovery-wrong"}) || len(links) != 2 {
		t.Fatalf("valid+invalid merge evidence lists incomplete: ids=%v exec=%v links=%+v", ids, execIDs, links)
	}
	// All links invalid: not recovered, existing unknown/rejection behavior, evidence retained.
	onlyWrong := []PipelineJobJudgment{base, fail, wrong}
	_, wrongSnap := sameInstantEvaluate(t, onlyWrong, from, end, end, slotKey, true)
	if wrongSnap.Recovered || wrongSnap.Verdict == pipelineVerdictRecovered || wrongSnap.Verdict != pipelineVerdictRecoveryLinkMismatch {
		t.Fatalf("all-invalid equal-content recovery claims must keep rejection: %+v", wrongSnap)
	}
	ids, _, links = mergedBatchEvidenceAt(t, onlyWrong, from, end, end, slotKey)
	if !reflect.DeepEqual(ids, []string{"ind16-judgment-wrong"}) || len(links) != 1 {
		t.Fatalf("rejected claim must retain evidence: ids=%v links=%+v", ids, links)
	}
}

func TestMergeSameInstantObservationsInputOrderIdempotentAndDuplicateInvariant(t *testing.T) {
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	slot := rt("2026-12-28T06:00:00Z")
	obs := rt("2026-12-28T09:00:00Z")
	slotKey := "20261228T0600Z"
	baseRecovery := sameInstantRecoveryRecord(t, slotKey, slot, obs, "merge-run-0", "merge-fail-0", false)
	baseRecovery.JudgmentID = "merge-id-0"
	var templates []PipelineJobJudgment
	for i := 0; i < 4; i++ {
		rec := baseRecovery
		rec.JudgmentID = fmt.Sprintf("merge-id-%d", i)
		rec.Execution.FlowRunID = fmt.Sprintf("merge-run-%d", i)
		rec.Recovery = &PipelineJobRecovery{
			RecoveryExecutionID:        rec.Execution.FlowRunID,
			OriginalFailureExecutionID: fmt.Sprintf("merge-fail-%d", i),
			OriginalSlot:               slotKey,
			OriginalSlotTime:           slot,
			StoredOriginalSlot:         slotKey,
		}
		rec.Execution.StateName = []string{"Completed", "Verified", "Success", "Completed"}[i]
		rec.Execution.StartedAt = &[]time.Time{slot, slot.Add(time.Second), slot.Add(2 * time.Second), slot}[i]
		if i == 3 {
			rec.Execution.StateName = "Verified"
			rec.Execution.StartedAt = &slot
		}
		validity := rec.Validity.FreshnessValidUntil
		if i%2 == 1 && validity != nil {
			v := validity.Add(time.Hour)
			rec.Validity.FreshnessValidUntil = &v
		}
		templates = append(templates, rec)
	}
	if merged := mergeSameInstantObservations(templates); merged.Conflict {
		t.Fatalf("same content with excluded metadata and different links must not conflict: %+v", merged)
	}
	var reference string
	rng := rand.New(rand.NewSource(22016))
	for iter := 0; iter < 80; iter++ {
		input := make([]PipelineJobJudgment, 0, len(templates)+3)
		perm := rng.Perm(len(templates))
		for _, idx := range perm {
			input = append(input, templates[idx])
		}
		// Repeated duplicate observations must not change the merged result.
		input = append(input, templates[rng.Intn(len(templates))], templates[rng.Intn(len(templates))])
		merged := mergeSameInstantObservations(input)
		if merged.Conflict {
			t.Fatalf("iter %d unexpected conflict", iter)
		}
		if len(merged.JudgmentIDs) != 4 || len(merged.ExecutionIDs) != 4 || len(merged.RecoveryLinks) != 4 {
			t.Fatalf("iter %d merged lists lost or duplicated evidence: ids=%v exec=%v links=%+v", iter, merged.JudgmentIDs, merged.ExecutionIDs, merged.RecoveryLinks)
		}
		signature := stringMustJSON(t, merged.Content) + "|" + strings.Join(merged.JudgmentIDs, ",") + "|" +
			strings.Join(merged.ExecutionIDs, ",") + "|" + fmt.Sprintf("%+v", merged.RecoveryLinks)
		if iter == 0 {
			reference = signature
		} else if signature != reference {
			t.Fatalf("iter %d merge changed with input order/duplicates", iter)
		}
		// Applying the merge to its own result is idempotent.
		again := mergeSameInstantObservations([]PipelineJobJudgment{merged.Content})
		againSig := stringMustJSON(t, again.Content) + "|" + strings.Join(again.JudgmentIDs, ",") + "|" +
			strings.Join(again.ExecutionIDs, ",") + "|" + fmt.Sprintf("%+v", again.RecoveryLinks)
		if againSig != signature {
			t.Fatalf("iter %d merge is not idempotent: once=%s twice=%s", iter, signature, againSig)
		}
	}
	// Any compared content difference is a conflict and retains all evidence IDs.
	conflicting := append([]PipelineJobJudgment(nil), templates...)
	rows := int64(501)
	conflicting[2].Storage.Rows = &rows
	conflict := mergeSameInstantObservations(conflicting)
	if !conflict.Conflict || len(conflict.JudgmentIDs) != 4 || len(conflict.ExecutionIDs) != 4 || len(conflict.RecoveryLinks) != 4 {
		t.Fatalf("content difference must conflict with all evidence: %+v", conflict)
	}
}

func TestConflictingRecoveryFailureRetrySequenceAndSameInstant(t *testing.T) {
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	from := rt("2026-12-28T00:00:00Z")
	slot := rt("2026-12-28T06:00:00Z")
	slotKey := "20261228T0600Z"
	end := rt("2026-12-28T12:00:00Z")
	base := researchTestRecord(t, "20261227T0600Z", rt("2026-12-27T06:00:00Z"), rt("2026-12-27T06:40:00Z"), "hist-base", "success", "2026-12-27", 500, nil)
	failA := researchTestRecord(t, slotKey, slot, rt("2026-12-28T06:40:00Z"), "hist-run-a", "failed", "", 0, nil)
	failA.JudgmentID = "hist-judgment-a"
	makeB := func(successAt, failureAt time.Time) (PipelineJobJudgment, PipelineJobJudgment) {
		successB := sameInstantRecoveryRecord(t, slotKey, slot, successAt, "hist-run-b", "hist-run-a", false)
		successB.JudgmentID = "hist-judgment-b-success"
		failureB := researchTestRecord(t, slotKey, slot, failureAt, "hist-run-b", "failed", "", 0, nil)
		failureB.JudgmentID = "hist-judgment-b-failure"
		return successB, failureB
	}
	makeC := func(at time.Time) PipelineJobJudgment {
		recoveryC := sameInstantRecoveryRecord(t, slotKey, slot, at, "hist-run-c", "hist-run-a", false)
		recoveryC.JudgmentID = "hist-judgment-c-success"
		return recoveryC
	}
	// Stored conflicting sequence: A failure -> B recovery success -> B failure
	// -> C retry recovery success, total failed 2, success 2, linkages 2.
	bSuccess, bFailure := makeB(rt("2026-12-28T09:00:00Z"), rt("2026-12-28T09:05:00Z"))
	cSuccess := makeC(rt("2026-12-28T10:00:00Z"))
	rows := []PipelineJobJudgment{base, failA, bSuccess, bFailure, cSuccess}
	full := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: end, Limit: 500}, rows, end)
	validateHistoryDocument(t, full)
	var transitions []string
	for _, ev := range full.Events {
		if ev.Slot == slotKey {
			transitions = append(transitions, ev.ObservedAt+" "+ev.Verdict)
		}
	}
	wantTransitions := []string{
		"2026-12-28T06:40:00Z execution_failed",
		"2026-12-28T09:00:00Z recovered",
		"2026-12-28T09:05:00Z execution_failed",
		"2026-12-28T10:00:00Z recovered",
	}
	if !reflect.DeepEqual(transitions, wantTransitions) {
		t.Fatalf("recovery/failure/retry transitions=%v want %v", transitions, wantTransitions)
	}
	if full.SlotSummary.Recovered != 1 {
		t.Fatalf("two linkages must count one recovered slot after C: %+v", full.SlotSummary)
	}
	// Prefix states: B success is recovered at its own cutoff; B failure later
	// downgrades to failed; C recovery returns recovered once.
	_, snapAtB := sameInstantEvaluate(t, rows, from, rt("2026-12-28T09:00:00Z"), rt("2026-12-28T09:00:00Z"), slotKey, true)
	if snapAtB.Verdict != pipelineVerdictRecovered || !snapAtB.Recovered || snapAtB.CurrentCount != 1 || snapAtB.HistoryLast != pipelineVerdictRecovered {
		t.Fatalf("B success cutoff must be recovered: %+v", snapAtB)
	}
	bFailureObserved := bFailure.ObservedAt
	_, snapAfterB := sameInstantEvaluate(t, rows, from, bFailureObserved, bFailureObserved, slotKey, true)
	if snapAfterB.Verdict != pipelineVerdictExecutionFailed || snapAfterB.Recovered || snapAfterB.CurrentCount != 0 || snapAfterB.HistoryLast != pipelineVerdictExecutionFailed {
		t.Fatalf("later B failure must downgrade and not stay recovered: %+v", snapAfterB)
	}
	_, snapAfterC := sameInstantEvaluate(t, rows, from, end, end, slotKey, true)
	if snapAfterC.Verdict != pipelineVerdictRecovered || !snapAfterC.Recovered || snapAfterC.Original != pipelineVerdictExecutionFailed ||
		snapAfterC.CurrentCount != 1 || snapAfterC.HistoryCount != 1 || snapAfterC.HistoryLast != pipelineVerdictRecovered {
		t.Fatalf("C valid retry must recover the slot once: %+v", snapAfterC)
	}
	// Extending To never changes earlier transitions.
	for _, cutoffText := range []string{"2026-12-28T06:40:00Z", "2026-12-28T09:00:00Z", "2026-12-28T09:05:00Z", "2026-12-28T10:00:00Z"} {
		cutoff := rt(cutoffText)
		short := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: cutoff, Limit: 500}, rows, cutoff)
		validateHistoryDocument(t, short)
		if len(short.Events) > len(full.Events) || !reflect.DeepEqual(short.Events, full.Events[:len(short.Events)]) {
			t.Fatalf("cutoff %s changed earlier transitions: short=%+v full=%+v", cutoffText, short.Events, full.Events)
		}
	}
	// Same timestamp for B success, B failure, and C retry: differing content is
	// conflict-unknown, never recovered, with all evidence IDs retained.
	sameAt := rt("2026-12-28T09:00:00Z")
	bSuccessSame, bFailureSame := makeB(sameAt, sameAt)
	cSuccessSame := makeC(sameAt)
	sameRows := []PipelineJobJudgment{base, failA, bSuccessSame, bFailureSame, cSuccessSame}
	for _, cutoff := range []time.Time{sameAt, end} {
		_, snap := sameInstantEvaluate(t, sameRows, from, cutoff, cutoff, slotKey, true)
		if !snap.Conflict || snap.Verdict != pipelineVerdictExecutionUnknown || snap.Original != pipelineVerdictExecutionUnknown ||
			snap.Recovered || snap.CurrentCount != 0 || snap.HistoryCount != 0 || snap.HistoryLast != pipelineVerdictExecutionUnknown ||
			!reflect.DeepEqual(snap.ConflictIDs, []string{"hist-judgment-b-failure", "hist-judgment-b-success", "hist-judgment-c-success"}) {
			t.Fatalf("same-instant B success/failure/C retry must stay conflict unknown: %+v", snap)
		}
	}
	// B success and B failure at the same timestamp conflict-unknown; C's valid
	// recovery strictly after the conflict resolves that conflict and counts one.
	sameBAt := rt("2026-12-28T09:00:00Z")
	bSuccessConflict, bFailureConflict := makeB(sameBAt, sameBAt)
	cAfterConflict := makeC(rt("2026-12-28T10:00:00Z"))
	conflictThenRetryRows := []PipelineJobJudgment{base, failA, bSuccessConflict, bFailureConflict, cAfterConflict}
	conflictHist := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: end, Limit: 500}, conflictThenRetryRows, end)
	validateHistoryDocument(t, conflictHist)
	var conflictTransitions []string
	for _, ev := range conflictHist.Events {
		if ev.Slot == slotKey {
			conflictTransitions = append(conflictTransitions, ev.ObservedAt+" "+ev.Verdict)
		}
	}
	wantConflictTransitions := []string{
		"2026-12-28T06:40:00Z execution_failed",
		"2026-12-28T09:00:00Z execution_unknown",
		"2026-12-28T10:00:00Z recovered",
	}
	if !reflect.DeepEqual(conflictTransitions, wantConflictTransitions) || conflictHist.SlotSummary.Recovered != 1 {
		t.Fatalf("B same-instant conflict then C recovery transitions=%v summary=%+v want=%v", conflictTransitions, conflictHist.SlotSummary, wantConflictTransitions)
	}
	_, snapAtConflict := sameInstantEvaluate(t, conflictThenRetryRows, from, sameBAt, sameBAt, slotKey, true)
	if !snapAtConflict.Conflict || snapAtConflict.Verdict != pipelineVerdictExecutionUnknown || snapAtConflict.Original != pipelineVerdictExecutionUnknown || snapAtConflict.Recovered || snapAtConflict.CurrentCount != 0 {
		t.Fatalf("B success and failure at one instant must be conflict unknown before C: %+v", snapAtConflict)
	}
	// If A failure and both retry recoveries share the same timestamp, they
	// also conflict rather than choosing a success.
	aSame := failA
	aSame.ObservedAt = sameAt
	aSame.JudgmentID = "hist-judgment-a-same"
	aSameRows := []PipelineJobJudgment{base, aSame, makeC(sameAt)}
	_, snapASame := sameInstantEvaluate(t, aSameRows, from, end, end, slotKey, true)
	if !snapASame.Conflict || snapASame.Verdict != pipelineVerdictExecutionUnknown || snapASame.Recovered || snapASame.CurrentCount != 0 ||
		!reflect.DeepEqual(snapASame.ConflictIDs, []string{"hist-judgment-a-same", "hist-judgment-c-success"}) {
		t.Fatalf("same-instant A failure and C recovery must conflict: %+v", snapASame)
	}
}
