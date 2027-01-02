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
