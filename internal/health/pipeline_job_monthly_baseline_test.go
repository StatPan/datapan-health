package health

import (
	"strings"
	"testing"
	"time"
)

func monthlyBaselineRecord(t *testing.T, job, domain, cron, timezone, id, runID string, slotTime time.Time, outcome, asOf, failureRun string) PipelineJobJudgment {
	t.Helper()
	return baselineFixtureRecord(t, job, domain, cron, timezone, id, runID, slotTime,
		slotTime.Add(10*time.Minute), outcome, asOf, failureRun)
}

func realestateMonthlyRecord(t *testing.T, id, runID string, slotTime time.Time, outcome, asOf, failureRun string) PipelineJobJudgment {
	t.Helper()
	return monthlyBaselineRecord(t, "realestate_apt_trade_collection", "realestate", "0 6 10 * *", "UTC", id, runID, slotTime, outcome, asOf, failureRun)
}

func monthlyRealestateStatus(t *testing.T, records []PipelineJobJudgment, now time.Time) (PipelineDomainStatus, PipelineFreshnessStatusDocument) {
	t.Helper()
	job := "realestate_apt_trade_collection"
	definition := pipelineScheduledJobDefinitions[job]
	evals := map[string]pipelineJobEvaluation{
		job: evaluateActiveJob(job, definition, records, now.Add(-pipelineJobStatusLookback), now, now),
	}
	status := buildPipelineDomainStatus("realestate", evals, now)
	doc := PipelineFreshnessStatusDocument{
		SchemaVersion: PipelineFreshnessStatusSchemaVersion,
		GeneratedAt:   now.UTC().Format(time.RFC3339),
		ReceiptState:  PipelineReceiptStateFresh,
		Domains:       []PipelineDomainStatus{status},
	}
	doc.Summary = summarizePipelineDomains(doc.Domains)
	doc.OverallState = computePipelineOverallState(doc.Summary)
	doc.BlockedDomains = blockedPipelineDomains(doc.Domains)
	doc.GatePassed = len(doc.BlockedDomains) == 0
	return status, doc
}

func TestMonthlyPriorBaselineScheduleHelpers(t *testing.T) {
	rt := func(v string) time.Time {
		t.Helper()
		return transitionTime(t, v)
	}
	prev, ok, err := pipelinePreviousExpectedSlot("realestate_apt_trade_collection", rt("2027-02-10T06:00:00Z"))
	if err != nil || !ok || !prev.Equal(rt("2027-01-10T06:00:00Z")) {
		t.Fatalf("realestate previous slot=%s ok=%t err=%v", prev.Format(time.RFC3339), ok, err)
	}
	prev, ok, err = pipelinePreviousExpectedSlot("kosis_industry_collection", rt("2027-01-28T00:00:00Z"))
	if err != nil || !ok || !prev.Equal(rt("2026-12-31T00:00:00Z")) {
		t.Fatalf("kosis previous slot=%s ok=%t err=%v", prev.Format(time.RFC3339), ok, err)
	}
	prev, ok, err = pipelinePreviousExpectedSlot("kosis_industry_collection", rt("2027-02-28T00:00:00Z"))
	if err != nil || !ok || !prev.Equal(rt("2027-01-31T00:00:00Z")) {
		t.Fatalf("kosis february previous slot=%s ok=%t err=%v", prev.Format(time.RFC3339), ok, err)
	}
	now := rt("2027-02-10T09:00:00Z")
	windowFrom := now.Add(-pipelineJobStatusLookback)
	if support := pipelinePriorBaselineSupportSlots("realestate_apt_trade_collection", pipelineScheduledJobDefinitions["realestate_apt_trade_collection"], windowFrom, windowFrom, now); len(support) != 1 {
		t.Fatalf("realestate support slots=%v want 1", support)
	}
	for _, job := range []string{"fred_macro_collection", "support_program_collection", "peti_disclosure"} {
		definition := pipelineScheduledJobDefinitions[job]
		if support := pipelinePriorBaselineSupportSlots(job, definition, windowFrom, windowFrom, now); len(support) != 0 {
			t.Fatalf("short-gap job %s unexpectedly has prior support slots=%v", job, support)
		}
	}
}

func TestMonthlyPriorBaselineNextMonthHealthyAndGatePass(t *testing.T) {
	firstSlot := transitionTime(t, "2027-01-10T06:00:00Z")
	first := realestateMonthlyRecord(t, "monthly-first", "monthly-first-run", firstSlot, "success", "2027-01-10", "")
	firstNow := transitionTime(t, "2027-01-10T09:00:00Z")
	firstPublic := EvaluatePipelineJobFreshness([]PipelineJobJudgment{first}, nil, firstNow)
	validateStatusDocument(t, firstPublic)
	firstStatus, _ := monthlyRealestateStatus(t, []PipelineJobJudgment{first}, firstNow)
	if firstStatus.State != PipelineStateUnknown || firstStatus.Reason != "data_date_baseline_missing" {
		t.Fatalf("first monthly slot without baseline=%+v", firstStatus)
	}
	firstHistory := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "realestate", From: firstNow.Add(-pipelineJobStatusLookback), To: firstNow, Limit: 100}, []PipelineJobJudgment{first}, firstNow)
	validateHistoryDocument(t, firstHistory)
	transitionHistoryEvent(t, firstHistory, func(e PipelineJobHistoryEvent) bool {
		return e.Slot == "20270110T0600Z" && e.Verdict == pipelineVerdictDataDateBaselineMissing
	})
	if firstHistory.SlotSummary.Expected != 1 || firstHistory.SlotSummary.Unknown != 1 || firstHistory.SlotSummary.Healthy != 0 {
		t.Fatalf("first monthly history summary=%+v", firstHistory.SlotSummary)
	}

	secondSlot := transitionTime(t, "2027-02-10T06:00:00Z")
	second := realestateMonthlyRecord(t, "monthly-second", "monthly-second-run", secondSlot, "success", "2027-02-10", "")
	now := transitionTime(t, "2027-02-10T09:00:00Z")
	publicDoc := EvaluatePipelineJobFreshness([]PipelineJobJudgment{first, second}, nil, now)
	validateStatusDocument(t, publicDoc)
	status, doc := monthlyRealestateStatus(t, []PipelineJobJudgment{first, second}, now)
	if status.State != PipelineStateHealthy || status.Severity != PipelineSeverityOK || status.Reason != "healthy" {
		t.Fatalf("next-month healthy status=%+v", status)
	}
	if status.PreStartHistoryUnknown || status.ObservationPeriodShort {
		t.Fatalf("next-month notes pre_start=%t short=%t want false/false", status.PreStartHistoryUnknown, status.ObservationPeriodShort)
	}
	ev := evaluateActiveJob("realestate_apt_trade_collection", pipelineScheduledJobDefinitions["realestate_apt_trade_collection"],
		[]PipelineJobJudgment{first, second}, now.Add(-pipelineJobStatusLookback), now, now)
	if ev.Verdict.ExpectedSlots != 1 || ev.Verdict.HealthySlots != 1 || ev.Verdict.UnknownSlots != 0 {
		t.Fatalf("prior baseline must not count as a current slot: %+v", ev.Verdict)
	}
	gate := EvaluatePipelineReleaseGate(doc, []string{"realestate"})
	if !gate.GatePassed {
		t.Fatalf("monthly healthy gate should pass: %+v", gate)
	}
	if _, ok := BuildPipelineWebhookAlert(doc); ok {
		t.Fatal("monthly healthy domain should not build webhook alerts")
	}
	if summary := transitionGatus(t, doc, "realestate"); !summary.Success || summary.ErrorClass != "" {
		t.Fatalf("monthly healthy gatus=%+v", summary)
	}
	history := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "realestate", From: now.Add(-pipelineJobStatusLookback), To: now, Limit: 100}, []PipelineJobJudgment{first, second}, now)
	validateHistoryDocument(t, history)
	transitionHistoryEvent(t, history, func(e PipelineJobHistoryEvent) bool {
		return e.Slot == "20270210T0600Z" && e.Verdict == pipelineVerdictHealthy && e.EventType == "slot_healthy"
	})
	for _, event := range history.Events {
		if event.Slot == "20270110T0600Z" {
			t.Fatalf("prior baseline slot must stay outside current window events: %+v", event)
		}
	}
	if history.SlotSummary.Expected != 1 || history.SlotSummary.Healthy != 1 || history.SlotSummary.Unknown != 0 {
		t.Fatalf("monthly history summary=%+v", history.SlotSummary)
	}
}

func TestMonthlyPriorBaselineStalledBlocks(t *testing.T) {
	firstSlot := transitionTime(t, "2027-01-10T06:00:00Z")
	first := realestateMonthlyRecord(t, "monthly-stall-first", "monthly-stall-first-run", firstSlot, "success", "2027-01-10", "")
	secondSlot := transitionTime(t, "2027-02-10T06:00:00Z")
	second := realestateMonthlyRecord(t, "monthly-stall-second", "monthly-stall-second-run", secondSlot, "success", "2027-01-10", "")
	now := transitionTime(t, "2027-02-10T09:00:00Z")
	records := []PipelineJobJudgment{first, second}
	publicDoc := EvaluatePipelineJobFreshness(records, nil, now)
	validateStatusDocument(t, publicDoc)
	status, doc := monthlyRealestateStatus(t, records, now)
	if status.State != PipelineStateDataDateStalled || status.Severity != PipelineSeverityCritical || status.Reason != "data_date_stalled" {
		t.Fatalf("next-month stalled status=%+v", status)
	}
	gate := EvaluatePipelineReleaseGate(doc, []string{"realestate"})
	if gate.GatePassed || gate.DataAxis.Reasons["realestate"] != "data_date_stalled:data_date_stalled" {
		t.Fatalf("stalled gate=%+v", gate)
	}
	line := transitionAlertLine(mustBuildPipelineWebhook(t, doc), "realestate")
	if !strings.HasPrefix(line, "[CRITICAL] realestate: data_date_stalled (data_date_stalled") || !strings.Contains(line, "data_date=2027-01-10") {
		t.Fatalf("stalled webhook line=%q", line)
	}
	if summary := transitionGatus(t, doc, "realestate"); summary.Success || summary.ErrorClass != "data_date_stalled:data_date_stalled" {
		t.Fatalf("stalled gatus=%+v", summary)
	}
	history := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "realestate", From: now.Add(-pipelineJobStatusLookback), To: now, Limit: 100}, records, now)
	validateHistoryDocument(t, history)
	transitionHistoryEvent(t, history, func(e PipelineJobHistoryEvent) bool {
		return e.Slot == "20270210T0600Z" && e.Verdict == pipelineVerdictDataDateStalled && e.EventType == "slot_data_date_stalled"
	})
	if history.SlotSummary.Expected != 1 || history.SlotSummary.Unknown != 1 || history.SlotSummary.Healthy != 0 {
		t.Fatalf("stalled history summary=%+v", history.SlotSummary)
	}
}

func TestMonthlyPriorBaselineMissingOrUnconfirmedStaysUnknown(t *testing.T) {
	now := transitionTime(t, "2027-02-10T09:00:00Z")
	secondSlot := transitionTime(t, "2027-02-10T06:00:00Z")
	firstSlot := transitionTime(t, "2027-01-10T06:00:00Z")
	current := realestateMonthlyRecord(t, "monthly-current", "monthly-current-run", secondSlot, "success", "2027-02-10", "")
	baseFirst := realestateMonthlyRecord(t, "monthly-prior-failed", "monthly-prior-failed-run", firstSlot, "failed", "", "")
	unverified := realestateMonthlyRecord(t, "monthly-prior-unverified", "monthly-prior-unverified-run", firstSlot, "success", "2027-01-10", "")
	unverified.Storage.Status = pipelineStorageMissing
	conflictA := realestateMonthlyRecord(t, "monthly-prior-conflict-a", "monthly-prior-conflict-run-a", firstSlot, "success", "2027-01-10", "")
	conflictB := conflictA
	conflictB.JudgmentID = "monthly-prior-conflict-b"
	conflictB.Execution.FlowRunID = "monthly-prior-conflict-run-b"
	rows := int64(101)
	conflictB.Storage.Rows = &rows

	for _, tc := range []struct {
		name    string
		records []PipelineJobJudgment
	}{
		{"previous_month_missing", []PipelineJobJudgment{current}},
		{"previous_month_failed", []PipelineJobJudgment{baseFirst, current}},
		{"previous_month_storage_unverified", []PipelineJobJudgment{unverified, current}},
		{"previous_month_conflict", []PipelineJobJudgment{conflictA, conflictB, current}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			publicDoc := EvaluatePipelineJobFreshness(tc.records, nil, now)
			validateStatusDocument(t, publicDoc)
			status, doc := monthlyRealestateStatus(t, tc.records, now)
			if status.State != PipelineStateUnknown || status.Severity != PipelineSeverityUnknown {
				t.Fatalf("%s status=%+v", tc.name, status)
			}
			if status.Reason != "data_date_baseline_missing" && status.Reason != pipelineReasonDataDateBaselineOutsideCoverage {
				t.Fatalf("%s reason=%s want missing/outside baseline", tc.name, status.Reason)
			}
			gate := EvaluatePipelineReleaseGate(doc, []string{"realestate"})
			if gate.GatePassed {
				t.Fatalf("%s gate should be blocked: %+v", tc.name, gate)
			}
			history := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "realestate", From: now.Add(-pipelineJobStatusLookback), To: now, Limit: 100}, tc.records, now)
			validateHistoryDocument(t, history)
			transitionHistoryEvent(t, history, func(e PipelineJobHistoryEvent) bool {
				return e.Slot == "20270210T0600Z" && e.Verdict == pipelineVerdictDataDateBaselineMissing
			})
			if history.SlotSummary.Expected != 1 || history.SlotSummary.Unknown != 1 || history.SlotSummary.Healthy != 0 {
				t.Fatalf("%s history summary=%+v", tc.name, history.SlotSummary)
			}
			if line := transitionAlertLine(mustBuildPipelineWebhook(t, doc), "realestate"); !strings.Contains(line, "[UNKNOWN] realestate: unknown") {
				t.Fatalf("%s webhook line=%q", tc.name, line)
			}
			if summary := transitionGatus(t, doc, "realestate"); summary.Success || !strings.HasPrefix(summary.ErrorClass, "unknown:") {
				t.Fatalf("%s gatus=%+v", tc.name, summary)
			}
		})
	}
}

func TestMonthlyPriorBaselineKosisMonthEndGapAndDailyUnchanged(t *testing.T) {
	kosisDec := monthlyBaselineRecord(t, "kosis_industry_collection", "macro", "0 9 28-31 * *", "Asia/Seoul",
		"kosis-prior-dec", "kosis-prior-dec-run", transitionTime(t, "2026-12-31T00:00:00Z"), "success", "2026-12-31", "")
	kosisJan := monthlyBaselineRecord(t, "kosis_industry_collection", "macro", "0 9 28-31 * *", "Asia/Seoul",
		"kosis-current-jan", "kosis-current-jan-run", transitionTime(t, "2027-01-28T00:00:00Z"), "success", "2027-01-28", "")
	now := transitionTime(t, "2027-01-28T03:00:00Z")
	definition := pipelineScheduledJobDefinitions["kosis_industry_collection"]
	ev := evaluateActiveJob("kosis_industry_collection", definition, []PipelineJobJudgment{kosisDec, kosisJan}, now.Add(-pipelineJobStatusLookback), now, now)
	if ev.Verdict.Verdict != pipelineVerdictHealthy || ev.Verdict.HealthySlots != 1 || ev.Verdict.ExpectedSlots != 1 {
		t.Fatalf("kosis month-end prior baseline verdict=%+v", ev.Verdict)
	}

	// Existing daily judgment stays unchanged: the previous day is still inside
	// the ordinary loaded range and produces the same healthy result.
	dailyDef := pipelineScheduledJobDefinitions["fred_macro_collection"]
	prevDay := monthlyBaselineRecord(t, "fred_macro_collection", "macro", "30 8 * * *", "UTC",
		"fred-daily-prev", "fred-daily-prev-run", transitionTime(t, "2027-02-09T08:30:00Z"), "success", "2027-02-09", "")
	curDay := monthlyBaselineRecord(t, "fred_macro_collection", "macro", "30 8 * * *", "UTC",
		"fred-daily-current", "fred-daily-current-run", transitionTime(t, "2027-02-10T08:30:00Z"), "success", "2027-02-10", "")
	dailyNow := transitionTime(t, "2027-02-10T09:00:00Z")
	dailyStart := transitionTime(t, "2027-02-09T09:00:00Z")
	dailyEv := evaluateActiveJob("fred_macro_collection", dailyDef, []PipelineJobJudgment{prevDay, curDay}, dailyStart, dailyNow, dailyNow)
	if dailyEv.Verdict.Verdict != pipelineVerdictHealthy || dailyEv.Verdict.ExpectedSlots != 1 || dailyEv.Verdict.HealthySlots != 1 {
		t.Fatalf("daily judgment changed: %+v", dailyEv.Verdict)
	}
}
