package health

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

type monthlyStatusExpectation struct {
	name      string
	verdict   string
	state     string
	severity  string
	reason    string
	eventType string
	healthy   bool
}

var monthlyStatusExpectations = []monthlyStatusExpectation{
	{name: "healthy", verdict: pipelineVerdictHealthy, state: PipelineStateHealthy, severity: PipelineSeverityOK, reason: "healthy", eventType: "slot_healthy", healthy: true},
	{name: "failed", verdict: pipelineVerdictExecutionFailed, state: PipelineStateProjectionStalled, severity: PipelineSeverityCritical, reason: "execution_failed", eventType: "slot_execution_failed"},
	{name: "missing", verdict: pipelineVerdictRecordMissing, state: PipelineStateUnknown, severity: PipelineSeverityUnknown, reason: "expected_slot_record_missing", eventType: "slot_missing_record"},
	{name: "stalled", verdict: pipelineVerdictDataDateStalled, state: PipelineStateDataDateStalled, severity: PipelineSeverityCritical, reason: "data_date_stalled", eventType: "slot_data_date_stalled"},
}

func monthlyStatusScenarioRecords(t *testing.T, job, domain, cron, timezone string, priorSlot, currentSlot time.Time, priorDate, currentDate, outcome string) []PipelineJobJudgment {
	t.Helper()
	prefix := job + "-" + outcome + "-" + currentSlot.Format("20060102")
	prior := monthlyBaselineRecord(t, job, domain, cron, timezone,
		prefix+"-prior", prefix+"-prior-run", priorSlot, "success", priorDate, "")
	switch outcome {
	case "healthy":
		current := monthlyBaselineRecord(t, job, domain, cron, timezone,
			prefix+"-current", prefix+"-current-run", currentSlot, "success", currentDate, "")
		return []PipelineJobJudgment{prior, current}
	case "failed":
		current := monthlyBaselineRecord(t, job, domain, cron, timezone,
			prefix+"-current", prefix+"-current-run", currentSlot, "failed", "", "")
		return []PipelineJobJudgment{prior, current}
	case "stalled":
		current := monthlyBaselineRecord(t, job, domain, cron, timezone,
			prefix+"-current", prefix+"-current-run", currentSlot, "success", priorDate, "")
		return []PipelineJobJudgment{prior, current}
	case "missing":
		return []PipelineJobJudgment{prior}
	default:
		t.Fatalf("unknown monthly scenario outcome %q", outcome)
		return nil
	}
}

func monthlyStatusDocumentFromEval(t *testing.T, job string, ev pipelineJobEvaluation, now time.Time) (PipelineDomainStatus, PipelineFreshnessStatusDocument) {
	t.Helper()
	definition := pipelineScheduledJobDefinitions[job]
	evals := map[string]pipelineJobEvaluation{}
	for _, name := range jobDefinitionsForDomain(definition.domain) {
		other := pipelineScheduledJobDefinitions[name]
		if name == job {
			evals[name] = ev
			continue
		}
		if other.paused {
			evals[name] = evaluatePausedJob(name, other)
			continue
		}
		evals[name] = pipelineJobEvaluation{
			Job: name, Domain: definition.domain,
			Verdict: pipelineJobVerdict{
				Verdict: pipelineVerdictHealthy, State: PipelineStateHealthy, Severity: PipelineSeverityOK, Reason: "healthy",
			},
		}
	}
	status := buildPipelineDomainStatus(definition.domain, evals, now)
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

func assertMonthlyStatusConsistent(t *testing.T, job string, records []PipelineJobJudgment, now time.Time, historyFrom time.Time, targetSlot time.Time, expect monthlyStatusExpectation) {
	t.Helper()
	definition := pipelineScheduledJobDefinitions[job]
	slotKey := pipelineExpectedSlotKey(definition, targetSlot)
	ev := evaluateActiveJob(job, definition, records, now.Add(-pipelineJobStatusLookback), now, now)
	if ev.Verdict.Verdict != expect.verdict || ev.Verdict.State != expect.state || ev.Verdict.Severity != expect.severity || ev.Verdict.Reason != expect.reason {
		t.Fatalf("%s %s at %s: verdict=%+v want verdict=%s state=%s severity=%s reason=%s",
			job, expect.name, now.Format(time.RFC3339), ev.Verdict, expect.verdict, expect.state, expect.severity, expect.reason)
	}
	if ev.Verdict.ExpectedSlots != 1 {
		t.Fatalf("%s %s at %s: expected_slots=%d want 1 (prior baseline must stay outside current counts)", job, expect.name, now.Format(time.RFC3339), ev.Verdict.ExpectedSlots)
	}
	status, doc := monthlyStatusDocumentFromEval(t, job, ev, now)
	if status.State != expect.state || status.Severity != expect.severity || status.Reason != expect.reason {
		t.Fatalf("%s %s at %s: domain status=%+v", job, expect.name, now.Format(time.RFC3339), status)
	}
	gate := EvaluatePipelineReleaseGate(doc, []string{definition.domain})
	if expect.healthy {
		if !gate.GatePassed {
			t.Fatalf("%s %s at %s: gate should pass: %+v", job, expect.name, now.Format(time.RFC3339), gate)
		}
		if _, ok := BuildPipelineWebhookAlert(doc); ok {
			t.Fatalf("%s %s at %s: healthy domain must not build webhook alert", job, expect.name, now.Format(time.RFC3339))
		}
		if summary := transitionGatus(t, doc, definition.domain); !summary.Success || summary.ErrorClass != "" {
			t.Fatalf("%s %s at %s: gatus=%+v", job, expect.name, now.Format(time.RFC3339), summary)
		}
	} else {
		wantReason := expect.state + ":" + expect.reason
		if gate.GatePassed || gate.DataAxis.Reasons[definition.domain] != wantReason {
			t.Fatalf("%s %s at %s: gate=%+v want blocked reason %s", job, expect.name, now.Format(time.RFC3339), gate, wantReason)
		}
		payload, ok := BuildPipelineWebhookAlert(doc)
		if !ok {
			t.Fatalf("%s %s at %s: expected webhook alert", job, expect.name, now.Format(time.RFC3339))
		}
		line := transitionAlertLine(payload, definition.domain)
		wantPrefix := "[" + strings.ToUpper(expect.severity) + "] " + definition.domain + ": " + expect.state + " (" + expect.reason
		if !strings.HasPrefix(line, wantPrefix) {
			t.Fatalf("%s %s at %s: webhook line=%q want prefix %q", job, expect.name, now.Format(time.RFC3339), line, wantPrefix)
		}
		if summary := transitionGatus(t, doc, definition.domain); summary.Success || summary.ErrorClass != wantReason {
			t.Fatalf("%s %s at %s: gatus=%+v want %s", job, expect.name, now.Format(time.RFC3339), summary, wantReason)
		}
	}
	history := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{
		Domain: definition.domain, From: historyFrom.UTC(), To: now.UTC(), Limit: 200,
	}, records, now)
	validateHistoryDocument(t, history)
	transitionHistoryEvent(t, history, func(e PipelineJobHistoryEvent) bool {
		return e.Slot == slotKey && e.Verdict == expect.verdict && e.EventType == expect.eventType
	})
}

func TestMonthlyCurrentStatusPersistsAcrossMonthDays(t *testing.T) {
	const job = "realestate_apt_trade_collection"
	const domain = "realestate"
	const cron = "0 6 10 * *"
	priorSlot := transitionTime(t, "2027-02-10T06:00:00Z")
	currentSlot := transitionTime(t, "2027-03-10T06:00:00Z")
	currentObserved := currentSlot.Add(10 * time.Minute)
	historyFrom := currentSlot.Add(-time.Hour)
	for _, offset := range []int{1, 8, 10, 20, 29} {
		for _, expect := range monthlyStatusExpectations {
			t.Run(fmt.Sprintf("day%d_%s", offset, expect.name), func(t *testing.T) {
				records := monthlyStatusScenarioRecords(t, job, domain, cron, "UTC", priorSlot, currentSlot, "2027-02-10", "2027-03-10", expect.name)
				now := currentObserved.Add(time.Duration(offset) * 24 * time.Hour)
				assertMonthlyStatusConsistent(t, job, records, now, historyFrom, currentSlot, expect)
			})
		}
	}
}

func TestMonthlyCurrentStatusKosisMonthEnd(t *testing.T) {
	const job = "kosis_industry_collection"
	const domain = "macro"
	const cron = "0 9 28-31 * *"
	const timezone = "Asia/Seoul"
	priorSlot := transitionTime(t, "2027-01-30T00:00:00Z")
	currentSlot := transitionTime(t, "2027-01-31T00:00:00Z")
	currentObserved := currentSlot.Add(10 * time.Minute)
	historyFrom := currentSlot.Add(-time.Hour)
	for _, offset := range []int{1, 8, 10, 20} {
		for _, expect := range monthlyStatusExpectations {
			t.Run(fmt.Sprintf("day%d_%s", offset, expect.name), func(t *testing.T) {
				records := monthlyStatusScenarioRecords(t, job, domain, cron, timezone, priorSlot, currentSlot, "2027-01-30", "2027-01-31", expect.name)
				now := currentObserved.Add(time.Duration(offset) * 24 * time.Hour)
				assertMonthlyStatusConsistent(t, job, records, now, historyFrom, currentSlot, expect)
			})
		}
	}
	nextSlot := transitionTime(t, "2027-02-28T00:00:00Z")
	for _, expect := range monthlyStatusExpectations {
		t.Run(fmt.Sprintf("day29_short_month_%s", expect.name), func(t *testing.T) {
			currentRecords := monthlyStatusScenarioRecords(t, job, domain, cron, timezone, priorSlot, currentSlot, "2027-01-30", "2027-01-31", "healthy")
			nextRecords := monthlyStatusScenarioRecords(t, job, domain, cron, timezone, currentSlot, nextSlot, "2027-01-31", "2027-02-28", expect.name)
			records := append(currentRecords, nextRecords[1:]...)
			now := currentObserved.Add(29 * 24 * time.Hour)
			assertMonthlyStatusConsistent(t, job, records, now, historyFrom, nextSlot, expect)
		})
	}
}

func TestMonthlyCurrentStatusRealestateShortMonth(t *testing.T) {
	const job = "realestate_apt_trade_collection"
	const domain = "realestate"
	const cron = "0 6 10 * *"
	priorSlot := transitionTime(t, "2027-01-10T06:00:00Z")
	currentSlot := transitionTime(t, "2027-02-10T06:00:00Z")
	nextSlot := transitionTime(t, "2027-03-10T06:00:00Z")
	currentObserved := currentSlot.Add(10 * time.Minute)
	historyFrom := currentSlot.Add(-time.Hour)
	for _, expect := range monthlyStatusExpectations {
		t.Run(fmt.Sprintf("day29_short_month_%s", expect.name), func(t *testing.T) {
			currentRecords := monthlyStatusScenarioRecords(t, job, domain, cron, "UTC", priorSlot, currentSlot, "2027-01-10", "2027-02-10", "healthy")
			nextRecords := monthlyStatusScenarioRecords(t, job, domain, cron, "UTC", currentSlot, nextSlot, "2027-02-10", "2027-03-10", expect.name)
			records := append(currentRecords, nextRecords[1:]...)
			now := currentObserved.Add(29 * 24 * time.Hour)
			assertMonthlyStatusConsistent(t, job, records, now, historyFrom, nextSlot, expect)
		})
	}
}

func TestMonthlyCurrentStatusReceiptAndDailyWeeklyOldRecordRules(t *testing.T) {
	t.Run("monthly_receipt_stays_fresh_past_seven_days", func(t *testing.T) {
		t.Run("realestate", func(t *testing.T) {
			withReceiptHeartbeatRoster(t, "realestate_apt_trade_collection")
			priorSlot := transitionTime(t, "2027-02-10T06:00:00Z")
			currentSlot := transitionTime(t, "2027-03-10T06:00:00Z")
			records := monthlyStatusScenarioRecords(t, "realestate_apt_trade_collection", "realestate", "0 6 10 * *", "UTC", priorSlot, currentSlot, "2027-02-10", "2027-03-10", "healthy")
			now := currentSlot.Add(10*time.Minute + 20*24*time.Hour)
			doc := EvaluatePipelineJobFreshness(records, nil, now)
			validateStatusDocument(t, doc)
			if doc.ReceiptState != PipelineReceiptStateFresh {
				t.Fatalf("monthly day20 receipt=%s want fresh", doc.ReceiptState)
			}
			for _, domain := range doc.Domains {
				if domain.Reason == "judgment_history_stale" {
					t.Fatalf("monthly domain %s must not turn stale: %+v", domain.Domain, domain)
				}
			}
		})
		t.Run("kosis", func(t *testing.T) {
			withReceiptHeartbeatRoster(t, "kosis_industry_collection")
			kosisPrior := transitionTime(t, "2027-01-30T00:00:00Z")
			kosisCurrent := transitionTime(t, "2027-01-31T00:00:00Z")
			kosisRecords := monthlyStatusScenarioRecords(t, "kosis_industry_collection", "macro", "0 9 28-31 * *", "Asia/Seoul", kosisPrior, kosisCurrent, "2027-01-30", "2027-01-31", "healthy")
			kosisNow := kosisCurrent.Add(10*time.Minute + 20*24*time.Hour)
			kosisDoc := EvaluatePipelineJobFreshness(kosisRecords, nil, kosisNow)
			validateStatusDocument(t, kosisDoc)
			if kosisDoc.ReceiptState != PipelineReceiptStateFresh {
				t.Fatalf("kosis day20 receipt=%s want fresh", kosisDoc.ReceiptState)
			}
			for _, domain := range kosisDoc.Domains {
				if domain.Reason == "judgment_history_stale" {
					t.Fatalf("kosis domain %s must not turn stale: %+v", domain.Domain, domain)
				}
			}
		})
	})

	t.Run("daily_old_record_rule_unchanged", func(t *testing.T) {
		slot := transitionTime(t, "2027-01-12T08:30:00Z")
		record := monthlyBaselineRecord(t, "fred_macro_collection", "macro", "30 8 * * *", "UTC",
			"monthly-daily-old", "monthly-daily-old-run", slot, "success", "2027-01-12", "")
		now := transitionTime(t, "2027-01-20T09:00:00Z")
		ev := evaluateActiveJob("fred_macro_collection", pipelineScheduledJobDefinitions["fred_macro_collection"], []PipelineJobJudgment{record}, now.Add(-pipelineJobStatusLookback), now, now)
		if ev.Verdict.Verdict != pipelineVerdictStale || ev.Verdict.State != PipelineStateUnknown || ev.Verdict.Reason != "judgment_history_stale" {
			t.Fatalf("daily old record must stay stale unknown: %+v", ev.Verdict)
		}
		doc := EvaluatePipelineJobFreshness([]PipelineJobJudgment{record}, nil, now)
		validateStatusDocument(t, doc)
		if doc.ReceiptState != PipelineReceiptStateStale {
			t.Fatalf("daily old receipt=%s want stale", doc.ReceiptState)
		}
	})

	t.Run("weekly_old_record_rule_unchanged", func(t *testing.T) {
		slot := transitionTime(t, "2027-01-03T16:00:00Z")
		record := monthlyBaselineRecord(t, "peti_disclosure", "assembly", "0 16 * * 0", "UTC",
			"monthly-weekly-old", "monthly-weekly-old-run", slot, "success", "2027-01-03", "")
		now := transitionTime(t, "2027-01-11T09:00:00Z")
		ev := evaluateActiveJob("peti_disclosure", pipelineScheduledJobDefinitions["peti_disclosure"], []PipelineJobJudgment{record}, now.Add(-pipelineJobStatusLookback), now, now)
		if ev.Verdict.Verdict != pipelineVerdictStale || ev.Verdict.State != PipelineStateUnknown || ev.Verdict.Reason != "judgment_history_stale" {
			t.Fatalf("weekly old record must stay stale unknown: %+v", ev.Verdict)
		}
		doc := EvaluatePipelineJobFreshness([]PipelineJobJudgment{record}, nil, now)
		validateStatusDocument(t, doc)
		if doc.ReceiptState != PipelineReceiptStateStale {
			t.Fatalf("weekly old receipt=%s want stale", doc.ReceiptState)
		}
	})
}
