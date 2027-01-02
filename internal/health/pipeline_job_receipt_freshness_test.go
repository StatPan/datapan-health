package health

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func withReceiptHeartbeatRoster(t *testing.T, activeJobs ...string) func() {
	t.Helper()
	keep := map[string]bool{}
	for _, job := range activeJobs {
		keep[job] = true
	}
	original := pipelineScheduledJobDefinitions
	updated := make(map[string]pipelineJobDefinition, len(original))
	for job, definition := range original {
		if !definition.paused && !keep[job] {
			definition.paused = true
		}
		updated[job] = definition
	}
	pipelineScheduledJobDefinitions = updated
	restored := false
	restore := func() {
		if restored {
			return
		}
		restored = true
		pipelineScheduledJobDefinitions = original
	}
	t.Cleanup(restore)
	return restore
}

func stoppedReceiptRecord(t *testing.T, job string, stop time.Time) PipelineJobJudgment {
	t.Helper()
	definition, ok := pipelineScheduledJobDefinitions[job]
	if !ok {
		t.Fatalf("missing job definition %s", job)
	}
	period := definition.currentSchedule()
	slot, ok, err := pipelinePreviousExpectedSlot(job, stop)
	if err != nil || !ok {
		t.Fatalf("previous expected slot for %s before %s: ok=%t err=%v", job, stop.Format(time.RFC3339), ok, err)
	}
	observed := slot.Add(10 * time.Minute)
	prefix := "receipt-stopped-" + job
	return baselineFixtureRecord(t, job, definition.domain, period.cron, period.timezone,
		prefix, prefix+"-run", slot, observed, "success", slot.UTC().Format("2006-01-02"), "")
}

func healthyReceiptDailyRecords(t *testing.T, job string, from, to time.Time) []PipelineJobJudgment {
	t.Helper()
	definition, ok := pipelineScheduledJobDefinitions[job]
	if !ok {
		t.Fatalf("missing job definition %s", job)
	}
	period := definition.currentSchedule()
	location, err := time.LoadLocation(period.timezone)
	if err != nil {
		t.Fatalf("load timezone %s: %v", period.timezone, err)
	}
	slots, _, err := pipelineExpectedSlots(job, from, to)
	if err != nil {
		t.Fatalf("expected slots for %s: %v", job, err)
	}
	records := make([]PipelineJobJudgment, 0, len(slots))
	for _, slot := range slots {
		observed := slot.Add(10 * time.Minute)
		if observed.After(to) {
			continue
		}
		prefix := fmt.Sprintf("receipt-healthy-%s-%s", job, slot.UTC().Format("20060102T1504Z"))
		records = append(records, baselineFixtureRecord(t, job, definition.domain, period.cron, period.timezone,
			prefix, prefix+"-run", slot, observed, "success", slot.In(location).Format("2006-01-02"), ""))
	}
	return records
}

func receiptTestMonthlyRealestateRecords(t *testing.T, now time.Time) []PipelineJobJudgment {
	t.Helper()
	priorSlot := time.Date(2027, 1, 10, 6, 0, 0, 0, time.UTC)
	currentSlot := time.Date(2027, 2, 10, 6, 0, 0, 0, time.UTC)
	return monthlyStatusScenarioRecords(t, "realestate_apt_trade_collection", "realestate", "0 6 10 * *", "UTC",
		priorSlot, currentSlot, "2027-01-10", "2027-02-10", "healthy")
}

func receiptTestMonthlyKosisRecords(t *testing.T, now time.Time) []PipelineJobJudgment {
	t.Helper()
	priorSlot := time.Date(2027, 1, 30, 0, 0, 0, 0, time.UTC)
	currentSlot := time.Date(2027, 1, 31, 0, 0, 0, 0, time.UTC)
	return monthlyStatusScenarioRecords(t, "kosis_industry_collection", "macro", "0 9 28-31 * *", "Asia/Seoul",
		priorSlot, currentSlot, "2027-01-30", "2027-01-31", "healthy")
}

func freshnessQueryWindowRecords(records []PipelineJobJudgment, now time.Time) []PipelineJobJudgment {
	loadedLower := now.Add(-(pipelineJobStatusLookback + pipelineJobLoadedCoverageBack))
	out := make([]PipelineJobJudgment, 0, len(records))
	for i := range records {
		rec := &records[i]
		definition, ok := pipelineScheduledJobDefinitions[rec.Job]
		monthly := ok && pipelineJobUsesMonthlyDueStatus(definition)
		if monthly || !rec.ObservedAt.Before(loadedLower) {
			out = append(out, *rec)
		}
	}
	return out
}

func assertFreshReceiptStatus(t *testing.T, doc PipelineFreshnessStatusDocument) {
	t.Helper()
	validateStatusDocument(t, doc)
	if doc.ReceiptState != PipelineReceiptStateFresh {
		t.Fatalf("receipt state=%s want fresh; domains=%+v", doc.ReceiptState, doc.Domains)
	}
	if doc.OverallState != PipelineOverallHealthy {
		t.Fatalf("overall state=%s want healthy; summary=%+v domains=%+v", doc.OverallState, doc.Summary, doc.Domains)
	}
	if !doc.GatePassed {
		t.Fatalf("status gate_passed=false blocked=%v domains=%+v", doc.BlockedDomains, doc.Domains)
	}
	for _, domain := range doc.Domains {
		if domain.State != PipelineStateHealthy && domain.State != PipelineStatePaused {
			t.Fatalf("domain %s unexpected state=%s reason=%s", domain.Domain, domain.State, domain.Reason)
		}
	}
	if payload, ok := BuildPipelineWebhookAlert(doc); ok {
		t.Fatalf("healthy status must not build alert: %+v", payload)
	}
	gate := EvaluatePipelineReleaseGate(doc, nil)
	if !gate.GatePassed || gate.ReceiptState != PipelineReceiptStateFresh {
		t.Fatalf("release gate=%+v want passed with fresh receipt", gate)
	}
}

func assertStaleReceiptStatus(t *testing.T, doc PipelineFreshnessStatusDocument, wantReason string) {
	t.Helper()
	validateStatusDocument(t, doc)
	if doc.ReceiptState != PipelineReceiptStateStale {
		t.Fatalf("receipt state=%s want stale; summary=%+v", doc.ReceiptState, doc.Summary)
	}
	if doc.OverallState != PipelineOverallUnknown {
		t.Fatalf("overall state=%s want unknown; summary=%+v", doc.OverallState, doc.Summary)
	}
	if doc.GatePassed {
		t.Fatalf("stale receipt status must not pass gate")
	}
	if doc.Summary.Unknown != len(trackedPipelineDomains) || len(doc.BlockedDomains) != len(trackedPipelineDomains) {
		t.Fatalf("stale receipt summary=%+v blocked=%v", doc.Summary, doc.BlockedDomains)
	}
	for _, domain := range doc.Domains {
		if domain.State != PipelineStateUnknown || domain.Severity != PipelineSeverityUnknown || domain.Reason != wantReason {
			t.Fatalf("domain %s state=%s severity=%s reason=%s want unknown/%s", domain.Domain, domain.State, domain.Severity, domain.Reason, wantReason)
		}
	}
	payload, ok := BuildPipelineWebhookAlert(doc)
	if !ok {
		t.Fatalf("stale receipt must build webhook alert")
	}
	if payload.ReceiptState != PipelineReceiptStateStale || len(payload.Alerts) != len(trackedPipelineDomains) {
		t.Fatalf("webhook payload receipt=%s alerts=%v", payload.ReceiptState, payload.Alerts)
	}
	for _, alert := range payload.Alerts {
		if !strings.Contains(alert, wantReason) {
			t.Fatalf("webhook alert %q missing reason %s", alert, wantReason)
		}
	}
	gate := EvaluatePipelineReleaseGate(doc, nil)
	if gate.GatePassed || gate.ReceiptState != PipelineReceiptStateStale || len(gate.BlockedDomains) != len(trackedPipelineDomains) {
		t.Fatalf("release gate=%+v want blocked with stale receipt", gate)
	}
}

func TestPipelineJobFreshnessReceiptDailyWeeklyHeartbeat(t *testing.T) {
	now := time.Date(2027, 2, 20, 6, 10, 0, 0, time.UTC)

	t.Run("daily_and_weekly_stopped_8d_with_monthly_healthy_10d_is_stale", func(t *testing.T) {
		withReceiptHeartbeatRoster(t,
			"fred_macro_collection",
			"peti_disclosure",
			"yfinance_stock_price_collection",
			"realestate_apt_trade_collection",
		)
		records := receiptTestMonthlyRealestateRecords(t, now)
		stop := now.Add(-8 * 24 * time.Hour)
		for _, job := range []string{"fred_macro_collection", "peti_disclosure", "yfinance_stock_price_collection"} {
			records = append(records, stoppedReceiptRecord(t, job, stop))
		}
		doc := EvaluatePipelineJobFreshness(freshnessQueryWindowRecords(records, now), nil, now)
		assertStaleReceiptStatus(t, doc, "judgment_history_stale")
	})

	t.Run("daily_and_weekly_stopped_12d_absent_from_query_still_stale", func(t *testing.T) {
		withReceiptHeartbeatRoster(t,
			"fred_macro_collection",
			"peti_disclosure",
			"yfinance_stock_price_collection",
			"realestate_apt_trade_collection",
		)
		records := receiptTestMonthlyRealestateRecords(t, now)
		stop := now.Add(-12 * 24 * time.Hour)
		for _, job := range []string{"fred_macro_collection", "peti_disclosure", "yfinance_stock_price_collection"} {
			records = append(records, stoppedReceiptRecord(t, job, stop))
		}
		loaded := freshnessQueryWindowRecords(records, now)
		for _, rec := range loaded {
			if rec.Job != "realestate_apt_trade_collection" {
				t.Fatalf("12-day-old non-monthly record must be absent from query window: %s %s", rec.Job, rec.ObservedAt.Format(time.RFC3339))
			}
		}
		doc := EvaluatePipelineJobFreshness(loaded, nil, now)
		assertStaleReceiptStatus(t, doc, "judgment_history_stale")
	})

	t.Run("monthly_only_healthy_within_monthly_validity_is_fresh", func(t *testing.T) {
		withReceiptHeartbeatRoster(t,
			"realestate_apt_trade_collection",
			"kosis_industry_collection",
		)
		records := append(receiptTestMonthlyRealestateRecords(t, now), receiptTestMonthlyKosisRecords(t, now)...)
		doc := EvaluatePipelineJobFreshness(records, nil, now)
		assertFreshReceiptStatus(t, doc)
	})

	t.Run("monthly_only_past_monthly_validity_is_stale", func(t *testing.T) {
		withReceiptHeartbeatRoster(t,
			"realestate_apt_trade_collection",
			"kosis_industry_collection",
		)
		records := append(receiptTestMonthlyRealestateRecords(t, now), receiptTestMonthlyKosisRecords(t, now)...)
		expiredNow := time.Date(2027, 3, 2, 9, 0, 0, 0, time.UTC)
		doc := EvaluatePipelineJobFreshness(records, nil, expiredNow)
		assertStaleReceiptStatus(t, doc, "judgment_history_stale")
	})

	t.Run("daily_healthy_and_monthly_healthy_stays_fresh", func(t *testing.T) {
		withReceiptHeartbeatRoster(t,
			"fred_macro_collection",
			"yfinance_stock_price_collection",
			"kosis_industry_collection",
		)
		from := now.Add(-pipelineJobStatusLookback - 72*time.Hour)
		records := healthyReceiptDailyRecords(t, "fred_macro_collection", from, now)
		records = append(records, healthyReceiptDailyRecords(t, "yfinance_stock_price_collection", from, now)...)
		records = append(records, receiptTestMonthlyKosisRecords(t, now)...)
		doc := EvaluatePipelineJobFreshness(records, nil, now)
		assertFreshReceiptStatus(t, doc)
	})
}
