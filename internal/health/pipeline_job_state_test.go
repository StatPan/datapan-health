package health

import (
	"testing"
	"time"
)

func TestPipelineJobStateFiveThousandObservationCapRuntime(t *testing.T) {
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	now := rt("2027-01-01T21:00:00Z")
	from := now.Add(-pipelineJobStatusLookback)
	slotTimes := []struct{ label, scheduled string }{
		{"20261226T0600Z", "2026-12-26T06:00:00Z"},
		{"20261227T0600Z", "2026-12-27T06:00:00Z"},
		{"20261228T0600Z", "2026-12-28T06:00:00Z"},
		{"20261229T0600Z", "2026-12-29T06:00:00Z"},
		{"20261230T0623Z", "2026-12-30T06:23:00Z"},
		{"20261231T0623Z", "2026-12-31T06:23:00Z"},
		{"20270101T0623Z", "2027-01-01T06:23:00Z"},
	}
	base := researchTestRecord(t, slotTimes[0].label, rt(slotTimes[0].scheduled), rt("2026-12-26T06:30:00Z"), "base-run", "success", "2026-12-26", 500, nil)
	records := make([]PipelineJobJudgment, 0, 5000)
	for i := 0; i < 5000; i++ {
		slot := slotTimes[i%len(slotTimes)]
		observed := rt(slot.scheduled).Add(time.Duration(i/len(slotTimes)) * 20 * time.Second)
		if observed.After(now) {
			observed = now.Add(-time.Duration(5000-i) * time.Second)
		}
		record := base
		record.Slot = slot.label
		scheduled := rt(slot.scheduled)
		record.Execution.ScheduledFor = &scheduled
		record.Execution.FlowRunID = "perf-run-" + slot.label + "-" + time.Duration(i).String()
		record.Execution.StartedAt = &scheduled
		ended := observed
		record.Execution.EndedAt = &ended
		record.ObservedAt = observed
		record.JudgmentID = record.Execution.FlowRunID
		stored := observed.Add(-time.Second)
		record.Storage.StoredAt = &stored
		record.Data.AsOf = &scheduled
		valid := now.Add(24 * time.Hour)
		record.Validity.FreshnessValidUntil = &valid
		records = append(records, record)
	}
	historyStart := time.Now()
	history := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: now, Limit: 200}, records, now)
	historyElapsed := time.Since(historyStart)
	validateHistoryDocument(t, history)
	if history.SlotSummary.Expected == 0 || len(history.Events) == 0 {
		t.Fatalf("5000-observation history produced no bounded summary/events: %+v events=%d", history.SlotSummary, len(history.Events))
	}
	freshnessStart := time.Now()
	status := EvaluatePipelineJobFreshness(records, nil, now)
	freshnessElapsed := time.Since(freshnessStart)
	validateStatusDocument(t, status)
	t.Logf("cap=5000 history_elapsed=%s freshness_elapsed=%s events=%d summary=%+v", historyElapsed, freshnessElapsed, len(history.Events), history.SlotSummary)
	if historyElapsed > 60*time.Second || freshnessElapsed > 10*time.Second {
		t.Fatalf("5000-observation cap runtime exceeded: history=%s freshness=%s", historyElapsed, freshnessElapsed)
	}
}
