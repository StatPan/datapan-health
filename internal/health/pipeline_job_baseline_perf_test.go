//go:build !race

package health

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func baselinePerfBaseRecord(t *testing.T, slotTime time.Time) PipelineJobJudgment {
	t.Helper()
	observed := slotTime.Add(10 * time.Minute)
	overrides := map[string]any{
		"judgment_id": "baseline-perf-base", "job": "support_program_collection",
		"flow_name": "support_program_collection", "deployment_name": "support_program_collection",
		"domain": "support", "slot": pipelineSlotKey(slotTime),
		"observed_at": observed.UTC().Format(time.RFC3339),
		"execution": map[string]any{
			"flow_run_id": "baseline-perf-base-run", "state_name": "Completed", "state_type": "COMPLETED",
			"outcome": "success", "scheduled_for": slotTime.Format(time.RFC3339),
			"started_at": slotTime.Format(time.RFC3339), "ended_at": observed.Add(-time.Minute).Format(time.RFC3339),
			"auto_scheduled": true,
		},
		"storage": map[string]any{
			"status": "verified", "receipt_kind": "publish", "receipt_sha256": strings.Repeat("e", 64),
			"stored_at": observed.Add(-time.Minute).Format(time.RFC3339), "rows": int64(100),
			"location_class": "hf_bucket", "expected_outputs": int64(1), "complete_outputs": int64(1),
			"zero_row_outputs": int64(0),
		},
		"data": map[string]any{"as_of": slotTime.Format("2006-01-02"), "as_of_basis": "synthetic_unit", "row_count": int64(100)},
		"schedule": map[string]any{
			"cron": "0 1 * * *", "timezone": "Asia/Seoul", "approved_state": "active",
			"deployment_paused": false, "schedule_active": true, "lifecycle": "activated",
			"activated_at": "2026-12-23T07:21:00Z",
		},
		"validity": map[string]any{
			"freshness_valid_until": observed.Add(7 * 24 * time.Hour).UTC().Format(time.RFC3339),
			"grace_seconds":         int64(7200),
			"next_scheduled_at":     slotTime.Add(24 * time.Hour).UTC().Format(time.RFC3339),
		},
	}
	return parseSynthetic(t, overrides)
}

func baselinePerfHistoryRecords(t *testing.T, totalRows int) ([]PipelineJobJudgment, time.Time, time.Time) {
	t.Helper()
	const dayCount = 31
	firstSlot := time.Date(2027, 1, 1, 16, 0, 0, 0, time.UTC)
	base := baselinePerfBaseRecord(t, firstSlot)
	now := firstSlot.Add(dayCount * 24 * time.Hour)
	from := now.Add(-31 * 24 * time.Hour)
	records := make([]PipelineJobJudgment, 0, totalRows)
	for i := 0; i < totalRows; i++ {
		slotTime := firstSlot.Add(time.Duration(i%dayCount) * 24 * time.Hour)
		round := i / dayCount
		observed := slotTime.Add(10*time.Minute + time.Duration(round)*time.Second)
		record := base
		record.Slot = pipelineSlotKey(slotTime)
		scheduled := slotTime
		record.Execution.ScheduledFor = &scheduled
		record.Execution.FlowRunID = fmt.Sprintf("baseline-perf-run-%d", i)
		record.Execution.StartedAt = &scheduled
		ended := slotTime.Add(9 * time.Minute)
		record.Execution.EndedAt = &ended
		record.ObservedAt = observed
		record.JudgmentID = record.Execution.FlowRunID
		stored := observed.Add(-time.Second)
		record.Storage.StoredAt = &stored
		asOf := slotTime
		record.Data.AsOf = &asOf
		valid := now.Add(24 * time.Hour)
		record.Validity.FreshnessValidUntil = &valid
		nextScheduled := slotTime.Add(24 * time.Hour)
		record.Validity.NextScheduledAt = &nextScheduled
		records = append(records, record)
	}
	return records, from, now
}

func TestPipelineJobBaselineHistory31Day5000RowRuntime(t *testing.T) {
	records, from, now := baselinePerfHistoryRecords(t, 5000)
	historyStart := time.Now()
	history := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "support", From: from, To: now, Limit: 200}, records, now)
	historyElapsed := time.Since(historyStart)
	validateHistoryDocument(t, history)
	freshnessStart := time.Now()
	status := EvaluatePipelineJobFreshness(records, nil, now)
	freshnessElapsed := time.Since(freshnessStart)
	validateStatusDocument(t, status)
	t.Logf("baseline_perf rows=5000 days=31 slots=31 history_elapsed=%s freshness_elapsed=%s events=%d summary=%+v", historyElapsed, freshnessElapsed, len(history.Events), history.SlotSummary)
	// Same-runner measurement: pre-change 61a2a56f took 8.05s and the current
	// implementation 3.03s; the slowest CI observation of the current code was
	// 4.89s. The public server bounds the whole request with a 30s WriteTimeout
	// (cmd/health-public/main.go) that must also cover the 5s PostgreSQL load
	// timeout, JSON validation, and response write. A 10s evaluation limit
	// leaves about 2x margin over the slowest observation and one-third of the
	// request ceiling, while still catching regressions before user-visible
	// timeouts.
	const maxBaselinePerfElapsed = 10 * time.Second
	if historyElapsed > maxBaselinePerfElapsed || freshnessElapsed > maxBaselinePerfElapsed {
		t.Fatalf("31-day 5000-row history runtime exceeded %s: history=%s freshness=%s", maxBaselinePerfElapsed, historyElapsed, freshnessElapsed)
	}
}
