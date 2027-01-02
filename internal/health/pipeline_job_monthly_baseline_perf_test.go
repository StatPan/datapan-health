//go:build !race

package health

import (
	"fmt"
	"testing"
	"time"
)

func TestMonthlyPriorBaseline5000RowRuntime(t *testing.T) {
	now := transitionTime(t, "2027-02-10T09:00:00Z")
	janSlot := transitionTime(t, "2027-01-10T06:00:00Z")
	febSlot := transitionTime(t, "2027-02-10T06:00:00Z")
	first := realestateMonthlyRecord(t, "monthly-perf-jan", "monthly-perf-jan-run", janSlot, "success", "2027-01-10", "")
	second := realestateMonthlyRecord(t, "monthly-perf-feb", "monthly-perf-feb-run", febSlot, "success", "2027-02-10", "")
	records := make([]PipelineJobJudgment, 0, 5000)
	records = append(records, first, second)
	for i := 2; i < 5000; i++ {
		record := first
		record.JudgmentID = fmt.Sprintf("monthly-perf-%d", i)
		runID := fmt.Sprintf("monthly-perf-run-%d", i)
		record.Execution.FlowRunID = runID
		observed := transitionTime(t, "2026-12-01T00:00:00Z").AddDate(0, -i, 0).UTC()
		record.ObservedAt = observed
		record.Slot = pipelineSlotKey(observed)
		scheduled := observed
		record.Execution.ScheduledFor = &scheduled
		started := observed
		record.Execution.StartedAt = &started
		ended := observed
		record.Execution.EndedAt = &ended
		records = append(records, record)
	}
	start := time.Now()
	status := EvaluatePipelineJobFreshness(records, nil, now)
	realestate, _ := monthlyRealestateStatus(t, records, now)
	elapsed := time.Since(start)
	validateStatusDocument(t, status)
	if realestate.State != PipelineStateHealthy || realestate.Reason != "healthy" {
		t.Fatalf("monthly perf status=%+v", realestate)
	}
	t.Logf("monthly_prior_baseline_perf rows=5000 elapsed=%s", elapsed)
	if elapsed > 10*time.Second {
		t.Fatalf("monthly 5000-row runtime exceeded 10s: %s", elapsed)
	}
}
