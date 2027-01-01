package health

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/StatPan/datapan-health/schemas"
)

const jobJudgmentFixtureDir = "../../testdata/pipeline-freshness/job-judgments"
const jobJudgmentFixtureStart = "2026-12-25T16:00:00Z"
const jobJudgmentFixtureEnd = "2027-01-01T16:00:00Z"

func loadJobJudgmentFixture(t *testing.T, name string) ([]PipelineJobJudgment, []json.RawMessage) {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join(jobJudgmentFixtureDir, name))
	if err != nil {
		t.Fatalf("read fixture %s: %v", name, err)
	}
	var rows []json.RawMessage
	if err := json.Unmarshal(raw, &rows); err != nil {
		t.Fatalf("decode fixture array %s: %v", name, err)
	}
	records := make([]PipelineJobJudgment, 0, len(rows))
	for i, row := range rows {
		if err := schemas.ValidateJobJudgmentV1(row); err != nil {
			t.Fatalf("fixture %s row %d schema invalid: %v", name, i, err)
		}
		record, err := ParsePipelineJobJudgmentJSON(row)
		if err != nil {
			t.Fatalf("fixture %s row %d parse invalid: %v", name, i, err)
		}
		records = append(records, *record)
	}
	return records, rows
}

func fixtureTimes(t *testing.T) (time.Time, time.Time) {
	t.Helper()
	from, err := time.Parse(time.RFC3339, jobJudgmentFixtureStart)
	if err != nil {
		t.Fatal(err)
	}
	to, err := time.Parse(time.RFC3339, jobJudgmentFixtureEnd)
	if err != nil {
		t.Fatal(err)
	}
	return from.UTC(), to.UTC()
}

func validateStatusDocument(t *testing.T, doc PipelineFreshnessStatusDocument) {
	t.Helper()
	raw, err := json.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal status: %v", err)
	}
	if err := schemas.ValidatePipelineFreshnessStatusV1(raw); err != nil {
		t.Fatalf("status schema invalid: %v\n%s", err, raw)
	}
}

func validateHistoryDocument(t *testing.T, doc PipelineJobHistoryDocument) {
	t.Helper()
	raw, err := json.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal history: %v", err)
	}
	if err := schemas.ValidatePipelineJobHistoryV1(raw); err != nil {
		t.Fatalf("history schema invalid: %v\n%s", err, raw)
	}
}

func TestPipelineJobRosterPins24Active3PausedAndExcludesObserve(t *testing.T) {
	active, paused := pipelineScheduledPopulation()
	if active != 24 || paused != 3 || len(pipelineScheduledJobDefinitions) != 27 {
		t.Fatalf("population active=%d paused=%d total=%d", active, paused, len(pipelineScheduledJobDefinitions))
	}
	for _, job := range []string{"camping_api_facade_contract", "macro_regime_analysis", "weather_ecmwf_publication_quality"} {
		def, ok := pipelineScheduledJobDefinitions[job]
		if !ok || !def.paused {
			t.Fatalf("expected pinned paused job %s", job)
		}
	}
	if _, ok := pipelineScheduledJobDefinitions["observe"]; ok {
		t.Fatal("schedule-less observe job must be excluded")
	}
	if _, ok := pipelineScheduledJobDefinitions["private-worker-health/observe"]; ok {
		t.Fatal("private-worker-health/observe must be excluded")
	}
	if got := pipelineScheduledJobDefinitions["weather_ecmwf_forecast_collection"].expectedOutputs; got != 3 {
		t.Fatalf("weather expected outputs=%d want 3", got)
	}
	if got := pipelinePopulation(); got.ScheduledTotal != 27 || got.ScheduledActive != 24 || got.ScheduledPaused != 3 || !got.ObserveExcluded {
		t.Fatalf("unexpected population %+v", got)
	}
	for job, def := range pipelineScheduledJobDefinitions {
		if def.domain == "" || len(def.schedules) == 0 || def.expectedOutputs <= 0 {
			t.Fatalf("job %s missing pinned metadata: %+v", job, def)
		}
		for _, period := range def.schedules {
			if period.cron == "" || period.timezone == "" || period.effectiveFrom.IsZero() {
				t.Fatalf("job %s invalid schedule period: %+v", job, period)
			}
		}
		if _, _, err := pipelineExpectedSlots(job, time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC), time.Date(2026, 12, 26, 0, 0, 0, 0, time.UTC)); err != nil {
			t.Fatalf("job %s cron invalid: %v", job, err)
		}
	}
}

func TestParsePipelineJobJudgmentStrictValidation(t *testing.T) {
	_, rows := loadJobJudgmentFixture(t, "weather-zero-rows-20261225-20270101.synthetic.json")
	var base map[string]any
	if err := json.Unmarshal(rows[0], &base); err != nil {
		t.Fatal(err)
	}
	clone := func() map[string]any {
		raw, _ := json.Marshal(base)
		var out map[string]any
		_ = json.Unmarshal(raw, &out)
		return out
	}
	if _, err := ParsePipelineJobJudgmentJSON(rows[0]); err != nil {
		t.Fatalf("valid fixture row rejected: %v", err)
	}
	cases := []struct {
		name   string
		mutate func(map[string]any)
	}{
		{"unknown job observe", func(m map[string]any) { m["job"] = "observe" }},
		{"unknown domain", func(m map[string]any) { m["domain"] = "unknown" }},
		{"wrong domain mapping", func(m map[string]any) { m["domain"] = "fsc" }},
		{"extra secret field", func(m map[string]any) { m["db_dsn"] = "postgres://secret" }},
		{"offset timestamp", func(m map[string]any) { m["observed_at"] = "2026-12-26T03:10:00+09:00" }},
		{"bad slot", func(m map[string]any) { m["slot"] = "2026-12-26" }},
		{"incomplete verified storage", func(m map[string]any) {
			storage := m["storage"].(map[string]any)
			delete(storage, "receipt_sha256")
		}},
		{"wrong schedule cron", func(m map[string]any) {
			m["schedule"].(map[string]any)["cron"] = "0 0 * * *"
		}},
		{"wrong expected outputs", func(m map[string]any) {
			m["storage"].(map[string]any)["expected_outputs"] = 2
		}},
		{"paused lifecycle for active job", func(m map[string]any) {
			m["schedule"].(map[string]any)["lifecycle"] = "paused_expected"
		}},
		{"deployment paused mismatch", func(m map[string]any) {
			m["schedule"].(map[string]any)["deployment_paused"] = true
		}},
		{"duplicate reference times", func(m map[string]any) {
			m["data"].(map[string]any)["reference_times"] = []string{"2026-12-26T00:00:00Z", "2026-12-26T00:00:00Z"}
		}},
		{"offset reference time", func(m map[string]any) {
			m["data"].(map[string]any)["reference_times"] = []string{"2026-12-26T09:00:00+09:00"}
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := clone()
			tc.mutate(m)
			raw, err := json.Marshal(m)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := ParsePipelineJobJudgmentJSON(raw); err == nil {
				t.Fatalf("expected rejection for %s", tc.name)
			}
		})
	}
}

func TestWeatherZeroRowsAreNotHiddenByHealthyNeighborsOrLatest(t *testing.T) {
	records, _ := loadJobJudgmentFixture(t, "weather-zero-rows-20261225-20270101.synthetic.json")
	now, err := time.Parse(time.RFC3339, jobJudgmentFixtureEnd)
	if err != nil {
		t.Fatal(err)
	}
	doc := EvaluatePipelineJobFreshness(records, nil, now)
	validateStatusDocument(t, doc)
	var weather PipelineDomainStatus
	for _, d := range doc.Domains {
		if d.Domain == "weather" {
			weather = d
		}
	}
	if weather.State != PipelineStateProjectionStalled || weather.Severity != PipelineSeverityCritical || weather.Reason != "zero_row_expected_slot" {
		t.Fatalf("weather not blocked on zero-row slots: %+v", weather)
	}
	if doc.GatePassed || doc.OverallState != PipelineOverallCritical {
		t.Fatalf("gate should be blocked critical: %+v", doc)
	}
	from, _ := fixtureTimes(t)
	ev := evaluateActiveJob("weather_ecmwf_forecast_collection", pipelineScheduledJobDefinitions["weather_ecmwf_forecast_collection"], records, from, now, now)
	if ev.Verdict.ExpectedSlots != 28 || ev.Verdict.ZeroRowSlots != 2 || ev.Verdict.HealthySlots != 26 || ev.Verdict.FailedSlots != 2 {
		t.Fatalf("unexpected weather slot counts: %+v", ev.Verdict)
	}
	history := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "weather", From: from, To: now, Limit: 200}, records, now)
	validateHistoryDocument(t, history)
	if history.SlotSummary.ZeroRows != 2 || history.SlotSummary.MissingRecord != 1 || history.SlotSummary.Expected != 29 {
		t.Fatalf("unexpected weather history summary: %+v", history.SlotSummary)
	}
	zeroSlots := map[string]bool{}
	for _, event := range history.Events {
		if event.EventType == "slot_zero_rows" && event.Verdict == pipelineVerdictExecutionSucceededZeroRows {
			zeroSlots[event.Slot] = true
			if event.ExpectedOutputs == nil || *event.ExpectedOutputs != 3 || event.CompleteOutputs == nil || *event.CompleteOutputs != 0 {
				t.Fatalf("zero-row event missing complete 3-kind evidence: %+v", event)
			}
		}
	}
	if !zeroSlots["20261226T0000Z"] || !zeroSlots["20261228T0000Z"] {
		t.Fatalf("expected both 00Z zero-row slots, got %v", zeroSlots)
	}
	// Both observed 00Z slots had zero rows in the execution record,
	// publication proof, and publication result, while a reflected file for
	// that date existed without the target 00Z reference time.
	for _, rec := range records {
		if rec.Job != "weather_ecmwf_forecast_collection" || (rec.Slot != "20261226T0000Z" && rec.Slot != "20261228T0000Z") {
			continue
		}
		if rec.Storage.Rows == nil || *rec.Storage.Rows != 0 || rec.Storage.CompleteOutputs == nil || *rec.Storage.CompleteOutputs != 0 || rec.Storage.ZeroRowOutputs == nil || *rec.Storage.ZeroRowOutputs != 3 {
			t.Fatalf("zero-row slot missing zero-row evidence: %+v", rec)
		}
		if rec.Data.AsOf == nil || rec.Data.AsOf.Format("2006-01-02") != rec.Slot[:4]+"-"+rec.Slot[4:6]+"-"+rec.Slot[6:8] || rec.Data.RowCount == nil || *rec.Data.RowCount != 0 {
			t.Fatalf("zero-row slot must retain the reflected date file with zero rows: %+v", rec.Data)
		}
		if !rec.Data.ReferenceTimesKnown {
			t.Fatalf("zero-row slot missing reference-time evidence: %+v", rec.Data)
		}
		target := pipelineTargetReferenceTime(pipelineScheduledJobDefinitions[rec.Job], rec.scheduledTime())
		for _, reference := range rec.Data.ReferenceTimes {
			if reference.Equal(target) {
				t.Fatalf("zero-row slot unexpectedly contains target reference time %s: %+v", target.Format(time.RFC3339), rec.Data.ReferenceTimes)
			}
		}
		if len(rec.Data.ReferenceTimes) == 0 {
			t.Fatalf("zero-row slot should show other cycles present in the date reflection: %+v", rec.Data)
		}
	}
	if history.Population.ScheduledTotal != 27 || history.Population.ScheduledActive != 24 || history.Population.ScheduledPaused != 3 {
		t.Fatalf("history population mismatch: %+v", history.Population)
	}
}

func TestWeatherRecoveryShowsOriginalFailureAndRecovery(t *testing.T) {
	records, _ := loadJobJudgmentFixture(t, "weather-recovered-20261225-20270101.synthetic.json")
	now, _ := time.Parse(time.RFC3339, jobJudgmentFixtureEnd)
	from, _ := fixtureTimes(t)
	history := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "weather", From: from, To: now, Limit: 200}, records, now)
	validateHistoryDocument(t, history)
	if history.SlotSummary.ZeroRows != 2 || history.SlotSummary.Recovered != 1 {
		t.Fatalf("recovery summary must retain original zero-row count and recovery: %+v", history.SlotSummary)
	}
	var sawOriginal, sawRecovered bool
	for _, event := range history.Events {
		if event.Slot != "20261226T0000Z" {
			continue
		}
		if event.EventType == "slot_zero_rows" && event.Verdict == pipelineVerdictExecutionSucceededZeroRows && !event.Recovered {
			sawOriginal = true
		}
		if event.EventType == "slot_recovered" && event.Recovered && event.Verdict == pipelineVerdictRecovered && event.OriginalVerdict == pipelineVerdictExecutionSucceededZeroRows {
			sawRecovered = true
		}
	}
	if !sawOriginal || !sawRecovered {
		t.Fatalf("expected both original zero-row and recovery events, got %+v", history.Events)
	}
	ev := evaluateActiveJob("weather_ecmwf_forecast_collection", pipelineScheduledJobDefinitions["weather_ecmwf_forecast_collection"], records, from, now, now)
	if ev.Verdict.ExpectedSlots != 28 || ev.Verdict.ZeroRowSlots != 1 || ev.Verdict.RecoveredSlots != 1 {
		t.Fatalf("unexpected recovered slot counts: %+v", ev.Verdict)
	}
}

func TestWeatherTargetReferenceTimeIsRequiredEvenWhenDateFileHasRows(t *testing.T) {
	now, _ := time.Parse(time.RFC3339, jobJudgmentFixtureEnd)
	from, _ := fixtureTimes(t)
	records, _ := loadJobJudgmentFixture(t, "weather-zero-rows-20261225-20270101.synthetic.json")
	reflectionWithOtherCycles := []string{
		"2026-12-26T06:00:00Z", "2026-12-26T12:00:00Z", "2026-12-26T18:00:00Z",
	}
	dateFileRecord := parseSynthetic(t, map[string]any{
		"judgment_id":     "synthetic-weather-date-file-without-target-ref",
		"job":             "weather_ecmwf_forecast_collection",
		"flow_name":       "datapan-job-weather_ecmwf_forecast_collection",
		"deployment_name": "weather_ecmwf_forecast_collection",
		"domain":          "weather",
		"slot":            "20261226T0000Z",
		"observed_at":     "2026-12-26T09:10:00Z",
		"execution": map[string]any{
			"flow_run_id": "synthetic-run-weather-date-file", "state_name": "Completed", "state_type": "COMPLETED",
			"outcome": "success", "scheduled_for": "2026-12-26T08:30:00Z", "started_at": "2026-12-26T08:30:00Z",
			"ended_at": "2026-12-26T08:35:00Z", "auto_scheduled": true,
		},
		"storage": map[string]any{
			"status": "verified", "receipt_kind": "publish", "receipt_sha256": strings.Repeat("c", 64),
			"stored_at": "2026-12-26T08:36:00Z", "rows": int64(1200), "location_class": "hf_bucket",
			"expected_outputs": int64(3), "complete_outputs": int64(3), "zero_row_outputs": int64(0),
		},
		"data": map[string]any{
			"as_of": "2026-12-26", "as_of_basis": "synthetic_fixture_only", "row_count": int64(1200),
			"reference_times": reflectionWithOtherCycles,
		},
		"schedule": map[string]any{
			"cron": "30 2,8,14,20 * * *", "timezone": "UTC", "approved_state": "active",
			"deployment_paused": false, "schedule_active": true, "lifecycle": "activated", "activated_at": "2026-12-01T00:00:00Z",
		},
		"validity": map[string]any{
			"freshness_valid_until": "2026-12-27T21:10:00Z", "grace_seconds": int64(7200), "next_scheduled_at": "2026-12-27T08:30:00Z",
		},
	})
	replaced := make([]PipelineJobJudgment, 0, len(records))
	for _, rec := range records {
		if rec.Job == "weather_ecmwf_forecast_collection" && rec.Slot == "20261226T0000Z" && rec.ObservedAt.Format(time.RFC3339) == "2026-12-26T09:10:00Z" {
			replaced = append(replaced, dateFileRecord)
			continue
		}
		replaced = append(replaced, rec)
	}
	ev := evaluateActiveJob("weather_ecmwf_forecast_collection", pipelineScheduledJobDefinitions["weather_ecmwf_forecast_collection"], replaced, from, now, now)
	if ev.Verdict.ZeroRowSlots != 2 {
		t.Fatalf("date file with other cycles must not hide missing target reference time: %+v", ev.Verdict)
	}
	var targetSlot *pipelineSlotResult
	for i := range ev.Verdict.Slots {
		slot := &ev.Verdict.Slots[i]
		if slot.Slot == "20261226T0000Z" && slot.OriginalVerdict == pipelineVerdictExecutionSucceededZeroRows {
			targetSlot = slot
		}
	}
	if targetSlot == nil || targetSlot.Verdict != pipelineVerdictExecutionSucceededZeroRows || targetSlot.Reason != "target_reference_time_missing" || targetSlot.Severity != PipelineSeverityCritical {
		t.Fatalf("missing target reference time not classified as zero-row slot: %+v", targetSlot)
	}
	history := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "weather", From: from, To: now, Limit: 200}, replaced, now)
	validateHistoryDocument(t, history)
	if history.SlotSummary.ZeroRows != 2 {
		t.Fatalf("history must count missing target reference time as zero-row slot: %+v", history.SlotSummary)
	}

	// Control: the same date file and row counts become healthy once the
	// target 00Z reference time is actually present inside the data.
	withTarget := dateFileRecord
	withTarget.Data.ReferenceTimes = append([]time.Time{time.Date(2026, 12, 26, 0, 0, 0, 0, time.UTC)}, dateFileRecord.Data.ReferenceTimes...)
	control := make([]PipelineJobJudgment, 0, len(replaced))
	for _, rec := range replaced {
		if rec.JudgmentID == dateFileRecord.JudgmentID {
			control = append(control, withTarget)
			continue
		}
		control = append(control, rec)
	}
	// Replace only the 12/28 zero-row slot with a healthy record so the
	// control has no other fault.
	controlHealthy := make([]PipelineJobJudgment, 0, len(control))
	for _, rec := range control {
		if rec.Job == "weather_ecmwf_forecast_collection" && rec.Slot == "20261228T0000Z" && rec.ObservedAt.Format(time.RFC3339) == "2026-12-28T09:10:00Z" {
			healthy := rec
			healthy.Storage.Rows = int64Ptr(900)
			healthy.Storage.CompleteOutputs = int64Ptr(3)
			healthy.Storage.ZeroRowOutputs = int64Ptr(0)
			healthy.Data.RowCount = int64Ptr(900)
			healthy.Data.ReferenceTimes = append([]time.Time{time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)}, rec.Data.ReferenceTimes...)
			controlHealthy = append(controlHealthy, healthy)
			continue
		}
		controlHealthy = append(controlHealthy, rec)
	}
	controlEv := evaluateActiveJob("weather_ecmwf_forecast_collection", pipelineScheduledJobDefinitions["weather_ecmwf_forecast_collection"], controlHealthy, from, now, now)
	if controlEv.Verdict.ZeroRowSlots != 0 || controlEv.Verdict.Verdict != pipelineVerdictHealthy {
		t.Fatalf("control with target reference time present should be healthy: %+v", controlEv.Verdict)
	}
	// Missing reference_times metadata must stay unknown, not healthy.
	unknownRef := dateFileRecord
	unknownRef.Data.ReferenceTimes = nil
	unknownRef.Data.ReferenceTimesKnown = false
	unknownEv := evaluateActiveJob("weather_ecmwf_forecast_collection", pipelineScheduledJobDefinitions["weather_ecmwf_forecast_collection"], []PipelineJobJudgment{unknownRef}, from, now, now)
	var unknownSlot *pipelineSlotResult
	for i := range unknownEv.Verdict.Slots {
		if unknownEv.Verdict.Slots[i].Slot == "20261226T0000Z" {
			unknownSlot = &unknownEv.Verdict.Slots[i]
		}
	}
	if unknownSlot == nil || unknownSlot.Verdict != pipelineVerdictCompletenessUnknown || unknownSlot.Reason != "reference_times_missing" || unknownSlot.Severity != PipelineSeverityUnknown {
		t.Fatalf("missing reference_times evidence must fail closed unknown: %+v", unknownSlot)
	}
}

func int64Ptr(v int64) *int64 { return &v }

func TestKnownNamedFailuresAreCountedAndMissingRecordIsDistinct(t *testing.T) {
	records, _ := loadJobJudgmentFixture(t, "known-failures-20261225-20270101.synthetic.json")
	now, _ := time.Parse(time.RFC3339, jobJudgmentFixtureEnd)
	from, _ := fixtureTimes(t)
	evals := evaluateAllJobs(records, from, now, now)
	expectedFailed := map[string]int{
		"fred_macro_collection":               2,
		"semiconductor_proxy_fred_collection": 2,
		"research_paper_collection":           3,
		"support_program_collection":          1,
		"yfinance_stock_price_collection":     1,
	}
	for job, want := range expectedFailed {
		ev := evals[job]
		if ev.Verdict.FailedSlots != want || ev.Verdict.ZeroRowSlots != 0 {
			t.Fatalf("job %s failed slots=%d want %d (summary=%+v)", job, ev.Verdict.FailedSlots, want, ev.Verdict)
		}
		if ev.Verdict.Verdict != pipelineVerdictExecutionFailed || ev.Verdict.Reason != "execution_failed" {
			t.Fatalf("job %s verdict=%s reason=%s", job, ev.Verdict.Verdict, ev.Verdict.Reason)
		}
	}
	// Missing observation for one expected slot must remain unknown and not
	// be hidden by the latest healthy slot.
	var filtered []PipelineJobJudgment
	for _, rec := range records {
		if rec.Job == "research_paper_collection" && rec.Slot == "20261228T0600Z" {
			continue
		}
		filtered = append(filtered, rec)
	}
	evMissing := evaluateActiveJob("research_paper_collection", pipelineScheduledJobDefinitions["research_paper_collection"], filtered, from, now, now)
	if evMissing.Verdict.MissingRecordSlots != 1 {
		t.Fatalf("expected one missing record slot, got %+v", evMissing.Verdict)
	}
	// Still keep the known failed slots in the other evaluations.
	researchWithFailure := evaluateActiveJob("research_paper_collection", pipelineScheduledJobDefinitions["research_paper_collection"], records, from, now, now)
	if researchWithFailure.Verdict.FailedSlots != 3 {
		t.Fatalf("research failure count changed: %+v", researchWithFailure.Verdict)
	}
	// History for macro must show execution_failed events for fred and
	// semiconductor_proxy_fred.
	macroHistory := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "macro", From: from, To: now, Limit: 200}, records, now)
	validateHistoryDocument(t, macroHistory)
	if macroHistory.SlotSummary.Failed != 4 {
		t.Fatalf("macro failed summary=%+v", macroHistory.SlotSummary)
	}
	failedJobs := map[string]int{}
	for _, event := range macroHistory.Events {
		if event.EventType == "slot_execution_failed" {
			failedJobs[event.Job]++
		}
	}
	if failedJobs["fred_macro_collection"] != 2 || failedJobs["semiconductor_proxy_fred_collection"] != 2 {
		t.Fatalf("unexpected macro failed events: %v", failedJobs)
	}
}

func makeJudgmentJSON(t *testing.T, overrides map[string]any) []byte {
	t.Helper()
	base := map[string]any{
		"schema":          "datapan.job-judgment/v1",
		"judgment_id":     "synthetic-unit-record",
		"job":             "fred_macro_collection",
		"flow_name":       "datapan-job-fred_macro_collection",
		"deployment_name": "fred_macro_collection",
		"domain":          "macro",
		"slot":            "20261231T0830Z",
		"observed_at":     "2026-12-31T08:40:00Z",
		"execution": map[string]any{
			"flow_run_id":    "synthetic-run",
			"state_name":     "Completed",
			"state_type":     "COMPLETED",
			"outcome":        "success",
			"scheduled_for":  "2026-12-31T08:30:00Z",
			"started_at":     "2026-12-31T08:30:00Z",
			"ended_at":       "2026-12-31T08:35:00Z",
			"auto_scheduled": true,
		},
		"storage": map[string]any{
			"status":           "verified",
			"receipt_kind":     "publish",
			"receipt_sha256":   strings.Repeat("a", 64),
			"stored_at":        "2026-12-31T08:36:00Z",
			"rows":             int64(100),
			"location_class":   "hf_bucket",
			"expected_outputs": int64(1),
			"complete_outputs": int64(1),
			"zero_row_outputs": int64(0),
		},
		"data": map[string]any{
			"as_of":       "2026-12-30",
			"as_of_basis": "synthetic_unit",
			"row_count":   int64(100),
		},
		"schedule": map[string]any{
			"cron":              "30 8 * * *",
			"timezone":          "UTC",
			"approved_state":    "active",
			"deployment_paused": false,
			"schedule_active":   true,
			"lifecycle":         "activated",
			"activated_at":      "2026-12-01T00:00:00Z",
		},
		"validity": map[string]any{
			"freshness_valid_until": "2027-01-02T10:40:00Z",
			"grace_seconds":         int64(7200),
			"next_scheduled_at":     "2027-01-01T08:30:00Z",
		},
	}
	for key, value := range overrides {
		if key == "execution" || key == "storage" || key == "data" || key == "schedule" || key == "validity" {
			base[key] = value
			continue
		}
		base[key] = value
	}
	raw, err := json.Marshal(base)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func parseSynthetic(t *testing.T, overrides map[string]any) PipelineJobJudgment {
	t.Helper()
	record, err := ParsePipelineJobJudgmentJSON(makeJudgmentJSON(t, overrides))
	if err != nil {
		t.Fatalf("parse synthetic judgment: %v", err)
	}
	return *record
}

func syntheticFredRecords(t *testing.T, mutate func(slot time.Time, dayIndex int, base map[string]any) map[string]any) []PipelineJobJudgment {
	t.Helper()
	// Daily 08:30 UTC schedule; baseline 12/30 and window days 12/31..1/6.
	// Use a short window ending 2027-01-02T10:00Z so 7 expected slots are
	// within lookback.
	slots := []time.Time{}
	for day := 31; day <= 31; day++ {
		slots = append(slots, time.Date(2026, 12, day, 8, 30, 0, 0, time.UTC))
	}
	for day := 1; day <= 6; day++ {
		slots = append(slots, time.Date(2027, 1, day, 8, 30, 0, 0, time.UTC))
	}
	var out []PipelineJobJudgment
	// baseline at 12/30 08:30
	baseSlot := time.Date(2026, 12, 30, 8, 30, 0, 0, time.UTC)
	for i, slot := range append([]time.Time{baseSlot}, slots...) {
		overrides := map[string]any{
			"judgment_id": "synthetic-fred-" + slot.Format("20060102"),
			"slot":        pipelineSlotKey(slot),
			"observed_at": slot.Add(10 * time.Minute).Format(time.RFC3339),
			"execution": map[string]any{
				"flow_run_id": "synthetic-run-" + slot.Format("20060102"), "state_name": "Completed", "state_type": "COMPLETED",
				"outcome": "success", "scheduled_for": slot.Format(time.RFC3339), "started_at": slot.Format(time.RFC3339),
				"ended_at": slot.Add(5 * time.Minute).Format(time.RFC3339), "auto_scheduled": true,
			},
			"storage": map[string]any{
				"status": "verified", "receipt_kind": "publish", "receipt_sha256": strings.Repeat("b", 64),
				"stored_at": slot.Add(6 * time.Minute).Format(time.RFC3339), "rows": int64(100), "location_class": "hf_bucket",
				"expected_outputs": int64(1), "complete_outputs": int64(1), "zero_row_outputs": int64(0),
			},
			"data": map[string]any{"as_of": slot.AddDate(0, 0, -1).Format("2006-01-02"), "as_of_basis": "synthetic_unit", "row_count": int64(100)},
			"validity": map[string]any{
				"freshness_valid_until": slot.Add(36 * time.Hour).Format(time.RFC3339),
				"grace_seconds":         int64(7200), "next_scheduled_at": slot.Add(24 * time.Hour).Format(time.RFC3339),
			},
		}
		if mutate != nil {
			overrides = mutate(slot, i, overrides)
		}
		out = append(out, parseSynthetic(t, overrides))
	}
	return out
}

func TestExecutionSuccessWithoutStorageAndStorageWithUnknownExecution(t *testing.T) {
	now := time.Date(2027, 1, 6, 10, 0, 0, 0, time.UTC)
	// execution success, storage missing
	records := syntheticFredRecords(t, func(slot time.Time, i int, base map[string]any) map[string]any {
		if i == 7 { // last window slot 1/5? just mutate last record via i==7 (baseline+7)
			base["storage"] = map[string]any{"status": "missing"}
			base["data"] = map[string]any{"as_of": nil, "as_of_basis": nil, "row_count": nil}
		}
		return base
	})
	from := now.Add(-pipelineJobStatusLookback)
	ev := evaluateActiveJob("fred_macro_collection", pipelineScheduledJobDefinitions["fred_macro_collection"], records, from, now, now)
	if ev.Verdict.Verdict != pipelineVerdictExecutionSucceededStorageMissing || ev.Verdict.Severity != PipelineSeverityCritical {
		t.Fatalf("execution success without storage not flagged: %+v", ev.Verdict)
	}

	// storage verified but execution outcome unknown
	records = syntheticFredRecords(t, func(slot time.Time, i int, base map[string]any) map[string]any {
		if i == 7 {
			exec := base["execution"].(map[string]any)
			exec["outcome"] = "unknown"
			exec["state_name"] = "Unknown"
			exec["state_type"] = "UNKNOWN"
		}
		return base
	})
	ev = evaluateActiveJob("fred_macro_collection", pipelineScheduledJobDefinitions["fred_macro_collection"], records, from, now, now)
	if ev.Verdict.Verdict != pipelineVerdictStorageVerifiedExecutionUnknown || ev.Verdict.Severity != PipelineSeverityUnknown {
		t.Fatalf("storage verified with unknown execution not unknown: %+v", ev.Verdict)
	}
}

func TestDataDateStalledIsDistinctFromMissingStorage(t *testing.T) {
	now := time.Date(2027, 1, 6, 10, 0, 0, 0, time.UTC)
	records := syntheticFredRecords(t, func(slot time.Time, i int, base map[string]any) map[string]any {
		// Freeze data date from the baseline onward; stored rows exist and
		// execution succeeds, so only date advancement catches the stall.
		data := base["data"].(map[string]any)
		data["as_of"] = "2026-12-29"
		return base
	})
	from := now.Add(-pipelineJobStatusLookback)
	ev := evaluateActiveJob("fred_macro_collection", pipelineScheduledJobDefinitions["fred_macro_collection"], records, from, now, now)
	if ev.Verdict.Verdict != pipelineVerdictDataDateStalled || ev.Verdict.Severity != PipelineSeverityCritical {
		t.Fatalf("stalled data date not flagged: %+v", ev.Verdict)
	}
}

func TestPendingActivationDoesNotBecomePausedOrFault(t *testing.T) {
	now := time.Date(2027, 1, 2, 3, 0, 0, 0, time.UTC)
	var records []PipelineJobJudgment
	for job, def := range pipelineScheduledJobDefinitions {
		if def.paused {
			continue
		}
		schedule := def.currentSchedule()
		overrides := map[string]any{
			"judgment_id":     "pending-" + job,
			"job":             job,
			"flow_name":       "datapan-job-" + job,
			"deployment_name": job,
			"domain":          def.domain,
			"slot":            "20270102T0000Z",
			"observed_at":     "2027-01-02T00:05:00Z",
			"execution": map[string]any{
				"flow_run_id": nil, "state_name": "Scheduled", "state_type": "SCHEDULED",
				"outcome": "scheduled", "scheduled_for": nil, "started_at": nil, "ended_at": nil, "auto_scheduled": true,
			},
			"storage": map[string]any{"status": "unknown"},
			"data":    map[string]any{"as_of": nil, "as_of_basis": nil, "row_count": nil},
			"schedule": map[string]any{
				"cron": schedule.cron, "timezone": schedule.timezone, "approved_state": "active",
				"deployment_paused": true, "schedule_active": true, "lifecycle": "registered_paused", "activated_at": nil,
			},
			"validity": map[string]any{"freshness_valid_until": nil, "grace_seconds": nil, "next_scheduled_at": nil},
		}
		records = append(records, parseSynthetic(t, overrides))
	}
	doc := EvaluatePipelineJobFreshness(records, nil, now)
	validateStatusDocument(t, doc)
	for _, domain := range doc.Domains {
		if domain.State != PipelineStatePaused || domain.Severity != PipelineSeverityOK {
			t.Fatalf("pending activation domain %s treated as fault: %+v", domain.Domain, domain)
		}
		if domain.Reason != "pending_activation" && domain.Reason != "paused_by_policy" {
			t.Fatalf("domain %s unexpected reason %s", domain.Domain, domain.Reason)
		}
	}
	if !doc.GatePassed || doc.Summary.Paused != 5 || doc.Summary.TotalDomains != 5 {
		t.Fatalf("pending activation should not block: %+v", doc.Summary)
	}
	gate := EvaluatePipelineReleaseGate(doc, nil)
	if !gate.GatePassed {
		t.Fatalf("gate should pass pending activation: %+v", gate)
	}
}

func TestUnavailableAndInvalidSourcesFailClosedUnknown(t *testing.T) {
	now := time.Date(2027, 1, 2, 3, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name    string
		err     error
		receipt string
	}{
		{"unreadable db", ErrPipelineJudgmentUnavailable, "unavailable"},
		{"invalid receipt", ErrPipelineJobJudgmentInvalid, "invalid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			doc := EvaluatePipelineJobFreshness(nil, tc.err, now)
			validateStatusDocument(t, doc)
			if doc.ReceiptState != tc.receipt || doc.OverallState != PipelineOverallUnknown || doc.GatePassed || doc.Summary.Unknown != 5 {
				t.Fatalf("unexpected fail-closed state: %+v", doc)
			}
			for _, domain := range doc.Domains {
				if domain.State != PipelineStateUnknown || domain.Severity != PipelineSeverityUnknown {
					t.Fatalf("domain %s should be unknown: %+v", domain.Domain, domain)
				}
			}
		})
	}
}

func TestPostgresRowValidationAndRelationName(t *testing.T) {
	records, _ := loadJobJudgmentFixture(t, "weather-zero-rows-20261225-20270101.synthetic.json")
	record := records[0]
	raw := makeJudgmentJSON(t, map[string]any{
		"judgment_id": record.JudgmentID, "job": record.Job, "flow_name": record.FlowName,
		"deployment_name": record.DeploymentName, "domain": record.Domain, "slot": record.Slot,
		"observed_at": record.ObservedAt.Format(time.RFC3339),
		"execution": map[string]any{
			"flow_run_id": "synthetic-run", "state_name": "Completed", "state_type": "COMPLETED",
			"outcome": record.Execution.Outcome, "scheduled_for": record.Execution.ScheduledFor.Format(time.RFC3339),
			"started_at": record.Execution.StartedAt.Format(time.RFC3339), "ended_at": record.Execution.EndedAt.Format(time.RFC3339),
			"auto_scheduled": true,
		},
		"storage": map[string]any{
			"status": "verified", "receipt_kind": "publish", "receipt_sha256": record.Storage.ReceiptSHA256,
			"stored_at": record.Storage.StoredAt.Format(time.RFC3339), "rows": int64(900), "location_class": "hf_bucket",
			"expected_outputs": int64(3), "complete_outputs": int64(3), "zero_row_outputs": int64(0),
		},
		"data": map[string]any{"as_of": "2026-12-24", "as_of_basis": "synthetic_fixture_only", "row_count": int64(900)},
		"schedule": map[string]any{
			"cron": "30 2,8,14,20 * * *", "timezone": "UTC", "approved_state": "active",
			"deployment_paused": false, "schedule_active": true, "lifecycle": "activated", "activated_at": "2026-12-01T00:00:00Z",
		},
		"validity": map[string]any{
			"freshness_valid_until": "2026-12-26T03:10:00Z", "grace_seconds": int64(7200), "next_scheduled_at": "2026-12-25T02:30:00Z",
		},
	})
	// makeJudgmentJSON uses a fixed judgment_id; use real fixture raw bytes to
	// test column matching.
	_, rows := loadJobJudgmentFixture(t, "weather-zero-rows-20261225-20270101.synthetic.json")
	record2, err := ParsePipelineJobJudgmentJSON(rows[0])
	if err != nil {
		t.Fatal(err)
	}
	row := pipelineJobJudgmentRow{
		JudgmentID: record2.JudgmentID, Job: record2.Job, Domain: record2.Domain,
		Slot: record2.Slot, ObservedAt: record2.ObservedAt, Judgment: rows[0],
	}
	if _, err := parsePipelineJobJudgmentRow(row); err != nil {
		t.Fatalf("valid row rejected: %v", err)
	}
	row.Slot = "20261225T0000Z"
	if _, err := parsePipelineJobJudgmentRow(row); err == nil {
		t.Fatal("expected row column mismatch rejection")
	}
	if _, err := validatePipelineJudgmentRelation("dataops.pipeline_job_judgments; DROP TABLE x"); err == nil {
		t.Fatal("expected unsafe relation rejection")
	}
	if got, err := validatePipelineJudgmentRelation(DefaultPipelineJobJudgmentRelation); err != nil || got != DefaultPipelineJobJudgmentRelation {
		t.Fatalf("default relation rejected: %q %v", got, err)
	}
	if got := validatePipelineJudgmentRelationSanitized(DefaultPipelineJobJudgmentRelation); got != `"dataops"."pipeline_job_judgments"` {
		t.Fatalf("unexpected quoted relation %q", got)
	}
	_ = raw
}

func TestHistoryQueryValidationBounds(t *testing.T) {
	now := time.Date(2027, 1, 2, 3, 0, 0, 0, time.UTC)
	valid := url.Values{
		"domain": {"weather"},
		"from":   {now.Add(-24 * time.Hour).Format(time.RFC3339)},
		"to":     {now.Format(time.RFC3339)},
		"limit":  {"10"},
	}
	if _, err := ParsePipelineJobHistoryQuery(valid, now); err != nil {
		t.Fatalf("valid query rejected: %v", err)
	}
	badCases := []struct {
		name   string
		values url.Values
	}{
		{"missing domain", url.Values{"from": valid["from"], "to": valid["to"]}},
		{"unknown domain", url.Values{"domain": {"bogus"}, "from": valid["from"], "to": valid["to"]}},
		{"unknown key", url.Values{"domain": {"weather"}, "from": valid["from"], "to": valid["to"], "sql": {"select 1"}}},
		{"duplicate key", url.Values{"domain": {"weather", "macro"}, "from": valid["from"], "to": valid["to"]}},
		{"from after to", url.Values{"domain": {"weather"}, "from": valid["to"], "to": valid["from"]}},
		{"too broad", url.Values{"domain": {"weather"}, "from": {now.Add(-32 * 24 * time.Hour).Format(time.RFC3339)}, "to": {now.Format(time.RFC3339)}}},
		{"limit too large", url.Values{"domain": {"weather"}, "from": valid["from"], "to": valid["to"], "limit": {"201"}}},
		{"limit zero", url.Values{"domain": {"weather"}, "from": valid["from"], "to": valid["to"], "limit": {"0"}}},
		{"future to", url.Values{"domain": {"weather"}, "from": valid["from"], "to": {now.Add(10 * time.Minute).Format(time.RFC3339)}}},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := ParsePipelineJobHistoryQuery(tc.values, now); err == nil {
				t.Fatalf("expected query rejection for %s", tc.name)
			}
		})
	}
}

func TestPipelineHistoryRouteIsBoundedPrivateAndReturnsSchemaValidDocument(t *testing.T) {
	now := time.Now().UTC()
	records, _ := loadJobJudgmentFixture(t, "weather-zero-rows-20261225-20270101.synthetic.json")
	pubSource := livenessTestPublicSource{
		doc: PublicStatusDocument{SchemaVersion: PublicStatusSchemaVersion, GeneratedAt: now, Operations: []PublicOperationStatus{}},
	}
	handler, err := NewPublicStatusHandler(pubSource, []string{"https://datapan.statpan.com"})
	if err != nil {
		t.Fatal(err)
	}
	handler.WithPipelineJobJudgmentSource(&StaticPipelineJobJudgmentSource{Records: records})
	from, _ := fixtureTimes(t)
	query := url.Values{
		"domain": {"weather"},
		"from":   {from.Format(time.RFC3339)},
		"to":     {now.Format(time.RFC3339)},
	}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/datapan/v1/pipelines/history?"+query.Encode(), nil)
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("history route status=%d body=%s", rec.Code, rec.Body.String())
	}
	if rec.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("history cache control=%q", rec.Header().Get("Cache-Control"))
	}
	if err := schemas.ValidatePipelineJobHistoryV1(rec.Body.Bytes()); err != nil {
		t.Fatalf("history response schema invalid: %v", err)
	}
	// Existing public status still rejects arbitrary query strings.
	recBad := httptest.NewRecorder()
	reqBad := httptest.NewRequest(http.MethodGet, "/datapan/v1/pipelines?sql=select", nil)
	handler.ServeHTTP(recBad, reqBad)
	if recBad.Code != http.StatusNotFound {
		t.Fatalf("public status query should remain 404, got %d", recBad.Code)
	}
	// Bad history query gets 400.
	rec400 := httptest.NewRecorder()
	req400 := httptest.NewRequest(http.MethodGet, "/datapan/v1/pipelines/history", nil)
	handler.ServeHTTP(rec400, req400)
	if rec400.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for missing history query, got %d", rec400.Code)
	}
}

func TestJobJudgmentSourceFailureHandlerFailsClosed(t *testing.T) {
	now := time.Now().UTC()
	pubSource := livenessTestPublicSource{
		doc: PublicStatusDocument{SchemaVersion: PublicStatusSchemaVersion, GeneratedAt: now, Operations: []PublicOperationStatus{}},
	}
	handler, err := NewPublicStatusHandler(pubSource, []string{"https://datapan.statpan.com"})
	if err != nil {
		t.Fatal(err)
	}
	handler.WithPipelineJobJudgmentSource(&StaticPipelineJobJudgmentSource{Err: errors.New("db down")})
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/datapan/v1/pipelines", nil)
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("status route should return unknown document, got %d", rec.Code)
	}
	if err := schemas.ValidatePipelineFreshnessStatusV1(rec.Body.Bytes()); err != nil {
		t.Fatalf("invalid unknown status document: %v", err)
	}
	var doc PipelineFreshnessStatusDocument
	if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	if doc.ReceiptState != "unavailable" || doc.GatePassed || doc.Summary.Unknown != 5 {
		t.Fatalf("unexpected fail-closed document: %+v", doc)
	}
}

func TestExpiredFreshnessAndOldLatestObservationFailClosedUnknown(t *testing.T) {
	now := time.Date(2027, 1, 6, 10, 0, 0, 0, time.UTC)
	records := syntheticFredRecords(t, func(slot time.Time, i int, base map[string]any) map[string]any {
		if i == 7 {
			base["validity"] = map[string]any{
				"freshness_valid_until": now.Add(-time.Minute).Format(time.RFC3339),
				"grace_seconds":         int64(7200),
				"next_scheduled_at":     slot.Add(24 * time.Hour).Format(time.RFC3339),
			}
		}
		return base
	})
	ev := evaluateActiveJob("fred_macro_collection", pipelineScheduledJobDefinitions["fred_macro_collection"], records, now.Add(-pipelineJobStatusLookback), now, now)
	if ev.Verdict.Verdict != pipelineVerdictStale || ev.Verdict.State != PipelineStateStale || ev.Verdict.Severity != PipelineSeverityUnknown {
		t.Fatalf("expired freshness did not fail closed unknown: %+v", ev.Verdict)
	}

	fixture, _ := loadJobJudgmentFixture(t, "known-failures-20261225-20270101.synthetic.json")
	later := time.Date(2027, 2, 1, 0, 0, 0, 0, time.UTC)
	doc := EvaluatePipelineJobFreshness(fixture, nil, later)
	validateStatusDocument(t, doc)
	if doc.ReceiptState != "stale" || doc.OverallState != PipelineOverallUnknown || doc.GatePassed {
		t.Fatalf("old latest observation did not fail closed unknown: %+v", doc)
	}
}

func TestFilePipelineJobJudgmentSourceLoadsAndRejectsCorruption(t *testing.T) {
	path := filepath.Join(jobJudgmentFixtureDir, "weather-recovered-20261225-20270101.synthetic.json")
	src := NewFilePipelineJobJudgmentSource(path)
	records, err := src.LoadFreshness(context.Background(), time.Now().UTC())
	if err != nil {
		t.Fatalf("load fixture source: %v", err)
	}
	expected, _ := loadJobJudgmentFixture(t, "weather-recovered-20261225-20270101.synthetic.json")
	if len(records) != len(expected) {
		t.Fatalf("loaded %d records, want %d", len(records), len(expected))
	}
	if _, err := NewFilePipelineJobJudgmentSource(filepath.Join(t.TempDir(), "missing.json")).LoadFreshness(context.Background(), time.Now().UTC()); !errors.Is(err, ErrPipelineJudgmentUnavailable) {
		t.Fatalf("missing file error=%v", err)
	}
	badPath := filepath.Join(t.TempDir(), "bad.json")
	if err := os.WriteFile(badPath, []byte(`[{"schema":"datapan.job-judgment/v1","extra":true}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := NewFilePipelineJobJudgmentSource(badPath).LoadFreshness(context.Background(), time.Now().UTC()); !errors.Is(err, ErrPipelineJobJudgmentInvalid) {
		t.Fatalf("corrupt fixture error=%v", err)
	}
}

func researchTestRecord(t *testing.T, slotLabel string, scheduledFor time.Time, observedAt time.Time, runID, outcome, dataAsOf string, rows int64, extra map[string]any) PipelineJobJudgment {
	t.Helper()
	slotTime, err := time.Parse("20060102T1504Z", slotLabel)
	if err != nil {
		t.Fatal(err)
	}
	period, ok := pipelineScheduledJobDefinitions["research_paper_collection"].scheduleAt(slotTime)
	if !ok {
		t.Fatalf("no schedule period at %s", slotLabel)
	}
	storage := map[string]any{
		"status": "missing", "receipt_kind": "publish", "receipt_sha256": nil,
		"stored_at": nil, "rows": nil, "location_class": "hf_bucket",
		"expected_outputs": int64(1), "complete_outputs": nil, "zero_row_outputs": nil,
	}
	var data map[string]any
	if outcome == "success" {
		storage = map[string]any{
			"status": "verified", "receipt_kind": "publish", "receipt_sha256": strings.Repeat("d", 64),
			"stored_at": observedAt.Add(-5 * time.Minute).UTC().Format(time.RFC3339), "rows": rows,
			"location_class": "hf_bucket", "expected_outputs": int64(1), "complete_outputs": int64(1),
			"zero_row_outputs": int64(0),
		}
		data = map[string]any{"as_of": dataAsOf, "as_of_basis": "synthetic_unit", "row_count": rows}
	} else {
		data = map[string]any{"as_of": nil, "as_of_basis": "synthetic_unit", "row_count": nil}
	}
	overrides := map[string]any{
		"judgment_id":     "synthetic-research-" + slotLabel + "-" + runID,
		"job":             "research_paper_collection",
		"flow_name":       "datapan-job-research_paper_collection",
		"deployment_name": "research_paper_collection",
		"domain":          "research",
		"slot":            slotLabel,
		"observed_at":     observedAt.UTC().Format(time.RFC3339),
		"execution": map[string]any{
			"flow_run_id": runID, "state_name": "Completed", "state_type": "COMPLETED",
			"outcome": "success", "scheduled_for": scheduledFor.UTC().Format(time.RFC3339),
			"started_at": scheduledFor.UTC().Format(time.RFC3339),
			"ended_at":   scheduledFor.Add(5 * time.Minute).UTC().Format(time.RFC3339), "auto_scheduled": true,
		},
		"storage": storage,
		"data":    data,
		"schedule": map[string]any{
			"cron": period.cron, "timezone": period.timezone, "approved_state": "active",
			"deployment_paused": false, "schedule_active": true, "lifecycle": "activated",
			"activated_at": "2026-12-01T00:00:00Z",
		},
		"validity": map[string]any{
			"freshness_valid_until": "2027-01-15T00:00:00Z", "grace_seconds": int64(7200),
			"next_scheduled_at": scheduledFor.Add(24 * time.Hour).UTC().Format(time.RFC3339),
		},
	}
	if outcome != "success" {
		execution := overrides["execution"].(map[string]any)
		execution["outcome"] = outcome
		execution["state_name"] = "Failed"
		execution["state_type"] = "FAILED"
		overrides["failure"] = map[string]any{
			"original_execution_id": runID,
			"classification":        "provider_contract_error",
			"reason":                "hf_space_http_409",
		}
	}
	for k, v := range extra {
		overrides[k] = v
	}
	return parseSynthetic(t, overrides)
}

func TestScheduleHistoryPeriodsMatchObservedTimesAndUnknownBeforeStart(t *testing.T) {
	slots, unknown, err := pipelineExpectedSlots("research_paper_collection",
		time.Date(2026, 12, 26, 0, 0, 0, 0, time.UTC), time.Date(2026, 12, 31, 23, 59, 0, 0, time.UTC))
	if err != nil || unknown {
		t.Fatalf("unexpected research schedule result unknown=%v err=%v", unknown, err)
	}
	want := []string{"20261226T0600Z", "20261227T0600Z", "20261228T0600Z", "20261229T0600Z", "20261230T0623Z", "20261231T0623Z"}
	if len(slots) != len(want) {
		t.Fatalf("research slots=%v want %v", slots, want)
	}
	for i, slot := range slots {
		if got := pipelineJobSlotTimeKey(slot); got != want[i] {
			t.Fatalf("research slot[%d]=%s want %s", i, got, want[i])
		}
	}
	for job := range pipelineScheduledJobDefinitions {
		if _, unknown, err := pipelineExpectedSlots(job,
			time.Date(2026, 12, 23, 7, 20, 0, 0, time.UTC), time.Date(2026, 12, 24, 23, 59, 0, 0, time.UTC)); err != nil || !unknown {
			t.Fatalf("job %s must report unknown history before known start: unknown=%v err=%v", job, unknown, err)
		}
		if _, unknown, err := pipelineExpectedSlots(job,
			time.Date(2026, 12, 23, 7, 21, 0, 0, time.UTC), time.Date(2026, 12, 24, 23, 59, 0, 0, time.UTC)); err != nil || unknown {
			t.Fatalf("job %s known period must not report unknown: unknown=%v err=%v", job, unknown, err)
		}
	}
	for job, def := range pipelineScheduledJobDefinitions {
		if job == "research_paper_collection" {
			if len(def.schedules) != 2 {
				t.Fatalf("research must have two schedule periods: %+v", def.schedules)
			}
			if def.schedules[0].cron != "0 6 * * *" || def.schedules[0].effectiveFrom != pipelineScheduleHistoryStart ||
				def.schedules[0].effectiveTo == nil || *def.schedules[0].effectiveTo != pipelineResearchNewScheduleFrom {
				t.Fatalf("unexpected research old period: %+v", def.schedules[0])
			}
			if def.schedules[1].cron != "23 6 * * *" || def.schedules[1].effectiveFrom != pipelineResearchNewScheduleFrom || def.schedules[1].effectiveTo != nil {
				t.Fatalf("unexpected research new period: %+v", def.schedules[1])
			}
			continue
		}
		if len(def.schedules) != 1 || def.schedules[0].effectiveFrom != pipelineScheduleHistoryStart || def.schedules[0].effectiveTo != nil {
			t.Fatalf("job %s must have one observed schedule period from history start: %+v", job, def.schedules)
		}
	}
	// Schedule validation uses the period effective at the slot time.
	_, rows := loadJobJudgmentFixture(t, "known-failures-20261225-20270101.synthetic.json")
	var oldRow, newRow map[string]any
	for _, raw := range rows {
		var m map[string]any
		if err := json.Unmarshal(raw, &m); err != nil {
			t.Fatal(err)
		}
		if m["job"] == "research_paper_collection" && m["slot"] == "20261228T0600Z" {
			oldRow = m
		}
		if m["job"] == "research_paper_collection" && m["slot"] == "20261230T0623Z" {
			newRow = m
		}
	}
	if oldRow == nil || newRow == nil {
		t.Fatal("expected actual-time research fixture rows")
	}
	oldMut := jsonCloneMap(oldRow)
	oldMut["schedule"].(map[string]any)["cron"] = "23 6 * * *"
	if raw, _ := json.Marshal(oldMut); true {
		if _, err := ParsePipelineJobJudgmentJSON(raw); err == nil {
			t.Fatal("new cron accepted for old research slot")
		}
	}
	newMut := jsonCloneMap(newRow)
	newMut["schedule"].(map[string]any)["cron"] = "0 6 * * *"
	if raw, _ := json.Marshal(newMut); true {
		if _, err := ParsePipelineJobJudgmentJSON(raw); err == nil {
			t.Fatal("old cron accepted for new research slot")
		}
	}
	// Unknown schedule history fails closed in freshness and history.
	fromBefore := time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC)
	toBefore := time.Date(2026, 12, 23, 23, 59, 0, 0, time.UTC)
	ev := evaluateActiveJob("fred_macro_collection", pipelineScheduledJobDefinitions["fred_macro_collection"], nil, fromBefore, toBefore, toBefore)
	if ev.Verdict.Verdict != pipelineVerdictScheduleHistoryUnknown || ev.Verdict.State != PipelineStateUnknown || ev.Verdict.Severity != PipelineSeverityUnknown || ev.Verdict.Reason != "schedule_history_unknown" {
		t.Fatalf("unknown schedule history must fail closed unknown: %+v", ev.Verdict)
	}
	history := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "macro", From: fromBefore, To: toBefore, Limit: 200}, nil, toBefore)
	validateHistoryDocument(t, history)
	if history.SlotSummary.Unknown == 0 || history.SlotSummary.Healthy != 0 || history.SlotSummary.Recovered != 0 {
		t.Fatalf("unknown history summary must count unknown only: %+v", history.SlotSummary)
	}
	sawUnknown := false
	for _, event := range history.Events {
		if event.Verdict == pipelineVerdictScheduleHistoryUnknown {
			sawUnknown = true
		}
	}
	if !sawUnknown {
		t.Fatalf("history missing schedule_history_unknown event: %+v", history.Events)
	}
}

func jsonCloneMap(m map[string]any) map[string]any {
	raw, _ := json.Marshal(m)
	var out map[string]any
	_ = json.Unmarshal(raw, &out)
	return out
}

func TestRecoveryRequiresExplicitLinkToOriginalFailureAndSlot(t *testing.T) {
	baseline := researchTestRecord(t, "20261225T0600Z", time.Date(2026, 12, 25, 6, 0, 0, 0, time.UTC),
		time.Date(2026, 12, 25, 6, 40, 0, 0, time.UTC), "run-baseline", "success", "2026-12-25", 500, nil)
	failure := researchTestRecord(t, "20261226T0600Z", time.Date(2026, 12, 26, 6, 0, 0, 0, time.UTC),
		time.Date(2026, 12, 26, 6, 40, 0, 0, time.UTC), "run-orig", "failed", "", 0, nil)
	unlinkedSuccess := researchTestRecord(t, "20261226T0600Z", time.Date(2026, 12, 26, 6, 0, 0, 0, time.UTC),
		time.Date(2026, 12, 26, 12, 0, 0, 0, time.UTC), "run-unlinked", "success", "2026-12-26", 500, nil)
	from := time.Date(2026, 12, 26, 0, 0, 0, 0, time.UTC)
	to := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	now := time.Date(2026, 12, 27, 12, 30, 0, 0, time.UTC)
	def := pipelineScheduledJobDefinitions["research_paper_collection"]

	evUnlinked := evaluateActiveJob("research_paper_collection", def, []PipelineJobJudgment{baseline, failure, unlinkedSuccess}, from, to, now)
	if evUnlinked.Verdict.Verdict != pipelineVerdictRecoveryLinkMissing || evUnlinked.Verdict.RecoveredSlots != 0 || evUnlinked.Verdict.UnknownSlots == 0 {
		t.Fatalf("unlinked later success must not be recovery: %+v", evUnlinked.Verdict)
	}
	var unlinkedSlot *pipelineSlotResult
	for i := range evUnlinked.Verdict.Slots {
		if evUnlinked.Verdict.Slots[i].Slot == "20261226T0600Z" {
			unlinkedSlot = &evUnlinked.Verdict.Slots[i]
		}
	}
	if unlinkedSlot == nil || unlinkedSlot.Verdict != pipelineVerdictRecoveryLinkMissing || unlinkedSlot.Recovered || unlinkedSlot.OriginalVerdict != pipelineVerdictExecutionFailed {
		t.Fatalf("unlinked slot result mismatch: %+v", unlinkedSlot)
	}
	histUnlinked := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: to, Limit: 200}, []PipelineJobJudgment{baseline, failure, unlinkedSuccess}, now)
	validateHistoryDocument(t, histUnlinked)
	if histUnlinked.SlotSummary.Recovered != 0 || histUnlinked.SlotSummary.Unknown == 0 {
		t.Fatalf("unlinked history must not count recovery: %+v", histUnlinked.SlotSummary)
	}
	for _, event := range histUnlinked.Events {
		if event.EventType == "slot_recovered" {
			t.Fatalf("unlinked success emitted recovery event: %+v", event)
		}
	}

	recovery := researchTestRecord(t, "20261227T1000Z", time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC),
		time.Date(2026, 12, 27, 10, 10, 0, 0, time.UTC), "run-recovery", "success", "2026-12-26", 500, map[string]any{
			"recovery": map[string]any{
				"recovery_execution_id":         "run-recovery",
				"original_failure_execution_id": "run-orig",
				"original_slot":                 "20261226T0600Z",
			},
		})
	evLinked := evaluateActiveJob("research_paper_collection", def, []PipelineJobJudgment{baseline, failure, recovery}, from, to, now)
	if evLinked.Verdict.RecoveredSlots != 1 {
		t.Fatalf("linked recovery not counted: %+v", evLinked.Verdict)
	}
	var recoveredSlot *pipelineSlotResult
	for i := range evLinked.Verdict.Slots {
		if evLinked.Verdict.Slots[i].Slot == "20261226T0600Z" {
			recoveredSlot = &evLinked.Verdict.Slots[i]
		}
	}
	if recoveredSlot == nil || recoveredSlot.Verdict != pipelineVerdictRecovered || !recoveredSlot.Recovered || recoveredSlot.OriginalVerdict != pipelineVerdictExecutionFailed {
		t.Fatalf("linked recovery slot mismatch: %+v", recoveredSlot)
	}
	histLinked := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: to, Limit: 200}, []PipelineJobJudgment{baseline, failure, recovery}, now)
	validateHistoryDocument(t, histLinked)
	if histLinked.SlotSummary.Recovered != 1 {
		t.Fatalf("linked history recovery summary=%+v", histLinked.SlotSummary)
	}
	sawRecovered := false
	for _, event := range histLinked.Events {
		if event.Slot == "20261226T0600Z" && event.EventType == "slot_recovered" && event.Recovered && event.OriginalVerdict == pipelineVerdictExecutionFailed {
			sawRecovered = true
		}
	}
	if !sawRecovered {
		t.Fatalf("linked history missing recovered event: %+v", histLinked.Events)
	}

	// Missing original execution (no failure judgment row) is filled through
	// an explicit missing-execution fill claim without inventing a failure ID.
	missingFilled := researchTestRecord(t, "20261226T0900Z", time.Date(2026, 12, 26, 9, 0, 0, 0, time.UTC),
		time.Date(2026, 12, 26, 9, 10, 0, 0, time.UTC), "run-fill-from-missing", "success", "2026-12-26", 500, map[string]any{
			"recovery": map[string]any{
				"recovery_execution_id": "run-fill-from-missing",
				"original_slot":         "20261226T0600Z",
			},
		})
	evMissingFilled := evaluateActiveJob("research_paper_collection", def, []PipelineJobJudgment{baseline, missingFilled}, from, to, now)
	if evMissingFilled.Verdict.MissingExecutionFilledSlots != 1 || evMissingFilled.Verdict.RecoveredSlots != 0 {
		t.Fatalf("missing-execution fill slot not counted separately: %+v", evMissingFilled.Verdict)
	}
	var missingFilledSlot *pipelineSlotResult
	for i := range evMissingFilled.Verdict.Slots {
		if evMissingFilled.Verdict.Slots[i].Slot == "20261226T0600Z" {
			missingFilledSlot = &evMissingFilled.Verdict.Slots[i]
		}
	}
	if missingFilledSlot == nil || missingFilledSlot.Verdict != pipelineVerdictMissingExecutionFilled ||
		missingFilledSlot.OriginalVerdict != pipelineVerdictRecordMissing || missingFilledSlot.Recovered {
		t.Fatalf("missing-execution fill mismatch: %+v", missingFilledSlot)
	}
	missingTo := time.Date(2026, 12, 26, 23, 59, 0, 0, time.UTC)
	histMissingFilled := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: missingTo, Limit: 200}, []PipelineJobJudgment{baseline, missingFilled}, time.Date(2026, 12, 27, 0, 30, 0, 0, time.UTC))
	validateHistoryDocument(t, histMissingFilled)
	if histMissingFilled.SlotSummary.MissingRecord != 1 || histMissingFilled.SlotSummary.MissingExecutionFilled != 1 || histMissingFilled.SlotSummary.Recovered != 0 {
		t.Fatalf("missing-execution fill history summary=%+v", histMissingFilled.SlotSummary)
	}
	// A claimed failure ID with no matching failure record is unknown, not recovered or filled.
	unknownFailureID := researchTestRecord(t, "20261226T0900Z", time.Date(2026, 12, 26, 9, 0, 0, 0, time.UTC),
		time.Date(2026, 12, 26, 9, 10, 0, 0, time.UTC), "run-recovery-from-missing", "success", "2026-12-26", 500, map[string]any{
			"recovery": map[string]any{
				"recovery_execution_id":         "run-recovery-from-missing",
				"original_failure_execution_id": "run-orig-missing",
				"original_slot":                 "20261226T0600Z",
			},
		})
	evUnknownFailureID := evaluateActiveJob("research_paper_collection", def, []PipelineJobJudgment{baseline, unknownFailureID}, from, to, now)
	if evUnknownFailureID.Verdict.RecoveredSlots != 0 || evUnknownFailureID.Verdict.MissingExecutionFilledSlots != 0 || evUnknownFailureID.Verdict.Verdict != pipelineVerdictRecoveryLinkMismatch {
		t.Fatalf("unrecorded failure ID must remain unknown mismatch: %+v", evUnknownFailureID.Verdict)
	}

	// A recovery linked to a slot that was never an expected interval for the
	// job must not count as recovery.
	wrongInterval := researchTestRecord(t, "20261226T0300Z", time.Date(2026, 12, 26, 3, 0, 0, 0, time.UTC),
		time.Date(2026, 12, 26, 3, 10, 0, 0, time.UTC), "run-recovery-wrong-interval", "success", "2026-12-26", 500, map[string]any{
			"recovery": map[string]any{
				"recovery_execution_id":         "run-recovery-wrong-interval",
				"original_failure_execution_id": "run-orig-wrong-interval",
				"original_slot":                 "20261226T0300Z",
			},
		})
	evWrongInterval := evaluateActiveJob("research_paper_collection", def, []PipelineJobJudgment{baseline, wrongInterval}, from, missingTo, time.Date(2026, 12, 27, 0, 30, 0, 0, time.UTC))
	if evWrongInterval.Verdict.RecoveredSlots != 0 {
		t.Fatalf("non-expected original interval counted as recovery: %+v", evWrongInterval.Verdict)
	}
}

func TestFailureAndRecoveryFieldValidationRejectsBadLinkOrUnsafeReason(t *testing.T) {
	_, rows := loadJobJudgmentFixture(t, "known-failures-20261225-20270101.synthetic.json")
	var failedRow map[string]any
	for _, raw := range rows {
		var m map[string]any
		_ = json.Unmarshal(raw, &m)
		if m["job"] == "research_paper_collection" && m["slot"] == "20261226T0600Z" {
			failedRow = m
			break
		}
	}
	if failedRow == nil {
		t.Fatal("failed fixture row not found")
	}
	// Missing failure cause on failed outcome is rejected.
	m := jsonCloneMap(failedRow)
	delete(m, "failure")
	if raw, _ := json.Marshal(m); true {
		if _, err := ParsePipelineJobJudgmentJSON(raw); err == nil {
			t.Fatal("failed outcome without failure cause accepted")
		}
	}
	// Wrong original execution ID is rejected.
	m = jsonCloneMap(failedRow)
	m["failure"].(map[string]any)["original_execution_id"] = "other-run"
	if raw, _ := json.Marshal(m); true {
		if _, err := ParsePipelineJobJudgmentJSON(raw); err == nil {
			t.Fatal("failure with mismatched original execution ID accepted")
		}
	}
	// Secret/URL-like reason is rejected.
	m = jsonCloneMap(failedRow)
	m["failure"].(map[string]any)["reason"] = "https://secret.example/path"
	if raw, _ := json.Marshal(m); true {
		if _, err := ParsePipelineJobJudgmentJSON(raw); err == nil {
			t.Fatal("unsafe failure reason accepted")
		}
	}
	// Recovery with mismatched recovery execution ID is rejected; matching ID is accepted.
	var successRow map[string]any
	for _, raw := range rows {
		var m map[string]any
		_ = json.Unmarshal(raw, &m)
		if m["job"] == "research_paper_collection" && m["slot"] == "20261228T0600Z" {
			successRow = m
			break
		}
	}
	if successRow == nil {
		t.Fatal("success fixture row not found")
	}
	recMap := jsonCloneMap(successRow)
	recMap["slot"] = "20261227T1000Z"
	recMap["observed_at"] = "2026-12-27T10:10:00Z"
	recMap["execution"].(map[string]any)["scheduled_for"] = "2026-12-27T10:00:00Z"
	recMap["execution"].(map[string]any)["started_at"] = "2026-12-27T10:00:00Z"
	recMap["execution"].(map[string]any)["ended_at"] = "2026-12-27T10:05:00Z"
	recMap["recovery"] = map[string]any{
		"recovery_execution_id":         "different-run",
		"original_failure_execution_id": "run-orig",
		"original_slot":                 "20261226T0600Z",
	}
	if raw, _ := json.Marshal(recMap); true {
		if _, err := ParsePipelineJobJudgmentJSON(raw); err == nil {
			t.Fatal("recovery with mismatched recovery execution ID accepted")
		}
	}
	recMap["recovery"].(map[string]any)["recovery_execution_id"] = recMap["execution"].(map[string]any)["flow_run_id"]
	if raw, _ := json.Marshal(recMap); true {
		if _, err := ParsePipelineJobJudgmentJSON(raw); err != nil {
			t.Fatalf("valid explicitly linked recovery rejected: %v", err)
		}
	}
	recMap["recovery"].(map[string]any)["original_slot"] = "not-a-slot"
	if raw, _ := json.Marshal(recMap); true {
		if _, err := ParsePipelineJobJudgmentJSON(raw); err == nil {
			t.Fatal("recovery with invalid original slot accepted")
		}
	}
}

func reviewFixedTime(t *testing.T, value string) time.Time {
	t.Helper()
	parsed, err := time.Parse(time.RFC3339, value)
	if err != nil {
		t.Fatal(err)
	}
	return parsed
}

func TestRecoveryLinkRejectsConflictingOriginalIDAndLateSuccess(t *testing.T) {
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	baseline := researchTestRecord(t, "20261225T0600Z", rt("2026-12-25T06:00:00Z"), rt("2026-12-25T06:40:00Z"), "run-baseline", "success", "2026-12-25", 500, nil)
	failure := researchTestRecord(t, "20261226T0600Z", rt("2026-12-26T06:00:00Z"), rt("2026-12-26T06:40:00Z"), "run-orig", "failed", "", 0, nil)
	recoveryWithTarget := func(target string) PipelineJobJudgment {
		return researchTestRecord(t, "20261227T1000Z", rt("2026-12-27T10:00:00Z"), rt("2026-12-27T10:10:00Z"), "run-recovery", "success", "2026-12-26", 500, map[string]any{
			"recovery": map[string]any{
				"recovery_execution_id":         "run-recovery",
				"original_failure_execution_id": target,
				"original_slot":                 "20261226T0600Z",
			},
		})
	}
	now := rt("2026-12-27T12:00:00Z")
	def := pipelineScheduledJobDefinitions["research_paper_collection"]

	wrongTarget := []PipelineJobJudgment{baseline, failure, recoveryWithTarget("run-unrelated")}
	qWrong := PipelineJobHistoryQuery{Domain: "research", From: rt("2026-12-26T00:00:00Z"), To: now, Limit: 100}
	wrongHistory := EvaluatePipelineJobHistory(qWrong, wrongTarget, now)
	validateHistoryDocument(t, wrongHistory)
	wrongFreshness := evaluateActiveJob("research_paper_collection", def, wrongTarget, qWrong.From, qWrong.To, now)
	if wrongHistory.SlotSummary.Recovered != 0 || wrongFreshness.Verdict.RecoveredSlots != 0 {
		t.Fatalf("conflicting original execution ID was accepted as recovery: history=%+v freshness=%+v", wrongHistory.SlotSummary, wrongFreshness.Verdict)
	}

	late := researchTestRecord(t, "20261226T0600Z", rt("2026-12-26T06:00:00Z"), rt("2026-12-26T09:10:00Z"), "run-late", "success", "2026-12-26", 500, nil)
	stop := rt("2026-12-26T12:00:00Z")
	lateFreshness := evaluateActiveJob("research_paper_collection", def, []PipelineJobJudgment{baseline, late}, rt("2026-12-26T00:00:00Z"), stop, stop)
	if lateFreshness.Verdict.State != PipelineStateUnknown || lateFreshness.Verdict.Verdict != pipelineVerdictRecoveryLinkMissing {
		t.Fatalf("late success after missing deadline must stay unknown: %+v", lateFreshness.Verdict)
	}
	lateHistory := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: rt("2026-12-26T00:00:00Z"), To: stop, Limit: 100}, []PipelineJobJudgment{baseline, late}, stop)
	validateHistoryDocument(t, lateHistory)
	if lateHistory.SlotSummary.MissingRecord != 1 || lateHistory.SlotSummary.Unknown != 1 || lateHistory.SlotSummary.Healthy != 0 {
		t.Fatalf("late unlinked success summary mismatch: %+v", lateHistory.SlotSummary)
	}

	recoveredHistory := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: rt("2026-12-27T09:00:00Z"), To: rt("2026-12-27T11:00:00Z"), Limit: 100}, []PipelineJobJudgment{baseline, failure, recoveryWithTarget("run-orig")}, now)
	validateHistoryDocument(t, recoveredHistory)
	if recoveredHistory.SlotSummary.Recovered != 1 {
		t.Fatalf("recovery observed inside history window was dropped: %+v", recoveredHistory.SlotSummary)
	}
}

func TestEmptyHistoryReturnsSchemaValid200(t *testing.T) {
	now := time.Now().UTC()
	source := livenessTestPublicSource{doc: PublicStatusDocument{SchemaVersion: PublicStatusSchemaVersion, GeneratedAt: now, Operations: []PublicOperationStatus{}}}
	handler, err := NewPublicStatusHandler(source, []string{"https://datapan.statpan.com"})
	if err != nil {
		t.Fatal(err)
	}
	handler.WithPipelineJobJudgmentSource(&StaticPipelineJobJudgmentSource{})
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/datapan/v1/pipelines/history?domain=research&from=2026-12-27T09:00:00Z&to=2026-12-27T11:00:00Z", nil)
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("empty history status=%d body=%s", rec.Code, rec.Body.String())
	}
	if err := schemas.ValidatePipelineJobHistoryV1(rec.Body.Bytes()); err != nil {
		t.Fatalf("empty history schema: %v", err)
	}
	if !strings.Contains(rec.Body.String(), `"events":[]`) {
		t.Fatalf("empty history must serialize events as array: %s", rec.Body.String())
	}
}

func TestStalePendingActivationAndLateAssemblyBlockGate(t *testing.T) {
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	pending := parseSynthetic(t, map[string]any{
		"job": "peti_disclosure", "domain": "assembly", "flow_name": "peti_disclosure", "deployment_name": "peti_disclosure",
		"slot": "20261227T1600Z", "observed_at": "2026-12-27T16:00:00Z",
		"execution": map[string]any{"outcome": "scheduled"}, "storage": map[string]any{"status": "unknown"},
		"data":     map[string]any{"as_of": nil, "as_of_basis": nil, "row_count": nil},
		"schedule": map[string]any{"cron": "0 16 * * 0", "timezone": "UTC", "approved_state": "active", "deployment_paused": true, "schedule_active": false, "lifecycle": "registered_paused", "activated_at": nil},
		"validity": map[string]any{"freshness_valid_until": nil, "grace_seconds": nil, "next_scheduled_at": nil},
	})
	staleNow := rt("2027-01-04T21:00:00Z")
	staleDoc := EvaluatePipelineJobFreshness([]PipelineJobJudgment{pending}, nil, staleNow)
	validateStatusDocument(t, staleDoc)
	staleGate := EvaluatePipelineReleaseGate(staleDoc, []string{"assembly"})
	if staleDoc.ReceiptState != "stale" || staleGate.GatePassed {
		t.Fatalf("stale pending activation must block gate: receipt=%s gate=%+v", staleDoc.ReceiptState, staleGate)
	}
	healthyDoc := staleDoc
	healthyDoc.ReceiptState = PipelineReceiptStateFresh
	healthyDoc.Domains = []PipelineDomainStatus{{Domain: "assembly", State: PipelineStateHealthy, Severity: PipelineSeverityOK, Reason: "healthy"}}
	if gate := EvaluatePipelineReleaseGate(healthyDoc, []string{"assembly"}); !gate.GatePassed {
		t.Fatalf("fresh healthy control gate failed: %+v", gate)
	}
	staleHealthyDoc := healthyDoc
	staleHealthyDoc.ReceiptState = PipelineReceiptStateStale
	if gate := EvaluatePipelineReleaseGate(staleHealthyDoc, []string{"assembly"}); gate.GatePassed {
		t.Fatalf("stale receipt with healthy domain must still block: %+v", gate)
	}

	assemblyRecord := func(slot, observed, asof, id string) PipelineJobJudgment {
		when := rt(slot)
		obs := rt(observed)
		return parseSynthetic(t, map[string]any{
			"judgment_id": id, "job": "peti_disclosure", "domain": "assembly", "flow_name": "peti_disclosure", "deployment_name": "peti_disclosure",
			"slot": pipelineSlotKey(when), "observed_at": observed,
			"execution": map[string]any{"flow_run_id": id, "outcome": "success", "scheduled_for": slot, "started_at": slot, "ended_at": obs.Add(-time.Minute).Format(time.RFC3339)},
			"storage":   map[string]any{"status": "verified", "receipt_kind": "publish", "receipt_sha256": strings.Repeat("a", 64), "stored_at": observed, "rows": 100, "location_class": "hf_bucket"},
			"data":      map[string]any{"as_of": asof, "as_of_basis": "synthetic_unit", "row_count": 100},
			"schedule":  map[string]any{"cron": "0 16 * * 0", "timezone": "UTC", "approved_state": "active", "deployment_paused": false, "schedule_active": true, "lifecycle": "activated", "activated_at": "2026-12-23T07:21:00Z"},
			"validity":  map[string]any{"freshness_valid_until": "2027-01-10T20:00:00Z", "grace_seconds": 7200, "next_scheduled_at": when.Add(7 * 24 * time.Hour).Format(time.RFC3339)},
		})
	}
	lateNow := rt("2027-01-03T19:30:00Z")
	records := []PipelineJobJudgment{
		assemblyRecord("2026-12-27T16:00:00Z", "2026-12-27T16:10:00Z", "2026-12-27", "run-base"),
		assemblyRecord("2027-01-03T16:00:00Z", "2027-01-03T19:10:00Z", "2027-01-03", "run-late"),
	}
	lateDoc := EvaluatePipelineJobFreshness(records, nil, lateNow)
	validateStatusDocument(t, lateDoc)
	lateGate := EvaluatePipelineReleaseGate(lateDoc, []string{"assembly"})
	lateHistory := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "assembly", From: rt("2027-01-03T00:00:00Z"), To: lateNow, Limit: 100}, records, lateNow)
	validateHistoryDocument(t, lateHistory)
	if lateGate.GatePassed || lateHistory.SlotSummary.MissingRecord != 1 || lateHistory.SlotSummary.Unknown != 1 {
		t.Fatalf("late assembly success without recovery was treated as normal: gate=%+v history=%+v", lateGate, lateHistory.SlotSummary)
	}
}

func TestPrehistoryRowsDoNotCountExpectedOrHealthy(t *testing.T) {
	_, rows := loadJobJudgmentFixture(t, "known-failures-20261225-20270101.synthetic.json")
	var template map[string]any
	for _, raw := range rows {
		var row map[string]any
		_ = json.Unmarshal(raw, &row)
		if row["job"] == "research_paper_collection" && row["slot"] == "20261225T0600Z" {
			template = row
			break
		}
	}
	if template == nil {
		t.Fatal("missing fixture template")
	}
	create := func(day string) PipelineJobJudgment {
		m := jsonCloneMap(template)
		m["judgment_id"] = "synthetic-prehistory-" + day
		m["slot"] = "202612" + day + "T0600Z"
		date := "2026-12-" + day
		m["observed_at"] = date + "T06:40:00Z"
		exec := m["execution"].(map[string]any)
		exec["flow_run_id"] = "synthetic-prehistory-run-" + day
		exec["scheduled_for"] = date + "T06:00:00Z"
		exec["started_at"] = date + "T06:00:00Z"
		exec["ended_at"] = date + "T06:10:00Z"
		m["storage"].(map[string]any)["stored_at"] = date + "T06:20:00Z"
		m["data"].(map[string]any)["as_of"] = date
		m["validity"].(map[string]any)["freshness_valid_until"] = date + "T23:59:00Z"
		raw, _ := json.Marshal(m)
		rec, err := ParsePipelineJobJudgmentJSON(raw)
		if err != nil {
			t.Fatal(err)
		}
		return *rec
	}
	from := reviewFixedTime(t, "2026-12-22T00:00:00Z")
	to := reviewFixedTime(t, "2026-12-22T23:59:00Z")
	doc := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: to, Limit: 100}, []PipelineJobJudgment{create("21"), create("22")}, to)
	validateHistoryDocument(t, doc)
	if doc.SlotSummary.Expected != 0 || doc.SlotSummary.Healthy != 0 || doc.SlotSummary.Unknown != 1 {
		t.Fatalf("prehistory rows counted despite unknown schedule coverage: %+v", doc.SlotSummary)
	}
}

func TestFailureReasonSchemaAndParserRejectUnsafeValuesConsistently(t *testing.T) {
	_, rows := loadJobJudgmentFixture(t, "known-failures-20261225-20270101.synthetic.json")
	var row map[string]any
	for _, raw := range rows {
		var m map[string]any
		_ = json.Unmarshal(raw, &m)
		if m["job"] == "research_paper_collection" && m["slot"] == "20261226T0600Z" {
			row = m
			break
		}
	}
	if row == nil {
		t.Fatal("missing failed fixture row")
	}
	m := jsonCloneMap(row)
	m["execution"].(map[string]any)["outcome"] = "cancelled"
	delete(m, "failure")
	if raw, _ := json.Marshal(m); schemas.ValidateJobJudgmentV1(raw) == nil {
		t.Fatal("cancelled without failure accepted by schema")
	} else if _, err := ParsePipelineJobJudgmentJSON(raw); err == nil {
		t.Fatal("cancelled without failure accepted by parser")
	}
	m["failure"] = map[string]any{"original_execution_id": m["execution"].(map[string]any)["flow_run_id"], "classification": "runner_interrupted", "reason": "synthetic cancellation"}
	if raw, _ := json.Marshal(m); schemas.ValidateJobJudgmentV1(raw) != nil {
		t.Fatalf("safe cause rejected by schema: %v", schemas.ValidateJobJudgmentV1(raw))
	} else if _, err := ParsePipelineJobJudgmentJSON(raw); err != nil {
		t.Fatalf("safe cause rejected by parser: %v", err)
	}
	m["failure"].(map[string]any)["reason"] = "https://example.invalid/synthetic"
	raw, _ := json.Marshal(m)
	if schemas.ValidateJobJudgmentV1(raw) == nil {
		t.Fatal("URL reason accepted by schema")
	}
	if _, err := ParsePipelineJobJudgmentJSON(raw); err == nil {
		t.Fatal("URL reason accepted by parser")
	}
}

func TestRecoveryMissingFillMismatchAndScopeAreDistinct(t *testing.T) {
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	baseline := researchTestRecord(t, "20261225T0600Z", rt("2026-12-25T06:00:00Z"), rt("2026-12-25T06:40:00Z"), "run-baseline", "success", "2026-12-25", 500, nil)
	def := pipelineScheduledJobDefinitions["research_paper_collection"]
	from := rt("2026-12-26T00:00:00Z")
	to := rt("2026-12-27T12:00:00Z")
	now := rt("2026-12-27T12:30:00Z")

	assertHistoryEvent := func(t *testing.T, doc PipelineJobHistoryDocument, slot, verdict, link, storage string) {
		t.Helper()
		for _, event := range doc.Events {
			if event.Slot == slot && event.Verdict == verdict {
				if event.RecoveryLink != link || event.OriginalSlotStorage != storage || event.Recovered {
					t.Fatalf("event display mismatch: %+v", event)
				}
				return
			}
		}
		t.Fatalf("missing event slot=%s verdict=%s in %+v", slot, verdict, doc.Events)
	}

	// Regression reproduction: actual failure run-orig exists, recovery claims
	// an unrecorded failure ID with the same slot.
	failure := researchTestRecord(t, "20261226T0600Z", rt("2026-12-26T06:00:00Z"), rt("2026-12-26T06:40:00Z"), "run-orig", "failed", "", 0, nil)
	badID := researchTestRecord(t, "20261227T1000Z", rt("2026-12-27T10:00:00Z"), rt("2026-12-27T10:10:00Z"), "run-recovery", "success", "2026-12-26", 500, map[string]any{
		"recovery": map[string]any{"recovery_execution_id": "run-recovery", "original_failure_execution_id": "run-not-in-records", "original_slot": "20261226T0600Z"},
	})
	badHistory := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: to, Limit: 100}, []PipelineJobJudgment{baseline, failure, badID}, now)
	validateHistoryDocument(t, badHistory)
	if badHistory.SlotSummary.Recovered != 0 || badHistory.SlotSummary.Unknown != 1 || badHistory.SlotSummary.MissingExecutionFilled != 0 {
		t.Fatalf("mismatched recovery summary=%+v", badHistory.SlotSummary)
	}
	assertHistoryEvent(t, badHistory, "20261226T0600Z", pipelineVerdictRecoveryLinkMismatch, "mismatch", "not_applicable")
	badFresh := evaluateActiveJob("research_paper_collection", def, []PipelineJobJudgment{baseline, failure, badID}, from, to, now)
	if badFresh.Verdict.RecoveredSlots != 0 || badFresh.Verdict.Verdict != pipelineVerdictRecoveryLinkMismatch {
		t.Fatalf("mismatched recovery freshness=%+v", badFresh.Verdict)
	}

	// Claimed failure ID with no failure record at all stays unknown.
	ghostID := researchTestRecord(t, "20261226T0900Z", rt("2026-12-26T09:00:00Z"), rt("2026-12-26T09:10:00Z"), "run-ghost-fill", "success", "2026-12-26", 500, map[string]any{
		"recovery": map[string]any{"recovery_execution_id": "run-ghost-fill", "original_failure_execution_id": "run-ghost", "original_slot": "20261226T0600Z"},
	})
	ghostHistory := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: to, Limit: 100}, []PipelineJobJudgment{baseline, ghostID}, now)
	validateHistoryDocument(t, ghostHistory)
	if ghostHistory.SlotSummary.Recovered != 0 || ghostHistory.SlotSummary.MissingExecutionFilled != 0 || ghostHistory.SlotSummary.Unknown == 0 {
		t.Fatalf("ghost failure ID summary=%+v", ghostHistory.SlotSummary)
	}
	assertHistoryEvent(t, ghostHistory, "20261226T0600Z", pipelineVerdictRecoveryLinkMismatch, "mismatch", "not_applicable")

	// Slot that only has a healthy record cannot be filled or recovered by a claim.
	healthy := researchTestRecord(t, "20261226T0600Z", rt("2026-12-26T06:00:00Z"), rt("2026-12-26T06:40:00Z"), "run-healthy", "success", "2026-12-26", 500, nil)
	healthyClaim := researchTestRecord(t, "20261227T1000Z", rt("2026-12-27T10:00:00Z"), rt("2026-12-27T10:10:00Z"), "run-claim", "success", "2026-12-26", 500, map[string]any{
		"recovery": map[string]any{"recovery_execution_id": "run-claim", "original_slot": "20261226T0600Z"},
	})
	healthyHistory := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: to, Limit: 100}, []PipelineJobJudgment{baseline, healthy, healthyClaim}, now)
	validateHistoryDocument(t, healthyHistory)
	if healthyHistory.SlotSummary.Recovered != 0 || healthyHistory.SlotSummary.MissingExecutionFilled != 0 || healthyHistory.SlotSummary.Unknown != 1 {
		t.Fatalf("healthy-only slot claim summary=%+v", healthyHistory.SlotSummary)
	}
	assertHistoryEvent(t, healthyHistory, "20261226T0600Z", pipelineVerdictRecoveryLinkMismatch, "mismatch", "not_applicable")

	// Missing execution fill: expected slot, no execution record at all, and
	// original-interval storage confirmed. Separate status and count.
	fill := researchTestRecord(t, "20261226T0900Z", rt("2026-12-26T09:00:00Z"), rt("2026-12-26T09:10:00Z"), "run-fill", "success", "2026-12-26", 500, map[string]any{
		"recovery": map[string]any{"recovery_execution_id": "run-fill", "original_slot": "20261226T0600Z"},
	})
	fillTo := rt("2026-12-26T23:00:00Z")
	fillNow := rt("2026-12-26T23:00:00Z")
	fillHistory := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: fillTo, Limit: 100}, []PipelineJobJudgment{baseline, fill}, fillNow)
	validateHistoryDocument(t, fillHistory)
	if fillHistory.SlotSummary.MissingExecutionFilled != 1 || fillHistory.SlotSummary.Recovered != 0 || fillHistory.SlotSummary.MissingRecord != 1 || fillHistory.SlotSummary.Expected != 1 {
		t.Fatalf("missing-execution fill summary=%+v", fillHistory.SlotSummary)
	}
	sawFill := false
	for _, event := range fillHistory.Events {
		if event.Slot == "20261226T0600Z" && event.EventType == "slot_missing_execution_filled" && event.Verdict == pipelineVerdictMissingExecutionFilled {
			sawFill = true
			if event.Recovered || event.RecoveryLink != "confirmed" || event.OriginalSlotStorage != "confirmed" || event.ServiceReflection != "unknown" || event.OriginalVerdict != pipelineVerdictRecordMissing {
				t.Fatalf("fill event display mismatch: %+v", event)
			}
		}
	}
	if !sawFill {
		t.Fatalf("missing fill event not found: %+v", fillHistory.Events)
	}
	fillFresh := evaluateActiveJob("research_paper_collection", def, []PipelineJobJudgment{baseline, fill}, from, fillTo, fillNow)
	if fillFresh.Verdict.MissingExecutionFilledSlots != 1 || fillFresh.Verdict.RecoveredSlots != 0 || fillFresh.Verdict.Verdict != pipelineVerdictMissingExecutionFilled {
		t.Fatalf("missing fill freshness=%+v", fillFresh.Verdict)
	}

	// A success with no recovery object and a later scheduled time assigned
	// to the original slot label is not inferred as a fill: it stays unknown.
	unlinkedLater := researchTestRecord(t, "20261226T0600Z", rt("2026-12-26T09:00:00Z"), rt("2026-12-26T09:10:00Z"), "run-unlinked-later", "success", "2026-12-26", 500, nil)
	implicitHistory := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: fillTo, Limit: 100}, []PipelineJobJudgment{baseline, unlinkedLater}, fillNow)
	validateHistoryDocument(t, implicitHistory)
	if implicitHistory.SlotSummary.MissingExecutionFilled != 0 || implicitHistory.SlotSummary.Recovered != 0 || implicitHistory.SlotSummary.Unknown != 1 {
		t.Fatalf("unlinked later success must stay unknown: %+v", implicitHistory.SlotSummary)
	}
	sawUnlinked := false
	for _, event := range implicitHistory.Events {
		if event.Verdict == pipelineVerdictRecoveryLinkMissing && event.Slot == "20261226T0600Z" {
			sawUnlinked = true
			if event.Recovered || event.RecoveryLink != "missing" || event.OriginalSlotStorage != "unverified" || event.ServiceReflection != "unknown" || event.OriginalVerdict != pipelineVerdictRecordMissing {
				t.Fatalf("unlinked later event mismatch: %+v", event)
			}
		}
	}
	if !sawUnlinked {
		t.Fatalf("unlinked later unknown event missing: %+v", implicitHistory.Events)
	}
	implicitFresh := evaluateActiveJob("research_paper_collection", def, []PipelineJobJudgment{baseline, unlinkedLater}, from, fillTo, fillNow)
	if implicitFresh.Verdict.MissingExecutionFilledSlots != 0 || implicitFresh.Verdict.RecoveredSlots != 0 || implicitFresh.Verdict.Verdict != pipelineVerdictRecoveryLinkMissing {
		t.Fatalf("unlinked later freshness=%+v", implicitFresh.Verdict)
	}
	// A late completion scheduled for the original run time stays unknown.
	lateOriginal := researchTestRecord(t, "20261226T0600Z", rt("2026-12-26T06:00:00Z"), rt("2026-12-26T09:10:00Z"), "run-late-original", "success", "2026-12-26", 500, nil)
	lateHistory := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: fillTo, Limit: 100}, []PipelineJobJudgment{baseline, lateOriginal}, fillNow)
	validateHistoryDocument(t, lateHistory)
	if lateHistory.SlotSummary.MissingExecutionFilled != 0 || lateHistory.SlotSummary.Unknown != 1 {
		t.Fatalf("late original execution must stay unknown: %+v", lateHistory.SlotSummary)
	}

	// Outside loaded coverage: absence of a failure row cannot be read as "no execution".
	outsideFrom := rt("2027-01-05T09:00:00Z")
	outsideTo := rt("2027-01-05T11:00:00Z")
	outsideNow := rt("2027-01-05T12:00:00Z")
	outsideFill := researchTestRecord(t, "20270105T1000Z", rt("2027-01-05T10:00:00Z"), rt("2027-01-05T10:10:00Z"), "run-outside-fill", "success", "2026-12-26", 500, map[string]any{
		"recovery": map[string]any{"recovery_execution_id": "run-outside-fill", "original_slot": "20261226T0600Z"},
	})
	outsideHistory := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: outsideFrom, To: outsideTo, Limit: 100}, []PipelineJobJudgment{outsideFill}, outsideNow)
	validateHistoryDocument(t, outsideHistory)
	if outsideHistory.SlotSummary.Recovered != 0 || outsideHistory.SlotSummary.MissingExecutionFilled != 0 || outsideHistory.SlotSummary.Unknown != 1 {
		t.Fatalf("outside coverage fill summary=%+v", outsideHistory.SlotSummary)
	}
	assertHistoryEvent(t, outsideHistory, "20261226T0600Z", pipelineVerdictRecoveryScopeUnknown, "scope_unknown", "not_applicable")
	outsideFailure := researchTestRecord(t, "20270105T1000Z", rt("2027-01-05T10:00:00Z"), rt("2027-01-05T10:10:00Z"), "run-outside-recovery", "success", "2026-12-26", 500, map[string]any{
		"recovery": map[string]any{"recovery_execution_id": "run-outside-recovery", "original_failure_execution_id": "run-old-failure", "original_slot": "20261226T0600Z"},
	})
	outsideFailureHistory := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: outsideFrom, To: outsideTo, Limit: 100}, []PipelineJobJudgment{outsideFailure}, outsideNow)
	validateHistoryDocument(t, outsideFailureHistory)
	if outsideFailureHistory.SlotSummary.Recovered != 0 || outsideFailureHistory.SlotSummary.MissingExecutionFilled != 0 || outsideFailureHistory.SlotSummary.Unknown != 1 {
		t.Fatalf("outside coverage recovery summary=%+v", outsideFailureHistory.SlotSummary)
	}
	assertHistoryEvent(t, outsideFailureHistory, "20261226T0600Z", pipelineVerdictRecoveryScopeUnknown, "scope_unknown", "not_applicable")
}

func TestWeatherRecoveryRequiresStoredOriginalCycleAndReceiptEvidence(t *testing.T) {
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	baseWeather := func(slot, scheduledFor, observedAt, runID, outcome, asOf string, rows int64, refs []string, extra map[string]any) PipelineJobJudgment {
		overrides := map[string]any{
			"judgment_id": "synthetic-weather-" + runID,
			"job":         "weather_ecmwf_forecast_collection", "flow_name": "datapan-job-weather_ecmwf_forecast_collection",
			"deployment_name": "weather_ecmwf_forecast_collection", "domain": "weather",
			"slot": slot, "observed_at": observedAt,
			"execution": map[string]any{
				"flow_run_id": runID, "state_name": "Completed", "state_type": "COMPLETED", "outcome": outcome,
				"scheduled_for": scheduledFor, "started_at": scheduledFor,
				"ended_at": rt(scheduledFor).Add(5 * time.Minute).Format(time.RFC3339), "auto_scheduled": outcome == "success",
			},
			"storage": map[string]any{
				"status": "verified", "receipt_kind": "publish", "receipt_sha256": strings.Repeat("e", 64),
				"stored_at": rt(observedAt).Add(-time.Minute).Format(time.RFC3339), "rows": rows, "location_class": "hf_bucket",
				"expected_outputs": int64(3), "complete_outputs": int64(3), "zero_row_outputs": int64(0),
			},
			"data": map[string]any{"as_of": asOf, "as_of_basis": "synthetic_unit", "row_count": rows, "reference_times": refs},
			"schedule": map[string]any{
				"cron": "30 2,8,14,20 * * *", "timezone": "UTC", "approved_state": "active",
				"deployment_paused": false, "schedule_active": true, "lifecycle": "activated", "activated_at": "2026-12-23T07:21:00Z",
			},
			"validity": map[string]any{
				"freshness_valid_until": rt(observedAt).Add(36 * time.Hour).Format(time.RFC3339),
				"grace_seconds":         int64(7200), "next_scheduled_at": rt(scheduledFor).Add(24 * time.Hour).Format(time.RFC3339),
			},
		}
		if outcome == "failed" {
			overrides["storage"] = map[string]any{"status": "missing", "receipt_kind": "publish", "receipt_sha256": nil, "stored_at": nil, "rows": nil, "location_class": "hf_bucket"}
			overrides["data"] = map[string]any{"as_of": nil, "as_of_basis": "synthetic_unit", "row_count": nil}
			overrides["failure"] = map[string]any{"original_execution_id": runID, "classification": "storage_mismatch", "reason": "staged dataset rights mismatch"}
		}
		for k, v := range extra {
			overrides[k] = v
		}
		return parseSynthetic(t, overrides)
	}
	baseline := baseWeather("20261227T1800Z", "2026-12-28T02:30:00Z", "2026-12-28T03:10:00Z", "run-prev", "success", "2026-12-27", 900,
		[]string{"2026-12-27T18:00:00Z", "2026-12-28T00:00:00Z", "2026-12-28T06:00:00Z", "2026-12-28T12:00:00Z"}, nil)
	failure := baseWeather("20261228T0000Z", "2026-12-28T08:30:00Z", "2026-12-28T09:00:00Z", "run-orig", "failed", "", 0,
		nil, map[string]any{"observed_at": "2026-12-28T09:00:00Z"})
	// 12/28 recovery tagged to the 00Z original slot (scheduled 3h39m later)
	// but the stored payload run_id cycle is 06Z, not the original 00Z.
	wrongStored := baseWeather("20261228T0000Z", "2026-12-28T12:09:00Z", "2026-12-28T12:20:00Z", "run-recovery-wrong", "success", "2026-12-28", 910,
		[]string{"2026-12-28T06:00:00Z", "2026-12-28T12:00:00Z", "2026-12-28T18:00:00Z"}, map[string]any{
			"recovery": map[string]any{
				"recovery_execution_id": "run-recovery-wrong", "original_failure_execution_id": "run-orig",
				"original_slot": "20261228T0000Z", "stored_original_slot": "20261228T0600Z",
			},
		})
	from := rt("2026-12-28T04:00:00Z")
	to := rt("2026-12-28T13:00:00Z")
	now := rt("2026-12-28T13:00:00Z")
	records := []PipelineJobJudgment{baseline, failure, wrongStored}
	def := pipelineScheduledJobDefinitions["weather_ecmwf_forecast_collection"]
	ev := evaluateActiveJob("weather_ecmwf_forecast_collection", def, records, from, to, now)
	if ev.Verdict.RecoveredSlots != 0 || ev.Verdict.MissingExecutionFilledSlots != 0 {
		t.Fatalf("wrong stored original cycle was accepted as recovery: %+v", ev.Verdict)
	}
	var slot *pipelineSlotResult
	for i := range ev.Verdict.Slots {
		if ev.Verdict.Slots[i].Slot == "20261228T0000Z" {
			slot = &ev.Verdict.Slots[i]
		}
	}
	if slot == nil || slot.Verdict != pipelineVerdictRecoveryStorageUnverified || slot.State != PipelineStateUnknown || slot.OriginalVerdict != pipelineVerdictExecutionFailed {
		t.Fatalf("12/28 wrong stored cycle slot mismatch: %+v", slot)
	}
	hist := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "weather", From: from, To: to, Limit: 100}, records, now)
	validateHistoryDocument(t, hist)
	if hist.SlotSummary.Recovered != 0 || hist.SlotSummary.MissingExecutionFilled != 0 {
		t.Fatalf("12/28 wrong stored cycle history summary=%+v", hist.SlotSummary)
	}
	sawStorageUnverified := false
	for _, event := range hist.Events {
		if event.Slot == "20261228T0000Z" && event.Verdict == pipelineVerdictRecoveryStorageUnverified {
			sawStorageUnverified = true
			if event.RecoveryLink != "confirmed" || event.OriginalSlotStorage != "unverified" || event.ServiceReflection != "unknown" || event.OriginalVerdict != pipelineVerdictExecutionFailed {
				t.Fatalf("12/28 storage unverified event mismatch: %+v", event)
			}
		}
	}
	if !sawStorageUnverified {
		t.Fatalf("12/28 storage unverified event missing: %+v", hist.Events)
	}

	// A receiptless stored timestamp, including a copy of the original failure
	// end time, is not storage confirmation.
	copiedStoredAt := baseWeather("20261228T0000Z", "2026-12-28T12:09:00Z", "2026-12-28T12:20:00Z", "run-recovery-copied", "success", "2026-12-28", 910,
		[]string{"2026-12-28T00:00:00Z", "2026-12-28T06:00:00Z", "2026-12-28T12:00:00Z", "2026-12-28T18:00:00Z"}, map[string]any{
			"recovery": map[string]any{
				"recovery_execution_id": "run-recovery-copied", "original_failure_execution_id": "run-orig",
				"original_slot": "20261228T0000Z", "stored_original_slot": "20261228T0000Z",
			},
		})
	failureEndTime := rt("2026-12-28T08:35:00Z")
	copiedStoredAt.Storage.StoredAt = &failureEndTime
	copiedStoredAt.Storage.ReceiptKind = ""
	evCopied := evaluateActiveJob("weather_ecmwf_forecast_collection", def, []PipelineJobJudgment{baseline, failure, copiedStoredAt}, from, to, now)
	if evCopied.Verdict.RecoveredSlots != 0 || evCopied.Verdict.Verdict != pipelineVerdictRecoveryStorageUnverified {
		t.Fatalf("receiptless copied original-failure stored_at was accepted as recovery: %+v", evCopied.Verdict)
	}

	// Valid original-cycle storage confirmed and recovery observed later is
	// matched by original slot, not by its later scheduled_for. Reusing a
	// stored artifact stores it before the recovery run ends, which is normal.
	validRecovery := baseWeather("20261228T0000Z", "2026-12-28T12:09:00Z", "2026-12-28T12:20:00Z", "run-recovery-valid", "success", "2026-12-28", 910,
		[]string{"2026-12-28T00:00:00Z", "2026-12-28T06:00:00Z", "2026-12-28T12:00:00Z", "2026-12-28T18:00:00Z"}, map[string]any{
			"recovery": map[string]any{
				"recovery_execution_id": "run-recovery-valid", "original_failure_execution_id": "run-orig",
				"original_slot": "20261228T0000Z", "stored_original_slot": "20261228T0000Z",
			},
		})
	validStoredAt := rt("2026-12-28T12:00:00Z")
	validRecovery.Storage.StoredAt = &validStoredAt
	validHist := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "weather", From: from, To: to, Limit: 100}, []PipelineJobJudgment{baseline, failure, validRecovery}, now)
	validateHistoryDocument(t, validHist)
	if validHist.SlotSummary.Recovered != 1 || validHist.SlotSummary.MissingExecutionFilled != 0 {
		t.Fatalf("valid recovery summary=%+v", validHist.SlotSummary)
	}
	sawRecovered := false
	for _, event := range validHist.Events {
		if event.EventType == "slot_recovered" && event.Slot == "20261228T0000Z" && event.ObservedAt == "2026-12-28T12:20:00Z" {
			sawRecovered = true
			if !event.Recovered || event.RecoveryLink != "confirmed" || event.OriginalSlotStorage != "confirmed" || event.ServiceReflection != "unknown" || event.OriginalVerdict != pipelineVerdictExecutionFailed {
				t.Fatalf("valid recovery event mismatch: %+v", event)
			}
		}
	}
	if !sawRecovered {
		t.Fatalf("valid recovery event missing: %+v", validHist.Events)
	}
}

func TestScheduledOnlyRecoveryDeadlineWindowAndStaleDomainRegression(t *testing.T) {
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	baseline := researchTestRecord(t, "20261225T0600Z", rt("2026-12-25T06:00:00Z"), rt("2026-12-25T06:40:00Z"), "review-base", "success", "2026-12-25", 500, nil)

	// A scheduled execution (not an actual failure) cannot be the original failure for recovery.
	scheduled := researchTestRecord(t, "20261226T0600Z", rt("2026-12-26T06:00:00Z"), rt("2026-12-26T06:40:00Z"), "review-scheduled", "success", "2026-12-26", 500, map[string]any{
		"execution": map[string]any{"flow_run_id": "review-scheduled", "outcome": "scheduled", "scheduled_for": "2026-12-26T06:00:00Z"},
		"storage":   map[string]any{"status": "unknown"},
		"data":      map[string]any{"as_of": nil, "as_of_basis": nil, "row_count": nil},
	})
	recovery := researchTestRecord(t, "20261226T0900Z", rt("2026-12-26T09:00:00Z"), rt("2026-12-26T09:10:00Z"), "review-recovery", "success", "2026-12-26", 500, map[string]any{
		"recovery": map[string]any{"recovery_execution_id": "review-recovery", "original_failure_execution_id": "review-scheduled", "original_slot": "20261226T0600Z"},
	})
	from, to := rt("2026-12-26T00:00:00Z"), rt("2026-12-26T23:00:00Z")
	h := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: to, Limit: 100}, []PipelineJobJudgment{baseline, scheduled, recovery}, to)
	validateHistoryDocument(t, h)
	ev := evaluateActiveJob("research_paper_collection", pipelineScheduledJobDefinitions["research_paper_collection"], []PipelineJobJudgment{baseline, scheduled, recovery}, from, to, to)
	if h.SlotSummary.Recovered != 0 || ev.Verdict.RecoveredSlots != 0 || h.SlotSummary.MissingExecutionFilled != 0 {
		t.Fatalf("scheduled-only record was counted as failure recovery: history=%+v freshness=%+v", h.SlotSummary, ev.Verdict)
	}

	// A missing slot whose two-hour deadline falls inside the requested window is reported.
	deadlineFrom, deadlineTo := rt("2026-12-26T07:00:00Z"), rt("2026-12-26T09:00:00Z")
	deadlineHistory := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: deadlineFrom, To: deadlineTo, Limit: 100}, []PipelineJobJudgment{baseline}, deadlineTo)
	validateHistoryDocument(t, deadlineHistory)
	if deadlineHistory.SlotSummary.MissingRecord != 1 || deadlineHistory.SlotSummary.Expected != 1 {
		t.Fatalf("missing deadline inside query window omitted: %+v events=%+v", deadlineHistory.SlotSummary, deadlineHistory.Events)
	}
	sawDeadlineEvent := false
	for _, event := range deadlineHistory.Events {
		if event.EventType == "slot_missing_record" && event.Slot == "20261226T0600Z" && event.ObservedAt == "2026-12-26T08:00:00Z" {
			sawDeadlineEvent = true
		}
	}
	if !sawDeadlineEvent {
		t.Fatalf("missing deadline event at 08:00 not emitted: %+v", deadlineHistory.Events)
	}

	// Stale pending activation in one domain cannot be cleared by a fresh record in another domain.
	pending := parseSynthetic(t, map[string]any{
		"job": "peti_disclosure", "domain": "assembly", "flow_name": "peti_disclosure", "deployment_name": "peti_disclosure",
		"slot": "20261227T1600Z", "observed_at": "2026-12-27T16:00:00Z",
		"execution": map[string]any{"outcome": "scheduled"}, "storage": map[string]any{"status": "unknown"},
		"data":     map[string]any{"as_of": nil, "as_of_basis": nil, "row_count": nil},
		"schedule": map[string]any{"cron": "0 16 * * 0", "timezone": "UTC", "approved_state": "active", "deployment_paused": true, "schedule_active": false, "lifecycle": "registered_paused", "activated_at": nil},
		"validity": map[string]any{"freshness_valid_until": nil, "grace_seconds": nil, "next_scheduled_at": nil},
	})
	fresh := researchTestRecord(t, "20270104T0623Z", rt("2027-01-04T06:23:00Z"), rt("2027-01-04T06:40:00Z"), "review-fresh-research", "success", "2027-01-04", 500, nil)
	now := rt("2027-01-04T21:00:00Z")
	doc := EvaluatePipelineJobFreshness([]PipelineJobJudgment{pending, fresh}, nil, now)
	validateStatusDocument(t, doc)
	gate := EvaluatePipelineReleaseGate(doc, []string{"assembly"})
	if gate.GatePassed {
		t.Fatalf("stale pending assembly cleared gate with unrelated fresh record: receipt=%s gate=%+v", doc.ReceiptState, gate)
	}
	for _, domain := range doc.Domains {
		if domain.Domain == "assembly" && domain.State != PipelineStateUnknown {
			t.Fatalf("stale pending assembly must be unknown: %+v", domain)
		}
	}
}

func TestPrewindowFailureBeforeUnlinkedSuccessIsPreserved(t *testing.T) {
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	baseline := researchTestRecord(t, "20261225T0600Z", rt("2026-12-25T06:00:00Z"), rt("2026-12-25T06:40:00Z"), "prewindow-base", "success", "2026-12-25", 500, nil)
	scheduled := researchTestRecord(t, "20261226T0600Z", rt("2026-12-26T06:00:00Z"), rt("2026-12-26T06:00:00Z"), "prewindow-original", "success", "2026-12-26", 500, map[string]any{
		"judgment_id": "prewindow-scheduled",
		"execution":   map[string]any{"flow_run_id": "prewindow-original", "outcome": "scheduled", "scheduled_for": "2026-12-26T06:00:00Z"},
		"storage":     map[string]any{"status": "unknown"},
		"data":        map[string]any{"as_of": nil, "as_of_basis": nil, "row_count": nil},
	})
	failure := researchTestRecord(t, "20261226T0600Z", rt("2026-12-26T06:00:00Z"), rt("2026-12-26T06:40:00Z"), "prewindow-original", "failed", "", 0, nil)
	success := researchTestRecord(t, "20261226T0600Z", rt("2026-12-26T06:00:00Z"), rt("2026-12-26T07:30:00Z"), "prewindow-retry", "success", "2026-12-26", 500, nil)
	from, to := rt("2026-12-26T07:00:00Z"), rt("2026-12-26T07:45:00Z")
	h := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: to, Limit: 100}, []PipelineJobJudgment{baseline, scheduled, failure, success}, to)
	validateHistoryDocument(t, h)
	if h.SlotSummary.Unknown != 1 || h.SlotSummary.Healthy != 0 {
		t.Fatalf("unlinked success after pre-window failure must be unknown: %+v", h.SlotSummary)
	}
	for _, event := range h.Events {
		if event.Verdict == pipelineVerdictRecoveryLinkMissing && event.OriginalVerdict == pipelineVerdictExecutionFailed && event.RecoveryLink == "missing" {
			return
		}
	}
	t.Fatalf("missing unknown event preserving original failure: %+v", h.Events)
}

func TestScheduledObservationThenHealthySuccessIsHealthy(t *testing.T) {
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	baseline := researchTestRecord(t, "20261225T0600Z", rt("2026-12-25T06:00:00Z"), rt("2026-12-25T06:40:00Z"), "scheduled-base", "success", "2026-12-25", 500, nil)
	scheduled := researchTestRecord(t, "20261226T0600Z", rt("2026-12-26T06:00:00Z"), rt("2026-12-26T06:00:00Z"), "scheduled-run", "success", "2026-12-26", 500, map[string]any{
		"judgment_id": "scheduled-observation",
		"execution":   map[string]any{"flow_run_id": "scheduled-run", "outcome": "scheduled", "scheduled_for": "2026-12-26T06:00:00Z"},
		"storage":     map[string]any{"status": "unknown"},
		"data":        map[string]any{"as_of": nil, "as_of_basis": nil, "row_count": nil},
	})
	success := researchTestRecord(t, "20261226T0600Z", rt("2026-12-26T06:00:00Z"), rt("2026-12-26T06:40:00Z"), "scheduled-run", "success", "2026-12-26", 500, nil)
	from, to := rt("2026-12-26T00:00:00Z"), rt("2026-12-26T23:00:00Z")
	records := []PipelineJobJudgment{baseline, scheduled, success}
	h := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: to, Limit: 100}, records, to)
	validateHistoryDocument(t, h)
	freshness := evaluateActiveJob("research_paper_collection", pipelineScheduledJobDefinitions["research_paper_collection"], records, from, to, to)
	if h.SlotSummary.Healthy != 1 || freshness.Verdict.Verdict != pipelineVerdictHealthy || freshness.Verdict.HealthySlots != 1 {
		t.Fatalf("scheduled-to-success transition disagreed: history=%+v freshness=%+v", h.SlotSummary, freshness.Verdict)
	}
}

func TestRepeatedFillObservationAndScheduledSuccessEvent(t *testing.T) {
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	base := researchTestRecord(t, "20261225T0600Z", rt("2026-12-25T06:00:00Z"), rt("2026-12-25T06:40:00Z"), "repeat-base", "success", "2026-12-25", 500, nil)

	// A healthy transition after a scheduled observation appears in history events.
	scheduled := researchTestRecord(t, "20261226T0600Z", rt("2026-12-26T06:00:00Z"), rt("2026-12-26T06:00:00Z"), "scheduled-run", "success", "2026-12-26", 500, map[string]any{
		"judgment_id": "scheduled-event",
		"execution":   map[string]any{"flow_run_id": "scheduled-run", "outcome": "scheduled", "scheduled_for": "2026-12-26T06:00:00Z"},
		"storage":     map[string]any{"status": "unknown"},
		"data":        map[string]any{"as_of": nil, "as_of_basis": nil, "row_count": nil},
	})
	success := researchTestRecord(t, "20261226T0600Z", rt("2026-12-26T06:00:00Z"), rt("2026-12-26T06:40:00Z"), "scheduled-run", "success", "2026-12-26", 500, nil)
	from, to := rt("2026-12-26T00:00:00Z"), rt("2026-12-26T23:00:00Z")
	h := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: to, Limit: 100}, []PipelineJobJudgment{base, scheduled, success}, to)
	validateHistoryDocument(t, h)
	sawHealthy := false
	for _, event := range h.Events {
		if event.EventType == "slot_healthy" && event.Verdict == pipelineVerdictHealthy && event.ObservedAt == "2026-12-26T06:40:00Z" {
			sawHealthy = true
		}
	}
	if !sawHealthy {
		t.Fatalf("healthy transition event missing: %+v", h.Events)
	}

	// Append-only repeat of the same fill execution keeps the proven fill.
	fill := researchTestRecord(t, "20261226T0900Z", rt("2026-12-26T09:00:00Z"), rt("2026-12-26T09:10:00Z"), "fill-run", "success", "2026-12-26", 500, map[string]any{
		"recovery": map[string]any{"recovery_execution_id": "fill-run", "original_slot": "20261226T0600Z", "stored_original_slot": "20261226T0600Z"},
	})
	repeat := fill
	repeat.JudgmentID = "repeat-fill-observation"
	repeat.ObservedAt = rt("2026-12-26T09:20:00Z")
	records := []PipelineJobJudgment{base, fill, repeat}
	repeatHistory := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: to, Limit: 100}, records, to)
	validateHistoryDocument(t, repeatHistory)
	freshness := evaluateActiveJob("research_paper_collection", pipelineScheduledJobDefinitions["research_paper_collection"], records, from, to, to)
	if repeatHistory.SlotSummary.MissingExecutionFilled != 1 || repeatHistory.SlotSummary.Unknown != 0 ||
		freshness.Verdict.Verdict != pipelineVerdictMissingExecutionFilled || freshness.Verdict.MissingExecutionFilledSlots != 1 {
		t.Fatalf("repeated fill observation was not preserved: history=%+v freshness=%+v", repeatHistory.SlotSummary, freshness.Verdict)
	}
}

func TestUnlinkedMismatchedSuccessIsUnknownAndObservationOrderIndependent(t *testing.T) {
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	base := researchTestRecord(t, "20261225T0600Z", rt("2026-12-25T06:00:00Z"), rt("2026-12-25T06:40:00Z"), "implicit-base", "success", "2026-12-25", 500, nil)
	from, to := rt("2026-12-26T00:00:00Z"), rt("2026-12-26T23:00:00Z")
	for _, timing := range []struct {
		name     string
		runAt    string
		observed string
		repeatAt string
	}{
		{"after_grace", "2026-12-26T09:00:00Z", "2026-12-26T09:10:00Z", "2026-12-26T09:20:00Z"},
		{"before_grace", "2026-12-26T07:00:00Z", "2026-12-26T07:10:00Z", "2026-12-26T07:20:00Z"},
	} {
		unlinked := researchTestRecord(t, "20261226T0600Z", rt(timing.runAt), rt(timing.observed), "unlinked-run", "success", "2026-12-26", 500, nil)
		repeat := researchTestRecord(t, "20261226T0600Z", rt(timing.runAt), rt(timing.repeatAt), "unlinked-run", "success", "2026-12-26", 500, map[string]any{"judgment_id": "unlinked-repeat-" + timing.name})
		baselineDoc := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: to, Limit: 100}, []PipelineJobJudgment{base, unlinked}, to)
		repeatDoc := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: to, Limit: 100}, []PipelineJobJudgment{repeat, base, unlinked}, to)
		validateHistoryDocument(t, baselineDoc)
		validateHistoryDocument(t, repeatDoc)
		for _, doc := range []PipelineJobHistoryDocument{baselineDoc, repeatDoc} {
			if doc.SlotSummary.MissingExecutionFilled != 0 || doc.SlotSummary.Recovered != 0 || doc.SlotSummary.Unknown != 1 {
				t.Fatalf("%s unlinked later success must stay unknown: %+v", timing.name, doc.SlotSummary)
			}
		}
		for _, records := range [][]PipelineJobJudgment{{base, unlinked}, {repeat, base, unlinked}} {
			f := evaluateActiveJob("research_paper_collection", pipelineScheduledJobDefinitions["research_paper_collection"], records, from, to, to)
			if f.Verdict.MissingExecutionFilledSlots != 0 || f.Verdict.Verdict != pipelineVerdictRecoveryLinkMissing {
				t.Fatalf("%s unlinked later success freshness not unknown: %+v", timing.name, f.Verdict)
			}
		}
	}
}

func TestUnlinkedLaterSuccessIsUnknownAndFutureObservationExcluded(t *testing.T) {
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	ts := func(v string) time.Time { return rt("2026-12-26T" + v + ":00Z") }
	base := researchTestRecord(t, "20261225T0600Z", rt("2026-12-25T06:00:00Z"), rt("2026-12-25T06:30:00Z"), "fill-edge-base", "success", "2026-12-25", 321, nil)
	def := pipelineScheduledJobDefinitions["research_paper_collection"]
	record := func(run, observed, id, outcome string, extra map[string]any) PipelineJobJudgment {
		return researchTestRecord(t, "20261226T0600Z", ts(run), ts(observed), id, outcome, "2026-12-26", 321, extra)
	}
	scheduled := func(run, observed, id string) PipelineJobJudgment {
		return record(run, observed, id, "success", map[string]any{
			"judgment_id": "scheduled-fill-" + id,
			"execution":   map[string]any{"flow_run_id": id, "outcome": "scheduled", "scheduled_for": ts(run).Format(time.RFC3339)},
			"storage":     map[string]any{"status": "unknown"},
			"data":        map[string]any{"as_of": nil, "row_count": nil, "as_of_basis": nil},
		})
	}
	from, to := ts("00:00"), ts("23:00")

	// A run scheduled before the expected 06:00 slot is not a later fill.
	early := record("05:00", "05:15", "early-run", "success", nil)
	earlyHistory := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: to, Limit: 200}, []PipelineJobJudgment{base, early}, to)
	validateHistoryDocument(t, earlyHistory)
	earlyFreshness := evaluateActiveJob("research_paper_collection", def, []PipelineJobJudgment{base, early}, from, to, to)
	if earlyHistory.SlotSummary.MissingExecutionFilled != 0 || earlyFreshness.Verdict.MissingExecutionFilledSlots != 0 {
		t.Fatalf("run before expected slot counted as later fill: history=%+v freshness=%+v", earlyHistory.SlotSummary, earlyFreshness.Verdict)
	}

	// Observations after now are excluded from history summary and events.
	now := ts("06:30")
	future := record("06:00", "06:34", "future-run", "success", nil)
	futureHistory := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: ts("06:35"), Limit: 200}, []PipelineJobJudgment{base, future}, now)
	validateHistoryDocument(t, futureHistory)
	if futureHistory.SlotSummary.Healthy != 0 || len(futureHistory.Events) != 0 {
		t.Fatalf("future observation counted in history: summary=%+v events=%+v", futureHistory.SlotSummary, futureHistory.Events)
	}

	// A scheduled observation followed by completion of the same later
	// execution, without a recovery object, is also not an inferred fill.
	records := []PipelineJobJudgment{base, scheduled("09:00", "09:00", "later-fill"), record("09:00", "09:15", "later-fill", "success", nil)}
	h := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: to, Limit: 200}, records, to)
	validateHistoryDocument(t, h)
	freshness := evaluateActiveJob("research_paper_collection", def, records, from, to, to)
	if h.SlotSummary.MissingExecutionFilled != 0 || freshness.Verdict.MissingExecutionFilledSlots != 0 || freshness.Verdict.Verdict != pipelineVerdictRecoveryLinkMissing {
		t.Fatalf("unlinked later success must stay unknown: history=%+v freshness=%+v", h.SlotSummary, freshness.Verdict)
	}
}

func TestGeneratedExecutionNormalizationAndOutputConsistency(t *testing.T) {
	rt := func(v string) time.Time {
		parsed, err := time.Parse(time.RFC3339, v)
		if err != nil {
			t.Fatal(err)
		}
		return parsed.UTC()
	}
	now := rt("2027-01-06T12:00:00Z")
	from := now.Add(-pipelineJobStatusLookback)
	weatherRecords := make([]PipelineJobJudgment, 0)
	for cycle := now.Add(-pipelineJobStatusLookback - 72*time.Hour).Truncate(6 * time.Hour); !cycle.After(now); cycle = cycle.Add(6 * time.Hour) {
		target := cycle.UTC()
		scheduled := target.Add(8*time.Hour + 30*time.Minute)
		observed := scheduled.Add(20 * time.Minute)
		if observed.After(now) {
			continue
		}
		runID := "generated-weather-" + target.Format("20060102T1504Z")
		record := parseSynthetic(t, map[string]any{
			"judgment_id":     "generated-weather-" + target.Format("20060102T1504Z"),
			"job":             "weather_ecmwf_forecast_collection",
			"flow_name":       "datapan-job-weather_ecmwf_forecast_collection",
			"deployment_name": "weather_ecmwf_forecast_collection", "domain": "weather",
			"slot": target.Format("20060102T1504Z"), "observed_at": observed.Format(time.RFC3339),
			"execution": map[string]any{
				"flow_run_id": runID, "state_name": "Completed", "state_type": "COMPLETED", "outcome": "success",
				"scheduled_for": scheduled.Format(time.RFC3339), "started_at": scheduled.Format(time.RFC3339),
				"ended_at": scheduled.Add(5 * time.Minute).Format(time.RFC3339), "auto_scheduled": true,
			},
			"storage": map[string]any{
				"status": "verified", "receipt_kind": "publish", "receipt_sha256": strings.Repeat("f", 64),
				"stored_at": observed.Add(-time.Minute).Format(time.RFC3339), "rows": int64(900), "location_class": "hf_bucket",
				"expected_outputs": int64(3), "complete_outputs": int64(3), "zero_row_outputs": int64(0),
			},
			"data": map[string]any{"as_of": scheduled.Format("2006-01-02"), "as_of_basis": "synthetic_unit", "row_count": int64(900), "reference_times": []string{target.Format(time.RFC3339)}},
			"schedule": map[string]any{
				"cron": "30 2,8,14,20 * * *", "timezone": "UTC", "approved_state": "active",
				"deployment_paused": false, "schedule_active": true, "lifecycle": "activated", "activated_at": "2026-12-23T07:21:00Z",
			},
			"validity": map[string]any{
				"freshness_valid_until": observed.Add(36 * time.Hour).Format(time.RFC3339),
				"grace_seconds":         int64(7200), "next_scheduled_at": scheduled.Add(6 * time.Hour).Format(time.RFC3339),
			},
		})
		weatherRecords = append(weatherRecords, record)
	}
	if len(weatherRecords) < 28 {
		t.Fatalf("generated weather records too few: %d", len(weatherRecords))
	}
	cloneRecord := func(base PipelineJobJudgment, id string, observed time.Time) PipelineJobJudgment {
		copyRecord := base
		copyRecord.JudgmentID = id
		copyRecord.ObservedAt = observed
		return copyRecord
	}
	statusOf := func(records []PipelineJobJudgment) PipelineFreshnessStatusDocument {
		doc := EvaluatePipelineJobFreshness(records, nil, now)
		validateStatusDocument(t, doc)
		return doc
	}
	historyOf := func(records []PipelineJobJudgment) PipelineJobHistoryDocument {
		doc := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "weather", From: from, To: now, Limit: 2000}, records, now)
		validateHistoryDocument(t, doc)
		return doc
	}
	baseStatus := statusOf(weatherRecords)
	baseGate := EvaluatePipelineReleaseGate(baseStatus, []string{"weather"})
	baseHistory := historyOf(weatherRecords)
	if baseStatus.ReceiptState != PipelineReceiptStateFresh || !baseGate.GatePassed {
		t.Fatalf("generated healthy baseline must be fresh and pass weather gate: status=%+v gate=%+v", baseStatus, baseGate)
	}
	if baseHistory.SlotSummary.Expected == 0 || baseHistory.SlotSummary.Healthy != baseHistory.SlotSummary.Expected {
		t.Fatalf("generated healthy history must count all slots healthy: %+v", baseHistory.SlotSummary)
	}

	duplicatesSameTime := append([]PipelineJobJudgment(nil), weatherRecords...)
	for _, rec := range weatherRecords[len(weatherRecords)-6:] {
		duplicatesSameTime = append(duplicatesSameTime, cloneRecord(rec, rec.JudgmentID+"-dup-same", rec.ObservedAt))
	}
	duplicatesLater := append([]PipelineJobJudgment(nil), weatherRecords...)
	for _, rec := range weatherRecords[len(weatherRecords)-6:] {
		duplicatesLater = append(duplicatesLater, cloneRecord(rec, rec.JudgmentID+"-dup-later", rec.ObservedAt.Add(time.Minute)))
	}
	futureRecords := append([]PipelineJobJudgment(nil), weatherRecords...)
	future := cloneRecord(weatherRecords[len(weatherRecords)-1], "generated-future", now.Add(time.Minute))
	futureRecords = append(futureRecords, future)
	reversed := make([]PipelineJobJudgment, len(weatherRecords))
	for i := range weatherRecords {
		reversed[len(weatherRecords)-1-i] = weatherRecords[i]
	}
	shuffled := append([]PipelineJobJudgment(nil), weatherRecords...)
	for i := range shuffled {
		j := (i*7 + 3) % len(shuffled)
		shuffled[i], shuffled[j] = shuffled[j], shuffled[i]
	}
	variants := map[string][]PipelineJobJudgment{
		"duplicates_same_time": duplicatesSameTime,
		"duplicates_later":     duplicatesLater,
		"future":               futureRecords,
		"reversed":             reversed,
		"shuffled":             shuffled,
	}
	for name, records := range variants {
		status := statusOf(records)
		gate := EvaluatePipelineReleaseGate(status, []string{"weather"})
		history := historyOf(records)
		statusVariants := status
		statusVariants.ReceiptReportedAt = baseStatus.ReceiptReportedAt
		if stringMustJSON(t, statusVariants) != stringMustJSON(t, baseStatus) {
			t.Fatalf("%s changed freshness status domains/counts/receipt state", name)
		}
		if stringMustJSON(t, gate) != stringMustJSON(t, baseGate) {
			t.Fatalf("%s changed release gate", name)
		}
		if stringMustJSON(t, history) != stringMustJSON(t, baseHistory) {
			t.Fatalf("%s changed history events/summary", name)
		}
		weatherEvaluation := evaluateActiveJob("weather_ecmwf_forecast_collection", pipelineScheduledJobDefinitions["weather_ecmwf_forecast_collection"], records, from, now, now)
		if weatherEvaluation.Verdict.ExpectedSlots != baseHistory.SlotSummary.Expected || weatherEvaluation.Verdict.HealthySlots != baseHistory.SlotSummary.Healthy || weatherEvaluation.Verdict.Verdict != pipelineVerdictHealthy {
			t.Fatalf("%s history summary contradicts latest evaluation: history=%+v latest=%+v", name, history.SlotSummary, weatherEvaluation.Verdict)
		}
	}
	weatherHealthy := false
	for _, domain := range baseStatus.Domains {
		if domain.Domain == "weather" && domain.State == PipelineStateHealthy {
			weatherHealthy = true
		}
	}
	if baseStatus.ReceiptState != PipelineReceiptStateFresh || !weatherHealthy || !baseGate.GatePassed {
		t.Fatalf("fresh healthy weather status contradiction: %+v gate=%+v", baseStatus, baseGate)
	}

	// Query boundary checks: the observation is included exactly when it is
	// inside [from, to], while latest evaluation is independent of query bounds.
	baseResearch := researchTestRecord(t, "20261225T0600Z", rt("2026-12-25T06:00:00Z"), rt("2026-12-25T06:40:00Z"), "generated-base", "success", "2026-12-25", 500, nil)
	fill := researchTestRecord(t, "20261226T0600Z", rt("2026-12-26T06:00:00Z"), rt("2026-12-26T09:10:00Z"), "generated-fill", "success", "2026-12-26", 500, map[string]any{
		"recovery": map[string]any{"recovery_execution_id": "generated-fill", "original_slot": "20261226T0600Z", "stored_original_slot": "20261226T0600Z"},
	})
	fillRecords := []PipelineJobJudgment{baseResearch, fill}
	fillNow := rt("2026-12-26T23:00:00Z")
	beforeHistory := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: rt("2026-12-26T00:00:00Z"), To: rt("2026-12-26T09:09:00Z"), Limit: 200}, fillRecords, fillNow)
	validateHistoryDocument(t, beforeHistory)
	if beforeHistory.SlotSummary.MissingExecutionFilled != 0 || beforeHistory.SlotSummary.MissingRecord != 1 {
		t.Fatalf("observation after query.To leaked into history: %+v", beforeHistory.SlotSummary)
	}
	atHistory := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: rt("2026-12-26T00:00:00Z"), To: rt("2026-12-26T09:10:00Z"), Limit: 200}, fillRecords, fillNow)
	validateHistoryDocument(t, atHistory)
	if atHistory.SlotSummary.MissingExecutionFilled != 1 || atHistory.SlotSummary.MissingRecord != 1 {
		t.Fatalf("observation exactly at query.To omitted: %+v", atHistory.SlotSummary)
	}
	afterHistory := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: rt("2026-12-26T09:11:00Z"), To: rt("2026-12-26T09:30:00Z"), Limit: 200}, fillRecords, fillNow)
	validateHistoryDocument(t, afterHistory)
	if afterHistory.SlotSummary.Expected != 0 || len(afterHistory.Events) != 0 {
		t.Fatalf("observation before query.From leaked into history: %+v events=%+v", afterHistory.SlotSummary, afterHistory.Events)
	}
	latestFill := evaluateActiveJob("research_paper_collection", pipelineScheduledJobDefinitions["research_paper_collection"], fillRecords, rt("2026-12-26T00:00:00Z"), rt("2026-12-26T23:00:00Z"), fillNow)
	if latestFill.Verdict.MissingExecutionFilledSlots != 1 || latestFill.Verdict.Verdict != pipelineVerdictMissingExecutionFilled {
		t.Fatalf("query boundaries changed latest evaluation: %+v", latestFill.Verdict)
	}

	// Re-observing a failure or recovery execution with later timestamps (and
	// shuffled order) must not change slot ordering, events, counts, or verdict.
	failed := researchTestRecord(t, "20261226T0600Z", rt("2026-12-26T06:00:00Z"), rt("2026-12-26T06:40:00Z"), "generated-failed", "failed", "", 0, nil)
	recovered := researchTestRecord(t, "20261226T0600Z", rt("2026-12-26T09:00:00Z"), rt("2026-12-26T09:10:00Z"), "generated-recovered", "success", "2026-12-26", 500, map[string]any{
		"recovery": map[string]any{"recovery_execution_id": "generated-recovered", "original_failure_execution_id": "generated-failed", "original_slot": "20261226T0600Z", "stored_original_slot": "20261226T0600Z"},
	})
	recoveryRecords := []PipelineJobJudgment{baseResearch, failed, recovered}
	dupFailed := cloneRecord(failed, failed.JudgmentID+"-later", failed.ObservedAt.Add(90*time.Minute))
	dupRecovered := cloneRecord(recovered, recovered.JudgmentID+"-later", recovered.ObservedAt.Add(90*time.Minute))
	repeatedRecoveryRecords := []PipelineJobJudgment{dupRecovered, recovered, dupFailed, failed, baseResearch}
	recoveryHistory := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: rt("2026-12-26T00:00:00Z"), To: fillNow, Limit: 200}, recoveryRecords, fillNow)
	repeatedRecoveryHistory := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: rt("2026-12-26T00:00:00Z"), To: fillNow, Limit: 200}, repeatedRecoveryRecords, fillNow)
	validateHistoryDocument(t, recoveryHistory)
	validateHistoryDocument(t, repeatedRecoveryHistory)
	if recoveryHistory.SlotSummary.Recovered != 1 || stringMustJSON(t, recoveryHistory) != stringMustJSON(t, repeatedRecoveryHistory) {
		t.Fatalf("repeated failure/recovery observation changed history: base=%+v repeated=%+v", recoveryHistory.SlotSummary, repeatedRecoveryHistory.SlotSummary)
	}
	recoveryLatest := evaluateActiveJob("research_paper_collection", pipelineScheduledJobDefinitions["research_paper_collection"], recoveryRecords, rt("2026-12-26T00:00:00Z"), fillNow, fillNow)
	repeatedRecoveryLatest := evaluateActiveJob("research_paper_collection", pipelineScheduledJobDefinitions["research_paper_collection"], repeatedRecoveryRecords, rt("2026-12-26T00:00:00Z"), fillNow, fillNow)
	verdictProjection := func(v pipelineJobVerdict) string {
		return stringMustJSON(t, map[string]any{
			"verdict": v.Verdict, "state": v.State, "severity": v.Severity, "reason": v.Reason,
			"expected": v.ExpectedSlots, "healthy": v.HealthySlots, "failed": v.FailedSlots,
			"missing": v.MissingRecordSlots, "unknown": v.UnknownSlots, "recovered": v.RecoveredSlots,
			"filled": v.MissingExecutionFilledSlots,
		})
	}
	if recoveryLatest.Verdict.RecoveredSlots != 1 || recoveryLatest.Verdict.Verdict != pipelineVerdictRecovered ||
		verdictProjection(recoveryLatest.Verdict) != verdictProjection(repeatedRecoveryLatest.Verdict) {
		t.Fatalf("repeated failure/recovery observation changed latest verdict: base=%+v repeated=%+v", recoveryLatest.Verdict, repeatedRecoveryLatest.Verdict)
	}
}

func stringMustJSON(t *testing.T, value any) string {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func TestExecutionTransitionsFillTimingAndRepeatAcrossWindowBoundary(t *testing.T) {
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	base := researchTestRecord(t, "20261225T0600Z", rt("2026-12-25T06:00:00Z"), rt("2026-12-25T06:40:00Z"), "transition-base", "success", "2026-12-25", 500, nil)

	// One execution transitioning from storage_unknown to storage_verified
	// must keep both observation events even though the outcome stayed success.
	pending := researchTestRecord(t, "20261226T0600Z", rt("2026-12-26T06:00:00Z"), rt("2026-12-26T06:15:00Z"), "transition-run", "success", "2026-12-26", 500, map[string]any{
		"judgment_id": "transition-storage-pending",
		"storage":     map[string]any{"status": "unknown"},
		"data":        map[string]any{"as_of": nil, "as_of_basis": nil, "row_count": nil},
	})
	verified := researchTestRecord(t, "20261226T0600Z", rt("2026-12-26T06:00:00Z"), rt("2026-12-26T06:40:00Z"), "transition-run", "success", "2026-12-26", 500, nil)
	history := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: rt("2026-12-26T00:00:00Z"), To: rt("2026-12-26T07:00:00Z"), Limit: 100}, []PipelineJobJudgment{base, pending, verified}, rt("2026-12-26T07:00:00Z"))
	validateHistoryDocument(t, history)
	sawUnknown, sawHealthy := false, false
	for _, event := range history.Events {
		if event.ObservedAt == "2026-12-26T06:15:00Z" && event.Verdict == pipelineVerdictStorageUnknown {
			sawUnknown = true
		}
		if event.ObservedAt == "2026-12-26T06:40:00Z" && event.Verdict == pipelineVerdictHealthy {
			sawHealthy = true
		}
	}
	if !sawUnknown || !sawHealthy || history.SlotSummary.Healthy != 1 {
		t.Fatalf("storage transition events not preserved: summary=%+v events=%+v", history.SlotSummary, history.Events)
	}

	// Repeating an unchanged recovery observation inside a later query window
	// must not fabricate an in-window recovery event or count.
	failed := researchTestRecord(t, "20261226T0600Z", rt("2026-12-26T06:00:00Z"), rt("2026-12-26T06:40:00Z"), "boundary-orig", "failed", "", 0, nil)
	recovery := researchTestRecord(t, "20261226T0900Z", rt("2026-12-26T09:00:00Z"), rt("2026-12-26T09:10:00Z"), "boundary-recovery", "success", "2026-12-26", 500, map[string]any{
		"recovery": map[string]any{"recovery_execution_id": "boundary-recovery", "original_failure_execution_id": "boundary-orig", "original_slot": "20261226T0600Z", "stored_original_slot": "20261226T0600Z"},
	})
	repeat := recovery
	repeat.JudgmentID = "boundary-repeat"
	repeat.ObservedAt = rt("2026-12-26T10:10:00Z")
	query := PipelineJobHistoryQuery{Domain: "research", From: rt("2026-12-26T10:00:00Z"), To: rt("2026-12-26T11:00:00Z"), Limit: 100}
	withoutRepeat := EvaluatePipelineJobHistory(query, []PipelineJobJudgment{base, failed, recovery}, rt("2026-12-26T11:00:00Z"))
	withRepeat := EvaluatePipelineJobHistory(query, []PipelineJobJudgment{repeat, recovery, base, failed}, rt("2026-12-26T11:00:00Z"))
	validateHistoryDocument(t, withoutRepeat)
	validateHistoryDocument(t, withRepeat)
	if len(withRepeat.Events) != 0 || stringMustJSON(t, withoutRepeat) != stringMustJSON(t, withRepeat) {
		t.Fatalf("repeat across query From fabricated transition: without=%+v with=%+v", withoutRepeat.SlotSummary, withRepeat.SlotSummary)
	}

	// An explicit fill execution scheduled before the original expected slot
	// cannot fill an interval whose execution has not yet occurred.
	early := researchTestRecord(t, "20261226T0500Z", rt("2026-12-26T05:00:00Z"), rt("2026-12-26T05:15:00Z"), "early-fill", "success", "2026-12-26", 500, map[string]any{
		"recovery": map[string]any{"recovery_execution_id": "early-fill", "original_slot": "20261226T0600Z", "stored_original_slot": "20261226T0600Z"},
	})
	earlyHistory := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: rt("2026-12-26T00:00:00Z"), To: rt("2026-12-26T12:00:00Z"), Limit: 100}, []PipelineJobJudgment{base, early}, rt("2026-12-26T12:00:00Z"))
	validateHistoryDocument(t, earlyHistory)
	earlyFreshness := evaluateActiveJob("research_paper_collection", pipelineScheduledJobDefinitions["research_paper_collection"], []PipelineJobJudgment{base, early}, rt("2026-12-26T00:00:00Z"), rt("2026-12-26T12:00:00Z"), rt("2026-12-26T12:00:00Z"))
	if earlyHistory.SlotSummary.MissingExecutionFilled != 0 || earlyFreshness.Verdict.MissingExecutionFilledSlots != 0 || earlyFreshness.Verdict.Verdict != pipelineVerdictRecoveryLinkMismatch {
		t.Fatalf("early explicit fill was accepted: history=%+v freshness=%+v", earlyHistory.SlotSummary, earlyFreshness.Verdict)
	}
}

func TestBaselineReobservationDoesNotChangeGateOrHistory(t *testing.T) {
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	now := rt("2027-01-04T01:00:00Z")
	from := now.Add(-pipelineJobStatusLookback)
	records := make([]PipelineJobJudgment, 0)
	for cycle := rt("2026-12-26T06:00:00Z"); ; cycle = cycle.Add(6 * time.Hour) {
		scheduled := cycle.Add(8*time.Hour + 30*time.Minute)
		observed := scheduled.Add(20 * time.Minute)
		if observed.After(now) {
			break
		}
		asOf := scheduled.Format("2006-01-02")
		if scheduled.Equal(rt("2026-12-28T02:30:00Z")) {
			asOf = "2026-12-27"
		}
		id := "baseline-reobserve-weather-" + cycle.Format("20060102T1504Z")
		rec := parseSynthetic(t, map[string]any{
			"judgment_id": id, "job": "weather_ecmwf_forecast_collection",
			"flow_name":       "datapan-job-weather_ecmwf_forecast_collection",
			"deployment_name": "weather_ecmwf_forecast_collection", "domain": "weather",
			"slot": cycle.Format("20060102T1504Z"), "observed_at": observed.Format(time.RFC3339),
			"execution": map[string]any{
				"flow_run_id": id, "state_name": "Completed", "state_type": "COMPLETED", "outcome": "success",
				"scheduled_for": scheduled.Format(time.RFC3339), "started_at": scheduled.Format(time.RFC3339),
				"ended_at": scheduled.Add(5 * time.Minute).Format(time.RFC3339), "auto_scheduled": true,
			},
			"storage": map[string]any{
				"status": "verified", "receipt_kind": "publish", "receipt_sha256": strings.Repeat("a", 64),
				"stored_at": observed.Add(-time.Minute).Format(time.RFC3339), "rows": int64(900), "location_class": "hf_bucket",
				"expected_outputs": int64(3), "complete_outputs": int64(3), "zero_row_outputs": int64(0),
			},
			"data": map[string]any{"as_of": asOf, "as_of_basis": "synthetic_unit", "row_count": int64(900), "reference_times": []string{cycle.Format(time.RFC3339)}},
			"schedule": map[string]any{
				"cron": "30 2,8,14,20 * * *", "timezone": "UTC", "approved_state": "active",
				"deployment_paused": false, "schedule_active": true, "lifecycle": "activated", "activated_at": "2026-12-23T07:21:00Z",
			},
			"validity": map[string]any{
				"freshness_valid_until": observed.Add(36 * time.Hour).Format(time.RFC3339),
				"grace_seconds":         int64(7200), "next_scheduled_at": scheduled.Add(6 * time.Hour).Format(time.RFC3339),
			},
		})
		records = append(records, rec)
	}
	repeat := records[0]
	repeat.JudgmentID = "baseline-reobserve-older-execution-later-observation"
	repeat.ObservedAt = rt("2026-12-27T23:00:00Z")
	withRepeat := append(append([]PipelineJobJudgment(nil), records...), repeat)
	statusBase := EvaluatePipelineJobFreshness(records, nil, now)
	statusRepeat := EvaluatePipelineJobFreshness(withRepeat, nil, now)
	gateBase := EvaluatePipelineReleaseGate(statusBase, []string{"weather"})
	gateRepeat := EvaluatePipelineReleaseGate(statusRepeat, []string{"weather"})
	histBase := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "weather", From: from, To: now, Limit: 500}, records, now)
	histRepeat := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "weather", From: from, To: now, Limit: 500}, withRepeat, now)
	if gateBase.GatePassed != gateRepeat.GatePassed || statusBase.Domains[0].State != statusRepeat.Domains[0].State ||
		statusBase.Domains[0].Reason != statusRepeat.Domains[0].Reason ||
		stringMustJSON(t, histBase) != stringMustJSON(t, histRepeat) {
		t.Fatalf("older execution reobservation changed output: gates=%v/%v states=%s/%s", gateBase.GatePassed, gateRepeat.GatePassed, statusBase.Domains[0].State, statusRepeat.Domains[0].State)
	}
}

func TestRepeatedStateTransitionAndEarlierRecoveryMeaningStayStable(t *testing.T) {
	rt := func(v string) time.Time { return reviewFixedTime(t, v) }
	base := researchTestRecord(t, "20261227T0600Z", rt("2026-12-27T06:00:00Z"), rt("2026-12-27T06:40:00Z"), "stable-base", "success", "2026-12-27", 500, nil)
	pending := researchTestRecord(t, "20261228T0600Z", rt("2026-12-28T06:00:00Z"), rt("2026-12-28T06:15:00Z"), "stable-run", "success", "2026-12-28", 500, map[string]any{
		"judgment_id": "stable-pending", "storage": map[string]any{"status": "unknown"},
		"data": map[string]any{"as_of": nil, "as_of_basis": nil, "row_count": nil},
	})
	verified := researchTestRecord(t, "20261228T0600Z", rt("2026-12-28T06:00:00Z"), rt("2026-12-28T06:40:00Z"), "stable-run", "success", "2026-12-28", 500, map[string]any{
		"judgment_id": "stable-verified",
	})
	again := pending
	again.JudgmentID = "stable-pending-again"
	again.ObservedAt = rt("2026-12-28T06:50:00Z")
	from, to := rt("2026-12-28T00:00:00Z"), rt("2026-12-28T07:00:00Z")
	ev := evaluateActiveJob("research_paper_collection", pipelineScheduledJobDefinitions["research_paper_collection"],
		[]PipelineJobJudgment{again, base, verified, pending}, from, to, to)
	hist := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: to, Limit: 100},
		[]PipelineJobJudgment{again, base, verified, pending}, to)
	validateHistoryDocument(t, hist)
	slotEvents := []string{}
	for _, event := range hist.Events {
		if event.Slot == "20261228T0600Z" {
			slotEvents = append(slotEvents, event.ObservedAt+" "+event.Verdict)
		}
	}
	if len(slotEvents) != 3 || slotEvents[0] != "2026-12-28T06:15:00Z storage_unknown" ||
		slotEvents[1] != "2026-12-28T06:40:00Z healthy" || slotEvents[2] != "2026-12-28T06:50:00Z storage_unknown" {
		t.Fatalf("return-to-prior-state transitions lost: events=%v verdict=%+v", slotEvents, ev.Verdict)
	}
	if ev.Verdict.Verdict != pipelineVerdictStorageUnknown {
		t.Fatalf("latest state must be unknown after return transition: %+v", ev.Verdict)
	}

	// An earlier transition keeps the meaning it had at its own time even
	// when a later observation of the same execution is included.
	recoveryBase := researchTestRecord(t, "20261227T0600Z", rt("2026-12-27T06:00:00Z"), rt("2026-12-27T06:40:00Z"), "stable-rec-base", "success", "2026-12-27", 500, nil)
	recoveryFailed := researchTestRecord(t, "20261228T0600Z", rt("2026-12-28T06:00:00Z"), rt("2026-12-28T06:40:00Z"), "stable-rec-orig", "failed", "", 0, nil)
	recoveryDone := researchTestRecord(t, "20261228T0900Z", rt("2026-12-28T09:00:00Z"), rt("2026-12-28T09:10:00Z"), "stable-rec-run", "success", "2026-12-28", 500, map[string]any{
		"judgment_id": "stable-rec-done",
		"recovery": map[string]any{
			"recovery_execution_id": "stable-rec-run", "original_failure_execution_id": "stable-rec-orig",
			"original_slot": "20261228T0600Z", "stored_original_slot": "20261228T0600Z",
		},
	})
	recoveryLater := researchTestRecord(t, "20261228T0900Z", rt("2026-12-28T09:00:00Z"), rt("2026-12-28T09:20:00Z"), "stable-rec-run", "success", "2026-12-28", 500, map[string]any{
		"judgment_id": "stable-rec-later", "storage": map[string]any{"status": "unknown"},
		"data": map[string]any{"as_of": nil, "as_of_basis": nil, "row_count": nil},
		"recovery": map[string]any{
			"recovery_execution_id": "stable-rec-run", "original_failure_execution_id": "stable-rec-orig",
			"original_slot": "20261228T0600Z", "stored_original_slot": "20261228T0600Z",
		},
	})
	recFrom, recNow := rt("2026-12-28T00:00:00Z"), rt("2026-12-28T10:00:00Z")
	recRows := []PipelineJobJudgment{recoveryBase, recoveryFailed, recoveryDone, recoveryLater}
	shortHist := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: recFrom, To: recoveryDone.ObservedAt, Limit: 100}, recRows, recNow)
	longHist := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: recFrom, To: recNow, Limit: 100}, recRows, recNow)
	findEvent := func(doc PipelineJobHistoryDocument) PipelineJobHistoryEvent {
		for _, event := range doc.Events {
			if event.ObservedAt == recoveryDone.ObservedAt.Format(time.RFC3339) {
				return event
			}
		}
		return PipelineJobHistoryEvent{}
	}
	shortEvent, longEvent := findEvent(shortHist), findEvent(longHist)
	if shortEvent.Verdict != pipelineVerdictRecovered || shortEvent.RecoveryLink != "confirmed" || shortEvent.OriginalSlotStorage != "confirmed" ||
		stringMustJSON(t, shortEvent) != stringMustJSON(t, longEvent) {
		t.Fatalf("earlier recovery transition changed with later observation: short=%+v long=%+v", shortEvent, longEvent)
	}
}
