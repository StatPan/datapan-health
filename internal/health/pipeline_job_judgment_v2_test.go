package health

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

type v2TestSchedule struct {
	domain string
	cron   string
	tz     string
}

var v2TestSchedules = map[string]v2TestSchedule{
	"kosis_industry_collection":                {domain: "macro", cron: "0 9 28-31 * *", tz: "Asia/Seoul"},
	"ecos_macro_collection":                    {domain: "macro", cron: "0 10 * * *", tz: "UTC"},
	"camping_gocamping_raw_collection":         {domain: "camping", cron: "20 4 * * *", tz: "Asia/Seoul"},
	"camping_gocamping_public_html_collection": {domain: "camping", cron: "30 23 * * 0", tz: "Asia/Seoul"},
	"peti_disclosure":                          {domain: "assembly", cron: "0 16 * * 0", tz: "UTC"},
}

func v2DateGroup(key, unit, maxDate string) map[string]any {
	return map[string]any{
		"group_key":                   key,
		"mode":                        "date",
		"last_changed_at":             "2026-12-28T00:00:00Z",
		"last_changed_at_basis":       "first observed value for this key",
		"max_data_date":               maxDate,
		"unit":                        unit,
		"max_data_date_basis":         "fixture rows filtered to job output",
		"expected_max_date":           nil,
		"expected_basis":              "expected maximum date not configured in this fixture",
		"expected_due_at":             nil,
		"expected_due_grace_seconds":  nil,
		"expected_due_basis":          "publication due time not configured in this fixture",
		"no_change_allowance_seconds": nil,
		"no_change_allowance_basis":   "허용 기간 근거 없음",
		"excluded_future_count":       int64(0),
		"raw_max_data_date":           maxDate,
	}
}

func v2ContentGroup(key, hash string, rowCount int64) map[string]any {
	return map[string]any{
		"group_key":                   key,
		"mode":                        "content",
		"last_changed_at":             "2026-12-28T00:00:00Z",
		"last_changed_at_basis":       "first observed hash for this key",
		"content_hash":                hash,
		"row_count":                   rowCount,
		"internal_modified_at":        "2026-12-28T00:00:00Z",
		"content_basis":               "fixture normalized rows sorted by stable key",
		"no_change_allowance_seconds": nil,
		"no_change_allowance_basis":   "허용 기간 근거 없음",
	}
}

func v2ApprovalGroupForDate(group map[string]any, previousMax string) map[string]any {
	return map[string]any{
		"group_key":                     group["group_key"],
		"mode":                          "date",
		"unit":                          group["unit"],
		"previous_max_data_date":        previousMax,
		"current_max_data_date":         group["max_data_date"],
		"expected_max_date":             group["expected_max_date"],
		"expected_basis":                group["expected_basis"],
		"no_change_allowance_seconds":   group["no_change_allowance_seconds"],
		"no_change_allowance_basis":     group["no_change_allowance_basis"],
		"previous_content_hash":         nil,
		"current_content_hash":          nil,
		"previous_row_count":            nil,
		"current_row_count":             nil,
		"previous_internal_modified_at": nil,
		"current_internal_modified_at":  nil,
		"last_changed_at":               group["last_changed_at"],
		"last_changed_at_basis":         group["last_changed_at_basis"],
	}
}

func v2ApprovalGroupForContent(group map[string]any, previousHash string, previousRows int64, previousModified any) map[string]any {
	return map[string]any{
		"group_key":                     group["group_key"],
		"mode":                          "content",
		"unit":                          nil,
		"previous_max_data_date":        nil,
		"current_max_data_date":         nil,
		"expected_max_date":             nil,
		"expected_basis":                "content mode has no date expectation",
		"previous_content_hash":         previousHash,
		"current_content_hash":          group["content_hash"],
		"previous_row_count":            previousRows,
		"current_row_count":             group["row_count"],
		"previous_internal_modified_at": previousModified,
		"current_internal_modified_at":  group["internal_modified_at"],
		"last_changed_at":               group["last_changed_at"],
		"last_changed_at_basis":         group["last_changed_at_basis"],
		"no_change_allowance_seconds":   group["no_change_allowance_seconds"],
		"no_change_allowance_basis":     group["no_change_allowance_basis"],
	}
}

func canonicalV2ApprovalHash(t *testing.T, approval map[string]any) string {
	t.Helper()
	payload := make(map[string]any, len(approval))
	for key, value := range approval {
		if key == "approval_sha256" {
			continue
		}
		payload[key] = value
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(payload); err != nil {
		t.Fatalf("encode approval payload: %v", err)
	}
	sum := sha256.Sum256(bytes.TrimRight(buf.Bytes(), "\n"))
	return hex.EncodeToString(sum[:])
}

func signV2Approval(t *testing.T, approval map[string]any) map[string]any {
	t.Helper()
	approval["approval_sha256"] = canonicalV2ApprovalHash(t, approval)
	return approval
}

func v2Approval(t *testing.T, job, slot, asOf string, groups []map[string]any) map[string]any {
	t.Helper()
	approval := map[string]any{
		"schema":                 "datapan.prefect-baseline-approval.v1",
		"decision":               "approved",
		"job":                    job,
		"slot":                   slot,
		"as_of":                  asOf,
		"comparison_sha256":      strings.Repeat("c", 64),
		"material_digest":        strings.Repeat("d", 64),
		"target_snapshot_sha256": strings.Repeat("e", 64),
		"groups":                 groups,
	}
	return signV2Approval(t, approval)
}

func v2TestRecordJSON(t *testing.T, job, slot, observed, asOf string, groups []map[string]any, overrides map[string]any) []byte {
	t.Helper()
	cfg, ok := v2TestSchedules[job]
	if !ok {
		t.Fatalf("missing v2 test schedule for %s", job)
	}
	key := strings.ReplaceAll(slot, "T", "")
	key = strings.TrimSuffix(key, "Z")
	runID := "run-" + key
	storage := map[string]any{
		"status":           "verified",
		"receipt_kind":     "publish",
		"receipt_sha256":   strings.Repeat("a", 64),
		"stored_at":        observed,
		"rows":             int64(100),
		"location_class":   "hf_dataset",
		"expected_outputs": int64(1),
		"complete_outputs": int64(1),
		"zero_row_outputs": int64(0),
	}
	data := map[string]any{
		"as_of":                asOf,
		"as_of_basis":          "manifest.asof collection date",
		"row_count":            int64(100),
		"collection_complete":  true,
		"collection_status":    "complete",
		"row_count_sharp_drop": false,
		"row_count_drop_basis": "compared with previous observation",
		"date_groups":          groups,
	}
	record := map[string]any{
		"schema":          "datapan.job-judgment/v2",
		"judgment_id":     "j-" + key,
		"job":             job,
		"flow_name":       job + "-flow",
		"deployment_name": job + "-deployment",
		"domain":          cfg.domain,
		"slot":            slot,
		"observed_at":     observed,
		"verdict":         "applied",
		"execution": map[string]any{
			"flow_run_id":    runID,
			"state_name":     "Completed",
			"state_type":     "COMPLETED",
			"outcome":        "success",
			"scheduled_for":  slotTimestampRFC3339(slot),
			"started_at":     observed,
			"ended_at":       observed,
			"auto_scheduled": true,
		},
		"storage": storage,
		"data":    data,
		"schedule": map[string]any{
			"cron":              cfg.cron,
			"timezone":          cfg.tz,
			"approved_state":    "active",
			"deployment_paused": false,
			"schedule_active":   true,
			"lifecycle":         "activated",
			"activated_at":      "2026-12-23T07:21:00Z",
		},
		"validity": map[string]any{
			"freshness_valid_until": "2027-01-06T00:00:00Z",
			"grace_seconds":         int64(0),
			"next_scheduled_at":     nil,
		},
	}
	for key, value := range overrides {
		switch key {
		case "data":
			for dk, dv := range value.(map[string]any) {
				data[dk] = dv
			}
		case "storage":
			for sk, sv := range value.(map[string]any) {
				storage[sk] = sv
			}
		default:
			record[key] = value
		}
	}
	raw, err := json.Marshal(record)
	if err != nil {
		t.Fatalf("marshal v2 judgment: %v", err)
	}
	return raw
}

func slotTimestampRFC3339(slot string) string {
	t, err := time.Parse("20060102T1504Z", slot)
	if err != nil {
		return "2026-12-28T00:00:00Z"
	}
	return t.UTC().Format(time.RFC3339)
}

func mustParseV2Record(t *testing.T, raw []byte) PipelineJobJudgment {
	t.Helper()
	rec, err := ParsePipelineJobJudgmentJSON(raw)
	if err != nil {
		t.Fatalf("parse v2 judgment: %v", err)
	}
	return *rec
}

func v2Record(t *testing.T, job, slot, observed, asOf string, groups []map[string]any, approval map[string]any, overrides map[string]any) PipelineJobJudgment {
	t.Helper()
	merged := map[string]any{}
	for key, value := range overrides {
		merged[key] = value
	}
	if approval != nil {
		merged["baseline_approval"] = approval
	}
	return mustParseV2Record(t, v2TestRecordJSON(t, job, slot, observed, asOf, groups, merged))
}

func v2EvaluateJob(t *testing.T, job string, records []PipelineJobJudgment, from, to, now time.Time) pipelineJobEvaluation {
	t.Helper()
	definition, ok := pipelineScheduledJobDefinitions[job]
	if !ok {
		t.Fatalf("unknown job %s", job)
	}
	return evaluateActiveJob(job, definition, records, from, to, now)
}

func v2LatestSlot(t *testing.T, ev pipelineJobEvaluation) pipelineSlotResult {
	t.Helper()
	if len(ev.Verdict.Slots) == 0 {
		t.Fatalf("no slots evaluated: %+v", ev.Verdict)
	}
	return ev.Verdict.Slots[len(ev.Verdict.Slots)-1]
}

func v2Time(s string) time.Time {
	parsed, err := time.Parse(time.RFC3339, s)
	if err != nil {
		panic(err)
	}
	return parsed
}

func TestPipelineJobV2NoJudgmentRecordActiveJobUnknown(t *testing.T) {
	now := v2Time("2027-01-02T01:00:00Z")
	ev := v2EvaluateJob(t, "kosis_industry_collection", nil, v2Time("2026-12-30T00:00:00Z"), now, now)
	if ev.Verdict.State != PipelineStateUnknown || ev.Verdict.Severity != PipelineSeverityUnknown {
		t.Fatalf("active job without judgment records must be unknown, got state=%s severity=%s verdict=%s reason=%s", ev.Verdict.State, ev.Verdict.Severity, ev.Verdict.Verdict, ev.Verdict.Reason)
	}
	if ev.Verdict.Verdict == pipelineVerdictHealthy || ev.Verdict.Severity == PipelineSeverityOK {
		t.Fatalf("active job without judgment records must not be healthy/ok: %+v", ev.Verdict)
	}
}

func TestPipelineJobV2KosisSameMonthNotAdvanced(t *testing.T) {
	job := "kosis_industry_collection"
	baseGroup := v2DateGroup("kosis_monthly", "month", "2026-10")
	baseGroup["expected_max_date"] = "2026-10"
	baseGroup["expected_basis"] = "slot KST month minus 2 months"
	approval := v2Approval(t, job, "20261229T0000Z", "2026-12-29", []map[string]any{
		v2ApprovalGroupForDate(baseGroup, "2026-10"),
	})
	first := v2Record(t, job, "20261229T0000Z", "2026-12-29T00:10:00Z", "2026-12-29", []map[string]any{baseGroup}, approval, nil)

	group30 := v2DateGroup("kosis_monthly", "month", "2026-10")
	group30["expected_max_date"] = "2026-10"
	group30["expected_basis"] = "slot KST month minus 2 months"
	second := v2Record(t, job, "20261230T0000Z", "2026-12-30T00:10:00Z", "2026-12-30", []map[string]any{group30}, nil, nil)

	group31 := v2DateGroup("kosis_monthly", "month", "2026-10")
	group31["expected_max_date"] = "2026-10"
	group31["expected_basis"] = "slot KST month minus 2 months"
	third := v2Record(t, job, "20261231T0000Z", "2026-12-31T00:10:00Z", "2026-12-31", []map[string]any{group31}, nil, nil)

	now := v2Time("2026-12-31T01:00:00Z")
	ev := v2EvaluateJob(t, job, []PipelineJobJudgment{first, second, third}, v2Time("2026-12-29T00:00:00Z"), now, now)
	latest := v2LatestSlot(t, ev)
	if latest.State != PipelineStateHealthy || latest.Severity != PipelineSeverityOK {
		t.Fatalf("same max month should be normal waiting, got state=%s severity=%s verdict=%s reason=%s", latest.State, latest.Severity, latest.Verdict, latest.Reason)
	}
	if latest.Reason != "publication_waiting" && latest.Reason != "healthy" {
		t.Fatalf("same max month must be waiting/not advanced, got reason=%s", latest.Reason)
	}
	if ev.Verdict.DataAdvanced != nil && *ev.Verdict.DataAdvanced {
		t.Fatalf("same max month must not be marked advanced")
	}
	if ev.Verdict.DataAdvanced == nil || *ev.Verdict.DataAdvanced {
		t.Fatalf("aggregate must not be marked advanced for unchanged max month, got %v", ev.Verdict.DataAdvanced)
	}
}

func TestPipelineJobV2DateAdvanceAndRegression(t *testing.T) {
	job := "kosis_industry_collection"
	cfg := func(maxDate, expected string) map[string]any {
		g := v2DateGroup("kosis_monthly", "month", maxDate)
		if expected != "" {
			g["expected_max_date"] = expected
			g["expected_basis"] = "slot KST month minus 2 months"
		}
		return g
	}
	slotA := "20261230T0000Z"
	slotB := "20261231T0000Z"
	evalPair := func(t *testing.T, prev, current string, groupA, groupB map[string]any) pipelineJobEvaluation {
		t.Helper()
		approval := v2Approval(t, job, slotA, "2026-12-30", []map[string]any{
			v2ApprovalGroupForDate(groupA, prev),
		})
		first := v2Record(t, job, slotA, "2026-12-30T00:10:00Z", "2026-12-30", []map[string]any{groupA}, approval, nil)
		second := v2Record(t, job, slotB, "2026-12-31T00:10:00Z", "2026-12-31", []map[string]any{groupB}, nil, nil)
		now := v2Time("2026-12-31T01:00:00Z")
		return v2EvaluateJob(t, job, []PipelineJobJudgment{first, second}, v2Time("2026-12-30T00:00:00Z"), now, now)
	}

	t.Run("advance", func(t *testing.T) {
		ev := evalPair(t, "2026-10", "2026-10", cfg("2026-10", ""), cfg("2026-11", ""))
		latest := v2LatestSlot(t, ev)
		if latest.State != PipelineStateHealthy || latest.Severity != PipelineSeverityOK {
			t.Fatalf("advanced date must be healthy, got %s/%s/%s", latest.State, latest.Severity, latest.Reason)
		}
		if ev.Verdict.DataAdvanced == nil || !*ev.Verdict.DataAdvanced {
			t.Fatalf("advanced date must be marked advanced: %+v", latest)
		}
	})

	t.Run("regression", func(t *testing.T) {
		ev := evalPair(t, "2026-10", "2026-10", cfg("2026-10", "2026-10"), cfg("2026-09", "2026-10"))
		latest := v2LatestSlot(t, ev)
		if latest.State != PipelineStateDataDateStalled || latest.Severity != PipelineSeverityCritical {
			t.Fatalf("regressed date must be data_date_stalled critical, got state=%s severity=%s verdict=%s reason=%s", latest.State, latest.Severity, latest.Verdict, latest.Reason)
		}
		if ev.Verdict.DataAdvanced != nil && *ev.Verdict.DataAdvanced {
			t.Fatalf("regressed date must not be advanced")
		}
	})
}

func TestPipelineJobV2ExpectedDateWaitingAndDelayed(t *testing.T) {
	job := "kosis_industry_collection"
	slotA := "20261230T0000Z"
	slotB := "20261231T0000Z"
	build := func(t *testing.T, dueAt any, grace any) pipelineJobEvaluation {
		t.Helper()
		gA := v2DateGroup("kosis_monthly", "month", "2026-10")
		gA["expected_max_date"] = "2026-11"
		gA["expected_basis"] = "slot KST month minus 2 months"
		gA["expected_due_at"] = dueAt
		gA["expected_due_grace_seconds"] = grace
		gA["expected_due_basis"] = "publication due fixture"
		approval := v2Approval(t, job, slotA, "2026-12-30", []map[string]any{
			v2ApprovalGroupForDate(gA, "2026-10"),
		})
		first := v2Record(t, job, slotA, "2026-12-30T00:10:00Z", "2026-12-30", []map[string]any{gA}, approval, nil)
		gB := v2DateGroup("kosis_monthly", "month", "2026-10")
		gB["expected_max_date"] = "2026-11"
		gB["expected_basis"] = "slot KST month minus 2 months"
		gB["expected_due_at"] = dueAt
		gB["expected_due_grace_seconds"] = grace
		gB["expected_due_basis"] = "publication due fixture"
		second := v2Record(t, job, slotB, "2026-12-31T00:10:00Z", "2026-12-31", []map[string]any{gB}, nil, nil)
		now := v2Time("2026-12-31T07:00:00Z")
		return v2EvaluateJob(t, job, []PipelineJobJudgment{first, second}, v2Time("2026-12-30T00:00:00Z"), now, now)
	}
	t.Run("within_due_grace_waiting", func(t *testing.T) {
		ev := build(t, "2026-12-31T08:00:00Z", int64(3600))
		latest := v2LatestSlot(t, ev)
		if latest.State != PipelineStateHealthy || latest.Severity != PipelineSeverityOK {
			t.Fatalf("before due+grace must wait normally, got state=%s severity=%s reason=%s", latest.State, latest.Severity, latest.Reason)
		}
		if ev.Verdict.DataAdvanced != nil && *ev.Verdict.DataAdvanced {
			t.Fatalf("waiting must not be advanced")
		}
	})
	t.Run("past_due_grace_delayed", func(t *testing.T) {
		ev := build(t, "2026-12-31T05:00:00Z", int64(3600))
		latest := v2LatestSlot(t, ev)
		if latest.State != PipelineStateDataDateStalled || latest.Severity != PipelineSeverityWarn {
			t.Fatalf("past due+grace must be delayed warn, got state=%s severity=%s verdict=%s reason=%s", latest.State, latest.Severity, latest.Verdict, latest.Reason)
		}
		if latest.Reason != "publication_overdue" {
			t.Fatalf("delayed reason=%s want publication_overdue", latest.Reason)
		}
	})
}

func TestPipelineJobV2AllowanceRules(t *testing.T) {
	job := "kosis_industry_collection"
	slotA := "20261230T0000Z"
	slotB := "20261231T0000Z"
	now := v2Time("2026-12-31T01:00:00Z")
	build := func(t *testing.T, allowance any, basis string) pipelineJobEvaluation {
		t.Helper()
		group := func() map[string]any {
			g := v2DateGroup("kosis_monthly", "month", "2026-10")
			g["last_changed_at"] = "2026-12-30T00:00:00Z"
			g["last_changed_at_basis"] = "observed from first slot"
			g["no_change_allowance_seconds"] = allowance
			g["no_change_allowance_basis"] = basis
			return g
		}
		gA := group()
		approval := v2Approval(t, job, slotA, "2026-12-30", []map[string]any{
			v2ApprovalGroupForDate(gA, "2026-10"),
		})
		first := v2Record(t, job, slotA, "2026-12-30T00:10:00Z", "2026-12-30", []map[string]any{gA}, approval, nil)
		second := v2Record(t, job, slotB, "2026-12-31T00:10:00Z", "2026-12-31", []map[string]any{group()}, nil, nil)
		return v2EvaluateJob(t, job, []PipelineJobJudgment{first, second}, v2Time("2026-12-30T00:00:00Z"), now, now)
	}
	t.Run("confirmed_within_allowance_waiting", func(t *testing.T) {
		ev := build(t, int64(172800), "확정: policy basis")
		latest := v2LatestSlot(t, ev)
		if latest.State != PipelineStateHealthy || latest.Severity != PipelineSeverityOK {
			t.Fatalf("within confirmed allowance must wait normally, got state=%s severity=%s reason=%s", latest.State, latest.Severity, latest.Reason)
		}
	})
	t.Run("confirmed_past_allowance_delayed", func(t *testing.T) {
		ev := build(t, int64(3600), "확정: policy basis")
		latest := v2LatestSlot(t, ev)
		if latest.State != PipelineStateDataDateStalled || latest.Severity != PipelineSeverityWarn {
			t.Fatalf("past confirmed allowance must be delayed warn, got state=%s severity=%s reason=%s", latest.State, latest.Severity, latest.Reason)
		}
	})
	t.Run("provisional_allowance_unknown", func(t *testing.T) {
		ev := build(t, int64(172800), "잠정: 유사 정책 제안 값")
		latest := v2LatestSlot(t, ev)
		if latest.State != PipelineStateUnknown || latest.Severity != PipelineSeverityUnknown {
			t.Fatalf("provisional allowance must be unknown, got state=%s severity=%s reason=%s", latest.State, latest.Severity, latest.Reason)
		}
	})
	t.Run("null_allowance_unknown", func(t *testing.T) {
		ev := build(t, nil, "허용 기간 근거 없음")
		latest := v2LatestSlot(t, ev)
		if latest.State != PipelineStateUnknown || latest.Severity != PipelineSeverityUnknown {
			t.Fatalf("null allowance without due basis must be unknown, got state=%s severity=%s reason=%s", latest.State, latest.Severity, latest.Reason)
		}
	})
}

func TestPipelineJobV2ContentModeRules(t *testing.T) {
	job := "camping_gocamping_raw_collection"
	slotA := "20261230T1920Z"
	slotB := "20261231T1920Z"
	hash1 := strings.Repeat("1", 64)
	hash2 := strings.Repeat("2", 64)
	hash3 := strings.Repeat("3", 64)
	now := v2Time("2026-12-31T19:40:00Z")
	build := func(t *testing.T, firstGroup, secondGroup map[string]any, approvalPrevHash string, approvalPrevRows int64, approvalPrevModified any) pipelineJobEvaluation {
		t.Helper()
		approval := v2Approval(t, job, slotA, "2026-12-30", []map[string]any{
			v2ApprovalGroupForContent(firstGroup, approvalPrevHash, approvalPrevRows, approvalPrevModified),
		})
		first := v2Record(t, job, slotA, "2026-12-30T19:30:00Z", "2026-12-30", []map[string]any{firstGroup}, approval, nil)
		second := v2Record(t, job, slotB, "2026-12-31T19:30:00Z", "2026-12-31", []map[string]any{secondGroup}, nil, nil)
		return v2EvaluateJob(t, job, []PipelineJobJudgment{first, second}, v2Time("2026-12-30T19:20:00Z"), now, now)
	}
	base := func() map[string]any {
		g := v2ContentGroup("camping_raw_snapshot", hash1, 100)
		g["last_changed_at"] = "2026-12-30T19:30:00Z"
		g["last_changed_at_basis"] = "first observed hash"
		g["no_change_allowance_seconds"] = int64(259200)
		g["no_change_allowance_basis"] = "확정: 72h policy basis"
		g["internal_modified_at"] = "2026-12-30T00:00:00Z"
		return g
	}
	t.Run("unchanged_waiting", func(t *testing.T) {
		ev := build(t, base(), base(), hash1, 100, "2026-12-30T00:00:00Z")
		latest := v2LatestSlot(t, ev)
		if latest.State != PipelineStateHealthy || latest.Severity != PipelineSeverityOK {
			t.Fatalf("unchanged content within allowance must wait normally, got state=%s severity=%s reason=%s", latest.State, latest.Severity, latest.Reason)
		}
		if ev.Verdict.DataAdvanced != nil && *ev.Verdict.DataAdvanced {
			t.Fatalf("unchanged content must not be advanced")
		}
	})
	t.Run("hash_change_advanced", func(t *testing.T) {
		next := base()
		next["content_hash"] = hash2
		ev := build(t, base(), next, hash1, 100, "2026-12-30T00:00:00Z")
		latest := v2LatestSlot(t, ev)
		if latest.State != PipelineStateHealthy || latest.Severity != PipelineSeverityOK || ev.Verdict.DataAdvanced == nil || !*ev.Verdict.DataAdvanced {
			t.Fatalf("content hash change must advance, got state=%s severity=%s reason=%s advanced=%v", latest.State, latest.Severity, latest.Reason, ev.Verdict.DataAdvanced)
		}
	})
	t.Run("internal_modified_regression", func(t *testing.T) {
		next := base()
		next["content_hash"] = hash2
		next["internal_modified_at"] = "2026-12-29T00:00:00Z"
		ev := build(t, base(), next, hash1, 100, "2026-12-30T00:00:00Z")
		latest := v2LatestSlot(t, ev)
		if latest.State != PipelineStateDataDateStalled || latest.Severity != PipelineSeverityCritical {
			t.Fatalf("earlier internal modified time must be regression critical, got state=%s severity=%s reason=%s", latest.State, latest.Severity, latest.Reason)
		}
	})
	t.Run("row_count_drop_without_sharp_drop_advances", func(t *testing.T) {
		next := base()
		next["row_count"] = int64(80)
		ev := build(t, base(), next, hash1, 100, "2026-12-30T00:00:00Z")
		latest := v2LatestSlot(t, ev)
		if latest.State != PipelineStateHealthy || latest.Severity != PipelineSeverityOK {
			t.Fatalf("row count decrease with sharp_drop=false is content change, got state=%s severity=%s reason=%s", latest.State, latest.Severity, latest.Reason)
		}
		if ev.Verdict.DataAdvanced == nil || !*ev.Verdict.DataAdvanced {
			t.Fatalf("row count decrease with sharp_drop=false must count as content change")
		}
	})
	t.Run("row_count_drop_sharp_drop_priority", func(t *testing.T) {
		next := base()
		next["row_count"] = int64(10)
		next["content_hash"] = hash2
		ev := build(t, base(), next, hash1, 100, "2026-12-30T00:00:00Z")
		// override collection quality on the second record by re-parsing with sharp drop true
		raw := v2TestRecordJSON(t, job, slotB, "2026-12-31T19:30:00Z", "2026-12-31", []map[string]any{next}, map[string]any{
			"data": map[string]any{"row_count_sharp_drop": true},
		})
		second := mustParseV2Record(t, raw)
		approval := v2Approval(t, job, slotA, "2026-12-30", []map[string]any{
			v2ApprovalGroupForContent(base(), hash1, 100, "2026-12-30T00:00:00Z"),
		})
		first := v2Record(t, job, slotA, "2026-12-30T19:30:00Z", "2026-12-30", []map[string]any{base()}, approval, nil)
		ev = v2EvaluateJob(t, job, []PipelineJobJudgment{first, second}, v2Time("2026-12-30T19:20:00Z"), now, now)
		latest := v2LatestSlot(t, ev)
		if latest.Reason != "row_count_sharp_drop" || latest.Severity != PipelineSeverityCritical {
			t.Fatalf("sharp drop must take priority as critical row_count_sharp_drop, got state=%s severity=%s reason=%s", latest.State, latest.Severity, latest.Reason)
		}
	})
	_ = hash3
}

func TestPipelineJobV2ContentOldHashReturnStillAdvanced(t *testing.T) {
	job := "camping_gocamping_raw_collection"
	hash1 := strings.Repeat("1", 64)
	hash2 := strings.Repeat("2", 64)
	slotA, slotB, slotC := "20261229T1920Z", "20261230T1920Z", "20261231T1920Z"
	mk := func(hash string) map[string]any {
		g := v2ContentGroup("camping_raw_snapshot", hash, 100)
		g["last_changed_at"] = "2026-12-29T19:30:00Z"
		g["last_changed_at_basis"] = "observed"
		g["no_change_allowance_seconds"] = int64(259200)
		g["no_change_allowance_basis"] = "확정: policy"
		g["internal_modified_at"] = "2026-12-29T00:00:00Z"
		return g
	}
	gA := mk(hash1)
	approval := v2Approval(t, job, slotA, "2026-12-29", []map[string]any{
		v2ApprovalGroupForContent(gA, strings.Repeat("0", 64), 100, "2026-12-28T00:00:00Z"),
	})
	first := v2Record(t, job, slotA, "2026-12-29T19:30:00Z", "2026-12-29", []map[string]any{gA}, approval, nil)
	second := v2Record(t, job, slotB, "2026-12-30T19:30:00Z", "2026-12-30", []map[string]any{mk(hash2)}, nil, nil)
	third := v2Record(t, job, slotC, "2026-12-31T19:30:00Z", "2026-12-31", []map[string]any{mk(hash1)}, nil, nil)
	now := v2Time("2026-12-31T19:40:00Z")
	ev := v2EvaluateJob(t, job, []PipelineJobJudgment{first, second, third}, v2Time("2026-12-29T19:20:00Z"), now, now)
	latest := v2LatestSlot(t, ev)
	if latest.State != PipelineStateHealthy || latest.Severity != PipelineSeverityOK {
		t.Fatalf("return to older observed hash must remain content advancement, got state=%s severity=%s reason=%s", latest.State, latest.Severity, latest.Reason)
	}
	if ev.Verdict.DataAdvanced == nil || !*ev.Verdict.DataAdvanced {
		t.Fatalf("return to older observed hash must still be advanced: %+v", latest)
	}
}

func TestPipelineJobV2CollectionQualityPriority(t *testing.T) {
	job := "camping_gocamping_raw_collection"
	slotA, slotB := "20261230T1920Z", "20261231T1920Z"
	hash1 := strings.Repeat("1", 64)
	hash2 := strings.Repeat("2", 64)
	base := func(hash string) map[string]any {
		g := v2ContentGroup("camping_raw_snapshot", hash, 100)
		g["no_change_allowance_seconds"] = int64(259200)
		g["no_change_allowance_basis"] = "확정: policy"
		return g
	}
	approval := v2Approval(t, job, slotA, "2026-12-30", []map[string]any{
		v2ApprovalGroupForContent(base(hash1), strings.Repeat("0", 64), 100, "2026-12-28T00:00:00Z"),
	})
	first := v2Record(t, job, slotA, "2026-12-30T19:30:00Z", "2026-12-30", []map[string]any{base(hash1)}, approval, nil)
	now := v2Time("2026-12-31T19:40:00Z")
	cases := []struct {
		name       string
		overrides  map[string]any
		wantState  string
		wantSev    string
		wantReason string
	}{
		{name: "failed", overrides: map[string]any{"collection_status": "failed", "collection_complete": false}, wantState: PipelineStateProjectionStalled, wantSev: PipelineSeverityCritical, wantReason: "collection_failed"},
		{name: "partial", overrides: map[string]any{"collection_status": "partial", "collection_complete": false}, wantState: PipelineStateProjectionStalled, wantSev: PipelineSeverityCritical, wantReason: "collection_incomplete"},
		{name: "incomplete", overrides: map[string]any{"collection_complete": false, "collection_status": "complete"}, wantState: PipelineStateProjectionStalled, wantSev: PipelineSeverityCritical, wantReason: "collection_incomplete"},
		{name: "sharp_drop_true", overrides: map[string]any{"row_count_sharp_drop": true}, wantState: PipelineStateProjectionStalled, wantSev: PipelineSeverityCritical, wantReason: "row_count_sharp_drop"},
		{name: "sharp_drop_null", overrides: map[string]any{"row_count_sharp_drop": nil}, wantState: PipelineStateUnknown, wantSev: PipelineSeverityUnknown, wantReason: "row_count_drop_unknown"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw := v2TestRecordJSON(t, job, slotB, "2026-12-31T19:30:00Z", "2026-12-31", []map[string]any{base(hash2)}, map[string]any{"data": tc.overrides})
			second := mustParseV2Record(t, raw)
			ev := v2EvaluateJob(t, job, []PipelineJobJudgment{first, second}, v2Time("2026-12-30T19:20:00Z"), now, now)
			latest := v2LatestSlot(t, ev)
			if latest.State != tc.wantState || latest.Severity != tc.wantSev || latest.Reason != tc.wantReason {
				t.Fatalf("quality priority: got state=%s severity=%s reason=%s, want %s/%s/%s", latest.State, latest.Severity, latest.Reason, tc.wantState, tc.wantSev, tc.wantReason)
			}
		})
	}
}

func TestPipelineJobV2BaselineApprovalBinding(t *testing.T) {
	job := "kosis_industry_collection"
	slot := "20261230T0000Z"
	g := v2DateGroup("kosis_monthly", "month", "2026-10")
	g["expected_max_date"] = "2026-10"
	g["expected_basis"] = "slot KST month minus 2 months"
	approval := v2Approval(t, job, slot, "2026-12-30", []map[string]any{
		v2ApprovalGroupForDate(g, "2026-10"),
	})
	now := v2Time("2026-12-30T01:00:00Z")

	t.Run("matching approval", func(t *testing.T) {
		rec := v2Record(t, job, slot, "2026-12-30T00:10:00Z", "2026-12-30", []map[string]any{g}, approval, nil)
		ev := v2EvaluateJob(t, job, []PipelineJobJudgment{rec}, v2Time("2026-12-30T00:00:00Z"), now, now)
		latest := v2LatestSlot(t, ev)
		if latest.State != PipelineStateHealthy || latest.Severity != PipelineSeverityOK {
			t.Fatalf("matching same-date approval is normal waiting, got state=%s severity=%s reason=%s", latest.State, latest.Severity, latest.Reason)
		}
	})
	t.Run("missing approval", func(t *testing.T) {
		rec := v2Record(t, job, slot, "2026-12-30T00:10:00Z", "2026-12-30", []map[string]any{g}, nil, nil)
		ev := v2EvaluateJob(t, job, []PipelineJobJudgment{rec}, v2Time("2026-12-30T00:00:00Z"), now, now)
		latest := v2LatestSlot(t, ev)
		if latest.State != PipelineStateUnknown || latest.Reason != "data_date_baseline_missing" {
			t.Fatalf("missing first-slot approval must be data_date_baseline_missing unknown, got state=%s reason=%s", latest.State, latest.Reason)
		}
	})
	t.Run("mismatched approval hash", func(t *testing.T) {
		bad := v2Approval(t, job, slot, "2026-12-30", []map[string]any{
			v2ApprovalGroupForDate(g, "2026-10"),
		})
		bad["approval_sha256"] = strings.Repeat("f", 64)
		rec := v2Record(t, job, slot, "2026-12-30T00:10:00Z", "2026-12-30", []map[string]any{g}, bad, nil)
		ev := v2EvaluateJob(t, job, []PipelineJobJudgment{rec}, v2Time("2026-12-30T00:00:00Z"), now, now)
		latest := v2LatestSlot(t, ev)
		if latest.State != PipelineStateUnknown || latest.Reason != "data_date_baseline_missing" {
			t.Fatalf("bad approval hash must be data_date_baseline_missing unknown, got state=%s reason=%s", latest.State, latest.Reason)
		}
	})
}

func TestPipelineJobV2MultiGroupWorstAndUnits(t *testing.T) {
	job := "ecos_macro_collection"
	slotA, slotB := "20261230T1000Z", "20261231T1000Z"
	now := v2Time("2026-12-31T13:00:01Z")
	mkGroups := func(dayValue, monthValue string, dueAt any) []map[string]any {
		day := v2DateGroup("ecos_daily", "day", dayValue)
		day["expected_max_date"] = "2026-12-31"
		day["expected_basis"] = "daily series schedule"
		day["expected_due_at"] = dueAt
		day["expected_due_grace_seconds"] = int64(3600)
		day["expected_due_basis"] = "daily publication cutoff"
		month := v2DateGroup("ecos_monthly", "month", monthValue)
		month["expected_max_date"] = "2026-12"
		month["expected_basis"] = "monthly series schedule"
		month["expected_due_at"] = dueAt
		month["expected_due_grace_seconds"] = int64(3600)
		month["expected_due_basis"] = "monthly publication cutoff"
		return []map[string]any{day, month}
	}
	gA := mkGroups("2026-12-30", "2026-11", "2026-12-31T12:00:00Z")
	approval := v2Approval(t, job, slotA, "2026-12-30", []map[string]any{
		v2ApprovalGroupForDate(gA[0], "2026-12-30"),
		v2ApprovalGroupForDate(gA[1], "2026-11"),
	})
	first := v2Record(t, job, slotA, "2026-12-30T10:10:00Z", "2026-12-30", gA, approval, nil)
	gB := mkGroups("2026-12-31", "2026-11", "2026-12-31T12:00:00Z")
	second := v2Record(t, job, slotB, "2026-12-31T10:10:00Z", "2026-12-31", gB, nil, nil)
	ev := v2EvaluateJob(t, job, []PipelineJobJudgment{first, second}, v2Time("2026-12-30T10:00:00Z"), now, now)
	latest := v2LatestSlot(t, ev)
	if latest.State != PipelineStateDataDateStalled || latest.Severity != PipelineSeverityWarn {
		t.Fatalf("advancing day group must not hide delayed month group; got state=%s severity=%s verdict=%s reason=%s", latest.State, latest.Severity, latest.Verdict, latest.Reason)
	}

	t.Run("unit mismatch unknown", func(t *testing.T) {
		badGroup := v2DateGroup("ecos_daily", "month", "2026-10")
		badApproval := v2Approval(t, job, slotA, "2026-12-30", []map[string]any{
			v2ApprovalGroupForDate(badGroup, "2026-10"),
		})
		// approval unit month matches group, but prior baseline unit is recorded as month; change current unit in a later slot must be unknown
		firstRec := v2Record(t, job, slotA, "2026-12-30T10:10:00Z", "2026-12-30", []map[string]any{badGroup}, badApproval, nil)
		monthGroup := v2DateGroup("ecos_daily", "day", "2026-12-31")
		secondRec := v2Record(t, job, slotB, "2026-12-31T10:10:00Z", "2026-12-31", []map[string]any{monthGroup}, nil, nil)
		ev := v2EvaluateJob(t, job, []PipelineJobJudgment{firstRec, secondRec}, v2Time("2026-12-30T10:00:00Z"), now, now)
		latest := v2LatestSlot(t, ev)
		if latest.State != PipelineStateUnknown || latest.Severity != PipelineSeverityUnknown {
			t.Fatalf("changed unit for same group must be unknown, got state=%s severity=%s reason=%s", latest.State, latest.Severity, latest.Reason)
		}
	})
	t.Run("malformed date unknown", func(t *testing.T) {
		bad := v2DateGroup("ecos_bad", "month", "2026-1")
		rec := v2Record(t, job, slotA, "2026-12-30T10:10:00Z", "2026-12-30", []map[string]any{bad}, nil, nil)
		ev := v2EvaluateJob(t, job, []PipelineJobJudgment{rec}, v2Time("2026-12-30T10:00:00Z"), now, now)
		latest := v2LatestSlot(t, ev)
		if latest.State != PipelineStateUnknown || latest.Severity != PipelineSeverityUnknown {
			t.Fatalf("malformed date must be unknown, got state=%s severity=%s reason=%s", latest.State, latest.Severity, latest.Reason)
		}
	})
}

func TestPipelineJobV1RecordCannotProvideV2DateBaseline(t *testing.T) {
	job := "kosis_industry_collection"
	mk := func(slot, observed, asOf string) []byte {
		raw := map[string]any{
			"schema":          "datapan.job-judgment/v1",
			"judgment_id":     "v1-" + slot,
			"job":             job,
			"flow_name":       job + "-flow",
			"deployment_name": job + "-deployment",
			"domain":          "macro",
			"slot":            slot,
			"observed_at":     observed,
			"verdict":         "applied",
			"execution": map[string]any{
				"flow_run_id":    "run-v1-" + slot,
				"state_name":     "Completed",
				"state_type":     "COMPLETED",
				"outcome":        "success",
				"scheduled_for":  slotTimestampRFC3339(slot),
				"started_at":     observed,
				"ended_at":       observed,
				"auto_scheduled": true,
			},
			"storage": map[string]any{
				"status":           "verified",
				"receipt_kind":     "publish",
				"receipt_sha256":   strings.Repeat("a", 64),
				"stored_at":        observed,
				"rows":             int64(100),
				"location_class":   "hf_dataset",
				"expected_outputs": int64(1),
				"complete_outputs": int64(1),
				"zero_row_outputs": int64(0),
			},
			"data": map[string]any{
				"as_of":       asOf,
				"as_of_basis": "manifest.asof",
				"row_count":   int64(100),
			},
			"schedule": map[string]any{
				"cron":              "0 9 28-31 * *",
				"timezone":          "Asia/Seoul",
				"approved_state":    "active",
				"deployment_paused": false,
				"schedule_active":   true,
				"lifecycle":         "activated",
				"activated_at":      "2026-12-23T07:21:00Z",
			},
			"validity": map[string]any{
				"freshness_valid_until": "2027-01-06T00:00:00Z",
				"grace_seconds":         int64(0),
				"next_scheduled_at":     nil,
			},
		}
		encoded, err := json.Marshal(raw)
		if err != nil {
			t.Fatalf("marshal v1 judgment: %v", err)
		}
		return encoded
	}
	v1Record := mustParseV2Record(t, mk("20261230T0000Z", "2026-12-30T00:10:00Z", "2026-12-30"))
	group := v2DateGroup("kosis_monthly", "month", "2026-10")
	group["expected_max_date"] = "2026-10"
	group["expected_basis"] = "slot KST month minus 2 months"
	nextRecord := v2Record(t, job, "20261231T0000Z", "2026-12-31T00:10:00Z", "2026-12-31", []map[string]any{group}, nil, nil)
	now := v2Time("2026-12-31T01:00:00Z")
	ev := v2EvaluateJob(t, job, []PipelineJobJudgment{v1Record, nextRecord}, v2Time("2026-12-30T00:00:00Z"), now, now)
	latest := v2LatestSlot(t, ev)
	if latest.State != PipelineStateUnknown || latest.Severity != PipelineSeverityUnknown || latest.Reason != "data_date_baseline_missing" {
		t.Fatalf("v1 record must not provide a v2 date baseline, got state=%s severity=%s verdict=%s reason=%s", latest.State, latest.Severity, latest.Verdict, latest.Reason)
	}
}

func TestPipelineJobV2InvalidRecordsAreUnknown(t *testing.T) {
	job := "kosis_industry_collection"
	now := v2Time("2026-12-31T01:00:00Z")
	cases := []struct {
		name   string
		groups []map[string]any
	}{
		{name: "empty_groups", groups: []map[string]any{}},
		{name: "duplicate_group_key", groups: []map[string]any{
			v2DateGroup("dup", "month", "2026-10"),
			v2DateGroup("dup", "month", "2026-10"),
		}},
		{name: "invalid_mode", groups: []map[string]any{func() map[string]any {
			g := v2DateGroup("g", "month", "2026-10")
			g["mode"] = "unknown_mode"
			return g
		}()}},
		{name: "empty_last_changed_basis", groups: []map[string]any{func() map[string]any {
			g := v2DateGroup("g", "month", "2026-10")
			g["last_changed_at_basis"] = ""
			return g
		}()}},
		{name: "null_max_data_date", groups: []map[string]any{func() map[string]any {
			g := v2DateGroup("g", "month", "2026-10")
			g["max_data_date"] = nil
			return g
		}()}},
		{name: "invalid_content_hash", groups: []map[string]any{func() map[string]any {
			g := v2ContentGroup("g", "not-a-hash", 100)
			g["content_basis"] = "basis"
			return g
		}()}},
		{name: "empty_content_basis", groups: []map[string]any{func() map[string]any {
			g := v2ContentGroup("g", strings.Repeat("1", 64), 100)
			g["content_basis"] = ""
			return g
		}()}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := v2Record(t, job, "20261230T0000Z", "2026-12-30T00:10:00Z", "2026-12-30", tc.groups, nil, nil)
			ev := v2EvaluateJob(t, job, []PipelineJobJudgment{rec}, v2Time("2026-12-30T00:00:00Z"), now, now)
			latest := v2LatestSlot(t, ev)
			if latest.State != PipelineStateUnknown || latest.Severity != PipelineSeverityUnknown {
				t.Fatalf("%s must be unknown, got state=%s severity=%s reason=%s", tc.name, latest.State, latest.Severity, latest.Reason)
			}
		})
	}
	_ = now
}

func TestPipelineJobV2ContentNullModifiedTimeDoesNotInferRegression(t *testing.T) {
	job := "camping_gocamping_raw_collection"
	slotA, slotB := "20261230T1920Z", "20261231T1920Z"
	hash1 := strings.Repeat("1", 64)
	base := func(modified any) map[string]any {
		g := v2ContentGroup("camping_raw_snapshot", hash1, 100)
		g["internal_modified_at"] = modified
		g["last_changed_at"] = "2026-12-30T19:30:00Z"
		g["last_changed_at_basis"] = "observed"
		g["no_change_allowance_seconds"] = int64(259200)
		g["no_change_allowance_basis"] = "확정: policy"
		return g
	}
	firstGroup := base(nil)
	approval := v2Approval(t, job, slotA, "2026-12-30", []map[string]any{
		v2ApprovalGroupForContent(firstGroup, hash1, 100, "2026-12-30T00:00:00Z"),
	})
	first := v2Record(t, job, slotA, "2026-12-30T19:30:00Z", "2026-12-30", []map[string]any{firstGroup}, approval, nil)
	second := v2Record(t, job, slotB, "2026-12-31T19:30:00Z", "2026-12-31", []map[string]any{base("2026-12-29T00:00:00Z")}, nil, nil)
	now := v2Time("2026-12-31T19:40:00Z")
	ev := v2EvaluateJob(t, job, []PipelineJobJudgment{first, second}, v2Time("2026-12-30T19:20:00Z"), now, now)
	latest := v2LatestSlot(t, ev)
	if latest.State == PipelineStateDataDateStalled || latest.Reason == v2ReasonDataDateRegressed {
		t.Fatalf("null previous internal modified time must not infer regression: %+v", latest)
	}
	if latest.State != PipelineStateHealthy || latest.Severity != PipelineSeverityOK {
		t.Fatalf("changed content with null side must be normal advancement, got state=%s severity=%s reason=%s", latest.State, latest.Severity, latest.Reason)
	}
}

func TestPipelineJobV2ZeroAllowanceConfirmedIsValid(t *testing.T) {
	job := "kosis_industry_collection"
	slotA, slotB := "20261230T0000Z", "20261231T0000Z"
	group := func() map[string]any {
		g := v2DateGroup("kosis_monthly", "month", "2026-10")
		g["last_changed_at"] = "2026-12-28T00:00:00Z"
		g["last_changed_at_basis"] = "observed unchanged"
		g["no_change_allowance_seconds"] = int64(0)
		g["no_change_allowance_basis"] = "확정: zero allowance policy"
		return g
	}
	gA := group()
	approval := v2Approval(t, job, slotA, "2026-12-30", []map[string]any{
		v2ApprovalGroupForDate(gA, "2026-10"),
	})
	first := v2Record(t, job, slotA, "2026-12-30T00:10:00Z", "2026-12-30", []map[string]any{gA}, approval, nil)
	second := v2Record(t, job, slotB, "2026-12-31T00:10:00Z", "2026-12-31", []map[string]any{group()}, nil, nil)
	now := v2Time("2026-12-31T01:00:00Z")
	ev := v2EvaluateJob(t, job, []PipelineJobJudgment{first, second}, v2Time("2026-12-30T00:00:00Z"), now, now)
	latest := v2LatestSlot(t, ev)
	if latest.State != PipelineStateDataDateStalled || latest.Severity != PipelineSeverityWarn || latest.Reason != v2ReasonPublicationOverdue {
		t.Fatalf("confirmed zero allowance must be valid and overdue after time passes, got state=%s severity=%s reason=%s", latest.State, latest.Severity, latest.Reason)
	}
}

func TestPipelineJobV2UnknownEnvelopeNotLighterThanWarning(t *testing.T) {
	job := "ecos_macro_collection"
	slotA, slotB := "20261230T1000Z", "20261231T1000Z"
	mkDay := func(value string, withDue bool) map[string]any {
		g := v2DateGroup("ecos_daily", "day", value)
		g["expected_max_date"] = "2027-01-01"
		g["expected_basis"] = "daily schedule"
		if withDue {
			g["expected_due_at"] = "2026-12-31T10:00:00Z"
			g["expected_due_grace_seconds"] = int64(60)
			g["expected_due_basis"] = "publication cutoff"
		}
		return g
	}
	mkMonth := func(value string) map[string]any {
		g := v2DateGroup("ecos_monthly", "month", value)
		g["expected_max_date"] = "2026-12"
		g["expected_basis"] = "monthly schedule"
		return g
	}
	gA := []map[string]any{mkDay("2026-12-30", false), mkMonth("2026-11")}
	// First slot approval is valid and establishes both group baselines.
	approval := v2Approval(t, job, slotA, "2026-12-30", []map[string]any{
		v2ApprovalGroupForDate(mkDay("2026-12-30", false), "2026-12-30"),
		v2ApprovalGroupForDate(mkMonth("2026-11"), "2026-11"),
	})
	first := v2Record(t, job, slotA, "2026-12-30T10:10:00Z", "2026-12-30", gA, approval, nil)
	gB := []map[string]any{mkDay("2026-12-30", true), mkMonth("2026-11")}
	second := v2Record(t, job, slotB, "2026-12-31T10:10:00Z", "2026-12-31", gB, nil, nil)
	now := v2Time("2026-12-31T13:00:00Z")
	ev := v2EvaluateJob(t, job, []PipelineJobJudgment{first, second}, v2Time("2026-12-30T10:00:00Z"), now, now)
	latest := v2LatestSlot(t, ev)
	if latest.State != PipelineStateUnknown || latest.Severity != PipelineSeverityUnknown {
		t.Fatalf("unknown group result must not be outranked by warning, got state=%s severity=%s reason=%s", latest.State, latest.Severity, latest.Reason)
	}
}

func TestPipelineJobV2PublicReasonMappingUsesExistingPublicVocabulary(t *testing.T) {
	cases := []struct {
		name       string
		internal   string
		verdict    string
		state      string
		severity   string
		wantPublic string
	}{
		{
			name:       "publication_waiting",
			internal:   v2ReasonPublicationWaiting,
			verdict:    pipelineVerdictHealthy,
			state:      PipelineStateHealthy,
			severity:   PipelineSeverityOK,
			wantPublic: "healthy",
		},
		{
			name:       "publication_overdue",
			internal:   v2ReasonPublicationOverdue,
			verdict:    pipelineVerdictDataDateStalled,
			state:      PipelineStateDataDateStalled,
			severity:   PipelineSeverityWarn,
			wantPublic: "data_date_stalled_warn",
		},
		{
			name:       "data_date_regressed",
			internal:   v2ReasonDataDateRegressed,
			verdict:    pipelineVerdictDataDateStalled,
			state:      PipelineStateDataDateStalled,
			severity:   PipelineSeverityCritical,
			wantPublic: "data_date_stalled",
		},
		{
			name:       "collection_failed",
			internal:   v2ReasonCollectionFailed,
			verdict:    pipelineVerdictExecutionFailed,
			state:      PipelineStateProjectionStalled,
			severity:   PipelineSeverityCritical,
			wantPublic: "execution_failed",
		},
		{
			name:       "collection_incomplete",
			internal:   v2ReasonCollectionIncompat,
			verdict:    pipelineVerdictExecutionSucceededIncompleteOutputs,
			state:      PipelineStateProjectionStalled,
			severity:   PipelineSeverityCritical,
			wantPublic: "incomplete_expected_outputs",
		},
		{
			name:       "row_count_sharp_drop",
			internal:   v2ReasonRowCountSharpDrop,
			verdict:    pipelineVerdictExecutionSucceededIncompleteOutputs,
			state:      PipelineStateProjectionStalled,
			severity:   PipelineSeverityCritical,
			wantPublic: "incomplete_expected_outputs",
		},
		{
			name:       "row_count_drop_unknown",
			internal:   v2ReasonRowCountDropUnknown,
			verdict:    pipelineVerdictExecutionUnknown,
			state:      PipelineStateUnknown,
			severity:   PipelineSeverityUnknown,
			wantPublic: "storage_completeness_unknown",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			restore := withReceiptHeartbeatRoster(t, "peti_disclosure")
			defer restore()
			now := v2Time("2027-01-04T09:00:00Z")
			ev := pipelineJobEvaluation{
				Job:    "peti_disclosure",
				Domain: "assembly",
				Verdict: pipelineJobVerdict{
					Verdict:  tc.verdict,
					State:    tc.state,
					Severity: tc.severity,
					Reason:   tc.internal,
				},
			}
			status := buildPipelineDomainStatus("assembly", map[string]pipelineJobEvaluation{"peti_disclosure": ev}, now)
			if status.State != tc.state || status.Severity != tc.severity {
				t.Fatalf("public state/severity changed: got %s/%s want %s/%s", status.State, status.Severity, tc.state, tc.severity)
			}
			if status.Reason != tc.wantPublic {
				t.Fatalf("public reason=%s want existing public reason %s (internal %s)", status.Reason, tc.wantPublic, tc.internal)
			}
			if status.Reason == tc.internal {
				t.Fatalf("internal v2 reason %s leaked to public status", tc.internal)
			}
			if got := pipelinePublicReason(tc.internal); got != tc.wantPublic {
				t.Fatalf("pipelinePublicReason(%s)=%s want %s", tc.internal, got, tc.wantPublic)
			}
			_, _, publicReason, _ := ev.publicStatus()
			if publicReason != tc.wantPublic {
				t.Fatalf("publicStatus reason=%s want %s", publicReason, tc.wantPublic)
			}
		})
	}
}

func v2PublicDomainStatus(t *testing.T, doc PipelineFreshnessStatusDocument, domain string) PipelineDomainStatus {
	t.Helper()
	for _, entry := range doc.Domains {
		if entry.Domain == domain {
			return entry
		}
	}
	t.Fatalf("public status missing domain %s: %+v", domain, doc.Domains)
	return PipelineDomainStatus{}
}

func assertNoV2InternalReasonInPublicJSON(t *testing.T, doc PipelineFreshnessStatusDocument) {
	t.Helper()
	raw, err := json.Marshal(doc)
	if err != nil {
		t.Fatalf("marshal public status: %v", err)
	}
	for _, reason := range []string{
		v2ReasonPublicationWaiting,
		v2ReasonPublicationOverdue,
		v2ReasonDataDateRegressed,
		v2ReasonCollectionFailed,
		v2ReasonCollectionIncompat,
		v2ReasonRowCountSharpDrop,
		v2ReasonRowCountDropUnknown,
	} {
		if strings.Contains(string(raw), `"`+reason+`"`) {
			t.Fatalf("public status JSON leaked internal v2 reason %s: %s", reason, raw)
		}
	}
}

func TestPipelineJobV2PublicResponseReasonsStayLegacy(t *testing.T) {
	const (
		job      = "peti_disclosure"
		slot     = "20270103T1600Z"
		observed = "2027-01-03T16:10:00Z"
		asOf     = "2027-01-03"
	)
	buildRecord := func(t *testing.T, dueAt string, grace int64, overrides map[string]any) PipelineJobJudgment {
		t.Helper()
		group := v2DateGroup("peti_dataset", "day", "2027-01-02")
		group["expected_max_date"] = "2027-01-03"
		group["expected_basis"] = "weekly fixture expected day"
		group["expected_due_at"] = dueAt
		group["expected_due_grace_seconds"] = grace
		group["expected_due_basis"] = "fixture publication cutoff"
		approval := v2Approval(t, job, slot, asOf, []map[string]any{
			v2ApprovalGroupForDate(group, "2027-01-02"),
		})
		return v2Record(t, job, slot, observed, asOf, []map[string]any{group}, approval, overrides)
	}
	now := v2Time("2027-01-04T09:00:00Z")
	from := now.Add(-pipelineJobStatusLookback)

	t.Run("publication_waiting_maps_to_healthy", func(t *testing.T) {
		restore := withReceiptHeartbeatRoster(t, job)
		defer restore()
		record := buildRecord(t, "2027-01-05T00:00:00Z", int64(3600), nil)
		ev := v2EvaluateJob(t, job, []PipelineJobJudgment{record}, from, now, now)
		if latest := v2LatestSlot(t, ev); latest.Reason != v2ReasonPublicationWaiting {
			t.Fatalf("internal latest reason=%s want %s", latest.Reason, v2ReasonPublicationWaiting)
		}
		doc := EvaluatePipelineJobFreshness([]PipelineJobJudgment{record}, nil, now)
		validateStatusDocument(t, doc)
		assertNoV2InternalReasonInPublicJSON(t, doc)
		domain := v2PublicDomainStatus(t, doc, "assembly")
		if domain.State != PipelineStateHealthy || domain.Severity != PipelineSeverityOK || domain.Reason != "healthy" {
			t.Fatalf("public waiting status=%+v want healthy/ok/healthy", domain)
		}
		if gate := EvaluatePipelineReleaseGate(doc, []string{"assembly"}); !gate.GatePassed {
			t.Fatalf("public waiting gate=%+v want passed", gate)
		}
		if payload, ok := BuildPipelineWebhookAlert(doc); ok {
			t.Fatalf("public waiting status must not alert: %+v", payload)
		}
	})

	t.Run("publication_overdue_maps_to_warn_data_date_stalled", func(t *testing.T) {
		restore := withReceiptHeartbeatRoster(t, job)
		defer restore()
		record := buildRecord(t, "2027-01-03T15:00:00Z", int64(3600), nil)
		ev := v2EvaluateJob(t, job, []PipelineJobJudgment{record}, from, now, now)
		if latest := v2LatestSlot(t, ev); latest.Reason != v2ReasonPublicationOverdue {
			t.Fatalf("internal latest reason=%s want %s", latest.Reason, v2ReasonPublicationOverdue)
		}
		doc := EvaluatePipelineJobFreshness([]PipelineJobJudgment{record}, nil, now)
		validateStatusDocument(t, doc)
		assertNoV2InternalReasonInPublicJSON(t, doc)
		domain := v2PublicDomainStatus(t, doc, "assembly")
		if domain.State != PipelineStateDataDateStalled || domain.Severity != PipelineSeverityWarn || domain.Reason != "data_date_stalled_warn" {
			t.Fatalf("public overdue status=%+v want data_date_stalled/warn/data_date_stalled_warn", domain)
		}
		gate := EvaluatePipelineReleaseGate(doc, []string{"assembly"})
		if gate.GatePassed || gate.DataAxis.Reasons["assembly"] != "data_date_stalled:data_date_stalled_warn" {
			t.Fatalf("public overdue gate=%+v want blocked with existing reason", gate)
		}
		payload, ok := BuildPipelineWebhookAlert(doc)
		if !ok {
			t.Fatal("public overdue status must build webhook alert")
		}
		if strings.Contains(payload.Text, v2ReasonPublicationOverdue) || !strings.Contains(payload.Text, "data_date_stalled_warn") {
			t.Fatalf("public overdue alert leaked internal reason or missed mapped reason: %q", payload.Text)
		}
	})

	t.Run("collection_failed_maps_to_execution_failed", func(t *testing.T) {
		restore := withReceiptHeartbeatRoster(t, job)
		defer restore()
		record := buildRecord(t, "2027-01-05T00:00:00Z", int64(3600), map[string]any{
			"data": map[string]any{"collection_status": "failed", "collection_complete": false},
		})
		ev := v2EvaluateJob(t, job, []PipelineJobJudgment{record}, from, now, now)
		if latest := v2LatestSlot(t, ev); latest.Reason != v2ReasonCollectionFailed {
			t.Fatalf("internal latest reason=%s want %s", latest.Reason, v2ReasonCollectionFailed)
		}
		doc := EvaluatePipelineJobFreshness([]PipelineJobJudgment{record}, nil, now)
		validateStatusDocument(t, doc)
		assertNoV2InternalReasonInPublicJSON(t, doc)
		domain := v2PublicDomainStatus(t, doc, "assembly")
		if domain.State != PipelineStateProjectionStalled || domain.Severity != PipelineSeverityCritical || domain.Reason != "execution_failed" {
			t.Fatalf("public collection failure status=%+v want projection_stalled/critical/execution_failed", domain)
		}
		gate := EvaluatePipelineReleaseGate(doc, []string{"assembly"})
		if gate.GatePassed || gate.DataAxis.Reasons["assembly"] != "projection_stalled:execution_failed" {
			t.Fatalf("public collection failure gate=%+v want blocked with existing reason", gate)
		}
		payload, ok := BuildPipelineWebhookAlert(doc)
		if !ok {
			t.Fatal("public collection failure status must build webhook alert")
		}
		if strings.Contains(payload.Text, v2ReasonCollectionFailed) || !strings.Contains(payload.Text, "execution_failed") {
			t.Fatalf("public collection failure alert leaked internal reason or missed mapped reason: %q", payload.Text)
		}
	})
}

func TestPipelineJobV2DailyConsecutiveSlotsSameMaxDateWaitingAndOverdue(t *testing.T) {
	const job = "ecos_macro_collection"
	slots := []string{"20261230T1000Z", "20261231T1000Z", "20270101T1000Z"}
	observed := []string{"2026-12-30T10:10:00Z", "2026-12-31T10:10:00Z", "2027-01-01T10:10:00Z"}
	asOf := []string{"2026-12-30", "2026-12-31", "2027-01-01"}
	build := func(t *testing.T, dueAt, now string) (pipelineJobEvaluation, PipelineDomainStatus) {
		t.Helper()
		group := func() map[string]any {
			g := v2DateGroup("ecos_daily", "day", "2026-12-30")
			g["last_changed_at"] = "2026-12-30T10:10:00Z"
			g["last_changed_at_basis"] = "first observed value for this key"
			g["expected_max_date"] = "2027-01-02"
			g["expected_basis"] = "daily fixture expected day"
			g["expected_due_at"] = dueAt
			g["expected_due_grace_seconds"] = int64(3600)
			g["expected_due_basis"] = "fixture publication deadline"
			return g
		}
		firstGroup := group()
		approval := v2Approval(t, job, slots[0], asOf[0], []map[string]any{
			v2ApprovalGroupForDate(firstGroup, "2026-12-30"),
		})
		records := []PipelineJobJudgment{
			v2Record(t, job, slots[0], observed[0], asOf[0], []map[string]any{firstGroup}, approval, nil),
		}
		for i := 1; i < len(slots); i++ {
			records = append(records, v2Record(t, job, slots[i], observed[i], asOf[i], []map[string]any{group()}, nil, nil))
		}
		nowTime := v2Time(now)
		ev := v2EvaluateJob(t, job, records, v2Time("2026-12-30T10:00:00Z"), nowTime, nowTime)
		domain := pipelineScheduledJobDefinitions[job].domain
		evals := map[string]pipelineJobEvaluation{}
		for _, name := range jobDefinitionsForDomain(domain) {
			if name == job {
				evals[name] = ev
			} else {
				evals[name] = pipelineJobEvaluation{Job: name, Domain: domain, Paused: true}
			}
		}
		return ev, buildPipelineDomainStatus(domain, evals, nowTime)
	}

	t.Run("before_expected_due_waits_without_advancement", func(t *testing.T) {
		ev, status := build(t, "2027-01-02T00:00:00Z", "2027-01-01T12:00:00Z")
		if len(ev.Verdict.Slots) != len(slots) {
			t.Fatalf("expected %d daily slots, got %d", len(slots), len(ev.Verdict.Slots))
		}
		for _, slot := range ev.Verdict.Slots {
			if slot.State != PipelineStateHealthy || slot.Severity != PipelineSeverityOK || slot.Reason != "publication_waiting" {
				t.Fatalf("daily unchanged max date before due must wait normally, got state=%s severity=%s reason=%s", slot.State, slot.Severity, slot.Reason)
			}
		}
		latest := v2LatestSlot(t, ev)
		if latest.State != PipelineStateHealthy || latest.Severity != PipelineSeverityOK || latest.Reason != "publication_waiting" {
			t.Fatalf("latest daily slot must be normal waiting, got state=%s severity=%s reason=%s", latest.State, latest.Severity, latest.Reason)
		}
		if ev.Verdict.DataAdvanced == nil || *ev.Verdict.DataAdvanced {
			t.Fatalf("daily unchanged max date must not be marked advanced, got %v", ev.Verdict.DataAdvanced)
		}
		if status.State != PipelineStateHealthy || status.Severity != PipelineSeverityOK || status.Reason != "healthy" {
			t.Fatalf("public daily waiting status=%s/%s/%s want healthy/ok/healthy", status.State, status.Severity, status.Reason)
		}
		if status.ContentAdvanced == nil || *status.ContentAdvanced {
			t.Fatalf("public content_advanced must be false for unchanged daily max date, got %v", status.ContentAdvanced)
		}
	})

	t.Run("past_expected_due_grace_is_data_date_stalled_warn", func(t *testing.T) {
		ev, status := build(t, "2027-01-01T10:00:00Z", "2027-01-01T12:00:00Z")
		for _, slot := range ev.Verdict.Slots {
			if slot.State != PipelineStateDataDateStalled || slot.Severity != PipelineSeverityWarn || slot.Reason != "publication_overdue" {
				t.Fatalf("daily unchanged max date past due+grace must be warn, got state=%s severity=%s reason=%s", slot.State, slot.Severity, slot.Reason)
			}
		}
		latest := v2LatestSlot(t, ev)
		if latest.State != PipelineStateDataDateStalled || latest.Severity != PipelineSeverityWarn || latest.Reason != "publication_overdue" {
			t.Fatalf("latest daily slot past due+grace must be data_date_stalled warn, got state=%s severity=%s reason=%s", latest.State, latest.Severity, latest.Reason)
		}
		if ev.Verdict.DataAdvanced == nil || *ev.Verdict.DataAdvanced {
			t.Fatalf("daily delayed max date must not be marked advanced, got %v", ev.Verdict.DataAdvanced)
		}
		if status.State != PipelineStateDataDateStalled || status.Severity != PipelineSeverityWarn || status.Reason != "data_date_stalled_warn" {
			t.Fatalf("public daily delayed status=%s/%s/%s want data_date_stalled/warn/data_date_stalled_warn", status.State, status.Severity, status.Reason)
		}
		if status.ContentAdvanced == nil || *status.ContentAdvanced {
			t.Fatalf("public content_advanced must be false for delayed daily max date, got %v", status.ContentAdvanced)
		}
	})
}
