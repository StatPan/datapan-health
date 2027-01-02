package health

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/StatPan/datapan-health/schemas"
	"github.com/jackc/pgx/v5"
)

const postgresIntegrationRelation = "dataops.pipeline_job_judgments"

func postgresJudgmentRaw(t *testing.T, judgmentID, slot string, scheduledFor, observedAt time.Time, runID, outcome, dataAsOf string, rows int64, recoveryOriginalFailureRun string) []byte {
	t.Helper()
	const job = "research_paper_collection"
	const domain = "research"
	cron := "0 6 * * *"
	if !scheduledFor.UTC().Before(pipelineResearchNewScheduleFrom) {
		cron = "23 6 * * *"
	}
	storage := map[string]any{
		"status": "verified", "receipt_kind": "publish", "receipt_sha256": "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd",
		"stored_at": observedAt.Add(-5 * time.Minute).UTC().Format(time.RFC3339), "rows": rows, "location_class": "hf_bucket",
		"expected_outputs": int64(1), "complete_outputs": int64(1), "zero_row_outputs": int64(0),
	}
	data := map[string]any{"as_of": dataAsOf, "as_of_basis": "synthetic_unit", "row_count": rows}
	execution := map[string]any{
		"flow_run_id": runID, "state_name": "Completed", "state_type": "COMPLETED", "outcome": "success",
		"scheduled_for": scheduledFor.UTC().Format(time.RFC3339), "started_at": scheduledFor.UTC().Format(time.RFC3339),
		"ended_at": scheduledFor.Add(5 * time.Minute).UTC().Format(time.RFC3339), "auto_scheduled": true,
	}
	overrides := map[string]any{
		"schema": "datapan.job-judgment/v1", "judgment_id": judgmentID, "job": job,
		"flow_name": "datapan-job-" + job, "deployment_name": job, "domain": domain, "slot": slot,
		"observed_at": observedAt.UTC().Format(time.RFC3339),
		"execution":   execution, "storage": storage, "data": data,
		"schedule": map[string]any{
			"cron": cron, "timezone": "UTC", "approved_state": "active", "deployment_paused": false,
			"schedule_active": true, "lifecycle": "activated", "activated_at": "2026-12-01T00:00:00Z",
		},
		"validity": map[string]any{
			"freshness_valid_until": "2027-01-15T00:00:00Z", "grace_seconds": int64(7200),
			"next_scheduled_at": scheduledFor.Add(24 * time.Hour).UTC().Format(time.RFC3339),
		},
	}
	if outcome != "success" {
		execution["state_name"] = "Failed"
		execution["state_type"] = "FAILED"
		execution["outcome"] = outcome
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
	if recoveryOriginalFailureRun != "" {
		overrides["recovery"] = map[string]any{
			"recovery_execution_id": runID, "original_failure_execution_id": recoveryOriginalFailureRun,
			"original_slot": slot, "stored_original_slot": slot,
		}
	}
	raw := makeJudgmentJSON(t, overrides)
	if err := schemas.ValidateJobJudgmentV1(raw); err != nil {
		t.Fatalf("postgres fixture schema invalid: %v", err)
	}
	if _, err := ParsePipelineJobJudgmentJSON(raw); err != nil {
		t.Fatalf("postgres fixture parse invalid: %v", err)
	}
	return raw
}

func postgresRealestateRaw(t *testing.T, judgmentID string, scheduledFor, observedAt time.Time, runID, dataAsOf string) []byte {
	t.Helper()
	const job = "realestate_apt_trade_collection"
	const domain = "realestate"
	slot := pipelineSlotKey(scheduledFor)
	storage := map[string]any{
		"status": "verified", "receipt_kind": "publish", "receipt_sha256": strings.Repeat("f", 64),
		"stored_at": observedAt.Add(-5 * time.Minute).UTC().Format(time.RFC3339), "rows": int64(120),
		"location_class": "hf_bucket", "expected_outputs": int64(1), "complete_outputs": int64(1), "zero_row_outputs": int64(0),
	}
	execution := map[string]any{
		"flow_run_id": runID, "state_name": "Completed", "state_type": "COMPLETED", "outcome": "success",
		"scheduled_for": scheduledFor.UTC().Format(time.RFC3339), "started_at": scheduledFor.UTC().Format(time.RFC3339),
		"ended_at": scheduledFor.Add(5 * time.Minute).UTC().Format(time.RFC3339), "auto_scheduled": true,
	}
	overrides := map[string]any{
		"schema": "datapan.job-judgment/v1", "judgment_id": judgmentID, "job": job,
		"flow_name": "datapan-job-" + job, "deployment_name": job, "domain": domain, "slot": slot,
		"observed_at": observedAt.UTC().Format(time.RFC3339),
		"execution":   execution, "storage": storage,
		"data": map[string]any{"as_of": dataAsOf, "as_of_basis": "synthetic_unit", "row_count": int64(120)},
		"schedule": map[string]any{
			"cron": "0 6 10 * *", "timezone": "UTC", "approved_state": "active", "deployment_paused": false,
			"schedule_active": true, "lifecycle": "activated", "activated_at": "2026-12-23T07:21:00Z",
		},
		"validity": map[string]any{
			"freshness_valid_until": observedAt.Add(7 * 24 * time.Hour).UTC().Format(time.RFC3339),
			"grace_seconds":         int64(7200),
			"next_scheduled_at":     scheduledFor.AddDate(0, 1, 0).UTC().Format(time.RFC3339),
		},
	}
	raw := makeJudgmentJSON(t, overrides)
	if err := schemas.ValidateJobJudgmentV1(raw); err != nil {
		t.Fatalf("postgres monthly fixture schema invalid: %v", err)
	}
	if _, err := ParsePipelineJobJudgmentJSON(raw); err != nil {
		t.Fatalf("postgres monthly fixture parse invalid: %v", err)
	}
	return raw
}

func postgresRewriteReplayRaw(t *testing.T, raw []byte, judgmentID string, observedAt time.Time) []byte {
	t.Helper()
	var object map[string]any
	if err := json.Unmarshal(raw, &object); err != nil {
		t.Fatalf("decode replay fixture: %v", err)
	}
	object["judgment_id"] = judgmentID
	object["observed_at"] = observedAt.UTC().Format(time.RFC3339)
	out, err := json.Marshal(object)
	if err != nil {
		t.Fatalf("encode replay fixture: %v", err)
	}
	if err := schemas.ValidateJobJudgmentV1(out); err != nil {
		t.Fatalf("replay fixture schema invalid: %v", err)
	}
	if _, err := ParsePipelineJobJudgmentJSON(out); err != nil {
		t.Fatalf("replay fixture parse invalid: %v", err)
	}
	return out
}

func postgresInsertRaw(t *testing.T, ctx context.Context, admin *pgx.Conn, raw []byte) {
	t.Helper()
	record, err := ParsePipelineJobJudgmentJSON(raw)
	if err != nil {
		t.Fatalf("parse insert fixture: %v", err)
	}
	if _, err := admin.Exec(ctx, `INSERT INTO `+postgresIntegrationRelation+
		` (judgment_id, job, domain, slot, observed_at, judgment) VALUES ($1,$2,$3,$4,$5,$6::jsonb)`,
		record.JudgmentID, record.Job, record.Domain, record.Slot, record.ObservedAt, string(raw)); err != nil {
		t.Fatalf("insert postgres fixture: %v", err)
	}
}

func postgresTruncate(t *testing.T, ctx context.Context, admin *pgx.Conn) {
	t.Helper()
	if _, err := admin.Exec(ctx, `TRUNCATE TABLE `+postgresIntegrationRelation); err != nil {
		t.Fatalf("truncate postgres fixture table: %v", err)
	}
}

func TestPostgresIntegrationReadonlyPipelineJudgmentReader(t *testing.T) {
	readerDSN := os.Getenv("HEALTH_PG_READONLY_DSN")
	adminDSN := os.Getenv("HEALTH_PG_ADMIN_DSN")
	if readerDSN == "" || adminDSN == "" {
		t.Skip("HEALTH_PG_READONLY_DSN/HEALTH_PG_ADMIN_DSN not configured; disposable PostgreSQL CI job supplies them")
	}
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, adminDSN)
	if err != nil {
		t.Fatalf("connect postgres admin fixture session: %v", err)
	}
	defer admin.Close(ctx)
	source, err := NewPostgresPipelineJobJudgmentSource(ctx, readerDSN, postgresIntegrationRelation)
	if err != nil {
		t.Fatalf("open read-only postgres judgment source: %v", err)
	}
	defer source.Close()

	t.Run("read_only_role_and_pool", func(t *testing.T) {
		var readOnly string
		if err := source.pool.QueryRow(ctx, `SHOW default_transaction_read_only`).Scan(&readOnly); err != nil {
			t.Fatalf("read default_transaction_read_only: %v", err)
		}
		if readOnly != "on" {
			t.Fatalf("default_transaction_read_only=%q want on", readOnly)
		}
		var super, createdb, createrole bool
		if err := source.pool.QueryRow(ctx, `SELECT rolsuper, rolcreatedb, rolcreaterole FROM pg_roles WHERE rolname = current_user`).Scan(&super, &createdb, &createrole); err != nil {
			t.Fatalf("inspect read-only role attributes: %v", err)
		}
		if super || createdb || createrole {
			t.Fatalf("read-only account has elevated role attributes: super=%v createdb=%v createrole=%v", super, createdb, createrole)
		}
		var canInsert bool
		if err := source.pool.QueryRow(ctx, `SELECT has_table_privilege(current_user, $1, 'INSERT')`, postgresIntegrationRelation).Scan(&canInsert); err != nil {
			t.Fatalf("inspect table privileges: %v", err)
		}
		if canInsert {
			t.Fatal("read-only account must not have INSERT privilege")
		}
		_, writeErr := source.pool.Exec(ctx, `INSERT INTO `+postgresIntegrationRelation+
			` (judgment_id, job, domain, slot, observed_at, judgment) VALUES ('pg-write-probe','research_paper_collection','research','20261228T0600Z',now(),'{}'::jsonb)`)
		if writeErr == nil {
			t.Fatal("read-only pool must reject INSERT")
		}
		t.Logf("read_only=on super=false insert_privilege=false write_rejected=true")
	})

	now := time.Date(2027, 1, 2, 12, 0, 0, 0, time.UTC)
	slotTime := time.Date(2026, 12, 28, 6, 0, 0, 0, time.UTC)

	t.Run("normal_history_0_1_1", func(t *testing.T) {
		postgresTruncate(t, ctx, admin)
		base := postgresJudgmentRaw(t, "pg-normal-base", "20261227T0600Z",
			time.Date(2026, 12, 27, 6, 0, 0, 0, time.UTC), time.Date(2026, 12, 27, 6, 40, 0, 0, time.UTC),
			"pg-normal-base-run", "success", "2026-12-27", 500, "")
		failA := postgresJudgmentRaw(t, "pg-normal-a", "20261228T0600Z", slotTime,
			time.Date(2026, 12, 28, 6, 40, 0, 0, time.UTC), "pg-normal-a-run", "failed", "", 0, "")
		recoveryB := postgresJudgmentRaw(t, "pg-normal-b", "20261228T0600Z", slotTime,
			time.Date(2026, 12, 28, 9, 0, 0, 0, time.UTC), "pg-normal-b-run", "success", "2026-12-28", 500, "pg-normal-a-run")
		replayB := postgresRewriteReplayRaw(t, recoveryB, "pg-normal-b-replay", time.Date(2026, 12, 28, 9, 10, 0, 0, time.UTC))
		for _, raw := range [][]byte{base, failA, recoveryB, replayB} {
			postgresInsertRaw(t, ctx, admin, raw)
		}
		from := time.Date(2026, 12, 27, 0, 0, 0, 0, time.UTC)
		for _, tc := range []struct {
			cutoff  time.Time
			wantRec int
		}{
			{time.Date(2026, 12, 28, 6, 50, 0, 0, time.UTC), 0},
			{time.Date(2026, 12, 28, 9, 5, 0, 0, time.UTC), 1},
			{time.Date(2026, 12, 28, 9, 15, 0, 0, time.UTC), 1},
		} {
			query := PipelineJobHistoryQuery{Domain: "research", From: from, To: tc.cutoff, Limit: 200}
			rows, err := source.LoadHistory(ctx, query)
			if err != nil {
				t.Fatalf("load normal history cutoff %s: %v", tc.cutoff.Format(time.RFC3339), err)
			}
			doc := EvaluatePipelineJobHistory(query, rows, tc.cutoff)
			validateHistoryDocument(t, doc)
			if doc.SlotSummary.Recovered != tc.wantRec {
				t.Fatalf("normal history cutoff %s recovered=%d want %d summary=%+v", tc.cutoff.Format(time.RFC3339), doc.SlotSummary.Recovered, tc.wantRec, doc.SlotSummary)
			}
			t.Logf("normal_history cutoff=%s rows=%d recovered=%d", tc.cutoff.Format(time.RFC3339), len(rows), doc.SlotSummary.Recovered)
		}
	})

	t.Run("monthly_prior_baseline_slot_is_loaded_for_freshness_and_history", func(t *testing.T) {
		postgresTruncate(t, ctx, admin)
		janSlot := time.Date(2027, 1, 10, 6, 0, 0, 0, time.UTC)
		febSlot := time.Date(2027, 2, 10, 6, 0, 0, 0, time.UTC)
		decSlot := time.Date(2026, 12, 10, 6, 0, 0, 0, time.UTC)
		janRaw := postgresRealestateRaw(t, "pg-monthly-jan", janSlot, janSlot.Add(10*time.Minute), "pg-monthly-jan-run", "2027-01-10")
		febRaw := postgresRealestateRaw(t, "pg-monthly-feb", febSlot, febSlot.Add(10*time.Minute), "pg-monthly-feb-run", "2027-02-10")
		decRaw := postgresRealestateRaw(t, "pg-monthly-dec", decSlot, decSlot.Add(10*time.Minute), "pg-monthly-dec-run", "2026-12-10")
		postgresInsertRaw(t, ctx, admin, decRaw)
		postgresInsertRaw(t, ctx, admin, janRaw)
		postgresInsertRaw(t, ctx, admin, febRaw)
		febNow := time.Date(2027, 2, 10, 9, 0, 0, 0, time.UTC)
		rows, err := source.LoadFreshness(ctx, febNow)
		if err != nil {
			t.Fatalf("load monthly freshness rows: %v", err)
		}
		if len(rows) != 2 {
			t.Fatalf("monthly freshness rows=%d want 2 slots=%v", len(rows), func() []string {
				out := make([]string, 0, len(rows))
				for i := range rows {
					out = append(out, rows[i].Slot)
				}
				return out
			}())
		}
		publicStatus := EvaluatePipelineJobFreshness(rows, nil, febNow)
		validateStatusDocument(t, publicStatus)
		realestate, status := monthlyRealestateStatus(t, rows, febNow)
		if realestate.State != PipelineStateHealthy || realestate.Reason != "healthy" {
			t.Fatalf("postgres monthly freshness realestate=%+v", realestate)
		}
		if gate := EvaluatePipelineReleaseGate(status, []string{"realestate"}); !gate.GatePassed {
			t.Fatalf("postgres monthly freshness gate=%+v", gate)
		}
		query := PipelineJobHistoryQuery{Domain: "realestate", From: febNow.Add(-pipelineJobStatusLookback), To: febNow, Limit: 100}
		historyRows, err := source.LoadHistory(ctx, query)
		if err != nil {
			t.Fatalf("load monthly history rows: %v", err)
		}
		if len(historyRows) != 2 {
			t.Fatalf("monthly history rows=%d want 2", len(historyRows))
		}
		history := EvaluatePipelineJobHistory(query, historyRows, febNow)
		validateHistoryDocument(t, history)
		if history.SlotSummary.Expected != 1 || history.SlotSummary.Healthy != 1 || history.SlotSummary.Unknown != 0 {
			t.Fatalf("postgres monthly history summary=%+v", history.SlotSummary)
		}
		transitionHistoryEvent(t, history, func(e PipelineJobHistoryEvent) bool {
			return e.Slot == "20270210T0600Z" && e.Verdict == pipelineVerdictHealthy
		})
	})

	t.Run("monthly_current_status_slot_is_loaded_at_day20_without_older_rows", func(t *testing.T) {
		postgresTruncate(t, ctx, admin)
		janSlot := time.Date(2027, 1, 10, 6, 0, 0, 0, time.UTC)
		febSlot := time.Date(2027, 2, 10, 6, 0, 0, 0, time.UTC)
		marSlot := time.Date(2027, 3, 10, 6, 0, 0, 0, time.UTC)
		janRaw := postgresRealestateRaw(t, "pg-monthly-current-jan", janSlot, janSlot.Add(10*time.Minute), "pg-monthly-current-jan-run", "2027-01-10")
		febRaw := postgresRealestateRaw(t, "pg-monthly-current-feb", febSlot, febSlot.Add(10*time.Minute), "pg-monthly-current-feb-run", "2027-02-10")
		marRaw := postgresRealestateRaw(t, "pg-monthly-current-mar", marSlot, marSlot.Add(10*time.Minute), "pg-monthly-current-mar-run", "2027-03-10")
		postgresInsertRaw(t, ctx, admin, janRaw)
		postgresInsertRaw(t, ctx, admin, febRaw)
		postgresInsertRaw(t, ctx, admin, marRaw)
		day20 := marSlot.Add(10*time.Minute + 20*24*time.Hour)
		rows, err := source.LoadFreshness(ctx, day20)
		if err != nil {
			t.Fatalf("load monthly day20 freshness rows: %v", err)
		}
		if len(rows) != 2 {
			t.Fatalf("monthly day20 freshness rows=%d want 2 slots=%v", len(rows), func() []string {
				out := make([]string, 0, len(rows))
				for i := range rows {
					out = append(out, rows[i].Slot)
				}
				return out
			}())
		}
		for i := range rows {
			if rows[i].Slot == "20270110T0600Z" {
				t.Fatalf("monthly day20 freshness must not load unrelated older row: %s", rows[i].Slot)
			}
		}
		restoreRoster := withReceiptHeartbeatRoster(t, "realestate_apt_trade_collection")
		publicStatus := EvaluatePipelineJobFreshness(rows, nil, day20)
		restoreRoster()
		validateStatusDocument(t, publicStatus)
		if publicStatus.ReceiptState != PipelineReceiptStateFresh {
			t.Fatalf("monthly day20 public receipt=%s want fresh", publicStatus.ReceiptState)
		}
		realestate, status := monthlyRealestateStatus(t, rows, day20)
		if realestate.State != PipelineStateHealthy || realestate.Reason != "healthy" {
			t.Fatalf("postgres monthly day20 freshness realestate=%+v", realestate)
		}
		if gate := EvaluatePipelineReleaseGate(status, []string{"realestate"}); !gate.GatePassed {
			t.Fatalf("postgres monthly day20 gate=%+v", gate)
		}
		historyQuery := PipelineJobHistoryQuery{Domain: "realestate", From: marSlot.Add(-6 * time.Hour), To: day20, Limit: 100}
		historyRows, err := source.LoadHistory(ctx, historyQuery)
		if err != nil {
			t.Fatalf("load monthly day20 history rows: %v", err)
		}
		if len(historyRows) != 2 {
			t.Fatalf("monthly day20 history rows=%d want 2", len(historyRows))
		}
		history := EvaluatePipelineJobHistory(historyQuery, historyRows, day20)
		validateHistoryDocument(t, history)
		if history.SlotSummary.Expected != 1 || history.SlotSummary.Healthy != 1 || history.SlotSummary.Unknown != 0 {
			t.Fatalf("postgres monthly day20 history summary=%+v", history.SlotSummary)
		}
		transitionHistoryEvent(t, history, func(e PipelineJobHistoryEvent) bool {
			return e.Slot == "20270310T0600Z" && e.Verdict == pipelineVerdictHealthy
		})
	})

	t.Run("conflicting_history_failed2_success2_links2_final_recovered1", func(t *testing.T) {
		postgresTruncate(t, ctx, admin)
		base := postgresJudgmentRaw(t, "pg-conf-base", "20261227T0600Z",
			time.Date(2026, 12, 27, 6, 0, 0, 0, time.UTC), time.Date(2026, 12, 27, 6, 40, 0, 0, time.UTC),
			"pg-conf-base-run", "success", "2026-12-27", 500, "")
		failA := postgresJudgmentRaw(t, "pg-conf-a", "20261228T0600Z", slotTime,
			time.Date(2026, 12, 28, 6, 40, 0, 0, time.UTC), "pg-conf-run-a", "failed", "", 0, "")
		recoveryB := postgresJudgmentRaw(t, "pg-conf-b", "20261228T0600Z", slotTime,
			time.Date(2026, 12, 28, 9, 0, 0, 0, time.UTC), "pg-conf-run-b", "success", "2026-12-28", 500, "pg-conf-run-a")
		failureB := postgresJudgmentRaw(t, "pg-conf-b-fail", "20261228T0600Z", slotTime,
			time.Date(2026, 12, 28, 9, 5, 0, 0, time.UTC), "pg-conf-run-b", "failed", "", 0, "")
		recoveryC := postgresJudgmentRaw(t, "pg-conf-c", "20261228T0600Z", slotTime,
			time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC), "pg-conf-run-c", "success", "2026-12-28", 500, "pg-conf-run-a")
		for _, raw := range [][]byte{base, failA, recoveryB, failureB, recoveryC} {
			postgresInsertRaw(t, ctx, admin, raw)
		}
		query := PipelineJobHistoryQuery{Domain: "research", From: time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC), To: time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC), Limit: 200}
		rows, err := source.LoadHistory(ctx, query)
		if err != nil {
			t.Fatalf("load conflicting history: %v", err)
		}
		failed, success, links := 0, 0, 0
		for i := range rows {
			rec := &rows[i]
			if rec.Slot != "20261228T0600Z" {
				continue
			}
			if rec.Execution.Outcome == pipelineJobOutcomeFailed {
				failed++
			}
			if rec.Execution.Outcome == pipelineJobOutcomeSuccess {
				success++
			}
			if len(pipelineRecoveryLinksFor(rec)) > 0 {
				links++
			}
		}
		if failed != 2 || success != 2 || links != 2 {
			t.Fatalf("conflicting history fixture counts failed=%d success=%d links=%d want 2/2/2", failed, success, links)
		}
		doc := EvaluatePipelineJobHistory(query, rows, query.To)
		validateHistoryDocument(t, doc)
		if doc.SlotSummary.Recovered != 1 {
			t.Fatalf("conflicting history final recovered=%d want 1 summary=%+v", doc.SlotSummary.Recovered, doc.SlotSummary)
		}
		t.Logf("conflict_history rows=%d failed=%d success=%d links=%d recovered=%d", len(rows), failed, success, links, doc.SlotSummary.Recovered)
	})

	t.Run("missing_table_disconnected_stale_are_unknown", func(t *testing.T) {
		postgresTruncate(t, ctx, admin)
		staleRaw := postgresJudgmentRaw(t, "pg-stale", "20261225T0600Z",
			time.Date(2026, 12, 25, 6, 0, 0, 0, time.UTC), time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC),
			"pg-stale-run", "success", "2026-12-24", 500, "")
		postgresInsertRaw(t, ctx, admin, staleRaw)
		records, err := source.LoadFreshness(ctx, now)
		if err != nil {
			t.Fatalf("load stale freshness rows: %v", err)
		}
		staleDoc := EvaluatePipelineJobFreshness(records, nil, now)
		validateStatusDocument(t, staleDoc)
		if staleDoc.ReceiptState != "stale" || staleDoc.GatePassed {
			t.Fatalf("stale data must be unknown: receipt=%s gate=%v summary=%+v", staleDoc.ReceiptState, staleDoc.GatePassed, staleDoc.Summary)
		}
		for _, domain := range staleDoc.Domains {
			if domain.State != string(PipelineStateUnknown) || domain.Reason != "judgment_history_stale" {
				t.Fatalf("stale domain %s state=%s reason=%s", domain.Domain, domain.State, domain.Reason)
			}
		}
		missingSource, err := NewPostgresPipelineJobJudgmentSource(ctx, readerDSN, postgresIntegrationRelation+"_missing")
		if err != nil {
			t.Fatalf("open missing-table source: %v", err)
		}
		defer missingSource.Close()
		_, missingErr := missingSource.LoadFreshness(ctx, now)
		if !errors.Is(missingErr, ErrPipelineJudgmentUnavailable) {
			t.Fatalf("missing table error=%v want unavailable", missingErr)
		}
		missingDoc := EvaluatePipelineJobFreshness(nil, missingErr, now)
		validateStatusDocument(t, missingDoc)
		if missingDoc.ReceiptState != "unavailable" || missingDoc.GatePassed {
			t.Fatalf("missing table must be unavailable/blocked: receipt=%s gate=%v", missingDoc.ReceiptState, missingDoc.GatePassed)
		}
		brokenURL, err := url.Parse(readerDSN)
		if err != nil {
			t.Fatalf("parse read-only DSN for disconnect test: %v", err)
		}
		brokenURL.Host = "127.0.0.1:1"
		brokenQuery := brokenURL.Query()
		brokenQuery.Set("connect_timeout", "1")
		brokenURL.RawQuery = brokenQuery.Encode()
		disconnectedSource, disconnectErr := NewPostgresPipelineJobJudgmentSource(ctx, brokenURL.String(), postgresIntegrationRelation)
		if disconnectedSource != nil {
			disconnectedSource.Close()
		}
		if !errors.Is(disconnectErr, ErrPipelineJudgmentUnavailable) {
			t.Fatalf("disconnected error=%v want unavailable", disconnectErr)
		}
		disconnectDoc := EvaluatePipelineJobFreshness(nil, disconnectErr, now)
		validateStatusDocument(t, disconnectDoc)
		if disconnectDoc.ReceiptState != "unavailable" || disconnectDoc.GatePassed {
			t.Fatalf("disconnected source must be unavailable/blocked: receipt=%s gate=%v", disconnectDoc.ReceiptState, disconnectDoc.GatePassed)
		}
		closedSource, err := NewPostgresPipelineJobJudgmentSource(ctx, readerDSN, postgresIntegrationRelation)
		if err != nil {
			t.Fatalf("open source for closed-pool test: %v", err)
		}
		closedSource.Close()
		_, closedErr := closedSource.LoadFreshness(ctx, now)
		if !errors.Is(closedErr, ErrPipelineJudgmentUnavailable) {
			t.Fatalf("closed connection error=%v want unavailable", closedErr)
		}
		t.Logf("stale_receipt=%s missing_receipt=%s disconnect_receipt=%s closed_error=unavailable", staleDoc.ReceiptState, missingDoc.ReceiptState, disconnectDoc.ReceiptState)
	})

	t.Run("history_31d_and_5000_row_caps", func(t *testing.T) {
		postgresTruncate(t, ctx, admin)
		over := PipelineJobHistoryQuery{Domain: "research", From: now.Add(-31*24*time.Hour - time.Second), To: now, Limit: 10}
		if _, err := source.LoadHistory(ctx, over); !errors.Is(err, ErrPipelineHistoryQueryInvalid) {
			t.Fatalf("31d+1s query error=%v want ErrPipelineHistoryQueryInvalid", err)
		}
		exact := PipelineJobHistoryQuery{Domain: "research", From: now.Add(-31 * 24 * time.Hour), To: now, Limit: 10}
		if _, err := source.LoadHistory(ctx, exact); err != nil {
			t.Fatalf("exact 31d query rejected: %v", err)
		}
		capRaw := postgresJudgmentRaw(t, "pg-cap-template", "20261228T0600Z", slotTime,
			time.Date(2026, 12, 28, 6, 40, 0, 0, time.UTC), "pg-cap-run", "success", "2026-12-28", 500, "")
		insertSeries := func(from, to int) {
			_, err := admin.Exec(ctx, `INSERT INTO `+postgresIntegrationRelation+`
 (judgment_id, job, domain, slot, observed_at, judgment)
SELECT 'pg-cap-' || lpad(g::text, 5, '0'), 'research_paper_collection', 'research', '20261228T0600Z', '2026-12-28T06:40:00Z'::timestamptz,
       jsonb_set($1::jsonb, '{judgment_id}', to_jsonb('pg-cap-' || lpad(g::text, 5, '0')))
FROM generate_series($2::int, $3::int) AS g`, string(capRaw), from, to)
			if err != nil {
				t.Fatalf("insert cap fixture rows %d..%d: %v", from, to, err)
			}
		}
		insertSeries(0, maxPipelineHistoryRows-1)
		capQuery := PipelineJobHistoryQuery{Domain: "research", From: time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC), To: time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC), Limit: 200}
		rows, err := source.LoadHistory(ctx, capQuery)
		if err != nil {
			t.Fatalf("load exactly 5000 rows: %v", err)
		}
		if len(rows) != maxPipelineHistoryRows {
			t.Fatalf("loaded rows=%d want %d", len(rows), maxPipelineHistoryRows)
		}
		insertSeries(maxPipelineHistoryRows, maxPipelineHistoryRows)
		if _, err := source.LoadHistory(ctx, capQuery); !errors.Is(err, ErrPipelineHistoryTooBroad) {
			t.Fatalf("5001 rows error=%v want ErrPipelineHistoryTooBroad", err)
		}
		t.Logf("range_cap_31d=invalid_overflow exact_31d=ok rows_5000=ok rows_5001=too_broad")
	})

	t.Run("two_row_recovery_merges_single_execution_and_transition", func(t *testing.T) {
		postgresTruncate(t, ctx, admin)
		failureRun, recoveryRun := "pg-two-fail-run", "pg-two-rec-run"
		base := postgresJudgmentRaw(t, "pg-two-base", "20261227T0600Z",
			time.Date(2026, 12, 27, 6, 0, 0, 0, time.UTC), time.Date(2026, 12, 27, 6, 40, 0, 0, time.UTC),
			"pg-two-base-run", "success", "2026-12-27", 500, "")
		failA := postgresJudgmentRaw(t, "pg-two-a", "20261228T0600Z", slotTime,
			time.Date(2026, 12, 28, 6, 40, 0, 0, time.UTC), failureRun, "failed", "", 0, "")
		linked, linkless := postgresRecoveryTwoRows(t, "20261228T0600Z", slotTime,
			time.Date(2026, 12, 28, 9, 0, 0, 0, time.UTC), failureRun, recoveryRun,
			"pg-two-linked", "pg-two-exec")
		for _, raw := range [][]byte{base, failA, linkless, linked} {
			postgresInsertRaw(t, ctx, admin, raw)
		}
		from := time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)
		to := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
		rows, err := source.LoadHistory(ctx, PipelineJobHistoryQuery{Domain: "research", From: from, To: to, Limit: 200})
		if err != nil {
			t.Fatalf("load two-row recovery history: %v", err)
		}
		state, slot, hist, ev := postgresEvaluateRowsForSlot(t, "research_paper_collection", rows, from, to, "20261228T0600Z")
		if slot.Verdict != pipelineVerdictRecovered || !slot.Recovered || ev.Verdict.RecoveredSlots != 1 || hist.SlotSummary.Recovered != 1 {
			t.Fatalf("two-row recovery did not yield one recovered slot: slot=%+v eval=%+v summary=%+v", slot, ev.Verdict, hist.SlotSummary)
		}
		exec := postgresFindExecution(t, state, "run:"+recoveryRun)
		if len(exec.Observations) != 1 {
			t.Fatalf("two rows for one recovery execution normalized to %d observations, want 1", len(exec.Observations))
		}
		ids := pipelineRecordJudgmentIDs(exec.Current)
		for _, want := range []string{"pg-two-exec", "pg-two-linked"} {
			if !containsReview18String(ids, want) {
				t.Fatalf("merged recovery execution missing evidence %s in %v", want, ids)
			}
		}
		events := postgresSlotHistoryEvents(hist, "20261228T0600Z")
		postgresRequireUniqueHistoryTransitions(t, events)
		if got := postgresRecoveredTransitionCount(events); got != 1 {
			t.Fatalf("two-row recovery produced %d recovered history transitions, want 1: %+v", got, events)
		}
		t.Logf("two_row_recovery execution_count=1 observations=1 evidence_ids=%d recovered=%d recovered_transitions=%d events=%d",
			len(ids), hist.SlotSummary.Recovered, postgresRecoveredTransitionCount(events), len(events))
	})

	t.Run("two_row_recovery_then_linkless_execution_keeps_recovery_and_evidence", func(t *testing.T) {
		postgresTruncate(t, ctx, admin)
		failureRun, recoveryRun := "pg-keep-fail-run", "pg-keep-rec-run"
		base := postgresJudgmentRaw(t, "pg-keep-base", "20261227T0600Z",
			time.Date(2026, 12, 27, 6, 0, 0, 0, time.UTC), time.Date(2026, 12, 27, 6, 40, 0, 0, time.UTC),
			"pg-keep-base-run", "success", "2026-12-27", 500, "")
		failA := postgresJudgmentRaw(t, "pg-keep-a", "20261228T0600Z", slotTime,
			time.Date(2026, 12, 28, 6, 40, 0, 0, time.UTC), failureRun, "failed", "", 0, "")
		linked, linkless := postgresRecoveryTwoRows(t, "20261228T0600Z", slotTime,
			time.Date(2026, 12, 28, 9, 0, 0, 0, time.UTC), failureRun, recoveryRun,
			"pg-keep-linked", "pg-keep-exec")
		bRun := "pg-keep-b-run"
		bRow := postgresJudgmentRaw(t, "pg-keep-b-evidence", "20261228T0600Z", slotTime,
			time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC), bRun, "success", "2026-12-28", 500, "")
		for _, raw := range [][]byte{base, failA, linkless, linked, bRow} {
			postgresInsertRaw(t, ctx, admin, raw)
		}
		from := time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)
		to := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
		rows, err := source.LoadHistory(ctx, PipelineJobHistoryQuery{Domain: "research", From: from, To: to, Limit: 200})
		if err != nil {
			t.Fatalf("load recovery plus linkless execution history: %v", err)
		}
		state, slot, hist, ev := postgresEvaluateRowsForSlot(t, "research_paper_collection", rows, from, to, "20261228T0600Z")
		if slot.Verdict != pipelineVerdictRecovered || !slot.Recovered || ev.Verdict.RecoveredSlots != 1 || hist.SlotSummary.Recovered != 1 {
			t.Fatalf("later linkless execution changed recovery count: slot=%+v eval=%+v summary=%+v", slot, ev.Verdict, hist.SlotSummary)
		}
		bExec := postgresFindExecution(t, state, "run:"+bRun)
		if len(bExec.Observations) != 1 {
			t.Fatalf("later linkless execution normalized to %d observations, want 1", len(bExec.Observations))
		}
		bIDs := pipelineRecordJudgmentIDs(bExec.Current)
		if !containsReview18String(bIDs, "pg-keep-b-evidence") {
			t.Fatalf("later linkless execution evidence missing: %v", bIDs)
		}
		if slot.Current == nil || !containsReview18String(pipelineRecordJudgmentIDs(slot.Current), "pg-keep-b-evidence") {
			t.Fatalf("later linkless execution evidence missing from slot current: %+v", slot.Current)
		}
		events := postgresSlotHistoryEvents(hist, "20261228T0600Z")
		postgresRequireUniqueHistoryTransitions(t, events)
		if got := postgresRecoveredTransitionCount(events); got != 1 {
			t.Fatalf("later linkless execution produced %d recovered history transitions, want 1: %+v", got, events)
		}
		t.Logf("recovery_then_linkless recovered=1 b_evidence_present=true b_observations=1 recovered_transitions=%d events=%d",
			postgresRecoveredTransitionCount(events), len(events))
	})

	t.Run("two_row_recovery_order_and_ids_invariant", func(t *testing.T) {
		failureRun, recoveryRun := "pg-order-fail-run", "pg-order-rec-run"
		from := time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)
		to := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
		variants := []struct {
			name              string
			linkedID          string
			linklessID        string
			insertLinkedFirst bool
		}{
			{"v1_linkless_first_id", "pg-order-v1-b", "pg-order-v1-a", true},
			{"v2_linked_first_id", "pg-order-v2-a", "pg-order-v2-b", false},
		}
		var canonicalHistory, canonicalSlot string
		for i, tc := range variants {
			postgresTruncate(t, ctx, admin)
			base := postgresJudgmentRaw(t, "pg-order-base", "20261227T0600Z",
				time.Date(2026, 12, 27, 6, 0, 0, 0, time.UTC), time.Date(2026, 12, 27, 6, 40, 0, 0, time.UTC),
				"pg-order-base-run", "success", "2026-12-27", 500, "")
			failA := postgresJudgmentRaw(t, "pg-order-a", "20261228T0600Z", slotTime,
				time.Date(2026, 12, 28, 6, 40, 0, 0, time.UTC), failureRun, "failed", "", 0, "")
			linked, linkless := postgresRecoveryTwoRows(t, "20261228T0600Z", slotTime,
				time.Date(2026, 12, 28, 9, 0, 0, 0, time.UTC), failureRun, recoveryRun,
				tc.linkedID, tc.linklessID)
			postgresInsertRaw(t, ctx, admin, base)
			postgresInsertRaw(t, ctx, admin, failA)
			if tc.insertLinkedFirst {
				postgresInsertRaw(t, ctx, admin, linked)
				postgresInsertRaw(t, ctx, admin, linkless)
			} else {
				postgresInsertRaw(t, ctx, admin, linkless)
				postgresInsertRaw(t, ctx, admin, linked)
			}
			rows, err := source.LoadHistory(ctx, PipelineJobHistoryQuery{Domain: "research", From: from, To: to, Limit: 200})
			if err != nil {
				t.Fatalf("%s load history: %v", tc.name, err)
			}
			loadedRecoveryOrder := make([]string, 0, 2)
			for j := range rows {
				if rows[j].Execution.FlowRunID == recoveryRun {
					loadedRecoveryOrder = append(loadedRecoveryOrder, rows[j].JudgmentID)
				}
			}
			if len(loadedRecoveryOrder) != 2 {
				t.Fatalf("%s loaded recovery rows=%v want 2", tc.name, loadedRecoveryOrder)
			}
			if tc.linklessID < tc.linkedID {
				if loadedRecoveryOrder[0] != tc.linklessID || loadedRecoveryOrder[1] != tc.linkedID {
					t.Fatalf("%s expected linkless first loaded order, got %v", tc.name, loadedRecoveryOrder)
				}
			} else if loadedRecoveryOrder[0] != tc.linkedID || loadedRecoveryOrder[1] != tc.linklessID {
				t.Fatalf("%s expected linked first loaded order, got %v", tc.name, loadedRecoveryOrder)
			}
			state, slot, hist, ev := postgresEvaluateRowsForSlot(t, "research_paper_collection", rows, from, to, "20261228T0600Z")
			if slot.Verdict != pipelineVerdictRecovered || !slot.Recovered || ev.Verdict.RecoveredSlots != 1 || hist.SlotSummary.Recovered != 1 {
				t.Fatalf("%s did not yield recovered 1: slot=%+v eval=%+v summary=%+v", tc.name, slot, ev.Verdict, hist.SlotSummary)
			}
			exec := postgresFindExecution(t, state, "run:"+recoveryRun)
			if len(exec.Observations) != 1 {
				t.Fatalf("%s normalized recovery observations=%d want 1", tc.name, len(exec.Observations))
			}
			ids := pipelineRecordJudgmentIDs(exec.Current)
			for _, want := range []string{tc.linkedID, tc.linklessID} {
				if !containsReview18String(ids, want) {
					t.Fatalf("%s merged evidence missing %s in %v", tc.name, want, ids)
				}
			}
			events := postgresSlotHistoryEvents(hist, "20261228T0600Z")
			postgresRequireUniqueHistoryTransitions(t, events)
			if got := postgresRecoveredTransitionCount(events); got != 1 {
				t.Fatalf("%s recovered transitions=%d want 1: %+v", tc.name, got, events)
			}
			histJSON := stringMustJSON(t, hist)
			slotJSON := pipelineSlotResultSignature(slot)
			if i == 0 {
				canonicalHistory, canonicalSlot = histJSON, slotJSON
			} else if histJSON != canonicalHistory || slotJSON != canonicalSlot {
				t.Fatalf("%s changed history or slot result across order/id variant", tc.name)
			}
			t.Logf("two_row_order invariant=%s loaded_order=%v recovered=1 observations=1", tc.name, loadedRecoveryOrder)
		}
	})

	t.Run("two_row_linkless_execution_only_is_not_recovered", func(t *testing.T) {
		postgresTruncate(t, ctx, admin)
		failureRun, recoveryRun := "pg-nolink-fail-run", "pg-nolink-rec-run"
		base := postgresJudgmentRaw(t, "pg-nolink-base", "20261227T0600Z",
			time.Date(2026, 12, 27, 6, 0, 0, 0, time.UTC), time.Date(2026, 12, 27, 6, 40, 0, 0, time.UTC),
			"pg-nolink-base-run", "success", "2026-12-27", 500, "")
		failA := postgresJudgmentRaw(t, "pg-nolink-a", "20261228T0600Z", slotTime,
			time.Date(2026, 12, 28, 6, 40, 0, 0, time.UTC), failureRun, "failed", "", 0, "")
		_, linkless := postgresRecoveryTwoRows(t, "20261228T0600Z", slotTime,
			time.Date(2026, 12, 28, 9, 0, 0, 0, time.UTC), failureRun, recoveryRun,
			"pg-nolink-unused-linked", "pg-nolink-exec-only")
		for _, raw := range [][]byte{base, failA, linkless} {
			postgresInsertRaw(t, ctx, admin, raw)
		}
		from := time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)
		to := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
		rows, err := source.LoadHistory(ctx, PipelineJobHistoryQuery{Domain: "research", From: from, To: to, Limit: 200})
		if err != nil {
			t.Fatalf("load linkless-execution-only history: %v", err)
		}
		_, slot, hist, ev := postgresEvaluateRowsForSlot(t, "research_paper_collection", rows, from, to, "20261228T0600Z")
		if slot.Recovered || slot.Verdict == pipelineVerdictRecovered || slot.Verdict == pipelineVerdictHealthy ||
			ev.Verdict.RecoveredSlots != 0 || hist.SlotSummary.Recovered != 0 {
			t.Fatalf("linkless execution row must not count as recovery or healthy: slot=%+v eval=%+v summary=%+v", slot, ev.Verdict, hist.SlotSummary)
		}
		if slot.Verdict != pipelineVerdictRecoveryLinkMissing {
			t.Fatalf("linkless execution row verdict=%s want %s", slot.Verdict, pipelineVerdictRecoveryLinkMissing)
		}
		t.Logf("two_row_linkless_only verdict=%s recovered=0 safe_nonrecovery=true", slot.Verdict)
	})

	t.Run("baseline_self_reference_regression", func(t *testing.T) {
		artifactPath := filepath.Join(jobJudgmentFixtureDir, "kosis-1778-ci-judgments-53225436419.raw-export.json")
		raw, err := os.ReadFile(artifactPath)
		if err != nil {
			t.Fatalf("read #1778 artifact fixture: %v", err)
		}
		if got := fmt.Sprintf("%x", sha256.Sum256(raw)); got != "7770e0d9ea852833c09e77a97b6acf5c0c44c0e4517711843800e361f1c60ec2" {
			t.Fatalf("artifact sha256=%s want 7770e0d9ea852833c09e77a97b6acf5c0c44c0e4517711843800e361f1c60ec2", got)
		}
		var export postgresArtifact1778
		if err := json.Unmarshal(raw, &export); err != nil {
			t.Fatalf("decode #1778 artifact fixture: %v", err)
		}
		scenario, ok := export.Scenarios["b_commit_response_lost"]
		if !ok || len(scenario.Rows) != 3 {
			t.Fatalf("b_commit_response_lost scenario missing or wrong row count: ok=%v rows=%d", ok, len(scenario.Rows))
		}
		postgresTruncate(t, ctx, admin)
		for i, row := range scenario.Rows {
			if err := schemas.ValidateJobJudgmentV1(row.Judgment); err != nil {
				t.Fatalf("b_commit_response_lost row %d schema invalid: %v", i, err)
			}
			postgresInsertRaw(t, ctx, admin, row.Judgment)
		}
		now := time.Date(2027, 1, 2, 1, 0, 0, 0, time.UTC)
		for _, tc := range []struct {
			name string
			from time.Time
		}{
			{"before_slot", time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC)},
			{"review_counterexample_start", time.Date(2026, 12, 31, 0, 1, 0, 0, time.UTC)},
		} {
			t.Run(tc.name, func(t *testing.T) {
				rows, err := source.LoadHistory(ctx, PipelineJobHistoryQuery{Domain: "macro", From: tc.from, To: now, Limit: 200})
				if err != nil {
					t.Fatalf("load b_commit_response_lost history: %v", err)
				}
				if len(rows) != len(scenario.Rows) {
					t.Fatalf("loaded rows=%d want %d without synthetic baseline", len(rows), len(scenario.Rows))
				}
				_, slot, hist, ev := postgresEvaluateRowsForSlot(t, "kosis_industry_collection", rows, tc.from, now, "20261231T0000Z")
				if slot.Recovered || slot.Verdict == pipelineVerdictRecovered || slot.Verdict == pipelineVerdictHealthy ||
					ev.Verdict.RecoveredSlots != 0 || hist.SlotSummary.Recovered != 0 || hist.SlotSummary.Healthy != 0 {
					t.Fatalf("no-baseline recovery self-referenced as healthy/recovered: slot=%+v eval=%+v summary=%+v", slot, ev.Verdict, hist.SlotSummary)
				}
				if slot.State != PipelineStateUnknown || slot.Verdict != pipelineVerdictRecoveryStorageUnverified ||
					slot.OriginalVerdict != pipelineVerdictExecutionFailed {
					t.Fatalf("no-baseline recovery must stay unknown with original failure: slot=%+v", slot)
				}
				t.Logf("baseline_self_reference range=%s slot_verdict=%s original=%s recovered=0 reason=%s",
					tc.name, slot.Verdict, slot.OriginalVerdict, slot.Reason)
			})
		}
	})

	t.Run("baseline_missing_vs_outside_coverage_reason", func(t *testing.T) {
		artifactPath := filepath.Join(jobJudgmentFixtureDir, "kosis-1778-ci-judgments-53225436419.raw-export.json")
		raw, err := os.ReadFile(artifactPath)
		if err != nil {
			t.Fatalf("read #1778 artifact fixture: %v", err)
		}
		var export postgresArtifact1778
		if err := json.Unmarshal(raw, &export); err != nil {
			t.Fatalf("decode #1778 artifact fixture: %v", err)
		}
		scenario, ok := export.Scenarios["b_commit_response_lost"]
		if !ok {
			t.Fatal("b_commit_response_lost scenario missing")
		}
		var linklessSuccess json.RawMessage
		for i, row := range scenario.Rows {
			record, err := ParsePipelineJobJudgmentJSON(row.Judgment)
			if err != nil {
				t.Fatalf("b_commit_response_lost row %d parse: %v", i, err)
			}
			if record.Execution.Outcome == pipelineJobOutcomeSuccess && record.Recovery == nil {
				linklessSuccess = row.Judgment
				break
			}
		}
		if len(linklessSuccess) == 0 {
			t.Fatal("b_commit_response_lost linkless success row missing")
		}
		now := time.Date(2027, 1, 2, 1, 0, 0, 0, time.UTC)
		for _, tc := range []struct {
			name       string
			from       time.Time
			wantReason string
		}{
			{"no_prior_baseline", time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC), pipelineVerdictDataDateBaselineMissing},
			{"outside_coverage", time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC), pipelineReasonDataDateBaselineOutsideCoverage},
		} {
			t.Run(tc.name, func(t *testing.T) {
				postgresTruncate(t, ctx, admin)
				postgresInsertRaw(t, ctx, admin, linklessSuccess)
				rows, err := source.LoadHistory(ctx, PipelineJobHistoryQuery{Domain: "macro", From: tc.from, To: now, Limit: 200})
				if err != nil {
					t.Fatalf("load linkless history: %v", err)
				}
				if len(rows) != 1 {
					t.Fatalf("loaded rows=%d want 1", len(rows))
				}
				_, slot, hist, ev := postgresEvaluateRowsForSlot(t, "kosis_industry_collection", rows, tc.from, now, "20261231T0000Z")
				if slot.Recovered || slot.Verdict == pipelineVerdictRecovered || slot.Verdict == pipelineVerdictHealthy ||
					ev.Verdict.RecoveredSlots != 0 || hist.SlotSummary.Recovered != 0 || hist.SlotSummary.Healthy != 0 {
					t.Fatalf("linkless success without baseline became healthy/recovered: slot=%+v summary=%+v", slot, hist.SlotSummary)
				}
				if slot.State != PipelineStateUnknown || slot.Verdict != pipelineVerdictDataDateBaselineMissing || slot.Reason != tc.wantReason {
					t.Fatalf("baseline missing reason=%q want %q slot=%+v", slot.Reason, tc.wantReason, slot)
				}
				t.Logf("baseline_reason case=%s verdict=%s reason=%s", tc.name, slot.Verdict, slot.Reason)
			})
		}
	})

	t.Run("artifact_1778_baseline_query_start_matrix", func(t *testing.T) {
		artifactPath := filepath.Join(jobJudgmentFixtureDir, "kosis-1778-ci-judgments-53225436419.raw-export.json")
		raw, err := os.ReadFile(artifactPath)
		if err != nil {
			t.Fatalf("read #1778 artifact fixture: %v", err)
		}
		var export postgresArtifact1778
		if err := json.Unmarshal(raw, &export); err != nil {
			t.Fatalf("decode #1778 artifact fixture: %v", err)
		}
		now := time.Date(2027, 1, 2, 1, 0, 0, 0, time.UTC)
		nearBaselineRaw := postgresKosisNearBaselineRaw(t)
		starts := []struct {
			name string
			from time.Time
		}{
			{"prior_history", time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC)},
			{"before_slot", time.Date(2026, 12, 30, 23, 59, 59, 0, time.UTC)},
			{"slot_equal", time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)},
			{"after_slot_1s", time.Date(2026, 12, 31, 0, 0, 1, 0, time.UTC)},
			{"after_recovery", time.Date(2027, 1, 2, 0, 54, 0, 0, time.UTC)},
		}
		scenarioNames := []string{
			"a_saved_b_first_insert_error",
			"b_commit_response_lost",
			"between_rows_error_rolls_back_both",
			"both_attempts_fail",
			"concurrent_recovery",
			"same_number_retry",
		}
		for _, scenarioName := range scenarioNames {
			t.Run(scenarioName, func(t *testing.T) {
				scenario, ok := export.Scenarios[scenarioName]
				if !ok {
					t.Fatalf("artifact scenario %s missing", scenarioName)
				}
				for _, withBaseline := range []bool{false, true} {
					baselineName := "no_baseline"
					if withBaseline {
						baselineName = "with_baseline"
					}
					t.Run(baselineName, func(t *testing.T) {
						postgresTruncate(t, ctx, admin)
						if withBaseline {
							postgresInsertRaw(t, ctx, admin, nearBaselineRaw)
						}
						for i, row := range scenario.Rows {
							if err := schemas.ValidateJobJudgmentV1(row.Judgment); err != nil {
								t.Fatalf("scenario %s row %d schema invalid: %v", scenarioName, i, err)
							}
							postgresInsertRaw(t, ctx, admin, row.Judgment)
						}
						for _, start := range starts {
							t.Run(start.name, func(t *testing.T) {
								query := PipelineJobHistoryQuery{Domain: "macro", From: start.from, To: now, Limit: 200}
								rows, err := source.LoadHistory(ctx, query)
								if err != nil {
									t.Fatalf("load scenario history: %v", err)
								}
								wantRows := len(scenario.Rows)
								if withBaseline && start.name != "after_recovery" {
									wantRows++
								}
								if len(rows) != wantRows {
									t.Fatalf("loaded rows=%d want %d baseline=%v start=%s", len(rows), wantRows, withBaseline, start.name)
								}
								if start.name == "after_recovery" {
									definition := pipelineScheduledJobDefinitions["kosis_industry_collection"]
									ev := evaluateActiveJob("kosis_industry_collection", definition, rows, start.from, now, now)
									targetSlots := 0
									for i := range ev.Verdict.Slots {
										if ev.Verdict.Slots[i].Slot == "20261231T0000Z" {
											targetSlots++
											if ev.Verdict.Slots[i].Recovered || ev.Verdict.Slots[i].Verdict == pipelineVerdictRecovered || ev.Verdict.Slots[i].Verdict == pipelineVerdictHealthy || ev.Verdict.Slots[i].State != PipelineStateUnknown {
												t.Fatalf("post-recovery history rows without baseline fabricated healthy/recovered target: %+v", ev.Verdict.Slots[i])
											}
										}
									}
									if targetSlots != 1 {
										t.Fatalf("monthly due status must evaluate the latest due slot even when history starts after it: slots=%d verdict=%+v", targetSlots, ev.Verdict)
									}
									hist := EvaluatePipelineJobHistory(query, rows, now)
									validateHistoryDocument(t, hist)
									for _, event := range postgresSlotHistoryEvents(hist, "20261231T0000Z") {
										if event.Recovered || event.Verdict == pipelineVerdictRecovered || event.Verdict == pipelineVerdictHealthy {
											t.Fatalf("post-recovery start fabricated healthy/recovered event: %+v", event)
										}
									}
									if ev.Verdict.RecoveredSlots != 0 || hist.SlotSummary.Recovered != 0 || hist.SlotSummary.Healthy != 0 {
										t.Fatalf("post-recovery start counted recovered/healthy: eval=%+v summary=%+v", ev.Verdict, hist.SlotSummary)
									}
									t.Logf("matrix scenario=%s baseline=%v start=%s due_slot_unknown recovered=0 healthy=0",
										scenarioName, withBaseline, start.name)
									return
								}
								_, slot, hist, ev := postgresEvaluateRowsForSlot(t, "kosis_industry_collection", rows, start.from, now, "20261231T0000Z")
								events := postgresSlotHistoryEvents(hist, "20261231T0000Z")
								if len(events) == 0 {
									t.Fatalf("target slot history events missing: scenario=%s baseline=%v start=%s", scenarioName, withBaseline, start.name)
								}
								finalEvent := events[len(events)-1]
								if withBaseline {
									if slot.Verdict != pipelineVerdictRecovered || !slot.Recovered ||
										slot.OriginalVerdict != pipelineVerdictExecutionFailed ||
										ev.Verdict.RecoveredSlots != 1 || hist.SlotSummary.Recovered != 1 {
										t.Fatalf("baseline-present recovery failed: scenario=%s start=%s slot=%+v eval=%+v summary=%+v",
											scenarioName, start.name, slot, ev.Verdict, hist.SlotSummary)
									}
								} else {
									if slot.Recovered || slot.Verdict == pipelineVerdictRecovered || slot.Verdict == pipelineVerdictHealthy ||
										slot.State != PipelineStateUnknown || slot.OriginalVerdict != pipelineVerdictExecutionFailed ||
										ev.Verdict.RecoveredSlots != 0 || hist.SlotSummary.Recovered != 0 || hist.SlotSummary.Healthy != 0 {
										t.Fatalf("baseline-absent recovery was not safe unknown: scenario=%s start=%s slot=%+v eval=%+v summary=%+v",
											scenarioName, start.name, slot, ev.Verdict, hist.SlotSummary)
									}
									if slot.Verdict != pipelineVerdictRecoveryStorageUnverified && slot.Verdict != pipelineVerdictDataDateBaselineMissing {
										t.Fatalf("baseline-absent recovery verdict=%s want recovery_storage_unverified or data_date_baseline_missing: slot=%+v", slot.Verdict, slot)
									}
									wantReason := slot.Verdict
									if start.name != "prior_history" {
										if slot.Verdict == pipelineVerdictRecoveryStorageUnverified {
											wantReason = pipelineReasonRecoveryStorageUnverifiedOutside
										} else {
											wantReason = pipelineReasonDataDateBaselineOutsideCoverage
										}
									}
									if slot.Reason != wantReason {
										t.Fatalf("baseline-absent reason=%q want %q: scenario=%s start=%s slot=%+v", slot.Reason, wantReason, scenarioName, start.name, slot)
									}
								}
								if finalEvent.Verdict != slot.Verdict || finalEvent.OriginalVerdict != slot.OriginalVerdict ||
									finalEvent.Recovered != slot.Recovered || finalEvent.RecoveryLink != slot.RecoveryLink ||
									finalEvent.OriginalSlotStorage != slot.OriginalSlotStorage {
									t.Fatalf("current/history final state mismatch: scenario=%s baseline=%v start=%s slot=%+v event=%+v",
										scenarioName, withBaseline, start.name, slot, finalEvent)
								}
								t.Logf("matrix scenario=%s baseline=%v start=%s verdict=%s reason=%s recovered=%d",
									scenarioName, withBaseline, start.name, slot.Verdict, slot.Reason, map[bool]int{true: 1, false: 0}[slot.Recovered])
							})
						}
					})
				}
			})
		}
	})

	t.Run("artifact_1778_six_production_rows", func(t *testing.T) {
		artifactPath := filepath.Join(jobJudgmentFixtureDir, "kosis-1778-ci-judgments-53225436419.raw-export.json")
		raw, err := os.ReadFile(artifactPath)
		if err != nil {
			t.Fatalf("read #1778 artifact fixture: %v", err)
		}
		if got := fmt.Sprintf("%x", sha256.Sum256(raw)); got != "7770e0d9ea852833c09e77a97b6acf5c0c44c0e4517711843800e361f1c60ec2" {
			t.Fatalf("artifact sha256=%s want 7770e0d9ea852833c09e77a97b6acf5c0c44c0e4517711843800e361f1c60ec2", got)
		}
		var export postgresArtifact1778
		if err := json.Unmarshal(raw, &export); err != nil {
			t.Fatalf("decode #1778 artifact fixture: %v", err)
		}
		if export.Schema != "datapan.pipeline-job-judgments-ci-export.v1" ||
			export.Commit != "f03157132be31a7da8059280c7eafdd991bdd67c" ||
			export.Migration.File != "alembic/versions/2027_01_02_0100-add_pipeline_job_judgments.py" ||
			export.Migration.Revision != "2027_01_02_0100" ||
			export.Migration.SHA256 != "dadb7d476305088127b47f5a4b9468bd86f5cf44af22138f4710446e490decd8" ||
			export.ScenariosSHA256 != "e66d6d70ea0784812c8a05fcd1d2ab1399b9018578df08c1feaaa870f85ef0be" ||
			export.Relation != postgresIntegrationRelation {
			t.Fatalf("unexpected #1778 artifact metadata: schema=%q commit=%q migration=%+v scenarios=%q relation=%q",
				export.Schema, export.Commit, export.Migration, export.ScenariosSHA256, export.Relation)
		}
		wantColumns := []string{"judgment_id", "job", "domain", "slot", "observed_at", "judgment"}
		if stringMustJSON(t, export.RelationColumns) != stringMustJSON(t, wantColumns) {
			t.Fatalf("artifact relation_columns=%v want %v", export.RelationColumns, wantColumns)
		}
		scenarioRowCounts := map[string]int{
			"a_saved_b_first_insert_error":       4,
			"b_commit_response_lost":             3,
			"between_rows_error_rolls_back_both": 3,
			"both_attempts_fail":                 3,
			"concurrent_recovery":                4,
			"same_number_retry":                  3,
		}
		if len(export.Scenarios) != len(scenarioRowCounts) {
			t.Fatalf("artifact scenarios=%d want %d", len(export.Scenarios), len(scenarioRowCounts))
		}
		now := time.Date(2027, 1, 2, 1, 0, 0, 0, time.UTC)
		from := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)
		baselineRaw := postgresKosisArtifactBaselineRaw(t)
		for _, name := range []string{
			"a_saved_b_first_insert_error",
			"b_commit_response_lost",
			"between_rows_error_rolls_back_both",
			"both_attempts_fail",
			"concurrent_recovery",
			"same_number_retry",
		} {
			t.Run(name, func(t *testing.T) {
				scenario, ok := export.Scenarios[name]
				if !ok {
					t.Fatalf("artifact scenario %s missing", name)
				}
				if scenario.ProductRows != 312 || scenario.AuditRows != 312 || scenario.RequestsDuringRecovery != 0 {
					t.Fatalf("scenario %s metadata product=%d audit=%d requests=%d", name, scenario.ProductRows, scenario.AuditRows, scenario.RequestsDuringRecovery)
				}
				if len(scenario.Rows) != scenarioRowCounts[name] {
					t.Fatalf("scenario %s rows=%d want %d", name, len(scenario.Rows), scenarioRowCounts[name])
				}
				postgresTruncate(t, ctx, admin)
				postgresInsertRaw(t, ctx, admin, baselineRaw)
				expectedIDsByRun := map[string][]string{
					"kosis-artifact-baseline-run": {"kosis-artifact-baseline"},
				}
				for i, row := range scenario.Rows {
					if err := schemas.ValidateJobJudgmentV1(row.Judgment); err != nil {
						t.Fatalf("scenario %s row %d schema invalid: %v", name, i, err)
					}
					record, err := ParsePipelineJobJudgmentJSON(row.Judgment)
					if err != nil {
						t.Fatalf("scenario %s row %d parse invalid: %v", name, i, err)
					}
					if row.JudgmentID != record.JudgmentID || row.Job != record.Job || row.Domain != record.Domain || row.Slot != record.Slot {
						t.Fatalf("scenario %s row %d columns disagree with judgment JSON: row=%+v record_id=%s job=%s domain=%s slot=%s",
							name, i, row, record.JudgmentID, record.Job, record.Domain, record.Slot)
					}
					rowObserved, err := time.Parse(time.RFC3339, row.ObservedAt)
					if err != nil {
						t.Fatalf("scenario %s row %d observed_at: %v", name, i, err)
					}
					if !rowObserved.UTC().Equal(record.ObservedAt) {
						t.Fatalf("scenario %s row %d observed_at column=%s judgment=%s", name, i, rowObserved.UTC().Format(time.RFC3339), record.ObservedAt.UTC().Format(time.RFC3339))
					}
					postgresInsertRaw(t, ctx, admin, row.Judgment)
					runID := record.Execution.FlowRunID
					expectedIDsByRun[runID] = append(expectedIDsByRun[runID], record.JudgmentID)
				}
				rows, err := source.LoadHistory(ctx, PipelineJobHistoryQuery{Domain: "macro", From: from, To: now, Limit: 200})
				if err != nil {
					t.Fatalf("scenario %s load history: %v", name, err)
				}
				if len(rows) != len(scenario.Rows)+1 {
					t.Fatalf("scenario %s loaded rows=%d want %d including data-date baseline", name, len(rows), len(scenario.Rows)+1)
				}
				state, slot, hist, ev := postgresEvaluateRowsForSlot(t, "kosis_industry_collection", rows, from, now, "20261231T0000Z")
				if slot.Verdict != pipelineVerdictRecovered || !slot.Recovered || ev.Verdict.RecoveredSlots != 1 || hist.SlotSummary.Recovered != 1 {
					t.Fatalf("scenario %s did not yield recovered 1: slot=%+v eval=%+v summary=%+v", name, slot, ev.Verdict, hist.SlotSummary)
				}
				if len(state.Executions) != len(expectedIDsByRun) {
					t.Fatalf("scenario %s executions=%d want distinct runs=%d", name, len(state.Executions), len(expectedIDsByRun))
				}
				for runID, ids := range expectedIDsByRun {
					exec := postgresFindExecution(t, state, "run:"+runID)
					if len(exec.Observations) != 1 {
						t.Fatalf("scenario %s run %s observations=%d want 1", name, runID, len(exec.Observations))
					}
					evidence := pipelineRecordJudgmentIDs(exec.Current)
					for _, id := range ids {
						if !containsReview18String(evidence, id) {
							t.Fatalf("scenario %s run %s merged evidence missing %s in %v", name, runID, id, evidence)
						}
					}
				}
				events := postgresSlotHistoryEvents(hist, "20261231T0000Z")
				postgresRequireUniqueHistoryTransitions(t, events)
				if got := postgresRecoveredTransitionCount(events); got != 1 {
					t.Fatalf("scenario %s recovered transitions=%d want 1: %+v", name, got, events)
				}
				t.Logf("artifact_1778 scenario=%s rows=%d executions=%d recovered=1 observations=1_each evidence_complete=true recovered_transitions=1",
					name, len(scenario.Rows), len(state.Executions))
			})
		}
	})
}

type postgresArtifact1778Migration struct {
	File     string `json:"file"`
	Revision string `json:"revision"`
	SHA256   string `json:"sha256"`
}

type postgresArtifact1778Row struct {
	Domain     string          `json:"domain"`
	Job        string          `json:"job"`
	Judgment   json.RawMessage `json:"judgment"`
	JudgmentID string          `json:"judgment_id"`
	ObservedAt string          `json:"observed_at"`
	Slot       string          `json:"slot"`
}

type postgresArtifact1778Scenario struct {
	AuditRows              int                       `json:"audit_rows"`
	ProductRows            int                       `json:"product_rows"`
	RequestsDuringRecovery int                       `json:"requests_during_recovery"`
	Rows                   []postgresArtifact1778Row `json:"rows"`
}

type postgresArtifact1778 struct {
	Schema          string                                  `json:"schema"`
	Commit          string                                  `json:"commit"`
	Migration       postgresArtifact1778Migration           `json:"migration"`
	Relation        string                                  `json:"relation"`
	RelationColumns []string                                `json:"relation_columns"`
	Scenarios       map[string]postgresArtifact1778Scenario `json:"scenarios"`
	ScenariosSHA256 string                                  `json:"scenarios_sha256"`
}

func postgresKosisBaselineFixtureRaw(t *testing.T, judgmentID, runID, slot string, scheduledFor, observedAt time.Time, dataAsOf, freshnessValidUntil, nextScheduledAt string) []byte {
	t.Helper()
	raw := makeJudgmentJSON(t, map[string]any{
		"judgment_id": judgmentID, "job": "kosis_industry_collection",
		"flow_name": "datapan-job-kosis_industry_collection", "deployment_name": "kosis_industry_collection",
		"domain": "macro", "slot": slot, "observed_at": observedAt.UTC().Format(time.RFC3339),
		"execution": map[string]any{
			"flow_run_id": runID, "state_name": "Completed", "state_type": "COMPLETED",
			"outcome": "success", "scheduled_for": scheduledFor.UTC().Format(time.RFC3339),
			"started_at": scheduledFor.UTC().Format(time.RFC3339),
			"ended_at":   scheduledFor.Add(5 * time.Minute).UTC().Format(time.RFC3339), "auto_scheduled": true,
		},
		"storage": map[string]any{
			"status": "verified", "receipt_kind": "publish", "receipt_sha256": strings.Repeat("1", 64),
			"stored_at": observedAt.Add(-time.Minute).UTC().Format(time.RFC3339), "rows": int64(312), "location_class": "hf_bucket",
			"expected_outputs": int64(1), "complete_outputs": int64(1), "zero_row_outputs": int64(0),
		},
		"data": map[string]any{"as_of": dataAsOf, "as_of_basis": "manifest.asof", "row_count": int64(312)},
		"schedule": map[string]any{
			"cron": "0 9 28-31 * *", "timezone": "Asia/Seoul", "approved_state": "active",
			"deployment_paused": false, "schedule_active": true, "lifecycle": "activated", "activated_at": "2026-12-23T07:21:00Z",
		},
		"validity": map[string]any{
			"freshness_valid_until": freshnessValidUntil, "grace_seconds": int64(7200),
			"next_scheduled_at": nextScheduledAt,
		},
	})
	if err := schemas.ValidateJobJudgmentV1(raw); err != nil {
		t.Fatalf("kosis baseline fixture schema invalid: %v", err)
	}
	if _, err := ParsePipelineJobJudgmentJSON(raw); err != nil {
		t.Fatalf("kosis baseline fixture parse invalid: %v", err)
	}
	return raw
}

func postgresKosisArtifactBaselineRaw(t *testing.T) []byte {
	t.Helper()
	return postgresKosisBaselineFixtureRaw(t, "kosis-artifact-baseline", "kosis-artifact-baseline-run",
		"20261224T0000Z", time.Date(2026, 12, 24, 0, 0, 0, 0, time.UTC),
		time.Date(2026, 12, 24, 0, 10, 0, 0, time.UTC), "2026-12-24", "2026-12-31T00:10:00Z", "2026-12-28T00:00:00Z")
}

func postgresKosisNearBaselineRaw(t *testing.T) []byte {
	t.Helper()
	return postgresKosisBaselineFixtureRaw(t, "kosis-near-baseline", "kosis-near-baseline-run",
		"20261230T0000Z", time.Date(2026, 12, 30, 0, 0, 0, 0, time.UTC),
		time.Date(2026, 12, 30, 0, 10, 0, 0, time.UTC), "2026-12-30", "2027-01-09T00:10:00Z", "2026-12-31T00:00:00Z")
}

func postgresMutateRaw(t *testing.T, raw []byte, judgmentID string, observedAt time.Time, dropRecovery bool) []byte {
	t.Helper()
	var object map[string]any
	if err := json.Unmarshal(raw, &object); err != nil {
		t.Fatalf("decode judgment fixture: %v", err)
	}
	object["judgment_id"] = judgmentID
	object["observed_at"] = observedAt.UTC().Format(time.RFC3339)
	if dropRecovery {
		delete(object, "recovery")
	}
	out, err := json.Marshal(object)
	if err != nil {
		t.Fatalf("encode judgment fixture: %v", err)
	}
	if err := schemas.ValidateJobJudgmentV1(out); err != nil {
		t.Fatalf("mutated fixture schema invalid: %v", err)
	}
	if _, err := ParsePipelineJobJudgmentJSON(out); err != nil {
		t.Fatalf("mutated fixture parse invalid: %v", err)
	}
	return out
}

// postgresRecoveryTwoRows builds the two rows written for one recovery
// execution: a linked terminal row and a same-content, same-instant linkless
// execution row.
func postgresRecoveryTwoRows(t *testing.T, slot string, scheduledFor, observedAt time.Time, failureRun, recoveryRun, linkedID, linklessID string) (linked, linkless []byte) {
	t.Helper()
	linked = postgresJudgmentRaw(t, linkedID, slot, scheduledFor, observedAt, recoveryRun, "success", "2026-12-28", 500, failureRun)
	linkless = postgresMutateRaw(t, linked, linklessID, observedAt, true)
	return linked, linkless
}

func postgresFindExecution(t *testing.T, state pipelineJobState, key string) pipelineJobExecution {
	t.Helper()
	found := make([]pipelineJobExecution, 0, 1)
	for i := range state.Executions {
		if state.Executions[i].Key == key {
			found = append(found, state.Executions[i])
		}
	}
	if len(found) != 1 {
		t.Fatalf("execution %s count=%d want 1", key, len(found))
	}
	return found[0]
}

func postgresEvaluateRowsForSlot(t *testing.T, job string, rows []PipelineJobJudgment, from, to time.Time, key string) (pipelineJobState, pipelineSlotResult, PipelineJobHistoryDocument, pipelineJobEvaluation) {
	t.Helper()
	definition, ok := pipelineScheduledJobDefinitions[job]
	if !ok {
		t.Fatalf("unknown job %s", job)
	}
	ev := evaluateActiveJob(job, definition, rows, from, to, to)
	var slot *pipelineSlotResult
	for i := range ev.Verdict.Slots {
		if ev.Verdict.Slots[i].Slot == key {
			candidate := ev.Verdict.Slots[i]
			slot = &candidate
			break
		}
	}
	if slot == nil {
		t.Fatalf("slot %s missing from evaluation: %+v", key, ev.Verdict)
	}
	source := preparePipelineJobStateSource(rows, job, definition, from, from, to)
	state := source.stateAt(to)
	hist := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: definition.domain, From: from, To: to, Limit: 500}, rows, to)
	validateHistoryDocument(t, hist)
	return state, *slot, hist, ev
}

func postgresSlotHistoryEvents(hist PipelineJobHistoryDocument, key string) []PipelineJobHistoryEvent {
	out := make([]PipelineJobHistoryEvent, 0)
	for _, event := range hist.Events {
		if event.Slot == key {
			out = append(out, event)
		}
	}
	return out
}

func postgresRecoveredTransitionCount(events []PipelineJobHistoryEvent) int {
	count := 0
	for _, event := range events {
		if event.Recovered {
			count++
		}
	}
	return count
}

func postgresRequireUniqueHistoryTransitions(t *testing.T, events []PipelineJobHistoryEvent) {
	t.Helper()
	seen := map[string]bool{}
	for _, event := range events {
		sig := event.ObservedAt + "|" + event.EventType + "|" + event.Verdict + "|" + event.OriginalVerdict
		if event.Recovered {
			sig += "|recovered"
		} else {
			sig += "|not_recovered"
		}
		if seen[sig] {
			t.Fatalf("duplicate history transition %s in %+v", sig, events)
		}
		seen[sig] = true
	}
}
