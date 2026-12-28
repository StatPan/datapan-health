package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/StatPan/datapan-health/internal/productdelivery"
)

func writeReadyFixture(t *testing.T) (configPath string) {
	t.Helper()
	root := t.TempDir()
	approved := []byte(`{"schema_version":"datapan.public-catalog-index.v1","generated_at":"2026-12-27T01:00:00Z","source_rights_generated_at":"2026-12-27T00:00:00Z","rights_boundary_note":"fixture","summary":{"total_datasets":1,"live_datasets":1,"deleted_404":0,"zone_b_hosted_eligible":1,"byo_local_only":0,"by_distribution_policy":{"hosted_pack_ok":1},"by_api_type":{"REST":1},"by_category":{"fixture":1}},"datasets":[]}`)
	public := []byte(`{"schema_version":"datapan.public-catalog-index.v1","generated_at":"2026-12-27T02:00:00Z","source_rights_generated_at":"2026-12-27T00:00:00Z","rights_boundary_note":"fixture","full_catalog_summary":{"total_datasets":1,"live_datasets":1,"deleted_404":0,"zone_b_hosted_eligible":1,"byo_local_only":0,"by_distribution_policy":{"hosted_pack_ok":1},"by_api_type":{"REST":1},"by_category":{"fixture":1}},"slice":{"kind":"top_live_by_request_count","limit":500,"count":0},"datasets":[]}`)
	webApproved := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) { _, _ = writer.Write(approved) }))
	t.Cleanup(webApproved.Close)
	webPublic := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) { _, _ = writer.Write(public) }))
	t.Cleanup(webPublic.Close)
	sourceSHA := strings.Repeat("a", 40)
	registry := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		switch request.URL.Path {
		case "/publication":
			_ = json.NewEncoder(writer).Encode(map[string]any{"schema_version": productdelivery.PublicationSchemaVersion, "source_sha": sourceSHA, "published_at": time.Now().UTC().Add(-time.Hour).Format(time.RFC3339)})
		case "/ack/" + sourceSHA:
			_ = json.NewEncoder(writer).Encode(map[string]any{"schema_version": productdelivery.PublicationAckSchemaVersion, "status": "read-back-confirmed", "publication": map[string]any{"source_sha": sourceSHA}})
		default:
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(registry.Close)
	binary := filepath.Join(root, "datapan")
	if err := os.WriteFile(binary, []byte("#!/bin/sh\nprintf '%s\\n' '{\"version\":\"v0.1.40\"}'\n"), 0755); err != nil {
		t.Fatal(err)
	}
	config := map[string]any{
		"schema_version":   productdelivery.ConfigSchemaVersion,
		"interval_minutes": 1,
		"web": map[string]any{
			"approved_catalog_url":    webApproved.URL + "/catalog.json",
			"public_catalog_url":      webPublic.URL + "/catalog.json",
			"request_timeout_seconds": 5,
		},
		"cli": map[string]any{
			"binary_path":               binary,
			"approved_version":          "v0.1.40",
			"execution_timeout_seconds": 5,
		},
		"registry_ack": map[string]any{
			"approved_publication_url": registry.URL + "/publication",
			"ack_url_template":         registry.URL + "/ack/{source_sha}",
			"request_timeout_seconds":  5,
		},
		"handoff": map[string]any{
			"mode":        productdelivery.HandoffModeFile,
			"outbox_path": filepath.Join(root, "handoff", "outbox.jsonl"),
		},
	}
	raw, err := json.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}
	configPath = filepath.Join(root, "config.json")
	if err := os.WriteFile(configPath, raw, 0600); err != nil {
		t.Fatal(err)
	}
	return configPath
}

func TestRunOnceProducesRedactedMatchReport(t *testing.T) {
	configPath := writeReadyFixture(t)
	statePath := filepath.Join(t.TempDir(), "state.json")
	statusPath := filepath.Join(t.TempDir(), "status.json")
	var stdout, stderr bytes.Buffer
	code := run(context.Background(), []string{"-config", configPath, "-state", statePath, "-status", statusPath, "-once"}, &stdout, &stderr)
	if code != 0 {
		t.Fatalf("expected exit 0, got %d stderr=%q", code, stderr.String())
	}
	statusRaw, err := os.ReadFile(statusPath)
	if err != nil {
		t.Fatalf("status file was not written: %v", err)
	}
	if err := json.Unmarshal(statusRaw, new(map[string]any)); err != nil {
		t.Fatalf("invalid status JSON: %v", err)
	}
	if strings.Contains(string(statusRaw), "http://") || strings.Contains(string(statusRaw), "127.0.0.1") {
		t.Fatalf("status file leaked a URL: %s", statusRaw)
	}
	if info, err := os.Lstat(statusPath); err != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0600 {
		t.Fatalf("status file must be regular 0600: info=%v err=%v", info, err)
	}
	var report productdelivery.Report
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatalf("invalid report JSON: %v", err)
	}
	if report.SchemaVersion != productdelivery.ReportSchemaVersion || len(report.Checks) != 3 || len(report.Handoff) != 0 {
		t.Fatalf("unexpected report: %+v", report)
	}
	for _, check := range report.Checks {
		if check.State != productdelivery.StateOK {
			t.Fatalf("expected match check, got %+v", check)
		}
	}
	if strings.Contains(stdout.String(), "http://") || strings.Contains(stdout.String(), "127.0.0.1") {
		t.Fatalf("command output leaked a URL: %s", stdout.String())
	}
	if stderr.Len() != 0 {
		t.Fatalf("unexpected stderr: %q", stderr.String())
	}
}

type cancelOnFirstWrite struct {
	once   sync.Once
	cancel context.CancelFunc
	buffer bytes.Buffer
}

func (writer *cancelOnFirstWrite) Write(data []byte) (int, error) {
	defer writer.once.Do(writer.cancel)
	return writer.buffer.Write(data)
}

func TestRunPeriodicExitsCleanlyOnContextCancel(t *testing.T) {
	configPath := writeReadyFixture(t)
	statePath := filepath.Join(t.TempDir(), "state.json")
	statusPath := filepath.Join(t.TempDir(), "status.json")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	writer := &cancelOnFirstWrite{cancel: cancel}
	var stderr bytes.Buffer
	code := run(ctx, []string{"-config", configPath, "-state", statePath, "-status", statusPath, "-interval", "5ms"}, writer, &stderr)
	if code != 0 {
		t.Fatalf("expected clean periodic exit, got %d stderr=%q", code, stderr.String())
	}
	if writer.buffer.Len() == 0 || !strings.Contains(writer.buffer.String(), productdelivery.ReportSchemaVersion) {
		t.Fatalf("periodic path produced no report: %q", writer.buffer.String())
	}
}

func TestRunOnceForceBypassesPerCheckSchedule(t *testing.T) {
	configPath := writeReadyFixture(t)
	root := t.TempDir()
	statePath := filepath.Join(root, "state.json")
	statusPath := filepath.Join(root, "status.json")
	var stdout, stderr bytes.Buffer
	if code := run(context.Background(), []string{"-config", configPath, "-state", statePath, "-status", statusPath, "-once"}, &stdout, &stderr); code != 0 {
		t.Fatalf("first once failed: code=%d stderr=%q", code, stderr.String())
	}
	stdout.Reset()
	if code := run(context.Background(), []string{"-config", configPath, "-state", statePath, "-status", statusPath, "-once"}, &stdout, &stderr); code != 0 {
		t.Fatalf("scheduled not-due once failed: code=%d stderr=%q", code, stderr.String())
	}
	var notDue productdelivery.Report
	if err := json.Unmarshal(stdout.Bytes(), &notDue); err != nil {
		t.Fatal(err)
	}
	for _, check := range notDue.Checks {
		if check.State != productdelivery.StateNotDue {
			t.Fatalf("second scheduled pass must skip not-due checks: %+v", notDue.Checks)
		}
	}
	stdout.Reset()
	if code := run(context.Background(), []string{"-config", configPath, "-state", statePath, "-status", statusPath, "-once", "-force"}, &stdout, &stderr); code != 0 {
		t.Fatalf("forced once failed: code=%d stderr=%q", code, stderr.String())
	}
	var forced productdelivery.Report
	if err := json.Unmarshal(stdout.Bytes(), &forced); err != nil {
		t.Fatal(err)
	}
	for _, check := range forced.Checks {
		if check.State != productdelivery.StateOK {
			t.Fatalf("forced pass must execute all checks: %+v", forced.Checks)
		}
	}
	if code := run(context.Background(), []string{"-config", configPath, "-state", statePath, "-status", statusPath, "-force"}, &bytes.Buffer{}, &bytes.Buffer{}); code != 2 {
		t.Fatalf("force without once must be rejected, got %d", code)
	}
}
