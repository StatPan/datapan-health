package productdelivery

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func fakeCLIBinary(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "datapan")
	script := "#!/bin/sh\n" + body + "\n"
	if err := os.WriteFile(path, []byte(script), 0755); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestCheckCLIMatchMismatchAndObservationFailure(t *testing.T) {
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	config := func(binary string) CLIConfig {
		return CLIConfig{BinaryPath: binary, ApprovedVersion: "v0.1.40", ExecutionTimeoutSeconds: 5}
	}

	t.Setenv("PRODUCT_DELIVERY_TEST_SECRET", "must-not-inherit")
	matchBinary := fakeCLIBinary(t, `if [ -n "$PRODUCT_DELIVERY_TEST_SECRET" ]; then printf '%s\n' '{"version":"v9.9.9"}'; else printf '%s\n' '{"version":"v0.1.40"}'; fi`)
	match := CheckCLI(context.Background(), config(matchBinary), now)
	if match.State != StateOK || !match.MatchConfirmed || match.Reason != "cli_release_matches_approved" {
		t.Fatalf("expected isolated CLI match with scrubbed environment, got %+v", match)
	}

	old := CheckCLI(context.Background(), config(fakeCLIBinary(t, `printf '%s\n' '{"version":"v0.1.39"}'`)), now)
	if old.State != StateMismatch || old.Severity != SeverityWARN || old.Reason != "cli_old_release_fallback" || !strings.Contains(old.Detail, "v0.1.39") || !strings.Contains(old.Detail, "v0.1.40") {
		t.Fatalf("expected old-release fallback mismatch, got %+v", old)
	}
	newer := CheckCLI(context.Background(), config(fakeCLIBinary(t, `printf '%s\n' '{"version":"v0.2.0"}'`)), now)
	if newer.State != StateMismatch || newer.Reason != "cli_version_mismatch" {
		t.Fatalf("expected version mismatch, got %+v", newer)
	}

	failures := []struct {
		name       string
		binary     string
		config     CLIConfig
		wantReason string
	}{
		{name: "missing_binary", config: config(filepath.Join(t.TempDir(), "missing")), wantReason: "cli_execution_failed"},
		{name: "nonzero_exit", config: config(fakeCLIBinary(t, `printf '%s\n' '{"version":"v0.1.40"}'; exit 1`)), wantReason: "cli_execution_failed"},
		{name: "invalid_output", config: config(fakeCLIBinary(t, `printf '%s\n' 'not-json'`)), wantReason: "cli_output_invalid"},
		{name: "timeout", config: CLIConfig{BinaryPath: fakeCLIBinary(t, `/bin/sleep 2`), ApprovedVersion: "v0.1.40", ExecutionTimeoutSeconds: 1}, wantReason: "cli_execution_timeout"},
	}
	for _, testCase := range failures {
		t.Run(testCase.name, func(t *testing.T) {
			result := CheckCLI(context.Background(), testCase.config, now)
			if result.State != StateObservationFailed || result.MatchConfirmed || result.Reason != testCase.wantReason {
				t.Fatalf("expected observation failure %q, got %+v", testCase.wantReason, result)
			}
		})
	}
}

func TestCheckCLIApprovedVersionURL(t *testing.T) {
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	status := http.StatusOK
	document := map[string]any{"schema_version": CLIReleaseSchemaVersion, "version": "v0.1.40"}
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		writer.WriteHeader(status)
		_ = json.NewEncoder(writer).Encode(document)
	}))
	defer server.Close()
	binary := fakeCLIBinary(t, `printf '%s\n' '{"version":"v0.1.40"}'`)
	config := CLIConfig{BinaryPath: binary, ApprovedVersionURL: server.URL, ExecutionTimeoutSeconds: 5}
	result := CheckCLI(context.Background(), config, now)
	if result.State != StateOK || !result.MatchConfirmed {
		t.Fatalf("expected canonical release document match, got %+v", result)
	}
	document["version"] = "v0.1.41"
	result = CheckCLI(context.Background(), config, now)
	if result.State != StateMismatch || result.Reason != "cli_old_release_fallback" {
		t.Fatalf("expected old fallback against canonical URL, got %+v", result)
	}
	status = http.StatusServiceUnavailable
	result = CheckCLI(context.Background(), config, now)
	if result.State != StateObservationFailed || result.Reason != "cli_approved_release_lookup_failed" {
		t.Fatalf("expected approved release lookup observation failure, got %+v", result)
	}
	status = http.StatusOK
	document["version"] = "not-a-release"
	result = CheckCLI(context.Background(), config, now)
	if result.State != StateObservationFailed || result.Reason != "cli_approved_release_invalid" {
		t.Fatalf("expected approved release invalid observation failure, got %+v", result)
	}
}
