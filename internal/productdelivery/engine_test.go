package productdelivery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/StatPan/datapan-health/schemas"
)

type recordingSender struct {
	mu       sync.Mutex
	messages []HandoffMessage
	failNext int
}

func (sender *recordingSender) Send(_ context.Context, message HandoffMessage) error {
	sender.mu.Lock()
	defer sender.mu.Unlock()
	if sender.failNext > 0 {
		sender.failNext--
		return errHandoffUnavailable
	}
	sender.messages = append(sender.messages, message)
	return nil
}

func (sender *recordingSender) Lines() []string {
	sender.mu.Lock()
	defer sender.mu.Unlock()
	lines := make([]string, len(sender.messages))
	for index, message := range sender.messages {
		lines[index] = message.Line()
	}
	return lines
}

func (sender *recordingSender) FailNext(count int) {
	sender.mu.Lock()
	defer sender.mu.Unlock()
	sender.failNext = count
}

type productFixture struct {
	t              *testing.T
	mu             sync.Mutex
	webApproved    []byte
	webPublic      []byte
	webStatus      int
	cliModePath    string
	cliVersionPath string
	ackMode        string
	publication    publicationDocument
	config         Config
	statePath      string
	statusPath     string
	sender         *recordingSender
}

func newProductFixture(t *testing.T) *productFixture {
	t.Helper()
	root := t.TempDir()
	fixture := &productFixture{
		t:           t,
		webApproved: catalogFixture(false, "2026-12-27T00:00:00Z", "2026-12-27T01:00:00Z", 10, true),
		webPublic:   catalogFixture(true, "2026-12-27T00:00:00Z", "2026-12-27T02:00:00Z", 10, true),
		webStatus:   200,
		ackMode:     "confirmed",
		publication: publicationDocument{
			SchemaVersion: PublicationSchemaVersion,
			SourceSHA:     strings.Repeat("a", 40),
			PublishedAt:   "2026-12-28T07:00:00Z",
		},
		statePath:  filepath.Join(root, "state", "product-delivery-state.json"),
		statusPath: filepath.Join(root, "status", "product-delivery-status.json"),
		sender:     &recordingSender{},
	}

	approvedServer := httptestServer(t, func(writer http.ResponseWriter) {
		writer.WriteHeader(http.StatusOK)
		_, _ = writer.Write(fixture.webApproved)
	})
	publicServer := httptestServer(t, func(writer http.ResponseWriter) {
		fixture.mu.Lock()
		defer fixture.mu.Unlock()
		writer.WriteHeader(fixture.webStatus)
		_, _ = writer.Write(fixture.webPublic)
	})
	registryServer := httptestServerPath(t, func(writer http.ResponseWriter, request *http.Request) {
		fixture.mu.Lock()
		defer fixture.mu.Unlock()
		writer.Header().Set("Content-Type", "application/json")
		switch {
		case request.URL.Path == "/publication":
			_ = json.NewEncoder(writer).Encode(fixture.publication)
		case strings.HasPrefix(request.URL.Path, "/ack/"):
			switch fixture.ackMode {
			case "missing":
				writer.WriteHeader(http.StatusNotFound)
			case "status503":
				writer.WriteHeader(http.StatusServiceUnavailable)
			case "invalid":
				writer.WriteHeader(http.StatusOK)
				_, _ = writer.Write([]byte("{broken"))
			case "mismatch":
				writer.WriteHeader(http.StatusOK)
				_ = json.NewEncoder(writer).Encode(map[string]any{
					"schema_version": PublicationAckSchemaVersion,
					"status":         "read-back-confirmed",
					"publication":    map[string]any{"source_sha": strings.Repeat("f", 40)},
				})
			default:
				writer.WriteHeader(http.StatusOK)
				_ = json.NewEncoder(writer).Encode(map[string]any{
					"schema_version": PublicationAckSchemaVersion,
					"status":         "read-back-confirmed",
					"publication":    map[string]any{"source_sha": fixture.publication.SourceSHA},
				})
			}
		default:
			writer.WriteHeader(http.StatusNotFound)
		}
	})

	fixture.cliModePath = filepath.Join(root, "cli-mode")
	fixture.cliVersionPath = filepath.Join(root, "cli-version")
	fixture.writeCLI("match")
	binaryPath := filepath.Join(root, "datapan")
	script := fmt.Sprintf("#!/bin/sh\nIFS= read -r mode < '%s'\nif [ \"$mode\" != ok ]; then exit 4; fi\nIFS= read -r line < '%s'\nprintf '%%s\\n' \"$line\"\n", fixture.cliModePath, fixture.cliVersionPath)
	if err := os.WriteFile(binaryPath, []byte(script), 0755); err != nil {
		t.Fatal(err)
	}

	config := Config{
		SchemaVersion:   ConfigSchemaVersion,
		IntervalMinutes: 1,
		Web: WebConfig{
			ApprovedCatalogURL:    approvedServer + "/canonical.json",
			PublicCatalogURL:      publicServer + "/public.json",
			RequestTimeoutSeconds: 5,
		},
		CLI: CLIConfig{
			BinaryPath:              binaryPath,
			ApprovedVersion:         "v0.1.40",
			ExecutionTimeoutSeconds: 5,
		},
		RegistryACK: RegistryACKConfig{
			ApprovedPublicationURL: registryServer + "/publication",
			ACKURLTemplate:         registryServer + "/ack/{source_sha}",
			RequestTimeoutSeconds:  5,
		},
		Handoff: HandoffConfig{
			Mode:       HandoffModeFile,
			OutboxPath: filepath.Join(root, "handoff", "outbox.jsonl"),
		},
	}
	configPath := filepath.Join(root, "config.json")
	raw, err := json.Marshal(config)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(configPath, raw, 0600); err != nil {
		t.Fatal(err)
	}
	loaded, err := LoadConfig(configPath)
	if err != nil {
		t.Fatal(err)
	}
	fixture.config = loaded
	return fixture
}

func httptestServer(t *testing.T, handler func(writer http.ResponseWriter)) string {
	t.Helper()
	return httptestServerPath(t, func(writer http.ResponseWriter, _ *http.Request) { handler(writer) })
}

func httptestServerPath(t *testing.T, handler func(writer http.ResponseWriter, request *http.Request)) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(handler))
	t.Cleanup(server.Close)
	return server.URL
}

func (fixture *productFixture) writeCLI(mode string) {
	version := "{\"version\":\"v0.1.40\"}"
	switch mode {
	case "match":
		mode = "ok"
	case "old":
		mode = "ok"
		version = "{\"version\":\"v0.1.39\"}"
	case "bad":
		mode = "ok"
		version = "not-json"
	case "fail":
		// leave mode as fail
	}
	if err := os.WriteFile(fixture.cliModePath, []byte(mode+"\n"), 0600); err != nil {
		fixture.t.Fatal(err)
	}
	if err := os.WriteFile(fixture.cliVersionPath, []byte(version+"\n"), 0600); err != nil {
		fixture.t.Fatal(err)
	}
}

func (fixture *productFixture) setWeb(mode string) {
	fixture.mu.Lock()
	defer fixture.mu.Unlock()
	switch mode {
	case "match":
		fixture.webStatus = http.StatusOK
		fixture.webPublic = catalogFixture(true, "2026-12-27T00:00:00Z", "2026-12-27T02:00:00Z", 10, true)
	case "lag":
		fixture.webStatus = http.StatusOK
		fixture.webPublic = catalogFixture(true, "2026-12-26T00:00:00Z", "2026-12-27T02:00:00Z", 10, true)
	case "count":
		fixture.webStatus = http.StatusOK
		fixture.webPublic = catalogFixture(true, "2026-12-27T00:00:00Z", "2026-12-27T02:00:00Z", 9, true)
	case "rights":
		fixture.webStatus = http.StatusOK
		fixture.webPublic = catalogFixture(true, "2026-12-27T00:00:00Z", "2026-12-27T02:00:00Z", 10, false)
	case "status503":
		fixture.webStatus = http.StatusServiceUnavailable
		fixture.webPublic = nil
	case "invalid":
		fixture.webStatus = http.StatusOK
		fixture.webPublic = []byte("{broken")
	}
}

func (fixture *productFixture) setCLI(mode string) {
	fixture.writeCLI(mode)
}

func (fixture *productFixture) setACK(mode string) {
	fixture.mu.Lock()
	defer fixture.mu.Unlock()
	fixture.ackMode = mode
}

func (fixture *productFixture) setPublishedAt(value string) {
	fixture.mu.Lock()
	defer fixture.mu.Unlock()
	fixture.publication.PublishedAt = value
}

func (fixture *productFixture) engine() *Engine {
	fixture.t.Helper()
	engine, err := NewEngine(fixture.config, fixture.statePath, fixture.statusPath, fixture.sender)
	if err != nil {
		fixture.t.Fatal(err)
	}
	return engine
}

const fixtureBaseTimeRFC = "2026-12-28T08:00:00Z"

func fixtureBaseTime() time.Time {
	parsed, _ := time.Parse(time.RFC3339, fixtureBaseTimeRFC)
	return parsed
}

func (fixture *productFixture) setAllMatch() {
	fixture.setWeb("match")
	fixture.setCLI("match")
	fixture.setACK("confirmed")
	fixture.setPublishedAt(fixtureBaseTime().Add(-time.Hour).Format(time.RFC3339))
}

func TestEngineNormalMatchAndThreeMismatchCounterexamples(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setAllMatch()
	now := fixtureBaseTime()

	report, err := fixture.engine().RunOnce(context.Background(), now)
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Checks) != 3 || len(report.Handoff) != 0 || len(fixture.sender.Lines()) != 0 {
		t.Fatalf("normal match must emit no handoff: %+v", report)
	}
	for _, check := range report.Checks {
		if check.State != StateOK || check.AlertOpen {
			t.Fatalf("expected normal match check, got %+v", check)
		}
	}

	fixture.setWeb("lag")
	fixture.setCLI("old")
	fixture.setACK("missing")
	fixture.setPublishedAt(now.Add(-7 * time.Hour).Format(time.RFC3339))
	report, err = fixture.engine().RunOnce(context.Background(), now.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Handoff) != 3 {
		t.Fatalf("expected three alert handoff events, got %+v", report.Handoff)
	}
	expectedReasons := map[string]string{
		SourceWeb:      "web_snapshot_lag",
		SourceCLI:      "cli_old_release_fallback",
		SourceRegistry: "registry_ack_missing_over_6h",
	}
	for _, check := range report.Checks {
		if check.State != StateMismatch || !check.AlertOpen || check.AlertSeverity != SeverityWARN {
			t.Fatalf("expected open WARN mismatch for %s, got %+v", check.Source, check)
		}
		if !strings.Contains(check.Reason, expectedReasons[check.Source]) {
			t.Fatalf("unexpected reason for %s: %+v", check.Source, check)
		}
	}
	lines := fixture.sender.Lines()
	if len(lines) != 3 {
		t.Fatalf("expected three canonical alert lines, got %q", lines)
	}
	expectedPrefixes := []string{
		"🟠 WARN [datapan-web-freshness] [web-catalog] mismatch: web_snapshot_lag",
		"🟠 WARN [datapan-cli-fallback] [cli-release] mismatch: cli_old_release_fallback",
		"🟠 WARN [datapan-registry-publication-ack] [registry-ack] publication ACK missing: >6h elapsed",
	}
	for index, line := range lines {
		if !strings.HasPrefix(line, expectedPrefixes[index]) {
			t.Fatalf("unexpected canonical alert line %d: %q", index, line)
		}
		if match := responderLinePattern.FindStringSubmatch(line); match == nil {
			t.Fatalf("alert line does not match responder contract: %q", line)
		}
	}

	// The count and rights counterexamples are also independently detected.
	for _, mode := range []string{"count", "rights"} {
		fixture.setAllMatch()
		fixture.setWeb(mode)
		result := CheckWeb(context.Background(), fixture.config.Web, now)
		if result.State != StateMismatch || result.MatchConfirmed {
			t.Fatalf("expected web %s mismatch, got %+v", mode, result)
		}
	}
}

func TestEngineNaturalRecoveryAndRecurrence(t *testing.T) {
	fixture := newProductFixture(t)
	now := fixtureBaseTime()
	fixture.setWeb("lag")
	fixture.setCLI("old")
	fixture.setACK("missing")
	fixture.setPublishedAt(now.Add(-7 * time.Hour).Format(time.RFC3339))

	report, err := fixture.engine().RunOnce(context.Background(), now)
	if err != nil || len(report.Handoff) != 3 {
		t.Fatalf("expected alert pass, report=%+v err=%v", report, err)
	}
	alertLines := fixture.sender.Lines()

	fixture.setAllMatch()
	report, err = fixture.engine().RunOnce(context.Background(), now.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Handoff) != 3 {
		t.Fatalf("expected three resolved events, got %+v", report.Handoff)
	}
	for _, check := range report.Checks {
		if check.State != StateOK || check.AlertOpen || check.AlertSeverity != "" {
			t.Fatalf("expected closed match check, got %+v", check)
		}
	}
	lines := fixture.sender.Lines()
	if len(lines) != 6 {
		t.Fatalf("expected 3 alerts + 3 resolved lines, got %q", lines)
	}
	for index := 0; index < 3; index++ {
		alert := responderLinePattern.FindStringSubmatch(alertLines[index])
		resolved := responderLinePattern.FindStringSubmatch(lines[index+3])
		if resolved == nil || resolved[1] != "✅ RESOLVED" || resolved[2] != alert[2] || resolved[3] != alert[3] {
			t.Fatalf("resolved line must match open alert source/target: alert=%q resolved=%q", alertLines[index], lines[index+3])
		}
	}

	// Repeating a matching pass cannot duplicate recovery or any handoff.
	report, err = fixture.engine().RunOnce(context.Background(), now.Add(2*time.Hour))
	if err != nil || len(report.Handoff) != 0 || len(fixture.sender.Lines()) != 6 {
		t.Fatalf("expected no duplicate recovery: report=%+v err=%v", report, err)
	}

	// Recurrence after recovery opens and sends a fresh alert even within 6h.
	fixture.setWeb("lag")
	fixture.setCLI("old")
	fixture.setACK("missing")
	fixture.setPublishedAt(now.Add(3*time.Hour - 7*time.Hour).Format(time.RFC3339))
	report, err = fixture.engine().RunOnce(context.Background(), now.Add(3*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Handoff) != 3 || len(fixture.sender.Lines()) != 9 {
		t.Fatalf("expected recurrence to send new alerts, handoff=%+v lines=%q", report.Handoff, fixture.sender.Lines())
	}
	for _, event := range report.Handoff {
		if event.Kind != EventAlert {
			t.Fatalf("expected new alert event on recurrence, got %+v", event)
		}
	}
	fixture.setAllMatch()
	report, err = fixture.engine().RunOnce(context.Background(), now.Add(4*time.Hour))
	if err != nil || len(report.Handoff) != 3 || len(fixture.sender.Lines()) != 12 {
		t.Fatalf("expected second recovery: report=%+v err=%v", report, err)
	}
}

func TestEngineObservationFailureNeverResolvesOrLooksNormal(t *testing.T) {
	fixture := newProductFixture(t)
	now := fixtureBaseTime()
	fixture.setWeb("status503")
	fixture.setCLI("fail")
	fixture.setACK("status503")

	report, err := fixture.engine().RunOnce(context.Background(), now)
	if err != nil {
		t.Fatal(err)
	}
	wantReasons := map[string]string{
		SourceWeb:      "web_public_catalog_lookup_failed",
		SourceCLI:      "cli_execution_failed",
		SourceRegistry: "registry_ack_lookup_failed",
	}
	for _, check := range report.Checks {
		if check.State != StateObservationFailed || check.Reason != wantReasons[check.Source] || !check.AlertOpen {
			t.Fatalf("expected distinct observation failure, got %+v", check)
		}
	}
	for _, line := range fixture.sender.Lines() {
		if strings.Contains(line, "RESOLVED") || !strings.HasPrefix(line, "🟠 WARN ") || !strings.Contains(line, "observation failed: ") {
			t.Fatalf("observation failure must never emit RESOLVED or look normal: %q", line)
		}
	}
	lineCount := len(fixture.sender.Lines())
	report, err = fixture.engine().RunOnce(context.Background(), now.Add(time.Minute))
	if err != nil || len(fixture.sender.Lines()) != lineCount {
		t.Fatalf("repeat observation failure should be suppressed, report=%+v err=%v lines=%q", report, err, fixture.sender.Lines())
	}
	for _, event := range report.Handoff {
		if event.Kind != EventSuppressed {
			t.Fatalf("expected suppressed repeat observation failure, got %+v", event)
		}
	}

	// An observation failure while a mismatch alert is open must not resolve it.
	fixture.setAllMatch()
	report, err = fixture.engine().RunOnce(context.Background(), now.Add(2*time.Minute))
	if err != nil || len(report.Handoff) != 3 {
		t.Fatalf("expected clean recovery, report=%+v err=%v", report, err)
	}
	fixture.setWeb("lag")
	if _, err := fixture.engine().RunOnce(context.Background(), now.Add(3*time.Minute)); err != nil {
		t.Fatal(err)
	}
	beforeFailure := len(fixture.sender.Lines())
	fixture.setWeb("status503")
	report, err = fixture.engine().RunOnce(context.Background(), now.Add(4*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if report.Checks[0].State != StateObservationFailed || !report.Checks[0].AlertOpen {
		t.Fatalf("observation failure must keep the existing mismatch alert open: %+v", report.Checks[0])
	}
	if len(fixture.sender.Lines()) != beforeFailure {
		t.Fatalf("observation failure must not emit any resolution or upgrade: %q", fixture.sender.Lines())
	}

	fixture.setWeb("match")
	report, err = fixture.engine().RunOnce(context.Background(), now.Add(5*time.Minute))
	if err != nil || report.Checks[0].State != StateOK || !strings.HasPrefix(fixture.sender.Lines()[beforeFailure], "✅ RESOLVED [datapan-web-freshness] [web-catalog] ") {
		t.Fatalf("recovery must only occur after matching readback: report=%+v err=%v lines=%q", report, err, fixture.sender.Lines())
	}

	// CLI invalid output is also an observation failure, not a normal match.
	fixture.setCLI("bad")
	cliResult := CheckCLI(context.Background(), fixture.config.CLI, now)
	if cliResult.State != StateObservationFailed || cliResult.Reason != "cli_output_invalid" {
		t.Fatalf("expected invalid CLI output observation failure, got %+v", cliResult)
	}
	fixture.setACK("status503")
	registryInvalid := CheckRegistryACK(context.Background(), fixture.config.RegistryACK, now)
	if registryInvalid.State != StateObservationFailed {
		t.Fatalf("expected ACK observation failure not to become normal: %+v", registryInvalid)
	}
}

func TestEngineDedupSeverityEscalationAndRestart(t *testing.T) {
	fixture := newProductFixture(t)
	now := fixtureBaseTime()
	fixture.setWeb("lag")
	fixture.setCLI("match")
	fixture.setACK("confirmed")
	fixture.setPublishedAt(now.Add(-time.Hour).Format(time.RFC3339))

	// First alert, then suppression inside 6h across an engine restart.
	report, err := fixture.engine().RunOnce(context.Background(), now)
	if err != nil || len(report.Handoff) != 1 || report.Handoff[0].Kind != EventAlert {
		t.Fatalf("expected initial web alert: report=%+v err=%v", report, err)
	}
	report, err = fixture.engine().RunOnce(context.Background(), now.Add(5*time.Hour+59*time.Minute))
	if err != nil || len(report.Handoff) != 1 || report.Handoff[0].Kind != EventSuppressed || len(fixture.sender.Lines()) != 1 {
		t.Fatalf("expected 6h duplicate suppression after restart: report=%+v err=%v lines=%q", report, err, fixture.sender.Lines())
	}
	report, err = fixture.engine().RunOnce(context.Background(), now.Add(6*time.Hour))
	if err != nil || len(report.Handoff) != 1 || report.Handoff[0].Kind != EventReminder || len(fixture.sender.Lines()) != 2 {
		t.Fatalf("expected reminder after 6h: report=%+v err=%v lines=%q", report, err, fixture.sender.Lines())
	}
	if !strings.HasPrefix(fixture.sender.Lines()[1], "🟠 WARN [datapan-web-freshness] [web-catalog] ") {
		t.Fatalf("unexpected reminder line: %q", fixture.sender.Lines()[1])
	}

	// Registry missing crosses the 24h boundary within 6h of the WARN; the
	// escalation must send immediately and later reminders must stay CRITICAL.
	start := now.Add(7 * time.Hour)
	fixture.setWeb("match")
	fixture.setCLI("match")
	fixture.setACK("missing")
	fixture.setPublishedAt(start.Add(-23*time.Hour - 59*time.Minute).Format(time.RFC3339))
	report, err = fixture.engine().RunOnce(context.Background(), start)
	if err != nil {
		t.Fatal(err)
	}
	registryWarn := findCheck(report, SourceRegistry)
	if registryWarn.State != StateMismatch || registryWarn.AlertSeverity != SeverityWARN {
		t.Fatalf("expected registry WARN at 23h59m, got %+v", registryWarn)
	}
	lineCount := len(fixture.sender.Lines())
	if last := fixture.sender.Lines()[lineCount-1]; !strings.HasPrefix(last, "🟠 WARN [datapan-registry-publication-ack] [registry-ack] ") {
		t.Fatalf("expected registry WARN line, got %q", last)
	}

	report, err = fixture.engine().RunOnce(context.Background(), start.Add(2*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	registryCritical := findCheck(report, SourceRegistry)
	if registryCritical.AlertSeverity != SeverityCRITICAL || len(report.Handoff) != 1 || report.Handoff[0].Kind != EventEscalation || report.Handoff[0].Severity != SeverityCRITICAL {
		t.Fatalf("expected immediate WARN->CRITICAL escalation, check=%+v handoff=%+v", registryCritical, report.Handoff)
	}
	lineCount = len(fixture.sender.Lines())
	if last := fixture.sender.Lines()[lineCount-1]; !strings.HasPrefix(last, "🔴 CRITICAL [datapan-registry-publication-ack] [registry-ack] ") {
		t.Fatalf("expected registry CRITICAL line, got %q", last)
	}

	// Same-severity repeat is suppressed; after 6h the reminder remains CRITICAL.
	report, err = fixture.engine().RunOnce(context.Background(), start.Add(4*time.Minute))
	if err != nil || len(report.Handoff) != 1 || report.Handoff[0].Kind != EventSuppressed || len(fixture.sender.Lines()) != lineCount {
		t.Fatalf("expected critical suppression within 6h: report=%+v err=%v", report, err)
	}
	report, err = fixture.engine().RunOnce(context.Background(), start.Add(6*time.Hour+2*time.Minute))
	if err != nil || len(report.Handoff) != 1 || report.Handoff[0].Kind != EventReminder || !strings.HasPrefix(fixture.sender.Lines()[lineCount], "🔴 CRITICAL [datapan-registry-publication-ack] [registry-ack] ") {
		t.Fatalf("expected CRITICAL reminder, report=%+v err=%v lines=%q", report, err, fixture.sender.Lines())
	}

	// Stop with an open alert, resolve while stopped, restart: one RESOLVED.
	lineCount = len(fixture.sender.Lines())
	fixture.setACK("confirmed")
	report, err = fixture.engine().RunOnce(context.Background(), start.Add(7*time.Hour))
	if err != nil || len(report.Handoff) != 1 || report.Handoff[0].Kind != EventResolved || len(fixture.sender.Lines()) != lineCount+1 {
		t.Fatalf("expected one RESOLVED after restart: report=%+v err=%v", report, err)
	}
	if last := fixture.sender.Lines()[lineCount]; !strings.HasPrefix(last, "✅ RESOLVED [datapan-registry-publication-ack] [registry-ack] ") {
		t.Fatalf("unexpected registry resolved line: %q", last)
	}
	report, err = fixture.engine().RunOnce(context.Background(), start.Add(8*time.Hour))
	if err != nil || len(report.Handoff) != 0 || len(fixture.sender.Lines()) != lineCount+1 {
		t.Fatalf("restart after recovery must not duplicate RESOLVED: report=%+v err=%v", report, err)
	}
}

func TestEngineStopRestartDoesNotMissMismatchOrRecovery(t *testing.T) {
	fixture := newProductFixture(t)
	now := fixtureBaseTime()
	fixture.setAllMatch()
	if _, err := fixture.engine().RunOnce(context.Background(), now); err != nil {
		t.Fatal(err)
	}

	// Stop clean, introduce mismatches while stopped, restart: alerts still sent.
	fixture.setWeb("lag")
	fixture.setCLI("old")
	fixture.setACK("missing")
	fixture.setPublishedAt(now.Add(-7 * time.Hour).Format(time.RFC3339))
	report, err := fixture.engine().RunOnce(context.Background(), now.Add(time.Hour))
	if err != nil || len(report.Handoff) != 3 || len(fixture.sender.Lines()) != 3 {
		t.Fatalf("restart must detect mismatches that started during downtime: report=%+v err=%v", report, err)
	}

	// Stop with open alerts, recover all copies while stopped, restart: each
	// open alert resolves exactly once.
	fixture.setAllMatch()
	report, err = fixture.engine().RunOnce(context.Background(), now.Add(2*time.Hour))
	if err != nil || len(report.Handoff) != 3 || len(fixture.sender.Lines()) != 6 {
		t.Fatalf("restart must emit recovery for alerts resolved during downtime: report=%+v err=%v", report, err)
	}
	for _, event := range report.Handoff {
		if event.Kind != EventResolved {
			t.Fatalf("expected resolved event, got %+v", event)
		}
	}
	report, err = fixture.engine().RunOnce(context.Background(), now.Add(3*time.Hour))
	if err != nil || len(report.Handoff) != 0 || len(fixture.sender.Lines()) != 6 {
		t.Fatalf("repeated restart must not duplicate completion: report=%+v err=%v", report, err)
	}
}

func TestEngineSendFailurePreservesStateForRetry(t *testing.T) {
	fixture := newProductFixture(t)
	now := fixtureBaseTime()
	fixture.setWeb("lag")
	fixture.setAllOtherMatchForWeb()

	fixture.sender.FailNext(1)
	report, err := fixture.engine().RunOnce(context.Background(), now)
	if err == nil {
		t.Fatal("expected handoff send failure error")
	}
	if len(report.Handoff) != 1 || report.Handoff[0].Kind != EventSendFailed || report.Checks[0].AlertOpen {
		t.Fatalf("failed alert send must not mark open: report=%+v", report)
	}
	report, err = fixture.engine().RunOnce(context.Background(), now.Add(time.Minute))
	if err != nil || len(report.Handoff) != 1 || report.Handoff[0].Kind != EventAlert || !report.Checks[0].AlertOpen {
		t.Fatalf("next pass must retry alert: report=%+v err=%v", report, err)
	}

	fixture.setWeb("match")
	fixture.sender.FailNext(1)
	report, err = fixture.engine().RunOnce(context.Background(), now.Add(2*time.Minute))
	if err == nil || len(report.Handoff) != 1 || report.Handoff[0].Kind != EventSendFailed || !report.Checks[0].AlertOpen {
		t.Fatalf("failed resolved send must keep alert open: report=%+v err=%v", report, err)
	}
	report, err = fixture.engine().RunOnce(context.Background(), now.Add(3*time.Minute))
	if err != nil || len(report.Handoff) != 1 || report.Handoff[0].Kind != EventResolved || report.Checks[0].AlertOpen {
		t.Fatalf("next pass must retry resolution: report=%+v err=%v", report, err)
	}
	if len(fixture.sender.Lines()) != 2 {
		t.Fatalf("expected one alert and one resolved, got %q", fixture.sender.Lines())
	}
}

func (fixture *productFixture) setAllOtherMatchForWeb() {
	fixture.setCLI("match")
	fixture.setACK("confirmed")
	fixture.setPublishedAt(fixtureBaseTime().Add(-time.Hour).Format(time.RFC3339))
}

func TestEnginePeriodicInvocationPath(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setWeb("lag")
	fixture.setAllOtherMatchForWeb()
	now := fixtureBaseTime()
	engine := fixture.engine()
	engine.now = func() time.Time { return now }

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	passes := 0
	var events []string
	go func() {
		done <- engine.RunPeriodic(ctx, 10*time.Millisecond, func(report Report, err error) {
			if err != nil {
				t.Errorf("periodic pass error: %v", err)
			}
			passes++
			for _, event := range report.Handoff {
				events = append(events, event.Kind)
				if event.Kind == EventAlert {
					fixture.setWeb("match")
					now = now.Add(time.Minute)
				}
				if event.Kind == EventResolved {
					cancel()
				}
			}
		})
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatal("periodic invocation path did not complete alert and recovery")
	}
	if passes < 2 || len(events) < 2 || events[0] != EventAlert || events[len(events)-1] != EventResolved {
		t.Fatalf("unexpected periodic sequence passes=%d events=%v lines=%q", passes, events, fixture.sender.Lines())
	}
	if len(fixture.sender.Lines()) != 2 {
		t.Fatalf("expected one alert and one resolved through periodic path, got %q", fixture.sender.Lines())
	}
}

func findCheck(report Report, source string) ReportCheck {
	for _, check := range report.Checks {
		if check.Source == source {
			return check
		}
	}
	return ReportCheck{}
}

type attemptSender struct {
	mu         sync.Mutex
	attempts   []HandoffMessage
	failBefore int
	err        error
}

func (sender *attemptSender) Send(_ context.Context, message HandoffMessage) error {
	sender.mu.Lock()
	defer sender.mu.Unlock()
	sender.attempts = append(sender.attempts, message)
	if len(sender.attempts) <= sender.failBefore {
		if sender.err != nil {
			return sender.err
		}
		return errHandoffUnavailable
	}
	return nil
}

func (sender *attemptSender) Attempts() []HandoffMessage {
	sender.mu.Lock()
	defer sender.mu.Unlock()
	return append([]HandoffMessage(nil), sender.attempts...)
}

func (sender *attemptSender) SetFailBefore(count int) {
	sender.mu.Lock()
	defer sender.mu.Unlock()
	sender.failBefore = count
}

func TestEnginePerCheckSchedulesPersistNextRunAndForce(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setAllMatch()
	fixture.config.Web.IntervalMinutes = 1440
	fixture.config.CLI.IntervalMinutes = 10080
	fixture.config.RegistryACK.IntervalMinutes = 360
	now := fixtureBaseTime()

	engine := fixture.engine()
	report, err := engine.RunOnce(context.Background(), now)
	if err != nil {
		t.Fatal(err)
	}
	for _, check := range report.Checks {
		if check.State != StateOK {
			t.Fatalf("first pass must execute every check immediately: %+v", report.Checks)
		}
	}
	state, err := loadState(fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	for name, want := range map[string]time.Time{
		"web":          now.Add(1440 * time.Minute),
		"cli":          now.Add(10080 * time.Minute),
		"registry_ack": now.Add(360 * time.Minute),
	} {
		if !state.Checks[name].NextRunAt.Equal(want) {
			t.Fatalf("next_run_at for %s = %v, want %v", name, state.Checks[name].NextRunAt, want)
		}
	}
	status, err := loadStatus(fixture.statusPath, fixture.config)
	if err != nil {
		t.Fatal(err)
	}
	if status.Checks["web"].IntervalMinutes != 1440 || status.Checks["cli"].IntervalMinutes != 10080 || status.Checks["registry_ack"].IntervalMinutes != 360 {
		t.Fatalf("status intervals mismatch: %+v", status.Checks)
	}

	// A new engine instance reloads schedule state: only Registry ACK is due at +6h.
	atSixHours := now.Add(6 * time.Hour)
	report, err = fixture.engine().RunOnce(context.Background(), atSixHours)
	if err != nil {
		t.Fatal(err)
	}
	if got := findCheck(report, SourceWeb); got.State != StateNotDue || got.Reason != "check_not_due" {
		t.Fatalf("web must not run before daily due time: %+v", got)
	}
	if got := findCheck(report, SourceCLI); got.State != StateNotDue || got.Reason != "check_not_due" {
		t.Fatalf("cli must not run before weekly due time: %+v", got)
	}
	encodedNotDue, err := json.Marshal(report)
	if err != nil {
		t.Fatal(err)
	}
	if err := schemas.ValidateProductDeliveryReportV1(encodedNotDue); err != nil {
		t.Fatalf("not_due report failed schema validation: %v", err)
	}
	if got := findCheck(report, SourceRegistry); got.State != StateOK {
		t.Fatalf("registry_ack must run at +6h: %+v", got)
	}
	state, err = loadState(fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	if !state.Checks["web"].NextRunAt.Equal(now.Add(1440*time.Minute)) || !state.Checks["cli"].NextRunAt.Equal(now.Add(10080*time.Minute)) || !state.Checks["registry_ack"].NextRunAt.Equal(atSixHours.Add(360*time.Minute)) {
		t.Fatalf("schedule state after +6h pass mismatch: %+v", state.Checks)
	}

	// At +24h web is due; cli remains not due.
	atDay := now.Add(24 * time.Hour)
	report, err = fixture.engine().RunOnce(context.Background(), atDay)
	if err != nil {
		t.Fatal(err)
	}
	if got := findCheck(report, SourceWeb); got.State != StateOK {
		t.Fatalf("web must run at daily boundary: %+v", got)
	}
	if got := findCheck(report, SourceCLI); got.State != StateNotDue {
		t.Fatalf("cli must stay not due at +24h: %+v", got)
	}
	if got := findCheck(report, SourceRegistry); got.State != StateOK {
		t.Fatalf("registry_ack must catch up when due: %+v", got)
	}

	// At +7d cli becomes due.
	atWeek := now.Add(7 * 24 * time.Hour)
	report, err = fixture.engine().RunOnce(context.Background(), atWeek)
	if err != nil {
		t.Fatal(err)
	}
	if got := findCheck(report, SourceCLI); got.State != StateOK {
		t.Fatalf("cli must run at weekly boundary: %+v", got)
	}
	state, err = loadState(fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	if !state.Checks["cli"].NextRunAt.Equal(atWeek.Add(10080 * time.Minute)) {
		t.Fatalf("cli next_run_at was not advanced at weekly run: %v", state.Checks["cli"].NextRunAt)
	}

	// Forced one-shot bypasses next_run_at and advances all schedules from now.
	forcedAt := atWeek.Add(time.Minute)
	report, err = fixture.engine().RunForced(context.Background(), forcedAt)
	if err != nil {
		t.Fatal(err)
	}
	for _, check := range report.Checks {
		if check.State != StateOK {
			t.Fatalf("forced pass must execute all checks: %+v", report.Checks)
		}
	}
	state, err = loadState(fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	if !state.Checks["web"].NextRunAt.Equal(forcedAt.Add(1440*time.Minute)) || !state.Checks["cli"].NextRunAt.Equal(forcedAt.Add(10080*time.Minute)) || !state.Checks["registry_ack"].NextRunAt.Equal(forcedAt.Add(360*time.Minute)) {
		t.Fatalf("forced pass schedule state mismatch: %+v", state.Checks)
	}
}

func TestEngineStableKeyDetailChangeDedupReleaseAndImmediateRecurrence(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setWeb("lag")
	fixture.setAllOtherMatchForWeb()
	now := fixtureBaseTime()

	report, err := fixture.engine().RunOnce(context.Background(), now)
	if err != nil || len(report.Handoff) != 1 || report.Handoff[0].Kind != EventAlert {
		t.Fatalf("expected initial alert: report=%+v err=%v", report, err)
	}
	firstAttempts := fixture.sender.messages
	if len(firstAttempts) != 1 {
		t.Fatalf("expected one delivered alert, got %+v", firstAttempts)
	}
	firstID := firstAttempts[0].DeliveryID
	firstSummary := firstAttempts[0].gatewaySummary()
	if !strings.HasPrefix(firstSummary, "[web-catalog] ") || !strings.HasPrefix(firstAttempts[0].Line(), "🟠 WARN [datapan-web-freshness] [web-catalog] ") {
		t.Fatalf("unexpected initial alert key: %q / %q", firstAttempts[0].Line(), firstSummary)
	}

	// Trailing detail changes inside the 6h window must still be suppressed
	// under the same stable incident key.
	fixture.setWeb("count")
	report, err = fixture.engine().RunOnce(context.Background(), now.Add(time.Minute))
	if err != nil || len(report.Handoff) != 1 || report.Handoff[0].Kind != EventSuppressed {
		t.Fatalf("changed detail must remain suppressed inside 6h: report=%+v err=%v", report, err)
	}
	if len(fixture.sender.messages) != 1 {
		t.Fatalf("suppressed changed detail must not send another alert: %+v", fixture.sender.Lines())
	}

	// After 6h dedup releases for the same incident key with the changed detail.
	report, err = fixture.engine().RunOnce(context.Background(), now.Add(6*time.Hour))
	if err != nil || len(report.Handoff) != 1 || report.Handoff[0].Kind != EventReminder || len(fixture.sender.messages) != 2 {
		t.Fatalf("expected 6h dedup release reminder: report=%+v err=%v lines=%q", report, err, fixture.sender.Lines())
	}
	reminder := fixture.sender.messages[1]
	if reminder.DeliveryID == firstID || !strings.HasPrefix(reminder.gatewaySummary(), "[web-catalog] ") || !strings.HasPrefix(reminder.Line(), "🟠 WARN [datapan-web-freshness] [web-catalog] mismatch: web_count_mismatch") {
		t.Fatalf("unexpected reminder identity/key: %+v line=%q", reminder, reminder.Line())
	}

	// Confirmed recovery uses the standard wire marker and the same target key.
	fixture.setWeb("match")
	report, err = fixture.engine().RunOnce(context.Background(), now.Add(6*time.Hour+time.Minute))
	if err != nil || len(report.Handoff) != 1 || report.Handoff[0].Kind != EventResolved || len(fixture.sender.messages) != 3 {
		t.Fatalf("expected recovery: report=%+v err=%v lines=%q", report, err, fixture.sender.Lines())
	}
	resolved := fixture.sender.messages[2]
	if !strings.HasPrefix(resolved.Line(), "✅ RESOLVED [datapan-web-freshness] [web-catalog] ") || !strings.HasPrefix(resolved.gatewaySummary(), "[web-catalog] ") || resolved.DeliveryID == firstID || resolved.DeliveryID == reminder.DeliveryID {
		t.Fatalf("unexpected recovered message: %+v line=%q", resolved, resolved.Line())
	}
	if got := resolved.Level; got != LevelRESOLVED {
		t.Fatalf("unexpected recovery level: %q", got)
	}

	// Same-cause recurrence after recovery re-alerts immediately even inside 6h
	// of the previous alert/reminder transition.
	fixture.setWeb("lag")
	report, err = fixture.engine().RunOnce(context.Background(), now.Add(6*time.Hour+2*time.Minute))
	if err != nil || len(report.Handoff) != 1 || report.Handoff[0].Kind != EventAlert || len(fixture.sender.messages) != 4 {
		t.Fatalf("recurrence after recovery must re-alert immediately: report=%+v err=%v lines=%q", report, err, fixture.sender.Lines())
	}
	recurrence := fixture.sender.messages[3]
	if recurrence.DeliveryID == firstID || recurrence.DeliveryID == resolved.DeliveryID || !strings.HasPrefix(recurrence.gatewaySummary(), "[web-catalog] ") {
		t.Fatalf("unexpected recurrence message: %+v", recurrence)
	}
}

func TestEngineCustomRecoveryMarker(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setWeb("lag")
	fixture.setAllOtherMatchForWeb()
	fixture.config.Handoff.RecoveryMarker = "🛠 RECOVERED"
	now := fixtureBaseTime()
	if _, err := fixture.engine().RunOnce(context.Background(), now); err != nil {
		t.Fatal(err)
	}
	fixture.setWeb("match")
	report, err := fixture.engine().RunOnce(context.Background(), now.Add(time.Minute))
	if err != nil || len(report.Handoff) != 1 || report.Handoff[0].Kind != EventResolved {
		t.Fatalf("expected custom-marker recovery: report=%+v err=%v", report, err)
	}
	if last := fixture.sender.Lines()[len(fixture.sender.Lines())-1]; !strings.HasPrefix(last, "🛠 RECOVERED [datapan-web-freshness] [web-catalog] ") {
		t.Fatalf("custom recovery marker not used on wire line: %q", last)
	}
}

func TestEngineRecoveryOnlyAfterSuccessfulWarningSend(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setWeb("lag")
	fixture.setAllOtherMatchForWeb()
	now := fixtureBaseTime()
	fixture.sender.FailNext(1)
	report, err := fixture.engine().RunOnce(context.Background(), now)
	if err == nil || len(report.Handoff) != 1 || report.Handoff[0].Kind != EventSendFailed {
		t.Fatalf("expected failed warning send: report=%+v err=%v", report, err)
	}
	// Product recovers before the failed warning is retried. The pending
	// warning is retried first; while that retry still fails, no RESOLVED may
	// be emitted because no warning has succeeded yet.
	fixture.setWeb("match")
	fixture.sender.FailNext(1)
	report, err = fixture.engine().RunOnce(context.Background(), now.Add(time.Minute))
	if err == nil || len(report.Handoff) != 1 || report.Handoff[0].Kind != EventSendFailed {
		t.Fatalf("failed warning retry must not recover: report=%+v err=%v", report, err)
	}
	if len(fixture.sender.Lines()) != 0 {
		t.Fatalf("recovery without successful warning must emit nothing: lines=%q", fixture.sender.Lines())
	}
	for _, event := range report.Handoff {
		if event.Kind == EventResolved {
			t.Fatalf("RESOLVED emitted without successful warning: %+v", report.Handoff)
		}
	}
	// Once the warning retry succeeds, the open alert is reconciled and the
	// current matching observation sends the recovery in the same pass.
	report, err = fixture.engine().RunOnce(context.Background(), now.Add(2*time.Minute))
	if err != nil || len(report.Handoff) != 2 || report.Handoff[0].Kind != EventAlert || report.Handoff[1].Kind != EventResolved || report.Checks[0].AlertOpen {
		t.Fatalf("warning retry must reconcile before recovery: report=%+v err=%v", report, err)
	}
	if lines := fixture.sender.Lines(); len(lines) != 2 || !strings.HasPrefix(lines[0], "🟠 WARN [datapan-web-freshness] [web-catalog] ") || !strings.HasPrefix(lines[1], "✅ RESOLVED [datapan-web-freshness] [web-catalog] ") {
		t.Fatalf("unexpected warning+recovery delivery: %q", lines)
	}

	// Once a warning send succeeds, a failed recovery is retried with the same
	// delivery identity and marker until delivered.
	fixture2 := newProductFixture(t)
	fixture2.setWeb("lag")
	fixture2.setAllOtherMatchForWeb()
	fixture2.sender.FailNext(1)
	if _, err := fixture2.engine().RunOnce(context.Background(), now); err == nil {
		t.Fatal("expected first warning attempt to fail")
	}
	report, err = fixture2.engine().RunOnce(context.Background(), now.Add(time.Minute))
	if err != nil || len(report.Handoff) != 1 || report.Handoff[0].Kind != EventAlert || !report.Checks[0].AlertOpen {
		t.Fatalf("warning retry must succeed and open alert: report=%+v err=%v", report, err)
	}
	warningID := fixture2.sender.messages[0].DeliveryID
	fixture2.setWeb("match")
	fixture2.sender.FailNext(1)
	report, err = fixture2.engine().RunOnce(context.Background(), now.Add(2*time.Minute))
	if err == nil || len(report.Handoff) != 1 || report.Handoff[0].Kind != EventSendFailed || !report.Checks[0].AlertOpen {
		t.Fatalf("failed recovery must keep prior warning open: report=%+v err=%v", report, err)
	}
	report, err = fixture2.engine().RunOnce(context.Background(), now.Add(3*time.Minute))
	if err != nil || len(report.Handoff) != 1 || report.Handoff[0].Kind != EventResolved || report.Checks[0].AlertOpen {
		t.Fatalf("recovery retry must succeed: report=%+v err=%v", report, err)
	}
	if _, err := fixture2.engine().RunOnce(context.Background(), now.Add(4*time.Minute)); err != nil {
		t.Fatal(err)
	}
	resolvedLine := fixture2.sender.Lines()[len(fixture2.sender.Lines())-1]
	if !strings.HasPrefix(resolvedLine, "✅ RESOLVED [datapan-web-freshness] [web-catalog] ") || len(fixture2.sender.messages) != 2 || fixture2.sender.messages[1].DeliveryID == warningID {
		t.Fatalf("unexpected recovery delivery: lines=%q messages=%+v", fixture2.sender.Lines(), fixture2.sender.messages)
	}
}

func TestEngineLostWarningResponseReconcilesBeforeRecovery(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setWeb("lag")
	fixture.setAllOtherMatchForWeb()
	sender := &attemptSender{failBefore: 1}
	engine, err := NewEngine(fixture.config, fixture.statePath, fixture.statusPath, sender)
	if err != nil {
		t.Fatal(err)
	}
	now := fixtureBaseTime()
	if _, err := engine.RunOnce(context.Background(), now); err == nil {
		t.Fatal("expected ambiguous warning send failure")
	}
	// The gateway may have accepted the warning even though the response was
	// lost. Retry the identical pending warning before sending recovery.
	fixture.setWeb("match")
	report, err := engine.RunOnce(context.Background(), now.Add(time.Minute))
	if err != nil || len(report.Handoff) != 2 || report.Handoff[0].Kind != EventAlert || report.Handoff[1].Kind != EventResolved || report.Checks[0].AlertOpen {
		t.Fatalf("lost warning response must reconcile then recover: report=%+v err=%v", report, err)
	}
	attempts := sender.Attempts()
	if len(attempts) != 3 {
		t.Fatalf("expected warning attempt, idempotent warning retry, and recovery; got %d", len(attempts))
	}
	if attempts[0].DeliveryID != attempts[1].DeliveryID || attempts[0].gatewayPayload() != attempts[1].gatewayPayload() {
		t.Fatalf("warning retry must reuse exact delivery identity/body: %+v vs %+v", attempts[0], attempts[1])
	}
	if attempts[2].Level != LevelRESOLVED || attempts[2].DeliveryID == attempts[0].DeliveryID {
		t.Fatalf("unexpected recovery transition: %+v", attempts[2])
	}
	state, err := loadState(fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	if len(state.Alerts) != 0 || len(state.Pending) != 0 {
		t.Fatalf("reconciled recovery must close alert and clear pending: %+v", state)
	}
}

func TestEnginePendingRecoveryRecurrenceIsNotSwallowed(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setWeb("lag")
	fixture.setAllOtherMatchForWeb()
	sender := &attemptSender{}
	engine, err := NewEngine(fixture.config, fixture.statePath, fixture.statusPath, sender)
	if err != nil {
		t.Fatal(err)
	}
	now := fixtureBaseTime()
	if _, err := engine.RunOnce(context.Background(), now); err != nil {
		t.Fatal(err)
	}
	fixture.setWeb("match")
	sender.SetFailBefore(2)
	report, err := engine.RunOnce(context.Background(), now.Add(time.Minute))
	if err == nil || len(report.Handoff) != 1 || report.Handoff[0].Kind != EventSendFailed || !report.Checks[0].AlertOpen {
		t.Fatalf("expected failed recovery with alert still open: report=%+v err=%v", report, err)
	}

	// Recurrence observed while recovery is pending must not be swallowed.
	fixture.setWeb("lag")
	report, err = engine.RunOnce(context.Background(), now.Add(2*time.Minute))
	if err != nil || len(report.Handoff) != 2 || report.Handoff[0].Kind != EventResolved || report.Handoff[1].Kind != EventAlert || !report.Checks[0].AlertOpen || report.Checks[0].State != StateMismatch {
		t.Fatalf("pending recovery recurrence must resolve then re-alert: report=%+v err=%v", report, err)
	}
	attempts := sender.Attempts()
	if len(attempts) != 4 {
		t.Fatalf("expected alert, failed recovery, recovery retry, new alert; got %d", len(attempts))
	}
	if attempts[1].DeliveryID != attempts[2].DeliveryID || attempts[1].gatewayPayload() != attempts[2].gatewayPayload() {
		t.Fatalf("recovery retry must reuse exact delivery identity/body: %+v vs %+v", attempts[1], attempts[2])
	}
	if attempts[3].Level != SeverityWARN || attempts[3].DeliveryID == attempts[1].DeliveryID || !strings.HasPrefix(attempts[3].gatewaySummary(), "[web-catalog] mismatch: web_snapshot_lag") {
		t.Fatalf("recurrence after pending recovery must be a new alert: %+v", attempts[3])
	}
	state, err := loadState(fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	if len(state.Pending) != 0 {
		t.Fatalf("recurrence alert must clear pending recovery: %+v", state.Pending)
	}
	alert, open := state.Alerts[alertKey(SourceWeb, TargetWeb)]
	if !open || alert.Severity != SeverityWARN {
		t.Fatalf("recurrence must leave fresh alert open: %+v", state.Alerts)
	}
}

func TestEnginePendingFailurePreservesCadenceAndAppliesDeferredObservation(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setWeb("lag")
	fixture.setAllOtherMatchForWeb()
	fixture.config.Web.IntervalMinutes = 360
	fixture.config.CLI.IntervalMinutes = 10080
	fixture.config.RegistryACK.IntervalMinutes = 1440
	sender := &attemptSender{failBefore: 10}
	engine, err := NewEngine(fixture.config, fixture.statePath, fixture.statusPath, sender)
	if err != nil {
		t.Fatal(err)
	}
	now := fixtureBaseTime()
	if _, err := engine.RunOnce(context.Background(), now); err == nil {
		t.Fatal("expected initial warning send failure")
	}
	due := now.Add(6 * time.Hour)
	report, err := engine.RunOnce(context.Background(), due)
	if err == nil || findCheck(report, SourceWeb).State != StateMismatch {
		t.Fatalf("expected due mismatch observation with failed pending retry: report=%+v err=%v", report, err)
	}
	state, err := loadState(fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	if !state.Checks["web"].NextRunAt.Equal(due.Add(6 * time.Hour)) {
		t.Fatalf("pending retry failure must still advance due schedule: next=%s", state.Checks["web"].NextRunAt)
	}
	if deferred, ok := state.Deferred[alertKey(SourceWeb, TargetWeb)]; !ok || deferred.State != StateMismatch {
		t.Fatalf("completed blocked observation must be retained durably: %+v", state.Deferred)
	}
	report, err = engine.RunOnce(context.Background(), due.Add(time.Minute))
	if err == nil || findCheck(report, SourceWeb).State != StateNotDue {
		t.Fatalf("next heartbeat must not repeat due check: report=%+v err=%v", report, err)
	}
	status, _, _ := readStatusFile(t, fixture.statusPath)
	if status.Checks["web"].LastPassAt == nil || !status.Checks["web"].LastPassAt.Equal(due) {
		t.Fatalf("blocked observation status timestamp changed: %+v", status.Checks["web"])
	}
	sender.SetFailBefore(0)
	report, err = engine.RunOnce(context.Background(), due.Add(2*time.Minute))
	if err != nil {
		t.Fatalf("pending reconciliation pass failed: %v", err)
	}
	state, err = loadState(fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	if len(state.Pending) != 0 || len(state.Deferred) != 0 {
		t.Fatalf("reconciled warning and deferred observation must clear state: pending=%+v deferred=%+v", state.Pending, state.Deferred)
	}
	alert, open := state.Alerts[alertKey(SourceWeb, TargetWeb)]
	if !open || alert.Severity != SeverityWARN {
		t.Fatalf("deferred mismatch must preserve open warning alert: %+v", state.Alerts)
	}
	if webCheck := findCheck(report, SourceWeb); webCheck.State != StateNotDue || !webCheck.AlertOpen || webCheck.AlertSeverity != SeverityWARN {
		t.Fatalf("reconciled skipped report must expose open alert: %+v", webCheck)
	}
	if len(sender.Attempts()) != 4 {
		t.Fatalf("expected one reconciled warning send without duplicate observation: attempts=%d", len(sender.Attempts()))
	}
}

func TestEngineDeferredRecurrenceDuringPendingRecoveryIsNotSwallowed(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setWeb("lag")
	fixture.setAllOtherMatchForWeb()
	fixture.config.Web.IntervalMinutes = 60
	fixture.config.CLI.IntervalMinutes = 10080
	fixture.config.RegistryACK.IntervalMinutes = 1440
	sender := &attemptSender{}
	engine, err := NewEngine(fixture.config, fixture.statePath, fixture.statusPath, sender)
	if err != nil {
		t.Fatal(err)
	}
	now := fixtureBaseTime()
	if _, err := engine.RunOnce(context.Background(), now); err != nil {
		t.Fatal(err)
	}
	fixture.setWeb("match")
	sender.SetFailBefore(2)
	if _, err := engine.RunOnce(context.Background(), now.Add(time.Hour)); err == nil {
		t.Fatal("expected failed recovery")
	}
	fixture.setWeb("lag")
	sender.SetFailBefore(len(sender.Attempts()) + 1)
	recurrenceAt := now.Add(2 * time.Hour)
	report, err := engine.RunOnce(context.Background(), recurrenceAt)
	if err == nil || findCheck(report, SourceWeb).State != StateMismatch {
		t.Fatalf("expected due recurrence observation with failed recovery retry: report=%+v err=%v", report, err)
	}
	state, err := loadState(fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	if !state.Checks["web"].NextRunAt.Equal(recurrenceAt.Add(time.Hour)) {
		t.Fatalf("blocked recovery retry must still advance due schedule: next=%s", state.Checks["web"].NextRunAt)
	}
	if deferred, ok := state.Deferred[alertKey(SourceWeb, TargetWeb)]; !ok || deferred.State != StateMismatch {
		t.Fatalf("recurrence must be retained as deferred observation: %+v", state.Deferred)
	}
	sender.SetFailBefore(0)
	report, err = engine.RunOnce(context.Background(), recurrenceAt.Add(time.Minute))
	if err != nil {
		t.Fatalf("reconciled recurrence pass failed: %v", err)
	}
	if len(report.Handoff) != 2 || report.Handoff[0].Kind != EventResolved || report.Handoff[1].Kind != EventAlert {
		t.Fatalf("deferred recurrence must resolve then re-alert: report=%+v", report.Handoff)
	}
	attempts := sender.Attempts()
	if len(attempts) != 5 {
		t.Fatalf("expected alert, failed recovery, failed recovery retry, reconciled recovery, recurrence alert; got %d", len(attempts))
	}
	if attempts[1].DeliveryID != attempts[2].DeliveryID || attempts[2].DeliveryID != attempts[3].DeliveryID || attempts[2].gatewayPayload() != attempts[3].gatewayPayload() {
		t.Fatalf("recovery retry must keep persisted identity/body: %+v vs %+v", attempts[2], attempts[3])
	}
	if attempts[4].Level != SeverityWARN || attempts[4].DeliveryID == attempts[3].DeliveryID || !strings.HasPrefix(attempts[4].gatewaySummary(), "[web-catalog] mismatch: web_snapshot_lag") {
		t.Fatalf("deferred recurrence must emit a fresh alert: %+v", attempts[4])
	}
	state, err = loadState(fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	if len(state.Pending) != 0 || len(state.Deferred) != 0 {
		t.Fatalf("deferred recurrence reconciliation must clear state: pending=%+v deferred=%+v", state.Pending, state.Deferred)
	}
	alert, open := state.Alerts[alertKey(SourceWeb, TargetWeb)]
	if !open || alert.Severity != SeverityWARN {
		t.Fatalf("deferred recurrence must leave alert open: %+v", state.Alerts)
	}
}

func TestEngineDeferredQueueReplaysRecurrenceAndRecoveryDuringExtendedOutage(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setWeb("lag")
	fixture.setAllOtherMatchForWeb()
	fixture.config.Web.IntervalMinutes = 60
	fixture.config.CLI.IntervalMinutes = 10080
	fixture.config.RegistryACK.IntervalMinutes = 1440
	sender := &attemptSender{}
	engine, err := NewEngine(fixture.config, fixture.statePath, fixture.statusPath, sender)
	if err != nil {
		t.Fatal(err)
	}
	now := fixtureBaseTime()
	if _, err := engine.RunOnce(context.Background(), now); err != nil {
		t.Fatal(err)
	}
	sender.SetFailBefore(10)
	fixture.setWeb("match")
	if _, err := engine.RunOnce(context.Background(), now.Add(time.Hour)); err == nil {
		t.Fatal("expected recovery send failure")
	}
	fixture.setWeb("lag")
	if _, err := engine.RunOnce(context.Background(), now.Add(2*time.Hour)); err == nil {
		t.Fatal("expected recovery retry failure")
	}
	fixture.setWeb("match")
	if _, err := engine.RunOnce(context.Background(), now.Add(3*time.Hour)); err == nil {
		t.Fatal("expected recovery retry failure")
	}
	state, err := loadState(fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	queue := deferredChain(state.Deferred[alertKey(SourceWeb, TargetWeb)])
	if len(queue) != 2 || queue[0].State != StateMismatch || queue[1].State != StateOK {
		t.Fatalf("extended outage must retain ordered deferred observations: %+v", queue)
	}
	sender.SetFailBefore(0)
	restarted, err := NewEngine(fixture.config, fixture.statePath, fixture.statusPath, sender)
	if err != nil {
		t.Fatal(err)
	}
	report, err := restarted.RunOnce(context.Background(), now.Add(3*time.Hour+time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Handoff) != 3 || report.Handoff[0].Kind != EventResolved || report.Handoff[1].Kind != EventAlert || report.Handoff[2].Kind != EventResolved {
		t.Fatalf("deferred queue must replay recovery, recurrence, and recovery: %+v", report.Handoff)
	}
	attempts := sender.Attempts()
	if len(attempts) != 7 {
		t.Fatalf("expected warning, failed recovery, two failed retries, recovered, recurring alert, and recovery; got %d", len(attempts))
	}
	if attempts[1].DeliveryID != attempts[4].DeliveryID || attempts[1].gatewayPayload() != attempts[4].gatewayPayload() {
		t.Fatalf("pending recovery retry must keep exact identity/body: %+v vs %+v", attempts[1], attempts[4])
	}
	if attempts[5].Level != SeverityWARN || attempts[5].DeliveryID == attempts[4].DeliveryID || attempts[6].Level != LevelRESOLVED || attempts[6].DeliveryID == attempts[5].DeliveryID {
		t.Fatalf("deferred recurrence/recovery transitions mismatch: %+v", attempts[4:])
	}
	state, err = loadState(fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	if len(state.Pending) != 0 || len(state.Deferred) != 0 || len(state.Alerts) != 0 {
		t.Fatalf("replayed extended outage must converge to closed state: pending=%+v deferred=%+v alerts=%+v", state.Pending, state.Deferred, state.Alerts)
	}
}

func TestEngineDeferredQueueCoalescesRepeatedObservationsAcrossOverflow(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setWeb("lag")
	fixture.setAllOtherMatchForWeb()
	fixture.config.Web.IntervalMinutes = 1
	fixture.config.CLI.IntervalMinutes = 10080
	fixture.config.RegistryACK.IntervalMinutes = 1440
	sender := &attemptSender{}
	engine, err := NewEngine(fixture.config, fixture.statePath, fixture.statusPath, sender)
	if err != nil {
		t.Fatal(err)
	}
	now := fixtureBaseTime()
	ctx := context.Background()
	if _, err := engine.RunOnce(ctx, now); err != nil {
		t.Fatal(err)
	}
	sender.SetFailBefore(1000)
	fixture.setWeb("match")
	if _, err := engine.RunOnce(ctx, now.Add(time.Minute)); err == nil {
		t.Fatal("expected failed recovery")
	}
	fixture.setWeb("lag")
	if _, err := engine.RunOnce(ctx, now.Add(2*time.Minute)); err == nil {
		t.Fatal("expected failed recovery retry")
	}
	fixture.setWeb("match")
	for minute := 3; minute <= 70; minute++ {
		report, err := engine.RunOnce(ctx, now.Add(time.Duration(minute)*time.Minute))
		if err == nil || findCheck(report, SourceWeb).State != StateOK {
			t.Fatalf("unexpected pass at +%dm: report=%+v err=%v", minute, report, err)
		}
	}
	state, err := loadState(fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	queue := deferredChain(state.Deferred[alertKey(SourceWeb, TargetWeb)])
	if len(queue) != 2 || queue[0].State != StateMismatch || queue[1].State != StateOK {
		t.Fatalf("repeated equivalent observations must coalesce without losing recurrence: %+v", queue)
	}
	sender.SetFailBefore(0)
	restarted, err := NewEngine(fixture.config, fixture.statePath, fixture.statusPath, sender)
	if err != nil {
		t.Fatal(err)
	}
	report, err := restarted.RunOnce(ctx, now.Add(70*time.Minute+time.Second))
	if err != nil {
		t.Fatal(err)
	}
	if len(report.Handoff) != 3 || report.Handoff[0].Kind != EventResolved || report.Handoff[1].Kind != EventAlert || report.Handoff[2].Kind != EventResolved {
		t.Fatalf("coalesced outage observations must replay recovery, recurrence, and recovery: %+v", report.Handoff)
	}
}

func TestEngineCurrentObservationStaysBehindRemainingDeferredQueue(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setAllMatch()
	fixture.config.Web.IntervalMinutes = 10
	fixture.config.CLI.IntervalMinutes = 10080
	fixture.config.RegistryACK.IntervalMinutes = 10080
	ctx := context.Background()
	start := fixtureBaseTime()
	fixture.setWeb("lag")
	fixture.sender.FailNext(1)
	if _, err := fixture.engine().RunOnce(ctx, start); err == nil {
		t.Fatal("expected initial pending warning")
	}
	state, err := loadState(fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	key := alertKey(SourceWeb, TargetWeb)
	fixture.setWeb("lag")
	lag := CheckWeb(ctx, fixture.config.Web, start)
	fixture.setWeb("count")
	count := CheckWeb(ctx, fixture.config.Web, start)
	fixture.setWeb("match")
	match := CheckWeb(ctx, fixture.config.Web, start)
	chain := make([]DeferredObservation, 0, MaxDeferredReplayPerPass+1)
	for index := 0; index < MaxDeferredReplayPerPass; index++ {
		result := lag
		if index%2 != 0 {
			result = count
		}
		chain = append(chain, deferredObservationFromResult(result, start.Add(time.Duration(index+1)*10*time.Minute)))
	}
	last := start.Add(time.Duration(MaxDeferredReplayPerPass+1) * 10 * time.Minute)
	chain = append(chain, deferredObservationFromResult(match, last))
	setDeferredChain(&state, key, chain)
	due := last.Add(10 * time.Minute)
	state.Checks["web"] = CheckScheduleState{NextRunAt: due}
	for _, name := range []string{"cli", "registry_ack"} {
		state.Checks[name] = CheckScheduleState{NextRunAt: due.Add(24 * time.Hour)}
	}
	state.LastPassAt = last
	if err := saveState(fixture.statePath, state); err != nil {
		t.Fatal(err)
	}
	fixture.setWeb("lag")
	report, err := fixture.engine().RunOnce(ctx, due)
	if err != nil || findCheck(report, SourceWeb).State != StateMismatch {
		t.Fatalf("cap-limited replay pass mismatch: report=%+v err=%v", report, err)
	}
	state, err = loadState(fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	if queue := deferredChain(state.Deferred[key]); len(queue) != 2 || queue[0].State != StateOK || queue[1].State != StateMismatch {
		t.Fatalf("current mismatch must queue behind remaining recovery: %+v", queue)
	}
	if report, err = fixture.engine().RunOnce(ctx, due.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	state, err = loadState(fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	if len(state.Deferred) != 0 {
		t.Fatalf("remaining deferred queue must drain: %+v", state.Deferred)
	}
	if _, open := state.Alerts[key]; !open {
		t.Fatalf("newer mismatch must remain open after deferred recovery: %+v", state.Alerts)
	}
	lines := fixture.sender.Lines()
	if len(lines) != 3 || !strings.HasPrefix(lines[1], "✅ RESOLVED [datapan-web-freshness] [web-catalog] ") || !strings.HasPrefix(lines[2], "🟠 WARN [datapan-web-freshness] [web-catalog] ") {
		t.Fatalf("ordered replay mismatch: %q", lines)
	}
}

func TestEngineCapacityPressureDoesNotAdvanceUnsavedCheck(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setAllMatch()
	fixture.config.Web.IntervalMinutes = 1
	fixture.config.CLI.IntervalMinutes = 10080
	fixture.config.RegistryACK.IntervalMinutes = 10080
	fixture.setWeb("lag")
	ctx := context.Background()
	start := fixtureBaseTime()
	fixture.sender.FailNext(1)
	if _, err := fixture.engine().RunOnce(ctx, start); err == nil {
		t.Fatal("expected initial pending web warning")
	}
	state, err := loadState(fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	webKey := alertKey(SourceWeb, TargetWeb)
	fixture.setWeb("lag")
	lag := CheckWeb(ctx, fixture.config.Web, start)
	fixture.setWeb("match")
	match := CheckWeb(ctx, fixture.config.Web, start)
	setQueue := func(count int) time.Time {
		chain := make([]DeferredObservation, count)
		for index := range chain {
			result := lag
			if index%2 == 0 {
				result = match
			}
			chain[index] = deferredObservationFromResult(result, start.Add(time.Duration(index+1)*time.Minute))
		}
		setDeferredChain(&state, webKey, chain)
		last := start.Add(time.Duration(count) * time.Minute)
		due := last.Add(time.Minute)
		state.LastPassAt = last
		state.Checks["web"] = CheckScheduleState{NextRunAt: due.Add(time.Minute)}
		state.Checks["cli"] = CheckScheduleState{NextRunAt: due}
		state.Checks["registry_ack"] = CheckScheduleState{NextRunAt: due.Add(24 * time.Hour)}
		return due
	}
	low, high := 1, 6000
	for low < high {
		middle := (low + high + 1) / 2
		setQueue(middle)
		raw, err := json.Marshal(state)
		if err != nil {
			t.Fatal(err)
		}
		if len(raw) <= MaxStateFileBytes-30 {
			low = middle
		} else {
			high = middle - 1
		}
	}
	due := setQueue(low)
	if err := saveState(fixture.statePath, state); err != nil {
		t.Fatal(err)
	}
	fixture.setCLI("old")
	fixture.sender.FailNext(1)
	report, err := fixture.engine().RunOnce(ctx, due)
	if !errors.Is(err, errProductDeliveryState) {
		t.Fatalf("expected state-capacity error: report=%+v err=%v", report, err)
	}
	state, err = loadState(fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	cliKey := alertKey(SourceCLI, TargetCLI)
	_, cliPending := state.Pending[cliKey]
	_, cliDeferred := state.Deferred[cliKey]
	_, cliOpen := state.Alerts[cliKey]
	if cliPending || cliDeferred || cliOpen || state.Checks["cli"].NextRunAt.After(due) {
		t.Fatalf("unsaved CLI observation must stay due: pending=%t deferred=%t open=%t next=%s due=%s", cliPending, cliDeferred, cliOpen, state.Checks["cli"].NextRunAt, due)
	}
}

type panicSender struct{}

func (panicSender) Send(context.Context, HandoffMessage) error {
	panic("simulate interruption during handoff after pending commit")
}

func TestEnginePersistedPendingCarriesScheduleAcrossInterruption(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setAllMatch()
	fixture.config.Web.IntervalMinutes = 60
	fixture.config.CLI.IntervalMinutes = 10080
	fixture.config.RegistryACK.IntervalMinutes = 10080
	ctx := context.Background()
	start := fixtureBaseTime()
	if _, err := fixture.engine().RunOnce(ctx, start); err != nil {
		t.Fatal(err)
	}
	due := start.Add(time.Hour)
	fixture.setWeb("lag")
	interrupted, err := NewEngine(fixture.config, fixture.statePath, fixture.statusPath, panicSender{})
	if err != nil {
		t.Fatal(err)
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected simulated interruption")
			}
		}()
		_, _ = interrupted.RunOnce(ctx, due)
	}()
	state, err := loadState(fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	if _, exists := state.Pending[alertKey(SourceWeb, TargetWeb)]; !exists {
		t.Fatal("completed observation must persist pending transition")
	}
	if !state.Checks["web"].NextRunAt.Equal(due.Add(time.Hour)) {
		t.Fatalf("pending transition write must atomically carry next schedule: %s", state.Checks["web"].NextRunAt)
	}
	report, err := fixture.engine().RunOnce(ctx, due.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if web := findCheck(report, SourceWeb); web.State != StateNotDue {
		t.Fatalf("interrupted completed check must not re-run early: %+v", web)
	}
	after, err := loadState(fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	if !after.Checks["web"].NextRunAt.Equal(due.Add(time.Hour)) {
		t.Fatalf("restart changed persisted schedule: %s", after.Checks["web"].NextRunAt)
	}
}

func TestEngineInterruptedObservationStatusReconciledOnRestart(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setAllMatch()
	fixture.config.Web.IntervalMinutes = 10080
	fixture.config.CLI.IntervalMinutes = 10080
	fixture.config.RegistryACK.IntervalMinutes = 10080
	ctx := context.Background()
	start := fixtureBaseTime()
	if _, err := fixture.engine().RunOnce(ctx, start); err != nil {
		t.Fatal(err)
	}
	due := start.Add(7 * 24 * time.Hour)
	fixture.mu.Lock()
	fixture.webStatus = 503
	fixture.mu.Unlock()
	interrupted, err := NewEngine(fixture.config, fixture.statePath, fixture.statusPath, panicSender{})
	if err != nil {
		t.Fatal(err)
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected simulated interruption")
			}
		}()
		_, _ = interrupted.RunOnce(ctx, due)
	}()
	state, err := loadState(fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	pending, exists := state.Pending[alertKey(SourceWeb, TargetWeb)]
	if !exists || pending.Reason != "web_public_catalog_lookup_failed" || !state.Checks["web"].NextRunAt.Equal(due.Add(7*24*time.Hour)) {
		t.Fatalf("unexpected pending=%+v next=%v", pending, state.Checks["web"].NextRunAt)
	}
	if _, err := fixture.engine().RunOnce(ctx, due.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	status, _, _ := readStatusFile(t, fixture.statusPath)
	check := status.Checks["web"]
	if check.LastPassAt == nil || !check.LastPassAt.Equal(due) || check.LastErrorAt == nil || !check.LastErrorAt.Equal(due) || check.LastError != pending.Reason || check.ConsecutiveErrors != 1 {
		t.Fatalf("interrupted observation status not reconciled: %+v", check)
	}
}

func TestEngineMultiDueInterruptionPersistsSiblingSchedulesAndReplays(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setAllMatch()
	fixture.setWeb("lag")
	fixture.config.Web.IntervalMinutes = 60
	fixture.config.CLI.IntervalMinutes = 60
	fixture.config.RegistryACK.IntervalMinutes = 60
	countPath := filepath.Join(t.TempDir(), "cli-executions")
	binary := fixture.config.CLI.BinaryPath
	script, err := os.ReadFile(binary)
	if err != nil {
		t.Fatal(err)
	}
	script = []byte(strings.Replace(string(script), "#!/bin/sh\n", "#!/bin/sh\nprintf x >> '"+countPath+"'\n", 1))
	if err := os.WriteFile(binary, script, 0755); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	start := fixtureBaseTime()
	interrupted, err := NewEngine(fixture.config, fixture.statePath, fixture.statusPath, panicSender{})
	if err != nil {
		t.Fatal(err)
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected simulated interruption")
			}
		}()
		_, _ = interrupted.RunOnce(ctx, start)
	}()
	before, err := os.ReadFile(countPath)
	if err != nil || len(before) != 1 {
		t.Fatalf("CLI should have completed once before interruption: %q err=%v", before, err)
	}
	state, err := loadState(fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	if _, exists := state.Pending[alertKey(SourceWeb, TargetWeb)]; !exists || !state.Checks["web"].NextRunAt.Equal(start.Add(time.Hour)) {
		t.Fatalf("interrupted web observation must persist pending transition and schedule: pending=%+v checks=%+v", state.Pending, state.Checks)
	}
	for _, entry := range []struct {
		name   string
		source string
		target string
	}{
		{name: "cli", source: SourceCLI, target: TargetCLI},
		{name: "registry_ack", source: SourceRegistry, target: TargetRegistry},
	} {
		if !state.Checks[entry.name].NextRunAt.Equal(start.Add(time.Hour)) || state.Checks[entry.name].LastObserved == nil || state.Checks[entry.name].LastObserved.State != StateOK {
			t.Fatalf("completed sibling %s must persist schedule and last observation: %+v", entry.name, state.Checks[entry.name])
		}
		if _, exists := state.Deferred[alertKey(entry.source, entry.target)]; !exists {
			t.Fatalf("completed sibling %s observation must stay durably queued: %+v", entry.name, state.Deferred)
		}
	}
	report, err := fixture.engine().RunOnce(ctx, start.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	after, err := os.ReadFile(countPath)
	if err != nil || len(after) != 1 {
		t.Fatalf("restart must not rerun completed CLI before its interval: %q err=%v", after, err)
	}
	if web := findCheck(report, SourceWeb); web.State != StateNotDue || !web.AlertOpen {
		t.Fatalf("restart must reconcile pending web alert without rerunning web: %+v", report)
	}
	state, err = loadState(fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	if len(state.Pending) != 0 || len(state.Deferred) != 0 {
		t.Fatalf("restart must replay queued siblings and clear transition state: pending=%+v deferred=%+v", state.Pending, state.Deferred)
	}
	if _, open := state.Alerts[alertKey(SourceWeb, TargetWeb)]; !open {
		t.Fatalf("reconciled web alert must remain open: %+v", state.Alerts)
	}
}

func TestEngineDueRestartReconcilesPriorInterruptedErrorStatus(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setAllMatch()
	fixture.config.Web.IntervalMinutes = 60
	fixture.config.CLI.IntervalMinutes = 10080
	fixture.config.RegistryACK.IntervalMinutes = 10080
	ctx := context.Background()
	start := fixtureBaseTime()
	if _, err := fixture.engine().RunOnce(ctx, start); err != nil {
		t.Fatal(err)
	}
	due := start.Add(time.Hour)
	fixture.setWeb("status503")
	interrupted, err := NewEngine(fixture.config, fixture.statePath, fixture.statusPath, panicSender{})
	if err != nil {
		t.Fatal(err)
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected simulated interruption")
			}
		}()
		_, _ = interrupted.RunOnce(ctx, due)
	}()
	state, err := loadState(fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	if observed := state.Checks["web"].LastObserved; observed == nil || observed.State != StateObservationFailed || !observed.ObservedAt.Equal(due) {
		t.Fatalf("interrupted error observation must stay durable: %+v", observed)
	}
	fixture.setWeb("match")
	restartAt := due.Add(time.Hour)
	if _, err := fixture.engine().RunOnce(ctx, restartAt); err != nil {
		t.Fatal(err)
	}
	status, _, _ := readStatusFile(t, fixture.statusPath)
	check := status.Checks["web"]
	if check.LastErrorAt == nil || !check.LastErrorAt.Equal(due) || check.LastPassAt == nil || !check.LastPassAt.Equal(restartAt) || check.LastSuccessAt == nil || !check.LastSuccessAt.Equal(restartAt) || check.LastError != "" || check.ConsecutiveErrors != 0 {
		t.Fatalf("due restart lost prior interrupted error history: %+v", check)
	}
}

func TestEngineRepeatedInterruptedPassesPreserveStatusHistory(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setAllMatch()
	fixture.config.Web.IntervalMinutes = 60
	fixture.config.CLI.IntervalMinutes = 10080
	fixture.config.RegistryACK.IntervalMinutes = 10080
	ctx := context.Background()
	start := fixtureBaseTime()
	if _, err := fixture.engine().RunOnce(ctx, start); err != nil {
		t.Fatal(err)
	}
	due := start.Add(time.Hour)
	interrupt := func(at time.Time) {
		t.Helper()
		interrupted, err := NewEngine(fixture.config, fixture.statePath, fixture.statusPath, panicSender{})
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if recover() == nil {
				t.Fatal("expected simulated interruption")
			}
		}()
		_, _ = interrupted.RunOnce(ctx, at)
	}
	fixture.setWeb("status503")
	interrupt(due)
	state, err := loadState(fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	if observed := state.Checks["web"].LastObserved; observed == nil || observed.State != StateObservationFailed || !observed.ObservedAt.Equal(due) {
		t.Fatalf("first interrupted error observation must be durable: %+v", observed)
	}
	fixture.setWeb("match")
	restartAt := due.Add(time.Hour)
	interrupt(restartAt)
	status, _, _ := readStatusFile(t, fixture.statusPath)
	if status.Checks["web"].LastErrorAt == nil || !status.Checks["web"].LastErrorAt.Equal(due) {
		t.Fatalf("first interrupted error must be recorded before second interruption overwrites durable slot: %+v", status.Checks["web"])
	}
	if _, err := fixture.engine().RunOnce(ctx, restartAt.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	status, _, _ = readStatusFile(t, fixture.statusPath)
	check := status.Checks["web"]
	if check.LastErrorAt == nil || !check.LastErrorAt.Equal(due) || check.LastPassAt == nil || !check.LastPassAt.Equal(restartAt) || check.LastSuccessAt == nil || !check.LastSuccessAt.Equal(restartAt) || check.LastError != "" || check.ConsecutiveErrors != 0 {
		t.Fatalf("repeated interruptions lost earlier error history: %+v", check)
	}
}

type cancelAfterAcceptSender struct {
	cancel context.CancelFunc
}

func (sender cancelAfterAcceptSender) Send(context.Context, HandoffMessage) error {
	sender.cancel()
	return nil
}

func TestEngineCancellationPreservesCompletedSiblingObservations(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setAllMatch()
	fixture.setWeb("lag")
	fixture.config.Web.IntervalMinutes = 60
	fixture.config.CLI.IntervalMinutes = 10080
	fixture.config.RegistryACK.IntervalMinutes = 360
	countPath := filepath.Join(t.TempDir(), "cli-executions")
	binary := fixture.config.CLI.BinaryPath
	script, err := os.ReadFile(binary)
	if err != nil {
		t.Fatal(err)
	}
	script = []byte(strings.Replace(string(script), "#!/bin/sh\n", "#!/bin/sh\nprintf x >> '"+countPath+"'\n", 1))
	if err := os.WriteFile(binary, script, 0755); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	engine, err := NewEngine(fixture.config, fixture.statePath, fixture.statusPath, cancelAfterAcceptSender{cancel: cancel})
	if err != nil {
		t.Fatal(err)
	}
	start := fixtureBaseTime()
	if _, err := engine.RunOnce(ctx, start); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation error, got %v", err)
	}
	before, err := os.ReadFile(countPath)
	if err != nil || len(before) != 1 {
		t.Fatalf("CLI should have completed once before cancellation: %q err=%v", before, err)
	}
	state, err := loadState(fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	entryCases := []struct {
		name      string
		source    string
		target    string
		nextRun   time.Time
		wantState string
	}{
		{name: "web", source: SourceWeb, target: TargetWeb, nextRun: start.Add(time.Hour), wantState: StateMismatch},
		{name: "cli", source: SourceCLI, target: TargetCLI, nextRun: start.Add(10080 * time.Minute), wantState: StateOK},
		{name: "registry_ack", source: SourceRegistry, target: TargetRegistry, nextRun: start.Add(360 * time.Minute), wantState: StateOK},
	}
	for _, entry := range entryCases {
		check := state.Checks[entry.name]
		if !check.NextRunAt.Equal(entry.nextRun) || check.LastObserved == nil || check.LastObserved.State != entry.wantState {
			t.Fatalf("completed %s observation must keep schedule and last outcome: %+v", entry.name, check)
		}
	}
	for _, entry := range entryCases[1:] {
		if _, exists := state.Deferred[alertKey(entry.source, entry.target)]; !exists {
			t.Fatalf("completed sibling %s observation must remain queued for replay: %+v", entry.name, state.Deferred)
		}
	}
	report, err := fixture.engine().RunOnce(context.Background(), start.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	after, err := os.ReadFile(countPath)
	if err != nil || len(after) != 1 {
		t.Fatalf("restart must not rerun completed CLI before its interval: %q err=%v", after, err)
	}
	for _, source := range []string{SourceWeb, SourceCLI, SourceRegistry} {
		if got := findCheck(report, source); got.State != StateNotDue {
			t.Fatalf("completed sibling %s must not rerun early: %+v", source, report)
		}
	}
	state, err = loadState(fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	if len(state.Deferred) != 0 {
		t.Fatalf("restart must replay queued sibling observations: %+v", state.Deferred)
	}
}

func TestEngineRetryPreservesRecoveryMarkerAcrossConfigChange(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setWeb("lag")
	fixture.setAllOtherMatchForWeb()
	fixture.config.Handoff.RecoveryMarker = "MARKER-ONE"
	sender := &attemptSender{}
	engine, err := NewEngine(fixture.config, fixture.statePath, fixture.statusPath, sender)
	if err != nil {
		t.Fatal(err)
	}
	now := fixtureBaseTime()
	if _, err := engine.RunOnce(context.Background(), now); err != nil {
		t.Fatal(err)
	}
	fixture.setWeb("match")
	sender.SetFailBefore(2)
	if _, err := engine.RunOnce(context.Background(), now.Add(time.Minute)); err == nil {
		t.Fatal("expected recovery send failure")
	}
	fixture.config.Handoff.RecoveryMarker = "MARKER-TWO"
	engine2, err := NewEngine(fixture.config, fixture.statePath, fixture.statusPath, sender)
	if err != nil {
		t.Fatal(err)
	}
	report, err := engine2.RunOnce(context.Background(), now.Add(2*time.Minute))
	if err != nil || len(report.Handoff) != 1 || report.Handoff[0].Kind != EventResolved {
		t.Fatalf("pending recovery retry failed: report=%+v err=%v", report, err)
	}
	attempts := sender.Attempts()
	if len(attempts) != 3 {
		t.Fatalf("expected alert, failed recovery, successful recovery retry; got %d", len(attempts))
	}
	if attempts[1].RecoveryMarker != "MARKER-ONE" || attempts[2].RecoveryMarker != "MARKER-ONE" || attempts[1].Line() != attempts[2].Line() || attempts[1].DeliveryID != attempts[2].DeliveryID {
		t.Fatalf("recovery retry body/marker changed after config update: failed=%+v retry=%+v", attempts[1], attempts[2])
	}
}

func TestEngineCancellationDoesNotPostponeUncompletedChecks(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setAllMatch()
	fixture.config.Web.IntervalMinutes = 1440
	fixture.config.CLI.IntervalMinutes = 10080
	fixture.config.RegistryACK.IntervalMinutes = 360
	now := fixtureBaseTime()
	binaryPath := fixture.config.CLI.BinaryPath
	markerPath := filepath.Join(t.TempDir(), "cli-started")
	slowScript := fmt.Sprintf("#!/bin/sh\n: > '%s'\nwhile :; do :; done\n", markerPath)
	if err := os.WriteFile(binaryPath, []byte(slowScript), 0755); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, runErr := fixture.engine().RunOnce(ctx, now)
		done <- runErr
	}()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, statErr := os.Stat(markerPath); statErr == nil {
			break
		}
		if time.Now().After(deadline) {
			cancel()
			<-done
			t.Fatal("CLI check did not start before cancellation")
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	select {
	case runErr := <-done:
		if !errors.Is(runErr, context.Canceled) {
			t.Fatalf("expected context cancellation error, got %v", runErr)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("canceled pass did not return")
	}
	state, err := loadState(fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	if !state.Checks["web"].NextRunAt.Equal(now.Add(1440*time.Minute)) || state.Checks["web"].LastObserved == nil || state.Checks["web"].LastObserved.State != StateOK {
		t.Fatalf("completed web observation must keep its schedule and last outcome: %+v", state.Checks["web"])
	}
	if !state.Checks["cli"].NextRunAt.IsZero() || !state.Checks["registry_ack"].NextRunAt.IsZero() {
		t.Fatalf("incomplete canceled checks must remain due: %+v", state.Checks)
	}
	if len(fixture.sender.Lines()) != 0 {
		t.Fatalf("cancellation must not emit observations: %q", fixture.sender.Lines())
	}

	fastScript := fmt.Sprintf("#!/bin/sh\nIFS= read -r mode < '%s'\nif [ \"$mode\" != ok ]; then exit 4; fi\nIFS= read -r line < '%s'\nprintf '%%s\\n' \"$line\"\n", fixture.cliModePath, fixture.cliVersionPath)
	if err := os.WriteFile(binaryPath, []byte(fastScript), 0755); err != nil {
		t.Fatal(err)
	}
	next := now.Add(time.Minute)
	report, err := fixture.engine().RunOnce(context.Background(), next)
	if err != nil {
		t.Fatal(err)
	}
	if got := findCheck(report, SourceWeb); got.State != StateNotDue {
		t.Fatalf("completed web check must not rerun on restart: %+v", got)
	}
	for _, source := range []string{SourceCLI, SourceRegistry} {
		if got := findCheck(report, source); got.State != StateOK {
			t.Fatalf("canceled check %s must run on restart: %+v", source, got)
		}
	}
	state, err = loadState(fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	if !state.Checks["web"].NextRunAt.Equal(now.Add(1440*time.Minute)) || !state.Checks["cli"].NextRunAt.Equal(next.Add(10080*time.Minute)) || !state.Checks["registry_ack"].NextRunAt.Equal(next.Add(360*time.Minute)) {
		t.Fatalf("restarted checks must reschedule only incomplete checks: %+v", state.Checks)
	}
}

func TestEngineRetryReusesSameDeliveryIDAndBody(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setWeb("lag")
	fixture.setAllOtherMatchForWeb()
	sender := &attemptSender{failBefore: 1}
	engine, err := NewEngine(fixture.config, fixture.statePath, fixture.statusPath, sender)
	if err != nil {
		t.Fatal(err)
	}
	now := fixtureBaseTime()
	if _, err := engine.RunOnce(context.Background(), now); err == nil {
		t.Fatal("expected first send attempt to fail")
	}
	report, err := engine.RunOnce(context.Background(), now.Add(time.Minute))
	if err != nil || len(report.Handoff) != 1 || report.Handoff[0].Kind != EventAlert || !report.Checks[0].AlertOpen {
		t.Fatalf("expected retry success: report=%+v err=%v", report, err)
	}
	attempts := sender.Attempts()
	if len(attempts) != 2 {
		t.Fatalf("expected one failed and one successful attempt, got %d", len(attempts))
	}
	first, second := attempts[0], attempts[1]
	if first.DeliveryID == "" || !validUUIDv5(first.DeliveryID) || first.DeliveryID != second.DeliveryID {
		t.Fatalf("retry must reuse the same UUID v5 delivery_id: %q vs %q", first.DeliveryID, second.DeliveryID)
	}
	if first.Source != second.Source || first.Target != second.Target || first.Level != second.Level || first.Detail != second.Detail || !first.ObservedAt.Equal(second.ObservedAt) || first.RecoveryMarker != second.RecoveryMarker {
		t.Fatalf("retry must reuse the exact same body: first=%+v second=%+v", first, second)
	}
	if first.gatewayPayload() != second.gatewayPayload() {
		t.Fatalf("retry gateway payload changed: %+v vs %+v", first.gatewayPayload(), second.gatewayPayload())
	}
}

func TestEngineRegistryPendingWindowDoesNotResolveOpenAlert(t *testing.T) {
	fixture := newProductFixture(t)
	now := fixtureBaseTime()
	fixture.setWeb("match")
	fixture.setCLI("match")
	fixture.setACK("missing")
	fixture.setPublishedAt(now.Add(-7 * time.Hour).Format(time.RFC3339))
	report, err := fixture.engine().RunOnce(context.Background(), now)
	if err != nil || len(report.Handoff) != 1 || report.Handoff[0].Kind != EventAlert {
		t.Fatalf("expected missing ACK alert: report=%+v err=%v", report, err)
	}
	lineCount := len(fixture.sender.Lines())

	// A newer publication with no ACK yet is inside the 6h window. Its pending
	// result is not a confirmed match, so the existing alert must not resolve.
	fixture.setPublishedAt(now.Add(-time.Hour).Format(time.RFC3339))
	report, err = fixture.engine().RunOnce(context.Background(), now.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	registry := findCheck(report, SourceRegistry)
	if registry.State != StateOK || registry.Reason != "registry_ack_pending_within_6h" || !registry.AlertOpen || registry.AlertSeverity != SeverityWARN {
		t.Fatalf("pending window must not resolve or reopen alert: %+v", registry)
	}
	if len(fixture.sender.Lines()) != lineCount {
		t.Fatalf("pending window must not emit a handoff: %q", fixture.sender.Lines())
	}

	fixture.setACK("confirmed")
	report, err = fixture.engine().RunOnce(context.Background(), now.Add(2*time.Minute))
	if err != nil || len(report.Handoff) != 1 || report.Handoff[0].Kind != EventResolved {
		t.Fatalf("confirmed ACK must close the open alert: report=%+v err=%v", report, err)
	}
}
