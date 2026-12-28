package productdelivery

import (
	"bufio"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

var responderLinePattern = regexp.MustCompile(`^(🔴 CRITICAL|🟠 WARN|✅ RESOLVED) \[([a-z0-9-]{1,80})\] \[([a-z0-9-]{1,80})\] (.+)$`)

func TestHandoffMessageCanonicalOneLineFormat(t *testing.T) {
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name       string
		source     string
		target     string
		level      string
		detail     string
		wantPrefix string
		wantSource string
		wantTarget string
	}{
		{name: "web_warn", source: SourceWeb, target: TargetWeb, level: SeverityWARN, detail: "mismatch: web_snapshot_lag", wantPrefix: "🟠 WARN [datapan-web-freshness] [web-catalog] ", wantSource: "datapan-web-freshness", wantTarget: "web-catalog"},
		{name: "cli_resolved", source: SourceCLI, target: TargetCLI, level: LevelRESOLVED, detail: "isolated CLI execution matched approved release", wantPrefix: "✅ RESOLVED [datapan-cli-fallback] [cli-release] ", wantSource: "datapan-cli-fallback", wantTarget: "cli-release"},
		{name: "registry_critical", source: SourceRegistry, target: TargetRegistry, level: SeverityCRITICAL, detail: "publication ACK missing: >24h elapsed", wantPrefix: "🔴 CRITICAL [datapan-registry-publication-ack] [registry-ack] ", wantSource: "datapan-registry-publication-ack", wantTarget: "registry-ack"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			message := newHandoffMessage(testCase.source, testCase.target, testCase.level, testCase.detail, now)
			if !message.valid() {
				t.Fatal("canonical message must be valid")
			}
			line := message.Line()
			if strings.ContainsAny(line, "\r\n") || utf8.RuneCountInString(line) > HandoffGatewayMessageMaxRunes {
				t.Fatalf("message must be one bounded line: %q", line)
			}
			if !strings.HasPrefix(line, testCase.wantPrefix) {
				t.Fatalf("unexpected canonical prefix: %q", line)
			}
			match := responderLinePattern.FindStringSubmatch(line)
			if match == nil || match[2] != testCase.wantSource || match[3] != testCase.wantTarget {
				t.Fatalf("responder line contract mismatch: %q", line)
			}
		})
	}

	long := newHandoffMessage(SourceWeb, TargetWeb, SeverityWARN, strings.Repeat("가", 5000)+"\nsecond line", now)
	if !long.valid() || strings.ContainsAny(long.Line(), "\r\n") || utf8.RuneCountInString(long.Line()) > HandoffGatewayMessageMaxRunes {
		t.Fatalf("long/dirty detail was not bounded: len=%d", utf8.RuneCountInString(long.Line()))
	}
	invalidTarget := HandoffMessage{Source: SourceWeb, Target: "[other]", Level: SeverityWARN, Detail: "x"}
	if invalidTarget.valid() {
		t.Fatal("non-canonical target key must be rejected")
	}
}

func TestNotifyGatewaySenderUsesStructuredContract(t *testing.T) {
	var received gatewayPayload
	var authorization string
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodPost || request.URL.Path != "/notify/gateway" || request.Header.Get("Content-Type") != "application/json" {
			writer.WriteHeader(http.StatusBadRequest)
			return
		}
		authorization = request.Header.Get("Authorization")
		if err := json.NewDecoder(request.Body).Decode(&received); err != nil {
			writer.WriteHeader(http.StatusBadRequest)
			return
		}
		writer.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	sender, err := NewNotifyGatewaySender(server.URL+"/notify/gateway", "fixture-token", 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	message := newHandoffMessage(SourceWeb, TargetWeb, SeverityWARN, "mismatch: web_count_mismatch", time.Now())
	if err := sender.Send(context.Background(), message); err != nil {
		t.Fatal(err)
	}
	if authorization != "Bearer fixture-token" {
		t.Fatalf("unexpected authorization header")
	}
	if received.Tag != "alerts" || received.Level != "WARN" || received.Source != SourceWeb || received.Summary != "[web-catalog] mismatch: web_count_mismatch" || !validUUIDv5(received.DeliveryID) || received.DeliveryID != message.DeliveryID {
		t.Fatalf("unexpected gateway payload: %+v", received)
	}
	rendered := "🟠 WARN [" + received.Source + "] " + received.Summary
	if rendered != message.Line() {
		t.Fatalf("gateway payload does not render canonical line: %q", rendered)
	}

	resolvedAt := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	defaultResolved := newHandoffMessageForTransition(SourceCLI, TargetCLI, LevelRESOLVED, resolvedDetail(SourceCLI), resolvedAt, DefaultRecoveryMarker, 7)
	resolved := newHandoffMessageForTransition(SourceCLI, TargetCLI, LevelRESOLVED, resolvedDetail(SourceCLI), resolvedAt, "CUSTOM RESOLVED", 7)
	if defaultResolved.gatewayPayload() != resolved.gatewayPayload() {
		t.Fatalf("gateway payload must be Platform-owned and independent of local file marker: %+v vs %+v", defaultResolved.gatewayPayload(), resolved.gatewayPayload())
	}
	if resolved.Line() != "CUSTOM RESOLVED [datapan-cli-fallback] [cli-release] "+resolvedDetail(SourceCLI) {
		t.Fatalf("file-mode local recovery marker override mismatch: %q", resolved.Line())
	}
	if err := sender.Send(context.Background(), resolved); err != nil {
		t.Fatal(err)
	}
	if received.Level != LevelRESOLVED || received.Summary != "[cli-release] "+resolvedDetail(SourceCLI) || received.DeliveryID != resolved.DeliveryID || !validUUIDv5(received.DeliveryID) {
		t.Fatalf("unexpected RESOLVED gateway payload: %+v", received)
	}
	standardWire := "✅ RESOLVED [" + received.Source + "] " + received.Summary
	if standardWire != "✅ RESOLVED [datapan-cli-fallback] [cli-release] "+resolvedDetail(SourceCLI) {
		t.Fatalf("gateway standard wire mismatch: %q", standardWire)
	}
	encoded, err := json.Marshal(received)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	if err := json.Unmarshal(encoded, &fields); err != nil {
		t.Fatal(err)
	}
	if len(fields) != 5 {
		t.Fatalf("gateway payload must contain only the five Platform fields without a marker field: %s", encoded)
	}
	for _, field := range []string{"tag", "level", "source", "summary", "delivery_id"} {
		if _, ok := fields[field]; !ok {
			t.Fatalf("gateway payload missing %q: %s", field, encoded)
		}
	}
}

func TestGatewayDeliveryIDDeterministicAndIdempotencyConflicts(t *testing.T) {
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	first := newHandoffMessageForTransition(SourceWeb, TargetWeb, SeverityWARN, "mismatch: web_snapshot_lag", now, DefaultRecoveryMarker, 1)
	again := newHandoffMessageForTransition(SourceWeb, TargetWeb, SeverityWARN, "mismatch: web_snapshot_lag", now, DefaultRecoveryMarker, 1)
	if first.DeliveryID != again.DeliveryID || !validUUIDv5(first.DeliveryID) {
		t.Fatalf("same transition must produce one deterministic UUID v5: %q vs %q", first.DeliveryID, again.DeliveryID)
	}
	other := newHandoffMessageForTransition(SourceWeb, TargetWeb, SeverityWARN, "mismatch: web_count_mismatch", now, DefaultRecoveryMarker, 1)
	if other.DeliveryID == first.DeliveryID {
		t.Fatal("different transition must produce a different delivery_id")
	}

	type storedDelivery struct {
		digest string
		calls  int
	}
	deliveries := make(map[string]storedDelivery)
	conflictBody := gatewayPayload{
		Tag: HandoffGatewayTag, Level: SeverityWARN, Source: SourceWeb,
		Summary: "[web-catalog] mismatch: web_count_mismatch", DeliveryID: first.DeliveryID,
	}
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		var payload gatewayPayload
		if err := json.NewDecoder(request.Body).Decode(&payload); err != nil || !validUUIDv5(payload.DeliveryID) {
			writer.WriteHeader(http.StatusBadRequest)
			return
		}
		raw, _ := json.Marshal(payload)
		digest := string(raw)
		stored, ok := deliveries[payload.DeliveryID]
		if ok && stored.digest != digest {
			writer.WriteHeader(http.StatusConflict)
			return
		}
		if !ok {
			deliveries[payload.DeliveryID] = storedDelivery{digest: digest, calls: 1}
		} else {
			stored.calls++
			deliveries[payload.DeliveryID] = stored
		}
		writer.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	sender, err := NewNotifyGatewaySender(server.URL+"/notify/gateway", "fixture-token", 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := sender.Send(context.Background(), first); err != nil {
		t.Fatalf("first send failed: %v", err)
	}
	if err := sender.Send(context.Background(), again); err != nil {
		t.Fatalf("same delivery_id and same body retry must succeed idempotently: %v", err)
	}
	if stored := deliveries[first.DeliveryID]; stored.calls != 2 {
		t.Fatalf("expected two idempotent requests with one stored delivery, got %+v", stored)
	}
	conflicting := HandoffMessage{
		Source: conflictBody.Source, Target: TargetWeb, Level: conflictBody.Level,
		Detail: "mismatch: web_count_mismatch", ObservedAt: now,
		DeliveryID: first.DeliveryID, RecoveryMarker: DefaultRecoveryMarker,
	}
	if err := sender.Send(context.Background(), conflicting); err == nil {
		t.Fatal("same delivery_id with different body must be rejected by gateway 409")
	}
}

func TestStableIncidentSummaryKeysAreIdenticalAcrossOccurrenceAndRecovery(t *testing.T) {
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		source string
		target string
	}{
		{SourceWeb, TargetWeb},
		{SourceCLI, TargetCLI},
		{SourceRegistry, TargetRegistry},
	}
	for _, testCase := range cases {
		occurrence := newHandoffMessageForTransition(testCase.source, testCase.target, SeverityWARN, "first detail variant", now, DefaultRecoveryMarker, 1)
		varied := newHandoffMessageForTransition(testCase.source, testCase.target, SeverityWARN, "changed trailing detail", now, DefaultRecoveryMarker, 2)
		recovery := newHandoffMessageForTransition(testCase.source, testCase.target, LevelRESOLVED, "recovered detail", now, DefaultRecoveryMarker, 3)
		if !strings.HasPrefix(occurrence.gatewaySummary(), testCase.target+" ") || !strings.HasPrefix(varied.gatewaySummary(), testCase.target+" ") || !strings.HasPrefix(recovery.gatewaySummary(), testCase.target+" ") {
			t.Fatalf("all summaries must start with fixed target key %s: %q %q %q", testCase.target, occurrence.gatewaySummary(), varied.gatewaySummary(), recovery.gatewaySummary())
		}
		if occurrence.stableIncidentKey() != varied.stableIncidentKey() || occurrence.stableIncidentKey() != recovery.stableIncidentKey() {
			t.Fatalf("incident key must stay stable across detail changes and recovery")
		}
		if !targetKeyPattern.MatchString(testCase.target) {
			t.Fatalf("target key has unsupported characters: %q", testCase.target)
		}
	}
	invalid := HandoffMessage{Source: SourceWeb, Target: "[web catalog]", Level: SeverityWARN, Detail: "x", ObservedAt: now, RecoveryMarker: DefaultRecoveryMarker}
	invalid.DeliveryID = deterministicDeliveryID(invalid.Source, invalid.Target, invalid.Level, invalid.Detail, now, 0)
	if invalid.valid() {
		t.Fatal("target key with a space must be rejected")
	}
}

func TestFileHandoffSenderPersistsCanonicalMessages(t *testing.T) {
	path := t.TempDir() + "/handoff/outbox.jsonl"
	sender, err := NewFileHandoffSender(path)
	if err != nil {
		t.Fatal(err)
	}
	first := newHandoffMessage(SourceCLI, TargetCLI, SeverityWARN, "mismatch: cli_old_release_fallback", time.Now())
	second := newHandoffMessage(SourceCLI, TargetCLI, LevelRESOLVED, resolvedDetail(SourceCLI), time.Now())
	if err := sender.Send(context.Background(), first); err != nil {
		t.Fatal(err)
	}
	if err := sender.Send(context.Background(), second); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatalf("outbox must be private 0600, got %v err=%v", info.Mode().Perm(), err)
	}
	scanner := bufio.NewScanner(file)
	var messages []string
	for scanner.Scan() {
		var record handoffOutboxRecord
		if err := json.Unmarshal(scanner.Bytes(), &record); err != nil {
			t.Fatal(err)
		}
		if record.SchemaVersion != HandoffOutboxSchemaVersion {
			t.Fatalf("unexpected outbox schema: %q", record.SchemaVersion)
		}
		messages = append(messages, record.Message)
	}
	if len(messages) != 2 || messages[0] != first.Line() || messages[1] != second.Line() {
		t.Fatalf("unexpected outbox messages: %q", messages)
	}
}

func TestConfiguredHandoffSenderRequiresGatewayEnvironment(t *testing.T) {
	t.Setenv(DefaultGatewayURLEnv, "")
	t.Setenv(DefaultGatewayTokenEnv, "")
	if _, err := NewConfiguredHandoffSender(HandoffConfig{Mode: HandoffModeGateway}); err == nil {
		t.Fatal("missing gateway configuration must fail closed")
	}
}
