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

var responderLinePattern = regexp.MustCompile(`^(🔴 CRITICAL|🟠 WARN|🟢 RESOLVED) \[([a-z0-9-]{1,80})\] \[([a-z0-9-]{1,80})\] (.+)$`)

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
		{name: "cli_resolved", source: SourceCLI, target: TargetCLI, level: LevelRESOLVED, detail: "isolated CLI execution matched approved release", wantPrefix: "🟢 RESOLVED [datapan-cli-fallback] [cli-release] ", wantSource: "datapan-cli-fallback", wantTarget: "cli-release"},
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
	if received.Tag != "alerts" || received.Level != "WARN" || received.Source != SourceWeb || received.Summary != "[web-catalog] mismatch: web_count_mismatch" {
		t.Fatalf("unexpected gateway payload: %+v", received)
	}
	rendered := "🟠 WARN [" + received.Source + "] " + received.Summary
	if rendered != message.Line() {
		t.Fatalf("gateway payload does not render canonical line: %q", rendered)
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
