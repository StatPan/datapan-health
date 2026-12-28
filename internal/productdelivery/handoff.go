package productdelivery

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	maxHandoffDetailRunes = 1000
	maxGatewayTokenBytes  = 1024
)

var errHandoffUnavailable = errors.New("product delivery handoff unavailable")

// HandoffMessage is the canonical one-line event handed to the existing
// read-only responder contract.
type HandoffMessage struct {
	Source     string
	Target     string
	Level      string
	Detail     string
	ObservedAt time.Time
}

func newHandoffMessage(source, target, level, detail string, observedAt time.Time) HandoffMessage {
	definition, ok := definitionForSource(source)
	if !ok {
		definition = checkDefinition{source: source, target: target}
	}
	if definition.target != target {
		target = definition.target
	}
	return HandoffMessage{
		Source:     source,
		Target:     target,
		Level:      level,
		Detail:     sanitizeDetail(detail),
		ObservedAt: observedAt.UTC(),
	}
}

func sanitizeDetail(detail string) string {
	var builder strings.Builder
	previousSpace := false
	for _, r := range detail {
		if r == '\r' || r == '\n' || r == '\t' || unicode.IsControl(r) || unicode.IsSpace(r) {
			if builder.Len() > 0 && !previousSpace {
				builder.WriteByte(' ')
				previousSpace = true
			}
			continue
		}
		if r == '@' {
			builder.WriteString("@\u200b")
		} else {
			builder.WriteRune(r)
		}
		previousSpace = false
	}
	clean := strings.TrimSpace(builder.String())
	runes := []rune(clean)
	if len(runes) > maxHandoffDetailRunes {
		clean = strings.TrimSpace(string(runes[:maxHandoffDetailRunes]))
	}
	if clean == "" {
		clean = "product delivery mismatch"
	}
	return clean
}

func (message HandoffMessage) valid() bool {
	definition, ok := definitionForSource(message.Source)
	if !ok || definition.target != message.Target || message.Detail == "" || strings.ContainsAny(message.Detail, "\r\n") {
		return false
	}
	switch message.Level {
	case SeverityWARN, SeverityCRITICAL, LevelRESOLVED:
	default:
		return false
	}
	return utf8.RuneCountInString(message.Line()) <= HandoffGatewayMessageMaxRunes
}

func (message HandoffMessage) linePrefix() string {
	switch message.Level {
	case SeverityCRITICAL:
		return "🔴 CRITICAL"
	case SeverityWARN:
		return "🟠 WARN"
	case LevelRESOLVED:
		return "🟢 RESOLVED"
	default:
		return ""
	}
}

// Line returns the exact one-line responder-compatible message.
func (message HandoffMessage) Line() string {
	return message.linePrefix() + " [" + message.Source + "] " + message.Target + " " + message.Detail
}

func (message HandoffMessage) gatewaySummary() string {
	return message.Target + " " + message.Detail
}

type gatewayPayload struct {
	Tag     string `json:"tag"`
	Level   string `json:"level"`
	Source  string `json:"source"`
	Summary string `json:"summary"`
}

func (message HandoffMessage) gatewayPayload() gatewayPayload {
	return gatewayPayload{
		Tag:     HandoffGatewayTag,
		Level:   message.Level,
		Source:  message.Source,
		Summary: message.gatewaySummary(),
	}
}

type HandoffSender interface {
	Send(ctx context.Context, message HandoffMessage) error
}

type NotifyGatewaySender struct {
	endpoint *url.URL
	token    string
	client   *http.Client
}

func NewNotifyGatewaySender(rawURL, token string, timeout time.Duration) (*NotifyGatewaySender, error) {
	if timeout < time.Second || timeout > 30*time.Second || len(token) == 0 || len(token) > maxGatewayTokenBytes || strings.ContainsAny(token, "\r\n ") {
		return nil, errHandoffUnavailable
	}
	parsed, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil || parsed == nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" || parsed.User != nil || parsed.RawQuery != "" || parsed.Fragment != "" || parsed.RawFragment != "" {
		return nil, errHandoffUnavailable
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	return &NotifyGatewaySender{
		endpoint: parsed,
		token:    token,
		client: &http.Client{
			Timeout:   timeout,
			Transport: transport,
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
	}, nil
}

func (sender *NotifyGatewaySender) Send(ctx context.Context, message HandoffMessage) error {
	if sender == nil || !message.valid() {
		return errHandoffUnavailable
	}
	body, err := json.Marshal(message.gatewayPayload())
	if err != nil {
		return errHandoffUnavailable
	}
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, sender.endpoint.String(), bytes.NewReader(body))
	if err != nil {
		return errHandoffUnavailable
	}
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept", "application/json")
	request.Header.Set("Authorization", "Bearer "+sender.token)
	request.Header.Set("User-Agent", productDeliveryUserAgent)
	response, err := sender.client.Do(request)
	if err != nil {
		return errHandoffUnavailable
	}
	defer response.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(response.Body, 4096))
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return errHandoffUnavailable
	}
	return nil
}

type FileHandoffSender struct {
	path string
}

func NewFileHandoffSender(path string) (*FileHandoffSender, error) {
	if strings.TrimSpace(path) == "" || !filepath.IsAbs(path) {
		return nil, errHandoffUnavailable
	}
	return &FileHandoffSender{path: filepath.Clean(path)}, nil
}

type handoffOutboxRecord struct {
	SchemaVersion string    `json:"schema_version"`
	Message       string    `json:"message"`
	Source        string    `json:"source"`
	Target        string    `json:"target"`
	Level         string    `json:"level"`
	ObservedAt    time.Time `json:"observed_at"`
}

func (sender *FileHandoffSender) Send(_ context.Context, message HandoffMessage) error {
	if sender == nil || !message.valid() {
		return errHandoffUnavailable
	}
	if err := os.MkdirAll(filepath.Dir(sender.path), 0700); err != nil {
		return errHandoffUnavailable
	}
	record, err := json.Marshal(handoffOutboxRecord{
		SchemaVersion: HandoffOutboxSchemaVersion,
		Message:       message.Line(),
		Source:        message.Source,
		Target:        message.Target,
		Level:         message.Level,
		ObservedAt:    message.ObservedAt,
	})
	if err != nil || len(record) > 16<<10 {
		return errHandoffUnavailable
	}
	record = append(record, '\n')
	file, err := os.OpenFile(sender.path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		return errHandoffUnavailable
	}
	defer file.Close()
	if info, err := file.Stat(); err != nil || !info.Mode().IsRegular() {
		return errHandoffUnavailable
	}
	if _, err := file.Write(record); err != nil {
		return errHandoffUnavailable
	}
	if err := file.Sync(); err != nil {
		return errHandoffUnavailable
	}
	return nil
}

func NewConfiguredHandoffSender(config HandoffConfig) (HandoffSender, error) {
	switch config.Mode {
	case HandoffModeFile:
		return NewFileHandoffSender(config.OutboxPath)
	case HandoffModeGateway:
		urlEnv := config.GatewayURLEnv
		if urlEnv == "" {
			urlEnv = DefaultGatewayURLEnv
		}
		tokenEnv := config.GatewayTokenEnv
		if tokenEnv == "" {
			tokenEnv = DefaultGatewayTokenEnv
		}
		gatewayURL := os.Getenv(urlEnv)
		token := os.Getenv(tokenEnv)
		if gatewayURL == "" || token == "" {
			return nil, errHandoffUnavailable
		}
		return NewNotifyGatewaySender(gatewayURL, token, 10*time.Second)
	default:
		return nil, errHandoffUnavailable
	}
}
