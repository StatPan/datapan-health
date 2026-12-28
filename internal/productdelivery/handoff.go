package productdelivery

import (
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

const (
	maxHandoffDetailRunes = 1000
	maxGatewayTokenBytes  = 1024
	deliveryUUIDNamespace = "6ba7b811-9dad-11d1-80b4-00c04fd430c8"
)

var (
	errHandoffUnavailable = errors.New("product delivery handoff unavailable")
	targetKeyPattern      = regexp.MustCompile(`^\[[A-Za-z0-9._:-]+\]$`)
)

// HandoffMessage is the canonical one-line event handed to the existing
// read-only responder contract.
type HandoffMessage struct {
	Source         string
	Target         string
	Level          string
	Detail         string
	ObservedAt     time.Time
	DeliveryID     string
	RecoveryMarker string
}

func newHandoffMessage(source, target, level, detail string, observedAt time.Time) HandoffMessage {
	return newHandoffMessageForTransition(source, target, level, detail, observedAt, DefaultRecoveryMarker, 0)
}

func newHandoffMessageForTransition(source, target, level, detail string, observedAt time.Time, recoveryMarker string, sequence uint64) HandoffMessage {
	definition, ok := definitionForSource(source)
	if !ok {
		definition = checkDefinition{source: source, target: target}
	}
	if definition.target != target {
		target = definition.target
	}
	cleanDetail := sanitizeDetail(detail)
	observedAt = observedAt.UTC()
	if strings.TrimSpace(recoveryMarker) == "" {
		recoveryMarker = DefaultRecoveryMarker
	}
	return HandoffMessage{
		Source:         source,
		Target:         target,
		Level:          level,
		Detail:         cleanDetail,
		ObservedAt:     observedAt,
		DeliveryID:     deterministicDeliveryID(source, target, level, cleanDetail, observedAt, sequence),
		RecoveryMarker: recoveryMarker,
	}
}

func deterministicDeliveryID(source, target, level, detail string, observedAt time.Time, sequence uint64) string {
	name := fmt.Sprintf("datapan-health/product-delivery/v1|%s|%s|%s|%s|%d|%s", source, target, level, observedAt.UTC().Format(time.RFC3339Nano), sequence, detail)
	return uuidV5(deliveryUUIDNamespace, name)
}

func uuidV5(namespace, name string) string {
	namespaceBytes, ok := parseUUIDBytes(namespace)
	if !ok {
		return ""
	}
	hash := sha1.New()
	_, _ = hash.Write(namespaceBytes[:])
	_, _ = hash.Write([]byte(name))
	sum := hash.Sum(nil)
	var uuid [16]byte
	copy(uuid[:], sum[:16])
	uuid[6] = (uuid[6] & 0x0f) | 0x50
	uuid[8] = (uuid[8] & 0x3f) | 0x80
	return formatUUIDBytes(uuid)
}

func parseUUIDBytes(value string) ([16]byte, bool) {
	var result [16]byte
	if len(value) != 36 || value[8] != '-' || value[13] != '-' || value[18] != '-' || value[23] != '-' {
		return result, false
	}
	hexValue := strings.ReplaceAll(value, "-", "")
	if len(hexValue) != 32 {
		return result, false
	}
	decoded, err := hex.DecodeString(hexValue)
	if err != nil || len(decoded) != 16 {
		return result, false
	}
	copy(result[:], decoded)
	return result, true
}

func formatUUIDBytes(value [16]byte) string {
	return fmt.Sprintf("%x-%x-%x-%x-%x", value[0:4], value[4:6], value[6:8], value[8:10], value[10:16])
}

func validUUIDv5(value string) bool {
	parsed, ok := parseUUIDBytes(value)
	if !ok {
		return false
	}
	return parsed[6]>>4 == 5 && parsed[8]>>6 == 2
}

func (message HandoffMessage) withDeliveryDefaults() HandoffMessage {
	if message.DeliveryID == "" {
		message.DeliveryID = deterministicDeliveryID(message.Source, message.Target, message.Level, message.Detail, message.ObservedAt, 0)
	}
	if strings.TrimSpace(message.RecoveryMarker) == "" {
		message.RecoveryMarker = DefaultRecoveryMarker
	}
	return message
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
	if !ok || definition.target != message.Target || !targetKeyPattern.MatchString(message.Target) || !validUUIDv5(message.DeliveryID) {
		return false
	}
	if message.Detail == "" || strings.ContainsAny(message.Detail, "\r\n") {
		return false
	}
	switch message.Level {
	case SeverityWARN, SeverityCRITICAL:
		if strings.TrimSpace(message.RecoveryMarker) != "" && validateRecoveryMarker(message.RecoveryMarker) != nil {
			return false
		}
	case LevelRESOLVED:
		if validateRecoveryMarker(message.RecoveryMarker) != nil {
			return false
		}
	default:
		return false
	}
	return utf8.RuneCountInString(message.Line()) <= HandoffGatewayMessageMaxRunes
}

func (message HandoffMessage) stableIncidentKey() string {
	return message.Target
}

func (message HandoffMessage) linePrefix() string {
	switch message.Level {
	case SeverityCRITICAL:
		return "🔴 CRITICAL"
	case SeverityWARN:
		return "🟠 WARN"
	case LevelRESOLVED:
		marker := strings.TrimSpace(message.RecoveryMarker)
		if marker == "" {
			marker = DefaultRecoveryMarker
		}
		return marker
	default:
		return ""
	}
}

// Line returns the exact one-line responder-compatible message.
func (message HandoffMessage) Line() string {
	return message.linePrefix() + " [" + message.Source + "] " + message.Target + " " + message.Detail
}

func (message HandoffMessage) gatewaySummary() string {
	return message.stableIncidentKey() + " " + message.Detail
}

// gatewayPayload is the fixed Platform notify-gateway contract. It deliberately
// has no recovery-marker field: Platform owns rendering of the standard
// "✅ RESOLVED [source] summary" wire line from level=RESOLVED. Configuration
// recovery_marker is a local file-handoff override only and gateway mode
// rejects non-default values.
type gatewayPayload struct {
	Tag        string `json:"tag"`
	Level      string `json:"level"`
	Source     string `json:"source"`
	Summary    string `json:"summary"`
	DeliveryID string `json:"delivery_id"`
}

func (message HandoffMessage) gatewayPayload() gatewayPayload {
	return gatewayPayload{
		Tag:        HandoffGatewayTag,
		Level:      message.Level,
		Source:     message.Source,
		Summary:    message.gatewaySummary(),
		DeliveryID: message.DeliveryID,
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
	message = message.withDeliveryDefaults()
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
	DeliveryID    string    `json:"delivery_id"`
	ObservedAt    time.Time `json:"observed_at"`
}

func (sender *FileHandoffSender) Send(_ context.Context, message HandoffMessage) error {
	message = message.withDeliveryDefaults()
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
		DeliveryID:    message.DeliveryID,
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
