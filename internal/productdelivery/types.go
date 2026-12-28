// Package productdelivery observes product delivery results against approved
// canonical inputs. It is intentionally separate from upstream source
// collection/storage monitoring and never invokes provider APIs.
package productdelivery

import (
	"time"
)

const (
	ConfigSchemaVersion = "datapan.health-product-delivery-config.v1"
	ReportSchemaVersion = "datapan.health-product-delivery-report.v1"
	StateSchemaVersion  = "datapan.health-product-delivery-state.v1"
	StatusSchemaVersion = "datapan.health-product-delivery-status.v1"

	WebCatalogSchemaVersion       = "datapan.public-catalog-index.v1"
	CLIReleaseSchemaVersion       = "datapan.health-product-delivery-cli-release.v1"
	PublicationSchemaVersion      = "datapan.health-product-delivery-publication.v1"
	PublicationAckSchemaVersion   = "datapan.catalogue-publication-ack.v1"
	HandoffOutboxSchemaVersion    = "datapan.health-incident-handoff.v1"
	HandoffGatewayTag             = "alerts"
	HandoffGatewayMessageMaxRunes = 2000
)

const (
	SourceWeb      = "datapan-web-freshness"
	TargetWeb      = "[web-catalog]"
	SourceCLI      = "datapan-cli-fallback"
	TargetCLI      = "[cli-release]"
	SourceRegistry = "datapan-registry-publication-ack"
	TargetRegistry = "[registry-ack]"
)

const (
	StateOK                = "ok"
	StateMismatch          = "mismatch"
	StateObservationFailed = "observation_failed"
	StateNotDue            = "not_due"
)

const (
	SeverityWARN     = "WARN"
	SeverityCRITICAL = "CRITICAL"
	LevelRESOLVED    = "RESOLVED"
)

const (
	WarnAfter     = 6 * time.Hour
	CriticalAfter = 24 * time.Hour
	DedupWindow   = 6 * time.Hour
	MaxClockSkew  = 5 * time.Minute
)

const (
	HandoffModeGateway = "gateway"
	HandoffModeFile    = "file"

	DefaultGatewayURLEnv   = "PRODUCT_DELIVERY_GATEWAY_URL"
	DefaultGatewayTokenEnv = "PRODUCT_DELIVERY_GATEWAY_TOKEN"
	DefaultRecoveryMarker  = "✅ RESOLVED"
)

const (
	EventAlert               = "alert"
	EventEscalation          = "escalation"
	EventReminder            = "reminder"
	EventResolved            = "resolved"
	EventSuppressed          = "suppressed"
	EventSendFailed          = "send_failed"
	MaxReportEvents          = 32
	MaxStateFileBytes        = 1 << 20
	MaxStatusFileBytes       = 1 << 20
	MaxConfigBytes           = 1 << 20
	MaxHTTPBodyBytes         = 64 << 20
	MaxIntervalMinutes       = 525600
	MaxDeferredReplayPerPass = 4096
)

// Config is the runtime configuration. It contains no credentials: gateway
// values are read from environment variables named by the config.
type Config struct {
	SchemaVersion   string            `json:"schema_version"`
	IntervalMinutes int               `json:"interval_minutes,omitempty"`
	Web             WebConfig         `json:"web"`
	CLI             CLIConfig         `json:"cli"`
	RegistryACK     RegistryACKConfig `json:"registry_ack"`
	Handoff         HandoffConfig     `json:"handoff"`
}

type WebConfig struct {
	ApprovedCatalogURL    string `json:"approved_catalog_url"`
	PublicCatalogURL      string `json:"public_catalog_url"`
	RequestTimeoutSeconds int    `json:"request_timeout_seconds"`
	IntervalMinutes       int    `json:"interval_minutes,omitempty"`
}

type CLIConfig struct {
	BinaryPath              string `json:"binary_path"`
	ApprovedVersion         string `json:"approved_version,omitempty"`
	ApprovedVersionURL      string `json:"approved_version_url,omitempty"`
	ExecutionTimeoutSeconds int    `json:"execution_timeout_seconds"`
	IntervalMinutes         int    `json:"interval_minutes,omitempty"`
}

type RegistryACKConfig struct {
	ApprovedPublicationURL string `json:"approved_publication_url"`
	ACKURLTemplate         string `json:"ack_url_template"`
	RequestTimeoutSeconds  int    `json:"request_timeout_seconds"`
	IntervalMinutes        int    `json:"interval_minutes,omitempty"`
}

type HandoffConfig struct {
	Mode            string `json:"mode"`
	GatewayURLEnv   string `json:"gateway_url_env,omitempty"`
	GatewayTokenEnv string `json:"gateway_token_env,omitempty"`
	OutboxPath      string `json:"outbox_path,omitempty"`
	RecoveryMarker  string `json:"recovery_marker,omitempty"`
}

// Result is one bounded check outcome. Detail is generated only from fixed
// reason codes and validated public values (such as release versions).
type Result struct {
	Source         string
	Target         string
	State          string
	Reason         string
	Severity       string
	Detail         string
	MatchConfirmed bool
}

type Report struct {
	SchemaVersion string         `json:"schema_version"`
	ObservedAt    time.Time      `json:"observed_at"`
	Checks        []ReportCheck  `json:"checks"`
	Handoff       []HandoffEvent `json:"handoff"`
}

type ReportCheck struct {
	Source        string `json:"source"`
	Target        string `json:"target"`
	State         string `json:"state"`
	Reason        string `json:"reason"`
	AlertOpen     bool   `json:"alert_open"`
	AlertSeverity string `json:"alert_severity,omitempty"`
}

type HandoffEvent struct {
	Source   string `json:"source"`
	Target   string `json:"target"`
	Kind     string `json:"kind"`
	Severity string `json:"severity,omitempty"`
}

type AlertState struct {
	Source      string    `json:"source"`
	Target      string    `json:"target"`
	Severity    string    `json:"severity"`
	OpenSince   time.Time `json:"open_since"`
	LastSentAt  time.Time `json:"last_sent_at"`
	AlertSentAt time.Time `json:"alert_sent_at"`
	LastReason  string    `json:"last_reason"`
}

type CheckObservedState struct {
	State      string    `json:"state"`
	Reason     string    `json:"reason"`
	ObservedAt time.Time `json:"observed_at"`
}

type CheckScheduleState struct {
	NextRunAt    time.Time           `json:"next_run_at,omitempty"`
	LastObserved *CheckObservedState `json:"last_observed,omitempty"`
}

func checkScheduleAfterObservation(result Result, nextRunAt, observedAt time.Time) CheckScheduleState {
	return CheckScheduleState{
		NextRunAt: nextRunAt,
		LastObserved: &CheckObservedState{
			State:      result.State,
			Reason:     result.Reason,
			ObservedAt: observedAt.UTC(),
		},
	}
}

type PendingDelivery struct {
	DeliveryID     string    `json:"delivery_id"`
	Kind           string    `json:"kind"`
	Source         string    `json:"source"`
	Target         string    `json:"target"`
	Level          string    `json:"level"`
	Detail         string    `json:"detail"`
	Reason         string    `json:"reason"`
	ObservedAt     time.Time `json:"observed_at"`
	RecoveryMarker string    `json:"recovery_marker,omitempty"`
}

type DeferredObservation struct {
	Source         string                `json:"source"`
	Target         string                `json:"target"`
	State          string                `json:"state"`
	Reason         string                `json:"reason"`
	Severity       string                `json:"severity,omitempty"`
	Detail         string                `json:"detail,omitempty"`
	MatchConfirmed bool                  `json:"match_confirmed,omitempty"`
	ObservedAt     time.Time             `json:"observed_at"`
	Earlier        []DeferredObservation `json:"earlier,omitempty"`
}

func deferredObservationFromResult(result Result, observedAt time.Time) DeferredObservation {
	return DeferredObservation{
		Source:         result.Source,
		Target:         result.Target,
		State:          result.State,
		Reason:         result.Reason,
		Severity:       result.Severity,
		Detail:         result.Detail,
		MatchConfirmed: result.MatchConfirmed,
		ObservedAt:     observedAt.UTC(),
	}
}

func (deferred DeferredObservation) result() Result {
	return Result{
		Source:         deferred.Source,
		Target:         deferred.Target,
		State:          deferred.State,
		Reason:         deferred.Reason,
		Severity:       deferred.Severity,
		Detail:         deferred.Detail,
		MatchConfirmed: deferred.MatchConfirmed,
	}
}

type State struct {
	SchemaVersion      string                         `json:"schema_version"`
	LastPassAt         time.Time                      `json:"last_pass_at,omitempty"`
	Checks             map[string]CheckScheduleState  `json:"checks,omitempty"`
	Alerts             map[string]AlertState          `json:"alerts"`
	Pending            map[string]PendingDelivery     `json:"pending,omitempty"`
	Deferred           map[string]DeferredObservation `json:"deferred,omitempty"`
	TransitionSequence uint64                         `json:"transition_sequence,omitempty"`
}

type checkDefinition struct {
	source string
	target string
}

var checkDefinitions = []checkDefinition{
	{source: SourceWeb, target: TargetWeb},
	{source: SourceCLI, target: TargetCLI},
	{source: SourceRegistry, target: TargetRegistry},
}

func definitionForSource(source string) (checkDefinition, bool) {
	for _, definition := range checkDefinitions {
		if definition.source == source {
			return definition, true
		}
	}
	return checkDefinition{}, false
}

func alertKey(source, target string) string {
	return source + "|" + target
}

func validSeverity(severity string) bool {
	return severity == SeverityWARN || severity == SeverityCRITICAL
}

func severityRank(severity string) int {
	switch severity {
	case SeverityCRITICAL:
		return 2
	case SeverityWARN:
		return 1
	default:
		return 0
	}
}
