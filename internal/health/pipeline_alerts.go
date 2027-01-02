package health

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"
)

type PipelineWebhookAlertPayload struct {
	SchemaVersion  string   `json:"schema_version"`
	GeneratedAt    string   `json:"generated_at"`
	OverallState   string   `json:"overall_state"`
	ReceiptState   string   `json:"receipt_state"`
	BlockedDomains []string `json:"blocked_domains"`
	Alerts         []string `json:"alerts"`
	Text           string   `json:"text"`
}

func pipelineDomainObservationNoteSuffix(d PipelineDomainStatus) string {
	notes := make([]string, 0, 2)
	if d.PreStartHistoryUnknown {
		notes = append(notes, "pre_start_history_unknown")
	}
	if d.ObservationPeriodShort {
		notes = append(notes, "observation_period_short")
	}
	if len(notes) == 0 {
		return ""
	}
	return "; notes=" + strings.Join(notes, ",")
}

// PushPipelineAlertsToGatus forwards each domain's content-advancement verdict
// to Gatus as an external endpoint result so configured notification channels
// fire actively when content freezes or projection stalls.
func PushPipelineAlertsToGatus(ctx context.Context, pusher Pusher, status PipelineFreshnessStatusDocument) error {
	if pusher == nil {
		return errors.New("Gatus pusher is required")
	}
	var firstErr error
	for _, d := range status.Domains {
		summary := Summary{
			EndpointKey: "pipeline_" + d.Domain,
			Success:     d.Severity == PipelineSeverityOK,
			Duration:    0,
		}
		if !summary.Success {
			summary.ErrorClass = d.State + ":" + d.Reason + pipelineDomainObservationNoteSuffix(d)
		}
		if err := pusher.Push(ctx, summary); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

// BuildPipelineWebhookAlert builds a concise, redacted human-readable alert
// payload for stalled or unhealthy domains. Returns ok=false when all domains
// are healthy or paused.
func BuildPipelineWebhookAlert(status PipelineFreshnessStatusDocument) (PipelineWebhookAlertPayload, bool) {
	alerts := make([]string, 0, len(status.Domains))
	for _, d := range status.Domains {
		if d.State == PipelineStateHealthy || d.State == PipelineStatePaused {
			continue
		}
		detail := d.Reason
		if d.ContentStallHours != nil {
			detail = fmt.Sprintf("stall=%.1fh > %dh", *d.ContentStallHours, d.StallThresholdHours)
		}
		if d.MaxDataTimestamp != nil && *d.MaxDataTimestamp != "" {
			detail += ", watermark=" + *d.MaxDataTimestamp
		} else if d.LatestDataDate != nil && *d.LatestDataDate != "" {
			detail += ", data_date=" + *d.LatestDataDate
		}
		detail += pipelineDomainObservationNoteSuffix(d)
		alerts = append(alerts, fmt.Sprintf("[%s] %s: %s (%s)", strings.ToUpper(d.Severity), d.Domain, d.State, detail))
	}
	if len(alerts) == 0 {
		return PipelineWebhookAlertPayload{}, false
	}
	header := fmt.Sprintf("Datapan Health pipeline alert (overall=%s, receipt=%s, blocked=%s)",
		status.OverallState, status.ReceiptState, strings.Join(status.BlockedDomains, ","))
	return PipelineWebhookAlertPayload{
		SchemaVersion:  "datapan.pipeline-alert.v1",
		GeneratedAt:    status.GeneratedAt,
		OverallState:   status.OverallState,
		ReceiptState:   status.ReceiptState,
		BlockedDomains: append([]string(nil), status.BlockedDomains...),
		Alerts:         alerts,
		Text:           header + "\n" + strings.Join(alerts, "\n"),
	}, true
}

// SendPipelineWebhookAlert posts the redacted alert payload to webhookURL when
// any domain is blocked/stalled. Does nothing and returns (false, nil) when healthy.
func SendPipelineWebhookAlert(ctx context.Context, client *http.Client, webhookURL string, status PipelineFreshnessStatusDocument) (bool, error) {
	trimmed := strings.TrimSpace(webhookURL)
	if trimmed == "" {
		return false, nil
	}
	payload, shouldSend := BuildPipelineWebhookAlert(status)
	if !shouldSend {
		return false, nil
	}
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return false, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, trimmed, bytes.NewReader(body))
	if err != nil {
		return false, errors.New("invalid alert webhook request")
	}
	req.Header.Set("Content-Type", "application/json; charset=utf-8")
	resp, err := client.Do(req)
	if err != nil {
		return false, errors.New("alert webhook delivery failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return false, fmt.Errorf("alert webhook returned HTTP %d", resp.StatusCode)
	}
	return true, nil
}
