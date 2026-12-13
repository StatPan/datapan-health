package health

import (
	"context"
	"encoding/json"
	"io"
	"mime"
	"net/http"
	"strings"
	"time"
)

const maxDeliveryAnchorResponse = 2048

// deliveryAnchorSnapshot is served by the same private listener as scheduler
// status. It reuses that client's timeout, host policy and no-redirect policy.
func (s *SchedulerHealthSelfReadinessSource) deliveryAnchorSnapshot(ctx context.Context, config CanaryConfig, now time.Time) (map[string]time.Time, error) {
	endpoint := strings.TrimSuffix(s.endpoint, "/status") + DeliveryAnchorsPath
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return nil, errDeliveryJournalUnavailable
	}
	response, err := s.client.Do(req)
	if err != nil {
		return nil, errDeliveryJournalUnavailable
	}
	defer response.Body.Close()
	mediaType, _, err := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if err != nil || mediaType != "application/json" || response.StatusCode != http.StatusOK {
		return nil, errDeliveryJournalUnavailable
	}
	raw, err := io.ReadAll(io.LimitReader(response.Body, maxDeliveryAnchorResponse+1))
	var doc struct {
		SchemaVersion    string `json:"schema_version"`
		RegistryRevision string `json:"registry_revision"`
		Anchors          []struct {
			EndpointKey string          `json:"endpoint_key"`
			ObservedAt  json.RawMessage `json:"observed_at"`
		} `json:"anchors"`
	}
	if err != nil || len(raw) > maxDeliveryAnchorResponse || !validExactJSON(raw, deliveryAnchorMember) || decodeStrictJSON(raw, &doc) != nil ||
		doc.SchemaVersion != deliveryAnchorsSchema || !commitPattern.MatchString(doc.RegistryRevision) || doc.RegistryRevision != config.ConsumptionProvenance.RegistryDatasetRevision || doc.Anchors == nil {
		return nil, errDeliveryJournalUnavailable
	}
	keys := configuredMigratedKeys(config)
	if len(doc.Anchors) > len(keys) {
		return nil, errDeliveryJournalUnavailable
	}
	allowed := make(map[string]bool, len(keys))
	for _, key := range keys {
		allowed[key] = true
	}
	anchors := make(map[string]time.Time, len(doc.Anchors))
	for _, anchor := range doc.Anchors {
		if !allowed[anchor.EndpointKey] {
			return nil, errDeliveryJournalUnavailable
		}
		delete(allowed, anchor.EndpointKey) // A duplicate is ambiguous.
		var observedAt time.Time
		if json.Unmarshal(anchor.ObservedAt, &observedAt) == nil && !observedAt.IsZero() && !observedAt.After(now) {
			anchors[anchor.EndpointKey] = observedAt.UTC()
		}
	}
	return anchors, nil
}

func deliveryAnchorMember(key string) bool {
	switch key {
	case "schema_version", "registry_revision", "anchors", "endpoint_key", "observed_at":
		return true
	default:
		return false
	}
}
