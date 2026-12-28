package productdelivery

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"strings"
	"time"
)

type publicationDocument struct {
	SchemaVersion string `json:"schema_version"`
	SourceSHA     string `json:"source_sha"`
	PublishedAt   string `json:"published_at"`
}

type publicationAckDocument struct {
	SchemaVersion string `json:"schema_version"`
	Status        string `json:"status"`
	Publication   struct {
		SourceSHA string `json:"source_sha"`
	} `json:"publication"`
}

func CheckRegistryACK(ctx context.Context, config RegistryACKConfig, now time.Time) Result {
	definition := checkDefinition{source: SourceRegistry, target: TargetRegistry}
	timeout := time.Duration(config.RequestTimeoutSeconds) * time.Second

	publicationResponse := fetchRaw(ctx, config.ApprovedPublicationURL, timeout, maxApprovedBytes)
	if publicationResponse.err || publicationResponse.status != 200 {
		return observationFailure(definition, "registry_approved_publication_lookup_failed")
	}
	var publication publicationDocument
	publicationDecoder := json.NewDecoder(bytes.NewReader(publicationResponse.body))
	publicationDecoder.DisallowUnknownFields()
	if publicationDecoder.Decode(&publication) != nil || publicationDecoder.Decode(new(any)) != io.EOF || publication.SchemaVersion != PublicationSchemaVersion || !sourceSHAPattern.MatchString(publication.SourceSHA) {
		return observationFailure(definition, "registry_approved_publication_invalid")
	}
	publishedAt, err := time.Parse(time.RFC3339, publication.PublishedAt)
	if err != nil || publishedAt.After(now.Add(MaxClockSkew)) {
		return observationFailure(definition, "registry_approved_publication_invalid")
	}
	publishedAt = publishedAt.UTC()

	ackURL := strings.Replace(config.ACKURLTemplate, "{source_sha}", publication.SourceSHA, 1)
	ackResponse := fetchRaw(ctx, ackURL, timeout, maxApprovedBytes)
	if ackResponse.err {
		return observationFailure(definition, "registry_ack_lookup_failed")
	}
	if ackResponse.status == 404 {
		age := now.Sub(publishedAt)
		if age < 0 {
			age = 0
		}
		switch {
		case age > CriticalAfter:
			return Result{
				Source:   definition.source,
				Target:   definition.target,
				State:    StateMismatch,
				Reason:   "registry_ack_missing_over_24h",
				Severity: SeverityCRITICAL,
				Detail:   "publication ACK missing: >24h elapsed",
			}
		case age > WarnAfter:
			return Result{
				Source:   definition.source,
				Target:   definition.target,
				State:    StateMismatch,
				Reason:   "registry_ack_missing_over_6h",
				Severity: SeverityWARN,
				Detail:   "publication ACK missing: >6h elapsed",
			}
		default:
			return Result{
				Source: definition.source,
				Target: definition.target,
				State:  StateOK,
				Reason: "registry_ack_pending_within_6h",
				Detail: "publication ACK pending within 6h",
			}
		}
	}
	if ackResponse.status != 200 {
		return observationFailure(definition, "registry_ack_lookup_failed")
	}
	var ack publicationAckDocument
	decoder := json.NewDecoder(bytes.NewReader(ackResponse.body))
	if decoder.Decode(&ack) != nil || decoder.Decode(new(any)) != io.EOF || ack.SchemaVersion != PublicationAckSchemaVersion || !sourceSHAPattern.MatchString(ack.Publication.SourceSHA) {
		return observationFailure(definition, "registry_ack_invalid")
	}
	if ack.Status != "read-back-confirmed" || ack.Publication.SourceSHA != publication.SourceSHA {
		return Result{
			Source:   definition.source,
			Target:   definition.target,
			State:    StateMismatch,
			Reason:   "registry_ack_mismatch",
			Severity: SeverityWARN,
			Detail:   "mismatch: registry_ack_mismatch",
		}
	}
	return Result{
		Source:         definition.source,
		Target:         definition.target,
		State:          StateOK,
		Reason:         "registry_ack_confirmed",
		Detail:         "publication ACK read-back confirmed for approved publication",
		MatchConfirmed: true,
	}
}
