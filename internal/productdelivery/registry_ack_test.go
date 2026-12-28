package productdelivery

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

type ackFixtureServer struct {
	mu              sync.Mutex
	publication     publicationDocument
	ackStatus       int
	ackDocument     map[string]any
	ackRaw          string
	publicationFail bool
}

func newAckFixture() *ackFixtureServer {
	return &ackFixtureServer{
		publication: publicationDocument{
			SchemaVersion: PublicationSchemaVersion,
			SourceSHA:     strings.Repeat("b", 40),
			PublishedAt:   "2026-12-28T00:00:00Z",
		},
		ackStatus: http.StatusOK,
		ackDocument: map[string]any{
			"schema_version": PublicationAckSchemaVersion,
			"status":         "read-back-confirmed",
			"publication":    map[string]any{"source_sha": strings.Repeat("b", 40)},
			"receipt_sha256": strings.Repeat("c", 64),
		},
	}
}

func (fixture *ackFixtureServer) config(t *testing.T) RegistryACKConfig {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		fixture.mu.Lock()
		defer fixture.mu.Unlock()
		writer.Header().Set("Content-Type", "application/json")
		switch {
		case request.URL.Path == "/publication":
			if fixture.publicationFail {
				writer.WriteHeader(http.StatusInternalServerError)
				return
			}
			_ = json.NewEncoder(writer).Encode(fixture.publication)
		case strings.HasPrefix(request.URL.Path, "/ack/"):
			if request.URL.Path != "/ack/"+fixture.publication.SourceSHA {
				writer.WriteHeader(http.StatusNotFound)
				return
			}
			writer.WriteHeader(fixture.ackStatus)
			if fixture.ackRaw != "" {
				_, _ = writer.Write([]byte(fixture.ackRaw))
				return
			}
			_ = json.NewEncoder(writer).Encode(fixture.ackDocument)
		default:
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	t.Cleanup(server.Close)
	return RegistryACKConfig{
		ApprovedPublicationURL: server.URL + "/publication",
		ACKURLTemplate:         server.URL + "/ack/{source_sha}",
		RequestTimeoutSeconds:  5,
	}
}

func TestCheckRegistryACKMatchAndDelays(t *testing.T) {
	fixture := newAckFixture()
	config := fixture.config(t)
	published := time.Date(2026, 12, 28, 0, 0, 0, 0, time.UTC)

	confirmed := CheckRegistryACK(context.Background(), config, published.Add(time.Hour))
	if confirmed.State != StateOK || !confirmed.MatchConfirmed || confirmed.Reason != "registry_ack_confirmed" {
		t.Fatalf("expected confirmed ACK match, got %+v", confirmed)
	}

	fixture.mu.Lock()
	fixture.ackStatus = http.StatusNotFound
	fixture.mu.Unlock()
	pending := CheckRegistryACK(context.Background(), config, published.Add(5*time.Hour))
	if pending.State != StateOK || pending.MatchConfirmed || pending.Reason != "registry_ack_pending_within_6h" {
		t.Fatalf("expected within-window pending, got %+v", pending)
	}
	lateWarn := CheckRegistryACK(context.Background(), config, published.Add(6*time.Hour+time.Minute))
	if lateWarn.State != StateMismatch || lateWarn.Severity != SeverityWARN || lateWarn.Reason != "registry_ack_missing_over_6h" {
		t.Fatalf("expected >6h WARN missing ACK, got %+v", lateWarn)
	}
	lateCritical := CheckRegistryACK(context.Background(), config, published.Add(24*time.Hour+time.Minute))
	if lateCritical.State != StateMismatch || lateCritical.Severity != SeverityCRITICAL || lateCritical.Reason != "registry_ack_missing_over_24h" {
		t.Fatalf("expected >24h CRITICAL missing ACK, got %+v", lateCritical)
	}

	fixture.mu.Lock()
	fixture.ackStatus = http.StatusOK
	fixture.ackDocument["publication"] = map[string]any{"source_sha": strings.Repeat("d", 40)}
	fixture.mu.Unlock()
	mismatch := CheckRegistryACK(context.Background(), config, published.Add(7*time.Hour))
	if mismatch.State != StateMismatch || mismatch.Reason != "registry_ack_mismatch" {
		t.Fatalf("expected ACK source mismatch, got %+v", mismatch)
	}

	fixture.mu.Lock()
	fixture.ackDocument["publication"] = map[string]any{"source_sha": strings.Repeat("b", 40)}
	fixture.ackDocument["status"] = "pending"
	fixture.mu.Unlock()
	statusMismatch := CheckRegistryACK(context.Background(), config, published.Add(7*time.Hour))
	if statusMismatch.State != StateMismatch || statusMismatch.Reason != "registry_ack_mismatch" {
		t.Fatalf("expected ACK status mismatch, got %+v", statusMismatch)
	}
}

func TestCheckRegistryACKObservationFailures(t *testing.T) {
	fixture := newAckFixture()
	config := fixture.config(t)
	now := time.Date(2026, 12, 28, 7, 0, 0, 0, time.UTC)

	fixture.mu.Lock()
	fixture.ackStatus = http.StatusServiceUnavailable
	fixture.mu.Unlock()
	lookup := CheckRegistryACK(context.Background(), config, now)
	if lookup.State != StateObservationFailed || lookup.MatchConfirmed || lookup.Reason != "registry_ack_lookup_failed" {
		t.Fatalf("expected ACK lookup observation failure, got %+v", lookup)
	}

	fixture.mu.Lock()
	fixture.ackStatus = http.StatusOK
	fixture.ackRaw = "{broken"
	fixture.mu.Unlock()
	invalid := CheckRegistryACK(context.Background(), config, now)
	if invalid.State != StateObservationFailed || invalid.Reason != "registry_ack_invalid" {
		t.Fatalf("expected invalid ACK observation failure, got %+v", invalid)
	}

	fixture.mu.Lock()
	fixture.ackRaw = ""
	fixture.publicationFail = true
	fixture.mu.Unlock()
	publicationInvalid := CheckRegistryACK(context.Background(), config, now)
	if publicationInvalid.State != StateObservationFailed || publicationInvalid.Reason != "registry_approved_publication_lookup_failed" {
		t.Fatalf("expected approved publication lookup failure, got %+v", publicationInvalid)
	}

	fixture.mu.Lock()
	fixture.publicationFail = false
	fixture.publication.PublishedAt = "not-a-time"
	fixture.mu.Unlock()
	publicationInvalid = CheckRegistryACK(context.Background(), config, now)
	if publicationInvalid.State != StateObservationFailed || publicationInvalid.Reason != "registry_approved_publication_invalid" {
		t.Fatalf("expected approved publication invalid failure, got %+v", publicationInvalid)
	}

	fixture.mu.Lock()
	fixture.publication.PublishedAt = now.Add(MaxClockSkew + time.Minute).Format(time.RFC3339)
	fixture.mu.Unlock()
	futurePublication := CheckRegistryACK(context.Background(), config, now)
	if futurePublication.State != StateObservationFailed || futurePublication.Reason != "registry_approved_publication_invalid" {
		t.Fatalf("expected future approved publication invalid failure, got %+v", futurePublication)
	}

	fixture.mu.Lock()
	fixture.publication.PublishedAt = "2026-12-28T00:00:00Z"
	fixture.publication.SourceSHA = "not-a-sha"
	fixture.mu.Unlock()
	malformedPublicationSHA := CheckRegistryACK(context.Background(), config, now)
	if malformedPublicationSHA.State != StateObservationFailed || malformedPublicationSHA.Reason != "registry_approved_publication_invalid" {
		t.Fatalf("expected malformed approved publication source_sha failure, got %+v", malformedPublicationSHA)
	}
}

func TestCheckRegistryACKTimeoutIsObservationFailure(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path == "/publication" {
			_ = json.NewEncoder(writer).Encode(publicationDocument{
				SchemaVersion: PublicationSchemaVersion,
				SourceSHA:     strings.Repeat("a", 40),
				PublishedAt:   "2026-12-28T00:00:00Z",
			})
			return
		}
		<-request.Context().Done()
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	result := CheckRegistryACK(ctx, RegistryACKConfig{
		ApprovedPublicationURL: server.URL + "/publication",
		ACKURLTemplate:         server.URL + "/ack/{source_sha}",
		RequestTimeoutSeconds:  5,
	}, time.Date(2026, 12, 28, 7, 0, 0, 0, time.UTC))
	if result.State != StateObservationFailed || result.Reason != "registry_ack_lookup_failed" {
		t.Fatalf("expected registry ACK timeout observation failure, got %+v", result)
	}
}
