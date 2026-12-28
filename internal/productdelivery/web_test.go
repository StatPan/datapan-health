package productdelivery

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func catalogFixture(useFullSummary bool, sourceRightsAt, generatedAt string, total int, rightsCommercial bool) []byte {
	summary := map[string]any{
		"total_datasets":         total,
		"live_datasets":          total - 1,
		"deleted_404":            1,
		"zone_b_hosted_eligible": 2,
		"byo_local_only":         1,
		"by_distribution_policy": map[string]int{"hosted_pack_ok": 2, "upstream_deleted": 1},
		"by_api_type":            map[string]int{"REST": total},
		"by_category":            map[string]int{"공공행정": total},
	}
	document := map[string]any{
		"schema_version":             WebCatalogSchemaVersion,
		"generated_at":               generatedAt,
		"source_rights_generated_at": sourceRightsAt,
		"rights_boundary_note":       "observed metadata only",
		"datasets": []any{
			map[string]any{
				"id":                  "fixture-1",
				"distribution_policy": "hosted_pack_ok",
				"available_zones":     []string{"zone_a_byo", "zone_b_hosted_eligible"},
				"rights": map[string]any{
					"fetch_status":       "ok",
					"license_code":       "unrestricted",
					"commercial_ok":      rightsCommercial,
					"derivative_ok":      true,
					"third_party_rights": false,
					"is_free":            true,
				},
			},
		},
	}
	if useFullSummary {
		document["full_catalog_summary"] = summary
		document["slice"] = map[string]any{"kind": "top_live_by_request_count", "limit": 500, "count": 1}
	} else {
		document["summary"] = summary
	}
	encoded, _ := json.Marshal(document)
	return encoded
}

func webConfigFor(t *testing.T, approved, public []byte, status int) WebConfig {
	t.Helper()
	approvedServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		_, _ = writer.Write(approved)
	}))
	t.Cleanup(approvedServer.Close)
	publicServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		writer.WriteHeader(status)
		_, _ = writer.Write(public)
	}))
	t.Cleanup(publicServer.Close)
	return WebConfig{
		ApprovedCatalogURL:    approvedServer.URL + "/canonical.json",
		PublicCatalogURL:      publicServer.URL + "/public.json",
		RequestTimeoutSeconds: 5,
	}
}

func TestCheckWebMatchAndMismatchCounterexamples(t *testing.T) {
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	approved := catalogFixture(false, "2026-12-27T00:00:00Z", "2026-12-27T01:00:00Z", 10, true)
	public := catalogFixture(true, "2026-12-27T00:00:00Z", "2026-12-27T02:00:00Z", 10, true)
	match := CheckWeb(context.Background(), webConfigFor(t, approved, public, 200), now)
	if match.State != StateOK || !match.MatchConfirmed || match.Reason != "web_readback_matches_approved_canonical" {
		t.Fatalf("expected web match, got %+v", match)
	}

	cases := []struct {
		name       string
		public     []byte
		wantReason string
	}{
		{name: "snapshot_lag", public: catalogFixture(true, "2026-12-26T00:00:00Z", "2026-12-27T02:00:00Z", 10, true), wantReason: "web_snapshot_lag"},
		{name: "generated_at_lag", public: catalogFixture(true, "2026-12-27T00:00:00Z", "2026-12-27T00:30:00Z", 10, true), wantReason: "web_snapshot_lag"},
		{name: "count_mismatch", public: catalogFixture(true, "2026-12-27T00:00:00Z", "2026-12-27T02:00:00Z", 9, true), wantReason: "web_count_mismatch"},
		{name: "rights_mismatch", public: catalogFixture(true, "2026-12-27T00:00:00Z", "2026-12-27T02:00:00Z", 10, false), wantReason: "web_rights_mismatch"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			result := CheckWeb(context.Background(), webConfigFor(t, approved, testCase.public, 200), now)
			if result.State != StateMismatch || result.MatchConfirmed || result.Severity != SeverityWARN {
				t.Fatalf("expected web mismatch, got %+v", result)
			}
			if !strings.Contains(result.Reason, testCase.wantReason) || !strings.Contains(result.Detail, testCase.wantReason) {
				t.Fatalf("expected reason %q, got %+v", testCase.wantReason, result)
			}
		})
	}
}

func TestCheckWebObservationFailureIsNotNormal(t *testing.T) {
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	approved := catalogFixture(false, "2026-12-27T00:00:00Z", "2026-12-27T01:00:00Z", 10, true)
	public := catalogFixture(true, "2026-12-27T00:00:00Z", "2026-12-27T02:00:00Z", 10, true)
	cases := []struct {
		name       string
		status     int
		public     []byte
		wantReason string
	}{
		{name: "public_http_error", status: 503, public: public, wantReason: "web_public_catalog_lookup_failed"},
		{name: "public_invalid_json", status: 200, public: []byte("{bad json"), wantReason: "web_public_catalog_invalid"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			result := CheckWeb(context.Background(), webConfigFor(t, approved, testCase.public, testCase.status), now)
			if result.State != StateObservationFailed || result.MatchConfirmed {
				t.Fatalf("expected observation failure, got %+v", result)
			}
			if result.Reason != testCase.wantReason || !strings.Contains(result.Detail, "observation failed") {
				t.Fatalf("expected fixed observation reason, got %+v", result)
			}
		})
	}
	// A closed loopback listener is a lookup failure, never an implicit match.
	failed := CheckWeb(context.Background(), WebConfig{
		ApprovedCatalogURL:    "http://127.0.0.1:1/canonical.json",
		PublicCatalogURL:      "http://127.0.0.1:1/public.json",
		RequestTimeoutSeconds: 1,
	}, now)
	if failed.State != StateObservationFailed || failed.Reason != "web_approved_catalog_lookup_failed" {
		t.Fatalf("expected lookup observation failure, got %+v", failed)
	}
}

func TestCheckWebApprovedCatalogObservationFailures(t *testing.T) {
	now := time.Date(2026, 12, 28, 12, 0, 0, 0, time.UTC)
	public := catalogFixture(true, "2026-12-27T00:00:00Z", "2026-12-27T02:00:00Z", 10, true)
	cases := []struct {
		name       string
		status     int
		approved   []byte
		wantReason string
	}{
		{name: "approved_http_error", status: 503, approved: catalogFixture(false, "2026-12-27T00:00:00Z", "2026-12-27T01:00:00Z", 10, true), wantReason: "web_approved_catalog_lookup_failed"},
		{name: "approved_invalid_json", status: 200, approved: []byte("{bad json"), wantReason: "web_approved_catalog_invalid"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			approvedServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
				writer.Header().Set("Content-Type", "application/json")
				writer.WriteHeader(testCase.status)
				_, _ = writer.Write(testCase.approved)
			}))
			t.Cleanup(approvedServer.Close)
			publicServer := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
				writer.Header().Set("Content-Type", "application/json")
				_, _ = writer.Write(public)
			}))
			t.Cleanup(publicServer.Close)
			result := CheckWeb(context.Background(), WebConfig{
				ApprovedCatalogURL:    approvedServer.URL + "/canonical.json",
				PublicCatalogURL:      publicServer.URL + "/public.json",
				RequestTimeoutSeconds: 5,
			}, now)
			if result.State != StateObservationFailed || result.MatchConfirmed || result.Reason != testCase.wantReason {
				t.Fatalf("expected approved catalog observation failure, got %+v", result)
			}
		})
	}
}

func TestCheckWebTimeoutIsObservationFailure(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, request *http.Request) {
		<-request.Context().Done()
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	result := CheckWeb(ctx, WebConfig{
		ApprovedCatalogURL:    server.URL + "/canonical.json",
		PublicCatalogURL:      server.URL + "/public.json",
		RequestTimeoutSeconds: 5,
	}, time.Now().UTC())
	if result.State != StateObservationFailed || result.Reason != "web_approved_catalog_lookup_failed" {
		t.Fatalf("expected timeout observation failure, got %+v", result)
	}
}
