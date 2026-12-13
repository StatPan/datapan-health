package health

import (
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

const op04, op07 = "dpr-op-00000004", "dpr-op-00000007"

func TestDeliveryAnchorsJournalRestartAndFailClosed(t *testing.T) {
	config := schedulerConfig(t, 10)
	path := filepath.Join(t.TempDir(), "deliveries.jsonl")
	current := config.ConsumptionProvenance.RegistryDatasetRevision
	legacy := strings.Repeat("a", 40)
	now := time.Now().UTC()
	ctx := context.Background()
	appendACK := func(operation, revision string, observed, accepted time.Time, eligible bool) {
		t.Helper()
		f, err := os.OpenFile(path, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		if err := json.NewEncoder(f).Encode(DeliveryAcknowledgement{SchemaVersion: deliveryAckSchema, ProbeID: "06db60a0-a86e-4474-b3d6-8d3d2d56911c", OperationID: operation, ObservedAt: observed, AcceptedAt: accepted, RegistryRevision: revision, PublicReadback: "not_checked", AnchorEligible: eligible}); err != nil || f.Sync() != nil {
			t.Fatalf("append fixture: %v", err)
		}
	}
	check := func(journal *DeliveryAnchorJournal, at time.Time, want04, want07 time.Time) {
		t.Helper()
		doc, err := journal.Snapshot(ctx, at)
		got := map[string]time.Time{}
		for _, anchor := range doc.Anchors {
			got[anchor.EndpointKey] = anchor.ObservedAt
		}
		if err != nil || doc.RegistryRevision != current || !got[migratedDeliveryKey(op04)].Equal(want04) || !got[migratedDeliveryKey(op07)].Equal(want07) || len(got) > 2 {
			t.Fatalf("unexpected anchors: %+v err=%v", doc, err)
		}
	}
	j := NewDeliveryAnchorJournal(path, config)
	zero := time.Time{}
	check(j, now, zero, zero)
	appendACK(op04, legacy, now.Add(-3*time.Minute), now.Add(-3*time.Minute), false)
	appendACK(op07, legacy, now.Add(-3*time.Minute), now.Add(-3*time.Minute), false)
	appendACK(op04, current, now.Add(-2*time.Minute), now.Add(-2*time.Minute), false)
	appendACK(op07, current, now.Add(-2*time.Minute), now.Add(-2*time.Minute), false)
	appendACK("dpr-op-00000001", current, now.Add(-time.Minute), now.Add(-time.Minute), true)
	check(j, now, zero, zero)
	anchor04 := now.Add(-50 * time.Second)
	anchor07 := now.Add(-30 * time.Second)
	appendACK(op04, current, now.Add(-40*time.Second), now.Add(-39*time.Second), true)
	appendACK(op04, current, anchor04, now.Add(-38*time.Second), true)
	check(j, now, anchor04, zero)
	appendACK(op07, current, anchor07, now.Add(-29*time.Second), true)
	check(j, now, anchor04, anchor07)
	check(NewDeliveryAnchorJournal(path, config), now, anchor04, anchor07)

	// A future matching observation cannot be masked by an older eligible one.
	appendACK(op07, current, now.Add(time.Second), now.Add(time.Second), true)
	check(j, now, anchor04, zero)
	check(j, now.Add(2*time.Second), anchor04, anchor07)
	// A later ACK from the previous revision invalidates the affected cutover.
	appendACK(op04, legacy, now.Add(-time.Second), now, false)
	check(j, now.Add(2*time.Second), zero, anchor07)
	f, err := os.OpenFile(path, os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	_, err = f.WriteString(`{"observed_at":`)
	if err != nil || f.Close() != nil {
		t.Fatal("could not create torn tail fixture")
	}
	if doc, err := j.Snapshot(ctx, now.Add(2*time.Second)); err == nil || len(doc.Anchors) != 0 {
		t.Fatalf("malformed journal reused a cached anchor: %+v %v", doc, err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	check(j, now, zero, zero)
}

func TestDeliveryAnchorAcknowledgementRequiresRealAttempt(t *testing.T) {
	config := schedulerConfig(t, 10)
	var canary Canary
	for _, c := range config.Canaries {
		if c.OperationID == op04 {
			canary = c
		}
	}
	r := Receipt{ProbeID: "06db60a0-a86e-4474-b3d6-8d3d2d56911c", ObservedAt: time.Now().UTC().Add(-time.Second), Registry: Registry{DatasetRevision: config.ConsumptionProvenance.RegistryDatasetRevision}}
	path := filepath.Join(t.TempDir(), "journal")
	j := NewDeliveryAnchorJournal(path, config)
	for _, tc := range []struct {
		attempted bool
		version   string
		want      int
	}{{false, "real", 0}, {true, schedulerFallbackCLIVersion, 0}, {true, "real", 1}} {
		r.Execution.Attempted, r.Execution.CLIVersion = tc.attempted, tc.version
		if err := StoreDeliveryAcknowledgement(context.Background(), path, r, canary); err != nil {
			t.Fatal(err)
		}
		doc, err := j.Snapshot(context.Background(), time.Now().UTC())
		if err != nil || len(doc.Anchors) != tc.want {
			t.Fatalf("version %s attempted %t: %+v %v", tc.version, tc.attempted, doc, err)
		}
	}
}

func TestMigratedPublicStatusUsesOnlyAnchoredGatusRows(t *testing.T) {
	config := schedulerConfig(t, 10)
	anchor := publicNow.Add(-time.Minute)
	key04, key07 := migratedDeliveryKey(op04), migratedDeliveryKey(op07)
	var requestsMu sync.Mutex
	requests := make(map[string]int)
	gatus := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := testGatusEndpointKeyFromPath(r.URL.Path)
		requestsMu.Lock()
		requests[key]++
		requestsMu.Unlock()
		legacy := []gatusPublicResult{{Timestamp: anchor.Add(-2 * time.Second), Success: false}, {Timestamp: anchor.Add(-time.Nanosecond), Success: false}}
		if key == key04 {
			legacy = append(legacy, gatusPublicResult{Timestamp: anchor, Success: false})
		}
		if key == key07 {
			legacy = append(legacy, gatusPublicResult{Timestamp: anchor.Add(time.Second), Success: true})
		}
		writeTestGatusEndpointStatus(t, w, key, legacy)
	}))
	defer gatus.Close()
	revision := config.ConsumptionProvenance.RegistryDatasetRevision
	for _, tc := range []struct {
		name, revision           string
		anchors                  []DeliveryAnchor
		raw                      string
		status                   int
		wantReads04, wantReads07 bool
		want04, want07           bool
	}{
		{name: "missing", revision: revision, anchors: []DeliveryAnchor{}},
		{name: "missing scheduler route", status: 404},
		{name: "scheduler unavailable", status: 503},
		{name: "slow scheduler"},
		{name: "legacy revision", revision: strings.Repeat("a", 40), anchors: []DeliveryAnchor{{key04, anchor}, {key07, anchor}}},
		{name: "legacy rows only on 07", revision: revision, anchors: []DeliveryAnchor{{key04, anchor}, {key07, anchor.Add(2 * time.Second)}}, want04: true, wantReads04: true, wantReads07: true},
		{name: "mixed", revision: revision, anchors: []DeliveryAnchor{{key07, anchor}}, want07: true, wantReads07: true},
		{name: "current both", revision: revision, anchors: []DeliveryAnchor{{key04, anchor}, {key07, anchor}}, want04: true, want07: true, wantReads04: true, wantReads07: true},
		{name: "future 04", revision: revision, anchors: []DeliveryAnchor{{key04, publicNow.Add(time.Second)}, {key07, anchor}}, want07: true, wantReads07: true},
		{name: "duplicate key", revision: revision, anchors: []DeliveryAnchor{{key04, anchor}, {key04, anchor}}},
		{name: "wrong key", revision: revision, anchors: []DeliveryAnchor{{"public-data_election-codes", anchor}}},
		{name: "malformed", raw: `{"schema_version":"datapan.health-delivery-anchors.v1","anchors":[{"observed_at":"yesterday"}]}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requestsMu.Lock()
			clear(requests)
			requestsMu.Unlock()
			scheduler := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodGet || r.URL.Path != DeliveryAnchorsPath || r.URL.RawQuery != "" {
					t.Error("unexpected private scheduler request")
				}
				if tc.name == "slow scheduler" {
					<-r.Context().Done()
					return
				}
				w.Header().Set("Content-Type", "application/json")
				if tc.status != 0 {
					w.WriteHeader(tc.status)
					return
				}
				if tc.raw != "" {
					_, _ = w.Write([]byte(tc.raw))
					return
				}
				_ = json.NewEncoder(w).Encode(DeliveryAnchors{SchemaVersion: deliveryAnchorsSchema, RegistryRevision: tc.revision, Anchors: tc.anchors})
			}))
			defer scheduler.Close()
			readiness, err := NewSchedulerHealthSelfReadinessSource(scheduler.URL+"/status", config, time.Second)
			if err != nil {
				t.Fatal(err)
			}
			timeout := 2 * time.Second
			if tc.name == "slow scheduler" {
				timeout = 400 * time.Millisecond
			}
			source, err := NewGatusPublicStatusSource(gatus.URL, config, timeout)
			if err != nil {
				t.Fatal(err)
			}
			source.WithSchedulerDeliveryAnchors(readiness)
			source.now = func() time.Time { return publicNow }
			doc, err := source.Snapshot(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			wantRequests := make(map[string]int)
			for _, canary := range config.Canaries {
				if canary.OperationID == op04 && !tc.wantReads04 || canary.OperationID == op07 && !tc.wantReads07 {
					continue
				}
				wantRequests[canary.GatusEndpointKey] = 1
			}
			requestsMu.Lock()
			if !maps.Equal(requests, wantRequests) {
				t.Errorf("Gatus requests = %v, want %v", requests, wantRequests)
			}
			requestsMu.Unlock()
			for _, row := range doc.Operations {
				if row.OperationID != op04 && row.OperationID != op07 {
					if row.IncidentState != "confirmed" || len(row.History) != 2 {
						t.Fatalf("unchanged canary changed: %+v", row)
					}
					continue
				}
				want := (row.OperationID == op04 && tc.want04) || (row.OperationID == op07 && tc.want07)
				if !want {
					if row.ObservationState != "not_observed" || row.IncidentState != "unknown" || row.Availability != "unknown" || row.RawObservationState != "unknown" || row.ObservedAt != nil || row.HistoryStartedAt != nil || len(row.History) != 0 || row.PendingCount != 0 {
						t.Fatalf("unanchored row leaked: %+v", row)
					}
					continue
				}
				at, incident, count := anchor, "pending", 1
				if row.OperationID == op07 {
					at, incident, count = anchor.Add(time.Second), "operational", 0
				}
				if row.ObservedAt == nil || !row.ObservedAt.Equal(at) || row.HistoryStartedAt == nil || !row.HistoryStartedAt.Equal(at) || len(row.History) != 1 || !row.History[0].ReceivedAt.Equal(at) || row.IncidentState != incident || row.PendingCount != count {
					t.Fatalf("wrong scoped status: %+v", row)
				}
			}
			status, err := NewPublicStatusHandler(source, []string{"https://example.test"})
			if err != nil {
				t.Fatal(err)
			}
			w := httptest.NewRecorder()
			status.ServeHTTP(w, httptest.NewRequest(http.MethodGet, DeliveryAnchorsPath, nil))
			if w.Code != http.StatusNotFound {
				t.Fatalf("private exposure: %d", w.Code)
			}
		})
	}
}
