package main

import (
	"context"
	"encoding/json"
	"flag"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/StatPan/datapan-health/internal/health"
)

func TestAdapterChild(t *testing.T) {
	if os.Getenv("HEALTH_ADAPTER_TEST_CHILD") != "1" {
		return
	}
	flag.CommandLine = flag.NewFlagSet("adapter", flag.ExitOnError)
	os.Args = append([]string{"adapter"}, strings.Split(os.Getenv("HEALTH_ADAPTER_TEST_ARGS"), "\n")...)
	main()
	os.Exit(0)
}

func TestAdapterRejectsBeforeArchiveAndGatus(t *testing.T) {
	config, err := health.LoadCanaryConfig("../../config/canaries.json")
	if err != nil {
		t.Fatal(err)
	}
	entry, _ := config.Entry(config.Canaries[0])
	base, err := health.ReadReceipt("../../testdata/receipts/v1/healthy.json")
	if err != nil {
		t.Fatal(err)
	}
	base.Registry = health.Registry{DatasetID: "StatPan/datapan-registry", DatasetRevision: config.ConsumptionProvenance.RegistryDatasetRevision, RegistrySHA256: config.ConsumptionProvenance.SourceRegistrySHA256, ManifestSHA256: config.ConsumptionProvenance.ReleaseManifestSHA256}
	base.Policy = &health.Policy{Key: entry.Policy.Key, Version: entry.Policy.Version, Authority: entry.Policy.Authority, MaxLevel: entry.Policy.MaxLevel}
	var posts atomic.Int32
	var reject atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		posts.Add(1)
		if reject.Load() {
			w.WriteHeader(503)
		} else {
			w.WriteHeader(202)
		}
	}))
	defer server.Close()
	for _, name := range []string{"registry", "policy", "stale", "future", "budget", "valid", "provider_timeout", "delivery_failure"} {
		t.Run(name, func(t *testing.T) {
			r := base
			r.ObservedAt = time.Now().UTC()
			switch name {
			case "registry":
				r.Registry.DatasetRevision = strings.Repeat("a", 40)
			case "policy":
				r.Policy = nil
			case "stale":
				r.ObservedAt = r.ObservedAt.Add(-72 * time.Hour)
			case "future":
				r.ObservedAt = r.ObservedAt.Add(72 * time.Hour)
			case "budget":
				r.Execution.RequestBudget = 2
			case "provider_timeout":
				r.Assessment.Outcome = "unhealthy"
				r.Assessment.Category = "timeout"
				r.Observation.MaxLevel = "L0"
			}
			dir := t.TempDir()
			path := filepath.Join(dir, "receipt.json")
			archive := filepath.Join(dir, "archive.jsonl")
			raw, _ := json.Marshal(r)
			_ = os.WriteFile(path, raw, 0600)
			cfg, _ := filepath.Abs("../../config/canaries.json")
			cmd := exec.Command(os.Args[0], "-test.run=^TestAdapterChild$")
			cmd.Env = append(os.Environ(), "HEALTH_ADAPTER_TEST_CHILD=1", "HEALTH_ADAPTER_TEST_ARGS="+strings.Join([]string{"-receipt", path, "-archive", archive, "-canaries", cfg, "-gatus-url", server.URL, "-token", "synthetic-test-token"}, "\n"))
			before := posts.Load()
			reject.Store(name == "delivery_failure")
			output, err := cmd.CombinedOutput()
			valid := name == "valid" || name == "provider_timeout"
			if valid {
				if err != nil || posts.Load() != before+1 {
					t.Fatalf("valid receipt failed: %s", output)
				}
				ack, err := os.ReadFile(archive + ".deliveries.jsonl")
				if err != nil || !strings.Contains(string(ack), "not_checked") {
					t.Fatal("delivery acknowledgement missing")
				}
			} else if name == "delivery_failure" {
				if err == nil || posts.Load() != before+1 {
					t.Fatal("Gatus failure was not reported")
				}
				if _, err := os.Stat(archive); err != nil {
					t.Fatal("archive fixture not stored")
				}
				if _, err := os.Stat(archive + ".deliveries.jsonl"); !os.IsNotExist(err) {
					t.Fatal("archive reported as delivery acknowledgement")
				}
			} else {
				if err == nil || posts.Load() != before {
					t.Fatal("rejection reached Gatus")
				}
				if _, err := os.Stat(archive); !os.IsNotExist(err) {
					t.Fatal("rejection reached archive")
				}
				if strings.Contains(string(output), "synthetic-test-token") || strings.Contains(string(output), entry.Endpoint.Host) {
					t.Fatal("unsafe rejection output")
				}
			}
		})
	}
}

func TestMigratedDeliveryAnchorNeedsAdmittedReceiptAndGatusAcceptance(t *testing.T) {
	canaryPath, err := filepath.Abs("../../config/canaries.json")
	if err != nil {
		t.Fatal(err)
	}
	config, err := health.LoadCanaryConfig(canaryPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ suffix, key string }{{"04", "public-data_private-resource-services"}, {"07", "public-data_weather-nearby-realtime"}} {
		t.Run(tc.suffix, func(t *testing.T) {
			var accepted atomic.Bool
			var posts atomic.Int32
			gatus := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				posts.Add(1)
				if req.Method != http.MethodPost || req.URL.Path != "/api/v1/endpoints/"+tc.key+"/external" {
					t.Error("unexpected synthetic delivery target")
				}
				if accepted.Load() {
					w.WriteHeader(http.StatusAccepted)
				} else {
					w.WriteHeader(http.StatusServiceUnavailable)
				}
			}))
			defer gatus.Close()
			base, err := health.ReadReceipt("../../testdata/receipts/cli-catalog/v0.1.40-registry-45b9d38a-op" + tc.suffix + ".json")
			if err != nil {
				t.Fatal(err)
			}
			dir := t.TempDir()
			path, archive := filepath.Join(dir, "receipt.json"), filepath.Join(dir, "archive.jsonl")
			journal := health.NewDeliveryAnchorJournal(health.DeliveryJournalPath(archive, ""), config)
			for _, name := range []string{"wrong revision", "gatus rejected", "durable acknowledgement"} {
				r := base
				r.ObservedAt = time.Now().UTC()
				if name == "wrong revision" {
					r.Registry.DatasetRevision = strings.Repeat("a", 40)
				}
				want := name == "durable acknowledgement"
				accepted.Store(want)
				raw, err := json.Marshal(r)
				if err != nil || os.WriteFile(path, raw, 0600) != nil {
					t.Fatal("write receipt fixture")
				}
				cmd := exec.Command(os.Args[0], "-test.run=^TestAdapterChild$")
				cmd.Env = append(os.Environ(), "HEALTH_ADAPTER_TEST_CHILD=1", "HEALTH_ADAPTER_TEST_ARGS="+strings.Join([]string{"-receipt", path, "-archive", archive, "-canaries", canaryPath, "-gatus-url", gatus.URL, "-token", "synthetic-test-token"}, "\n"))
				before := posts.Load()
				if _, err := cmd.CombinedOutput(); (err == nil) != want {
					t.Fatalf("%s: adapter result unexpected: %v", name, err)
				}
				if (posts.Load() != before) != (name != "wrong revision") {
					t.Fatalf("%s: unexpected push count", name)
				}
				doc, err := journal.Snapshot(context.Background(), time.Now().UTC())
				if err != nil || (len(doc.Anchors) == 1) != want {
					t.Fatalf("%s: anchor state unexpected: %+v %v", name, doc, err)
				}
				if want && (doc.Anchors[0].EndpointKey != tc.key || !doc.Anchors[0].ObservedAt.Equal(r.ObservedAt)) {
					t.Fatalf("%s: incorrect cutoff: %+v", name, doc)
				}
			}
		})
	}
}
