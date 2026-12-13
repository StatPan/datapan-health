package health

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLiveCanaryAdmissionRejectsMismatchedEvidence(t *testing.T) {
	config := schedulerConfig(t, 1)
	entry, _ := config.Entry(config.Canaries[0])
	now := time.Now().UTC()
	base := fixtureForEntry(mustRead(t, "../../testdata/receipts/v1/healthy.json"), entry)
	cases := map[string]func(*Receipt){
		"registry_revision": func(r *Receipt) { r.Registry.DatasetRevision = strings.Repeat("a", 40) },
		"registry_source":   func(r *Receipt) { r.Registry.RegistrySHA256 = strings.Repeat("b", 64) },
		"registry_manifest": func(r *Receipt) { r.Registry.ManifestSHA256 = strings.Repeat("c", 64) },
		"registry_dataset":  func(r *Receipt) { r.Registry.DatasetID = "other" },
		"policy_absent":     func(r *Receipt) { r.Policy = nil },
		"policy_key":        func(r *Receipt) { r.Policy.Key = "dpr-op-00000002" },
		"policy_version":    func(r *Receipt) { r.Policy.Version++ },
		"policy_authority":  func(r *Receipt) { r.Policy.Authority = "other" },
		"policy_level":      func(r *Receipt) { r.Policy.MaxLevel = "L5" },
		"provider":          func(r *Receipt) { r.Operation.Provider = "other" },
		"host":              func(r *Receipt) { r.Operation.EndpointHost = "other.example" },
		"path":              func(r *Receipt) { r.Operation.EndpointPath = "/other" },
		"budget":            func(r *Receipt) { r.Execution.RequestBudget = 2 },
		"timeout":           func(r *Receipt) { r.Execution.TimeoutMS = int64(entry.Execution.TimeoutCeilingMS + 1) },
		"parameters":        func(r *Receipt) { r.Execution.SafeParameterNames = []string{"other"} },
		"stale":             func(r *Receipt) { r.ObservedAt = now.Add(-72 * time.Hour) },
		"future":            func(r *Receipt) { r.ObservedAt = now.Add(72 * time.Hour) },
		"prior_invocation":  func(r *Receipt) { r.ObservedAt = now.Add(-15 * time.Second) },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			var r Receipt
			if json.Unmarshal(base, &r) != nil {
				t.Fatal("fixture decode")
			}
			r.ObservedAt = now
			mutate(&r)
			if _, err := config.AdmitReceipt(r, now, now); err == nil {
				t.Fatal("mismatch admitted")
			}
		})
	}
	for _, outcome := range []string{"healthy", "unhealthy"} {
		var r Receipt
		_ = json.Unmarshal(base, &r)
		r.ObservedAt = now.Add(-receiptClockSkew)
		r.Assessment.Outcome = outcome
		if _, err := config.AdmitReceipt(r, now, now); err != nil {
			t.Fatal(err)
		}
	}
}

func TestLiveAdmissionPreservesActualCLIDatasetIdentities(t *testing.T) {
	config := schedulerConfig(t, 1)
	var receipt Receipt
	if err := json.Unmarshal(mustRead(t, "../../testdata/receipts/cli-catalog/v0.1.40-registry-45b9d38a-op01.json"), &receipt); err != nil {
		t.Fatal(err)
	}
	// This unmodified producer receipt uses the distribution identity for
	// registry.dataset_id and the API identity for operation.dataset_id.
	if receipt.Registry.DatasetID != "StatPan/datapan-registry" || receipt.Operation.DatasetID == receipt.Registry.DatasetID {
		t.Fatal("producer fixture no longer distinguishes dataset identities")
	}
	if _, err := config.AdmitReceipt(receipt, receipt.ObservedAt, receipt.ObservedAt); err != nil {
		t.Fatal("actual CLI receipt rejected", err)
	}
	for _, wrong := range []string{receipt.Operation.DatasetID, "other/datapan-registry"} {
		invalid := receipt
		invalid.Registry.DatasetID = wrong
		if _, err := config.AdmitReceipt(invalid, receipt.ObservedAt, receipt.ObservedAt); err != AdmissionError("registry_identity") {
			t.Fatal("incorrect Registry distribution identity admitted", err)
		}
	}
	invalid := receipt
	invalid.Operation.DatasetID = receipt.Registry.DatasetID
	if _, err := config.AdmitReceipt(invalid, receipt.ObservedAt, receipt.ObservedAt); err == nil {
		t.Fatal("Registry identity admitted as a provider operation")
	}
}

func TestSISULGatewayAdmissionPreservesVersionedSelection(t *testing.T) {
	config := schedulerConfig(t, 10)
	var receipt Receipt
	if err := json.Unmarshal(mustRead(t, "../../testdata/receipts/cli-catalog/v0.1.40-registry-45b9d38a-op09.json"), &receipt); err != nil {
		t.Fatal(err)
	}
	canary, err := config.CanaryFor(receipt)
	if err != nil || canary.OperationID != "dpr-op-00000009" || receipt.Policy == nil || receipt.Policy.Version != 2 || receipt.Operation.DatasetID != "15158559" {
		t.Fatal("producer fixture does not identify the reviewed SISUL gateway selection")
	}
	if _, err := config.AdmitReceipt(receipt, receipt.ObservedAt, receipt.ObservedAt); err != nil {
		t.Fatal("actual gateway producer receipt rejected", err)
	}
	for _, priorIdentity := range []string{"policy_version", "api_dataset", "registry_revision"} {
		t.Run(priorIdentity, func(t *testing.T) {
			invalid := receipt
			policy := *receipt.Policy
			invalid.Policy = &policy
			switch priorIdentity {
			case "policy_version":
				invalid.Policy.Version = 1
			case "api_dataset":
				invalid.Operation.DatasetID = "15109030"
			case "registry_revision":
				invalid.Registry.DatasetRevision = "247975f0ba5872cb84d22f007fc4b8a934539b7b"
			}
			if _, err := config.AdmitReceipt(invalid, invalid.ObservedAt, invalid.ObservedAt); err == nil {
				t.Fatal("previous selection accepted as a current gateway result")
			}
		})
	}
}

func TestCanaryConfigRejectsMountedReleaseClaimChanges(t *testing.T) {
	original := mustRead(t, "../../config/canaries.json")
	for _, field := range []string{"registry_dataset_revision", "source_registry_sha256", "release_manifest_sha256", "release_tag"} {
		t.Run(field, func(t *testing.T) {
			var config CanaryConfig
			_ = json.Unmarshal(original, &config)
			config.CatalogPath, _ = filepath.Abs("../../config/registry/health-probe-catalog.json")
			switch field {
			case "registry_dataset_revision":
				config.ConsumptionProvenance.RegistryDatasetRevision = strings.Repeat("a", 40)
			case "source_registry_sha256":
				config.ConsumptionProvenance.SourceRegistrySHA256 = strings.Repeat("a", 64)
			case "release_manifest_sha256":
				config.ConsumptionProvenance.ReleaseManifestSHA256 = strings.Repeat("a", 64)
			case "release_tag":
				config.ConsumptionProvenance.ReleaseTag = "v2026.10.04"
			}
			data, _ := json.Marshal(config)
			path := filepath.Join(t.TempDir(), "canaries.json")
			_ = os.WriteFile(path, data, 0600)
			if _, err := LoadCanaryConfig(path); err == nil {
				t.Fatal("unreviewed release promotion admitted")
			}
		})
	}
}

type staleProbeRunner struct{}

func (staleProbeRunner) Run(_ context.Context, _ Canary, entry CatalogEntry, path string) error {
	raw, err := os.ReadFile("../../testdata/receipts/v1/healthy.json")
	if err != nil {
		return err
	}
	var r Receipt
	_ = json.Unmarshal(fixtureForEntry(raw, entry), &r)
	r.ObservedAt = time.Now().Add(-72 * time.Hour)
	return writeReceipt(path, r)
}
func TestSchedulerRejectsBeforeDelivery(t *testing.T) {
	config := schedulerConfig(t, 1)
	d := &fakeDeliverer{}
	s, err := NewScheduler(config, filepath.Join(t.TempDir(), "state.json"), staleProbeRunner{}, d)
	if err != nil {
		t.Fatal(err)
	}
	entry, _ := config.Entry(config.Canaries[0])
	s.run(context.Background(), config.Canaries[0], entry)
	m := s.Metrics()
	if d.count() != 0 || m.AdmissionRejected != 1 || m.LastAdmissionReason != "stale_observation" {
		t.Fatal("rejection did not stop delivery")
	}
}

type wrongCanaryRunner struct{ entry CatalogEntry }

func (r wrongCanaryRunner) Run(_ context.Context, _ Canary, _ CatalogEntry, path string) error {
	raw, err := os.ReadFile("../../testdata/receipts/v1/healthy.json")
	if err != nil {
		return err
	}
	return os.WriteFile(path, fixtureForEntry(raw, r.entry), 0600)
}

func TestSchedulerRejectsAnotherAdmittedCanarysReceipt(t *testing.T) {
	config := schedulerConfig(t, 1)
	expected := config.Canaries[0]
	expectedEntry, _ := config.Entry(expected)
	otherEntry, _ := config.Entry(config.Canaries[1])
	var other Receipt
	if err := json.Unmarshal(fixtureForEntry(mustRead(t, "../../testdata/receipts/v1/healthy.json"), otherEntry), &other); err != nil {
		t.Fatal(err)
	}
	if _, err := config.AdmitReceipt(other, time.Now().UTC(), time.Time{}); err != nil {
		t.Fatal("second canary must be independently admissible", err)
	}
	delivery := &fakeDeliverer{}
	s, err := NewScheduler(config, filepath.Join(t.TempDir(), "state.json"), wrongCanaryRunner{entry: otherEntry}, delivery)
	if err != nil {
		t.Fatal(err)
	}
	s.run(context.Background(), expected, expectedEntry)
	m := s.Metrics()
	if delivery.count() != 0 || m.AdmissionRejected != 1 || m.RunsCompleted != 0 || m.LastAdmissionReason != "scheduled_identity" {
		t.Fatal("another canary's receipt advanced the scheduled invocation")
	}
}

func TestRegistryReviewedV2RoutesKeepGatusIdentity(t *testing.T) {
	config := schedulerConfig(t, 10)
	previous, err := LoadCatalog("../../config/registry/archive-history/health-probe-catalog-1715bb67.json", "0503ddd9c93c31781c7920ccccdaf55aa5f3ed7e8061cb7dd16f0d8eb95611d2")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ operation, fixture, dataset, sequence, path, gatus string }{
		{"dpr-op-00000004", "v0.1.40-registry-45b9d38a-op04.json", "15001839", "71297", "/B554287/resrceInfoInqireService2/getPrvateResrcByProvdServiceInfoInqire2", "public-data_private-resource-services"},
		{"dpr-op-00000007", "v0.1.40-registry-45b9d38a-op07.json", "15158782", "69212", "/B553023/weatherMoniterSvc/getWeatherMoniterDataList", "public-data_weather-nearby-realtime"},
	} {
		t.Run(tc.operation, func(t *testing.T) {
			r, err := DecodeReceipt(bytes.NewReader(mustRead(t, "../../testdata/receipts/cli-catalog/"+tc.fixture)))
			if err != nil {
				t.Fatal(err)
			}
			canary, err := config.CanaryFor(r)
			if err != nil || canary.OperationID != tc.operation {
				t.Fatalf("expected reviewed canary, got %q: %v", canary.OperationID, err)
			}
			entry, ok := config.Entry(canary)
			if !ok || entry.Endpoint.Scheme != "https" || entry.Endpoint.Host != "apis.data.go.kr" || entry.Endpoint.Path != tc.path || entry.Aliases.DatasetID != tc.dataset || entry.Aliases.UpstreamOperationSeq != tc.sequence || entry.Policy.Version != 2 {
				t.Fatal("catalog does not identify the native HTTPS v2 route")
			}
			if key, err := config.AdmitScheduledReceipt(r, canary, r.ObservedAt, r.ObservedAt); err != nil || key != tc.gatus {
				t.Fatalf("native HTTPS v2 receipt must use the existing Gatus key: %q, %v", key, err)
			}
			var old CatalogEntry
			for _, candidate := range previous.Entries {
				if candidate.OperationID == tc.operation {
					old = candidate
					break
				}
			}
			if old.Endpoint.Scheme != "http" || old.Policy.Version != 1 {
				t.Fatal("expected archived HTTP v1 identity")
			}
			// Even if the old operation claims the new release, it cannot be current evidence.
			stale := r
			stale.Operation = Operation{OperationKey: old.Aliases.CLIOperationKey, DatasetID: old.Aliases.DatasetID, OperationName: old.Aliases.OperationName, Provider: old.Provider, EndpointHost: old.Endpoint.Host, EndpointPath: old.Endpoint.Path, DependencyClass: old.Endpoint.DependencyClass}
			stale.Policy = &Policy{Key: old.Policy.Key, Version: old.Policy.Version, Authority: old.Policy.Authority, MaxLevel: old.Policy.MaxLevel}
			if _, err := config.AdmitReceipt(stale, r.ObservedAt, r.ObservedAt); err != AdmissionError("operation_identity") {
				t.Fatalf("archived route admitted or rejected for an unrelated reason: %v", err)
			}
			stale.Operation = r.Operation
			if _, err := config.AdmitReceipt(stale, r.ObservedAt, r.ObservedAt); err != AdmissionError("policy_identity") {
				t.Fatalf("old policy must also be rejected independently: %v", err)
			}
		})
	}
}
