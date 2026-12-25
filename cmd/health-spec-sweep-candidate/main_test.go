package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/StatPan/datapan-health/internal/health"
)

type fixture struct {
	work      string
	inventory string
	raw       string
	pin       string
	source    string
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func writeJSON(t *testing.T, path string, value any) {
	t.Helper()
	data, err := json.Marshal(value)
	must(t, err)
	must(t, os.WriteFile(path, data, 0o600))
}

func writeEntries(t *testing.T, path string, entries []health.DatasetSweepResult) {
	t.Helper()
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	must(t, err)
	encoder := json.NewEncoder(file)
	for _, entry := range entries {
		must(t, encoder.Encode(entry))
	}
	must(t, file.Close())
}

func newFixture(t *testing.T) *fixture {
	return newFixtureAt(t, time.Now().UTC())
}

func newFixtureAt(t *testing.T, now time.Time) *fixture {
	t.Helper()
	root, err := os.MkdirTemp("", "spec-sweep-candidate-")
	must(t, err)
	f := &fixture{
		work:      filepath.Join(root, "work"),
		inventory: filepath.Join(root, "inventory.json"),
		raw:       filepath.Join(root, "registry.json"),
		pin:       strings.Repeat("c", 40),
		source:    "data/health-coverage-inventory.json",
	}
	must(t, os.Mkdir(f.work, 0o700))
	must(t, os.WriteFile(f.raw, []byte("{\"fixture\":\"raw\"}\n"), 0o600))
	rawSHA, err := digestFile(f.raw)
	must(t, err)
	inventory := health.SpecSweepInventory{
		SchemaVersion:        "datapan.health-coverage-inventory.v1",
		GeneratedAt:          now.Add(-time.Minute).Format(time.RFC3339),
		SourceRegistrySHA256: rawSHA,
	}
	live := map[string]health.DatasetLiveObservation{}
	for i := 0; i < 2; i++ {
		id := fmt.Sprintf("data_go_kr:%d", i+1)
		inventory.Entries = append(inventory.Entries, health.DatasetSpecInput{
			ID:              id,
			Source:          "data_go_kr",
			UpdateCadence:   "hourly",
			Status:          "active",
			OperationsCount: 1,
			LastUpdatedAt:   now.Add(-time.Minute).Format(time.RFC3339),
		})
		live[id] = health.DatasetLiveObservation{
			Present: true,
			Status:  health.LivenessStatusOperational,
		}
	}
	writeJSON(t, f.inventory, inventory)
	invSHA, err := digestFile(f.inventory)
	must(t, err)
	inventory.Provenance = health.SpecSweepProvenance{
		InventoryCommitSHA:   f.pin,
		InventoryGeneratedAt: inventory.GeneratedAt,
		InventoryFilePath:    f.source,
		InventoryFileSHA256:  invSHA,
	}
	consistent, stamp := true, now.Format(time.RFC3339)
	report := health.RunSpecSweepWithInputs(
		inventory, nil, live,
		health.SpecSweepCanarySummary{Total: 10, Operational: 10},
		nil, 5, nil, health.RetryPolicy{}, nil, now,
		time.Millisecond, 1, health.SpecAutomationScheduled,
		health.SpecSweepInputs{
			LivenessRequested:             true,
			LivenessComplete:              true,
			LivenessPages:                 1,
			LivenessGeneratedAtFirst:      stamp,
			LivenessGeneratedAtLast:       stamp,
			LivenessGeneratedAtConsistent: &consistent,
			DependenciesRequested:         true,
			DependenciesComplete:          true,
		},
	)
	writeJSON(t, filepath.Join(f.work, "summary.json"), report.Summary)
	gate := health.EvaluateSpecSweepGate(report.Summary, health.DefaultSpecSweepGatePolicy())
	writeJSON(t, filepath.Join(f.work, "gate.json"), gate)
	writeEntries(t, filepath.Join(f.work, "entries.ndjson"), report.Entries)
	must(t, os.WriteFile(
		filepath.Join(f.work, "summary.json.failed"),
		[]byte("original diagnostic\n"),
		0o600,
	))
	return f
}

func TestPackageCandidate(t *testing.T) {
	t.Run("positive", func(t *testing.T) {
		f := newFixture(t)
		candidate := filepath.Join(f.work, "dashboard-candidate")
		must(t, packageCandidate(f.work, candidate, f.inventory, f.raw, f.pin, f.source))
		files, err := os.ReadDir(candidate)
		must(t, err)
		if len(files) != 2 ||
			files[0].Name() != "candidate.json" ||
			files[1].Name() != "summary.json" {
			t.Fatalf("unexpected candidate files: %v", files)
		}
		source, err := os.ReadFile(filepath.Join(f.work, "summary.json"))
		must(t, err)
		copied, err := os.ReadFile(filepath.Join(candidate, "summary.json"))
		must(t, err)
		evidence, err := os.ReadFile(filepath.Join(candidate, "candidate.json"))
		must(t, err)
		var got map[string]any
		must(t, json.Unmarshal(evidence, &got))
		summarySHA, err := digestFile(filepath.Join(candidate, "summary.json"))
		must(t, err)
		gateSHA, err := digestFile(filepath.Join(f.work, "gate.json"))
		must(t, err)
		if string(source) != string(copied) ||
			got["delivery_state"] != "not_delivered" ||
			got["runtime_claim"] != false ||
			got["gate_passed"] != true ||
			got["has_dashboard_aggregate"] != true ||
			got["entry_count"] != float64(2) ||
			got["summary_sha256"] != summarySHA ||
			got["gate_sha256"] != gateSHA ||
			got["inventory_commit_sha"] != f.pin ||
			got["inventory_file_path"] != f.source {
			t.Fatalf("bad candidate evidence: %+v", got)
		}
	})

	t.Run("controls", func(t *testing.T) {
		cases := []struct{ name, want, mutate string }{
			{"failed gate", "canonical gate", "gate-fail"},
			{"truncated gate", "canonical gate", "truncated-gate"},
			{"missing zero policy", "canonical gate", "missing-zero"},
			{"extra document", "canonical gate", "extra-document"},
			{"generation mismatch", "canonical gate", "generation-mismatch"},
			{"expired", "stale", "expired"},
			{"missing summary", "canonical summary", "rename-summary"},
			{"missing entries", "private entries", "rename-entries"},
			{"empty rows", "missing dataset_id", "empty-rows"},
			{"mismatched count", "entries count", "count"},
			{"mismatched registry digest", "pin/digest", "append-raw"},
			{"mismatched pin", "pin/digest", "pin"},
			{"empty pin", "pin must be non-empty", "empty-pin"},
			{"empty aggregate", "summary schema", "empty-aggregate"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				now := time.Now().UTC()
				if tc.mutate == "expired" {
					now = now.Add(-25 * time.Hour)
				}
				f := newFixtureAt(t, now)
				candidate := filepath.Join(f.work, "dashboard-candidate")
				switch tc.mutate {
				case "gate-fail":
					must(t, os.WriteFile(
						filepath.Join(f.work, "gate.json"),
						[]byte(`{"passed":false}`),
						0o600,
					))
				case "truncated-gate":
					must(t, os.WriteFile(
						filepath.Join(f.work, "gate.json"),
						[]byte(`{"passed":true}`),
						0o600,
					))
				case "missing-zero", "extra-document":
					path := filepath.Join(f.work, "gate.json")
					data, err := os.ReadFile(path)
					must(t, err)
					if tc.mutate == "missing-zero" {
						var gate map[string]any
						must(t, json.Unmarshal(data, &gate))
						delete(gate["policy"].(map[string]any), "max_url_defects")
						writeJSON(t, path, gate)
					} else {
						must(t, os.WriteFile(path, append(data, []byte(`{"passed":false}`)...), 0o600))
					}
				case "generation-mismatch":
					path := filepath.Join(f.work, "gate.json")
					data, err := os.ReadFile(path)
					must(t, err)
					var gate health.SpecSweepGateResult
					must(t, json.Unmarshal(data, &gate))
					gate.GeneratedAt = "2000-01-01T00:00:00Z"
					writeJSON(t, path, gate)
				case "rename-summary":
					must(t, os.Rename(
						filepath.Join(f.work, "summary.json"),
						filepath.Join(f.work, "summary.json.moved"),
					))
					original, err := os.ReadFile(filepath.Join(f.work, "summary.json.failed"))
					must(t, err)
					if string(original) != "original diagnostic\n" {
						t.Fatal("original diagnostic was overwritten")
					}
				case "rename-entries":
					must(t, os.Rename(
						filepath.Join(f.work, "entries.ndjson"),
						filepath.Join(f.work, "entries.ndjson.moved"),
					))
				case "empty-rows":
					must(t, os.WriteFile(
						filepath.Join(f.work, "entries.ndjson"),
						[]byte("{}\n{}\n"),
						0o600,
					))
				case "count":
					path := filepath.Join(f.work, "entries.ndjson")
					data, err := os.ReadFile(path)
					must(t, err)
					extra := []byte("{\"dataset_id\":\"data_go_kr:extra\"}\n")
					must(t, os.WriteFile(path, append(data, extra...), 0o600))
				case "append-raw":
					data, err := os.ReadFile(f.raw)
					must(t, err)
					must(t, os.WriteFile(f.raw, append(data, ' '), 0o600))
				case "pin":
					f.pin = strings.Repeat("d", 40)
				case "empty-pin":
					f.pin = ""
				case "empty-aggregate":
					path := filepath.Join(f.work, "summary.json")
					data, err := os.ReadFile(path)
					must(t, err)
					var doc map[string]any
					must(t, json.Unmarshal(data, &doc))
					doc["dashboard_aggregate"] = map[string]any{}
					writeJSON(t, path, doc)
				}
				err := packageCandidate(f.work, candidate, f.inventory, f.raw, f.pin, f.source)
				if err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("err=%v want=%q", err, tc.want)
				}
				if _, statErr := os.Lstat(candidate); !os.IsNotExist(statErr) {
					t.Fatalf("candidate created on rejection: %v", statErr)
				}
			})
		}
	})

	t.Run("fresh output collision", func(t *testing.T) {
		f := newFixture(t)
		candidate := filepath.Join(f.work, "dashboard-candidate")
		must(t, os.Mkdir(candidate, 0o700))
		err := packageCandidate(f.work, candidate, f.inventory, f.raw, f.pin, f.source)
		if err == nil || !strings.Contains(err.Error(), "fresh") {
			t.Fatalf("err=%v want fresh-output rejection", err)
		}
	})
}

func TestPackageCandidateRejectsUnreconciledEvidence(t *testing.T) {
	cases := []struct {
		name   string
		want   string
		mutate func(t *testing.T, f *fixture)
	}{
		{"foreign_inventory_identity", "pinned inventory", func(t *testing.T, f *fixture) {
			path := filepath.Join(f.work, "entries.ndjson")
			data, err := os.ReadFile(path)
			must(t, err)
			must(t, os.WriteFile(path, []byte(strings.Replace(string(data), `"data_go_kr:1"`, `"data_go_kr:foreign"`, 1)), 0o600))
		}},
		{"missing_entries_digest", "entries_sha256", func(t *testing.T, f *fixture) {
			summaryPath := filepath.Join(f.work, "summary.json")
			raw, err := os.ReadFile(summaryPath)
			must(t, err)
			var doc health.SpecSweepDocument
			must(t, json.Unmarshal(raw, &doc))
			doc.EntriesSHA256 = ""
			writeJSON(t, summaryPath, doc)
		}},
		{"different_generation_same_counts", "entries digest", func(t *testing.T, f *fixture) {
			older := newFixtureAt(t, time.Now().UTC().Add(-time.Hour))
			previous, err := os.ReadFile(filepath.Join(older.work, "entries.ndjson"))
			must(t, err)
			must(t, os.WriteFile(filepath.Join(f.work, "entries.ndjson"), previous, 0o600))
		}},
		{"probe_claim_without_entry", "reprobe_summary", func(t *testing.T, f *fixture) {
			summaryPath := filepath.Join(f.work, "summary.json")
			raw, err := os.ReadFile(summaryPath)
			must(t, err)
			var doc health.SpecSweepDocument
			must(t, json.Unmarshal(raw, &doc))
			doc.ReprobeSummary.Attempted = 1
			doc.ReprobeSummary.KeyRequired = 1
			doc.Metrics.LiveReprobeScopeCount = 1
			doc.Metrics.LiveReprobeScopePct = 50
			doc.DirectRecheck.Performed = true
			doc.DirectRecheck.Status = health.DirectRecheckPerformed
			doc.DirectRecheck.NoDirectRecheckReason = ""
			doc.DirectRecheck.MissingAuthorizationCount = 1
			if doc.DashboardAggregate == nil {
				t.Fatal("control: fixture missing dashboard aggregate")
			}
			doc.DashboardAggregate.Probes.Attempts = 1
			gate := health.EvaluateSpecSweepGate(doc, health.DefaultSpecSweepGatePolicy())
			if !gate.Passed {
				t.Fatalf("control: mutated summary gate failed: %+v", gate.FailedChecks)
			}
			writeJSON(t, summaryPath, doc)
			writeJSON(t, filepath.Join(f.work, "gate.json"), gate)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			tc.mutate(t, f)
			candidate := filepath.Join(f.work, "dashboard-candidate")
			err := packageCandidate(f.work, candidate, f.inventory, f.raw, f.pin, f.source)
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err=%v want=%q", err, tc.want)
			}
			if _, statErr := os.Lstat(candidate); !os.IsNotExist(statErr) {
				t.Fatalf("candidate created on rejection: %v", statErr)
			}
		})
	}
}
