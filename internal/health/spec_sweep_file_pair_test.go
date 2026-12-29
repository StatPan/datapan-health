package health

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func buildPairedSweepForTest(t *testing.T, now time.Time, datasetID string, updatedAt time.Time) (SpecSweepDocument, []DatasetSweepResult) {
	t.Helper()
	inv := SpecSweepInventory{
		SchemaVersion:        "datapan.health-coverage-inventory.v1",
		GeneratedAt:          now.Add(-time.Minute).Format(time.RFC3339),
		SourceRegistrySHA256: strings.Repeat("a", 64),
		Provenance: SpecSweepProvenance{
			InventoryCommitSHA:   strings.Repeat("c", 40),
			InventoryGeneratedAt: now.Add(-time.Minute).Format(time.RFC3339),
			InventoryFilePath:    "data/health-coverage-inventory.json",
			InventoryFileSHA256:  strings.Repeat("d", 64),
		},
		Entries: []DatasetSpecInput{{
			ID: datasetID, Source: "data_go_kr", UpdateCadence: "hourly", Status: "active",
			OperationsCount: 1, LastUpdatedAt: updatedAt.UTC().Format(time.RFC3339),
		}},
	}
	liveness := map[string]DatasetLiveObservation{
		datasetID: {Present: true, Status: LivenessStatusOperational},
	}
	report := RunSpecSweep(inv, nil, liveness, SpecSweepCanarySummary{Total: 10, Operational: 10}, nil, 5, nil,
		RetryPolicy{MaxRetries: 0}, nil, now, time.Millisecond, 1, SpecAutomationScheduled)
	report.Summary.InputCompleteness = &SpecSweepInputCompleteness{
		Status: InputStatusComplete, LivenessRequested: true, LivenessComplete: true, LivenessPages: 1,
		LivenessGeneratedAtFirst: now.Format(time.RFC3339), LivenessGeneratedAtLast: now.Format(time.RFC3339),
		LivenessGeneratedAtConsistent: true, DependenciesRequested: true, DependenciesComplete: true,
	}
	return report.Summary, report.Entries
}

func encodeSweepEntriesForTest(t *testing.T, entries []DatasetSweepResult) []byte {
	t.Helper()
	data, err := EncodeSpecSweepEntriesNDJSON(entries)
	if err != nil {
		t.Fatalf("encode entries: %v", err)
	}
	return data
}

func hashBytesForTest(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func writeSweepSummaryForTest(t *testing.T, path string, summary SpecSweepDocument) []byte {
	t.Helper()
	data, err := json.Marshal(summary)
	if err != nil {
		t.Fatalf("marshal summary: %v", err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("write summary: %v", err)
	}
	return data
}

func writeSweepEntriesForTest(t *testing.T, path string, data []byte) {
	t.Helper()
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("write entries: %v", err)
	}
}

func requestPairHandler(handler http.Handler, target string) *httptest.ResponseRecorder {
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, target, nil))
	return rec
}

func newPairHandler(t *testing.T, summaryPath, entriesPath string) *PublicStatusHandler {
	t.Helper()
	handler, _ := NewPublicStatusHandler(staticStatusSource{}, []string{"https://status.statpan.com"})
	handler.WithSpecSweepSource(NewFileSpecSweepSource(summaryPath, entriesPath))
	return handler
}

func assertUnavailableResponse(t *testing.T, rec *httptest.ResponseRecorder, label string) {
	t.Helper()
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("%s: got HTTP %d body=%s, want 503 fail-closed unavailable", label, rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "status_unavailable") {
		t.Fatalf("%s: fail-closed body=%q want status_unavailable", label, rec.Body.String())
	}
}

func TestFileSpecSweepPairNormalGenerationServesSummaryAndLookup(t *testing.T) {
	now := time.Now().UTC()
	dir := t.TempDir()
	summaryPath := filepath.Join(dir, "summary.json")
	entriesPath := filepath.Join(dir, "entries.ndjson")

	summaryA, entriesA := buildPairedSweepForTest(t, now, "data_go_kr:pair-a", now.Add(-time.Hour))
	entriesABytes := encodeSweepEntriesForTest(t, entriesA)
	if summaryA.EntriesSHA256 != hashBytesForTest(entriesABytes) {
		t.Fatalf("producer entries_sha256=%q does not bind encoded entries", summaryA.EntriesSHA256)
	}
	writeSweepSummaryForTest(t, summaryPath, summaryA)
	writeSweepEntriesForTest(t, entriesPath, entriesABytes)
	handler := newPairHandler(t, summaryPath, entriesPath)

	coverage := requestPairHandler(handler, "/datapan/v1/coverage")
	if coverage.Code != http.StatusOK {
		t.Fatalf("coverage status=%d body=%s", coverage.Code, coverage.Body.String())
	}
	var servedSummary SpecSweepDocument
	if err := json.Unmarshal(coverage.Body.Bytes(), &servedSummary); err != nil {
		t.Fatalf("decode coverage: %v", err)
	}
	if servedSummary.GeneratedAt != summaryA.GeneratedAt || servedSummary.TotalDatasets != summaryA.TotalDatasets {
		t.Fatalf("served summary mismatch: got %+v want generated_at=%q total=%d", servedSummary, summaryA.GeneratedAt, summaryA.TotalDatasets)
	}
	lookup := requestPairHandler(handler, "/datapan/v1/coverage/lookup?dataset_ids=data_go_kr:pair-a")
	if lookup.Code != http.StatusOK {
		t.Fatalf("lookup status=%d body=%s", lookup.Code, lookup.Body.String())
	}
	var lookupA CoverageLookupDocument
	if err := json.Unmarshal(lookup.Body.Bytes(), &lookupA); err != nil {
		t.Fatalf("decode lookup: %v", err)
	}
	if len(lookupA.Results) != 1 || lookupA.Results[0].DatasetID != "data_go_kr:pair-a" || !lookupA.Results[0].Confirmed {
		t.Fatalf("normal paired lookup result: %+v", lookupA.Results)
	}

	// Replace the pair with a new generation and verify cached source reloads it.
	nowB := now.Add(time.Second)
	summaryB, entriesB := buildPairedSweepForTest(t, nowB, "data_go_kr:pair-b", nowB.Add(-time.Hour))
	entriesBBytes := encodeSweepEntriesForTest(t, entriesB)
	writeSweepSummaryForTest(t, summaryPath, summaryB)
	writeSweepEntriesForTest(t, entriesPath, entriesBBytes)

	coverageB := requestPairHandler(handler, "/datapan/v1/coverage")
	if coverageB.Code != http.StatusOK {
		t.Fatalf("coverage new pair status=%d body=%s", coverageB.Code, coverageB.Body.String())
	}
	var servedB SpecSweepDocument
	if err := json.Unmarshal(coverageB.Body.Bytes(), &servedB); err != nil {
		t.Fatalf("decode new coverage: %v", err)
	}
	if servedB.GeneratedAt != summaryB.GeneratedAt {
		t.Fatalf("coverage did not serve new generation: got %q want %q", servedB.GeneratedAt, summaryB.GeneratedAt)
	}
	lookupB := requestPairHandler(handler, "/datapan/v1/coverage/lookup?dataset_ids=data_go_kr:pair-b")
	if lookupB.Code != http.StatusOK {
		t.Fatalf("new pair lookup status=%d body=%s", lookupB.Code, lookupB.Body.String())
	}
	var lookupBDoc CoverageLookupDocument
	if err := json.Unmarshal(lookupB.Body.Bytes(), &lookupBDoc); err != nil {
		t.Fatalf("decode new lookup: %v", err)
	}
	if len(lookupBDoc.Results) != 1 || lookupBDoc.Results[0].DatasetID != "data_go_kr:pair-b" || !lookupBDoc.Results[0].Confirmed {
		t.Fatalf("new generation lookup result: %+v", lookupBDoc.Results)
	}
}

func TestFileSpecSweepPairGenerationMismatchFailsClosed(t *testing.T) {
	now := time.Now().UTC()
	summaryA, entriesA := buildPairedSweepForTest(t, now, "data_go_kr:pair-a", now.Add(-time.Hour))
	summaryB, entriesB := buildPairedSweepForTest(t, now.Add(time.Second), "data_go_kr:pair-b", now.Add(time.Second-time.Hour))
	summaryABytes, err := json.Marshal(summaryA)
	if err != nil {
		t.Fatal(err)
	}
	summaryBBytes, err := json.Marshal(summaryB)
	if err != nil {
		t.Fatal(err)
	}
	entriesABytes := encodeSweepEntriesForTest(t, entriesA)
	entriesBBytes := encodeSweepEntriesForTest(t, entriesB)

	dir := t.TempDir()
	summaryPath := filepath.Join(dir, "summary.json")
	entriesPath := filepath.Join(dir, "entries.ndjson")
	if err := os.WriteFile(summaryPath, summaryABytes, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(entriesPath, entriesABytes, 0o600); err != nil {
		t.Fatal(err)
	}
	handler := newPairHandler(t, summaryPath, entriesPath)
	if rec := requestPairHandler(handler, "/datapan/v1/coverage/lookup?dataset_ids=data_go_kr:pair-a"); rec.Code != http.StatusOK {
		t.Fatalf("initial pair lookup status=%d body=%s", rec.Code, rec.Body.String())
	}

	// New summary with previous entries (two-generation swap window).
	if err := os.WriteFile(summaryPath, summaryBBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	assertUnavailableResponse(t, requestPairHandler(handler, "/datapan/v1/coverage"), "swap new summary+old entries coverage")
	assertUnavailableResponse(t, requestPairHandler(handler, "/datapan/v1/coverage/lookup?dataset_ids=data_go_kr:pair-a"), "swap new summary+old entries lookup old id")
	assertUnavailableResponse(t, requestPairHandler(handler, "/datapan/v1/coverage/lookup?dataset_ids=data_go_kr:pair-b"), "swap new summary+old entries lookup new id")
	freshHandler := newPairHandler(t, summaryPath, entriesPath)
	assertUnavailableResponse(t, requestPairHandler(freshHandler, "/datapan/v1/coverage/lookup?dataset_ids=data_go_kr:pair-a"), "fresh source swap mismatch lookup")

	// Previous summary with new entries (opposite swap order).
	if err := os.WriteFile(summaryPath, summaryABytes, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(entriesPath, entriesBBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	assertUnavailableResponse(t, requestPairHandler(handler, "/datapan/v1/coverage"), "old summary+new entries coverage")
	assertUnavailableResponse(t, requestPairHandler(handler, "/datapan/v1/coverage/lookup?dataset_ids=data_go_kr:pair-b"), "old summary+new entries lookup")

	// Complete the swap; the pair becomes serviceable again.
	if err := os.WriteFile(summaryPath, summaryBBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	if rec := requestPairHandler(handler, "/datapan/v1/coverage"); rec.Code != http.StatusOK {
		t.Fatalf("completed swap coverage status=%d body=%s", rec.Code, rec.Body.String())
	}
	rec := requestPairHandler(handler, "/datapan/v1/coverage/lookup?dataset_ids=data_go_kr:pair-b")
	if rec.Code != http.StatusOK {
		t.Fatalf("completed swap lookup status=%d body=%s", rec.Code, rec.Body.String())
	}
	var doc CoverageLookupDocument
	if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
		t.Fatal(err)
	}
	if len(doc.Results) != 1 || doc.Results[0].DatasetID != "data_go_kr:pair-b" || !doc.Results[0].Confirmed {
		t.Fatalf("completed swap lookup result: %+v", doc.Results)
	}
}

func TestFileSpecSweepPairSameMtimeEntriesTamperFailsClosed(t *testing.T) {
	now := time.Now().UTC()
	summary, entries := buildPairedSweepForTest(t, now, "data_go_kr:pair-a", now.Add(-time.Hour))
	entriesOriginal := encodeSweepEntriesForTest(t, entries)

	tamperedEntries := append([]DatasetSweepResult(nil), entries...)
	older := now.Add(-72 * time.Hour).UTC().Format(time.RFC3339)
	tamperedEntries[0].LastUpdatedAt = &older
	tamperedBytes := encodeSweepEntriesForTest(t, tamperedEntries)
	if len(tamperedBytes) != len(entriesOriginal) {
		t.Fatalf("test setup requires same-size same-mtime tamper: original=%d tampered=%d", len(entriesOriginal), len(tamperedBytes))
	}

	dir := t.TempDir()
	summaryPath := filepath.Join(dir, "summary.json")
	entriesPath := filepath.Join(dir, "entries.ndjson")
	summaryBytes := writeSweepSummaryForTest(t, summaryPath, summary)
	writeSweepEntriesForTest(t, entriesPath, entriesOriginal)
	info, err := os.Stat(entriesPath)
	if err != nil {
		t.Fatal(err)
	}
	originalMtime := info.ModTime()

	handler := newPairHandler(t, summaryPath, entriesPath)
	if rec := requestPairHandler(handler, "/datapan/v1/coverage/lookup?dataset_ids=data_go_kr:pair-a"); rec.Code != http.StatusOK {
		t.Fatalf("initial lookup status=%d body=%s", rec.Code, rec.Body.String())
	}

	// Change bytes only; size and mtime stay identical.
	writeSweepEntriesForTest(t, entriesPath, tamperedBytes)
	if err := os.Chtimes(entriesPath, originalMtime, originalMtime); err != nil {
		t.Fatal(err)
	}
	infoAfter, err := os.Stat(entriesPath)
	if err != nil {
		t.Fatal(err)
	}
	if infoAfter.Size() != info.Size() || !infoAfter.ModTime().Equal(info.ModTime()) {
		t.Fatalf("test setup failed to preserve size/mtime: before size=%d mtime=%v after size=%d mtime=%v", info.Size(), info.ModTime(), infoAfter.Size(), infoAfter.ModTime())
	}
	_ = summaryBytes

	assertUnavailableResponse(t, requestPairHandler(handler, "/datapan/v1/coverage"), "same-mtime entries tamper cached coverage")
	assertUnavailableResponse(t, requestPairHandler(handler, "/datapan/v1/coverage/lookup?dataset_ids=data_go_kr:pair-a"), "same-mtime entries tamper cached lookup")
	freshHandler := newPairHandler(t, summaryPath, entriesPath)
	assertUnavailableResponse(t, requestPairHandler(freshHandler, "/datapan/v1/coverage/lookup?dataset_ids=data_go_kr:pair-a"), "same-mtime entries tamper fresh lookup")
}

func TestFileSpecSweepPairSameMtimeSummaryTamperFailsClosed(t *testing.T) {
	now := time.Now().UTC()
	summaryA, entriesA := buildPairedSweepForTest(t, now, "data_go_kr:pair-a", now.Add(-time.Hour))
	summaryB, _ := buildPairedSweepForTest(t, now, "data_go_kr:pair-b", now.Add(-time.Hour))
	entriesABytes := encodeSweepEntriesForTest(t, entriesA)

	dir := t.TempDir()
	summaryPath := filepath.Join(dir, "summary.json")
	entriesPath := filepath.Join(dir, "entries.ndjson")
	writeSweepSummaryForTest(t, summaryPath, summaryA)
	writeSweepEntriesForTest(t, entriesPath, entriesABytes)
	info, err := os.Stat(summaryPath)
	if err != nil {
		t.Fatal(err)
	}
	handler := newPairHandler(t, summaryPath, entriesPath)
	if rec := requestPairHandler(handler, "/datapan/v1/coverage"); rec.Code != http.StatusOK {
		t.Fatalf("initial coverage status=%d body=%s", rec.Code, rec.Body.String())
	}

	summaryBBytes, err := json.Marshal(summaryB)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(summaryPath, summaryBBytes, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(summaryPath, info.ModTime(), info.ModTime()); err != nil {
		t.Fatal(err)
	}
	assertUnavailableResponse(t, requestPairHandler(handler, "/datapan/v1/coverage"), "same-mtime summary tamper cached coverage")
	assertUnavailableResponse(t, requestPairHandler(handler, "/datapan/v1/coverage/lookup?dataset_ids=data_go_kr:pair-a"), "same-mtime summary tamper cached lookup")
}

func TestFileSpecSweepPairCorruptOrPartialEntriesFailClosed(t *testing.T) {
	now := time.Now().UTC()
	baseSummary, baseEntries := buildPairedSweepForTest(t, now, "data_go_kr:pair-a", now.Add(-time.Hour))
	validEntriesBytes := encodeSweepEntriesForTest(t, baseEntries)
	validFirstLine := strings.TrimSuffix(string(validEntriesBytes), "\n")

	cases := []struct {
		name        string
		entries     []byte
		removeFile  bool
		matchHash   bool
		entriesOnly bool
	}{
		{
			name:      "malformed_json_row_with_matching_summary_hash",
			entries:   []byte(validFirstLine + "\n" + `{"dataset_id":"data_go_kr:pair-corrupt","verdict":123}` + "\n"),
			matchHash: true,
		},
		{
			name:      "truncated_final_line_with_matching_summary_hash",
			entries:   []byte(validFirstLine + "\n" + `{"dataset_id":"data_go_kr:pair-partial"`),
			matchHash: true,
		},
		{
			name:      "blank_line_with_matching_summary_hash",
			entries:   []byte(validFirstLine + "\n\n"),
			matchHash: true,
		},
		{
			name:      "empty_dataset_id_with_matching_summary_hash",
			entries:   []byte(validFirstLine + "\n" + `{"dataset_id":"   "}` + "\n"),
			matchHash: true,
		},
		{
			name:      "duplicate_dataset_id_with_matching_summary_hash",
			entries:   []byte(validFirstLine + "\n" + validFirstLine + "\n"),
			matchHash: true,
		},
		{
			name:      "oversized_line_with_matching_summary_hash",
			entries:   []byte(validFirstLine + "\n" + `{"dataset_id":"` + strings.Repeat("x", 512*1024) + `"}` + "\n"),
			matchHash: true,
		},
		{
			name:      "hash_mismatch",
			entries:   []byte(validFirstLine + "\n" + `{"dataset_id":"data_go_kr:pair-extra"}` + "\n"),
			matchHash: false,
		},
		{
			name:       "missing_entries_file",
			removeFile: true,
			matchHash:  false,
		},
		{
			name:        "malformed_entries_only",
			entries:     []byte(validFirstLine + "\n" + `{"dataset_id":"data_go_kr:pair-corrupt","verdict":123}` + "\n"),
			entriesOnly: true,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			summaryPath := filepath.Join(dir, "summary.json")
			entriesPath := filepath.Join(dir, "entries.ndjson")
			summary := baseSummary
			if tc.matchHash {
				summary.EntriesSHA256 = hashBytesForTest(tc.entries)
			}
			writeSweepSummaryForTest(t, summaryPath, summary)
			if !tc.removeFile {
				writeSweepEntriesForTest(t, entriesPath, tc.entries)
			}
			if tc.entriesOnly {
				handler := newPairHandler(t, "", entriesPath)
				assertUnavailableResponse(t, requestPairHandler(handler, "/datapan/v1/coverage/lookup?dataset_ids=data_go_kr:pair-a,data_go_kr:pair-corrupt"), "entries-only corrupt lookup")
				return
			}
			handler := newPairHandler(t, summaryPath, entriesPath)
			assertUnavailableResponse(t, requestPairHandler(handler, "/datapan/v1/coverage"), tc.name+" coverage")
			assertUnavailableResponse(t, requestPairHandler(handler, "/datapan/v1/coverage/lookup?dataset_ids=data_go_kr:pair-a,data_go_kr:pair-corrupt"), tc.name+" lookup")
		})
	}
}
