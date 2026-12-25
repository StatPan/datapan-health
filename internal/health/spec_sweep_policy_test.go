package health

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/StatPan/datapan-health/schemas"
)

func policyTestEntry(id, cadence string, ops int, updated time.Time) DatasetSpecInput {
	return DatasetSpecInput{
		ID: id, Source: "data_go_kr", Organization: "테스트기관",
		UpdateCadence: cadence, Status: "active", OperationsCount: ops,
		LastUpdatedAt: updated.UTC().Format(time.RFC3339),
	}
}

func policyTestReport(t *testing.T, now time.Time, entries []DatasetSpecInput, liveness map[string]DatasetLiveObservation) SpecSweepReport {
	t.Helper()
	return RunSpecSweepWithInputs(
		dashboardInventory(now, entries), nil, liveness,
		SpecSweepCanarySummary{Total: 10, Operational: 10}, nil, 5, nil,
		RetryPolicy{MaxRetries: 0}, nil, now, time.Millisecond, 1, SpecAutomationScheduled,
		dashboardCompleteInputs(now),
	)
}

func policyTestOperationalLiveness(entries []DatasetSpecInput) map[string]DatasetLiveObservation {
	liveness := make(map[string]DatasetLiveObservation, len(entries))
	for _, entry := range entries {
		liveness[entry.ID] = DatasetLiveObservation{Present: true, Status: LivenessStatusOperational}
	}
	return liveness
}

// Regression 1: no_spec is a separate unregistered_not_target status, not a
// verdict, not missing_value, and not part of the gate-judged population.
func TestPolicyRegressionNoSpecSeparatedFromVerdictsAndGate(t *testing.T) {
	now := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)
	entries := make([]DatasetSpecInput, 0, 100)
	for i := 0; i < 96; i++ {
		entries = append(entries, policyTestEntry(fmt.Sprintf("data_go_kr:%d", i+1), "hourly", 1, now.Add(-10*time.Minute)))
	}
	for i := 0; i < 4; i++ {
		entries = append(entries, policyTestEntry(fmt.Sprintf("data_go_kr:nospec-%d", i+1), "hourly", 0, now.Add(-10*time.Minute)))
	}
	report := policyTestReport(t, now, entries, policyTestOperationalLiveness(entries))
	s := report.Summary
	if s.VerdictCounts.Healthy != 96 || s.VerdictCounts.UnregisteredNotTarget != 4 ||
		s.VerdictCounts.MissingValue != 0 || s.VerdictCounts.ProvisionalHealthy != 0 || s.VerdictCounts.ProvisionalStalled != 0 {
		t.Fatalf("no_spec leaked into verdict counts: %+v", s.VerdictCounts)
	}
	if s.UnregisteredNotTarget != 4 || s.MissingValueCauses.NoOperationSpec != 4 || s.GateJudgedPopulation != 96 ||
		s.GateConfirmedRatio != 100 || s.FullCatalogConfirmedRatio != 96 {
		t.Fatalf("no_spec population separation wrong: %+v", s)
	}
	for _, entry := range report.Entries {
		if strings.Contains(entry.DatasetID, "nospec") {
			if entry.Verdict != SpecVerdictUnregisteredNotTarget || entry.Confirmed || entry.Provisional ||
				entry.EvidenceState != SpecVerdictUnregisteredNotTarget || entry.LabelKO != "미등록/비대상" {
				t.Fatalf("no_spec entry status wrong: %+v", entry)
			}
		}
	}
	gate := EvaluateSpecSweepGate(s, DefaultSpecSweepGatePolicy())
	if !gate.Passed || gate.GateJudgedPopulation != 96 || gate.UnregisteredNotTarget != 4 {
		t.Fatalf("no_spec must not block the judgeable-population gate: %+v", gate)
	}
	raw, err := json.Marshal(s)
	if err != nil || schemas.ValidateHealthSpecSweepV1(raw) != nil {
		t.Fatalf("policy summary schema invalid: %v %s", err, raw)
	}
}

// Regression 2: inferred/fallback provisional estimates are never added to
// confirmed counts or the gate-judged denominator; full-catalog ratio is shown
// separately.
func TestPolicyRegressionProvisionalEstimateExcludedFromGate(t *testing.T) {
	now := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)
	entries := make([]DatasetSpecInput, 0, 100)
	for i := 0; i < 95; i++ {
		entries = append(entries, policyTestEntry(fmt.Sprintf("data_go_kr:%d", i+1), "hourly", 1, now.Add(-10*time.Minute)))
	}
	for i := 0; i < 5; i++ {
		entries = append(entries, policyTestEntry(fmt.Sprintf("data_go_kr:inferred-%d", i+1), "추정:실시간", 1, now.Add(-10*time.Minute)))
	}
	report := policyTestReport(t, now, entries, policyTestOperationalLiveness(entries))
	s := report.Summary
	if s.VerdictCounts.Healthy != 95 || s.VerdictCounts.ProvisionalHealthy != 5 || s.VerdictCounts.ProvisionalStalled != 0 {
		t.Fatalf("provisional estimate mixed into confirmed verdicts: %+v", s.VerdictCounts)
	}
	if s.ProvisionalEstimate != 5 || s.DirectBlocked != 0 || s.GateJudgedPopulation != 95 ||
		s.GateConfirmedRatio != 100 || s.FullCatalogConfirmedRatio != 95 || s.JudgedCount != 95 {
		t.Fatalf("provisional estimate gate separation wrong: %+v", s)
	}
	if s.DashboardAggregate == nil {
		t.Fatal("valid policy report missing dashboard aggregate")
	}
	agg := s.DashboardAggregate
	if agg.Confirmed != (SpecSweepConfirmedAggregate{Numerator: 95, Denominator: 95, RatePct: 100, ProvisionalExcluded: 5}) ||
		agg.RemainingWork != (SpecSweepRemainingWorkAggregate{Total: 5, DirectBlocked: 0, ProvisionalEstimate: 5}) ||
		agg.FullCatalogConfirmedRatio != 95 {
		t.Fatalf("dashboard gate/full ratios not separated: %+v", agg)
	}
	gate := EvaluateSpecSweepGate(s, DefaultSpecSweepGatePolicy())
	if !gate.Passed || gate.GateJudgedPopulation != 95 || gate.ProvisionalEstimate != 5 || gate.FullCatalogConfirmedRatio != 95 {
		t.Fatalf("provisional estimate incorrectly affected gate: %+v", gate)
	}
}

// Regression 3: direct-blocked items stay in the gate denominator and the
// 95% gate compares unrounded confirmed ratios.
func TestPolicyRegressionDirectBlockedInDenominatorAnd95Boundary(t *testing.T) {
	now := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)
	build := func(healthy, blocked int) SpecSweepReport {
		entries := make([]DatasetSpecInput, 0, healthy+blocked)
		liveness := map[string]DatasetLiveObservation{}
		for i := 0; i < healthy; i++ {
			id := fmt.Sprintf("data_go_kr:h-%d", i+1)
			entries = append(entries, policyTestEntry(id, "hourly", 1, now.Add(-10*time.Minute)))
			liveness[id] = DatasetLiveObservation{Present: true, Status: LivenessStatusOperational}
		}
		for i := 0; i < blocked; i++ {
			id := fmt.Sprintf("data_go_kr:b-%d", i+1)
			entries = append(entries, policyTestEntry(id, "hourly", 1, now.Add(-10*time.Minute)))
			liveness[id] = DatasetLiveObservation{Present: true, Status: LivenessStatusDegraded, Host: "blocked.example"}
		}
		return policyTestReport(t, now, entries, liveness)
	}

	pass := build(95, 5)
	if pass.Summary.DirectBlocked != 5 || pass.Summary.GateJudgedPopulation != 100 ||
		pass.Summary.GateConfirmedRatio != 95 {
		t.Fatalf("bounded direct-blocked denominator wrong: %+v", pass.Summary)
	}
	if gate := EvaluateSpecSweepGate(pass.Summary, DefaultSpecSweepGatePolicy()); !gate.Passed {
		t.Fatalf("exact 95%% gate should pass: %+v", gate)
	}
	fail := build(94, 6)
	if fail.Summary.DirectBlocked != 6 || fail.Summary.GateJudgedPopulation != 100 ||
		fail.Summary.GateConfirmedRatio != 94 {
		t.Fatalf("direct-blocked denominator wrong: %+v", fail.Summary)
	}
	gate := EvaluateSpecSweepGate(fail.Summary, DefaultSpecSweepGatePolicy())
	if gate.Passed || !strings.Contains(strings.Join(gate.FailedChecks, ";"), "gate_confirmed_ratio=94/100 (94.0000%) < min=95.00%") {
		t.Fatalf("direct-blocked below-threshold gate must fail: %+v", gate)
	}

	// 1899/1999 rounds to 95.00 in the reported ratio but is below 95 unrounded.
	edge := build(1899, 100)
	if roundPct2(1899, 1999) != 95 {
		t.Fatalf("edge rounding fixture changed: %v", roundPct2(1899, 1999))
	}
	edgeGate := EvaluateSpecSweepGate(edge.Summary, DefaultSpecSweepGatePolicy())
	if edgeGate.Passed || !strings.Contains(strings.Join(edgeGate.FailedChecks, ";"), "gate_confirmed_ratio=1899/1999 (94.9975%) < min=95.00%") {
		t.Fatalf("unrounded 94.9975%% must fail: %+v", edgeGate)
	}
}

// Regression 4: a no_spec entry whose pinned inventory has operations is
// rejected fail-closed by candidate inventory validation.
func TestPolicyRegressionNoSpecWithOperationsFailClosed(t *testing.T) {
	now := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)
	inventory := dashboardInventory(now, []DatasetSpecInput{
		policyTestEntry("data_go_kr:1", "hourly", 1, now.Add(-10*time.Minute)),
	})
	doc := SpecSweepDocument{
		InventoryGeneratedAt: inventory.GeneratedAt,
		SourceRegistrySHA256: inventory.SourceRegistrySHA256,
	}
	entries := []DatasetSweepResult{{
		DatasetID: "data_go_kr:1", Verdict: SpecVerdictUnregisteredNotTarget,
		LabelKO: "미등록/비대상", EvidenceState: SpecVerdictUnregisteredNotTarget,
		PrimaryReason: MissingCauseNoOperationSpec,
	}}
	if err := ValidateSpecSweepInventoryEntries(doc, inventory, entries); err == nil ||
		!strings.Contains(err.Error(), "operations_count=1") {
		t.Fatalf("unregistered entry with operations did not fail closed: %v", err)
	}
	result := EvaluateDatasetSpec(inventory.Entries[0], DatasetSpecEnrichment{}, false, DatasetLiveObservation{}, now)
	if result.Verdict == SpecVerdictUnregisteredNotTarget {
		t.Fatalf("evaluator misclassified an entry with operations as unregistered: %+v", result)
	}
}

// Regression 5: candidate profiles stay excluded and all pre-existing gate
// conditions remain enforced.
func TestPolicyRegressionCandidateExclusionAndExistingGateConditions(t *testing.T) {
	now := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)
	entries := make([]DatasetSpecInput, 0, 100)
	for i := 0; i < 96; i++ {
		entries = append(entries, policyTestEntry(fmt.Sprintf("data_go_kr:%d", i+1), "hourly", 1, now.Add(-10*time.Minute)))
	}
	for i := 0; i < 4; i++ {
		candidate := policyTestEntry(fmt.Sprintf("data_go_kr:candidate-%d", i+1), "hourly", 1, now.Add(-10*time.Minute))
		candidate.Status = "candidate"
		candidate.SweepEligibility = "excluded_candidate"
		entries = append(entries, candidate)
	}
	report := policyTestReport(t, now, entries, policyTestOperationalLiveness(entries))
	s := report.Summary
	if s.TotalDatasets != 96 || s.VerdictCounts.Healthy != 96 || len(report.Entries) != 96 {
		t.Fatalf("candidate profiles were not excluded: total=%d verdicts=%+v entries=%d", s.TotalDatasets, s.VerdictCounts, len(report.Entries))
	}
	for _, entry := range report.Entries {
		if strings.Contains(entry.DatasetID, "candidate") {
			t.Fatalf("candidate profile leaked into entries: %+v", entry)
		}
	}
	if gate := EvaluateSpecSweepGate(s, DefaultSpecSweepGatePolicy()); !gate.Passed {
		t.Fatalf("clean policy fixture failed gate: %+v", gate)
	}

	base := consistentGateDoc()
	if res := EvaluateSpecSweepGate(base, DefaultSpecSweepGatePolicy()); !res.Passed {
		t.Fatalf("baseline gate doc must pass: %+v", res)
	}
	withQueue := func(mutate func(*ExceptionQueueSummary)) SpecSweepDocument {
		doc := consistentGateDoc()
		mutate(&doc.ExceptionQueueSummary)
		return doc
	}
	httpRetry := withQueue(func(q *ExceptionQueueSummary) {
		q.Total = 1
		q.ByType.HTTPRetryExhausted = 1
	})
	if res := EvaluateSpecSweepGate(httpRetry, DefaultSpecSweepGatePolicy()); res.Passed ||
		!strings.Contains(strings.Join(res.FailedChecks, ";"), "http_retry_exhausted=1 > max=0") {
		t.Fatalf("http_retry_exhausted condition regressed: %+v", res)
	}
	canaryEscalated := withQueue(func(q *ExceptionQueueSummary) {
		q.Total = 1
		q.ByType.CanaryEscalated = 1
	})
	canaryEscalated.CanarySummary.Escalated = 1
	if res := EvaluateSpecSweepGate(canaryEscalated, DefaultSpecSweepGatePolicy()); res.Passed ||
		!strings.Contains(strings.Join(res.FailedChecks, ";"), "canary_escalated=1 > max=0") {
		t.Fatalf("canary_escalated condition regressed: %+v", res)
	}
	urlDefect := consistentGateDoc()
	urlDefect.ReprobeSummary.URLDefect = 1
	if res := EvaluateSpecSweepGate(urlDefect, DefaultSpecSweepGatePolicy()); res.Passed ||
		!strings.Contains(strings.Join(res.FailedChecks, ";"), "url_defect_count=1 > max=0") {
		t.Fatalf("url_defect condition regressed: %+v", res)
	}
	probeBlocked := consistentGateDoc()
	probeBlocked.ReprobeSummary.ProbeBlocked = 1
	if res := EvaluateSpecSweepGate(probeBlocked, DefaultSpecSweepGatePolicy()); res.Passed ||
		!strings.Contains(strings.Join(res.FailedChecks, ";"), "probe_blocked=1 > max=0") {
		t.Fatalf("probe_blocked condition regressed: %+v", res)
	}
	connectionPolicy := DefaultSpecSweepGatePolicy()
	connectionPolicy.MaxConnectionFailures = 34
	if res := EvaluateSpecSweepGate(consistentGateDoc(), connectionPolicy); res.Passed ||
		!strings.Contains(strings.Join(res.FailedChecks, ";"), "connection_failure=35 > max=34") {
		t.Fatalf("connection_failure condition regressed: %+v", res)
	}
}

func TestPolicyRegressionLookupUnregisteredAndAbsentSemantics(t *testing.T) {
	now := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)
	entries := []DatasetSpecInput{
		policyTestEntry("data_go_kr:1", "hourly", 1, now.Add(-10*time.Minute)),
		policyTestEntry("data_go_kr:nospec-1", "hourly", 0, now.Add(-10*time.Minute)),
	}
	report := policyTestReport(t, now, entries, policyTestOperationalLiveness(entries))
	summaryPath, entriesPath := writeSpecSweepFixtureFiles(t, t.TempDir(), report.Summary, report.Entries)
	rec := serveCoverageHandler(t, summaryPath, entriesPath,
		"/datapan/v1/coverage/lookup?dataset_ids=data_go_kr:nospec-1,data_go_kr:absent-1")
	if rec.Code != http.StatusOK || schemas.ValidateHealthCoverageLookupV1(rec.Body.Bytes()) != nil {
		t.Fatalf("lookup response invalid: %d %s", rec.Code, rec.Body.String())
	}
	var doc CoverageLookupDocument
	if err := json.Unmarshal(rec.Body.Bytes(), &doc); err != nil {
		t.Fatalf("decode lookup: %v", err)
	}
	byID := map[string]DatasetSweepResult{}
	for _, item := range doc.Results {
		byID[item.DatasetID] = item
	}
	unregistered := byID["data_go_kr:nospec-1"]
	if unregistered.Verdict != SpecVerdictUnregisteredNotTarget ||
		unregistered.EvidenceState != SpecVerdictUnregisteredNotTarget ||
		unregistered.LabelKO != "미등록/비대상" || unregistered.Confirmed || unregistered.Provisional ||
		unregistered.MissingCause == nil || *unregistered.MissingCause != MissingCauseNoOperationSpec {
		t.Fatalf("unregistered lookup classification wrong: %+v", unregistered)
	}
	absent := byID["data_go_kr:absent-1"]
	if absent.Verdict != SpecVerdictMissingValue || absent.EvidenceState != "missing_value" ||
		absent.Confirmed || absent.Provisional ||
		absent.PrimaryReason != MissingCauseNotInSweep ||
		absent.MissingCause == nil || *absent.MissingCause != MissingCauseNotInSweep ||
		absent.PrimaryDefect != nil || len(absent.DefectCodes) != 0 {
		t.Fatalf("absent lookup claimed no_spec/unregistered: %+v", absent)
	}
	noEntries, err := NewFileSpecSweepSource("", "").Lookup(context.Background(), []string{"data_go_kr:absent-1"}, now)
	if err != nil || len(noEntries.Results) != 1 {
		t.Fatalf("no-entries lookup failed: %v %+v", err, noEntries)
	}
	unloaded := noEntries.Results[0]
	if unloaded.Verdict != SpecVerdictMissingValue || unloaded.EvidenceState != "missing_value" ||
		unloaded.PrimaryReason != MissingCauseSweepNotLoaded ||
		unloaded.MissingCause == nil || *unloaded.MissingCause != MissingCauseSweepNotLoaded ||
		unloaded.PrimaryDefect != nil || len(unloaded.DefectCodes) != 0 {
		t.Fatalf("unloaded sweep lookup claimed no_spec/unregistered: %+v", unloaded)
	}
}

func TestPolicyRegressionUnregisteredSourceAndMissingMetadataConsistency(t *testing.T) {
	now := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)
	entries := make([]DatasetSpecInput, 0, 100)
	for i := 0; i < 96; i++ {
		entries = append(entries, policyTestEntry(fmt.Sprintf("data_go_kr:%d", i+1), "hourly", 1, now.Add(-10*time.Minute)))
	}
	for i := 0; i < 2; i++ {
		entry := policyTestEntry(fmt.Sprintf("seoul_open_data:nospec-%d", i+1), "hourly", 0, now.Add(-10*time.Minute))
		entry.Source = "seoul_open_data"
		entries = append(entries, entry)
	}
	report := policyTestReport(t, now, entries, policyTestOperationalLiveness(entries))
	s := report.Summary
	if len(s.FailedSources) != 0 {
		t.Fatalf("all-unregistered source marked failed: %+v", s.FailedSources)
	}
	for _, source := range s.BySource {
		if source.Source == "seoul_open_data" {
			if source.Total != 2 || source.Judged != 0 || source.UnregisteredNotTarget != 2 || source.Failed {
				t.Fatalf("unregistered source summary wrong: %+v", source)
			}
		}
	}
	if gate := EvaluateSpecSweepGate(s, DefaultSpecSweepGatePolicy()); !gate.Passed {
		t.Fatalf("all-unregistered source blocked gate: %+v", gate)
	}

	noMeta := DatasetSpecInput{
		ID: "data_go_kr:nospec-nometa", Source: "data_go_kr", Organization: "테스트기관",
		UpdateCadence: "hourly", Status: "active", OperationsCount: 0,
	}
	result := EvaluateDatasetSpec(noMeta, DatasetSpecEnrichment{}, false, DatasetLiveObservation{}, now)
	if result.Verdict != SpecVerdictUnregisteredNotTarget ||
		result.PrimaryReason != MissingCauseNoOperationSpec || result.MissingCause == nil ||
		*result.MissingCause != MissingCauseNoOperationSpec {
		t.Fatalf("no_spec without metadata cause inconsistent: %+v", result)
	}
	entries = append(entries[:96], noMeta)
	report = policyTestReport(t, now, entries, policyTestOperationalLiveness(entries))
	s = report.Summary
	if s.UnregisteredNotTarget != 1 || s.MissingValueCauses.NoOperationSpec != 1 ||
		s.MissingValueCauses.SourceCandidateNoMetadata != 0 || s.VerdictCounts.MissingValue != 0 {
		t.Fatalf("no_spec without metadata missing-cause partition wrong: %+v %+v", s.VerdictCounts, s.MissingValueCauses)
	}
	foundHandoff := false
	for _, item := range report.ExceptionQueue.Items {
		if item.ID == "registry:candidate:data_go_kr:nospec-nometa" {
			foundHandoff = true
			if !strings.Contains(item.Cause, "unregistered_not_target without metadata") || item.Owner != RegistryHandoffOwner {
				t.Fatalf("no_spec metadata handoff inconsistent: %+v", item)
			}
		}
	}
	if !foundHandoff {
		t.Fatalf("no_spec without metadata lost registry handoff: %+v", report.ExceptionQueue.Items)
	}
}
