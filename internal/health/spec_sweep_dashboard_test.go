package health

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/StatPan/datapan-health/schemas"
)

func dashboardCompleteInputs(now time.Time) SpecSweepInputs {
	consistent := true
	stamp := now.UTC().Format(time.RFC3339)
	return SpecSweepInputs{
		LivenessRequested:             true,
		LivenessComplete:              true,
		LivenessPages:                 1,
		LivenessGeneratedAtFirst:      stamp,
		LivenessGeneratedAtLast:       stamp,
		LivenessGeneratedAtConsistent: &consistent,
		DependenciesRequested:         true,
		DependenciesComplete:          true,
	}
}

func dashboardInventory(now time.Time, entries []DatasetSpecInput) SpecSweepInventory {
	generated := now.Add(-time.Minute).UTC().Format(time.RFC3339)
	return SpecSweepInventory{
		SchemaVersion:        "datapan.health-coverage-inventory.v1",
		GeneratedAt:          generated,
		SourceRegistrySHA256: strings.Repeat("a", 64),
		Provenance: SpecSweepProvenance{
			InventoryCommitSHA:   strings.Repeat("c", 40),
			InventoryGeneratedAt: generated,
			InventoryFilePath:    "data/health-coverage-inventory.json",
			InventoryFileSHA256:  strings.Repeat("d", 64),
		},
		Entries: entries,
	}
}

func dashboardEntry(id string, cadence string, updated time.Time, ops int) DatasetSpecInput {
	return DatasetSpecInput{
		ID: id, Source: "data_go_kr", Organization: "테스트기관",
		UpdateCadence: cadence, Status: "active", OperationsCount: ops,
		LastUpdatedAt: updated.UTC().Format(time.RFC3339),
	}
}

// dashboardFixtureReport builds healthyCount healthy rows plus six distinct
// outcome rows (confirmed stalled declared, confirmed stalled connection
// failure with an executed re-probe, direct-blocked degraded, direct-blocked
// spec_broken, inferred internal, and no-spec internal). healthyCount 94 gives
// 96/100 confirmed with a 2/2 direct/internal partition.
func dashboardFixtureReport(t *testing.T, now time.Time, healthyCount int) SpecSweepReport {
	t.Helper()
	entries := make([]DatasetSpecInput, 0, healthyCount+6)
	liveness := map[string]DatasetLiveObservation{}
	add := func(cadence string, updated time.Time, ops int, obs DatasetLiveObservation) {
		id := fmt.Sprintf("data_go_kr:%d", len(entries)+1)
		entries = append(entries, dashboardEntry(id, cadence, updated, ops))
		liveness[id] = obs
	}
	operational := DatasetLiveObservation{Present: true, Status: LivenessStatusOperational}
	for i := 0; i < healthyCount; i++ {
		add("hourly", now.Add(-10*time.Minute), 1, operational)
	}
	add("hourly", now.Add(-5*time.Hour), 1, operational)
	add("hourly", now.Add(-10*time.Minute), 1, DatasetLiveObservation{
		Present: true, Status: LivenessStatusDegraded, Host: "api.example", Organization: "테스트기관",
		ReprobeAttempted: true, ReprobeExecuted: true, ReprobeClass: ReprobeClassNoResponse, ReprobeStatus: 500,
	})
	add("hourly", now.Add(-10*time.Minute), 1, DatasetLiveObservation{
		Present: true, Status: LivenessStatusDegraded, Host: "blocked.example", Organization: "테스트기관",
	})
	add("hourly", now.Add(-10*time.Minute), 1, DatasetLiveObservation{
		Present: true, Status: LivenessStatusSpecBroken, Host: "broken.example", Organization: "테스트기관",
	})
	add("추정:실시간", now.Add(-10*time.Minute), 1, operational)
	add("hourly", now.Add(-10*time.Minute), 0, operational)

	return RunSpecSweepWithInputs(
		dashboardInventory(now, entries), nil, liveness,
		SpecSweepCanarySummary{Total: 10, Operational: 10}, nil, 5, nil,
		RetryPolicy{MaxRetries: 0}, nil, now, time.Millisecond, 1, SpecAutomationScheduled,
		dashboardCompleteInputs(now),
	)
}

func TestDashboardAggregateGoodGenerationAndServing(t *testing.T) {
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	report := dashboardFixtureReport(t, now, 94)
	sum := report.Summary
	if sum.DashboardAggregate == nil {
		t.Fatal("good generated summary is missing dashboard_aggregate")
	}
	agg := sum.DashboardAggregate
	if agg.GeneratedAt != now.UTC().Format(time.RFC3339) || agg.SourceRegistrySHA256 != strings.Repeat("a", 64) {
		t.Fatalf("dashboard aggregate origin mismatch: %+v", agg)
	}
	if agg.Confirmed != (SpecSweepConfirmedAggregate{Numerator: 96, Denominator: 98, RatePct: 97.96, ProvisionalExcluded: 1}) {
		t.Fatalf("confirmed figures wrong (provisional estimates excluded, unregistered removed): %+v", agg.Confirmed)
	}
	if agg.RemainingWork != (SpecSweepRemainingWorkAggregate{Total: 3, DirectBlocked: 2, ProvisionalEstimate: 1}) {
		t.Fatalf("remaining work partition wrong: %+v", agg.RemainingWork)
	}
	if agg.UnregisteredNotTarget != 1 || agg.GateJudgedPopulation != 98 || agg.GateConfirmedRatio != 97.96 || agg.FullCatalogConfirmedRatio != 96 {
		t.Fatalf("gate population/ratio fields wrong: %+v", agg)
	}
	if agg.Probes.Attempts != 1 || agg.Probes.Counterexamples != nil ||
		agg.Probes.DiscoveryStatus != SpecSweepProbeStatusNotMeasured || agg.Probes.PreflightURLDefects != 0 {
		t.Fatalf("probe aggregate must not claim contradictions: %+v", agg.Probes)
	}

	figures, err := SpecSweepDashboardFigures(sum, now.Add(time.Minute))
	if err != nil || figures == nil {
		t.Fatalf("valid dashboard figures rejected: figures=%+v err=%v", figures, err)
	}
	if figures == agg {
		t.Fatal("SpecSweepDashboardFigures must return a copy")
	}
	raw, err := json.Marshal(sum)
	if err != nil {
		t.Fatal(err)
	}
	if err := schemas.ValidateHealthSpecSweepV1(raw); err != nil {
		t.Fatalf("dashboard aggregate summary schema invalid: %v", err)
	}
	if !strings.Contains(string(raw), `"dashboard_aggregate"`) ||
		!strings.Contains(string(raw), `"counterexamples":null`) ||
		!strings.Contains(string(raw), `"discovery_status":"not_measured"`) {
		t.Fatalf("summary JSON missing honest probe semantics: %s", raw)
	}

	// Serving uses only the generated summary; no entries NDJSON exists and
	// no per-request entry scan is needed.
	summaryPath := filepath.Join(t.TempDir(), "summary.json")
	if err := os.WriteFile(summaryPath, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	served, err := NewFileSpecSweepSource(summaryPath, "").loadSummaryAt(now.Add(time.Minute))
	if err != nil {
		t.Fatalf("serving good summary failed: %v", err)
	}
	servedFigures, err := SpecSweepDashboardFigures(served, now.Add(time.Minute))
	if err != nil || servedFigures == nil || servedFigures.Confirmed.Numerator != 96 {
		t.Fatalf("served summary lost valid dashboard figures: figures=%+v err=%v", servedFigures, err)
	}
}

func TestDashboardAggregateMissingLegacyMalformedEvidence(t *testing.T) {
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	good := dashboardFixtureReport(t, now, 94).Summary

	legacy := cloneSpecSweepDocument(good)
	legacy.DashboardAggregate = nil
	if figures, err := SpecSweepDashboardFigures(legacy, now); err == nil || figures != nil {
		t.Fatalf("legacy summary exposed dashboard figures: %+v err=%v", figures, err)
	}
	legacyBytes, _ := json.Marshal(legacy)
	if err := schemas.ValidateHealthSpecSweepV1(legacyBytes); err != nil {
		t.Fatalf("legacy summary without aggregate must remain schema-valid: %v", err)
	}
	if figures, err := SpecSweepDashboardFigures(defaultUnavailableSpecSweep(10, now), now); err == nil || figures != nil {
		t.Fatalf("unavailable summary exposed dashboard figures: %+v err=%v", figures, err)
	}

	malformed := cloneSpecSweepDocument(good)
	malformed.DashboardAggregate.Confirmed.Numerator = 50
	if err := ValidateSpecSweepDeliveryEvidence(malformed, now); err == nil {
		t.Fatal("inconsistent aggregate counts must fail delivery validation")
	}
	if err := normalizeServedSummary(&malformed, now); err != nil {
		t.Fatal(err)
	}
	if malformed.DashboardAggregate != nil {
		t.Fatalf("serving kept invalid dashboard aggregate: %+v", malformed.DashboardAggregate)
	}

	badStatus := cloneSpecSweepDocument(good)
	badStatus.DashboardAggregate.Probes.DiscoveryStatus = "measured"
	badStatusBytes, _ := json.Marshal(badStatus)
	if err := schemas.ValidateHealthSpecSweepV1(badStatusBytes); err == nil {
		t.Fatal("measured discovery status passed schema validation")
	}
	present := 1
	badCounter := cloneSpecSweepDocument(good)
	badCounter.DashboardAggregate.Probes.Counterexamples = &present
	badCounterBytes, _ := json.Marshal(badCounter)
	if err := schemas.ValidateHealthSpecSweepV1(badCounterBytes); err == nil {
		t.Fatal("non-null counterexamples passed schema validation")
	}
	negative := cloneSpecSweepDocument(good)
	negative.DashboardAggregate.RemainingWork.DirectBlocked = -1
	negativeBytes, _ := json.Marshal(negative)
	if err := schemas.ValidateHealthSpecSweepV1(negativeBytes); err == nil {
		t.Fatal("negative dashboard aggregate count passed schema validation")
	}
}

func TestDashboardAggregateMixedInconsistentAndUnclassifiedFailClosed(t *testing.T) {
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	report := dashboardFixtureReport(t, now, 94)
	good := report.Summary

	mixedOrigin := cloneSpecSweepDocument(good)
	mixedOrigin.DashboardAggregate.GeneratedAt = now.Add(-time.Hour).UTC().Format(time.RFC3339)
	if err := ValidateSpecSweepDeliveryEvidence(mixedOrigin, now); err == nil {
		t.Fatal("mixed-generation aggregate origin was accepted")
	}
	mixedSource := cloneSpecSweepDocument(good)
	mixedSource.DashboardAggregate.SourceRegistrySHA256 = strings.Repeat("b", 64)
	if err := ValidateSpecSweepDeliveryEvidence(mixedSource, now); err == nil {
		t.Fatal("aggregate with a different summary source digest was accepted")
	}

	mixedEntries := append([]DatasetSweepResult(nil), report.Entries...)
	mixedEntries[0].Verdict = SpecVerdictMissingValue
	mixedEntries[0].Confirmed = false
	mixedEntries[0].Provisional = false
	mixedEntries[0].EvidenceState = "missing_value"
	mixedEntries[0].CadenceSource = CadenceSourceNone
	cause := MissingCauseNoOperationSpec
	defect := SpecDefectNoSpec
	mixedEntries[0].MissingCause = &cause
	mixedEntries[0].PrimaryDefect = &defect
	if _, err := BuildSpecSweepDashboardAggregate(good, mixedEntries); err == nil {
		t.Fatal("summary/entry count mismatch built an aggregate")
	}

	unclassifiedEntries := append([]DatasetSweepResult(nil), report.Entries...)
	missingIndex := len(unclassifiedEntries) - 1
	unclassifiedEntries[missingIndex].Verdict = SpecVerdictMissingValue
	unclassifiedEntries[missingIndex].EvidenceState = "missing_value"
	unclassifiedEntries[missingIndex].MissingCause = nil
	unclassifiedEntries[missingIndex].PrimaryDefect = nil
	unclassifiedEntries[missingIndex].PrimaryReason = MissingCauseMissingUpdatedAt
	unclassifiedEntries[missingIndex].DefectCodes = nil
	if _, err := BuildSpecSweepDashboardAggregate(good, unclassifiedEntries); err == nil {
		t.Fatal("unclassified remaining work built an aggregate")
	}
	unclassifiedSummary := cloneSpecSweepDocument(good)
	unclassifiedSummary.MissingValueCauses = SpecSweepMissingCauses{MissingUpdatedAt: 1}
	if _, err := deriveSpecSweepDashboardAggregate(unclassifiedSummary); err == nil {
		t.Fatal("unclassified summary missing causes derived an aggregate")
	}

	duplicateEntries := append([]DatasetSweepResult(nil), report.Entries...)
	duplicateEntries[1].DatasetID = duplicateEntries[0].DatasetID
	if _, err := BuildSpecSweepDashboardAggregate(good, duplicateEntries); err == nil {
		t.Fatal("duplicate dataset id built an aggregate")
	}
	inconsistentEntries := append([]DatasetSweepResult(nil), report.Entries...)
	inconsistentEntries[0].Confirmed = true
	inconsistentEntries[0].Provisional = true
	if _, err := BuildSpecSweepDashboardAggregate(good, inconsistentEntries); err == nil {
		t.Fatal("inconsistent confirmed/provisional flags built an aggregate")
	}
}

func TestDashboardAggregateStaleAndBelowThresholdExposedNothing(t *testing.T) {
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	good := dashboardFixtureReport(t, now, 94).Summary

	staleAt := now.Add(maxSpecSweepSummaryAge + time.Minute)
	if figures, err := SpecSweepDashboardFigures(good, staleAt); err == nil || figures != nil {
		t.Fatalf("stale summary exposed dashboard figures: %+v err=%v", figures, err)
	}
	staleDoc := cloneSpecSweepDocument(good)
	if err := normalizeServedSummary(&staleDoc, staleAt); err != nil {
		t.Fatal(err)
	}
	if !staleDoc.Stale || staleDoc.DashboardAggregate != nil {
		t.Fatalf("stale normalization kept dashboard aggregate: stale=%v agg=%+v", staleDoc.Stale, staleDoc.DashboardAggregate)
	}

	staleInput := cloneSpecSweepDocument(good)
	staleInput.InputCompleteness.LivenessGeneratedAtFirst = now.Add(-maxSpecSweepSummaryAge - time.Minute).UTC().Format(time.RFC3339)
	staleInput.InputCompleteness.LivenessGeneratedAtLast = staleInput.InputCompleteness.LivenessGeneratedAtFirst
	if err := ValidateSpecSweepDeliveryEvidence(staleInput, now); err == nil {
		t.Fatal("stale liveness input timestamps were accepted")
	}
	if err := normalizeServedSummary(&staleInput, now); err != nil {
		t.Fatal(err)
	}
	if !staleInput.Stale || staleInput.StaleReason != inputLivenessStaleReason || staleInput.DashboardAggregate != nil {
		t.Fatalf("stale liveness input not failed closed: stale=%v reason=%q agg=%+v", staleInput.Stale, staleInput.StaleReason, staleInput.DashboardAggregate)
	}

	below := dashboardFixtureReport(t, now, 10).Summary
	if below.DashboardAggregate == nil {
		t.Fatal("below-threshold generated fixture missing raw aggregate for validation test")
	}
	if figures, err := SpecSweepDashboardFigures(below, now); err == nil || figures != nil {
		t.Fatalf("below-threshold summary exposed dashboard figures: %+v err=%v", figures, err)
	}
	belowDoc := cloneSpecSweepDocument(below)
	if err := normalizeServedSummary(&belowDoc, now); err != nil {
		t.Fatal(err)
	}
	if belowDoc.DashboardAggregate != nil {
		t.Fatalf("serving kept below-threshold aggregate: %+v", belowDoc.DashboardAggregate)
	}

	edge := dashboardThresholdEdgeSummary(t, now)
	if roundPct2(1899, 1999) != 95.0 {
		t.Fatalf("fixture rounding assumption wrong: %v", roundPct2(1899, 1999))
	}
	if figures, err := SpecSweepDashboardFigures(edge, now); err == nil || figures != nil {
		t.Fatalf("rounded-to-threshold summary exposed figures: %+v err=%v", figures, err)
	}
}

func dashboardThresholdEdgeSummary(t *testing.T, now time.Time) SpecSweepDocument {
	t.Helper()
	good := dashboardFixtureReport(t, now, 94).Summary
	doc := cloneSpecSweepDocument(good)
	doc.GeneratedAt = now.UTC().Format(time.RFC3339)
	doc.Provenance.SweptAt = doc.GeneratedAt
	doc.TotalDatasets = 1999
	doc.UnregisteredNotTarget = 0
	doc.ProvisionalEstimate = 0
	doc.DirectBlocked = 100
	doc.GateJudgedPopulation = 1999
	doc.GateConfirmedRatio = roundPct2(1899, 1999)
	doc.FullCatalogConfirmedRatio = roundPct2(1899, 1999)
	doc.JudgedCount = 1899
	doc.JudgedPct = roundPct2(1899, 1999)
	doc.Metrics = SpecSweepMetrics{
		JudgedRatePct:             roundPct2(1899, 1999),
		HealthyRatePct:            roundPct2(1800, 1999),
		StalledRatePct:            roundPct2(99, 1999),
		MissingValueRatePct:       0,
		ConfirmedJudgedCount:      1899,
		ConfirmedJudgedRatePct:    roundPct2(1899, 1999),
		ConfirmedHealthyCount:     1800,
		ConfirmedHealthyRatePct:   roundPct2(1800, 1999),
		ConfirmedStalledCount:     99,
		ConfirmedStalledRatePct:   roundPct2(99, 1999),
		ProvisionalJudgedCount:    100,
		ProvisionalJudgedRatePct:  roundPct2(100, 1999),
		ProvisionalHealthyCount:   0,
		ProvisionalHealthyRatePct: 0,
		ProvisionalStalledCount:   100,
		ProvisionalStalledRatePct: roundPct2(100, 1999),
		LiveReprobeScopeCount:     0,
		LiveReprobeScopePct:       0,
		ActualAvailabilityPct:     nil,
		ActualAvailabilityStatus:  ActualAvailabilityNotComputable,
		ActualAvailabilityReason:  availabilityReasonProbes,
	}
	doc.VerdictCounts = SpecSweepVerdictCounts{Healthy: 1800, Stalled: 99, MissingValue: 0, ProvisionalStalled: 100}
	doc.ProvisionalBreakdown = SpecSweepProvisionalBreakdown{DegradedNotReprobedStalled: 100, Reasons: []string{"degraded_not_reprobed_stalled"}}
	doc.DirectRecheck = SpecSweepDirectRecheckSummary{
		Performed: false, Status: DirectRecheckNotPerformed, NoDirectRecheckReason: DirectRecheckReasonDisabled,
	}
	doc.StalledBasis = SpecSweepStalledBasis{DeclaredCadence: 99}
	doc.MissingValueCauses = SpecSweepMissingCauses{}
	doc.CadenceBreakdown = SpecSweepCadenceBreakdown{Declared: 1899, None: 100}
	doc.BySource = []SpecSweepSourceSummary{{
		Source: "data_go_kr", Total: 1999, Judged: 1899, Healthy: 1800, Stalled: 99,
		MissingValue: 0, ProvisionalJudged: 100, ProvisionalStalled: 100,
		JudgedPct: roundPct2(1899, 1999), Failed: false,
	}}
	doc.FailedSources = []string{}
	doc.ProviderIncidents = []ProviderIncident{}
	doc.ExceptionQueueSummary = ExceptionQueueSummary{Total: 0, Owner: ExceptionQueueOwner}
	doc.ReprobeSummary = SpecSweepReprobeSummary{}
	doc.CanarySummary = SpecSweepCanarySummary{Total: 10, Operational: 10, EscalateThreshold: DefaultCanaryEscalateThreshold}
	doc.LivenessSummary = SpecSweepLivenessSummary{
		Joined: 1999, Expected: 1999, Unjoined: 0, FetchComplete: true, Operational: 1999,
	}
	doc.InputCompleteness = &SpecSweepInputCompleteness{
		Status: InputStatusComplete, LivenessRequested: true, LivenessComplete: true, LivenessPages: 1,
		LivenessGeneratedAtFirst: now.UTC().Format(time.RFC3339), LivenessGeneratedAtLast: now.UTC().Format(time.RFC3339),
		LivenessGeneratedAtConsistent: true, DependenciesRequested: true, DependenciesComplete: true,
	}
	doc.DashboardAggregate = &SpecSweepDashboardAggregate{
		GeneratedAt:               doc.GeneratedAt,
		SourceRegistrySHA256:      doc.SourceRegistrySHA256,
		Confirmed:                 SpecSweepConfirmedAggregate{Numerator: 1899, Denominator: 1999, RatePct: roundPct2(1899, 1999), ProvisionalExcluded: 0},
		RemainingWork:             SpecSweepRemainingWorkAggregate{Total: 100, DirectBlocked: 100, ProvisionalEstimate: 0},
		UnregisteredNotTarget:     0,
		GateJudgedPopulation:      1999,
		GateConfirmedRatio:        roundPct2(1899, 1999),
		FullCatalogConfirmedRatio: roundPct2(1899, 1999),
		Probes:                    SpecSweepProbeAggregate{DiscoveryStatus: SpecSweepProbeStatusNotMeasured},
	}
	return doc
}

func TestDashboardAggregateBlockedVersusInternalPartition(t *testing.T) {
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	entries := []DatasetSpecInput{
		dashboardEntry("data_go_kr:1", "hourly", now.Add(-10*time.Minute), 1),
		dashboardEntry("data_go_kr:2", "hourly", now.Add(-10*time.Minute), 1),
		dashboardEntry("data_go_kr:3", "hourly", now.Add(-10*time.Minute), 1),
		dashboardEntry("data_go_kr:4", "추정:실시간", now.Add(-10*time.Minute), 1),
		dashboardEntry("data_go_kr:5", "수시", now.Add(-10*time.Minute), 1),
		dashboardEntry("data_go_kr:6", "추정:실시간", now.Add(-10*24*time.Hour), 1),
		dashboardEntry("data_go_kr:7", "수시", now.Add(-400*24*time.Hour), 1),
		dashboardEntry("data_go_kr:8", "hourly", now.Add(-10*time.Minute), 0),
	}
	liveness := map[string]DatasetLiveObservation{
		"data_go_kr:1": {Present: true, Status: LivenessStatusOperational},
		"data_go_kr:2": {Present: true, Status: LivenessStatusDegraded, Host: "blocked.example"},
		"data_go_kr:3": {Present: true, Status: LivenessStatusSpecBroken, Host: "broken.example"},
		"data_go_kr:4": {Present: true, Status: LivenessStatusOperational},
		"data_go_kr:5": {Present: true, Status: LivenessStatusOperational},
		"data_go_kr:6": {Present: true, Status: LivenessStatusOperational},
		"data_go_kr:7": {Present: true, Status: LivenessStatusOperational},
		"data_go_kr:8": {Present: true, Status: LivenessStatusOperational},
	}
	report := RunSpecSweepWithInputs(dashboardInventory(now, entries), nil, liveness,
		SpecSweepCanarySummary{Total: 10, Operational: 10}, nil, 5, nil,
		RetryPolicy{MaxRetries: 0}, nil, now, time.Millisecond, 1, SpecAutomationScheduled, dashboardCompleteInputs(now))
	agg := report.Summary.DashboardAggregate
	if agg == nil {
		t.Fatal("classification fixture missing dashboard aggregate")
	}
	if agg.Confirmed.Numerator != 1 || agg.Confirmed.Denominator != 3 || agg.Confirmed.ProvisionalExcluded != 4 {
		t.Fatalf("confirmed must exclude provisional estimates and unregistered rows: %+v", agg.Confirmed)
	}
	if agg.RemainingWork != (SpecSweepRemainingWorkAggregate{Total: 6, DirectBlocked: 2, ProvisionalEstimate: 4}) {
		t.Fatalf("blocked/provisional partition wrong: %+v", agg.RemainingWork)
	}
	if agg.UnregisteredNotTarget != 1 || agg.GateJudgedPopulation != 3 || agg.FullCatalogConfirmedRatio != 12.5 {
		t.Fatalf("population separation wrong: %+v", agg)
	}
}

func dashboardExecutedProbeReport(t *testing.T, now time.Time) SpecSweepReport {
	t.Helper()
	entries := make([]DatasetSpecInput, 0, 101)
	liveness := map[string]DatasetLiveObservation{}
	operational := DatasetLiveObservation{Present: true, Status: LivenessStatusOperational}
	for i := 0; i < 98; i++ {
		id := fmt.Sprintf("data_go_kr:%d", len(entries)+1)
		entries = append(entries, dashboardEntry(id, "hourly", now.Add(-10*time.Minute), 1))
		liveness[id] = operational
	}
	addProbe := func(class string) {
		id := fmt.Sprintf("data_go_kr:%d", len(entries)+1)
		entries = append(entries, dashboardEntry(id, "hourly", now.Add(-10*time.Minute), 1))
		liveness[id] = DatasetLiveObservation{
			Present: true, Status: LivenessStatusDegraded, Host: "api.example", Organization: "테스트기관",
			ReprobeAttempted: true, ReprobeExecuted: true, ReprobeClass: class, ReprobeStatus: 200,
		}
	}
	addProbe(ReprobeClassKeyRequired)
	addProbe(ReprobeClassNoResponse)
	addProbe(ReprobeClassNone)
	return RunSpecSweepWithInputs(dashboardInventory(now, entries), nil, liveness,
		SpecSweepCanarySummary{Total: 10, Operational: 10}, nil, 5, nil,
		RetryPolicy{MaxRetries: 0}, nil, now, time.Millisecond, 1, SpecAutomationScheduled, dashboardCompleteInputs(now))
}

func TestDashboardAggregateProbeAttemptAndCounterexampleSemantics(t *testing.T) {
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)

	// Valid sweep with zero attempted probes: attempts=0 and discoveries are
	// explicitly not measured, never 0 "clean" results.
	entries := []DatasetSpecInput{dashboardEntry("data_go_kr:1", "hourly", now.Add(-10*time.Minute), 1)}
	liveness := map[string]DatasetLiveObservation{"data_go_kr:1": {Present: true, Status: LivenessStatusOperational}}
	report := RunSpecSweepWithInputs(dashboardInventory(now, entries), nil, liveness,
		SpecSweepCanarySummary{Total: 10, Operational: 10}, nil, 5, nil,
		RetryPolicy{MaxRetries: 0}, nil, now, time.Millisecond, 1, SpecAutomationScheduled, dashboardCompleteInputs(now))
	agg := report.Summary.DashboardAggregate
	if agg == nil {
		t.Fatal("no-probe good summary missing aggregate")
	}
	if agg.Probes.Attempts != 0 || agg.Probes.Counterexamples != nil ||
		agg.Probes.DiscoveryStatus != SpecSweepProbeStatusNotMeasured || agg.Probes.PreflightURLDefects != 0 {
		t.Fatalf("no attempted probes must report attempts=0 and unmeasured discoveries: %+v", agg.Probes)
	}
	if figures, err := SpecSweepDashboardFigures(report.Summary, now); err != nil || figures == nil || figures.Probes.Counterexamples != nil {
		t.Fatalf("valid no-probe dashboard figures invalid: figures=%+v err=%v", figures, err)
	}

	// Executed key-required, no-response, and no-classified-defect attempts
	// still prove no contradiction against a prior verdict: attempts reflect
	// actual execution, while counterexamples stay nil/not_measured.
	executed := dashboardExecutedProbeReport(t, now)
	if executed.Summary.ReprobeSummary.Attempted != 3 ||
		executed.Summary.ReprobeSummary.KeyRequired != 1 || executed.Summary.ReprobeSummary.NoResponse != 1 {
		t.Fatalf("synthetic executed-probe fixture wrong: %+v", executed.Summary.ReprobeSummary)
	}
	if executed.Summary.DashboardAggregate == nil {
		t.Fatal("executed-probe report missing aggregate")
	}
	executedAgg := executed.Summary.DashboardAggregate
	if executedAgg.Probes.Attempts != 3 || executedAgg.Probes.Counterexamples != nil ||
		executedAgg.Probes.DiscoveryStatus != SpecSweepProbeStatusNotMeasured || executedAgg.Probes.PreflightURLDefects != 0 {
		t.Fatalf("executed probe outcomes must not be claimed as contradictions: %+v", executedAgg.Probes)
	}
	if figures, err := SpecSweepDashboardFigures(executed.Summary, now); err != nil || figures == nil || figures.Probes.Attempts != 3 || figures.Probes.Counterexamples != nil {
		t.Fatalf("executed-probe delivery invalid: figures=%+v err=%v", figures, err)
	}

	// Preflight URL defect does not execute an HTTP probe: it stays separate
	// from attempts and does not turn discoveries into "measured".
	urlEntries := []DatasetSpecInput{
		dashboardEntry("data_go_kr:1", "hourly", now.Add(-10*time.Minute), 1),
		dashboardEntry("data_go_kr:2", "hourly", now.Add(-10*time.Minute), 1),
	}
	urlLiveness := map[string]DatasetLiveObservation{
		"data_go_kr:1": {Present: true, Status: LivenessStatusOperational},
		"data_go_kr:2": {
			Present: true, Status: LivenessStatusDegraded, Host: "blocked.example",
			ReprobeAttempted: true, ReprobeExecuted: false, ReprobeClass: ReprobeClassURLDefect,
		},
	}
	urlReport := RunSpecSweepWithInputs(dashboardInventory(now, urlEntries), nil, urlLiveness,
		SpecSweepCanarySummary{Total: 10, Operational: 10}, nil, 5, nil,
		RetryPolicy{MaxRetries: 0}, nil, now, time.Millisecond, 1, SpecAutomationScheduled, dashboardCompleteInputs(now))
	urlAgg := urlReport.Summary.DashboardAggregate
	if urlAgg == nil {
		t.Fatal("preflight URL defect fixture missing aggregate")
	}
	if urlAgg.Probes.Attempts != 0 || urlAgg.Probes.Counterexamples != nil ||
		urlAgg.Probes.DiscoveryStatus != SpecSweepProbeStatusNotMeasured || urlAgg.Probes.PreflightURLDefects != 1 {
		t.Fatalf("preflight URL defect conflated with probe attempts: %+v", urlAgg.Probes)
	}
	if urlAgg.RemainingWork.DirectBlocked != 1 || urlAgg.RemainingWork.ProvisionalEstimate != 0 {
		t.Fatalf("planned blocked scope misclassified: %+v", urlAgg.RemainingWork)
	}
}

func TestDashboardAggregateDeliveryRequiresLivenessAndDependencies(t *testing.T) {
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	good := dashboardFixtureReport(t, now, 94).Summary
	cases := []struct {
		name   string
		mutate func(*SpecSweepDocument)
	}{
		{"liveness_not_requested", func(d *SpecSweepDocument) {
			d.InputCompleteness.LivenessRequested = false
			d.InputCompleteness.LivenessComplete = false
		}},
		{"liveness_incomplete", func(d *SpecSweepDocument) {
			d.InputCompleteness.LivenessComplete = false
		}},
		{"dependencies_not_requested", func(d *SpecSweepDocument) {
			d.InputCompleteness.DependenciesRequested = false
			d.InputCompleteness.DependenciesComplete = false
		}},
		{"dependencies_incomplete", func(d *SpecSweepDocument) {
			d.InputCompleteness.DependenciesComplete = false
		}},
	}
	for _, tc := range cases {
		doc := cloneSpecSweepDocument(good)
		tc.mutate(&doc)
		if figures, err := SpecSweepDashboardFigures(doc, now); err == nil || figures != nil {
			t.Fatalf("%s exposed dashboard figures: %+v err=%v", tc.name, figures, err)
		}
		if err := normalizeServedSummary(&doc, now); err != nil {
			t.Fatalf("%s normalize error: %v", tc.name, err)
		}
		if doc.DashboardAggregate != nil {
			t.Fatalf("%s kept dashboard aggregate: %+v", tc.name, doc.DashboardAggregate)
		}
	}
}

func TestDashboardAggregateDoesNotLeakDuplicatedUntrustedText(t *testing.T) {
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	const marker = "SYNTHETIC_AGGREGATE_MARKER_198"
	doc := cloneSpecSweepDocument(dashboardFixtureReport(t, now, 94).Summary)
	doc.SourceRegistrySHA256 = marker
	doc.InventoryGeneratedAt = marker
	doc.Provenance.InventoryGeneratedAt = marker
	doc.Provenance.InventoryCommitSHA = marker
	doc.Provenance.InventoryFileSHA256 = marker
	doc.Provenance.InventoryFilePath = marker
	if doc.DashboardAggregate != nil {
		doc.DashboardAggregate.SourceRegistrySHA256 = marker
	}
	if err := normalizeServedSummary(&doc, now); err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(body), marker) {
		t.Fatalf("served summary leaked marker through aggregate: %s", body)
	}
	if doc.DashboardAggregate != nil {
		t.Fatalf("tampered aggregate retained: %+v", doc.DashboardAggregate)
	}
	if err := schemas.ValidateHealthSpecSweepV1(body); err != nil {
		t.Fatalf("sanitized summary schema invalid: %v", err)
	}
}

func TestDashboardAggregateServingRejectsRawInvalidEvidence(t *testing.T) {
	now := time.Now().UTC()
	good := dashboardFixtureReport(t, now, 94).Summary
	cases := []struct {
		name   string
		mutate func(*SpecSweepDocument)
	}{
		{"mixed_swept_at", func(d *SpecSweepDocument) {
			d.Provenance.SweptAt = now.Add(-time.Hour).Format(time.RFC3339)
		}},
		{"explicit_stale", func(d *SpecSweepDocument) {
			d.Stale = true
			d.StaleReason = summaryStaleReason
		}},
		{"malformed_commit", func(d *SpecSweepDocument) {
			d.Provenance.InventoryCommitSHA = "invalid"
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			doc := cloneSpecSweepDocument(good)
			tc.mutate(&doc)
			if ValidateSpecSweepDeliveryEvidence(doc, now) == nil {
				t.Fatal("control: raw invalid evidence passed direct validation")
			}
			root := t.TempDir()
			path := filepath.Join(root, "summary.json")
			data, err := json.Marshal(doc)
			if err != nil {
				t.Fatal(err)
			}
			if err := schemas.ValidateHealthSpecSweepV1(data); err != nil {
				t.Fatalf("raw invalid mutation must still reach serving boundary: %v", err)
			}
			if err := os.WriteFile(path, data, 0o600); err != nil {
				t.Fatal(err)
			}
			source := NewFileSpecSweepSource(path, "")
			// Exercise both the first load and the mtime-cached raw clone path.
			for attempt := 1; attempt <= 2; attempt++ {
				served, err := source.Summary(context.Background())
				if err != nil {
					t.Logf("attempt %d rejected during load", attempt)
					break
				}
				if err := normalizeServedSummary(&served, now); err != nil {
					t.Fatal(err)
				}
				if served.DashboardAggregate != nil {
					t.Fatalf("attempt %d normalization kept aggregate from raw invalid evidence: %+v", attempt, served.DashboardAggregate)
				}
				if figures, err := SpecSweepDashboardFigures(served, now); err == nil || figures != nil {
					t.Fatalf("attempt %d raw invalid evidence exposed figures after normalization: %+v err=%v", attempt, figures, err)
				}
			}
			for attempt := 1; attempt <= 2; attempt++ {
				rec := serveCoverageDashboard(t, source, "/datapan/")
				if rec.Code != 200 || strings.Contains(rec.Body.String(), "96 / 100") {
					t.Fatalf("attempt %d raw invalid evidence reached public dashboard: status=%d", attempt, rec.Code)
				}
			}
		})
	}
}

func TestDashboardAggregateReconcilesProbeClaimsAgainstEntries(t *testing.T) {
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	good := dashboardFixtureReport(t, now, 94)
	if _, err := BuildSpecSweepDashboardAggregate(good.Summary, good.Entries); err != nil {
		t.Fatalf("control: valid probe evidence rejected: %v", err)
	}
	executed := dashboardExecutedProbeReport(t, now)
	if executed.Summary.ReprobeSummary.Attempted != 3 || executed.Summary.ReprobeSummary.NoResponse != 1 {
		t.Fatalf("control: executed probe fixture changed: %+v", executed.Summary.ReprobeSummary)
	}
	if _, err := BuildSpecSweepDashboardAggregate(executed.Summary, executed.Entries); err != nil {
		t.Fatalf("executed class-none attempt must remain reconcilable: %v", err)
	}

	noProbeEntries := []DatasetSpecInput{dashboardEntry("data_go_kr:1", "hourly", now.Add(-10*time.Minute), 1)}
	noProbeLiveness := map[string]DatasetLiveObservation{
		"data_go_kr:1": {Present: true, Status: LivenessStatusOperational},
	}
	noProbe := RunSpecSweepWithInputs(
		dashboardInventory(now, noProbeEntries), nil, noProbeLiveness,
		SpecSweepCanarySummary{Total: 10, Operational: 10}, nil, 5, nil,
		RetryPolicy{MaxRetries: 0}, nil, now, time.Millisecond, 1, SpecAutomationScheduled,
		dashboardCompleteInputs(now),
	)
	if noProbe.Summary.ReprobeSummary.Attempted != 0 {
		t.Fatalf("control: no-probe fixture has attempts: %+v", noProbe.Summary.ReprobeSummary)
	}

	cases := []struct {
		name   string
		mutate func(*SpecSweepDocument)
	}{
		{"attempted_claim_without_entry", func(d *SpecSweepDocument) {
			d.ReprobeSummary.Attempted = 1
			d.ReprobeSummary.KeyRequired = 1
			d.Metrics.LiveReprobeScopeCount = 1
			d.Metrics.LiveReprobeScopePct = roundPct2(1, d.TotalDatasets)
			d.DirectRecheck.Performed = true
			d.DirectRecheck.Status = DirectRecheckPerformed
			d.DirectRecheck.NoDirectRecheckReason = ""
			d.DirectRecheck.MissingAuthorizationCount = 1
		}},
		{"classified_claim_without_entry", func(d *SpecSweepDocument) {
			d.ReprobeSummary.NoResponse = 1
		}},
		{"direct_recheck_claim_without_attempt", func(d *SpecSweepDocument) {
			d.DirectRecheck.Performed = true
			d.DirectRecheck.Status = DirectRecheckPerformed
			d.DirectRecheck.NoDirectRecheckReason = ""
		}},
		{"scope_claim_without_attempt", func(d *SpecSweepDocument) {
			d.Metrics.LiveReprobeScopeCount = 1
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			doc := cloneSpecSweepDocument(noProbe.Summary)
			tc.mutate(&doc)
			if _, err := BuildSpecSweepDashboardAggregate(doc, noProbe.Entries); err == nil {
				t.Fatal("unsupported probe claim built a dashboard aggregate")
			}
		})
	}
}

func TestSpecSweepInventoryIdentityAndProducerEntriesDigest(t *testing.T) {
	now := time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)
	inventory := dashboardInventory(now, []DatasetSpecInput{
		dashboardEntry("data_go_kr:1", "hourly", now.Add(-10*time.Minute), 1),
		{ID: "data_go_kr:candidate", Source: "data_go_kr", Status: "candidate"},
		{ID: "data_go_kr:excluded", Source: "data_go_kr", Status: "active", SweepEligibility: "excluded_candidate"},
		dashboardEntry("data_go_kr:2", "hourly", now.Add(-10*time.Minute), 1),
	})
	liveness := map[string]DatasetLiveObservation{
		"data_go_kr:1": {Present: true, Status: LivenessStatusOperational},
		"data_go_kr:2": {Present: true, Status: LivenessStatusOperational},
	}
	report := RunSpecSweepWithInputs(
		inventory, nil, liveness,
		SpecSweepCanarySummary{Total: 10, Operational: 10}, nil, 5, nil,
		RetryPolicy{MaxRetries: 0}, nil, now, time.Millisecond, 1, SpecAutomationScheduled,
		dashboardCompleteInputs(now),
	)
	if len(report.Entries) != 2 || report.Summary.TotalDatasets != 2 {
		t.Fatalf("eligible inventory filter mismatch: entries=%d total=%d", len(report.Entries), report.Summary.TotalDatasets)
	}
	if err := ValidateSpecSweepInventoryEntries(report.Summary, inventory, report.Entries); err != nil {
		t.Fatalf("exact eligible inventory identities rejected: %v", err)
	}
	encoded, err := EncodeSpecSweepEntriesNDJSON(report.Entries)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(encoded)
	if report.Summary.EntriesSHA256 != hex.EncodeToString(sum[:]) {
		t.Fatalf("summary entries_sha256 does not bind producer NDJSON bytes: %q", report.Summary.EntriesSHA256)
	}

	foreign := append([]DatasetSweepResult(nil), report.Entries...)
	foreign[0].DatasetID = "data_go_kr:foreign"
	if err := ValidateSpecSweepInventoryEntries(report.Summary, inventory, foreign); err == nil {
		t.Fatal("foreign dataset identity accepted against pinned inventory")
	}
	missing := append([]DatasetSweepResult(nil), report.Entries...)
	if err := ValidateSpecSweepInventoryEntries(report.Summary, inventory, missing[:1]); err == nil {
		t.Fatal("missing eligible dataset identity accepted against pinned inventory")
	}
	mismatched := inventory
	mismatched.GeneratedAt = now.Add(-time.Hour).UTC().Format(time.RFC3339)
	if err := ValidateSpecSweepInventoryEntries(report.Summary, mismatched, report.Entries); err == nil {
		t.Fatal("mismatched inventory generation accepted")
	}
}
