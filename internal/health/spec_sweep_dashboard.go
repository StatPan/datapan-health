package health

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"
)

// EncodeSpecSweepEntriesNDJSON is the single producer encoder for private
// per-dataset NDJSON entries. The summary digest is computed over these exact
// bytes and candidates verify the on-disk entries file against that digest.
func EncodeSpecSweepEntriesNDJSON(entries []DatasetSweepResult) ([]byte, error) {
	var buf bytes.Buffer
	for _, item := range entries {
		line, err := json.Marshal(item)
		if err != nil {
			return nil, fmt.Errorf("marshaling entry: %w", err)
		}
		buf.Write(line)
		buf.WriteByte('\n')
	}
	return buf.Bytes(), nil
}

// SpecSweepEntriesSHA256 returns the digest of the exact NDJSON bytes the
// producer writes for the entries of one sweep generation.
func SpecSweepEntriesSHA256(entries []DatasetSweepResult) (string, error) {
	data, err := EncodeSpecSweepEntriesNDJSON(entries)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}

const SpecSweepProbeStatusNotMeasured = "not_measured"

// SpecSweepConfirmedAggregate is the confirmed coverage card: confirmed
// healthy + confirmed stalled over the judgeable population (all eligible
// datasets excluding unregistered/not-target and provisional estimates).
// Provisional estimates are reported separately as ProvisionalExcluded.
type SpecSweepConfirmedAggregate struct {
	Numerator           int     `json:"numerator"`
	Denominator         int     `json:"denominator"`
	RatePct             float64 `json:"rate_pct"`
	ProvisionalExcluded int     `json:"provisional_excluded"`
}

// SpecSweepRemainingWorkAggregate keeps direct-blocked work and provisional
// estimates separate; unregistered/not-target items are not work and are
// reported separately on the aggregate.
type SpecSweepRemainingWorkAggregate struct {
	Total               int `json:"total"`
	DirectBlocked       int `json:"direct_blocked"`
	ProvisionalEstimate int `json:"provisional_estimate"`
}

// SpecSweepProbeAggregate keeps actual executed re-probe attempts separate
// from contradiction findings. No executed outcome is treated as a proven
// contradiction against a prior verdict because that comparison does not
// exist; Counterexamples is always nil (JSON null) and DiscoveryStatus is
// always not_measured, regardless of attempts. Preflight URL defects never
// executed an HTTP probe and stay separate from attempts.
type SpecSweepProbeAggregate struct {
	Attempts            int    `json:"attempts"`
	Counterexamples     *int   `json:"counterexamples"`
	DiscoveryStatus     string `json:"discovery_status"`
	PreflightURLDefects int    `json:"preflight_url_defects"`
}

// SpecSweepDashboardAggregate is the generation-stamped dashboard aggregate
// embedded in datapan.health-spec-sweep.v1. It is derived from the summary
// fields at generation time (never by per-request NDJSON scans) and can only
// be obtained for display through SpecSweepDashboardFigures. It intentionally
// duplicates no free-text provenance: only the validated generated_at and
// source_registry_sha256 origin values.
type SpecSweepDashboardAggregate struct {
	GeneratedAt               string                          `json:"generated_at"`
	SourceRegistrySHA256      string                          `json:"source_registry_sha256"`
	Confirmed                 SpecSweepConfirmedAggregate     `json:"confirmed"`
	RemainingWork             SpecSweepRemainingWorkAggregate `json:"remaining_work"`
	UnregisteredNotTarget     int                             `json:"unregistered_not_target"`
	GateJudgedPopulation      int                             `json:"gate_judged_population"`
	GateConfirmedRatio        float64                         `json:"gate_confirmed_ratio"`
	FullCatalogConfirmedRatio float64                         `json:"full_catalog_confirmed_ratio"`
	Probes                    SpecSweepProbeAggregate         `json:"probes"`
}

func cloneSpecSweepDashboardAggregate(in *SpecSweepDashboardAggregate) *SpecSweepDashboardAggregate {
	if in == nil {
		return nil
	}
	out := *in
	return &out
}

// deriveSpecSweepDashboardAggregate is the single shared derivation used by
// both generation and serving validation. Existing summary/provisional
// breakdown fields are the source of truth; entry-level checks only verify
// that the actual entries agree with the partition, totals, and identities.
func deriveSpecSweepDashboardAggregate(doc SpecSweepDocument) (SpecSweepDashboardAggregate, error) {
	var out SpecSweepDashboardAggregate
	if doc.TotalDatasets <= 0 {
		return out, errors.New("dashboard aggregate requires total_datasets > 0")
	}
	vc := doc.VerdictCounts
	confirmed := vc.Healthy + vc.Stalled
	if confirmed < 0 || confirmed > doc.TotalDatasets {
		return out, errors.New("dashboard aggregate confirmed count is inconsistent with total_datasets")
	}
	unregistered := vc.UnregisteredNotTarget
	if unregistered < 0 || doc.UnregisteredNotTarget != unregistered {
		return out, errors.New("dashboard aggregate unregistered_not_target is inconsistent")
	}
	pb := doc.ProvisionalBreakdown
	provisionalEstimate := pb.InferredCadenceHealthy + pb.InferredCadenceStalled +
		pb.Fallback365dHealthy + pb.Fallback365dStalled
	directBlocked := pb.DegradedNotReprobedStalled + pb.SpecBrokenUnconfirmedStalled
	if provisionalEstimate < 0 || directBlocked < 0 ||
		doc.ProvisionalEstimate != provisionalEstimate || doc.DirectBlocked != directBlocked {
		return out, errors.New("dashboard aggregate provisional/direct-blocked partition is inconsistent")
	}
	if vc.ProvisionalHealthy+vc.ProvisionalStalled != provisionalEstimate+directBlocked {
		return out, errors.New("dashboard aggregate provisional breakdown does not reconcile with verdicts")
	}
	verdictSum := vc.Healthy + vc.Stalled + vc.MissingValue + vc.UnregisteredNotTarget + vc.ProvisionalHealthy + vc.ProvisionalStalled
	if verdictSum != doc.TotalDatasets {
		return out, errors.New("dashboard aggregate verdict counts do not reconcile with total_datasets")
	}
	gatePopulation := doc.TotalDatasets - unregistered - provisionalEstimate
	if gatePopulation < 0 || gatePopulation != confirmed+directBlocked+vc.MissingValue ||
		doc.GateJudgedPopulation != gatePopulation {
		return out, errors.New("dashboard aggregate gate population is inconsistent")
	}
	gateRatio := roundPct2(confirmed, gatePopulation)
	fullRatio := roundPct2(confirmed, doc.TotalDatasets)
	if !isFiniteFloat(doc.GateConfirmedRatio) || !isFiniteFloat(doc.FullCatalogConfirmedRatio) ||
		math.Abs(doc.GateConfirmedRatio-gateRatio) > 0.01 || math.Abs(doc.FullCatalogConfirmedRatio-fullRatio) > 0.01 {
		return out, errors.New("dashboard aggregate confirmed ratios are inconsistent")
	}
	mc := doc.MissingValueCauses
	if mc.NoOperationSpec != unregistered || mc.MissingUpdatedAt != 0 || mc.SweepNotLoaded != 0 ||
		mc.SourceCandidateNoMetadata != vc.MissingValue || vc.MissingValue != 0 {
		return out, errors.New("dashboard aggregate missing_value/unregistered causes are unclassified")
	}
	if doc.ReprobeSummary.Attempted < 0 || doc.ReprobeSummary.URLDefect < 0 {
		return out, errors.New("dashboard aggregate reprobe counts are negative")
	}
	return SpecSweepDashboardAggregate{
		GeneratedAt:          doc.GeneratedAt,
		SourceRegistrySHA256: doc.SourceRegistrySHA256,
		Confirmed: SpecSweepConfirmedAggregate{
			Numerator:           confirmed,
			Denominator:         gatePopulation,
			RatePct:             gateRatio,
			ProvisionalExcluded: provisionalEstimate,
		},
		RemainingWork: SpecSweepRemainingWorkAggregate{
			Total:               directBlocked + provisionalEstimate,
			DirectBlocked:       directBlocked,
			ProvisionalEstimate: provisionalEstimate,
		},
		UnregisteredNotTarget:     unregistered,
		GateJudgedPopulation:      gatePopulation,
		GateConfirmedRatio:        gateRatio,
		FullCatalogConfirmedRatio: fullRatio,
		Probes: SpecSweepProbeAggregate{
			Attempts:            doc.ReprobeSummary.Attempted,
			Counterexamples:     nil,
			DiscoveryStatus:     SpecSweepProbeStatusNotMeasured,
			PreflightURLDefects: doc.ReprobeSummary.URLDefect,
		},
	}, nil
}

func dashboardNoSpec(item DatasetSweepResult) bool {
	if item.MissingCause != nil {
		switch *item.MissingCause {
		case MissingCauseNoOperationSpec, MissingCauseSourceCandidateNoMetadata:
			return true
		}
	}
	if item.PrimaryDefect != nil && *item.PrimaryDefect == SpecDefectNoSpec {
		return true
	}
	for _, code := range item.DefectCodes {
		if code == SpecDefectNoSpec {
			return true
		}
	}
	switch item.PrimaryReason {
	case SpecDefectNoSpec, MissingCauseNoOperationSpec, MissingCauseSourceCandidateNoMetadata:
		return true
	}
	return false
}

// BuildSpecSweepDashboardAggregate derives the aggregate from the same sweep
// generation summary and verifies the essential entry facts: unique IDs,
// totals matching summary verdict counts, no_spec entries under their separate
// unregistered state, and a complete direct-blocked/provisional-estimate
// partition.
func BuildSpecSweepDashboardAggregate(doc SpecSweepDocument, entries []DatasetSweepResult) (SpecSweepDashboardAggregate, error) {
	derived, err := deriveSpecSweepDashboardAggregate(doc)
	if err != nil {
		return SpecSweepDashboardAggregate{}, err
	}
	if len(entries) != doc.TotalDatasets {
		return SpecSweepDashboardAggregate{}, fmt.Errorf("dashboard aggregate entries=%d != total_datasets=%d", len(entries), doc.TotalDatasets)
	}
	seen := make(map[string]bool, len(entries))
	var healthy, stalled, unregistered, provisionalHealthy, provisionalStalled, directBlocked, provisionalEstimate int
	for _, item := range entries {
		if item.DatasetID == "" || strings.TrimSpace(item.DatasetID) != item.DatasetID {
			return SpecSweepDashboardAggregate{}, errors.New("dashboard aggregate entry has an invalid dataset_id")
		}
		if seen[item.DatasetID] {
			return SpecSweepDashboardAggregate{}, fmt.Errorf("dashboard aggregate duplicate dataset_id %q", item.DatasetID)
		}
		seen[item.DatasetID] = true
		switch item.Verdict {
		case SpecVerdictHealthy, SpecVerdictStalled:
			if item.Provisional == item.Confirmed {
				return SpecSweepDashboardAggregate{}, fmt.Errorf("entry %s has inconsistent confirmed/provisional flags", item.DatasetID)
			}
			if item.Verdict == SpecVerdictHealthy {
				if item.Provisional {
					provisionalHealthy++
				} else {
					healthy++
				}
			} else if item.Provisional {
				provisionalStalled++
			} else {
				stalled++
			}
			if !item.Provisional {
				continue
			}
			if item.Verdict == SpecVerdictStalled && item.StalledBasis != nil &&
				(*item.StalledBasis == StalledBasisDegradedNotReprobe || *item.StalledBasis == StalledBasisSpecBrokenUnconfirmed) {
				directBlocked++
				continue
			}
			if item.CadenceSource == CadenceSourceInferred || item.CadenceSource == CadenceSourceDefaultFallback {
				provisionalEstimate++
				continue
			}
			return SpecSweepDashboardAggregate{}, fmt.Errorf("entry %s provisional estimate is unclassified", item.DatasetID)
		case SpecVerdictUnregisteredNotTarget:
			if item.Confirmed || item.Provisional {
				return SpecSweepDashboardAggregate{}, fmt.Errorf("entry %s unregistered_not_target cannot be confirmed or provisional", item.DatasetID)
			}
			if !dashboardNoSpec(item) {
				return SpecSweepDashboardAggregate{}, fmt.Errorf("entry %s unregistered_not_target lacks no_spec evidence", item.DatasetID)
			}
			unregistered++
		case SpecVerdictMissingValue:
			if item.Confirmed || item.Provisional {
				return SpecSweepDashboardAggregate{}, fmt.Errorf("entry %s missing_value cannot be confirmed or provisional", item.DatasetID)
			}
			if dashboardNoSpec(item) {
				return SpecSweepDashboardAggregate{}, fmt.Errorf("entry %s no_spec must use unregistered_not_target", item.DatasetID)
			}
			return SpecSweepDashboardAggregate{}, fmt.Errorf("entry %s missing_value work is unclassified", item.DatasetID)
		default:
			return SpecSweepDashboardAggregate{}, fmt.Errorf("entry %s has unclassified verdict %q", item.DatasetID, item.Verdict)
		}
	}
	vc := doc.VerdictCounts
	if healthy != vc.Healthy || stalled != vc.Stalled || unregistered != vc.UnregisteredNotTarget ||
		provisionalHealthy != vc.ProvisionalHealthy || provisionalStalled != vc.ProvisionalStalled {
		return SpecSweepDashboardAggregate{}, errors.New("dashboard aggregate entry totals do not match verdict_counts")
	}
	if directBlocked != derived.RemainingWork.DirectBlocked || provisionalEstimate != derived.RemainingWork.ProvisionalEstimate ||
		unregistered != derived.UnregisteredNotTarget {
		return SpecSweepDashboardAggregate{}, errors.New("dashboard aggregate entry partition does not match summary")
	}
	if err := reconcileSpecSweepProbeClaims(doc, entries); err != nil {
		return SpecSweepDashboardAggregate{}, err
	}
	return derived, nil
}

// reconcileSpecSweepProbeClaims verifies summary probe, direct-recheck, and
// metric claims against the actual executed attempt evidence stored on the
// private entries. It never trusts request intent or summary-only assertions.
func reconcileSpecSweepProbeClaims(doc SpecSweepDocument, entries []DatasetSweepResult) error {
	var attempted, keyRequired, requestBuildDefect, businessError, endpointHTMLRedirect int
	var schemaMismatch, probeBlocked, urlDefect, dnsError, noResponse int
	for _, item := range entries {
		if item.ReprobeClass == ReprobeClassURLDefect {
			urlDefect++
			if item.ReprobeAttempted {
				return fmt.Errorf("entry %s recorded an executed attempt with url_defect class", item.DatasetID)
			}
		}
		if !item.ReprobeAttempted {
			continue
		}
		attempted++
		switch item.ReprobeClass {
		case ReprobeClassKeyRequired:
			keyRequired++
		case ReprobeClassRequestBuildDefect:
			requestBuildDefect++
		case ReprobeClassBusinessError:
			businessError++
		case ReprobeClassEndpointHTMLRedirect:
			endpointHTMLRedirect++
		case ReprobeClassSchemaMismatch:
			schemaMismatch++
		case ReprobeClassProbeBlocked:
			probeBlocked++
		case ReprobeClassDNSError:
			dnsError++
		case ReprobeClassNoResponse:
			noResponse++
		case ReprobeClassNone, "":
		default:
			return fmt.Errorf("entry %s has unsupported reprobe_class %q", item.DatasetID, item.ReprobeClass)
		}
	}
	rs := doc.ReprobeSummary
	checks := []struct {
		name     string
		summary  int
		observed int
	}{
		{"attempted", rs.Attempted, attempted},
		{"key_required", rs.KeyRequired, keyRequired},
		{"request_build_defect", rs.RequestBuildDefect, requestBuildDefect},
		{"business_error", rs.BusinessError, businessError},
		{"endpoint_html_redirect", rs.EndpointHTMLRedirect, endpointHTMLRedirect},
		{"schema_mismatch", rs.SchemaMismatch, schemaMismatch},
		{"probe_blocked", rs.ProbeBlocked, probeBlocked},
		{"url_defect", rs.URLDefect, urlDefect},
		{"dns_error", rs.DNSError, dnsError},
		{"no_response", rs.NoResponse, noResponse},
	}
	for _, check := range checks {
		if check.summary != check.observed {
			return fmt.Errorf("reprobe_summary.%s=%d != entries_%s=%d", check.name, check.summary, check.name, check.observed)
		}
	}
	if doc.Metrics.LiveReprobeScopeCount != attempted {
		return fmt.Errorf("metrics.live_reprobe_scope_count=%d != entries_attempted=%d", doc.Metrics.LiveReprobeScopeCount, attempted)
	}
	performed := attempted > 0
	if doc.DirectRecheck.Performed != performed {
		return fmt.Errorf("direct_recheck.performed=%t != entries_attempted>0 (%t)", doc.DirectRecheck.Performed, performed)
	}
	if performed {
		if doc.DirectRecheck.Status != DirectRecheckPerformed || doc.DirectRecheck.NoDirectRecheckReason != "" {
			return fmt.Errorf("direct_recheck status/reason contradicts executed attempts")
		}
	} else if doc.DirectRecheck.Status != DirectRecheckNotPerformed ||
		!knownDirectRecheckReasons[doc.DirectRecheck.NoDirectRecheckReason] {
		return fmt.Errorf("direct_recheck status/reason contradicts absent executed attempts")
	}
	if doc.DirectRecheck.MissingAuthorizationCount != rs.KeyRequired {
		return fmt.Errorf("direct_recheck.missing_authorization_count=%d != reprobe_summary.key_required=%d",
			doc.DirectRecheck.MissingAuthorizationCount, rs.KeyRequired)
	}
	return nil
}

// ValidateSpecSweepInventoryEntries verifies that private entries cover
// exactly the sweep-eligible dataset identities of the pinned inventory and
// that the inventory generation metadata belongs to the same sweep summary.
func ValidateSpecSweepInventoryEntries(doc SpecSweepDocument, inventory SpecSweepInventory, entries []DatasetSweepResult) error {
	if strings.TrimSpace(inventory.GeneratedAt) != doc.InventoryGeneratedAt ||
		strings.TrimSpace(inventory.SourceRegistrySHA256) != doc.SourceRegistrySHA256 {
		return errors.New("pinned inventory generation does not match sweep summary")
	}
	eligible := sweepEligibleEntries(inventory.Entries)
	expected := make(map[string]DatasetSpecInput, len(eligible))
	for _, item := range eligible {
		id := strings.TrimSpace(item.ID)
		if id == "" {
			return errors.New("pinned inventory has an eligible entry with an empty dataset_id")
		}
		if _, exists := expected[id]; exists {
			return fmt.Errorf("pinned inventory has duplicate eligible dataset_id %q", id)
		}
		expected[id] = item
	}
	seen := make(map[string]bool, len(entries))
	for _, item := range entries {
		inventoryItem, ok := expected[item.DatasetID]
		if !ok {
			return fmt.Errorf("entries dataset_id %q is not eligible in pinned inventory", item.DatasetID)
		}
		if seen[item.DatasetID] {
			return fmt.Errorf("entries contain duplicate dataset_id %q", item.DatasetID)
		}
		seen[item.DatasetID] = true
		if item.Verdict == SpecVerdictUnregisteredNotTarget && inventoryItem.OperationsCount > 0 {
			return fmt.Errorf("entries dataset_id %q is unregistered_not_target but inventory has operations_count=%d", item.DatasetID, inventoryItem.OperationsCount)
		}
	}
	if len(seen) != len(expected) {
		for _, item := range eligible {
			id := strings.TrimSpace(item.ID)
			if !seen[id] {
				return fmt.Errorf("pinned inventory eligible dataset_id %q is missing from entries", id)
			}
		}
	}
	return nil
}

// ErrSpecSweepDefaultGate marks a policy failure after evidence integrity checks.
var ErrSpecSweepDefaultGate = errors.New("default spec sweep gate failed")

// ValidateSpecSweepDeliveryEvidence verifies that a summary carries valid,
// fresh, complete delivery evidence from one generation and matches the shared
// aggregate derivation. It requires both liveness and dependency evidence,
// rejects legacy/missing/mixed/future/stale/invalid provenance, and reuses
// EvaluateSpecSweepGate (default >=95% unrounded confirmed gate) rather than
// duplicating source or re-probe checks.
func ValidateSpecSweepDeliveryEvidence(doc SpecSweepDocument, now time.Time) error {
	if doc.DashboardAggregate == nil {
		return errors.New("dashboard aggregate is missing (legacy or unavailable evidence)")
	}
	if now.IsZero() {
		return errors.New("delivery validation time is zero")
	}
	nowUTC := now.UTC()
	if strings.TrimSpace(doc.GeneratedAt) != doc.GeneratedAt {
		return errors.New("spec sweep generated_at contains surrounding whitespace")
	}
	generatedAt, err := time.Parse(time.RFC3339Nano, doc.GeneratedAt)
	if err != nil || generatedAt.IsZero() {
		return errors.New("spec sweep generated_at is invalid")
	}
	if generatedAt.After(nowUTC.Add(5 * time.Minute)) {
		return errors.New("spec sweep generated_at is in the future")
	}
	if nowUTC.Sub(generatedAt) > maxSpecSweepSummaryAge {
		return errors.New("spec sweep summary is stale")
	}
	if doc.Stale || doc.StaleReason != "" {
		return fmt.Errorf("spec sweep summary is stale: %s", doc.StaleReason)
	}
	if !sha256HexPattern.MatchString(doc.SourceRegistrySHA256) {
		return errors.New("spec sweep source_registry_sha256 is invalid")
	}
	if !sha256HexPattern.MatchString(doc.EntriesSHA256) {
		return errors.New("spec sweep entries_sha256 is invalid")
	}
	if doc.Provenance.SweptAt != doc.GeneratedAt {
		return errors.New("spec sweep provenance swept_at does not match generated_at")
	}
	if doc.InventoryGeneratedAt == "" || sanitizeServedTimestamp(doc.InventoryGeneratedAt, nowUTC) != doc.InventoryGeneratedAt {
		return errors.New("spec sweep inventory_generated_at is invalid")
	}
	prov := doc.Provenance
	if prov.InventoryGeneratedAt != doc.InventoryGeneratedAt ||
		(prov.InventoryCommitSHA != "" && !commitHexPattern.MatchString(prov.InventoryCommitSHA)) ||
		!sha256HexPattern.MatchString(prov.InventoryFileSHA256) ||
		prov.InventoryFilePath == "" || sanitizeServedInventoryPath(prov.InventoryFilePath) != prov.InventoryFilePath {
		return errors.New("spec sweep provenance is invalid")
	}

	ic := doc.InputCompleteness
	if ic == nil || ic.Status != InputStatusComplete {
		return errors.New("spec sweep input_completeness is not complete")
	}
	if !ic.LivenessRequested || !ic.LivenessComplete || ic.LivenessPages < 1 {
		return errors.New("spec sweep liveness evidence is missing or incomplete")
	}
	if !ic.DependenciesRequested || !ic.DependenciesComplete {
		return errors.New("spec sweep dependency evidence is missing or incomplete")
	}
	first, firstErr := time.Parse(time.RFC3339Nano, ic.LivenessGeneratedAtFirst)
	last, lastErr := time.Parse(time.RFC3339Nano, ic.LivenessGeneratedAtLast)
	if firstErr != nil || lastErr != nil || first.IsZero() || last.IsZero() {
		return errors.New("spec sweep liveness timestamps are missing or invalid")
	}
	if ic.LivenessGeneratedAtFirst != ic.LivenessGeneratedAtLast || !ic.LivenessGeneratedAtConsistent {
		return errors.New("spec sweep liveness timestamps are mixed")
	}
	if first.After(nowUTC.Add(5*time.Minute)) || last.After(nowUTC.Add(5*time.Minute)) {
		return errors.New("spec sweep liveness timestamps are in the future")
	}
	if nowUTC.Sub(first) > maxSpecSweepSummaryAge || nowUTC.Sub(last) > maxSpecSweepSummaryAge {
		return errors.New("spec sweep liveness input is stale")
	}

	expected, err := deriveSpecSweepDashboardAggregate(doc)
	if err != nil {
		return err
	}
	agg := doc.DashboardAggregate
	if agg.GeneratedAt != expected.GeneratedAt || agg.SourceRegistrySHA256 != expected.SourceRegistrySHA256 ||
		agg.Confirmed != expected.Confirmed || agg.RemainingWork != expected.RemainingWork ||
		agg.UnregisteredNotTarget != expected.UnregisteredNotTarget ||
		agg.GateJudgedPopulation != expected.GateJudgedPopulation ||
		agg.GateConfirmedRatio != expected.GateConfirmedRatio ||
		agg.FullCatalogConfirmedRatio != expected.FullCatalogConfirmedRatio {
		return errors.New("dashboard aggregate does not match the current summary generation")
	}
	if agg.Probes.Attempts != expected.Probes.Attempts ||
		agg.Probes.PreflightURLDefects != expected.Probes.PreflightURLDefects ||
		agg.Probes.DiscoveryStatus != SpecSweepProbeStatusNotMeasured ||
		agg.Probes.Counterexamples != nil {
		return errors.New("dashboard aggregate probe evidence does not match the current summary")
	}
	if gate := EvaluateSpecSweepGate(doc, DefaultSpecSweepGatePolicy()); !gate.Passed {
		return fmt.Errorf("%w: %s", ErrSpecSweepDefaultGate, strings.Join(gate.FailedChecks, "; "))
	}
	return nil
}

// SpecSweepDashboardFigures returns a validated copy of the dashboard
// aggregate, or nil and an error when evidence is missing, legacy, stale,
// incomplete, below threshold, or inconsistent.
func SpecSweepDashboardFigures(doc SpecSweepDocument, now time.Time) (*SpecSweepDashboardAggregate, error) {
	if err := ValidateSpecSweepDeliveryEvidence(doc, now); err != nil {
		return nil, err
	}
	return cloneSpecSweepDashboardAggregate(doc.DashboardAggregate), nil
}
