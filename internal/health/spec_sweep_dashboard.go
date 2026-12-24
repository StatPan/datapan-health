package health

import (
	"errors"
	"fmt"
	"strings"
	"time"
)

const SpecSweepProbeStatusNotMeasured = "not_measured"

// SpecSweepConfirmedAggregate is the confirmed coverage card: confirmed
// healthy + confirmed stalled over all eligible datasets, excluding provisional
// estimates (reported separately as ProvisionalExcluded).
type SpecSweepConfirmedAggregate struct {
	Numerator           int     `json:"numerator"`
	Denominator         int     `json:"denominator"`
	RatePct             float64 `json:"rate_pct"`
	ProvisionalExcluded int     `json:"provisional_excluded"`
}

// SpecSweepRemainingWorkAggregate partitions every unconfirmed eligible item
// into work needing direct source verification versus work gathering internal
// evidence first. These are work counts, never health statuses.
type SpecSweepRemainingWorkAggregate struct {
	Total                 int `json:"total"`
	DirectBlocked         int `json:"direct_blocked"`
	InternalEvidenceFirst int `json:"internal_evidence_first"`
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
	GeneratedAt          string                          `json:"generated_at"`
	SourceRegistrySHA256 string                          `json:"source_registry_sha256"`
	Confirmed            SpecSweepConfirmedAggregate     `json:"confirmed"`
	RemainingWork        SpecSweepRemainingWorkAggregate `json:"remaining_work"`
	Probes               SpecSweepProbeAggregate         `json:"probes"`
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
	pb := doc.ProvisionalBreakdown
	directBlocked := pb.DegradedNotReprobedStalled + pb.SpecBrokenUnconfirmedStalled
	internalFirst := pb.InferredCadenceHealthy + pb.InferredCadenceStalled +
		pb.Fallback365dHealthy + pb.Fallback365dStalled + vc.MissingValue
	remaining := doc.TotalDatasets - confirmed
	if directBlocked < 0 || internalFirst < 0 || directBlocked+internalFirst != remaining {
		return out, errors.New("dashboard aggregate remaining work partition is inconsistent")
	}
	mc := doc.MissingValueCauses
	if mc.MissingUpdatedAt != 0 || mc.SweepNotLoaded != 0 ||
		mc.NoOperationSpec+mc.SourceCandidateNoMetadata != vc.MissingValue {
		return out, errors.New("dashboard aggregate missing_value causes are unclassified")
	}
	if doc.ReprobeSummary.Attempted < 0 || doc.ReprobeSummary.URLDefect < 0 {
		return out, errors.New("dashboard aggregate reprobe counts are negative")
	}
	return SpecSweepDashboardAggregate{
		GeneratedAt:          doc.GeneratedAt,
		SourceRegistrySHA256: doc.SourceRegistrySHA256,
		Confirmed: SpecSweepConfirmedAggregate{
			Numerator:           confirmed,
			Denominator:         doc.TotalDatasets,
			RatePct:             roundPct2(confirmed, doc.TotalDatasets),
			ProvisionalExcluded: vc.ProvisionalHealthy + vc.ProvisionalStalled,
		},
		RemainingWork: SpecSweepRemainingWorkAggregate{
			Total:                 remaining,
			DirectBlocked:         directBlocked,
			InternalEvidenceFirst: internalFirst,
		},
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
// totals matching summary verdict counts, and a complete remaining-work
// partition into direct-blocked versus internal-evidence-first items.
func BuildSpecSweepDashboardAggregate(doc SpecSweepDocument, entries []DatasetSweepResult) (SpecSweepDashboardAggregate, error) {
	derived, err := deriveSpecSweepDashboardAggregate(doc)
	if err != nil {
		return SpecSweepDashboardAggregate{}, err
	}
	if len(entries) != doc.TotalDatasets {
		return SpecSweepDashboardAggregate{}, fmt.Errorf("dashboard aggregate entries=%d != total_datasets=%d", len(entries), doc.TotalDatasets)
	}
	seen := make(map[string]bool, len(entries))
	var healthy, stalled, missing, provisionalHealthy, provisionalStalled, directBlocked, internalFirst int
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
			if dashboardNoSpec(item) || item.CadenceSource == CadenceSourceInferred || item.CadenceSource == CadenceSourceDefaultFallback {
				internalFirst++
				continue
			}
			return SpecSweepDashboardAggregate{}, fmt.Errorf("entry %s remaining work is unclassified", item.DatasetID)
		case SpecVerdictMissingValue:
			if item.Confirmed || item.Provisional {
				return SpecSweepDashboardAggregate{}, fmt.Errorf("entry %s missing_value cannot be confirmed or provisional", item.DatasetID)
			}
			missing++
			if item.MissingCause != nil && *item.MissingCause != MissingCauseNoOperationSpec && *item.MissingCause != MissingCauseSourceCandidateNoMetadata {
				return SpecSweepDashboardAggregate{}, fmt.Errorf("entry %s missing_value cause is unclassified", item.DatasetID)
			}
			if dashboardNoSpec(item) {
				internalFirst++
				continue
			}
			return SpecSweepDashboardAggregate{}, fmt.Errorf("entry %s missing_value work is unclassified", item.DatasetID)
		default:
			return SpecSweepDashboardAggregate{}, fmt.Errorf("entry %s has unclassified verdict %q", item.DatasetID, item.Verdict)
		}
	}
	vc := doc.VerdictCounts
	if healthy != vc.Healthy || stalled != vc.Stalled || missing != vc.MissingValue ||
		provisionalHealthy != vc.ProvisionalHealthy || provisionalStalled != vc.ProvisionalStalled {
		return SpecSweepDashboardAggregate{}, errors.New("dashboard aggregate entry totals do not match verdict_counts")
	}
	if directBlocked != derived.RemainingWork.DirectBlocked || internalFirst != derived.RemainingWork.InternalEvidenceFirst {
		return SpecSweepDashboardAggregate{}, errors.New("dashboard aggregate entry partition does not match summary")
	}
	return derived, nil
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
		agg.Confirmed != expected.Confirmed || agg.RemainingWork != expected.RemainingWork {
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
