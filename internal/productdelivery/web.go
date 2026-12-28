package productdelivery

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"reflect"
	"sort"
	"strings"
	"time"
)

type catalogSummary struct {
	TotalDatasets        *int           `json:"total_datasets"`
	LiveDatasets         *int           `json:"live_datasets"`
	Deleted404           *int           `json:"deleted_404"`
	ZoneBHostedEligible  *int           `json:"zone_b_hosted_eligible"`
	ByoLocalOnly         *int           `json:"byo_local_only"`
	ByDistributionPolicy map[string]int `json:"by_distribution_policy"`
	ByAPIType            map[string]int `json:"by_api_type"`
	ByCategory           map[string]int `json:"by_category"`
}

type catalogSlice struct {
	Kind  string `json:"kind"`
	Limit *int   `json:"limit"`
	Count *int   `json:"count"`
}

type catalogRights struct {
	FetchStatus      string `json:"fetch_status"`
	LicenseCode      string `json:"license_code"`
	CommercialOK     *bool  `json:"commercial_ok"`
	DerivativeOK     *bool  `json:"derivative_ok"`
	ThirdPartyRights *bool  `json:"third_party_rights"`
	IsFree           *bool  `json:"is_free"`
}

type catalogDataset struct {
	ID                 string        `json:"id"`
	DistributionPolicy string        `json:"distribution_policy"`
	AvailableZones     []string      `json:"available_zones"`
	Rights             catalogRights `json:"rights"`
}

type catalogSnapshot struct {
	SchemaVersion           string           `json:"schema_version"`
	GeneratedAt             string           `json:"generated_at"`
	SourceRightsGeneratedAt *string          `json:"source_rights_generated_at"`
	FullCatalogSummary      *catalogSummary  `json:"full_catalog_summary"`
	Summary                 *catalogSummary  `json:"summary"`
	Slice                   *catalogSlice    `json:"slice"`
	Datasets                []catalogDataset `json:"datasets"`
}

type parsedCatalog struct {
	rightsDate  time.Time
	generatedAt time.Time
	summary     catalogSummary
	slice       *catalogSlice
	datasets    map[string]catalogDataset
	sliceCount  int
	hasSlice    bool
}

func CheckWeb(ctx context.Context, config WebConfig, now time.Time) Result {
	_ = now
	definition := checkDefinition{source: SourceWeb, target: TargetWeb}
	timeout := time.Duration(config.RequestTimeoutSeconds) * time.Second

	approvedResponse := fetchRaw(ctx, config.ApprovedCatalogURL, timeout, MaxHTTPBodyBytes)
	if approvedResponse.err {
		return observationFailure(definition, "web_approved_catalog_lookup_failed")
	}
	if approvedResponse.status != 200 {
		return observationFailure(definition, "web_approved_catalog_lookup_failed")
	}
	approved, ok := parseCatalogSnapshot(approvedResponse.body)
	if !ok {
		return observationFailure(definition, "web_approved_catalog_invalid")
	}

	publicResponse := fetchRaw(ctx, config.PublicCatalogURL, timeout, MaxHTTPBodyBytes)
	if publicResponse.err {
		return observationFailure(definition, "web_public_catalog_lookup_failed")
	}
	if publicResponse.status != 200 {
		return observationFailure(definition, "web_public_catalog_lookup_failed")
	}
	public, ok := parseCatalogSnapshot(publicResponse.body)
	if !ok {
		return observationFailure(definition, "web_public_catalog_invalid")
	}

	reasons := make([]string, 0, 5)
	if public.rightsDate.Before(approved.rightsDate) {
		reasons = append(reasons, "web_snapshot_lag")
	} else if public.rightsDate.After(approved.rightsDate) {
		reasons = append(reasons, "web_snapshot_ahead")
	}
	if public.generatedAt.Before(approved.generatedAt) && !containsString(reasons, "web_snapshot_lag") {
		reasons = append(reasons, "web_snapshot_lag")
	}
	if !reflect.DeepEqual(public.summary, approved.summary) {
		reasons = append(reasons, "web_count_mismatch")
	}
	if approved.slice != nil && public.slice != nil {
		if approved.slice.Kind != public.slice.Kind || !equalOptionalInt(approved.slice.Limit, public.slice.Limit) || !equalOptionalInt(approved.slice.Count, public.slice.Count) {
			reasons = append(reasons, "web_count_mismatch")
		}
	}
	if (len(public.datasets) == 0 && len(approved.datasets) > 0) || !catalogDatasetsMatch(public.datasets, approved.datasets) {
		reasons = append(reasons, "web_rights_mismatch")
	}
	if len(reasons) == 0 {
		return Result{
			Source:         definition.source,
			Target:         definition.target,
			State:          StateOK,
			Reason:         "web_readback_matches_approved_canonical",
			Detail:         "provided public catalog readback matches approved canonical",
			MatchConfirmed: true,
		}
	}
	reasons = uniqueStrings(reasons)
	return Result{
		Source:   definition.source,
		Target:   definition.target,
		State:    StateMismatch,
		Reason:   strings.Join(reasons, ","),
		Severity: SeverityWARN,
		Detail:   "mismatch: " + strings.Join(reasons, ", "),
	}
}

func parseCatalogSnapshot(raw []byte) (parsedCatalog, bool) {
	var snapshot catalogSnapshot
	decoder := json.NewDecoder(bytes.NewReader(raw))
	if err := decoder.Decode(&snapshot); err != nil || decoder.Decode(new(any)) != io.EOF {
		return parsedCatalog{}, false
	}
	if snapshot.SchemaVersion != WebCatalogSchemaVersion {
		return parsedCatalog{}, false
	}
	generatedAt, err := time.Parse(time.RFC3339, snapshot.GeneratedAt)
	if err != nil {
		return parsedCatalog{}, false
	}
	rightsDate := generatedAt
	if snapshot.SourceRightsGeneratedAt != nil && strings.TrimSpace(*snapshot.SourceRightsGeneratedAt) != "" {
		parsed, err := time.Parse(time.RFC3339, *snapshot.SourceRightsGeneratedAt)
		if err != nil {
			return parsedCatalog{}, false
		}
		rightsDate = parsed
	}
	summary := snapshot.FullCatalogSummary
	if summary == nil {
		summary = snapshot.Summary
	}
	if !validCatalogSummary(summary) {
		return parsedCatalog{}, false
	}
	datasets := make(map[string]catalogDataset, len(snapshot.Datasets))
	for _, dataset := range snapshot.Datasets {
		if strings.TrimSpace(dataset.ID) == "" || dataset.Rights.FetchStatus == "" || dataset.Rights.LicenseCode == "" {
			return parsedCatalog{}, false
		}
		if _, duplicate := datasets[dataset.ID]; duplicate {
			return parsedCatalog{}, false
		}
		dataset.AvailableZones = sortedCopy(dataset.AvailableZones)
		datasets[dataset.ID] = dataset
	}
	parsed := parsedCatalog{
		rightsDate:  rightsDate.UTC(),
		generatedAt: generatedAt.UTC(),
		summary:     *summary,
		slice:       snapshot.Slice,
		datasets:    datasets,
	}
	if snapshot.Slice != nil {
		if snapshot.Slice.Kind == "" || snapshot.Slice.Limit == nil || snapshot.Slice.Count == nil || *snapshot.Slice.Limit < 0 || *snapshot.Slice.Count < 0 || *snapshot.Slice.Limit > 1000000 || *snapshot.Slice.Count > 1000000 {
			return parsedCatalog{}, false
		}
		if *snapshot.Slice.Count != len(snapshot.Datasets) {
			return parsedCatalog{}, false
		}
	}
	return parsed, true
}

func validCatalogSummary(summary *catalogSummary) bool {
	if summary == nil || summary.TotalDatasets == nil || summary.LiveDatasets == nil || summary.Deleted404 == nil || summary.ZoneBHostedEligible == nil || summary.ByoLocalOnly == nil {
		return false
	}
	for _, value := range []*int{summary.TotalDatasets, summary.LiveDatasets, summary.Deleted404, summary.ZoneBHostedEligible, summary.ByoLocalOnly} {
		if *value < 0 {
			return false
		}
	}
	for _, counts := range []map[string]int{summary.ByDistributionPolicy, summary.ByAPIType, summary.ByCategory} {
		if counts == nil {
			return false
		}
		for key, value := range counts {
			if key == "" || value < 0 {
				return false
			}
		}
	}
	return true
}

func catalogDatasetsMatch(public, approved map[string]catalogDataset) bool {
	for id, publicDataset := range public {
		approvedDataset, ok := approved[id]
		if !ok || !reflect.DeepEqual(publicDataset, approvedDataset) {
			return false
		}
	}
	return true
}

func equalOptionalInt(left, right *int) bool {
	if left == nil || right == nil {
		return left == right
	}
	return *left == *right
}

func sortedCopy(values []string) []string {
	result := append([]string(nil), values...)
	sort.Strings(result)
	return result
}

func containsString(values []string, target string) bool {
	for _, value := range values {
		if value == target {
			return true
		}
	}
	return false
}

func uniqueStrings(values []string) []string {
	seen := make(map[string]bool, len(values))
	result := make([]string, 0, len(values))
	for _, value := range values {
		if !seen[value] {
			seen[value] = true
			result = append(result, value)
		}
	}
	return result
}

func observationFailure(definition checkDefinition, reason string) Result {
	return Result{
		Source:   definition.source,
		Target:   definition.target,
		State:    StateObservationFailed,
		Reason:   reason,
		Severity: SeverityWARN,
		Detail:   "observation failed: " + reason,
	}
}
