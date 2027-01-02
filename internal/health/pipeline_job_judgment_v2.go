package health

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"regexp"
	"sort"
	"strings"
	"time"
)

const (
	PipelineJobJudgmentSchemaVersionV2 = "datapan.job-judgment/v2"
	PipelineBaselineApprovalSchemaV1   = "datapan.prefect-baseline-approval.v1"

	v2ModeDate    = "date"
	v2ModeContent = "content"

	v2UnitDay       = "day"
	v2UnitMonth     = "month"
	v2UnitQuarter   = "quarter"
	v2UnitSixHour   = "six_hour"
	v2UnitTimestamp = "timestamp"

	v2CollectionComplete = "complete"
	v2CollectionPartial  = "partial"
	v2CollectionFailed   = "failed"

	v2ReasonPublicationWaiting  = "publication_waiting"
	v2ReasonPublicationOverdue  = "publication_overdue"
	v2ReasonDataDateRegressed   = "data_date_regressed"
	v2ReasonCollectionFailed    = "collection_failed"
	v2ReasonCollectionIncompat  = "collection_incomplete"
	v2ReasonRowCountSharpDrop   = "row_count_sharp_drop"
	v2ReasonRowCountDropUnknown = "row_count_drop_unknown"
)

var (
	v2MonthPattern    = regexp.MustCompile(`^[0-9]{4}-(0[1-9]|1[0-2])$`)
	v2QuarterPattern  = regexp.MustCompile(`^[0-9]{4}-Q[1-4]$`)
	v2SixHourPattern  = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}T(00|06|12|18):00:00Z$`)
	v2ExactDayPattern = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}$`)
)

type PipelineJobDateGroup struct {
	GroupKey                 string
	Mode                     string
	LastChangedAt            *string
	LastChangedAtBasis       string
	MaxDataDate              *string
	Unit                     string
	MaxDataDateBasis         string
	ExpectedMaxDate          *string
	ExpectedBasis            string
	ExpectedDueAt            *string
	ExpectedDueGraceSeconds  *int64
	ExpectedDueBasis         string
	NoChangeAllowanceSeconds *int64
	NoChangeAllowanceBasis   string
	ExcludedFutureCount      int64
	RawMaxDataDate           *string
	ContentHash              *string
	RowCount                 *int64
	InternalModifiedAt       *string
	ContentBasis             string
}

type PipelineBaselineApproval struct {
	Schema               string
	Decision             string
	Job                  string
	Slot                 string
	AsOf                 *string
	ApprovalSHA256       string
	ComparisonSHA256     string
	MaterialDigest       string
	TargetSnapshotSHA256 string
	Groups               []PipelineBaselineApprovalGroup
	raw                  map[string]any
	rawFields            map[string]json.RawMessage
	invalid              bool
}

type PipelineBaselineApprovalGroup struct {
	GroupKey                   string
	Mode                       string
	Unit                       *string
	PreviousMaxDataDate        *string
	CurrentMaxDataDate         *string
	ExpectedMaxDate            *string
	ExpectedBasis              string
	PreviousContentHash        *string
	CurrentContentHash         *string
	PreviousRowCount           *int64
	CurrentRowCount            *int64
	PreviousInternalModifiedAt *string
	CurrentInternalModifiedAt  *string
	LastChangedAt              *string
	LastChangedAtBasis         string
	NoChangeAllowanceSeconds   *int64
	NoChangeAllowanceBasis     string
	fields                     map[string]json.RawMessage
}

type pipelineJobV2DataWire struct {
	AsOf               *string                      `json:"as_of"`
	AsOfBasis          *string                      `json:"as_of_basis"`
	RowCount           *int64                       `json:"row_count"`
	ReferenceTimes     *[]string                    `json:"reference_times"`
	CollectionComplete *bool                        `json:"collection_complete"`
	CollectionStatus   *string                      `json:"collection_status"`
	RowCountSharpDrop  *bool                        `json:"row_count_sharp_drop"`
	RowCountDropBasis  *string                      `json:"row_count_drop_basis"`
	DateGroups         []pipelineJobV2DateGroupWire `json:"date_groups"`
}

type pipelineJobV2DateGroupWire struct {
	GroupKey                 *string `json:"group_key"`
	Mode                     *string `json:"mode"`
	LastChangedAt            *string `json:"last_changed_at"`
	LastChangedAtBasis       *string `json:"last_changed_at_basis"`
	MaxDataDate              *string `json:"max_data_date"`
	Unit                     *string `json:"unit"`
	MaxDataDateBasis         *string `json:"max_data_date_basis"`
	ExpectedMaxDate          *string `json:"expected_max_date"`
	ExpectedBasis            *string `json:"expected_basis"`
	ExpectedDueAt            *string `json:"expected_due_at"`
	ExpectedDueGraceSeconds  *int64  `json:"expected_due_grace_seconds"`
	ExpectedDueBasis         *string `json:"expected_due_basis"`
	NoChangeAllowanceSeconds *int64  `json:"no_change_allowance_seconds"`
	NoChangeAllowanceBasis   *string `json:"no_change_allowance_basis"`
	ExcludedFutureCount      *int64  `json:"excluded_future_count"`
	RawMaxDataDate           *string `json:"raw_max_data_date"`
	ContentHash              *string `json:"content_hash"`
	RowCount                 *int64  `json:"row_count"`
	InternalModifiedAt       *string `json:"internal_modified_at"`
	ContentBasis             *string `json:"content_basis"`
}

type pipelineJobJudgmentV2Wire struct {
	Schema           string                   `json:"schema"`
	JudgmentID       string                   `json:"judgment_id"`
	Job              string                   `json:"job"`
	FlowName         string                   `json:"flow_name"`
	DeploymentName   string                   `json:"deployment_name"`
	Domain           string                   `json:"domain"`
	Slot             string                   `json:"slot"`
	ObservedAt       string                   `json:"observed_at"`
	Verdict          *string                  `json:"verdict"`
	Execution        pipelineJobExecutionWire `json:"execution"`
	Storage          pipelineJobStorageWire   `json:"storage"`
	Data             pipelineJobV2DataWire    `json:"data"`
	Schedule         pipelineJobScheduleWire  `json:"schedule"`
	Validity         pipelineJobValidityWire  `json:"validity"`
	Failure          *pipelineJobFailureWire  `json:"failure"`
	Recovery         *pipelineJobRecoveryWire `json:"recovery"`
	BaselineApproval json.RawMessage          `json:"baseline_approval"`
}

func normalizeOptionalStringPtr(raw *string) string {
	if raw == nil {
		return ""
	}
	return strings.TrimSpace(*raw)
}

func copyOptionalString(raw *string) *string {
	if raw == nil {
		return nil
	}
	value := strings.TrimSpace(*raw)
	return &value
}

func copyOptionalTimeString(raw *string) *string {
	if raw == nil {
		return nil
	}
	trimmed := strings.TrimSpace(*raw)
	if trimmed == "" {
		return nil
	}
	return &trimmed
}

func isPipelineJobJudgmentSchemaV2(raw []byte) bool {
	var header struct {
		Schema string `json:"schema"`
	}
	if err := json.Unmarshal(raw, &header); err != nil {
		return false
	}
	return header.Schema == PipelineJobJudgmentSchemaVersionV2
}

func parsePipelineJobJudgmentV2JSON(raw []byte) (*PipelineJobJudgment, error) {
	if len(raw) == 0 || len(raw) > 128*1024 {
		return nil, pipelineJudgmentInvalid("invalid_size")
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var wire pipelineJobJudgmentV2Wire
	if err := dec.Decode(&wire); err != nil {
		return nil, pipelineJudgmentInvalid("invalid_json")
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, pipelineJudgmentInvalid("invalid_json")
	}
	if wire.Schema != PipelineJobJudgmentSchemaVersionV2 {
		return nil, pipelineJudgmentInvalid("invalid_schema")
	}
	if !pipelineJobIdentifierPattern.MatchString(wire.JudgmentID) {
		return nil, pipelineJudgmentInvalid("invalid_judgment_id")
	}
	if !pipelineJobNamePattern.MatchString(wire.Job) {
		return nil, pipelineJudgmentInvalid("invalid_job")
	}
	definition, knownJob := pipelineScheduledJobDefinitions[wire.Job]
	if !knownJob {
		return nil, pipelineJudgmentInvalid("unknown_job")
	}
	if !pipelineJobDomainPattern.MatchString(wire.Domain) || wire.Domain != definition.domain {
		return nil, pipelineJudgmentInvalid("invalid_domain")
	}
	if !pipelineJobIdentifierPattern.MatchString(wire.FlowName) || !pipelineJobIdentifierPattern.MatchString(wire.DeploymentName) {
		return nil, pipelineJudgmentInvalid("invalid_deployment_identity")
	}
	slotTime, err := parsePipelineJobSlot(wire.Slot)
	if err != nil {
		return nil, err
	}
	observedAt, ok := parsePipelineRFC3339UTC(wire.ObservedAt)
	if !ok {
		return nil, pipelineJudgmentInvalid("invalid_observed_at")
	}
	execution, err := parsePipelineJobExecutionWire(wire.Execution)
	if err != nil {
		return nil, err
	}
	storage, err := parsePipelineJobStorageWire(wire.Storage)
	if err != nil {
		return nil, err
	}
	schedule, err := parsePipelineJobScheduleWire(wire.Schedule)
	if err != nil {
		return nil, err
	}
	if err := validatePipelineJobScheduleAgainstRoster(definition, slotTime, schedule); err != nil {
		return nil, err
	}
	validity, err := parsePipelineJobValidityWire(wire.Validity)
	if err != nil {
		return nil, err
	}
	failure, err := parsePipelineJobFailureWire(wire.Failure, execution)
	if err != nil {
		return nil, err
	}
	recovery, err := parsePipelineJobRecoveryWire(wire.Recovery, execution, failure, slotTime)
	if err != nil {
		return nil, err
	}
	data, err := parsePipelineJobV2DataWire(wire.Data)
	if err != nil {
		return nil, err
	}
	var approval *PipelineBaselineApproval
	if len(wire.BaselineApproval) > 0 && strings.TrimSpace(string(wire.BaselineApproval)) != "null" {
		approval = parsePipelineBaselineApproval(wire.BaselineApproval)
	}
	return &PipelineJobJudgment{
		SchemaVersion:    PipelineJobJudgmentSchemaVersionV2,
		JudgmentID:       wire.JudgmentID,
		Job:              wire.Job,
		FlowName:         wire.FlowName,
		DeploymentName:   wire.DeploymentName,
		Domain:           wire.Domain,
		Slot:             wire.Slot,
		SlotTime:         slotTime,
		ObservedAt:       observedAt,
		DeclaredVerdict:  normalizeOptionalPipelineString(wire.Verdict),
		Execution:        execution,
		Storage:          storage,
		Data:             data,
		Schedule:         schedule,
		Validity:         validity,
		Failure:          failure,
		Recovery:         recovery,
		BaselineApproval: approval,
	}, nil
}

func parsePipelineJobV2DataWire(wire pipelineJobV2DataWire) (PipelineJobData, error) {
	asOf, err := parseOptionalPipelineDate(wire.AsOf)
	if err != nil {
		return PipelineJobData{}, err
	}
	basis := normalizeOptionalPipelineString(wire.AsOfBasis)
	if len(basis) > 128 {
		return PipelineJobData{}, pipelineJudgmentInvalid("invalid_data_as_of_basis")
	}
	if wire.RowCount != nil && *wire.RowCount < 0 {
		return PipelineJobData{}, pipelineJudgmentInvalid("invalid_data_row_count")
	}
	data := PipelineJobData{
		AsOf:               asOf,
		AsOfBasis:          basis,
		RowCount:           wire.RowCount,
		CollectionComplete: wire.CollectionComplete,
		CollectionStatus:   normalizeOptionalPipelineString(wire.CollectionStatus),
		RowCountSharpDrop:  wire.RowCountSharpDrop,
		RowCountDropBasis:  normalizeOptionalPipelineString(wire.RowCountDropBasis),
	}
	if wire.ReferenceTimes != nil {
		if len(*wire.ReferenceTimes) > 64 {
			return PipelineJobData{}, pipelineJudgmentInvalid("invalid_data_reference_times")
		}
		data.ReferenceTimesKnown = true
		seen := make(map[time.Time]bool, len(*wire.ReferenceTimes))
		for _, raw := range *wire.ReferenceTimes {
			parsed, ok := parsePipelineRFC3339UTC(raw)
			if !ok {
				return PipelineJobData{}, pipelineJudgmentInvalid("invalid_data_reference_times")
			}
			if seen[parsed] {
				return PipelineJobData{}, pipelineJudgmentInvalid("invalid_data_reference_times")
			}
			seen[parsed] = true
			data.ReferenceTimes = append(data.ReferenceTimes, parsed)
		}
	}
	for _, group := range wire.DateGroups {
		data.DateGroups = append(data.DateGroups, PipelineJobDateGroup{
			GroupKey:                 normalizeOptionalStringPtr(group.GroupKey),
			Mode:                     normalizeOptionalStringPtr(group.Mode),
			LastChangedAt:            copyOptionalTimeString(group.LastChangedAt),
			LastChangedAtBasis:       normalizeOptionalStringPtr(group.LastChangedAtBasis),
			MaxDataDate:              copyOptionalString(group.MaxDataDate),
			Unit:                     normalizeOptionalStringPtr(group.Unit),
			MaxDataDateBasis:         normalizeOptionalStringPtr(group.MaxDataDateBasis),
			ExpectedMaxDate:          copyOptionalString(group.ExpectedMaxDate),
			ExpectedBasis:            normalizeOptionalStringPtr(group.ExpectedBasis),
			ExpectedDueAt:            copyOptionalTimeString(group.ExpectedDueAt),
			ExpectedDueGraceSeconds:  group.ExpectedDueGraceSeconds,
			ExpectedDueBasis:         normalizeOptionalStringPtr(group.ExpectedDueBasis),
			NoChangeAllowanceSeconds: group.NoChangeAllowanceSeconds,
			NoChangeAllowanceBasis:   normalizeOptionalStringPtr(group.NoChangeAllowanceBasis),
			ExcludedFutureCount:      derefInt64(group.ExcludedFutureCount),
			RawMaxDataDate:           copyOptionalString(group.RawMaxDataDate),
			ContentHash:              copyOptionalString(group.ContentHash),
			RowCount:                 group.RowCount,
			InternalModifiedAt:       copyOptionalTimeString(group.InternalModifiedAt),
			ContentBasis:             normalizeOptionalStringPtr(group.ContentBasis),
		})
	}
	return data, nil
}

func derefInt64(value *int64) int64 {
	if value == nil {
		return 0
	}
	return *value
}

func decodePipelineRawObject(raw []byte) (map[string]any, map[string]json.RawMessage, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var object map[string]any
	if err := dec.Decode(&object); err != nil {
		return nil, nil, err
	}
	if object == nil {
		return nil, nil, fmt.Errorf("not an object")
	}
	var trailing any
	if err := dec.Decode(&trailing); err != io.EOF {
		return nil, nil, fmt.Errorf("trailing data")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil, nil, err
	}
	return object, fields, nil
}

func parsePipelineBaselineApproval(raw []byte) *PipelineBaselineApproval {
	object, fields, err := decodePipelineRawObject(raw)
	if err != nil {
		return &PipelineBaselineApproval{invalid: true}
	}
	approval := &PipelineBaselineApproval{
		raw:                  object,
		rawFields:            fields,
		Schema:               rawStringValue(fields["schema"]),
		Decision:             rawStringValue(fields["decision"]),
		Job:                  rawStringValue(fields["job"]),
		Slot:                 rawStringValue(fields["slot"]),
		AsOf:                 rawOptionalStringValue(fields["as_of"]),
		ApprovalSHA256:       rawStringValue(fields["approval_sha256"]),
		ComparisonSHA256:     rawStringValue(fields["comparison_sha256"]),
		MaterialDigest:       rawStringValue(fields["material_digest"]),
		TargetSnapshotSHA256: rawStringValue(fields["target_snapshot_sha256"]),
	}
	rawGroups, ok := fields["groups"]
	if !ok {
		approval.invalid = true
		return approval
	}
	var groupObjects []json.RawMessage
	if err := json.Unmarshal(rawGroups, &groupObjects); err != nil {
		approval.invalid = true
		return approval
	}
	for _, groupRaw := range groupObjects {
		groupObject, groupFields, err := decodePipelineRawObject(groupRaw)
		if err != nil {
			approval.invalid = true
			return approval
		}
		group := PipelineBaselineApprovalGroup{
			GroupKey:                   rawStringValue(groupFields["group_key"]),
			Mode:                       rawStringValue(groupFields["mode"]),
			Unit:                       rawOptionalStringValue(groupFields["unit"]),
			PreviousMaxDataDate:        rawOptionalStringValue(groupFields["previous_max_data_date"]),
			CurrentMaxDataDate:         rawOptionalStringValue(groupFields["current_max_data_date"]),
			ExpectedMaxDate:            rawOptionalStringValue(groupFields["expected_max_date"]),
			ExpectedBasis:              rawStringValue(groupFields["expected_basis"]),
			PreviousContentHash:        rawOptionalStringValue(groupFields["previous_content_hash"]),
			CurrentContentHash:         rawOptionalStringValue(groupFields["current_content_hash"]),
			PreviousInternalModifiedAt: rawOptionalStringValue(groupFields["previous_internal_modified_at"]),
			CurrentInternalModifiedAt:  rawOptionalStringValue(groupFields["current_internal_modified_at"]),
			LastChangedAt:              rawOptionalStringValue(groupFields["last_changed_at"]),
			LastChangedAtBasis:         rawStringValue(groupFields["last_changed_at_basis"]),
			NoChangeAllowanceBasis:     rawStringValue(groupFields["no_change_allowance_basis"]),
			fields:                     groupFields,
		}
		if value, ok := rawInt64Value(groupFields["previous_row_count"]); ok {
			group.PreviousRowCount = value
		}
		if value, ok := rawInt64Value(groupFields["current_row_count"]); ok {
			group.CurrentRowCount = value
		}
		if value, ok := rawInt64Value(groupFields["no_change_allowance_seconds"]); ok {
			group.NoChangeAllowanceSeconds = value
		}
		_ = groupObject
		approval.Groups = append(approval.Groups, group)
	}
	return approval
}

func rawStringValue(raw json.RawMessage) string {
	if len(raw) == 0 || string(raw) == "null" {
		return ""
	}
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return ""
	}
	return strings.TrimSpace(value)
}

func rawOptionalStringValue(raw json.RawMessage) *string {
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	var value string
	if err := json.Unmarshal(raw, &value); err != nil {
		return nil
	}
	trimmed := strings.TrimSpace(value)
	return &trimmed
}

func rawInt64Value(raw json.RawMessage) (*int64, bool) {
	if len(raw) == 0 || string(raw) == "null" {
		return nil, false
	}
	var value int64
	if err := json.Unmarshal(raw, &value); err != nil {
		return nil, false
	}
	return &value, true
}

func approvalFieldPresent(fields map[string]json.RawMessage, key string) bool {
	if fields == nil {
		return false
	}
	_, ok := fields[key]
	return ok
}

func canonicalPipelineJSONBytes(value any) ([]byte, error) {
	var buffer bytes.Buffer
	encoder := json.NewEncoder(&buffer)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return nil, err
	}
	return bytes.TrimRight(buffer.Bytes(), "\n"), nil
}

func verifyPipelineApprovalHash(approval *PipelineBaselineApproval) bool {
	if approval == nil || approval.invalid || approval.raw == nil {
		return false
	}
	if !pipelineJobSHA256Pattern.MatchString(approval.ApprovalSHA256) {
		return false
	}
	payload := make(map[string]any, len(approval.raw))
	for key, value := range approval.raw {
		if key == "approval_sha256" {
			continue
		}
		payload[key] = value
	}
	encoded, err := canonicalPipelineJSONBytes(payload)
	if err != nil {
		return false
	}
	sum := sha256.Sum256(encoded)
	return hex.EncodeToString(sum[:]) == approval.ApprovalSHA256
}

func normalizePipelineV2Date(raw string, unit string) (string, bool) {
	value := strings.TrimSpace(raw)
	if value == "" {
		return "", false
	}
	switch unit {
	case v2UnitDay:
		if !v2ExactDayPattern.MatchString(value) {
			return "", false
		}
		if _, err := time.Parse("2006-01-02", value); err != nil {
			return "", false
		}
		return value, true
	case v2UnitMonth:
		if !v2MonthPattern.MatchString(value) {
			return "", false
		}
		return value, true
	case v2UnitQuarter:
		if !v2QuarterPattern.MatchString(value) {
			return "", false
		}
		return value, true
	case v2UnitSixHour:
		if !v2SixHourPattern.MatchString(value) {
			return "", false
		}
		return value, true
	case v2UnitTimestamp:
		parsed, ok := parsePipelineRFC3339UTC(value)
		if !ok {
			return "", false
		}
		return parsed.Format("2006-01-02T15:04:05Z"), true
	default:
		return "", false
	}
}

func parsePipelineV2OptionalTime(raw *string) (*time.Time, bool) {
	if raw == nil {
		return nil, true
	}
	value := strings.TrimSpace(*raw)
	if value == "" {
		return nil, false
	}
	parsed, ok := parsePipelineRFC3339UTC(value)
	if !ok {
		return nil, false
	}
	return &parsed, true
}

func pipelineV2AllowanceConfirmed(seconds *int64, basis string) (time.Duration, bool) {
	if seconds == nil || *seconds < 0 {
		return 0, false
	}
	trimmed := strings.TrimSpace(basis)
	if trimmed == "" {
		return 0, false
	}
	lower := strings.ToLower(trimmed)
	for _, marker := range []string{"잠정", "차용", "빌려", "tentative", "provisional", "borrowed"} {
		if strings.Contains(lower, marker) {
			return 0, false
		}
	}
	return time.Duration(*seconds) * time.Second, true
}

type pipelineV2GroupBaseline struct {
	Mode               string
	Unit               string
	DateValue          string
	ContentHash        string
	RowCount           *int64
	InternalModifiedAt *time.Time
	KnownHashes        map[string]bool
}

type pipelineV2Baseline struct {
	Groups map[string]pipelineV2GroupBaseline
}

func (b *pipelineV2Baseline) clone() *pipelineV2Baseline {
	if b == nil {
		return &pipelineV2Baseline{Groups: map[string]pipelineV2GroupBaseline{}}
	}
	out := &pipelineV2Baseline{Groups: make(map[string]pipelineV2GroupBaseline, len(b.Groups))}
	for key, group := range b.Groups {
		copied := group
		if group.RowCount != nil {
			value := *group.RowCount
			copied.RowCount = &value
		}
		if group.InternalModifiedAt != nil {
			value := *group.InternalModifiedAt
			copied.InternalModifiedAt = &value
		}
		if group.KnownHashes != nil {
			copied.KnownHashes = make(map[string]bool, len(group.KnownHashes))
			for hash := range group.KnownHashes {
				copied.KnownHashes[hash] = true
			}
		}
		out.Groups[key] = copied
	}
	return out
}

func (b *pipelineV2Baseline) fingerprint() string {
	if b == nil || len(b.Groups) == 0 {
		return ""
	}
	keys := make([]string, 0, len(b.Groups))
	for key := range b.Groups {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	var builder strings.Builder
	for _, key := range keys {
		group := b.Groups[key]
		hashes := make([]string, 0, len(group.KnownHashes))
		for hash := range group.KnownHashes {
			hashes = append(hashes, hash)
		}
		sort.Strings(hashes)
		fmt.Fprintf(&builder, "%s|%s|%s|%s|%s|", key, group.Mode, group.Unit, group.DateValue, group.ContentHash)
		if group.RowCount != nil {
			fmt.Fprintf(&builder, "%d", *group.RowCount)
		}
		builder.WriteString("|")
		if group.InternalModifiedAt != nil {
			builder.WriteString(group.InternalModifiedAt.UTC().Format(time.RFC3339Nano))
		}
		builder.WriteString("|")
		builder.WriteString(strings.Join(hashes, ","))
		builder.WriteString(";")
	}
	return builder.String()
}

type pipelineV2GroupResult struct {
	verdict  string
	state    string
	severity string
	reason   string
	advanced bool
}

func pipelineV2GroupWorstRank(severity string) int {
	switch severity {
	case PipelineSeverityCritical:
		return 4
	case PipelineSeverityUnknown:
		return 3
	case PipelineSeverityWarn:
		return 2
	default:
		return 1
	}
}

func pipelineV2CollectionQualityVerdict(record *PipelineJobJudgment) (string, string, string, string, bool) {
	if record.Data.CollectionStatus == v2CollectionFailed {
		return pipelineVerdictExecutionFailed, PipelineStateProjectionStalled, PipelineSeverityCritical, v2ReasonCollectionFailed, false
	}
	complete := record.Data.CollectionComplete != nil && *record.Data.CollectionComplete
	if !complete || record.Data.CollectionStatus == v2CollectionPartial || record.Data.CollectionStatus != v2CollectionComplete {
		return pipelineVerdictExecutionSucceededIncompleteOutputs, PipelineStateProjectionStalled, PipelineSeverityCritical, v2ReasonCollectionIncompat, false
	}
	if record.Data.RowCountSharpDrop == nil {
		return pipelineVerdictExecutionUnknown, PipelineStateUnknown, PipelineSeverityUnknown, v2ReasonRowCountDropUnknown, false
	}
	if *record.Data.RowCountSharpDrop {
		return pipelineVerdictExecutionSucceededIncompleteOutputs, PipelineStateProjectionStalled, PipelineSeverityCritical, v2ReasonRowCountSharpDrop, false
	}
	return "", "", "", "", true
}

func pipelineV2CollectionQualityConfirmed(record *PipelineJobJudgment) bool {
	if record == nil || !record.isV2() {
		return false
	}
	return record.Data.CollectionStatus == v2CollectionComplete &&
		record.Data.CollectionComplete != nil && *record.Data.CollectionComplete &&
		record.Data.RowCountSharpDrop != nil && !*record.Data.RowCountSharpDrop
}

func pipelineV2ApprovalGroupFor(approval *PipelineBaselineApproval, groupKey, mode string) (PipelineBaselineApprovalGroup, bool) {
	if approval == nil || approval.invalid || approval.Groups == nil {
		return PipelineBaselineApprovalGroup{}, false
	}
	var found PipelineBaselineApprovalGroup
	count := 0
	for _, group := range approval.Groups {
		if group.GroupKey == groupKey && group.Mode == mode {
			found = group
			count++
		}
	}
	if count != 1 {
		return PipelineBaselineApprovalGroup{}, false
	}
	return found, true
}

func pipelineV2ApprovalBaseValid(approval *PipelineBaselineApproval, record *PipelineJobJudgment) bool {
	if approval == nil || approval.invalid {
		return false
	}
	if approval.Schema != PipelineBaselineApprovalSchemaV1 || approval.Decision != "approved" {
		return false
	}
	if approval.Job != record.Job || approval.Slot != record.Slot {
		return false
	}
	if approval.AsOf == nil || record.Data.AsOf == nil {
		return false
	}
	asOf, ok := normalizePipelineV2Date(*approval.AsOf, v2UnitDay)
	if !ok || asOf != record.Data.AsOf.UTC().Format("2006-01-02") {
		return false
	}
	if !pipelineJobSHA256Pattern.MatchString(approval.ComparisonSHA256) ||
		!pipelineJobSHA256Pattern.MatchString(approval.MaterialDigest) ||
		!pipelineJobSHA256Pattern.MatchString(approval.TargetSnapshotSHA256) {
		return false
	}
	return verifyPipelineApprovalHash(approval)
}

func pipelineV2PriorFromApproval(record *PipelineJobJudgment, group PipelineJobDateGroup, approval *PipelineBaselineApproval) (pipelineV2GroupBaseline, bool) {
	if !pipelineV2ApprovalBaseValid(approval, record) {
		return pipelineV2GroupBaseline{}, false
	}
	approvalGroup, ok := pipelineV2ApprovalGroupFor(approval, group.GroupKey, group.Mode)
	if !ok {
		return pipelineV2GroupBaseline{}, false
	}
	if !approvalFieldPresent(approvalGroup.fields, "group_key") ||
		!approvalFieldPresent(approvalGroup.fields, "mode") ||
		!approvalFieldPresent(approvalGroup.fields, "unit") ||
		!approvalFieldPresent(approvalGroup.fields, "expected_basis") ||
		!approvalFieldPresent(approvalGroup.fields, "no_change_allowance_seconds") ||
		!approvalFieldPresent(approvalGroup.fields, "no_change_allowance_basis") {
		return pipelineV2GroupBaseline{}, false
	}
	if !optionalInt64Equal(approvalGroup.NoChangeAllowanceSeconds, group.NoChangeAllowanceSeconds) ||
		approvalGroup.NoChangeAllowanceBasis != group.NoChangeAllowanceBasis {
		return pipelineV2GroupBaseline{}, false
	}
	switch group.Mode {
	case v2ModeDate:
		for _, key := range []string{"previous_max_data_date", "current_max_data_date", "expected_max_date"} {
			if !approvalFieldPresent(approvalGroup.fields, key) {
				return pipelineV2GroupBaseline{}, false
			}
		}
		if approvalGroup.Unit == nil || *approvalGroup.Unit != group.Unit {
			return pipelineV2GroupBaseline{}, false
		}
		if group.MaxDataDate == nil || approvalGroup.CurrentMaxDataDate == nil || approvalGroup.PreviousMaxDataDate == nil {
			return pipelineV2GroupBaseline{}, false
		}
		current, okCurrent := normalizePipelineV2Date(*group.MaxDataDate, group.Unit)
		approvalCurrent, okApprovalCurrent := normalizePipelineV2Date(*approvalGroup.CurrentMaxDataDate, group.Unit)
		previous, okPrevious := normalizePipelineV2Date(*approvalGroup.PreviousMaxDataDate, group.Unit)
		if !okCurrent || !okApprovalCurrent || !okPrevious || current != approvalCurrent {
			return pipelineV2GroupBaseline{}, false
		}
		if approvalGroup.ExpectedBasis != group.ExpectedBasis {
			return pipelineV2GroupBaseline{}, false
		}
		if (approvalGroup.ExpectedMaxDate == nil) != (group.ExpectedMaxDate == nil) {
			return pipelineV2GroupBaseline{}, false
		}
		if group.ExpectedMaxDate != nil {
			expected, okExpected := normalizePipelineV2Date(*group.ExpectedMaxDate, group.Unit)
			approvalExpected, okApprovalExpected := normalizePipelineV2Date(*approvalGroup.ExpectedMaxDate, group.Unit)
			if !okExpected || !okApprovalExpected || expected != approvalExpected {
				return pipelineV2GroupBaseline{}, false
			}
		}
		return pipelineV2GroupBaseline{Mode: v2ModeDate, Unit: group.Unit, DateValue: previous}, true
	case v2ModeContent:
		for _, key := range []string{
			"previous_max_data_date", "current_max_data_date", "expected_max_date",
			"previous_content_hash", "current_content_hash", "previous_row_count", "current_row_count",
			"previous_internal_modified_at", "current_internal_modified_at",
			"last_changed_at", "last_changed_at_basis",
		} {
			if !approvalFieldPresent(approvalGroup.fields, key) {
				return pipelineV2GroupBaseline{}, false
			}
		}
		if approvalGroup.Unit != nil {
			return pipelineV2GroupBaseline{}, false
		}
		if approvalGroup.PreviousMaxDataDate != nil || approvalGroup.CurrentMaxDataDate != nil || approvalGroup.ExpectedMaxDate != nil {
			return pipelineV2GroupBaseline{}, false
		}
		if strings.TrimSpace(approvalGroup.ExpectedBasis) == "" {
			return pipelineV2GroupBaseline{}, false
		}
		if group.ContentHash == nil || approvalGroup.CurrentContentHash == nil || approvalGroup.PreviousContentHash == nil {
			return pipelineV2GroupBaseline{}, false
		}
		currentHash := strings.TrimSpace(*group.ContentHash)
		if !pipelineJobSHA256Pattern.MatchString(currentHash) ||
			strings.TrimSpace(*approvalGroup.CurrentContentHash) != currentHash ||
			!pipelineJobSHA256Pattern.MatchString(strings.TrimSpace(*approvalGroup.PreviousContentHash)) {
			return pipelineV2GroupBaseline{}, false
		}
		if group.RowCount == nil || approvalGroup.CurrentRowCount == nil || approvalGroup.PreviousRowCount == nil {
			return pipelineV2GroupBaseline{}, false
		}
		if *group.RowCount != *approvalGroup.CurrentRowCount || *approvalGroup.PreviousRowCount < 0 {
			return pipelineV2GroupBaseline{}, false
		}
		currentModified, okCurrentModified := parsePipelineV2OptionalTime(group.InternalModifiedAt)
		approvalCurrentModified, okApprovalCurrentModified := parsePipelineV2OptionalTime(approvalGroup.CurrentInternalModifiedAt)
		previousModified, okPreviousModified := parsePipelineV2OptionalTime(approvalGroup.PreviousInternalModifiedAt)
		if !okCurrentModified || !okApprovalCurrentModified || !okPreviousModified {
			return pipelineV2GroupBaseline{}, false
		}
		if !pipelineV2OptionalTimeEqual(currentModified, approvalCurrentModified) {
			return pipelineV2GroupBaseline{}, false
		}
		if approvalGroup.LastChangedAtBasis != group.LastChangedAtBasis {
			return pipelineV2GroupBaseline{}, false
		}
		approvalLastChanged, okApprovalLastChanged := parsePipelineV2OptionalTime(approvalGroup.LastChangedAt)
		groupLastChanged, okGroupLastChanged := parsePipelineV2OptionalTime(group.LastChangedAt)
		if !okApprovalLastChanged || !okGroupLastChanged || !pipelineV2OptionalTimeEqual(approvalLastChanged, groupLastChanged) {
			return pipelineV2GroupBaseline{}, false
		}
		known := map[string]bool{
			strings.TrimSpace(*approvalGroup.PreviousContentHash): true,
			currentHash: true,
		}
		previousHash := strings.TrimSpace(*approvalGroup.PreviousContentHash)
		previousRows := *approvalGroup.PreviousRowCount
		return pipelineV2GroupBaseline{
			Mode:               v2ModeContent,
			ContentHash:        previousHash,
			RowCount:           &previousRows,
			InternalModifiedAt: previousModified,
			KnownHashes:        known,
		}, true
	default:
		return pipelineV2GroupBaseline{}, false
	}
}

func optionalInt64Equal(a, b *int64) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

func (r *PipelineJobJudgment) isV2() bool {
	return r != nil && r.SchemaVersion == PipelineJobJudgmentSchemaVersionV2
}

func pipelineV2OptionalTimeEqual(a, b *time.Time) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.Equal(*b)
}

func pipelineV2EvaluateDateGroup(group PipelineJobDateGroup, prior pipelineV2GroupBaseline, now time.Time) pipelineV2GroupResult {
	unknownBaseline := pipelineV2GroupResult{verdict: pipelineVerdictDataDateBaselineMissing, state: PipelineStateUnknown, severity: PipelineSeverityUnknown, reason: "data_date_baseline_missing"}
	unknownMissing := pipelineV2GroupResult{verdict: pipelineVerdictDataDateMissing, state: PipelineStateUnknown, severity: PipelineSeverityUnknown, reason: "data_date_missing"}
	if group.GroupKey == "" || group.Mode != v2ModeDate || strings.TrimSpace(group.LastChangedAtBasis) == "" {
		return unknownBaseline
	}
	if _, ok := normalizePipelineV2DateUnit(group.Unit); !ok {
		return unknownMissing
	}
	if group.MaxDataDate == nil {
		return unknownMissing
	}
	current, ok := normalizePipelineV2Date(*group.MaxDataDate, group.Unit)
	if !ok {
		return unknownMissing
	}
	if strings.TrimSpace(group.ExpectedBasis) == "" {
		return unknownBaseline
	}
	if group.ExpectedMaxDate != nil {
		if _, ok := normalizePipelineV2Date(*group.ExpectedMaxDate, group.Unit); !ok {
			return unknownMissing
		}
	}
	lastChanged, okLastChanged := parsePipelineV2OptionalTime(group.LastChangedAt)
	if !okLastChanged {
		return unknownBaseline
	}
	if prior.Mode != v2ModeDate || prior.Unit != group.Unit || prior.DateValue == "" {
		return unknownBaseline
	}
	if previous, ok := normalizePipelineV2Date(prior.DateValue, group.Unit); ok {
		prior.DateValue = previous
	} else {
		return unknownBaseline
	}
	if current > prior.DateValue {
		return pipelineV2GroupResult{verdict: pipelineVerdictHealthy, state: PipelineStateHealthy, severity: PipelineSeverityOK, reason: "healthy", advanced: true}
	}
	if current < prior.DateValue {
		return pipelineV2GroupResult{verdict: pipelineVerdictDataDateStalled, state: PipelineStateDataDateStalled, severity: PipelineSeverityCritical, reason: v2ReasonDataDateRegressed}
	}
	waiting := pipelineV2GroupResult{verdict: pipelineVerdictHealthy, state: PipelineStateHealthy, severity: PipelineSeverityOK, reason: v2ReasonPublicationWaiting}
	overdue := pipelineV2GroupResult{verdict: pipelineVerdictDataDateStalled, state: PipelineStateDataDateStalled, severity: PipelineSeverityWarn, reason: v2ReasonPublicationOverdue}
	allowance, allowanceConfirmed := pipelineV2AllowanceConfirmed(group.NoChangeAllowanceSeconds, group.NoChangeAllowanceBasis)
	useAllowance := func() pipelineV2GroupResult {
		if !allowanceConfirmed || lastChanged == nil {
			return unknownBaseline
		}
		if now.UTC().Sub(lastChanged.UTC()) <= allowance {
			return waiting
		}
		return overdue
	}
	if group.ExpectedMaxDate != nil {
		expected, _ := normalizePipelineV2Date(*group.ExpectedMaxDate, group.Unit)
		if current >= expected {
			return waiting
		}
		if group.ExpectedDueBasis != "" && group.ExpectedDueAt != nil && group.ExpectedDueGraceSeconds != nil && *group.ExpectedDueGraceSeconds >= 0 {
			dueAt, okDue := parsePipelineRFC3339UTC(*group.ExpectedDueAt)
			if !okDue {
				return useAllowance()
			}
			deadline := dueAt.Add(time.Duration(*group.ExpectedDueGraceSeconds) * time.Second)
			if now.UTC().After(deadline) {
				return overdue
			}
			return waiting
		}
		return useAllowance()
	}
	return useAllowance()
}

func normalizePipelineV2DateUnit(unit string) (string, bool) {
	switch unit {
	case v2UnitDay, v2UnitMonth, v2UnitQuarter, v2UnitSixHour, v2UnitTimestamp:
		return unit, true
	default:
		return "", false
	}
}

func pipelineV2EvaluateContentGroup(group PipelineJobDateGroup, prior pipelineV2GroupBaseline, now time.Time) pipelineV2GroupResult {
	unknownBaseline := pipelineV2GroupResult{verdict: pipelineVerdictDataDateBaselineMissing, state: PipelineStateUnknown, severity: PipelineSeverityUnknown, reason: "data_date_baseline_missing"}
	unknownMissing := pipelineV2GroupResult{verdict: pipelineVerdictDataDateMissing, state: PipelineStateUnknown, severity: PipelineSeverityUnknown, reason: "data_date_missing"}
	if group.GroupKey == "" || group.Mode != v2ModeContent || strings.TrimSpace(group.LastChangedAtBasis) == "" {
		return unknownBaseline
	}
	if group.ContentHash == nil || !pipelineJobSHA256Pattern.MatchString(strings.TrimSpace(*group.ContentHash)) {
		return unknownMissing
	}
	if strings.TrimSpace(group.ContentBasis) == "" || group.RowCount == nil || *group.RowCount < 0 {
		return unknownMissing
	}
	currentHash := strings.TrimSpace(*group.ContentHash)
	lastChanged, okLastChanged := parsePipelineV2OptionalTime(group.LastChangedAt)
	currentModified, okCurrentModified := parsePipelineV2OptionalTime(group.InternalModifiedAt)
	if !okLastChanged || !okCurrentModified {
		return unknownBaseline
	}
	if prior.Mode != v2ModeContent || !pipelineJobSHA256Pattern.MatchString(prior.ContentHash) || prior.RowCount == nil {
		return unknownBaseline
	}
	if prior.InternalModifiedAt != nil && currentModified != nil && currentModified.Before(*prior.InternalModifiedAt) {
		return pipelineV2GroupResult{verdict: pipelineVerdictDataDateStalled, state: PipelineStateDataDateStalled, severity: PipelineSeverityCritical, reason: v2ReasonDataDateRegressed}
	}
	if currentHash != prior.ContentHash || *group.RowCount != *prior.RowCount || !pipelineV2OptionalTimeEqual(currentModified, prior.InternalModifiedAt) {
		return pipelineV2GroupResult{verdict: pipelineVerdictHealthy, state: PipelineStateHealthy, severity: PipelineSeverityOK, reason: "healthy", advanced: true}
	}
	allowance, allowanceConfirmed := pipelineV2AllowanceConfirmed(group.NoChangeAllowanceSeconds, group.NoChangeAllowanceBasis)
	if !allowanceConfirmed || lastChanged == nil {
		return unknownBaseline
	}
	if now.UTC().Sub(lastChanged.UTC()) <= allowance {
		return pipelineV2GroupResult{verdict: pipelineVerdictHealthy, state: PipelineStateHealthy, severity: PipelineSeverityOK, reason: v2ReasonPublicationWaiting}
	}
	return pipelineV2GroupResult{verdict: pipelineVerdictDataDateStalled, state: PipelineStateDataDateStalled, severity: PipelineSeverityWarn, reason: v2ReasonPublicationOverdue}
}

func pipelineV2VerdictFromRecord(record *PipelineJobJudgment, baseline *pipelineV2Baseline, now time.Time) (string, string, string, string) {
	if verdict, state, severity, reason, ok := pipelineV2CollectionQualityVerdict(record); !ok {
		return verdict, state, severity, reason
	}
	if len(record.Data.DateGroups) == 0 {
		return pipelineVerdictDataDateBaselineMissing, PipelineStateUnknown, PipelineSeverityUnknown, "data_date_baseline_missing"
	}
	seenKeys := map[string]bool{}
	results := make([]pipelineV2GroupResult, 0, len(record.Data.DateGroups))
	for _, group := range record.Data.DateGroups {
		if group.GroupKey == "" || seenKeys[group.GroupKey] {
			return pipelineVerdictDataDateBaselineMissing, PipelineStateUnknown, PipelineSeverityUnknown, "data_date_baseline_missing"
		}
		seenKeys[group.GroupKey] = true
		if group.Mode != v2ModeDate && group.Mode != v2ModeContent {
			return pipelineVerdictDataDateBaselineMissing, PipelineStateUnknown, PipelineSeverityUnknown, "data_date_baseline_missing"
		}
		var prior pipelineV2GroupBaseline
		hasPrior := false
		if baseline != nil && baseline.Groups != nil {
			prior, hasPrior = baseline.Groups[group.GroupKey]
		}
		if !hasPrior {
			if baseline != nil && len(baseline.Groups) > 0 {
				return pipelineVerdictDataDateBaselineMissing, PipelineStateUnknown, PipelineSeverityUnknown, "data_date_baseline_missing"
			}
			approvalPrior, ok := pipelineV2PriorFromApproval(record, group, record.BaselineApproval)
			if !ok {
				return pipelineVerdictDataDateBaselineMissing, PipelineStateUnknown, PipelineSeverityUnknown, "data_date_baseline_missing"
			}
			prior = approvalPrior
		}
		if prior.Mode != group.Mode {
			return pipelineVerdictDataDateBaselineMissing, PipelineStateUnknown, PipelineSeverityUnknown, "data_date_baseline_missing"
		}
		var result pipelineV2GroupResult
		if group.Mode == v2ModeDate {
			result = pipelineV2EvaluateDateGroup(group, prior, now)
		} else {
			result = pipelineV2EvaluateContentGroup(group, prior, now)
		}
		results = append(results, result)
	}
	worst := results[0]
	anyAdvanced := false
	allOK := true
	for _, result := range results {
		if result.severity != PipelineSeverityOK {
			allOK = false
		}
		if result.advanced {
			anyAdvanced = true
		}
		if pipelineV2GroupWorstRank(result.severity) > pipelineV2GroupWorstRank(worst.severity) {
			worst = result
		}
	}
	if !allOK {
		if worst.severity != PipelineSeverityOK {
			return worst.verdict, worst.state, worst.severity, worst.reason
		}
	}
	if anyAdvanced {
		return pipelineVerdictHealthy, PipelineStateHealthy, PipelineSeverityOK, "healthy"
	}
	return pipelineVerdictHealthy, PipelineStateHealthy, PipelineSeverityOK, v2ReasonPublicationWaiting
}

func pipelineV2GroupCanConfirm(record *PipelineJobJudgment, group PipelineJobDateGroup, prior pipelineV2GroupBaseline, hasPrior bool) (pipelineV2GroupBaseline, bool) {
	if group.GroupKey == "" || group.Mode != v2ModeDate && group.Mode != v2ModeContent {
		return pipelineV2GroupBaseline{}, false
	}
	if !hasPrior {
		approvalPrior, ok := pipelineV2PriorFromApproval(record, group, record.BaselineApproval)
		if !ok {
			return pipelineV2GroupBaseline{}, false
		}
		prior = approvalPrior
	}
	switch group.Mode {
	case v2ModeDate:
		if group.MaxDataDate == nil || prior.Mode != v2ModeDate || prior.Unit != group.Unit {
			return pipelineV2GroupBaseline{}, false
		}
		current, ok := normalizePipelineV2Date(*group.MaxDataDate, group.Unit)
		if !ok {
			return pipelineV2GroupBaseline{}, false
		}
		next := prior
		if prior.DateValue == "" {
			next.DateValue = current
		} else {
			previous, ok := normalizePipelineV2Date(prior.DateValue, group.Unit)
			if !ok {
				next.DateValue = current
			} else if current > previous {
				next.DateValue = current
			} else {
				next.DateValue = previous
			}
		}
		return next, true
	case v2ModeContent:
		if group.ContentHash == nil || !pipelineJobSHA256Pattern.MatchString(strings.TrimSpace(*group.ContentHash)) || group.RowCount == nil || *group.RowCount < 0 {
			return pipelineV2GroupBaseline{}, false
		}
		currentModified, okModified := parsePipelineV2OptionalTime(group.InternalModifiedAt)
		if !okModified {
			return pipelineV2GroupBaseline{}, false
		}
		next := prior
		next.Mode = v2ModeContent
		next.ContentHash = strings.TrimSpace(*group.ContentHash)
		rowCount := *group.RowCount
		next.RowCount = &rowCount
		if currentModified != nil {
			copied := *currentModified
			next.InternalModifiedAt = &copied
		} else {
			next.InternalModifiedAt = nil
		}
		if next.KnownHashes == nil {
			next.KnownHashes = map[string]bool{}
		} else {
			cloned := make(map[string]bool, len(next.KnownHashes)+1)
			for hash := range next.KnownHashes {
				cloned[hash] = true
			}
			next.KnownHashes = cloned
		}
		if prior.ContentHash != "" {
			next.KnownHashes[prior.ContentHash] = true
		}
		next.KnownHashes[next.ContentHash] = true
		return next, true
	default:
		return pipelineV2GroupBaseline{}, false
	}
}

func updatePipelineV2Baseline(baseline *pipelineV2Baseline, classification pipelineSlotClassification, executions []pipelineJobExecution, definition pipelineJobDefinition) *pipelineV2Baseline {
	if len(executions) == 0 || classification.Conflict {
		return baseline
	}
	latest := executions[len(executions)-1].Current
	if latest == nil || !latest.isV2() || latest.Execution.Outcome != pipelineJobOutcomeSuccess {
		return baseline
	}
	if !recordHasCompleteVerifiedStorage(latest, definition) || !pipelineV2CollectionQualityConfirmed(latest) {
		return baseline
	}
	next := baseline.clone()
	changed := false
	for _, group := range latest.Data.DateGroups {
		prior, hasPrior := next.Groups[group.GroupKey]
		if hasPrior && prior.Mode != group.Mode {
			continue
		}
		updated, ok := pipelineV2GroupCanConfirm(latest, group, prior, hasPrior)
		if !ok {
			continue
		}
		next.Groups[group.GroupKey] = updated
		changed = true
	}
	if !changed {
		return baseline
	}
	return next
}
