// Package schemas validates repository-pinned external contracts.
package schemas

import (
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sync"

	"github.com/santhosh-tekuri/jsonschema/v6"
)

//go:embed datapan.health-probe.v1.schema.json
var healthProbeSchema []byte

//go:embed datapan.health-archive.v1.schema.json
var healthArchiveSchema []byte

//go:embed datapan.health-public-status.v1.schema.json
var healthPublicStatusSchema []byte

//go:embed datapan.health-public-status.compatibility.v1.schema.json
var healthPublicStatusCompatibilitySchema []byte

//go:embed datapan.service-status.v1.schema.json
var serviceStatusSchema []byte

//go:embed datapan.dependency-observation.v1.schema.json
var dependencyObservationSchema []byte

//go:embed datapan.dependency-status-legacy.v1.schema.json
var legacyDependencySchema []byte

//go:embed datapan.health-public-diagnosis-snapshot.v1.schema.json
var healthPublicDiagnosisSnapshotSchema []byte

//go:embed datapan.health-bounded-observation-run.v1.schema.json
var healthBoundedObservationRunSchema []byte

//go:embed datapan.health-schedule-coverage.v1.schema.json
var healthScheduleCoverageSchema []byte

//go:embed datapan.health-self-readiness.v1.schema.json
var healthSelfReadinessSchema []byte

//go:embed datapan.operation-observation-plan.v1.schema.json
var operationObservationPlanSchema []byte

//go:embed datapan.health-registry-operations-page.v2.schema.json
var healthRegistryOperationsPageV2Schema []byte

//go:embed datapan.health-registry-api-metadata.v1.schema.json
var healthRegistryAPIMetadataSchema []byte

//go:embed datapan.health-registry-api-metadata-source-pin.v1.schema.json
var healthRegistryAPIMetadataSourcePinSchema []byte

//go:embed datapan.health-operation-plan-probe.v1.schema.json
var healthOperationPlanProbeV1Schema []byte

//go:embed datapan.health-liveness-list.v1.schema.json
var healthLivenessListV1Schema []byte

//go:embed datapan.health-liveness-detail.v1.schema.json
var healthLivenessDetailV1Schema []byte

//go:embed datapan.pipeline-freshness-receipt.v1.schema.json
var pipelineFreshnessReceiptV1Schema []byte

//go:embed datapan.pipeline-freshness-status.v1.schema.json
var pipelineFreshnessStatusV1Schema []byte

//go:embed datapan.pipeline-release-gate.v1.schema.json
var pipelineReleaseGateV1Schema []byte

//go:embed datapan.job-judgment.v1.schema.json
var jobJudgmentV1Schema []byte

//go:embed datapan.pipeline-job-history.v1.schema.json
var pipelineJobHistoryV1Schema []byte

//go:embed datapan.health-spec-sweep.v1.schema.json
var healthSpecSweepV1Schema []byte

//go:embed datapan.health-coverage-lookup.v1.schema.json
var healthCoverageLookupV1Schema []byte

//go:embed datapan.health-product-delivery-config.v1.schema.json
var productDeliveryConfigV1Schema []byte

//go:embed datapan.health-product-delivery-report.v1.schema.json
var productDeliveryReportV1Schema []byte

//go:embed datapan.health-product-delivery-status.v1.schema.json
var productDeliveryStatusV1Schema []byte

var (
	healthProbeOnce                    sync.Once
	healthProbe                        *jsonschema.Schema
	healthProbeErr                     error
	healthArchiveOnce                  sync.Once
	healthArchive                      *jsonschema.Schema
	healthArchiveErr                   error
	healthPublicStatusOnce             sync.Once
	healthPublicStatus                 *jsonschema.Schema
	healthPublicStatusErr              error
	serviceStatusOnce                  sync.Once
	serviceStatus                      *jsonschema.Schema
	serviceStatusErr                   error
	dependencyObservationOnce          sync.Once
	dependencyObservation              *jsonschema.Schema
	dependencyObservationErr           error
	legacyDependencyOnce               sync.Once
	legacyDependency                   *jsonschema.Schema
	legacyDependencyErr                error
	healthPublicDiagnosisSnapshotOnce  sync.Once
	healthPublicDiagnosisSnapshot      *jsonschema.Schema
	healthPublicDiagnosisSnapshotErr   error
	healthBoundedObservationRunOnce    sync.Once
	healthBoundedObservationRun        *jsonschema.Schema
	healthBoundedObservationRunErr     error
	healthScheduleCoverageOnce         sync.Once
	healthScheduleCoverage             *jsonschema.Schema
	healthScheduleCoverageErr          error
	healthSelfReadinessOnce            sync.Once
	healthSelfReadiness                *jsonschema.Schema
	healthSelfReadinessErr             error
	operationObservationPlanOnce       sync.Once
	operationObservationPlan           *jsonschema.Schema
	operationObservationPlanErr        error
	healthRegistryOperationsPageV2Once sync.Once
	healthRegistryOperationsPageV2     *jsonschema.Schema
	healthRegistryOperationsPageV2Err  error
	healthRegistryAPIMetadataOnce      sync.Once
	healthRegistryAPIMetadata          *jsonschema.Schema
	healthRegistryAPIMetadataErr       error
	healthRegistryMetadataPinOnce      sync.Once
	healthRegistryMetadataPin          *jsonschema.Schema
	healthRegistryMetadataPinErr       error
	healthOperationPlanProbeV1Once     sync.Once
	healthOperationPlanProbeV1         *jsonschema.Schema
	healthOperationPlanProbeV1Err      error
	healthLivenessListV1Once           sync.Once
	healthLivenessListV1               *jsonschema.Schema
	healthLivenessListV1Err            error
	healthLivenessDetailV1Once         sync.Once
	healthLivenessDetailV1             *jsonschema.Schema
	healthLivenessDetailV1Err          error
	pipelineFreshnessReceiptV1Once     sync.Once
	pipelineFreshnessReceiptV1         *jsonschema.Schema
	pipelineFreshnessReceiptV1Err      error
	pipelineFreshnessStatusV1Once      sync.Once
	pipelineFreshnessStatusV1          *jsonschema.Schema
	pipelineFreshnessStatusV1Err       error
	pipelineReleaseGateV1Once          sync.Once
	pipelineReleaseGateV1              *jsonschema.Schema
	pipelineReleaseGateV1Err           error
	jobJudgmentV1Once                  sync.Once
	jobJudgmentV1                      *jsonschema.Schema
	jobJudgmentV1Err                   error
	pipelineJobHistoryV1Once           sync.Once
	pipelineJobHistoryV1               *jsonschema.Schema
	pipelineJobHistoryV1Err            error
	healthSpecSweepV1Once              sync.Once
	healthSpecSweepV1                  *jsonschema.Schema
	healthSpecSweepV1Err               error
	healthCoverageLookupV1Once         sync.Once
	healthCoverageLookupV1             *jsonschema.Schema
	healthCoverageLookupV1Err          error
	productDeliveryConfigV1Once        sync.Once
	productDeliveryConfigV1            *jsonschema.Schema
	productDeliveryConfigV1Err         error
	productDeliveryReportV1Once        sync.Once
	productDeliveryReportV1            *jsonschema.Schema
	productDeliveryReportV1Err         error
	productDeliveryStatusV1Once        sync.Once
	productDeliveryStatusV1            *jsonschema.Schema
	productDeliveryStatusV1Err         error
)

var (
	healthPublicStatusCompatOnce sync.Once
	healthPublicStatusCompat     *jsonschema.Schema
	healthPublicStatusCompatErr  error
)

func ValidateHealthProbeV1(data []byte) error {
	healthProbeOnce.Do(func() {
		healthProbe, healthProbeErr = compile(healthProbeSchema, "https://schemas.datapan.dev/datapan.health-probe.v1.schema.json")
	})
	return validate(data, healthProbe, healthProbeErr, "receipt")
}

// ValidateHealthArchiveV1 only accepts the intentionally minimized public
// observation projection. Detailed receipts never cross this boundary.
func ValidateHealthArchiveV1(data []byte) error {
	healthArchiveOnce.Do(func() {
		healthArchive, healthArchiveErr = compile(healthArchiveSchema, "https://schemas.datapan.dev/datapan.health-archive.v1.schema.json")
	})
	return validate(data, healthArchive, healthArchiveErr, "archive observation")
}

func ValidateHealthPublicStatusV1(data []byte) error {
	healthPublicStatusOnce.Do(func() {
		healthPublicStatus, healthPublicStatusErr = compile(healthPublicStatusSchema, "https://schemas.datapan.dev/datapan.health-public-status.v1.schema.json")
	})
	return validate(data, healthPublicStatus, healthPublicStatusErr, "public status")
}

// ValidateHealthPublicStatusCompatibilityV1 accepts only the historical,
// browser-safe v1 shape consumed by the installed Status gateway. The current
// Health-owned status document has additional incident-state fields and is
// validated separately by ValidateHealthPublicStatusV1.
func ValidateHealthPublicStatusCompatibilityV1(data []byte) error {
	healthPublicStatusCompatOnce.Do(func() {
		healthPublicStatusCompat, healthPublicStatusCompatErr = compile(healthPublicStatusCompatibilitySchema, "https://schemas.datapan.dev/datapan.health-public-status.compatibility.v1.schema.json")
	})
	return validate(data, healthPublicStatusCompat, healthPublicStatusCompatErr, "public status compatibility projection")
}

func ValidateServiceStatusV1(data []byte) error {
	serviceStatusOnce.Do(func() {
		serviceStatus, serviceStatusErr = compile(serviceStatusSchema, "https://schemas.datapan.dev/datapan.service-status.v1.schema.json")
	})
	return validate(data, serviceStatus, serviceStatusErr, "service status")
}

func ValidateDependencyObservationV1(data []byte) error {
	dependencyObservationOnce.Do(func() {
		dependencyObservation, dependencyObservationErr = compile(dependencyObservationSchema, "https://schemas.datapan.dev/datapan.dependency-observation.v1.schema.json")
	})
	return validate(data, dependencyObservation, dependencyObservationErr, "dependency observation")
}

func ValidateLegacyDependencyStatusV1(data []byte) error {
	legacyDependencyOnce.Do(func() {
		legacyDependency, legacyDependencyErr = compile(legacyDependencySchema, "https://schemas.datapan.dev/datapan.dependency-status-legacy.v1.schema.json")
	})
	return validate(data, legacyDependency, legacyDependencyErr, "legacy dependency status")
}

func ValidateHealthPublicDiagnosisSnapshotV1(data []byte) error {
	healthPublicDiagnosisSnapshotOnce.Do(func() {
		healthPublicDiagnosisSnapshot, healthPublicDiagnosisSnapshotErr = compile(healthPublicDiagnosisSnapshotSchema, "https://schemas.datapan.dev/datapan.health-public-diagnosis-snapshot.v1.schema.json")
	})
	return validate(data, healthPublicDiagnosisSnapshot, healthPublicDiagnosisSnapshotErr, "public diagnosis snapshot")
}

// ValidateHealthBoundedObservationRunV1 validates the private Health producer
// receipt used to replace Registry-side bounded provider execution. It is not
// a public status or archive schema.
func ValidateHealthBoundedObservationRunV1(data []byte) error {
	healthBoundedObservationRunOnce.Do(func() {
		healthBoundedObservationRun, healthBoundedObservationRunErr = compile(healthBoundedObservationRunSchema, "https://schemas.datapan.dev/datapan.health-bounded-observation-run.v1.schema.json")
	})
	return validate(data, healthBoundedObservationRun, healthBoundedObservationRunErr, "bounded observation run")
}

// ValidateHealthScheduleCoverageV1 validates private queue/coverage evidence.
// It is intentionally not a provider-observation, public-status, or archive
// contract.
func ValidateHealthScheduleCoverageV1(data []byte) error {
	healthScheduleCoverageOnce.Do(func() {
		healthScheduleCoverage, healthScheduleCoverageErr = compile(healthScheduleCoverageSchema, "https://schemas.datapan.dev/datapan.health-schedule-coverage.v1.schema.json")
	})
	return validate(data, healthScheduleCoverage, healthScheduleCoverageErr, "schedule coverage")
}

// ValidateHealthSelfReadinessV1 validates the private scheduler's aggregate
// readiness response before any status fields are projected to public HTML.
func ValidateHealthSelfReadinessV1(data []byte) error {
	healthSelfReadinessOnce.Do(func() {
		healthSelfReadiness, healthSelfReadinessErr = compile(healthSelfReadinessSchema, "https://schemas.datapan.dev/datapan.health-self-readiness.v1.schema.json")
	})
	return validate(data, healthSelfReadiness, healthSelfReadinessErr, "Health self-readiness")
}

// ValidateOperationObservationPlanV1 validates a Registry-owned operation
// plan, shard, or index against the exact schema pinned by Health.
func ValidateOperationObservationPlanV1(data []byte) error {
	operationObservationPlanOnce.Do(func() {
		operationObservationPlan, operationObservationPlanErr = compile(operationObservationPlanSchema, "https://schemas.datapan.dev/datapan.operation-observation-plan.v1.schema.json")
	})
	return validate(data, operationObservationPlan, operationObservationPlanErr, "operation observation plan")
}

// ValidateHealthOperationPlanProbeV1 validates the CLI's redacted per-attempt
// receipt contract. Callers must also check its identity against their pinned
// plan and attempt.
func ValidateHealthOperationPlanProbeV1(data []byte) error {
	healthOperationPlanProbeV1Once.Do(func() {
		healthOperationPlanProbeV1, healthOperationPlanProbeV1Err = compile(healthOperationPlanProbeV1Schema, "https://schemas.datapan.dev/datapan.health-operation-plan-probe.v1.schema.json")
	})
	return validate(data, healthOperationPlanProbeV1, healthOperationPlanProbeV1Err, "health operation-plan probe receipt")
}

// ValidateHealthRegistryOperationsPageV2 validates the bounded public
// Registry operation read model. The existing v1 canary DTO remains separate.
func ValidateHealthRegistryOperationsPageV2(data []byte) error {
	healthRegistryOperationsPageV2Once.Do(func() {
		healthRegistryOperationsPageV2, healthRegistryOperationsPageV2Err = compile(healthRegistryOperationsPageV2Schema, "https://schemas.datapan.dev/datapan.health-registry-operations-page.v2.schema.json")
	})
	return validate(data, healthRegistryOperationsPageV2, healthRegistryOperationsPageV2Err, "Registry operations page v2")
}

// ValidateHealthLivenessListV1 validates the paginated summary-only
// /datapan/v1/liveness response. Entries must not include history.
func ValidateHealthLivenessListV1(data []byte) error {
	healthLivenessListV1Once.Do(func() {
		healthLivenessListV1, healthLivenessListV1Err = compile(healthLivenessListV1Schema, "https://schemas.datapan.dev/datapan.health-liveness-list.v1.schema.json")
	})
	return validate(data, healthLivenessListV1, healthLivenessListV1Err, "liveness list v1")
}

// ValidateHealthLivenessDetailV1 validates the single-dataset
// /datapan/v1/liveness/{dataset_id} response with compact.v1 history tuples.
func ValidateHealthLivenessDetailV1(data []byte) error {
	healthLivenessDetailV1Once.Do(func() {
		healthLivenessDetailV1, healthLivenessDetailV1Err = compile(healthLivenessDetailV1Schema, "https://schemas.datapan.dev/datapan.health-liveness-detail.v1.schema.json")
	})
	return validate(data, healthLivenessDetailV1, healthLivenessDetailV1Err, "liveness detail v1")
}

// ValidatePipelineFreshnessReceiptV1 validates the redacted internal
// collection/projection freshness receipt before Health evaluates thresholds.
func ValidatePipelineFreshnessReceiptV1(data []byte) error {
	pipelineFreshnessReceiptV1Once.Do(func() {
		pipelineFreshnessReceiptV1, pipelineFreshnessReceiptV1Err = compile(pipelineFreshnessReceiptV1Schema, "https://schemas.datapan.dev/datapan.pipeline-freshness-receipt.v1.schema.json")
	})
	return validate(data, pipelineFreshnessReceiptV1, pipelineFreshnessReceiptV1Err, "pipeline freshness receipt v1")
}

// ValidatePipelineFreshnessStatusV1 validates the public
// /datapan/v1/pipelines status response.
func ValidatePipelineFreshnessStatusV1(data []byte) error {
	pipelineFreshnessStatusV1Once.Do(func() {
		pipelineFreshnessStatusV1, pipelineFreshnessStatusV1Err = compile(pipelineFreshnessStatusV1Schema, "https://schemas.datapan.dev/datapan.pipeline-freshness-status.v1.schema.json")
	})
	return validate(data, pipelineFreshnessStatusV1, pipelineFreshnessStatusV1Err, "pipeline freshness status v1")
}

// ValidatePipelineReleaseGateV1 validates the /datapan/v1/pipelines/gate and
// health-pipeline-gate CLI verdict.
func ValidatePipelineReleaseGateV1(data []byte) error {
	pipelineReleaseGateV1Once.Do(func() {
		pipelineReleaseGateV1, pipelineReleaseGateV1Err = compile(pipelineReleaseGateV1Schema, "https://schemas.datapan.dev/datapan.pipeline-release-gate.v1.schema.json")
	})
	return validate(data, pipelineReleaseGateV1, pipelineReleaseGateV1Err, "pipeline release gate v1")
}

// ValidateHealthSpecSweepV1 validates the redacted /datapan/v1/coverage
// universal spec-driven sweep summary document.
func ValidateHealthSpecSweepV1(data []byte) error {
	healthSpecSweepV1Once.Do(func() {
		healthSpecSweepV1, healthSpecSweepV1Err = compile(healthSpecSweepV1Schema, "https://schemas.datapan.dev/datapan.health-spec-sweep.v1.schema.json")
	})
	return validate(data, healthSpecSweepV1, healthSpecSweepV1Err, "health spec sweep v1")
}

// ValidateHealthCoverageLookupV1 validates the /datapan/v1/coverage/lookup
// per-dataset verdict response.
func ValidateHealthCoverageLookupV1(data []byte) error {
	healthCoverageLookupV1Once.Do(func() {
		healthCoverageLookupV1, healthCoverageLookupV1Err = compile(healthCoverageLookupV1Schema, "https://schemas.datapan.dev/datapan.health-coverage-lookup.v1.schema.json")
	})
	return validate(data, healthCoverageLookupV1, healthCoverageLookupV1Err, "health coverage lookup v1")
}

// ValidateProductDeliveryConfigV1 validates the bounded, credential-free
// product delivery monitor configuration.
func ValidateProductDeliveryConfigV1(data []byte) error {
	productDeliveryConfigV1Once.Do(func() {
		productDeliveryConfigV1, productDeliveryConfigV1Err = compile(productDeliveryConfigV1Schema, "https://schemas.datapan.dev/datapan.health-product-delivery-config.v1.schema.json")
	})
	return validate(data, productDeliveryConfigV1, productDeliveryConfigV1Err, "product delivery config")
}

// ValidateProductDeliveryReportV1 validates the redacted product delivery
// monitor report emitted by the isolated command.
func ValidateProductDeliveryReportV1(data []byte) error {
	productDeliveryReportV1Once.Do(func() {
		productDeliveryReportV1, productDeliveryReportV1Err = compile(productDeliveryReportV1Schema, "https://schemas.datapan.dev/datapan.health-product-delivery-report.v1.schema.json")
	})
	return validate(data, productDeliveryReportV1, productDeliveryReportV1Err, "product delivery report")
}

// ValidateProductDeliveryStatusV1 validates the separate non-SQLite JSON
// liveness/freshness status file.
func ValidateProductDeliveryStatusV1(data []byte) error {
	productDeliveryStatusV1Once.Do(func() {
		productDeliveryStatusV1, productDeliveryStatusV1Err = compile(productDeliveryStatusV1Schema, "https://schemas.datapan.dev/datapan.health-product-delivery-status.v1.schema.json")
	})
	return validate(data, productDeliveryStatusV1, productDeliveryStatusV1Err, "product delivery status")
}

// HealthRegistryOperationsPageV2SchemaSHA256 returns the exact Health-owned
// bounded Registry-operation page contract embedded in this build.
func HealthRegistryOperationsPageV2SchemaSHA256() string {
	sum := sha256.Sum256(healthRegistryOperationsPageV2Schema)
	return hex.EncodeToString(sum[:])
}

// OperationObservationPlanV1SchemaSHA256 returns the digest of the exact
// embedded Registry contract bytes pinned into this Health build.
func OperationObservationPlanV1SchemaSHA256() string {
	sum := sha256.Sum256(operationObservationPlanSchema)
	return hex.EncodeToString(sum[:])
}

// HealthOperationPlanProbeV1SchemaSHA256 returns the exact CLI receipt schema
// bytes embedded in this Health build.
func HealthOperationPlanProbeV1SchemaSHA256() string {
	sum := sha256.Sum256(healthOperationPlanProbeV1Schema)
	return hex.EncodeToString(sum[:])
}

func ValidateHealthRegistryAPIMetadataV1(data []byte) error {
	healthRegistryAPIMetadataOnce.Do(func() {
		healthRegistryAPIMetadata, healthRegistryAPIMetadataErr = compile(healthRegistryAPIMetadataSchema, "https://schemas.datapan.dev/datapan.health-registry-api-metadata.v1.schema.json")
	})
	return validate(data, healthRegistryAPIMetadata, healthRegistryAPIMetadataErr, "Registry API metadata")
}

func ValidateHealthRegistryAPIMetadataSourcePinV1(data []byte) error {
	healthRegistryMetadataPinOnce.Do(func() {
		healthRegistryMetadataPin, healthRegistryMetadataPinErr = compile(healthRegistryAPIMetadataSourcePinSchema, "https://schemas.datapan.dev/datapan.health-registry-api-metadata-source-pin.v1.schema.json")
	})
	return validate(data, healthRegistryMetadataPin, healthRegistryMetadataPinErr, "Registry API metadata source pin")
}

// ValidateRegistryOperationDocumentEvidenceV2 validates an exact Registry
// release-bound operation-document schema copy and one bounded evidence row.
func ValidateRegistryOperationDocumentEvidenceV2(data, sourceSchema []byte) error {
	const schemaSHA256 = "d6edb7dad63b9d7cdac6753fc02cba962cb8d96d7c01119c031935abfc973108"
	sum := sha256.Sum256(sourceSchema)
	if hex.EncodeToString(sum[:]) != schemaSHA256 {
		return errors.New("Registry operation evidence schema digest mismatch")
	}
	compiled, err := compile(sourceSchema, "https://schemas.datapan.dev/datapan.operation-document-evidence.v2.schema.json")
	return validate(data, compiled, err, "Registry operation document evidence")
}

func compile(source []byte, uri string) (*jsonschema.Schema, error) {
	var document any
	if err := json.Unmarshal(source, &document); err != nil {
		return nil, err
	}
	compiler := jsonschema.NewCompiler()
	compiler.AssertFormat()
	if err := compiler.AddResource(uri, document); err != nil {
		return nil, err
	}
	return compiler.Compile(uri)
}

func validate(data []byte, schema *jsonschema.Schema, schemaErr error, kind string) error {
	if schemaErr != nil {
		return schemaErr
	}
	var instance any
	if err := json.Unmarshal(data, &instance); err != nil {
		return errors.New(kind + " is not valid JSON")
	}
	if err := schema.Validate(instance); err != nil {
		return errors.New(kind + " does not match its pinned schema")
	}
	return nil
}

// ValidateJobJudgmentV1 validates one strict per-job judgment record.
func ValidateJobJudgmentV1(data []byte) error {
	jobJudgmentV1Once.Do(func() {
		jobJudgmentV1, jobJudgmentV1Err = compile(jobJudgmentV1Schema, "https://schemas.datapan.dev/datapan.job-judgment.v1.schema.json")
	})
	return validate(data, jobJudgmentV1, jobJudgmentV1Err, "job judgment v1")
}

// ValidatePipelineJobHistoryV1 validates the private bounded job history
// response before it is written by the handler.
func ValidatePipelineJobHistoryV1(data []byte) error {
	pipelineJobHistoryV1Once.Do(func() {
		pipelineJobHistoryV1, pipelineJobHistoryV1Err = compile(pipelineJobHistoryV1Schema, "https://schemas.datapan.dev/datapan.pipeline-job-history.v1.schema.json")
	})
	return validate(data, pipelineJobHistoryV1, pipelineJobHistoryV1Err, "pipeline job history v1")
}
