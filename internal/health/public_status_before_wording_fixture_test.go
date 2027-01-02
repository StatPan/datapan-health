package health

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"
)

func publicStatusBeforeWordingFixtureHTML(t *testing.T) []byte {
	t.Helper()
	contentStallHours := 50.0
	page := publicHTMLPage{
		PageTitle: "관제 상태",
		Intro:     "Datapan이 직접 제공하는 서비스 상태를 API 검사 결과와 구분합니다.",
		Services:  true,
		ServiceRows: []publicHTMLService{
			{Name: publicServiceDisplayName("dataset-api"), StatusLabel: "정상 확인됨", StatusClass: "badge-good"},
			{Name: publicServiceDisplayName("registry-distribution"), StatusLabel: "정상 확인됨", StatusClass: "badge-good"},
			{Name: publicServiceDisplayName("datapan-web-atlas"), StatusLabel: "정상 확인됨", StatusClass: "badge-good"},
			{
				Name: publicServiceDisplayName("datapan-health"), StatusLabel: "미확인", StatusClass: "badge-unknown",
				Reason: publicServiceUnknownReason("public_surface_unavailable"),
			},
		},
		DataFreshness: buildPublicHTMLDataFreshness(PipelineFreshnessStatusDocument{Domains: []PipelineDomainStatus{
			{
				Domain: "weather", State: PipelineStateAwaitingFirstExecution, Severity: PipelineSeverityUnknown,
				ExpectedRefreshHours: 6, StallThresholdHours: 12,
				PreStartHistoryUnknown: true, ObservationPeriodShort: true,
			},
			{Domain: "assembly", State: PipelineStateHealthy, Severity: PipelineSeverityOK, ExpectedRefreshHours: 24, StallThresholdHours: 48},
			{
				Domain: "fsc", State: PipelineStateContentStalled, Severity: PipelineSeverityCritical,
				ExpectedRefreshHours: 24, StallThresholdHours: 48, ContentStallHours: &contentStallHours,
			},
			{Domain: "camping", State: PipelineStateProjectionLag, Severity: PipelineSeverityWarn, ExpectedRefreshHours: 24, StallThresholdHours: 48},
			{Domain: "macro", State: PipelineStateUnknown, Severity: PipelineSeverityUnknown, ExpectedRefreshHours: 24, StallThresholdHours: 48, ObservationPeriodShort: true},
		}}),
	}
	var output bytes.Buffer
	if err := publicStatusPages.Execute(&output, page); err != nil {
		t.Fatalf("render public status before wording fixture: %v", err)
	}
	return output.Bytes()
}

func TestWritePublicStatusBeforeWordingFixture(t *testing.T) {
	outputPath := os.Getenv("PUBLIC_STATUS_WORDING_BEFORE_FIXTURE_OUT")
	if outputPath == "" {
		t.Skip("PUBLIC_STATUS_WORDING_BEFORE_FIXTURE_OUT is not set")
	}
	raw := publicStatusBeforeWordingFixtureHTML(t)
	if err := os.MkdirAll(filepath.Dir(outputPath), 0o755); err != nil {
		t.Fatalf("create before fixture output directory: %v", err)
	}
	if err := os.WriteFile(outputPath, raw, 0o644); err != nil {
		t.Fatalf("write public status before fixture: %v", err)
	}
}
