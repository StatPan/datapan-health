package health

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestPublicStatusHTMLUsesPlainWording(t *testing.T) {
	for _, old := range []string{
		"업스트림·투영 신선도",
		"별도 축",
		"산출물의 실제 내용 전진",
		"임계",
		"실행 칸",
		"기계 판독",
		"투영",
		"영수증",
		"관측 불가",
		"내용 정체",
		"관측 기간 7일 미만",
		"초과라 경고",
		"응답·계약·배포 식별자 기준 상태입니다",
	} {
		if strings.Contains(publicStatusHTMLTemplate, old) {
			t.Fatalf("public HTML template still contains internal wording %q", old)
		}
	}
	for _, want := range []string{
		"body{margin:0;line-height:1.55;word-break:keep-all}",
		".status-item + .status-list{margin-top:12px}",
		"<h2 id=\"data-freshness-heading\">데이터 갱신 상태</h2>",
		"서비스 상태와 따로, 수집한 데이터가 실제로 새로 바뀌었는지 보여 줍니다. 확인하지 못한 항목은 정상으로 세지 않습니다.",
		"<a href=\"/datapan/v1/pipelines\">데이터 갱신 상태 JSON</a>",
		"<a href=\"/datapan/v1/services\">서비스 상태 JSON</a>",
		"<p>상태 JSON: <a href=\"/datapan/v1/dependencies\">검사 결과 JSON</a> · <a href=\"/datapan/v1/services\">서비스 상태 JSON</a></p>",
		"<p>고객이 직접 호출하는 Datapan 서비스 4종이 실제로 응답하는지, 약속한 형식과 배포된 버전이 맞는지 확인한 결과입니다. 데이터 갱신 상태와는 따로 표시합니다.</p>",
		".data-chip-unobserved{border-color:#475569;background:#e2e8f0;color:#1f2937;font-weight:700}",
	} {
		if !strings.Contains(publicStatusHTMLTemplate, want) {
			t.Fatalf("public HTML template missing updated wording/style %q", want)
		}
	}
}

func TestPublicDataFreshnessHTMLUsesPlainWording(t *testing.T) {
	cases := []struct {
		name       string
		status     PipelineDomainStatus
		stateLabel string
		chipClass  string
		detail     string
	}{
		{
			name: "awaiting_first_execution",
			status: PipelineDomainStatus{
				Domain: "assembly", State: PipelineStateAwaitingFirstExecution, Severity: PipelineSeverityUnknown,
				ExpectedRefreshHours: 24, StallThresholdHours: 48,
				PreStartHistoryUnknown: true, ObservationPeriodShort: true,
			},
			stateLabel: "첫 실행 대기",
			chipClass:  "data-chip-unobserved",
			detail:     "아직 첫 수집 시각이 되지 않았습니다 · 수집 시작 전 기록은 확인할 수 없음 · 기록을 모은 지 7일이 안 됨",
		},
		{
			name:       "healthy",
			status:     PipelineDomainStatus{Domain: "assembly", State: PipelineStateHealthy, Severity: PipelineSeverityOK, ExpectedRefreshHours: 24, StallThresholdHours: 48},
			stateLabel: "정상 갱신",
			chipClass:  "data-chip-fresh",
			detail:     "갱신 주기 24시간 · 기준 48시간 넘으면 경고",
		},
		{
			name: "content_stalled_with_hours",
			status: PipelineDomainStatus{
				Domain: "fsc", State: PipelineStateContentStalled, Severity: PipelineSeverityCritical,
				ExpectedRefreshHours: 24, StallThresholdHours: 48,
				ContentStallHours: func() *float64 { v := 50.0; return &v }(),
			},
			stateLabel: "새 내용 없음",
			chipClass:  "data-chip-lag",
			detail:     "데이터가 50.0시간 동안 바뀌지 않음 (기준 48시간 초과)",
		},
		{
			name:       "content_stalled_without_hours",
			status:     PipelineDomainStatus{Domain: "fsc", State: PipelineStateContentStalled, Severity: PipelineSeverityCritical, ExpectedRefreshHours: 24, StallThresholdHours: 48},
			stateLabel: "새 내용 없음",
			chipClass:  "data-chip-lag",
			detail:     "데이터 내용이 그대로임 (기준 48시간 초과)",
		},
		{
			name:       "projection_stalled",
			status:     PipelineDomainStatus{Domain: "weather", State: PipelineStateProjectionStalled, Severity: PipelineSeverityCritical, ExpectedRefreshHours: 6, StallThresholdHours: 12},
			stateLabel: "DB 반영 멈춤",
			chipClass:  "data-chip-lag",
			detail:     "수집은 성공했지만 DB 반영이 멈춤",
		},
		{
			name:       "projection_lag",
			status:     PipelineDomainStatus{Domain: "weather", State: PipelineStateProjectionLag, Severity: PipelineSeverityWarn, ExpectedRefreshHours: 6, StallThresholdHours: 12},
			stateLabel: "DB 반영 지연",
			chipClass:  "data-chip-lag",
			detail:     "수집은 끝났지만 DB 반영이 오래 걸림",
		},
		{
			name:       "data_date_stalled",
			status:     PipelineDomainStatus{Domain: "macro", State: PipelineStateDataDateStalled, Severity: PipelineSeverityWarn, ExpectedRefreshHours: 24, StallThresholdHours: 48},
			stateLabel: "기준일 정체",
			chipClass:  "data-chip-lag",
			detail:     "데이터 기준일 또는 반영 건수가 갱신되지 않음",
		},
		{
			name:       "stale",
			status:     PipelineDomainStatus{Domain: "camping", State: PipelineStateStale, Severity: PipelineSeverityWarn, ExpectedRefreshHours: 24, StallThresholdHours: 48},
			stateLabel: "갱신 지연",
			chipClass:  "data-chip-lag",
			detail:     "마지막 갱신 기록이 오래됨",
		},
		{
			name:       "paused",
			status:     PipelineDomainStatus{Domain: "camping", State: PipelineStatePaused, Severity: PipelineSeverityOK, ExpectedRefreshHours: 24, StallThresholdHours: 48},
			stateLabel: "정책 중단",
			chipClass:  "data-chip-paused",
			detail:     "수집 정책상 일시 중단 유지",
		},
		{
			name:       "unknown_default",
			status:     PipelineDomainStatus{Domain: "macro", State: PipelineStateUnknown, Severity: PipelineSeverityUnknown, ExpectedRefreshHours: 24, StallThresholdHours: 48, ObservationPeriodShort: true},
			stateLabel: "확인 못 함",
			chipClass:  "data-chip-unobserved",
			detail:     "수집 결과 연결을 확인하지 못함 (정상으로 세지 않음) · 기록을 모은 지 7일이 안 됨",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			data := buildPublicHTMLDataFreshness(PipelineFreshnessStatusDocument{Domains: []PipelineDomainStatus{tc.status}})
			if len(data.Rows) != 1 {
				t.Fatalf("rows=%d want 1", len(data.Rows))
			}
			row := data.Rows[0]
			if row.StateLabel != tc.stateLabel || row.ChipClass != tc.chipClass || row.Detail != tc.detail {
				t.Fatalf("row=%+v want label=%q class=%q detail=%q", row, tc.stateLabel, tc.chipClass, tc.detail)
			}
			if row.ChipClass == "data-chip-fresh" && tc.status.State != PipelineStateHealthy {
				t.Fatalf("non-normal state %s must not use normal chip class", tc.status.State)
			}
		})
	}
}

func TestUnknownStatusIsNotLighterThanWarning(t *testing.T) {
	if pipelineV2GroupWorstRank(PipelineSeverityUnknown) <= pipelineV2GroupWorstRank(PipelineSeverityWarn) {
		t.Fatalf("unknown group rank=%d must not be lower than warning rank=%d", pipelineV2GroupWorstRank(PipelineSeverityUnknown), pipelineV2GroupWorstRank(PipelineSeverityWarn))
	}
	unknownPriority := pipelineVerdictAggregatePriority(pipelineVerdictExecutionUnknown, PipelineSeverityUnknown, "execution_unknown")
	warnPriority := pipelineVerdictAggregatePriority(pipelineVerdictDataDateStalled, PipelineSeverityWarn, "data_date_stalled_warn")
	if unknownPriority <= warnPriority {
		t.Fatalf("unknown aggregate priority=%d must not be lower than warning priority=%d", unknownPriority, warnPriority)
	}
}

func publicStatusWordingFixtureHTML(t *testing.T) []byte {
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
		t.Fatalf("render public status wording fixture: %v", err)
	}
	return output.Bytes()
}

func TestPublicStatusHTMLRenderedFixtureUsesPlainWording(t *testing.T) {
	html := string(publicStatusWordingFixtureHTML(t))
	for _, old := range []string{
		"업스트림·투영 신선도",
		"별도 축",
		"산출물의 실제 내용 전진",
		"임계",
		"실행 칸",
		"기계 판독",
		"투영",
		"영수증",
		"관측 불가",
		"내용 정체",
		"관측 기간 7일 미만",
		"초과라 경고",
		"응답·계약·배포 식별자 기준 상태입니다",
	} {
		if strings.Contains(html, old) {
			t.Fatalf("rendered public status HTML still contains internal wording %q", old)
		}
	}
	for _, want := range []string{
		"Datapan 데이터 API",
		"Datapan Registry 배포",
		"Datapan Web / Atlas",
		"Datapan 관제",
		"실제로 응답하는지, 약속한 형식과 배포된 버전이 맞는지 확인한 결과입니다.",
		"데이터 갱신 상태",
		"서비스 상태와 따로, 수집한 데이터가 실제로 새로 바뀌었는지 보여 줍니다. 확인하지 못한 항목은 정상으로 세지 않습니다.",
		"첫 실행 대기",
		"아직 첫 수집 시각이 되지 않았습니다 · 수집 시작 전 기록은 확인할 수 없음 · 기록을 모은 지 7일이 안 됨",
		"새 내용 없음",
		"데이터가 50.0시간 동안 바뀌지 않음 (기준 48시간 초과)",
		"DB 반영 지연",
		"확인 못 함",
	} {
		if !strings.Contains(html, want) {
			t.Fatalf("rendered public status HTML missing updated wording %q", want)
		}
	}
}

func TestWritePublicStatusWordingFixture(t *testing.T) {
	outputPath := os.Getenv("PUBLIC_STATUS_WORDING_FIXTURE_OUT")
	if outputPath == "" {
		t.Skip("PUBLIC_STATUS_WORDING_FIXTURE_OUT is not set")
	}
	raw := publicStatusWordingFixtureHTML(t)
	if err := os.MkdirAll(filepath.Dir(outputPath), 0o755); err != nil {
		t.Fatalf("create fixture output directory: %v", err)
	}
	if err := os.WriteFile(outputPath, raw, 0o644); err != nil {
		t.Fatalf("write public status fixture: %v", err)
	}
}
