package health

import (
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
	} {
		if strings.Contains(publicStatusHTMLTemplate, old) {
			t.Fatalf("public HTML template still contains internal wording %q", old)
		}
	}
	for _, want := range []string{
		"<h2 id=\"data-freshness-heading\">데이터 갱신 상태</h2>",
		"서비스 상태와 따로, 수집한 데이터가 실제로 새로 바뀌었는지 보여 줍니다. 확인하지 못한 항목은 정상으로 세지 않습니다.",
		"<a href=\"/datapan/v1/pipelines\">데이터 갱신 상태 JSON</a>",
		"<a href=\"/datapan/v1/services\">서비스 상태 JSON</a>",
		"<p>상태 JSON: <a href=\"/datapan/v1/dependencies\">검사 결과 JSON</a> · <a href=\"/datapan/v1/services\">서비스 상태 JSON</a></p>",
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
			name:       "awaiting_first_execution",
			status:     PipelineDomainStatus{Domain: "assembly", State: PipelineStateAwaitingFirstExecution, Severity: PipelineSeverityUnknown, ExpectedRefreshHours: 24, StallThresholdHours: 48, PreStartHistoryUnknown: true},
			stateLabel: "첫 실행 대기",
			chipClass:  "data-chip-unobserved",
			detail:     "아직 첫 수집 시각이 되지 않았습니다 · 시작 이전 이력 미확인",
		},
		{
			name:       "healthy",
			status:     PipelineDomainStatus{Domain: "assembly", State: PipelineStateHealthy, Severity: PipelineSeverityOK, ExpectedRefreshHours: 24, StallThresholdHours: 48},
			stateLabel: "정상 갱신",
			chipClass:  "data-chip-fresh",
			detail:     "갱신 주기 24시간 · 48시간 넘으면 경고",
		},
		{
			name: "content_stalled_with_hours",
			status: PipelineDomainStatus{
				Domain: "fsc", State: PipelineStateContentStalled, Severity: PipelineSeverityCritical,
				ExpectedRefreshHours: 24, StallThresholdHours: 48,
				ContentStallHours: func() *float64 { v := 50.0; return &v }(),
			},
			stateLabel: "내용 정체",
			chipClass:  "data-chip-lag",
			detail:     "데이터가 50.0시간 동안 바뀌지 않음 (48시간 초과라 경고)",
		},
		{
			name:       "content_stalled_without_hours",
			status:     PipelineDomainStatus{Domain: "fsc", State: PipelineStateContentStalled, Severity: PipelineSeverityCritical, ExpectedRefreshHours: 24, StallThresholdHours: 48},
			stateLabel: "내용 정체",
			chipClass:  "data-chip-lag",
			detail:     "데이터 내용이 그대로임 (48시간 넘으면 경고)",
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
			stateLabel: "관측 불가",
			chipClass:  "data-chip-unobserved",
			detail:     "수집 결과 연결을 확인하지 못함 (정상으로 세지 않음) · 관측 기간 7일 미만",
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
