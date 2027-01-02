package health

import (
	"fmt"
	"strings"
)

func buildPublicHTMLDataFreshness(status PipelineFreshnessStatusDocument) *publicHTMLDataFreshness {
	labels := map[string]string{
		"weather":  "날씨 예보",
		"camping":  "캠핑",
		"fsc":      "금융",
		"macro":    "거시",
		"assembly": "국회",
	}
	rows := make([]publicHTMLDataFreshnessRow, 0, len(status.Domains))
	for _, d := range status.Domains {
		row := publicHTMLDataFreshnessRow{
			Label: labels[d.Domain],
		}
		if row.Label == "" {
			row.Label = d.Domain
		}
		switch d.State {
		case PipelineStateHealthy:
			row.StateLabel = "정상 갱신"
			row.ChipClass = "data-chip-fresh"
			row.Detail = fmt.Sprintf("주기 %d시간 · 임계 %d시간", d.ExpectedRefreshHours, d.StallThresholdHours)
		case PipelineStateContentStalled:
			row.StateLabel = "내용 정체"
			row.ChipClass = "data-chip-lag"
			if d.ContentStallHours != nil {
				row.Detail = fmt.Sprintf("내용 %.1f시간 정체 (임계 %d시간 초과)", *d.ContentStallHours, d.StallThresholdHours)
			} else {
				row.Detail = fmt.Sprintf("내용 해시 무변화 (임계 %d시간)", d.StallThresholdHours)
			}
		case PipelineStateProjectionStalled:
			row.StateLabel = "투영 정지"
			row.ChipClass = "data-chip-lag"
			row.Detail = "수집은 성공했으나 DB 투영이 정지됨"
		case PipelineStateProjectionLag:
			row.StateLabel = "투영 지연"
			row.ChipClass = "data-chip-lag"
			row.Detail = "수집 대비 DB 투영이 임계 시간을 초과함"
		case PipelineStateDataDateStalled:
			row.StateLabel = "기준일 정체"
			row.ChipClass = "data-chip-lag"
			row.Detail = "데이터 기준일 또는 반영 건수가 갱신되지 않음"
		case PipelineStateStale:
			row.StateLabel = "갱신 지연"
			row.ChipClass = "data-chip-lag"
			row.Detail = "영수증 또는 마지막 갱신 시각이 만료됨"
		case PipelineStatePaused:
			row.StateLabel = "정책 중단"
			row.ChipClass = "data-chip-paused"
			row.Detail = "수집 정책상 일시 중단 유지"
		case PipelineStateAwaitingFirstExecution:
			row.StateLabel = "첫 실행 대기"
			row.ChipClass = "data-chip-unobserved"
			row.Detail = "아직 예정된 실행 칸이 없습니다"
		default:
			row.StateLabel = "관측 불가"
			row.ChipClass = "data-chip-unobserved"
			row.Detail = "영수증 미연결 (정상으로 합산하지 않음)"
		}
		notes := make([]string, 0, 2)
		if d.PreStartHistoryUnknown {
			notes = append(notes, "시작 이전 이력 미확인")
		}
		if d.ObservationPeriodShort {
			notes = append(notes, "관측 기간 7일 미만")
		}
		if len(notes) > 0 {
			if row.Detail != "" {
				row.Detail += " · " + strings.Join(notes, " · ")
			} else {
				row.Detail = strings.Join(notes, " · ")
			}
		}
		rows = append(rows, row)
	}
	return &publicHTMLDataFreshness{Rows: rows}
}
