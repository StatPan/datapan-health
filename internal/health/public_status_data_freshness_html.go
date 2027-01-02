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
			row.Detail = fmt.Sprintf("갱신 주기 %d시간 · 기준 %d시간 넘으면 경고", d.ExpectedRefreshHours, d.StallThresholdHours)
		case PipelineStateContentStalled:
			row.StateLabel = "새 내용 없음"
			row.ChipClass = "data-chip-lag"
			if d.ContentStallHours != nil {
				row.Detail = fmt.Sprintf("데이터가 %.1f시간 동안 바뀌지 않음 (기준 %d시간 초과)", *d.ContentStallHours, d.StallThresholdHours)
			} else {
				row.Detail = fmt.Sprintf("데이터 내용이 그대로임 (기준 %d시간 초과)", d.StallThresholdHours)
			}
		case PipelineStateProjectionStalled:
			row.StateLabel = "DB 반영 멈춤"
			row.ChipClass = "data-chip-lag"
			row.Detail = "수집은 성공했지만 DB 반영이 멈춤"
		case PipelineStateProjectionLag:
			row.StateLabel = "DB 반영 지연"
			row.ChipClass = "data-chip-lag"
			row.Detail = "수집은 끝났지만 DB 반영이 오래 걸림"
		case PipelineStateDataDateStalled:
			row.StateLabel = "기준일 정체"
			row.ChipClass = "data-chip-lag"
			row.Detail = "데이터 기준일 또는 반영 건수가 갱신되지 않음"
		case PipelineStateStale:
			row.StateLabel = "갱신 지연"
			row.ChipClass = "data-chip-lag"
			row.Detail = "마지막 갱신 기록이 오래됨"
		case PipelineStatePaused:
			row.StateLabel = "정책 중단"
			row.ChipClass = "data-chip-paused"
			row.Detail = "수집 정책상 일시 중단 유지"
		case PipelineStateAwaitingFirstExecution:
			row.StateLabel = "첫 실행 대기"
			row.ChipClass = "data-chip-unobserved"
			row.Detail = "아직 첫 수집 시각이 되지 않았습니다"
		default:
			row.StateLabel = "확인 못 함"
			row.ChipClass = "data-chip-unobserved"
			row.Detail = "수집 결과 연결을 확인하지 못함 (정상으로 세지 않음)"
		}
		notes := make([]string, 0, 2)
		if d.PreStartHistoryUnknown {
			notes = append(notes, "수집 시작 전 기록은 확인할 수 없음")
		}
		if d.ObservationPeriodShort {
			notes = append(notes, "기록을 모은 지 7일이 안 됨")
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
