package health

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

type coverageDashboardSpecSource struct {
	doc          SpecSweepDocument
	err          error
	summaryCalls int
	lookupCalls  int
}

func (s *coverageDashboardSpecSource) Summary(context.Context) (SpecSweepDocument, error) {
	s.summaryCalls++
	if s.err != nil {
		return SpecSweepDocument{}, s.err
	}
	return s.doc, nil
}

func (s *coverageDashboardSpecSource) Lookup(context.Context, []string, time.Time) (CoverageLookupDocument, error) {
	s.lookupCalls++
	return CoverageLookupDocument{}, errors.New("dashboard must not call Lookup")
}

func serveCoverageDashboard(t *testing.T, source SpecSweepSource, target string) *httptest.ResponseRecorder {
	t.Helper()
	now := time.Now().UTC()
	entries := []LivenessEntry{
		buildLivenessEntry(
			LivenessTarget{
				DatasetID: "15084084", Title: "합성 API", Organization: "합성기관",
				OperationName: "합성기능", RequestCount: 10, Host: "apis.data.go.kr",
			},
			[]LivenessHistoryPoint{{
				CheckedAt: now.Format(time.RFC3339), Status: LivenessStatusOperational,
				HTTPStatus: 401, LatencyMS: 42, Reason: "AUTH_GATE_OK",
			}},
		),
		buildLivenessEntry(
			LivenessTarget{
				DatasetID: "15084085", Title: "합성 API 2", Organization: "합성기관",
				OperationName: "합성기능 2", RequestCount: 20, Host: "apis.data.go.kr",
			},
			[]LivenessHistoryPoint{
				{
					CheckedAt: now.Add(-time.Minute).Format(time.RFC3339), Status: LivenessStatusOperational,
					HTTPStatus: 401, LatencyMS: 42, Reason: "AUTH_GATE_OK",
				},
				{
					CheckedAt: now.Format(time.RFC3339), Status: LivenessStatusDegraded,
					HTTPStatus: 0, LatencyMS: 6001, Reason: "TIMEOUT",
				},
			},
		),
	}
	snap := BuildLivenessSnapshot(entries, 2, 500, now)
	handler, err := NewPublicStatusHandler(
		livenessTestPublicSource{doc: PublicStatusDocument{
			SchemaVersion: PublicStatusSchemaVersion, GeneratedAt: now, Operations: []PublicOperationStatus{},
		}},
		[]string{"https://datapan.statpan.com"},
	)
	if err != nil {
		t.Fatalf("NewPublicStatusHandler: %v", err)
	}
	handler.WithLivenessSource(StaticLivenessSource{Doc: snap})
	if source != nil {
		handler.WithSpecSweepSource(source)
	}
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, target, nil))
	return rec
}

func coverageDashboardNoProbeSummary(t *testing.T, now time.Time) SpecSweepDocument {
	t.Helper()
	entries := []DatasetSpecInput{{
		ID: "data_go_kr:1", Source: "data_go_kr", Organization: "테스트기관",
		UpdateCadence: "hourly", Status: "active", OperationsCount: 1,
		LastUpdatedAt: now.Add(-10 * time.Minute).UTC().Format(time.RFC3339),
	}}
	liveness := map[string]DatasetLiveObservation{
		"data_go_kr:1": {Present: true, Status: LivenessStatusOperational},
	}
	report := RunSpecSweepWithInputs(
		dashboardInventory(now, entries), nil, liveness,
		SpecSweepCanarySummary{Total: 10, Operational: 10}, nil, 5, nil,
		RetryPolicy{MaxRetries: 0}, nil, now, time.Millisecond, 1, SpecAutomationScheduled,
		dashboardCompleteInputs(now),
	)
	if report.Summary.DashboardAggregate == nil {
		t.Fatal("no-probe fixture missing dashboard aggregate")
	}
	return report.Summary
}

func TestLivenessDashboardCoverageGoodFigures(t *testing.T) {
	now := time.Now().UTC()
	report := dashboardFixtureReport(t, now, 94)
	source := &coverageDashboardSpecSource{doc: report.Summary}
	rec := serveCoverageDashboard(t, source, "/datapan/")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /datapan/ status=%d body=%s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	expectedAt := now.In(time.FixedZone("KST", 9*3600)).Format("2006-01-02 15:04:05 KST")
	for _, want := range []string{
		`id="coverage-heading">전수 판정<`,
		"전체 카탈로그 메타데이터 기준",
		"확정",
		"96 / 98",
		"판정 대상 확정률 97.96%",
		"전체 카탈로그 확정률 96.00%",
		"정상과 정체의 합계 · 임시 추정·미등록 제외",
		"차단",
		"원천 직접 확인 필요",
		"남은 작업 3개",
		"임시 추정 1건 · 미등록/비대상 1건 별도",
		"반증 시도",
		"1회",
		"원천에 직접 요청한 횟수",
		"반증 발견 여부는 측정하지 않았습니다",
		"자료 출처: Registry + Health",
		"대상 출처 공공데이터포털(data_go_kr)",
		"관측 시각 <time datetime=",
		expectedAt,
		"판정 대상 98개",
		"미등록/비대상 1개",
		"임시 추정 1개",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("dashboard coverage missing %q", want)
		}
	}
	for _, forbidden := range []string{
		"전수 판정 근거를 확인할 수 없습니다",
		strings.Repeat("a", 64),
		strings.Repeat("c", 40),
		strings.Repeat("d", 64),
		"분류된 발견",
		"dashboard_aggregate",
		"source_registry_sha256",
		"discovery_status",
	} {
		if strings.Contains(body, forbidden) {
			t.Fatalf("dashboard coverage leaked raw value %q", forbidden)
		}
	}
	if source.summaryCalls != 1 || source.lookupCalls != 0 {
		t.Fatalf("coverage source calls summary=%d lookup=%d", source.summaryCalls, source.lookupCalls)
	}
}

func TestLivenessDashboardAccessibilityMarkupAndStyles(t *testing.T) {
	now := time.Now().UTC()
	source := &coverageDashboardSpecSource{doc: dashboardFixtureReport(t, now, 94).Summary}
	rec := serveCoverageDashboard(t, source, "/datapan/")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /datapan/ status=%d body=%s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	for _, want := range []string{
		`<a class="skip-link" href="#main-content">본문으로 건너뛰기</a>`,
		`<header class="topbar">`,
		`<nav class="nav" aria-label="상태 메뉴">`,
		`<main id="main-content" class="wrap" tabindex="-1">`,
		`<footer class="foot">`,
		`<div class="foot-wrap">`,
		`role="search" aria-label="실시간 API 상태 검색 및 정렬"`,
		`aria-label="API명·기관명·ID 검색"`,
		`aria-label="정렬"`,
		`a:focus, button:focus, input:focus, select:focus { outline: 3px solid var(--blue); outline-offset: 2px; }`,
		`main:focus { outline: 3px solid var(--blue); outline-offset: -3px; }`,
		`.sr-only { position: absolute; width: 1px; height: 1px; padding: 0; margin: -1px; overflow: hidden; clip-path: inset(50%); border: 0; }`,
		`.wrap { max-width: 1280px; margin: 0 auto; padding: 24px 20px 0; }`,
		`.foot-wrap { max-width: 1280px; margin: 0 auto; padding: 0 20px 48px; }`,
		`<caption class="sr-only">실시간 API 상태 표</caption>`,
		`<div class="spark" role="img" aria-label="최근 점검 이력 1회, 최신순: 게이트 정상">`,
		`<div class="spark" role="img" aria-label="최근 점검 이력 2회, 최신순: 응답 시간초과 → 게이트 정상">`,
		`--muted: #526074`,
		`.skip-link { position: absolute;`,
		`.api-title { display: inline-flex; align-items: center; min-height: 44px;`,
		`.tab { display: inline-flex; align-items: center; justify-content: center; flex-wrap: wrap; gap: 6px; min-height: 44px;`,
		`.search-form button { min-height: 44px;`,
		`.pager a { display: inline-flex; align-items: center; justify-content: center; min-height: 44px;`,
		`.foot a { display: inline-flex; align-items: center; min-height: 44px;`,
		`.api-sub { font-size: 12px; color: var(--muted); margin-top: 2px; max-width: 420px; white-space: normal; overflow-wrap: anywhere; }`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("accessibility markup/style missing %q", want)
		}
	}
	for _, forbidden := range []string{
		"white-space: nowrap",
		"text-overflow: ellipsis",
		`aria-label="최근 점검 이력"`,
	} {
		if strings.Contains(body, forbidden) {
			t.Fatalf("accessibility generic/nowrap style still present %q", forbidden)
		}
	}

	mainClose := strings.Index(body, "</main>")
	footerWrap := strings.Index(body, `<div class="foot-wrap">`)
	footerStart := strings.Index(body, `<footer class="foot">`)
	if mainClose < 0 || footerWrap < 0 || footerStart < 0 || !(mainClose < footerWrap && footerWrap < footerStart) {
		t.Fatalf("footer must be contentinfo outside main and layout wrapper preserved: mainClose=%d footWrap=%d footerStart=%d", mainClose, footerWrap, footerStart)
	}
	tableStart := strings.Index(body, "<table>")
	captionStart := strings.Index(body, `<caption class="sr-only">실시간 API 상태 표</caption>`)
	theadStart := strings.Index(body, "<thead>")
	if tableStart < 0 || captionStart < 0 || theadStart < 0 || !(tableStart < captionStart && captionStart < theadStart) {
		t.Fatalf("table must be named by caption: table=%d caption=%d thead=%d", tableStart, captionStart, theadStart)
	}
	sparkSpans := strings.Count(body, `class="sp sp-`)
	hiddenSparkSpans := strings.Count(body, `aria-hidden="true"></span>`)
	if sparkSpans == 0 || hiddenSparkSpans < sparkSpans {
		t.Fatalf("history bars must be hidden from duplicate accessible names: bars=%d hidden=%d", sparkSpans, hiddenSparkSpans)
	}
}

func TestLivenessDashboardCoverageNoComparisonEvidence(t *testing.T) {
	now := time.Now().UTC()
	source := &coverageDashboardSpecSource{doc: coverageDashboardNoProbeSummary(t, now)}
	rec := serveCoverageDashboard(t, source, "/datapan/")
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /datapan/ status=%d body=%s", rec.Code, rec.Body.String())
	}
	body := rec.Body.String()
	for _, want := range []string{
		"반증 시도",
		"0회",
		"원천에 직접 요청한 횟수",
		"반증 발견 여부는 측정하지 않았습니다",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("no-comparison coverage missing %q", want)
		}
	}
	for _, forbidden := range []string{"분류된 발견", "무결성"} {
		if strings.Contains(body, forbidden) {
			t.Fatalf("no-comparison coverage made unsupported claim %q", forbidden)
		}
	}
	if source.summaryCalls != 1 || source.lookupCalls != 0 {
		t.Fatalf("coverage source calls summary=%d lookup=%d", source.summaryCalls, source.lookupCalls)
	}
}

func TestLivenessDashboardCoverageUnavailableEvidence(t *testing.T) {
	now := time.Now().UTC()
	good := dashboardFixtureReport(t, now, 94).Summary
	legacy := cloneSpecSweepDocument(good)
	legacy.DashboardAggregate = nil
	partial := cloneSpecSweepDocument(good)
	partial.InputCompleteness.Status = InputStatusPartial
	partial.InputCompleteness.LivenessComplete = false
	stale := cloneSpecSweepDocument(good)
	stale.GeneratedAt = now.Add(-maxSpecSweepSummaryAge - time.Minute).UTC().Format(time.RFC3339)
	stale.Provenance.SweptAt = stale.GeneratedAt

	cases := []struct {
		name   string
		source SpecSweepSource
		leak   string
	}{
		{name: "no source", source: nil},
		{name: "summary error", source: &coverageDashboardSpecSource{err: errors.New("synthetic_secret_error_marker")}, leak: "synthetic_secret_error_marker"},
		{name: "legacy missing aggregate", source: &coverageDashboardSpecSource{doc: legacy}},
		{name: "partial evidence", source: &coverageDashboardSpecSource{doc: partial}},
		{name: "expired evidence", source: &coverageDashboardSpecSource{doc: stale}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := serveCoverageDashboard(t, tc.source, "/datapan/?status=operational")
			if rec.Code != http.StatusOK {
				t.Fatalf("GET /datapan/ status=%d body=%s", rec.Code, rec.Body.String())
			}
			body := rec.Body.String()
			for _, want := range []string{
				"전수 판정",
				"전체 카탈로그 메타데이터 기준",
				"전수 판정 근거를 확인할 수 없습니다",
				"수치를 표시하지 않습니다",
			} {
				if !strings.Contains(body, want) {
					t.Fatalf("unavailable coverage missing %q", want)
				}
			}
			for _, forbidden := range []string{
				`<dl class="coverage-grid">`, "확정", "반증 시도", "0회", "0 / 0",
				"Registry + Health", "관측 시각", "판정 대상",
			} {
				if strings.Contains(body, forbidden) {
					t.Fatalf("unavailable coverage exposed %q", forbidden)
				}
			}
			if tc.leak != "" && strings.Contains(body, tc.leak) {
				t.Fatalf("unavailable coverage leaked %q", tc.leak)
			}
			if tc.source != nil {
				counting := tc.source.(*coverageDashboardSpecSource)
				if counting.summaryCalls != 1 || counting.lookupCalls != 0 {
					t.Fatalf("coverage source calls summary=%d lookup=%d", counting.summaryCalls, counting.lookupCalls)
				}
			}
		})
	}
}
