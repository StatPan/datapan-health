package health

import (
	"bytes"
	"fmt"
	"html/template"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	livenessPageSize       = 50
	maxLivenessSearchBytes = 128
)

type livenessDashboardData struct {
	PageTitle        string
	ReadinessLabel   string
	ReadinessClass   string
	Unavailable      bool
	Summary          LivenessSummary
	CheckedCount     int
	GeneratedAtKST   string
	SweepDurationSec string

	StatusFilter string
	SearchQuery  string
	SortMode     string

	FilteredCount int
	Page          int
	TotalPages    int
	PrevPageURL   string
	NextPageURL   string

	TabAllURL        string
	TabDegradedURL   string
	TabSpecBrokenURL string
	TabHealthyURL    string
	TabPendingURL    string

	Rows []livenessTableRow

	Coverage *livenessCoverageFigures
}

// livenessCoverageFigures is the already-validated full-catalog coverage
// summary rendered above the live API table. It is never populated directly
// from summary JSON fields; SpecSweepDashboardFigures gates every value.
type livenessCoverageFigures struct {
	ConfirmedNumerator          int
	ConfirmedDenominator        int
	ConfirmedRatePct            string
	FullCatalogConfirmedRatePct string
	RemainingTotal              int
	DirectBlocked               int
	ProvisionalEstimate         int
	UnregisteredNotTarget       int
	ProbeAttempts               int
	PreflightURLDefects         int
	ObservedAtISO               string
	ObservedAtKST               string
	SourceIdentifiers           string
}

type livenessTableRow struct {
	DatasetID     string
	Title         string
	Organization  string
	OperationName string
	Host          string
	RequestCount  int
	StatusClass   string
	StatusLabel   string
	CodeLabel     string
	CodeTooltip   string
	LatencyLabel  string
	LatencyClass  string
	UptimeLabel   string
	CheckedRel    string
	CheckedKST    string
	DetailURL     string
	History       []livenessSparkPoint
	HistoryLabel  string
}

type livenessSparkPoint struct {
	Class string
	Title string
}

var livenessDashboardTmpl = template.Must(template.New("liveness-dashboard").Funcs(template.FuncMap{
	"count": formatPublicCount,
}).Parse(livenessDashboardHTML))

func parseLivenessDashboardQuery(u *url.URL) (statusFilter, searchQuery, sortMode string, page int, err error) {
	q := u.Query()
	for key, vals := range q {
		if len(vals) > 1 {
			return "", "", "", 0, fmt.Errorf("duplicate query parameter: %s", key)
		}
		switch key {
		case "status", "q", "sort", "page":
		default:
			return "", "", "", 0, fmt.Errorf("unsupported query parameter: %s", key)
		}
	}
	statusFilter = strings.TrimSpace(q.Get("status"))
	switch statusFilter {
	case "", "all":
		statusFilter = "all"
	case LivenessStatusOperational, LivenessStatusSpecBroken, LivenessStatusDegraded, LivenessStatusPending:
	default:
		return "", "", "", 0, fmt.Errorf("invalid status filter")
	}

	searchQuery = strings.TrimSpace(q.Get("q"))
	if len(searchQuery) > maxLivenessSearchBytes {
		return "", "", "", 0, fmt.Errorf("search query too long")
	}

	sortMode = strings.TrimSpace(q.Get("sort"))
	switch sortMode {
	case "", "issues":
		sortMode = "issues"
	case "popular", "slowest":
	default:
		return "", "", "", 0, fmt.Errorf("invalid sort mode")
	}

	page = 1
	if rawPage := strings.TrimSpace(q.Get("page")); rawPage != "" {
		p, convErr := strconv.Atoi(rawPage)
		if convErr != nil || p < 1 || p > 1000 {
			return "", "", "", 0, fmt.Errorf("invalid page")
		}
		page = p
	}
	return statusFilter, searchQuery, sortMode, page, nil
}

func buildLivenessURL(statusFilter, searchQuery, sortMode string, page int) string {
	vals := url.Values{}
	if statusFilter != "" && statusFilter != "all" {
		vals.Set("status", statusFilter)
	}
	if searchQuery != "" {
		vals.Set("q", searchQuery)
	}
	if sortMode != "" && sortMode != "issues" {
		vals.Set("sort", sortMode)
	}
	if page > 1 {
		vals.Set("page", strconv.Itoa(page))
	}
	encoded := vals.Encode()
	if encoded == "" {
		return "/datapan/"
	}
	return "/datapan/?" + encoded
}

func statusSortRank(status string) int {
	switch status {
	case LivenessStatusDegraded:
		return 0
	case LivenessStatusSpecBroken:
		return 1
	case LivenessStatusPending:
		return 2
	case LivenessStatusOperational:
		return 3
	default:
		return 4
	}
}

func formatKSTShort(iso string, now time.Time) (rel string, fullKST string) {
	if iso == "" {
		return "-", "-"
	}
	ts, err := time.Parse(time.RFC3339, iso)
	if err != nil {
		return "-", iso
	}
	kst := time.FixedZone("KST", 9*3600)
	fullKST = ts.In(kst).Format("2006-01-02 15:04:05 KST")
	diff := now.Sub(ts)
	switch {
	case diff < time.Minute:
		rel = "방금 전"
	case diff < time.Hour:
		rel = fmt.Sprintf("%d분 전", int(diff.Minutes()))
	case diff < 24*time.Hour:
		rel = fmt.Sprintf("%d시간 전", int(diff.Hours()))
	default:
		rel = fmt.Sprintf("%d일 전", int(diff.Hours()/24))
	}
	return rel, fullKST
}

func formatLivenessVerdict(httpStatus int, reason, status string) (label, tooltip string) {
	if status == LivenessStatusPending {
		return "검사 대기", "첫 순회 점검 대기 중"
	}
	switch reason {
	case "AUTH_GATE_OK", "HTTP_401_AUTH", "HTTP_403_AUTH":
		if httpStatus > 0 {
			return "게이트 정상", fmt.Sprintf("무인증 호출에 인증 필요 응답(HTTP %d · %s) 확인 — 서버·경로 정상", httpStatus, reason)
		}
		return "게이트 정상", fmt.Sprintf("무인증 호출에 인증 게이트 응답(%s) 확인 — 서버·경로 정상", reason)
	case "PARAM_GATE_OK":
		if httpStatus > 0 {
			return "파라미터 검증 정상", fmt.Sprintf("무인증 호출에 필수 파라미터 검증 응답(HTTP %d · %s) 확인 — 서버·경로 정상", httpStatus, reason)
		}
		return "파라미터 검증 정상", "무인증 호출에 필수 파라미터 검증 응답 확인 — 서버·경로 정상"
	case "HTTP_200_OK":
		return "정상 응답 (200)", "무인증 호출에 HTTP 200 정상 응답 확인"
	case "HTTP_405_POST_ONLY":
		return "경로 정상 (POST)", "GET 무인증 요청에 HTTP 405 반환 — POST 엔드포인트 존재 확인"
	case "NO_OPENAPI_SERVICE", "HTTP_404", "HTTP_410":
		if httpStatus > 0 {
			return fmt.Sprintf("경로 없음 (%d)", httpStatus), fmt.Sprintf("레지스트리 엔드포인트 폐기·변경 가능성 (%s)", reason)
		}
		return "경로 없음 (스펙 오류)", fmt.Sprintf("레지스트리 엔드포인트 폐기·변경 가능성 (%s)", reason)
	case "TIMEOUT":
		return "응답 시간초과", "기관 서버 응답 시간 초과 (TIMEOUT)"
	case "RATE_LIMITED":
		return "호출 제한 (429)", "기관 게이트웨이 호출 속도 제한 (HTTP 429)"
	case "UPSTREAM_ERROR":
		return "원천 내부 오류", "기관 API 내부 오류 응답 (UPSTREAM_ERROR)"
	case "DNS_ERROR", "TLS_ERROR", "CONN_REFUSED", "NET_ERROR":
		return "연결 실패", fmt.Sprintf("네트워크 연결 오류 (%s)", reason)
	}
	if strings.HasPrefix(reason, "HTTP_5") || httpStatus >= 500 {
		if httpStatus > 0 {
			return fmt.Sprintf("서버 오류 (%d)", httpStatus), fmt.Sprintf("기관 서버 오류 응답 (HTTP %d · %s)", httpStatus, reason)
		}
		return "서버 오류", fmt.Sprintf("기관 서버 오류 응답 (%s)", reason)
	}
	if httpStatus > 0 {
		return fmt.Sprintf("HTTP %d", httpStatus), fmt.Sprintf("응답 코드 %d (%s)", httpStatus, reason)
	}
	if reason != "" {
		return reason, reason
	}
	return "-", ""
}

func livenessHistoryAccessibleLabel(verdicts []string) string {
	if len(verdicts) == 0 {
		return "최근 점검 이력 없음"
	}
	newestFirst := make([]string, len(verdicts))
	for i, label := range verdicts {
		newestFirst[len(verdicts)-1-i] = label
	}
	return fmt.Sprintf("최근 점검 이력 %d회, 최신순: %s", len(verdicts), strings.Join(newestFirst, " → "))
}

func formatLivenessCoverageObservedAt(iso string) (string, string, bool) {
	ts, err := time.Parse(time.RFC3339Nano, iso)
	if err != nil || ts.IsZero() {
		return "", "", false
	}
	kst := time.FixedZone("KST", 9*3600)
	return ts.UTC().Format(time.RFC3339), ts.In(kst).Format("2006-01-02 15:04:05 KST"), true
}

func livenessCoverageSourceIdentifiers(doc SpecSweepDocument) string {
	seen := map[string]bool{}
	ids := make([]string, 0, len(doc.BySource))
	for _, source := range doc.BySource {
		id := strings.TrimSpace(source.Source)
		if id == "" || id == "unknown" || !safeLookupSourcePattern.MatchString(id) || !knownSummarySourceIDs[id] {
			continue
		}
		if !seen[id] {
			seen[id] = true
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return "Registry 스냅샷"
	}
	sort.Strings(ids)
	labels := make([]string, 0, len(ids))
	for _, id := range ids {
		labels = append(labels, livenessCoverageSourceLabel(id))
	}
	if len(labels) > 3 {
		return fmt.Sprintf("%s 외 %d개", strings.Join(labels[:3], ", "), len(labels)-3)
	}
	return strings.Join(labels, ", ")
}

func livenessCoverageSourceLabel(id string) string {
	name := ""
	switch id {
	case "data_go_kr":
		name = "공공데이터포털"
	case "ecos":
		name = "한국은행 ECOS"
	case "kosis":
		name = "국가통계포털 KOSIS"
	case "open_assembly":
		name = "열린국회정보"
	case "seoul_open_data":
		name = "서울 열린데이터광장"
	}
	if name != "" {
		return name + "(" + id + ")"
	}
	return id
}

// loadLivenessCoverageFigures reads the spec sweep summary once per page and
// renders figures only after SpecSweepDashboardFigures accepts the delivery
// evidence. Missing, legacy, stale, partial, or failed evidence returns nil so
// the page shows an explanation without guessed numbers or raw errors.
func (h *PublicStatusHandler) loadLivenessCoverageFigures(r *http.Request, now time.Time) *livenessCoverageFigures {
	if h.specSweep == nil {
		return nil
	}
	doc, err := h.specSweep.Summary(r.Context())
	if err != nil {
		return nil
	}
	figures, err := SpecSweepDashboardFigures(doc, now)
	if err != nil || figures == nil {
		return nil
	}
	observedISO, observedKST, ok := formatLivenessCoverageObservedAt(figures.GeneratedAt)
	if !ok {
		return nil
	}
	out := &livenessCoverageFigures{
		ConfirmedNumerator:          figures.Confirmed.Numerator,
		ConfirmedDenominator:        figures.Confirmed.Denominator,
		ConfirmedRatePct:            fmt.Sprintf("%.2f", figures.Confirmed.RatePct),
		FullCatalogConfirmedRatePct: fmt.Sprintf("%.2f", figures.FullCatalogConfirmedRatio),
		RemainingTotal:              figures.RemainingWork.Total,
		DirectBlocked:               figures.RemainingWork.DirectBlocked,
		ProvisionalEstimate:         figures.RemainingWork.ProvisionalEstimate,
		UnregisteredNotTarget:       figures.UnregisteredNotTarget,
		ProbeAttempts:               figures.Probes.Attempts,
		PreflightURLDefects:         figures.Probes.PreflightURLDefects,
		ObservedAtISO:               observedISO,
		ObservedAtKST:               observedKST,
		SourceIdentifiers:           livenessCoverageSourceIdentifiers(doc),
	}
	return out
}

func (h *PublicStatusHandler) serveLivenessDashboardHTML(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		writePublicHTMLError(w, r, http.StatusMethodNotAllowed)
		return
	}
	statusFilter, searchQuery, sortMode, page, queryErr := parseLivenessDashboardQuery(r.URL)
	if queryErr != nil {
		writePublicHTMLError(w, r, http.StatusBadRequest)
		return
	}

	now := time.Now().UTC()
	data := livenessDashboardData{
		PageTitle:        "Datapan API 상태",
		ReadinessLabel:   "관제 정상",
		ReadinessClass:   "pill-ok",
		StatusFilter:     statusFilter,
		SearchQuery:      searchQuery,
		SortMode:         sortMode,
		TabAllURL:        buildLivenessURL("all", searchQuery, sortMode, 1),
		TabDegradedURL:   buildLivenessURL(LivenessStatusDegraded, searchQuery, sortMode, 1),
		TabSpecBrokenURL: buildLivenessURL(LivenessStatusSpecBroken, searchQuery, sortMode, 1),
		TabHealthyURL:    buildLivenessURL(LivenessStatusOperational, searchQuery, sortMode, 1),
		TabPendingURL:    buildLivenessURL(LivenessStatusPending, searchQuery, sortMode, 1),
		Coverage:         h.loadLivenessCoverageFigures(r, now),
	}

	if h.readiness != nil {
		if sr, err := h.readiness.Snapshot(r.Context()); err != nil || !sr.Ready {
			data.ReadinessLabel = "관제 점검 중"
			data.ReadinessClass = "pill-warn"
		}
	}

	snap, snapErr := h.liveness.Snapshot(r.Context())
	if snapErr != nil {
		data.Unavailable = true
	} else {
		data.Summary = snap.Summary
		data.CheckedCount = snap.Summary.Operational + snap.Summary.SpecBroken + snap.Summary.Degraded
		_, data.GeneratedAtKST = formatKSTShort(snap.GeneratedAt, now)
		data.SweepDurationSec = fmt.Sprintf("%.1f", float64(snap.SweepDuration)/1000.0)

		filtered := filterAndSortLivenessEntries(snap.Entries, statusFilter, searchQuery, sortMode)

		data.FilteredCount = len(filtered)
		totalPages := (len(filtered) + livenessPageSize - 1) / livenessPageSize
		if totalPages < 1 {
			totalPages = 1
		}
		if page > totalPages {
			page = totalPages
		}
		data.Page = page
		data.TotalPages = totalPages
		if page > 1 {
			data.PrevPageURL = buildLivenessURL(statusFilter, searchQuery, sortMode, page-1)
		}
		if page < totalPages {
			data.NextPageURL = buildLivenessURL(statusFilter, searchQuery, sortMode, page+1)
		}

		startIdx := (page - 1) * livenessPageSize
		endIdx := startIdx + livenessPageSize
		if endIdx > len(filtered) {
			endIdx = len(filtered)
		}

		rows := make([]livenessTableRow, 0, endIdx-startIdx)
		for _, e := range filtered[startIdx:endIdx] {
			row := livenessTableRow{
				DatasetID:     e.DatasetID,
				Title:         e.Title,
				Organization:  e.Organization,
				OperationName: e.OperationName,
				Host:          e.Host,
				RequestCount:  e.RequestCount,
				UptimeLabel:   fmt.Sprintf("%.1f%%", e.UptimePct),
				DetailURL:     "https://www.data.go.kr/data/" + url.PathEscape(e.DatasetID) + "/openapi.do",
			}
			switch e.Status {
			case LivenessStatusOperational:
				row.StatusClass = "st-ok"
				row.StatusLabel = "정상"
			case LivenessStatusSpecBroken:
				row.StatusClass = "st-muted"
				row.StatusLabel = "스펙 변경 감지"
			case LivenessStatusDegraded:
				row.StatusClass = "st-err"
				row.StatusLabel = "장애"
			default:
				row.StatusClass = "st-muted"
				row.StatusLabel = "대기"
			}
			row.CodeLabel, row.CodeTooltip = formatLivenessVerdict(e.HTTPStatus, e.Reason, e.Status)
			if e.LatencyMS > 0 {
				row.LatencyLabel = fmt.Sprintf("%dms", e.LatencyMS)
				if e.LatencyMS >= 3000 {
					row.LatencyClass = "lat-slow"
				} else if e.LatencyMS >= 1000 {
					row.LatencyClass = "lat-med"
				}
			} else {
				row.LatencyLabel = "-"
			}
			row.CheckedRel, row.CheckedKST = formatKSTShort(e.LastCheckedAt, now)

			pts := make([]livenessSparkPoint, 0, len(e.History))
			verdicts := make([]string, 0, len(e.History))
			for _, hp := range e.History {
				cls := "sp-ok"
				if hp.Status == LivenessStatusSpecBroken {
					cls = "sp-warn"
				} else if hp.Status == LivenessStatusDegraded {
					cls = "sp-err"
				} else if hp.Status == LivenessStatusPending {
					cls = "sp-wait"
				}
				_, kst := formatKSTShort(hp.CheckedAt, now)
				verdictLabel, _ := formatLivenessVerdict(hp.HTTPStatus, hp.Reason, hp.Status)
				pts = append(pts, livenessSparkPoint{
					Class: cls,
					Title: fmt.Sprintf("%s · %s (%dms)", kst, verdictLabel, hp.LatencyMS),
				})
				verdicts = append(verdicts, verdictLabel)
			}
			row.History = pts
			row.HistoryLabel = livenessHistoryAccessibleLabel(verdicts)
			rows = append(rows, row)
		}
		data.Rows = rows
	}

	var buf bytes.Buffer
	if err := livenessDashboardTmpl.Execute(&buf, data); err != nil {
		writePublicHTMLError(w, r, http.StatusServiceUnavailable)
		return
	}
	servePublicHTMLBytes(w, r, buf.Bytes(), searchQuery != "")
}

const livenessDashboardHTML = `<!doctype html>
<html lang="ko">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <meta name="color-scheme" content="light">
  <title>{{.PageTitle}} — 실시간 한국 공공 API 헬스체크</title>
  <style>
    :root {
      --bg: #f6f8fa; --surface: #ffffff; --subtle: #f1f5f9;
      --border: #d0d7de; --divider: #e5e9f0;
      --ink: #0f172a; --ink2: #475569; --muted: #526074;
      --blue: #1d4ed8; --blue-bg: #eff6ff; --blue-bd: #bfdbfe;
      --ok: #047857; --ok-bg: #ecfdf5; --ok-bd: #a7f3d0;
      --warn: #b45309; --warn-bg: #fffbeb; --warn-bd: #fde68a;
      --err: #b91c1c; --err-bg: #fef2f2; --err-bd: #fecaca;
      --sans: "Pretendard Variable", Pretendard, "IBM Plex Sans", "Inter", system-ui, -apple-system, sans-serif;
      --mono: "JetBrains Mono", "IBM Plex Mono", ui-monospace, SFMono-Regular, Menlo, monospace;
    }
    * { box-sizing: border-box; }
    body { margin: 0; background: var(--bg); color: var(--ink); font-family: var(--sans); font-size: 14px; line-height: 1.5; -webkit-font-smoothing: antialiased; overflow-wrap: break-word; }
    a { color: var(--blue); text-decoration: none; }
    a:hover { text-decoration: underline; }
    a:focus, button:focus, input:focus, select:focus { outline: 3px solid var(--blue); outline-offset: 2px; }
    main:focus { outline: 3px solid var(--blue); outline-offset: -3px; }
    .sr-only { position: absolute; width: 1px; height: 1px; padding: 0; margin: -1px; overflow: hidden; clip-path: inset(50%); border: 0; }
    .skip-link { position: absolute; left: 12px; top: -100px; z-index: 100; display: inline-flex; align-items: center; min-height: 44px; min-width: 44px; padding: 10px 14px; border: 1px solid var(--border); border-radius: 6px; background: var(--surface); color: var(--ink); font-weight: 700; }
    .skip-link:focus { top: 8px; }
    .topbar { background: var(--surface); border-bottom: 1px solid var(--border); position: sticky; top: 0; z-index: 10; }
    .topbar-inner { max-width: 1280px; margin: 0 auto; padding: 0 20px; min-height: 56px; display: flex; align-items: center; justify-content: space-between; gap: 16px; flex-wrap: wrap; }
    .brand { display: inline-flex; align-items: center; flex-wrap: wrap; gap: 8px; min-height: 44px; min-width: 44px; font-weight: 800; font-size: 15px; letter-spacing: -0.02em; color: var(--ink); text-decoration: none; }
    .brand:hover { text-decoration: none; }
    .nav { display: flex; align-items: center; gap: 4px; flex-wrap: wrap; }
    .nav a { display: inline-flex; align-items: center; justify-content: center; min-height: 44px; min-width: 44px; color: var(--ink2); font-weight: 600; font-size: 13.5px; padding: 16px 12px; border-bottom: 2px solid transparent; text-decoration: none; text-align: center; white-space: normal; }
    .nav a:hover { color: var(--ink); }
    .nav a.active { color: var(--ink); border-bottom-color: var(--blue); font-weight: 700; }
    .pill-ok, .pill-warn { display: inline-flex; align-items: center; gap: 6px; padding: 4px 10px; border-radius: 999px; font-size: 12px; font-weight: 700; border: 1px solid; }
    .pill-ok { background: var(--ok-bg); color: var(--ok); border-color: var(--ok-bd); }
    .pill-warn { background: var(--warn-bg); color: var(--warn); border-color: var(--warn-bd); }
    .dot { width: 7px; height: 7px; border-radius: 999px; background: currentColor; display: inline-block; }

    .wrap { max-width: 1280px; margin: 0 auto; padding: 24px 20px 0; }
    .foot-wrap { max-width: 1280px; margin: 0 auto; padding: 0 20px 48px; }
    .head-row { display: flex; align-items: flex-end; justify-content: space-between; gap: 12px; flex-wrap: wrap; margin-bottom: 16px; }
    .head-row h1 { margin: 0; font-size: 22px; font-weight: 800; letter-spacing: -0.02em; }
    .head-meta { font-family: var(--mono); font-size: 12px; color: var(--muted); font-variant-numeric: tabular-nums; }

    .coverage { margin-bottom: 16px; }
    .coverage-head { display: flex; align-items: baseline; flex-wrap: wrap; gap: 4px 12px; margin-bottom: 8px; }
    .coverage-head h2 { margin: 0; font-size: 16px; font-weight: 800; letter-spacing: -0.01em; }
    .coverage-scope { margin: 0; font-size: 12px; color: var(--muted); }
    .coverage-grid { display: grid; grid-template-columns: repeat(3, minmax(0, 1fr)); gap: 12px; margin: 0 0 8px; }
    .coverage-tile { margin: 0; }
    .coverage-tile dt, .coverage-tile dd { margin: 0; }
    .coverage-tile .kpi-val { font-size: 20px; }
    .coverage-tile .kpi-sub { margin-top: 6px; line-height: 1.45; }
    .coverage-source { margin: 0; font-family: var(--mono); font-size: 11.5px; color: var(--muted); font-variant-numeric: tabular-nums; overflow-wrap: anywhere; }
    .coverage-unavailable { margin: 0; background: var(--surface); border: 1px solid var(--border); border-radius: 8px; padding: 14px 16px; font-size: 13px; color: var(--ink2); }

    .kpi-grid { display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: 12px; margin-bottom: 16px; }
    .kpi { background: var(--surface); border: 1px solid var(--border); border-radius: 8px; padding: 14px 16px; }
    .kpi-label { font-size: 12px; font-weight: 650; color: var(--muted); margin-bottom: 6px; }
    .kpi-val { font-family: var(--mono); font-size: 24px; font-weight: 800; font-variant-numeric: tabular-nums; color: var(--ink); line-height: 1.2; }
    .kpi-val.c-ok { color: var(--ok); }
    .kpi-val.c-warn { color: var(--warn); }
    .kpi-val.c-err { color: var(--err); }
    .kpi-sub { font-size: 12px; color: var(--muted); margin-top: 4px; font-variant-numeric: tabular-nums; }

    .toolbar { background: var(--surface); border: 1px solid var(--border); border-radius: 8px; padding: 10px 12px; margin-bottom: 14px; display: flex; align-items: center; justify-content: space-between; gap: 12px; flex-wrap: wrap; }
    .tabs { display: flex; align-items: center; gap: 6px; flex-wrap: wrap; }
    .tab { display: inline-flex; align-items: center; justify-content: center; flex-wrap: wrap; gap: 6px; min-height: 44px; min-width: 44px; padding: 8px 12px; border-radius: 6px; font-size: 13px; font-weight: 650; color: var(--ink2); border: 1px solid var(--border); background: var(--surface); text-decoration: none; text-align: center; white-space: normal; }
    .tab:hover { background: var(--subtle); text-decoration: none; color: var(--ink); }
    .tab.active { background: var(--blue-bg); border-color: var(--blue); color: var(--blue); }
    .tab .cnt { font-family: var(--mono); font-size: 12px; font-variant-numeric: tabular-nums; opacity: .85; }
    .search-form { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
    .search-form input[type="search"], .search-form select { min-height: 44px; border: 1px solid var(--border); border-radius: 6px; padding: 8px 10px; font: inherit; font-size: 13px; background: var(--surface); color: var(--ink); max-width: 100%; }
    .search-form input[type="search"] { width: 240px; }
    .search-form select { max-width: 100%; }
    .search-form button { min-height: 44px; min-width: 44px; padding: 8px 14px; border-radius: 6px; border: 1px solid var(--blue); background: var(--blue); color: #fff; font: inherit; font-size: 13px; font-weight: 650; cursor: pointer; white-space: normal; }

    .table-card { background: var(--surface); border: 1px solid var(--border); border-radius: 8px; overflow: hidden; }
    .table-scroll { overflow-x: auto; }
    table { width: 100%; border-collapse: collapse; min-width: 920px; }
    thead th { text-align: left; font-size: 11.5px; font-weight: 700; text-transform: uppercase; letter-spacing: 0.04em; color: var(--muted); background: var(--subtle); padding: 10px 12px; border-bottom: 1px solid var(--border); white-space: normal; }
    thead th.num, tbody td.num { text-align: right; font-family: var(--mono); font-variant-numeric: tabular-nums; white-space: normal; }
    tbody td { padding: 10px 12px; border-bottom: 1px solid var(--divider); vertical-align: middle; }
    tbody tr:last-child td { border-bottom: 0; }
    tbody tr:hover { background: #f8fafc; }

    .st { display: inline-flex; align-items: center; gap: 6px; padding: 3px 9px; border-radius: 999px; font-size: 12px; font-weight: 700; border: 1px solid; white-space: normal; line-height: 1.35; }
    .st-ok { background: var(--ok-bg); color: var(--ok); border-color: var(--ok-bd); }
    .st-warn { background: var(--warn-bg); color: var(--warn); border-color: var(--warn-bd); }
    .st-err { background: var(--err-bg); color: var(--err); border-color: var(--err-bd); }
    .st-muted { background: var(--subtle); color: var(--muted); border-color: var(--border); }

    .api-title { display: inline-flex; align-items: center; min-height: 44px; min-width: 44px; font-weight: 700; color: var(--ink); font-size: 13.5px; line-height: 1.4; overflow-wrap: anywhere; }
    .api-id { font-family: var(--mono); font-size: 11.5px; color: var(--muted); margin-left: 6px; overflow-wrap: anywhere; }
    .api-sub { font-size: 12px; color: var(--muted); margin-top: 2px; max-width: 420px; white-space: normal; overflow-wrap: anywhere; }

    .beta-badge { display: inline-flex; align-items: center; padding: 2px 6px; border-radius: 4px; font-family: var(--mono); font-size: 10.5px; font-weight: 800; letter-spacing: 0.04em; background: var(--warn-bg); color: var(--warn); border: 1px solid var(--warn-bd); }
    .code-pill { font-family: var(--mono); font-size: 11.5px; color: var(--ink2); background: var(--subtle); padding: 2px 6px; border-radius: 4px; white-space: normal; overflow-wrap: anywhere; }
    .lat-med { color: var(--warn); font-weight: 700; }
    .lat-slow { color: var(--err); font-weight: 700; }

    .spark { display: inline-flex; align-items: center; gap: 2px; height: 18px; }
    .sp { width: 5px; height: 16px; border-radius: 2px; display: inline-block; }
    .sp-ok { background: #10b981; }
    .sp-warn { background: #f59e0b; }
    .sp-err { background: #ef4444; }
    .sp-wait { background: #cbd5e1; }

    .pager { display: flex; align-items: center; justify-content: space-between; gap: 8px; flex-wrap: wrap; padding: 12px 14px; border-top: 1px solid var(--border); background: var(--surface); font-size: 13px; color: var(--ink2); }
    .pager-btns { display: flex; gap: 8px; flex-wrap: wrap; }
    .pager a { display: inline-flex; align-items: center; justify-content: center; min-height: 44px; min-width: 44px; padding: 8px 14px; border: 1px solid var(--border); border-radius: 6px; color: var(--ink); font-weight: 600; text-align: center; text-decoration: none; white-space: normal; }
    .pager a:hover { background: var(--subtle); }

    .empty { padding: 48px 20px; text-align: center; color: var(--muted); }
    .foot { margin-top: 20px; padding-top: 14px; border-top: 1px solid var(--border); font-size: 12px; color: var(--muted); display: flex; align-items: center; justify-content: space-between; gap: 12px; flex-wrap: wrap; overflow-wrap: anywhere; }
    .foot a { display: inline-flex; align-items: center; min-height: 44px; min-width: 44px; overflow-wrap: anywhere; }
    @media (max-width: 820px) {
      .kpi-grid { grid-template-columns: repeat(2, minmax(0, 1fr)); }
      .coverage-grid { grid-template-columns: 1fr; }
      .search-form input[type="search"] { width: 100%; }
    }
    @media (max-width: 360px) {
      .kpi-grid { grid-template-columns: 1fr; }
    }
  </style>
</head>
<body>
  <a class="skip-link" href="#main-content">본문으로 건너뛰기</a>
  <header class="topbar">
    <div class="topbar-inner">
      <a class="brand" href="/datapan/">
        <svg width="18" height="18" viewBox="0 0 20 20" fill="none" aria-hidden="true">
          <rect x="2" y="2" width="7" height="7" rx="1.5" fill="#0f172a"/>
          <rect x="11" y="2" width="7" height="7" rx="1.5" fill="#1d4ed8"/>
          <rect x="2" y="11" width="7" height="7" rx="1.5" fill="#64748b"/>
          <rect x="11" y="11" width="7" height="7" rx="1.5" fill="#047857"/>
        </svg>
        <span>DATAPAN STATUS</span>
        <span class="beta-badge">BETA</span>
      </a>
      <nav class="nav" aria-label="상태 메뉴">
        <a href="/datapan/" class="active">실시간 API 상태</a>
        <a href="/datapan/v1/liveness">JSON API</a>
      </nav>
      <span class="{{.ReadinessClass}}"><span class="dot"></span>{{.ReadinessLabel}}</span>
    </div>
  </header>

  <main id="main-content" class="wrap" tabindex="-1">
    <div class="head-row">
      <h1>한국 공공 API 실시간 상태</h1>
      {{if not .Unavailable}}
      <div class="head-meta">최근 점검 {{.GeneratedAtKST}} · 평균 응답 {{.Summary.AvgLatencyMS}}ms · 전체 {{.SweepDurationSec}}초</div>
      {{end}}
    </div>

    <section class="coverage" aria-labelledby="coverage-heading">
      <div class="coverage-head">
        <h2 id="coverage-heading">전수 판정</h2>
        <p class="coverage-scope">전체 카탈로그 메타데이터 기준 · 아래 API 응답 상태와 별개이며 필터나 검색에 따라 바뀌지 않습니다.</p>
      </div>
      {{if .Coverage}}
      <dl class="coverage-grid">
        <div class="kpi coverage-tile">
          <dt class="kpi-label">확정</dt>
          <dd class="kpi-val">{{count .Coverage.ConfirmedNumerator}} / {{count .Coverage.ConfirmedDenominator}}</dd>
          <dd class="kpi-sub">정상과 정체의 합계 · 임시 추정·미등록 제외 · 판정 대상 확정률 {{.Coverage.ConfirmedRatePct}}%<br>전체 카탈로그 확정률 {{.Coverage.FullCatalogConfirmedRatePct}}%</dd>
        </div>
        <div class="kpi coverage-tile">
          <dt class="kpi-label">차단</dt>
          <dd class="kpi-val">{{count .Coverage.DirectBlocked}}개</dd>
          <dd class="kpi-sub">원천 직접 확인 필요 · 남은 작업 {{count .Coverage.RemainingTotal}}개<br>임시 추정 {{count .Coverage.ProvisionalEstimate}}건 · 미등록/비대상 {{count .Coverage.UnregisteredNotTarget}}건 별도</dd>
        </div>
        <div class="kpi coverage-tile">
          <dt class="kpi-label">반증 시도</dt>
          <dd class="kpi-val">{{count .Coverage.ProbeAttempts}}회</dd>
          <dd class="kpi-sub">원천에 직접 요청한 횟수 · 반증 발견 여부는 측정하지 않았습니다{{if gt .Coverage.PreflightURLDefects 0}} · 사전 URL 결함 {{count .Coverage.PreflightURLDefects}}건 별도{{end}}</dd>
        </div>
      </dl>
      <p class="coverage-source">자료 출처: Registry + Health · 대상 출처 {{.Coverage.SourceIdentifiers}} · 관측 시각 <time datetime="{{.Coverage.ObservedAtISO}}">{{.Coverage.ObservedAtKST}}</time> · 판정 대상 {{count .Coverage.ConfirmedDenominator}}개 · 미등록/비대상 {{count .Coverage.UnregisteredNotTarget}}개 · 임시 추정 {{count .Coverage.ProvisionalEstimate}}개</p>
      {{else}}
      <p class="coverage-unavailable" role="status">전수 판정 근거를 확인할 수 없습니다. 최근 결과가 없거나 만료·부분 수집·전달 검증 실패 상태여서 수치를 표시하지 않습니다. 완전한 판정이 준비되면 확인된 범위 기준으로 갱신됩니다.</p>
      {{end}}
    </section>

    {{if .Unavailable}}
    <div class="table-card"><div class="empty">실시간 점검 데이터를 수집 중입니다. 잠시 후 새로고침해 주세요.</div></div>
    {{else}}
    <section class="kpi-grid" aria-label="실시간 점검 요약">
      <div class="kpi">
        <div class="kpi-label">전체 감시 대상</div>
        <div class="kpi-val">{{count .Summary.TotalMonitored}}개</div>
        <div class="kpi-sub">전체 REST {{count .Summary.TotalRestInCatalog}}개 전수 편입 ({{count .CheckedCount}} 완료{{if gt .Summary.Pending 0}} · {{count .Summary.Pending}} 대기{{end}})</div>
      </div>
      <div class="kpi">
        <div class="kpi-label">정상 응답</div>
        <div class="kpi-val c-ok">{{count .Summary.Operational}}개</div>
        <div class="kpi-sub">가용률 {{printf "%.1f" .Summary.OperationalPct}}%</div>
      </div>
      <div class="kpi">
        <div class="kpi-label">서버 장애 · 타임아웃</div>
        <div class="kpi-val {{if gt .Summary.Degraded 0}}c-err{{else}}c-ok{{end}}">{{count .Summary.Degraded}}개</div>
        <div class="kpi-sub">HTTP 5xx / 연결 거부 / 타임아웃</div>
      </div>
      <div class="kpi">
        <div class="kpi-label">평균 응답속도</div>
        <div class="kpi-val">{{.Summary.AvgLatencyMS}}ms</div>
        <div class="kpi-sub">전체 점검 소요 {{.SweepDurationSec}}초{{if gt .Summary.SpecBroken 0}} · 스펙 변경 {{count .Summary.SpecBroken}}건{{end}}</div>
      </div>
    </section>

    <section class="toolbar" aria-label="필터 및 검색">
      <div class="tabs">
        <a class="tab {{if eq .StatusFilter "all"}}active{{end}}" href="{{.TabAllURL}}">전체 <span class="cnt">{{count .Summary.TotalMonitored}}</span></a>
        <a class="tab {{if eq .StatusFilter "degraded"}}active{{end}}" href="{{.TabDegradedURL}}">장애 <span class="cnt">{{count .Summary.Degraded}}</span></a>
        <a class="tab {{if eq .StatusFilter "spec_broken"}}active{{end}}" href="{{.TabSpecBrokenURL}}">스펙 오류 <span class="cnt">{{count .Summary.SpecBroken}}</span></a>
        <a class="tab {{if eq .StatusFilter "operational"}}active{{end}}" href="{{.TabHealthyURL}}">정상 <span class="cnt">{{count .Summary.Operational}}</span></a>
        {{if gt .Summary.Pending 0}}<a class="tab {{if eq .StatusFilter "pending"}}active{{end}}" href="{{.TabPendingURL}}">대기 <span class="cnt">{{count .Summary.Pending}}</span></a>{{end}}
      </div>
      <form class="search-form" action="/datapan/" method="get" role="search" aria-label="실시간 API 상태 검색 및 정렬">
        {{if ne .StatusFilter "all"}}<input type="hidden" name="status" value="{{.StatusFilter}}">{{end}}
        <input type="search" name="q" value="{{.SearchQuery}}" placeholder="API명 · 기관명 · ID 검색" aria-label="API명·기관명·ID 검색" maxlength="128">
        <select name="sort" aria-label="정렬">
          <option value="issues" {{if eq .SortMode "issues"}}selected{{end}}>장애·오류 우선</option>
          <option value="popular" {{if eq .SortMode "popular"}}selected{{end}}>인기순 (활용신청)</option>
          <option value="slowest" {{if eq .SortMode "slowest"}}selected{{end}}>느린 응답순</option>
        </select>
        <button type="submit">적용</button>
      </form>
    </section>

    <section class="table-card" aria-label="실시간 API 상태 표">
      {{if eq (len .Rows) 0}}
      <div class="empty">조건에 일치하는 감시 대상 API가 없습니다.</div>
      {{else}}
      <div class="table-scroll">
        <table>
          <caption class="sr-only">실시간 API 상태 표</caption>
          <thead>
            <tr>
              <th>상태</th>
              <th>API / 제공기관</th>
              <th>점검 판정</th>
              <th class="num">응답시간</th>
              <th class="num">가동률</th>
              <th>최근 이력</th>
              <th class="num">최근 점검</th>
            </tr>
          </thead>
          <tbody>
            {{range .Rows}}
            <tr>
              <td><span class="st {{.StatusClass}}"><span class="dot"></span>{{.StatusLabel}}</span></td>
              <td>
                <div><a class="api-title" href="{{.DetailURL}}" target="_blank" rel="noreferrer">{{.Title}}</a><span class="api-id">{{.DatasetID}}</span></div>
                <div class="api-sub">{{.Organization}}{{if .OperationName}} · {{.OperationName}}{{end}} · {{.Host}}</div>
              </td>
              <td><span class="code-pill" title="{{.CodeTooltip}}">{{.CodeLabel}}</span></td>
              <td class="num {{.LatencyClass}}">{{.LatencyLabel}}</td>
              <td class="num">{{.UptimeLabel}}</td>
              <td>
                <div class="spark" role="img" aria-label="{{.HistoryLabel}}">
                  {{range .History}}<span class="sp {{.Class}}" title="{{.Title}}" aria-hidden="true"></span>{{end}}
                </div>
              </td>
              <td class="num" title="{{.CheckedKST}}">{{.CheckedRel}}</td>
            </tr>
            {{end}}
          </tbody>
        </table>
      </div>
      <div class="pager">
        <div>{{count .FilteredCount}}건 중 페이지 {{.Page}} / {{.TotalPages}}</div>
        <div class="pager-btns">
          {{if .PrevPageURL}}<a href="{{.PrevPageURL}}">← 이전</a>{{end}}
          {{if .NextPageURL}}<a href="{{.NextPageURL}}">다음 →</a>{{end}}
        </div>
      </div>
      {{end}}
    </section>
    {{end}}

  </main>

  <div class="foot-wrap">
    <footer class="foot">
      <span>공공데이터포털(data.go.kr) REST API 전수 무인증 생존·경로 점검 (BETA) · JSON API: <a href="/datapan/v1/liveness">/datapan/v1/liveness</a></span>
      <span>© 2026 Datapan Health</span>
    </footer>
  </div>
</body>
</html>
`
