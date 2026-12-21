package health

import (
	"context"
	"encoding/json"
	"fmt"
	"html"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"
)

type livenessTestPublicSource struct {
	doc PublicStatusDocument
}

func (s livenessTestPublicSource) Snapshot(context.Context) (PublicStatusDocument, error) {
	return s.doc, nil
}

func TestLivenessTableDashboardAndJSONEndpoint(t *testing.T) {
	now := time.Now().UTC()
	entries := []LivenessEntry{
		buildLivenessEntry(
			LivenessTarget{
				DatasetID:     "15084084",
				Title:         "기상청_단기예보 조회서비스",
				Organization:  "기상청",
				OperationName: "단기예보조회",
				RequestCount:  70680,
				Host:          "apis.data.go.kr",
			},
			[]LivenessHistoryPoint{
				{CheckedAt: now.Add(-10 * time.Minute).Format(time.RFC3339), Status: LivenessStatusOperational, HTTPStatus: 401, LatencyMS: 65, Reason: "AUTH_GATE_OK"},
				{CheckedAt: now.Format(time.RFC3339), Status: LivenessStatusOperational, HTTPStatus: 401, LatencyMS: 72, Reason: "AUTH_GATE_OK"},
			},
		),
		buildLivenessEntry(
			LivenessTarget{
				DatasetID:     "15094808",
				Title:         "금융위원회_주식시세정보",
				Organization:  "금융위원회",
				OperationName: "getSecuritiesPriceInfo",
				RequestCount:  9225,
				Host:          "apis.data.go.kr",
			},
			[]LivenessHistoryPoint{
				{CheckedAt: now.Format(time.RFC3339), Status: LivenessStatusSpecBroken, HTTPStatus: 400, LatencyMS: 52, Reason: "NO_OPENAPI_SERVICE"},
			},
		),
		buildLivenessEntry(
			LivenessTarget{
				DatasetID:     "15052669",
				Title:         "울산광역시 BIS 정보",
				Organization:  "울산광역시",
				OperationName: "교통카드충전소정보 조회",
				RequestCount:  500,
				Host:          "openapi.its.ulsan.kr",
			},
			[]LivenessHistoryPoint{
				{CheckedAt: now.Format(time.RFC3339), Status: LivenessStatusDegraded, HTTPStatus: 0, LatencyMS: 6001, Reason: "TIMEOUT"},
			},
		),
	}
	snap := BuildLivenessSnapshot(entries, 7311, 55500, now)

	pubSource := livenessTestPublicSource{
		doc: PublicStatusDocument{
			SchemaVersion: PublicStatusSchemaVersion,
			GeneratedAt:   now,
			Operations:    []PublicOperationStatus{},
		},
	}
	handler, err := NewPublicStatusHandler(pubSource, []string{"https://datapan.statpan.com"})
	if err != nil {
		t.Fatalf("NewPublicStatusHandler: %v", err)
	}
	handler.WithLivenessSource(StaticLivenessSource{Doc: snap})

	// 1. HTML Table Dashboard on /datapan/
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/datapan/", nil)
	handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /datapan/ status=%d", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{
		"<table>",
		"BETA",
		"기상청_단기예보 조회서비스",
		"금융위원회_주식시세정보",
		"울산광역시 BIS 정보",
		"게이트 정상",
		"경로 없음 (400)",
		"응답 시간초과",
		"https://www.data.go.kr/data/15084084/openapi.do",
		"72ms",
		"100.0%",
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("expected %q in dashboard HTML", want)
		}
	}
	for _, forbidden := range []string{
		"기존 Gatus 수신 결과",
		"안전 처리된 설명",
		"전체 API 기능별 검사 현황을 확인할 수 없습니다",
		"401 AUTH_GATE_OK",
		"400 NO_OPENAPI_SERVICE",
		"L1 실데이터 검증",
		"L2 생존·경로",
		"관제 상태",
		"datapan.statpan.com/datasets",
	} {
		if strings.Contains(body, forbidden) {
			t.Fatalf("disallowed legacy/internal text %q must not appear in table dashboard", forbidden)
		}
	}
	// Default sort (issues first): degraded (울산) appears before spec_broken (금융위) before operational (기상청)
	idxDegraded := strings.Index(body, "울산광역시 BIS 정보")
	idxBroken := strings.Index(body, "금융위원회_주식시세정보")
	idxOK := strings.Index(body, "기상청_단기예보 조회서비스")
	if !(idxDegraded < idxBroken && idxBroken < idxOK) {
		t.Fatalf("expected issues-first order, got indices degraded=%d broken=%d ok=%d", idxDegraded, idxBroken, idxOK)
	}

	// 2. Status filter + search
	recFiltered := httptest.NewRecorder()
	handler.ServeHTTP(recFiltered, httptest.NewRequest(http.MethodGet, "/datapan/?status=spec_broken&q=%EA%B8%88%EC%9C%B5", nil))
	if recFiltered.Code != http.StatusOK || !strings.Contains(recFiltered.Body.String(), "금융위원회_주식시세정보") || strings.Contains(recFiltered.Body.String(), "기상청_단기예보 조회서비스") {
		t.Fatalf("status+search filter failed: code=%d", recFiltered.Code)
	}

	// 3. Invalid query fails closed 400
	recBad := httptest.NewRecorder()
	handler.ServeHTTP(recBad, httptest.NewRequest(http.MethodGet, "/datapan/?status=hacked", nil))
	if recBad.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid status filter, got %d", recBad.Code)
	}

	// 4. JSON API /datapan/v1/liveness with CORS
	recJSON := httptest.NewRecorder()
	reqJSON := httptest.NewRequest(http.MethodGet, "/datapan/v1/liveness", nil)
	reqJSON.Header.Set("Origin", "https://datapan.statpan.com")
	handler.ServeHTTP(recJSON, reqJSON)
	if recJSON.Code != http.StatusOK {
		t.Fatalf("GET /datapan/v1/liveness status=%d", recJSON.Code)
	}
	if recJSON.Header().Get("Access-Control-Allow-Origin") != "https://datapan.statpan.com" {
		t.Fatalf("missing CORS header on /datapan/v1/liveness")
	}
	var decoded LivenessListResponse
	if err := json.Unmarshal(recJSON.Body.Bytes(), &decoded); err != nil {
		t.Fatalf("invalid JSON from /datapan/v1/liveness: %v", err)
	}
	if decoded.Summary.TotalMonitored != 3 || decoded.Summary.Operational != 1 || decoded.Summary.SpecBroken != 1 || decoded.Summary.Degraded != 1 {
		t.Fatalf("unexpected JSON summary: %+v", decoded.Summary)
	}
	if decoded.Pagination.Total != 3 || decoded.Pagination.Returned != 3 || decoded.Pagination.HasMore || decoded.Pagination.NextOffset != nil {
		t.Fatalf("unexpected pagination: %+v", decoded.Pagination)
	}
	if strings.Contains(recJSON.Body.String(), `"history":`) {
		t.Fatalf("list response must strictly exclude history field")
	}
}

type publicQueryContract struct {
	QAQueries             []string `json:"qa_queries"`
	AllowedVerdictLabels  []string `json:"allowed_verdict_labels"`
	AllowedVerdictPattern []string `json:"allowed_verdict_patterns"`
}

func TestLivenessDashboardWhitelistContractAndAllLinksAndQueries(t *testing.T) {
	contractRaw, err := os.ReadFile(filepath.Join("..", "..", "config", "public-query-contract.v1.json"))
	if err != nil {
		t.Fatalf("read public-query-contract.v1.json: %v", err)
	}
	var contract publicQueryContract
	if err := json.Unmarshal(contractRaw, &contract); err != nil {
		t.Fatalf("unmarshal public-query-contract.v1.json: %v", err)
	}

	now := time.Now().UTC()
	entries := []LivenessEntry{
		buildLivenessEntry(
			LivenessTarget{DatasetID: "15084084", Title: "기상청_단기예보 조회서비스", Organization: "기상청", OperationName: "단기예보조회", RequestCount: 70680, Host: "apis.data.go.kr"},
			[]LivenessHistoryPoint{{CheckedAt: now.Format(time.RFC3339), Status: LivenessStatusOperational, HTTPStatus: 401, LatencyMS: 72, Reason: "AUTH_GATE_OK"}},
		),
		buildLivenessEntry(
			LivenessTarget{DatasetID: "15094808", Title: "금융위원회_주식시세정보", Organization: "금융위원회", OperationName: "getSecuritiesPriceInfo", RequestCount: 9225, Host: "apis.data.go.kr"},
			[]LivenessHistoryPoint{{CheckedAt: now.Format(time.RFC3339), Status: LivenessStatusSpecBroken, HTTPStatus: 400, LatencyMS: 52, Reason: "NO_OPENAPI_SERVICE"}},
		),
		buildLivenessEntry(
			LivenessTarget{DatasetID: "15052669", Title: "울산광역시 BIS 정보", Organization: "울산광역시", OperationName: "교통카드충전소정보", RequestCount: 500, Host: "openapi.its.ulsan.kr"},
			[]LivenessHistoryPoint{{CheckedAt: now.Format(time.RFC3339), Status: LivenessStatusDegraded, HTTPStatus: 0, LatencyMS: 6001, Reason: "TIMEOUT"}},
		),
		buildLivenessEntry(
			LivenessTarget{DatasetID: "15000001", Title: "국토부_대기 테스트 API", Organization: "국토교통부", OperationName: "getPending", RequestCount: 100, Host: "apis.data.go.kr"},
			nil,
		),
	}
	for i := 0; i < 55; i++ {
		dsID := fmt.Sprintf("1599%04d", i)
		entries = append(entries, buildLivenessEntry(
			LivenessTarget{DatasetID: dsID, Title: "테스트 데이터셋 " + dsID, Organization: "테스트기관", RequestCount: 10, Host: "apis.data.go.kr"},
			[]LivenessHistoryPoint{{CheckedAt: now.Format(time.RFC3339), Status: LivenessStatusOperational, HTTPStatus: 200, LatencyMS: 40, Reason: "HTTP_200_OK"}},
		))
	}

	snap := BuildLivenessSnapshot(entries, len(entries), 1200, now)
	pubSource := livenessTestPublicSource{
		doc: PublicStatusDocument{SchemaVersion: PublicStatusSchemaVersion, GeneratedAt: now, Operations: []PublicOperationStatus{}},
	}
	handler, err := NewPublicStatusHandler(pubSource, []string{"https://datapan.statpan.com"})
	if err != nil {
		t.Fatalf("NewPublicStatusHandler: %v", err)
	}
	handler.WithLivenessSource(StaticLivenessSource{Doc: snap})

	allowedSet := make(map[string]bool, len(contract.AllowedVerdictLabels))
	for _, lbl := range contract.AllowedVerdictLabels {
		allowedSet[lbl] = true
	}
	patterns := make([]*regexp.Regexp, 0, len(contract.AllowedVerdictPattern))
	for _, rawPat := range contract.AllowedVerdictPattern {
		patterns = append(patterns, regexp.MustCompile(rawPat))
	}
	verdictAllowed := func(v string) bool {
		if allowedSet[v] {
			return true
		}
		for _, re := range patterns {
			if re.MatchString(v) {
				return true
			}
		}
		return false
	}

	// Render root and exercise EVERY <a href="/datapan..."> link on it
	recRoot := httptest.NewRecorder()
	handler.ServeHTTP(recRoot, httptest.NewRequest(http.MethodGet, "/datapan/", nil))
	if recRoot.Code != http.StatusOK {
		t.Fatalf("GET /datapan/ status=%d", recRoot.Code)
	}
	linkRe := regexp.MustCompile(`href="(/datapan[^"]*)"`)
	seenLinks := map[string]bool{}
	for _, m := range linkRe.FindAllStringSubmatch(recRoot.Body.String(), -1) {
		seenLinks[html.UnescapeString(m[1])] = true
	}
	for link := range seenLinks {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, link, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("rendered link %q failed with status=%d", link, rec.Code)
		}
	}

	// Exercise EVERY contract query path and validate all verdict labels against whitelist
	pillRe := regexp.MustCompile(`<span class="code-pill"[^>]*>([^<]+)</span>`)
	for _, qPath := range contract.QAQueries {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, qPath, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("contract query %q failed with status=%d", qPath, rec.Code)
		}
		body := rec.Body.String()
		for _, pm := range pillRe.FindAllStringSubmatch(body, -1) {
			label := strings.TrimSpace(html.UnescapeString(pm[1]))
			if !verdictAllowed(label) {
				t.Fatalf("verdict label %q on %q not in whitelist contract", label, qPath)
			}
		}
	}

	// Verify filtered row accuracy for each status tab
	checkStatusMatch := func(status, wantTitle, forbidTitle string) {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/datapan/?status="+status, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("status=%s HTTP %d", status, rec.Code)
		}
		if !strings.Contains(rec.Body.String(), wantTitle) || strings.Contains(rec.Body.String(), forbidTitle) {
			t.Fatalf("status=%s filter mismatch (want %q, forbid %q)", status, wantTitle, forbidTitle)
		}
	}
	checkStatusMatch(LivenessStatusOperational, "기상청_단기예보 조회서비스", "울산광역시 BIS 정보")
	checkStatusMatch(LivenessStatusDegraded, "울산광역시 BIS 정보", "기상청_단기예보 조회서비스")
	checkStatusMatch(LivenessStatusSpecBroken, "금융위원회_주식시세정보", "기상청_단기예보 조회서비스")
	checkStatusMatch(LivenessStatusPending, "국토부_대기 테스트 API", "기상청_단기예보 조회서비스")
}

func TestLivenessTargetsManifestCompleteness(t *testing.T) {
	path := filepath.Join("..", "..", "config", "liveness-targets.v1.json")
	doc, err := LoadLivenessTargets(path)
	if err != nil {
		t.Fatalf("LoadLivenessTargets: %v", err)
	}
	if len(doc.Targets) != doc.TotalRestDatasetsInRegistry {
		t.Fatalf("targets count (%d) != total_rest_datasets_in_registry (%d): partial sampling is forbidden", len(doc.Targets), doc.TotalRestDatasetsInRegistry)
	}
	if len(doc.Targets) < 7000 {
		t.Fatalf("expected full catalog (>=7000 REST datasets), got %d", len(doc.Targets))
	}
}

func TestLivenessFullCatalogScaleSnapshotAndRender(t *testing.T) {
	path := filepath.Join("..", "..", "config", "liveness-targets.v1.json")
	doc, err := LoadLivenessTargets(path)
	if err != nil {
		t.Fatalf("LoadLivenessTargets: %v", err)
	}
	now := time.Now().UTC()
	hist := make([]LivenessHistoryPoint, 0, maxLivenessHistoryPoints)
	for i := 0; i < maxLivenessHistoryPoints; i++ {
		hist = append(hist, LivenessHistoryPoint{
			CheckedAt:  now.Add(-time.Duration(i) * 10 * time.Minute).Format(time.RFC3339),
			Status:     LivenessStatusOperational,
			HTTPStatus: 401,
			LatencyMS:  55,
			Reason:     "AUTH_GATE_OK",
		})
	}
	entries := make([]LivenessEntry, len(doc.Targets))
	for i, target := range doc.Targets {
		if i == 0 {
			entries[i] = buildLivenessEntry(target, []LivenessHistoryPoint{{CheckedAt: now.Format(time.RFC3339), Status: LivenessStatusDegraded, HTTPStatus: 503, LatencyMS: 900, Reason: "HTTP_503"}})
		} else {
			entries[i] = buildLivenessEntry(target, hist)
		}
	}
	snap := BuildLivenessSnapshot(entries, doc.TotalRestDatasetsInRegistry, 120000, now)
	tmpFile := filepath.Join(t.TempDir(), "liveness-state.json")
	if err := SaveLivenessSnapshotAtomic(tmpFile, snap); err != nil {
		t.Fatalf("SaveLivenessSnapshotAtomic: %v", err)
	}
	info, err := os.Stat(tmpFile)
	if err != nil {
		t.Fatalf("Stat snapshot: %v", err)
	}
	if info.Size() >= maxLivenessStateFile {
		t.Fatalf("snapshot size %d exceeds maxLivenessStateFile %d", info.Size(), maxLivenessStateFile)
	}
	loaded, err := LoadLivenessSnapshotFile(tmpFile)
	if err != nil {
		t.Fatalf("LoadLivenessSnapshotFile: %v", err)
	}
	if loaded.Summary.TotalMonitored != len(doc.Targets) {
		t.Fatalf("loaded total=%d want %d", loaded.Summary.TotalMonitored, len(doc.Targets))
	}

	pubSource := livenessTestPublicSource{
		doc: PublicStatusDocument{SchemaVersion: PublicStatusSchemaVersion, GeneratedAt: now, Operations: []PublicOperationStatus{}},
	}
	handler, err := NewPublicStatusHandler(pubSource, []string{"https://datapan.statpan.com"})
	if err != nil {
		t.Fatalf("NewPublicStatusHandler: %v", err)
	}
	handler.WithLivenessSource(NewFileLivenessSource(tmpFile))

	for _, u := range []string{"/datapan/", "/datapan/?page=147", "/datapan/v1/liveness"} {
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, u, nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s failed at scale: status=%d", u, rec.Code)
		}
	}
}
