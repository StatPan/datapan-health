package health

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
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
		"기상청_단기예보 조회서비스",
		"금융위원회_주식시세정보",
		"울산광역시 BIS 정보",
		"401 AUTH_GATE_OK",
		"400 NO_OPENAPI_SERVICE",
		"TIMEOUT",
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
	} {
		if strings.Contains(body, forbidden) {
			t.Fatalf("verbose legacy text %q must not appear in table dashboard", forbidden)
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
	var decoded LivenessSnapshot
	if err := json.Unmarshal(recJSON.Body.Bytes(), &decoded); err != nil {
		t.Fatalf("invalid JSON from /datapan/v1/liveness: %v", err)
	}
	if decoded.Summary.TotalMonitored != 3 || decoded.Summary.Operational != 1 || decoded.Summary.SpecBroken != 1 || decoded.Summary.Degraded != 1 {
		t.Fatalf("unexpected JSON summary: %+v", decoded.Summary)
	}
}
