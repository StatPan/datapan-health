package health

import (
	"bytes"
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/StatPan/datapan-health/schemas"
	"github.com/andybalholm/brotli"
)

func newTestLivenessHandler(t *testing.T, snap LivenessSnapshot) *PublicStatusHandler {
	t.Helper()
	pubSource := livenessTestPublicSource{
		doc: PublicStatusDocument{
			SchemaVersion: PublicStatusSchemaVersion,
			GeneratedAt:   time.Now().UTC(),
			Operations:    []PublicOperationStatus{},
		},
	}
	h, err := NewPublicStatusHandler(pubSource, []string{"https://datapan.statpan.com"})
	if err != nil {
		t.Fatalf("NewPublicStatusHandler: %v", err)
	}
	h.WithLivenessSource(StaticLivenessSource{Doc: snap})
	return h
}

func makeSampleLivenessSnapshot(count, historyPoints int, generatedAt time.Time) LivenessSnapshot {
	entries := make([]LivenessEntry, 0, count)
	for i := 0; i < count; i++ {
		id := fmt.Sprintf("15%06d", i+1)
		status := LivenessStatusOperational
		httpCode := 401
		reason := "AUTH_GATE_OK"
		latency := 60 + (i % 90)
		switch {
		case i%100 == 0:
			status = LivenessStatusDegraded
			httpCode = 0
			reason = "TIMEOUT"
			latency = 5000 + (i % 1000)
		case i%30 == 0:
			status = LivenessStatusSpecBroken
			httpCode = 404
			reason = "NO_OPENAPI_SERVICE"
			latency = 50
		case i%200 == 0:
			status = LivenessStatusPending
			httpCode = 0
			reason = ""
			latency = 0
		}
		hist := make([]LivenessHistoryPoint, 0, historyPoints)
		for p := 0; p < historyPoints; p++ {
			hist = append(hist, LivenessHistoryPoint{
				CheckedAt:  generatedAt.Add(-time.Duration(historyPoints-p) * 10 * time.Minute).Format(time.RFC3339),
				Status:     status,
				HTTPStatus: httpCode,
				LatencyMS:  latency,
				Reason:     reason,
			})
		}
		if status == LivenessStatusPending {
			hist = nil
		}
		entries = append(entries, buildLivenessEntry(
			LivenessTarget{
				DatasetID:     id,
				Title:         fmt.Sprintf("공공데이터_서비스_%04d", i+1),
				Organization:  fmt.Sprintf("테스트기관_%02d", i%40),
				Category:      "공공행정",
				OperationName: fmt.Sprintf("getItemList_%04d", i+1),
				RequestCount:  10000 - i,
				Host:          "apis.data.go.kr",
			},
			hist,
		))
	}
	return BuildLivenessSnapshot(entries, count, 55000, generatedAt)
}

func decodeCompressed(t *testing.T, body []byte, encoding string) []byte {
	t.Helper()
	switch encoding {
	case "":
		return body
	case "gzip":
		r, err := gzip.NewReader(bytes.NewReader(body))
		if err != nil {
			t.Fatalf("gzip.NewReader: %v", err)
		}
		defer r.Close()
		out, err := io.ReadAll(r)
		if err != nil {
			t.Fatalf("gzip read: %v", err)
		}
		return out
	case "br":
		out, err := io.ReadAll(brotli.NewReader(bytes.NewReader(body)))
		if err != nil {
			t.Fatalf("brotli read: %v", err)
		}
		return out
	default:
		t.Fatalf("unexpected encoding %q", encoding)
		return nil
	}
}

func TestLivenessV1PaginationFilterSortAndSchema(t *testing.T) {
	now := time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC)
	snap := makeSampleLivenessSnapshot(250, 12, now)
	handler := newTestLivenessHandler(t, snap)

	// Default pagination: limit=100, offset=0, no history
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/datapan/v1/liveness", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("status=%d body=%s", rec.Code, rec.Body.String())
	}
	if err := schemas.ValidateHealthLivenessListV1(rec.Body.Bytes()); err != nil {
		t.Fatalf("ValidateHealthLivenessListV1 failed: %v", err)
	}
	if strings.Contains(rec.Body.String(), `"history":`) {
		t.Fatalf("list response must not contain history")
	}
	var list LivenessListResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &list); err != nil {
		t.Fatalf("unmarshal list: %v", err)
	}
	if list.Pagination.Total != 250 || list.Pagination.Limit != 100 || list.Pagination.Offset != 0 || list.Pagination.Returned != 100 || !list.Pagination.HasMore || list.Pagination.NextOffset == nil || *list.Pagination.NextOffset != 100 {
		t.Fatalf("unexpected default pagination: %+v", list.Pagination)
	}
	if list.Entries[0].Status != LivenessStatusDegraded {
		t.Fatalf("expected issues-first sort to put degraded first, got %s", list.Entries[0].Status)
	}
	if list.Entries[0].HistoryCount != 12 {
		t.Fatalf("expected history_count=12, got %d", list.Entries[0].HistoryCount)
	}

	// Custom limit/offset to final page
	recLast := httptest.NewRecorder()
	handler.ServeHTTP(recLast, httptest.NewRequest(http.MethodGet, "/datapan/v1/liveness?limit=100&offset=200", nil))
	if recLast.Code != http.StatusOK {
		t.Fatalf("last page status=%d", recLast.Code)
	}
	var last LivenessListResponse
	if err := json.Unmarshal(recLast.Body.Bytes(), &last); err != nil {
		t.Fatalf("unmarshal last page: %v", err)
	}
	if last.Pagination.Returned != 50 || last.Pagination.HasMore || last.Pagination.NextOffset != nil {
		t.Fatalf("unexpected last page pagination: %+v", last.Pagination)
	}

	// Out-of-range offset returns empty array (not null)
	recEmpty := httptest.NewRecorder()
	handler.ServeHTTP(recEmpty, httptest.NewRequest(http.MethodGet, "/datapan/v1/liveness?offset=5000", nil))
	if recEmpty.Code != http.StatusOK {
		t.Fatalf("empty page status=%d", recEmpty.Code)
	}
	if !strings.Contains(recEmpty.Body.String(), `"entries":[]`) {
		t.Fatalf("expected empty JSON array entries:[], got %s", recEmpty.Body.String())
	}

	// Search sets Cache-Control: no-store
	recSearch := httptest.NewRecorder()
	handler.ServeHTTP(recSearch, httptest.NewRequest(http.MethodGet, "/datapan/v1/liveness?q=15000002&sort=popular", nil))
	if recSearch.Code != http.StatusOK {
		t.Fatalf("search status=%d", recSearch.Code)
	}
	if recSearch.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("expected Cache-Control: no-store on search, got %q", recSearch.Header().Get("Cache-Control"))
	}
	var searched LivenessListResponse
	if err := json.Unmarshal(recSearch.Body.Bytes(), &searched); err != nil {
		t.Fatalf("unmarshal search: %v", err)
	}
	if searched.Pagination.Total != 1 || searched.Entries[0].DatasetID != "15000002" {
		t.Fatalf("unexpected search result: %+v", searched)
	}

	// Query validation errors -> 400
	for _, badURL := range []string{
		"/datapan/v1/liveness?limit=0",
		"/datapan/v1/liveness?limit=501",
		"/datapan/v1/liveness?limit=abc",
		"/datapan/v1/liveness?offset=-1",
		"/datapan/v1/liveness?offset=100001",
		"/datapan/v1/liveness?status=unknown",
		"/datapan/v1/liveness?sort=random",
		"/datapan/v1/liveness?foo=bar",
		"/datapan/v1/liveness?limit=10&limit=20",
		"/datapan/v1/liveness?q=" + strings.Repeat("a", 129),
	} {
		recBad := httptest.NewRecorder()
		handler.ServeHTTP(recBad, httptest.NewRequest(http.MethodGet, badURL, nil))
		if recBad.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for %s, got %d", badURL, recBad.Code)
		}
	}
}

func TestLivenessV1DetailCompactHistoryAndValidation(t *testing.T) {
	now := time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC)
	snap := makeSampleLivenessSnapshot(10, 12, now)
	handler := newTestLivenessHandler(t, snap)

	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/datapan/v1/liveness/15000002", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("detail status=%d body=%s", rec.Code, rec.Body.String())
	}
	if err := schemas.ValidateHealthLivenessDetailV1(rec.Body.Bytes()); err != nil {
		t.Fatalf("ValidateHealthLivenessDetailV1 failed: %v", err)
	}
	var detail LivenessDetailResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &detail); err != nil {
		t.Fatalf("unmarshal detail: %v", err)
	}
	if detail.SchemaVersion != LivenessDetailSchemaVersion || detail.HistoryEncoding != LivenessHistoryEncodingCompact {
		t.Fatalf("unexpected detail metadata: %+v", detail)
	}
	if len(detail.History) != 12 || len(detail.History[0]) != 5 {
		t.Fatalf("expected 12 compact 5-tuples, got len=%d tuple=%v", len(detail.History), detail.History[0])
	}
	if detail.History[0][1] != "o" || int(detail.History[0][2].(float64)) != 401 || detail.History[0][4] != "AUTH_GATE_OK" {
		t.Fatalf("unexpected compact tuple contents: %v", detail.History[0])
	}

	// Missing / malformed / query-string rejection
	for _, tc := range []struct {
		path string
		want int
	}{
		{"/datapan/v1/liveness/99999999", http.StatusNotFound},
		{"/datapan/v1/liveness/", http.StatusNotFound},
		{"/datapan/v1/liveness/a/b", http.StatusNotFound},
		{"/datapan/v1/liveness/15000002?limit=1", http.StatusNotFound},
		{"/datapan/v1/liveness/" + strings.Repeat("a", 65), http.StatusBadRequest},
		{"/datapan/v1/liveness/bad$id", http.StatusBadRequest},
	} {
		r := httptest.NewRecorder()
		handler.ServeHTTP(r, httptest.NewRequest(http.MethodGet, tc.path, nil))
		if r.Code != tc.want {
			t.Fatalf("GET %s expected %d, got %d", tc.path, tc.want, r.Code)
		}
	}
}

func TestLivenessV1CompressionETagVaryAndCacheInvalidation(t *testing.T) {
	now := time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC)
	snap := makeSampleLivenessSnapshot(120, 12, now)
	handler := newTestLivenessHandler(t, snap)

	// Identity baseline
	recID := httptest.NewRecorder()
	reqID := httptest.NewRequest(http.MethodGet, "/datapan/v1/liveness", nil)
	reqID.Header.Set("Origin", "https://datapan.statpan.com")
	handler.ServeHTTP(recID, reqID)
	if recID.Code != http.StatusOK {
		t.Fatalf("identity status=%d", recID.Code)
	}
	if recID.Header().Get("Content-Encoding") != "" {
		t.Fatalf("expected empty Content-Encoding, got %q", recID.Header().Get("Content-Encoding"))
	}
	if recID.Header().Get("Vary") != "Origin, Accept-Encoding" {
		t.Fatalf("unexpected Vary=%q", recID.Header().Get("Vary"))
	}
	if recID.Header().Get("Cache-Control") != "public, max-age=30, stale-if-error=60" {
		t.Fatalf("unexpected Cache-Control=%q", recID.Header().Get("Cache-Control"))
	}
	rawBody := recID.Body.Bytes()
	etagID := recID.Header().Get("ETag")

	// Encoding negotiation cases
	cases := []struct {
		accept string
		want   string
	}{
		{"br", "br"},
		{"gzip", "gzip"},
		{"gzip, br", "br"},
		{"gzip;q=1.0, br;q=0.5", "gzip"},
		{"br;q=0, gzip;q=0.8", "gzip"},
		{"br;q=0, gzip;q=0", ""},
	}
	etags := map[string]string{"": etagID}
	for _, tc := range cases {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/datapan/v1/liveness", nil)
		req.Header.Set("Accept-Encoding", tc.accept)
		handler.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("Accept-Encoding=%q status=%d", tc.accept, rec.Code)
		}
		gotEnc := rec.Header().Get("Content-Encoding")
		if gotEnc != tc.want {
			t.Fatalf("Accept-Encoding=%q got=%q want=%q", tc.accept, gotEnc, tc.want)
		}
		decoded := decodeCompressed(t, rec.Body.Bytes(), gotEnc)
		if !bytes.Equal(decoded, rawBody) {
			t.Fatalf("decompressed payload mismatch for encoding %q", gotEnc)
		}
		if gotEnc != "" {
			if len(rec.Body.Bytes()) >= len(rawBody) {
				t.Fatalf("expected compressed %s (%dB) < raw (%dB)", gotEnc, len(rec.Body.Bytes()), len(rawBody))
			}
			if !strings.HasSuffix(rec.Header().Get("ETag"), "-"+gotEnc+`"`) {
				t.Fatalf("expected encoding suffix in ETag %q for %s", rec.Header().Get("ETag"), gotEnc)
			}
			etags[gotEnc] = rec.Header().Get("ETag")
		}
	}

	if etags["br"] == etags["gzip"] || etags["br"] == etags[""] || etags["gzip"] == etags[""] {
		t.Fatalf("expected distinct ETags per encoding: %+v", etags)
	}

	// If-None-Match -> 304
	rec304 := httptest.NewRecorder()
	req304 := httptest.NewRequest(http.MethodGet, "/datapan/v1/liveness", nil)
	req304.Header.Set("Accept-Encoding", "br")
	req304.Header.Set("If-None-Match", etags["br"])
	handler.ServeHTTP(rec304, req304)
	if rec304.Code != http.StatusNotModified || rec304.Body.Len() != 0 {
		t.Fatalf("expected 304 empty body, got code=%d len=%d", rec304.Code, rec304.Body.Len())
	}

	// HEAD returns headers and empty body
	recHead := httptest.NewRecorder()
	reqHead := httptest.NewRequest(http.MethodHead, "/datapan/v1/liveness", nil)
	reqHead.Header.Set("Accept-Encoding", "gzip")
	handler.ServeHTTP(recHead, reqHead)
	if recHead.Code != http.StatusOK || recHead.Body.Len() != 0 || recHead.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("unexpected HEAD response: code=%d len=%d enc=%q", recHead.Code, recHead.Body.Len(), recHead.Header().Get("Content-Encoding"))
	}

	// Cache invalidates when snapshot GeneratedAt changes
	snap2 := makeSampleLivenessSnapshot(120, 12, now.Add(2*time.Minute))
	handler.WithLivenessSource(StaticLivenessSource{Doc: snap2})
	recNew := httptest.NewRecorder()
	reqNew := httptest.NewRequest(http.MethodGet, "/datapan/v1/liveness", nil)
	reqNew.Header.Set("Accept-Encoding", "br")
	handler.ServeHTTP(recNew, reqNew)
	if recNew.Header().Get("ETag") == etags["br"] {
		t.Fatalf("expected ETag to change after snapshot GeneratedAt update")
	}
}

func TestLivenessV1PayloadSizeAndLatencyMeasurement(t *testing.T) {
	now := time.Date(2026, 12, 21, 1, 0, 0, 0, time.UTC)
	snap := makeSampleLivenessSnapshot(7311, 12, now)

	// Legacy full snapshot JSON (before)
	t0 := time.Now()
	legacyRaw, err := json.Marshal(snap)
	if err != nil {
		t.Fatalf("marshal legacy: %v", err)
	}
	legacyDur := time.Since(t0)

	handler := newTestLivenessHandler(t, snap)
	measure := func(path, encoding string) (int, time.Duration, time.Duration) {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		if encoding != "" {
			req.Header.Set("Accept-Encoding", encoding)
		}
		startCold := time.Now()
		recCold := httptest.NewRecorder()
		handler.ServeHTTP(recCold, req)
		coldDur := time.Since(startCold)
		if recCold.Code != http.StatusOK {
			t.Fatalf("GET %s (%s) status=%d", path, encoding, recCold.Code)
		}
		startWarm := time.Now()
		recWarm := httptest.NewRecorder()
		handler.ServeHTTP(recWarm, req)
		warmDur := time.Since(startWarm)
		if recWarm.Code != http.StatusOK {
			t.Fatalf("warm GET %s (%s) status=%d", path, encoding, recWarm.Code)
		}
		return recCold.Body.Len(), coldDur, warmDur
	}

	listRaw, listRawCold, listRawWarm := measure("/datapan/v1/liveness", "")
	listGzip, listGzipCold, listGzipWarm := measure("/datapan/v1/liveness", "gzip")
	listBr, listBrCold, listBrWarm := measure("/datapan/v1/liveness", "br")
	detailRaw, detailRawCold, detailRawWarm := measure("/datapan/v1/liveness/15000002", "")
	detailGzip, _, _ := measure("/datapan/v1/liveness/15000002", "gzip")
	detailBr, _, _ := measure("/datapan/v1/liveness/15000002", "br")

	verboseHistBytes, _ := json.Marshal(snap.Entries[1].History)
	compactHistBytes, _ := json.Marshal(encodeCompactLivenessHistory(snap.Entries[1].History))

	t.Logf("BEFORE legacy full (7311x12): raw=%dB marshal=%v", len(legacyRaw), legacyDur)
	t.Logf("AFTER list limit=100: raw=%dB (cold=%v warm=%v) gzip=%dB (cold=%v warm=%v) br=%dB (cold=%v warm=%v)",
		listRaw, listRawCold, listRawWarm, listGzip, listGzipCold, listGzipWarm, listBr, listBrCold, listBrWarm)
	t.Logf("AFTER detail (1x12): raw=%dB (cold=%v warm=%v) gzip=%dB br=%dB",
		detailRaw, detailRawCold, detailRawWarm, detailGzip, detailBr)
	t.Logf("HISTORY 12pts: verbose=%dB compact=%dB reduction=%.1f%%",
		len(verboseHistBytes), len(compactHistBytes),
		100.0*(1.0-float64(len(compactHistBytes))/float64(len(verboseHistBytes))))
	t.Logf("LIST REDUCTION vs legacy: raw=%.2f%% gzip=%.2f%% br=%.2f%%",
		100.0*(1.0-float64(listRaw)/float64(len(legacyRaw))),
		100.0*(1.0-float64(listGzip)/float64(len(legacyRaw))),
		100.0*(1.0-float64(listBr)/float64(len(legacyRaw))))

	if listBr >= listRaw || listRaw >= len(legacyRaw)/10 {
		t.Fatalf("unexpected size ratios: legacy=%d listRaw=%d listBr=%d", len(legacyRaw), listRaw, listBr)
	}
	if len(compactHistBytes) >= len(verboseHistBytes) {
		t.Fatalf("expected compact history (%dB) < verbose (%dB)", len(compactHistBytes), len(verboseHistBytes))
	}
}
