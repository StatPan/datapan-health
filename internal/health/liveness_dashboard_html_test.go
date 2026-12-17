package health

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestLivenessDashboardQueryBoundariesAndContractSync(t *testing.T) {
	contractRaw, err := os.ReadFile(filepath.Join("..", "..", "config", "public-query-contract.v1.json"))
	if err != nil {
		t.Fatalf("read contract: %v", err)
	}
	var contract struct {
		QueryParams struct {
			Q struct {
				MaxBytes int `json:"max_bytes"`
			} `json:"q"`
			Page struct {
				Min int `json:"min"`
				Max int `json:"max"`
			} `json:"page"`
		} `json:"query_params"`
	}
	if err := json.Unmarshal(contractRaw, &contract); err != nil {
		t.Fatalf("unmarshal contract: %v", err)
	}
	if maxLivenessSearchBytes != contract.QueryParams.Q.MaxBytes {
		t.Fatalf("maxLivenessSearchBytes=%d diverges from contract query_params.q.max_bytes=%d", maxLivenessSearchBytes, contract.QueryParams.Q.MaxBytes)
	}

	now := time.Now().UTC()
	entries := []LivenessEntry{
		buildLivenessEntry(
			LivenessTarget{
				DatasetID:     "15084084",
				Title:         "기상청 단기예보 조회서비스",
				Organization:  "기상청",
				OperationName: "단기예보조회",
				RequestCount:  70680,
				Host:          "apis.data.go.kr",
			},
			[]LivenessHistoryPoint{{
				CheckedAt:  now.Format(time.RFC3339),
				Status:     LivenessStatusOperational,
				HTTPStatus: 401,
				LatencyMS:  48,
				Reason:     "AUTH_GATE_OK",
			}},
		),
	}
	snap := BuildLivenessSnapshot(entries, 1, 1000, now)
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

	cases := []struct {
		name   string
		target string
		want   int
	}{
		{name: "q exactly 128 ASCII bytes", target: "/datapan/?q=" + strings.Repeat("a", 128), want: http.StatusOK},
		{name: "q 129 ASCII bytes rejected", target: "/datapan/?q=" + strings.Repeat("a", 129), want: http.StatusBadRequest},
		{name: "page 0 rejected", target: "/datapan/?page=0", want: http.StatusBadRequest},
		{name: "page 1001 rejected", target: "/datapan/?page=1001", want: http.StatusBadRequest},
		{name: "invalid status rejected", target: "/datapan/?status=invalid", want: http.StatusBadRequest},
		{name: "invalid sort rejected", target: "/datapan/?sort=invalid", want: http.StatusBadRequest},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, tc.target, nil))
			if rec.Code != tc.want {
				t.Fatalf("GET %s status=%d want=%d", tc.target, rec.Code, tc.want)
			}
		})
	}
}
