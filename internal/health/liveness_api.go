package health

import (
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/andybalholm/brotli"
)

const (
	LivenessListSchemaVersion      = "datapan.health-liveness.v1"
	LivenessDetailSchemaVersion    = "datapan.health-liveness-detail.v1"
	LivenessHistoryEncodingCompact = "compact.v1"

	defaultLivenessListLimit   = 100
	maxLivenessListLimit       = 500
	maxLivenessListOffset      = 100000
	maxLivenessDatasetIDLen    = 64
	maxLivenessResponseCache   = 64
	livenessBrotliCompressLvl  = 4
	livenessGzipCompressLvl    = gzip.DefaultCompression
	livenessDetailRoutePrefix  = "/datapan/v1/liveness/"
	livenessListCacheControl   = "public, max-age=30, stale-if-error=60"
	livenessSearchCacheControl = "no-store"
)

var (
	// LivenessCompactHistoryFields defines the column order for compact.v1 history tuples:
	// [unix_seconds, status_code (o|d|s|p|u), http_status, latency_ms, reason].
	LivenessCompactHistoryFields = []string{"t", "s", "c", "ms", "r"}

	ErrLivenessQueryInvalid     = errors.New("invalid liveness query")
	ErrLivenessDatasetIDInvalid = errors.New("invalid liveness dataset id")
)

type LivenessListQuery struct {
	Status string
	Q      string
	Sort   string
	Limit  int
	Offset int
}

func (q LivenessListQuery) canonicalKey() string {
	vals := url.Values{}
	vals.Set("status", q.Status)
	vals.Set("sort", q.Sort)
	vals.Set("limit", strconv.Itoa(q.Limit))
	vals.Set("offset", strconv.Itoa(q.Offset))
	if q.Q != "" {
		vals.Set("q", q.Q)
	}
	return vals.Encode()
}

type LivenessPagination struct {
	Total      int  `json:"total"`
	Limit      int  `json:"limit"`
	Offset     int  `json:"offset"`
	Returned   int  `json:"returned"`
	HasMore    bool `json:"has_more"`
	NextOffset *int `json:"next_offset"`
}

// LivenessSummaryEntry omits the verbose history array and exposes history_count
// so list responses stay small and bounded.
type LivenessSummaryEntry struct {
	DatasetID           string  `json:"dataset_id"`
	Title               string  `json:"title"`
	Organization        string  `json:"organization"`
	Category            string  `json:"category"`
	OperationName       string  `json:"operation_name"`
	RequestCount        int     `json:"request_count"`
	Host                string  `json:"host"`
	ProbeTier           string  `json:"probe_tier"`
	Status              string  `json:"status"`
	HTTPStatus          int     `json:"http_status"`
	Reason              string  `json:"reason"`
	LatencyMS           int     `json:"latency_ms"`
	AvgLatencyMS        int     `json:"avg_latency_ms"`
	UptimePct           float64 `json:"uptime_pct"`
	ConsecutiveFailures int     `json:"consecutive_failures"`
	LastCheckedAt       string  `json:"last_checked_at"`
	HistoryCount        int     `json:"history_count"`
}

type LivenessListResponse struct {
	SchemaVersion        string                 `json:"schema_version"`
	ProberVersion        string                 `json:"prober_version"`
	RegistrySnapshotDate string                 `json:"registry_snapshot_date,omitempty"`
	GeneratedAt          string                 `json:"generated_at"`
	SweepDuration        int                    `json:"sweep_duration_ms"`
	Summary              LivenessSummary        `json:"summary"`
	Pagination           LivenessPagination     `json:"pagination"`
	Entries              []LivenessSummaryEntry `json:"entries"`
}

type LivenessDetailResponse struct {
	SchemaVersion        string               `json:"schema_version"`
	ProberVersion        string               `json:"prober_version"`
	RegistrySnapshotDate string               `json:"registry_snapshot_date,omitempty"`
	GeneratedAt          string               `json:"generated_at"`
	Entry                LivenessSummaryEntry `json:"entry"`
	HistoryEncoding      string               `json:"history_encoding"`
	HistoryFields        []string             `json:"history_fields"`
	History              [][]any              `json:"history"`
}

func parseLivenessListQuery(u *url.URL) (LivenessListQuery, error) {
	query := LivenessListQuery{
		Status: "all",
		Sort:   "issues",
		Limit:  defaultLivenessListLimit,
		Offset: 0,
	}
	if u == nil || u.RawQuery == "" {
		return query, nil
	}
	q, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return LivenessListQuery{}, fmt.Errorf("%w: malformed query string", ErrLivenessQueryInvalid)
	}
	for key, vals := range q {
		if len(vals) != 1 {
			return LivenessListQuery{}, fmt.Errorf("%w: duplicate parameter %s", ErrLivenessQueryInvalid, key)
		}
		switch key {
		case "status", "q", "sort", "limit", "offset":
		default:
			return LivenessListQuery{}, fmt.Errorf("%w: unsupported parameter %s", ErrLivenessQueryInvalid, key)
		}
	}

	if raw := strings.TrimSpace(q.Get("status")); raw != "" {
		switch raw {
		case "all", LivenessStatusOperational, LivenessStatusSpecBroken, LivenessStatusDegraded, LivenessStatusPending:
			query.Status = raw
		default:
			return LivenessListQuery{}, fmt.Errorf("%w: invalid status", ErrLivenessQueryInvalid)
		}
	}

	if raw, ok := q["q"]; ok {
		trimmed := strings.TrimSpace(raw[0])
		if len(trimmed) > maxLivenessSearchBytes {
			return LivenessListQuery{}, fmt.Errorf("%w: q exceeds %d bytes", ErrLivenessQueryInvalid, maxLivenessSearchBytes)
		}
		query.Q = trimmed
	}

	if raw := strings.TrimSpace(q.Get("sort")); raw != "" {
		switch raw {
		case "issues", "popular", "slowest":
			query.Sort = raw
		default:
			return LivenessListQuery{}, fmt.Errorf("%w: invalid sort", ErrLivenessQueryInvalid)
		}
	}

	if raw, ok := q["limit"]; ok {
		n, convErr := strconv.Atoi(strings.TrimSpace(raw[0]))
		if convErr != nil || n < 1 || n > maxLivenessListLimit {
			return LivenessListQuery{}, fmt.Errorf("%w: limit must be 1..%d", ErrLivenessQueryInvalid, maxLivenessListLimit)
		}
		query.Limit = n
	}

	if raw, ok := q["offset"]; ok {
		n, convErr := strconv.Atoi(strings.TrimSpace(raw[0]))
		if convErr != nil || n < 0 || n > maxLivenessListOffset {
			return LivenessListQuery{}, fmt.Errorf("%w: offset must be 0..%d", ErrLivenessQueryInvalid, maxLivenessListOffset)
		}
		query.Offset = n
	}

	return query, nil
}

// parseLivenessDetailDatasetID extracts and validates the dataset_id from
// /datapan/v1/liveness/{dataset_id}. Returns found=false when the path is not
// a single-segment detail route (e.g. trailing slash or nested slash).
func parseLivenessDetailDatasetID(path string) (datasetID string, found bool, err error) {
	if !strings.HasPrefix(path, livenessDetailRoutePrefix) {
		return "", false, nil
	}
	id := strings.TrimPrefix(path, livenessDetailRoutePrefix)
	if id == "" || strings.Contains(id, "/") {
		return "", false, nil
	}
	if len(id) > maxLivenessDatasetIDLen {
		return "", true, ErrLivenessDatasetIDInvalid
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		isAlpha := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')
		isDigit := c >= '0' && c <= '9'
		if !isAlpha && !isDigit && c != '.' && c != '_' && c != '-' {
			return "", true, ErrLivenessDatasetIDInvalid
		}
	}
	return id, true, nil
}

func filterAndSortLivenessEntries(entries []LivenessEntry, statusFilter, searchQuery, sortMode string) []LivenessEntry {
	lowerQ := strings.ToLower(searchQuery)
	filtered := make([]LivenessEntry, 0, len(entries))
	for _, e := range entries {
		if statusFilter != "" && statusFilter != "all" && e.Status != statusFilter {
			continue
		}
		if lowerQ != "" {
			if !strings.Contains(strings.ToLower(e.Title), lowerQ) &&
				!strings.Contains(strings.ToLower(e.Organization), lowerQ) &&
				!strings.Contains(strings.ToLower(e.DatasetID), lowerQ) &&
				!strings.Contains(strings.ToLower(e.OperationName), lowerQ) &&
				!strings.Contains(strings.ToLower(e.Host), lowerQ) {
				continue
			}
		}
		filtered = append(filtered, e)
	}

	sort.SliceStable(filtered, func(i, j int) bool {
		switch sortMode {
		case "popular":
			if filtered[i].RequestCount != filtered[j].RequestCount {
				return filtered[i].RequestCount > filtered[j].RequestCount
			}
		case "slowest":
			if filtered[i].LatencyMS != filtered[j].LatencyMS {
				return filtered[i].LatencyMS > filtered[j].LatencyMS
			}
		default: // issues first, then popular
			ri, rj := statusSortRank(filtered[i].Status), statusSortRank(filtered[j].Status)
			if ri != rj {
				return ri < rj
			}
			if filtered[i].RequestCount != filtered[j].RequestCount {
				return filtered[i].RequestCount > filtered[j].RequestCount
			}
		}
		return filtered[i].DatasetID < filtered[j].DatasetID
	})
	return filtered
}

func toLivenessSummaryEntry(e LivenessEntry) LivenessSummaryEntry {
	return LivenessSummaryEntry{
		DatasetID:           e.DatasetID,
		Title:               e.Title,
		Organization:        e.Organization,
		Category:            e.Category,
		OperationName:       e.OperationName,
		RequestCount:        e.RequestCount,
		Host:                e.Host,
		ProbeTier:           e.ProbeTier,
		Status:              e.Status,
		HTTPStatus:          e.HTTPStatus,
		Reason:              e.Reason,
		LatencyMS:           e.LatencyMS,
		AvgLatencyMS:        e.AvgLatencyMS,
		UptimePct:           e.UptimePct,
		ConsecutiveFailures: e.ConsecutiveFailures,
		LastCheckedAt:       e.LastCheckedAt,
		HistoryCount:        len(e.History),
	}
}

func compactLivenessStatusCode(status string) string {
	switch status {
	case LivenessStatusOperational:
		return "o"
	case LivenessStatusDegraded:
		return "d"
	case LivenessStatusSpecBroken:
		return "s"
	case LivenessStatusPending:
		return "p"
	default:
		return "u"
	}
}

func encodeCompactLivenessHistory(points []LivenessHistoryPoint) [][]any {
	out := make([][]any, 0, len(points))
	for _, pt := range points {
		var unixSec int64
		if ts, err := time.Parse(time.RFC3339, pt.CheckedAt); err == nil {
			unixSec = ts.UTC().Unix()
		}
		out = append(out, []any{
			unixSec,
			compactLivenessStatusCode(pt.Status),
			pt.HTTPStatus,
			pt.LatencyMS,
			pt.Reason,
		})
	}
	return out
}

func buildLivenessListResponse(snap LivenessSnapshot, query LivenessListQuery) LivenessListResponse {
	filtered := filterAndSortLivenessEntries(snap.Entries, query.Status, query.Q, query.Sort)
	total := len(filtered)
	start := query.Offset
	if start > total {
		start = total
	}
	end := start + query.Limit
	if end > total {
		end = total
	}

	entries := make([]LivenessSummaryEntry, 0, end-start)
	for _, e := range filtered[start:end] {
		entries = append(entries, toLivenessSummaryEntry(e))
	}

	hasMore := end < total
	var nextOffset *int
	if hasMore {
		next := end
		nextOffset = &next
	}

	return LivenessListResponse{
		SchemaVersion:        LivenessListSchemaVersion,
		ProberVersion:        snap.ProberVersion,
		RegistrySnapshotDate: snap.RegistrySnapshotDate,
		GeneratedAt:          snap.GeneratedAt,
		SweepDuration:        snap.SweepDuration,
		Summary:              snap.Summary,
		Pagination: LivenessPagination{
			Total:      total,
			Limit:      query.Limit,
			Offset:     query.Offset,
			Returned:   len(entries),
			HasMore:    hasMore,
			NextOffset: nextOffset,
		},
		Entries: entries,
	}
}

func buildLivenessDetailResponse(snap LivenessSnapshot, datasetID string) (LivenessDetailResponse, bool) {
	for _, e := range snap.Entries {
		if e.DatasetID != datasetID {
			continue
		}
		fields := make([]string, len(LivenessCompactHistoryFields))
		copy(fields, LivenessCompactHistoryFields)
		return LivenessDetailResponse{
			SchemaVersion:        LivenessDetailSchemaVersion,
			ProberVersion:        snap.ProberVersion,
			RegistrySnapshotDate: snap.RegistrySnapshotDate,
			GeneratedAt:          snap.GeneratedAt,
			Entry:                toLivenessSummaryEntry(e),
			HistoryEncoding:      LivenessHistoryEncodingCompact,
			HistoryFields:        fields,
			History:              encodeCompactLivenessHistory(e.History),
		}, true
	}
	return LivenessDetailResponse{}, false
}

func negotiateContentEncoding(acceptEncoding string) string {
	if acceptEncoding == "" {
		return ""
	}
	var brQ, gzipQ float64 = -1, -1
	for _, part := range strings.Split(acceptEncoding, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		segments := strings.Split(part, ";")
		enc := strings.ToLower(strings.TrimSpace(segments[0]))
		if enc != "br" && enc != "gzip" {
			continue
		}
		q := 1.0
		valid := true
		for _, param := range segments[1:] {
			param = strings.TrimSpace(param)
			if len(param) >= 2 && (param[0] == 'q' || param[0] == 'Q') && param[1] == '=' {
				parsed, err := strconv.ParseFloat(strings.TrimSpace(param[2:]), 64)
				if err != nil || parsed < 0 || parsed > 1 {
					valid = false
					break
				}
				q = parsed
			}
		}
		if !valid {
			continue
		}
		if enc == "br" && q > brQ {
			brQ = q
		}
		if enc == "gzip" && q > gzipQ {
			gzipQ = q
		}
	}
	if brQ <= 0 && gzipQ <= 0 {
		return ""
	}
	if brQ >= gzipQ {
		return "br"
	}
	return "gzip"
}

func compressPayload(raw []byte, encoding string) ([]byte, error) {
	switch encoding {
	case "":
		return raw, nil
	case "br":
		var buf bytes.Buffer
		w := brotli.NewWriterLevel(&buf, livenessBrotliCompressLvl)
		if _, err := w.Write(raw); err != nil {
			_ = w.Close()
			return nil, err
		}
		if err := w.Close(); err != nil {
			return nil, err
		}
		return buf.Bytes(), nil
	case "gzip":
		var buf bytes.Buffer
		w, err := gzip.NewWriterLevel(&buf, livenessGzipCompressLvl)
		if err != nil {
			return nil, err
		}
		if _, err := w.Write(raw); err != nil {
			_ = w.Close()
			return nil, err
		}
		if err := w.Close(); err != nil {
			return nil, err
		}
		return buf.Bytes(), nil
	default:
		return nil, fmt.Errorf("unsupported content encoding: %s", encoding)
	}
}

func computeEncodedETag(body []byte, encoding string) string {
	sum := sha256.Sum256(body)
	if encoding == "" {
		return `"sha256-` + hex.EncodeToString(sum[:]) + `"`
	}
	return `"sha256-` + hex.EncodeToString(sum[:]) + `-` + encoding + `"`
}

func ifNoneMatchMatches(headerVal, etag string) bool {
	if headerVal == "" || etag == "" {
		return false
	}
	target := strings.TrimPrefix(strings.TrimSpace(etag), "W/")
	for _, candidate := range strings.Split(headerVal, ",") {
		c := strings.TrimSpace(candidate)
		if c == "*" {
			return true
		}
		if strings.TrimPrefix(c, "W/") == target {
			return true
		}
	}
	return false
}

type cachedLivenessPayload struct {
	body []byte
	etag string
}

type livenessResponseCache struct {
	mu          sync.RWMutex
	snapshotKey string
	entries     map[string]cachedLivenessPayload
}

func newLivenessResponseCache() *livenessResponseCache {
	return &livenessResponseCache{entries: make(map[string]cachedLivenessPayload)}
}

func livenessSnapshotCacheKey(snap LivenessSnapshot) string {
	return snap.GeneratedAt + "|" + strconv.Itoa(snap.Summary.TotalMonitored) + "|" + strconv.Itoa(snap.SweepDuration) + "|" + strconv.Itoa(len(snap.Entries))
}

func (c *livenessResponseCache) get(snapshotKey, key string) (cachedLivenessPayload, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()
	if c.snapshotKey != snapshotKey {
		return cachedLivenessPayload{}, false
	}
	entry, ok := c.entries[key]
	return entry, ok
}

func (c *livenessResponseCache) set(snapshotKey, key string, entry cachedLivenessPayload) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.snapshotKey != snapshotKey {
		c.snapshotKey = snapshotKey
		c.entries = make(map[string]cachedLivenessPayload)
	}
	if _, exists := c.entries[key]; !exists && len(c.entries) >= maxLivenessResponseCache {
		// Bounded simple reset avoids unbounded memory growth across arbitrary keys.
		c.entries = make(map[string]cachedLivenessPayload)
	}
	c.entries[key] = entry
}

func (h *PublicStatusHandler) serveLivenessJSON(w http.ResponseWriter, r *http.Request, listRoute bool) {
	var listQuery LivenessListQuery
	var datasetID string
	if listRoute {
		var err error
		listQuery, err = parseLivenessListQuery(r.URL)
		if err != nil {
			writePublicError(w, http.StatusBadRequest)
			return
		}
	} else {
		var found bool
		var err error
		datasetID, found, err = parseLivenessDetailDatasetID(r.URL.Path)
		if !found {
			writePublicError(w, http.StatusNotFound)
			return
		}
		if err != nil {
			writePublicError(w, http.StatusBadRequest)
			return
		}
	}

	if h.liveness == nil {
		writePublicError(w, http.StatusServiceUnavailable)
		return
	}
	snap, err := h.liveness.Snapshot(r.Context())
	if err != nil {
		writePublicError(w, http.StatusServiceUnavailable)
		return
	}

	encoding := negotiateContentEncoding(r.Header.Get("Accept-Encoding"))
	mergeVary(w.Header(), "Accept-Encoding")

	cacheable := !(listRoute && listQuery.Q != "")
	cacheControl := livenessListCacheControl
	if !cacheable {
		cacheControl = livenessSearchCacheControl
	}

	snapKey := livenessSnapshotCacheKey(snap)
	var cacheKey string
	if listRoute {
		cacheKey = "list|" + listQuery.canonicalKey() + "|" + encoding
	} else {
		cacheKey = "detail|" + datasetID + "|" + encoding
	}

	var payload cachedLivenessPayload
	var hit bool
	if cacheable && h.livenessCache != nil {
		payload, hit = h.livenessCache.get(snapKey, cacheKey)
	}
	if !hit {
		var raw []byte
		if listRoute {
			doc := buildLivenessListResponse(snap, listQuery)
			raw, err = json.Marshal(doc)
		} else {
			doc, ok := buildLivenessDetailResponse(snap, datasetID)
			if !ok {
				writePublicError(w, http.StatusNotFound)
				return
			}
			raw, err = json.Marshal(doc)
		}
		if err != nil {
			writePublicError(w, http.StatusServiceUnavailable)
			return
		}
		raw = append(raw, '\n')
		encoded, compErr := compressPayload(raw, encoding)
		if compErr != nil {
			writePublicError(w, http.StatusServiceUnavailable)
			return
		}
		payload = cachedLivenessPayload{
			body: encoded,
			etag: computeEncodedETag(encoded, encoding),
		}
		if cacheable && h.livenessCache != nil {
			h.livenessCache.set(snapKey, cacheKey, payload)
		}
	}

	w.Header().Set("Cache-Control", cacheControl)
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("ETag", payload.etag)
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if encoding != "" {
		w.Header().Set("Content-Encoding", encoding)
	}
	if ifNoneMatchMatches(r.Header.Get("If-None-Match"), payload.etag) {
		w.WriteHeader(http.StatusNotModified)
		return
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(payload.body)))
	if r.Method == http.MethodHead {
		w.WriteHeader(http.StatusOK)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write(payload.body)
}
