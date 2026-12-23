package health

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/StatPan/datapan-health/schemas"
)

const (
	DefaultDatasetAPIBaseURL    = "https://datapan-api.statpan.com"
	DefaultWebAtlasURL          = "https://datapan.statpan.com/"
	DefaultRegistryManifestURL  = "https://huggingface.co/datasets/StatPan/datapan-registry/resolve/main/manifest.json"
	DefaultHealthPublicURL      = "https://status.statpan.com/datapan/"
	defaultOwnedProbeTimeout    = 5 * time.Second
	defaultDatasetAPIMaxLatency = 3 * time.Second
	defaultOwnedMaxLatency      = 5 * time.Second
	defaultOwnedCacheTTL        = 30 * time.Second
	maxOwnedProbeBodyBytes      = 64 * 1024
)

var (
	ownedIdentityHexPattern = regexp.MustCompile(`^[0-9a-f]{40,64}$`)
	trackedOwnedServiceIDs  = []string{"datapan-health", "datapan-web-atlas", "dataset-api", "registry-distribution"}
)

type OwnedServiceProbeConfig struct {
	DatasetAPIBaseURL    string
	WebAtlasURL          string
	RegistryManifestURL  string
	HealthPublicURL      string
	HealthBuildRevision  string
	HealthReadiness      HealthSelfReadinessSource
	Timeout              time.Duration
	DatasetAPIMaxLatency time.Duration
	DefaultMaxLatency    time.Duration
	CacheTTL             time.Duration
}

// OwnedServiceProbeDetail captures customer-surface check results for one
// owned Datapan service. It never contains secrets or raw provider payloads.
type OwnedServiceProbeDetail struct {
	ServiceID          string   `json:"service_id"`
	PublicSurface      string   `json:"public_surface,omitempty"`
	State              string   `json:"state"`
	DeploymentIdentity string   `json:"deployment_identity,omitempty"`
	IdentitySource     string   `json:"identity_source,omitempty"`
	UnknownReason      string   `json:"unknown_reason,omitempty"`
	LatencyMS          int64    `json:"latency_ms"`
	ChecksPassed       []string `json:"checks_passed"`
	ChecksFailed       []string `json:"checks_failed"`
}

type OwnedServiceProbeReport struct {
	GeneratedAt string                    `json:"generated_at"`
	Services    []OwnedServiceProbeDetail `json:"services"`
}

type StaticOwnedServiceStatusSource struct {
	Doc ServiceStatusDocument
	Err error
}

func (s StaticOwnedServiceStatusSource) Snapshot(context.Context) (ServiceStatusDocument, error) {
	if s.Err != nil {
		return ServiceStatusDocument{}, s.Err
	}
	return s.Doc, nil
}

type CachedOwnedServiceStatusSource struct {
	cfg      OwnedServiceProbeConfig
	client   *http.Client
	now      func() time.Time
	mu       sync.RWMutex
	cachedAt time.Time
	cached   ServiceStatusDocument
	report   OwnedServiceProbeReport
	loaded   bool
}

func normalizeOwnedProbeConfig(cfg OwnedServiceProbeConfig) OwnedServiceProbeConfig {
	if strings.TrimSpace(cfg.DatasetAPIBaseURL) == "" {
		cfg.DatasetAPIBaseURL = DefaultDatasetAPIBaseURL
	}
	cfg.DatasetAPIBaseURL = strings.TrimRight(strings.TrimSpace(cfg.DatasetAPIBaseURL), "/")
	if strings.TrimSpace(cfg.WebAtlasURL) == "" {
		cfg.WebAtlasURL = DefaultWebAtlasURL
	}
	if strings.TrimSpace(cfg.RegistryManifestURL) == "" {
		cfg.RegistryManifestURL = DefaultRegistryManifestURL
	}
	if strings.TrimSpace(cfg.HealthPublicURL) == "" {
		cfg.HealthPublicURL = DefaultHealthPublicURL
	}
	cfg.HealthBuildRevision = strings.ToLower(strings.TrimSpace(cfg.HealthBuildRevision))
	if cfg.Timeout <= 0 {
		cfg.Timeout = defaultOwnedProbeTimeout
	}
	if cfg.DatasetAPIMaxLatency <= 0 {
		cfg.DatasetAPIMaxLatency = defaultDatasetAPIMaxLatency
	}
	if cfg.DefaultMaxLatency <= 0 {
		cfg.DefaultMaxLatency = defaultOwnedMaxLatency
	}
	if cfg.CacheTTL <= 0 {
		cfg.CacheTTL = defaultOwnedCacheTTL
	}
	return cfg
}

func NewLiveOwnedServiceStatusSource(cfg OwnedServiceProbeConfig, client *http.Client) (*CachedOwnedServiceStatusSource, error) {
	cfg = normalizeOwnedProbeConfig(cfg)
	if client == nil {
		client = &http.Client{Timeout: cfg.Timeout}
	}
	return &CachedOwnedServiceStatusSource{
		cfg:    cfg,
		client: client,
		now:    time.Now,
	}, nil
}

func (s *CachedOwnedServiceStatusSource) ProbeReport(ctx context.Context) (ServiceStatusDocument, OwnedServiceProbeReport, error) {
	now := s.now().UTC()
	s.mu.RLock()
	if s.loaded && now.Sub(s.cachedAt) < s.cfg.CacheTTL {
		doc, rep := s.cached, s.report
		s.mu.RUnlock()
		return doc, rep, nil
	}
	s.mu.RUnlock()

	doc, rep := s.probeAll(ctx, now)
	encoded, err := json.Marshal(doc)
	if err != nil || schemas.ValidateServiceStatusV1(encoded) != nil {
		return ServiceStatusDocument{}, OwnedServiceProbeReport{}, errors.New("owned service probe status invalid")
	}

	s.mu.Lock()
	s.cachedAt = now
	s.cached = doc
	s.report = rep
	s.loaded = true
	s.mu.Unlock()
	return doc, rep, nil
}

func (s *CachedOwnedServiceStatusSource) Snapshot(ctx context.Context) (ServiceStatusDocument, error) {
	doc, _, err := s.ProbeReport(ctx)
	return doc, err
}

func (s *CachedOwnedServiceStatusSource) probeAll(ctx context.Context, now time.Time) (ServiceStatusDocument, OwnedServiceProbeReport) {
	observed := now.Truncate(time.Second)
	details := []OwnedServiceProbeDetail{
		s.probeHealthSelf(ctx, observed),
		s.probeWebAtlas(ctx),
		s.probeDatasetAPI(ctx),
		s.probeRegistryDistribution(ctx),
	}
	sort.Slice(details, func(i, j int) bool { return details[i].ServiceID < details[j].ServiceID })

	meta := map[string]struct{ owner, surface, checkID string }{
		"dataset-api":           {"datapan-data", "dataset_api", "dataset-api-immutable-deployment"},
		"registry-distribution": {"datapan-registry", "registry_distribution", "registry-distribution-artifact"},
		"datapan-web-atlas":     {"datapan", "web_delivery", "datapan-web-immutable-release"},
		"datapan-health":        {"datapan-health", "health_self", "health-self-immutable-deployment"},
	}

	services := make([]PublicServiceStatus, 0, len(details))
	for _, d := range details {
		m := meta[d.ServiceID]
		ps := PublicServiceStatus{
			ServiceID:   d.ServiceID,
			Owner:       m.owner,
			SurfaceKind: m.surface,
			State:       d.State,
			ObservedAt:  observed,
			CheckID:     m.checkID,
		}
		if d.State == "unknown" {
			reason := d.UnknownReason
			if reason == "" {
				reason = "deployment_identity_unavailable"
			}
			ps.UnknownReason = reason
		} else {
			ps.PublicSurface = d.PublicSurface
			ps.DeploymentIdentity = d.DeploymentIdentity
		}
		services = append(services, ps)
	}

	doc := ServiceStatusDocument{
		SchemaVersion: ServiceStatusSchemaVersion,
		GeneratedAt:   observed,
		Scope:         "datapan_owned_services",
		Services:      services,
	}
	rep := OwnedServiceProbeReport{
		GeneratedAt: observed.Format(time.RFC3339),
		Services:    details,
	}
	return doc, rep
}

func (s *CachedOwnedServiceStatusSource) doBoundedGET(ctx context.Context, rawURL string) (status int, hdrs http.Header, body []byte, latency time.Duration, err error) {
	reqCtx, cancel := context.WithTimeout(ctx, s.cfg.Timeout)
	defer cancel()
	req, reqErr := http.NewRequestWithContext(reqCtx, http.MethodGet, rawURL, nil)
	if reqErr != nil {
		return 0, nil, nil, 0, reqErr
	}
	req.Header.Set("User-Agent", "datapan-health-owned-probe/1.0")
	t0 := time.Now()
	resp, doErr := s.client.Do(req)
	latency = time.Since(t0)
	if doErr != nil {
		return 0, nil, nil, latency, doErr
	}
	defer resp.Body.Close()
	data, readErr := io.ReadAll(io.LimitReader(resp.Body, maxOwnedProbeBodyBytes))
	if readErr != nil {
		return resp.StatusCode, resp.Header, nil, latency, readErr
	}
	return resp.StatusCode, resp.Header, data, latency, nil
}

func sha256HexBytes(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func cleanHexIdentity(raw string) string {
	s := strings.ToLower(strings.Trim(strings.TrimSpace(raw), `"`))
	if strings.HasPrefix(s, "w/") {
		return ""
	}
	if ownedIdentityHexPattern.MatchString(s) {
		return s
	}
	return ""
}

func (s *CachedOwnedServiceStatusSource) probeDatasetAPI(ctx context.Context) OwnedServiceProbeDetail {
	detail := OwnedServiceProbeDetail{
		ServiceID:     "dataset-api",
		PublicSurface: s.cfg.DatasetAPIBaseURL + "/healthz",
		ChecksPassed:  []string{},
		ChecksFailed:  []string{},
	}

	hStatus, hHdrs, hBody, hLat, hErr := s.doBoundedGET(ctx, s.cfg.DatasetAPIBaseURL+"/healthz")
	gStatus, gHdrs, gBody, gLat, gErr := s.doBoundedGET(ctx, s.cfg.DatasetAPIBaseURL+"/v1/gateway/health")
	totalLat := hLat
	if gLat > totalLat {
		totalLat = gLat
	}
	detail.LatencyMS = totalLat.Milliseconds()

	var healthz struct {
		Status          string `json:"status"`
		Service         string `json:"service"`
		AppVersion      string `json:"app_version"`
		ServiceContract string `json:"service_contract"`
		ReleaseSHA      string `json:"release_sha"`
	}
	healthzOK := false
	if hErr == nil && hStatus == http.StatusOK && json.Unmarshal(hBody, &healthz) == nil &&
		healthz.Status == "ok" && healthz.Service == "datapan-api" && healthz.AppVersion != "" &&
		healthz.ServiceContract == "datapan-dataset-api-service/v1" {
		healthzOK = true
		detail.ChecksPassed = append(detail.ChecksPassed, "healthz_schema_ok")
	} else {
		detail.ChecksFailed = append(detail.ChecksFailed, "healthz_failed")
	}

	var gw struct {
		Status              string `json:"status"`
		SpecSchemaVersion   string `json:"spec_schema_version"`
		RightsPolicyVersion string `json:"rights_policy_version"`
		FailClosed          bool   `json:"fail_closed"`
		SpecsDirConfigured  bool   `json:"specs_dir_configured"`
		SourcesLoaded       int    `json:"sources_loaded"`
	}
	gwOK := false
	if gErr == nil && gStatus == http.StatusOK && json.Unmarshal(gBody, &gw) == nil &&
		gw.Status == "ok" && gw.FailClosed && gw.SpecsDirConfigured && gw.SourcesLoaded >= 1 {
		gwOK = true
		detail.ChecksPassed = append(detail.ChecksPassed, "gateway_health_schema_ok")
	} else {
		detail.ChecksFailed = append(detail.ChecksFailed, "gateway_health_failed")
	}

	if totalLat <= s.cfg.DatasetAPIMaxLatency && (healthzOK || gwOK) {
		detail.ChecksPassed = append(detail.ChecksPassed, "latency_within_budget")
	} else if totalLat > s.cfg.DatasetAPIMaxLatency {
		detail.ChecksFailed = append(detail.ChecksFailed, "latency_exceeded")
	}

	// Resolve deployment identity from explicit release SHA header/field, or
	// contract+version fingerprint when upstream does not yet emit release_sha.
	for _, candidate := range []string{
		hHdrs.Get("X-Release-Sha"),
		gHdrs.Get("X-Release-Sha"),
		healthz.ReleaseSHA,
	} {
		if id := cleanHexIdentity(candidate); id != "" {
			detail.DeploymentIdentity = id
			detail.IdentitySource = "release_sha"
			break
		}
	}
	if detail.DeploymentIdentity == "" && (healthzOK || gwOK) {
		fp := strings.Join([]string{
			healthz.Service, healthz.AppVersion, healthz.ServiceContract,
			gw.SpecSchemaVersion, gw.RightsPolicyVersion,
		}, "|")
		detail.DeploymentIdentity = sha256HexBytes([]byte(fp))
		detail.IdentitySource = "contract_version_fingerprint"
	}

	if detail.DeploymentIdentity == "" {
		detail.State = "unknown"
		detail.UnknownReason = "deployment_identity_unavailable"
		return detail
	}
	if healthzOK && gwOK && totalLat <= s.cfg.DatasetAPIMaxLatency {
		detail.State = "operational"
	} else {
		detail.State = "degraded"
	}
	return detail
}

func (s *CachedOwnedServiceStatusSource) probeWebAtlas(ctx context.Context) OwnedServiceProbeDetail {
	detail := OwnedServiceProbeDetail{
		ServiceID:     "datapan-web-atlas",
		PublicSurface: s.cfg.WebAtlasURL,
		ChecksPassed:  []string{},
		ChecksFailed:  []string{},
	}
	status, hdrs, body, lat, err := s.doBoundedGET(ctx, s.cfg.WebAtlasURL)
	detail.LatencyMS = lat.Milliseconds()

	htmlText := string(body)
	ct := strings.ToLower(hdrs.Get("Content-Type"))
	httpOK := err == nil && status == http.StatusOK
	schemaOK := httpOK && strings.Contains(ct, "text/html") && strings.Contains(htmlText, "<title>") && strings.Contains(htmlText, "/assets/")
	latOK := err == nil && lat <= s.cfg.DefaultMaxLatency

	if schemaOK {
		detail.ChecksPassed = append(detail.ChecksPassed, "web_html_and_assets_ok")
	} else {
		detail.ChecksFailed = append(detail.ChecksFailed, "web_html_or_assets_failed")
	}
	if latOK {
		detail.ChecksPassed = append(detail.ChecksPassed, "latency_within_budget")
	} else {
		detail.ChecksFailed = append(detail.ChecksFailed, "latency_exceeded")
	}

	for _, candidate := range []string{hdrs.Get("X-Release-Sha"), hdrs.Get("X-Deployment-Id")} {
		if id := cleanHexIdentity(candidate); id != "" {
			detail.DeploymentIdentity = id
			detail.IdentitySource = "release_header"
			break
		}
	}
	if detail.DeploymentIdentity == "" && len(body) > 0 && httpOK {
		detail.DeploymentIdentity = sha256HexBytes(body)
		detail.IdentitySource = "entry_html_sha256"
	}

	if detail.DeploymentIdentity == "" {
		detail.State = "unknown"
		detail.UnknownReason = "deployment_identity_unavailable"
		return detail
	}
	if schemaOK && latOK {
		detail.State = "operational"
	} else {
		detail.State = "degraded"
	}
	return detail
}

func (s *CachedOwnedServiceStatusSource) probeRegistryDistribution(ctx context.Context) OwnedServiceProbeDetail {
	detail := OwnedServiceProbeDetail{
		ServiceID:     "registry-distribution",
		PublicSurface: s.cfg.RegistryManifestURL,
		ChecksPassed:  []string{},
		ChecksFailed:  []string{},
	}
	status, hdrs, body, lat, err := s.doBoundedGET(ctx, s.cfg.RegistryManifestURL)
	detail.LatencyMS = lat.Milliseconds()

	text := string(body)
	httpOK := err == nil && status == http.StatusOK
	schemaOK := httpOK && strings.Contains(text, `"schema_version"`) && strings.Contains(text, `"datapan.release-manifest.v1"`)
	latOK := err == nil && lat <= s.cfg.DefaultMaxLatency

	if schemaOK {
		detail.ChecksPassed = append(detail.ChecksPassed, "release_manifest_schema_ok")
	} else {
		detail.ChecksFailed = append(detail.ChecksFailed, "release_manifest_schema_failed")
	}
	if latOK {
		detail.ChecksPassed = append(detail.ChecksPassed, "latency_within_budget")
	} else {
		detail.ChecksFailed = append(detail.ChecksFailed, "latency_exceeded")
	}

	for _, pair := range []struct{ val, src string }{
		{hdrs.Get("X-Repo-Commit"), "x_repo_commit"},
		{hdrs.Get("ETag"), "etag_sha"},
	} {
		if id := cleanHexIdentity(pair.val); id != "" {
			detail.DeploymentIdentity = id
			detail.IdentitySource = pair.src
			break
		}
	}
	if detail.DeploymentIdentity == "" && len(body) > 0 && httpOK {
		detail.DeploymentIdentity = sha256HexBytes(body)
		detail.IdentitySource = "manifest_prefix_sha256"
	}

	if detail.DeploymentIdentity == "" {
		detail.State = "unknown"
		detail.UnknownReason = "deployment_identity_unavailable"
		return detail
	}
	if schemaOK && latOK {
		detail.State = "operational"
	} else {
		detail.State = "degraded"
	}
	return detail
}

func (s *CachedOwnedServiceStatusSource) probeHealthSelf(ctx context.Context, now time.Time) OwnedServiceProbeDetail {
	detail := OwnedServiceProbeDetail{
		ServiceID:     "datapan-health",
		PublicSurface: s.cfg.HealthPublicURL,
		ChecksPassed:  []string{},
		ChecksFailed:  []string{},
	}
	if id := cleanHexIdentity(s.cfg.HealthBuildRevision); id != "" {
		detail.DeploymentIdentity = id
		detail.IdentitySource = "build_revision"
		detail.ChecksPassed = append(detail.ChecksPassed, "build_revision_present")
	} else {
		detail.ChecksFailed = append(detail.ChecksFailed, "build_revision_missing")
		detail.State = "unknown"
		detail.UnknownReason = "deployment_identity_unavailable"
		return detail
	}

	if s.cfg.HealthReadiness == nil {
		detail.State = "operational"
		detail.ChecksPassed = append(detail.ChecksPassed, "self_handler_serving")
		return detail
	}
	t0 := time.Now()
	sr, err := s.cfg.HealthReadiness.Snapshot(ctx)
	detail.LatencyMS = time.Since(t0).Milliseconds()
	if err == nil && sr.Ready {
		detail.State = "operational"
		detail.ChecksPassed = append(detail.ChecksPassed, "scheduler_ready")
	} else {
		detail.State = "degraded"
		detail.ChecksFailed = append(detail.ChecksFailed, "scheduler_not_ready")
	}
	_ = now
	return detail
}
