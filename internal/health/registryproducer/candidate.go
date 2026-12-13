// Package registryproducer verifies the one reviewed Registry candidate and
// prepares Health-owned evidence for independent Registry admission.
package registryproducer

import (
	"bytes"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"regexp"
	"strings"

	"github.com/StatPan/datapan-health/internal/health"
)

const (
	CandidateRevision = "dce8f2c73008fea5500e9604a2a6b39db13aa659"
	manifestPath      = "manifest.json"
	manifestSHA       = "2ab77a4da187d99d913bbe27b82766a032f58da2c0671df218f0a8ba13f370bd"
	manifestBinding   = "32e9eac83dbc8c4c6c5404be5aa4934068294f9c886e84ba813624052b4c3b8a"
	sourcePath        = "data/data-go-kr.registry.json"
	sourceSHA         = "6eb07efbbfa345b0a21ede2ac0a75f3795f8ea3c12781fffc25604d389e719f9"
	sourceSize        = 141248300
	admissionPath     = "policy/release-receipt-admission.json"
	admissionSHA      = "58ae8690e5c3a4f6a444dc98d822663eeffab300c1c9f6975c91b8d5451f935a"
	selectionPath     = "policy/health-runtime-observation-selection.json"
	selectionSHA      = "a072096f8cd68e354e18bf410a3042f50b8f3282446e2fabf5cbcb3efe93957a"
	planPath          = "reports/health-runtime-observation-plan.v1.json"
	planSHA           = "5d93c770e6bd4316c85104ce290eab6df0c30a38ef57632e1d6853e39d0cc439"
	maxStaticBytes    = 1024 * 1024
)

//go:embed health-runtime-observation-plan.v1.json
var reviewedPlan []byte

var digestPattern = regexp.MustCompile(`^[a-f0-9]{64}$`)

type Candidate struct {
	root     string
	registry health.ObservationRunRegistry
	plans    [8]health.ObservationShardPlan
}

// VerifyCandidate verifies the exact manifest, selection policy, admission
// policy and plan, and streams the complete source payload. An LFS pointer is
// not the source and is rejected. No candidate input can alter the target set.
func VerifyCandidate(dir string) (Candidate, error) {
	root, err := os.OpenRoot(dir)
	if err != nil {
		return Candidate{}, errors.New("candidate root is unavailable")
	}
	defer root.Close()
	manifest, err := verifiedStatic(root, manifestPath, manifestSHA)
	if err != nil {
		return Candidate{}, err
	}
	plan, err := verifiedStatic(root, planPath, planSHA)
	if err != nil {
		return Candidate{}, err
	}
	if !bytes.Equal(plan, reviewedPlan) {
		return Candidate{}, errors.New("candidate plan differs from embedded review")
	}
	plans, err := verifyPlan(plan)
	if err != nil {
		return Candidate{}, err
	}
	if err := verifyManifest(manifest, len(plan)); err != nil {
		return Candidate{}, err
	}
	if _, err := verifiedStatic(root, selectionPath, selectionSHA); err != nil {
		return Candidate{}, err
	}
	if _, err := verifiedStatic(root, admissionPath, admissionSHA); err != nil {
		return Candidate{}, err
	}
	if err := verifySource(root); err != nil {
		return Candidate{}, err
	}
	return Candidate{
		root:     dir,
		registry: health.ObservationRunRegistry{SourceRevision: CandidateRevision, SourceSHA256: sourceSHA, ManifestSHA256: manifestSHA, PolicySHA256: admissionSHA},
		plans:    plans,
	}, nil
}

func verifiedStatic(root *os.Root, path, want string) ([]byte, error) {
	file, err := openRegular(root, path, maxStaticBytes)
	if err == nil {
		defer file.Close()
		data, err := io.ReadAll(io.LimitReader(file, maxStaticBytes+1))
		if err == nil && len(data) <= maxStaticBytes && digest(data) == want {
			return data, nil
		}
	}
	return nil, fmt.Errorf("candidate %s is missing or does not match its pin", path)
}

func openRegular(root *os.Root, path string, maxSize int64) (*os.File, error) {
	info, err := root.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() > maxSize {
		return nil, errors.New("candidate input is not a bounded regular file")
	}
	return root.Open(path)
}

func verifySource(root *os.Root) error {
	file, err := openRegular(root, sourcePath, sourceSize)
	if err == nil {
		defer file.Close()
		info, err := file.Stat()
		if err == nil && info.Size() == sourceSize {
			h := sha256.New()
			n, err := io.Copy(h, io.LimitReader(file, sourceSize+1))
			if err == nil && n == sourceSize && hex.EncodeToString(h.Sum(nil)) == sourceSHA {
				return nil
			}
		}
	}
	return errors.New("candidate source payload is missing or does not match its pin (LFS pointers are not accepted)")
}

func verifyManifest(data []byte, planBytes int) error {
	invalid := errors.New("candidate manifest does not bind the reviewed plan and source")
	var projection map[string]any
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if decoder.Decode(&projection) != nil || projection["source_registry"] != sourcePath {
		return invalid
	}
	artifacts, ok := projection["artifacts"].([]any)
	if !ok || projection["artifact_count"] != json.Number(fmt.Sprint(len(artifacts))) {
		return invalid
	}
	kept := make([]any, 0, len(artifacts))
	var plans, sources int
	for _, raw := range artifacts {
		entry, ok := raw.(map[string]any)
		if !ok {
			return invalid
		}
		switch entry["path"] {
		case "reports/release-version-decision.json":
			continue // The Registry generator excludes its downstream version decision.
		case planPath:
			plans++
			if entry["sha256"] != planSHA || entry["bytes"] != json.Number(fmt.Sprint(planBytes)) || entry["kind"] != "verification_plan" || entry["schema"] != "https://schemas.datapan.dev/datapan.health-runtime-observation-plan.v1.schema.json" {
				return invalid
			}
			delete(entry, "sha256")
			delete(entry, "bytes")
		case sourcePath:
			sources++
			if entry["sha256"] != sourceSHA || entry["bytes"] != json.Number(fmt.Sprint(sourceSize)) || entry["kind"] != "registry" {
				return invalid
			}
		}
		kept = append(kept, entry)
	}
	projection["artifacts"], projection["artifact_count"] = kept, len(kept)
	if plans != 1 || sources != 1 || canonicalDigest(projection) != manifestBinding {
		return invalid
	}
	return nil
}

func verifyPlan(data []byte) ([8]health.ObservationShardPlan, error) {
	var plans [8]health.ObservationShardPlan
	invalid := errors.New("candidate plan does not match the reviewed eight-shard bounds")
	var doc struct {
		SchemaVersion string            `json:"schema_version"`
		Authority     string            `json:"authority"`
		Source        map[string]string `json:"source_registry"`
		Binding       struct {
			Path     string   `json:"path"`
			SHA      string   `json:"sha256"`
			Excluded []string `json:"excluded_fields"`
		} `json:"manifest_binding"`
		Selection map[string]string `json:"selection_policy"`
		Summary   map[string]int    `json:"summary"`
		Shards    []struct {
			Index   int              `json:"index"`
			Count   int              `json:"operation_count"`
			Digest  string           `json:"membership_digest"`
			Members []map[string]any `json:"members"`
		} `json:"shards"`
	}
	if digest(data) != planSHA || json.Unmarshal(data, &doc) != nil || doc.SchemaVersion != "datapan.health-runtime-observation-plan.v1" || doc.Authority != "datapan-registry" || doc.Source["path"] != sourcePath || doc.Source["sha256"] != sourceSHA || doc.Binding.Path != manifestPath || doc.Binding.SHA != manifestBinding || strings.Join(doc.Binding.Excluded, ",") != "bytes,sha256" || doc.Selection["path"] != selectionPath || doc.Selection["sha256"] != selectionSHA || doc.Selection["selection_id"] != "data-go-kr-gateway-eight-shard-v1" || doc.Summary["shards"] != len(plans) || doc.Summary["members"] != len(plans) || len(doc.Shards) != len(plans) {
		return plans, invalid
	}
	seen := make(map[string]bool, len(plans))
	for index, shard := range doc.Shards {
		if shard.Index != index || shard.Count != 1 || len(shard.Members) != 1 || !digestPattern.MatchString(shard.Digest) || canonicalDigest(shard.Members) != shard.Digest {
			return plans, invalid
		}
		member := shard.Members[0]
		id, _ := member["operation_id"].(string)
		execution, _ := member["execution"].(map[string]any)
		if id == "" || seen[id] || execution["request_budget"] != float64(1) || execution["timeout_ceiling_ms"] != float64(10000) {
			return plans, invalid
		}
		seen[id] = true
		plans[index] = health.ObservationShardPlan{Index: index, ShardDigest: shard.Digest, OperationCount: shard.Count}
	}
	return plans, nil
}

func canonicalDigest(value any) string {
	var output bytes.Buffer
	encoder := json.NewEncoder(&output)
	encoder.SetEscapeHTML(false)
	if encoder.Encode(value) != nil {
		return ""
	}
	return digest(bytes.TrimSuffix(output.Bytes(), []byte{'\n'}))
}

func digest(data []byte) string {
	h := sha256.Sum256(data)
	return hex.EncodeToString(h[:])
}
