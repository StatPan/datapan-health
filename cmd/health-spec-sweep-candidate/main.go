package main

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/StatPan/datapan-health/internal/health"
	"github.com/StatPan/datapan-health/schemas"
)

func digestFile(path string) (string, error) {
	file, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer file.Close()
	hash := sha256.New()
	if _, err := io.Copy(hash, file); err != nil {
		return "", err
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

func decodeEntries(path string, expected int) ([]health.DatasetSweepResult, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	reader := bufio.NewReader(file)
	entries := make([]health.DatasetSweepResult, 0, expected)
	seen := make(map[string]bool, expected)
	for index := 1; ; index++ {
		line, readErr := reader.ReadBytes('\n')
		if len(line) == 0 && readErr == io.EOF {
			break
		}
		if readErr != nil && readErr != io.EOF {
			return nil, fmt.Errorf("entry %d read: %w", index, readErr)
		}
		line = bytes.TrimSpace(line)
		if len(line) == 0 {
			return nil, fmt.Errorf("entry %d is blank", index)
		}
		var entry health.DatasetSweepResult
		if err := json.Unmarshal(line, &entry); err != nil {
			return nil, fmt.Errorf("entry %d malformed: %w", index, err)
		}
		if entry.DatasetID == "" {
			return nil, fmt.Errorf("entry %d missing dataset_id", index)
		}
		if seen[entry.DatasetID] {
			return nil, fmt.Errorf("entry %d has duplicate dataset_id", index)
		}
		seen[entry.DatasetID] = true
		entries = append(entries, entry)
		if readErr == io.EOF {
			break
		}
	}
	if len(entries) != expected {
		return nil, fmt.Errorf("entries count %d != total_datasets %d", len(entries), expected)
	}
	return entries, nil
}

func packageCandidate(workDir, candidateDir, inventoryPath, registryRawPath, pin, sourcePath string) error {
	if pin == "" {
		return fmt.Errorf("expected registry commit pin must be non-empty")
	}
	if _, err := os.Lstat(candidateDir); filepath.Dir(candidateDir) != workDir || err == nil || !os.IsNotExist(err) {
		return fmt.Errorf("candidate directory must be a fresh child of the private work directory")
	}
	summaryBytes, err := os.ReadFile(filepath.Join(workDir, "summary.json"))
	if err != nil {
		return fmt.Errorf("canonical summary: %w", err)
	}
	gateBytes, err := os.ReadFile(filepath.Join(workDir, "gate.json"))
	if err != nil {
		return fmt.Errorf("canonical gate: %w", err)
	}
	if err := schemas.ValidateHealthSpecSweepV1(summaryBytes); err != nil {
		return fmt.Errorf("summary schema: %w", err)
	}
	var doc health.SpecSweepDocument
	if err := json.Unmarshal(summaryBytes, &doc); err != nil {
		return fmt.Errorf("summary decode: %w", err)
	}
	if err := health.ValidateSpecSweepDeliveryEvidence(doc, time.Now().UTC()); err != nil {
		return fmt.Errorf("delivery evidence: %w", err)
	}
	// The sweep CLI emits this same Go struct. Ignore formatting only: decoding
	// into numeric fields would treat an omitted limit as an explicit zero.
	expectedGate := health.EvaluateSpecSweepGate(doc, health.DefaultSpecSweepGatePolicy())
	expectedJSON, err := json.Marshal(expectedGate)
	if err != nil {
		return fmt.Errorf("default gate encoding: %w", err)
	}
	var compact bytes.Buffer
	if err := json.Compact(&compact, gateBytes); err != nil {
		return fmt.Errorf("canonical gate decode: %w", err)
	}
	if !expectedGate.Passed || !bytes.Equal(compact.Bytes(), expectedJSON) {
		return fmt.Errorf("canonical gate does not match default evaluation")
	}
	inventoryBytes, err := os.ReadFile(inventoryPath)
	if err != nil {
		return fmt.Errorf("inventory digest: %w", err)
	}
	inventorySum := sha256.Sum256(inventoryBytes)
	inventorySHA := hex.EncodeToString(inventorySum[:])
	registrySHA, err := digestFile(registryRawPath)
	if err != nil {
		return fmt.Errorf("registry digest: %w", err)
	}
	if doc.Provenance.InventoryCommitSHA != pin ||
		doc.Provenance.InventoryFilePath != sourcePath ||
		doc.Provenance.InventoryFileSHA256 != inventorySHA ||
		doc.SourceRegistrySHA256 != registrySHA {
		return fmt.Errorf("provenance pin/digest mismatch")
	}
	var inventory health.SpecSweepInventory
	if err := json.Unmarshal(inventoryBytes, &inventory); err != nil {
		return fmt.Errorf("inventory decode: %w", err)
	}
	entriesPath := filepath.Join(workDir, "entries.ndjson")
	entries, err := decodeEntries(entriesPath, doc.TotalDatasets)
	if err != nil {
		return fmt.Errorf("private entries: %w", err)
	}
	if err := health.ValidateSpecSweepInventoryEntries(doc, inventory, entries); err != nil {
		return fmt.Errorf("inventory coverage: %w", err)
	}
	derived, err := health.BuildSpecSweepDashboardAggregate(doc, entries)
	if err != nil {
		return fmt.Errorf("aggregate cross-check: %w", err)
	}
	if doc.DashboardAggregate == nil || *doc.DashboardAggregate != derived {
		return fmt.Errorf("dashboard aggregate does not match entries")
	}
	entriesDigest, err := digestFile(entriesPath)
	if err != nil {
		return fmt.Errorf("private entries digest: %w", err)
	}
	if entriesDigest != doc.EntriesSHA256 {
		return fmt.Errorf("private entries digest mismatch with summary entries_sha256")
	}
	summarySum := sha256.Sum256(summaryBytes)
	gateSum := sha256.Sum256(gateBytes)
	manifestBytes, err := json.MarshalIndent(map[string]any{
		"schema_version":          "datapan.health-spec-sweep-dashboard-candidate.v1",
		"delivery_state":          "not_delivered",
		"runtime_claim":           false,
		"generated_at":            doc.GeneratedAt,
		"gate_passed":             true,
		"has_dashboard_aggregate": doc.DashboardAggregate != nil,
		"summary_sha256":          hex.EncodeToString(summarySum[:]),
		"gate_sha256":             hex.EncodeToString(gateSum[:]),
		"inventory_file_sha256":   inventorySHA,
		"source_registry_sha256":  registrySHA,
		"inventory_commit_sha":    doc.Provenance.InventoryCommitSHA,
		"inventory_file_path":     doc.Provenance.InventoryFilePath,
		"entry_count":             len(entries),
	}, "", "  ")
	if err != nil {
		return err
	}
	manifestBytes = append(manifestBytes, '\n')
	if err := os.Mkdir(candidateDir, 0o700); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(candidateDir, "summary.json"), summaryBytes, 0o600); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(candidateDir, "candidate.json"), manifestBytes, 0o600); err != nil {
		return err
	}
	return nil
}

func main() {
	workDir := flag.String("work-dir", "", "fresh private sweep work directory")
	candidateDir := flag.String("candidate-dir", "", "fresh candidate output directory")
	inventory := flag.String("inventory", "", "inventory snapshot path")
	registryRaw := flag.String("registry-raw", "", "raw registry snapshot path")
	pin := flag.String("expected-registry-commit", "", "pinned Registry commit")
	sourcePath := flag.String("expected-inventory-source-path", "", "pinned inventory source path")
	flag.Parse()
	if err := packageCandidate(*workDir, *candidateDir, *inventory, *registryRaw, *pin, *sourcePath); err != nil {
		fmt.Fprintln(os.Stderr, "candidate rejected:", err)
		os.Exit(1)
	}
	fmt.Println("dashboard candidate packaged")
}
