package main

import (
	"bufio"
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"io"
	"sort"
	"time"
	"unicode/utf8"

	"github.com/StatPan/datapan-health/internal/health"
)

const maxReceiptBytes = 64 << 10

type windowReport struct {
	SchemaVersion          string    `json:"schema_version"`
	StartInclusive         time.Time `json:"start_inclusive"`
	EndExclusive           time.Time `json:"end_exclusive"`
	RegistryRevision       string    `json:"registry_dataset_revision"`
	CatalogSHA256          string    `json:"catalog_sha256"`
	Coverage               string    `json:"coverage"`
	ObservedAttempts       int       `json:"observed_attempts"`
	CLIReportedAttempts    int       `json:"cli_reported_attempts"`
	SuccessfulObservations int       `json:"successful_observations"`
	FailedObservations     int       `json:"failed_observations"`
	UnknownObservations    int       `json:"unknown_observations"`
	UnconfirmedAttempts    int       `json:"unconfirmed_attempts"`
	SkippedReceipts        int       `json:"skipped_receipts"`
	MissingCLIReceipts     int       `json:"missing_cli_receipts"`
	MismatchedReceipts     int       `json:"mismatched_receipts"`
	OtherExecutionReceipts int       `json:"other_execution_receipts"`
	MalformedRows          int       `json:"malformed_rows"`
	BeforeWindowRows       int       `json:"before_window_rows"`
	AtOrAfterAsOfRows      int       `json:"at_or_after_as_of_rows"`
	DuplicateRows          int       `json:"duplicate_rows"`
	ConflictingIDs         int       `json:"conflicting_ids"`
}

type disposition uint8

const (
	outsideWindow disposition = iota
	mismatched
	otherExecution
	missingCLI
	skipped
	unconfirmed
	successful
	failed
	unknownObservation
)

type seenReceipt struct {
	digest     [sha256.Size]byte
	kind       disposition
	replays    int
	conflicted bool
}

func readWindow(src io.Reader, cfg health.CanaryConfig, cliRelease string, end time.Time) (windowReport, error) {
	report := windowReport{
		SchemaVersion:    "datapan.health-canary-window.v1",
		StartInclusive:   end.Add(-24 * time.Hour),
		EndExclusive:     end,
		RegistryRevision: cfg.ConsumptionProvenance.RegistryDatasetRevision,
		CatalogSHA256:    cfg.CatalogSHA256,
		Coverage:         "unknown",
	}
	seen := make(map[string]seenReceipt)
	lines := bufio.NewReaderSize(src, maxReceiptBytes+2) // Room for CRLF.
	for {
		raw, err := lines.ReadSlice('\n')
		oversize := err == bufio.ErrBufferFull
		if oversize {
			// Discard this line without retaining arbitrary input; resume at the next line.
			for err == bufio.ErrBufferFull {
				_, err = lines.ReadSlice('\n')
			}
		}
		if err != nil && err != io.EOF {
			return windowReport{}, err
		}
		if oversize || len(raw) != 0 {
			report.consume(raw, oversize, cfg, cliRelease, seen)
		}
		if err == io.EOF {
			break
		}
	}
	for _, row := range seen {
		if row.kind == outsideWindow {
			continue
		}
		if row.conflicted {
			report.ConflictingIDs++
			continue
		}
		report.DuplicateRows += row.replays
		switch row.kind {
		case mismatched:
			report.MismatchedReceipts++
		case otherExecution:
			report.OtherExecutionReceipts++
		case missingCLI:
			report.MissingCLIReceipts++
		case skipped:
			report.SkippedReceipts++
		case unconfirmed:
			report.UnconfirmedAttempts++
		case successful:
			report.SuccessfulObservations++
		case failed:
			report.FailedObservations++
		case unknownObservation:
			report.UnknownObservations++
		}
	}
	report.ObservedAttempts = report.SuccessfulObservations + report.FailedObservations + report.UnknownObservations
	report.CLIReportedAttempts = report.ObservedAttempts + report.UnconfirmedAttempts
	if report.ObservedAttempts+report.UnconfirmedAttempts+report.SkippedReceipts+report.MissingCLIReceipts > 0 {
		report.Coverage = "partial"
	}
	return report, nil
}

func (r *windowReport) consume(raw []byte, oversize bool, cfg health.CanaryConfig, cliRelease string, seen map[string]seenReceipt) {
	raw = bytes.TrimSuffix(bytes.TrimSuffix(raw, []byte("\n")), []byte("\r"))
	if oversize || len(raw) > maxReceiptBytes || !utf8.Valid(raw) || !uniqueMembers(raw) {
		r.MalformedRows++
		return
	}
	receipt, err := health.DecodeReceipt(bytes.NewReader(raw))
	if err != nil {
		r.MalformedRows++
		return
	}
	receipt.ObservedAt = receipt.ObservedAt.UTC()
	sort.Strings(receipt.Execution.SafeParameterNames)
	// Hash the decoded record so JSON layout, timestamp offsets, and safe
	// parameter ordering do not create false conflicts on replay.
	canonical, err := json.Marshal(receipt)
	if err != nil {
		r.MalformedRows++
		return
	}
	digest := sha256.Sum256(canonical)
	kind := outsideWindow
	switch {
	case receipt.ObservedAt.Before(r.StartInclusive):
		r.BeforeWindowRows++
	case !receipt.ObservedAt.Before(r.EndExclusive):
		r.AtOrAfterAsOfRows++
	default:
		kind = classifyReceipt(cfg, cliRelease, receipt)
	}
	previous, ok := seen[receipt.ProbeID]
	if !ok {
		seen[receipt.ProbeID] = seenReceipt{digest: digest, kind: kind}
		return
	}
	if !previous.conflicted && previous.digest == digest {
		previous.replays++
		seen[receipt.ProbeID] = previous
		return
	}
	if previous.kind == outsideWindow {
		previous.kind = kind // A conflict is reported if any variant overlaps the window.
	}
	previous.conflicted = true
	seen[receipt.ProbeID] = previous
}

func classifyReceipt(cfg health.CanaryConfig, cliRelease string, receipt health.Receipt) disposition {
	// Reuse the live boundary's immutable identity/policy checks. The receipt's
	// clock is used only to neutralize live freshness here; the report window
	// is checked separately, and this is not evidence of scheduled admission.
	if _, err := cfg.AdmitReceipt(receipt, receipt.ObservedAt, time.Time{}); err != nil {
		return mismatched
	}
	if receipt.Execution.CLIVersion == "scheduler-receiptless-fallback" {
		return missingCLI
	}
	if receipt.Execution.CLIVersion != cliRelease {
		return otherExecution
	}
	outcome, category := receipt.Assessment.Outcome, receipt.Assessment.Category
	if !receipt.Execution.Attempted {
		if outcome == "skipped" && receipt.Execution.RequestBudget == 0 && receipt.Observation.HTTPStatus == 0 {
			return skipped
		}
		return otherExecution
	}
	if receipt.Execution.RequestBudget != 1 || outcome == "skipped" || (outcome == "healthy") != (category == "healthy") {
		return otherExecution
	}
	// The pinned CLI sets Attempted for non-skipped results, which include
	// errors before sending a request. HTTP status confirms a response at the
	// CLI boundary; its value does not determine the provider outcome here.
	if receipt.Observation.HTTPStatus == 0 {
		return unconfirmed
	}
	switch outcome {
	case "healthy":
		return successful
	case "unhealthy":
		return failed
	default:
		return unknownObservation
	}
}

// encoding/json and the wire schema alone cannot reject duplicate members.
func uniqueMembers(raw []byte) bool {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.UseNumber()
	if !uniqueValue(d, 0) {
		return false
	}
	_, err := d.Token()
	return err == io.EOF
}

func uniqueValue(d *json.Decoder, depth int) bool {
	if depth > 16 { // The v1 receipt is shallow.
		return false
	}
	token, err := d.Token()
	if err != nil {
		return false
	}
	switch token {
	case json.Delim('{'):
		seen := make(map[string]bool)
		for d.More() {
			key, err := d.Token()
			name, ok := key.(string)
			if err != nil || !ok || seen[name] || !uniqueValue(d, depth+1) {
				return false
			}
			seen[name] = true
		}
		closing, err := d.Token()
		return err == nil && closing == json.Delim('}')
	case json.Delim('['):
		for d.More() {
			if !uniqueValue(d, depth+1) {
				return false
			}
		}
		closing, err := d.Token()
		return err == nil && closing == json.Delim(']')
	default:
		return true
	}
}
