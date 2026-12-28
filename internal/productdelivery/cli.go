package productdelivery

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"time"
)

const (
	maxCLIOutputBytes = 64 << 10
	maxApprovedBytes  = 1 << 20
)

var (
	actualVersionPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9.+-]{0,63}$`)
	releaseSemverPattern = regexp.MustCompile(`^v?([0-9]+)\.([0-9]+)\.([0-9]+)$`)
)

type cliReleaseDocument struct {
	SchemaVersion string `json:"schema_version"`
	Version       string `json:"version"`
}

type cliVersionDocument struct {
	Version string `json:"version"`
}

type limitedBuffer struct {
	buffer    bytes.Buffer
	remaining int
	exceeded  bool
}

func (writer *limitedBuffer) Write(data []byte) (int, error) {
	if writer.exceeded {
		return len(data), nil
	}
	if len(data) > writer.remaining {
		writer.buffer.Write(data[:writer.remaining])
		writer.remaining = 0
		writer.exceeded = true
		return len(data), nil
	}
	writer.buffer.Write(data)
	writer.remaining -= len(data)
	return len(data), nil
}

func (writer *limitedBuffer) Bytes() []byte {
	return writer.buffer.Bytes()
}

func CheckCLI(ctx context.Context, config CLIConfig, now time.Time) Result {
	_ = now
	definition := checkDefinition{source: SourceCLI, target: TargetCLI}
	approvedVersion := config.ApprovedVersion
	if config.ApprovedVersionURL != "" {
		response := fetchRaw(ctx, config.ApprovedVersionURL, 10*time.Second, maxApprovedBytes)
		if response.err || response.status != 200 {
			return observationFailure(definition, "cli_approved_release_lookup_failed")
		}
		var document cliReleaseDocument
		decoder := json.NewDecoder(bytes.NewReader(response.body))
		decoder.DisallowUnknownFields()
		if decoder.Decode(&document) != nil || decoder.Decode(new(any)) != io.EOF || document.SchemaVersion != CLIReleaseSchemaVersion || !approvedReleasePattern.MatchString(document.Version) {
			return observationFailure(definition, "cli_approved_release_invalid")
		}
		approvedVersion = document.Version
	}
	if !approvedReleasePattern.MatchString(approvedVersion) {
		return observationFailure(definition, "cli_approved_release_invalid")
	}

	observedVersion, reason := executeIsolatedCLIVersion(ctx, config.BinaryPath, time.Duration(config.ExecutionTimeoutSeconds)*time.Second)
	if reason != "" {
		return observationFailure(definition, reason)
	}
	if observedVersion == approvedVersion {
		return Result{
			Source:         definition.source,
			Target:         definition.target,
			State:          StateOK,
			Reason:         "cli_release_matches_approved",
			Detail:         "isolated CLI execution matched approved release " + approvedVersion,
			MatchConfirmed: true,
		}
	}
	mismatchReason := "cli_version_mismatch"
	if observedBeforeApproved(observedVersion, approvedVersion) {
		mismatchReason = "cli_old_release_fallback"
	}
	detail := "mismatch: " + mismatchReason
	if actualVersionPattern.MatchString(observedVersion) && approvedReleasePattern.MatchString(approvedVersion) {
		detail += " observed " + observedVersion + " approved " + approvedVersion
	}
	return Result{
		Source:   definition.source,
		Target:   definition.target,
		State:    StateMismatch,
		Reason:   mismatchReason,
		Severity: SeverityWARN,
		Detail:   detail,
	}
}

func executeIsolatedCLIVersion(ctx context.Context, binaryPath string, timeout time.Duration) (string, string) {
	if strings.TrimSpace(binaryPath) == "" || !filepath.IsAbs(binaryPath) || timeout <= 0 {
		return "", "cli_execution_failed"
	}
	info, err := os.Stat(binaryPath)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0111 == 0 {
		return "", "cli_execution_failed"
	}
	sandbox, err := os.MkdirTemp("", "datapan-cli-product-probe-")
	if err != nil {
		return "", "cli_execution_failed"
	}
	defer os.RemoveAll(sandbox)

	runCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	command := exec.CommandContext(runCtx, binaryPath, "version", "--json")
	command.Dir = sandbox
	command.Env = []string{
		"HOME=" + sandbox,
		"TMPDIR=" + sandbox,
		"PATH=" + filepath.Dir(binaryPath),
		"LANG=C",
		"TZ=UTC",
	}
	command.Stdin = nil
	stdout := &limitedBuffer{remaining: maxCLIOutputBytes}
	stderr := &limitedBuffer{remaining: 4096}
	command.Stdout = stdout
	command.Stderr = stderr
	command.WaitDelay = 100 * time.Millisecond
	err = command.Run()
	if errors.Is(runCtx.Err(), context.DeadlineExceeded) || errors.Is(err, context.DeadlineExceeded) {
		return "", "cli_execution_timeout"
	}
	if err != nil {
		return "", "cli_execution_failed"
	}
	if stdout.exceeded || len(stdout.Bytes()) == 0 {
		return "", "cli_output_invalid"
	}
	var document cliVersionDocument
	decoder := json.NewDecoder(bytes.NewReader(stdout.Bytes()))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&document) != nil || decoder.Decode(new(any)) != io.EOF || !actualVersionPattern.MatchString(document.Version) {
		return "", "cli_output_invalid"
	}
	return document.Version, ""
}

func observedBeforeApproved(observed, approved string) bool {
	observedParts, observedOK := parseReleaseSemver(observed)
	approvedParts, approvedOK := parseReleaseSemver(approved)
	if !observedOK || !approvedOK {
		return false
	}
	for index := 0; index < 3; index++ {
		if observedParts[index] != approvedParts[index] {
			return observedParts[index] < approvedParts[index]
		}
	}
	return false
}

func parseReleaseSemver(value string) ([3]int, bool) {
	match := releaseSemverPattern.FindStringSubmatch(value)
	if match == nil {
		return [3]int{}, false
	}
	var parts [3]int
	for index := 0; index < 3; index++ {
		parsed, err := strconv.Atoi(match[index+1])
		if err != nil || parsed < 0 || parsed > 1_000_000 {
			return [3]int{}, false
		}
		parts[index] = parsed
	}
	return parts, true
}
