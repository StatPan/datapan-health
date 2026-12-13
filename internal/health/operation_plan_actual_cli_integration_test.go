package health

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

const (
	actualCLIExpectedSourceRevision          = "d4226321c1a4c6c7aa091753dc6f03f4ab04cddd"
	actualCLIExpectedVersion                 = "v0.1.41"
	actualCLIExpectedGoBuildVersion          = "go version go1.27.1 linux/amd64"
	actualCLIExpectedBinarySHA256            = "0e35dde1329fd9efae08fa258ca0d4561b61034e9cef2fff3ebda038aee509d3"
	actualCLIProviderSubnet                  = "45.77.0.0/24"
	actualCLIProviderIP                      = "45.77.0.2"
	actualCLIGatusIP                         = "45.77.0.3"
	actualCLIGatusImage                      = pinnedOperationPlanTestGatusImage
	actualCLIGovRESTObservationOK            = "00004a9f03e1bb109137e444e9b58ffe105d5d5c49254abf5e3094b2e3574749"
	actualCLIGovRESTObservation503           = "0004cea4696c10954bc7db92690058078e6dd3a7ffddd92c61e7f4061e83ef0a"
	actualCLIGovSOAPObservationOK            = "03d8a11773389ac22d176554aa878adb643d905f667c5115ed447d28476c78be"
	actualCLIGovSOAPObservation503           = "28256cae93511a322963841fb8e03ac4c0273a45f85fd0371ac0f9f7b7bfb8b2"
	actualCLIGovRESTTypedSuccess             = "001145a8aa9aa99135ef4d039f85b932cc0fc25641ed9ba2b5f0748728de61c4"
	actualCLIGovRESTTypedFailure             = "0014af9e0f58c9dd10c0167164e037ddf5f75658431d5ad3ffe531b6bf45d97a"
	actualCLIGovSOAPTypedSuccess             = "07776a0ef594eae07eeb13ac59eb5f659f9227dd513cc7505ce60dab21695e7e"
	actualCLIGovSOAPTypedFailure             = "30a31059d5847698f696854e772aa1b22569c45c200d4e460c8e5f0c6358578c"
	actualCLIFullControllerTimeout           = 90 * time.Minute
	actualCLIDiagnosticTaskLimit             = 1024
	actualCLIDiagnosticTimeout               = 15 * time.Minute
	actualCLIHistoricalFailureManifestSHA256 = "8ccf9dbfe0bd105097eb1fa20bedd0efb56cad0b580ef58e2ed68cab06ae0a67"
	actualCLIHistoricalFailureIndexSHA256    = "e0005a4443ab32186c3614c326db584666bbca6f0cab930c7d53c752d947d5c0"
	actualCLIHistoricalFailureSourceRevision = "acf060e71e2329b6a04ad4ab0abf669fbbfe9dac"
	actualCLIHistoricalFailureBinarySHA256   = "d99d660ea3b9c9b59bfc275d7855376845f0c65a144ee59481f8e2b75405a3ab"
	actualCLIRecentCaptureLimit              = 32
	actualCLIRetainedFailureLimit            = 8
	actualCLIRecentCaptureByteLimit          = actualCLIRecentCaptureLimit * (2*maxOperationPlanProbeReceiptBytes + maxOperationPlanProbeStderrBytes)
	actualCLIRetainedFailureByteLimit        = actualCLIRetainedFailureLimit * (2*maxOperationPlanProbeReceiptBytes + maxOperationPlanProbeStderrBytes + (16 << 10))
)

type actualCLIReleaseManifest struct {
	SchemaVersion  string                            `json:"schema_version"`
	GeneratedAt    string                            `json:"generated_at"`
	DatapanVersion string                            `json:"datapan_version"`
	Provider       string                            `json:"provider"`
	SourceRegistry string                            `json:"source_registry"`
	OutputDir      string                            `json:"output_dir"`
	ArtifactCount  int                               `json:"artifact_count"`
	Artifacts      []RegistryReleaseManifestArtifact `json:"artifacts"`
}

type actualCLIDocumentRef struct {
	path  string
	sha   string
	bytes int64
}

type actualCLIProjectionMeasurements struct {
	BoundArtifactBytes    int64
	ManifestBytes         int64
	PhysicalBytes         int64
	ManifestArtifactCount int
}

type actualCLIInvocationTelemetry struct {
	mu                sync.Mutex
	calls             int
	contextTimeout    int
	exitErrors        int
	otherErrors       int
	totalElapsed      time.Duration
	maxElapsed        time.Duration
	stdoutBytes       int64
	stderrBytes       int64
	stderrClasses     map[string]int
	childErrorKinds   map[string]int
	exitCodes         map[int]int
	recentCaptures    []actualCLIChildCapture
	retentionRoot     string
	receiptRoot       string
	retainedFailures  int
	retentionFailures int
	retentionBytes    int64
}

type actualCLIInvocationTelemetrySnapshot struct {
	Calls              int
	ContextTimeout     int
	ExitErrors         int
	OtherErrors        int
	TotalElapsed       time.Duration
	MaxElapsed         time.Duration
	StdoutBytes        int64
	StderrBytes        int64
	StderrClasses      map[string]int
	ChildErrorKinds    map[string]int
	ExitCodes          map[int]int
	RecentCaptures     int
	RecentCaptureBytes int64
	RetainedFailures   int
	RetentionFailures  int
	RetentionBytes     int64
	RetentionByteLimit int64
}

type actualCLIChildCapture struct {
	attemptSHA256   string
	sourceSHA256    string
	operationSHA256 string
	stdout          []byte
	stderr          []byte
	receipt         []byte
	elapsed         time.Duration
	errorKind       string
	exitCode        int
	stderrClass     string
}

type actualCLIPrivateFailureMetadata struct {
	SchemaVersion        string `json:"schema_version"`
	AttemptTokenSHA256   string `json:"attempt_token_sha256"`
	SourceTokenSHA256    string `json:"source_token_sha256,omitempty"`
	OperationTokenSHA256 string `json:"operation_token_sha256"`
	AttemptGeneration    uint64 `json:"attempt_generation"`
	WorkerStage          string `json:"worker_stage"`
	WorkerCategory       string `json:"worker_category"`
	ProbeStage           string `json:"probe_stage"`
	ProbeCategory        string `json:"probe_category"`
	ChildErrorKind       string `json:"child_error_kind"`
	ChildExitCode        int    `json:"child_exit_code,omitempty"`
	StderrClass          string `json:"stderr_class"`
	ElapsedMilliseconds  int64  `json:"elapsed_milliseconds"`
	StdoutBytes          int    `json:"stdout_bytes"`
	StdoutSHA256         string `json:"stdout_sha256,omitempty"`
	StderrBytes          int    `json:"stderr_bytes"`
	StderrSHA256         string `json:"stderr_sha256,omitempty"`
	ReceiptPresent       bool   `json:"receipt_present"`
	ReceiptBytes         int    `json:"receipt_bytes"`
	ReceiptSHA256        string `json:"receipt_sha256,omitempty"`
}

func (telemetry *actualCLIInvocationTelemetry) reset() {
	if telemetry == nil {
		return
	}
	telemetry.mu.Lock()
	defer telemetry.mu.Unlock()
	telemetry.calls = 0
	telemetry.contextTimeout = 0
	telemetry.exitErrors = 0
	telemetry.otherErrors = 0
	telemetry.totalElapsed = 0
	telemetry.maxElapsed = 0
	telemetry.stdoutBytes = 0
	telemetry.stderrBytes = 0
	telemetry.stderrClasses = nil
	telemetry.childErrorKinds = nil
	telemetry.exitCodes = nil
	telemetry.recentCaptures = nil
	telemetry.retainedFailures = 0
	telemetry.retentionFailures = 0
	telemetry.retentionBytes = 0
}

func (telemetry *actualCLIInvocationTelemetry) snapshot() actualCLIInvocationTelemetrySnapshot {
	if telemetry == nil {
		return actualCLIInvocationTelemetrySnapshot{}
	}
	telemetry.mu.Lock()
	defer telemetry.mu.Unlock()
	classes := make(map[string]int, len(telemetry.stderrClasses))
	for class, count := range telemetry.stderrClasses {
		classes[class] = count
	}
	kinds := make(map[string]int, len(telemetry.childErrorKinds))
	for kind, count := range telemetry.childErrorKinds {
		kinds[kind] = count
	}
	exitCodes := make(map[int]int, len(telemetry.exitCodes))
	for code, count := range telemetry.exitCodes {
		exitCodes[code] = count
	}
	var recentCaptureBytes int64
	for _, capture := range telemetry.recentCaptures {
		recentCaptureBytes += int64(len(capture.stdout) + len(capture.stderr) + len(capture.receipt))
	}
	return actualCLIInvocationTelemetrySnapshot{
		Calls: telemetry.calls, ContextTimeout: telemetry.contextTimeout, ExitErrors: telemetry.exitErrors,
		OtherErrors: telemetry.otherErrors, TotalElapsed: telemetry.totalElapsed, MaxElapsed: telemetry.maxElapsed,
		StdoutBytes: telemetry.stdoutBytes, StderrBytes: telemetry.stderrBytes, StderrClasses: classes,
		ChildErrorKinds: kinds, ExitCodes: exitCodes, RecentCaptures: len(telemetry.recentCaptures), RecentCaptureBytes: recentCaptureBytes,
		RetainedFailures: telemetry.retainedFailures, RetentionFailures: telemetry.retentionFailures, RetentionBytes: telemetry.retentionBytes,
		RetentionByteLimit: actualCLIRetainedFailureByteLimit,
	}
}

func (telemetry *actualCLIInvocationTelemetry) captureForAttempt(attemptID string) (actualCLIChildCapture, bool) {
	if telemetry == nil || attemptID == "" {
		return actualCLIChildCapture{}, false
	}
	attemptSHA := digest([]byte(attemptID))
	telemetry.mu.Lock()
	defer telemetry.mu.Unlock()
	for index := len(telemetry.recentCaptures) - 1; index >= 0; index-- {
		capture := telemetry.recentCaptures[index]
		if capture.attemptSHA256 == attemptSHA {
			capture.stdout = append([]byte(nil), capture.stdout...)
			capture.stderr = append([]byte(nil), capture.stderr...)
			capture.receipt = append([]byte(nil), capture.receipt...)
			return capture, true
		}
	}
	return actualCLIChildCapture{}, false
}

func actualCLIReceiptCaptureMatchesExpectation(expected OperationPlanProbeExpectation, capture actualCLIChildCapture) bool {
	if expected.Protocol != "REST" || expected.AttemptID == "" || len(capture.stdout) == 0 || len(capture.receipt) == 0 || !bytes.Equal(capture.stdout, capture.receipt) {
		return false
	}
	var receipt operationPlanProbeReceipt
	if json.Unmarshal(capture.receipt, &receipt) != nil {
		return false
	}
	return receipt.AttemptID == expected.AttemptID &&
		receipt.Operation.SourceID == expected.SourceID &&
		receipt.Operation.OperationID == expected.OperationID &&
		receipt.Operation.Protocol == expected.Protocol &&
		receipt.Operation.Provider == expected.Provider &&
		receipt.Operation.AdapterID == expected.AdapterID
}

func actualCLIChildArgumentTokensMatch(capture actualCLIChildCapture, captureFound bool, sourceID, operationID string) bool {
	if !captureFound || sourceID == "" || operationID == "" {
		return false
	}
	return capture.sourceSHA256 == digest([]byte(sourceID)) &&
		capture.operationSHA256 == digest([]byte(operationID))
}

func (telemetry *actualCLIInvocationTelemetry) record(elapsed time.Duration, childErr, contextErr error, stdoutBytes, stderrBytes int64, stderrClass string, capture actualCLIChildCapture) {
	if telemetry == nil {
		return
	}
	telemetry.mu.Lock()
	defer telemetry.mu.Unlock()
	telemetry.calls++
	telemetry.totalElapsed += elapsed
	if elapsed > telemetry.maxElapsed {
		telemetry.maxElapsed = elapsed
	}
	telemetry.stdoutBytes += stdoutBytes
	telemetry.stderrBytes += stderrBytes
	if stderrClass != "" {
		if telemetry.stderrClasses == nil {
			telemetry.stderrClasses = make(map[string]int)
		}
		telemetry.stderrClasses[stderrClass]++
	}
	if telemetry.childErrorKinds == nil {
		telemetry.childErrorKinds = make(map[string]int)
	}
	kind := actualCLIChildErrorKind(childErr, contextErr)
	telemetry.childErrorKinds[kind]++
	if errors.Is(contextErr, context.DeadlineExceeded) {
		telemetry.contextTimeout++
	}
	if childErr != nil {
		var exit *exec.ExitError
		if errors.As(childErr, &exit) {
			telemetry.exitErrors++
			if telemetry.exitCodes == nil {
				telemetry.exitCodes = make(map[int]int)
			}
			telemetry.exitCodes[exit.ExitCode()]++
		} else {
			telemetry.otherErrors++
		}
	}
	if capture.attemptSHA256 != "" && actualCLIChildCaptureWithinLimits(capture) {
		telemetry.recentCaptures = append(telemetry.recentCaptures, capture)
		if len(telemetry.recentCaptures) > actualCLIRecentCaptureLimit {
			copy(telemetry.recentCaptures, telemetry.recentCaptures[len(telemetry.recentCaptures)-actualCLIRecentCaptureLimit:])
			telemetry.recentCaptures = telemetry.recentCaptures[:actualCLIRecentCaptureLimit]
		}
	}
}

func instrumentActualCLIChildInvoker(base operationPlanProbeChildInvoker, telemetry *actualCLIInvocationTelemetry) operationPlanProbeChildInvoker {
	return func(ctx context.Context, executable *os.File, args, env []string, stdout, stderr io.Writer) error {
		started := time.Now()
		err := base(ctx, executable, args, env, stdout, stderr)
		stdoutBytes, stderrBytes := int64(0), int64(0)
		stderrData := []byte(nil)
		if buffer, ok := stdout.(*boundedOperationOutput); ok {
			stdoutBytes = int64(len(buffer.data))
		}
		if buffer, ok := stderr.(*boundedOperationOutput); ok {
			stderrBytes = int64(len(buffer.data))
			stderrData = buffer.data
		}
		stdoutData := []byte(nil)
		if buffer, ok := stdout.(*boundedOperationOutput); ok {
			stdoutData = buffer.data
		}
		capture := actualCLIChildCapture{
			attemptSHA256:   actualCLIArgumentSHA256(args, "--health-attempt-id"),
			sourceSHA256:    actualCLIArgumentSHA256(args, "--health-source-id"),
			operationSHA256: actualCLIArgumentSHA256(args, "--health-operation-id"),
			stdout:          append([]byte(nil), stdoutData...), stderr: append([]byte(nil), stderrData...),
			receipt: actualCLIReadReceiptCapture(telemetry.receiptRoot, actualCLIArgumentValue(args, "--output")),
			elapsed: time.Since(started), errorKind: actualCLIChildErrorKind(err, ctx.Err()),
			stderrClass: actualCLIChildStderrClass(stderrData),
		}
		var exit *exec.ExitError
		if errors.As(err, &exit) {
			capture.exitCode = exit.ExitCode()
		}
		telemetry.record(capture.elapsed, err, ctx.Err(), stdoutBytes, stderrBytes, capture.stderrClass, capture)
		return err
	}
}

func actualCLIChildErrorKind(childErr, contextErr error) string {
	if errors.Is(contextErr, context.DeadlineExceeded) || errors.Is(childErr, context.DeadlineExceeded) {
		return "deadline"
	}
	if errors.Is(contextErr, context.Canceled) || errors.Is(childErr, context.Canceled) {
		return "canceled"
	}
	if childErr == nil {
		return "none"
	}
	var exit *exec.ExitError
	if errors.As(childErr, &exit) {
		return "exit_nonzero"
	}
	return "invoker_error"
}

func actualCLIArgumentValue(args []string, name string) string {
	for index := 0; index+1 < len(args); index++ {
		if args[index] == name {
			return args[index+1]
		}
	}
	return ""
}

func actualCLIArgumentSHA256(args []string, name string) string {
	value := actualCLIArgumentValue(args, name)
	if value == "" {
		return ""
	}
	return digest([]byte(value))
}

func actualCLIReadReceiptCapture(receiptRoot, outputPath string) []byte {
	if receiptRoot == "" || outputPath == "" || !filepath.IsAbs(receiptRoot) || !filepath.IsAbs(outputPath) {
		return nil
	}
	root := filepath.Clean(receiptRoot)
	path := filepath.Clean(outputPath)
	rootInfo, rootErr := os.Lstat(root)
	if rootErr != nil || !rootInfo.IsDir() || rootInfo.Mode()&os.ModeSymlink != 0 || rootInfo.Mode().Perm() != 0o700 {
		return nil
	}
	relative, err := filepath.Rel(root, path)
	if err != nil || relative == "." || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) || filepath.Base(relative) != "receipt.json" {
		return nil
	}
	parent := filepath.Dir(relative)
	if filepath.Base(parent) != parent || !strings.HasPrefix(parent, ".attempt-") || len(parent) < len(".attempt-x") {
		return nil
	}
	parentPath := filepath.Join(root, parent)
	parentInfo, parentErr := os.Lstat(parentPath)
	if parentErr != nil || !parentInfo.IsDir() || parentInfo.Mode()&os.ModeSymlink != 0 || parentInfo.Mode().Perm() != 0o700 {
		return nil
	}
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm() != 0o600 || info.Size() < 1 || info.Size() > maxOperationPlanProbeReceiptBytes {
		return nil
	}
	file, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, maxOperationPlanProbeReceiptBytes+1))
	if err != nil || len(data) == 0 || len(data) > maxOperationPlanProbeReceiptBytes {
		return nil
	}
	return data
}

func actualCLIChildCaptureWithinLimits(capture actualCLIChildCapture) bool {
	return len(capture.stdout) <= maxOperationPlanProbeReceiptBytes && len(capture.stderr) <= maxOperationPlanProbeStderrBytes && len(capture.receipt) <= maxOperationPlanProbeReceiptBytes
}

func (telemetry *actualCLIInvocationTelemetry) retainFailedCapture(attemptID string, generation uint64, workerStage, workerCategory, probeStage, probeCategory string) bool {
	if telemetry == nil || attemptID == "" || telemetry.retentionRoot == "" {
		return false
	}
	attemptSHA := digest([]byte(attemptID))
	telemetry.mu.Lock()
	defer telemetry.mu.Unlock()
	var capture *actualCLIChildCapture
	for index := len(telemetry.recentCaptures) - 1; index >= 0; index-- {
		if telemetry.recentCaptures[index].attemptSHA256 == attemptSHA {
			copy := telemetry.recentCaptures[index]
			capture = &copy
			break
		}
	}
	if capture == nil || telemetry.retainedFailures >= actualCLIRetainedFailureLimit || !actualCLIChildCaptureWithinLimits(*capture) {
		telemetry.retentionFailures++
		return false
	}
	if !validOperationPlanWorkerFailureStage(workerStage) {
		workerStage = "unavailable"
	}
	if !validOperationPlanWorkerFailureCategory(workerCategory) {
		workerCategory = "unavailable"
	}
	if !validOperationPlanProbeFailureStage(probeStage) {
		probeStage = "unavailable"
	}
	if !validOperationPlanProbeFailureCategory(probeCategory) {
		probeCategory = "unavailable"
	}
	if err := actualCLIEnsurePrivateDiagnosticDirectory(telemetry.retentionRoot); err != nil {
		telemetry.retentionFailures++
		return false
	}
	ordinal := telemetry.retainedFailures + 1
	prefix := fmt.Sprintf("failure-%02d", ordinal)
	files := []struct {
		suffix string
		data   []byte
		limit  int
	}{
		{suffix: ".stdout", data: capture.stdout, limit: maxOperationPlanProbeReceiptBytes},
		{suffix: ".stderr", data: capture.stderr, limit: maxOperationPlanProbeStderrBytes},
		{suffix: ".receipt.json", data: capture.receipt, limit: maxOperationPlanProbeReceiptBytes},
	}
	metadata := actualCLIPrivateFailureMetadata{
		SchemaVersion:      "datapan.health-actual-cli-failure-capture.v1",
		AttemptTokenSHA256: capture.attemptSHA256, SourceTokenSHA256: capture.sourceSHA256, OperationTokenSHA256: capture.operationSHA256,
		AttemptGeneration: generation,
		WorkerStage:       workerStage, WorkerCategory: workerCategory, ProbeStage: probeStage, ProbeCategory: probeCategory,
		ChildErrorKind: capture.errorKind, ChildExitCode: capture.exitCode, StderrClass: capture.stderrClass,
		ElapsedMilliseconds: capture.elapsed.Milliseconds(), StdoutBytes: len(capture.stdout), StderrBytes: len(capture.stderr),
		ReceiptPresent: len(capture.receipt) > 0, ReceiptBytes: len(capture.receipt),
	}
	if len(capture.stdout) > 0 {
		metadata.StdoutSHA256 = digest(capture.stdout)
	}
	if len(capture.stderr) > 0 {
		metadata.StderrSHA256 = digest(capture.stderr)
	}
	if len(capture.receipt) > 0 {
		metadata.ReceiptSHA256 = digest(capture.receipt)
	}
	metadataRaw, err := json.Marshal(metadata)
	if err != nil || len(metadataRaw) > 16<<10 {
		telemetry.retentionFailures++
		return false
	}
	setBytes := int64(len(metadataRaw) + len(capture.stdout) + len(capture.stderr) + len(capture.receipt))
	if setBytes < 0 || telemetry.retentionBytes > actualCLIRetainedFailureByteLimit-setBytes {
		telemetry.retentionFailures++
		return false
	}
	for _, artifact := range files {
		if len(artifact.data) == 0 {
			continue
		}
		if len(artifact.data) > artifact.limit || actualCLIWritePrivateDiagnosticFile(filepath.Join(telemetry.retentionRoot, prefix+artifact.suffix), artifact.data) != nil {
			for _, cleanup := range files {
				_ = os.Remove(filepath.Join(telemetry.retentionRoot, prefix+cleanup.suffix))
			}
			telemetry.retentionFailures++
			return false
		}
	}
	if actualCLIWritePrivateDiagnosticFile(filepath.Join(telemetry.retentionRoot, prefix+".json"), metadataRaw) != nil {
		for _, cleanup := range files {
			_ = os.Remove(filepath.Join(telemetry.retentionRoot, prefix+cleanup.suffix))
		}
		_ = os.Remove(filepath.Join(telemetry.retentionRoot, prefix+".json"))
		telemetry.retentionFailures++
		return false
	}
	telemetry.retainedFailures++
	telemetry.retentionBytes += setBytes
	return true
}

func actualCLIEnsurePrivateDiagnosticDirectory(path string) error {
	if !filepath.IsAbs(path) {
		return os.ErrPermission
	}
	parent := filepath.Dir(filepath.Clean(path))
	parentInfo, err := os.Lstat(parent)
	if err != nil || !parentInfo.IsDir() || parentInfo.Mode()&os.ModeSymlink != 0 || parentInfo.Mode().Perm() != 0o700 {
		return os.ErrPermission
	}
	info, err := os.Lstat(path)
	if os.IsNotExist(err) {
		if err := os.Mkdir(path, 0o700); err != nil {
			return os.ErrPermission
		}
		info, err = os.Lstat(path)
	}
	if err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm() != 0o700 {
		return os.ErrPermission
	}
	return nil
}

func actualCLIWritePrivateDiagnosticFile(path string, data []byte) error {
	if !filepath.IsAbs(path) || len(data) == 0 {
		return os.ErrInvalid
	}
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	if err := file.Chmod(0o600); err != nil {
		_ = file.Close()
		_ = os.Remove(path)
		return err
	}
	if _, err := file.Write(data); err != nil {
		_ = file.Close()
		_ = os.Remove(path)
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		_ = os.Remove(path)
		return err
	}
	return file.Close()
}

func actualCLIChildStderrClass(stderr []byte) string {
	line := strings.TrimSpace(string(stderr))
	const readyPrefix = "health operation plan is not ready: "
	if strings.HasPrefix(line, readyPrefix) {
		switch strings.TrimPrefix(line, readyPrefix) {
		case "health operation plan is not executable under its declared bounds":
			return "plan_not_executable"
		case "health operation ID is ambiguous across Registry source scopes":
			return "operation_id_ambiguous_across_sources"
		case "health operation ID is not present in the Registry plan index":
			return "operation_id_not_in_index"
		case "health operation ID is duplicated within its Registry source scope":
			return "operation_id_duplicate_in_source"
		case "health operation ID is not present in the selected Registry plan shard":
			return "operation_id_not_in_selected_shard"
		case "selected operation-document evidence is invalid":
			return "document_evidence_invalid"
		case "selected reviewed operation policy is invalid":
			return "policy_invalid"
		case "selected read-only effect policy does not match its source facts":
			return "effect_policy_invalid"
		case "selected response assertion is invalid":
			return "assertion_invalid"
		default:
			return "operation_plan_load_rejected"
		}
	}
	switch line {
	case "health operation plan selection does not match its verified immutable Registry plan":
		return "selection_identity_mismatch"
	case "health operation-plan execution requires JSON output to a new path outside the installed Registry":
		return "receipt_output_rejected"
	default:
		if line == "" {
			return ""
		}
		return "unclassified_child_error"
	}
}

func actualCLIChildStderrClassSummary(classes map[string]int) string {
	if len(classes) == 0 {
		return "none"
	}
	keys := make([]string, 0, len(classes))
	for key := range classes {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, key := range keys {
		parts = append(parts, key+"="+strconv.Itoa(classes[key]))
	}
	return strings.Join(parts, ",")
}

func actualCLIProbeReasonCodeClass(reason string) string {
	switch reason {
	case "response_assertion_passed", "response_assertion_failed", "response_assertion_invalid",
		"response_semantics_unestablished", "response_http_failure", "credential_binding_unavailable",
		"credential_binding_mismatch", "credential_source_unavailable", "operation_plan_unsupported",
		"deadline_expired_before_request", "request_deadline_exceeded", "request_limit_exceeded",
		"response_limit_exceeded", "request_transport_failed", "response_read_failed", "response_invalid":
		return reason
	default:
		return "unrecognized"
	}
}

// TestOperationPlanActualCLIProviderGatusIntegration is the opt-in source-QA
// proof for the compiled, exact-pinned CLI child, a no-egress synthetic REST/
// SOAP provider, durable operation receipts, and the pinned native Gatus API.
// Use HEALTH_OPERATION_ACTUAL_CLI_MODE=repro to investigate one retained
// ambiguous attempt in a fresh state, recovery for a deterministic quota-window
// defer/retry, smoke for protocol/cancellation semantics, then full for all
// 12,945 manifest-derived identities. It never reads provider credentials or
// calls provider infrastructure.
func TestOperationPlanActualCLIProviderGatusIntegration(t *testing.T) {
	qaStarted := time.Now()
	mode := os.Getenv("HEALTH_OPERATION_ACTUAL_CLI_MODE")
	if mode != "recovery" && mode != "smoke" && mode != "diagnostic" && mode != "repro" && mode != "full" {
		t.Skip("set HEALTH_OPERATION_ACTUAL_CLI_MODE=recovery, smoke, diagnostic, repro, or full for isolated actual-CLI source QA")
	}
	if runtime.GOOS != "linux" || runtime.GOARCH != "amd64" {
		t.Skip("the pinned child execution and Docker fixture require Linux amd64")
	}
	if _, err := exec.LookPath("docker"); err != nil {
		t.Fatal("Docker is required for the isolated actual-CLI source-QA target")
	}

	sourceRoot, sourceRevision, binaryPath, binarySHA, goBuildVersion := actualCLIInput(t)
	t.Logf("actual CLI source-QA build complete: cli_source=%s cli_sha256=%s go_build=%q elapsed=%s", sourceRevision, binarySHA, goBuildVersion, time.Since(qaStarted).Round(time.Millisecond))
	metadata, canaries, basePlan, planRoot, identities := loadManifestDerivedPopulationPlan(t)
	plan := bindActualCLIEvidenceFixture(t, sourceRoot, planRoot, basePlan, metadata, identities)
	credentialBindings := filepath.Join(planRoot, ".datapan", "credential-bindings.json")
	if err := os.MkdirAll(filepath.Dir(credentialBindings), 0o700); err != nil {
		t.Fatal("could not stage the empty credential binding file")
	}
	if err := os.WriteFile(credentialBindings, []byte(`{"schema_version":"datapan.health-credential-bindings.v1","bindings":[]}`), 0o600); err != nil {
		t.Fatal("could not stage the empty credential binding file")
	}
	projection := stageActualCLITrustedRegistryProjection(t, planRoot, plan)
	t.Logf("actual CLI source-QA fixture and installed projection complete: elapsed=%s", time.Since(qaStarted).Round(time.Millisecond))
	if plan.ExecutableOperations() != len(identities) || len(identities) != 12945 {
		t.Fatalf("actual-CLI fixture did not retain the full pinned identity set: executable=%d identities=%d", plan.ExecutableOperations(), len(identities))
	}
	protocolCounts := make(map[string]int)
	unknownInventoryCount := 0
	for _, identity := range identities {
		if identity.SourceID == "data_go_kr" {
			protocolCounts[identity.Protocol]++
		}
		if identity.InventoryUnknown {
			unknownInventoryCount++
		}
	}
	if protocolCounts["REST"] != 12906 || protocolCounts["SOAP"] != 35 || unknownInventoryCount != 4 {
		t.Fatalf("actual-CLI fixture source-known protocol or partial-inventory counts differ from pinned metadata: rest=%d soap=%d unknown_inventory=%d", protocolCounts["REST"], protocolCounts["SOAP"], unknownInventoryCount)
	}

	fixtureRoot := actualCLIPrivateFixtureRoot(t)
	var reproductionIdentity operationPlanPopulationIdentity
	if mode == "repro" {
		historicalRoot := strings.TrimSpace(os.Getenv("HEALTH_OPERATION_ACTUAL_CLI_HISTORICAL_FIXTURE"))
		reproductionIdentity = actualCLIHistoricalUnresolvedIdentity(t, historicalRoot, identities, plan)
		manifestSame := plan.binding.ReleaseManifestSHA256 == actualCLIHistoricalFailureManifestSHA256
		indexSame := plan.IndexSHA256() == actualCLIHistoricalFailureIndexSHA256
		sourceChanged := sourceRevision != actualCLIHistoricalFailureSourceRevision
		binaryChanged := binarySHA != actualCLIHistoricalFailureBinarySHA256
		binaryPinned := binarySHA == actualCLIExpectedBinarySHA256
		if !manifestSame || !indexSame || !sourceChanged || !binaryChanged || !binaryPinned {
			t.Fatalf("actual CLI isolated reproduction inputs are not correctly source-qualified: manifest_sha_equal=%t index_sha_equal=%t historical_source_changed=%t historical_binary_changed=%t exact_current_binary_pin=%t", manifestSame, indexSame, sourceChanged, binaryChanged, binaryPinned)
		}
		t.Logf("actual CLI isolated failure reproduction selected: source=%s registry_protocol=%s synthetic_transport=REST case=observation_only historical_state=unknown historical_request_started=unknown historical_receipt_validated=false historical_cli_source=%s historical_cli_sha256=%s current_cli_source=%s current_cli_sha256=%s go_build=%q manifest_bytes_equal=true index_bytes_equal=true cli_binary_bytes_equal=false source_qualified_selector_revision=true", reproductionIdentity.SourceID, reproductionIdentity.Protocol, actualCLIHistoricalFailureSourceRevision, actualCLIHistoricalFailureBinarySHA256, sourceRevision, binarySHA, goBuildVersion)
	}
	delayedOperationID := ""
	if mode == "smoke" {
		delayed, found := actualCLICancellationIdentity(identities)
		if !found {
			t.Fatal("actual CLI cancellation probe could not select a non-smoke Registry identity")
		}
		delayedOperationID = delayed.OperationID
	}
	providerBinary, providerCA, providerCertificate, providerKey, providerRoutes := buildActualCLIProvider(t, fixtureRoot, identities, delayedOperationID)
	providerRoutesSHA256 := actualCLIFileSHA256(t, providerRoutes)
	verifiedRuntime, paths := buildActualCLIRuntime(t, fixtureRoot, planRoot, metadata, canaries, plan, identities)
	token := "synthetic-local-actual-cli-gatus-token"
	receiptRoot := filepath.Join(fixtureRoot, "private-receipts")
	if err := os.MkdirAll(receiptRoot, 0o700); err != nil {
		t.Fatal("could not prepare the private actual-CLI receipt mount")
	}
	previousCAPath, hadCAPath := os.LookupEnv("SSL_CERT_FILE")
	if err := os.Setenv("SSL_CERT_FILE", "/fixture-ca.pem"); err != nil {
		t.Fatal("could not set the explicit local CA path for the actual CLI child")
	}
	t.Cleanup(func() {
		if hadCAPath {
			_ = os.Setenv("SSL_CERT_FILE", previousCAPath)
		} else {
			_ = os.Unsetenv("SSL_CERT_FILE")
		}
	})
	networkName, cliContainer, baseURL, metricsURL, monitor := startActualCLIContainers(t, fixtureRoot, binaryPath, binarySHA, providerBinary, providerCA, providerCertificate, providerKey, providerRoutes, planRoot, credentialBindings, receiptRoot, verifiedRuntime.Artifacts.Config, token, len(identities))
	delivery, err := NewOperationPlanGatusDelivery(baseURL, token, 5*time.Second)
	if err != nil {
		t.Fatal("pinned Gatus adapter rejected the local loopback listener")
	}
	indexPath := filepath.Join(planRoot, filepath.FromSlash(plan.binding.IndexPath))
	probeConfig, err := OperationPlanProbeConfigFromRuntimeLock(actualCLIRuntimeLock(binarySHA, sourceRevision, plan), "amd64", binaryPath, indexPath, credentialBindings, receiptRoot, []string{"SSL_CERT_FILE"})
	if err != nil {
		t.Fatal("actual CLI child could not bind to the immutable runtime lock")
	}
	runner, err := NewOperationPlanProbeRunner(probeConfig)
	if err != nil {
		t.Fatal("actual compiled CLI failed its executable digest check")
	}
	// Keep the production runner, worker and receipt validation path while
	// placing every actual CLI child inside the Docker internal network. The
	// package-private launcher seam is unavailable to production callers.
	if filepath.Clean(runner.workingDirectory) != filepath.Clean(planRoot) {
		t.Fatal("actual CLI sandbox working directory does not match the pinned operation-index root")
	}
	childTelemetry := &actualCLIInvocationTelemetry{
		retentionRoot: filepath.Join(fixtureRoot, "failure-evidence"), receiptRoot: receiptRoot,
	}
	runner.childInvoker = instrumentActualCLIChildInvoker(dockerActualCLIChildInvoker(networkName, cliContainer, runner.workingDirectory), childTelemetry)
	lock := actualCLIRuntimeLock(binarySHA, sourceRevision, plan)
	resolver, err := NewPinnedOperationPlanProbeExpectationResolver(plan, lock, "amd64")
	if err != nil {
		t.Fatal("actual CLI receipt resolver rejected the pinned plan")
	}
	historyValidator, err := NewOperationPlanProbeHistoryValidator(actualCLIExpectedSourceRevision, resolver)
	if err != nil {
		t.Fatal("actual CLI receipt validator rejected the exact source pin")
	}
	attempts, err := OpenOperationAttemptStore(filepath.Join(fixtureRoot, "attempts"))
	if err != nil {
		t.Fatal("could not open the durable actual-CLI attempt store")
	}
	quotas, err := OpenOperationQuotaAuthority(filepath.Join(fixtureRoot, "quotas"))
	if err != nil {
		t.Fatal("could not open the durable actual-CLI quota store")
	}
	history, err := OpenOperationHistoryStore(filepath.Join(fixtureRoot, "history"), maxOperationHistoryStoreBytes, historyValidator)
	if err != nil {
		t.Fatal("could not open the durable actual-CLI receipt history")
	}
	worker, err := NewOperationPlanWorker(OperationPlanWorkerConfig{
		Runtime: verifiedRuntime, Runner: runner, Attempts: attempts, Quotas: quotas, History: history,
		HistoryValidator: historyValidator, Gatus: delivery, RuntimeLock: lock, Architecture: "amd64",
		AttemptLease: time.Minute, QuotaLease: time.Minute,
	})
	if err != nil {
		t.Fatal("production worker rejected the compiled actual-CLI runner")
	}
	t.Logf("actual CLI source-QA production runtime ready: elapsed=%s", time.Since(qaStarted).Round(time.Millisecond))

	if mode == "diagnostic" {
		t.Logf("actual CLI bounded diagnostic input: source=%s version=%s binary_sha256=%s go_build=%q registry_revision=%s manifest_sha256=%s index_sha256=%s provider_routes_sha256=%s identities=%d bound_artifact_bytes=%d manifest_bytes=%d", sourceRevision, actualCLIExpectedVersion, binarySHA, goBuildVersion, plan.RegistryRevision(), plan.binding.ReleaseManifestSHA256, plan.IndexSHA256(), providerRoutesSHA256, len(identities), projection.BoundArtifactBytes, projection.ManifestBytes)
	}
	if mode == "smoke" {
		actualCLIRejectsMissingInstallEvidence(t, worker, identities, planRoot, metricsURL, providerCA)
		childTelemetry.reset()
		smokeStarted := time.Now()
		actualCLISmoke(t, worker, attempts, history, identities, metricsURL, providerCA, childTelemetry)
		smokeChildren := childTelemetry.snapshot()
		classificationMemory := monitor.Snapshot()
		if code := actualCLIExactCapacitySnapshotFailure(classificationMemory); code != "" {
			t.Fatalf("actual CLI smoke capacity gate failed before cancellation: code=%s", code)
		}
		cancellationElapsed := actualCLICancellationProbe(t, runner, worker, identities, delayedOperationID, metricsURL, providerCA, cliContainer)
		metrics := actualCLIProviderMetrics(t, metricsURL, providerCA)
		if metrics["requests"] != 9 || metrics["unique"] != 9 || metrics["duplicates"] != 0 || metrics["invalid"] != 0 {
			t.Fatalf("actual CLI cancellation probe did not preserve exact isolated provider accounting: requests=%d unique=%d duplicates=%d invalid=%d", metrics["requests"], metrics["unique"], metrics["duplicates"], metrics["invalid"])
		}
		t.Logf("actual CLI source-QA smoke passed: cli_source=%s cli_source_tree_verified=true cli_version=%s cli_sha256=%s go_build=%q registry_revision=%s registry_manifest_sha256=%s registry_index_sha256=%s provider_route_sha256=%s full_identities=%d registry_rest=%d registry_soap=%d inventory_unknown=%d synthetic_rest=4 synthetic_soap=4 synthetic_smoke_requests=8 cancellation_probe_requests=1 provider_requests=%d gatus_readbacks=6 external_provider_destinations=0 bound_artifact_bytes=%d manifest_bytes=%d physical_projection_bytes=%d manifest_artifact_count=%d cli_peak_before_cancel_bytes=%d cli_current_before_cancel_bytes=%d cli_memory_limit_bytes=%d cli_memory_source_before_cancel=%s cli_peak_before_cancel_exact=%t cli_oom_events_before_cancel=%d cli_oom_kill_events_before_cancel=%d cli_memory_samples_before_cancel=%d cli_memory_read_errors_before_cancel=%d cli_children=%d cli_child_total=%s cli_child_max=%s cli_child_timeouts=%d cli_child_exit_errors=%d cli_child_other_errors=%d cli_child_stdout_bytes=%d cli_child_stderr_bytes=%d cancellation_probe_elapsed=%s smoke_elapsed=%s", sourceRevision, actualCLIExpectedVersion, binarySHA, goBuildVersion, plan.binding.RegistryRevision, plan.binding.ReleaseManifestSHA256, plan.IndexSHA256(), providerRoutesSHA256, len(identities), protocolCounts["REST"], protocolCounts["SOAP"], unknownInventoryCount, metrics["requests"], projection.BoundArtifactBytes, projection.ManifestBytes, projection.PhysicalBytes, projection.ManifestArtifactCount, classificationMemory.PeakBytes, classificationMemory.CurrentBytes, classificationMemory.LimitBytes, classificationMemory.Source, classificationMemory.ExactPeak, classificationMemory.OOMEvents, classificationMemory.OOMKillEvents, classificationMemory.Samples, classificationMemory.ReadErrors, smokeChildren.Calls, smokeChildren.TotalElapsed.Round(time.Millisecond), smokeChildren.MaxElapsed.Round(time.Millisecond), smokeChildren.ContextTimeout, smokeChildren.ExitErrors, smokeChildren.OtherErrors, smokeChildren.StdoutBytes, smokeChildren.StderrBytes, cancellationElapsed.Round(time.Millisecond), time.Since(smokeStarted).Round(time.Second))
		return
	}
	if mode == "recovery" {
		actualCLIWindowDrainRecoverySmoke(t, worker, attempts, quotas, history, identities, metricsURL, providerCA, childTelemetry, monitor)
		return
	}
	if mode == "repro" {
		actualCLIReproduceHistoricalUnknown(t, worker, attempts, history, reproductionIdentity, sourceRevision, binarySHA, goBuildVersion, metricsURL, providerCA, childTelemetry, monitor)
		return
	}
	if mode == "diagnostic" {
		actualCLIDiagnosticPopulation(t, worker, attempts, history, identities, metricsURL, providerCA, childTelemetry, monitor)
		return
	}

	actualCLIFullPopulation(t, worker, attempts, history, plan, metadata, identities, metricsURL, providerCA, providerRoutesSHA256, paths, sourceRevision, binarySHA, goBuildVersion, projection, childTelemetry, monitor)
}

// actualCLIPrivateFixtureRoot retains only this test's synthetic, mode-0700
// fixture after a failure so durable attempt/history/quota state can be
// diagnosed. Successful runs remove it; the path is logged only by the local
// test runner and is never included in public status output.
func actualCLIPrivateFixtureRoot(t *testing.T) string {
	t.Helper()
	root, err := os.MkdirTemp("", "datapan-health-actual-cli-")
	if err != nil {
		t.Fatal("could not create the private synthetic actual-CLI fixture")
	}
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("private synthetic actual-CLI fixture retained for diagnosis: %s", root)
			return
		}
		if err := os.RemoveAll(root); err != nil {
			t.Log("private synthetic actual-CLI fixture cleanup failed")
		}
	})
	return root
}

func actualCLIHistoricalUnresolvedIdentity(t *testing.T, historicalRoot string, identities []operationPlanPopulationIdentity, plan PinnedOperationObservationPlan) operationPlanPopulationIdentity {
	t.Helper()
	if !filepath.IsAbs(historicalRoot) || filepath.Clean(filepath.Dir(historicalRoot)) != filepath.Clean(os.TempDir()) || !strings.HasPrefix(filepath.Base(historicalRoot), "datapan-health-actual-cli-") {
		t.Fatal("actual CLI reproduction requires the retained private source-QA fixture root")
	}
	rootInfo, err := os.Lstat(historicalRoot)
	if err != nil || !rootInfo.IsDir() || rootInfo.Mode()&os.ModeSymlink != 0 || rootInfo.Mode().Perm() != 0o700 {
		t.Fatal("actual CLI reproduction source fixture is not a private owned directory")
	}
	readOnlyStore, err := OpenReadOnlyOperationAttemptStore(filepath.Join(historicalRoot, "attempts"))
	if err != nil {
		t.Fatal("actual CLI reproduction could not open the historical attempt snapshot read-only")
	}
	var selected operationPlanPopulationIdentity
	unknowns := 0
	for _, identity := range identities {
		latest, found, readErr := readOnlyStore.LatestSnapshotContext(context.Background(), identity.SourceID, identity.OperationID)
		if readErr != nil {
			t.Fatal("actual CLI reproduction could not inspect the historical attempt snapshot")
		}
		if !found || latest.State != "unknown" {
			continue
		}
		unknowns++
		if identity.SourceID == "ecos" && identity.InventoryUnknown && identity.Protocol == "HTTP" && latest.Binding.SourceID == identity.SourceID && latest.Binding.OperationID == identity.OperationID && latest.Binding.ReleaseManifestSHA == plan.binding.ReleaseManifestSHA256 && latest.Binding.IndexSHA == plan.IndexSHA256() && !latest.ReceiptValidated && latest.ReceiptSHA256 == "" && latest.Result == nil {
			selected = identity
		}
	}
	if unknowns != 1 || selected.OperationID == "" {
		t.Fatalf("actual CLI reproduction requires exactly one historical unknown partial-scope identity with matching manifest/index pins: unknowns=%d selected=%t", unknowns, selected.OperationID != "")
	}
	return selected
}

func actualCLIReproduceHistoricalUnknown(t *testing.T, worker *OperationPlanWorker, attempts *OperationAttemptStore, history *OperationHistoryStore, identity operationPlanPopulationIdentity, sourceRevision, binarySHA, goBuildVersion, metricsURL, caPath string, children *actualCLIInvocationTelemetry, monitor *actualCLIContainerMonitor) {
	t.Helper()
	if identity.SourceID != "ecos" || identity.Protocol != "HTTP" || !identity.InventoryUnknown {
		t.Fatal("actual CLI single-identity reproduction selected an unexpected source scope")
	}
	operationTokenSHA256 := digest([]byte(identity.OperationID))
	target, targetFound := worker.targets[operationReadModelIdentityKey(identity.SourceID, identity.OperationID)]
	indexRangeMatches, sourceRangeMatches, targetShardRangeMatches := actualCLIPlanShardRangeMatches(worker.runtime.Plan, identity.SourceID, identity.OperationID, target.ShardSHA256)
	targetOperationTokenMatches := targetFound && digest([]byte(target.Record.OperationID)) == operationTokenSHA256
	if !targetFound || !targetOperationTokenMatches || sourceRangeMatches != 1 || targetShardRangeMatches != 1 {
		t.Fatalf("actual CLI selector preflight did not bind one source-scoped target: operation_token_sha256=%s target_found=%t target_operation_token_matches=%t index_range_matches=%d source_range_matches=%d target_shard_range_matches=%d", operationTokenSHA256, targetFound, targetOperationTokenMatches, indexRangeMatches, sourceRangeMatches, targetShardRangeMatches)
	}
	beforeMetrics := actualCLIProviderMetrics(t, metricsURL, caPath)
	if beforeMetrics["requests"] != 0 || beforeMetrics["unique"] != 0 {
		t.Fatal("actual CLI single-identity reproduction requires a fresh synthetic provider")
	}
	startedAt := time.Now().UTC()
	result, runErr := worker.ExecuteOne(context.Background(), identity.SourceID, identity.OperationID, startedAt)
	var workerStage, workerCategory, probeStage, probeCategory string
	if runErr != nil {
		workerStage, workerCategory = "unavailable", "unavailable"
		probeStage, probeCategory = "unavailable", "unavailable"
		var failure *operationPlanWorkerFailure
		if errors.As(runErr, &failure) {
			workerStage, workerCategory = failure.stage, failure.category
			probeStage, probeCategory = failure.probeStage, failure.probeCategory
		}
	}
	retained := false
	if result.AttemptID != "" && runErr != nil {
		retained = children.retainFailedCapture(result.AttemptID, result.Generation, workerStage, workerCategory, probeStage, probeCategory)
	}
	capture, captureFound := children.captureForAttempt(result.AttemptID)
	childSourceTokenMatches := captureFound && capture.sourceSHA256 == digest([]byte(identity.SourceID))
	childOperationTokenMatches := captureFound && capture.operationSHA256 == operationTokenSHA256
	childArgumentTokensMatch := actualCLIChildArgumentTokensMatch(capture, captureFound, identity.SourceID, identity.OperationID)
	latest, found, latestErr := attempts.Latest(identity.SourceID, identity.OperationID)
	usage, usageErr := history.Usage(context.Background())
	afterMetrics := actualCLIProviderMetrics(t, metricsURL, caPath)
	memory := monitor.Snapshot()
	child := children.snapshot()
	receiptProtocolBound := false
	if targetFound && result.AttemptID != "" {
		expected, expectedErr := operationPlanProbeExpected(worker.runtime.Plan, target.Record, target.ShardSHA256, result.AttemptID, worker.lock, worker.arch, startedAt)
		receiptProtocolBound = expectedErr == nil && expected.SourceID == identity.SourceID && expected.OperationID == identity.OperationID && expected.Protocol == "REST" && target.Record.Protocol == "REST" && actualCLIReceiptCaptureMatchesExpectation(expected, capture) && captureFound
	}
	requestStarted := "unknown"
	if found && latest.RequestStarted != nil {
		requestStarted = strconv.FormatBool(*latest.RequestStarted)
	}
	if runErr != nil {
		t.Fatalf("actual CLI isolated source-QA reproduction produced a worker failure: cli_source=%s cli_sha256=%s go_build=%q historical_cli_source=%s historical_cli_sha256=%s source=%s registry_protocol=%s synthetic_transport=REST case=observation_only operation_token_sha256=%s child_source_token_matches=%t child_operation_token_matches=%t index_range_matches=%d source_range_matches=%d target_shard_range_matches=%d worker_stage=%s worker_category=%s probe_stage=%s probe_category=%s child_calls=%d child_error_kinds=%s child_exit_codes=%s child_max=%s stdout_bytes=%d stderr_bytes=%d stderr_classes=%s retained_child_evidence=%t retention_failures=%d latest_state=%s request_started=%s receipt_validated=%t receipt_present=%t history_records=%d history_reservations=%d provider_request_delta=%d provider_unique_delta=%d provider_rest_delta=%d provider_soap_delta=%d cgroup_source=%s cgroup_peak_bytes=%d cgroup_limit_bytes=%d cgroup_oom_events=%d cgroup_oom_kill_events=%d", sourceRevision, binarySHA, goBuildVersion, actualCLIHistoricalFailureSourceRevision, actualCLIHistoricalFailureBinarySHA256, identity.SourceID, identity.Protocol, operationTokenSHA256, childSourceTokenMatches, childOperationTokenMatches, indexRangeMatches, sourceRangeMatches, targetShardRangeMatches, actualCLISafeWorkerFailureCode(workerStage, validOperationPlanWorkerFailureStage), actualCLISafeWorkerFailureCode(workerCategory, validOperationPlanWorkerFailureCategory), actualCLISafeWorkerFailureCode(probeStage, validOperationPlanProbeFailureStage), actualCLISafeWorkerFailureCode(probeCategory, validOperationPlanProbeFailureCategory), child.Calls, actualCLIStringCountMap(child.ChildErrorKinds), actualCLIIntCountMap(child.ExitCodes), child.MaxElapsed.Round(time.Millisecond), child.StdoutBytes, child.StderrBytes, actualCLIStringCountMap(child.StderrClasses), retained, child.RetentionFailures, actualCLIStateName(found, latest.State), requestStarted, found && latest.ReceiptValidated, found && latest.ReceiptSHA256 != "", actualCLIUsageCount(usageErr, usage.RecordCount), actualCLIUsageCount(usageErr, usage.ReservationCount), afterMetrics["requests"]-beforeMetrics["requests"], afterMetrics["unique"]-beforeMetrics["unique"], afterMetrics["rest_get"]-beforeMetrics["rest_get"], afterMetrics["soap_post"]-beforeMetrics["soap_post"], memory.Source, memory.PeakBytes, memory.LimitBytes, memory.OOMEvents, memory.OOMKillEvents)
	}
	if latestErr != nil || usageErr != nil || !found || result.AttemptState != "observed" || !result.RequestStarted || !latest.ReceiptValidated || latest.Result == nil || latest.Result.State != "indeterminate" || latest.Result.Category != "response_semantics_unestablished" || latest.DeliveryState != "not_applicable" || latest.DeliveryState != result.DeliveryState || afterMetrics["requests"]-beforeMetrics["requests"] != 1 || afterMetrics["unique"]-beforeMetrics["unique"] != 1 || afterMetrics["rest_get"]-beforeMetrics["rest_get"] != 1 || afterMetrics["soap_post"] != beforeMetrics["soap_post"] || usage.RecordCount != 1 || usage.ReservationCount != 0 || child.Calls != 1 || !receiptProtocolBound || !childArgumentTokensMatch {
		t.Fatalf("actual CLI isolated reproduction did not preserve the expected source-qualified observation-only result: source=%s registry_protocol=%s synthetic_transport=REST source_token_matches=%t operation_token_matches=%t receipt_protocol_bound=%t case=observation_only worker_stage=none worker_category=none probe_stage=none probe_category=none child_calls=%d child_error_kinds=%s child_exit_codes=%s child_max=%s stdout_bytes=%d stderr_bytes=%d latest_state=%s request_started=%s receipt_validated=%t receipt_present=%t history_records=%d history_reservations=%d provider_request_delta=%d provider_unique_delta=%d provider_rest_delta=%d provider_soap_delta=%d cgroup_source=%s cgroup_peak_bytes=%d cgroup_limit_bytes=%d cgroup_oom_events=%d cgroup_oom_kill_events=%d", identity.SourceID, identity.Protocol, childSourceTokenMatches, childOperationTokenMatches, receiptProtocolBound, child.Calls, actualCLIStringCountMap(child.ChildErrorKinds), actualCLIIntCountMap(child.ExitCodes), child.MaxElapsed.Round(time.Millisecond), child.StdoutBytes, child.StderrBytes, actualCLIStateName(found, latest.State), requestStarted, found && latest.ReceiptValidated, found && latest.ReceiptSHA256 != "", actualCLIUsageCount(usageErr, usage.RecordCount), actualCLIUsageCount(usageErr, usage.ReservationCount), afterMetrics["requests"]-beforeMetrics["requests"], afterMetrics["unique"]-beforeMetrics["unique"], afterMetrics["rest_get"]-beforeMetrics["rest_get"], afterMetrics["soap_post"]-beforeMetrics["soap_post"], memory.Source, memory.PeakBytes, memory.LimitBytes, memory.OOMEvents, memory.OOMKillEvents)
	}
	if code := actualCLIExactCapacitySnapshotFailure(memory); code != "" {
		t.Fatalf("actual CLI isolated reproduction capacity snapshot failed: code=%s", code)
	}
	t.Logf("actual CLI isolated source-QA reproduction passed (not fleet acceptance): cli_source=%s cli_sha256=%s go_build=%q historical_cli_source=%s historical_cli_sha256=%s source=%s registry_protocol=%s synthetic_transport=REST operation_token_sha256=%s child_source_token_matches=%t child_operation_token_matches=%t index_range_matches=%d source_range_matches=%d target_shard_range_matches=%d receipt_protocol_bound=true case=observation_only observation=indeterminate request_delta=1 unique_delta=1 durable_receipts=%d gatus_delivery=not_applicable child_calls=%d child_max=%s cgroup_source=%s cgroup_peak_bytes=%d cgroup_limit_bytes=%d cgroup_oom_events=%d cgroup_oom_kill_events=%d manifest_bytes_equal=true index_bytes_equal=true cli_binary_bytes_equal=false source_qualified_selector_revision=true", sourceRevision, binarySHA, goBuildVersion, actualCLIHistoricalFailureSourceRevision, actualCLIHistoricalFailureBinarySHA256, identity.SourceID, identity.Protocol, operationTokenSHA256, childSourceTokenMatches, childOperationTokenMatches, indexRangeMatches, sourceRangeMatches, targetShardRangeMatches, usage.RecordCount, child.Calls, child.MaxElapsed.Round(time.Millisecond), memory.Source, memory.PeakBytes, memory.LimitBytes, memory.OOMEvents, memory.OOMKillEvents)
}

func actualCLIPlanShardRangeMatches(plan PinnedOperationObservationPlan, sourceID, operationID, targetShardSHA256 string) (allMatches, sourceMatches, targetShardMatches int) {
	if plan.state == nil || operationID == "" || sourceID == "" {
		return 0, 0, 0
	}
	for _, shard := range plan.state.index.Shards {
		if operationID < shard.FirstOperationID || operationID > shard.LastOperationID {
			continue
		}
		allMatches++
		if shard.SourceID == sourceID {
			sourceMatches++
			if targetShardSHA256 != "" && shard.SHA256 == targetShardSHA256 {
				targetShardMatches++
			}
		}
	}
	return allMatches, sourceMatches, targetShardMatches
}

func actualCLIStateName(found bool, state string) string {
	if !found {
		return "missing"
	}
	if !validOperationAttemptStateName(state) {
		return "unrecognized"
	}
	return state
}

func actualCLIUsageCount(err error, count int64) int64 {
	if err != nil || count < 0 {
		return -1
	}
	return count
}

func actualCLIStringCountMap(counts map[string]int) string {
	if len(counts) == 0 {
		return "none"
	}
	keys := make([]string, 0, len(counts))
	for key := range counts {
		if validOperationPlanProbeFailureCategory(key) || validOperationPlanWorkerFailureCategory(key) || actualCLIValidChildStderrClass(key) || key == "none" || key == "exit_nonzero" || key == "invoker_error" {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	parts := make([]string, 0, len(keys))
	for _, key := range keys {
		parts = append(parts, key+"="+strconv.Itoa(counts[key]))
	}
	if len(parts) == 0 {
		return "unrecognized"
	}
	return strings.Join(parts, ",")
}

func actualCLIValidChildStderrClass(value string) bool {
	switch value {
	case "plan_not_executable", "operation_id_ambiguous_across_sources", "operation_id_not_in_index", "operation_id_duplicate_in_source", "operation_id_not_in_selected_shard", "document_evidence_invalid", "policy_invalid", "effect_policy_invalid", "assertion_invalid", "operation_plan_load_rejected", "selection_identity_mismatch", "receipt_output_rejected", "unclassified_child_error":
		return true
	default:
		return false
	}
}

func actualCLIIntCountMap(counts map[int]int) string {
	if len(counts) == 0 {
		return "none"
	}
	keys := make([]int, 0, len(counts))
	for key := range counts {
		if key >= 0 && key <= 255 {
			keys = append(keys, key)
		}
	}
	sort.Ints(keys)
	parts := make([]string, 0, len(keys))
	for _, key := range keys {
		parts = append(parts, strconv.Itoa(key)+"="+strconv.Itoa(counts[key]))
	}
	if len(parts) == 0 {
		return "unrecognized"
	}
	return strings.Join(parts, ",")
}

type actualCLIFailureAttemptCounts struct {
	TerminalAttempts     int
	UnknownAttempts      int
	FailedAttempts       int
	UnknownRequestState  int
	RequestStartedTrue   int
	ReceiptPresent       int
	CaptureMatched       int
	CaptureMissing       int
	SnapshotReadFailures int
}

func actualCLIRetainLatestFailureCaptures(attempts *OperationAttemptStore, identities []operationPlanPopulationIdentity, children *actualCLIInvocationTelemetry) actualCLIFailureAttemptCounts {
	var summary actualCLIFailureAttemptCounts
	if attempts == nil || children == nil {
		summary.SnapshotReadFailures++
		return summary
	}
	for _, identity := range identities {
		latest, found, err := attempts.Latest(identity.SourceID, identity.OperationID)
		if err != nil {
			summary.SnapshotReadFailures++
			continue
		}
		if !found || (latest.State != "unknown" && latest.State != "failed") {
			continue
		}
		summary.TerminalAttempts++
		if latest.State == "unknown" {
			summary.UnknownAttempts++
			if latest.RequestStarted == nil {
				summary.UnknownRequestState++
			} else if *latest.RequestStarted {
				summary.RequestStartedTrue++
			}
		} else {
			summary.FailedAttempts++
		}
		if latest.ReceiptValidated || latest.ReceiptSHA256 != "" {
			summary.ReceiptPresent++
		}
		if children.retainFailedCapture(latest.AttemptID, latest.Generation, "unavailable", "unavailable", "unavailable", "unavailable") {
			summary.CaptureMatched++
		} else {
			summary.CaptureMissing++
		}
	}
	return summary
}

func actualCLIFullFailureSnapshot(t *testing.T, reason string, status OperationPlanSchedulerStatus, elapsed time.Duration, attempts *OperationAttemptStore, history *OperationHistoryStore, identities []operationPlanPopulationIdentity, metricsURL, caPath string, children *actualCLIInvocationTelemetry, monitor *actualCLIContainerMonitor) string {
	t.Helper()
	allowedReason := "unavailable"
	switch reason {
	case "scheduler_pass_failure", "asynchronous_worker_failure", "controller_timeout", "readiness_mismatch", "harness_assertion_failure":
		allowedReason = reason
	}
	failedAttempts := actualCLIRetainLatestFailureCaptures(attempts, identities, children)
	usage, usageErr := history.Usage(context.Background())
	metrics, metricsCode := actualCLIProviderMetricsSnapshot(metricsURL, caPath)
	child := children.snapshot()
	memory := monitor.Snapshot()
	return fmt.Sprintf("actual CLI full source-QA stopped: reason=%s starts=%d observations=%d deferred=%d readbacks=%d not_applicable=%d execution_failures=%d delivery_failures=%d identity_scan_failures=%d delivery_scan_failures=%d active=%d expected=%d elapsed=%s receipts=%d reservations=%d history_bytes=%d worker_failure_stages=%s worker_failure_categories=%s probe_failure_stages=%s probe_failure_categories=%s last_diagnostic_stage=%s last_diagnostic_category=%s last_pass_elapsed=%s last_pass_delivery_scanned=%d last_pass_execution_scanned=%d last_pass_evidence_scanned=%d terminal_failure_attempts=%d unknown_attempts=%d failed_attempts=%d unknown_request_started=%d request_started_true=%d receipt_present=%d child_capture_matches=%d child_capture_missing=%d attempt_snapshot_read_errors=%d child_calls=%d child_error_kinds=%s child_exit_codes=%s child_max=%s child_stdout_bytes=%d child_stderr_bytes=%d child_stderr_classes=%s recent_child_captures=%d recent_capture_bytes=%d recent_capture_byte_cap=%d retained_child_files=%d retention_failures=%d retention_bytes=%d retention_byte_cap=%d provider_metrics_code=%s provider_requests=%d provider_unique=%d provider_duplicates=%d provider_invalid=%d provider_rest=%d provider_soap=%d provider_status_2xx=%d provider_status_503=%d cgroup_source=%s cgroup_peak_exact=%t cgroup_peak_bytes=%d cgroup_current_bytes=%d cgroup_limit_bytes=%d cgroup_oom_events=%d cgroup_oom_kill_events=%d cgroup_read_errors=%d",
		allowedReason, status.RequestStartsSinceStart, status.ObservationsSinceStart, status.DeferredSinceStart, status.ReadbacksSinceStart, status.NotApplicableSinceStart,
		status.ExecutionFailuresSinceStart, status.DeliveryFailuresSinceStart, status.IdentityScanFailuresSinceStart, status.PendingDeliveryScanFailures, status.ActiveWork, status.AdmittedOperations, elapsed.Round(time.Second),
		actualCLIUsageCount(usageErr, usage.RecordCount), actualCLIUsageCount(usageErr, usage.ReservationCount), actualCLIUsageCount(usageErr, usage.UsedBytes),
		actualCLIDiagnosticCounterMap(status.failureStageCounts, validOperationPlanWorkerFailureStage), actualCLIDiagnosticCounterMap(status.failureCategoryCounts, validOperationPlanWorkerFailureCategory),
		actualCLIDiagnosticCounterMap(status.probeFailureStageCounts, validOperationPlanProbeFailureStage), actualCLIDiagnosticCounterMap(status.probeFailureCategoryCounts, validOperationPlanProbeFailureCategory),
		actualCLISafeWorkerFailureCode(status.lastDiagnosticFailureStage, validOperationPlanSchedulerFailureStage), actualCLISafeWorkerFailureCode(status.lastDiagnosticFailureCategory, validOperationPlanSchedulerFailureCategory), status.lastPassElapsed.Round(time.Millisecond),
		status.lastPassDeliveryScanned, status.lastPassExecutionScanned, status.lastPassEvidenceScanned,
		failedAttempts.TerminalAttempts, failedAttempts.UnknownAttempts, failedAttempts.FailedAttempts, failedAttempts.UnknownRequestState, failedAttempts.RequestStartedTrue, failedAttempts.ReceiptPresent, failedAttempts.CaptureMatched, failedAttempts.CaptureMissing, failedAttempts.SnapshotReadFailures,
		child.Calls, actualCLIStringCountMap(child.ChildErrorKinds), actualCLIIntCountMap(child.ExitCodes), child.MaxElapsed.Round(time.Millisecond), child.StdoutBytes, child.StderrBytes,
		actualCLIStringCountMap(child.StderrClasses), child.RecentCaptures, child.RecentCaptureBytes, actualCLIRecentCaptureByteLimit,
		child.RetainedFailures, child.RetentionFailures, child.RetentionBytes, child.RetentionByteLimit,
		metricsCode, metrics["requests"], metrics["unique"], metrics["duplicates"], metrics["invalid"], metrics["rest_get"], metrics["soap_post"], metrics["status_2xx"], metrics["status_503"],
		memory.Source, memory.ExactPeak, memory.PeakBytes, memory.CurrentBytes, memory.LimitBytes, memory.OOMEvents, memory.OOMKillEvents, memory.ReadErrors)
}

func actualCLISafeSchedulerReason(reason string) string {
	if reason == "" {
		return "none"
	}
	switch reason {
	case "capacity_infeasible", "attempt_store_unavailable", "delivery_store_unavailable",
		"delivery_unavailable", "delivery_state_unavailable", "delivery_state_invalid",
		"execution_unavailable", "scheduler_loop_stale", "awaiting_initial_evidence_sweep",
		"operation_observations_incomplete", "operation_observations_stale":
		return reason
	default:
		return "unrecognized"
	}
}

func actualCLISafeWorkerFailureCode(code string, valid func(string) bool) string {
	if code == "" {
		return "none"
	}
	if valid != nil && valid(code) {
		return code
	}
	return "unrecognized"
}

func actualCLIValidSchedulerOrWorkerFailureStage(stage string) bool {
	return validOperationPlanSchedulerFailureStage(stage) || validOperationPlanWorkerFailureStage(stage)
}

func actualCLIValidSchedulerOrWorkerFailureCategory(category string) bool {
	return validOperationPlanSchedulerFailureCategory(category) || validOperationPlanWorkerFailureCategory(category)
}

func TestActualCLISchedulerDiagnosticsRedactUnknownValues(t *testing.T) {
	for _, test := range []struct {
		name string
		got  string
		want string
	}{
		{name: "known scheduler reason", got: actualCLISafeSchedulerReason("attempt_store_unavailable"), want: "attempt_store_unavailable"},
		{name: "unknown scheduler reason", got: actualCLISafeSchedulerReason("private fixture path"), want: "unrecognized"},
		{name: "known scheduler failure stage", got: actualCLISafeWorkerFailureCode("evidence_proof", validOperationPlanSchedulerFailureStage), want: "evidence_proof"},
		{name: "unknown scheduler failure stage", got: actualCLISafeWorkerFailureCode("private fixture path", validOperationPlanSchedulerFailureStage), want: "unrecognized"},
		{name: "known scheduler failure category", got: actualCLISafeWorkerFailureCode("scan_deadline", validOperationPlanSchedulerFailureCategory), want: "scan_deadline"},
		{name: "unknown scheduler failure category", got: actualCLISafeWorkerFailureCode("private fixture path", validOperationPlanSchedulerFailureCategory), want: "unrecognized"},
		{name: "known worker stage", got: actualCLISafeWorkerFailureCode("quota_acquire", validOperationPlanWorkerFailureStage), want: "quota_acquire"},
		{name: "unknown worker stage", got: actualCLISafeWorkerFailureCode("sensitive detail", validOperationPlanWorkerFailureStage), want: "unrecognized"},
		{name: "known worker category", got: actualCLISafeWorkerFailureCode("deadline", validOperationPlanWorkerFailureCategory), want: "deadline"},
		{name: "unknown worker category", got: actualCLISafeWorkerFailureCode("sensitive detail", validOperationPlanWorkerFailureCategory), want: "unrecognized"},
	} {
		t.Run(test.name, func(t *testing.T) {
			if test.got != test.want {
				t.Fatalf("diagnostic code was not safely bounded: got=%q want=%q", test.got, test.want)
			}
		})
	}
}

func TestActualCLIChildStderrClassDistinguishesOperationIDSelectionFailures(t *testing.T) {
	for _, testCase := range []struct {
		name string
		line string
		want string
	}{
		{
			name: "cross-source range overlap",
			line: "health operation plan is not ready: health operation ID is ambiguous across Registry source scopes",
			want: "operation_id_ambiguous_across_sources",
		},
		{
			name: "no index range",
			line: "health operation plan is not ready: health operation ID is not present in the Registry plan index",
			want: "operation_id_not_in_index",
		},
		{
			name: "duplicate within source",
			line: "health operation plan is not ready: health operation ID is duplicated within its Registry source scope",
			want: "operation_id_duplicate_in_source",
		},
		{
			name: "not in selected shard",
			line: "health operation plan is not ready: health operation ID is not present in the selected Registry plan shard",
			want: "operation_id_not_in_selected_shard",
		},
		{
			name: "unknown plan error remains generic",
			line: "health operation plan is not ready: private source path and response row",
			want: "operation_plan_load_rejected",
		},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			got := actualCLIChildStderrClass([]byte(testCase.line + "\n"))
			if got != testCase.want || !actualCLIValidChildStderrClass(got) {
				t.Fatalf("fixed CLI error did not map to its safe category: got=%q want=%q", got, testCase.want)
			}
			if strings.Contains(got, "private") || strings.Contains(got, "response") || strings.Contains(got, "path") {
				t.Fatalf("CLI error classification exposed private detail: %q", got)
			}
		})
	}
}

func TestActualCLIReceiptCaptureRequiresPrivateInRootFile(t *testing.T) {
	root := t.TempDir()
	if err := os.Chmod(root, 0o700); err != nil {
		t.Fatal("could not make the synthetic capture root private")
	}
	attemptDir := filepath.Join(root, ".attempt-0123456789abcdef")
	if err := os.Mkdir(attemptDir, 0o700); err != nil {
		t.Fatal("could not create the synthetic attempt output directory")
	}
	receiptPath := filepath.Join(attemptDir, "receipt.json")
	receipt := []byte(`{"schema_version":"synthetic.receipt"}`)
	if err := os.WriteFile(receiptPath, receipt, 0o600); err != nil {
		t.Fatal("could not create the synthetic receipt")
	}
	if got := actualCLIReadReceiptCapture(root, receiptPath); !bytes.Equal(got, receipt) {
		t.Fatal("bounded capture did not read the private in-root receipt")
	}
	if got := actualCLIReadReceiptCapture(root, filepath.Join(root, "outside", "receipt.json")); len(got) != 0 {
		t.Fatal("bounded capture accepted an output path outside the private root")
	}
	if err := os.Chmod(receiptPath, 0o644); err != nil {
		t.Fatal("could not set up the non-private receipt negative case")
	}
	if got := actualCLIReadReceiptCapture(root, receiptPath); len(got) != 0 {
		t.Fatal("bounded capture accepted a receipt with group or world permissions")
	}
	if err := os.Chmod(receiptPath, 0o600); err != nil {
		t.Fatal("could not restore private receipt mode for symlink negative case")
	}
	linkDir := filepath.Join(root, ".attempt-linked")
	if err := os.Mkdir(linkDir, 0o700); err != nil {
		t.Fatal("could not create the symlink attempt directory")
	}
	linkPath := filepath.Join(linkDir, "receipt.json")
	if err := os.Symlink(receiptPath, linkPath); err != nil {
		t.Fatal("could not create the symlink receipt negative case")
	}
	if got := actualCLIReadReceiptCapture(root, linkPath); len(got) != 0 {
		t.Fatal("bounded capture followed a symlinked receipt")
	}
	outsideRoot := t.TempDir()
	if err := os.Chmod(outsideRoot, 0o700); err != nil {
		t.Fatal("could not make the outside receipt directory private")
	}
	outsideAttempt := filepath.Join(outsideRoot, ".attempt-outside")
	if err := os.Mkdir(outsideAttempt, 0o700); err != nil {
		t.Fatal("could not create the outside attempt directory")
	}
	outsideReceipt := filepath.Join(outsideAttempt, "receipt.json")
	if err := os.WriteFile(outsideReceipt, receipt, 0o600); err != nil {
		t.Fatal("could not create the outside receipt")
	}
	symlinkAttempt := filepath.Join(root, ".attempt-parent-link")
	if err := os.Symlink(outsideAttempt, symlinkAttempt); err != nil {
		t.Fatal("could not create the symlinked attempt directory")
	}
	if got := actualCLIReadReceiptCapture(root, filepath.Join(symlinkAttempt, "receipt.json")); len(got) != 0 {
		t.Fatal("bounded capture followed a symlinked attempt directory outside its private root")
	}
	nestedAttempt := filepath.Join(root, "nested", ".attempt-nested")
	if err := os.MkdirAll(nestedAttempt, 0o700); err != nil {
		t.Fatal("could not create a nested attempt path")
	}
	if err := os.WriteFile(filepath.Join(nestedAttempt, "receipt.json"), receipt, 0o600); err != nil {
		t.Fatal("could not create a nested receipt")
	}
	if got := actualCLIReadReceiptCapture(root, filepath.Join(nestedAttempt, "receipt.json")); len(got) != 0 {
		t.Fatal("bounded capture accepted a nested attempt path")
	}
}

func TestActualCLIHistoricalUnresolvedIdentityUsesReadOnlySnapshot(t *testing.T) {
	historicalRoot, err := os.MkdirTemp("", "datapan-health-actual-cli-selector-")
	if err != nil {
		t.Fatal("could not create a private historical selector fixture")
	}
	defer os.RemoveAll(historicalRoot)
	if err := os.Chmod(historicalRoot, 0o700); err != nil {
		t.Fatal("could not make the historical selector fixture private")
	}
	operationID := strings.Repeat("d", 64)
	manifestSHA := strings.Repeat("a", 64)
	indexSHA := strings.Repeat("b", 64)
	registryRevision := strings.Repeat("c", 40)
	binding := OperationAttemptBinding{
		SourceID: "ecos", OperationID: operationID, RegistryRevision: registryRevision,
		ReleaseManifestSHA: manifestSHA, IndexSHA: indexSHA, ShardSHA: strings.Repeat("e", 64),
		GatusKey: "ecos_synthetic", ObservationPeriod: 4 * time.Hour,
	}
	writable, err := OpenOperationAttemptStore(filepath.Join(historicalRoot, "attempts"))
	if err != nil {
		t.Fatal("could not seed the historical selector attempt store")
	}
	startedAt := time.Now().UTC().Add(-time.Minute)
	claim, err := writable.BeginAttempt(binding, strings.Repeat("f", 64), startedAt, time.Minute)
	if err != nil {
		t.Fatal("could not seed the historical unresolved attempt")
	}
	if err := writable.FailAttempt(claim, startedAt.Add(time.Second)); err != nil {
		t.Fatal("could not transition the historical attempt to unknown")
	}
	statePath := writable.statePath(binding.SourceID, binding.OperationID)
	stateBefore, err := os.ReadFile(statePath)
	if err != nil {
		t.Fatal("could not snapshot the historical attempt bytes")
	}
	plan := PinnedOperationObservationPlan{
		binding: OperationObservationPlanBinding{ReleaseManifestSHA256: manifestSHA, IndexSHA256: indexSHA},
		state:   &operationPlanIndexState{},
	}
	selected := actualCLIHistoricalUnresolvedIdentity(t, historicalRoot,
		[]operationPlanPopulationIdentity{{SourceID: "ecos", OperationID: operationID, Protocol: "HTTP", InventoryUnknown: true}}, plan)
	stateAfter, err := os.ReadFile(statePath)
	if err != nil || !bytes.Equal(stateBefore, stateAfter) {
		t.Fatal("read-only identity selection changed the retained historical attempt bytes")
	}
	if selected.SourceID != "ecos" || selected.OperationID != operationID || selected.Protocol != "HTTP" || !selected.InventoryUnknown {
		t.Fatal("read-only identity selection returned a different historical unknown source scope")
	}
}

func TestActualCLIReceiptCaptureMatchesPlanProtocolAndIdentity(t *testing.T) {
	expected := OperationPlanProbeExpectation{
		AttemptID: "attempt-local-source-qa", SourceID: "ecos", OperationID: "synthetic-local-operation",
		Provider: "ecos", AdapterID: "ecos", Protocol: "REST",
	}
	receipt := operationPlanProbeReceipt{
		AttemptID: expected.AttemptID,
		Operation: operationPlanProbeOperation{
			SourceID: expected.SourceID, OperationID: expected.OperationID,
			Provider: expected.Provider, AdapterID: expected.AdapterID, Protocol: expected.Protocol,
		},
	}
	raw, err := json.Marshal(receipt)
	if err != nil {
		t.Fatal("could not encode the synthetic receipt protocol case")
	}
	capture := actualCLIChildCapture{stdout: append([]byte(nil), raw...), receipt: append([]byte(nil), raw...)}
	if !actualCLIReceiptCaptureMatchesExpectation(expected, capture) {
		t.Fatal("actual child receipt did not match its synthetic REST plan expectation")
	}
	mutations := []struct {
		name     string
		expected OperationPlanProbeExpectation
		receipt  operationPlanProbeReceipt
		stdout   []byte
	}{
		{name: "raw inventory protocol mismatch", expected: expected, receipt: func() operationPlanProbeReceipt { value := receipt; value.Operation.Protocol = "HTTP"; return value }(), stdout: raw},
		{name: "expectation protocol mismatch", expected: func() OperationPlanProbeExpectation { value := expected; value.Protocol = "SOAP"; return value }(), receipt: receipt, stdout: raw},
		{name: "operation identity mismatch", expected: expected, receipt: func() operationPlanProbeReceipt {
			value := receipt
			value.Operation.OperationID = "other-operation"
			return value
		}(), stdout: raw},
		{name: "attempt identity mismatch", expected: expected, receipt: func() operationPlanProbeReceipt { value := receipt; value.AttemptID = "other-attempt"; return value }(), stdout: raw},
		{name: "stdout receipt mismatch", expected: expected, receipt: receipt, stdout: []byte(`{"schema_version":"different"}`)},
	}
	for _, testCase := range mutations {
		t.Run(testCase.name, func(t *testing.T) {
			receiptRaw, marshalErr := json.Marshal(testCase.receipt)
			if marshalErr != nil {
				t.Fatal("could not encode a synthetic mismatch case")
			}
			candidate := actualCLIChildCapture{stdout: testCase.stdout, receipt: receiptRaw}
			if actualCLIReceiptCaptureMatchesExpectation(testCase.expected, candidate) {
				t.Fatal("actual child receipt capture accepted a mismatched protocol, identity, or byte stream")
			}
		})
	}
}

func TestActualCLIChildArgumentTokensMustMatchSourceAndOperation(t *testing.T) {
	const sourceID = "ecos"
	const operationID = "synthetic-local-operation"
	validCapture := actualCLIChildCapture{
		sourceSHA256: digest([]byte(sourceID)), operationSHA256: digest([]byte(operationID)),
	}
	testCases := []struct {
		name         string
		capture      actualCLIChildCapture
		captureFound bool
		want         bool
	}{
		{name: "exact source and operation", capture: validCapture, captureFound: true, want: true},
		{name: "missing capture", capture: validCapture, captureFound: false, want: false},
		{name: "missing source token", capture: actualCLIChildCapture{operationSHA256: validCapture.operationSHA256}, captureFound: true, want: false},
		{name: "wrong source token", capture: actualCLIChildCapture{sourceSHA256: digest([]byte("kosis")), operationSHA256: validCapture.operationSHA256}, captureFound: true, want: false},
		{name: "wrong operation token", capture: actualCLIChildCapture{sourceSHA256: validCapture.sourceSHA256, operationSHA256: digest([]byte("other-operation"))}, captureFound: true, want: false},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			got := actualCLIChildArgumentTokensMatch(testCase.capture, testCase.captureFound, sourceID, operationID)
			if got != testCase.want {
				t.Fatalf("source-qualified child argument check mismatch: got=%t want=%t", got, testCase.want)
			}
		})
	}
}

func TestActualCLIChildFailureRetentionIsBoundedPrivateAndRedacted(t *testing.T) {
	root := t.TempDir()
	if err := os.Chmod(root, 0o700); err != nil {
		t.Fatal("could not make the synthetic failure root private")
	}
	telemetry := &actualCLIInvocationTelemetry{retentionRoot: filepath.Join(root, "failure-evidence")}
	maxStdout := bytes.Repeat([]byte{'o'}, maxOperationPlanProbeReceiptBytes)
	maxStderr := bytes.Repeat([]byte{'e'}, maxOperationPlanProbeStderrBytes)
	maxReceipt := bytes.Repeat([]byte{'r'}, maxOperationPlanProbeReceiptBytes)
	var latestAttempt string
	for index := 0; index < actualCLIRecentCaptureLimit+5; index++ {
		latestAttempt = fmt.Sprintf("attempt-private-%d", index)
		capture := actualCLIChildCapture{
			attemptSHA256: digest([]byte(latestAttempt)), operationSHA256: digest([]byte("operation-private")),
			stdout: maxStdout, stderr: maxStderr, receipt: maxReceipt,
			elapsed: 17 * time.Millisecond, errorKind: "invoker_error", stderrClass: "unclassified_child_error",
		}
		telemetry.record(capture.elapsed, errors.New("sensitive diagnostic payload"), nil, int64(len(capture.stdout)), int64(len(capture.stderr)), capture.stderrClass, capture)
	}
	before := telemetry.snapshot()
	if before.Calls != actualCLIRecentCaptureLimit+5 || before.RecentCaptures != actualCLIRecentCaptureLimit || before.RecentCaptureBytes > actualCLIRecentCaptureByteLimit {
		t.Fatalf("private failure capture ring exceeded or missed its bound: calls=%d recent=%d bytes=%d byte_cap=%d", before.Calls, before.RecentCaptures, before.RecentCaptureBytes, actualCLIRecentCaptureByteLimit)
	}
	if telemetry.retainFailedCapture("attempt-private-0", 1, "unknown private stage", "unknown private category", "unknown private probe stage", "unknown private probe category") {
		t.Fatal("private failure capture retained an attempt that aged out of the bounded ring")
	}
	for index := actualCLIRecentCaptureLimit - 3; index < actualCLIRecentCaptureLimit+5; index++ {
		attemptID := fmt.Sprintf("attempt-private-%d", index)
		if !telemetry.retainFailedCapture(attemptID, uint64(index+1), "unknown private stage", "unknown private category", "unknown private probe stage", "unknown private probe category") {
			t.Fatalf("private failure capture did not retain bounded invocation %d", index)
		}
	}
	if telemetry.retainFailedCapture(latestAttempt, uint64(actualCLIRecentCaptureLimit+5), "unknown private stage", "unknown private category", "unknown private probe stage", "unknown private probe category") {
		t.Fatal("private failure capture exceeded its total retained invocation bound")
	}
	snapshot := telemetry.snapshot()
	if snapshot.RetainedFailures != actualCLIRetainedFailureLimit || snapshot.RetentionFailures != 2 || snapshot.RetentionBytes == 0 || snapshot.RetentionBytes > snapshot.RetentionByteLimit {
		t.Fatalf("private retention counters differ from bounded results: retained=%d failed=%d bytes=%d byte_cap=%d", snapshot.RetainedFailures, snapshot.RetentionFailures, snapshot.RetentionBytes, snapshot.RetentionByteLimit)
	}
	retentionRoot := telemetry.retentionRoot
	rootInfo, err := os.Lstat(retentionRoot)
	if err != nil || !rootInfo.IsDir() || rootInfo.Mode().Perm() != 0o700 {
		t.Fatal("private failure evidence directory is not mode 0700")
	}
	entries, err := os.ReadDir(retentionRoot)
	if err != nil || len(entries) != 4*actualCLIRetainedFailureLimit {
		t.Fatalf("private failure evidence has an unexpected bounded file count: files=%d", len(entries))
	}
	for _, entry := range entries {
		info, infoErr := entry.Info()
		if infoErr != nil || !info.Mode().IsRegular() || info.Mode().Perm() != 0o600 {
			t.Fatal("retained failure evidence file is not a regular mode-0600 file")
		}
	}
	metadataRaw, err := os.ReadFile(filepath.Join(retentionRoot, fmt.Sprintf("failure-%02d.json", actualCLIRetainedFailureLimit)))
	if err != nil {
		t.Fatal("private failure metadata could not be read")
	}
	var metadata actualCLIPrivateFailureMetadata
	if json.Unmarshal(metadataRaw, &metadata) != nil || metadata.AttemptTokenSHA256 != digest([]byte(latestAttempt)) || metadata.OperationTokenSHA256 != digest([]byte("operation-private")) || metadata.AttemptGeneration != uint64(actualCLIRecentCaptureLimit+5) || metadata.WorkerStage != "unavailable" || metadata.WorkerCategory != "unavailable" || metadata.ProbeStage != "unavailable" || metadata.ProbeCategory != "unavailable" {
		t.Fatal("private failure metadata did not preserve only bounded hashes and allowlisted codes")
	}
	for _, sensitive := range []string{latestAttempt, "operation-private", "unknown private", "sensitive diagnostic payload"} {
		if bytes.Contains(metadataRaw, []byte(sensitive)) {
			t.Fatal("private failure metadata exposed an unredacted value")
		}
	}
}

// actualCLIWindowDrainRecoverySmoke seeds valid same-policy quota ledgers in a
// prior window with a live synthetic lease, then exercises the production
// worker's no-dispatch deferral and 30-second retry using the actual CLI child.
// The injected lease affects only this closed local fixture and is released
// through the durable quota API before retry; it creates no provider request.
func actualCLIWindowDrainRecoverySmoke(t *testing.T, worker *OperationPlanWorker, attempts *OperationAttemptStore, quotas *OperationQuotaAuthority, history *OperationHistoryStore, identities []operationPlanPopulationIdentity, metricsURL, caPath string, children *actualCLIInvocationTelemetry, monitor *actualCLIContainerMonitor) {
	t.Helper()
	identity, found := actualCLISmokeIdentity(identities, actualCLIGovRESTTypedSuccess, "REST", nil)
	if !found {
		t.Fatal("actual CLI recovery case is not present in the pinned Gov identity set")
	}
	target, found := worker.targets[operationReadModelIdentityKey(identity.SourceID, identity.OperationID)]
	if !found || len(target.Record.QuotaPolicies) < 1 || len(target.Record.QuotaPolicies) > maxOperationQuotaScopesPerCall {
		t.Fatal("actual CLI recovery case has no bounded bound quota scopes")
	}
	baseline := actualCLIProviderMetrics(t, metricsURL, caPath)
	if baseline["requests"] != 0 || baseline["unique"] != 0 || baseline["duplicates"] != 0 || baseline["invalid"] != 0 {
		t.Fatalf("actual CLI recovery fixture provider was not idle before the controlled drain: requests=%d unique=%d duplicates=%d invalid=%d", baseline["requests"], baseline["unique"], baseline["duplicates"], baseline["invalid"])
	}

	seededAt := time.Now().UTC()
	seedID := "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
	seedExpiry := seededAt.Add(time.Minute)
	seededClaims := make([]OperationQuotaClaim, 0, len(target.Record.QuotaPolicies))
	for _, policy := range target.Record.QuotaPolicies {
		state := operationQuotaState{
			SchemaVersion: OperationQuotaStateSchemaVersion,
			ScopeSHA256:   policy.ScopeSHA256,
			PolicySHA256:  operationQuotaPolicyDigest(policy),
			WindowStarted: seededAt.Truncate(policy.Window).Add(-policy.Window),
			RequestsUsed:  1,
			LastClaimAt:   seededAt.Add(-time.Second),
			Generation:    1,
			UpdatedAt:     seededAt.Add(-time.Second),
			Active:        map[string]operationQuotaLease{seedID: {Generation: 1, ExpiresAt: seedExpiry}},
		}
		if err := writeOperationQuotaState(quotas.statePath(policy.ScopeSHA256), state); err != nil {
			t.Fatal("could not seed the exact bound policy with one live prior-window fixture lease")
		}
		seededClaims = append(seededClaims, OperationQuotaClaim{ScopeSHA256: policy.ScopeSHA256, AttemptID: seedID, Generation: 1, ExpiresAt: seedExpiry})
	}

	deferred, err := worker.ExecuteOne(context.Background(), identity.SourceID, identity.OperationID, time.Now().UTC())
	if err != nil || deferred.AttemptState != "deferred" || deferred.ExecutionBlockReason != operationAttemptReasonQuotaWindowDrain || deferred.RequestStarted {
		t.Fatalf("actual CLI worker did not record the seeded window drain before child dispatch: state=%s block=%s request_started=%t worker_error=%t", deferred.AttemptState, deferred.ExecutionBlockReason, deferred.RequestStarted, err != nil)
	}
	storedDefer, found, err := attempts.Latest(identity.SourceID, identity.OperationID)
	if err != nil || !found || storedDefer.AttemptID != deferred.AttemptID || storedDefer.Generation != deferred.Generation || storedDefer.State != "deferred" || storedDefer.BlockReason != operationAttemptReasonQuotaWindowDrain || storedDefer.DeferredStage != operationAttemptDeferredStageQuota || storedDefer.DeferredCategory != operationAttemptDeferredCategoryWindow || storedDefer.RequestStarted == nil || *storedDefer.RequestStarted || storedDefer.ReceiptValidated || storedDefer.ReceiptSHA256 != "" || storedDefer.Result != nil || storedDefer.DeliveryState != "not_ready" {
		t.Fatal("actual CLI worker did not persist the exact no-request retry marker")
	}
	if usage, usageErr := history.Usage(context.Background()); usageErr != nil || usage.RecordCount != 0 || usage.ReservationCount != 0 {
		t.Fatalf("actual CLI window drain retained a receipt or history reservation: records=%d reservations=%d", usage.RecordCount, usage.ReservationCount)
	}
	afterDefer := actualCLIProviderMetrics(t, metricsURL, caPath)
	if afterDefer["requests"] != 0 || afterDefer["unique"] != 0 || afterDefer["duplicates"] != 0 || afterDefer["invalid"] != 0 {
		t.Fatalf("actual CLI window drain dispatched a provider request: requests=%d unique=%d duplicates=%d invalid=%d", afterDefer["requests"], afterDefer["unique"], afterDefer["duplicates"], afterDefer["invalid"])
	}

	if err := quotas.ReleaseMany(seededClaims, time.Now().UTC()); err != nil {
		t.Fatal("could not release the local seeded quota leases through the durable authority")
	}
	retryAt := storedDefer.FinishedAt.Add(operationAttemptDeferredRetryDelay)
	if wait := time.Until(retryAt); wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-t.Context().Done():
			t.Fatal("actual CLI recovery smoke was canceled before the persisted retry boundary")
		}
	}

	recovered, err := worker.ExecuteOne(context.Background(), identity.SourceID, identity.OperationID, time.Now().UTC())
	if err != nil || recovered.AttemptState != "observed" || !recovered.RequestStarted || recovered.AttemptID == deferred.AttemptID || recovered.Generation <= deferred.Generation {
		t.Fatalf("actual CLI did not complete exactly one fresh child after the persisted cooldown: state=%s generation=%d request_started=%t worker_error=%t", recovered.AttemptState, recovered.Generation, recovered.RequestStarted, err != nil)
	}
	latest, found, err := attempts.Latest(identity.SourceID, identity.OperationID)
	if err != nil || !found || latest.AttemptID != recovered.AttemptID || latest.Generation != recovered.Generation || latest.State != "observed" || !latest.ReceiptValidated || latest.Result == nil || latest.Result.State != "healthy" || latest.Result.Category != "healthy" || latest.DeliveryState == "not_applicable" {
		t.Fatal("actual CLI recovery did not persist the validated typed-success receipt")
	}
	summary, summaryErr := actualCLIHistoricalAttemptSummary(attempts, []operationPlanPopulationIdentity{identity}, history)
	if summaryErr != nil || summary.Identities != 1 || summary.Attempts != 2 || summary.Deferred != 1 || summary.WindowDrainDeferred != 1 || summary.RecoveredDeferrals != 1 || summary.UnresolvedDeferrals != 0 || summary.UnclassifiedDeferred != 0 || summary.InvalidDeferred != 0 || summary.HistoryMatches != 0 {
		t.Fatalf("actual CLI recovery did not reconcile the deferred generation to the later receipt without matching history: deferred=%d recovered=%d unresolved=%d unclassified=%d invalid=%d history_matches=%d code=%v", summary.Deferred, summary.RecoveredDeferrals, summary.UnresolvedDeferrals, summary.UnclassifiedDeferred, summary.InvalidDeferred, summary.HistoryMatches, summaryErr)
	}
	usage, err := history.Usage(context.Background())
	if err != nil || usage.RecordCount != 1 || usage.ReservationCount != 0 {
		t.Fatalf("actual CLI recovery did not produce exactly one durable receipt: records=%d reservations=%d", usage.RecordCount, usage.ReservationCount)
	}
	if err := worker.DeliverOne(context.Background(), identity.SourceID, identity.OperationID, latest.AttemptID, latest.Generation, time.Now().UTC(), time.Minute); err != nil {
		t.Fatal("pinned native Gatus did not accept the recovered actual CLI receipt")
	}
	latest, found, err = attempts.Latest(identity.SourceID, identity.OperationID)
	if err != nil || !found || latest.DeliveryState != "readback_verified" || latest.GatusReceivedAt.IsZero() {
		t.Fatal("native Gatus exact-key readback was not persisted for the recovered actual CLI receipt")
	}
	metrics := actualCLIProviderMetrics(t, metricsURL, caPath)
	if metrics["requests"] != 1 || metrics["unique"] != 1 || metrics["duplicates"] != 0 || metrics["invalid"] != 0 || metrics["rest_get"] != 1 || metrics["status_2xx"] != 1 || metrics["allowed_routes"] != len(identities) {
		t.Fatalf("actual CLI quota-window recovery did not issue exactly one unique synthetic request: requests=%d unique=%d duplicates=%d invalid=%d rest=%d status_2xx=%d allowed=%d", metrics["requests"], metrics["unique"], metrics["duplicates"], metrics["invalid"], metrics["rest_get"], metrics["status_2xx"], metrics["allowed_routes"])
	}
	memory := monitor.Snapshot()
	if code := actualCLIExactCapacitySnapshotFailure(memory); code != "" {
		t.Fatalf("actual CLI recovery capacity snapshot failed: code=%s", code)
	}
	child := children.snapshot()
	if child.Calls != 1 || child.ContextTimeout != 0 || child.ExitErrors != 0 || child.OtherErrors != 0 {
		t.Fatalf("actual CLI recovery executed an unexpected number of clean children: calls=%d timeouts=%d exit_errors=%d other_errors=%d", child.Calls, child.ContextTimeout, child.ExitErrors, child.OtherErrors)
	}
	t.Logf("actual CLI window-drain recovery source-QA passed: deferred_attempts=1 recovered_attempts=1 unresolved_deferrals=0 seeded_quota_scopes=%d provider_requests=%d provider_unique=%d provider_duplicates=%d actual_cli_children=%d actual_cli_child_max=%s durable_receipts=%d gatus_readbacks=1 external_provider_destinations=0 cli_peak_bytes=%d cli_current_bytes=%d cli_memory_limit_bytes=%d cli_memory_source=%s cli_peak_exact=%t cli_oom_events=%d cli_oom_kill_events=%d", len(seededClaims), metrics["requests"], metrics["unique"], metrics["duplicates"], child.Calls, child.MaxElapsed.Round(time.Millisecond), usage.RecordCount, memory.PeakBytes, memory.CurrentBytes, memory.LimitBytes, memory.Source, memory.ExactPeak, memory.OOMEvents, memory.OOMKillEvents)
}

// actualCLIDiagnosticPopulation runs a bounded sample through the same
// production scheduler, worker, runner, local provider, durable stores, and
// native Gatus adapter as full mode. It records aggregate failure-stage data
// for diagnosis only and deliberately makes no fleet-readiness or full-set
// acceptance claim.
func actualCLIDiagnosticPopulation(t *testing.T, worker *OperationPlanWorker, attempts *OperationAttemptStore, history *OperationHistoryStore, identities []operationPlanPopulationIdentity, metricsURL, caPath string, children *actualCLIInvocationTelemetry, monitor *actualCLIContainerMonitor) {
	t.Helper()
	const concurrency = 8
	scheduler, err := NewOperationPlanScheduler(OperationPlanSchedulerConfig{
		Worker: worker, MaxConcurrent: concurrency, MaxStartsPerPass: concurrency, MaxDeliveriesPerPass: concurrency,
		CandidateScanPerPass: operationPlanSchedulerMaximumScanBudget, DeliveryLease: time.Minute,
	})
	if err != nil {
		t.Fatal("bounded actual-CLI diagnostic could not create the production scheduler")
	}
	preflight := scheduler.Status(time.Now().UTC())
	if !preflight.CapacityFeasible || preflight.AdmittedOperations != len(identities) || preflight.RequiredConcurrency > concurrency {
		t.Fatalf("bounded actual-CLI diagnostic capacity preflight failed: feasible=%t required_concurrency=%d max_concurrent=%d admitted=%d expected=%d", preflight.CapacityFeasible, preflight.RequiredConcurrency, concurrency, preflight.AdmittedOperations, len(identities))
	}
	t.Logf("actual CLI bounded diagnostic started: task_limit=%d max_concurrent=%d full_fixture_identities=%d capacity_feasible=true", actualCLIDiagnosticTaskLimit, concurrency, len(identities))

	controllerCtx, cancel := context.WithTimeout(context.Background(), actualCLIDiagnosticTimeout)
	defer cancel()
	startedAt := time.Now().UTC()
	lastProgressAt := time.Now()
	status := preflight
	completed := false
	for controllerCtx.Err() == nil {
		if status.ExecutionTasksStartedSinceStart < actualCLIDiagnosticTaskLimit {
			if err := scheduler.ProcessDue(controllerCtx, time.Now().UTC()); err != nil {
				scheduler.Wait()
				t.Fatalf("bounded actual-CLI diagnostic scheduler pass failed safely: %v", err)
			}
		}
		status = scheduler.Status(time.Now().UTC())
		if time.Since(lastProgressAt) >= 30*time.Second {
			usage, _ := history.Usage(context.Background())
			t.Logf("actual CLI bounded diagnostic progress: tasks=%d starts=%d observations=%d deferred=%d readbacks=%d not_applicable=%d active=%d execution_failures=%d delivery_failures=%d failure_stages=%s failure_categories=%s receipt_records=%d elapsed=%s", status.ExecutionTasksStartedSinceStart, status.RequestStartsSinceStart, status.ObservationsSinceStart, status.DeferredSinceStart, status.ReadbacksSinceStart, status.NotApplicableSinceStart, status.ActiveWork, status.ExecutionFailuresSinceStart, status.DeliveryFailuresSinceStart, actualCLIDiagnosticCounterMap(status.failureStageCounts, validOperationPlanWorkerFailureStage), actualCLIDiagnosticCounterMap(status.failureCategoryCounts, validOperationPlanWorkerFailureCategory), usage.RecordCount, time.Since(startedAt).Round(time.Second))
			lastProgressAt = time.Now()
		}
		if status.ExecutionTasksStartedSinceStart >= actualCLIDiagnosticTaskLimit && status.ActiveWork == 0 {
			completed = true
			break
		}
		timer := time.NewTimer(operationPlanSchedulerPassInterval)
		select {
		case <-controllerCtx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}
	if !completed {
		cancel()
		scheduler.Wait()
		status = scheduler.Status(time.Now().UTC())
		t.Fatalf("bounded actual-CLI diagnostic did not drain within its controller bound: tasks=%d starts=%d observations=%d deferred=%d active=%d execution_failures=%d delivery_failures=%d", status.ExecutionTasksStartedSinceStart, status.RequestStartsSinceStart, status.ObservationsSinceStart, status.DeferredSinceStart, status.ActiveWork, status.ExecutionFailuresSinceStart, status.DeliveryFailuresSinceStart)
	}
	scheduler.Wait()
	status = scheduler.Status(time.Now().UTC())
	usage, err := history.Usage(context.Background())
	if err != nil {
		t.Fatal("bounded actual-CLI diagnostic could not read aggregate durable-history usage")
	}
	rows, err := attempts.SnapshotReadModelAttempts()
	if err != nil {
		t.Fatal("bounded actual-CLI diagnostic could not read aggregate attempt states")
	}
	states := map[string]int{}
	for _, row := range rows {
		states[row.AttemptState]++
	}
	metrics := actualCLIProviderMetrics(t, metricsURL, caPath)
	memory := monitor.Snapshot()
	childSnapshot := children.snapshot()
	t.Logf("actual CLI bounded diagnostic completed (not fleet acceptance): full_fixture_identities=%d task_limit=%d tasks=%d starts=%d observations=%d deferred=%d execution_failures=%d delivery_failures=%d failure_stages=%s failure_categories=%s last_error_stage=%s last_error_category=%s readbacks=%d not_applicable=%d active=%d receipt_records=%d history_bytes=%d attempt_state_observed=%d attempt_state_deferred=%d attempt_state_unknown=%d provider_requests=%d provider_unique=%d provider_duplicates=%d provider_invalid=%d provider_rest_get=%d provider_soap_post=%d provider_status_2xx=%d provider_status_503=%d child_calls=%d child_total=%s child_max=%s child_context_timeouts=%d child_exit_errors=%d child_other_errors=%d child_stdout_bytes=%d child_stderr_bytes=%d cli_peak_bytes=%d cli_current_bytes=%d cli_memory_limit_bytes=%d cli_memory_source=%s cli_peak_exact=%t cli_oom_events=%d cli_oom_kill_events=%d cli_memory_samples=%d cli_memory_read_errors=%d elapsed=%s", len(identities), actualCLIDiagnosticTaskLimit, status.ExecutionTasksStartedSinceStart, status.RequestStartsSinceStart, status.ObservationsSinceStart, status.DeferredSinceStart, status.ExecutionFailuresSinceStart, status.DeliveryFailuresSinceStart, actualCLIDiagnosticCounterMap(status.failureStageCounts, validOperationPlanWorkerFailureStage), actualCLIDiagnosticCounterMap(status.failureCategoryCounts, validOperationPlanWorkerFailureCategory), status.LastErrorStage, status.lastErrorCategory, status.ReadbacksSinceStart, status.NotApplicableSinceStart, status.ActiveWork, usage.RecordCount, usage.UsedBytes, states["observed"], states["deferred"], states["unknown"], metrics["requests"], metrics["unique"], metrics["duplicates"], metrics["invalid"], metrics["rest_get"], metrics["soap_post"], metrics["status_2xx"], metrics["status_503"], childSnapshot.Calls, childSnapshot.TotalElapsed.Round(time.Millisecond), childSnapshot.MaxElapsed.Round(time.Millisecond), childSnapshot.ContextTimeout, childSnapshot.ExitErrors, childSnapshot.OtherErrors, childSnapshot.StdoutBytes, childSnapshot.StderrBytes, memory.PeakBytes, memory.CurrentBytes, memory.LimitBytes, memory.Source, memory.ExactPeak, memory.OOMEvents, memory.OOMKillEvents, memory.Samples, memory.ReadErrors, time.Since(startedAt).Round(time.Second))
}

func actualCLIDiagnosticCounterMap(counts map[string]uint64, allowed func(string) bool) string {
	if len(counts) == 0 {
		return "none"
	}
	keys := make([]string, 0, len(counts))
	for key := range counts {
		if allowed == nil || allowed(key) {
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)
	var result strings.Builder
	for i, key := range keys {
		if i > 0 {
			result.WriteByte(',')
		}
		result.WriteString(key)
		result.WriteByte('=')
		result.WriteString(strconv.FormatUint(counts[key], 10))
	}
	if result.Len() == 0 {
		return "none"
	}
	return result.String()
}

func stageActualCLITrustedRegistryProjection(t *testing.T, planRoot string, plan PinnedOperationObservationPlan) actualCLIProjectionMeasurements {
	t.Helper()
	if plan.state == nil || !plan.state.verified || filepath.Clean(plan.state.root) != filepath.Clean(planRoot) {
		t.Fatal("actual CLI trusted projection requires the verified pinned plan root")
	}
	manifestPath := filepath.Join(planRoot, filepath.FromSlash(plan.binding.ReleaseManifestPath))
	manifestRaw, err := os.ReadFile(manifestPath)
	if err != nil || int64(len(manifestRaw)) != plan.binding.ReleaseManifestBytes || digest(manifestRaw) != plan.binding.ReleaseManifestSHA256 {
		t.Fatal("actual CLI release manifest is not the exact manifest bound by the loaded plan")
	}
	var manifest actualCLIReleaseManifest
	if json.Unmarshal(manifestRaw, &manifest) != nil || manifest.SchemaVersion != "datapan.release-manifest.v1" || manifest.ArtifactCount != len(manifest.Artifacts) || manifest.SourceRegistry != "data/data-go-kr.registry.json" {
		t.Fatal("actual CLI release manifest does not bind the expected Registry source artifact")
	}
	registrySHA := ""
	var boundArtifactBytes int64
	for _, artifact := range manifest.Artifacts {
		if artifact.Bytes <= 0 || !sha256Pattern.MatchString(artifact.SHA256) {
			t.Fatal("actual CLI release manifest has an invalid artifact entry")
		}
		if artifact.Path == manifest.SourceRegistry {
			registrySHA = artifact.SHA256
			continue
		}
		boundArtifactBytes += artifact.Bytes
	}
	if !strings.EqualFold(registrySHA, plan.state.manifest[manifest.SourceRegistry].SHA256) || boundArtifactBytes <= 0 {
		t.Fatal("actual CLI release manifest source Registry digest differs from the pinned plan")
	}
	verified := true
	manifestSHA := digest(manifestRaw)
	datasetManifestSHA := digest([]byte("synthetic local actual-CLI source-QA distribution manifest:" + plan.RegistryRevision()))
	provenanceRaw, err := json.Marshal(struct {
		SchemaVersion            string `json:"schema_version"`
		InstalledAt              string `json:"installed_at"`
		Provider                 string `json:"provider"`
		RegistryPath             string `json:"registry_path"`
		RegistrySHA256           string `json:"registry_sha256"`
		ReleaseTag               string `json:"release_tag"`
		AssetURL                 string `json:"asset_url"`
		PinMode                  string `json:"pin_mode"`
		SourceMode               string `json:"source_mode"`
		ReleaseDir               string `json:"release_dir"`
		ReleaseManifestPath      string `json:"release_manifest"`
		ReleaseManifestSHA256    string `json:"release_manifest_sha256"`
		ManifestRegistryVerified *bool  `json:"manifest_registry_verified"`
		Distribution             string `json:"distribution"`
		DatasetID                string `json:"dataset_id"`
		DatasetRevision          string `json:"dataset_revision"`
		DatasetManifestURL       string `json:"dataset_manifest_url"`
		DatasetManifestSHA256    string `json:"dataset_manifest_sha256"`
	}{
		SchemaVersion: "datapan.registry-install.v1", InstalledAt: "2026-10-10T00:00:00Z", Provider: "datapan-registry",
		RegistryPath: ".datapan/data-go-kr.registry.json", RegistrySHA256: registrySHA, ReleaseTag: plan.RegistryRevision(),
		AssetURL: "synthetic-local-source-qa-only", PinMode: "pinned", SourceMode: "default_installed",
		ReleaseDir: ".datapan/release", ReleaseManifestPath: ".datapan/release/manifest.json", ReleaseManifestSHA256: manifestSHA,
		ManifestRegistryVerified: &verified, Distribution: "huggingface_dataset", DatasetID: "StatPan/datapan-registry",
		DatasetRevision: plan.RegistryRevision(), DatasetManifestURL: "synthetic-local-source-qa-only",
		DatasetManifestSHA256: datasetManifestSHA,
	})
	if err != nil || len(provenanceRaw) == 0 || len(provenanceRaw) > 64<<10 {
		t.Fatal("actual CLI synthetic install provenance could not be encoded within its source bound")
	}
	defaultManifestPath := filepath.Join(planRoot, ".datapan", "release", "manifest.json")
	provenancePath := filepath.Join(planRoot, ".datapan", "registry-install.json")
	if err := os.MkdirAll(filepath.Dir(defaultManifestPath), 0o700); err != nil {
		t.Fatal("actual CLI synthetic release directory could not be staged")
	}
	if err := os.WriteFile(defaultManifestPath, manifestRaw, 0o400); err != nil {
		t.Fatal("actual CLI synthetic default release manifest could not be staged")
	}
	if err := os.WriteFile(provenancePath, provenanceRaw, 0o400); err != nil {
		t.Fatal("actual CLI synthetic install provenance could not be staged")
	}
	if err := os.Chmod(defaultManifestPath, 0o400); err != nil {
		t.Fatal("actual CLI synthetic release manifest did not retain its read-only mode")
	}
	var physicalBytes int64
	err = filepath.WalkDir(planRoot, func(path string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if entry.Type()&os.ModeSymlink != 0 {
			return errors.New("actual CLI projection contains a symbolic link")
		}
		if !entry.IsDir() {
			info, err := entry.Info()
			if err != nil || !info.Mode().IsRegular() {
				return errors.New("actual CLI projection contains a non-regular file")
			}
			physicalBytes += info.Size()
		}
		return nil
	})
	if err != nil || physicalBytes < int64(len(manifestRaw)+len(provenanceRaw)) {
		t.Fatal("actual CLI projection physical-byte inventory failed")
	}
	return actualCLIProjectionMeasurements{BoundArtifactBytes: boundArtifactBytes, ManifestBytes: int64(len(manifestRaw)), PhysicalBytes: physicalBytes, ManifestArtifactCount: len(manifest.Artifacts)}
}

func actualCLIRejectsMissingInstallEvidence(t *testing.T, worker *OperationPlanWorker, identities []operationPlanPopulationIdentity, planRoot, metricsURL, caPath string) {
	t.Helper()
	runner, ok := worker.runner.(*OperationPlanProbeRunner)
	if !ok || filepath.Clean(runner.workingDirectory) != filepath.Clean(planRoot) {
		t.Fatal("actual CLI install-evidence check has no production runner bound to the mounted plan root")
	}
	used := map[string]struct{}{
		actualCLIGovRESTObservationOK: {}, actualCLIGovRESTObservation503: {}, actualCLIGovSOAPObservationOK: {}, actualCLIGovSOAPObservation503: {},
		actualCLIGovRESTTypedSuccess: {}, actualCLIGovRESTTypedFailure: {}, actualCLIGovSOAPTypedSuccess: {}, actualCLIGovSOAPTypedFailure: {},
	}
	selected := make([]operationPlanPopulationIdentity, 0, 2)
	for _, identity := range identities {
		if _, smokeID := used[identity.OperationID]; smokeID {
			continue
		}
		selected = append(selected, identity)
		if len(selected) == 2 {
			break
		}
	}
	if len(selected) != 2 {
		t.Fatal("actual CLI install-evidence checks could not select two non-smoke identities")
	}
	before := actualCLIProviderMetrics(t, metricsURL, caPath)
	if before["requests"] != 0 {
		t.Fatal("actual CLI install-evidence checks require a fresh provider with zero prior requests")
	}
	provenancePath := filepath.Join(planRoot, ".datapan", "registry-install.json")
	manifestPath := filepath.Join(planRoot, ".datapan", "release", "manifest.json")
	for index, item := range []struct {
		name string
		path string
		bad  []byte
	}{
		{name: "missing provenance", path: provenancePath},
		{name: "wrong manifest digest", path: manifestPath, bad: []byte("{}\n")},
	} {
		backup := item.path + ".health-source-qa-backup"
		if _, err := os.Lstat(backup); err == nil || !os.IsNotExist(err) {
			t.Fatal("actual CLI install-evidence backup path already exists")
		}
		if err := os.Rename(item.path, backup); err != nil {
			t.Fatalf("could not prepare the %s negative check", item.name)
		}
		if len(item.bad) != 0 {
			if err := os.WriteFile(item.path, item.bad, 0o400); err != nil {
				_ = os.Rename(backup, item.path)
				t.Fatalf("could not stage the %s negative input", item.name)
			}
		}
		target := worker.targets[operationReadModelIdentityKey(selected[index].SourceID, selected[index].OperationID)]
		attemptID, err := NewOperationPlanProbeAttemptID()
		started := time.Now().UTC()
		var expected OperationPlanProbeExpectation
		if err == nil {
			expected, err = operationPlanProbeExpected(worker.runtime.Plan, target.Record, target.ShardSHA256, attemptID, worker.lock, worker.arch, started)
		}
		if err == nil {
			_, exitCode, runErr := runner.Run(context.Background(), expected, started.Add(10*time.Second))
			if runErr == nil || exitCode == 0 {
				err = errors.New("CLI accepted missing or mismatched installed Registry evidence")
			}
		}
		restoreErr := os.Remove(item.path)
		if len(item.bad) == 0 {
			restoreErr = nil
		}
		if renameErr := os.Rename(backup, item.path); restoreErr == nil {
			restoreErr = renameErr
		}
		if restoreErr != nil {
			t.Fatalf("could not restore the immutable installed input after %s: %v", item.name, restoreErr)
		}
		if err != nil {
			t.Fatalf("actual CLI did not fail closed for %s: %v", item.name, err)
		}
	}
	after := actualCLIProviderMetrics(t, metricsURL, caPath)
	if after["requests"] != 0 || after["invalid"] != 0 {
		t.Fatal("actual CLI reached the synthetic provider without valid installed provenance and manifest binding")
	}
	t.Logf("actual CLI install evidence gates passed: missing_provenance_rejected=1 wrong_manifest_digest_rejected=1 provider_requests=0")
}

func actualCLIInput(t *testing.T) (sourceRoot, revision, binaryPath, binarySHA, buildGoVersion string) {
	t.Helper()
	sourceRoot = strings.TrimSpace(os.Getenv("HEALTH_OPERATION_ACTUAL_CLI_SOURCE"))
	if !filepath.IsAbs(sourceRoot) {
		t.Fatal("HEALTH_OPERATION_ACTUAL_CLI_SOURCE must name the exact clean CLI source checkout")
	}
	output, err := exec.Command("git", "-C", sourceRoot, "rev-parse", "HEAD").Output()
	if err != nil {
		t.Fatal("could not verify the CLI source revision")
	}
	revision = strings.TrimSpace(string(output))
	if revision != actualCLIExpectedSourceRevision {
		t.Fatalf("CLI source revision is not the merged source pin: got=%s expected=%s", revision, actualCLIExpectedSourceRevision)
	}
	status, err := exec.Command("git", "-C", sourceRoot, "status", "--porcelain", "--untracked-files=all").Output()
	if err != nil || len(status) != 0 {
		t.Fatal("CLI source checkout must be clean so the source revision identifies the compiled code")
	}
	goVersionOutput, err := exec.Command("go", "version").Output()
	if err != nil {
		t.Fatal("could not identify the Go toolchain used for source QA")
	}
	buildGoVersion = strings.TrimSpace(string(goVersionOutput))
	if buildGoVersion != actualCLIExpectedGoBuildVersion {
		t.Fatalf("actual CLI source-QA Go toolchain differs from its reviewed binary pin: got=%q expected=%q", buildGoVersion, actualCLIExpectedGoBuildVersion)
	}
	binaryPath = filepath.Join(t.TempDir(), "datapan-amd64")
	build := exec.Command("go", "build", "-trimpath", "-buildvcs=false", "-ldflags", "-X github.com/StatPan/datapan-cli/internal/cli.version="+actualCLIExpectedVersion, "-o", binaryPath, "./cmd/datapan")
	build.Dir = sourceRoot
	build.Env = offlineGoBuildEnv()
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("could not build the exact CLI source for local source QA (exit=%v, output_bytes=%d)", err, len(output))
	}
	info, err := os.Stat(binaryPath)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o111 == 0 {
		t.Fatal("actual CLI source-QA binary is missing or not executable")
	}
	binaryBytes, err := os.ReadFile(binaryPath)
	if err != nil || len(binaryBytes) == 0 {
		t.Fatal("could not read the actual CLI binary identity")
	}
	sum := sha256.Sum256(binaryBytes)
	binarySHA = hex.EncodeToString(sum[:])
	if binarySHA != actualCLIExpectedBinarySHA256 {
		t.Fatalf("fresh build from the exact merged CLI source differs from the reviewed source-QA binary pin: got=%s expected=%s", binarySHA, actualCLIExpectedBinarySHA256)
	}
	if supplied := strings.TrimSpace(os.Getenv("HEALTH_OPERATION_ACTUAL_CLI_BINARY")); supplied != "" {
		if !filepath.IsAbs(supplied) {
			t.Fatal("HEALTH_OPERATION_ACTUAL_CLI_BINARY must be an absolute path")
		}
		suppliedBytes, readErr := os.ReadFile(supplied)
		suppliedSHA := sha256.Sum256(suppliedBytes)
		if readErr != nil || len(suppliedBytes) == 0 || hex.EncodeToString(suppliedSHA[:]) != binarySHA {
			t.Fatal("supplied CLI source-QA binary does not match a fresh build from the exact pinned source")
		}
	}
	if expected := strings.TrimSpace(os.Getenv("HEALTH_OPERATION_ACTUAL_CLI_BINARY_SHA256")); expected != "" && !strings.EqualFold(expected, binarySHA) {
		t.Fatalf("fresh exact-source CLI binary digest differs from its explicit source-QA pin: got=%s expected=%s", binarySHA, expected)
	}
	versionOutput, err := exec.Command(binaryPath, "version", "--json").Output()
	if err != nil {
		t.Fatal("actual CLI binary did not report its local source-QA version")
	}
	var versionInfo struct {
		Version string `json:"version"`
	}
	if json.Unmarshal(versionOutput, &versionInfo) != nil || versionInfo.Version != actualCLIExpectedVersion {
		t.Fatal("actual CLI binary version does not match the test-only locked version")
	}
	return sourceRoot, revision, binaryPath, binarySHA, buildGoVersion
}

func buildActualCLIProvider(t *testing.T, root string, identities []operationPlanPopulationIdentity, delayedOperationID string) (binaryPath, caPath, certificatePath, keyPath, routesPath string) {
	t.Helper()
	binaryPath = filepath.Join(root, "actual-cli-provider")
	command := exec.Command("go", "build", "-trimpath", "-buildvcs=false", "-o", binaryPath, "./internal/health/testdata/actual-cli-provider")
	command.Dir = "../.."
	command.Env = offlineGoBuildEnv()
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("could not build the synthetic no-egress provider (exit=%v, output_bytes=%d)", err, len(output))
	}
	if err := os.Chmod(binaryPath, 0o755); err != nil {
		t.Fatal("could not mark the synthetic provider executable")
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal("could not generate an ephemeral local provider certificate key")
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 120))
	if err != nil {
		t.Fatal("could not generate an ephemeral local certificate serial")
	}
	certificate := &x509.Certificate{
		SerialNumber: serial, Subject: pkix.Name{CommonName: "Synthetic Health fixture"},
		NotBefore: time.Now().Add(-5 * time.Minute), NotAfter: time.Now().Add(24 * time.Hour),
		KeyUsage:    x509.KeyUsageDigitalSignature | x509.KeyUsageKeyEncipherment | x509.KeyUsageCertSign,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}, BasicConstraintsValid: true, IsCA: true,
		IPAddresses: []net.IP{net.ParseIP(actualCLIProviderIP), net.ParseIP("127.0.0.1")},
	}
	certificateDER, err := x509.CreateCertificate(rand.Reader, certificate, certificate, &key.PublicKey, key)
	if err != nil {
		t.Fatal("could not create an ephemeral local provider certificate")
	}
	certificatePEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certificateDER})
	privateKeyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		t.Fatal("could not encode the ephemeral local provider key")
	}
	privateKeyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: privateKeyDER})
	caPath = filepath.Join(root, "provider-ca.pem")
	certificatePath = filepath.Join(root, "provider-server.pem")
	keyPath = filepath.Join(root, "provider-server.key")
	for path, data := range map[string][]byte{caPath: certificatePEM, certificatePath: certificatePEM, keyPath: privateKeyPEM} {
		mode := os.FileMode(0o444)
		if path == keyPath {
			mode = 0o400
		}
		if err := os.WriteFile(path, data, mode); err != nil {
			t.Fatal("could not stage ephemeral local provider certificate material")
		}
	}
	if len(identities) != 12945 {
		t.Fatal("synthetic provider route allowlist requires the full manifest-derived identity set")
	}
	routes := make([]actualCLIProviderRoute, 0, len(identities))
	for _, identity := range identities {
		protocol := "REST"
		if identity.SourceID == "data_go_kr" && identity.Protocol == "SOAP" {
			protocol = "SOAP"
		}
		route := actualCLIProviderRoute{SourceID: identity.SourceID, OperationID: identity.OperationID, Protocol: protocol}
		if identity.SourceID == "data_go_kr" && identity.OperationID == delayedOperationID {
			route.ResponseDelaySeconds = 30
		}
		routes = append(routes, route)
	}
	sort.Slice(routes, func(left, right int) bool {
		if routes[left].SourceID != routes[right].SourceID {
			return routes[left].SourceID < routes[right].SourceID
		}
		return routes[left].OperationID < routes[right].OperationID
	})
	routesRaw, err := json.Marshal(routes)
	if err != nil {
		t.Fatal("could not bind the local provider to exact source identity routes")
	}
	routesPath = filepath.Join(root, "provider-routes.json")
	if err := os.WriteFile(routesPath, routesRaw, 0o444); err != nil {
		t.Fatal("could not stage the exact local provider route allowlist")
	}
	return binaryPath, caPath, certificatePath, keyPath, routesPath
}

type actualCLIProviderRoute struct {
	SourceID             string `json:"source_id"`
	OperationID          string `json:"operation_id"`
	Protocol             string `json:"protocol"`
	ResponseDelaySeconds int    `json:"response_delay_seconds,omitempty"`
}

func actualCLICancellationIdentity(identities []operationPlanPopulationIdentity) (operationPlanPopulationIdentity, bool) {
	used := map[string]struct{}{
		actualCLIGovRESTObservationOK: {}, actualCLIGovRESTObservation503: {}, actualCLIGovSOAPObservationOK: {}, actualCLIGovSOAPObservation503: {},
		actualCLIGovRESTTypedSuccess: {}, actualCLIGovRESTTypedFailure: {}, actualCLIGovSOAPTypedSuccess: {}, actualCLIGovSOAPTypedFailure: {},
	}
	for _, identity := range identities {
		if identity.SourceID != "data_go_kr" || identity.Protocol != "REST" {
			continue
		}
		if _, alreadyUsed := used[identity.OperationID]; alreadyUsed {
			continue
		}
		return identity, true
	}
	return operationPlanPopulationIdentity{}, false
}

func actualCLICancellationProbe(t *testing.T, runner *OperationPlanProbeRunner, worker *OperationPlanWorker, identities []operationPlanPopulationIdentity, operationID, metricsURL, caPath, cliContainer string) time.Duration {
	t.Helper()
	if runner == nil || worker == nil || operationID == "" || cliContainer == "" {
		t.Fatal("actual CLI cancellation probe is not bound to the production runner and worker")
	}
	identity, found := actualCLICancellationIdentity(identities)
	if !found || identity.OperationID != operationID || identity.SourceID != "data_go_kr" || identity.Protocol != "REST" {
		t.Fatal("actual CLI cancellation route is not a distinct pinned Registry REST identity")
	}
	before := actualCLIProviderMetrics(t, metricsURL, caPath)
	if before["requests"] != 8 || before["unique"] != 8 || before["duplicates"] != 0 || before["invalid"] != 0 {
		t.Fatal("actual CLI cancellation probe requires the exact eight-case smoke state")
	}
	target, found := worker.targets[operationReadModelIdentityKey(identity.SourceID, identity.OperationID)]
	if !found {
		t.Fatal("actual CLI cancellation identity is absent from the production worker")
	}
	attemptID, err := NewOperationPlanProbeAttemptID()
	if err != nil {
		t.Fatal("actual CLI cancellation attempt identity could not be generated")
	}
	started := time.Now().UTC()
	expected, err := operationPlanProbeExpected(worker.runtime.Plan, target.Record, target.ShardSHA256, attemptID, worker.lock, worker.arch, started)
	if err != nil {
		t.Fatal("actual CLI cancellation attempt did not bind to the selected Registry record")
	}
	ctx, cancel := context.WithCancel(context.Background())
	type runResult struct {
		err      error
		elapsed  time.Duration
		exitCode int
	}
	done := make(chan runResult, 1)
	childStarted := time.Now()
	go func() {
		_, exitCode, runErr := runner.Run(ctx, expected, childStarted.Add(20*time.Second))
		done <- runResult{err: runErr, elapsed: time.Since(childStarted), exitCode: exitCode}
	}()
	requestObserved := false
	requestDeadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(requestDeadline) {
		metrics := actualCLIProviderMetrics(t, metricsURL, caPath)
		if metrics["requests"] == 9 && metrics["unique"] == 9 && metrics["duplicates"] == 0 && metrics["invalid"] == 0 {
			requestObserved = true
			break
		}
		if metrics["requests"] > 9 || metrics["invalid"] != 0 || metrics["duplicates"] != 0 {
			cancel()
			t.Fatal("actual CLI cancellation probe observed an unexpected synthetic provider request")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !requestObserved {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
			t.Fatal("actual CLI cancellation probe did not stop its child after the provider request deadline")
		}
		t.Fatal("actual CLI cancellation probe did not reach its delayed synthetic provider route")
	}
	cancel()
	var completed runResult
	select {
	case completed = <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("actual CLI runner did not return promptly after cancellation")
	}
	if completed.err == nil {
		t.Fatalf("actual CLI runner accepted a response after cancellation: exit_code=%d", completed.exitCode)
	}
	if entries, readErr := os.ReadDir(runner.config.ReceiptDirectory); readErr != nil || len(entries) != 0 {
		t.Fatal("actual CLI cancellation left an output file that could be mistaken for a receipt")
	}
	containerGone := false
	containerDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(containerDeadline) {
		ctx, stop := context.WithTimeout(context.Background(), time.Second)
		output, inspectErr := exec.CommandContext(ctx, "docker", "inspect", "--format", "{{.State.Running}}", cliContainer).Output()
		stop()
		if inspectErr != nil {
			containerGone = true
			break
		}
		if strings.TrimSpace(string(output)) != "false" {
			t.Fatal("actual CLI sandbox remained running after the canceled provider request")
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !containerGone {
		t.Fatal("actual CLI cancellation did not remove its --rm sandbox container")
	}
	after := actualCLIProviderMetrics(t, metricsURL, caPath)
	if after["requests"] != 9 || after["unique"] != 9 || after["duplicates"] != 0 || after["invalid"] != 0 {
		t.Fatal("actual CLI cancellation did not reconcile to one exact delayed local provider request")
	}
	return completed.elapsed
}

func buildActualCLIRuntime(t *testing.T, root, planRoot string, metadata VerifiedRegistryAPIMetadata, canaries CanaryConfig, plan PinnedOperationObservationPlan, identities []operationPlanPopulationIdentity) (*VerifiedOperationPlanRuntime, OperationPlanRuntimePaths) {
	t.Helper()
	entries := make([]OperationGatusActivationEntry, len(identities))
	for index, identity := range identities {
		entries[index] = OperationGatusActivationEntry{SourceID: identity.SourceID, OperationID: identity.OperationID}
	}
	activationRaw, err := json.Marshal(OperationGatusActivation{
		SchemaVersion: OperationGatusActivationSchemaVersion, RegistryRevision: plan.RegistryRevision(), IndexSHA256: plan.IndexSHA256(), Operations: entries,
	})
	if err != nil {
		t.Fatal("could not encode the exact full-population activation")
	}
	activation, activationSHA, err := DecodeOperationGatusActivation(activationRaw, plan)
	if err != nil {
		t.Fatal("full-population activation did not bind to the exact actual-CLI plan")
	}
	canaryRaw, err := os.ReadFile("../../config/canaries.json")
	if err != nil {
		t.Fatal("could not read pinned canary metadata")
	}
	baseConfig := []byte("web:\n  port: 8080\nendpoints:\n  - name: local-health\n    url: http://127.0.0.1:8080/health\n    interval: 5s\n    conditions:\n      - '[STATUS] == 200'\nexternal-endpoints:\n  - name: placeholder\n")
	artifacts, err := GenerateOperationGatusArtifacts(baseConfig, digestOperationGatusBytes(canaryRaw), canaries, metadata, &plan, &activation, activationSHA)
	if err != nil {
		t.Fatalf("native Gatus generation could not consume the actual-CLI plan: %v", err)
	}
	var mapping OperationGatusIdentityMapping
	if json.Unmarshal(artifacts.Mapping, &mapping) != nil || len(mapping.Operations) != len(identities) || mapping.KnownPlanOperations != len(identities) || mapping.ActivatedPlanOperations != len(identities) || mapping.ConfiguredExternalEndpoints != len(identities) {
		t.Fatalf("native Gatus mapping did not retain every exact identity: identities=%d mapped=%d endpoints=%d", len(identities), len(mapping.Operations), mapping.ConfiguredExternalEndpoints)
	}
	if strings.Contains(string(artifacts.Config), actualCLIProviderIP) {
		t.Fatal("Gatus configuration unexpectedly contains the synthetic provider destination")
	}

	paths := operationPlanTestRuntimePaths(root)
	paths.PlanRoot = planRoot
	paths.ActivationPath = filepath.Join(root, "activation.json")
	paths.ActivationSHA256 = activationSHA
	planPin, err := json.Marshal(operationObservationPlanRuntimePin{SchemaVersion: OperationObservationPlanRuntimePinSchema, Plan: plan.binding})
	if err != nil {
		t.Fatal("could not encode the actual-CLI plan pin")
	}
	metadataRaw, err := os.ReadFile("../../config/registry/api-metadata.v1.json")
	if err != nil {
		t.Fatal("could not read pinned Registry metadata")
	}
	metadataPin, err := os.ReadFile("../../config/registry/api-metadata-source-pin.v1.json")
	if err != nil {
		t.Fatal("could not read pinned Registry metadata source pin")
	}
	files := map[string][]byte{
		paths.PlanPinPath: planPin, paths.CanaryConfigPath: canaryRaw, paths.RegistryMetadataPath: metadataRaw,
		paths.RegistryMetadataPin: metadataPin, paths.BaseGatusConfigPath: baseConfig, paths.GeneratedConfigPath: artifacts.Config,
		paths.IdentityMappingPath: artifacts.Mapping, paths.RuntimePinPath: artifacts.RuntimePin,
		paths.ActivationPath: activationRaw,
	}
	for path, data := range files {
		if err := os.WriteFile(path, data, 0o400); err != nil {
			t.Fatal("could not stage the exact Gatus runtime dependency set")
		}
	}
	verified, err := verifyOperationGatusRuntimeArtifacts(paths, canaryRaw, canaries, metadata, plan)
	if err != nil || len(verified.ActiveTargets) != len(identities) {
		t.Fatalf("pinned native Gatus runtime rejected the full actual-CLI target set: active=%d expected=%d", len(verified.ActiveTargets), len(identities))
	}
	return verified, paths
}

func actualCLIProviderMetrics(t *testing.T, endpoint, caPath string) map[string]int {
	t.Helper()
	result, code := actualCLIProviderMetricsSnapshot(endpoint, caPath)
	if code != "" {
		t.Fatalf("aggregate synthetic provider counters are unavailable: code=%s", code)
	}
	return result
}

func actualCLIProviderMetricsSnapshot(endpoint, caPath string) (map[string]int, string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/__metrics", nil)
	if err != nil {
		return nil, "request_invalid"
	}
	caRaw, err := os.ReadFile(caPath)
	if err != nil {
		return nil, "ca_unavailable"
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caRaw) {
		return nil, "ca_invalid"
	}
	response, err := (&http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{Proxy: nil, TLSClientConfig: &tls.Config{RootCAs: roots}}}).Do(request)
	if err != nil {
		return nil, "request_failed"
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return nil, "status_invalid"
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, 16<<10+1))
	if err != nil || len(data) == 0 || len(data) > 16<<10 {
		return nil, "body_invalid"
	}
	var result map[string]int
	if json.Unmarshal(data, &result) != nil || result == nil {
		return nil, "body_invalid"
	}
	return result, ""
}

func actualCLISmoke(t *testing.T, worker *OperationPlanWorker, attempts *OperationAttemptStore, history *OperationHistoryStore, identities []operationPlanPopulationIdentity, metricsURL, caPath string, telemetry *actualCLIInvocationTelemetry) {
	t.Helper()
	type smokeCase struct {
		name        string
		operationID string
		protocol    string
		outcome     string
	}
	cases := []smokeCase{
		{name: "REST observation-only 2xx", operationID: actualCLIGovRESTObservationOK, protocol: "REST", outcome: "indeterminate"},
		{name: "REST observation-only 503", operationID: actualCLIGovRESTObservation503, protocol: "REST", outcome: "unhealthy_http"},
		{name: "SOAP observation-only 2xx", operationID: actualCLIGovSOAPObservationOK, protocol: "SOAP", outcome: "indeterminate"},
		{name: "SOAP observation-only 503", operationID: actualCLIGovSOAPObservation503, protocol: "SOAP", outcome: "unhealthy_http"},
		{name: "REST typed success", operationID: actualCLIGovRESTTypedSuccess, protocol: "REST", outcome: "healthy"},
		{name: "REST typed provider error", operationID: actualCLIGovRESTTypedFailure, protocol: "REST", outcome: "unhealthy_typed"},
		{name: "SOAP typed success", operationID: actualCLIGovSOAPTypedSuccess, protocol: "SOAP", outcome: "healthy"},
		{name: "SOAP typed Fault", operationID: actualCLIGovSOAPTypedFailure, protocol: "SOAP", outcome: "unhealthy_typed"},
	}
	selected := make([]struct {
		caseSpec smokeCase
		identity operationPlanPopulationIdentity
	}, len(cases))
	used := make(map[string]struct{}, len(cases))
	for index, testCase := range cases {
		identity, found := actualCLISmokeIdentity(identities, testCase.operationID, testCase.protocol, used)
		if !found {
			t.Fatalf("pinned source metadata has no identity for the local %s case", testCase.name)
		}
		key := operationReadModelIdentityKey(identity.SourceID, identity.OperationID)
		used[key] = struct{}{}
		selected[index].caseSpec, selected[index].identity = testCase, identity
	}
	type execution struct {
		result OperationPlanWorkerResult
		err    error
	}
	results := make([]execution, len(selected))
	var wait sync.WaitGroup
	for index := range selected {
		wait.Add(1)
		go func(index int) {
			defer wait.Done()
			identity := selected[index].identity
			results[index].result, results[index].err = worker.ExecuteOne(context.Background(), identity.SourceID, identity.OperationID, time.Now().UTC())
		}(index)
	}
	wait.Wait()
	for index, selectedCase := range selected {
		testCase, identity := selectedCase.caseSpec, selectedCase.identity
		result, err := results[index].result, results[index].err
		latest, found, latestErr := attempts.Latest(identity.SourceID, identity.OperationID)
		storedState, blockReason, storedRequest, storedOutcome, storedCategory, storedHTTPStatus := "missing", "none", "unset", "none", "none", 0
		responseObserved, reasonCode := false, "unavailable"
		if latestErr == nil && found {
			storedState, blockReason = latest.State, latest.BlockReason
			if latest.RequestStarted != nil {
				storedRequest = strconv.FormatBool(*latest.RequestStarted)
			}
			if latest.Result != nil {
				storedOutcome, storedCategory, storedHTTPStatus = latest.Result.State, latest.Result.Category, latest.Result.HTTPStatus
				responseObserved = latest.State == "observed"
				if latest.Result.HistoryRecordID != "" {
					stored, readErr := history.readStoredRecord(context.Background(), latest.Result.HistoryRecordID)
					if readErr == nil {
						var receipt struct {
							Execution struct {
								RequestStarted bool `json:"request_started"`
							} `json:"execution"`
							Observation struct {
								ResponseObserved bool   `json:"response_observed"`
								HTTPStatus       int    `json:"http_status"`
								ReasonCode       string `json:"reason_code"`
							} `json:"observation"`
						}
						if json.Unmarshal(stored.Record.ReceiptBytes, &receipt) == nil {
							responseObserved = receipt.Observation.ResponseObserved
							reasonCode = actualCLIProbeReasonCodeClass(receipt.Observation.ReasonCode)
							storedHTTPStatus = receipt.Observation.HTTPStatus
							storedRequest = strconv.FormatBool(receipt.Execution.RequestStarted)
						}
					}
				}
			}
		}
		t.Logf("actual CLI smoke case: case=%q attempt_state=%s request_started=%s response_observed=%t http_status=%d reason_code=%s result_state=%s result_category=%s execution_block=%s worker_error=%t", testCase.name, result.AttemptState, storedRequest, responseObserved, storedHTTPStatus, reasonCode, storedOutcome, storedCategory, result.ExecutionBlockReason, err != nil)
		if err != nil || result.AttemptState != "observed" || !result.RequestStarted {
			children := telemetry.snapshot()
			t.Fatalf("actual CLI did not commit a durable %s observation: attempt_state=%s execution_block=%s request=%t stored_state=%s stored_block=%s worker_error=%t child_calls=%d child_total=%s child_max=%s child_timeouts=%d child_exit_errors=%d child_other_errors=%d child_stdout_bytes=%d child_stderr_bytes=%d child_stderr_classes=%s", testCase.name, result.AttemptState, result.ExecutionBlockReason, result.RequestStarted, storedState, blockReason, err != nil, children.Calls, children.TotalElapsed.Round(time.Millisecond), children.MaxElapsed.Round(time.Millisecond), children.ContextTimeout, children.ExitErrors, children.OtherErrors, children.StdoutBytes, children.StderrBytes, actualCLIChildStderrClassSummary(children.StderrClasses))
		}
		if latestErr != nil || !found || latest.Result == nil || !latest.ReceiptValidated || latest.State != "observed" {
			t.Fatalf("actual CLI %s receipt was not durably validated", testCase.protocol)
		}
		shouldDeliver := true
		switch testCase.outcome {
		case "unhealthy_http":
			if latest.Result.State != "unhealthy" || latest.Result.Category != "response_http_failure" || latest.DeliveryState == "not_applicable" {
				t.Fatalf("local 503 did not retain provider-unhealthy classification for %s", testCase.protocol)
			}
		case "indeterminate":
			shouldDeliver = false
			if latest.Result.State != "indeterminate" || latest.Result.Category != "response_semantics_unestablished" || latest.DeliveryState != "not_applicable" {
				t.Fatalf("local 2xx did not remain observation-only indeterminate for %s", testCase.protocol)
			}
		case "healthy":
			if latest.Result.State != "healthy" || latest.Result.Category != "healthy" || latest.DeliveryState == "not_applicable" {
				t.Fatalf("valid typed %s response was not classified healthy", testCase.protocol)
			}
		case "unhealthy_typed":
			if latest.Result.State != "unhealthy" || latest.Result.Category != "provider_failure" || latest.DeliveryState == "not_applicable" {
				t.Fatalf("typed %s provider error was not classified unhealthy", testCase.protocol)
			}
		default:
			t.Fatalf("unsupported smoke outcome %q", testCase.outcome)
		}
		if shouldDeliver {
			if err := worker.DeliverOne(context.Background(), identity.SourceID, identity.OperationID, latest.AttemptID, latest.Generation, time.Now().UTC(), time.Minute); err != nil {
				t.Fatalf("native Gatus did not accept the %s receipt by exact-key readback", testCase.protocol)
			}
			latest, found, err = attempts.Latest(identity.SourceID, identity.OperationID)
			if err != nil || !found || latest.DeliveryState != "readback_verified" || latest.GatusReceivedAt.IsZero() {
				t.Fatalf("native Gatus readback was not durably stored for %s", testCase.protocol)
			}
		}
	}
	usage, err := history.Usage(context.Background())
	if err != nil || usage.RecordCount != int64(len(cases)) || usage.ReservationCount != 0 {
		t.Fatalf("actual CLI smoke did not reconcile durable validated receipt history: records=%d reservations=%d", usage.RecordCount, usage.ReservationCount)
	}
	metrics := actualCLIProviderMetrics(t, metricsURL, caPath)
	if metrics["requests"] != 8 || metrics["unique"] != 8 || metrics["duplicates"] != 0 || metrics["allowed_routes"] != len(identities) || metrics["rest_get"] != 4 || metrics["soap_post"] != 4 || metrics["status_2xx"] != 6 || metrics["status_503"] != 2 || metrics["invalid"] != 0 {
		t.Fatalf("isolated provider did not receive the eight exact manifest-bound REST/SOAP cases: requests=%d unique=%d duplicates=%d allowed=%d rest=%d soap=%d 2xx=%d 503=%d invalid=%d", metrics["requests"], metrics["unique"], metrics["duplicates"], metrics["allowed_routes"], metrics["rest_get"], metrics["soap_post"], metrics["status_2xx"], metrics["status_503"], metrics["invalid"])
	}
}

func actualCLISmokeIdentity(identities []operationPlanPopulationIdentity, operationID, protocol string, used map[string]struct{}) (operationPlanPopulationIdentity, bool) {
	for _, identity := range identities {
		if identity.SourceID != "data_go_kr" || identity.OperationID != operationID || identity.Protocol != protocol {
			continue
		}
		key := operationReadModelIdentityKey(identity.SourceID, identity.OperationID)
		if _, exists := used[key]; exists {
			continue
		}
		return identity, true
	}
	return operationPlanPopulationIdentity{}, false
}

func actualCLIFullPopulation(t *testing.T, worker *OperationPlanWorker, attempts *OperationAttemptStore, history *OperationHistoryStore, plan PinnedOperationObservationPlan, metadata VerifiedRegistryAPIMetadata, identities []operationPlanPopulationIdentity, metricsURL, caPath, providerRoutesSHA256 string, paths OperationPlanRuntimePaths, sourceRevision, binarySHA, goBuildVersion string, projection actualCLIProjectionMeasurements, children *actualCLIInvocationTelemetry, monitor *actualCLIContainerMonitor) {
	t.Helper()
	const concurrency = 8
	startedAt := time.Now().UTC()
	scheduler, err := NewOperationPlanScheduler(OperationPlanSchedulerConfig{
		Worker: worker, MaxConcurrent: concurrency, MaxStartsPerPass: concurrency, MaxDeliveriesPerPass: concurrency,
		CandidateScanPerPass: operationPlanSchedulerMaximumScanBudget, DeliveryLease: time.Minute,
	})
	if err != nil {
		t.Fatal("bounded production scheduler rejected the actual-CLI full population")
	}
	failureSnapshotLogged := false
	t.Cleanup(func() {
		if !t.Failed() || failureSnapshotLogged {
			return
		}
		scheduler.Wait()
		status := scheduler.Status(time.Now().UTC())
		t.Logf("%s", actualCLIFullFailureSnapshot(t, "harness_assertion_failure", status, time.Since(startedAt), attempts, history, identities, metricsURL, caPath, children, monitor))
	})
	preflight := scheduler.Status(time.Now().UTC())
	if !preflight.CapacityFeasible || preflight.AdmittedOperations != len(identities) || preflight.RequiredConcurrency > concurrency {
		t.Fatalf("actual CLI full source-QA capacity preflight failed before provider requests: feasible=%t required_concurrency=%d max_concurrent=%d required_starts_per_second=%.9f admitted=%d expected=%d", preflight.CapacityFeasible, preflight.RequiredConcurrency, concurrency, preflight.RequiredStartsPerSecond, preflight.AdmittedOperations, len(identities))
	}
	t.Logf("actual CLI full source-QA capacity preflight: identities=%d required_starts_per_second=%.9f required_concurrency=%d max_concurrent=%d feasible=true", preflight.AdmittedOperations, preflight.RequiredStartsPerSecond, preflight.RequiredConcurrency, concurrency)
	controllerCtx, cancel := context.WithTimeout(context.Background(), actualCLIFullControllerTimeout)
	defer cancel()
	lastProgressAt := time.Now()
	status := preflight
	lastDeferredScan := uint64(0)
	completed := false
	for controllerCtx.Err() == nil {
		before := status.PassesSinceStart
		if err := scheduler.ProcessDue(controllerCtx, time.Now().UTC()); err != nil {
			failedPass := scheduler.Status(time.Now().UTC())
			scheduler.Wait()
			failedPass = scheduler.Status(time.Now().UTC())
			failureSnapshotLogged = true
			t.Fatalf("%s", actualCLIFullFailureSnapshot(t, "scheduler_pass_failure", failedPass, time.Since(startedAt), attempts, history, identities, metricsURL, caPath, children, monitor))
		}
		status = scheduler.Status(time.Now().UTC())
		if status.ExecutionFailuresSinceStart > 0 || status.DeliveryFailuresSinceStart > 0 || status.IdentityScanFailuresSinceStart > 0 || status.PendingDeliveryScanFailures > 0 {
			scheduler.Wait()
			status = scheduler.Status(time.Now().UTC())
			failureSnapshotLogged = true
			t.Fatalf("%s", actualCLIFullFailureSnapshot(t, "asynchronous_worker_failure", status, time.Since(startedAt), attempts, history, identities, metricsURL, caPath, children, monitor))
		}
		if status.DeferredSinceStart > lastDeferredScan {
			deferredEvidence, evidenceErr := actualCLIHistoricalAttemptSummary(attempts, identities, nil)
			if evidenceErr != nil {
				t.Fatalf("actual CLI source-QA could not classify durable pre-request deferrals: code=%s", evidenceErr.Code)
			}
			if deferredEvidence.UnclassifiedDeferred != 0 || deferredEvidence.InvalidDeferred != 0 || deferredEvidence.Deferred < int(status.DeferredSinceStart) {
				t.Fatalf("actual CLI produced an unclassified or inconsistent pre-request deferral: deferred=%d retryable_window_drains=%d unclassified=%d invalid=%d missing=%d scheduler_deferred=%d", deferredEvidence.Deferred, deferredEvidence.WindowDrainDeferred, deferredEvidence.UnclassifiedDeferred, deferredEvidence.InvalidDeferred, deferredEvidence.MissingIdentities, status.DeferredSinceStart)
			}
			lastDeferredScan = status.DeferredSinceStart
			t.Logf("actual CLI full source-QA deferred evidence: deferred=%d retryable_window_drains=%d recovered=%d unresolved=%d", deferredEvidence.Deferred, deferredEvidence.WindowDrainDeferred, deferredEvidence.RecoveredDeferrals, deferredEvidence.UnresolvedDeferrals)
		}
		if time.Since(lastProgressAt) >= 30*time.Second {
			usage, _ := history.Usage(context.Background())
			t.Logf("actual CLI full source-QA progress: starts=%d observations=%d deferred=%d readbacks=%d not_applicable=%d active=%d execution_failures=%d delivery_failures=%d receipt_records=%d elapsed=%s", status.RequestStartsSinceStart, status.ObservationsSinceStart, status.DeferredSinceStart, status.ReadbacksSinceStart, status.NotApplicableSinceStart, status.ActiveWork, status.ExecutionFailuresSinceStart, status.DeliveryFailuresSinceStart, usage.RecordCount, time.Since(startedAt).Round(time.Second))
			lastProgressAt = time.Now()
		}
		if status.RequestStartsSinceStart == uint64(len(identities)) && status.ObservationsSinceStart == uint64(len(identities)) && status.ReadbacksSinceStart+status.NotApplicableSinceStart == uint64(len(identities)) && status.ActiveWork == 0 && status.EvidenceCurrentOperations == len(identities) && status.Ready {
			completed = true
			break
		}
		wait := operationPlanSchedulerPassInterval
		if status.PassesSinceStart > before {
			wait = operationPlanSchedulerPassInterval
		}
		timer := time.NewTimer(wait)
		select {
		case <-controllerCtx.Done():
			timer.Stop()
		case <-timer.C:
		}
	}
	if !completed {
		cancel()
		scheduler.Wait()
		status = scheduler.Status(time.Now().UTC())
		failureSnapshotLogged = true
		t.Fatalf("%s", actualCLIFullFailureSnapshot(t, "controller_timeout", status, time.Since(startedAt), attempts, history, identities, metricsURL, caPath, children, monitor))
	}
	scheduler.Wait()
	status = scheduler.Status(time.Now().UTC())
	if status.ExecutionFailuresSinceStart != 0 || status.DeliveryFailuresSinceStart != 0 || status.IdentityScanFailuresSinceStart != 0 || status.PendingDeliveryScanFailures != 0 || status.EvidenceCurrentOperations != len(identities) || !status.Ready {
		failureSnapshotLogged = true
		t.Fatalf("%s", actualCLIFullFailureSnapshot(t, "readiness_mismatch", status, time.Since(startedAt), attempts, history, identities, metricsURL, caPath, children, monitor))
	}
	deferredEvidence, deferredEvidenceErr := actualCLIHistoricalAttemptSummary(attempts, identities, history)
	if deferredEvidenceErr != nil || deferredEvidence.Identities != len(identities) || deferredEvidence.Attempts < len(identities) || deferredEvidence.MissingIdentities != 0 || deferredEvidence.Deferred != int(status.DeferredSinceStart) || deferredEvidence.UnclassifiedDeferred != 0 || deferredEvidence.InvalidDeferred != 0 || deferredEvidence.UnresolvedDeferrals != 0 || deferredEvidence.RecoveredDeferrals != deferredEvidence.Deferred || deferredEvidence.HistoryMatches != 0 {
		code := "deferred_evidence_mismatch"
		if deferredEvidenceErr != nil {
			code = deferredEvidenceErr.Code
		}
		t.Fatalf("actual CLI full source-QA did not reconcile every explicit no-request defer to a later same-binding observation: code=%s identities=%d expected_identities=%d attempts=%d deferred=%d retryable_window_drains=%d recovered=%d unresolved=%d unclassified=%d invalid=%d history_matches=%d missing=%d scheduler_deferred=%d", code, deferredEvidence.Identities, len(identities), deferredEvidence.Attempts, deferredEvidence.Deferred, deferredEvidence.WindowDrainDeferred, deferredEvidence.RecoveredDeferrals, deferredEvidence.UnresolvedDeferrals, deferredEvidence.UnclassifiedDeferred, deferredEvidence.InvalidDeferred, deferredEvidence.HistoryMatches, deferredEvidence.MissingIdentities, status.DeferredSinceStart)
	}
	usage, err := history.Usage(context.Background())
	if err != nil || usage.RecordCount != int64(len(identities)) || usage.ReservationCount != 0 {
		t.Fatalf("actual child receipt history did not reconcile to the full identity set: records=%d reservations=%d expected=%d", usage.RecordCount, usage.ReservationCount, len(identities))
	}
	rows, err := attempts.SnapshotReadModelAttempts()
	if err != nil || len(rows) != len(identities) {
		t.Fatalf("durable attempts did not cover every actual CLI identity: rows=%d expected=%d", len(rows), len(identities))
	}
	unknownIDs := populationIdentityMap(identities)
	seenRows := make(map[string]OperationReadModelAttempt, len(rows))
	govUnavailableCount := 0
	typedErrorCount := 0
	typedSuccessCount := 0
	for _, row := range rows {
		key := operationReadModelIdentityKey(row.SourceID, row.OperationID)
		if _, expected := unknownIDs[key]; !expected || row.AttemptState != "observed" || row.ObservationAttemptState != "observed" || !row.ReceiptValidated {
			t.Fatal("durable actual CLI attempt set contains an unknown identity or invalid receipt")
		}
		if _, duplicate := seenRows[key]; duplicate {
			t.Fatal("durable actual CLI attempt set repeated a Registry identity")
		}
		seenRows[key] = row
		govUnavailable := row.SourceID == "data_go_kr" && (row.OperationID == actualCLIGovRESTObservation503 || row.OperationID == actualCLIGovSOAPObservation503)
		typedError := row.SourceID == "data_go_kr" && (row.OperationID == actualCLIGovRESTTypedFailure || row.OperationID == actualCLIGovSOAPTypedFailure)
		typedSuccess := row.SourceID == "data_go_kr" && (row.OperationID == actualCLIGovRESTTypedSuccess || row.OperationID == actualCLIGovSOAPTypedSuccess)
		switch {
		case govUnavailable:
			govUnavailableCount++
			if row.ResultState != "unhealthy" || row.ResultCategory != "response_http_failure" || row.GatusDeliveryState != "readback_verified" || row.GatusReadbackAt.IsZero() {
				t.Fatal("local provider 503 did not retain unhealthy state and exact native Gatus readback")
			}
		case typedError:
			typedErrorCount++
			if row.ResultState != "unhealthy" || row.ResultCategory != "provider_failure" || row.GatusDeliveryState != "readback_verified" || row.GatusReadbackAt.IsZero() {
				t.Fatal("invalid typed 2xx response did not retain unhealthy state and exact native Gatus readback")
			}
		case typedSuccess:
			typedSuccessCount++
			if row.ResultState != "healthy" || row.ResultCategory != "healthy" || row.GatusDeliveryState != "readback_verified" || row.GatusReadbackAt.IsZero() {
				t.Fatal("valid typed 2xx response did not retain healthy state and exact native Gatus readback")
			}
		default:
			if row.ResultState != "indeterminate" || row.ResultCategory != "response_semantics_unestablished" || row.GatusDeliveryState != "not_applicable" || !row.GatusReadbackAt.IsZero() {
				t.Fatal("local provider 2xx did not remain observation-only indeterminate without Gatus delivery")
			}
		}
	}
	expectedReadbacks := govUnavailableCount + typedErrorCount + typedSuccessCount
	expectedNotApplicable := len(identities) - expectedReadbacks
	if govUnavailableCount != 2 || typedErrorCount != 2 || typedSuccessCount != 2 || expectedReadbacks != 6 || expectedNotApplicable != 12939 || status.ReadbacksSinceStart != 6 || status.NotApplicableSinceStart != 12939 {
		t.Fatalf("durable Gatus and observation-only outcomes do not match the exact synthetic profile: readbacks=%d expected=6 not_applicable=%d expected=12939 provider_503=%d typed_errors=%d typed_successes=%d", status.ReadbacksSinceStart, status.NotApplicableSinceStart, govUnavailableCount, typedErrorCount, typedSuccessCount)
	}
	metrics := actualCLIProviderMetrics(t, metricsURL, caPath)
	if metrics["requests"] != len(identities) || metrics["unique"] != len(identities) || metrics["duplicates"] != 0 || metrics["allowed_routes"] != len(identities) || metrics["rest_get"] != 12910 || metrics["soap_post"] != 35 || metrics["status_2xx"] != 12943 || metrics["status_503"] != 2 || metrics["invalid"] != 0 {
		t.Fatalf("isolated provider aggregates do not match the exact pinned route set: requests=%d unique=%d duplicates=%d allowed=%d rest=%d soap=%d 2xx=%d 503=%d invalid=%d", metrics["requests"], metrics["unique"], metrics["duplicates"], metrics["allowed_routes"], metrics["rest_get"], metrics["soap_post"], metrics["status_2xx"], metrics["status_503"], metrics["invalid"])
	}
	if metrics["status_503"] != govUnavailableCount || metrics["status_2xx"] != len(identities)-govUnavailableCount {
		t.Fatal("provider aggregate responses do not reconcile to durable receipt classifications")
	}

	readModel, err := NewOperationReadModel(plan, metadata, nil, time.Now().UTC())
	if err != nil {
		t.Fatal("public Registry read model rejected the actual CLI receipt set")
	}
	refreshAt := time.Now().UTC().Add(time.Second)
	for offset := 0; ; {
		next, complete, refreshErr := readModel.RefreshFromStoreBatch(attempts, offset, operationAttemptIdentityBatchMaximum, refreshAt)
		if refreshErr != nil {
			t.Fatalf("bounded public read-model refresh failed at offset %d", offset)
		}
		if complete {
			break
		}
		offset = next
	}
	expected := populationIdentityMap(identities)
	seen := make(map[string]struct{}, len(identities))
	cursor := ""
	for {
		page, pageErr := readModel.PageOperations(OperationPageQuery{Limit: operationReadModelMaximumPage, Cursor: cursor}, refreshAt)
		if pageErr != nil {
			t.Fatal("bounded public operation paging failed")
		}
		if page.IdentityCounts.Known != len(identities) || page.IdentityCounts.Admitted != len(identities) || page.IdentityCounts.Attempted != len(identities) || page.IdentityCounts.Persisted != len(identities) || page.IdentityCounts.ReadbackVerified != expectedReadbacks || page.IdentityCounts.DeliveryPending != 0 || page.IdentityCounts.InventoryUnknownScopes != plan.Counts().InventoryUnknownScopes || page.IdentityCounts.InventoryUnknownOperations != unknownOperationCount(identities) || page.IdentityCounts.Missing != 0 || page.IdentityCounts.Late != 0 {
			t.Fatalf("public page identity counts did not reconcile actual receipt and Gatus states: known=%d admitted=%d attempted=%d persisted=%d readback=%d pending=%d unknown_scopes=%d unknown_ops=%d missing=%d late=%d expected=%d", page.IdentityCounts.Known, page.IdentityCounts.Admitted, page.IdentityCounts.Attempted, page.IdentityCounts.Persisted, page.IdentityCounts.ReadbackVerified, page.IdentityCounts.DeliveryPending, page.IdentityCounts.InventoryUnknownScopes, page.IdentityCounts.InventoryUnknownOperations, page.IdentityCounts.Missing, page.IdentityCounts.Late, len(identities))
		}
		for _, operation := range page.Operations {
			key := operationReadModelIdentityKey(operation.SourceID, operation.RegistryOperationID)
			identity, found := expected[key]
			_, duplicate := seen[key]
			if !found || duplicate || operation.Provider != identity.Provider || operation.AdapterID != identity.AdapterID || operation.InventoryUnknown != identity.InventoryUnknown || operation.AttemptState != "observed" {
				t.Fatal("public operation page repeated or changed a source-bound actual CLI identity")
			}
			if identity.SourceID == "data_go_kr" && (identity.OperationID == actualCLIGovRESTObservation503 || identity.OperationID == actualCLIGovSOAPObservation503 || identity.OperationID == actualCLIGovRESTTypedFailure || identity.OperationID == actualCLIGovSOAPTypedFailure) {
				if operation.ObservationState != "current_fail" || operation.GatusDeliveryState != "readback_verified" {
					t.Fatal("public operation page did not expose the provider-unhealthy receipt and verified Gatus state")
				}
			} else if identity.SourceID == "data_go_kr" && (identity.OperationID == actualCLIGovRESTTypedSuccess || identity.OperationID == actualCLIGovSOAPTypedSuccess) {
				if operation.ObservationState != "current_pass" || operation.GatusDeliveryState != "readback_verified" {
					t.Fatal("public operation page did not preserve valid typed synthetic success and verified delivery")
				}
			} else if operation.ObservationState != "current_indeterminate" || operation.GatusDeliveryState != "not_applicable" {
				t.Fatal("public operation page did not preserve observation-only indeterminate semantics")
			}
			seen[key] = struct{}{}
		}
		cursor = page.NextCursor
		if cursor == "" {
			break
		}
	}
	if len(seen) != len(identities) {
		t.Fatalf("public paged reconciliation covered %d of %d exact Registry identities", len(seen), len(identities))
	}
	elapsed := time.Since(startedAt)
	storeBytes := operationPlanPopulationStorageBytes(t, filepath.Dir(paths.PlanPinPath))
	identityMappingSHA256 := actualCLIFileSHA256(t, paths.IdentityMappingPath)
	runtimePinSHA256 := actualCLIFileSHA256(t, paths.RuntimePinPath)
	gatusConfigSHA256 := actualCLIFileSHA256(t, paths.GeneratedConfigPath)
	memory := monitor.Snapshot()
	if code := actualCLIExactCapacitySnapshotFailure(memory); code != "" {
		t.Fatalf("actual CLI full source-QA capacity measurement failed: code=%s", code)
	}
	t.Logf("actual CLI full source-QA passed: cli_source=%s cli_source_tree_verified=true cli_version=%s cli_sha256=%s go_build=%q registry_revision=%s registry_manifest_sha256=%s registry_index_sha256=%s provider_route_sha256=%s identity_mapping_sha256=%s runtime_pin_sha256=%s gatus_config_sha256=%s identities=%d registry_rest=%d registry_soap=%d inventory_unknown_scopes=%d inventory_unknown_operations=%d synthetic_rest=%d synthetic_soap=%d requests=%d provider_503=%d typed_successes=%d typed_errors=%d indeterminate_2xx=%d gatus_readbacks=%d not_applicable=%d deferred=%d recovered_deferred_retries=%d unresolved_deferred=0 scheduler_passes=%d elapsed=%s requests_per_second=%.2f history_records=%d history_bytes=%d runtime_store_bytes=%d public_pages=%d bound_artifact_bytes=%d manifest_bytes=%d physical_projection_bytes=%d manifest_artifact_count=%d external_provider_destinations=0 cli_peak_bytes=%d cli_current_bytes=%d cli_memory_limit_bytes=%d cli_memory_source=%s cli_peak_exact=%t cli_oom_events=%d cli_oom_kill_events=%d cli_memory_samples=%d cli_memory_read_errors=%d", sourceRevision, actualCLIExpectedVersion, binarySHA, goBuildVersion, plan.RegistryRevision(), plan.binding.ReleaseManifestSHA256, plan.IndexSHA256(), providerRoutesSHA256, identityMappingSHA256, runtimePinSHA256, gatusConfigSHA256, len(identities), 12906, 35, plan.Counts().InventoryUnknownScopes, unknownOperationCount(identities), metrics["rest_get"], metrics["soap_post"], metrics["requests"], metrics["status_503"], typedSuccessCount, typedErrorCount, metrics["status_2xx"]-typedSuccessCount-typedErrorCount, status.ReadbacksSinceStart, status.NotApplicableSinceStart, deferredEvidence.Deferred, deferredEvidence.RecoveredDeferrals, status.PassesSinceStart, elapsed.Round(time.Second), float64(len(identities))/max(elapsed.Seconds(), 1), usage.RecordCount, usage.UsedBytes, storeBytes, (len(seen)+operationReadModelMaximumPage-1)/operationReadModelMaximumPage, projection.BoundArtifactBytes, projection.ManifestBytes, projection.PhysicalBytes, projection.ManifestArtifactCount, memory.PeakBytes, memory.CurrentBytes, memory.LimitBytes, memory.Source, memory.ExactPeak, memory.OOMEvents, memory.OOMKillEvents, memory.Samples, memory.ReadErrors)
}

type actualCLIDeferredAttemptKey struct {
	SourceID    string
	OperationID string
	AttemptID   string
	Generation  uint64
}

type actualCLIDeferredAttemptSummary struct {
	Identities           int
	Attempts             int
	Deferred             int
	WindowDrainDeferred  int
	RecoveredDeferrals   int
	UnresolvedDeferrals  int
	UnclassifiedDeferred int
	InvalidDeferred      int
	MissingIdentities    int
	HistoryMatches       int
}

type actualCLIDeferredAttemptSummaryError struct {
	Code string
}

func actualCLIHistoricalAttemptSummary(store *OperationAttemptStore, identities []operationPlanPopulationIdentity, history *OperationHistoryStore) (actualCLIDeferredAttemptSummary, *actualCLIDeferredAttemptSummaryError) {
	var summary actualCLIDeferredAttemptSummary
	if store == nil || len(identities) == 0 {
		return summary, &actualCLIDeferredAttemptSummaryError{Code: "attempt_store_unavailable"}
	}
	deferredKeys := make(map[actualCLIDeferredAttemptKey]struct{})
	for _, identity := range identities {
		state, found, err := store.readState(identity.SourceID, identity.OperationID)
		if err != nil {
			return summary, &actualCLIDeferredAttemptSummaryError{Code: "attempt_snapshot_unavailable"}
		}
		if !found || len(state.Attempts) == 0 {
			summary.MissingIdentities++
			continue
		}
		if state.SourceID != identity.SourceID || state.OperationID != identity.OperationID {
			return summary, &actualCLIDeferredAttemptSummaryError{Code: "attempt_identity_mismatch"}
		}
		summary.Identities++
		identityDeferred := 0
		var prior *OperationStoredAttempt
		for _, attempt := range state.Attempts {
			summary.Attempts++
			if !validOperationAttemptBinding(attempt.Binding) || attempt.Binding.SourceID != identity.SourceID || attempt.Binding.OperationID != identity.OperationID || !quotaAttemptIDPattern.MatchString(attempt.AttemptID) || attempt.Generation == 0 || attempt.StartedAt.IsZero() || !attempt.LeaseExpiresAt.After(attempt.StartedAt) || !validOperationAttemptStateName(attempt.State) {
				summary.InvalidDeferred++
				priorCopy := attempt
				prior = &priorCopy
				continue
			}
			if prior != nil {
				if attempt.Generation <= prior.Generation || attempt.Binding != prior.Binding || !attempt.StartedAt.After(prior.StartedAt) || !prior.FinishedAt.IsZero() && attempt.StartedAt.Before(prior.FinishedAt) {
					summary.InvalidDeferred++
				}
				if prior.State == "deferred" {
					if attempt.StartedAt.Before(prior.FinishedAt.Add(operationAttemptDeferredRetryDelay)) {
						summary.InvalidDeferred++
					}
				}
			}
			if attempt.State == "deferred" {
				summary.Deferred++
				identityDeferred++
				deferredKeys[actualCLIDeferredAttemptKey{SourceID: identity.SourceID, OperationID: identity.OperationID, AttemptID: attempt.AttemptID, Generation: attempt.Generation}] = struct{}{}
				validWindowDrain := attempt.BlockReason == operationAttemptReasonQuotaWindowDrain && attempt.DeferredStage == operationAttemptDeferredStageQuota && attempt.DeferredCategory == operationAttemptDeferredCategoryWindow
				if validWindowDrain {
					summary.WindowDrainDeferred++
				} else {
					summary.UnclassifiedDeferred++
				}
				if attempt.RequestStarted == nil || *attempt.RequestStarted || attempt.ReceiptValidated || attempt.ReceiptSHA256 != "" || attempt.Result != nil || attempt.DeliveryState != "not_ready" || attempt.FinishedAt.IsZero() || attempt.FinishedAt.Before(attempt.StartedAt) || !attempt.FinishedAt.Before(attempt.LeaseExpiresAt) {
					summary.InvalidDeferred++
				}
				if prior == nil && attempt.Generation > 1 {
					summary.InvalidDeferred++
				}
			}
			priorCopy := attempt
			prior = &priorCopy
		}
		if identityDeferred > 0 {
			latest := state.Attempts[len(state.Attempts)-1]
			recovered := latest.State == "observed" && latest.ReceiptValidated && latest.RequestStarted != nil && *latest.RequestStarted && latest.Result != nil && latest.ReceiptSHA256 != "" && latest.ReceiptSHA256 == latest.Result.ReceiptSHA
			if recovered {
				summary.RecoveredDeferrals += identityDeferred
			} else {
				summary.UnresolvedDeferrals += identityDeferred
			}
		}
	}
	if history != nil && len(deferredKeys) > 0 {
		paths, err := filepath.Glob(filepath.Join(history.root, "records", "*.json"))
		if err != nil {
			return summary, &actualCLIDeferredAttemptSummaryError{Code: "history_snapshot_unavailable"}
		}
		for _, path := range paths {
			raw, readErr := os.ReadFile(path)
			if readErr != nil {
				return summary, &actualCLIDeferredAttemptSummaryError{Code: "history_snapshot_unavailable"}
			}
			var envelope struct {
				Record struct {
					Identity OperationHistoryIdentity `json:"identity"`
				} `json:"record"`
			}
			if json.Unmarshal(raw, &envelope) != nil || envelope.Record.Identity.AttemptID == "" || envelope.Record.Identity.Generation == 0 {
				return summary, &actualCLIDeferredAttemptSummaryError{Code: "history_record_invalid"}
			}
			if _, found := deferredKeys[actualCLIDeferredAttemptKey{SourceID: envelope.Record.Identity.SourceID, OperationID: envelope.Record.Identity.OperationID, AttemptID: envelope.Record.Identity.AttemptID, Generation: envelope.Record.Identity.Generation}]; found {
				summary.HistoryMatches++
			}
		}
	}
	return summary, nil
}

func TestActualCLIHistoricalAttemptSummaryRequiresBoundedQuotaWindowRecovery(t *testing.T) {
	t.Run("same binding recovers after cooldown without matching history", func(t *testing.T) {
		store, identity, deferred := actualCLISeedDeferredAttemptForSummaryTest(t, "observed")
		historyRoot := filepath.Join(t.TempDir(), "history")
		if err := os.MkdirAll(filepath.Join(historyRoot, "records"), 0o700); err != nil {
			t.Fatal("could not prepare an empty test history directory")
		}
		summary, summaryErr := actualCLIHistoricalAttemptSummary(store, []operationPlanPopulationIdentity{identity}, &OperationHistoryStore{root: historyRoot})
		if summaryErr != nil || summary.Identities != 1 || summary.Attempts != 2 || summary.Deferred != 1 || summary.WindowDrainDeferred != 1 || summary.RecoveredDeferrals != 1 || summary.UnresolvedDeferrals != 0 || summary.UnclassifiedDeferred != 0 || summary.InvalidDeferred != 0 || summary.MissingIdentities != 0 || summary.HistoryMatches != 0 {
			t.Fatalf("valid durable same-binding window-drain recovery did not satisfy the strict summary: summary=%#v code=%v", summary, summaryErr)
		}
		if deferred.Generation != 1 || deferred.State != "deferred" {
			t.Fatal("test fixture did not retain the original deferred attempt")
		}
	})

	t.Run("generic defer remains unclassified", func(t *testing.T) {
		store, identity, _ := actualCLISeedDeferredAttemptForSummaryTest(t, "observed")
		state := actualCLIRewriteAttemptStateForSummaryTest(t, store, identity, func(state *operationAttemptState) {
			state.Attempts[0].BlockReason = operationAttemptReasonChildUnavailable
			state.Attempts[0].DeferredStage = "quota_acquire"
			state.Attempts[0].DeferredCategory = "unavailable"
		})
		summary, summaryErr := actualCLIHistoricalAttemptSummary(store, []operationPlanPopulationIdentity{identity}, nil)
		if summaryErr != nil || summary.UnclassifiedDeferred != 1 || summary.InvalidDeferred != 0 || summary.Deferred != 1 || state.Attempts[0].BlockReason != operationAttemptReasonChildUnavailable {
			t.Fatalf("generic defer received quota-window retry classification: summary=%#v code=%v", summary, summaryErr)
		}
	})

	t.Run("request-started attempt cannot claim a pre-request defer", func(t *testing.T) {
		store, identity, _ := actualCLISeedDeferredAttemptForSummaryTest(t, "none")
		state, found, err := store.readState(identity.SourceID, identity.OperationID)
		if err != nil || !found {
			t.Fatal("could not read the test attempt before request-start mutation")
		}
		requestStarted := true
		state.Attempts[0].RequestStarted = &requestStarted
		raw, err := json.Marshal(state)
		if err != nil {
			t.Fatal("could not encode the malformed request-started defer")
		}
		if err := os.WriteFile(store.statePath(identity.SourceID, identity.OperationID), raw, 0o600); err != nil {
			t.Fatal("could not persist the malformed request-started defer")
		}
		summary, summaryErr := actualCLIHistoricalAttemptSummary(store, []operationPlanPopulationIdentity{identity}, nil)
		if summaryErr == nil || summaryErr.Code != "attempt_snapshot_unavailable" || summary.Deferred != 0 {
			t.Fatalf("request-started evidence was accepted as a pre-request defer: summary=%#v code=%v", summary, summaryErr)
		}
	})

	t.Run("retry with a different binding is invalid", func(t *testing.T) {
		store, identity, _ := actualCLISeedDeferredAttemptForSummaryTest(t, "observed")
		actualCLIRewriteAttemptStateForSummaryTest(t, store, identity, func(state *operationAttemptState) {
			state.Attempts[1].Binding.IndexSHA = strings.Repeat("f", 64)
			state.CurrentPlanSHA256 = operationAttemptPlanBindingSHA256(state.Attempts[1].Binding)
		})
		summary, summaryErr := actualCLIHistoricalAttemptSummary(store, []operationPlanPopulationIdentity{identity}, nil)
		if summaryErr != nil || summary.InvalidDeferred == 0 {
			t.Fatalf("mismatched retry binding was accepted as recovered: summary=%#v code=%v", summary, summaryErr)
		}
	})

	t.Run("retry before cooldown is invalid", func(t *testing.T) {
		store, identity, _ := actualCLISeedDeferredAttemptForSummaryTest(t, "observed")
		actualCLIRewriteAttemptStateForSummaryTest(t, store, identity, func(state *operationAttemptState) {
			state.Attempts[1].StartedAt = state.Attempts[0].FinishedAt.Add(operationAttemptDeferredRetryDelay - time.Nanosecond)
			state.Attempts[1].LeaseExpiresAt = state.Attempts[1].StartedAt.Add(time.Minute)
		})
		summary, summaryErr := actualCLIHistoricalAttemptSummary(store, []operationPlanPopulationIdentity{identity}, nil)
		if summaryErr != nil || summary.InvalidDeferred == 0 {
			t.Fatalf("early retry was accepted as recovered: summary=%#v code=%v", summary, summaryErr)
		}
	})

	t.Run("history cannot match a deferred generation", func(t *testing.T) {
		store, identity, deferred := actualCLISeedDeferredAttemptForSummaryTest(t, "observed")
		historyRoot := filepath.Join(t.TempDir(), "history")
		recordsRoot := filepath.Join(historyRoot, "records")
		if err := os.MkdirAll(recordsRoot, 0o700); err != nil {
			t.Fatal("could not prepare a test history directory")
		}
		envelope := map[string]any{"record": map[string]any{"identity": OperationHistoryIdentity{
			SourceID: identity.SourceID, OperationID: identity.OperationID, AttemptID: deferred.AttemptID, Generation: deferred.Generation,
		}}}
		raw, err := json.Marshal(envelope)
		if err != nil {
			t.Fatal("could not encode the bounded matching-history test envelope")
		}
		if err := os.WriteFile(filepath.Join(recordsRoot, "record.json"), raw, 0o600); err != nil {
			t.Fatal("could not write the bounded matching-history test envelope")
		}
		summary, summaryErr := actualCLIHistoricalAttemptSummary(store, []operationPlanPopulationIdentity{identity}, &OperationHistoryStore{root: historyRoot})
		if summaryErr != nil || summary.HistoryMatches != 1 {
			t.Fatalf("matching history was not identified against the deferred attempt generation: summary=%#v code=%v", summary, summaryErr)
		}
	})

	t.Run("latest defer remains unresolved", func(t *testing.T) {
		store, identity, _ := actualCLISeedDeferredAttemptForSummaryTest(t, "none")
		summary, summaryErr := actualCLIHistoricalAttemptSummary(store, []operationPlanPopulationIdentity{identity}, nil)
		if summaryErr != nil || summary.Deferred != 1 || summary.UnresolvedDeferrals != 1 || summary.RecoveredDeferrals != 0 {
			t.Fatalf("unrecovered defer was not retained as unresolved: summary=%#v code=%v", summary, summaryErr)
		}
	})
	for _, retryOutcome := range []string{"claimed", "unknown"} {
		t.Run(retryOutcome+" successor remains unresolved", func(t *testing.T) {
			store, identity, _ := actualCLISeedDeferredAttemptForSummaryTest(t, retryOutcome)
			summary, summaryErr := actualCLIHistoricalAttemptSummary(store, []operationPlanPopulationIdentity{identity}, nil)
			if summaryErr != nil || summary.Deferred != 1 || summary.RecoveredDeferrals != 0 || summary.UnresolvedDeferrals != 1 {
				t.Fatalf("%s successor was counted as a recovered deferred observation: summary=%#v code=%v", retryOutcome, summary, summaryErr)
			}
		})
	}
}

func actualCLISeedDeferredAttemptForSummaryTest(t *testing.T, retryOutcome string) (*OperationAttemptStore, operationPlanPopulationIdentity, OperationStoredAttempt) {
	t.Helper()
	store, err := OpenOperationAttemptStore(t.TempDir())
	if err != nil {
		t.Fatal("could not open a test attempt store")
	}
	binding := testOperationAttemptBinding()
	identity := operationPlanPopulationIdentity{SourceID: binding.SourceID, OperationID: binding.OperationID}
	startedAt := time.Date(2026, 10, 7, 12, 0, 0, 0, time.UTC)
	claim, err := store.BeginAttempt(binding, strings.Repeat("a", 64), startedAt, time.Minute)
	if err != nil {
		t.Fatal("could not create the initial test attempt")
	}
	finishedAt := startedAt.Add(time.Second)
	if err := store.recordPreDispatchDeferredEvidenceContext(context.Background(), claim, operationAttemptReasonQuotaWindowDrain, operationAttemptDeferredStageQuota, operationAttemptDeferredCategoryWindow, finishedAt); err != nil {
		t.Fatal("could not persist the test quota-window defer")
	}
	deferred, found, err := store.Latest(binding.SourceID, binding.OperationID)
	if err != nil || !found || deferred.State != "deferred" {
		t.Fatal("could not read the test quota-window defer")
	}
	if retryOutcome != "none" {
		retry, err := store.BeginAttempt(binding, strings.Repeat("b", 64), finishedAt.Add(operationAttemptDeferredRetryDelay), time.Minute)
		if err != nil {
			t.Fatal("could not create a same-binding test retry after cooldown")
		}
		if retryOutcome == "observed" {
			observedAt := retry.StartedAt.Add(time.Second)
			result := OperationObservationResult{State: "healthy", Category: "healthy", ObservedAt: observedAt, ReceivedAt: observedAt.Add(time.Second), ReceiptSHA: strings.Repeat("c", 64), LatencyMS: 1}
			if err := store.CompleteAttempt(retry, result, observedAt.Add(2*time.Second)); err != nil {
				t.Fatal("could not complete the test retry with a validated receipt summary")
			}
		} else if retryOutcome != "claimed" && retryOutcome != "unknown" {
			t.Fatal("unsupported test retry outcome")
		} else if retryOutcome == "unknown" {
			state, found, err := store.readState(binding.SourceID, binding.OperationID)
			if err != nil || !found {
				t.Fatal("could not read the test retry before unknown-state transition")
			}
			state.Attempts[1].State = "unknown"
			state.Attempts[1].FinishedAt = retry.StartedAt.Add(time.Second)
			if err := store.writeState(state); err != nil {
				t.Fatal("could not persist the test unknown retry state")
			}
		}
	}
	return store, identity, deferred
}

func actualCLIRewriteAttemptStateForSummaryTest(t *testing.T, store *OperationAttemptStore, identity operationPlanPopulationIdentity, mutate func(*operationAttemptState)) operationAttemptState {
	t.Helper()
	state, found, err := store.readState(identity.SourceID, identity.OperationID)
	if err != nil || !found {
		t.Fatal("could not read the test attempt state for a controlled mutation")
	}
	mutate(&state)
	if err := store.writeState(state); err != nil {
		t.Fatal("could not persist the test attempt state mutation")
	}
	return state
}

func actualCLIFileSHA256(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil || len(data) == 0 {
		t.Fatal("could not read a generated source-QA artifact digest")
	}
	return digestOperationGatusBytes(data)
}
