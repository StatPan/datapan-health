package registryproducer

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/StatPan/datapan-health/config"
	"github.com/StatPan/datapan-health/internal/health"
	"github.com/StatPan/datapan-health/internal/runtimebundle"
)

const (
	SecretEnvironment = "DATAPAN_DATA_GO_KR_SERVICE_KEY"
	producerRepo      = "StatPan/datapan-health"
	workerMode        = "internal-observe-pinned-shard"
	shardEnvPrefix    = "DATAPAN_HEALTH_OBSERVATION_"
	freshness         = 600 * time.Second
	operationTimeout  = 10 * time.Second
	maxCLIReceipt     = 2048

	observeCapableRelease = "v0.1.42"
)

var ErrTransportUnavailable = errors.New("reviewed CLI static-plan transport is not pinned; no observation was attempted")

// Produce uses the Health runner as the only source of live aggregate bytes.
// Output must not exist. No directory is exported for an incomplete run.
func Produce(ctx context.Context, candidate Candidate, revision, runID, output, executable, cliPath, key string) error {
	if strings.TrimSpace(key) == "" {
		return errors.New("required data.go.kr service key is unavailable")
	}
	if err := VerifyTransport(cliPath); err != nil {
		return err
	}
	if !filepath.IsAbs(output) || !filepath.IsAbs(executable) || !filepath.IsAbs(cliPath) {
		return errors.New("absolute producer paths are required")
	}
	if _, err := os.Lstat(output); !errors.Is(err, os.ErrNotExist) {
		return errors.New("producer output must be a new directory")
	}
	staging, err := os.MkdirTemp(filepath.Dir(output), ".health-producer-")
	if err != nil {
		return errors.New("producer staging is unavailable")
	}
	defer os.RemoveAll(staging)
	planFile := filepath.Join(staging, "plan.json")
	if os.WriteFile(planFile, reviewedPlan, 0o600) != nil {
		return errors.New("producer could not stage reviewed plan")
	}
	now := time.Now().UTC()
	runner := health.BoundedObservationRunner{
		Producer: health.ObservationRunProducer{Repository: producerRepo, Revision: revision}, Registry: candidate.registry,
		BatchSize: 1, MaxParallel: 1, Timeout: operationTimeout, OutputRoot: staging,
		Command: health.ObservationCommandSpec{
			Path: executable, Args: []string{workerMode, cliPath, planFile, candidate.root},
			Environment: []string{SecretEnvironment + "=" + key,
				"GITHUB_EVENT_NAME=workflow_dispatch", "GITHUB_REPOSITORY=" + producerRepo,
				"GITHUB_REF=refs/heads/main", "GITHUB_RUN_ATTEMPT=1"},
		},
		Binding: health.ObservationBindingGuard{Expected: candidate.registry, BindingVerifiedAt: now, ReferenceAt: now, MaxAge: freshness},
	}
	if _, err := runner.Run(ctx, runID, candidate.plans[:]); err != nil {
		return errors.New("bounded producer run failed")
	}
	runRoot := filepath.Join(staging, runID)
	aggregate, err := os.ReadFile(filepath.Join(runRoot, "receipt.json"))
	if err != nil {
		return errors.New("producer aggregate is unavailable")
	}
	handoff, err := verifiedHandoff(aggregate, runRoot, candidate, revision, time.Now().UTC())
	if err != nil {
		return err
	}
	return exportHandoff(output, staging, handoff)
}

// ManualMainWorkflow verifies GitHub context without touching the credential.
func ManualMainWorkflow(getenv func(string) string) bool {
	return getenv("GITHUB_EVENT_NAME") == "workflow_dispatch" && getenv("GITHUB_REPOSITORY") == producerRepo && getenv("GITHUB_REF") == "refs/heads/main" && getenv("GITHUB_RUN_ATTEMPT") == "1"
}

func IsWorkerMode(args []string) bool {
	return len(args) == 4 && args[0] == workerMode
}

// RunWorker is the subprocess entry point. The runner owns its process group
// and discards its stdio. A CLI result cannot directly author receipt bytes.
func RunWorker(ctx context.Context, args []string) error {
	if !IsWorkerMode(args) || !ManualMainWorkflow(os.Getenv) {
		return errors.New("invalid producer worker invocation")
	}
	if !filepath.IsAbs(args[3]) {
		return errors.New("invalid producer worker candidate path")
	}
	candidate, err := VerifyCandidate(args[3])
	if err != nil {
		return err
	}
	if !filepath.IsAbs(args[2]) {
		return errors.New("invalid producer worker plan path")
	}
	if err := checkStagedPlan(args[2]); err != nil {
		return errors.New("producer worker plan is invalid")
	}
	index, err := strconv.Atoi(os.Getenv(shardEnvPrefix + "SHARD_INDEX"))
	if err != nil || index < 0 || index >= len(candidate.plans) || os.Getenv(shardEnvPrefix+"SHARD_DIGEST") != candidate.plans[index].ShardDigest || os.Getenv(shardEnvPrefix+"OPERATION_COUNT") != "1" {
		return errors.New("invalid producer shard binding")
	}
	// Delay BEFORE every dispatch so request starts are at least one second
	// apart even when the previous CLI child took almost no time. The runner
	// includes this delay in its hard ten-second per-member subprocess limit.
	delay := time.NewTimer(time.Second)
	defer delay.Stop()
	select {
	case <-ctx.Done():
		return errors.New("producer shard cancelled")
	case <-delay.C:
	}
	pin, err := reviewedReleasePin(config.RegistryProducerRuntimeLock())
	if err != nil {
		return err
	}
	cli, err := openVerifiedCLI(args[1], pin.BinarySHA256)
	if err != nil {
		return err
	}
	defer cli.Close()
	key := os.Getenv(SecretEnvironment)
	if strings.TrimSpace(key) == "" {
		return errors.New("required data.go.kr service key is unavailable")
	}
	return observeCLI(ctx, cli, args[2], key, candidate.plans[index])
}

func checkStagedPlan(path string) error {
	invalid := errors.New("producer worker plan is invalid")
	root, err := os.OpenRoot(filepath.Dir(path))
	if err != nil {
		return invalid
	}
	defer root.Close()
	staged, err := verifiedStatic(root, filepath.Base(path), planSHA)
	if err != nil || !bytes.Equal(staged, reviewedPlan) {
		return invalid
	}
	return nil
}

// CheckReleaseLock gates download on the reviewed observe-capable release.
func CheckReleaseLock() error {
	_, err := reviewedReleasePin(config.RegistryProducerRuntimeLock())
	return err
}

func reviewedReleasePin(raw string) (runtimebundle.Binary, error) {
	if runtime.GOOS != "linux" || runtime.GOARCH != "amd64" {
		return runtimebundle.Binary{}, ErrTransportUnavailable
	}
	lock, err := runtimebundle.DecodeLock([]byte(raw))
	if err != nil || lock.CLI.Release != observeCapableRelease {
		return runtimebundle.Binary{}, ErrTransportUnavailable
	}
	return lock.CLI.Binaries[runtime.GOARCH], nil
}

// VerifyTransport checks the immutable CLI binary without looking up a credential.
func VerifyTransport(path string) error {
	pin, err := reviewedReleasePin(config.RegistryProducerRuntimeLock())
	if err != nil {
		return err
	}
	return verifyCLIFile(path, pin.BinarySHA256)
}

func verifyCLIFile(path, binarySHA string) error {
	file, err := openVerifiedCLI(path, binarySHA)
	if err == nil {
		file.Close()
	}
	return err
}

func openVerifiedCLI(path, binarySHA string) (*os.File, error) {
	if !filepath.IsAbs(path) {
		return nil, ErrTransportUnavailable
	}
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Mode().Perm()&0o111 == 0 || info.Size() < 1 || info.Size() > 128*1024*1024 {
		return nil, ErrTransportUnavailable
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, ErrTransportUnavailable
	}
	opened, err := file.Stat()
	if err != nil || !os.SameFile(info, opened) {
		file.Close()
		return nil, ErrTransportUnavailable
	}
	h := sha256.New()
	n, err := io.Copy(h, io.LimitReader(file, info.Size()+1))
	if err != nil || n != info.Size() || hex.EncodeToString(h.Sum(nil)) != binarySHA {
		file.Close()
		return nil, ErrTransportUnavailable
	}
	return file, nil
}

func observeCLI(ctx context.Context, cli *os.File, plan, key string, shard health.ObservationShardPlan) error {
	// On Linux ExtraFiles maps the verified inode to fd 3 in the child.
	// Its original filesystem path is never reopened to execute it.
	command := exec.CommandContext(ctx, "/proc/self/fd/3", "health", "observe", "--plan", plan, "--plan-sha256", planSHA, "--shard-index", strconv.Itoa(shard.Index))
	command.ExtraFiles = []*os.File{cli}
	command.Env = []string{SecretEnvironment + "=" + key}
	var stdout limitedReceipt
	command.Stderr, command.Stdout = io.Discard, &stdout
	if command.Run() != nil || !stdout.verified(shard) {
		return errors.New("provider semantics were not verified for the pinned shard")
	}
	return nil
}

type limitedReceipt struct{ buf bytes.Buffer }

func (r *limitedReceipt) Write(p []byte) (int, error) {
	if len(p) > maxCLIReceipt-r.buf.Len() {
		return 0, errors.New("CLI observation receipt exceeded its size limit")
	}
	return r.buf.Write(p)
}

func (r *limitedReceipt) verified(shard health.ObservationShardPlan) bool {
	// Compare typed fields and reject extra or duplicate keys. No untrusted
	// provider fields are ever copied to the exported Health receipt.
	want := map[string]any{
		"schema_version": "datapan.health-static-observation.v1", "plan_sha256": planSHA,
		"shard_index": float64(shard.Index), "membership_digest": shard.ShardDigest,
		"request_started": true, "response_observed": true, "terminal_state": "verified",
	}
	d := json.NewDecoder(bytes.NewReader(r.buf.Bytes()))
	start, err := d.Token()
	if err != nil || start != json.Delim('{') {
		return false
	}
	for d.More() {
		token, err := d.Token()
		key, ok := token.(string)
		expected, known := want[key]
		var actual any
		if err != nil || !ok || !known || d.Decode(&actual) != nil || actual != expected {
			return false
		}
		delete(want, key)
	}
	end, err := d.Token()
	return err == nil && end == json.Delim('}') && len(want) == 0 && d.Decode(new(any)) == io.EOF
}

func verifiedHandoff(aggregate []byte, runRoot string, candidate Candidate, revision string, now time.Time) (health.RegistryAdmissionHandoff, error) {
	invalid := errors.New("producer result is not a fresh, complete, verified run of the pinned plan")
	run, err := health.DecodeBoundedObservationRun(bytes.NewReader(aggregate))
	if err != nil || run.Run.BatchSize != 1 || run.Run.MaxParallel != 1 || run.Run.TimeoutMS != operationTimeout.Milliseconds() || run.Aggregate.TerminalState != "verified" {
		return health.RegistryAdmissionHandoff{}, invalid
	}
	for _, shard := range run.Shards {
		if shard.TerminalState != "verified" || shard.ObservedAt.After(now) || now.Sub(shard.ObservedAt) > freshness || shard.ShardDigest != candidate.plans[shard.Index].ShardDigest {
			return health.RegistryAdmissionHandoff{}, invalid
		}
	}
	return health.BuildRegistryAdmissionHandoff(aggregate, runRoot, health.HandoffGuard{
		ExpectedHealthRevision: revision, ExpectedRegistry: candidate.registry, ReferenceAt: now, MaxAge: freshness,
	})
}

func exportHandoff(output, staging string, handoff health.RegistryAdmissionHandoff) error {
	invalid := errors.New("producer could not stage complete handoff bytes")
	rootPath := filepath.Join(staging, "export")
	if os.Mkdir(rootPath, 0o700) != nil {
		return invalid
	}
	root, err := os.OpenRoot(rootPath)
	if err != nil {
		return invalid
	}
	defer root.Close()
	artifacts := append([]health.HandoffArtifact{handoff.Aggregate}, handoff.Shards...)
	for _, artifact := range artifacts {
		if digest(artifact.Bytes) != artifact.SHA256 || root.MkdirAll(filepath.Dir(artifact.Path), 0o700) != nil || root.WriteFile(artifact.Path, artifact.Bytes, 0o600) != nil {
			return invalid
		}
	}
	if _, err := os.Lstat(output); !errors.Is(err, os.ErrNotExist) || os.Rename(rootPath, output) != nil {
		return invalid
	}
	return nil
}
