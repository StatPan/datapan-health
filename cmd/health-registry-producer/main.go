package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/StatPan/datapan-health/internal/health/registryproducer"
)

func main() {
	if err := run(context.Background(), os.Args[1:], os.Getenv); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, getenv func(string) string) error {
	if registryproducer.IsWorkerMode(args) {
		return registryproducer.RunWorker(ctx, args)
	}
	flags := flag.NewFlagSet("health-registry-producer", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	registryDir := flags.String("registry-dir", "", "absolute immutable Registry checkout directory")
	output := flags.String("output-dir", "", "absolute new artifact directory")
	cli := flags.String("datapan-cli", "", "absolute reviewed CLI binary path")
	check := flags.Bool("check-candidate", false, "verify only public checkout bytes without a credential")
	checkRelease := flags.Bool("check-release", false, "gate download on the reviewed CLI release lock")
	checkTransport := flags.Bool("check-transport", false, "verify only the pinned CLI binary without a credential")
	if flags.Parse(args) != nil || flags.NArg() != 0 {
		return errors.New("invalid health registry producer arguments")
	}
	if *checkRelease {
		if *check || *checkTransport || *registryDir != "" || *output != "" || *cli != "" {
			return errors.New("invalid health registry producer arguments")
		}
		return registryproducer.CheckReleaseLock()
	}
	if *checkTransport {
		if *check || *registryDir != "" || *output != "" {
			return errors.New("invalid health registry producer arguments")
		}
		return registryproducer.VerifyTransport(*cli)
	}
	if !filepath.IsAbs(*registryDir) || (*check && (*output != "" || *cli != "")) {
		return errors.New("invalid health registry producer arguments")
	}
	if !*check && (getenv("GITHUB_EVENT_NAME") != "workflow_dispatch" || getenv("GITHUB_REPOSITORY") != "StatPan/datapan-health" || getenv("GITHUB_REF") != "refs/heads/main" || getenv("GITHUB_RUN_ATTEMPT") != "1") {
		return errors.New("producer requires a manual datapan-health main workflow")
	}
	candidate, err := registryproducer.VerifyCandidate(*registryDir)
	if err != nil || *check {
		return err
	}
	executable, err := os.Executable()
	if err != nil {
		return errors.New("producer executable is unavailable")
	}
	runID := "health-run-" + strings.Join([]string{"gha", getenv("GITHUB_RUN_ID"), getenv("GITHUB_RUN_ATTEMPT")}, "-")
	return registryproducer.Produce(ctx, candidate, getenv("GITHUB_SHA"), runID, *output, executable, *cli, getenv(registryproducer.SecretEnvironment))
}
