// health-canary-window reads a local scheduler receipt export without running probes.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/StatPan/datapan-health/internal/health"
	"github.com/StatPan/datapan-health/internal/runtimebundle"
)

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("health-canary-window", flag.ContinueOnError)
	flags.SetOutput(io.Discard) // Flag parsing errors can echo operator input.
	input := flags.String("receipts", "", "local scheduler receipt JSONL snapshot")
	asOf := flags.String("as-of", "", "exclusive UTC window end (RFC3339 with Z)")
	canaries := flags.String("canaries", "config/canaries.json", "reviewed canary config (runtime lock alongside it)")
	if err := flags.Parse(args); err == flag.ErrHelp {
		flags.SetOutput(stdout)
		flags.PrintDefaults()
		return 0
	} else if err != nil || flags.NArg() != 0 {
		fmt.Fprintln(stderr, "invalid arguments; use -help")
		return 2
	}
	end, err := time.Parse(time.RFC3339Nano, *asOf)
	if *input == "" || *input == "-" || err != nil || !strings.HasSuffix(*asOf, "Z") || end.Add(-24*time.Hour).Year() < 1 {
		fmt.Fprintln(stderr, "a local -receipts path and explicit UTC -as-of timestamp ending in Z are required")
		return 2
	}
	cfg, err := health.LoadCanaryConfig(*canaries)
	if err != nil || len(cfg.Canaries) != 10 {
		fmt.Fprintln(stderr, "reviewed ten-canary configuration unavailable")
		return 1
	}
	lock, err := runtimebundle.ReadLock(filepath.Join(filepath.Dir(*canaries), "runtime-dependencies.json"))
	p := cfg.ConsumptionProvenance
	if err != nil || lock.Registry.CatalogSHA256 != cfg.CatalogSHA256 || lock.Registry.DatasetRevision != p.RegistryDatasetRevision ||
		lock.Registry.SourceRegistrySHA256 != p.SourceRegistrySHA256 || lock.Registry.ManifestSHA256 != p.ReleaseManifestSHA256 || lock.Registry.ReleaseTag != p.ReleaseTag {
		fmt.Fprintln(stderr, "matching reviewed runtime dependency lock unavailable")
		return 1
	}
	info, err := os.Stat(*input)
	if err != nil || !info.Mode().IsRegular() {
		fmt.Fprintln(stderr, "receipt snapshot must be a readable local regular file")
		return 1
	}
	f, err := os.Open(*input)
	if err != nil {
		fmt.Fprintln(stderr, "receipt snapshot unavailable")
		return 1
	}
	defer f.Close()
	report, err := readWindow(f, cfg, lock.CLI.Release, end.UTC())
	if err != nil {
		fmt.Fprintln(stderr, "receipt snapshot read failed")
		return 1
	}
	if err := json.NewEncoder(stdout).Encode(report); err != nil {
		fmt.Fprintln(stderr, "report write failed")
		return 1
	}
	return 0
}
