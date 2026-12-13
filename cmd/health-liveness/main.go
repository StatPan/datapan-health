package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/StatPan/datapan-health/internal/health"
)

func main() {
	targetsPath := flag.String("targets", env("LIVENESS_TARGETS", "config/liveness-targets.v1.json"), "liveness targets manifest path")
	statePath := flag.String("state", env("LIVENESS_STATE", "data/liveness-state.json"), "atomic liveness state output path")
	workers := flag.Int("workers", 8, "concurrent HTTP probe workers")
	timeout := flag.Duration("timeout", 6*time.Second, "per-request timeout")
	gatewayGap := flag.Duration("gateway-gap", health.MinLivenessHostGap, "minimum delay between apis.data.go.kr requests (at least 1s)")
	hostGap := flag.Duration("host-gap", health.MinLivenessHostGap, "minimum delay between requests to the same institution host (at least 1s)")
	interval := flag.Duration("interval", 10*time.Minute, "sweep interval in daemon mode")
	once := flag.Bool("once", false, "run one complete sweep and exit")
	flag.Parse()

	targets, err := health.LoadLivenessTargets(*targetsPath)
	if err != nil {
		log.Fatalf("load targets %s: %v", *targetsPath, err)
	}
	prober := health.NewLivenessProber(health.LivenessProberConfig{
		Workers:        *workers,
		RequestTimeout: *timeout,
		GatewayGap:     *gatewayGap,
		PerHostGap:     *hostGap,
	})

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	runOnce := func() {
		prev, _ := health.LoadLivenessSnapshotFile(*statePath)
		snap := prober.RunSweep(ctx, targets, prev)
		if err := health.SaveLivenessSnapshotAtomic(*statePath, snap); err != nil {
			log.Printf("save liveness snapshot error: %v", err)
			return
		}
		fmt.Printf("liveness sweep done in %dms: total=%d operational=%d (%.1f%%) spec_broken=%d degraded=%d avg_latency=%dms\n",
			snap.SweepDuration,
			snap.Summary.TotalMonitored,
			snap.Summary.Operational,
			snap.Summary.OperationalPct,
			snap.Summary.SpecBroken,
			snap.Summary.Degraded,
			snap.Summary.AvgLatencyMS,
		)
	}

	runOnce()
	if *once {
		return
	}
	ticker := time.NewTicker(*interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			runOnce()
		}
	}
}

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
