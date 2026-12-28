package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/StatPan/datapan-health/internal/productdelivery"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	os.Exit(run(ctx, os.Args[1:], os.Stdout, os.Stderr))
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	flags := flag.NewFlagSet("health-product-delivery", flag.ContinueOnError)
	flags.SetOutput(stderr)
	defaultConfig := os.Getenv("PRODUCT_DELIVERY_CONFIG")
	if defaultConfig == "" {
		defaultConfig = "config/product-delivery.json"
	}
	defaultState := os.Getenv("PRODUCT_DELIVERY_STATE")
	if defaultState == "" {
		defaultState = "data/product-delivery-state.json"
	}
	defaultStatus := os.Getenv("PRODUCT_DELIVERY_STATUS")
	if defaultStatus == "" {
		defaultStatus = "data/product-delivery-status.json"
	}
	configPath := flags.String("config", defaultConfig, "product delivery configuration path")
	statePath := flags.String("state", defaultState, "durable product delivery state path")
	statusPath := flags.String("status", defaultStatus, "separate liveness/freshness JSON status path")
	once := flags.Bool("once", false, "run one scheduled pass and exit")
	force := flags.Bool("force", false, "with -once, run every check immediately regardless of next_run_at")
	interval := flags.Duration("interval", 0, "override periodic poll/heartbeat interval")
	if err := flags.Parse(args); err != nil {
		return 2
	}
	if flags.NArg() != 0 || (*force && !*once) {
		fmt.Fprintln(stderr, "product delivery configuration is not ready")
		return 2
	}
	config, err := productdelivery.LoadConfig(*configPath)
	if err != nil {
		fmt.Fprintln(stderr, "product delivery configuration is not ready")
		return 1
	}
	sender, err := productdelivery.NewConfiguredHandoffSender(config.Handoff)
	if err != nil {
		fmt.Fprintln(stderr, "product delivery handoff configuration is not ready")
		return 1
	}
	engine, err := productdelivery.NewEngine(config, *statePath, *statusPath, sender)
	if err != nil {
		fmt.Fprintln(stderr, "product delivery engine is not ready")
		return 1
	}
	if *once {
		var report productdelivery.Report
		var passErr error
		if *force {
			report, passErr = engine.RunForced(ctx, time.Now().UTC())
		} else {
			report, passErr = engine.RunOnce(ctx, time.Now().UTC())
		}
		if encodeErr := encodeReport(stdout, report); encodeErr != nil {
			fmt.Fprintln(stderr, "product delivery report could not be written")
			return 1
		}
		if passErr != nil {
			fmt.Fprintln(stderr, "product delivery pass completed with errors")
			return 1
		}
		return 0
	}
	runInterval := engine.Interval()
	if *interval > 0 {
		if *interval < time.Millisecond {
			fmt.Fprintln(stderr, "product delivery configuration is not ready")
			return 1
		}
		runInterval = *interval
	}
	var writeFailed bool
	if err := engine.RunPeriodic(ctx, runInterval, func(report productdelivery.Report, passErr error) {
		if encodeErr := encodeReport(stdout, report); encodeErr != nil {
			writeFailed = true
			fmt.Fprintln(stderr, "product delivery report could not be written")
		}
		if passErr != nil {
			fmt.Fprintln(stderr, "product delivery pass completed with errors")
		}
	}); err != nil {
		fmt.Fprintln(stderr, "product delivery engine is not ready")
		return 1
	}
	if writeFailed {
		return 1
	}
	return 0
}

func encodeReport(writer io.Writer, report productdelivery.Report) error {
	encoder := json.NewEncoder(writer)
	encoder.SetEscapeHTML(false)
	return encoder.Encode(report)
}
