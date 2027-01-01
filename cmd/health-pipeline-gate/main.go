package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/StatPan/datapan-health/internal/health"
)

func main() {
	receiptPath := flag.String("receipt", os.Getenv("PIPELINE_FRESHNESS_STATE"), "redacted pipeline freshness receipt JSON path")
	jobJudgmentDSN := flag.String("pipeline-job-judgment-dsn", os.Getenv("PIPELINE_JOB_JUDGMENT_DSN"), "read-only PostgreSQL DSN for pipeline job judgments")
	jobJudgmentRelation := flag.String("pipeline-job-judgment-relation", envOrDefault("PIPELINE_JOB_JUDGMENT_RELATION", health.DefaultPipelineJobJudgmentRelation), "read-only pipeline job judgment relation (schema.table)")
	jobJudgmentFile := flag.String("pipeline-job-judgments-file", os.Getenv("PIPELINE_JOB_JUDGMENTS_FILE"), "optional local synthetic pipeline job-judgment JSON array")
	domainsArg := flag.String("domains", "", "optional comma-separated domains to gate (default: all tracked domains)")
	gatusURL := flag.String("gatus-url", os.Getenv("GATUS_URL"), "optional Gatus base URL for active alert push")
	gatusToken := flag.String("gatus-token", os.Getenv("GATUS_TOKEN"), "optional Gatus bearer token")
	webhookURL := flag.String("alert-webhook-url", os.Getenv("PIPELINE_ALERT_WEBHOOK_URL"), "optional webhook URL for human-readable stall alerts")
	nowArg := flag.String("now", "", "optional RFC3339 evaluation timestamp (defaults to UTC now)")
	flag.Parse()

	requested, err := health.ParsePipelineGateDomains(*domainsArg)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}

	now := time.Now().UTC()
	if strings.TrimSpace(*nowArg) != "" {
		parsed, parseErr := time.Parse(time.RFC3339, strings.TrimSpace(*nowArg))
		if parseErr != nil {
			fmt.Fprintln(os.Stderr, "invalid -now timestamp")
			os.Exit(2)
		}
		now = parsed.UTC()
	}

	var status health.PipelineFreshnessStatusDocument
	if strings.TrimSpace(*jobJudgmentFile) != "" {
		src := health.NewFilePipelineJobJudgmentSource(*jobJudgmentFile)
		records, loadErr := src.LoadFreshness(context.Background(), now)
		status = health.EvaluatePipelineJobFreshness(records, loadErr, now)
	} else if strings.TrimSpace(*jobJudgmentDSN) != "" {
		src, sourceErr := health.NewPostgresPipelineJobJudgmentSource(context.Background(), *jobJudgmentDSN, *jobJudgmentRelation)
		if sourceErr != nil {
			status = health.EvaluatePipelineJobFreshness(nil, sourceErr, now)
		} else {
			defer src.Close()
			records, loadErr := src.LoadFreshness(context.Background(), now)
			status = health.EvaluatePipelineJobFreshness(records, loadErr, now)
		}
	} else {
		src := health.NewFilePipelineFreshnessSource(*receiptPath)
		receipt, receiptErr := src.Receipt(context.Background())
		status = health.EvaluatePipelineFreshness(receipt, receiptErr, now)
	}
	gate := health.EvaluatePipelineReleaseGate(status, requested)

	if strings.TrimSpace(*gatusURL) != "" && strings.TrimSpace(*gatusToken) != "" {
		pusher := health.NewGatusPusher(*gatusURL, *gatusToken, 10*time.Second)
		if pushErr := health.PushPipelineAlertsToGatus(context.Background(), pusher, status); pushErr != nil {
			fmt.Fprintf(os.Stderr, "gatus alert push failed: %v\n", pushErr)
		}
	}
	if strings.TrimSpace(*webhookURL) != "" {
		if _, alertErr := health.SendPipelineWebhookAlert(context.Background(), &http.Client{Timeout: 5 * time.Second}, *webhookURL, status); alertErr != nil {
			fmt.Fprintf(os.Stderr, "webhook alert failed: %v\n", alertErr)
		}
	}

	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(gate); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(2)
	}
	if !gate.GatePassed {
		os.Exit(1)
	}
}

func envOrDefault(key, fallback string) string {
	if value := strings.TrimSpace(os.Getenv(key)); value != "" {
		return value
	}
	return fallback
}
