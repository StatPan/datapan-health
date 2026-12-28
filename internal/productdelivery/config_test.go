package productdelivery

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/StatPan/datapan-health/schemas"
)

func validConfigJSON() map[string]any {
	return map[string]any{
		"schema_version":   ConfigSchemaVersion,
		"interval_minutes": 5,
		"web": map[string]any{
			"approved_catalog_url":    "https://canonical.example.test/catalog.json",
			"public_catalog_url":      "https://public.example.test/catalog.json",
			"request_timeout_seconds": 10,
		},
		"cli": map[string]any{
			"binary_path":               "bin/datapan",
			"approved_version":          "v0.1.40",
			"execution_timeout_seconds": 5,
		},
		"registry_ack": map[string]any{
			"approved_publication_url": "https://canonical.example.test/publication.json",
			"ack_url_template":         "https://ack.example.test/ack/{source_sha}.json",
			"request_timeout_seconds":  10,
		},
		"handoff": map[string]any{
			"mode":        HandoffModeFile,
			"outbox_path": "outbox/handoff.jsonl",
		},
	}
}

func writeConfigFile(t *testing.T, value map[string]any) string {
	t.Helper()
	raw, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoadConfigResolvesRelativePathsAndRejectsInvalid(t *testing.T) {
	configPath := writeConfigFile(t, validConfigJSON())
	configRaw, err := os.ReadFile(configPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := schemas.ValidateProductDeliveryConfigV1(configRaw); err != nil {
		t.Fatalf("valid config failed schema validation: %v", err)
	}
	config, err := LoadConfig(configPath)
	if err != nil {
		t.Fatal(err)
	}
	if !filepath.IsAbs(config.CLI.BinaryPath) || !filepath.IsAbs(config.Handoff.OutboxPath) {
		t.Fatalf("relative paths must resolve against config directory: %+v", config)
	}

	cases := []struct {
		name   string
		mutate func(map[string]any)
	}{
		{name: "wrong_schema", mutate: func(value map[string]any) { value["schema_version"] = "v0" }},
		{name: "missing_timeout", mutate: func(value map[string]any) { value["web"].(map[string]any)["request_timeout_seconds"] = 0 }},
		{name: "credential_url", mutate: func(value map[string]any) {
			value["web"].(map[string]any)["public_catalog_url"] = "https://user:pass@public.example.test/catalog.json"
		}},
		{name: "non_http_url", mutate: func(value map[string]any) {
			value["web"].(map[string]any)["approved_catalog_url"] = "file:///tmp/catalog.json"
		}},
		{name: "ambiguous_cli_source", mutate: func(value map[string]any) {
			value["cli"].(map[string]any)["approved_version_url"] = "https://canonical.example.test/cli.json"
		}},
		{name: "bad_template", mutate: func(value map[string]any) {
			value["registry_ack"].(map[string]any)["ack_url_template"] = "https://ack.example.test/ack.json"
		}},
		{name: "bad_env_name", mutate: func(value map[string]any) {
			value["handoff"] = map[string]any{"mode": HandoffModeGateway, "gateway_url_env": "bad-env"}
		}},
		{name: "file_mode_without_path", mutate: func(value map[string]any) {
			value["handoff"] = map[string]any{"mode": HandoffModeFile}
		}},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			value := validConfigJSON()
			testCase.mutate(value)
			if _, err := LoadConfig(writeConfigFile(t, value)); err == nil {
				t.Fatal("invalid configuration was accepted")
			}
		})
	}
}

func TestReportOutputIsRedacted(t *testing.T) {
	fixture := newProductFixture(t)
	now := fixtureBaseTime()
	fixture.setWeb("lag")
	fixture.setCLI("old")
	fixture.setACK("missing")
	fixture.setPublishedAt(now.Add(-7 * time.Hour).Format(time.RFC3339))
	report, err := fixture.engine().RunOnce(context.Background(), now)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := json.Marshal(report)
	if err != nil {
		t.Fatal(err)
	}
	if err := schemas.ValidateProductDeliveryReportV1(encoded); err != nil {
		t.Fatalf("report failed schema validation: %v", err)
	}
	text := string(encoded)
	for _, forbidden := range []string{"http://", "https://", "127.0.0.1", fixture.config.Web.PublicCatalogURL, fixture.statePath, "fixture-token", "must-not-inherit"} {
		if strings.Contains(text, forbidden) {
			t.Fatalf("redacted report contains forbidden value %q: %s", forbidden, text)
		}
	}
}
