package productdelivery

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"time"
)

var (
	approvedReleasePattern = regexp.MustCompile(`^v[0-9]+\.[0-9]+\.[0-9]+$`)
	envNamePattern         = regexp.MustCompile(`^[A-Z][A-Z0-9_]{0,80}$`)
	sourceSHAPattern       = regexp.MustCompile(`^[0-9a-f]{40}$`)
)

var errInvalidConfig = errors.New("invalid product delivery configuration")

// LoadConfig reads and validates the bounded configuration. Relative binary
// and outbox paths are resolved against the configuration directory.
func LoadConfig(path string) (Config, error) {
	absolutePath, err := filepath.Abs(path)
	if err != nil {
		return Config{}, errInvalidConfig
	}
	file, err := os.Open(absolutePath)
	if err != nil {
		return Config{}, errInvalidConfig
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, MaxConfigBytes+1))
	if err != nil || len(data) == 0 || len(data) > MaxConfigBytes {
		return Config{}, errInvalidConfig
	}
	var config Config
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&config) != nil || decoder.Decode(new(any)) != io.EOF {
		return Config{}, errInvalidConfig
	}
	if err := validateConfig(&config); err != nil {
		return Config{}, errInvalidConfig
	}
	baseDir := filepath.Dir(absolutePath)
	config.CLI.BinaryPath = resolveConfigPath(baseDir, config.CLI.BinaryPath)
	if config.Handoff.OutboxPath != "" {
		config.Handoff.OutboxPath = resolveConfigPath(baseDir, config.Handoff.OutboxPath)
	}
	return config, nil
}

func validateConfig(config *Config) error {
	if config.SchemaVersion != ConfigSchemaVersion || config.IntervalMinutes < 1 || config.IntervalMinutes > 24*60 {
		return errInvalidConfig
	}
	if err := validateHTTPURL(config.Web.ApprovedCatalogURL); err != nil {
		return err
	}
	if err := validateHTTPURL(config.Web.PublicCatalogURL); err != nil {
		return err
	}
	if config.Web.RequestTimeoutSeconds < 1 || config.Web.RequestTimeoutSeconds > 30 {
		return errInvalidConfig
	}
	if strings.TrimSpace(config.CLI.BinaryPath) == "" || config.CLI.ExecutionTimeoutSeconds < 1 || config.CLI.ExecutionTimeoutSeconds > 30 {
		return errInvalidConfig
	}
	if (config.CLI.ApprovedVersion == "") == (config.CLI.ApprovedVersionURL == "") {
		return errInvalidConfig
	}
	if config.CLI.ApprovedVersion != "" && !approvedReleasePattern.MatchString(config.CLI.ApprovedVersion) {
		return errInvalidConfig
	}
	if config.CLI.ApprovedVersionURL != "" {
		if err := validateHTTPURL(config.CLI.ApprovedVersionURL); err != nil {
			return err
		}
	}
	if err := validateHTTPURL(config.RegistryACK.ApprovedPublicationURL); err != nil {
		return err
	}
	if config.RegistryACK.RequestTimeoutSeconds < 1 || config.RegistryACK.RequestTimeoutSeconds > 30 {
		return errInvalidConfig
	}
	if err := validateACKTemplate(config.RegistryACK.ACKURLTemplate); err != nil {
		return err
	}
	switch config.Handoff.Mode {
	case HandoffModeGateway:
		if config.Handoff.GatewayURLEnv == "" {
			config.Handoff.GatewayURLEnv = DefaultGatewayURLEnv
		}
		if config.Handoff.GatewayTokenEnv == "" {
			config.Handoff.GatewayTokenEnv = DefaultGatewayTokenEnv
		}
		if !envNamePattern.MatchString(config.Handoff.GatewayURLEnv) || !envNamePattern.MatchString(config.Handoff.GatewayTokenEnv) {
			return errInvalidConfig
		}
	case HandoffModeFile:
		if strings.TrimSpace(config.Handoff.OutboxPath) == "" {
			return errInvalidConfig
		}
	}
	if config.Handoff.Mode != HandoffModeGateway && config.Handoff.Mode != HandoffModeFile {
		return errInvalidConfig
	}
	return nil
}

func resolveConfigPath(baseDir, path string) string {
	if filepath.IsAbs(path) {
		return filepath.Clean(path)
	}
	return filepath.Join(baseDir, path)
}

func validateHTTPURL(raw string) error {
	if raw == "" || len(raw) > 2048 || strings.ContainsAny(raw, "\r\n\t ") {
		return errInvalidConfig
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed == nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" || parsed.User != nil || parsed.Fragment != "" || parsed.RawFragment != "" {
		return errInvalidConfig
	}
	return nil
}

func validateACKTemplate(template string) error {
	if template == "" || len(template) > 2048 || strings.Count(template, "{source_sha}") != 1 {
		return errInvalidConfig
	}
	replacement := strings.Replace(template, "{source_sha}", strings.Repeat("a", 40), 1)
	return validateHTTPURL(replacement)
}

func configInterval(config Config) time.Duration {
	return time.Duration(config.IntervalMinutes) * time.Minute
}
