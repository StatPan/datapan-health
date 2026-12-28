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
	"unicode"
	"unicode/utf8"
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
	if config.SchemaVersion != ConfigSchemaVersion || config.IntervalMinutes < 0 || config.IntervalMinutes > MaxIntervalMinutes {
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
	webInterval, err := effectiveInterval(config.IntervalMinutes, config.Web.IntervalMinutes)
	if err != nil {
		return err
	}
	cliInterval, err := effectiveInterval(config.IntervalMinutes, config.CLI.IntervalMinutes)
	if err != nil {
		return err
	}
	registryInterval, err := effectiveInterval(config.IntervalMinutes, config.RegistryACK.IntervalMinutes)
	if err != nil {
		return err
	}
	config.Web.IntervalMinutes = webInterval
	config.CLI.IntervalMinutes = cliInterval
	config.RegistryACK.IntervalMinutes = registryInterval
	if config.Handoff.RecoveryMarker == "" {
		config.Handoff.RecoveryMarker = DefaultRecoveryMarker
	} else if err := validateRecoveryMarker(config.Handoff.RecoveryMarker); err != nil {
		return err
	} else {
		config.Handoff.RecoveryMarker = strings.TrimSpace(config.Handoff.RecoveryMarker)
	}
	switch config.Handoff.Mode {
	case HandoffModeGateway:
		// Platform owns standard RESOLVED rendering for gateway messages.
		// recovery_marker is a local file-handoff override only.
		if config.Handoff.RecoveryMarker != DefaultRecoveryMarker {
			return errInvalidConfig
		}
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

func effectiveInterval(fallback, configured int) (int, error) {
	value := configured
	if value == 0 {
		value = fallback
	}
	if value < 1 || value > MaxIntervalMinutes {
		return 0, errInvalidConfig
	}
	return value, nil
}

func validateRecoveryMarker(marker string) error {
	trimmed := strings.TrimSpace(marker)
	if trimmed == "" || utf8.RuneCountInString(trimmed) > 64 {
		return errInvalidConfig
	}
	for _, r := range trimmed {
		if unicode.IsControl(r) || r == '\r' || r == '\n' || r == '\t' {
			return errInvalidConfig
		}
	}
	return nil
}

func checkDocumentName(source string) string {
	switch source {
	case SourceWeb:
		return "web"
	case SourceCLI:
		return "cli"
	case SourceRegistry:
		return "registry_ack"
	default:
		return ""
	}
}

func checkSourceForName(name string) (string, bool) {
	switch name {
	case "web":
		return SourceWeb, true
	case "cli":
		return SourceCLI, true
	case "registry_ack":
		return SourceRegistry, true
	default:
		return "", false
	}
}

func (config Config) intervalForSource(source string) time.Duration {
	var minutes int
	switch source {
	case SourceWeb:
		minutes = config.Web.IntervalMinutes
	case SourceCLI:
		minutes = config.CLI.IntervalMinutes
	case SourceRegistry:
		minutes = config.RegistryACK.IntervalMinutes
	}
	if minutes <= 0 {
		minutes = config.IntervalMinutes
	}
	if minutes <= 0 {
		minutes = 1
	}
	return time.Duration(minutes) * time.Minute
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

func validateStatusError(value string) bool {
	if value == "" {
		return true
	}
	if len(value) > 128 {
		return false
	}
	for _, r := range value {
		if !(r >= 'a' && r <= 'z') && !(r >= '0' && r <= '9') && r != '_' && r != ',' {
			return false
		}
	}
	return true
}
