package productdelivery

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
)

var errProductDeliveryStatus = errors.New("product delivery status unavailable")

const (
	statusCheckWeb      = "web"
	statusCheckCLI      = "cli"
	statusCheckRegistry = "registry_ack"
)

type CheckStatus struct {
	LastPassAt        *time.Time `json:"last_pass_at"`
	LastSuccessAt     *time.Time `json:"last_success_at"`
	LastErrorAt       *time.Time `json:"last_error_at"`
	LastError         string     `json:"last_error"`
	ConsecutiveErrors int        `json:"consecutive_errors"`
	IntervalMinutes   int        `json:"interval_minutes"`
}

// Status is the separate, non-SQLite JSON liveness/freshness file consumed by
// external monitors. It is intentionally independent of the alert state file.
type Status struct {
	SchemaVersion      string                 `json:"schema_version"`
	LastPassAt         time.Time              `json:"last_pass_at"`
	LastSuccessAt      *time.Time             `json:"last_success_at"`
	LastErrorAt        *time.Time             `json:"last_error_at"`
	LastError          string                 `json:"last_error"`
	ConsecutiveErrors  int                    `json:"consecutive_errors"`
	ProcessHeartbeatAt time.Time              `json:"process_heartbeat_at"`
	Checks             map[string]CheckStatus `json:"checks"`
}

func newStatus(config Config) Status {
	status := Status{
		SchemaVersion: StatusSchemaVersion,
		Checks:        make(map[string]CheckStatus),
	}
	for _, name := range []string{statusCheckWeb, statusCheckCLI, statusCheckRegistry} {
		status.Checks[name] = CheckStatus{IntervalMinutes: statusIntervalMinutes(config, name)}
	}
	return status
}

func statusIntervalMinutes(config Config, name string) int {
	source, ok := checkSourceForName(name)
	if !ok {
		return 0
	}
	minutes := int(config.intervalForSource(source) / time.Minute)
	if minutes < 1 {
		return 1
	}
	return minutes
}

func (status *Status) refreshIntervals(config Config) {
	if status.Checks == nil {
		status.Checks = make(map[string]CheckStatus)
	}
	for _, name := range []string{statusCheckWeb, statusCheckCLI, statusCheckRegistry} {
		check := status.Checks[name]
		check.IntervalMinutes = statusIntervalMinutes(config, name)
		status.Checks[name] = check
	}
}

func (status *Status) recordCheck(name string, result Result, now time.Time, config Config) {
	if status.Checks == nil {
		status.Checks = make(map[string]CheckStatus)
	}
	now = now.UTC()
	check := status.Checks[name]
	check.IntervalMinutes = statusIntervalMinutes(config, name)
	if check.LastPassAt != nil && now.Before(*check.LastPassAt) {
		mergeHistoricalCheckOutcome(&check, result, now)
		status.Checks[name] = check
		return
	}
	check.LastPassAt = utcTimePointer(now)
	if result.State == StateObservationFailed {
		check.LastErrorAt = utcTimePointer(now)
		check.LastError = result.Reason
		check.ConsecutiveErrors++
	} else {
		check.LastSuccessAt = utcTimePointer(now)
		check.LastError = ""
		check.ConsecutiveErrors = 0
	}
	status.Checks[name] = check
}

// mergeHistoricalCheckOutcome preserves independently timestamped success and
// error history from a concurrent older pass without replacing the newer
// pass's outcome or consecutive failure state.
func mergeHistoricalCheckOutcome(check *CheckStatus, result Result, now time.Time) {
	if result.State == StateObservationFailed {
		if check.LastErrorAt == nil || now.After(*check.LastErrorAt) {
			check.LastErrorAt = utcTimePointer(now)
			check.LastError = result.Reason
		}
		return
	}
	if check.LastSuccessAt == nil || now.After(*check.LastSuccessAt) {
		check.LastSuccessAt = utcTimePointer(now)
	}
}

func (status *Status) recordPassOutcome(now time.Time, errorClasses []string, acted bool) {
	status.recordPassOutcomeWithProgress(now, errorClasses, acted, false)
}

func (status *Status) recordPassOutcomeWithProgress(now time.Time, errorClasses []string, acted bool, errorsAlreadyCounted bool) {
	status.recordPassOutcomeWithProgressOptions(now, errorClasses, acted, errorsAlreadyCounted, false)
}

func (status *Status) recordLockContention(now time.Time) {
	status.recordPassOutcomeWithProgressOptions(now, []string{"state_unavailable"}, false, false, true)
}

func (status *Status) recordPassOutcomeWithProgressOptions(now time.Time, errorClasses []string, acted bool, errorsAlreadyCounted bool, preserveExistingClassification bool) {
	now = now.UTC()
	errorClasses = uniqueStrings(errorClasses)
	status.ProcessHeartbeatAt = laterUTC(status.ProcessHeartbeatAt, now)
	hasError := len(errorClasses) > 0
	if hasError {
		if preserveExistingClassification && !statusErrorUnresolved(status) {
			preserveExistingClassification = false
		}
		updateStatusErrorClassification(status, now, errorClasses, preserveExistingClassification)
	} else if acted && (status.LastSuccessAt == nil || now.After(*status.LastSuccessAt)) {
		status.LastSuccessAt = utcTimePointer(now)
	}
	if !status.LastPassAt.IsZero() && now.Before(status.LastPassAt) {
		return
	}
	status.LastPassAt = now
	if hasError {
		status.LastError = mergeStatusErrorClasses(status.LastError, errorClasses)
		if !errorsAlreadyCounted {
			status.ConsecutiveErrors++
		}
		return
	}
	if acted {
		status.LastSuccessAt = utcTimePointer(now)
		status.ConsecutiveErrors = 0
	}
}

// recordProgressErrors publishes a completed pass error while the pass is
// still active, before a later interruptible operation. It counts the pass at
// most once so final pass recording does not double-count the failure.
func (status *Status) recordProgressErrors(now time.Time, errorClasses []string, preserveExisting bool) bool {
	now = now.UTC()
	errorClasses = uniqueStrings(errorClasses)
	if len(errorClasses) == 0 {
		return false
	}
	advanced := updateStatusErrorClassification(status, now, errorClasses, preserveExisting)
	if !status.LastPassAt.IsZero() && now.Before(status.LastPassAt) {
		return false
	}
	if advanced {
		status.ConsecutiveErrors++
		return true
	}
	return false
}

// statusContentionChangedSince reports whether the status gained or updated a
// state_unavailable lock-contention classification since the active pass loaded
// its initial snapshot, so that pass does not overwrite a concurrent failure.
func statusContentionChangedSince(initial, current Status) bool {
	if !containsStatusErrorClass(statusErrorClasses(current.LastError), "state_unavailable") {
		return false
	}
	if !containsStatusErrorClass(statusErrorClasses(initial.LastError), "state_unavailable") {
		return true
	}
	if current.LastError != initial.LastError {
		return true
	}
	if current.LastErrorAt == nil {
		return false
	}
	return initial.LastErrorAt == nil || !current.LastErrorAt.Equal(*initial.LastErrorAt)
}

// updateStatusErrorClassification records a pass's error classes while
// preserving time ordering. A newer ordinary error replaces the previous
// classification, but explicit lock-contention preservation and older-timestamp
// concurrent passes retain existing classes so known failures stay visible in
// either completion order and across retries without moving timestamps back.
func updateStatusErrorClassification(status *Status, now time.Time, errorClasses []string, preserveExisting bool) bool {
	newer := status.LastErrorAt == nil || now.After(*status.LastErrorAt)
	if newer {
		status.LastErrorAt = utcTimePointer(now)
	}
	if !newer || preserveExisting {
		status.LastError = mergeStatusErrorClasses(status.LastError, errorClasses)
	} else {
		status.LastError = joinStatusErrorClasses(errorClasses)
	}
	return newer
}

// statusErrorUnresolved reports whether the recorded error still represents an
// unrecovered failure that can overlap a concurrent contention classification.
func statusErrorUnresolved(status *Status) bool {
	if status.LastError == "" || status.LastErrorAt == nil {
		return false
	}
	if status.ConsecutiveErrors > 0 {
		return true
	}
	return status.LastSuccessAt == nil || status.LastSuccessAt.Before(*status.LastErrorAt)
}

func observedLatestFailure(status *Status, previousObserved map[string]*CheckObservedState) (time.Time, bool) {
	var latest time.Time
	found := false
	for name, observed := range previousObserved {
		if observed == nil || observed.State != StateObservationFailed {
			continue
		}
		observedAt := observed.ObservedAt.UTC()
		if check, ok := status.Checks[name]; ok && check.LastSuccessAt != nil && check.LastSuccessAt.After(observedAt) {
			// The failure was already recorded and later recovered by a
			// successful observation of this check.
			continue
		}
		if !found || observedAt.After(latest) {
			latest = observedAt
			found = true
		}
	}
	return latest, found
}

func observedGlobalErrorPending(status Status, previousObserved map[string]*CheckObservedState) bool {
	latest, ok := observedLatestFailure(&status, previousObserved)
	if !ok {
		return false
	}
	if status.LastErrorAt == nil || latest.After(*status.LastErrorAt) {
		return true
	}
	return !containsStatusErrorClass(statusErrorClasses(status.LastError), "check_observation_failed")
}

// reconcileObservedGlobalError restores global check-failure history from a
// durable observation committed before the status write, such as process death
// after state persistence or per-check status publication but before progress
// errors were recorded. Multiple failed checks from one durable observation
// timestamp are counted once. Unresolved overlapping failures, such as lock
// contention recorded in either timestamp order, remain merged in last_error.
func reconcileObservedGlobalError(status *Status, previousObserved map[string]*CheckObservedState) bool {
	if !observedGlobalErrorPending(*status, previousObserved) {
		return false
	}
	latest, _ := observedLatestFailure(status, previousObserved)
	preserveExisting := statusErrorUnresolved(status)
	advanced := updateStatusErrorClassification(status, latest, []string{"check_observation_failed"}, preserveExisting)
	if advanced {
		status.ConsecutiveErrors++
	}
	return true
}

func statusErrorClasses(existing string) []string {
	if existing == "" {
		return nil
	}
	parts := strings.Split(existing, ",")
	classes := make([]string, 0, len(parts))
	for _, class := range parts {
		if class != "" {
			classes = append(classes, class)
		}
	}
	return classes
}

func containsStatusErrorClass(classes []string, target string) bool {
	for _, class := range classes {
		if class == target {
			return true
		}
	}
	return false
}

func joinStatusErrorClasses(errorClasses []string) string {
	joined := strings.Join(uniqueStrings(errorClasses), ",")
	if len(joined) > 128 {
		joined = joined[:128]
	}
	return joined
}

func mergeStatusErrorClasses(existing string, errorClasses []string) string {
	classes := append(statusErrorClasses(existing), errorClasses...)
	return joinStatusErrorClasses(classes)
}

func laterUTC(current, candidate time.Time) time.Time {
	candidate = candidate.UTC()
	if current.IsZero() || candidate.After(current) {
		return candidate
	}
	return current.UTC()
}

func acquireStatusLock(path string) (func(), error) {
	directory := filepath.Dir(path)
	if err := os.MkdirAll(directory, 0700); err != nil {
		return nil, errProductDeliveryStatus
	}
	if info, err := os.Lstat(directory); err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return nil, errProductDeliveryStatus
	}
	lockPath := path + ".lock"
	if info, err := os.Lstat(lockPath); err == nil {
		if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			return nil, errProductDeliveryStatus
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, errProductDeliveryStatus
	}
	file, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, errProductDeliveryStatus
	}
	if err := lockFileExclusiveWait(file); err != nil {
		_ = file.Close()
		return nil, errProductDeliveryStatus
	}
	return func() {
		_ = unlockFile(file)
		_ = file.Close()
	}, nil
}

func updateStatus(path string, config Config, update func(*Status)) error {
	release, err := acquireStatusLock(path)
	if err != nil {
		return err
	}
	defer release()
	status, err := loadStatus(path, config)
	if err != nil {
		return err
	}
	status.refreshIntervals(config)
	update(&status)
	return saveStatus(path, status)
}

func loadStatus(path string, config Config) (Status, error) {
	info, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return newStatus(config), nil
	}
	if err != nil || !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
		return Status{}, errProductDeliveryStatus
	}
	directoryInfo, err := os.Lstat(filepath.Dir(path))
	if err != nil || !directoryInfo.IsDir() || directoryInfo.Mode()&os.ModeSymlink != 0 {
		return Status{}, errProductDeliveryStatus
	}
	file, err := os.Open(path)
	if err != nil {
		return Status{}, errProductDeliveryStatus
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, MaxStatusFileBytes+1))
	if err != nil || len(data) == 0 || len(data) > MaxStatusFileBytes {
		return Status{}, errProductDeliveryStatus
	}
	var status Status
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&status) != nil || decoder.Decode(new(any)) != io.EOF {
		return Status{}, errProductDeliveryStatus
	}
	if err := validateStatus(status); err != nil {
		return Status{}, errProductDeliveryStatus
	}
	return status, nil
}

func saveStatus(path string, status Status) error {
	if err := validateStatus(status); err != nil {
		return errProductDeliveryStatus
	}
	encoded, err := json.Marshal(status)
	if err != nil || len(encoded) > MaxStatusFileBytes {
		return errProductDeliveryStatus
	}
	directory := filepath.Dir(path)
	if err := os.MkdirAll(directory, 0700); err != nil {
		return errProductDeliveryStatus
	}
	if info, err := os.Lstat(directory); err != nil || !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return errProductDeliveryStatus
	}
	if info, err := os.Lstat(path); err == nil {
		if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 {
			return errProductDeliveryStatus
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return errProductDeliveryStatus
	}
	temp, err := os.CreateTemp(directory, ".product-delivery-status-")
	if err != nil {
		return errProductDeliveryStatus
	}
	tempName := temp.Name()
	cleanup := func() {
		_ = temp.Close()
		_ = os.Remove(tempName)
	}
	if err := temp.Chmod(0600); err != nil {
		cleanup()
		return errProductDeliveryStatus
	}
	if _, err := temp.Write(encoded); err != nil {
		cleanup()
		return errProductDeliveryStatus
	}
	if err := temp.Sync(); err != nil {
		cleanup()
		return errProductDeliveryStatus
	}
	if err := temp.Close(); err != nil {
		_ = os.Remove(tempName)
		return errProductDeliveryStatus
	}
	if err := os.Rename(tempName, path); err != nil {
		_ = os.Remove(tempName)
		return errProductDeliveryStatus
	}
	return nil
}

func validateStatus(status Status) error {
	if status.SchemaVersion != StatusSchemaVersion || !isUTCTimestamp(status.LastPassAt) || !isUTCTimestamp(status.ProcessHeartbeatAt) || status.ConsecutiveErrors < 0 || !validateStatusError(status.LastError) {
		return errProductDeliveryStatus
	}
	if status.LastSuccessAt != nil && !isUTCTimestamp(*status.LastSuccessAt) {
		return errProductDeliveryStatus
	}
	if status.LastErrorAt != nil && !isUTCTimestamp(*status.LastErrorAt) {
		return errProductDeliveryStatus
	}
	if len(status.Checks) != 3 {
		return errProductDeliveryStatus
	}
	for _, name := range []string{statusCheckWeb, statusCheckCLI, statusCheckRegistry} {
		check, ok := status.Checks[name]
		if !ok || check.IntervalMinutes < 1 || check.IntervalMinutes > MaxIntervalMinutes || check.ConsecutiveErrors < 0 || !validateStatusError(check.LastError) {
			return errProductDeliveryStatus
		}
		if check.LastPassAt != nil && !isUTCTimestamp(*check.LastPassAt) {
			return errProductDeliveryStatus
		}
		if check.LastSuccessAt != nil && !isUTCTimestamp(*check.LastSuccessAt) {
			return errProductDeliveryStatus
		}
		if check.LastErrorAt != nil && !isUTCTimestamp(*check.LastErrorAt) {
			return errProductDeliveryStatus
		}
	}
	return nil
}

func isUTCTimestamp(value time.Time) bool {
	if value.IsZero() {
		return false
	}
	_, offset := value.Zone()
	return offset == 0
}

func utcTimePointer(value time.Time) *time.Time {
	utc := value.UTC()
	return &utc
}
