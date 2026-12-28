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
	"unicode/utf8"
)

var errProductDeliveryState = errors.New("product delivery state unavailable")

type stateLock struct {
	release func()
}

func newState() State {
	return State{
		SchemaVersion: StateSchemaVersion,
		Checks: map[string]CheckScheduleState{
			"web":          {},
			"cli":          {},
			"registry_ack": {},
		},
		Alerts:   make(map[string]AlertState),
		Pending:  make(map[string]PendingDelivery),
		Deferred: make(map[string]DeferredObservation),
	}
}

func loadState(path string) (State, error) {
	file, err := os.Open(path)
	if errors.Is(err, os.ErrNotExist) {
		return newState(), nil
	}
	if err != nil {
		return State{}, errProductDeliveryState
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, MaxStateFileBytes+1))
	if err != nil || len(data) == 0 || len(data) > MaxStateFileBytes {
		return State{}, errProductDeliveryState
	}
	var state State
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&state) != nil || decoder.Decode(new(any)) != io.EOF {
		return State{}, errProductDeliveryState
	}
	normalizeState(&state)
	if err := validateState(state); err != nil {
		return State{}, errProductDeliveryState
	}
	return state, nil
}

func normalizeState(state *State) {
	if state.Checks == nil {
		state.Checks = make(map[string]CheckScheduleState)
	}
	for _, name := range []string{"web", "cli", "registry_ack"} {
		if _, ok := state.Checks[name]; !ok {
			state.Checks[name] = CheckScheduleState{}
		}
	}
	if state.Pending == nil {
		state.Pending = make(map[string]PendingDelivery)
	}
	if state.Alerts == nil {
		state.Alerts = make(map[string]AlertState)
	}
	if state.Deferred == nil {
		state.Deferred = make(map[string]DeferredObservation)
	}
	for key, alert := range state.Alerts {
		if alert.AlertSentAt.IsZero() {
			alert.AlertSentAt = alert.LastSentAt
			state.Alerts[key] = alert
		}
	}
	for key, pending := range state.Pending {
		if pending.RecoveryMarker == "" {
			pending.RecoveryMarker = DefaultRecoveryMarker
			state.Pending[key] = pending
		}
	}
}

func validateState(state State) error {
	if state.SchemaVersion != StateSchemaVersion || state.Alerts == nil || state.Checks == nil || state.Pending == nil || state.Deferred == nil {
		return errProductDeliveryState
	}
	for name, check := range state.Checks {
		if _, ok := checkSourceForName(name); !ok {
			return errProductDeliveryState
		}
		if !check.NextRunAt.IsZero() && check.NextRunAt.Location() != time.UTC {
			return errProductDeliveryState
		}
	}
	for key, alert := range state.Alerts {
		definition, ok := definitionForSource(alert.Source)
		if !ok || alert.Target != definition.target || alertKey(alert.Source, alert.Target) != key || !validSeverity(alert.Severity) || alert.OpenSince.IsZero() || alert.LastSentAt.IsZero() || alert.AlertSentAt.IsZero() || alert.LastReason == "" {
			return errProductDeliveryState
		}
		if alert.LastSentAt.Before(alert.OpenSince) || alert.AlertSentAt.Before(alert.OpenSince) || alert.AlertSentAt.After(alert.LastSentAt) {
			return errProductDeliveryState
		}
	}
	for key, pending := range state.Pending {
		definition, ok := definitionForSource(pending.Source)
		if !ok || pending.Target != definition.target || alertKey(pending.Source, pending.Target) != key || !validUUIDv5(pending.DeliveryID) || pending.ObservedAt.IsZero() || pending.ObservedAt.Location() != time.UTC || strings.TrimSpace(pending.Detail) == "" || strings.TrimSpace(pending.Reason) == "" || validateRecoveryMarker(pending.RecoveryMarker) != nil {
			return errProductDeliveryState
		}
		switch pending.Kind {
		case EventAlert, EventEscalation, EventReminder:
			if !validSeverity(pending.Level) {
				return errProductDeliveryState
			}
		case EventResolved:
			if pending.Level != LevelRESOLVED {
				return errProductDeliveryState
			}
		default:
			return errProductDeliveryState
		}
	}
	for key, latest := range state.Deferred {
		var previous time.Time
		for index, deferred := range append(append([]DeferredObservation(nil), latest.Earlier...), latest) {
			if index < len(latest.Earlier) && len(deferred.Earlier) != 0 {
				return errProductDeliveryState
			}
			if validateDeferredObservation(key, deferred) != nil || (!previous.IsZero() && deferred.ObservedAt.Before(previous)) {
				return errProductDeliveryState
			}
			previous = deferred.ObservedAt
		}
	}
	return nil
}

func validateDeferredObservation(key string, deferred DeferredObservation) error {
	definition, ok := definitionForSource(deferred.Source)
	if !ok || deferred.Target != definition.target || alertKey(deferred.Source, deferred.Target) != key || deferred.ObservedAt.IsZero() || deferred.ObservedAt.Location() != time.UTC || strings.TrimSpace(deferred.Reason) == "" || strings.ContainsAny(deferred.Reason, "\r\n") || strings.ContainsAny(deferred.Detail, "\r\n") || utf8.RuneCountInString(deferred.Detail) > maxHandoffDetailRunes {
		return errProductDeliveryState
	}
	switch deferred.State {
	case StateOK, StateMismatch, StateObservationFailed:
	default:
		return errProductDeliveryState
	}
	if deferred.Severity != "" && !validSeverity(deferred.Severity) {
		return errProductDeliveryState
	}
	if deferred.MatchConfirmed && deferred.State != StateOK {
		return errProductDeliveryState
	}
	return nil
}

func deferredChain(latest DeferredObservation) []DeferredObservation {
	if latest.State == "" && len(latest.Earlier) == 0 && latest.Source == "" {
		return nil
	}
	chain := make([]DeferredObservation, 0, len(latest.Earlier)+1)
	for _, earlier := range latest.Earlier {
		earlier.Earlier = nil
		chain = append(chain, earlier)
	}
	latest.Earlier = nil
	chain = append(chain, latest)
	return chain
}

func setDeferredChain(state *State, key string, chain []DeferredObservation) {
	if len(chain) == 0 {
		delete(state.Deferred, key)
		return
	}
	latest := chain[len(chain)-1]
	latest.Earlier = nil
	if len(chain) > 1 {
		latest.Earlier = make([]DeferredObservation, len(chain)-1)
		for index, item := range chain[:len(chain)-1] {
			item.Earlier = nil
			latest.Earlier[index] = item
		}
	}
	state.Deferred[key] = latest
}

func sameDeferredOutcome(previous, next DeferredObservation) bool {
	return previous.Source == next.Source &&
		previous.Target == next.Target &&
		previous.State == next.State &&
		previous.Reason == next.Reason &&
		previous.Severity == next.Severity &&
		previous.MatchConfirmed == next.MatchConfirmed
}

func appendDeferredObservation(state *State, key string, observation DeferredObservation) {
	chain := deferredChain(state.Deferred[key])
	if len(chain) > 0 && sameDeferredOutcome(chain[len(chain)-1], observation) {
		chain[len(chain)-1] = observation
	} else {
		chain = append(chain, observation)
	}
	setDeferredChain(state, key, chain)
}

func saveState(path string, state State) error {
	if validateState(state) != nil {
		return errProductDeliveryState
	}
	encoded, err := json.Marshal(state)
	if err != nil || len(encoded) > MaxStateFileBytes {
		return errProductDeliveryState
	}
	directory := filepath.Dir(path)
	if err := os.MkdirAll(directory, 0700); err != nil {
		return errProductDeliveryState
	}
	if info, err := os.Lstat(directory); err != nil || !info.IsDir() {
		return errProductDeliveryState
	}
	temp, err := os.CreateTemp(directory, ".product-delivery-state-")
	if err != nil {
		return errProductDeliveryState
	}
	tempName := temp.Name()
	cleanup := func() {
		_ = temp.Close()
		_ = os.Remove(tempName)
	}
	if err := temp.Chmod(0600); err != nil {
		cleanup()
		return errProductDeliveryState
	}
	if _, err := temp.Write(encoded); err != nil {
		cleanup()
		return errProductDeliveryState
	}
	if err := temp.Sync(); err != nil {
		cleanup()
		return errProductDeliveryState
	}
	if err := temp.Close(); err != nil {
		_ = os.Remove(tempName)
		return errProductDeliveryState
	}
	if err := os.Rename(tempName, path); err != nil {
		_ = os.Remove(tempName)
		return errProductDeliveryState
	}
	return nil
}

func acquireStateLock(path string) (*stateLock, error) {
	lockPath := path + ".lock"
	if err := os.MkdirAll(filepath.Dir(lockPath), 0700); err != nil {
		return nil, errProductDeliveryState
	}
	file, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, errProductDeliveryState
	}
	if err := lockFileExclusive(file); err != nil {
		_ = file.Close()
		return nil, errProductDeliveryState
	}
	return &stateLock{release: func() {
		_ = unlockFile(file)
		_ = file.Close()
	}}, nil
}

func (lock *stateLock) Close() {
	if lock != nil && lock.release != nil {
		lock.release()
		lock.release = nil
	}
}

func utcNow(now time.Time) time.Time {
	if now.IsZero() {
		return time.Now().UTC()
	}
	return now.UTC()
}
