package productdelivery

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"time"
)

var (
	errEngineUnavailable = errors.New("product delivery engine unavailable")
)

const defaultPollInterval = time.Minute

// Engine performs one bounded product-delivery pass or a periodic sequence of
// passes. Passes serialize through the durable state lock and persist schedule,
// alert, and pending-delivery state atomically around handoff delivery.
type Engine struct {
	config     Config
	statePath  string
	statusPath string
	sender     HandoffSender
	now        func() time.Time
}

func NewEngine(config Config, statePath, statusPath string, sender HandoffSender) (*Engine, error) {
	if strings.TrimSpace(statePath) == "" || strings.TrimSpace(statusPath) == "" || sender == nil || config.SchemaVersion != ConfigSchemaVersion {
		return nil, errEngineUnavailable
	}
	copyConfig := config
	if err := validateConfig(&copyConfig); err != nil || !filepath.IsAbs(copyConfig.CLI.BinaryPath) || (copyConfig.Handoff.Mode == HandoffModeFile && !filepath.IsAbs(copyConfig.Handoff.OutboxPath)) {
		return nil, errEngineUnavailable
	}
	absoluteState, err := filepath.Abs(statePath)
	if err != nil {
		return nil, errEngineUnavailable
	}
	absoluteStatus, err := filepath.Abs(statusPath)
	if err != nil {
		return nil, errEngineUnavailable
	}
	if filepath.Clean(absoluteState) == filepath.Clean(absoluteStatus) {
		return nil, errEngineUnavailable
	}
	return &Engine{
		config:     copyConfig,
		statePath:  filepath.Clean(absoluteState),
		statusPath: filepath.Clean(absoluteStatus),
		sender:     sender,
		now:        time.Now,
	}, nil
}

func (engine *Engine) Interval() time.Duration {
	return defaultPollInterval
}

func (engine *Engine) nowUTC() time.Time {
	if engine.now != nil {
		return engine.now().UTC()
	}
	return time.Now().UTC()
}

// RunOnce executes the checks whose next_run_at is due (all checks on a fresh
// state), retries pending handoffs, and updates durable state and the separate
// liveness/freshness status file.
func (engine *Engine) RunOnce(ctx context.Context, now time.Time) (Report, error) {
	return engine.runScheduled(ctx, now, false)
}

// RunForced executes all checks immediately regardless of next_run_at. It is
// intended for controlled one-shot operation and validation.
func (engine *Engine) RunForced(ctx context.Context, now time.Time) (Report, error) {
	return engine.runScheduled(ctx, now, true)
}

func (engine *Engine) runScheduled(ctx context.Context, now time.Time, force bool) (Report, error) {
	if engine == nil || ctx == nil {
		return Report{}, errEngineUnavailable
	}
	now = utcNow(now)
	status, err := loadStatus(engine.statusPath, engine.config)
	if err != nil {
		return Report{}, err
	}
	status.refreshIntervals(engine.config)
	status.LastPassAt = now
	status.ProcessHeartbeatAt = now
	report := Report{
		SchemaVersion: ReportSchemaVersion,
		ObservedAt:    now,
		Checks:        make([]ReportCheck, 0, len(checkDefinitions)),
		Handoff:       make([]HandoffEvent, 0),
	}

	lock, err := acquireStateLock(engine.statePath)
	if err != nil {
		status.recordPassOutcome(now, []string{"state_unavailable"}, false)
		_ = saveStatus(engine.statusPath, status)
		return report, err
	}
	defer lock.Close()

	state, err := loadState(engine.statePath)
	if err != nil {
		status.recordPassOutcome(now, []string{"state_unavailable"}, false)
		_ = saveStatus(engine.statusPath, status)
		return report, err
	}
	if contextErr := ctx.Err(); contextErr != nil {
		for _, definition := range checkDefinitions {
			report.Checks = append(report.Checks, passiveCheckReport(state, Result{
				Source: definition.source,
				Target: definition.target,
				State:  StateObservationFailed,
				Reason: "context_canceled",
			}))
		}
		status.recordPassOutcome(now, []string{"context_canceled"}, false)
		_ = saveStatus(engine.statusPath, status)
		return report, contextErr
	}

	var passErrors []error
	var errorClasses []string
	acted := false
	failedThisPass := make(map[string]bool)

	// Observe due checks before retrying pending deliveries. A confirmed match
	// cancels an unsent alert instead of delivering a warning and recovery for
	// an incident that is already resolved.
	for _, definition := range checkDefinitions {
		name := checkDocumentName(definition.source)
		key := alertKey(definition.source, definition.target)
		if !force && !checkDue(state, name, now) {
			report.Checks = append(report.Checks, skippedCheckReport(state, definition))
			continue
		}
		acted = true
		result := engine.runCheck(ctx, definition.source, now)
		checkReport, applyErr := engine.applyResult(ctx, &state, &report, result, now)
		report.Checks = append(report.Checks, checkReport)
		if applyErr != nil {
			failedThisPass[key] = true
			passErrors = append(passErrors, applyErr)
			errorClasses = append(errorClasses, classifySendError(applyErr, ctx))
		}
		state.Checks[name] = CheckScheduleState{NextRunAt: now.Add(engine.config.intervalForSource(definition.source))}
		status.recordCheck(name, result, now, engine.config)
		if result.State == StateObservationFailed {
			errorClasses = append(errorClasses, "check_observation_failed")
		}
	}

	for _, definition := range checkDefinitions {
		key := alertKey(definition.source, definition.target)
		if failedThisPass[key] {
			continue
		}
		pending, exists := state.Pending[key]
		if !exists {
			continue
		}
		acted = true
		if sendErr := engine.deliverPending(ctx, &state, &report, pending, now); sendErr != nil {
			passErrors = append(passErrors, sendErr)
			errorClasses = append(errorClasses, classifySendError(sendErr, ctx))
			continue
		}
		refreshReportCheck(&report, &state, definition)
	}

	state.LastPassAt = now
	if saveErr := saveState(engine.statePath, state); saveErr != nil {
		passErrors = append(passErrors, saveErr)
		errorClasses = append(errorClasses, "state_unavailable")
	}
	errorClasses = uniqueStrings(errorClasses)
	status.recordPassOutcome(now, errorClasses, acted)
	if statusErr := saveStatus(engine.statusPath, status); statusErr != nil {
		passErrors = append(passErrors, statusErr)
	}
	return report, errors.Join(passErrors...)
}

func (engine *Engine) runCheck(ctx context.Context, source string, now time.Time) Result {
	switch source {
	case SourceWeb:
		return CheckWeb(ctx, engine.config.Web, now)
	case SourceCLI:
		return CheckCLI(ctx, engine.config.CLI, now)
	case SourceRegistry:
		return CheckRegistryACK(ctx, engine.config.RegistryACK, now)
	default:
		return observationFailure(checkDefinition{source: source, target: ""}, "check_unavailable")
	}
}

func checkDue(state State, name string, now time.Time) bool {
	check, ok := state.Checks[name]
	if !ok || check.NextRunAt.IsZero() {
		return true
	}
	return !now.Before(check.NextRunAt)
}

func (engine *Engine) deliverPending(ctx context.Context, state *State, report *Report, pending PendingDelivery, now time.Time) error {
	message := HandoffMessage{
		Source:         pending.Source,
		Target:         pending.Target,
		Level:          pending.Level,
		Detail:         pending.Detail,
		ObservedAt:     pending.ObservedAt,
		DeliveryID:     pending.DeliveryID,
		RecoveryMarker: engine.config.Handoff.RecoveryMarker,
	}
	if !message.valid() {
		return errHandoffUnavailable
	}
	if err := engine.send(ctx, message); err != nil {
		appendHandoffEvent(report, HandoffEvent{
			Source:   pending.Source,
			Target:   pending.Target,
			Kind:     EventSendFailed,
			Severity: pending.Level,
		})
		return err
	}
	applyPendingSuccess(state, report, pending, now)
	return nil
}

func (engine *Engine) sendTransition(ctx context.Context, state *State, report *Report, kind, source, target, level, detail, reason string, now time.Time) error {
	key := alertKey(source, target)
	if _, exists := state.Pending[key]; exists {
		return errHandoffUnavailable
	}
	state.TransitionSequence++
	message := newHandoffMessageForTransition(source, target, level, detail, now, engine.config.Handoff.RecoveryMarker, state.TransitionSequence)
	if !message.valid() {
		return errHandoffUnavailable
	}
	pending := PendingDelivery{
		DeliveryID: message.DeliveryID,
		Kind:       kind,
		Source:     source,
		Target:     target,
		Level:      level,
		Detail:     message.Detail,
		Reason:     reason,
		ObservedAt: now.UTC(),
	}
	state.Pending[key] = pending
	if err := saveState(engine.statePath, *state); err != nil {
		delete(state.Pending, key)
		return err
	}
	if err := engine.send(ctx, message); err != nil {
		appendHandoffEvent(report, HandoffEvent{
			Source:   source,
			Target:   target,
			Kind:     EventSendFailed,
			Severity: level,
		})
		return err
	}
	applyPendingSuccess(state, report, pending, now)
	return nil
}

func applyPendingSuccess(state *State, report *Report, pending PendingDelivery, now time.Time) {
	key := alertKey(pending.Source, pending.Target)
	delete(state.Pending, key)
	switch pending.Kind {
	case EventAlert:
		state.Alerts[key] = AlertState{
			Source:      pending.Source,
			Target:      pending.Target,
			Severity:    pending.Level,
			OpenSince:   pending.ObservedAt,
			LastSentAt:  now,
			AlertSentAt: now,
			LastReason:  pending.Reason,
		}
		appendHandoffEvent(report, HandoffEvent{Source: pending.Source, Target: pending.Target, Kind: EventAlert, Severity: pending.Level})
	case EventEscalation:
		alert, open := state.Alerts[key]
		if !open {
			alert = AlertState{Source: pending.Source, Target: pending.Target, OpenSince: pending.ObservedAt}
		}
		alert.Severity = pending.Level
		alert.LastSentAt = now
		alert.AlertSentAt = now
		alert.LastReason = pending.Reason
		state.Alerts[key] = alert
		appendHandoffEvent(report, HandoffEvent{Source: pending.Source, Target: pending.Target, Kind: EventEscalation, Severity: pending.Level})
	case EventReminder:
		alert, open := state.Alerts[key]
		if !open {
			alert = AlertState{Source: pending.Source, Target: pending.Target, Severity: pending.Level, OpenSince: pending.ObservedAt, AlertSentAt: now}
		}
		alert.LastSentAt = now
		alert.LastReason = pending.Reason
		state.Alerts[key] = alert
		appendHandoffEvent(report, HandoffEvent{Source: pending.Source, Target: pending.Target, Kind: EventReminder, Severity: alert.Severity})
	case EventResolved:
		delete(state.Alerts, key)
		appendHandoffEvent(report, HandoffEvent{Source: pending.Source, Target: pending.Target, Kind: EventResolved, Severity: LevelRESOLVED})
	}
}

func (engine *Engine) applyResult(ctx context.Context, state *State, report *Report, result Result, now time.Time) (ReportCheck, error) {
	definition, ok := definitionForSource(result.Source)
	if !ok || result.Target != definition.target {
		return ReportCheck{}, errEngineUnavailable
	}
	key := alertKey(definition.source, definition.target)
	alert, open := state.Alerts[key]
	reportCheck := checkReportFromResult(*state, definition, result)

	if pending, exists := state.Pending[key]; exists {
		if pending.Kind == EventAlert && result.State == StateOK && result.MatchConfirmed {
			delete(state.Pending, key)
			return checkReportFromResult(*state, definition, result), nil
		}
		return reportCheck, nil
	}

	var sendErr error
	switch {
	case result.State == StateOK && result.MatchConfirmed:
		if open && !alert.AlertSentAt.IsZero() {
			sendErr = engine.sendTransition(ctx, state, report, EventResolved, definition.source, definition.target, LevelRESOLVED, resolvedDetail(definition.source), result.Reason, now)
		}
	case result.State == StateOK:
		// Within-window non-match (for example a new Registry publication whose
		// ACK is not yet due). Never opens a new alert and never resolves an
		// existing alert until a confirmed match is actually observed.
	case result.State == StateMismatch || result.State == StateObservationFailed:
		desiredSeverity := result.Severity
		if !validSeverity(desiredSeverity) {
			desiredSeverity = SeverityWARN
		}
		detail := result.Detail
		if strings.TrimSpace(detail) == "" {
			detail = result.Reason
		}
		if open {
			switch {
			case severityRank(desiredSeverity) > severityRank(alert.Severity):
				sendErr = engine.sendTransition(ctx, state, report, EventEscalation, definition.source, definition.target, desiredSeverity, detail, result.Reason, now)
			case now.Sub(alert.LastSentAt) < DedupWindow:
				if !reportHasTransition(report, definition.source, definition.target) {
					appendHandoffEvent(report, HandoffEvent{Source: definition.source, Target: definition.target, Kind: EventSuppressed, Severity: alert.Severity})
				}
			default:
				sendErr = engine.sendTransition(ctx, state, report, EventReminder, definition.source, definition.target, alert.Severity, detail, result.Reason, now)
			}
		} else {
			sendErr = engine.sendTransition(ctx, state, report, EventAlert, definition.source, definition.target, desiredSeverity, detail, result.Reason, now)
		}
	default:
		return reportCheck, errEngineUnavailable
	}
	return checkReportFromResult(*state, definition, result), sendErr
}

func checkReportFromResult(state State, definition checkDefinition, result Result) ReportCheck {
	reportCheck := ReportCheck{
		Source: definition.source,
		Target: definition.target,
		State:  result.State,
		Reason: result.Reason,
	}
	if alert, open := state.Alerts[alertKey(definition.source, definition.target)]; open {
		reportCheck.AlertOpen = true
		reportCheck.AlertSeverity = alert.Severity
	}
	return reportCheck
}

func skippedCheckReport(state State, definition checkDefinition) ReportCheck {
	reportCheck := ReportCheck{
		Source: definition.source,
		Target: definition.target,
		State:  StateNotDue,
		Reason: "check_not_due",
	}
	if alert, open := state.Alerts[alertKey(definition.source, definition.target)]; open {
		reportCheck.AlertOpen = true
		reportCheck.AlertSeverity = alert.Severity
	}
	return reportCheck
}

func passiveCheckReport(state State, result Result) ReportCheck {
	return checkReportFromResult(state, checkDefinition{source: result.Source, target: result.Target}, result)
}

func (engine *Engine) send(ctx context.Context, message HandoffMessage) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return engine.sender.Send(ctx, message)
}

func classifySendError(err error, ctx context.Context) string {
	if err == nil {
		return ""
	}
	if ctx != nil && ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return "context_canceled"
	}
	if errors.Is(err, errProductDeliveryState) {
		return "state_unavailable"
	}
	if errors.Is(err, errProductDeliveryStatus) {
		return "status_unavailable"
	}
	return "handoff_send_failed"
}

func refreshReportCheck(report *Report, state *State, definition checkDefinition) {
	alert, open := state.Alerts[alertKey(definition.source, definition.target)]
	for index := range report.Checks {
		if report.Checks[index].Source != definition.source || report.Checks[index].Target != definition.target {
			continue
		}
		report.Checks[index].AlertOpen = open
		if open {
			report.Checks[index].AlertSeverity = alert.Severity
		} else {
			report.Checks[index].AlertSeverity = ""
		}
	}
}

func reportHasTransition(report *Report, source, target string) bool {
	for _, event := range report.Handoff {
		if event.Source == source && event.Target == target && event.Kind != EventSuppressed && event.Kind != EventSendFailed {
			return true
		}
	}
	return false
}

func appendHandoffEvent(report *Report, event HandoffEvent) {
	if len(report.Handoff) < MaxReportEvents {
		report.Handoff = append(report.Handoff, event)
	}
}

func resolvedDetail(source string) string {
	switch source {
	case SourceWeb:
		return "provided public catalog readback matched approved canonical"
	case SourceCLI:
		return "isolated CLI execution matched approved release"
	case SourceRegistry:
		return "publication ACK read-back confirmed for approved publication"
	default:
		return "provided copy matched approved canonical"
	}
}

// RunPeriodic runs one immediate scheduled pass, then one poll/heartbeat pass
// per interval until the context is cancelled. A failed pass does not stop
// later periodic passes.
func (engine *Engine) RunPeriodic(ctx context.Context, interval time.Duration, onReport func(Report, error)) error {
	if engine == nil || ctx == nil || interval <= 0 {
		return errEngineUnavailable
	}
	pass := func() {
		if ctx.Err() != nil {
			return
		}
		report, err := engine.RunOnce(ctx, engine.nowUTC())
		if onReport != nil {
			onReport(report, err)
		}
	}
	pass()
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			pass()
		}
	}
}
