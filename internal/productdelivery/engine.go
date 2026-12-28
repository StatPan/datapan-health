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
	passStart := time.Now()
	const heartbeatRefreshInterval = 250 * time.Millisecond
	var lastHeartbeatRefresh time.Time
	writeHeartbeat := func(at time.Time) {
		_ = updateStatus(engine.statusPath, engine.config, func(status *Status) {
			if status.LastPassAt.IsZero() {
				status.LastPassAt = now
			}
			status.ProcessHeartbeatAt = laterUTC(status.ProcessHeartbeatAt, at)
		})
	}
	touchHeartbeat := func() {
		realNow := time.Now()
		if !lastHeartbeatRefresh.IsZero() && realNow.Sub(lastHeartbeatRefresh) < heartbeatRefreshInterval {
			return
		}
		writeHeartbeat(now.Add(realNow.Sub(passStart)))
		lastHeartbeatRefresh = realNow
	}
	initialStatus, err := loadStatus(engine.statusPath, engine.config)
	if err != nil {
		return Report{}, err
	}
	report := Report{
		SchemaVersion: ReportSchemaVersion,
		ObservedAt:    now,
		Checks:        make([]ReportCheck, 0, len(checkDefinitions)),
		Handoff:       make([]HandoffEvent, 0),
	}

	lock, err := acquireStateLock(engine.statePath)
	if err != nil {
		statusErr := updateStatus(engine.statusPath, engine.config, func(status *Status) {
			if errors.Is(err, errStateLockContention) {
				status.recordLockContention(now)
				return
			}
			status.recordPassOutcome(now, []string{"state_unavailable"}, false)
		})
		return report, errors.Join(err, statusErr)
	}
	defer lock.Close()

	state, err := loadState(engine.statePath)
	if err != nil {
		statusErr := updateStatus(engine.statusPath, engine.config, func(status *Status) {
			status.recordPassOutcome(now, []string{"state_unavailable"}, false)
		})
		return report, errors.Join(err, statusErr)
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
		statusErr := updateStatus(engine.statusPath, engine.config, func(status *Status) {
			status.recordPassOutcome(now, []string{"context_canceled"}, false)
		})
		return report, errors.Join(contextErr, statusErr)
	}

	type checkRecord struct {
		name   string
		result Result
	}
	type scheduledOutcome struct {
		definition checkDefinition
		name       string
		result     Result
		ran        bool
		skipped    bool
		canceled   bool
	}

	var passErrors []error
	var errorClasses []string
	var checkRecords []checkRecord
	var outcomes []scheduledOutcome
	acted := false
	var contextErr error
	publishedChecks := make(map[string]bool)
	publishedErrorSignature := ""
	progressErrorCounted := false
	publishProgressErrors := func() {
		if len(errorClasses) == 0 {
			return
		}
		classes := uniqueStrings(errorClasses)
		signature := strings.Join(classes, ",")
		if signature == publishedErrorSignature {
			return
		}
		counted := false
		statusErr := updateStatus(engine.statusPath, engine.config, func(status *Status) {
			counted = status.recordProgressErrors(now, classes, statusContentionChangedSince(initialStatus, *status))
		})
		if statusErr == nil {
			publishedErrorSignature = signature
			if counted {
				progressErrorCounted = true
			}
		}
	}

	previousObserved := make(map[string]*CheckObservedState, len(checkDefinitions))
	for _, definition := range checkDefinitions {
		name := checkDocumentName(definition.source)
		if observed := state.Checks[name].LastObserved; observed != nil {
			copy := *observed
			previousObserved[name] = &copy
		}
	}
	// Record previously persisted observations in the status file before any
	// new due result can overwrite the durable last-observed slot. Without this
	// ordering, a second interruption during handoff would lose history from an
	// earlier interrupted pass because the previous value existed only in
	// memory until the end-of-pass status update.
	if err := engine.reconcilePreviousObservedStatus(initialStatus, previousObserved); err != nil {
		return report, err
	}
	writeHeartbeat(now)
	heartbeatStop := make(chan struct{})
	heartbeatStopped := make(chan struct{})
	heartbeatClosed := false
	stopHeartbeat := func() {
		if heartbeatClosed {
			return
		}
		close(heartbeatStop)
		<-heartbeatStopped
		heartbeatClosed = true
	}
	go func() {
		defer close(heartbeatStopped)
		ticker := time.NewTicker(heartbeatRefreshInterval)
		defer ticker.Stop()
		for {
			select {
			case <-heartbeatStop:
				return
			case <-ticker.C:
				writeHeartbeat(now.Add(time.Since(passStart)))
			}
		}
	}()
	defer stopHeartbeat()

	// Persist each completed due observation with its schedule, last observed
	// outcome, and queued transition work before checking the next due source or
	// starting a potentially interruptible handoff. An interruption or later
	// cancellation must not lose a completed observation or strand it without a
	// durable schedule while an incomplete check remains due.
	type stagedSnapshot struct {
		checkName   string
		key         string
		check       CheckScheduleState
		deferred    DeferredObservation
		hadDeferred bool
	}
	stagedSnapshots := make(map[string]stagedSnapshot)
	stageFailedOutcomes := make(map[string]bool)
	restoreStaged := func(name string) {
		snapshot, ok := stagedSnapshots[name]
		if !ok {
			return
		}
		state.Checks[snapshot.checkName] = snapshot.check
		if snapshot.hadDeferred {
			state.Deferred[snapshot.key] = snapshot.deferred
		} else {
			delete(state.Deferred, snapshot.key)
		}
		delete(stagedSnapshots, name)
	}
	stageOutcome := func(outcome scheduledOutcome) {
		key := alertKey(outcome.definition.source, outcome.definition.target)
		deferred, hadDeferred := state.Deferred[key]
		stagedSnapshots[outcome.name] = stagedSnapshot{
			checkName:   outcome.name,
			key:         key,
			check:       state.Checks[outcome.name],
			deferred:    deferred,
			hadDeferred: hadDeferred,
		}
		appendDeferredObservation(&state, key, deferredObservationFromResult(outcome.result, now))
		state.Checks[outcome.name] = checkScheduleAfterObservation(outcome.result, now.Add(engine.config.intervalForSource(outcome.definition.source)), now)
		if stageErr := saveState(engine.statePath, state); stageErr != nil {
			restoreStaged(outcome.name)
			stageFailedOutcomes[outcome.name] = true
			passErrors = append(passErrors, stageErr)
			errorClasses = append(errorClasses, "state_unavailable")
			return
		}
		if statusErr := updateStatus(engine.statusPath, engine.config, func(status *Status) {
			status.recordCheck(outcome.name, outcome.result, now, engine.config)
		}); statusErr == nil {
			publishedChecks[outcome.name] = true
		}
	}

	// Collect due observations. A check that does not complete remains due in
	// durable state so a restarted pass cannot postpone it for a full interval.
	for _, definition := range checkDefinitions {
		name := checkDocumentName(definition.source)
		outcome := scheduledOutcome{definition: definition, name: name}
		if !force && !checkDue(state, name, now) {
			outcome.skipped = true
			outcomes = append(outcomes, outcome)
			continue
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			outcome.canceled = true
			if contextErr == nil {
				contextErr = ctxErr
			}
			outcomes = append(outcomes, outcome)
			continue
		}
		acted = true
		result := engine.runCheck(ctx, definition.source, now)
		if ctxErr := ctx.Err(); ctxErr != nil {
			outcome.canceled = true
			if contextErr == nil {
				contextErr = ctxErr
			}
			outcomes = append(outcomes, outcome)
			continue
		}
		outcome.ran = true
		outcome.result = result
		checkRecords = append(checkRecords, checkRecord{name: name, result: result})
		if result.State == StateObservationFailed {
			errorClasses = append(errorClasses, "check_observation_failed")
		}
		stageOutcome(outcome)
		publishProgressErrors()
		outcomes = append(outcomes, outcome)
	}
	if contextErr != nil {
		passErrors = append(passErrors, contextErr)
		errorClasses = append(errorClasses, "context_canceled")
		publishProgressErrors()
	}

	// Reconcile any pending delivery before replaying a deferred or current
	// observation. Retries use the persisted transition identity and body; a
	// completed observation is retained and its schedule is advanced even while
	// its transition remains blocked, so a send outage cannot increase check
	// cadence or discard observed state.
	cancelledThisPass := make(map[string]bool)
	for _, outcome := range outcomes {
		if outcome.ran && ctx.Err() != nil {
			if _, staged := stagedSnapshots[outcome.name]; !staged {
				outcome.ran = false
				outcome.result = Result{}
				outcome.canceled = true
				cancelledThisPass[outcome.name] = true
			}
			if contextErr == nil {
				contextErr = ctx.Err()
				passErrors = append(passErrors, contextErr)
				errorClasses = append(errorClasses, "context_canceled")
			}
		}
		key := alertKey(outcome.definition.source, outcome.definition.target)
		pendingBlocked := false
		if pending, exists := state.Pending[key]; exists {
			acted = true
			if ctxErr := ctx.Err(); ctxErr != nil {
				pendingBlocked = true
				if contextErr == nil {
					contextErr = ctxErr
					passErrors = append(passErrors, ctxErr)
					errorClasses = append(errorClasses, "context_canceled")
				}
			} else {
				touchHeartbeat()
				if sendErr := engine.deliverPending(ctx, &state, &report, pending, now); sendErr != nil {
					pendingBlocked = true
					passErrors = append(passErrors, sendErr)
					errorClasses = append(errorClasses, classifySendError(sendErr, ctx))
					publishProgressErrors()
				}
			}
		}
		if !pendingBlocked && ctx.Err() == nil {
			replayed := 0
			for replayed < MaxDeferredReplayPerPass {
				latest, exists := state.Deferred[key]
				if !exists {
					break
				}
				chain := deferredChain(latest)
				if len(chain) == 0 {
					delete(state.Deferred, key)
					break
				}
				acted = true
				deferred := chain[0]
				setDeferredChain(&state, key, chain[1:])
				_, applyErr := engine.applyResult(ctx, &state, &report, deferred.result(), now, touchHeartbeat)
				_, stillPending := state.Pending[key]
				if applyErr != nil {
					passErrors = append(passErrors, applyErr)
					errorClasses = append(errorClasses, classifySendError(applyErr, ctx))
					publishProgressErrors()
					if !stillPending {
						restore := append([]DeferredObservation{deferred}, chain[1:]...)
						setDeferredChain(&state, key, restore)
						break
					}
				}
				replayed++
				if stillPending {
					break
				}
			}
		}
		switch {
		case outcome.ran:
			report.Checks = append(report.Checks, checkReportFromResult(state, outcome.definition, outcome.result))
		case outcome.skipped:
			report.Checks = append(report.Checks, skippedCheckReport(state, outcome.definition))
		default:
			report.Checks = append(report.Checks, passiveCheckReport(state, Result{
				Source: outcome.definition.source,
				Target: outcome.definition.target,
				State:  StateObservationFailed,
				Reason: "context_canceled",
			}))
		}
	}

	state.LastPassAt = now
	if saveErr := saveState(engine.statePath, state); saveErr != nil {
		passErrors = append(passErrors, saveErr)
		errorClasses = append(errorClasses, "state_unavailable")
	}
	errorClasses = uniqueStrings(errorClasses)
	stopHeartbeat()
	statusErr := updateStatus(engine.statusPath, engine.config, func(status *Status) {
		for _, name := range []string{"web", "cli", "registry_ack"} {
			observed := previousObserved[name]
			if observed == nil {
				continue
			}
			if current := status.Checks[name].LastPassAt; current != nil && !observed.ObservedAt.After(*current) {
				continue
			}
			status.recordCheck(name, Result{State: observed.State, Reason: observed.Reason}, observed.ObservedAt, engine.config)
		}
		reconcileObservedGlobalError(status, previousObserved)
		for _, record := range checkRecords {
			if cancelledThisPass[record.name] || stageFailedOutcomes[record.name] || publishedChecks[record.name] {
				continue
			}
			status.recordCheck(record.name, record.result, now, engine.config)
		}
		status.recordPassOutcomeWithProgress(now, errorClasses, acted, progressErrorCounted)
	})
	if statusErr != nil {
		passErrors = append(passErrors, statusErr)
	}
	return report, errors.Join(passErrors...)
}

func (engine *Engine) reconcilePreviousObservedStatus(initialStatus Status, previousObserved map[string]*CheckObservedState) error {
	needsWrite := observedGlobalErrorPending(initialStatus, previousObserved)
	var latest time.Time
	for name, observed := range previousObserved {
		if observed == nil {
			continue
		}
		if observed.ObservedAt.After(latest) {
			latest = observed.ObservedAt.UTC()
		}
		current := initialStatus.Checks[name].LastPassAt
		if current == nil || observed.ObservedAt.After(*current) {
			needsWrite = true
		}
	}
	if !needsWrite {
		return nil
	}
	return updateStatus(engine.statusPath, engine.config, func(status *Status) {
		if status.LastPassAt.IsZero() {
			status.LastPassAt = latest
			status.ProcessHeartbeatAt = latest
		}
		for _, name := range []string{"web", "cli", "registry_ack"} {
			observed := previousObserved[name]
			if observed == nil {
				continue
			}
			if current := status.Checks[name].LastPassAt; current != nil && !observed.ObservedAt.After(*current) {
				continue
			}
			status.recordCheck(name, Result{State: observed.State, Reason: observed.Reason}, observed.ObservedAt, engine.config)
		}
		reconcileObservedGlobalError(status, previousObserved)
	})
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
	recoveryMarker := pending.RecoveryMarker
	if strings.TrimSpace(recoveryMarker) == "" {
		recoveryMarker = DefaultRecoveryMarker
	}
	message := HandoffMessage{
		Source:         pending.Source,
		Target:         pending.Target,
		Level:          pending.Level,
		Detail:         pending.Detail,
		ObservedAt:     pending.ObservedAt,
		DeliveryID:     pending.DeliveryID,
		RecoveryMarker: recoveryMarker,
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
		DeliveryID:     message.DeliveryID,
		Kind:           kind,
		Source:         source,
		Target:         target,
		Level:          level,
		Detail:         message.Detail,
		Reason:         reason,
		ObservedAt:     now.UTC(),
		RecoveryMarker: message.RecoveryMarker,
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

func (engine *Engine) applyResult(ctx context.Context, state *State, report *Report, result Result, now time.Time, beforeSend func()) (ReportCheck, error) {
	definition, ok := definitionForSource(result.Source)
	if !ok || result.Target != definition.target {
		return ReportCheck{}, errEngineUnavailable
	}
	key := alertKey(definition.source, definition.target)
	alert, open := state.Alerts[key]
	reportCheck := checkReportFromResult(*state, definition, result)

	if _, exists := state.Pending[key]; exists {
		return reportCheck, nil
	}

	sendTransition := func(kind, level, detail, reason string) error {
		if beforeSend != nil {
			beforeSend()
		}
		return engine.sendTransition(ctx, state, report, kind, definition.source, definition.target, level, detail, reason, now)
	}
	var sendErr error
	switch {
	case result.State == StateOK && result.MatchConfirmed:
		if open && !alert.AlertSentAt.IsZero() {
			sendErr = sendTransition(EventResolved, LevelRESOLVED, resolvedDetail(definition.source), result.Reason)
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
				sendErr = sendTransition(EventEscalation, desiredSeverity, detail, result.Reason)
			case now.Sub(alert.LastSentAt) < DedupWindow:
				if !reportHasTransition(report, definition.source, definition.target) {
					appendHandoffEvent(report, HandoffEvent{Source: definition.source, Target: definition.target, Kind: EventSuppressed, Severity: alert.Severity})
				}
			default:
				sendErr = sendTransition(EventReminder, alert.Severity, detail, result.Reason)
			}
		} else {
			sendErr = sendTransition(EventAlert, desiredSeverity, detail, result.Reason)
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
