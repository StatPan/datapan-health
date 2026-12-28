package productdelivery

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"time"
)

var errEngineUnavailable = errors.New("product delivery engine unavailable")

// Engine performs one bounded product-delivery pass or a periodic sequence of
// passes. Passes serialize through the durable state lock and persist alert
// state atomically around handoff delivery.
type Engine struct {
	config    Config
	statePath string
	sender    HandoffSender
	now       func() time.Time
}

func NewEngine(config Config, statePath string, sender HandoffSender) (*Engine, error) {
	if strings.TrimSpace(statePath) == "" || sender == nil || config.SchemaVersion != ConfigSchemaVersion || config.IntervalMinutes < 1 || config.IntervalMinutes > 24*60 {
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
	return &Engine{
		config:    copyConfig,
		statePath: filepath.Clean(absoluteState),
		sender:    sender,
		now:       time.Now,
	}, nil
}

func (engine *Engine) Interval() time.Duration {
	return configInterval(engine.config)
}

func (engine *Engine) nowUTC() time.Time {
	if engine.now != nil {
		return engine.now().UTC()
	}
	return time.Now().UTC()
}

// RunOnce executes all three checks regardless of individual check failures.
func (engine *Engine) RunOnce(ctx context.Context, now time.Time) (Report, error) {
	if engine == nil || ctx == nil {
		return Report{}, errEngineUnavailable
	}
	now = utcNow(now)
	lock, err := acquireStateLock(engine.statePath)
	if err != nil {
		return Report{}, err
	}
	defer lock.Close()

	state, err := loadState(engine.statePath)
	if err != nil {
		return Report{}, err
	}

	results := []Result{
		CheckWeb(ctx, engine.config.Web, now),
		CheckCLI(ctx, engine.config.CLI, now),
		CheckRegistryACK(ctx, engine.config.RegistryACK, now),
	}
	report := Report{
		SchemaVersion: ReportSchemaVersion,
		ObservedAt:    now,
		Checks:        make([]ReportCheck, 0, len(results)),
		Handoff:       make([]HandoffEvent, 0),
	}
	if contextErr := ctx.Err(); contextErr != nil {
		for _, result := range results {
			report.Checks = append(report.Checks, passiveCheckReport(state, result))
		}
		return report, contextErr
	}
	var sendErrors []error
	for _, result := range results {
		checkReport, applyErr := engine.applyResult(ctx, &state, &report, result, now)
		report.Checks = append(report.Checks, checkReport)
		if applyErr != nil {
			sendErrors = append(sendErrors, applyErr)
		}
	}
	state.LastPassAt = now
	if saveErr := saveState(engine.statePath, state); saveErr != nil {
		sendErrors = append(sendErrors, saveErr)
	}
	return report, errors.Join(sendErrors...)
}

func (engine *Engine) applyResult(ctx context.Context, state *State, report *Report, result Result, now time.Time) (ReportCheck, error) {
	definition, ok := definitionForSource(result.Source)
	if !ok || result.Target != definition.target {
		return ReportCheck{}, errEngineUnavailable
	}
	key := alertKey(definition.source, definition.target)
	alert, open := state.Alerts[key]
	reportCheck := ReportCheck{
		Source: definition.source,
		Target: definition.target,
		State:  result.State,
		Reason: result.Reason,
	}
	var sendErr error

	switch {
	case result.State == StateOK && result.MatchConfirmed:
		if open {
			message := newHandoffMessage(definition.source, definition.target, LevelRESOLVED, resolvedDetail(definition.source), now)
			if err := engine.send(ctx, message); err != nil {
				appendHandoffEvent(report, HandoffEvent{Source: definition.source, Target: definition.target, Kind: EventSendFailed, Severity: LevelRESOLVED})
				sendErr = err
			} else {
				delete(state.Alerts, key)
				appendHandoffEvent(report, HandoffEvent{Source: definition.source, Target: definition.target, Kind: EventResolved, Severity: LevelRESOLVED})
			}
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
				message := newHandoffMessage(definition.source, definition.target, desiredSeverity, detail, now)
				if err := engine.send(ctx, message); err != nil {
					appendHandoffEvent(report, HandoffEvent{Source: definition.source, Target: definition.target, Kind: EventSendFailed, Severity: desiredSeverity})
					sendErr = err
				} else {
					alert.Severity = desiredSeverity
					alert.LastSentAt = now
					alert.LastReason = result.Reason
					state.Alerts[key] = alert
					appendHandoffEvent(report, HandoffEvent{Source: definition.source, Target: definition.target, Kind: EventEscalation, Severity: desiredSeverity})
				}
			case now.Sub(alert.LastSentAt) < DedupWindow:
				appendHandoffEvent(report, HandoffEvent{Source: definition.source, Target: definition.target, Kind: EventSuppressed, Severity: alert.Severity})
			default:
				message := newHandoffMessage(definition.source, definition.target, alert.Severity, detail, now)
				if err := engine.send(ctx, message); err != nil {
					appendHandoffEvent(report, HandoffEvent{Source: definition.source, Target: definition.target, Kind: EventSendFailed, Severity: alert.Severity})
					sendErr = err
				} else {
					alert.LastSentAt = now
					alert.LastReason = result.Reason
					state.Alerts[key] = alert
					appendHandoffEvent(report, HandoffEvent{Source: definition.source, Target: definition.target, Kind: EventReminder, Severity: alert.Severity})
				}
			}
		} else {
			message := newHandoffMessage(definition.source, definition.target, desiredSeverity, detail, now)
			if err := engine.send(ctx, message); err != nil {
				appendHandoffEvent(report, HandoffEvent{Source: definition.source, Target: definition.target, Kind: EventSendFailed, Severity: desiredSeverity})
				sendErr = err
			} else {
				state.Alerts[key] = AlertState{
					Source:     definition.source,
					Target:     definition.target,
					Severity:   desiredSeverity,
					OpenSince:  now,
					LastSentAt: now,
					LastReason: result.Reason,
				}
				appendHandoffEvent(report, HandoffEvent{Source: definition.source, Target: definition.target, Kind: EventAlert, Severity: desiredSeverity})
			}
		}
	default:
		return reportCheck, errEngineUnavailable
	}
	if finalAlert, stillOpen := state.Alerts[key]; stillOpen {
		reportCheck.AlertOpen = true
		reportCheck.AlertSeverity = finalAlert.Severity
	} else {
		reportCheck.AlertOpen = false
	}
	return reportCheck, sendErr
}

func passiveCheckReport(state State, result Result) ReportCheck {
	reportCheck := ReportCheck{
		Source: result.Source,
		Target: result.Target,
		State:  result.State,
		Reason: result.Reason,
	}
	if alert, open := state.Alerts[alertKey(result.Source, result.Target)]; open {
		reportCheck.AlertOpen = true
		reportCheck.AlertSeverity = alert.Severity
	}
	return reportCheck
}

func (engine *Engine) send(ctx context.Context, message HandoffMessage) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return engine.sender.Send(ctx, message)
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

// RunPeriodic runs one immediate pass, then one pass per interval until the
// context is cancelled. A failed pass does not stop later periodic passes.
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
