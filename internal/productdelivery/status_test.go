package productdelivery

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/StatPan/datapan-health/schemas"
)

func readStatusFile(t *testing.T, path string) (Status, map[string]any, []byte) {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var status Status
	if err := json.Unmarshal(raw, &status); err != nil {
		t.Fatal(err)
	}
	var document map[string]any
	if err := json.Unmarshal(raw, &document); err != nil {
		t.Fatal(err)
	}
	return status, document, raw
}

func TestStatusFileContractAndFreshnessTransitions(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setAllMatch()
	fixture.config.Web.IntervalMinutes = 1440
	fixture.config.CLI.IntervalMinutes = 10080
	fixture.config.RegistryACK.IntervalMinutes = 360
	now := fixtureBaseTime()
	engine := fixture.engine()
	if _, err := engine.RunOnce(context.Background(), now); err != nil {
		t.Fatal(err)
	}

	info, err := os.Lstat(fixture.statusPath)
	if err != nil {
		t.Fatal(err)
	}
	if !info.Mode().IsRegular() || info.Mode()&os.ModeSymlink != 0 || info.Mode().Perm() != 0600 {
		t.Fatalf("status file must be a regular 0600 non-symlink: mode=%v", info.Mode())
	}
	if info.Size() <= 0 || info.Size() > MaxStatusFileBytes {
		t.Fatalf("status file size out of contract: %d", info.Size())
	}
	status, document, raw := readStatusFile(t, fixture.statusPath)
	if err := schemas.ValidateProductDeliveryStatusV1(raw); err != nil {
		t.Fatalf("status failed schema validation: %v", err)
	}
	if status.SchemaVersion != StatusSchemaVersion {
		t.Fatalf("unexpected status schema version: %q", status.SchemaVersion)
	}
	for _, required := range []string{"schema_version", "last_pass_at", "last_success_at", "last_error_at", "last_error", "consecutive_errors", "process_heartbeat_at", "checks"} {
		if _, ok := document[required]; !ok {
			t.Fatalf("required status field %q missing from %s", required, raw)
		}
	}
	if document["last_success_at"] == nil || document["last_error_at"] != nil {
		t.Fatalf("fresh successful status null contract mismatch: %s", raw)
	}
	if !status.LastPassAt.Equal(now) || !status.ProcessHeartbeatAt.Equal(now) || status.LastSuccessAt == nil || !status.LastSuccessAt.Equal(now) {
		t.Fatalf("unexpected initial timestamps: %+v", status)
	}
	if status.LastErrorAt != nil || status.LastError != "" || status.ConsecutiveErrors != 0 {
		t.Fatalf("fresh successful status must have no error: %+v", status)
	}
	if strings.Contains(string(raw), "http://") || strings.Contains(string(raw), "127.0.0.1") || strings.Contains(string(raw), fixture.config.Web.PublicCatalogURL) {
		t.Fatalf("status leaked URL or secret material: %s", raw)
	}
	for _, want := range []string{
		`"last_pass_at":"2026-12-28T08:00:00Z"`,
		`"last_success_at":"2026-12-28T08:00:00Z"`,
		`"last_error_at":null`,
		`"process_heartbeat_at":"2026-12-28T08:00:00Z"`,
	} {
		if !strings.Contains(string(raw), want) {
			t.Fatalf("status must encode UTC RFC3339 timestamps (%s): %s", want, raw)
		}
	}
	for name, wantInterval := range map[string]int{"web": 1440, "cli": 10080, "registry_ack": 360} {
		check, ok := status.Checks[name]
		if !ok || check.IntervalMinutes != wantInterval || check.LastPassAt == nil || !check.LastPassAt.Equal(now) || check.LastSuccessAt == nil || !check.LastSuccessAt.Equal(now) {
			t.Fatalf("check %s status mismatch: %+v", name, check)
		}
		if check.LastErrorAt != nil || check.LastError != "" || check.ConsecutiveErrors != 0 {
			t.Fatalf("fresh check %s must have no error: %+v", name, check)
		}
	}
	// A not-due tick updates process heartbeat and pass time but preserves the
	// last actual check execution/success times.
	idleAt := now.Add(time.Hour)
	report, err := fixture.engine().RunOnce(context.Background(), idleAt)
	if err != nil {
		t.Fatal(err)
	}
	for _, check := range report.Checks {
		if check.State != StateNotDue {
			t.Fatalf("expected all checks not_due at +1h: %+v", report.Checks)
		}
	}
	status, _, _ = readStatusFile(t, fixture.statusPath)
	if !status.LastPassAt.Equal(idleAt) || !status.ProcessHeartbeatAt.Equal(idleAt) || !status.LastSuccessAt.Equal(now) || status.LastErrorAt != nil || status.ConsecutiveErrors != 0 {
		t.Fatalf("not-due tick changed freshness fields incorrectly: %+v", status)
	}
	for name, check := range status.Checks {
		if check.LastPassAt == nil || !check.LastPassAt.Equal(now) || check.LastSuccessAt == nil || !check.LastSuccessAt.Equal(now) {
			t.Fatalf("not-due tick must preserve check %s freshness: %+v", name, check)
		}
	}
}

func TestStatusDistinguishesObservationAndSendFailures(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setWeb("status503")
	fixture.setCLI("match")
	fixture.setACK("confirmed")
	fixture.setPublishedAt(fixtureBaseTime().Add(-time.Hour).Format(time.RFC3339))
	now := fixtureBaseTime()
	report, err := fixture.engine().RunOnce(context.Background(), now)
	if err != nil {
		t.Fatal(err)
	}
	if got := findCheck(report, SourceWeb); got.State != StateObservationFailed {
		t.Fatalf("expected web observation failure: %+v", got)
	}
	status, _, _ := readStatusFile(t, fixture.statusPath)
	if status.LastErrorAt == nil || !status.LastErrorAt.Equal(now) || status.LastError != "check_observation_failed" || status.ConsecutiveErrors != 1 || status.LastSuccessAt != nil {
		t.Fatalf("observation failure global status mismatch: %+v", status)
	}
	web := status.Checks["web"]
	if web.LastPassAt == nil || !web.LastPassAt.Equal(now) || web.LastSuccessAt != nil || web.LastErrorAt == nil || !web.LastErrorAt.Equal(now) || web.LastError != "web_public_catalog_lookup_failed" || web.ConsecutiveErrors != 1 {
		t.Fatalf("observation failure check status mismatch: %+v", web)
	}
	if cli := status.Checks["cli"]; cli.LastSuccessAt == nil || !cli.LastSuccessAt.Equal(now) || cli.ConsecutiveErrors != 0 {
		t.Fatalf("healthy check status mismatch: %+v", cli)
	}

	fixture.setWeb("match")
	if _, err := fixture.engine().RunOnce(context.Background(), now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	status, _, _ = readStatusFile(t, fixture.statusPath)
	if status.LastSuccessAt == nil || !status.LastSuccessAt.Equal(now.Add(time.Minute)) || status.ConsecutiveErrors != 0 || status.LastErrorAt == nil || !status.LastErrorAt.Equal(now) || status.LastError != "check_observation_failed" {
		t.Fatalf("success after observation failure status mismatch: %+v", status)
	}
	if web := status.Checks["web"]; web.LastSuccessAt == nil || !web.LastSuccessAt.Equal(now.Add(time.Minute)) || web.ConsecutiveErrors != 0 || web.LastError != "" || web.LastErrorAt == nil || !web.LastErrorAt.Equal(now) {
		t.Fatalf("recovered web check status mismatch: %+v", web)
	}

	sendFixture := newProductFixture(t)
	sendFixture.setWeb("lag")
	sendFixture.setAllOtherMatchForWeb()
	sendNow := fixtureBaseTime()
	sendFixture.sender.FailNext(1)
	report, err = sendFixture.engine().RunOnce(context.Background(), sendNow)
	if err == nil || len(report.Handoff) != 1 || report.Handoff[0].Kind != EventSendFailed {
		t.Fatalf("expected send failure: report=%+v err=%v", report, err)
	}
	sendStatus, _, _ := readStatusFile(t, sendFixture.statusPath)
	if sendStatus.LastErrorAt == nil || !sendStatus.LastErrorAt.Equal(sendNow) || sendStatus.LastError != "handoff_send_failed" || sendStatus.ConsecutiveErrors != 1 || sendStatus.LastSuccessAt != nil {
		t.Fatalf("send failure global status mismatch: %+v", sendStatus)
	}
	if web := sendStatus.Checks["web"]; web.LastSuccessAt == nil || !web.LastSuccessAt.Equal(sendNow) || web.LastError != "" || web.ConsecutiveErrors != 0 {
		t.Fatalf("send failure must not be recorded as check observation failure: %+v", web)
	}

	if _, err := sendFixture.engine().RunOnce(context.Background(), sendNow.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	sendStatus, _, _ = readStatusFile(t, sendFixture.statusPath)
	if sendStatus.LastSuccessAt == nil || !sendStatus.LastSuccessAt.Equal(sendNow.Add(time.Minute)) || sendStatus.ConsecutiveErrors != 0 || sendStatus.LastErrorAt == nil || !sendStatus.LastErrorAt.Equal(sendNow) || sendStatus.LastError != "handoff_send_failed" {
		t.Fatalf("send retry success status mismatch: %+v", sendStatus)
	}
}

func TestStatusRejectsSymlinkOversizeAndMissingPass(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setAllMatch()
	now := fixtureBaseTime()

	realStatus := filepath.Join(t.TempDir(), "real-status.json")
	original := []byte(`{"keep":"unchanged"}`)
	if err := os.WriteFile(realStatus, original, 0600); err != nil {
		t.Fatal(err)
	}
	linkPath := filepath.Join(t.TempDir(), "status.json")
	if err := os.Symlink(realStatus, linkPath); err != nil {
		t.Fatal(err)
	}
	linkEngine, err := NewEngine(fixture.config, fixture.statePath, linkPath, fixture.sender)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := linkEngine.RunOnce(context.Background(), now); err == nil {
		t.Fatal("symlink status path must be rejected")
	}
	raw, err := os.ReadFile(realStatus)
	if err != nil || string(raw) != string(original) {
		t.Fatalf("symlink target was modified: %q err=%v", raw, err)
	}

	if _, err := NewEngine(fixture.config, fixture.statePath, fixture.statePath, fixture.sender); err == nil {
		t.Fatal("state and status paths must not be identical")
	}

	oversizePath := filepath.Join(t.TempDir(), "status.json")
	if err := os.WriteFile(oversizePath, []byte(strings.Repeat("x", MaxStatusFileBytes+1)), 0600); err != nil {
		t.Fatal(err)
	}
	oversizeEngine, err := NewEngine(fixture.config, fixture.statePath, oversizePath, fixture.sender)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := oversizeEngine.RunOnce(context.Background(), now); err == nil {
		t.Fatal("oversize status file must be rejected")
	}

	missingPassPath := filepath.Join(t.TempDir(), "status.json")
	missing := map[string]any{
		"schema_version":       StatusSchemaVersion,
		"last_success_at":      nil,
		"last_error_at":        nil,
		"last_error":           "",
		"consecutive_errors":   0,
		"process_heartbeat_at": now.Format(time.RFC3339),
		"checks": map[string]any{
			"web":          map[string]any{"last_pass_at": nil, "last_success_at": nil, "last_error_at": nil, "last_error": "", "consecutive_errors": 0, "interval_minutes": 1},
			"cli":          map[string]any{"last_pass_at": nil, "last_success_at": nil, "last_error_at": nil, "last_error": "", "consecutive_errors": 0, "interval_minutes": 1},
			"registry_ack": map[string]any{"last_pass_at": nil, "last_success_at": nil, "last_error_at": nil, "last_error": "", "consecutive_errors": 0, "interval_minutes": 1},
		},
	}
	encoded, err := json.Marshal(missing)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(missingPassPath, encoded, 0600); err != nil {
		t.Fatal(err)
	}
	missingEngine, err := NewEngine(fixture.config, fixture.statePath, missingPassPath, fixture.sender)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := missingEngine.RunOnce(context.Background(), now); err == nil {
		t.Fatal("status without required last_pass_at must be rejected")
	}

	// Direct validation rejects non-UTC timestamps and secret-like errors.
	baseline := thenStatus(fixture.config, now)
	if err := saveStatus(fixture.statusPath, baseline); err != nil {
		t.Fatal(err)
	}
	status, _, _ := readStatusFile(t, fixture.statusPath)
	secretError := status
	secretError.LastError = "handoff_send_failed_bearer_token_http://example"
	if saveStatus(fixture.statusPath, secretError) == nil {
		t.Fatal("secret-like status error classification must be rejected")
	}
	nonUTC := now.In(time.FixedZone("offset", 3600))
	badTime := thenStatus(fixture.config, now)
	badTime.LastPassAt = nonUTC
	if saveStatus(fixture.statusPath, badTime) == nil {
		t.Fatal("non-UTC timestamp must be rejected")
	}
}

func TestStatusConcurrentStateLockFailurePreservesNewerHistory(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setAllMatch()
	now := fixtureBaseTime()
	lock, err := acquireStateLock(fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	// A competing invocation at a newer timestamp fails the state lock and
	// records state_unavailable.
	if _, err := fixture.engine().RunOnce(context.Background(), now.Add(time.Minute)); err == nil {
		lock.Close()
		t.Fatal("expected state lock contention failure")
	}
	status, _, _ := readStatusFile(t, fixture.statusPath)
	if status.LastError != "state_unavailable" || status.LastErrorAt == nil || !status.LastErrorAt.Equal(now.Add(time.Minute)) || !status.ProcessHeartbeatAt.Equal(now.Add(time.Minute)) || status.ConsecutiveErrors != 1 {
		lock.Close()
		t.Fatalf("lock failure status mismatch: %+v", status)
	}
	lock.Close()

	// The earlier successful pass completes at an older timestamp: its success
	// history is merged independently while the newer error outcome and
	// heartbeat are retained.
	if _, err := fixture.engine().RunOnce(context.Background(), now); err != nil {
		t.Fatal(err)
	}
	status, _, _ = readStatusFile(t, fixture.statusPath)
	if status.LastError != "state_unavailable" || status.LastErrorAt == nil || !status.LastErrorAt.Equal(now.Add(time.Minute)) || !status.ProcessHeartbeatAt.Equal(now.Add(time.Minute)) || !status.LastPassAt.Equal(now.Add(time.Minute)) || status.ConsecutiveErrors != 1 || status.LastSuccessAt == nil || !status.LastSuccessAt.Equal(now) {
		t.Fatalf("older pass regressed concurrent status history: %+v", status)
	}

	// A later real success resumes normal freshness updates while preserving
	// the historical error classification and timestamp.
	if _, err := fixture.engine().RunOnce(context.Background(), now.Add(2*time.Minute)); err != nil {
		t.Fatal(err)
	}
	status, _, _ = readStatusFile(t, fixture.statusPath)
	if status.LastSuccessAt == nil || !status.LastSuccessAt.Equal(now.Add(2*time.Minute)) || !status.ProcessHeartbeatAt.Equal(now.Add(2*time.Minute)) || status.ConsecutiveErrors != 0 || status.LastError != "state_unavailable" || status.LastErrorAt == nil || !status.LastErrorAt.Equal(now.Add(time.Minute)) {
		t.Fatalf("recovery after concurrent failure mismatch: %+v", status)
	}
}

type replayHeartbeatSender struct {
	path       string
	config     Config
	delay      time.Duration
	heartbeats []time.Time
}

func (sender *replayHeartbeatSender) Send(_ context.Context, _ HandoffMessage) error {
	time.Sleep(sender.delay)
	status, err := loadStatus(sender.path, sender.config)
	if err != nil {
		return err
	}
	sender.heartbeats = append(sender.heartbeats, status.ProcessHeartbeatAt)
	return nil
}

func TestStatusHeartbeatAdvancesDuringSuccessfulReplay(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setAllMatch()
	base := fixtureBaseTime()
	if _, err := fixture.engine().RunOnce(context.Background(), base); err != nil {
		t.Fatal(err)
	}
	state, err := loadState(fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	fixture.setWeb("lag")
	mismatch := CheckWeb(context.Background(), fixture.config.Web, base)
	fixture.setWeb("match")
	match := CheckWeb(context.Background(), fixture.config.Web, base)
	const transitions = 20
	for index := 0; index < transitions; index++ {
		result := mismatch
		if index%2 != 0 {
			result = match
		}
		appendDeferredObservation(&state, alertKey(SourceWeb, TargetWeb), deferredObservationFromResult(result, base.Add(time.Duration(index+1)*time.Minute)))
	}
	for name, check := range state.Checks {
		check.NextRunAt = base.Add(24 * time.Hour)
		state.Checks[name] = check
	}
	if err := saveState(fixture.statePath, state); err != nil {
		t.Fatal(err)
	}
	sender := &replayHeartbeatSender{path: fixture.statusPath, config: fixture.config, delay: 20 * time.Millisecond}
	engine, err := NewEngine(fixture.config, fixture.statePath, fixture.statusPath, sender)
	if err != nil {
		t.Fatal(err)
	}
	engine.now = func() time.Time { return base.Add(time.Hour) }
	if _, err := engine.RunOnce(context.Background(), base.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	if len(sender.heartbeats) != transitions {
		t.Fatalf("expected %d successful replay sends, got %d", transitions, len(sender.heartbeats))
	}
	if !sender.heartbeats[0].After(base) || !sender.heartbeats[len(sender.heartbeats)-1].After(sender.heartbeats[0]) {
		t.Fatalf("heartbeat did not advance during successful replay: first=%s last=%s baseline=%s", sender.heartbeats[0], sender.heartbeats[len(sender.heartbeats)-1], base)
	}
}

func TestStatusHeartbeatAdvancesDuringSlowObservation(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setAllMatch()
	baseline := time.Now().UTC().Add(-2 * time.Minute)
	if _, err := fixture.engine().RunOnce(context.Background(), baseline); err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	public := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		close(entered)
		<-release
		_, _ = writer.Write(fixture.webPublic)
	}))
	defer public.Close()
	fixture.config.Web.PublicCatalogURL = public.URL
	passStart := time.Now().UTC()
	done := make(chan error, 1)
	go func() {
		_, err := fixture.engine().RunOnce(context.Background(), passStart)
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("slow observation did not start")
	}
	time.Sleep(400 * time.Millisecond)
	mid, err := loadStatus(fixture.statusPath, fixture.config)
	if err != nil {
		close(release)
		t.Fatal(err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if !mid.ProcessHeartbeatAt.After(passStart) {
		t.Fatalf("heartbeat did not advance while observation was active: heartbeat=%s pass_start=%s", mid.ProcessHeartbeatAt, passStart)
	}
}

type activeStatusSender struct {
	entered chan struct{}
	release chan struct{}
}

func (sender *activeStatusSender) Send(ctx context.Context, message HandoffMessage) error {
	switch message.Source {
	case SourceWeb:
		return errHandoffUnavailable
	case SourceCLI:
		close(sender.entered)
		select {
		case <-sender.release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func TestStatusActivePassPublishesCompletedObservationAndSendFailure(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setAllMatch()
	baseline := fixtureBaseTime()
	if _, err := fixture.engine().RunOnce(context.Background(), baseline); err != nil {
		t.Fatal(err)
	}
	fixture.setWeb("status503")
	fixture.setCLI("old")
	sender := &activeStatusSender{entered: make(chan struct{}), release: make(chan struct{})}
	engine, err := NewEngine(fixture.config, fixture.statePath, fixture.statusPath, sender)
	if err != nil {
		t.Fatal(err)
	}
	now := baseline.Add(2 * time.Minute)
	done := make(chan error, 1)
	go func() {
		_, err := engine.RunOnce(context.Background(), now)
		done <- err
	}()
	select {
	case <-sender.entered:
	case <-time.After(5 * time.Second):
		close(sender.release)
		t.Fatal("CLI handoff did not start")
	}
	mid, err := loadStatus(fixture.statusPath, fixture.config)
	if err != nil {
		close(sender.release)
		t.Fatal(err)
	}
	close(sender.release)
	if err := <-done; err == nil {
		t.Fatal("expected completed handoff failure")
	}
	final, err := loadStatus(fixture.statusPath, fixture.config)
	if err != nil {
		t.Fatal(err)
	}
	if web := mid.Checks["web"]; web.LastPassAt == nil || !web.LastPassAt.Equal(now) || web.LastErrorAt == nil || !web.LastErrorAt.Equal(now) || web.LastError != "web_public_catalog_lookup_failed" {
		t.Fatalf("active pass status omitted completed web observation failure: %+v", web)
	}
	if mid.LastErrorAt == nil || !mid.LastErrorAt.Equal(now) || mid.LastError != "check_observation_failed,handoff_send_failed" || mid.ConsecutiveErrors != 1 {
		t.Fatalf("active pass status omitted completed send failure: %+v", mid)
	}
	if final.LastError != mid.LastError || final.ConsecutiveErrors != 1 || final.LastErrorAt == nil || !final.LastErrorAt.Equal(now) {
		t.Fatalf("pass finalization double-counted or changed completed failure: %+v", final)
	}
}

type interruptedStatusSender struct{}

func (interruptedStatusSender) Send(_ context.Context, message HandoffMessage) error {
	if message.Source == SourceWeb {
		return errHandoffUnavailable
	}
	if message.Source == SourceCLI {
		panic("simulate interruption during next handoff")
	}
	return nil
}

func TestStatusInterruptedPassRetainsKnownSendFailure(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setAllMatch()
	baseline := fixtureBaseTime()
	if _, err := fixture.engine().RunOnce(context.Background(), baseline); err != nil {
		t.Fatal(err)
	}
	fixture.setWeb("lag")
	fixture.setCLI("old")
	interruptedAt := baseline.Add(2 * time.Minute)
	interrupted, err := NewEngine(fixture.config, fixture.statePath, fixture.statusPath, interruptedStatusSender{})
	if err != nil {
		t.Fatal(err)
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Fatal("expected simulated interruption")
			}
		}()
		_, _ = interrupted.RunOnce(context.Background(), interruptedAt)
	}()
	mid, err := loadStatus(fixture.statusPath, fixture.config)
	if err != nil {
		t.Fatal(err)
	}
	if mid.LastErrorAt == nil || !mid.LastErrorAt.Equal(interruptedAt) || mid.LastError != "handoff_send_failed" || mid.ConsecutiveErrors != 1 {
		t.Fatalf("known send failure was not persisted before subsequent handoff: %+v", mid)
	}
	restartAt := interruptedAt.Add(10 * time.Second)
	if _, err := fixture.engine().RunOnce(context.Background(), restartAt); err != nil {
		t.Fatal(err)
	}
	after, err := loadStatus(fixture.statusPath, fixture.config)
	if err != nil {
		t.Fatal(err)
	}
	if after.LastErrorAt == nil || !after.LastErrorAt.Equal(interruptedAt) || after.LastError == "" || after.LastSuccessAt == nil || !after.LastSuccessAt.Equal(restartAt) {
		t.Fatalf("restart lost known send failure history: %+v", after)
	}
}

type concurrentProgressSender struct {
	firstEntered  chan struct{}
	releaseFirst  chan struct{}
	secondEntered chan struct{}
	releaseSecond chan struct{}
}

func (sender *concurrentProgressSender) Send(_ context.Context, message HandoffMessage) error {
	if message.Source == SourceWeb {
		close(sender.firstEntered)
		<-sender.releaseFirst
		return errHandoffUnavailable
	}
	if message.Source == SourceCLI {
		close(sender.secondEntered)
		<-sender.releaseSecond
	}
	return nil
}

func TestStatusConcurrentPassRetainsCompletedSendFailure(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setAllMatch()
	baseline := fixtureBaseTime()
	if _, err := fixture.engine().RunOnce(context.Background(), baseline); err != nil {
		t.Fatal(err)
	}
	fixture.setWeb("lag")
	fixture.setCLI("old")
	sender := &concurrentProgressSender{
		firstEntered:  make(chan struct{}),
		releaseFirst:  make(chan struct{}),
		secondEntered: make(chan struct{}),
		releaseSecond: make(chan struct{}),
	}
	engine, err := NewEngine(fixture.config, fixture.statePath, fixture.statusPath, sender)
	if err != nil {
		t.Fatal(err)
	}
	start := baseline.Add(2 * time.Minute)
	done := make(chan error, 1)
	go func() {
		_, err := engine.RunOnce(context.Background(), start)
		done <- err
	}()
	select {
	case <-sender.firstEntered:
	case <-time.After(5 * time.Second):
		close(sender.releaseFirst)
		close(sender.releaseSecond)
		<-done
		t.Fatal("web handoff did not start")
	}
	if _, err := fixture.engine().RunOnce(context.Background(), start.Add(time.Second)); err == nil {
		close(sender.releaseFirst)
		close(sender.releaseSecond)
		<-done
		t.Fatal("expected state lock contention failure")
	}
	close(sender.releaseFirst)
	select {
	case <-sender.secondEntered:
	case <-time.After(5 * time.Second):
		close(sender.releaseSecond)
		<-done
		t.Fatal("CLI handoff did not start")
	}
	mid, err := loadStatus(fixture.statusPath, fixture.config)
	if err != nil {
		close(sender.releaseSecond)
		<-done
		t.Fatal(err)
	}
	close(sender.releaseSecond)
	if sendErr := <-done; sendErr == nil {
		t.Fatal("expected completed handoff failure")
	}
	final, err := loadStatus(fixture.statusPath, fixture.config)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.engine().RunOnce(context.Background(), start.Add(10*time.Second)); err != nil {
		t.Fatal(err)
	}
	after, err := loadStatus(fixture.statusPath, fixture.config)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(mid.LastError, "handoff_send_failed") || !strings.Contains(final.LastError, "handoff_send_failed") {
		t.Fatalf("concurrent pass hid completed send failure: mid=%+v final=%+v", mid, final)
	}
	if !strings.Contains(after.LastError, "handoff_send_failed") || after.LastSuccessAt == nil || !after.LastSuccessAt.Equal(start.Add(10*time.Second)) {
		t.Fatalf("successful retry lost concurrent send failure history: %+v", after)
	}
}

type interruptedConcurrentProgressSender struct {
	entered chan struct{}
	release chan struct{}
}

func (sender *interruptedConcurrentProgressSender) Send(_ context.Context, message HandoffMessage) error {
	if message.Source == SourceWeb {
		return errHandoffUnavailable
	}
	if message.Source == SourceCLI {
		close(sender.entered)
		<-sender.release
		panic("simulate interruption during next handoff")
	}
	return nil
}

func TestStatusLaterLockFailureRetainsCompletedSendFailureAcrossInterruption(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setAllMatch()
	baseline := fixtureBaseTime()
	if _, err := fixture.engine().RunOnce(context.Background(), baseline); err != nil {
		t.Fatal(err)
	}
	fixture.setWeb("lag")
	fixture.setCLI("old")
	sender := &interruptedConcurrentProgressSender{entered: make(chan struct{}), release: make(chan struct{})}
	engine, err := NewEngine(fixture.config, fixture.statePath, fixture.statusPath, sender)
	if err != nil {
		t.Fatal(err)
	}
	start := baseline.Add(2 * time.Minute)
	done := make(chan any, 1)
	go func() {
		defer func() { done <- recover() }()
		_, _ = engine.RunOnce(context.Background(), start)
	}()
	select {
	case <-sender.entered:
	case <-time.After(5 * time.Second):
		close(sender.release)
		<-done
		t.Fatal("CLI handoff did not start")
	}
	before, err := loadStatus(fixture.statusPath, fixture.config)
	if err != nil {
		close(sender.release)
		<-done
		t.Fatal(err)
	}
	if _, err := fixture.engine().RunOnce(context.Background(), start.Add(time.Second)); err == nil {
		close(sender.release)
		<-done
		t.Fatal("expected state lock contention failure")
	}
	mid, err := loadStatus(fixture.statusPath, fixture.config)
	close(sender.release)
	if recovered := <-done; recovered == nil {
		t.Fatal("expected simulated interruption")
	}
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.engine().RunOnce(context.Background(), start.Add(10*time.Second)); err != nil {
		t.Fatal(err)
	}
	after, err := loadStatus(fixture.statusPath, fixture.config)
	if err != nil {
		t.Fatal(err)
	}
	if before.LastError != "handoff_send_failed" || before.LastErrorAt == nil || !before.LastErrorAt.Equal(start) {
		t.Fatalf("precondition completed send failure missing: %+v", before)
	}
	wantConcurrent := "handoff_send_failed,state_unavailable"
	concurrentAt := start.Add(time.Second)
	for name, status := range map[string]Status{"active": mid, "final": after} {
		if status.LastError != wantConcurrent || status.LastErrorAt == nil || !status.LastErrorAt.Equal(concurrentAt) {
			t.Fatalf("%s pass erased completed send failure: %+v", name, status)
		}
	}
	if after.LastSuccessAt == nil || !after.LastSuccessAt.Equal(start.Add(10*time.Second)) || after.ConsecutiveErrors != 0 {
		t.Fatalf("successful retry lost concurrent send failure history: %+v", after)
	}
}

func TestStatusClassificationMergeOrderAndSequentialReplacement(t *testing.T) {
	base := fixtureBaseTime()
	sequential := newStatus(Config{})
	sequential.recordPassOutcome(base, []string{"handoff_send_failed"}, true)
	sequential.recordPassOutcome(base.Add(time.Minute), []string{"check_observation_failed"}, true)
	if sequential.LastError != "check_observation_failed" || sequential.LastErrorAt == nil || !sequential.LastErrorAt.Equal(base.Add(time.Minute)) {
		t.Fatalf("newer ordinary failure did not replace prior classification: %+v", sequential)
	}

	contentionSecond := newStatus(Config{})
	contentionSecond.recordPassOutcome(base, []string{"handoff_send_failed"}, true)
	contentionSecond.recordLockContention(base.Add(time.Minute))
	if contentionSecond.LastError != "handoff_send_failed,state_unavailable" || contentionSecond.LastErrorAt == nil || !contentionSecond.LastErrorAt.Equal(base.Add(time.Minute)) {
		t.Fatalf("later contention erased completed classification: %+v", contentionSecond)
	}

	contentionFirst := newStatus(Config{})
	contentionFirst.recordLockContention(base.Add(time.Minute))
	contentionFirst.recordProgressErrors(base, []string{"handoff_send_failed"}, false)
	if contentionFirst.LastError != "state_unavailable,handoff_send_failed" || contentionFirst.LastErrorAt == nil || !contentionFirst.LastErrorAt.Equal(base.Add(time.Minute)) {
		t.Fatalf("earlier completed classification was not merged: %+v", contentionFirst)
	}

	olderContention := newStatus(Config{})
	olderContention.recordPassOutcome(base.Add(time.Minute), []string{"handoff_send_failed"}, true)
	olderContention.recordLockContention(base)
	if olderContention.LastErrorAt == nil || !olderContention.LastErrorAt.Equal(base.Add(time.Minute)) || !strings.Contains(olderContention.LastError, "handoff_send_failed") || !strings.Contains(olderContention.LastError, "state_unavailable") {
		t.Fatalf("older contention regressed error timestamp or classification: %+v", olderContention)
	}

	recoveredStateFailure := newStatus(Config{})
	recoveredStateFailure.recordPassOutcome(base, []string{"handoff_send_failed"}, true)
	recoveredStateFailure.recordPassOutcome(base.Add(time.Minute), nil, true)
	recoveredStateFailure.recordPassOutcome(base.Add(2*time.Minute), []string{"state_unavailable"}, false)
	if recoveredStateFailure.LastError != "state_unavailable" || recoveredStateFailure.LastErrorAt == nil || !recoveredStateFailure.LastErrorAt.Equal(base.Add(2*time.Minute)) {
		t.Fatalf("unrelated state failure inherited recovered send classification: %+v", recoveredStateFailure)
	}
}

func TestStatusEarlierContentionBeforeActiveFailureKeepsBothClassifications(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setAllMatch()
	baseline := fixtureBaseTime()
	if _, err := fixture.engine().RunOnce(context.Background(), baseline); err != nil {
		t.Fatal(err)
	}
	fixture.setWeb("lag")
	fixture.setCLI("old")
	sender := &concurrentProgressSender{
		firstEntered:  make(chan struct{}),
		releaseFirst:  make(chan struct{}),
		secondEntered: make(chan struct{}),
		releaseSecond: make(chan struct{}),
	}
	engine, err := NewEngine(fixture.config, fixture.statePath, fixture.statusPath, sender)
	if err != nil {
		t.Fatal(err)
	}
	holderStart := baseline.Add(2 * time.Minute)
	contenderStart := holderStart.Add(-time.Second)
	done := make(chan error, 1)
	go func() {
		_, err := engine.RunOnce(context.Background(), holderStart)
		done <- err
	}()
	select {
	case <-sender.firstEntered:
	case <-time.After(5 * time.Second):
		close(sender.releaseFirst)
		close(sender.releaseSecond)
		<-done
		t.Fatal("web handoff did not start")
	}
	if _, err := fixture.engine().RunOnce(context.Background(), contenderStart); err == nil {
		close(sender.releaseFirst)
		close(sender.releaseSecond)
		<-done
		t.Fatal("expected state lock contention failure")
	}
	prior, err := loadStatus(fixture.statusPath, fixture.config)
	if err != nil {
		close(sender.releaseFirst)
		close(sender.releaseSecond)
		<-done
		t.Fatal(err)
	}
	if prior.LastError != "state_unavailable" || prior.LastErrorAt == nil || !prior.LastErrorAt.Equal(contenderStart) {
		close(sender.releaseFirst)
		close(sender.releaseSecond)
		<-done
		t.Fatalf("contention precondition mismatch: %+v", prior)
	}
	close(sender.releaseFirst)
	select {
	case <-sender.secondEntered:
	case <-time.After(5 * time.Second):
		close(sender.releaseSecond)
		<-done
		t.Fatal("CLI handoff did not start")
	}
	mid, err := loadStatus(fixture.statusPath, fixture.config)
	if err != nil {
		close(sender.releaseSecond)
		<-done
		t.Fatal(err)
	}
	close(sender.releaseSecond)
	if sendErr := <-done; sendErr == nil {
		t.Fatal("expected completed handoff failure")
	}
	final, err := loadStatus(fixture.statusPath, fixture.config)
	if err != nil {
		t.Fatal(err)
	}
	for name, status := range map[string]Status{"active": mid, "final": final} {
		if !strings.Contains(status.LastError, "state_unavailable") || !strings.Contains(status.LastError, "handoff_send_failed") || status.LastErrorAt == nil || !status.LastErrorAt.Equal(holderStart) {
			t.Fatalf("%s pass lost concurrent classification or regressed time: %+v", name, status)
		}
	}
}

func TestStatusLockStorageFailureAfterSendRecoveryReplacesClassification(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setAllMatch()
	base := fixtureBaseTime()
	if _, err := fixture.engine().RunOnce(context.Background(), base); err != nil {
		t.Fatal(err)
	}
	fixture.setWeb("lag")
	fixture.sender.FailNext(1)
	failAt := base.Add(2 * time.Minute)
	if _, err := fixture.engine().RunOnce(context.Background(), failAt); err == nil {
		t.Fatal("expected send failure")
	}
	recoverAt := failAt.Add(time.Second)
	if _, err := fixture.engine().RunOnce(context.Background(), recoverAt); err != nil {
		t.Fatal(err)
	}
	recovered, err := loadStatus(fixture.statusPath, fixture.config)
	if err != nil {
		t.Fatal(err)
	}
	if recovered.LastError != "handoff_send_failed" || recovered.ConsecutiveErrors != 0 || recovered.LastSuccessAt == nil || !recovered.LastSuccessAt.Equal(recoverAt) {
		t.Fatalf("send recovery precondition mismatch: %+v", recovered)
	}
	lockPath := fixture.statePath + ".lock"
	if err := os.Remove(lockPath); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(lockPath, 0700); err != nil {
		t.Fatal(err)
	}
	at := recoverAt.Add(time.Second)
	if _, err := fixture.engine().RunOnce(context.Background(), at); err == nil {
		t.Fatal("expected unavailable lock storage failure")
	}
	status, err := loadStatus(fixture.statusPath, fixture.config)
	if err != nil {
		t.Fatal(err)
	}
	if status.LastError != "state_unavailable" || status.LastErrorAt == nil || !status.LastErrorAt.Equal(at) || status.ConsecutiveErrors != 1 {
		t.Fatalf("unrelated lock storage failure inherited recovered send classification: %+v", status)
	}
}

func TestStatusContentionAfterSendRecoveryDoesNotRelabelRecoveredFailure(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setAllMatch()
	base := fixtureBaseTime()
	if _, err := fixture.engine().RunOnce(context.Background(), base); err != nil {
		t.Fatal(err)
	}
	fixture.setWeb("lag")
	fixture.sender.FailNext(1)
	failAt := base.Add(2 * time.Minute)
	if _, err := fixture.engine().RunOnce(context.Background(), failAt); err == nil {
		t.Fatal("expected send failure")
	}
	recoverAt := failAt.Add(time.Second)
	if _, err := fixture.engine().RunOnce(context.Background(), recoverAt); err != nil {
		t.Fatal(err)
	}
	recovered, err := loadStatus(fixture.statusPath, fixture.config)
	if err != nil {
		t.Fatal(err)
	}
	if recovered.LastError != "handoff_send_failed" || recovered.ConsecutiveErrors != 0 || recovered.LastSuccessAt == nil || !recovered.LastSuccessAt.Equal(recoverAt) {
		t.Fatalf("send recovery precondition mismatch: %+v", recovered)
	}
	fixture.setWeb("match")
	entered := make(chan struct{})
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		close(entered)
		<-release
		_, _ = writer.Write(fixture.webPublic)
	}))
	defer server.Close()
	fixture.config.Web.PublicCatalogURL = server.URL
	holderStart := recoverAt.Add(time.Second)
	done := make(chan error, 1)
	go func() {
		_, err := fixture.engine().RunForced(context.Background(), holderStart)
		done <- err
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		close(release)
		<-done
		t.Fatal("healthy holder did not start observation")
	}
	contentionAt := recoverAt.Add(2 * time.Second)
	if _, err := fixture.engine().RunOnce(context.Background(), contentionAt); err == nil {
		close(release)
		<-done
		t.Fatal("expected real state lock contention")
	}
	status, err := loadStatus(fixture.statusPath, fixture.config)
	if err != nil {
		close(release)
		<-done
		t.Fatal(err)
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if strings.Contains(status.LastError, "handoff_send_failed") || status.LastError != "state_unavailable" || status.LastErrorAt == nil || !status.LastErrorAt.Equal(contentionAt) || status.ConsecutiveErrors != 1 {
		t.Fatalf("contention relabeled recovered send failure: %+v", status)
	}
}

func checkpointFailedWebObservation(t *testing.T, fixture *productFixture, due time.Time) {
	t.Helper()
	fixture.config.Web.IntervalMinutes = 60
	fixture.config.CLI.IntervalMinutes = 10080
	fixture.config.RegistryACK.IntervalMinutes = 10080
	fixture.setWeb("status503")
	result := fixture.engine().runCheck(context.Background(), SourceWeb, due)
	if result.State != StateObservationFailed {
		t.Fatalf("expected failed web observation: %+v", result)
	}
	state, err := loadState(fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	key := alertKey(SourceWeb, TargetWeb)
	appendDeferredObservation(&state, key, deferredObservationFromResult(result, due))
	state.Checks["web"] = checkScheduleAfterObservation(result, due.Add(time.Hour), due)
	if err := saveState(fixture.statePath, state); err != nil {
		t.Fatal(err)
	}
}

func TestStatusDurableObservationRestoresGlobalErrorAfterStateOnlyCheckpoint(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setAllMatch()
	base := fixtureBaseTime()
	if _, err := fixture.engine().RunOnce(context.Background(), base); err != nil {
		t.Fatal(err)
	}
	due := base.Add(time.Hour)
	checkpointFailedWebObservation(t, fixture, due)
	restartAt := due.Add(time.Minute)
	if _, err := fixture.engine().RunOnce(context.Background(), restartAt); err != nil {
		t.Fatal(err)
	}
	status, err := loadStatus(fixture.statusPath, fixture.config)
	if err != nil {
		t.Fatal(err)
	}
	if status.LastErrorAt == nil || !status.LastErrorAt.Equal(due) || status.LastError != "check_observation_failed" || status.LastSuccessAt == nil || !status.LastSuccessAt.Equal(restartAt) || status.ConsecutiveErrors != 0 {
		t.Fatalf("durable failed observation missing from global status after restart: %+v", status)
	}
	if web := status.Checks["web"]; web.LastErrorAt == nil || !web.LastErrorAt.Equal(due) || web.LastError != "web_public_catalog_lookup_failed" || web.ConsecutiveErrors != 1 {
		t.Fatalf("per-check history mismatch after restart: %+v", web)
	}
}

func TestStatusDurableObservationRestoresGlobalErrorAfterCheckOnlyCheckpoint(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setAllMatch()
	base := fixtureBaseTime()
	if _, err := fixture.engine().RunOnce(context.Background(), base); err != nil {
		t.Fatal(err)
	}
	due := base.Add(time.Hour)
	checkpointFailedWebObservation(t, fixture, due)
	state, err := loadState(fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	result := Result{Source: SourceWeb, Target: TargetWeb, State: state.Checks["web"].LastObserved.State, Reason: state.Checks["web"].LastObserved.Reason}
	if err := updateStatus(fixture.statusPath, fixture.config, func(status *Status) {
		status.recordCheck("web", result, due, fixture.config)
	}); err != nil {
		t.Fatal(err)
	}
	before, err := loadStatus(fixture.statusPath, fixture.config)
	if err != nil {
		t.Fatal(err)
	}
	if before.Checks["web"].LastErrorAt == nil || !before.Checks["web"].LastErrorAt.Equal(due) || before.LastErrorAt != nil || before.LastError != "" {
		t.Fatalf("check-only checkpoint precondition mismatch: %+v", before)
	}
	restartAt := due.Add(time.Minute)
	if _, err := fixture.engine().RunOnce(context.Background(), restartAt); err != nil {
		t.Fatal(err)
	}
	status, err := loadStatus(fixture.statusPath, fixture.config)
	if err != nil {
		t.Fatal(err)
	}
	if status.LastErrorAt == nil || !status.LastErrorAt.Equal(due) || status.LastError != "check_observation_failed" || status.LastSuccessAt == nil || !status.LastSuccessAt.Equal(restartAt) {
		t.Fatalf("check-only checkpoint lost global error history: %+v", status)
	}
}

func TestStatusDurableObservationContentionKeepsBothClassifications(t *testing.T) {
	for _, offset := range []time.Duration{-time.Second, time.Second} {
		for _, writeCheck := range []bool{false, true} {
			name := offset.String() + "/state_only"
			if writeCheck {
				name = offset.String() + "/check_also_written"
			}
			t.Run(name, func(t *testing.T) {
				fixture := newProductFixture(t)
				fixture.setAllMatch()
				base := fixtureBaseTime()
				if _, err := fixture.engine().RunOnce(context.Background(), base); err != nil {
					t.Fatal(err)
				}
				due := base.Add(time.Hour)
				lock, err := acquireStateLock(fixture.statePath)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(lock.Close)
				checkpointFailedWebObservation(t, fixture, due)
				if writeCheck {
					state, err := loadState(fixture.statePath)
					if err != nil {
						t.Fatal(err)
					}
					observed := state.Checks["web"].LastObserved
					if err := updateStatus(fixture.statusPath, fixture.config, func(status *Status) {
						status.recordCheck("web", Result{State: observed.State, Reason: observed.Reason}, due, fixture.config)
					}); err != nil {
						t.Fatal(err)
					}
				}
				contested := due.Add(offset)
				if _, err := fixture.engine().RunOnce(context.Background(), contested); err == nil {
					t.Fatal("expected real lock contention")
				}
				before, err := loadStatus(fixture.statusPath, fixture.config)
				if err != nil {
					t.Fatal(err)
				}
				if before.LastError != "state_unavailable" {
					t.Fatalf("contention precondition mismatch: %+v", before)
				}
				lock.Close()
				restartAt := due.Add(time.Minute)
				if _, err := fixture.engine().RunOnce(context.Background(), restartAt); err != nil {
					t.Fatal(err)
				}
				after, err := loadStatus(fixture.statusPath, fixture.config)
				if err != nil {
					t.Fatal(err)
				}
				latest := due
				if contested.After(latest) {
					latest = contested
				}
				if after.LastErrorAt == nil || !after.LastErrorAt.Equal(latest) || !strings.Contains(after.LastError, "state_unavailable") || !strings.Contains(after.LastError, "check_observation_failed") {
					t.Fatalf("durable observation and contention must both remain classified at %s: %+v", latest, after)
				}
			})
		}
	}
}

func TestStatusRecoveredObservationDoesNotMergeIntoLaterSendFailure(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setAllMatch()
	fixture.setWeb("status503")
	base := fixtureBaseTime()
	if _, err := fixture.engine().RunOnce(context.Background(), base); err != nil {
		t.Fatal(err)
	}
	before, err := loadStatus(fixture.statusPath, fixture.config)
	if err != nil {
		t.Fatal(err)
	}
	if before.LastError != "check_observation_failed" {
		t.Fatalf("observation failure precondition mismatch: %+v", before)
	}
	fixture.setWeb("match")
	fixture.sender.FailNext(1)
	at := base.Add(time.Minute)
	if _, err := fixture.engine().RunOnce(context.Background(), at); err == nil {
		t.Fatal("expected recovery handoff failure")
	}
	after, err := loadStatus(fixture.statusPath, fixture.config)
	if err != nil {
		t.Fatal(err)
	}
	if web := after.Checks["web"]; web.LastError != "" || web.LastSuccessAt == nil || !web.LastSuccessAt.Equal(at) {
		t.Fatalf("web observation did not recover: %+v", web)
	}
	if after.LastError != "handoff_send_failed" {
		t.Fatalf("recovered observation merged into later send failure: %+v", after)
	}
}

func thenStatus(config Config, now time.Time) Status {
	status := newStatus(config)
	status.LastPassAt = now
	status.ProcessHeartbeatAt = now
	for name, check := range status.Checks {
		check.LastPassAt = utcTimePointer(now)
		status.Checks[name] = check
	}
	return status
}
