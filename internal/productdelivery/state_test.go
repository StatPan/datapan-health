package productdelivery

import (
	"context"
	"os"
	"strings"
	"testing"
)

func TestStateCompactPendingRoundTripPreservesTransitionFields(t *testing.T) {
	fixture := newProductFixture(t)
	fixture.setWeb("lag")
	fixture.setAllOtherMatchForWeb()
	fixture.config.Handoff.RecoveryMarker = "CUSTOM RESOLVED"
	sender := &attemptSender{failBefore: 1}
	engine, err := NewEngine(fixture.config, fixture.statePath, fixture.statusPath, sender)
	if err != nil {
		t.Fatal(err)
	}
	now := fixtureBaseTime()
	original := newHandoffMessageForTransition(SourceWeb, TargetWeb, SeverityWARN, "mismatch: web_snapshot_lag", now, fixture.config.Handoff.RecoveryMarker, 1)
	if _, err := engine.RunOnce(context.Background(), now); err == nil {
		t.Fatal("expected initial pending warning send failure")
	}
	raw, err := os.ReadFile(fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), `"delivery_id"`) || strings.Contains(string(raw), `"source":"datapan-web-freshness"`) {
		t.Fatalf("pending delivery must be persisted compactly without duplicated source/target or long field names: %s", raw)
	}
	state, err := loadState(fixture.statePath)
	if err != nil {
		t.Fatal(err)
	}
	pending, ok := state.Pending[alertKey(SourceWeb, TargetWeb)]
	if !ok || pending.Source != SourceWeb || pending.Target != TargetWeb || pending.Kind != EventAlert || pending.Level != SeverityWARN || pending.Detail != original.Detail || pending.ObservedAt != now || pending.RecoveryMarker != "CUSTOM RESOLVED" || !validUUIDv5(pending.DeliveryID) {
		t.Fatalf("compact pending round trip lost transition fields: %+v", pending)
	}
	message := HandoffMessage{
		Source:         pending.Source,
		Target:         pending.Target,
		Level:          pending.Level,
		Detail:         pending.Detail,
		ObservedAt:     pending.ObservedAt,
		DeliveryID:     pending.DeliveryID,
		RecoveryMarker: pending.RecoveryMarker,
	}
	if !message.valid() || message.Line() != original.Line() {
		t.Fatalf("compact pending changed canonical line: %q vs %q", message.Line(), original.Line())
	}
}
