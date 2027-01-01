package health

import (
	"fmt"
	"math/rand"
	"testing"
	"time"
)

func TestReview17RetransmissionCannotResurrectOldRecovery(t *testing.T) {
	rt := func(s string) time.Time { return reviewFixedTime(t, s) }
	from, slot, end := rt("2026-12-28T00:00:00Z"), rt("2026-12-28T06:00:00Z"), rt("2026-12-28T12:00:00Z")
	key := "20261228T0600Z"
	base := researchTestRecord(t, "20261227T0600Z", rt("2026-12-27T06:00:00Z"), rt("2026-12-27T06:40:00Z"), "review17-replay-base", "success", "2026-12-27", 500, nil)
	failA := researchTestRecord(t, key, slot, rt("2026-12-28T06:40:00Z"), "review17-replay-a", "failed", "", 0, nil)
	recoverB := sameInstantRecoveryRecord(t, key, slot, rt("2026-12-28T09:00:00Z"), "review17-replay-b", "review17-replay-a", false)
	failC := researchTestRecord(t, key, slot, rt("2026-12-28T09:05:00Z"), "review17-replay-c", "failed", "", 0, nil)
	repeat := recoverB
	repeat.ObservedAt = rt("2026-12-28T09:10:00Z")
	repeat.JudgmentID = "review17-replay-b-repeat-one"
	repeat2 := repeat
	repeat2.JudgmentID = "review17-replay-b-repeat-two"
	repeat2.Execution.StateName = "Verified"
	for _, tc := range []struct {
		name string
		rows []PipelineJobJudgment
	}{
		{"one_retransmission", []PipelineJobJudgment{base, failA, recoverB, failC, repeat}},
		{"two_equal_retransmissions", []PipelineJobJudgment{base, failA, recoverB, failC, repeat, repeat2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hist, snap := sameInstantEvaluate(t, tc.rows, from, end, end, key, true)
			t.Logf("snapshot=%+v", snap)
			for _, ev := range hist.Events {
				if ev.Slot == key {
					t.Logf("transition %s %s recovered=%t", ev.ObservedAt, ev.Verdict, ev.Recovered)
				}
			}
			if snap.Verdict != pipelineVerdictExecutionFailed || snap.Recovered || snap.CurrentCount != 0 || snap.HistoryCount != 0 {
				t.Fatalf("retransmission must not hide later failed execution: %+v", snap)
			}
		})
	}
}

func TestReview17MergedRecoveryReplayAndRejectedLink(t *testing.T) {
	rt := func(s string) time.Time { return reviewFixedTime(t, s) }
	from, slot, obs, end := rt("2026-12-28T00:00:00Z"), rt("2026-12-28T06:00:00Z"), rt("2026-12-28T09:00:00Z"), rt("2026-12-28T12:00:00Z")
	key := "20261228T0600Z"
	base := researchTestRecord(t, "20261227T0600Z", rt("2026-12-27T06:00:00Z"), rt("2026-12-27T06:40:00Z"), "review17-merge-base", "success", "2026-12-27", 500, nil)
	failure := researchTestRecord(t, key, slot, rt("2026-12-28T06:40:00Z"), "review17-merge-a", "failed", "", 0, nil)
	goodB := sameInstantRecoveryRecord(t, key, slot, obs, "review17-merge-b", "review17-merge-a", false)
	goodC := sameInstantRecoveryRecord(t, key, slot, obs, "review17-merge-c", "review17-merge-a", false)
	badC := sameInstantRecoveryRecord(t, key, slot, obs, "review17-merge-c", "review17-merge-nonexistent", false)
	badB := sameInstantRecoveryRecord(t, key, slot, obs, "review17-merge-b", "review17-merge-nonexistent", false)
	replay := goodB
	replay.JudgmentID = "review17-merge-b-replay"
	replay.Execution.StateName = "Verified"
	replay.ObservedAt = obs.Add(5 * time.Minute)
	for _, tc := range []struct {
		name  string
		rows  []PipelineJobJudgment
		want  string
		count int
	}{
		{"both_valid_original", []PipelineJobJudgment{base, failure, goodB, goodC}, pipelineVerdictRecovered, 1},
		{"both_valid_then_replay_B", []PipelineJobJudgment{base, failure, goodB, goodC, replay}, pipelineVerdictRecovered, 1},
		{"only_B_valid", []PipelineJobJudgment{base, failure, goodB, badC}, pipelineVerdictRecovered, 1},
		{"only_B_valid_then_replay_B", []PipelineJobJudgment{base, failure, goodB, badC, replay}, pipelineVerdictRecovered, 1},
		{"later_wrong_link_same_instant_as_valid_replay", func() []PipelineJobJudgment {
			c := badC
			c.ObservedAt = replay.ObservedAt
			return []PipelineJobJudgment{base, failure, goodB, replay, c}
		}(), pipelineVerdictRecovered, 1},
		{"both_invalid", []PipelineJobJudgment{base, failure, badB, badC}, pipelineVerdictRecoveryLinkMismatch, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hist, snap := sameInstantEvaluate(t, tc.rows, from, end, end, key, true)
			t.Logf("snapshot=%+v", snap)
			for _, ev := range hist.Events {
				if ev.Slot == key {
					t.Logf("transition %s %s recovered=%t", ev.ObservedAt, ev.Verdict, ev.Recovered)
				}
			}
			if snap.Verdict != tc.want || snap.CurrentCount != tc.count || snap.HistoryCount != tc.count {
				t.Fatalf("wanted verdict=%s recovered=%d", tc.want, tc.count)
			}
		})
	}
}

func TestReview17ExpiredValiditySameInstantConservative(t *testing.T) {
	now := time.Date(2027, 1, 6, 10, 0, 0, 0, time.UTC)
	records := syntheticFredRecords(t, func(slot time.Time, i int, base map[string]any) map[string]any { return base })
	def := pipelineScheduledJobDefinitions["fred_macro_collection"]
	from := now.Add(-pipelineJobStatusLookback)
	last := records[len(records)-1]
	expired := last
	expired.JudgmentID = "review17-expired-observation"
	expired.Execution.StateName = "ZExpired"
	last.Execution.StateName = "AValid"
	records[len(records)-1] = last
	value := now.Add(-time.Minute)
	expired.Validity.FreshnessValidUntil = &value
	for _, tc := range []struct {
		name string
		rows []PipelineJobJudgment
	}{
		{"expired_only", append(append([]PipelineJobJudgment(nil), records[:len(records)-1]...), expired)},
		{"merged", append(append([]PipelineJobJudgment(nil), records...), expired)},
		{"cross_execution_merged", func() []PipelineJobJudgment {
			other := expired
			other.Execution.FlowRunID = "review17-expired-other-execution"
			return append(append([]PipelineJobJudgment(nil), records...), other)
		}()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := evaluateActiveJob("fred_macro_collection", def, tc.rows, from, now, now)
			t.Logf("verdict=%s state=%s reason=%s validity=%v", e.Verdict.Verdict, e.Verdict.State, e.Verdict.Reason, e.Latest.Validity.FreshnessValidUntil)
			if e.Verdict.Verdict != pipelineVerdictStale {
				t.Fatalf("expired validity metadata must remain stale regardless of state_name: %s", e.Verdict.Verdict)
			}
		})
	}
}

func TestPMMetaReplayMetadataChangesDoNotCreateNewState(t *testing.T) {
	d := func(v string) time.Time { return reviewFixedTime(t, v) }
	slot := d("2026-12-28T06:00:00Z")
	key := "20261228T0600Z"
	from, end := d("2026-12-28T00:00:00Z"), d("2026-12-28T12:00:00Z")
	base := researchTestRecord(t, "20261227T0600Z", d("2026-12-27T06:00:00Z"), d("2026-12-27T06:40:00Z"), "pm-meta-base", "success", "2026-12-27", 500, nil)
	failure := func(run, at string) PipelineJobJudgment {
		r := researchTestRecord(t, key, slot, d(at), run, "failed", "", 0, nil)
		r.JudgmentID = run + at
		return r
	}
	B := sameInstantRecoveryRecord(t, key, slot, d("2026-12-28T09:00:00Z"), "pm-meta-b", "pm-meta-a", false)
	B.JudgmentID = "pm-meta-b0"
	replay := func(r PipelineJobJudgment, at, id string, delta time.Duration) PipelineJobJudgment {
		r.ObservedAt = d(at)
		r.JudgmentID = id
		if delta != 0 && r.Validity.FreshnessValidUntil != nil {
			v := r.Validity.FreshnessValidUntil.Add(delta)
			r.Validity.FreshnessValidUntil = &v
		}
		return r
	}
	S1 := researchTestRecord(t, key, slot, d("2026-12-28T07:00:00Z"), "pm-meta-x", "success", "2026-12-28", 500, nil)
	S1.JudgmentID = "pm-meta-s1"
	F1 := failure("pm-meta-x", "2026-12-28T07:00:00Z")
	for _, tc := range []struct {
		name string
		rows []PipelineJobJudgment
		want string
		rec  int
	}{
		{"failure_then_recovery_replay_extended", []PipelineJobJudgment{base, failure("pm-meta-a", "2026-12-28T06:40:00Z"), B, failure("pm-meta-c", "2026-12-28T09:05:00Z"), replay(B, "2026-12-28T09:10:00Z", "pm-meta-b1", time.Hour)}, pipelineVerdictExecutionFailed, 0},
		{"failure_then_recovery_replay_shortened", []PipelineJobJudgment{base, failure("pm-meta-a", "2026-12-28T06:40:00Z"), B, failure("pm-meta-c", "2026-12-28T09:05:00Z"), replay(B, "2026-12-28T09:10:00Z", "pm-meta-b1", -time.Hour)}, pipelineVerdictExecutionFailed, 0},
		{"recovery_replay_extended", []PipelineJobJudgment{base, failure("pm-meta-a", "2026-12-28T06:40:00Z"), B, replay(B, "2026-12-28T09:10:00Z", "pm-meta-b1", time.Hour)}, pipelineVerdictRecovered, 1},
		{"same_execution_conflict", []PipelineJobJudgment{base, S1, F1}, pipelineVerdictExecutionUnknown, 0},
		{"conflict_then_success_replay", []PipelineJobJudgment{base, S1, F1, replay(S1, "2026-12-28T07:05:00Z", "pm-meta-s2", 0)}, pipelineVerdictExecutionUnknown, 0},
		{"conflict_then_failure_replay", []PipelineJobJudgment{base, S1, F1, replay(F1, "2026-12-28T07:05:00Z", "pm-meta-f2", 0)}, pipelineVerdictExecutionUnknown, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hist, snap := sameInstantEvaluate(t, tc.rows, from, end, end, key, true)
			if snap.Verdict != tc.want || snap.CurrentCount != tc.rec || snap.HistoryCount != tc.rec {
				t.Fatalf("wanted verdict=%s recovered=%d snapshot=%+v events=%+v", tc.want, tc.rec, snap, hist.Events)
			}
		})
	}
}

func TestMetadataValidityUpdateUsesLatestValueOnlyAtOrAfterItsCutoff(t *testing.T) {
	now := time.Date(2027, 1, 6, 10, 0, 0, 0, time.UTC)
	records := syntheticFredRecords(t, func(slot time.Time, i int, base map[string]any) map[string]any { return base })
	def := pipelineScheduledJobDefinitions["fred_macro_collection"]
	last := records[len(records)-1]
	expired := now.Add(-time.Minute)
	last.Validity.FreshnessValidUntil = &expired
	records[len(records)-1] = last
	replayTime := now.Add(5 * time.Minute)
	extended := now.Add(48 * time.Hour)
	replay := last
	replay.JudgmentID = "metadata-extension-replay"
	replay.ObservedAt = replayTime
	replay.Execution.StateName = "Verified"
	replay.Validity.FreshnessValidUntil = &extended
	withReplay := append(append([]PipelineJobJudgment(nil), records...), replay)
	evaluate := func(rows []PipelineJobJudgment, cutoff time.Time) pipelineJobEvaluation {
		from := cutoff.Add(-pipelineJobStatusLookback)
		return evaluateActiveJob("fred_macro_collection", def, rows, from, cutoff, cutoff)
	}
	beforeReplay := evaluate(withReplay, now)
	baseAtSameCutoff := evaluate(records, now)
	if beforeReplay.Verdict.Verdict != pipelineVerdictStale || baseAtSameCutoff.Verdict.Verdict != pipelineVerdictStale {
		t.Fatalf("cutoff before replay must keep expired value: with=%s without=%s", beforeReplay.Verdict.Verdict, baseAtSameCutoff.Verdict.Verdict)
	}
	if beforeReplay.Verdict.Reason != baseAtSameCutoff.Verdict.Reason || beforeReplay.Verdict.State != baseAtSameCutoff.Verdict.State {
		t.Fatalf("cutoff before replay changed state: with=%+v without=%+v", beforeReplay.Verdict, baseAtSameCutoff.Verdict)
	}
	afterReplay := evaluate(withReplay, now.Add(10*time.Minute))
	withoutReplayAfter := evaluate(records, now.Add(10*time.Minute))
	if afterReplay.Verdict.Verdict == pipelineVerdictStale || afterReplay.Verdict.Verdict != pipelineVerdictHealthy {
		t.Fatalf("extended validity replay did not replace expiry: %+v", afterReplay.Verdict)
	}
	if withoutReplayAfter.Verdict.Verdict != pipelineVerdictStale {
		t.Fatalf("without replay must remain expired: %s", withoutReplayAfter.Verdict.Verdict)
	}
	if afterReplay.Latest == nil || afterReplay.Latest.Validity.FreshnessValidUntil == nil || !afterReplay.Latest.Validity.FreshnessValidUntil.Equal(extended) {
		t.Fatalf("latest metadata did not use extended validity: %+v", afterReplay.Latest)
	}
}

// TestPMReplay verifies that replaying an already observed job judgment with
// a new judgment identifier and observation time never changes any cutoff's
// current state, history events, or recovered counts.
func TestPMReplay(t *testing.T) {
	start := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)
	now := start.AddDate(0, 0, 7)
	from := start.Add(-time.Hour)
	cmp, bad, rec := 0, 0, 0
	kinds := map[string]int{}
	for seed := int64(1); seed <= 250; seed++ {
		rng := rand.New(rand.NewSource(seed))
		rows := []PipelineJobJudgment{}
		for d := 0; d < 4; d++ {
			slot := start.AddDate(0, 0, d).Add(6 * time.Hour)
			k := slot.Format("20060102T1504Z")
			at := slot.Add(30 * time.Minute)
			var fails []string
			for i := 0; i < 1+rng.Intn(4); i++ {
				run := fmt.Sprintf("r%d-%d", d, i)
				if i > 0 && rng.Intn(4) != 0 {
					at = at.Add(time.Duration(1+rng.Intn(20)) * time.Minute)
				}
				oc, as, n := "success", slot.Format("2006-01-02"), 500
				ex := map[string]any{"judgment_id": fmt.Sprintf("j%d", rng.Int63())}
				if rng.Intn(2) == 0 {
					oc, as, n = "failed", "", 0
				}
				r := researchTestRecord(t, k, slot, at, run, oc, as, int64(n), ex)
				if oc == "failed" {
					fails = append(fails, run)
				} else if len(fails) > 0 && rng.Intn(4) != 0 {
					id := fails[rng.Intn(len(fails))]
					if rng.Intn(4) == 0 {
						id = "nope"
					}
					r.Recovery = &PipelineJobRecovery{RecoveryExecutionID: run, OriginalFailureExecutionID: id, OriginalSlot: k, OriginalSlotTime: slot, StoredOriginalSlot: k}
				}
				rows = append(rows, r)
			}
		}
		q := func(r []PipelineJobJudgment, to time.Time) string {
			h := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: to, Limit: 500}, r, to)
			s := fmt.Sprintf("rec=%d ", h.SlotSummary.Recovered)
			if h.SlotSummary.Recovered > 0 {
				rec++
			}
			for _, e := range h.Events {
				s += e.Slot + " " + e.ObservedAt + " " + e.Verdict + "/" + e.OriginalVerdict + "; "
			}
			ev := evaluateActiveJob("research_paper_collection", pipelineScheduledJobDefinitions["research_paper_collection"], r, from, to, to)
			for _, x := range ev.Verdict.Slots {
				s += x.Slot + "=" + x.Verdict + " "
			}
			return s
		}
		with := append([]PipelineJobJudgment(nil), rows...)
		for z := 0; z < 1+rng.Intn(3); z++ {
			o := rows[rng.Intn(len(rows))]
			rt := o.ObservedAt.Add(time.Duration(rng.Intn(40)) * time.Minute)
			if rng.Intn(3) == 0 {
				rt = rows[rng.Intn(len(rows))].ObservedAt
				if rt.Before(o.ObservedAt) {
					rt = o.ObservedAt
				}
			}
			for m := 0; m < 1+rng.Intn(3); m++ {
				c := o
				c.JudgmentID = fmt.Sprintf("p%d", rng.Int63())
				c.ObservedAt = rt
				if rng.Intn(2) == 0 {
					c.Execution.StateName = "Verified"
				}
				with = append(with, c)
			}
		}
		rng.Shuffle(len(with), func(i, j int) { with[i], with[j] = with[j], with[i] })
		times := []time.Time{now}
		for _, x := range with {
			times = append(times, x.ObservedAt)
		}
		for _, T := range times {
			cmp++
			a, b := q(rows, T), q(with, T)
			if a != b {
				bad++
				kinds[fmt.Sprint(seed)]++
				if bad <= 3 {
					t.Errorf("seed %d T=%s\n without=%s\n replay=%s", seed, T.Format(time.RFC3339), a, b)
				}
			}
		}
	}
	if bad > 0 {
		t.Errorf("mismatches %d", bad)
	}
	t.Logf("compared %d mismatches %d histories %d/250 with recovery %d", cmp, bad, len(kinds), rec)
}

func TestRandomizedRetransmissionInvarianceAndNewFailure(t *testing.T) {
	start := time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)
	now := start.AddDate(0, 0, 7)
	from := start.Add(-time.Hour)
	compareCount := 0
	validityChanged := 0
	for seed := int64(1); seed <= 80; seed++ {
		rng := rand.New(rand.NewSource(seed + 9000))
		rows := []PipelineJobJudgment{}
		for d := 0; d < 4; d++ {
			slot := start.AddDate(0, 0, d).Add(6 * time.Hour)
			key := slot.Format("20060102T1504Z")
			at := slot.Add(30 * time.Minute)
			var fails []string
			for i := 0; i < 1+rng.Intn(4); i++ {
				run := fmt.Sprintf("rand-%d-%d-%d", seed, d, i)
				if i > 0 && rng.Intn(3) != 0 {
					at = at.Add(time.Duration(1+rng.Intn(25)) * time.Minute)
				}
				oc, as, n := "success", slot.Format("2006-01-02"), 500
				if rng.Intn(2) == 0 {
					oc, as, n = "failed", "", 0
				}
				rec := researchTestRecord(t, key, slot, at, run, oc, as, int64(n), map[string]any{"judgment_id": fmt.Sprintf("rj-%d-%d", seed, rng.Int63())})
				if oc == "failed" {
					fails = append(fails, run)
				} else if len(fails) > 0 && rng.Intn(4) != 0 {
					id := fails[rng.Intn(len(fails))]
					if rng.Intn(5) == 0 {
						id = "missing-link"
					}
					rec.Recovery = &PipelineJobRecovery{RecoveryExecutionID: run, OriginalFailureExecutionID: id, OriginalSlot: key, OriginalSlotTime: slot, StoredOriginalSlot: key}
				}
				rows = append(rows, rec)
			}
		}
		q := func(records []PipelineJobJudgment, to time.Time) string {
			h := EvaluatePipelineJobHistory(PipelineJobHistoryQuery{Domain: "research", From: from, To: to, Limit: 500}, records, to)
			s := fmt.Sprintf("rec=%d ", h.SlotSummary.Recovered)
			for _, e := range h.Events {
				s += e.Slot + " " + e.ObservedAt + " " + e.Verdict + "/" + e.OriginalVerdict + "; "
			}
			ev := evaluateActiveJob("research_paper_collection", pipelineScheduledJobDefinitions["research_paper_collection"], records, from, to, to)
			for _, x := range ev.Verdict.Slots {
				s += x.Slot + "=" + x.Verdict + " "
			}
			return s
		}
		with := append([]PipelineJobJudgment(nil), rows...)
		for copyCount := 0; copyCount < 1+rng.Intn(3); copyCount++ {
			orig := rows[rng.Intn(len(rows))]
			copiedAt := orig.ObservedAt.Add(time.Duration(rng.Intn(45)) * time.Minute)
			for n := 0; n < 1+rng.Intn(3); n++ {
				c := orig
				c.JudgmentID = fmt.Sprintf("replay-%d-%d", seed, rng.Int63())
				c.ObservedAt = copiedAt
				if rng.Intn(2) == 0 {
					c.Execution.StateName = "Verified"
				}
				if c.Validity.FreshnessValidUntil != nil && rng.Intn(2) == 0 {
					delta := time.Duration([]int{-48, -24, 24, 48}[rng.Intn(4)]) * time.Hour
					changed := c.Validity.FreshnessValidUntil.Add(delta)
					if changed.After(now.Add(24 * time.Hour)) {
						c.Validity.FreshnessValidUntil = &changed
						validityChanged++
					}
				}
				with = append(with, c)
			}
		}
		rng.Shuffle(len(with), func(i, j int) { with[i], with[j] = with[j], with[i] })
		times := []time.Time{now}
		for _, rec := range with {
			times = append(times, rec.ObservedAt)
		}
		for _, at := range times {
			compareCount++
			if got, want := q(with, at), q(rows, at); got != want {
				t.Fatalf("seed %d at %s\nwithout replay: %s\nwith replay: %s", seed, at.Format(time.RFC3339), want, got)
			}
		}
		// A genuinely new failure from another execution must still be observed.
		newSlot := start.AddDate(0, 0, 4).Add(6 * time.Hour)
		newKey := newSlot.Format("20060102T1504Z")
		newAt := start.AddDate(0, 0, 4).Add(7 * time.Hour)
		newFail := researchTestRecord(t, newKey, newSlot, newAt, fmt.Sprintf("new-failure-%d", seed), "failed", "", 0, nil)
		withFailure := append(append([]PipelineJobJudgment(nil), with...), newFail)
		ev := evaluateActiveJob("research_paper_collection", pipelineScheduledJobDefinitions["research_paper_collection"], withFailure, from, newAt, newAt)
		found := false
		for _, slot := range ev.Verdict.Slots {
			if slot.Slot == newKey {
				found = true
				if slot.Verdict != pipelineVerdictExecutionFailed {
					t.Fatalf("seed %d new failure not reflected: %s", seed, slot.Verdict)
				}
			}
		}
		if !found {
			t.Fatalf("seed %d new failure slot absent", seed)
		}
	}
	if validityChanged == 0 {
		t.Fatal("randomized replay test did not exercise validity metadata changes")
	}
	t.Logf("compared %d cutoff states; metadata changes %d", compareCount, validityChanged)
}
