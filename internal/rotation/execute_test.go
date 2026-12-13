package rotation

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestSelectResumesAbsoluteCursorAndCapsAtOnePass(t *testing.T) {
	ids := []string{"2", "10", "1", "10"}
	original := slices.Clone(ids)
	first, err := Select(ids, 8, 2, 0)
	if err != nil || !slices.Equal(first, []string{"2", "1"}) {
		t.Fatalf("first = %v, %v", first, err)
	}
	remaining, err := Select(ids, 9, 2, 1)
	if err != nil || !slices.Equal(remaining, []string{"1"}) {
		t.Fatalf("resume = %v, %v", remaining, err)
	}
	last, err := Select(ids, 10, 50, 2)
	if err != nil || !slices.Equal(last, []string{"10"}) {
		t.Fatalf("last = %v, %v", last, err)
	}
	if empty, err := Select(ids, 11, 50, 3); err != nil || len(empty) != 0 {
		t.Fatalf("exhausted = %v, %v", empty, err)
	}
	if !slices.Equal(ids, original) {
		t.Fatal("Select mutated input")
	}
}

func TestSelectReportsCapacitySeparately(t *testing.T) {
	ids := make([]string, 7425)
	for i := range ids {
		ids[i] = strconv.Itoa(i + 10000000)
	}
	for _, tc := range []struct {
		quota, charged, count int
		feasible              bool
	}{{247, 0, 247, false}, {248, 0, 248, true}, {1000, 2, 450, true}} {
		window, err := Select(ids, 7400, tc.quota, tc.charged)
		if err != nil || len(window) != tc.count || window[0] != ids[7400] || window[25] != ids[0] {
			t.Fatalf("window quota %d: %d ids, err %v", tc.quota, len(window), err)
		}
		if Feasible30Days(len(ids), tc.quota) != tc.feasible {
			t.Fatalf("wrong feasibility for quota %d", tc.quota)
		}
	}
	for _, tc := range []struct {
		id             string
		quota, charged int
		cursor         uint64
	}{{"?key=secret", 1, 0, 0}, {"1", 0, 0, 0}, {"1", 5, -1, 0}, {"1", 5, 0, math.MaxUint64}} {
		if _, err := Select([]string{tc.id}, tc.cursor, tc.quota, tc.charged); err == nil || strings.Contains(err.Error(), "secret") {
			t.Fatalf("invalid selection error = %v", err)
		}
	}
}

func TestExecuteAuthorizationGate(t *testing.T) {
	run, err := Execute(nil, nil, math.MaxUint64, 0, -1, nil)
	if err != nil || run.NextCursor != math.MaxUint64 || len(run.Observations) != 0 || run.StopReason != "" {
		t.Fatalf("empty authorization = %+v, %v", run, err)
	}
	good := item("1")
	bad := item("2")
	bad.IdentityKey += "?key=fixture-secret"
	mismatched := item("2")
	mismatched.IdentityKey = good.IdentityKey
	badHash := item("2")
	badHash.ContractBindingSHA256 = "fixture-secret"
	for _, tc := range []struct {
		items          []AuthorizedItem
		quota, charged int
	}{
		{[]AuthorizedItem{good, bad}, 452, 0},
		{[]AuthorizedItem{good, mismatched}, 452, 0},
		{[]AuthorizedItem{good, badHash}, 452, 0},
		{[]AuthorizedItem{good, good}, 452, 0},
		{[]AuthorizedItem{good, item("2")}, 2, 1},
		{[]AuthorizedItem{good}, 0, 0},
		{[]AuthorizedItem{good}, 1, -1},
	} {
		run, err := Execute(t.Context(), tc.items, 8, tc.quota, tc.charged, func(context.Context, AuthorizedItem) (AttemptResult, error) {
			t.Fatal("invalid authorization caused an attempt")
			return AttemptResult{}, nil
		})
		if err == nil || strings.Contains(err.Error(), "fixture-secret") || run.NextCursor != 8 || len(run.Observations) != 0 {
			t.Fatalf("invalid authorization = %+v, %v", run, err)
		}
	}
}

func TestExecuteSerialDeadlineAndPacingAfterCompletion(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		var began []time.Duration
		var active bool
		run, err := Execute(t.Context(), []AuthorizedItem{item("1"), item("2"), item("3")}, 45, 5, 2,
			func(ctx context.Context, a AuthorizedItem) (AttemptResult, error) {
				if active {
					t.Fatal("overlapping attempts")
				}
				active = true
				defer func() { active = false }()
				began = append(began, time.Since(start))
				if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) != 10*time.Second {
					t.Fatalf("wrong attempt deadline %s, %t", deadline, ok)
				}
				switch a.DatasetID {
				case "1":
					time.Sleep(3 * time.Second)
				case "2":
					<-ctx.Done()
					// A callback cannot turn a timed-out call into a success.
				}
				return AttemptResult{HTTPStatus: 200, Outcome: "verified"}, nil
			})
		if err != nil || run.NextCursor != 48 || run.StopReason != "" {
			t.Fatalf("run = %+v, %v", run, err)
		}
		if !slices.Equal(began, []time.Duration{0, 4 * time.Second, 15 * time.Second}) || time.Since(start) != 15*time.Second {
			t.Fatalf("attempts began at %v, elapsed %v", began, time.Since(start))
		}
		for i, want := range []string{"verified", "timeout", "verified"} {
			if obs := run.Observations[i]; obs.Reason != want || !obs.Attempted || obs.ObservedAt == nil || obs.ObservedAt.Location() != time.UTC {
				t.Fatalf("observation %d = %+v", i, obs)
			}
		}
	})
}

func TestExecuteStopsAndHoldsBlockingDataset(t *testing.T) {
	// The body-derived fixtures use the CLI's provider_status fields, including
	// the gateway HTTP 200 envelope from its OpenAPI service response test.
	for _, tc := range []struct {
		name, reason string
		status       int
		providerJSON string
	}{
		{"HTTP throttle", "rate_limited", 429, `{}`},
		{"HTTP access", "credentials", 403, `{}`},
		{"gateway quota", "rate_limited", 200, `{"reason_code":"22","auth_message":"LIMITED_NUMBER_OF_SERVICE_REQUESTS_EXCEEDS_ERROR"}`},
		{"per second code only", "rate_limited", 200, `{"reason_code":"23"}`},
		{"per second name only", "rate_limited", 200, `{"auth_message":"LIMITED_NUMBER_OF_SERVICE_REQUESTS_PER_SECOND_EXCEEDS_ERROR"}`},
		{"gateway unregistered key", "credentials", 200, `{"source":"OpenAPI_ServiceResponse/cmmMsgHeader","reason_code":"30","auth_message":"SERVICE_KEY_IS_NOT_REGISTERED_ERROR"}`},
		{"gateway denied", "credentials", 200, `{"reason_code":"20"}`},
		{"null key", "credentials", 200, `{"auth_message":"SERVICE_KEY_IS_NULL"}`},
		{"null key error", "credentials", 200, `{"auth_message":"SERVICE_KEY_IS_NULL_ERROR"}`},
		{"unregistered key short", "credentials", 200, `{"auth_message":"SERVICE_KEY_IS_NOT_REGISTERED"}`},
		{"access denied short", "credentials", 200, `{"auth_message":"SERVICE_ACCESS_DENIED"}`},
		{"expired key", "credentials", 200, `{"reason_code":"31"}`},
		{"unregistered IP", "credentials", 200, `{"reason_code":"32"}`},
		{"expired key name", "credentials", 200, `{"auth_message":"DEADLINE_HAS_EXPIRED_ERROR"}`},
		{"unregistered IP name", "credentials", 200, `{"auth_message":"UNREGISTERED_IP_ERROR"}`},
		{"gateway quota name only", "rate_limited", 200, `{"auth_message":"LIMITED_NUMBER_OF_SERVICE_REQUESTS_EXCEEDS_ERROR"}`},
		{"gateway denied name only", "credentials", 200, `{"auth_message":"SERVICE_ACCESS_DENIED_ERROR"}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var provider struct {
					ReasonCode  string `json:"reason_code"`
					AuthMessage string `json:"auth_message"`
				}
				if err := json.Unmarshal([]byte(tc.providerJSON), &provider); err != nil {
					t.Fatal(err)
				}
				start := time.Now()
				var called []string
				run, err := Execute(t.Context(), []AuthorizedItem{item("1"), item("2"), item("3")}, 100, 3, 0,
					func(_ context.Context, a AuthorizedItem) (AttemptResult, error) {
						called = append(called, a.DatasetID)
						if a.DatasetID == "1" {
							return AttemptResult{HTTPStatus: 200, Outcome: "verified"}, nil
						}
						return AttemptResult{HTTPStatus: tc.status, ProviderReasonCode: provider.ReasonCode, ProviderAuthMessage: provider.AuthMessage},
							errors.New("https://example.test/api?serviceKey=fixture-secret")
					})
				if err != nil || !slices.Equal(called, []string{"1", "2"}) || run.NextCursor != 101 || run.StopReason != tc.reason || time.Since(start) != AttemptGap {
					t.Fatalf("terminal run = %+v, err %v, called = %v, elapsed = %v", run, err, called, time.Since(start))
				}
				if (tc.reason == "credentials" && run.CredentialsReviewDatasetID != "2") || (tc.reason != "credentials" && run.CredentialsReviewDatasetID != "") {
					t.Fatalf("incorrect credentials review flag: %+v", run)
				}
				blocked, skipped := run.Observations[1], run.Observations[2]
				if !blocked.Attempted || blocked.Status != "failed" || blocked.HTTPStatus != tc.status || blocked.Reason != tc.reason || skipped.Attempted || skipped.Status != "unknown" || skipped.HTTPStatus != 0 || skipped.ObservedAt != nil || skipped.Reason != tc.reason {
					t.Fatalf("attempted and skipped observations = %+v / %+v", blocked, skipped)
				}
				encoded, err := json.Marshal(run)
				if err != nil || strings.Contains(string(encoded), "fixture-secret") || strings.Contains(string(encoded), "example.test") || strings.Contains(string(encoded), "_ERROR") {
					t.Fatalf("leaking run = %s, err %v", encoded, err)
				}
			})
		})
	}
}

func TestExecuteNonterminalFailuresDoNotVerifyOrRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tcs := []struct {
			result AttemptResult
			err    error
			reason string
		}{
			{AttemptResult{HTTPStatus: 200}, nil, "unknown"},
			{AttemptResult{HTTPStatus: 500, Outcome: "verified"}, nil, "unknown"},
			{AttemptResult{HTTPStatus: 200, Outcome: "verified", ProviderReasonCode: "99"}, nil, "unknown"},
			{AttemptResult{HTTPStatus: 200, ProviderReasonCode: "03"}, errors.New("CLI provider error"), "no_data"},
			{AttemptResult{HTTPStatus: 200, ProviderReasonCode: "10"}, errors.New("CLI provider error"), "invalid_parameters"},
			{AttemptResult{HTTPStatus: 200, Outcome: "mismatch"}, nil, "mismatch"},
			{AttemptResult{Outcome: "mismatch"}, nil, "unknown"},
			{AttemptResult{Outcome: "unresponsive"}, nil, "unresponsive"},
			{AttemptResult{HTTPStatus: 200, Outcome: "unresponsive"}, nil, "unknown"},
			{AttemptResult{HTTPStatus: 200, Outcome: "verified"}, errors.New("https://example.test?key=fixture-secret"), "transport"},
			{AttemptResult{HTTPStatus: 200, Outcome: "verified", ProviderAuthMessage: "fixture-secret"}, nil, "unknown"},
			{AttemptResult{HTTPStatus: 200, Outcome: "verified"}, nil, "verified"},
		}
		items := make([]AuthorizedItem, len(tcs))
		for i := range items {
			items[i] = item(strconv.Itoa(i + 1))
		}
		calls := 0
		run, err := Execute(t.Context(), items, 900, 452, 0, func(_ context.Context, a AuthorizedItem) (AttemptResult, error) {
			if calls >= len(items) || items[calls] != a {
				t.Fatal("unexpected retry or order")
			}
			tc := tcs[calls]
			calls++
			return tc.result, tc.err
		})
		if err != nil || calls != len(tcs) || run.NextCursor != 900+uint64(len(tcs)) || run.StopReason != "" {
			t.Fatalf("calls %d, run = %+v, %v", calls, run, err)
		}
		for i, tc := range tcs {
			if obs := run.Observations[i]; obs.Reason != tc.reason || !obs.Attempted || (obs.Status == "verified") != (tc.reason == "verified") {
				t.Fatalf("observation %d = %+v, want %q", i, obs, tc.reason)
			}
		}
		data, err := json.Marshal(run)
		if err != nil || strings.Contains(string(data), "fixture-secret") || strings.Contains(string(data), "example.test") {
			t.Fatalf("leaking run = %s, err %v", data, err)
		}
	})
}

func TestExecuteCancellationAndNoIssuedAttempt(t *testing.T) {
	t.Run("canceled during gap", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 500*time.Millisecond)
			defer cancel()
			run, err := Execute(ctx, []AuthorizedItem{item("1"), item("2")}, 25, 2, 0,
				func(_ context.Context, a AuthorizedItem) (AttemptResult, error) {
					if a.DatasetID != "1" {
						t.Fatal("second call after cancellation")
					}
					return AttemptResult{HTTPStatus: 200, Outcome: "verified"}, nil
				})
			if err != nil || run.NextCursor != 26 || run.StopReason != "canceled" || run.Observations[1].Attempted {
				t.Fatalf("canceled run = %+v, %v", run, err)
			}
		})
	})
	t.Run("callback did not issue", func(t *testing.T) {
		calls := 0
		run, err := Execute(t.Context(), []AuthorizedItem{item("1"), item("2")}, 25, 2, 0,
			func(context.Context, AuthorizedItem) (AttemptResult, error) {
				calls++
				return AttemptResult{NotAttempted: true}, errors.New("private preflight failure")
			})
		if err != nil || calls != 1 || run.NextCursor != 25 || run.StopReason != "not_attempted" || run.Observations[0].Attempted || run.Observations[1].Attempted {
			t.Fatalf("unissued run = %+v, %v", run, err)
		}
	})
}

func item(id string) AuthorizedItem {
	return AuthorizedItem{
		DatasetID: id, OperationID: strings.Repeat("a", 64), IdentityKey: "data_go_kr:" + id + ":1",
		ContractBindingSHA256: strings.Repeat("b", 64),
	}
}

func TestCredentialsBeforeRequestRetainsServiceWithoutCharge(t *testing.T) {
	calls := 0
	run, err := Execute(t.Context(), []AuthorizedItem{item("1"), item("2")}, 42, 2, 0, func(context.Context, AuthorizedItem) (AttemptResult, error) {
		calls++
		return AttemptResult{NotAttempted: true, Outcome: "credentials"}, errors.New("private preflight error")
	})
	if err != nil || calls != 1 || run.NextCursor != 42 || run.StopReason != "credentials" || run.CredentialsReviewDatasetID != "1" || len(run.Observations) != 2 {
		t.Fatalf("preflight stop: %+v, %v", run, err)
	}
	for _, obs := range run.Observations {
		if obs.Attempted || obs.ObservedAt != nil || obs.HTTPStatus != 0 || obs.Status != "unknown" || obs.Reason != "credentials" {
			t.Fatalf("unexpected charge or response: %+v", obs)
		}
	}
}
