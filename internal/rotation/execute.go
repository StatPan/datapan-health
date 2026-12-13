// Package rotation selects and observes a bounded, preauthorized dataset rotation.
package rotation

import (
	"context"
	"errors"
	"math"
	"net/http"
	"slices"
	"strings"
	"time"
)

const (
	DailyTarget  = 452
	CoverageDays = 30
	AttemptLimit = 10 * time.Second
	AttemptGap   = time.Second
)

// Feasible30Days reports capacity at a constant daily quota, not observed
// coverage. A rate limit, incomplete authorization, or interruption can reduce
// actual coverage even when the allocation is feasible.
func Feasible30Days(population, dailyQuota int) bool {
	return population >= 0 && dailyQuota > 0 && population <= CoverageDays*min(DailyTarget, dailyQuota)
}

// Select returns a deterministic slice of the lexically sorted, unique numeric
// dataset IDs. Use the same pinned set throughout the day and count earlier
// attempts in charged; at most one pass is available in that day. After a
// credential or rate-limit stop, do not resume the run with its held cursor.
func Select(ids []string, cursor uint64, dailyQuota, charged int) ([]string, error) {
	if dailyQuota <= 0 || charged < 0 {
		return nil, errors.New("rotation requires positive quota and nonnegative charged attempts")
	}
	ordered := slices.Clone(ids)
	for _, id := range ordered {
		if !digits(id) {
			return nil, errors.New("rotation dataset ID must be numeric")
		}
	}
	slices.Sort(ordered)
	ordered = slices.Compact(ordered)
	count := min(DailyTarget, dailyQuota, len(ordered)) - charged
	if count <= 0 {
		return nil, nil
	}
	if uint64(count) > math.MaxUint64-cursor {
		return nil, errors.New("rotation cursor would overflow")
	}
	selected := make([]string, 0, count)
	for offset := range count {
		selected = append(selected, ordered[(cursor+uint64(offset))%uint64(len(ordered))])
	}
	return selected, nil
}

// AuthorizedItem is a Registry binding already approved for the observation
// service. Supplying one asserts prior Infra-confirmed authorization; the engine
// cannot establish approval, entitlement, or usable credentials.
type AuthorizedItem struct {
	DatasetID             string
	OperationID           string
	IdentityKey           string
	ContractBindingSHA256 string
}

// AttemptFunc must issue at most one attempt (no retries or redirects), return
// only after it finishes, and honor context cancellation and its deadline. It
// must not spawn detached requests. If it did not issue an attempt, it must
// return NotAttempted=true. Execute does not implement an HTTP adapter.
type AttemptFunc func(context.Context, AuthorizedItem) (AttemptResult, error)

type AttemptResult struct {
	HTTPStatus   int
	Outcome      string // "verified" requires explicit semantic verification by the callback.
	NotAttempted bool

	// Optional parsed data.go.kr CLI provider_status fields, never emitted in
	// observations. No body, request URL, or credential is needed by this engine.
	ProviderReasonCode  string
	ProviderAuthMessage string
}

type Observation struct {
	DatasetID             string     `json:"dataset_id"`
	OperationID           string     `json:"operation_id"`
	IdentityKey           string     `json:"identity_key"`
	ContractBindingSHA256 string     `json:"contract_binding_sha256"`
	Attempted             bool       `json:"attempted"`
	HTTPStatus            int        `json:"http_status"`
	Status                string     `json:"status"`
	Reason                string     `json:"reason"`
	ObservedAt            *time.Time `json:"observed_at,omitempty"`
}

type Execution struct {
	NextCursor                 uint64        `json:"next_cursor"`
	StopReason                 string        `json:"stop_reason,omitempty"`
	CredentialsReviewDatasetID string        `json:"credentials_review_dataset_id,omitempty"`
	Observations               []Observation `json:"observations"`
}

// Execute takes only ordered, preauthorized selected items. An empty set is a
// no-op. The caller is responsible for persisting charges (count Attempted,
// not cursor changes), enforcing daily quota across runs, and coordinating
// execution so another run cannot overlap or bypass pacing/terminal stops.
// Failed observations never preserve callback error text or provider prose.
func Execute(ctx context.Context, items []AuthorizedItem, cursor uint64, dailyQuota, charged int, attempt AttemptFunc) (Execution, error) {
	run := Execution{NextCursor: cursor}
	if len(items) == 0 {
		return run, nil
	}
	if ctx == nil || attempt == nil || dailyQuota <= 0 || charged < 0 ||
		len(items) > min(DailyTarget, dailyQuota)-charged || uint64(len(items)) > math.MaxUint64-cursor {
		return run, errors.New("invalid rotation execution configuration")
	}
	// Validate the entire authorization set before the first attempt. A private
	// snapshot also prevents the callback from replacing later authorizations.
	items = slices.Clone(items)
	seen := make(map[string]struct{}, len(items))
	for _, item := range items {
		prefix := "data_go_kr:" + item.DatasetID + ":"
		seq, matches := strings.CutPrefix(item.IdentityKey, prefix)
		if !digits(item.DatasetID) || !matches || !digits(seq) ||
			!sha256Hex(item.OperationID) || !sha256Hex(item.ContractBindingSHA256) {
			return run, errors.New("invalid rotation authorization binding")
		}
		if _, duplicate := seen[item.DatasetID]; duplicate {
			return run, errors.New("duplicate dataset in rotation authorization set")
		}
		seen[item.DatasetID] = struct{}{}
	}

	run.Observations = make([]Observation, 0, len(items))
	var completed time.Time
	for _, item := range items {
		obs := Observation{
			DatasetID: item.DatasetID, OperationID: item.OperationID,
			IdentityKey: item.IdentityKey, ContractBindingSHA256: item.ContractBindingSHA256,
			Status: "unknown",
		}
		if run.StopReason == "" && !readyForAttempt(ctx, completed) {
			run.StopReason = "canceled"
		}
		if run.StopReason != "" {
			obs.Reason = run.StopReason
			run.Observations = append(run.Observations, obs)
			continue
		}
		callCtx, cancel := context.WithTimeout(ctx, AttemptLimit)
		// A parent cancellation can race with the pacing check above.
		if callCtx.Err() != nil {
			cancel()
			run.StopReason = "canceled"
			obs.Reason = run.StopReason
			run.Observations = append(run.Observations, obs)
			continue
		}
		result, err := attempt(callCtx, item)
		completed = time.Now()
		callErr := callCtx.Err()
		if deadline, _ := callCtx.Deadline(); !completed.Before(deadline) {
			callErr = context.DeadlineExceeded
		}
		cancel()
		if result.NotAttempted {
			run.StopReason = "not_attempted"
			if result.Outcome == "credentials" {
				run.StopReason = "credentials"
				run.CredentialsReviewDatasetID = item.DatasetID
			} else if ctx.Err() != nil {
				run.StopReason = "canceled"
			}
			obs.Reason = run.StopReason
		} else {
			obs.Attempted = true
			observedAt := completed.UTC()
			obs.ObservedAt = &observedAt
			if result.HTTPStatus >= 100 && result.HTTPStatus <= 599 {
				obs.HTTPStatus = result.HTTPStatus
			}
			obs.Status, obs.Reason = classify(result, err, callErr)
			switch obs.Reason {
			case "rate_limited", "credentials":
				// Leave the cursor on the blocking item. Its attempt still
				// counts against the day's charge and must not be retried here.
				run.StopReason = obs.Reason
				if obs.Reason == "credentials" {
					run.CredentialsReviewDatasetID = item.DatasetID
				}
			default:
				run.NextCursor++
				if obs.Reason == "canceled" || ctx.Err() != nil {
					run.StopReason = "canceled"
				}
			}
		}
		run.Observations = append(run.Observations, obs)
	}
	return run, nil
}

func readyForAttempt(ctx context.Context, completed time.Time) bool {
	if !completed.IsZero() {
		if wait := time.Until(completed.Add(AttemptGap)); wait > 0 {
			timer := time.NewTimer(wait)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return false
			case <-timer.C:
			}
		}
	}
	return ctx.Err() == nil
}

func classify(result AttemptResult, err, callErr error) (status, reason string) {
	auth := strings.TrimSuffix(result.ProviderAuthMessage, "_ERROR")
	// Quota and access failures take precedence over generic callback errors:
	// data.go.kr can report these as an HTTP 200 gateway response.
	switch {
	case result.HTTPStatus == http.StatusTooManyRequests, result.Outcome == "rate_limited",
		result.ProviderReasonCode == "22", result.ProviderReasonCode == "23",
		auth == "LIMITED_NUMBER_OF_SERVICE_REQUESTS_EXCEEDS",
		auth == "LIMITED_NUMBER_OF_SERVICE_REQUESTS_PER_SECOND_EXCEEDS":
		return "failed", "rate_limited"
	case result.HTTPStatus == http.StatusUnauthorized, result.HTTPStatus == http.StatusForbidden, result.Outcome == "credentials",
		result.ProviderReasonCode == "20", result.ProviderReasonCode == "30",
		result.ProviderReasonCode == "31", result.ProviderReasonCode == "32",
		auth == "DEADLINE_HAS_EXPIRED", auth == "UNREGISTERED_IP", auth == "SERVICE_KEY_IS_NULL",
		auth == "SERVICE_ACCESS_DENIED", auth == "SERVICE_KEY_IS_NOT_REGISTERED":
		return "failed", "credentials"
	case errors.Is(callErr, context.DeadlineExceeded), errors.Is(err, context.DeadlineExceeded), result.Outcome == "timeout":
		return "failed", "timeout"
	case callErr != nil, errors.Is(err, context.Canceled):
		return "unknown", "canceled"
	case result.ProviderReasonCode == "03", result.Outcome == "no_data":
		return "failed", "no_data"
	case result.ProviderReasonCode == "10", result.Outcome == "invalid_parameters":
		return "failed", "invalid_parameters"
	case err != nil, result.Outcome == "transport":
		return "failed", "transport"
	case result.Outcome == "mismatch" && result.HTTPStatus >= 100 && result.HTTPStatus <= 599:
		return "failed", "mismatch"
	case result.Outcome == "unresponsive" && result.HTTPStatus == 0:
		return "failed", "unresponsive"
	case result.Outcome == "verified" && result.HTTPStatus >= 200 && result.HTTPStatus < 300 &&
		(result.ProviderReasonCode == "" || result.ProviderReasonCode == "00") && result.ProviderAuthMessage == "":
		return "verified", "verified"
	default:
		return "unknown", "unknown"
	}
}

func digits(s string) bool {
	return s != "" && strings.IndexFunc(s, func(r rune) bool { return r < '0' || r > '9' }) == -1
}

func sha256Hex(s string) bool {
	return len(s) == 64 && strings.IndexFunc(s, func(r rune) bool {
		return (r < '0' || r > '9') && (r < 'a' || r > 'f')
	}) == -1
}
