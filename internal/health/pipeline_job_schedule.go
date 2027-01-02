package health

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
	_ "time/tzdata"
)

type pipelineCronSpec struct {
	minutes  [60]bool
	hours    [24]bool
	days     [32]bool
	months   [13]bool
	weekdays [7]bool
	domAny   bool
	dowAny   bool
}

func parsePipelineCron(expr string) (pipelineCronSpec, error) {
	fields := strings.Fields(expr)
	if len(fields) != 5 {
		return pipelineCronSpec{}, pipelineJudgmentInvalid("invalid_cron")
	}
	var spec pipelineCronSpec
	if err := parsePipelineCronField(fields[0], 0, 59, spec.minutes[:]); err != nil {
		return pipelineCronSpec{}, err
	}
	if err := parsePipelineCronField(fields[1], 0, 23, spec.hours[:]); err != nil {
		return pipelineCronSpec{}, err
	}
	if fields[2] == "*" {
		spec.domAny = true
		for i := 1; i <= 31; i++ {
			spec.days[i] = true
		}
	} else {
		if err := parsePipelineCronField(fields[2], 1, 31, spec.days[:]); err != nil {
			return pipelineCronSpec{}, err
		}
	}
	if err := parsePipelineCronField(fields[3], 1, 12, spec.months[:]); err != nil {
		return pipelineCronSpec{}, err
	}
	if fields[4] == "*" {
		spec.dowAny = true
		for i := 0; i < 7; i++ {
			spec.weekdays[i] = true
		}
	} else {
		raw := make([]bool, 8)
		if err := parsePipelineCronField(fields[4], 0, 7, raw); err != nil {
			return pipelineCronSpec{}, err
		}
		for i := 0; i <= 7; i++ {
			if raw[i] {
				spec.weekdays[i%7] = true
			}
		}
	}
	return spec, nil
}

func parsePipelineCronField(field string, min, max int, target []bool) error {
	for _, part := range strings.Split(field, ",") {
		if part == "" {
			return pipelineJudgmentInvalid("invalid_cron")
		}
		step := 1
		rangePart := part
		if idx := strings.IndexByte(part, '/'); idx >= 0 {
			rangePart = part[:idx]
			rawStep := part[idx+1:]
			parsed, err := strconv.Atoi(rawStep)
			if err != nil || parsed <= 0 {
				return pipelineJudgmentInvalid("invalid_cron")
			}
			step = parsed
		}
		var start, end int
		switch {
		case rangePart == "*":
			start, end = min, max
		case strings.Contains(rangePart, "-"):
			bounds := strings.Split(rangePart, "-")
			if len(bounds) != 2 {
				return pipelineJudgmentInvalid("invalid_cron")
			}
			var err error
			start, err = strconv.Atoi(bounds[0])
			if err != nil {
				return pipelineJudgmentInvalid("invalid_cron")
			}
			end, err = strconv.Atoi(bounds[1])
			if err != nil {
				return pipelineJudgmentInvalid("invalid_cron")
			}
		default:
			value, err := strconv.Atoi(rangePart)
			if err != nil {
				return pipelineJudgmentInvalid("invalid_cron")
			}
			start, end = value, value
		}
		if start < min || end > max || start > end {
			return pipelineJudgmentInvalid("invalid_cron")
		}
		for value := start; value <= end; value += step {
			target[value] = true
		}
	}
	return nil
}

func (spec pipelineCronSpec) matches(local time.Time) bool {
	if !spec.minutes[local.Minute()] || !spec.hours[local.Hour()] || !spec.months[int(local.Month())] {
		return false
	}
	return pipelineCronDayMatches(spec, local)
}

func pipelineCronDayMatches(spec pipelineCronSpec, local time.Time) bool {
	domMatch := spec.days[local.Day()]
	dowMatch := spec.weekdays[int(local.Weekday())]
	if spec.domAny && spec.dowAny {
		return true
	}
	if spec.domAny {
		return dowMatch
	}
	if spec.dowAny {
		return domMatch
	}
	return domMatch || dowMatch
}

func pipelineUnknownScheduleCoverage(definition pipelineJobDefinition, from, to time.Time) bool {
	if len(definition.schedules) == 0 {
		return true
	}
	from = from.UTC()
	to = to.UTC()
	if to.Before(from) {
		return true
	}
	periods := append([]pipelineJobSchedulePeriod(nil), definition.schedules...)
	sort.Slice(periods, func(i, j int) bool {
		return periods[i].effectiveFrom.Before(periods[j].effectiveFrom)
	})
	cursor := from
	for _, period := range periods {
		periodEnd := to.Add(time.Minute)
		if period.effectiveTo != nil && period.effectiveTo.UTC().Before(periodEnd) {
			periodEnd = period.effectiveTo.UTC()
		}
		if !periodEnd.After(cursor) {
			continue
		}
		if period.effectiveFrom.UTC().After(cursor) {
			return true
		}
		cursor = periodEnd
		if cursor.After(to) {
			return false
		}
	}
	return !cursor.After(to)
}

func pipelineExpectedSlots(job string, from, to time.Time) ([]time.Time, bool, error) {
	definition, ok := pipelineScheduledJobDefinitions[job]
	if !ok {
		return nil, false, pipelineJudgmentInvalid("unknown_job")
	}
	if from.IsZero() || to.IsZero() || to.Before(from) {
		return nil, false, pipelineJudgmentInvalid("invalid_slot_window")
	}
	unknownCoverage := pipelineUnknownScheduleCoverage(definition, from, to)
	start := from.UTC()
	if start.Second() != 0 || start.Nanosecond() != 0 {
		start = start.Truncate(time.Minute).Add(time.Minute)
	}
	end := to.UTC()
	slots := make([]time.Time, 0, 32)
	seen := make(map[time.Time]bool)
	periods := append([]pipelineJobSchedulePeriod(nil), definition.schedules...)
	sort.Slice(periods, func(i, j int) bool {
		return periods[i].effectiveFrom.Before(periods[j].effectiveFrom)
	})
	for _, period := range periods {
		spec, err := parsePipelineCron(period.cron)
		if err != nil {
			return nil, false, err
		}
		location, err := time.LoadLocation(period.timezone)
		if err != nil {
			return nil, false, fmt.Errorf("load timezone: %w", err)
		}
		periodStart := period.effectiveFrom.UTC()
		if periodStart.Second() != 0 || periodStart.Nanosecond() != 0 {
			periodStart = periodStart.Truncate(time.Minute).Add(time.Minute)
		}
		cursor := start
		if periodStart.After(cursor) {
			cursor = periodStart
		}
		var periodEnd time.Time
		if period.effectiveTo != nil {
			periodEnd = period.effectiveTo.UTC()
		}
		for ; !cursor.After(end); cursor = cursor.Add(time.Minute) {
			if !periodEnd.IsZero() && !cursor.Before(periodEnd) {
				break
			}
			if spec.matches(cursor.In(location)) && !seen[cursor] {
				seen[cursor] = true
				slots = append(slots, cursor)
			}
		}
	}
	sort.Slice(slots, func(i, j int) bool { return slots[i].Before(slots[j]) })
	return slots, unknownCoverage, nil
}

func pipelineSlotKey(t time.Time) string {
	return t.UTC().Format("20060102T1504Z")
}

// pipelineScheduleStartKnown reports whether every pinned schedule period has
// an explicit known start. A job with no schedule or a zero effective start
// has an unknown schedule-history start and must stay fail-closed unknown.
func pipelineScheduleStartKnown(definition pipelineJobDefinition) bool {
	if len(definition.schedules) == 0 {
		return false
	}
	for _, period := range definition.schedules {
		if period.effectiveFrom.IsZero() {
			return false
		}
	}
	return true
}

// pipelineNextExpectedSlot finds the first expected slot at or after from for
// the job's pinned effective schedule periods. It scans minute boundaries like
// pipelineExpectedSlots but stops at the first match, so checking whether the
// first post-start execution has become due does not materialize long ranges.
func pipelineNextExpectedSlot(job string, from time.Time) (time.Time, bool, error) {
	definition, ok := pipelineScheduledJobDefinitions[job]
	if !ok {
		return time.Time{}, false, pipelineJudgmentInvalid("unknown_job")
	}
	if !pipelineScheduleStartKnown(definition) || from.IsZero() {
		return time.Time{}, false, nil
	}
	start := from.UTC()
	if start.Second() != 0 || start.Nanosecond() != 0 {
		start = start.Truncate(time.Minute).Add(time.Minute)
	}
	periods := append([]pipelineJobSchedulePeriod(nil), definition.schedules...)
	sort.Slice(periods, func(i, j int) bool {
		return periods[i].effectiveFrom.Before(periods[j].effectiveFrom)
	})
	for _, period := range periods {
		spec, err := parsePipelineCron(period.cron)
		if err != nil {
			return time.Time{}, false, err
		}
		location, err := time.LoadLocation(period.timezone)
		if err != nil {
			return time.Time{}, false, fmt.Errorf("load timezone: %w", err)
		}
		periodStart := period.effectiveFrom.UTC()
		if periodStart.Second() != 0 || periodStart.Nanosecond() != 0 {
			periodStart = periodStart.Truncate(time.Minute).Add(time.Minute)
		}
		cursor := start
		if periodStart.After(cursor) {
			cursor = periodStart
		}
		var periodEnd time.Time
		if period.effectiveTo != nil {
			periodEnd = period.effectiveTo.UTC()
		}
		if !periodEnd.IsZero() && !cursor.Before(periodEnd) {
			continue
		}
		limit := cursor.Add(400 * 24 * time.Hour)
		if !periodEnd.IsZero() && periodEnd.Before(limit) {
			limit = periodEnd
		}
		if slot, ok := pipelineNextCronSlot(spec, cursor, limit, location); ok {
			return slot, true, nil
		}
	}
	return time.Time{}, false, nil
}

// pipelineNextCronSlot returns the first matching minute in [cursor, limit).
// Fixed-offset pinned zones jump by day/hour/minute fields instead of scanning
// every minute; DST-observing zones keep the minute-by-minute path.
func pipelineNextCronSlot(spec pipelineCronSpec, cursor, limit time.Time, location *time.Location) (time.Time, bool) {
	cursor = cursor.UTC()
	limit = limit.UTC()
	if pipelineLocationObservesDST(location) {
		for ; cursor.Before(limit); cursor = cursor.Add(time.Minute) {
			if spec.matches(cursor.In(location)) {
				return cursor, true
			}
		}
		return time.Time{}, false
	}
	nextBoundary := func(candidate time.Time) time.Time {
		candidate = candidate.UTC()
		if !candidate.After(cursor) {
			return cursor.Add(time.Minute)
		}
		return candidate
	}
	for cursor.Before(limit) {
		local := cursor.In(location)
		year, month, day := local.Date()
		if !spec.months[int(month)] || !pipelineCronDayMatches(spec, local) {
			cursor = nextBoundary(time.Date(year, month, day+1, 0, 0, 0, 0, location))
			continue
		}
		hour := local.Hour()
		if !spec.hours[hour] {
			nextHour := -1
			for candidate := hour + 1; candidate < 24; candidate++ {
				if spec.hours[candidate] {
					nextHour = candidate
					break
				}
			}
			if nextHour < 0 {
				cursor = nextBoundary(time.Date(year, month, day+1, 0, 0, 0, 0, location))
			} else {
				cursor = nextBoundary(time.Date(year, month, day, nextHour, 0, 0, 0, location))
			}
			continue
		}
		minute := local.Minute()
		if !spec.minutes[minute] {
			nextMinute := -1
			for candidate := minute + 1; candidate < 60; candidate++ {
				if spec.minutes[candidate] {
					nextMinute = candidate
					break
				}
			}
			if nextMinute >= 0 {
				cursor = nextBoundary(time.Date(year, month, day, hour, nextMinute, 0, 0, location))
				continue
			}
			nextHour := -1
			for candidate := hour + 1; candidate < 24; candidate++ {
				if spec.hours[candidate] {
					nextHour = candidate
					break
				}
			}
			if nextHour >= 0 {
				cursor = nextBoundary(time.Date(year, month, day, nextHour, 0, 0, 0, location))
			} else {
				cursor = nextBoundary(time.Date(year, month, day+1, 0, 0, 0, 0, location))
			}
			continue
		}
		return cursor, true
	}
	return time.Time{}, false
}

func pipelineLocationObservesDST(location *time.Location) bool {
	if location == nil || location == time.UTC {
		return false
	}
	_, janOffset := time.Date(2024, time.January, 1, 0, 0, 0, 0, location).Zone()
	_, julOffset := time.Date(2024, time.July, 1, 0, 0, 0, 0, location).Zone()
	return janOffset != julOffset
}

// pipelineJobNeedsPriorBaselineSupport reports whether any schedule period can
// place consecutive expected slots more than seven days apart. Day-of-month
// restricted pinned schedules (monthly and month-end jobs) need one targeted
// preceding-slot read; weekday-only and daily schedules stay on the ordinary
// seven-day window plus its loaded coverage margin.
func pipelineJobNeedsPriorBaselineSupport(definition pipelineJobDefinition) bool {
	for _, period := range definition.schedules {
		fields := strings.Fields(period.cron)
		if len(fields) == 5 && fields[2] != "*" {
			return true
		}
	}
	return false
}

// pipelineJobUsesMonthlyDueStatus reports whether a job is driven by a
// day-of-month restricted monthly schedule. Only those long-gap jobs keep the
// latest due slot's outcome valid until the next slot's missing grace deadline;
// daily and weekly jobs keep the rolling seven-day rule unchanged.
func pipelineJobUsesMonthlyDueStatus(definition pipelineJobDefinition) bool {
	return pipelineJobNeedsPriorBaselineSupport(definition)
}

// pipelineLatestDueExpectedSlot returns the most recent expected slot whose
// two-hour missing grace deadline has passed at cutoff. A nil result means the
// job has no deadline-passed slot yet, so callers keep the ordinary window.
func pipelineLatestDueExpectedSlot(job string, definition pipelineJobDefinition, cutoff time.Time) (time.Time, bool, error) {
	if !pipelineJobUsesMonthlyDueStatus(definition) || !pipelineScheduleStartKnown(definition) {
		return time.Time{}, false, nil
	}
	cutoff = cutoff.UTC()
	upper := cutoff.Add(-pipelineJobMissingGrace)
	slot, ok, err := pipelinePreviousExpectedSlot(job, upper.Add(time.Nanosecond))
	if err != nil || !ok {
		return time.Time{}, false, err
	}
	return slot.UTC(), true, nil
}

// pipelinePriorBaselineSupportSlots returns the single expected slot directly
// before the earliest expected slot in the active evaluation window. Only jobs
// with potential gaps longer than the seven-day window use this limited
// support read.
func pipelinePriorBaselineSupportSlots(job string, definition pipelineJobDefinition, windowFrom, expectedFrom, cutoff time.Time) map[string]time.Time {
	if !pipelineJobNeedsPriorBaselineSupport(definition) || !pipelineScheduleStartKnown(definition) {
		return nil
	}
	expectedFrom = expectedFrom.UTC()
	cutoff = cutoff.UTC()
	if cutoff.Before(expectedFrom) {
		return nil
	}
	expectedLower := expectedFrom
	start := definition.historyKnownFrom().UTC()
	if expectedLower.Before(start) {
		expectedLower = start
	}
	if cutoff.Before(expectedLower) {
		return nil
	}
	earliest, ok, err := pipelineNextExpectedSlot(job, expectedLower)
	if err != nil || !ok || earliest.After(cutoff) {
		return nil
	}
	previous, ok, err := pipelinePreviousExpectedSlot(job, earliest)
	if err != nil || !ok || previous.Before(start) {
		return nil
	}
	return map[string]time.Time{pipelineExpectedSlotKey(definition, previous): previous}
}

// pipelinePreviousExpectedSlot returns the latest expected slot strictly before
// before across the job's pinned schedule periods and known history start.
func pipelinePreviousExpectedSlot(job string, before time.Time) (time.Time, bool, error) {
	definition, ok := pipelineScheduledJobDefinitions[job]
	if !ok {
		return time.Time{}, false, pipelineJudgmentInvalid("unknown_job")
	}
	if !pipelineScheduleStartKnown(definition) || before.IsZero() {
		return time.Time{}, false, nil
	}
	before = before.UTC()
	cursor := before.Truncate(time.Minute)
	if cursor.Equal(before) {
		cursor = cursor.Add(-time.Minute)
	}
	start := definition.historyKnownFrom().UTC()
	if cursor.Before(start) {
		return time.Time{}, false, nil
	}
	periods := append([]pipelineJobSchedulePeriod(nil), definition.schedules...)
	sort.SliceStable(periods, func(i, j int) bool {
		return periods[i].effectiveFrom.After(periods[j].effectiveFrom)
	})
	for _, period := range periods {
		spec, err := parsePipelineCron(period.cron)
		if err != nil {
			return time.Time{}, false, err
		}
		location, err := time.LoadLocation(period.timezone)
		if err != nil {
			return time.Time{}, false, fmt.Errorf("load timezone: %w", err)
		}
		periodStart := period.effectiveFrom.UTC()
		if periodStart.Second() != 0 || periodStart.Nanosecond() != 0 {
			periodStart = periodStart.Truncate(time.Minute).Add(time.Minute)
		}
		periodEnd := before
		if period.effectiveTo != nil && period.effectiveTo.UTC().Before(periodEnd) {
			periodEnd = period.effectiveTo.UTC()
		}
		maxAllowed := periodEnd.Truncate(time.Minute)
		if maxAllowed.Equal(periodEnd) {
			maxAllowed = maxAllowed.Add(-time.Minute)
		}
		allowed := cursor
		if allowed.After(maxAllowed) {
			allowed = maxAllowed
		}
		if allowed.Before(periodStart) {
			continue
		}
		limit := allowed.Add(-400 * 24 * time.Hour)
		if limit.Before(periodStart) {
			limit = periodStart
		}
		if slot, ok := pipelinePreviousCronSlot(spec, allowed, limit, location); ok {
			return slot, true, nil
		}
	}
	return time.Time{}, false, nil
}

// pipelinePreviousCronSlot returns the latest matching minute in
// [lowerInclusive, cursor]. Fixed-offset pinned zones jump by local
// day/hour/minute fields; DST-observing zones keep the minute-by-minute path.
func pipelinePreviousCronSlot(spec pipelineCronSpec, cursor, lowerInclusive time.Time, location *time.Location) (time.Time, bool) {
	cursor = cursor.UTC()
	lowerInclusive = lowerInclusive.UTC()
	if cursor.Before(lowerInclusive) {
		return time.Time{}, false
	}
	if pipelineLocationObservesDST(location) {
		for current := cursor; !current.Before(lowerInclusive); current = current.Add(-time.Minute) {
			if spec.matches(current.In(location)) {
				return current, true
			}
		}
		return time.Time{}, false
	}
	stepBack := func(candidate time.Time) time.Time {
		candidate = candidate.UTC()
		if !candidate.Before(cursor) {
			return cursor.Add(-time.Minute)
		}
		return candidate
	}
	previousDayLast := func(year int, month time.Month, day int) time.Time {
		return stepBack(time.Date(year, month, day, 0, 0, 0, 0, location).Add(-time.Minute))
	}
	lastMinute := func() int {
		for minute := 59; minute >= 0; minute-- {
			if spec.minutes[minute] {
				return minute
			}
		}
		return -1
	}
	for !cursor.Before(lowerInclusive) {
		local := cursor.In(location)
		year, month, day := local.Date()
		if !spec.months[int(month)] || !pipelineCronDayMatches(spec, local) {
			cursor = previousDayLast(year, month, day)
			continue
		}
		hour := local.Hour()
		if !spec.hours[hour] {
			previousHour := -1
			for candidate := hour - 1; candidate >= 0; candidate-- {
				if spec.hours[candidate] {
					previousHour = candidate
					break
				}
			}
			if previousHour >= 0 {
				minute := lastMinute()
				if minute < 0 {
					return time.Time{}, false
				}
				cursor = stepBack(time.Date(year, month, day, previousHour, minute, 0, 0, location))
				continue
			}
			cursor = previousDayLast(year, month, day)
			continue
		}
		minute := local.Minute()
		if !spec.minutes[minute] {
			previousMinute := -1
			for candidate := minute - 1; candidate >= 0; candidate-- {
				if spec.minutes[candidate] {
					previousMinute = candidate
					break
				}
			}
			if previousMinute >= 0 {
				cursor = stepBack(time.Date(year, month, day, hour, previousMinute, 0, 0, location))
				continue
			}
			previousHour := -1
			for candidate := hour - 1; candidate >= 0; candidate-- {
				if spec.hours[candidate] {
					previousHour = candidate
					break
				}
			}
			if previousHour >= 0 {
				last := lastMinute()
				if last < 0 {
					return time.Time{}, false
				}
				cursor = stepBack(time.Date(year, month, day, previousHour, last, 0, 0, location))
				continue
			}
			cursor = previousDayLast(year, month, day)
			continue
		}
		return cursor, true
	}
	return time.Time{}, false
}
