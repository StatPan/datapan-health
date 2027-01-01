package health

import (
	"fmt"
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

func pipelineExpectedSlots(job string, from, to time.Time) ([]time.Time, error) {
	definition, ok := pipelineScheduledJobDefinitions[job]
	if !ok {
		return nil, pipelineJudgmentInvalid("unknown_job")
	}
	if from.IsZero() || to.IsZero() || to.Before(from) {
		return nil, pipelineJudgmentInvalid("invalid_slot_window")
	}
	spec, err := parsePipelineCron(definition.cron)
	if err != nil {
		return nil, err
	}
	location, err := time.LoadLocation(definition.timezone)
	if err != nil {
		return nil, fmt.Errorf("load timezone: %w", err)
	}
	start := from.UTC()
	if start.Second() != 0 || start.Nanosecond() != 0 {
		start = start.Truncate(time.Minute).Add(time.Minute)
	}
	end := to.UTC()
	slots := make([]time.Time, 0, 32)
	for cursor := start; !cursor.After(end); cursor = cursor.Add(time.Minute) {
		if spec.matches(cursor.In(location)) {
			slots = append(slots, cursor)
		}
	}
	return slots, nil
}

func pipelineSlotKey(t time.Time) string {
	return t.UTC().Format("20060102T1504Z")
}
