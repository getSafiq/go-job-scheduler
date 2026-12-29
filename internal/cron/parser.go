package cron

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Schedule computes the next activation time after a given instant.
type Schedule interface {
	Next(after time.Time) time.Time
	String() string
}

type intervalSchedule struct {
	raw      string
	interval time.Duration
}

func (s intervalSchedule) Next(after time.Time) time.Time {
	return after.Add(s.interval)
}

func (s intervalSchedule) String() string { return s.raw }

type cronSchedule struct {
	raw    string
	minute map[int]bool
	hour   map[int]bool
	dom    map[int]bool
	month  map[int]bool
	dow    map[int]bool
}

func (c cronSchedule) String() string { return c.raw }

func (c cronSchedule) Next(after time.Time) time.Time {
	// Advance to the start of the next minute.
	t := after.UTC().Truncate(time.Minute).Add(time.Minute)
	limit := t.Add(366 * 24 * time.Hour)
	for !t.After(limit) {
		if !c.month[int(t.Month())] {
			t = time.Date(t.Year(), t.Month()+1, 1, 0, 0, 0, 0, time.UTC)
			continue
		}
		if !c.dom[t.Day()] || !c.dow[int(t.Weekday())] {
			t = time.Date(t.Year(), t.Month(), t.Day()+1, 0, 0, 0, 0, time.UTC)
			continue
		}
		if !c.hour[t.Hour()] {
			t = time.Date(t.Year(), t.Month(), t.Day(), t.Hour()+1, 0, 0, 0, time.UTC)
			continue
		}
		if !c.minute[t.Minute()] {
			t = t.Add(time.Minute)
			continue
		}
		return t
	}
	return time.Time{}
}

// Parse parses either a standard 5-field cron expression ("m h dom mon dow")
// or a descriptor ("@every 10s", "@hourly", "@daily", "@weekly").
func Parse(spec string) (Schedule, error) {
	trimmed := strings.TrimSpace(spec)
	if trimmed == "" {
		return nil, errors.New("empty schedule expression")
	}

	if strings.HasPrefix(trimmed, "@") {
		switch {
		case strings.HasPrefix(trimmed, "@every "):
			dStr := strings.TrimSpace(strings.TrimPrefix(trimmed, "@every "))
			d, err := time.ParseDuration(dStr)
			if err != nil || d <= 0 {
				return nil, fmt.Errorf("invalid @every duration %q", dStr)
			}
			return intervalSchedule{raw: trimmed, interval: d}, nil
		case trimmed == "@hourly":
			return Parse("0 * * * *")
		case trimmed == "@daily" || trimmed == "@midnight":
			return Parse("0 0 * * *")
		case trimmed == "@weekly":
			return Parse("0 0 * * 0")
		default:
			return nil, fmt.Errorf("unsupported descriptor %q", trimmed)
		}
	}

	fields := strings.Fields(trimmed)
	if len(fields) != 5 {
		return nil, fmt.Errorf("expected 5 cron fields, got %d", len(fields))
	}

	minSet, err := parseField(fields[0], 0, 59)
	if err != nil {
		return nil, fmt.Errorf("minute field: %w", err)
	}
	hourSet, err := parseField(fields[1], 0, 23)
	if err != nil {
		return nil, fmt.Errorf("hour field: %w", err)
	}
	domSet, err := parseField(fields[2], 1, 31)
	if err != nil {
		return nil, fmt.Errorf("day-of-month field: %w", err)
	}
	monSet, err := parseField(fields[3], 1, 12)
	if err != nil {
		return nil, fmt.Errorf("month field: %w", err)
	}
	dowSet, err := parseField(fields[4], 0, 6)
	if err != nil {
		return nil, fmt.Errorf("day-of-week field: %w", err)
	}

	return cronSchedule{
		raw:    trimmed,
		minute: minSet,
		hour:   hourSet,
		dom:    domSet,
		month:  monSet,
		dow:    dowSet,
	}, nil
}

func parseField(expr string, minVal, maxVal int) (map[int]bool, error) {
	out := make(map[int]bool)
	for _, part := range strings.Split(expr, ",") {
		step := 1
		rangePart := part
		if strings.Contains(part, "/") {
			halves := strings.Split(part, "/")
			if len(halves) != 2 {
				return nil, fmt.Errorf("invalid step %q", part)
			}
			rangePart = halves[0]
			s, err := strconv.Atoi(halves[1])
			if err != nil || s <= 0 {
				return nil, fmt.Errorf("invalid step value %q", halves[1])
			}
			step = s
		}

		start, end := minVal, maxVal
		switch {
		case rangePart == "*":
			// full range
		case strings.Contains(rangePart, "-"):
			bounds := strings.Split(rangePart, "-")
			if len(bounds) != 2 {
				return nil, fmt.Errorf("invalid range %q", rangePart)
			}
			a, err1 := strconv.Atoi(bounds[0])
			b, err2 := strconv.Atoi(bounds[1])
			if err1 != nil || err2 != nil || a < minVal || b > maxVal || a > b {
				return nil, fmt.Errorf("range out of bounds %q", rangePart)
			}
			start, end = a, b
		default:
			v, err := strconv.Atoi(rangePart)
			if err != nil || v < minVal || v > maxVal {
				return nil, fmt.Errorf("value out of bounds %q", rangePart)
			}
			start, end = v, v
			if strings.Contains(part, "/") {
				end = maxVal
			}
		}

		for v := start; v <= end; v += step {
			out[v] = true
		}
	}
	if len(out) == 0 {
		return nil, errors.New("field matched no values")
	}
	return out, nil
}
