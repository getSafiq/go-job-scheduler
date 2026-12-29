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
	loc    *time.Location
	minute map[int]bool
	hour   map[int]bool
	dom    map[int]bool
	month  map[int]bool
	dow    map[int]bool
}

func (c cronSchedule) String() string { return c.raw }

func (c cronSchedule) Next(after time.Time) time.Time {
	// Advance in UTC so skipped and repeated local times follow the clock.
	t := after.UTC().Truncate(time.Minute).Add(time.Minute)
	limit := t.Add(366 * 24 * time.Hour)
	for !t.After(limit) {
		local := t.In(c.loc)
		var minutes int
		switch {
		case !c.month[int(local.Month())] || !c.dom[local.Day()] || !c.dow[int(local.Weekday())]:
			minutes = (24-local.Hour())*60 - local.Minute()
		case !c.hour[local.Hour()]:
			minutes = 60 - local.Minute()
		case !c.minute[local.Minute()]:
			t = t.Add(time.Minute)
			continue
		default:
			return t
		}

		// A change of offset can bring the next local day or hour closer.
		// Recheck the clock at the transition before skipping past it.
		next := t.Add(time.Duration(minutes) * time.Minute)
		if _, end := local.ZoneBounds(); end.After(t) && end.Before(next) {
			next = end.UTC()
		}
		t = next
	}
	return time.Time{}
}

// Parse parses either a standard 5-field cron expression ("m h dom mon dow")
// or a descriptor ("@every 10s", "@hourly", "@daily", "@weekly").
func Parse(spec string) (Schedule, error) {
	return ParseInLocation(spec, time.UTC)
}

// ParseInLocation evaluates cron fields in loc and returns run times in UTC.
// Duration-based @every schedules are independent of the location.
func ParseInLocation(spec string, loc *time.Location) (Schedule, error) {
	if loc == nil {
		return nil, errors.New("missing schedule location")
	}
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
			return ParseInLocation("0 * * * *", loc)
		case trimmed == "@daily" || trimmed == "@midnight":
			return ParseInLocation("0 0 * * *", loc)
		case trimmed == "@weekly":
			return ParseInLocation("0 0 * * 0", loc)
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
		loc:    loc,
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
