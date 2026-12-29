package cron

import (
	"testing"
	"time"
)

func TestParseCronExpressions(t *testing.T) {
	base := time.Date(2026, 3, 15, 10, 12, 30, 0, time.UTC)

	s, err := Parse("*/15 * * * *")
	if err != nil {
		t.Fatalf("Parse */15: %v", err)
	}
	got := s.Next(base)
	want := time.Date(2026, 3, 15, 10, 15, 0, 0, time.UTC)
	if !got.Equal(want) {
		t.Fatalf("got %v, want %v", got, want)
	}

	daily, err := Parse("@daily")
	if err != nil {
		t.Fatalf("Parse @daily: %v", err)
	}
	gotDaily := daily.Next(base)
	wantDaily := time.Date(2026, 3, 16, 0, 0, 0, 0, time.UTC)
	if !gotDaily.Equal(wantDaily) {
		t.Fatalf("@daily got %v, want %v", gotDaily, wantDaily)
	}

	ev, err := Parse("@every 5s")
	if err != nil {
		t.Fatalf("Parse @every: %v", err)
	}
	if !ev.Next(base).Equal(base.Add(5 * time.Second)) {
		t.Fatalf("@every 5s mismatch")
	}
}

func TestNextInLocation(t *testing.T) {
	for _, tc := range []struct {
		zone, spec, after, want string
	}{
		{"Asia/Dhaka", "0 9 * * 1-5", "2026-03-13T04:00:00Z", "2026-03-16T03:00:00Z"},
		{"Asia/Kathmandu", "@daily", "2026-01-01T00:00:00Z", "2026-01-01T18:15:00Z"},
		{"America/New_York", "@weekly", "2026-03-08T04:30:00Z", "2026-03-08T05:00:00Z"},
		// The spring clock skips 02:30. The autumn clock visits 01:30 twice.
		{"America/New_York", "30 2 * * *", "2026-03-08T06:55:00Z", "2026-03-09T06:30:00Z"},
		{"America/New_York", "30 1 * * *", "2026-11-01T05:30:00Z", "2026-11-01T06:30:00Z"},
		{"America/New_York", "@every 1h", "2026-03-08T06:30:15Z", "2026-03-08T07:30:15Z"},
	} {
		t.Run(tc.zone+"/"+tc.spec, func(t *testing.T) {
			loc, err := time.LoadLocation(tc.zone)
			if err != nil {
				t.Fatal(err)
			}
			s, err := ParseInLocation(tc.spec, loc)
			if err != nil {
				t.Fatal(err)
			}
			after, err := time.Parse(time.RFC3339, tc.after)
			if err != nil {
				t.Fatal(err)
			}
			if got := s.Next(after).Format(time.RFC3339); got != tc.want {
				t.Fatalf("after %s got %s, want %s", tc.after, got, tc.want)
			}
		})
	}
}

func TestParseRejectsInvalid(t *testing.T) {
	bad := []string{"", "* * *", "65 * * * *", "@unknown", "@every -1s"}
	for _, spec := range bad {
		if _, err := Parse(spec); err == nil {
			t.Fatalf("expected error for %q", spec)
		}
	}
}
