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

func TestParseRejectsInvalid(t *testing.T) {
	bad := []string{"", "* * *", "65 * * * *", "@unknown", "@every -1s"}
	for _, spec := range bad {
		if _, err := Parse(spec); err == nil {
			t.Fatalf("expected error for %q", spec)
		}
	}
}
