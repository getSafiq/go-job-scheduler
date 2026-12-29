package scheduler

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/getSafiq/go-job-scheduler/internal/lock"
)

func TestRetriesUntilSuccess(t *testing.T) {
	sched := New(Config{NodeID: "test-1"}, lock.NewMemoryLock(), slog.New(slog.NewTextHandler(io.Discard, nil)))

	var calls atomic.Int32
	job, err := sched.AddFuncJob("flaky-job", "@every 1h", 2, 10*time.Millisecond, func(_ context.Context, _ Job) error {
		if calls.Add(1) < 3 {
			return errors.New("temporary failure")
		}
		return nil
	})
	if err != nil {
		t.Fatalf("AddFuncJob: %v", err)
	}

	rec, err := sched.TriggerNow(context.Background(), job.ID)
	if err != nil {
		t.Fatalf("TriggerNow: %v", err)
	}
	if rec.Status != "succeeded" || rec.Attempt != 3 {
		t.Fatalf("expected succeeded on attempt 3, got %+v", rec)
	}
}

func TestLeaderElectionAndFailover(t *testing.T) {
	sharedLock := lock.NewMemoryLock()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))

	s1 := New(Config{NodeID: "node-1", LockTTL: 300 * time.Millisecond, TickInterval: 40 * time.Millisecond}, sharedLock, logger)
	s2 := New(Config{NodeID: "node-2", LockTTL: 300 * time.Millisecond, TickInterval: 40 * time.Millisecond}, sharedLock, logger)

	var s1Runs, s2Runs atomic.Int32
	_, _ = s1.AddFuncJob("heartbeat", "@every 50ms", 0, time.Millisecond, func(_ context.Context, _ Job) error {
		s1Runs.Add(1)
		return nil
	})
	_, _ = s2.AddFuncJob("heartbeat", "@every 50ms", 0, time.Millisecond, func(_ context.Context, _ Job) error {
		s2Runs.Add(1)
		return nil
	})

	ctx1, cancel1 := context.WithCancel(context.Background())
	ctx2, cancel2 := context.WithCancel(context.Background())
	defer cancel2()

	s1.Start(ctx1)
	time.Sleep(80 * time.Millisecond) // let node-1 become leader first
	s2.Start(ctx2)

	time.Sleep(180 * time.Millisecond)
	if s1Runs.Load() == 0 {
		t.Fatalf("expected leader node-1 to execute job")
	}
	if s2Runs.Load() != 0 {
		t.Fatalf("expected standby node-2 not to execute job while node-1 is leader, got %d", s2Runs.Load())
	}

	// Stop node-1 -> releases lock -> node-2 takes over leadership
	cancel1()
	s1.Wait()

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if s2Runs.Load() > 0 {
			cancel2()
			s2.Wait()
			return
		}
		time.Sleep(30 * time.Millisecond)
	}
	cancel2()
	s2.Wait()
	t.Fatalf("expected node-2 to take over leadership and run job after node-1 stopped")
}
