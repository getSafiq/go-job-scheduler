package lock

import (
	"context"
	"testing"
	"time"
)

func TestMemoryLockAcquireRenewExpireRelease(t *testing.T) {
	now := time.Date(2026, 4, 1, 12, 0, 0, 0, time.UTC)
	l := NewMemoryLock()
	l.now = func() time.Time { return now }
	ctx := context.Background()

	ok, err := l.Acquire(ctx, "node-a", 10*time.Second)
	if err != nil || !ok {
		t.Fatalf("node-a should acquire lock")
	}

	// node-b cannot steal active lease
	ok, _ = l.Acquire(ctx, "node-b", 10*time.Second)
	if ok {
		t.Fatalf("node-b should not acquire active lock")
	}

	// node-a renews
	now = now.Add(6 * time.Second)
	ok, _ = l.Renew(ctx, "node-a", 10*time.Second)
	if !ok {
		t.Fatalf("node-a should renew lease")
	}

	// Advance past renewed lease -> node-b takes over
	now = now.Add(15 * time.Second)
	ok, _ = l.Acquire(ctx, "node-b", 10*time.Second)
	if !ok {
		t.Fatalf("node-b should take over expired lease")
	}

	if err := l.Release(ctx, "node-b"); err != nil {
		t.Fatalf("Release: %v", err)
	}
	holder, _ := l.Holder(ctx)
	if holder != "" {
		t.Fatalf("expected empty holder after release, got %q", holder)
	}
}
