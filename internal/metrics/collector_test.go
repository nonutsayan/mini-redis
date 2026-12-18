package metrics

import (
	"testing"
	"time"

	"mini-redis/internal/store"
)

func TestCollectorRecordsAndRotatesBuckets(t *testing.T) {
	st := store.New(store.Config{SweepInterval: time.Hour})
	defer st.Close()
	_ = st.Set("k1", "v1", 0)
	_, _ = st.Get("k1")
	_, _ = st.Get("missing")

	c := NewCollector()
	defer c.Close()

	c.RecordCommand("SET", 200*time.Microsecond, false)
	c.RecordCommand("GET", 100*time.Microsecond, false)
	c.RecordCommand("BAD", 500*time.Microsecond, true)

	// Force deterministic bucket rotation instead of sleeping 1s.
	c.rotateBucket(time.Date(2026, 12, 18, 12, 0, 1, 0, time.UTC))

	snap := c.Snapshot(st, true, 128)
	if snap.TotalCommands != 3 || snap.TotalErrors != 1 {
		t.Fatalf("unexpected totals: %+v", snap)
	}
	if snap.CurrentOpsPerSec != 3 || snap.PeakOpsPerSec != 3 {
		t.Fatalf("unexpected ops/sec: %+v", snap)
	}
	if snap.HitRatePct != 50 {
		t.Fatalf("expected 50%% hit rate, got %.2f", snap.HitRatePct)
	}
	if len(snap.Series) != 1 || snap.Series[0].P99LatencyMs <= 0 {
		t.Fatalf("expected 1 series point with positive p99, got %+v", snap.Series)
	}
	if !snap.AOFEnabled || snap.AOFBytes != 128 {
		t.Fatalf("unexpected AOF metadata: %+v", snap)
	}
}

func TestCollectorCapsHistoryWindow(t *testing.T) {
	st := store.New(store.Config{SweepInterval: time.Hour})
	defer st.Close()

	c := NewCollector()
	defer c.Close()

	base := time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)
	for i := 0; i < historyWindow+15; i++ {
		c.RecordCommand("PING", time.Millisecond, false)
		c.rotateBucket(base.Add(time.Duration(i) * time.Second))
	}

	snap := c.Snapshot(st, false, 0)
	if len(snap.Series) != historyWindow {
		t.Fatalf("expected history capped at %d, got %d", historyWindow, len(snap.Series))
	}
}
