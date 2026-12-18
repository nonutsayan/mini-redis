package aof

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"mini-redis/internal/resp"
	"mini-redis/internal/server"
	"mini-redis/internal/store"
)

func TestAOFAppendAndCrashRecoveryReplay(t *testing.T) {
	aofPath := filepath.Join(t.TempDir(), "appendonly.aof")

	// Simulate first server boot and writes.
	log1, err := Open(aofPath, SyncAlways)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	st1 := store.New(store.Config{SweepInterval: time.Hour})
	r1 := server.NewRouter(st1)
	r1.SetWriteHook(func(args []string) {
		if err := log1.Append(args); err != nil {
			t.Errorf("AOF append failed: %v", err)
		}
	})

	r1.Execute([]string{"SET", "user:1", "Anisa"})
	r1.Execute([]string{"SET", "session", "alive", "EX", "60"})
	r1.Execute([]string{"SET", "temp", "gone"})
	r1.Execute([]string{"DEL", "temp"})
	r1.Execute([]string{"INCR", "visits"})
	r1.Execute([]string{"INCRBY", "visits", "9"})

	if err := log1.Close(); err != nil {
		t.Fatalf("log1 Close failed: %v", err)
	}
	st1.Close()

	// Simulate server restart into a brand-new empty Store.
	log2, err := Open(aofPath, SyncAlways)
	if err != nil {
		t.Fatalf("Open after restart failed: %v", err)
	}
	defer log2.Close()

	st2 := store.New(store.Config{SweepInterval: time.Hour})
	defer st2.Close()
	r2 := server.NewRouter(st2)

	replayed, err := log2.Load(func(args []string) error {
		res := r2.Execute(args)
		if res.Reply.Kind == resp.KindError {
			t.Fatalf("replay command %v failed: %s", args, res.Reply.Str)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if replayed != 6 {
		t.Fatalf("expected 6 replayed commands, got %d", replayed)
	}

	if v, ok := st2.Get("user:1"); !ok || v != "Anisa" {
		t.Fatalf("expected recovered user:1=Anisa, got %q %v", v, ok)
	}
	if _, ok := st2.Get("temp"); ok {
		t.Fatalf("expected deleted key 'temp' to stay deleted after recovery")
	}
	if v, ok := st2.Get("visits"); !ok || v != "10" {
		t.Fatalf("expected visits=10, got %q %v", v, ok)
	}
	if ttl := st2.TTL("session"); ttl <= 0 || ttl > 60 {
		t.Fatalf("expected recovered positive TTL <= 60, got %d", ttl)
	}
}

func TestAOFExpiredEntryNotResurrectedOnRecovery(t *testing.T) {
	aofPath := filepath.Join(t.TempDir(), "expired.aof")

	log1, err := Open(aofPath, SyncAlways)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	// Manually log a SET with PXAT in the past.
	pastMs := "1000"
	if err := log1.Append([]string{"SET", "old_session", "stale", "PXAT", pastMs}); err != nil {
		t.Fatalf("Append failed: %v", err)
	}
	_ = log1.Close()

	log2, err := Open(aofPath, SyncEverySec)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	defer log2.Close()

	st := store.New(store.Config{SweepInterval: time.Hour})
	defer st.Close()
	r := server.NewRouter(st)

	_, err = log2.Load(func(args []string) error {
		r.Execute(args)
		return nil
	})
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}

	if _, ok := st.Get("old_session"); ok {
		t.Fatalf("expected expired AOF key not to be resurrected on startup")
	}
}

func TestAOFCompaction(t *testing.T) {
	aofPath := filepath.Join(t.TempDir(), "compact.aof")

	log1, err := Open(aofPath, SyncAlways)
	if err != nil {
		t.Fatalf("Open failed: %v", err)
	}
	st := store.New(store.Config{SweepInterval: time.Hour})
	defer st.Close()
	r := server.NewRouter(st)
	r.SetWriteHook(func(args []string) { _ = log1.Append(args) })

	for i := 0; i < 50; i++ {
		r.Execute([]string{"INCR", "counter"})
	}
	beforeInfo, err := os.Stat(aofPath)
	if err != nil {
		t.Fatalf("Stat before compact failed: %v", err)
	}

	if err := log1.Compact(st.Keys()); err != nil {
		t.Fatalf("Compact failed: %v", err)
	}
	afterInfo, err := os.Stat(aofPath)
	if err != nil {
		t.Fatalf("Stat after compact failed: %v", err)
	}
	if afterInfo.Size() >= beforeInfo.Size() {
		t.Fatalf("expected compacted AOF (%d bytes) to be smaller than uncompacted (%d bytes)", afterInfo.Size(), beforeInfo.Size())
	}

	// Ensure appending still works after compaction.
	r.Execute([]string{"SET", "after", "ok"})
	_ = log1.Close()

	log2, err := Open(aofPath, SyncNo)
	if err != nil {
		t.Fatalf("Open after compact failed: %v", err)
	}
	defer log2.Close()

	st2 := store.New(store.Config{SweepInterval: time.Hour})
	defer st2.Close()
	r2 := server.NewRouter(st2)
	count, err := log2.Load(func(args []string) error {
		r2.Execute(args)
		return nil
	})
	if err != nil {
		t.Fatalf("Load after compact failed: %v", err)
	}
	if count != 2 {
		t.Fatalf("expected 2 commands after compaction + 1 append, got %d", count)
	}
	if v, _ := st2.Get("counter"); v != "50" {
		t.Fatalf("expected counter=50, got %q", v)
	}
	if v, _ := st2.Get("after"); v != "ok" {
		t.Fatalf("expected after=ok, got %q", v)
	}
}
