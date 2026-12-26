package replication

import (
	"bufio"
	"net"
	"strings"
	"testing"
	"time"

	"mini-redis/internal/resp"
	"mini-redis/internal/server"
	"mini-redis/internal/store"
)

func waitUntil(t *testing.T, timeout time.Duration, cond func() bool, msg string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", msg)
}

func TestReplicationFullSyncLiveStreamAndPartialResync(t *testing.T) {
	primaryStore := store.New(store.Config{SweepInterval: time.Hour})
	defer primaryStore.Close()
	// Seed a key BEFORE replica connects to verify FULLRESYNC snapshot transfer.
	_ = primaryStore.Set("seed:1", "initial", 0)

	broadcaster := NewBroadcaster(primaryStore)
	primaryRouter := server.NewRouter(primaryStore)
	primaryRouter.SetWriteHook(broadcaster.OnWrite)

	primaryTCP := server.NewTCPServer("127.0.0.1:0", primaryRouter)
	primaryTCP.SetStreamHandler("PSYNC", broadcaster.ServeReplica)
	if err := primaryTCP.Listen(); err != nil {
		t.Fatalf("primary Listen failed: %v", err)
	}
	go func() { _ = primaryTCP.Serve() }()
	defer primaryTCP.Close()

	replicaStore := store.New(store.Config{SweepInterval: time.Hour})
	defer replicaStore.Close()

	replicaRouter := server.NewRouter(replicaStore)
	replicaRouter.SetReadOnly(true)
	replicaTCP := server.NewTCPServer("127.0.0.1:0", replicaRouter)
	if err := replicaTCP.Listen(); err != nil {
		t.Fatalf("replica Listen failed: %v", err)
	}
	go func() { _ = replicaTCP.Serve() }()
	defer replicaTCP.Close()

	follower := NewFollower(primaryTCP.Addr(), replicaTCP.Addr(), replicaStore)
	follower.Start()
	defer follower.Close()

	// 1. Verify initial snapshot arrived via FULLRESYNC.
	waitUntil(t, 2*time.Second, func() bool {
		v, ok := replicaStore.Get("seed:1")
		return ok && v == "initial" && follower.Status().State == "ONLINE"
	}, "initial FULLRESYNC")

	// 2. Verify live writes stream from Primary -> Replica.
	primaryRouter.Execute([]string{"SET", "user:1", "Anisa", "EX", "30"})
	primaryRouter.Execute([]string{"INCR", "visits"})
	waitUntil(t, 2*time.Second, func() bool {
		v1, ok1 := replicaStore.Get("user:1")
		v2, ok2 := replicaStore.Get("visits")
		return ok1 && v1 == "Anisa" && ok2 && v2 == "1" && follower.Status().Offset == broadcaster.Offset()
	}, "live replication")

	// 3. Verify Read-Only enforcement on Replica TCP socket while reads succeed.
	conn, err := net.Dial("tcp", replicaTCP.Addr())
	if err != nil {
		t.Fatalf("dial replica failed: %v", err)
	}
	defer conn.Close()
	r := bufio.NewReader(conn)
	w := bufio.NewWriter(conn)

	_ = resp.StringArray([]string{"GET", "user:1"}).WriteTo(w)
	_ = w.Flush()
	if reply, err := resp.ReadValue(r); err != nil || reply.Str != "Anisa" {
		t.Fatalf("expected GET user:1 = Anisa on replica, got %+v err=%v", reply, err)
	}

	_ = resp.StringArray([]string{"SET", "illegal", "1"}).WriteTo(w)
	_ = w.Flush()
	if reply, err := resp.ReadValue(r); err != nil || reply.Kind != resp.KindError || !strings.Contains(reply.Str, "READONLY") {
		t.Fatalf("expected READONLY error on replica SET, got %+v err=%v", reply, err)
	}

	// 4. Pause replica, mutate primary while offline, then Resume and verify partial PSYNC (+CONTINUE) catch-up!
	resyncBefore := follower.Status().ResyncCount
	follower.Pause()
	waitUntil(t, time.Second, func() bool {
		return follower.Status().State == "PAUSED"
	}, "replica pause")

	primaryRouter.Execute([]string{"SET", "missed:1", "caught-up"})
	primaryRouter.Execute([]string{"INCRBY", "visits", "4"})
	if _, ok := replicaStore.Get("missed:1"); ok {
		t.Fatalf("replica should not receive writes while paused")
	}

	follower.Resume()
	waitUntil(t, 2*time.Second, func() bool {
		v1, ok1 := replicaStore.Get("missed:1")
		v2, ok2 := replicaStore.Get("visits")
		st := follower.Status()
		return ok1 && v1 == "caught-up" && ok2 && v2 == "5" && st.Offset == broadcaster.Offset() && st.State == "ONLINE"
	}, "partial PSYNC catch-up")

	if follower.Status().ResyncCount != resyncBefore {
		t.Fatalf("expected partial resync (+CONTINUE) without full resync, got resyncCount %d -> %d", resyncBefore, follower.Status().ResyncCount)
	}
}
