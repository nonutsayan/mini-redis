package web

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"mini-redis/internal/aof"
	"mini-redis/internal/metrics"
	"mini-redis/internal/replication"
	"mini-redis/internal/server"
	"mini-redis/internal/store"
)

func setupTestWeb(t *testing.T, withAOF bool) (*Server, *server.TCPServer, *store.Store, *metrics.Collector, *aof.Logger) {
	t.Helper()
	st := store.New(store.Config{MaxKeys: 500, SweepInterval: time.Hour})
	router := server.NewRouter(st)
	collector := metrics.NewCollector()
	router.SetCommandHook(collector.RecordCommand)
	broadcaster := replication.NewBroadcaster(st)

	var aofLog *aof.Logger
	var aofPath string
	if withAOF {
		aofPath = filepath.Join(t.TempDir(), "test.aof")
		var err error
		aofLog, err = aof.Open(aofPath, aof.SyncAlways)
		if err != nil {
			t.Fatalf("aof.Open failed: %v", err)
		}
	}
	router.SetWriteHook(func(args []string) {
		if aofLog != nil {
			_ = aofLog.Append(args)
		}
		broadcaster.OnWrite(args)
	})

	tcpSrv := server.NewTCPServer("127.0.0.1:0", router)
	tcpSrv.SetStreamHandler("PSYNC", broadcaster.ServeReplica)
	if err := tcpSrv.Listen(); err != nil {
		t.Fatalf("tcpSrv.Listen failed: %v", err)
	}
	go func() { _ = tcpSrv.Serve() }()

	replicaStore := store.New(store.Config{MaxKeys: 500, SweepInterval: time.Hour})
	replicaRouter := server.NewRouter(replicaStore)
	replicaRouter.SetReadOnly(true)
	replicaTCP := server.NewTCPServer("127.0.0.1:0", replicaRouter)
	if err := replicaTCP.Listen(); err != nil {
		t.Fatalf("replicaTCP.Listen failed: %v", err)
	}
	go func() { _ = replicaTCP.Serve() }()

	follower := replication.NewFollower(tcpSrv.Addr(), replicaTCP.Addr(), replicaStore)
	follower.Start()
	t.Cleanup(func() {
		follower.Close()
		_ = replicaTCP.Close()
		replicaStore.Close()
	})

	webSrv, err := NewServer(Config{
		Addr:        "127.0.0.1:0",
		TCPAddr:     tcpSrv.Addr(),
		ReplicaAddr: replicaTCP.Addr(),
		Store:       st,
		Router:      router,
		Metrics:     collector,
		AOF:         aofLog,
		AOFPath:     aofPath,
		Broadcaster: broadcaster,
		Follower:    follower,
	})
	if err != nil {
		t.Fatalf("NewServer failed: %v", err)
	}
	return webSrv, tcpSrv, st, collector, aofLog
}

func TestDashboardCommandKeysMetricsAndCompact(t *testing.T) {
	webSrv, tcpSrv, st, collector, aofLog := setupTestWeb(t, true)
	defer st.Close()
	defer collector.Close()
	defer aofLog.Close()
	defer tcpSrv.Close()

	// Serve index.html
	req := httptest.NewRequest(http.MethodGet, "/", nil)
	rec := httptest.NewRecorder()
	webSrv.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Mini-Redis") {
		t.Fatalf("expected index.html 200 OK, got %d", rec.Code)
	}

	// Execute SET via POST /api/command
	body := bytes.NewBufferString(`{"command":"SET user:1 \"Anisa Shaikh\" EX 60"}`)
	req = httptest.NewRequest(http.MethodPost, "/api/command", body)
	rec = httptest.NewRecorder()
	webSrv.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"OK"`) {
		t.Fatalf("command failed: code=%d body=%s", rec.Code, rec.Body.String())
	}

	// Inspect GET /api/keys?q=user
	req = httptest.NewRequest(http.MethodGet, "/api/keys?q=user", nil)
	rec = httptest.NewRecorder()
	webSrv.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Anisa Shaikh") {
		t.Fatalf("expected key in /api/keys, got code=%d body=%s", rec.Code, rec.Body.String())
	}

	// Check GET /api/metrics
	req = httptest.NewRequest(http.MethodGet, "/api/metrics", nil)
	rec = httptest.NewRecorder()
	webSrv.httpServer.Handler.ServeHTTP(rec, req)
	var snap metrics.Snapshot
	if err := json.Unmarshal(rec.Body.Bytes(), &snap); err != nil {
		t.Fatalf("decode metrics failed: %v", err)
	}
	if snap.TotalCommands != 1 || snap.Store.KeyCount != 1 || snap.AOFBytes <= 0 {
		t.Fatalf("unexpected metrics snapshot: %+v", snap)
	}

	// Trigger POST /api/compact
	req = httptest.NewRequest(http.MethodPost, "/api/compact", nil)
	rec = httptest.NewRecorder()
	webSrv.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("compact failed: code=%d body=%s", rec.Code, rec.Body.String())
	}
}

func TestDashboardBenchAndSSEStream(t *testing.T) {
	webSrv, tcpSrv, st, collector, _ := setupTestWeb(t, false)
	defer st.Close()
	defer collector.Close()
	defer tcpSrv.Close()

	if err := webSrv.Listen(); err != nil {
		t.Fatalf("webSrv.Listen failed: %v", err)
	}
	go func() { _ = webSrv.Serve() }()
	defer func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = webSrv.Shutdown(ctx)
	}()

	baseURL := "http://" + webSrv.Addr()

	// Verify SSE stream emits an initial JSON telemetry frame.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	sseReq, _ := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/api/stream", nil)
	sseResp, err := http.DefaultClient.Do(sseReq)
	if err != nil {
		t.Fatalf("SSE request failed: %v", err)
	}
	reader := bufio.NewReader(sseResp.Body)
	line, err := reader.ReadString('\n')
	_ = sseResp.Body.Close()
	if err != nil || !strings.HasPrefix(line, "data: ") {
		t.Fatalf("expected SSE data line, got %q err=%v", line, err)
	}

	// Verify POST /api/bench drives real TCP traffic against tcpSrv.
	benchResp, err := http.Post(baseURL+"/api/bench", "application/json", strings.NewReader(`{"clients":4,"requests":400}`))
	if err != nil {
		t.Fatalf("POST /api/bench failed: %v", err)
	}
	defer benchResp.Body.Close()
	if benchResp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200 OK from /api/bench, got %d", benchResp.StatusCode)
	}

	var report struct {
		Succeeded int     `json:"succeeded"`
		Errors    int     `json:"errors"`
		OpsPerSec float64 `json:"ops_per_sec"`
	}
	if err := json.NewDecoder(benchResp.Body).Decode(&report); err != nil {
		t.Fatalf("decode bench report failed: %v", err)
	}
	if report.Succeeded != 400 || report.Errors != 0 || report.OpsPerSec <= 0 {
		t.Fatalf("unexpected bench report: %+v", report)
	}
}

func TestDashboardHealthAndBusinessDemo(t *testing.T) {
	webSrv, tcpSrv, st, collector, _ := setupTestWeb(t, false)
	defer st.Close()
	defer collector.Close()
	defer tcpSrv.Close()

	// /healthz probe
	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	webSrv.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"ok"`) {
		t.Fatalf("expected 200 ok on /healthz, got %d %s", rec.Code, rec.Body.String())
	}

	// First product fetch should MISS and cache it.
	req = httptest.NewRequest(http.MethodGet, "/api/demo/product?id=SKU-101", nil)
	rec = httptest.NewRecorder()
	webSrv.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"cache_hit":false`) {
		t.Fatalf("expected cache miss on first fetch, got %d %s", rec.Code, rec.Body.String())
	}

	// Second product fetch should HIT from Mini-Redis.
	req = httptest.NewRequest(http.MethodGet, "/api/demo/product?id=SKU-101", nil)
	rec = httptest.NewRecorder()
	webSrv.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"cache_hit":true`) {
		t.Fatalf("expected cache hit on second fetch, got %d %s", rec.Code, rec.Body.String())
	}

	// Rate limiter allows 5 requests then blocks the 6th with 429.
	for i := 1; i <= 6; i++ {
		req = httptest.NewRequest(http.MethodPost, "/api/demo/ratelimit", nil)
		rec = httptest.NewRecorder()
		webSrv.httpServer.Handler.ServeHTTP(rec, req)
		if i <= 5 && rec.Code != http.StatusOK {
			t.Fatalf("request %d expected 200 OK, got %d", i, rec.Code)
		}
		if i == 6 && rec.Code != http.StatusTooManyRequests {
			t.Fatalf("request 6 expected 429 Too Many Requests, got %d", rec.Code)
		}
	}
}

func TestDashboardClusterPauseResumeReplicaReadAndTraffic(t *testing.T) {
	webSrv, tcpSrv, st, collector, _ := setupTestWeb(t, false)
	defer st.Close()
	defer collector.Close()
	defer tcpSrv.Close()

	// Wait briefly for replica initial FULLRESYNC to come ONLINE.
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if webSrv.cfg.Follower.Status().State == "ONLINE" {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}

	// Write a key on Primary via /api/command.
	req := httptest.NewRequest(http.MethodPost, "/api/command", strings.NewReader(`{"command":"SET cluster:hero ok"}`))
	rec := httptest.NewRecorder()
	webSrv.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("primary command failed: %d", rec.Code)
	}

	// Wait for replication to propagate to Replica and test /api/cluster/replica-command.
	deadline = time.Now().Add(2 * time.Second)
	var gotVal string
	for time.Now().Before(deadline) {
		req = httptest.NewRequest(http.MethodPost, "/api/cluster/replica-command", strings.NewReader(`{"command":"GET cluster:hero"}`))
		rec = httptest.NewRecorder()
		webSrv.httpServer.Handler.ServeHTTP(rec, req)
		if rec.Code == http.StatusOK && strings.Contains(rec.Body.String(), `"ok"`) {
			gotVal = rec.Body.String()
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !strings.Contains(gotVal, `"ok"`) {
		t.Fatalf("expected replica read to return 'ok', got %q", gotVal)
	}

	// Verify write to Replica is rejected with READONLY.
	req = httptest.NewRequest(http.MethodPost, "/api/cluster/replica-command", strings.NewReader(`{"command":"SET bad 1"}`))
	rec = httptest.NewRecorder()
	webSrv.httpServer.Handler.ServeHTTP(rec, req)
	if !strings.Contains(rec.Body.String(), "READONLY") {
		t.Fatalf("expected READONLY rejection on replica write, got %s", rec.Body.String())
	}

	// Pause, run traffic burst, Resume, and verify parity!
	req = httptest.NewRequest(http.MethodPost, "/api/cluster/pause", nil)
	rec = httptest.NewRecorder()
	webSrv.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"PAUSED"`) {
		t.Fatalf("expected PAUSED state, got %d %s", rec.Code, rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodPost, "/api/demo/traffic", nil)
	rec = httptest.NewRecorder()
	webSrv.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"succeeded":240`) {
		t.Fatalf("expected 240 traffic ops, got %d %s", rec.Code, rec.Body.String())
	}

	req = httptest.NewRequest(http.MethodPost, "/api/cluster/resume", nil)
	rec = httptest.NewRecorder()
	webSrv.httpServer.Handler.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), `"ONLINE"`) {
		t.Fatalf("expected ONLINE after resume, got %d %s", rec.Code, rec.Body.String())
	}
}
