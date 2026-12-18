package bench

import (
	"context"
	"testing"
	"time"

	"mini-redis/internal/server"
	"mini-redis/internal/store"
)

func TestBenchmarkRunAgainstTCPServer(t *testing.T) {
	st := store.New(store.Config{MaxKeys: 500, SweepInterval: time.Hour})
	defer st.Close()

	srv := server.NewTCPServer("127.0.0.1:0", server.NewRouter(st))
	if err := srv.Listen(); err != nil {
		t.Fatalf("Listen failed: %v", err)
	}
	go func() { _ = srv.Serve() }()
	defer func() { _ = srv.Close() }()

	report, err := Run(context.Background(), Config{
		Addr:      srv.Addr(),
		Clients:   4,
		Requests:  800,
		ReadRatio: 0.7,
		KeySpace:  200,
		ValueSize: 32,
	})
	if err != nil {
		t.Fatalf("Run failed: %v", err)
	}

	if report.TotalRequests != 800 || report.Succeeded != 800 || report.Errors != 0 {
		t.Fatalf("expected 800 succeeded with 0 errors, got %+v", report)
	}
	if report.OpsPerSec <= 0 || report.P99LatencyMs < report.P50LatencyMs {
		t.Fatalf("invalid throughput/latency stats: %+v", report)
	}
}
