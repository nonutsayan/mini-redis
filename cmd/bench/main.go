package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"time"

	"mini-redis/internal/bench"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:6379", "Target Mini-Redis TCP address")
	clients := flag.Int("clients", 16, "Number of concurrent TCP clients")
	requests := flag.Int("requests", 20000, "Total number of requests to send")
	readRatio := flag.Float64("read-ratio", 0.75, "Fraction of GET requests (0.0 to 1.0)")
	keySpace := flag.Int("keys", 1000, "Number of distinct keys to cycle across")
	valueSize := flag.Int("size", 64, "Value payload size in bytes")
	flag.Parse()

	fmt.Printf("Running Mini-Redis benchmark -> addr=%s clients=%d requests=%d read_ratio=%.2f\n",
		*addr, *clients, *requests, *readRatio)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	report, err := bench.Run(ctx, bench.Config{
		Addr:      *addr,
		Clients:   *clients,
		Requests:  *requests,
		ReadRatio: *readRatio,
		KeySpace:  *keySpace,
		ValueSize: *valueSize,
	})
	if err != nil {
		log.Fatalf("benchmark failed: %v", err)
	}

	fmt.Printf("\n=== Benchmark Report ===\n")
	fmt.Printf("Completed : %d / %d requests (errors: %d)\n", report.Succeeded, report.TotalRequests, report.Errors)
	fmt.Printf("Elapsed   : %.2f ms\n", report.DurationMs)
	fmt.Printf("Throughput: %.0f ops/sec\n", report.OpsPerSec)
	fmt.Printf("Latency   : avg=%.3f ms | p50=%.3f ms | p95=%.3f ms | p99=%.3f ms\n",
		report.AvgLatencyMs, report.P50LatencyMs, report.P95LatencyMs, report.P99LatencyMs)
}
