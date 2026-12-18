package bench

import (
	"bufio"
	"context"
	"fmt"
	"math"
	"math/rand"
	"net"
	"sort"
	"strings"
	"sync"
	"time"

	"mini-redis/internal/resp"
)

// Config controls concurrency, workload mix, and payload size for a TCP benchmark run.
type Config struct {
	Addr      string        `json:"addr"`
	Clients   int           `json:"clients"`
	Requests  int           `json:"requests"`
	ReadRatio float64       `json:"read_ratio"`
	KeySpace  int           `json:"key_space"`
	ValueSize int           `json:"value_size"`
	Timeout   time.Duration `json:"-"`
}

// Report summarizes throughput and percentile latencies from a completed benchmark run.
type Report struct {
	TotalRequests int     `json:"total_requests"`
	Succeeded     int     `json:"succeeded"`
	Errors        int     `json:"errors"`
	DurationMs    float64 `json:"duration_ms"`
	OpsPerSec     float64 `json:"ops_per_sec"`
	AvgLatencyMs  float64 `json:"avg_latency_ms"`
	P50LatencyMs  float64 `json:"p50_latency_ms"`
	P95LatencyMs  float64 `json:"p95_latency_ms"`
	P99LatencyMs  float64 `json:"p99_latency_ms"`
}

// Run executes Requests across Clients concurrent TCP connections and computes throughput + latencies.
func Run(ctx context.Context, cfg Config) (Report, error) {
	cfg = normalizeConfig(cfg)
	payload := strings.Repeat("x", cfg.ValueSize)

	workerLatencies := make([][]time.Duration, cfg.Clients)
	workerErrors := make([]int, cfg.Clients)
	workerCounts := distributeRequests(cfg.Requests, cfg.Clients)

	start := time.Now()
	var wg sync.WaitGroup
	for wID := 0; wID < cfg.Clients; wID++ {
		count := workerCounts[wID]
		if count == 0 {
			continue
		}
		wg.Add(1)
		go func(id, n int) {
			defer wg.Done()
			lats, errs := runWorker(ctx, cfg, id, n, payload)
			workerLatencies[id] = lats
			workerErrors[id] = errs
		}(wID, count)
	}
	wg.Wait()
	elapsed := time.Since(start)

	allLatencies := make([]time.Duration, 0, cfg.Requests)
	totalErrors := 0
	var sumLatency time.Duration
	for i := 0; i < cfg.Clients; i++ {
		totalErrors += workerErrors[i]
		for _, d := range workerLatencies[i] {
			sumLatency += d
			allLatencies = append(allLatencies, d)
		}
	}

	sort.Slice(allLatencies, func(i, j int) bool { return allLatencies[i] < allLatencies[j] })
	succeeded := len(allLatencies)
	durationSec := elapsed.Seconds()
	opsPerSec := 0.0
	if durationSec > 0 {
		opsPerSec = float64(succeeded) / durationSec
	}
	avgMs := 0.0
	if succeeded > 0 {
		avgMs = (float64(sumLatency) / float64(succeeded)) / float64(time.Millisecond)
	}

	return Report{
		TotalRequests: cfg.Requests,
		Succeeded:     succeeded,
		Errors:        totalErrors,
		DurationMs:    elapsed.Seconds() * 1000,
		OpsPerSec:     opsPerSec,
		AvgLatencyMs:  avgMs,
		P50LatencyMs:  percentileMs(allLatencies, 0.50),
		P95LatencyMs:  percentileMs(allLatencies, 0.95),
		P99LatencyMs:  percentileMs(allLatencies, 0.99),
	}, nil
}

func runWorker(ctx context.Context, cfg Config, workerID, n int, payload string) ([]time.Duration, int) {
	dialer := net.Dialer{Timeout: cfg.Timeout}
	conn, err := dialer.DialContext(ctx, "tcp", cfg.Addr)
	if err != nil {
		return nil, n
	}
	defer conn.Close()

	reader := bufio.NewReader(conn)
	writer := bufio.NewWriter(conn)
	rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(workerID)*10007))

	latencies := make([]time.Duration, 0, n)
	errCount := 0

	for i := 0; i < n; i++ {
		if ctx.Err() != nil {
			errCount += n - i
			break
		}

		key := fmt.Sprintf("bench:%d", rng.Intn(cfg.KeySpace))
		var cmd []string
		if rng.Float64() < cfg.ReadRatio {
			cmd = []string{"GET", key}
		} else {
			cmd = []string{"SET", key, payload}
		}

		opStart := time.Now()
		_ = conn.SetDeadline(opStart.Add(cfg.Timeout))
		if err := resp.StringArray(cmd).WriteTo(writer); err != nil {
			errCount++
			continue
		}
		if err := writer.Flush(); err != nil {
			errCount++
			continue
		}
		reply, err := resp.ReadValue(reader)
		if err != nil || reply.Kind == resp.KindError {
			errCount++
			continue
		}
		latencies = append(latencies, time.Since(opStart))
	}

	return latencies, errCount
}

func normalizeConfig(cfg Config) Config {
	if cfg.Addr == "" {
		cfg.Addr = "127.0.0.1:6379"
	}
	if cfg.Clients <= 0 {
		cfg.Clients = 16
	}
	if cfg.Requests <= 0 {
		cfg.Requests = 10000
	}
	if cfg.ReadRatio < 0 {
		cfg.ReadRatio = 0
	}
	if cfg.ReadRatio > 1 {
		cfg.ReadRatio = 1
	}
	if cfg.KeySpace <= 0 {
		cfg.KeySpace = 1000
	}
	if cfg.ValueSize <= 0 {
		cfg.ValueSize = 64
	}
	if cfg.Timeout <= 0 {
		cfg.Timeout = 10 * time.Second
	}
	return cfg
}

func distributeRequests(total, workers int) []int {
	counts := make([]int, workers)
	base := total / workers
	rem := total % workers
	for i := 0; i < workers; i++ {
		counts[i] = base
		if i < rem {
			counts[i]++
		}
	}
	return counts
}

func percentileMs(sorted []time.Duration, p float64) float64 {
	if len(sorted) == 0 {
		return 0
	}
	idx := int(math.Ceil(p*float64(len(sorted)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sorted) {
		idx = len(sorted) - 1
	}
	return float64(sorted[idx]) / float64(time.Millisecond)
}
