package metrics

import (
	"math"
	"sort"
	"sync"
	"time"

	"mini-redis/internal/store"
)

const historyWindow = 60

// Point captures one second of throughput and latency telemetry.
type Point struct {
	Time         string  `json:"time"`
	OpsPerSec    uint64  `json:"ops_per_sec"`
	Errors       uint64  `json:"errors"`
	AvgLatencyMs float64 `json:"avg_latency_ms"`
	P99LatencyMs float64 `json:"p99_latency_ms"`
}

// Snapshot is the complete telemetry payload served to the HTTP API and live SSE stream.
type Snapshot struct {
	UptimeSeconds       int64             `json:"uptime_seconds"`
	TotalCommands       uint64            `json:"total_commands"`
	TotalErrors         uint64            `json:"total_errors"`
	CurrentOpsPerSec    uint64            `json:"current_ops_per_sec"`
	PeakOpsPerSec       uint64            `json:"peak_ops_per_sec"`
	CurrentAvgLatencyMs float64           `json:"current_avg_latency_ms"`
	CurrentP99LatencyMs float64           `json:"current_p99_latency_ms"`
	HitRatePct          float64           `json:"hit_rate_pct"`
	AOFEnabled          bool              `json:"aof_enabled"`
	AOFBytes            int64             `json:"aof_bytes"`
	Store               store.Stats       `json:"store"`
	CommandCounts       map[string]uint64 `json:"command_counts"`
	Series              []Point           `json:"series"`
}

// Collector records command latency/throughput and maintains a rolling 60-second history.
type Collector struct {
	mu            sync.Mutex
	startedAt     time.Time
	totalCommands uint64
	totalErrors   uint64
	peakOps       uint64
	cmdCounts     map[string]uint64

	// Active 1-second bucket rotated into history every tick.
	curOps       uint64
	curErrors    uint64
	curLatencies []time.Duration
	history      []Point

	stopCh    chan struct{}
	doneCh    chan struct{}
	closeOnce sync.Once
}

// NewCollector starts a background 1-second aggregator for rolling throughput and p99 latency.
func NewCollector() *Collector {
	c := &Collector{
		startedAt:    time.Now(),
		cmdCounts:    make(map[string]uint64),
		curLatencies: make([]time.Duration, 0, 256),
		history:      make([]Point, 0, historyWindow),
		stopCh:       make(chan struct{}),
		doneCh:       make(chan struct{}),
	}
	go c.runTicker()
	return c
}

// Close stops the background metrics ticker cleanly.
func (c *Collector) Close() {
	c.closeOnce.Do(func() {
		close(c.stopCh)
		<-c.doneCh
	})
}

// RecordCommand matches server.CommandHook and records one executed command.
func (c *Collector) RecordCommand(cmd string, duration time.Duration, isErr bool) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.totalCommands++
	c.curOps++
	c.cmdCounts[cmd]++
	if isErr {
		c.totalErrors++
		c.curErrors++
	}
	// Cap stored per-second latency samples to bound memory under heavy load.
	if len(c.curLatencies) < 4096 {
		c.curLatencies = append(c.curLatencies, duration)
	}
}

// Snapshot returns an immutable point-in-time view of metrics, store stats, and rolling history.
func (c *Collector) Snapshot(st *store.Store, aofEnabled bool, aofBytes int64) Snapshot {
	storeStats := st.Stats()

	c.mu.Lock()
	totalCmds := c.totalCommands
	totalErrs := c.totalErrors
	peakOps := c.peakOps
	cmdCounts := make(map[string]uint64, len(c.cmdCounts))
	for k, v := range c.cmdCounts {
		cmdCounts[k] = v
	}
	series := make([]Point, len(c.history))
	copy(series, c.history)
	c.mu.Unlock()

	var curOps uint64
	var curAvgMs, curP99Ms float64
	if len(series) > 0 {
		last := series[len(series)-1]
		curOps = last.OpsPerSec
		curAvgMs = last.AvgLatencyMs
		curP99Ms = last.P99LatencyMs
	}

	hitRate := 0.0
	if totalLookups := storeStats.Hits + storeStats.Misses; totalLookups > 0 {
		hitRate = (float64(storeStats.Hits) / float64(totalLookups)) * 100
	}

	return Snapshot{
		UptimeSeconds:       int64(time.Since(c.startedAt).Seconds()),
		TotalCommands:       totalCmds,
		TotalErrors:         totalErrs,
		CurrentOpsPerSec:    curOps,
		PeakOpsPerSec:       peakOps,
		CurrentAvgLatencyMs: curAvgMs,
		CurrentP99LatencyMs: curP99Ms,
		HitRatePct:          hitRate,
		AOFEnabled:          aofEnabled,
		AOFBytes:            aofBytes,
		Store:               storeStats,
		CommandCounts:       cmdCounts,
		Series:              series,
	}
}

func (c *Collector) runTicker() {
	defer close(c.doneCh)
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-c.stopCh:
			return
		case now := <-ticker.C:
			c.rotateBucket(now)
		}
	}
}

func (c *Collector) rotateBucket(now time.Time) {
	c.mu.Lock()
	ops := c.curOps
	errs := c.curErrors
	lats := c.curLatencies

	c.curOps = 0
	c.curErrors = 0
	c.curLatencies = make([]time.Duration, 0, 256)

	if ops > c.peakOps {
		c.peakOps = ops
	}

	avgMs, p99Ms := computeLatencyStats(lats)
	pt := Point{
		Time:         now.Format("15:04:05"),
		OpsPerSec:    ops,
		Errors:       errs,
		AvgLatencyMs: avgMs,
		P99LatencyMs: p99Ms,
	}
	if len(c.history) >= historyWindow {
		copy(c.history, c.history[1:])
		c.history[len(c.history)-1] = pt
	} else {
		c.history = append(c.history, pt)
	}
	c.mu.Unlock()
}

func computeLatencyStats(lats []time.Duration) (avgMs, p99Ms float64) {
	if len(lats) == 0 {
		return 0, 0
	}
	var sum time.Duration
	for _, d := range lats {
		sum += d
	}
	avgMs = (float64(sum) / float64(len(lats))) / float64(time.Millisecond)

	sort.Slice(lats, func(i, j int) bool { return lats[i] < lats[j] })
	idx := int(math.Ceil(0.99*float64(len(lats)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(lats) {
		idx = len(lats) - 1
	}
	p99Ms = float64(lats[idx]) / float64(time.Millisecond)
	return avgMs, p99Ms
}
