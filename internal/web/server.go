package web

import (
	"bufio"
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"mini-redis/internal/aof"
	"mini-redis/internal/bench"
	"mini-redis/internal/metrics"
	"mini-redis/internal/replication"
	"mini-redis/internal/resp"
	"mini-redis/internal/server"
	"mini-redis/internal/store"
)

//go:embed static/*
var staticFS embed.FS

// Config wires all Mini-Redis subsystems into the HTTP observability server.
type Config struct {
	Addr        string
	TCPAddr     string
	ReplicaAddr string
	Store       *store.Store
	Router      *server.Router
	Metrics     *metrics.Collector
	AOF         *aof.Logger
	AOFPath     string
	Broadcaster *replication.Broadcaster
	Follower    *replication.Follower
}

// ClusterStatus summarizes live Primary -> Replica TCP replication state.
type ClusterStatus struct {
	Enabled           bool                `json:"enabled"`
	PrimaryAddr       string              `json:"primary_addr"`
	PrimaryOffset     uint64              `json:"primary_offset"`
	PrimaryKeys       int                 `json:"primary_keys"`
	ConnectedReplicas int                 `json:"connected_replicas"`
	Replica           *replication.Status `json:"replica,omitempty"`
}

// Server serves the embedded observability dashboard, REST endpoints, and live SSE stream.
type Server struct {
	cfg          Config
	httpServer   *http.Server
	ln           net.Listener
	mu           sync.Mutex
	benchRunning atomic.Bool
}

// NewServer builds the HTTP router and embedded static file handler.
func NewServer(cfg Config) (*Server, error) {
	subFS, err := fs.Sub(staticFS, "static")
	if err != nil {
		return nil, err
	}

	s := &Server{cfg: cfg}
	mux := http.NewServeMux()
	mux.Handle("/", http.FileServer(http.FS(subFS)))
	mux.HandleFunc("/healthz", s.handleHealth)
	mux.HandleFunc("/api/metrics", s.handleMetrics)
	mux.HandleFunc("/api/stream", s.handleStream)
	mux.HandleFunc("/api/keys", s.handleKeys)
	mux.HandleFunc("/api/command", s.handleCommand)
	mux.HandleFunc("/api/bench", s.handleBench)
	mux.HandleFunc("/api/compact", s.handleCompact)
	mux.HandleFunc("/api/demo/product", s.handleDemoProduct)
	mux.HandleFunc("/api/demo/ratelimit", s.handleDemoRateLimit)
	mux.HandleFunc("/api/demo/traffic", s.handleDemoTraffic)
	mux.HandleFunc("/api/cluster", s.handleCluster)
	mux.HandleFunc("/api/cluster/pause", s.handleClusterPause)
	mux.HandleFunc("/api/cluster/resume", s.handleClusterResume)
	mux.HandleFunc("/api/cluster/replica-command", s.handleReplicaCommand)

	s.httpServer = &http.Server{
		Addr:              cfg.Addr,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	return s, nil
}

// Listen binds the HTTP listener so Addr() is immediately known.
func (s *Server) Listen() error {
	ln, err := net.Listen("tcp", s.cfg.Addr)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.ln = ln
	s.mu.Unlock()
	return nil
}

// Serve runs the HTTP accept loop until Shutdown is called.
func (s *Server) Serve() error {
	s.mu.Lock()
	ln := s.ln
	s.mu.Unlock()
	if ln == nil {
		return errors.New("http server not listening")
	}
	err := s.httpServer.Serve(ln)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// Addr returns the bound HTTP listen address.
func (s *Server) Addr() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ln == nil {
		return s.cfg.Addr
	}
	return s.ln.Addr().String()
}

// Shutdown gracefully stops active HTTP/SSE requests.
func (s *Server) Shutdown(ctx context.Context) error {
	return s.httpServer.Shutdown(ctx)
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":   "ok",
		"tcp_addr": s.cfg.TCPAddr,
	})
}

type demoProduct struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Category string `json:"category"`
	PriceINR int    `json:"price_inr"`
	Stock    int    `json:"stock"`
}

var catalogDB = map[string]demoProduct{
	"SKU-101": {ID: "SKU-101", Name: "Wireless Noise-Canceling Headphones", Category: "Audio", PriceINR: 4999, Stock: 18},
	"SKU-102": {ID: "SKU-102", Name: "Mechanical Keyboard (75% Hot-Swap)", Category: "Peripherals", PriceINR: 3799, Stock: 9},
	"SKU-103": {ID: "SKU-103", Name: "27-inch 4K IPS Developer Monitor", Category: "Displays", PriceINR: 24999, Stock: 4},
	"SKU-104": {ID: "SKU-104", Name: "USB-C 10Gbps Multiport Dock", Category: "Accessories", PriceINR: 2199, Stock: 31},
}

func (s *Server) handleDemoProduct(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.URL.Query().Get("id"))
	if id == "" {
		id = "SKU-101"
	}
	cacheKey := "product:" + id

	if r.Method == http.MethodDelete {
		res := s.cfg.Router.Execute([]string{"DEL", cacheKey})
		writeJSON(w, http.StatusOK, map[string]any{
			"invalidated": res.Reply.Int > 0,
			"cache_key":   cacheKey,
		})
		return
	}
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	start := time.Now()
	getRes := s.cfg.Router.Execute([]string{"GET", cacheKey})
	if getRes.Reply.Kind == resp.KindBulkString {
		var prod demoProduct
		if err := json.Unmarshal([]byte(getRes.Reply.Str), &prod); err == nil {
			ttlRes := s.cfg.Router.Execute([]string{"TTL", cacheKey})
			writeJSON(w, http.StatusOK, map[string]any{
				"source":      "Mini-Redis Cache (HIT)",
				"cache_hit":   true,
				"cache_key":   cacheKey,
				"ttl_seconds": ttlRes.Reply.Int,
				"latency_ms":  float64(time.Since(start)) / float64(time.Millisecond),
				"product":     prod,
			})
			return
		}
	}

	prod, ok := catalogDB[id]
	if !ok {
		writeJSONError(w, http.StatusNotFound, "unknown product SKU")
		return
	}

	// Simulate a slow primary SQL database query before populating the cache.
	time.Sleep(140 * time.Millisecond)
	encoded, _ := json.Marshal(prod)
	_ = s.cfg.Router.Execute([]string{"SET", cacheKey, string(encoded), "EX", "30"})

	writeJSON(w, http.StatusOK, map[string]any{
		"source":      "SQL Database (MISS -> Cached 30s)",
		"cache_hit":   false,
		"cache_key":   cacheKey,
		"ttl_seconds": int64(30),
		"latency_ms":  float64(time.Since(start)) / float64(time.Millisecond),
		"product":     prod,
	})
}

func (s *Server) handleDemoRateLimit(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	const maxRequests = 5
	const windowSec = 15
	rlKey := "ratelimit:checkout"

	incrRes := s.cfg.Router.Execute([]string{"INCR", rlKey})
	if incrRes.Reply.Kind == resp.KindError {
		writeJSONError(w, http.StatusInternalServerError, incrRes.Reply.Str)
		return
	}

	count := incrRes.Reply.Int
	if count == 1 {
		_ = s.cfg.Router.Execute([]string{"EXPIRE", rlKey, strconv.Itoa(windowSec)})
	}
	ttl := s.cfg.Router.Execute([]string{"TTL", rlKey}).Reply.Int
	if ttl < 0 {
		ttl = windowSec
	}

	allowed := count <= maxRequests
	remaining := max(0, maxRequests-int(count))
	status := http.StatusOK
	if !allowed {
		status = http.StatusTooManyRequests
	}

	writeJSON(w, status, map[string]any{
		"allowed":     allowed,
		"count":       count,
		"limit":       maxRequests,
		"remaining":   remaining,
		"ttl_seconds": ttl,
		"key":         rlKey,
	})
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	writeJSON(w, http.StatusOK, s.currentSnapshot())
}

func (s *Server) handleStream(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	flusher, ok := w.(http.Flusher)
	if !ok {
		writeJSONError(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	sendFrame := func() bool {
		payload := map[string]any{
			"tcp_addr": s.cfg.TCPAddr,
			"metrics":  s.currentSnapshot(),
			"keys":     s.filteredKeys("", 100),
			"lru_keys": s.cfg.Store.LRUKeys(12),
			"cluster":  s.clusterStatus(),
		}
		data, err := json.Marshal(payload)
		if err != nil {
			return false
		}
		if _, err := fmt.Fprintf(w, "data: %s\n\n", data); err != nil {
			return false
		}
		flusher.Flush()
		return true
	}

	if !sendFrame() {
		return
	}

	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-ticker.C:
			if !sendFrame() {
				return
			}
		}
	}
}

func (s *Server) handleKeys(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	query := strings.TrimSpace(r.URL.Query().Get("q"))
	limit := 100
	if rawLimit := r.URL.Query().Get("limit"); rawLimit != "" {
		if parsed, err := strconv.Atoi(rawLimit); err == nil && parsed > 0 && parsed <= 500 {
			limit = parsed
		}
	}

	keys, total := s.filteredKeysWithTotal(query, limit)
	writeJSON(w, http.StatusOK, map[string]any{
		"total": total,
		"keys":  keys,
	})
}

func (s *Server) handleCommand(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}

	var req struct {
		Command string `json:"command"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid JSON payload")
		return
	}

	args, err := resp.SplitArgs(strings.TrimSpace(req.Command))
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	if len(args) == 0 {
		writeJSONError(w, http.StatusBadRequest, "empty command")
		return
	}

	res := s.cfg.Router.Execute(args)
	writeJSON(w, http.StatusOK, map[string]any{
		"ok":     res.Reply.Kind != resp.KindError,
		"output": formatRESPValue(res.Reply),
	})
}

func (s *Server) handleBench(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if !s.benchRunning.CompareAndSwap(false, true) {
		writeJSONError(w, http.StatusConflict, "a benchmark is already running")
		return
	}
	defer s.benchRunning.Store(false)

	var req struct {
		Clients   int     `json:"clients"`
		Requests  int     `json:"requests"`
		ReadRatio float64 `json:"read_ratio"`
		KeySpace  int     `json:"key_space"`
		ValueSize int     `json:"value_size"`
	}
	// Default benchmark configuration when no body or partial fields are provided.
	req.Clients = 16
	req.Requests = 10000
	req.ReadRatio = 0.75
	req.KeySpace = 500
	req.ValueSize = 64

	if r.Body != nil {
		_ = json.NewDecoder(r.Body).Decode(&req)
	}
	if req.Requests <= 0 || req.Requests > 50000 {
		req.Requests = 10000
	}
	if req.Clients <= 0 || req.Clients > 64 {
		req.Clients = 16
	}

	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()

	report, err := bench.Run(ctx, bench.Config{
		Addr:      dialableAddr(s.cfg.TCPAddr),
		Clients:   req.Clients,
		Requests:  req.Requests,
		ReadRatio: req.ReadRatio,
		KeySpace:  req.KeySpace,
		ValueSize: req.ValueSize,
	})
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, report)
}

func (s *Server) handleCompact(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if s.cfg.AOF == nil {
		writeJSONError(w, http.StatusBadRequest, "AOF persistence is disabled")
		return
	}
	if err := s.cfg.AOF.Compact(s.cfg.Store.Keys()); err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"aof_bytes": s.aofSize(),
	})
}

func (s *Server) currentSnapshot() metrics.Snapshot {
	return s.cfg.Metrics.Snapshot(s.cfg.Store, s.cfg.AOF != nil, s.aofSize())
}

func (s *Server) aofSize() int64 {
	if s.cfg.AOF == nil || s.cfg.AOFPath == "" {
		return 0
	}
	info, err := os.Stat(s.cfg.AOFPath)
	if err != nil {
		return 0
	}
	return info.Size()
}

func (s *Server) filteredKeys(query string, limit int) []store.KeyInfo {
	keys, _ := s.filteredKeysWithTotal(query, limit)
	return keys
}

func (s *Server) filteredKeysWithTotal(query string, limit int) ([]store.KeyInfo, int) {
	all := s.cfg.Store.Keys()
	if query == "" {
		total := len(all)
		if len(all) > limit {
			return all[:limit], total
		}
		return all, total
	}

	needle := strings.ToLower(query)
	matched := make([]store.KeyInfo, 0, min(limit, len(all)))
	total := 0
	for _, k := range all {
		if strings.Contains(strings.ToLower(k.Key), needle) {
			total++
			if len(matched) < limit {
				matched = append(matched, k)
			}
		}
	}
	return matched, total
}

func dialableAddr(listenAddr string) string {
	host, port, err := net.SplitHostPort(listenAddr)
	if err != nil {
		return listenAddr
	}
	if host == "" || host == "0.0.0.0" || host == "::" || host == "localhost" {
		host = "127.0.0.1"
	}
	return net.JoinHostPort(host, port)
}

func (s *Server) clusterStatus() ClusterStatus {
	st := ClusterStatus{
		Enabled:     s.cfg.Follower != nil,
		PrimaryAddr: s.cfg.TCPAddr,
		PrimaryKeys: s.cfg.Store.Stats().KeyCount,
	}
	if s.cfg.Broadcaster != nil {
		st.PrimaryOffset = s.cfg.Broadcaster.Offset()
		st.ConnectedReplicas = s.cfg.Broadcaster.ConnectedReplicas()
	}
	if s.cfg.Follower != nil {
		rep := s.cfg.Follower.Status()
		st.Replica = &rep
	}
	return st
}

func (s *Server) handleCluster(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	writeJSON(w, http.StatusOK, s.clusterStatus())
}

func (s *Server) handleClusterPause(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if s.cfg.Follower == nil {
		writeJSONError(w, http.StatusBadRequest, "replication is disabled")
		return
	}
	s.cfg.Follower.Pause()
	writeJSON(w, http.StatusOK, s.clusterStatus())
}

func (s *Server) handleClusterResume(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if s.cfg.Follower == nil {
		writeJSONError(w, http.StatusBadRequest, "replication is disabled")
		return
	}
	s.cfg.Follower.Resume()
	// Wait briefly for TCP PSYNC catch-up before returning status to the UI.
	deadline := time.Now().Add(400 * time.Millisecond)
	for time.Now().Before(deadline) {
		st := s.cfg.Follower.Status()
		if st.State == "ONLINE" && (s.cfg.Broadcaster == nil || st.Offset == s.cfg.Broadcaster.Offset()) {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	writeJSON(w, http.StatusOK, s.clusterStatus())
}

func (s *Server) handleReplicaCommand(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if s.cfg.Follower == nil || s.cfg.ReplicaAddr == "" {
		writeJSONError(w, http.StatusBadRequest, "replica node is not running")
		return
	}

	var req struct {
		Command string `json:"command"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid JSON payload")
		return
	}
	args, err := resp.SplitArgs(strings.TrimSpace(req.Command))
	if err != nil || len(args) == 0 {
		writeJSONError(w, http.StatusBadRequest, "invalid command")
		return
	}

	conn, err := net.DialTimeout("tcp", dialableAddr(s.cfg.ReplicaAddr), 2*time.Second)
	if err != nil {
		writeJSONError(w, http.StatusBadGateway, err.Error())
		return
	}
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(3 * time.Second))

	bw := bufio.NewWriter(conn)
	br := bufio.NewReader(conn)
	if err := resp.StringArray(args).WriteTo(bw); err != nil {
		writeJSONError(w, http.StatusBadGateway, err.Error())
		return
	}
	if err := bw.Flush(); err != nil {
		writeJSONError(w, http.StatusBadGateway, err.Error())
		return
	}
	reply, err := resp.ReadValue(br)
	if err != nil {
		writeJSONError(w, http.StatusBadGateway, err.Error())
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"ok":     reply.Kind != resp.KindError,
		"output": formatRESPValue(reply),
		"addr":   s.cfg.ReplicaAddr,
	})
}

func (s *Server) handleDemoTraffic(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSONError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if !s.benchRunning.CompareAndSwap(false, true) {
		writeJSONError(w, http.StatusConflict, "workload already running")
		return
	}
	defer s.benchRunning.Store(false)

	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()

	report, err := bench.Run(ctx, bench.Config{
		Addr:      dialableAddr(s.cfg.TCPAddr),
		Clients:   4,
		Requests:  240,
		ReadRatio: 0.65,
		KeySpace:  14,
		ValueSize: 18,
	})
	if err != nil {
		writeJSONError(w, http.StatusInternalServerError, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, report)
}

func formatRESPValue(v resp.Value) string {
	switch v.Kind {
	case resp.KindSimpleString:
		return v.Str
	case resp.KindError:
		return "ERR " + v.Str
	case resp.KindInteger:
		return fmt.Sprintf("(integer) %d", v.Int)
	case resp.KindBulkString:
		return v.Str
	case resp.KindNullBulk:
		return "(nil)"
	case resp.KindArray:
		items := make([]string, len(v.Array))
		for i, item := range v.Array {
			items[i] = formatRESPValue(item)
		}
		return "[" + strings.Join(items, ", ") + "]"
	default:
		return ""
	}
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeJSONError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
