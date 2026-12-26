# Mini-Redis + Live Observability Dashboard

[![CI](https://github.com/nonutsayan/mini-redis/actions/workflows/ci.yml/badge.svg)](https://github.com/nonutsayan/mini-redis/actions/workflows/ci.yml)
![Go](https://img.shields.io/badge/Go-1.24%2B-00ADD8?logo=go&logoColor=white)

A concurrent, Redis-compatible **in-memory key-value database engine** built from scratch in Go, featuring `O(1)` LRU eviction with a live doubly-linked-list visualizer, passive & active TTL expiration, RESP2 TCP protocol parsing, crash-safe AOF persistence with compaction, **Leader–Follower TCP replication (`PSYNC` full/partial resync + read-only replica)**, a multi-client benchmark suite, and a real-time observability web dashboard.

* **Live Observability Dashboard:** https://mini-redis-production.up.railway.app
* **Live E-Commerce Cache & Rate-Limiter Demo:** https://mini-redis-production.up.railway.app/demo.html

![Mini-Redis Live Observability Dashboard](docs/dashboard.png)

---

## System Architecture

```mermaid
flowchart LR
    subgraph Clients["1. Clients & Load"]
        CLI["CLI / App Clients"]
        Bench["Load & Benchmark Generator"]
    end

    subgraph Network["2. Network & Protocol Layer"]
        TCP["TCP Server (Goroutine per Conn)"]
        Parser["RESP2 & Inline Parser"]
        Router["Command Router"]
    end

    subgraph Engine["3. Core In-Memory Engine"]
        Store["Thread-Safe Store (Hash Map)"]
        LRU["O(1) LRU Eviction (Doubly Linked List)"]
        TTL["TTL Sweeper (Passive + Active)"]
    end

    subgraph StorageObs["4. Durability, Replication & Telemetry"]
        AOF["AOF Persistence (appendonly.aof)"]
        Repl["Replication Broadcaster (PSYNC)"]
        Replica["Read-Only Replica Node (:6380)"]
        Metrics["Metrics Collector (60s Ring Buffer)"]
    end

    subgraph Dashboard["5. Live Observability UI"]
        HTTP["HTTP & SSE API Server"]
        UI["Embedded Web Dashboard"]
    end

    CLI -->|"TCP commands"| TCP
    Bench -->|"Stress traffic"| TCP
    TCP -->|"Byte stream"| Parser
    Parser -->|"Parsed args"| Router

    Router -->|"Execute"| Store
    Store <-->|"Promote / Evict"| LRU
    TTL -->|"Expire keys"| Store

    Router -->|"Log writes"| AOF
    AOF -.->|"Startup replay"| Store
    Router -->|"Stream mutations"| Repl
    Repl -->|"FULLRESYNC / CONTINUE"| Replica

    Router -->|"Record cmd & latency"| Metrics
    Metrics -->|"1s SSE stream"| HTTP
    Store -->|"Live keys & LRU order"| HTTP
    Replica -->|"Cluster offset & lag"| HTTP
    HTTP <-->|"REST + SSE"| UI
    UI -.->|"Trigger 10k benchmark"| Bench
```

---

## Key Engineering Highlights

* **`O(1)` LRU Cache + Thread-Safe Store (`internal/store`)**: Combines a Go hash map with a sentinel-based doubly linked list to track key recency in constant time and evict the least-recently-used key when `-max-keys` capacity is reached.
* **Dual TTL Expiration (`internal/store`)**: Expired keys are cleaned lazily on access (*passive*) and sampled periodically by a background worker (*active*), with deterministic clock injection for race-free unit tests.
* **RESP2 Wire Protocol + Concurrent TCP (`internal/resp`, `internal/server`)**: Parses standard RESP2 arrays (`*3\r\n$3\r\nSET...`) as well as quoted inline commands, allowing both custom Go clients and standard `redis-cli` to connect concurrently.
* **Crash Recovery & Compaction (`internal/aof`)**: Logs mutating commands using absolute expiration timestamps (`PXAT` / `PEXPIREAT`) so TTLs stay accurate across restarts and expired keys are never resurrected. Supports atomic AOF file compaction (`Compact`).
* **Leader–Follower TCP Replication (`internal/replication`)**: Streams live Primary mutations to a companion Read-Only Replica (`:6380`) using a `PSYNC` handshake supporting both full snapshots (`+FULLRESYNC`) and backlog-based partial catch-up (`+CONTINUE`). Supports pausing/resuming sync from the dashboard and enforces `READONLY` protection against client writes on the replica.
* **Live `O(1)` LRU Visualizer + Real-Time Telemetry (`internal/store`, `internal/metrics`, `internal/web`)**: Displays the doubly linked list (`#1 MRU → ... → EVICT NEXT`) live in the browser—clicking any key runs `GET` and promotes it in real time—alongside 60s rolling throughput/`p99` charts, key inspector, AOF compaction, and one-click stress testing.

---

## Benchmark Results

Measured locally on Windows (`go1.27.5 windows/amd64`) using the built-in TCP benchmark client (`16` concurrent connections, `10,000` mixed requests at `75% GET / 25% SET`, `-max-keys 500`, `-aof-sync everysec`):

| Metric | Measured Result |
| :--- | :--- |
| **Completed Requests** | `10,000 / 10,000` (`0` errors) |
| **Elapsed Time** | `272.17 ms` |
| **Throughput** | **`36,741 ops/sec`** |
| **Average Latency** | `0.416 ms` |
| **p50 Latency** | `0.532 ms` |
| **p95 Latency** | `1.135 ms` |
| **p99 Latency** | `1.681 ms` |

---

## Quick Start

### 1. Start the Server + Live Dashboard
```powershell
go run ./cmd/server -addr :6379 -http :8080 -max-keys 500
```
Open **`http://localhost:8080`** in your browser to view live throughput charts, inspect keys, run commands, compact the AOF log, or trigger a 10k-op stress test.

### 2. Connect with the Interactive CLI
In a second terminal:
```powershell
go run ./cmd/cli -addr 127.0.0.1:6379
```
Try commands:
```text
SET user:1 "Anisa" EX 45
GET user:1
TTL user:1
INCR visits
KEYS *
INFO
```

### 3. Run the Standalone Load Benchmark
```powershell
go run ./cmd/bench -addr 127.0.0.1:6379 -clients 16 -requests 20000 -read-ratio 0.75
```

### 4. Run the E-Commerce Business Domain Demo
Open **`http://localhost:8080/demo.html`** in the browser (or run the standalone TCP microservice example):
```powershell
go run ./examples/ecommerce_cache
```
Demonstrates **Cache-Aside speedup** (`~150 ms` simulated SQL query -> `<1 ms` Mini-Redis cache hit) and a **Fixed-Window API Rate Limiter** (`5 req / 15s` using `INCR` + `EXPIRE`).

### 5. Run All Unit & Integration Tests
```powershell
go test -v ./...
```

---

## Deploy to a Live Public URL

Deployed live on **Railway** at **https://mini-redis-production.up.railway.app**. The project includes a multi-stage `Dockerfile`, `railway.toml`, `/healthz` probe, and `PORT` environment variable support so you can deploy straight to **Railway** (free tier, no credit card) or any container host:

1. Push this repository to **GitHub** (`https://github.com/nonutsayan/mini-redis`).
2. On **Railway**, choose **New Project -> Deploy from GitHub repo** and click **Generate Domain** under **Settings -> Networking -> Public Networking**.
3. *(Optional custom domain)* If you have a top-level custom domain (e.g., via the **GitHub Student Developer Pack**), add it under **+ Custom Domain** in Railway and configure its `CNAME` + `_railway-verify` `TXT` records at your DNS provider.

---

## Supported Commands

`PING` · `SET key value [EX sec | PXAT unixMs]` · `GET key` · `DEL key [...]` · `EXISTS key [...]` · `EXPIRE key sec` · `PEXPIREAT key unixMs` · `PERSIST key` · `TTL key` · `INCR key` · `INCRBY key delta` · `DBSIZE` · `KEYS [pattern]` · `INFO` · `FLUSHDB` · `PSYNC <offset>` · `COMMAND` · `QUIT`

---

## Project Structure

```text
mini-redis/
├── .github/workflows/ci.yml  # GitHub Actions: go vet, -race tests & build
├── Dockerfile                # Multi-stage static Alpine container for cloud hosting
├── railway.toml              # Railway Dockerfile & /healthz deploy config
├── docs/
│   └── dashboard.png         # Live dashboard screenshot
├── cmd/
│   ├── server/               # Main TCP + HTTP dashboard + AOF recovery binary
│   ├── cli/                  # Interactive RESP2 terminal client
│   └── bench/                # Concurrent TCP load & latency generator
├── examples/
│   └── ecommerce_cache/      # Standalone Go client: Cache-Aside + Rate Limiter
└── internal/
    ├── store/                # HashMap + O(1) LRU list + passive/active TTL sweeper
    ├── resp/                 # RESP2 & quoted-inline command parser/serializer
    ├── server/               # Command router + concurrent TCP server
    ├── aof/                  # Append-only disk logger, startup replay, compaction
    ├── replication/          # TCP PSYNC broadcaster, backlog & read-replica follower
    ├── bench/                # Reusable multi-client benchmark runner + percentiles
    ├── metrics/              # 60-second rolling throughput & p99 latency collector
    └── web/                  # Embedded dashboard, business demo UI, REST & SSE API
```
