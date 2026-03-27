# open-adx — 千万级 QPS 程序化广告系统

A high-performance programmatic advertising exchange built in Go, designed to handle **10M+ QPS** with **p99 latency < 50ms**.

## Architecture Overview

```
SSP (Supply Side) ──→ API Gateway ──→ Bidder Cluster ──→ Win/Impression Events
                          │                  │
                      Rate Limit         Targeting Engine    (Inverted Index)
                      Circuit Breaker    Auction Engine      (Second Price GSP)
                      Consistent Hash    Budget Control      (Redis + Token Bucket)
                                         Freq Capping        (Bloom + Sliding Window)
                                         DMP / User Profile  (L1 LRU + Redis + Remote)
```

## Key Design Decisions

### Why Go?
- Sub-millisecond GC pauses with GOGC tuning and `GOMEMLIMIT`
- Native goroutine concurrency matches the request-per-goroutine model
- `sync/atomic` and `unsafe.Pointer` enable truly lock-free hot paths
- `sync.Pool` eliminates per-request allocations for BidRequest/BidResponse objects

### Why fasthttp over net/http?
`fasthttp` avoids allocating a new `http.Request` per request, which at 10M QPS would create 10M objects/second and cause severe GC pressure. Memory savings are ~2-3x.

### Inverted Index for Targeting
At 1M active campaigns, a naive linear scan takes ~10ms — too slow.
The inverted index maps `dimension:value → []CampaignID` so a CHN/mobile request immediately retrieves only relevant campaigns. The index is rebuilt atomically (copy-on-write via `unsafe.Pointer` swap) so reads are always lock-free.

### Two-level Budget Control
- **Local token bucket**: atomic CAS operations, ~10ns per check
- **Redis global budget**: authoritative source, synced every 100ms via Lua atomic script
- Worst-case overspend: `local_capacity × node_count` (bounded and configurable)

### Bloom Filter + Sliding Window for Frequency Capping
- **Bloom filter**: 0% false negatives, ~0.1% false positives → 99.9% of "never seen" pairs bypass Redis entirely
- **Redis ZSET sliding window**: exact O(log N) counting for the remaining 0.1%
- Hourly bloom rotation prevents unbounded memory growth

## Project Structure

```
├── cmd/
│   ├── gateway/          # API Gateway (SSP → Bidder routing)
│   ├── bidder/           # Core bid processing node
│   └── reporter/         # Async Kafka→ClickHouse event pipeline
├── pkg/
│   ├── openrtb/          # OpenRTB 2.6 data types + object pool
│   ├── targeting/        # Inverted index targeting engine
│   ├── auction/          # First/second price auction engine
│   ├── budget/           # Distributed budget controller
│   ├── frequency/        # Bloom filter + sliding window freq cap
│   ├── dmp/              # User profile enrichment (LRU + Redis + Remote)
│   └── consistent/       # Consistent hash ring for request routing
├── internal/
│   ├── config/           # Atomic hot-reload config
│   └── metrics/          # Prometheus metric definitions
├── deploy/
│   ├── docker-compose.yml
│   ├── Dockerfile.*
│   ├── prometheus.yml
│   └── k8s/              # Kubernetes deployments + HPA
└── docs/
    └── SYSTEM_DESIGN.md  # Detailed architecture document
```

## Benchmark Results

Measured on 4-core Intel Xeon (dev environment). Production nodes have 32-64 cores.

| Component | Throughput | Latency (per op) | Allocs |
|-----------|-----------|-----------------|--------|
| Consistent Hash Routing | 36M ops/s | 301 ns | 2 |
| Auction Engine (50 candidates) | 2.8M ops/s | 2.07 µs | 55 |
| Targeting Match (100K campaigns) | ~300K req/s | 13.4 ms | 104K |

The targeting engine's allocation count is high (104K per request for 100K campaigns). In production this is mitigated by:
1. Pre-warming with top 10K campaigns only
2. Reducing candidate map initial capacity based on expected hit rate
3. Using a bitmap intersection approach for very large campaign sets

## Quick Start

### Local Development (Docker Compose)

```bash
# Start all infrastructure + services
cd deploy
docker compose up -d

# Verify gateway health
curl http://localhost:8080/health

# Send a test bid request
curl -X POST http://localhost:8080/v1/bid \
  -H "Content-Type: application/json" \
  -H "X-SSP-ID: ssp-test" \
  -d @docs/sample_bid_request.json
```

### Monitoring

- **Grafana**: http://localhost:3000 (admin/admin)
- **Prometheus**: http://localhost:9191
- **Jaeger**: http://localhost:16686
- **Gateway Metrics**: http://localhost:9090/metrics
- **Bidder Metrics**: http://localhost:9091/metrics

### Production Deployment (Kubernetes)

```bash
# Create namespace and secrets
kubectl create namespace adx
kubectl create secret generic adx-redis-secret \
  --from-literal=addrs=redis-cluster:7000 -n adx
kubectl create secret generic adx-kafka-secret \
  --from-literal=brokers=kafka:9092 -n adx

# Deploy
kubectl apply -f deploy/k8s/
```

## Capacity Planning

Target: **10M QPS** end-to-end

| Component | Nodes | QPS/Node | Total Capacity |
|-----------|-------|---------|----------------|
| API Gateway | 60 | 200K | 12M QPS |
| Bidder | 120 | 100K | 12M QPS |
| Redis Cluster | 20 masters | 1M ops/node | 20M ops/s |
| Kafka | 30 brokers | 500K msg/s | 15M msg/s |

**Memory per Bidder node** (8GB total):
- Inverted index (1M campaigns × 10 dims) ≈ 500MB
- Ad metadata cache (1M × 2KB) ≈ 2GB
- User profile LRU (1M users) ≈ 1GB
- Bloom filters (16 shards) ≈ 800MB
- GC overhead + OS ≈ 3.7GB

## Configuration

All services read from environment variables with sensible defaults. See `internal/config/config.go` for the full schema.

Key parameters for performance tuning:

```
GOGC=100                    # GC percentage (lower = more frequent GC but less memory)
GOMEMLIMIT=7GiB             # Hard memory limit (prevents OOM kills)
GOMAXPROCS=<CPU count>      # Parallelize Go runtime across all cores
```

## Technical Stack

| Layer | Technology |
|-------|-----------|
| Language | Go 1.22 |
| HTTP Framework | fasthttp |
| Message Queue | Apache Kafka |
| Cache | Redis 7 Cluster |
| Service Registry | etcd |
| Metrics | Prometheus + Grafana |
| Tracing | Jaeger (OpenTelemetry) |
| Container | Docker + Kubernetes |

## License

Apache 2.0 — see [LICENSE](LICENSE).
