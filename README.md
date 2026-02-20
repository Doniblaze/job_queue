# Distributed Job Queue (Go)

A lightweight, production-grade distributed job queue system inspired by **Sidekiq** and **Celery**, built in Go with Redis persistence. Designed for high-throughput, fault-tolerant background job processing.

![Go](https://img.shields.io/badge/Go-1.23+-00ADD8?style=flat-square&logo=go)
![Redis](https://img.shields.io/badge/Redis-7+-DC382D?style=flat-square&logo=redis)
![License](https://img.shields.io/badge/License-MIT-blue?style=flat-square)

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────────────┐
│                        SYSTEM ARCHITECTURE                             │
└─────────────────────────────────────────────────────────────────────────┘

  ┌──────────────┐    HTTP API    ┌──────────────────────────────────────┐
  │   Producers  │ ──────────►   │         API Server (:8080)           │
  │              │  POST /jobs   │   • Job submission                    │
  │  • HTTP API  │               │   • Queue stats                      │
  │  • Go Client │               │   • DLQ management                   │
  │  • CLI tool  │               │   • Health checks                    │
  └──────────────┘               └──────────────┬───────────────────────┘
                                                 │
                                                 ▼
  ┌──────────────────────────────────────────────────────────────────────┐
  │                        REDIS BROKER                                  │
  │                                                                      │
  │  ┌─────────────────┐  ┌──────────────────┐  ┌───────────────────┐   │
  │  │  Priority Queue  │  │  Scheduled Set   │  │  Dead Letter Q    │   │
  │  │  (Sorted Set)    │  │  (Sorted Set)    │  │  (Sorted Set)     │   │
  │  │                  │  │                  │  │                   │   │
  │  │  critical ──┐    │  │ score=unix_ms ─┐ │  │ Failed jobs that  │   │
  │  │  default  ──┤    │  │ future jobs   ─┤ │  │ exhausted retries │   │
  │  │  low      ──┘    │  │ retry backoff ─┘ │  │                   │   │
  │  │                  │  │                  │  │ Can be:            │   │
  │  │ score =          │  │    Scheduler     │  │ • Inspected        │   │
  │  │ -(priority*1e12) │  │    promotes to   │  │ • Retried          │   │
  │  │ + timestamp_ms   │  │    pending when  │  │ • Purged           │   │
  │  │                  │  │    time arrives   │  │                   │   │
  │  └────────┬─────────┘  └────────┬─────────┘  └───────────────────┘   │
  │           │                     │                                     │
  │           ▼                     ▼                                     │
  │  ┌──────────────────────────────────────────┐                        │
  │  │        Job Store (String keys)           │                        │
  │  │        job:{id} → serialized JSON        │                        │
  │  └──────────────────────────────────────────┘                        │
  └──────────────────────────────────────────────────────────────────────┘
                    │                         ▲
         Dequeue    │ (Lua atomic pop)        │  Ack / Nack
                    ▼                         │
  ┌──────────────────────────────────────────────────────────────────────┐
  │                      WORKER POOL                                     │
  │                                                                      │
  │  ┌────────┐  ┌────────┐  ┌────────┐         ┌────────┐             │
  │  │Worker 0│  │Worker 1│  │Worker 2│  . . .   │Worker N│             │
  │  └───┬────┘  └───┬────┘  └───┬────┘         └───┬────┘             │
  │      │           │           │                   │                   │
  │      ▼           ▼           ▼                   ▼                   │
  │  ┌──────────────────────────────────────────────────────┐           │
  │  │              Middleware Pipeline                      │           │
  │  │  ┌──────────┐  ┌──────────┐  ┌────────────────┐     │           │
  │  │  │ Logging  │→ │ Timeout  │→ │ Panic Recovery │→ …  │           │
  │  │  └──────────┘  └──────────┘  └────────────────┘     │           │
  │  └──────────────────────────────────────────────────────┘           │
  │                          │                                           │
  │                          ▼                                           │
  │  ┌──────────────────────────────────────────────────────┐           │
  │  │              Handler Registry                        │           │
  │  │  "email.send"      → emailHandler()                  │           │
  │  │  "image.resize"    → imageHandler()                  │           │
  │  │  "webhook.deliver" → webhookHandler()                │           │
  │  │  "report.generate" → reportHandler()                 │           │
  │  └──────────────────────────────────────────────────────┘           │
  │                                                                      │
  │  ┌──────────┐  ┌──────────────┐                                     │
  │  │Scheduler │  │  Heartbeat   │                                     │
  │  │ goroutine│  │  goroutine   │                                     │
  │  │ promotes │  │ reports alive│                                     │
  │  │ due jobs │  │ every 15s    │                                     │
  │  └──────────┘  └──────────────┘                                     │
  └──────────────────────────────────────────────────────────────────────┘
```

### Job Lifecycle

```
                    ┌─────────┐
                    │ PENDING │ ◄────── Enqueue()
                    └────┬────┘
                         │
              ┌──────────┤
              │          │
              ▼          ▼
        ┌──────────┐  ┌────────┐
        │SCHEDULED │  │ ACTIVE │ ◄──── Dequeue() by worker
        └─────┬────┘  └───┬────┘
              │            │
     time     │            ├─── success ──► ┌───────────┐
    arrives   │            │                │ COMPLETED  │
              │            │                └───────────┘
              ▼            │
        ┌──────────┐       ├─── failure ──► ┌──────────┐
        │ PENDING  │       │    (retries    │ RETRYING │
        └──────────┘       │     remain)    └────┬─────┘
                           │                     │
                           │                     │ backoff expires
                           │                     ▼
                           │               ┌──────────┐
                           │               │ PENDING  │ (re-enqueued)
                           │               └──────────┘
                           │
                           └─── failure ──► ┌──────┐
                               (no retries  │ DEAD │ (dead letter queue)
                                left)       └──────┘
```

---

## Features

| Feature | Description |
|---------|-------------|
| **Producer API** | Submit jobs via HTTP REST API or Go client library |
| **Worker Pool** | Configurable concurrency with N goroutines per pool |
| **Priority Queues** | 4 priority levels (LOW, DEFAULT, HIGH, CRITICAL) via Redis sorted sets |
| **Retry + Backoff** | Exponential backoff with configurable max retries, initial delay, and cap |
| **Dead Letter Queue** | Failed jobs are preserved for inspection, manual retry, or purge |
| **Delayed Jobs** | Schedule jobs for future execution (e.g., "run in 30 minutes") |
| **Job Deadlines** | Hard timeout after which jobs are killed |
| **Middleware** | Composable pipeline (logging, timeout, recovery, custom) |
| **Graceful Shutdown** | In-flight jobs complete before the process exits |
| **Heartbeating** | Workers report liveness so stale workers can be detected |
| **Persistence** | Redis with AOF for durability; broker interface supports other backends |
| **Atomic Operations** | Lua scripts ensure race-free dequeue across concurrent workers |

---

## Project Structure

```
distributed-job-queue/
├── cmd/
│   ├── server/          # Main server (HTTP API + Worker Pool)
│   │   └── main.go
│   └── producer/        # Example producer client
│       └── main.go
├── pkg/
│   ├── job/             # Core domain model
│   │   ├── job.go       # Job struct, priorities, states, retry policy
│   │   └── job_test.go  # Unit tests
│   ├── broker/          # Persistence interface
│   │   ├── broker.go    # Broker interface + types
│   │   └── redis/       # Redis implementation
│   │       └── redis.go # Sorted sets, Lua scripts, DLQ
│   ├── worker/          # Worker pool
│   │   ├── pool.go      # Pool, scheduler, heartbeat
│   │   ├── pool_test.go # Tests with mock broker
│   │   └── middleware.go# Built-in middleware
│   ├── producer/        # Producer client library
│   │   └── client.go    # High-level job submission API
│   └── api/             # HTTP REST API
│       └── server.go    # Endpoints for jobs, stats, DLQ
├── Dockerfile           # Multi-stage production build
├── docker-compose.yml   # Redis + Server + Demo producer
├── Makefile             # Build, test, run targets
├── go.mod
└── README.md
```

---

## Quick Start

### Prerequisites

- Go 1.23+
- Redis 7+ (or Docker)

### Option 1: Docker Compose (Recommended)

```bash
# Start Redis + Server
docker compose up -d

# Run the demo producer
docker compose run --rm producer

# View logs
docker compose logs -f server
```

### Option 2: Local Development

```bash
# Start Redis
redis-server

# Install dependencies
go mod download

# Run the server
go run ./cmd/server \
  -redis-addr localhost:6379 \
  -http-addr :8080 \
  -concurrency 10 \
  -queues critical,default,low

# In another terminal, run the demo producer
go run ./cmd/producer
```

### Run Tests

```bash
go test -v -race ./...
```

---

## API Reference

### Submit a Job

```bash
curl -X POST http://localhost:8080/api/v1/jobs \
  -H "Content-Type: application/json" \
  -d '{
    "type": "email.send",
    "queue": "default",
    "priority": 5,
    "payload": {
      "to": "user@example.com",
      "subject": "Hello",
      "body": "Welcome!"
    },
    "max_retries": 3
  }'
```

**Response:**
```json
{
  "id": "a1b2c3d4-...",
  "queue": "default",
  "type": "email.send",
  "state": "pending",
  "priority": 5,
  "created_at": "2025-01-20T12:00:00Z"
}
```

### Submit a Delayed Job

```bash
curl -X POST http://localhost:8080/api/v1/jobs \
  -d '{
    "type": "report.generate",
    "queue": "low",
    "priority": 1,
    "delay_ms": 60000,
    "payload": {"report_type": "monthly"}
  }'
```

### Get Job Status

```bash
curl http://localhost:8080/api/v1/jobs/{job_id}
```

### Queue Statistics

```bash
curl http://localhost:8080/api/v1/queues/default/stats
```

```json
{
  "queue_name": "default",
  "pending": 42,
  "active": 3,
  "scheduled": 5,
  "dead": 1,
  "completed": 1203,
  "failed": 7
}
```

### Dead Letter Queue

```bash
# List dead jobs
curl http://localhost:8080/api/v1/queues/default/dead?limit=10

# Retry a dead job
curl -X POST http://localhost:8080/api/v1/queues/default/dead/{job_id}/retry

# Purge all dead jobs
curl -X DELETE http://localhost:8080/api/v1/queues/default/dead
```

### Health Check

```bash
curl http://localhost:8080/api/v1/health
```

---

## System Design

### Why Redis over PostgreSQL?

| Consideration | Redis | PostgreSQL |
|---------------|-------|------------|
| **Latency** | Sub-millisecond | ~1-5ms |
| **Throughput** | 100k+ ops/sec | ~10k ops/sec for queue patterns |
| **Atomic dequeue** | Lua script (single-threaded) | `SELECT FOR UPDATE SKIP LOCKED` |
| **Priority ordering** | Native sorted sets (O(log N)) | Requires index + ORDER BY |
| **Scheduled jobs** | Sorted set by timestamp | Polling with WHERE clause |
| **Complexity** | Simple key/value patterns | Schema migrations, connection pools |
| **Trade-off** | Less durable (mitigated by AOF) | ACID-compliant but slower |

**Decision:** Redis is chosen because queue workloads are write-heavy, require sub-millisecond latency, and benefit from native sorted set operations. Durability is achieved via AOF persistence with `appendonly yes`.

**When to choose PostgreSQL instead:**
- You need transactional guarantees (e.g., "enqueue job only if order insert succeeds")
- You already have PostgreSQL and don't want another dependency
- Job data must survive total Redis failure without any loss

### Priority Queue Implementation

Priority is implemented using Redis sorted sets with a carefully designed scoring formula:

```
score = -(priority × 10¹²) + timestamp_ms
```

This ensures:
1. **Higher priority always wins** — the negative multiplier makes high-priority jobs sort first
2. **FIFO within same priority** — timestamps break ties, oldest first
3. **O(log N) insertion and removal** — Redis sorted set operations

### Retry Strategy: Exponential Backoff

```
attempt 0 → 1s   (InitialBackoff)
attempt 1 → 2s   (1s × 2.0)
attempt 2 → 4s   (2s × 2.0)
attempt 3 → 8s   (4s × 2.0)
attempt 4 → 16s  (8s × 2.0)
attempt 5 → 30s  (capped at MaxBackoff)
```

**Why exponential backoff?**
- Prevents thundering herd on transient failures
- Gives downstream services time to recover
- Progressively spaces out retries so permanent failures don't waste resources

**Why cap at MaxBackoff?**
- Without a cap, retry intervals grow unboundedly (2^20 seconds ≈ 12 days)
- 5 minutes is a reasonable default — long enough to survive most outages

### Atomic Dequeue (Lua Script)

The dequeue operation must be atomic to prevent two workers from processing the same job:

```lua
-- Atomically: pop from sorted set → store in active hash
local members = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', '+inf', 'LIMIT', 0, 1)
if #members == 0 then return nil end
local jobID = members[1]
redis.call('ZREM', KEYS[1], jobID)
redis.call('HSET', KEYS[2], jobID, redis.call('GET', 'job:' .. jobID))
return jobData
```

**Why Lua instead of MULTI/EXEC?**
- Redis transactions (MULTI/EXEC) don't support conditional logic
- Lua scripts execute atomically on the Redis single thread
- We need the "pop first element" + "move to active set" as one operation

### Failure Cases & Mitigations

| Failure | Impact | Mitigation |
|---------|--------|------------|
| **Worker crash mid-job** | Job stuck in "active" state | Heartbeat timeout → requeue stale jobs |
| **Redis restart** | Potential data loss | AOF persistence with `appendonly yes` |
| **Handler panic** | Worker goroutine dies | `recover()` in processJob catches panics |
| **Infinite loop in handler** | Worker stuck forever | Per-job deadline + timeout middleware |
| **Redis connection lost** | Dequeue/ack calls fail | Go-redis auto-reconnect + error logging |
| **Poison message** | Job always fails | Max retries → DLQ after N failures |
| **Memory pressure** | Redis OOM | `maxmemory` + `noeviction` policy |

### Load Considerations

| Metric | Expected Performance |
|--------|---------------------|
| **Enqueue throughput** | ~50,000 jobs/sec (single Redis instance) |
| **Worker throughput** | Depends on handler latency; 10 workers × 100ms/job = 100 jobs/sec |
| **Priority queue lookup** | O(log N) for insert/remove in sorted set |
| **Memory per job** | ~500 bytes (JSON serialized) |
| **1M pending jobs** | ~500 MB Redis memory |
| **Horizontal scaling** | Add more worker pool processes; they share the same Redis |

**Scaling strategies:**
1. **Vertical:** Increase worker concurrency (`-concurrency 50`)
2. **Horizontal:** Run multiple server instances pointing to the same Redis
3. **Sharding:** Use Redis Cluster to shard queues across nodes (future)
4. **Partitioning:** Separate Redis instances per queue group (critical vs. default)

---

## Configuration

### Server Flags

| Flag | Default | Description |
|------|---------|-------------|
| `-redis-addr` | `localhost:6379` | Redis server address |
| `-redis-password` | `""` | Redis password |
| `-redis-db` | `0` | Redis database number |
| `-http-addr` | `:8080` | HTTP API listen address |
| `-concurrency` | `10` | Number of worker goroutines |
| `-queues` | `critical,default,low` | Comma-separated queue names (priority order) |

### Worker Pool Config

```go
cfg := worker.PoolConfig{
    Concurrency:       10,
    Queues:            []string{"critical", "default", "low"},
    PollInterval:      100 * time.Millisecond,
    SchedulerInterval: 500 * time.Millisecond,
    HeartbeatInterval: 15 * time.Second,
    ShutdownTimeout:   30 * time.Second,
}
```

### Retry Policy

```go
policy := job.RetryPolicy{
    MaxRetries:     5,
    InitialBackoff: 1 * time.Second,
    MaxBackoff:     5 * time.Minute,
    BackoffFactor:  2.0,
}
```

---

## Extending the System

### Adding a Custom Handler

```go
pool.Handle("notification.push", func(ctx context.Context, j *job.Job) error {
    var payload struct {
        UserID  string `json:"user_id"`
        Message string `json:"message"`
    }
    if err := json.Unmarshal(j.Payload, &payload); err != nil {
        return fmt.Errorf("invalid payload: %w", err)
    }
    
    // Your business logic here
    return pushNotificationService.Send(ctx, payload.UserID, payload.Message)
})
```

### Adding Custom Middleware

```go
func MetricsMiddleware(collector MetricsCollector) worker.Middleware {
    return func(next worker.HandlerFunc) worker.HandlerFunc {
        return func(ctx context.Context, j *job.Job) error {
            start := time.Now()
            err := next(ctx, j)
            collector.RecordJobDuration(j.Type, time.Since(start))
            if err != nil {
                collector.IncrementFailures(j.Type)
            }
            return err
        }
    }
}

pool.Use(MetricsMiddleware(myCollector))
```

### Implementing a PostgreSQL Broker

Implement the `broker.Broker` interface:

```go
type PostgresBroker struct {
    db *sql.DB
}

func (b *PostgresBroker) Dequeue(ctx context.Context, queue string) (*job.Job, error) {
    // Use SELECT FOR UPDATE SKIP LOCKED for atomic dequeue
    row := b.db.QueryRowContext(ctx, `
        UPDATE jobs SET state = 'active', started_at = NOW()
        WHERE id = (
            SELECT id FROM jobs
            WHERE queue = $1 AND state = 'pending' AND scheduled_at <= NOW()
            ORDER BY priority DESC, created_at ASC
            FOR UPDATE SKIP LOCKED
            LIMIT 1
        )
        RETURNING *
    `, queue)
    // ... scan and return
}
```

---

## Testing

```bash
# Unit tests (no Redis required)
go test -v -race ./pkg/job/...
go test -v -race ./pkg/worker/...

# All tests
go test -v -race ./...
```

The worker pool tests use an **in-memory mock broker** so they don't require a running Redis instance. Tests cover:

- ✅ Job creation with all options
- ✅ Serialization/deserialization round-trip
- ✅ Retry policy backoff calculations
- ✅ Job expiry detection
- ✅ Concurrent worker processing
- ✅ Retry on failure with re-enqueue
- ✅ Dead letter queue for exhausted retries
- ✅ Unregistered handler detection
- ✅ Graceful shutdown with in-flight job completion

---

## License

MIT
