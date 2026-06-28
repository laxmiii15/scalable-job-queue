# scalable-job-queue

**Production background jobs in NestJS with BullMQ.** Retries with exponential backoff, a dead-letter queue for poison messages, idempotent processing for at-least-once delivery, and **horizontal worker scaling** — with a benchmark showing throughput grow with worker count.

The hard part of background jobs isn't enqueuing them — it's what happens when one fails, when one gets delivered twice, and when one queue can't keep up. This repo wires up the patterns that make a queue safe to run in production, and proves each with a runnable check.

> **Verified locally** (BullMQ + Redis 7):
> - **Scales horizontally** — draining 10,000 jobs: 1 worker → 3,451 j/s, 2 workers → 7,020 j/s (2.0×), 4 workers → 10,838 j/s (3.1×).
> - **Retries** a job that fails twice and succeeds on the third attempt, with backoff.
> - **Dead-letters** a permanently-failing job instead of losing it.
> - **Idempotent** — redelivering a processed job does zero extra work.

---

## Producer / worker split

The API (producer) and the workers (consumers) are **separate processes**, exactly as you'd deploy them — API pods enqueue, worker pods process, and you scale each independently. They share only Redis.

```
   POST /jobs ─▶  [ API pods ]  ──enqueue──▶  Redis (BullMQ)  ──▶  [ worker pods ] ×N
                                                                        │
                                                         success ───────┤
                                                         exhausted ─────▶ dead-letter queue
```

Run more throughput by running more workers — no code change:

```bash
npm run worker            # one worker
WORKER_CONCURRENCY=32 npm run worker   # …or a beefier one, in another terminal
```

## Horizontal scaling, measured

10,000 jobs, 16 concurrency per worker, 2ms simulated work each:

| Workers | Total parallelism |   Jobs | Time (s) | Jobs/sec | Speedup |
|--------:|------------------:|-------:|---------:|---------:|--------:|
| 1 | 16 | 10,000 | 2.90 |  3,451 | 1.0× |
| 2 | 32 | 10,000 | 1.42 |  7,020 | 2.0× |
| 4 | 64 | 10,000 | 0.92 | 10,838 | 3.1× |

`npm run benchmark` spawns the worker processes itself, drains the jobs, and times each configuration. Scale it up: `JOBS=50000 WORKERS=1,2,4,8 npm run benchmark`.

## The three reliability guarantees

`npm run demo` spins up a worker and proves each:

```
1) Retries with exponential backoff (fail twice, then succeed)
  ✅ PASS  retry-1 — completed after 3 attempts
2) Dead-letter queue (job that always fails)
  ✅ PASS  dead-1 — routed to DLQ after exhausting attempts (reason: "permanent failure")
3) Idempotent processing (same job delivered twice)
  ✅ PASS  dup-1 — work counter 2 → 2 on redelivery (expected no change)
```

### 1. Retries with backoff
Jobs are enqueued with `attempts: 3` and `backoff: { type: 'exponential', delay: 200 }` (200ms → 400ms → 800ms). A transient failure (a flaky downstream, a deadlock) just throws; BullMQ re-runs it later. No manual retry bookkeeping.

### 2. Dead-letter queue
A job that fails *every* attempt would otherwise disappear. The worker listens for `failed` and, once `attemptsMade` hits the limit, routes the job to a separate `jobs-dlq` queue with the failure reason — so you can inspect and replay poison messages instead of losing data. See [`src/worker.ts`](src/worker.ts).

### 3. Idempotency (at-least-once → effectively-once)
Every real queue delivers *at least once* — a job can run twice (worker crash after side effect, retry after a timeout). The processor guards against double side-effects with a Redis set keyed by the job's business id: an already-processed id is skipped. A separate "work performed" counter only increments on real work, which is how the demo proves the redelivery did nothing. See [`processJob`](src/jobs/job-data.ts).

---

## Quickstart

Requires Docker + Node 18+.

```bash
cp .env.example .env          # optional — defaults already point at the compose Redis
npm install

make up                       # Redis on :6381
npm run demo                  # retries + dead-letter + idempotency (spawns its own worker)
npm run benchmark             # throughput vs worker count (spawns its own workers)
```

To drive it by hand:

```bash
npm run start:prod            # API on :3000  (terminal 1)
npm run worker                # a worker       (terminal 2)

curl -XPOST localhost:3000/jobs -H 'content-type: application/json' \
     -d '{"id":"order-42"}'
curl -XPOST localhost:3000/jobs/bulk -H 'content-type: application/json' \
     -d '{"count":1000,"prefix":"load"}'
curl localhost:3000/jobs/stats
# → {"waiting":0,"active":0,"completed":1001,...,"deadLettered":0,"processed":1001,"workPerformed":1001}
```

## How it's built

```
src/
├── main.ts                       # producer API bootstrap
├── worker.ts                     # standalone consumer: Worker + DLQ routing + graceful shutdown
├── queue/
│   ├── redis.ts                  # connection helpers (BullMQ options vs our own ioredis), key names
│   └── queue.module.ts           # Queue/DLQ/Redis providers, default job options, graceful close
├── jobs/
│   ├── job-data.ts               # processJob — the unit of work, with idempotency
│   ├── jobs.controller.ts        # POST /jobs · POST /jobs/bulk · GET /jobs/stats · DELETE /jobs
│   └── jobs.module.ts
└── health.controller.ts
scripts/
├── benchmark.ts                  # spawns N workers, drains M jobs, times it
└── demo.ts                       # the three reliability checks
```

Notes on the wiring:
- **BullMQ gets connection *options*, not a shared ioredis instance** — blocking commands mean a Worker must own its connection, and BullMQ bundles its own ioredis copy. Our direct Redis ops (the idempotency set/counter) use a separate client. See [`redis.ts`](src/queue/redis.ts).
- **`jobId` = business id** makes duplicate *enqueues* a no-op for free; the processor-side idempotency set handles duplicate *deliveries*. Belt and suspenders, because they catch different failures.
- **`addBulk`** for mass enqueue — one round-trip instead of N.

## Production notes

- **Tune `attempts`/`backoff` per job type.** Idempotent network calls can afford more attempts; non-idempotent ones fewer. Don't retry a validation error — it'll never pass.
- **The DLQ needs an owner.** A dead-letter queue is only useful if something alerts on it and someone can replay from it. Wire it to monitoring.
- **Concurrency vs workers.** `concurrency` scales I/O-bound work within a process; more *processes* scale across CPU cores and machines. The benchmark shows the latter; combine both in production.
- **Idempotency keys need a TTL policy.** The `processed` set grows unbounded here for clarity — in production, expire keys or use a dedicated store with retention matched to your redelivery window.

## Part of a series — production scaling patterns in NestJS

- [million-row-pagination](https://github.com/laxmiii15/million-row-pagination) — keyset vs offset pagination over 1M Postgres rows
- [distributed-rate-limiter](https://github.com/laxmiii15/distributed-rate-limiter) — atomic rate limiting across instances via Redis Lua
- [million-row-ingestion](https://github.com/laxmiii15/million-row-ingestion) — memory-safe bulk ingestion (streaming COPY + idempotent upsert)
- [scalable-job-queue](https://github.com/laxmiii15/scalable-job-queue) — BullMQ retries, dead-letter queue, horizontal worker scaling

## License

MIT
