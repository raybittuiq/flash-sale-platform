# HLD Architecture Diagram — Walkthrough

The diagram source is in [hld.mermaid](hld.mermaid); exported copies are [hld.png](hld.png) and [hld.pdf](hld.pdf). To re-render, use [mermaid.live](https://mermaid.live) or any Mermaid-compatible viewer (GitHub renders Mermaid natively in Markdown).

---

## Layer-by-Layer Walkthrough

### 1. Users (10M concurrent)

All 10M users hit the same entry point: the CDN. No request goes directly to any application service. The CDN is the first line of defense for read traffic and bot screening.

---

### 2. Edge Layer

**CDN / Edge Cache (CloudFront or Fastly)**

- Serves all static content and catalog pages from cache (60-second TTL)
- Serves the inventory count display ("X remaining") from cache (10-second TTL) — this is the deliberate freshness trade-off for scalability
- Applies bot protection (Cloudflare Turnstile or similar proof-of-work challenge) before allowing access to the waiting room
- Approximately 95% of all requests terminate here (cache hits) — none of that traffic reaches the application tier

**Virtual Waiting Room**

- When a drop opens, users join a Redis Sorted Set (member = user or device ID, score = arrival_timestamp_ms + jitter) with `ZADD NX`, sharded across 128 sorted sets on a dedicated 24-primary waiting-room Redis cluster, and receive a signed ticket carrying their score
- Position is computed by the client from a public status object (`admitted_up_to_score`, `admit_rate`) cached at the CDN for 2 seconds, so 10M waiting users generate no origin load
- A dispatcher advances the admitted-score watermark about 10 times per second. A client whose score is under the watermark calls `enter` and gets a **signed entry token** (JWT, 5-minute TTL, bound to user_id + device fingerprint)
- The admission rate N is the lower of the reservation capacity and the PSP rate cap, is reduced while Kafka consumer lag or errors are rising, and pauses once admitted-but-unused users inside the 5-minute claim window exceed 1.5× remaining inventory; at sell-out the cached status flips to `sold_out` for every waiting user
- This converts an uncontrolled stampede into a metered, ordered flow

---

### 3. API Gateway (Kong)

- Validates the entry token (JWT signature + expiry + binding) — no origin hit for invalid tokens
- Applies per-IP and per-user rate limits on `/reserve` (Redis counters in Kong); join, status and enter traffic is rate-limited earlier, at the CDN/WAF edge
- Terminates TLS; handles request routing
- The rate limit configuration is externally adjustable without a code deployment (kill switch capability)

---

### 4. Reservation Service (Stateless, Kubernetes Pods)

This is the hot path. Its design is optimized for sub-100ms latency per operation:

1. **Idempotency claim**: `SET idempotency:{drop_id}:{user_id}:{key} processing NX EX 30`. If the key already holds a result, return it (no processing, no charge); if another request holds the claim, return "pending". The claim happens before any inventory is touched, so a retry can never decrement twice.
2. **Inventory hold**: Execute the Redis Lua script — atomically checks counter > 0, decrements it, creates a TTL-based hold record and adds the hold to the expiry index. This is the single atomic operation that prevents overselling. The response to the user at this point is the reservation-path SLO (p99 < 500 ms).
3. **Checkout: pin, then PSP call** (payment confirmation, tracked separately: p99 < 3 s): the hold is pinned first (so the reaper can never return it while a payment may be in flight), then the payment is created and confirmed with the external provider. The idempotency key is passed to the PSP, which returns the original charge result for a repeated key (no double-charge). A timeout is not retried inline: the hold stays pinned and reconciliation retrieves the payment by its stored PSP ID to learn the outcome.
4. **Confirm and publish**: On success the hold is confirmed (removed from the expiry index so it can never be returned to inventory), then `order.created` is published to Kafka. If the publish fails, the event goes to an outbox that reconciliation drains. The service returns "confirmed" to the user.

**Circuit breakers** sit between the Reservation Service and both Redis (CB1) and the PSP (CB2). If either dependency degrades, the circuit breaker opens and returns a fast failure rather than cascading timeouts.

---

### 5. Data Stores

**Redis Cluster** — the speed layer. Handles everything that needs to be sub-millisecond:
- Inventory counters (the authoritative source during a drop)
- TTL-based reservation holds plus an expiry-index sorted set; a reaper returns unsettled, expired holds to the pool
- Waiting-room sorted sets live on their own Redis cluster (10M entries ≈ 1.5 GB RAM in total, sharded across 128 keys), so the queue can never slow inventory decrements
- Idempotency key index
- Rate limit counters, session tokens

**Kafka** — the durability and fan-out layer. `order.created` events are durable, replayable, and consumed independently by multiple services:
- Order Worker (order persistence)
- Notification Service (email/SMS)
- Analytics pipeline (ClickHouse)
- Partitioned by `user_id` (64 partitions) — not by `item_id`, to avoid hot partitions on popular items

**PostgreSQL (RDS Multi-AZ)** — source of truth for completed orders:
- Written by the Order Worker (not the Reservation Service — this keeps the hot path out of the DB)
- Partitioned by `drop_id` for query performance and archival
- Multi-AZ within a region; async replication to cross-region read replica

**ClickHouse** — analytics store:
- Receives data from Postgres (via replication) and Kafka (via a consumer)
- Used for funnel analysis, error rate dashboards, reconciliation reports
- Already part of the existing stack

---

### 6. Order Worker (Kafka Consumer)

- Consumes `order.created` events from Kafka
- Checks Postgres for an existing order by (drop_id, idempotency_key) (`INSERT ... ON CONFLICT DO NOTHING`)
- Writes the confirmed order to Postgres and, in the same transaction, an outbox row; a relay publishes `order.confirmed` to Kafka (consumed by Notification Service), so a crash between commit and publish cannot lose the notification
- On max retries: publishes to Dead Letter Topic for manual review

**Circuit breaker (CB3)** protects against Postgres unavailability — the Order Worker will retry with backoff and not cascade into a Kafka consumer crash.

---

### 7. Failure Boundaries

The diagram shows three circuit breakers and one dead letter queue. These are the **blast radius limiters**:

- **CB1 (RS → Redis)**: Redis slowness doesn't cascade into application-layer timeouts across all pods
- **CB2 (RS → PSP)**: PSP timeouts are isolated to a goroutine bulkhead; don't block reservation logic for other users
- **CB3 (OW → Postgres)**: Postgres failover doesn't crash Order Workers; they pause consumption and resume when Postgres recovers
- **Dead Letter Topic**: Events that fail after max retries are preserved for manual replay and investigation — no data loss

---

### 8. Reconciliation Job

The safety net that runs outside the hot path. Every 5 minutes:
- Compares Redis inventory counter vs. confirmed orders in Postgres vs. PSP charge records
- Detects and alerts on: oversell, duplicate charges, stuck holds, charges without orders
- Can auto-heal certain scenarios (re-publish a missing Kafka event, release a stuck hold)

This job is not on the critical path — it's a detective control, not a preventive one. The preventive controls are the atomic Redis Lua script, the idempotency key check, and the circuit breakers.

---

### 9. Observability

Both Prometheus/Grafana (metrics) and OpenTelemetry/Jaeger (traces) instrument all services. The key signals:

- `reservation_success_rate` — primary SLI
- `kafka_consumer_lag{topic="order.created"}` — autoscale signal for the Order Workers and a brake on waiting-room admission
- `waiting_room_queue_depth` — leading indicator of system load
- `error_budget_burn_rate` — SLO health

Under a spike, the dashboard shows: waiting room queue rising → request tiers scaling out on in-flight requests and latency → Order Workers scaling on Kafka lag → reservation success rate holding at ≥99%.

---

## Reservation State Machine

See [reservation-flow.mermaid](reservation-flow.mermaid) for the state machine of a single reservation attempt (exported as `reservation-flow.png` / `.pdf`).

## Key Design Invariants

1. **The DB is never on the reservation hot path** — only Redis and the PSP are synchronous
2. **Every PSP call has an idempotency key** — no double-charge even on retry
3. **The inventory counter only moves in one direction during a reservation** — DECR on hold, INCR on release. At any moment `counter + live holds + confirmed orders = initial inventory`; a confirmed or pinned hold is never released by the reaper.
4. **The waiting room absorbs the spike** — the reservation service sees a metered, manageable flow even during a 250x surge
