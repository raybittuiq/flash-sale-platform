# Technical Strategy & Architecture Proposal
## Spike-Resilient Flash Sale & Ticketing Platform

### The Design on One Page

**The problem.** A 250x traffic spike (2K to 500K+ req/sec) must not break correctness (no oversell, no double charge) or latency (p99 under 500 ms on the reservation step).

**Seven ideas carry the design**

1. **Shape the traffic first.** The CDN absorbs reads, and a virtual waiting room queues users and admits them at the rate the backend and the payment provider can sustain.
2. **Inventory is an atomic counter in Redis, not a database row.** Reserving a unit is one atomic decrement plus a TTL hold, so there is no race and no hot row.
3. **Pay with the hold pinned.** The unit cannot be resold mid-payment. Success confirms it, failure releases it and an abandoned hold expires and returns.
4. **Idempotency everywhere.** Every purchase, payment call and order insert is safe to retry.
5. **Persist asynchronously.** Kafka feeds idempotent order workers that write to Postgres (the source of truth), and a reconciliation job repairs any drift.
6. **Protect every dependency.** Timeouts, circuit breakers, bulkheads, retries with jitter and load shedding, plus autoscaling on the signal each tier actually saturates and pre-warmed capacity for scheduled drops.
7. **Consistency where it matters.** One write region per drop (inventory favours consistency over availability), Multi-AZ everywhere, reads from caches and replicas, and a failover that is pause, reconcile, re-seed.

**Diagrams.** [High-level design](../diagrams/hld.png) · [reservation sequence](../diagrams/reservation-sequence.png) · [unit state machine](../diagrams/reservation-flow.png), with walkthroughs in [diagrams/hld.md](../diagrams/hld.md).

**Where it is tight.** The payment provider (about 2,250 charges/sec at two API calls each), not our own stack, is the binding constraint (section 3.9). Protocol-level detail is in the [appendix](APPENDIX-protocol-details.md).

---

## 1. Problem Understanding & Goals

### 1.1 Failure Modes Under a 250x Traffic Spike

A naive architecture — stateless app servers behind a load balancer, talking directly to a relational database — collapses under a 250x spike in a predictable sequence:

**Hot rows / hot keys**

The inventory record for a popular item becomes a single row that every reservation attempt must lock and update. With 500K req/sec, this single row is under simultaneous contention from thousands of connections. PostgreSQL row-level locking serializes these writes; throughput collapses to what a single locked row can handle (a few hundred TPS at best), while all other transactions queue behind it.

**Connection exhaustion**

A naive setup opens one database connection per active request (or uses a fixed pool far smaller than the spike). At 500K req/sec with even 50ms average DB time per request, you need 25,000 simultaneous connections. PostgreSQL's practical limit is ~200–500 before memory pressure and context-switching degrade performance severely. PgBouncer can help, but without a queue in front of the reservation path, you still funnel every request to the DB.

**Retry storms / thundering herd**

When the first wave of requests times out, clients retry — often immediately and without jitter. This produces a secondary spike on top of the already-saturated system. If 10M users retry with a 1-second backoff (no jitter), you get a synchronized flood every second. Downstream services that briefly recover get immediately re-saturated.

**Race conditions / double-sell**

A naive `SELECT count FROM inventory WHERE item_id = X` followed by `UPDATE inventory SET count = count - 1` is a read-modify-write cycle. Under concurrency, two transactions can both read the same non-zero count, both proceed, and both decrement — selling the same unit twice. Even with `SELECT FOR UPDATE`, this serializes all inventory writes through a single DB lock, hitting the connection exhaustion problem.

**Payment-order inconsistency**

If the system calls the PSP synchronously and then writes the order record, any failure between those two steps (crash, network partition, DB overload) leaves a charged user with no order. Without idempotency keys, the retry of a timed-out payment call can charge twice.

---

### 1.2 Goals for the New System

| Goal | Target |
|---|---|
| Peak throughput | 500K req/sec ingested at edge (≈490K reads and ≈10K reservation/payment writes per sec at the 50:1 ratio) |
| p99 latency, reservation (hold) step | < 500 ms — entry-token check, idempotency claim, atomic inventory hold |
| p99 latency, payment confirmation | < 3 s — dominated by the PSP (~0.5–2 s), so it is measured separately from the 500 ms target |
| Zero overselling | Hard constraint — inventory counter must be atomic |
| Zero double-charges | Hard constraint — idempotency keys on all PSP calls |
| Availability | 99.95% (< 4.4 hours/year) |
| RPO | < 30 seconds (order/payment data) |
| RTO | < 5 minutes (automated failover) |
| Time to scale out for unscheduled spike | < 3 minutes (the waiting room buffers the gap; scheduled drops are pre-scaled before opening) |
| Waiting room capacity | 10M concurrent users |

---

### 1.3 Strict Guarantees vs. Degradable Guarantees

**Strict (must never be violated):**
- No double-sell: each inventory unit sold at most once
- No double-charge: each user charged at most once per reservation attempt
- Order records durable: once a payment succeeds, the order is permanently recorded
- Reservation hold atomicity: a hold either fully succeeds or fully fails; no partial state

**Can degrade gracefully:**
- Freshness of inventory count shown to browsers: a "47 remaining" display can be 5–30 seconds stale; this is cosmetic
- Queue ordering: FIFO waiting room is the goal, but minor out-of-order positioning (within a 1-second window) is acceptable vs. complexity of strict global ordering
- Non-reservation read paths (catalog, event details): can serve stale CDN cache for minutes during extreme load
- Confirmation email timing: can be delayed by minutes if the async pipeline is backed up; the reservation is still valid

---

## 2. Proposed Architecture

### 2.1 Request Flow (End to End)

```
[User] → [CDN / Edge]
              ↓
         [Bot protection + Rate limiting]
              ↓
         [Virtual Waiting Room] ←→ [Waiting-room Redis: sorted sets]
              ↓ (entry token minted when the user is admitted)
         [API Gateway]
              ↓
         [Reservation Service]  ←→  [Inventory Redis: idempotency claim + atomic hold]
              ↓ (reservation created with TTL hold)
         [Payment Service]  ←→  [PSP (external)]
              ↓ (payment confirmed)
         [Kafka: order.created event]
              ↓
         [Order Worker]  ←→  [PostgreSQL: orders table]
              ↓
         [Notification Service]  →  [Email/SMS to user]
```

---

### 2.2 Traffic Shaping at the Edge

**CDN / edge cache (CloudFront or Fastly).** Static assets, catalog and event pages are cached at the edge. During a drop 95%+ of requests are reads that never reach the origin. The "X remaining" count is cached for 10 seconds, a deliberate freshness trade-off.

**Virtual waiting room: the core idea.** We cannot let 10M users hit the reservation service, so we queue them and let them in at a rate the backend and the payment provider can sustain.

1. **Join.** After a bot challenge at the edge, the user gets a signed ticket with a position in the queue (sharded Redis sorted sets on a dedicated cluster, separate from inventory).
2. **Wait.** The page shows the user's position, computed in the browser from one small public status object that the CDN caches for 2 seconds, so 10M waiting users cost the origin nothing.
3. **Admit.** A dispatcher raises an admission watermark at a controlled rate N = min(reservation capacity, payment-provider limit ÷ conversion rate). It slows when Kafka lag or errors rise, and pauses when more users have been admitted than there are units left.
4. **Enter.** A user whose ticket is below the watermark exchanges it for a short-lived signed entry token (one per user).
5. **Reserve.** Only token holders reach `/reserve`; the gateway checks the token at the edge.

At sell-out the status object flips to "sold out" and every waiting client sees it from the CDN. Sizing: 24 Redis primaries absorb the 500K joins/sec peak with about 1.6x headroom (section 3.9). On an unscheduled spike the edge sheds excess joins with a retry page until autoscaling catches up (section 2.7). Mechanics such as the clock source, watermark durability, anti-abuse and failover are in [Appendix A.1](APPENDIX-protocol-details.md).

**Rate limiting.** Edge rate limits (CDN/WAF) protect join, status and enter traffic, which can reach ~500K requests/sec. The gateway applies per-user and per-IP limits to `/reserve`. A global cap on payment calls (about 90% of the provider's rate limit) protects the provider.

**Bot protection.** A managed challenge at the edge issues a signed cookie that is checked at the edge, so there is no per-join call to a third party. Behavioural signals at the WAF catch uniform timing and datacenter IPs. Entry tokens are short-lived, signed and bound to the user.

**Request coalescing.** The gateway coalesces identical reads of the inventory count: 10,000 requests in a 500 ms window become one cached response.
---

### 2.3 Inventory Reservation Design

**Core idea.** Inventory is a counter in Redis, not a row in the database. Taking a unit is one atomic Redis operation: check the counter, decrement it and create a hold with a TTL. There is no read-modify-write race, so no double-sell, and no hot database row.

**Lifecycle of a unit**

| Step | What happens |
|---|---|
| Reserve | The unit is held for the user for about 10 minutes. A retry of the same request does not take a second unit, and a user can hold at most one unit per drop. |
| Pay | When checkout starts the hold is *pinned*: it can no longer expire, so the unit cannot go to someone else while a payment is in flight. |
| Confirm | The payment succeeded. The sale is final and the unit is never returned. |
| Release | The payment definitively failed, so the unit returns to stock. An abandoned hold simply expires, and a background reaper returns the unit within about a second. |
| Unknown outcome | The provider timed out. The hold stays pinned, and reconciliation asks the provider for the payment and then confirms or releases. |

**Guarantees.** No oversell: units leave the counter atomically and come back only by release or expiry, never after a confirm. No double charge: every payment call carries a server-derived idempotency key. A paid user always ends up with a unit or a refund. See the state machine (`diagrams/reservation-flow.mermaid`) and the sequence (`diagrams/reservation-sequence.mermaid`).

**Hot key.** One Redis primary serves about 100K operations/sec and the peak needs roughly half of that (section 3.9). If an item ever needs more, the counter can be split into independent sub-counters on different nodes.

**Redis failure.** Replication is asynchronous, so a promoted replica can be about a second behind. Recovery: pause the drop, let in-flight payments drain, run reconciliation, re-seed the counter from the payments that actually exist (not from the possibly stale replica), and resume. A final guard in Postgres refuses and refunds any order beyond the unit total. The exact protocol, the Lua scripts (`scripts/redis/`) and the models and tests that check it (`verification/`) are in [Appendix A.2 and A.4](APPENDIX-protocol-details.md).
---

### 2.4 Async Order Pipeline

**Queue Choice: Kafka**

Already operated in the stack; well-understood operationally. Key properties needed:
- Durable, replayable event log
- Per-partition ordering (needed for idempotency)
- Consumer group support (independent consumers for order processing, analytics, notifications)

**Producer settings**: `acks=all`, `enable.idempotence=true`, replication factor 3 with `min.insync.replicas=2`, and a bounded `delivery.timeout.ms`. A publish that still fails goes to the outbox.

**Partitioning Key**

Partition by `user_id` (or `reservation_id`). This ensures all events for a given reservation are processed in order by the same consumer. It also distributes load across partitions (high cardinality key).

Do **not** partition by `item_id` — that would create a hot partition for a popular item, defeating the purpose.

**Event Schema (order.created)**

```json
{
  "event_id": "uuid",
  "reservation_id": "uuid",
  "user_id": "uuid",
  "item_id": "uuid",
  "drop_id": "uuid",
  "idempotency_key": "uuid",
  "psp_charge_id": "string",
  "amount_cents": 7500,
  "currency": "USD",
  "created_at": "ISO8601",
  "schema_version": "1"
}
```

**Idempotency**

Each reservation attempt carries a client-generated UUID idempotency key (ADR 004), claimed in Redis as `idempotency:{drop_id}:{user_id}:{key}` with `SET … NX EX 30` before any inventory is touched (scoped by the authenticated user, so one user can neither read another user's cached result nor block their key; the value sent to the PSP is a server-derived hash of user, drop and client key, never the raw client value); the final result replaces the claim (24 h TTL). The 3-attempts-per-user cap is a separate counter (`attempts:{drop_id}:{user_id}`), so several attempts never collide on one key; it is incremented only when a new key is claimed, never by a retry of an existing one. The key is:
1. Sent to the PSP as the idempotency key on the charge call, in the server-derived form (a hash of user, drop and client key)
2. Stored in Postgres with the order record (the derived key, unique together with `drop_id`)
3. Checked before any retry — if a record exists for this key, return the existing result without re-processing

**Ordering Guarantee**

Kafka guarantees ordering within a partition. Since we partition by `user_id`, all events for a user are ordered. Cross-user ordering is not required (and not guaranteed). This is the deliberate trade-off: FIFO waiting room positions are approximate at the per-second granularity; strict global FIFO across the entire order pipeline is not attempted.

---

### 2.5 Data Store Allocation

| Data | Store | Rationale |
|---|---|---|
| Inventory counters | Redis Cluster | Atomic ops, sub-millisecond, horizontal sharding |
| Reservation holds (TTL) | Redis (same cluster) | TTL is a native Redis primitive |
| Waiting room queue | Redis Sorted Sets (128 shards, dedicated cluster) | O(log N) insert; ~1.5 GB for 10M entries |
| Ticket and entry-token markers | Waiting-room Redis | Fast, ephemeral, off the inventory cluster |
| `/reserve` rate-limit counters | Gateway-owned Redis (separate from inventory) | Keeps non-inventory traffic off the inventory primary |
| Orders (source of truth) | PostgreSQL (RDS Multi-AZ) | ACID, strong consistency, audit trail |
| Payment records | PostgreSQL (same) | Foreign key to order; must be in same transaction |
| Product catalog / event details | PostgreSQL (read replica) + CDN cache | Low write rate; cache heavy |
| Idempotency key index | Redis (with TTL) + PostgreSQL | Redis for fast lookup; Postgres for durability |
| Order events (pipeline) | Kafka | Replay, fan-out to consumers |
| Analytics / reporting | ClickHouse | High-throughput inserts, fast aggregations |
| Session / auth tokens | Session store (separate from the inventory and waiting-room clusters) | Fast lookup, TTL |

**Why not DynamoDB / Cassandra for orders?**

Orders require cross-table ACID transactions (order + payment in one commit). PostgreSQL handles this naturally. Cassandra's eventual consistency is not acceptable for order records. DynamoDB is an option but introduces another managed service; PostgreSQL is already in the stack.

---

### 2.6 Caching Strategy

**CDN (CloudFront / Fastly)**
- Event pages, catalog: 60-second TTL (acceptable staleness for browsing)
- Inventory count display: 10-second TTL (visual only; not authoritative)
- Waiting room page: no-cache (dynamic, real-time)
- API responses for `/items`: 30-second TTL with `stale-while-revalidate`

**Redis (Application Cache)**
- Item details (name, price, description): 5-minute TTL, invalidated on update
- User session / auth: 30-minute sliding TTL
- Idempotency keys: 24-hour TTL
- Rate limit counters: 1-minute sliding window

**Local In-Process Cache**
- Pre-loaded item metadata for active drops: refreshed every 30 seconds from Redis
- Avoids a Redis round-trip on every reservation request for static drop metadata

**Cache Invalidation**
- Write-through on item updates: app writes to Postgres, then updates Redis cache, then emits a CDN purge request
- For high-volume drops: pre-warm CDN cache 5 minutes before the drop opens (hit `/items/{id}` from a warmer service to populate edge nodes)

---

### 2.7 Pre-Warming vs. Autoscaling

**Scheduled Drops (predictable)**

30 minutes before a known drop:
1. Kubernetes HPA is manually overridden via a pre-scale job: reservation service scaled to 3x normal pod count, and the waiting-room service scaled to its join-burst size (hundreds of pods); the waiting-room Redis cluster is already at its full 24 primaries
2. Redis Cluster is pre-seeded with inventory counter (`SET inventory:{drop_id}:item_id 50000`)
3. CDN cache warmer runs against all catalog/event pages
4. Database connection pools at their upper bounds, confirmed healthy
5. Canary traffic routed to new pods to confirm they're ready
6. PagerDuty alert silence window opened (expected high noise during drop; only real anomalies should page)

**Unscheduled Spikes (viral/bot-driven)**

The virtual waiting room acts as a natural buffer — it absorbs traffic before it reaches the reservation service. Autoscaling takes 2–4 minutes (see 5.4) while the waiting room and the warm floor hold users; the < 3 minute goal is the time to restore full capacity, not the time to start absorbing load. The waiting-room join tier is the first thing a viral spike hits, so it cannot rely on autoscaling alone: it keeps warm capacity (3.1) and the edge sheds excess joins with a cached "try again in N seconds" page (clients retry with jitter) until it catches up. At the 50-pod floor the join tier serves ~100K rps, so in an unscheduled spike about 80% of joins are shed for the first ~3 minutes: the room fills over minutes, not 20 s, and ordering is by first successful join. Only a pre-scaled drop admits the full 500K/sec.

Autoscale signals, per component (each tier scales on the signal that actually measures its own backlog):
1. **Reservation Service and Waiting Room Service** (request-serving tiers): in-flight requests per pod and p95 latency — these rise within seconds of a surge
2. **Order Workers and Notification Service** (Kafka consumers): consumer lag and lag age
3. **Request queue depth at the API gateway** (500ms threshold) as an extra early signal for the request tiers
4. **CPU** (used as a floor check only, not a primary signal — CPU lags by 2–5 minutes)

Kafka lag also acts as a brake: the slot dispatcher admits fewer users while order-pipeline lag is rising, so a slow consumer slows the front door instead of building an unbounded backlog.

Kubernetes KEDA (event-driven autoscaler) scales the Kafka consumers on lag and the request tiers on Prometheus metrics (in-flight requests, p95), bypassing HPA's CPU limitation.

---

## 3. Scalability, Performance & Fault Tolerance

### 3.1 Horizontal Scaling Model

All services on the reservation path are **stateless**: no in-process state that isn't re-derivable from Redis or Kafka. This means any pod can handle any request; load balancers distribute freely.

Pod types and their scale behavior:
- **Reservation Service**: scales on in-flight requests per pod and p95 latency. 50–500 pods.
- **Order Worker** (Kafka consumer): scales on `order.created` consumer lag. 10–64 pods (at most one consumer per partition; raise the partition count to scale further).
- **Waiting Room Service**: scales on requests/sec per pod (join and enter calls; status polls are served by the CDN). 20–300 pods (20 off-peak, 50 at the peak-hour floor; ≈2K rps each, so up to ~600K rps at the top end of a join burst).
- **Notification Service**: scales on `order.confirmed` Kafka lag. 5–50 pods.

**Why CPU alone is too slow:**

CPU is a trailing indicator. Under a sudden 250x spike, the CPU metric seen by the HPA controller is an average over the last 15–30 seconds (scrape interval + evaluation period). By the time CPU crosses the scale-out threshold, the system has already been saturated for 30+ seconds. In-flight requests and gateway queue depth, in contrast, start rising within seconds of a traffic increase and are a direct proxy for "how much work is queued that we can't yet process" (for the Kafka consumers, the equivalent is consumer lag).

**Warm Capacity**

For scheduled drops: reservation service is pre-scaled (see 2.7). For unscheduled: maintain a minimum of 2x normal pod count at all times during peak hours (e.g., 8 AM – midnight in each region). The waiting-room service keeps a floor sized for ~100K join rps (about 50 pods), and the waiting-room Redis cluster is always at its full 24 primaries, because live resharding is too slow to rely on mid-spike. Joins beyond what the floor can serve are shed at the edge (WAF/CDN) with a cached retry page until autoscaling catches up in under 3 minutes. The cost is a fraction of the risk of a cold autoscale during a viral event.

---

### 3.2 Sharding and Partitioning

**Inventory counters**: different drops and items spread across Redis Cluster primaries, but one item's counter, holds and expiry index share a hash tag and live on one primary (enough for ~10K reservations/sec). Sub-counter sharding for a hotter item is described in 2.3.

**Kafka partitions**: 64 partitions on `order.created`. Partitioned by `user_id`. Max throughput per partition at 1MB/s message rate; 64 partitions ≈ 64MB/s, well above what 50K orders/drop needs.

**PostgreSQL**: The orders table is partitioned by drop (one partition per drop, created before it opens). This isolates hot partitions per drop and allows dropping old partitions for archival. Each active drop's partition fits in the PG shared buffer; queries stay in-memory. Order Workers connect through PgBouncer (transaction pooling) and insert in batches of 100–500, so a few dozen transactions per second carry the ≤2,250 orders/sec the PSP cap allows. A unique index on a partitioned table must include the partition key, so uniqueness of the derived `idempotency_key` and of `psp_charge_id` is per drop — `(drop_id, idempotency_key)` and `(drop_id, psp_charge_id)`, and `ON CONFLICT` names those columns. Collisions across drops cannot occur because the derived key already includes the drop.

**Single hot partition avoidance**: By partitioning Kafka on `user_id` (not `item_id`), a single popular item does not create a Kafka hot partition. Each user's events are distributed across the 64 partitions.

---

### 3.3 Backpressure and Load Shedding

**What to reject first (priority order):**

1. Unauthenticated requests to the reservation path → 401 immediately (no origin hit)
2. Requests without a valid waiting room entry token → 429 with `Retry-After` and waiting room redirect
3. Requests over per-user rate limit → 429 with `X-RateLimit-Reset` header
4. Requests when inventory is 0 → immediate 410 Gone, served from a 2-second gateway-local sold-out flag so a sold-out drop costs no Redis call per request (re-checked every 2 s because the reaper can return units)
5. Non-critical read paths (analytics, recommendations) → 503 with graceful degradation message

**Degradation tiers:**

| Tier | Condition | Action |
|---|---|---|
| Normal | Queue lag < 10s | All features active |
| Elevated | Queue lag 10–60s | Disable non-critical reads; increase waiting room hold time |
| Critical | Queue lag > 60s | Stop issuing new entry tokens; waiting room only; disable inventory browsing |
| Emergency | Reservation success rate < 50% | Kill switch: pause the drop; communicate via status page |

**Graceful degradation messaging:** Users see "High demand — your place in line is held" rather than error pages. The waiting room position is preserved even if the backend is shedding load.

---

### 3.4 Retries, Backoff, and Jitter

**Client-side (browser/mobile):**
- Exponential backoff starting at 1s, max 30s, with **full jitter**: sleep = random(0, min(30s, 1s × 2^attempt))
- Max 5 retries for transient errors (5xx, timeout) and for 429 or a refused join that carries `Retry-After`, honouring that delay; no retry on other 4xx
- Waiting room position is preserved across retries (the ticket is re-validated, not re-queued)

**Internal service-to-service:**
- Reservation Service → Redis: 3 retries, 50ms base, 2x multiplier, full jitter
- Reservation Service → PSP: 2 retries, 500ms base, only on fast failures (connection errors, 5xx). A timeout is never retried inline: the hold is pinned and reconciliation resolves it with the same idempotency key (the PSP has its own rate limits; aggressive retries make it worse)
- Order Worker → PostgreSQL: 5 retries, 100ms base, 2x multiplier, capped at 5s

**Preventing retry storms:**
- All retry loops use full jitter (not equal jitter) to prevent synchronized retry waves
- Circuit breakers (see 3.5) open before retry budgets are exhausted
- Clients receive a `Retry-After` header with a server-computed backoff value during 429/503 responses

---

### 3.5 Circuit Breakers, Bulkheads, Timeouts

**Circuit Breakers (a standard library such as sony/gobreaker):**

| Boundary | Threshold | Half-open probe |
|---|---|---|
| Reservation Service → Redis | > 50% failures over 5s (min 50 calls) | 1 request every 5s |
| Reservation Service → PSP | > 20% timeouts, errors or slow calls (> 2 s) over 10s (min 100 calls) | 1 request every 10s |
| Order Worker → Postgres | > 50% failures over 10s (min 20 calls) | 1 request every 5s |
| API Gateway → Reservation Service | p99 > 2s for 20s | Gradual traffic shift |

Thresholds are failure rates over a window with a minimum call volume, not fixed counts: at 10K+ calls/sec a fixed count such as "10 failures" would trip on ordinary noise. When the PSP breaker is open no charge is attempted, so the hold is released at once instead of being pinned; the slow-call rule makes the breaker open within ~2 s, which bounds how many holds a PSP outage can pin.

**Bulkheads (thread/goroutine pool isolation):**
- PSP calls run in a separate goroutine pool (a per-pod cap of fleet ceiling ÷ pod count, ≥ 225 at the 50-pod floor) — a PSP slowdown doesn't block reservation logic. The fleet-wide ceiling is rate × timeout (2,250/s × 5 s ≈ 11K in-flight in the worst case), divided across pods
- Kafka producers have a separate connection pool from Redis clients
- Read traffic (catalog, browsing) is handled by separate pods from the reservation path — a read overload cannot exhaust reservation service resources

**Timeouts:**
- API Gateway → Reservation Service: 1s hard timeout on `/reserve` (the hold step); 8s on `/checkout` (5s PSP timeout plus margin), otherwise the gateway would cut off payments the PSP is still processing
- Reservation Service → Redis: 100ms
- Reservation Service → PSP: 5s (PSP's own SLA)
- Order Worker → Postgres: 2s
- All HTTP clients have a connect timeout (500ms) separate from the read timeout

---

### 3.6 Idempotency and Exactly-Once Effects

- Every purchase attempt carries a client-generated idempotency key, scoped to the user and the drop. The first thing the service does is claim it, so a retry returns the saved result or "in progress" and can never start a second purchase.
- The payment-provider calls use a server-derived key, so a retried or replayed call returns the original payment instead of a second charge.
- Kafka delivery is at-least-once. The order worker inserts with a unique key (drop plus idempotency key), so a duplicate event is a no-op.
- Net effect: each purchase has exactly one hold, one payment and one order, however many times any step is retried. The full lifecycle is in [Appendix A.3](APPENDIX-protocol-details.md).
---

### 3.7 Partial Failure Handling

| Failure | What happens |
|---|---|
| Payment succeeded but the order write fails | The hold is already confirmed. The order event is retried (through an outbox, rebuilt from the provider's payment record if needed), the idempotent order worker never creates duplicates, and repeated failures go to a dead-letter topic. |
| Hold expires before checkout starts | The reaper returns the unit and a later checkout is refused before any charge is made. |
| Pod crashes after the charge | The hold is pinned, so the unit stays reserved. Reconciliation finds the payment and confirms it. |
| Payment provider times out | The hold stays pinned. Reconciliation asks the provider, then confirms or releases. |
| Order worker crashes mid-event | Kafka redelivers the event and the idempotent insert makes that safe. |
| Redis primary fails | Brief 503s while a replica is promoted. The drop is paused automatically, the counter is re-derived from payments, and the drop reopens, all inside the 5-minute RTO. |
| Postgres failover | Order writes pause for 30–60 s, Kafka retains the events and workers replay them. The reservation path is unaffected. |

**Reconciliation (every 5 minutes)** compares the provider's payments, our orders and the holds in Redis, repairs what it safely can and alerts on the rest. All refunds, whoever triggers them, go through one refund service keyed per reservation, so a reservation is refunded at most once. Postgres keeps a final guard that refuses and refunds any order beyond the unit total. The re-seed procedure and the per-failure mechanics are in [Appendix A.4](APPENDIX-protocol-details.md).
---

### 3.8 Multi-Region and RPO/RTO

**Active-Active for Reads, Active-Passive for Writes:**

For the inventory decrement (the write that matters most), we use a **single write region per drop**. This avoids split-brain: two regions cannot both decrement the same counter and oversell.

- Write region assignment: pre-configured per drop (e.g., item sold primarily in US → us-east-1 is write primary)
- Other regions forward reservation writes to the write region (adds ~100ms cross-region latency but preserves correctness)
- All regions serve reads from local Redis replicas and CDN

**Failover:**
- If the write region is unreachable: waiting room stops issuing entry tokens; existing token holders get a "high demand, please wait" message; automated failover promotes another region as write primary (using a distributed lock in a geo-replicated Redis or a small ZooKeeper cluster)
- Target RTO: 5 minutes (automated) for region failure
- Target RPO: 30 seconds (Postgres streaming replication lag to standby)
- The waiting room follows the same single-write-region rule: its Redis cluster lives in the drop's write region, other regions forward join/enter calls (≈80–130 ms, outside the 500 ms hold-step target), and status polls come from the global CDN.
- Tickets are signed and carry their own score, so after a region failover the new waiting-room cluster can honor every existing ticket without having the old sorted sets and the queue order is preserved. Only the one-ticket-per-user dedupe set is lost; a user who re-joins after the failover then holds two valid tickets, and the per-user `SET NX` at `enter` ensures they still mint only one token.

**Data Replication:**
- PostgreSQL: streaming replication to standby in another AZ (synchronous for the last WAL record before commit — RPO approaches 0 within a region); async replication to cross-region read replica
- Redis: Redis Cluster with replicas in each AZ; cross-region replication for non-inventory data (the catalog cache) via active-active Redis Enterprise or a custom sync job; inventory is never replicated active-active (ADR 006)
- Kafka: MirrorMaker 2 replicates topics cross-region (async; RPO ~5s for order events)

**99.95% Availability:**
- Each region is independently deployable; Multi-AZ within a region for all stateful services
- Deployments use rolling updates with pod disruption budgets (never take down more than 10% of pods at once)
- Dependency outages: if the waiting-room Redis cluster is degraded, joins fall back to stateless signed tickets (no `ZADD`; the score comes from the pod clock clamped above the last published watermark, so it can never be below the watermark, but an NTP-skewed pod can place a joiner slightly ahead of others who joined at the same moment, so ordering fidelity is deliberately reduced in this mode; duplicate tickets are caught at `enter`, and after a failover those `enter` markers are lost too, so the per-user unit cap in the inventory cluster is what bounds duplicate tokens) so the queue keeps accepting users at reduced fidelity; catalog reads are served from the CDN even if the origin is down

### 3.9 Capacity Check: Does the Design Fit the Numbers?

Each constraint from the brief, the load it creates, where that load lands and the headroom. The binding constraint is the PSP (≈2,250 charges/sec at two API calls each), not our own stack.

| Constraint | Load it creates | Where it lands | Headroom |
|---|---|---|---|
| 500K req/sec peak, 50:1 read:write | ≈490K reads, ≈10K writes/sec. About 95% of reads are CDN hits, leaving ≈25K read rps at origin; during the join burst the origin sees up to ~500K rps of joins | CDN; Waiting Room pods (20–300 × ~2K rps = up to 600K rps); API pods (50–500 × ~500 rps = 25K–250K rps) | ≥1.2x on joins at 300 pods; steady ≈35K rps needs ~70 of the 500 API pods (≈7x at the ceiling), so the floor of 50 pods must scale out within the < 3 min target |
| 10M users in the waiting room | Joins at ≤500K/sec, so the room fills in ≥20 s; ≈1.5 GB RAM | `join` script on 24 primaries (≈60K/s each ≈ 1.4M/s, ≈0.8M/s after shard imbalance); 128 logical shards | ≈1.6x on write rate, memory is trivial |
| 10M users polling for position | 10M ÷ ~45 s average interval ≈ 220K polls/sec of one shared object | CDN cache (2 s TTL), zero origin load; together with the joins the edge peak is ≈720K req/s | Bounded by CDN capacity, not by us |
| Sell-out (≈10M users still waiting) | `state: sold_out` in the cached status object; no per-user work | CDN cache | No origin or Redis cost |
| Admission to checkout | N = min(capacity, 2,250 ÷ conversion rate), for example 4.5K/sec at 50% conversion, plus ~25K Redis ops/sec for the dispatcher | Waiting-room cluster, `enter` endpoint | Trivial |
| 10K reservations/sec | The reserve script (~25 µs each, ≈10K/s) plus ≈2.25K/s each of pin, confirm, PSP-ID write and result write ≈ 40–50% of the single-threaded primary at peak (a CPU-time estimate, to be confirmed by load test) | Inventory Redis primary | ≈2x; the peak lasts only seconds because the gateway sold-out flag stops traffic after sell-out, and counter sharding (2.3) is the safety valve |
| 50K inventory units | At most 50K live holds, 50K expiry-index entries | Inventory Redis | Trivial |
| PSP rate limit ≈5K/sec, 5 s timeout | Charges capped at 2,250/sec (two calls each), so 50K units are paid in ≥22 s; in-flight ≈ rate × latency = 2,250 × 2 s ≈ 4.5K (≈11K worst case at the 5 s timeout) | Per-pod bulkheads, circuit breaker, global token bucket | By design the PSP is never exceeded |
| Order pipeline | ≤2,250 events/sec × ~1 KB ≈ 2.3 MB/sec | Kafka: 64 partitions (~64 MB/sec) | >10x |
| Order persistence | ≤2,250 inserts/sec in batches of 100–500 ≈ 5–23 transactions/sec | Postgres behind PgBouncer | >10x |
| Hold recycling | Up to 4,000 releases/sec; 50K simultaneous expiries drain in ≈13 s | Reaper, inventory Redis | Adequate |
| p99 < 500 ms on the hold step | Gateway JWT check ≈5 ms + app ≈10 ms + 3–4 same-AZ Redis calls ≈1–2 ms each ≈ well under 100 ms typical; cross-region forwarding adds 80–130 ms | Reservation Service, inventory Redis | ≈3x against 500 ms |
| 99.95% availability (≈262 min/yr) | Multi-AZ everywhere; Redis failover < 30 s; Postgres failover 30–60 s (off the hot path) | See 3.8 | One region failure at the 5 min RTO uses ~2% of the budget |

What would break first as load grows, in order: the PSP rate limit (raise it or add a second PSP route), then the single inventory slot (the counter-sharding option in 2.3), then Waiting Room pod count (autoscaled).

---

## 4. Load Testing & Observability

### 4.1 Load and Chaos Testing Plan

**Three test profiles (see scripts/load_test.js).** All are modelled as a *request rate* (requests per second), not as virtual users: a VU is not a request rate (50K VUs with a couple of seconds of think time is only ~25K req/sec), so VU counts cannot represent a 500K req/sec peak.

**Spike Test** (most critical):
- Ramp from ~2% to the target rate in 30 seconds (mimics a drop opening), hold for 5 minutes, ramp down over 2 minutes
- Target: 500K requests/sec in total, split 50:1 between browse reads (`GET /items/{id}/count`) and purchase writes (`/reserve` then `/checkout`), i.e. ≈10K write requests/sec. One k6 instance sustains roughly 5–10K requests/sec, so the full run is distributed (~100 instances via the k6 operator, each started with `TARGET_RPS`)
- Assert: reservation hold p99 < 500ms, checkout p99 < 3s, zero oversell (verified by reconciliation), error rate < 0.1%

**Soak Test**:
- Constant 2,000 requests/sec in total (normal steady state, split across instances) for 4 hours
- Checks: memory leaks, goroutine leaks, Redis key expiry behavior, Kafka consumer lag drift

**Stress Test**:
- Ramp to 1,000,000 requests/sec (2x peak); find the breaking point
- Identify which component fails first (expected: Redis connection pool at extreme load)
- Verify graceful degradation at breaking point (waiting room, not 500 errors)

**Dependency Failure Injection (Chaos):**

| Scenario | Tool | Expected behavior |
|---|---|---|
| Redis node failure | Kill redis-server pod | Circuit breaker opens; 503 with retry |
| PSP timeout (5s delay) | Chaos Mesh / Toxiproxy | Bulkhead isolates; orders queued; no timeout cascade |
| Kafka partition leader reelection | Kafka CLI partition reassign | Consumer lag spike; catches up within 30s |
| Inventory Redis primary failover mid-sale | Kill the primary under spike load | Counter re-derived before tokens resume; reconciliation proves zero oversell; charges with no hold are voided |
| Hold reaper stopped | Scale the sweeper to 0 for 5 min | `expired_holds_overdue` alert fires; sweep catches up on restart (~4,000 units/sec); no unit lost or double-released |
| Postgres failover (Multi-AZ) | RDS failover API | 30–60s downtime; order writes fail; Kafka retains events; replayed on recovery |
| Network partition between regions | Chaos Mesh | Write region isolated; waiting room holds users; no oversell |

**Game Day Approach:**
- Monthly game day before any major scheduled drop
- Involve on-call engineers, SRE, and product manager
- Run chaos tests against a production-like staging environment with realistic data volumes
- Document findings in an incident retrospective format; feed back into runbook

---

### 4.2 Observability: Signals That Matter

**Metrics (Prometheus + Grafana):**

| Signal | Why it matters | Alert threshold |
|---|---|---|
| `reservation_success_rate` | The SLI from 4.3 (sold-out, rate-limited and invalid-token responses are excluded): core health of the reservation path | < 99% for 60s |
| `inventory_hold_count` | Active reservations; should not exceed inventory | > 50K for active drop |
| `kafka_consumer_lag{topic="order.created"}` | Backpressure in the order pipeline | > 1000 messages for 60s |
| `kafka_consumer_lag_age` | Oldest unprocessed message age | > 30s |
| `redis_decr_errors_total` | Inventory decrement failures | > 10 in 60s |
| `psp_timeout_rate` | PSP health | > 5% for 30s |
| `waiting_room_queue_depth` | Informational during a drop (10M waiting is normal); alert only if it grows while `admit_rate` is 0 | Growing with `admit_rate` = 0 for > 60 s |
| `waiting_room_slot_rate` | Entry token issuance rate | Drops > 50% from baseline |
| `expired_holds_overdue` | Index entries past expiry that the reaper has not returned (reaper health) | > 0 for 30s |
| `pending_psp_holds_age` | Age of the oldest entry in the pinned index (unresolved payment outcome) | > 5 min |
| `pending_psp_holds_count` | Pinned holds as a share of inventory (a PSP outage pins units until it recovers) | > 1% of inventory |
| `waiting_room_status_origin_rps` | Requests for the status object that miss the CDN and reach the origin; the 10M polling users are only free while this stays near zero | > 5K rps |
| `error_budget_burn_rate` | 99.95% SLO consumption | > 14.4x over both 5 min and 1 h windows (fast burn) |

**Logs (structured JSON → ClickHouse or CloudWatch Logs Insights):**

Must-have log fields on every reservation request:
```json
{
  "trace_id": "...",
  "user_id": "...",
  "reservation_id": "...",
  "drop_id": "...",
  "idempotency_key": "...",
  "status": "success|sold_out|rate_limited|invalid_token|pending|payment_unknown",
  "latency_ms": 143,
  "redis_hit": true,
  "inventory_remaining": 4231
}
```

**Traces (OpenTelemetry → Jaeger or Tempo):**

Instrument:
- Waiting room join and enter (token mint)
- Reservation service: idempotency claim, Redis Lua hold, PSP call, Confirm, Kafka publish (each as a span)
- Order Worker: Kafka consume, Postgres insert

Under spike conditions, do not sample at 100% — use head-based sampling at 1%, with tail-based sampling (always sample errors and p99+ latency requests).

---

### 4.3 SLIs, SLOs, and Alert Design

**SLIs:**
- Reservation path availability: `successful_reservations / total_valid_reservation_attempts` (excludes rate-limited, sold-out, and invalid-token requests which are correct rejections)
- p99 latency: 99th percentile of reservation request duration
- Error budget: 99.95% availability = 0.05% error budget = 262 minutes/year

**SLO Alerting:**
- **Fast burn alert**: error budget burn rate > 14.4x over both a 5-minute and a 1-hour window (at that rate 2% of the 30-day budget is gone in one hour; requiring both windows avoids paging on a brief blip) → PagerDuty P1
- **Slow burn alert**: error budget burn rate > 2x for 1 hour → PagerDuty P2 (can wait until morning)

**Avoiding alert fatigue during an intentional spike:**
- Pre-configure a "drop window" in the alerting system: for the 30 minutes around a scheduled drop, suppress all non-critical alerts
- Only fire on: oversell detected, error rate > 5%, PSP circuit breaker open, inventory counter negative
- Post-drop: compare actual error budget burn against the pre-drop budget projection; auto-create a postmortem task if burn exceeded plan

---

### 4.4 Real-Time Anomaly Detection

**Oversell detection:**
- Reconciliation job runs every 5 minutes: `confirmed_orders > inventory_total` → P0 alert, automatic hold on new reservations
- Real-time: a Kafka Streams job consuming `order.created` events counts confirmed sales per item; if count exceeds `inventory_total`, it emits an `oversell.detected` event which triggers an immediate inventory lock

**Duplicate charge detection:**
- Order Worker checks for existing `psp_charge_id` in Postgres before inserting
- Daily full-ledger reconciliation against the PSP report (the 5-minute job already resolves recent charges by stored ID): any charge_id in PSP that doesn't match a confirmed order → alert + automatic refund through the keyed refund service

**Stuck reservations:**
- The reaper normally returns expired holds within seconds. A watcher job alerts on index entries more than 30 seconds past their expiry (reaper down or stuck) and runs the sweep itself
- It also alerts on `pending_psp` holds older than 5 minutes with no order in Postgres — those are payments whose outcome reconciliation has not resolved

---

### 4.5 Runbook: Live Incident During a Drop

See [docs/RUNBOOK.md](RUNBOOK.md) for the full runbook.

**Quick reference kill switches (available without code deployment):**

| Kill Switch | Mechanism | Effect |
|---|---|---|
| Pause the drop | Set `drop:{drop_id}:status` = `paused` in Redis | Waiting room stops issuing entry tokens; existing tokens rejected |
| Stop reservation service | Scale to 0 pods (Kubernetes) | All reservations return 503; waiting room holds users |
| Enable inventory floor | Set `drop:{drop_id}:floor` = N in Redis | The reserve script stops selling once remaining ≤ N (holds back N units as safety stock) |
| Rate limit tighten | Update Kong rate limit config (no deploy) | Halve per-user and per-IP limits immediately |
| PSP bypass mode | Feature flag `ff:psp_bypass` = 1 | Queue payment for async processing. The user sees "payment pending", never "confirmed": the hold is already pinned, and it is confirmed only when the async charge succeeds (released, and the user told, if it fails). A queued payment is never reported as paid before it actually is. Unlike a breaker-open outage, where no charge is attempted and the hold is released at once, bypass deliberately queues the charge, so the hold stays pinned. Bypass holds are marked (`mode=queued`) and reconciliation applies the queue SLA (30 minutes) to them instead of the 60 s grace, so a queued payment is never mistaken for "no charge" |

---

## 5. Trade-off Analysis

### 5.1 Fairness (FIFO Waiting Room) vs. Throughput

**Chosen**: FIFO waiting room with approximate ordering (1-second granularity).

**The trade-off**: True global FIFO across 10M concurrent users requires a strongly-consistent, totally-ordered queue. This is expensive: a linearizable queue backed by Paxos/Raft (like etcd) cannot handle 10M concurrent writes at sub-10ms latency. A single Redis sorted set is single-leader and provides ~100K writes/sec — not enough for the 500K/sec peak arrival rate.

**Resolution**: Within the first seconds of a drop opening, hundreds of thousands of users per second hit the waiting room. We accept that users who arrive within the same 500ms window are assigned a **random position within that window** (sorted set score = `arrival_timestamp_ms + random(0, 500)`). This is perceived as fair by users (you got there within the same half-second) and avoids a linearizability bottleneck. The arrival rate itself is absorbed by sharding the room across 128 sorted sets on a dedicated 24-primary Redis cluster (section 2.2); ordering is by score, and because admission is a single score watermark, every shard is drained in the same global score order.

**Alternative rejected**: Lottery-based access (random selection from waiting users). This maximizes throughput but is perceived as deeply unfair by users who showed up early.

### 5.2 Strong Consistency vs. Availability Under Partition

**Chosen**: Strong consistency for inventory decrement; eventual consistency for inventory count displays.

The **CAP theorem** forces a choice during network partitions. For the reservation write path, we choose **CP** (consistency over availability): if the write region is unreachable, reservations pause. We do not allow cross-region writes that could oversell.

For read paths (inventory count displays, catalog), we choose **AP**: serve stale data from cache rather than returning errors. A user seeing "47 remaining" when it's actually 0 is acceptable; a user buying a ticket that doesn't exist is not.

### 5.3 Synchronous vs. Asynchronous Confirmation

**Chosen**: Synchronous reservation + payment confirmation; asynchronous order persistence and notifications.

**Synchronous**: User receives a "you're confirmed" response before the HTTP connection closes. This requires the reservation (the Redis hold) and payment (PSP) to both complete synchronously. PSP calls add ~500ms–2s latency but are unavoidable for user experience. For this reason the 500 ms p99 target applies to the hold step, and payment confirmation has its own p99 target (< 3 s).

**Asynchronous**: Order Worker persists the confirmed order to Postgres asynchronously. User is confirmed before the DB write; if the DB write fails, the reconciliation job detects and repairs it. This is acceptable because the payment has succeeded and the reservation is confirmed in Redis.

**Alternative**: Fully async (queue the order, confirm to user later). This maximizes throughput but requires a polling or push mechanism for the user to receive their confirmation. Acceptable for some use cases (airline tickets, event registrations with lead time) but not for flash sales where users expect immediate confirmation.

### 5.4 Over-Provisioning vs. Autoscaling Lag

**Chosen**: Hybrid — pre-warm for scheduled drops; maintain 2x steady-state baseline for unscheduled; autoscale as a secondary mechanism.

Pure autoscaling has an inherent lag: 2–4 minutes from metric threshold to new pods serving traffic (metric scrape delay + HPA evaluation period + pod startup time + readiness probe time). During a 250x spike that lasts 5–15 minutes, this lag consumes a significant fraction of the incident window before capacity is restored.

Pre-warming eliminates the lag for scheduled events. For unscheduled events, the virtual waiting room absorbs the initial surge while autoscaling completes — the waiting room is effectively a free buffer that buys time.

The cost: running 2x baseline capacity during peak hours in each region — roughly 2x the baseline compute cost in those hours, and briefly 3x when pre-scaled for a scheduled drop. This is a deliberate trade: we pay for spare capacity in exchange for a much lower risk of a cold-start failure during a viral event.

### 5.5 Build vs. Buy

| Component | Decision | Rationale |
|---|---|---|
| Queue | Build on Kafka (already operated) | Low marginal cost; familiar ops model |
| Waiting room | Build on Redis sorted sets | A managed waiting room (Queue-it, Cloudflare Waiting Room) is a credible buy. We build because admission must be driven by our own limits (PSP cap, remaining inventory, Kafka lag) and to avoid per-user vendor pricing at 10M users; revisit if team capacity is short |
| Bot protection | Buy (Cloudflare Turnstile or similar) | High adversarial sophistication; buy expertise |
| Rate limiting | Buy (Kong plugin for `/reserve`; CDN/WAF rules at the edge) | Standard, low-risk |
| Circuit breakers | Reuse an open-source library (e.g., sony/gobreaker) | Thin library; not a core vendor dependency |
| Observability | Buy (Datadog or Grafana Cloud) | High value, complex to self-host |

---

## 6. Execution Plan

### Phase 0 (v0) — Stabilize Current System (Weeks 1–2)

**Goal**: Stop the bleeding without a full rebuild.

Changes:
- Add PgBouncer connection pooler in front of PostgreSQL
- Add a Redis `DECR`-based inventory check in front of the DB write (doesn't fix the race condition, but reduces DB load by ~80%)
- Add per-user rate limiting at the API gateway (Kong or Nginx)
- Enable CloudFront for catalog and event pages with 30-second TTL

**Validation**: Load test at 20K req/sec (10x normal). Confirm p99 < 2s; no connection pool exhaustion.

**Risk**: Minimal code change; reversible. Redis DECR is not yet authoritative — still use DB as final arbiter.

---

### Phase 1 (v1) — Core Redesign (Weeks 3–8)

**Goal**: Implement the atomic inventory system, async order pipeline, and virtual waiting room.

Changes:
- **Atomic inventory**: Replace DB-based inventory check with Redis Lua DECR as the authoritative counter; DB becomes a record of confirmed orders only (for a drop on v1 the DB inventory rows are updated from confirmed orders for audit only; authority switches per drop, between drops, never mid-drop)
- **Virtual waiting room**: Deploy the waiting room service, its dedicated Redis cluster and the CDN-cached status object; integrate entry token validation at API gateway
- **Async order pipeline**: Deploy Kafka producer in Reservation Service; deploy Order Worker consuming `order.created`; Postgres write moves to Order Worker
- **Idempotency**: Add idempotency key generation and validation throughout the reservation-to-payment path
- **Observability**: Deploy Prometheus + Grafana with the signal set from Section 4; add OpenTelemetry instrumentation

**Validation**:
- Shadow traffic: run v1 in parallel with v0 for 1 week and compare reservation outcomes; PSP calls are stubbed in shadow mode so no real charge is ever made
- Load test at 200K req/sec (spike profile); assert zero oversell, zero double-charge
- Chaos test: kill Redis node during load test; confirm circuit breaker and 503 behavior
- Canary per drop, never per request: v1 runs one low-stakes drop (or a single item) end to end while every other drop stays on v0. The two inventory authorities never serve the same drop, so they cannot disagree

**Risk**: The cut-over from DB-authoritative to Redis-authoritative inventory is the highest-risk step. Mitigation: run a reconciliation job that cross-checks Redis vs. DB during the shadow period; don't cut over until they match consistently.

---

### Phase 2 (v2) — Scale and Resilience (Weeks 9–16)

**Goal**: Multi-region, full autoscaling, advanced observability, and game day validation.

Changes:
- **Multi-region deployment**: Deploy reservation stack in eu-west-1 and ap-south-1; configure write-region routing per drop
- **KEDA autoscaling**: Replace HPA with KEDA — consumers scale on Kafka lag, request tiers on in-flight requests and p95 latency
- **Counter sharding**: Implement the N-shard inventory counter, only if load tests show one slot is insufficient
- **Chaos testing program**: Monthly game day; Toxiproxy for PSP failure injection; Chaos Mesh for infrastructure failure
- **SLO alerting**: Configure error budget burn rate alerts; create drop-window alert suppression
- **Runbook automation**: Kill switches reachable via ops dashboard (no SSH required)

**Validation**:
- Full game day 2 weeks before next major scheduled drop
- Disaster recovery drill: simulate write-region failure; confirm RTO < 5 minutes
- Load test at 500K req/sec with cross-region traffic distribution
- SLO review: confirm 99.95% over trailing 30 days

---

### Rollback Strategy

Each phase is designed to be reversible:
- **v0 → rollback**: Remove PgBouncer / rate limiting (config change, no deploy)
- **v1 → rollback**: the flag `USE_REDIS_INVENTORY` is set per drop and changes only between drops, never mid-drop, because the two inventory authorities do not see each other's decrements. Rolling back means the next drop runs on the DB-authoritative v0 path; Kafka consumers drain gracefully
- **v2 → rollback**: Disable KEDA; fall back to HPA; remove cross-region routing (single region only)

All rollbacks are executable without a code deployment using feature flags and config changes.
