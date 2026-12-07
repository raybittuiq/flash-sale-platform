# ADR 001: Redis as Authoritative Inventory Counter

**Status**: Accepted  
**Date**: 2026-11-29  
**Deciders**: Platform Engineering

---

## Context

The existing system stores inventory counts in PostgreSQL. Under a 250x spike, the inventory row becomes a hot row: every reservation attempt contends for a lock on a single row. This serializes all writes through PostgreSQL's lock manager, capping throughput at a few hundred reservations/second and causing connection exhaustion.

We need an inventory counter that can handle tens of thousands of atomic decrements per second with sub-millisecond latency.

## Decision

Use **Redis as the authoritative inventory counter** during a drop, with a **Lua script** for the atomic decrement-and-hold operation. PostgreSQL remains the source of truth for confirmed orders; it no longer holds the live inventory count.

The Lua script:
1. Reads the current counter
2. If > 0: decrements it, creates a TTL-based hold record and adds the hold to an expiry index (a sorted set) — in a single atomic operation, and without decrementing again if the same reservation is retried
3. If == 0: returns SOLD_OUT immediately

## Alternatives Considered

| Option | Why rejected |
|---|---|
| PostgreSQL `SELECT FOR UPDATE` + `UPDATE` | Serializes all inventory writes through a single row lock; connection exhaustion at scale |
| PostgreSQL `UPDATE ... RETURNING` with optimistic concurrency | Requires retry loops on conflict; still bounded by DB connection pool and row lock contention |
| DynamoDB with conditional writes | Strong consistency available; but introduces a new managed service not in the existing stack |
| In-memory counter in a single reservation service pod | Eliminates distribution; can't scale horizontally; single point of failure |
| CAS (compare-and-swap) in Redis | Requires a read + write round trip; Lua script is equivalent but atomic in one step |

## Consequences

**Positive:**
- Redis DECR is O(1), atomic, and handles ~100K ops/sec per node — well above the required ~10K reservations/sec (500K req/sec at the 50:1 read:write ratio)
- Lua script execution is single-threaded within Redis: no race condition possible
- Hold keys carry a Redis TTL only as a cleanup safety net (120 s past the nominal hold), and the reaper identifies the user from the index member rather than the key; unpaid holds are returned by a reaper that sweeps the expiry index every 500 ms (up to 2,000 per sweep). Keyspace expiry events are not used for release: they can be lost and fire after the key is already gone
- Decouples the hot write path from PostgreSQL entirely

**Negative / Mitigations:**
- Redis is now on the critical path: a Redis failure blocks all reservations. Mitigation: Redis Cluster with Multi-AZ replicas; circuit breaker with fast fail (503 to user); automated failover < 30s.
- A single hot counter is bounded by one Redis primary (~100K simple ops/sec) against ~40K ops/sec needed at the 10K reservations/sec peak. Mitigation: counter sharding with per-shard hash tags is an optional later step, not needed at the stated scale.
- Counter must be pre-seeded before drop opens (operational step). Mitigation: automated pre-drop setup job.
- Redis is an in-memory store: data is not as durable as PostgreSQL by default. Mitigation: ElastiCache automatic backups (RDB snapshots; AOF is not available with Multi-AZ automatic failover) plus a replica in another AZ; the counter can always be re-derived from the PSP charges (ADR 006), so Redis is a fast copy of that truth, not its only copy. Asynchronous replication can lose the last ~1 second of decrements after a failover, so after a failover the counter is re-derived from the PSP charges before the drop reopens (ADR 006), and the Order Worker keeps a per-item sold-count guard as a final backstop. Redis runs with `maxmemory-policy noeviction`, so a full instance rejects writes loudly instead of silently evicting counters or holds.
