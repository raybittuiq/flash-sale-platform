# ADR 005: Strong Consistency for Inventory; Eventual Consistency for Displays

**Status**: Accepted  
**Date**: 2026-11-29  
**Deciders**: Platform Engineering

---

## Context

CAP theorem: under a network partition, we must choose between consistency (C) and availability (A) for each data type. The system serves two distinct data types with very different requirements:

1. **Inventory decrements** (reservation writes): correctness is critical. Overselling is a severe business and legal problem.
2. **Inventory count displays** (browse reads): "X remaining" shown to users. Staleness is cosmetic.

## Decision

Apply **different consistency models to different data types**:

| Data | Consistency | Model | Rationale |
|---|---|---|---|
| Inventory decrement | Strong (linearizable on the single primary) | Redis DECR via Lua (single Redis leader) | No oversell while one primary is authoritative; replication is asynchronous, so after a failover the counter is re-derived from PSP charges before the drop reopens (ADR 006) |
| Order record write | Strong | PostgreSQL ACID | Financial record; must be durable |
| Inventory count display | Eventual (10–30s stale) | CDN/Redis cache | Cosmetic; doesn't affect correctness |
| Product catalog | Eventual (60s stale) | CDN cache | Low write rate; staleness harmless |
| Waiting room position | Approximate | Redis sorted set (approximate FIFO) | True global ordering infeasible at 10M users |
| Notifications | Eventual | Async Kafka consumer | Delay acceptable; correctness not critical |

## Strong Consistency Boundaries

For inventory: Redis is the **single write leader** per drop (one Redis Cluster leader for the inventory key). All decrements go to this leader. Reads for the purpose of making a reservation also go to the leader (not a replica) — otherwise a stale replica read could allow a reservation when the leader's counter is at zero.

For orders: PostgreSQL with `synchronous_commit = on` (WAL written and acknowledged on primary before commit returns). The replica can lag; the primary does not.

## Eventual Consistency Allowances

**Inventory count display**: The CDN caches the response from `GET /items/{id}/count` for 10 seconds. During a hot drop, the displayed count may be stale by up to 10 seconds. Users may see "47 remaining" when it's actually 0. This is intentional. The display is **informational only**; the actual reservation gate is the Redis DECR. Users cannot purchase based on the display count alone.

**Why this is acceptable**: Every ticket-sale platform (Ticketmaster, StubHub, etc.) shows stale inventory counts during high-demand events. Users understand this. The correctness guarantee ("you either get it or you don't") is more important than display accuracy.

**Product catalog**: Event descriptions, prices, and metadata are cached at the CDN for 60 seconds. Under an extreme spike, the CDN serves 100% of catalog reads from cache, adding zero load to the origin. Price changes during a live drop are operationally prevented (not a technical constraint).

## Partition Tolerance During Multi-Region Failover

If the write region is unreachable from the other regions:
- **CP choice**: stop accepting reservation writes. The waiting room holds users. No new reservations are processed until the write region recovers or a new write leader is elected.
- **Why not AP**: allowing two regions to both serve reservation writes during a partition would require cross-region inventory synchronization in real time — not achievable at the latency required, and the risk of oversell is unacceptable.

This means: during a write-region failure, availability for the reservation path drops to 0 until failover completes (< 5 minutes RTO). This is an acceptable trade-off for zero oversell.

## Consequences

**Positive:**
- Strong consistency on inventory = no oversell, no double-charge; the two hard constraints are met
- Eventual consistency on displays = CDN absorbs 95%+ of read traffic; origins are protected
- Clear data classification helps engineers know which code paths need linearizable operations and which don't

**Negative / Mitigations:**
- Write-region failure = reservation outage during failover. Mitigation: 5-minute RTO; waiting room absorbs users; status page communication.
- Display count staleness may confuse users. Mitigation: UI shows "~X remaining" (approximate) and a note that counts update every few seconds during high demand.
- Stale reads possible from Postgres replicas. Mitigation: order writes and reads for confirmation always go to the primary; replicas used only for catalog/analytics reads.
