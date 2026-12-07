# ADR 006: Active-Active Reads, Active-Passive Writes for Multi-Region

**Status**: Accepted  
**Date**: 2026-11-29  
**Deciders**: Platform Engineering

---

## Context

The platform serves multi-region users. We need to decide how to distribute traffic and data across regions to meet the 99.95% availability SLO while maintaining the strong consistency requirement for inventory.

The fundamental tension: strong inventory consistency requires a single write leader. Active-active writes across regions risk split-brain during partition. Active-passive writes mean one region handles all writes — a region failure causes a write outage until failover.

## Decision

**Active-Active for reads; Active-Passive for writes.**

Write region assignment is **per drop**, configured before the drop opens:
- A drop primarily targeting US users → us-east-1 is write primary
- A global drop → assigned to us-east-1 by default; can be changed before the drop
- Other regions forward reservation writes to the write primary over a low-latency inter-region link

Read traffic is served from the nearest region:
- CDN cache: fully distributed (every POP serves cache hits)
- Redis catalog cache: each region has its own Redis replica; reads are local
- PostgreSQL: each region has a read replica; order confirmation reads go to the primary (a replica can lag the order that was just written); replicas serve catalog and analytics reads only

## Failover Process

**Write region failure detected** (via health check every 10s, 3 consecutive failures = failover trigger):

1. Alert fires; on-call engineer notified
2. Waiting room stops issuing new entry tokens (no new reservations enter pipeline)
3. Automated failover: distributed lock in a geo-replicated Redis (or Consul) elects the next write region
4. Wait for in-flight payments to drain (longer than the 5 s PSP timeout). Reconciliation is run to completion (pinned holds resolved, orphan charges voided). The new write region's Redis inventory counter is then seeded, under a new key epoch (so any old holds, indexes and markers that survive on a promoted replica become unreachable instead of being scanned), from `initial_inventory − (non-voided PSP charges)`; a `confirmed` hold marker, the `active` marker and any void tombstones are recreated for those reservations so a paid user's retry still finds its unit and cannot buy a second. Unpaid holds in the old region are not carried over; a late successful charge for one of them is voided because the hold no longer exists
5. DNS failover: Route 53 / latency routing updated to point reservation path at new write region (TTL: 30s)
6. Waiting room resumes issuing tokens after health checks pass on new write region
7. Target RTO: 5 minutes

**Data during failover:**
- Reservation writes accepted in the old region but not yet replicated: Kafka events are replayed after failover (MirrorMaker 2 replicates Kafka cross-region with ~5s lag)
- PostgreSQL: synchronous_commit ensures data is written before the region is considered failed; replication lag to standby is < 30s (RPO)
- Redis inventory counter: may need manual reconciliation if the write-region Redis is unrecoverable. Mitigation: counter = `initial_inventory − non-voided PSP charges` (Postgres lags Kafka, so it is not used for this), with confirmed hold markers and void tombstones recreated as described in step 4.

## Alternatives Considered

| Option | Why rejected |
|---|---|
| Active-active writes (conflict-free replicated data types / CRDTs for inventory) | CRDT for inventory counter under a fixed cap (can't go below 0) requires a G-counter with a known total; complex to implement correctly; risk of temporary oversell during partition |
| Active-active writes with distributed locking (global lock in Consul/ZooKeeper) | Cross-region distributed lock adds 50–200ms latency per reservation; unacceptable for p99 target |
| Single-region (no multi-region) | Doesn't meet 99.95% SLO if the single AZ/region has a failure; and doesn't serve latency-sensitive global users |
| Active-passive with synchronous cross-region replication | Synchronous replication to a cross-region standby adds 50–150ms to every reservation write; unacceptable |

## Write Forwarding Latency

Other regions forward reservation writes to the write primary. Cross-region latency:
- eu-west-1 → us-east-1: ~80ms round-trip
- ap-south-1 → us-east-1: ~130ms round-trip

This adds to the reservation path latency for non-US users. For a user in India during a US-primary drop, the hold step is ~130ms write forwarding + ~100ms Redis ≈ ~230ms, inside the < 500ms p99 target for the reservation (hold) step. Payment confirmation adds the PSP call (~1500ms), for ≈ 1.7s end to end, inside the < 3s p99 target for payment confirmation. The two targets are measured separately because the PSP latency is outside our control.

**Mitigation options** (not in v1):
- Regional PSP routing: users pay through a regional PSP endpoint, reducing PSP latency
- Read-your-writes consistency: reservation confirmation is served from the forwarded response; no extra read required
- Async PSP with optimistic confirmation: confirm reservation immediately; charge asynchronously (adds complexity)

## 99.95% Availability Calculation

- 99.95% = < 262 minutes downtime/year ≈ < 4.4 hours/year
- Regional failure budget: 1 region failure/year at 5-minute RTO = 5 minutes consumed
- Planned maintenance: rolling deployments (zero downtime); 0 minutes consumed
- Dependency failures (PSP): circuit breaker isolates; estimated 30 minutes/year impact on payment confirmation (not reservation path)
- Remaining budget covers unexpected incidents: ~220 minutes/year for miscellaneous failures

The model is achievable with the described architecture.

## Consequences

**Positive:**
- Strong inventory consistency maintained across all regions (single write leader per drop)
- Read latency minimized for all regions (local Redis cache, CDN)
- Failover is automated; RTO < 5 minutes

**Negative / Mitigations:**
- Write latency elevated for non-primary-region users. Mitigation: pre-assign write region to match target audience; regional PSP routing in v2.
- Failover adds operational complexity. Mitigation: automated; tested in monthly game days.
- During failover window: reservation outage (waiting room holds users). Mitigation: status page communication; waiting room preserves positions.
