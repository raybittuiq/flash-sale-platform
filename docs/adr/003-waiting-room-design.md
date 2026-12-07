# ADR 003: Virtual Waiting Room via Redis Sorted Set

**Status**: Accepted  
**Date**: 2026-11-29  
**Deciders**: Platform Engineering

---

## Context

Without traffic shaping at the edge, 10M simultaneous users hit the reservation service the moment a drop opens. This is the thundering herd problem. The reservation service (and Redis, PSP) cannot handle 10M simultaneous requests; we need to convert the uncontrolled stampede into a metered, ordered flow.

## Decision

Implement a **virtual waiting room** backed by a **Redis Sorted Set**:
- Member: `user_id:session_id` (or a device-fingerprint-based ID for pre-auth users)
- Score: `arrival_timestamp_ms + random(0, 500)` (adds jitter within the same 500ms arrival window)
- The room is split into **128 sorted sets** (`wr:{drop_id:n}`, n = hash(session) % 128) on a **dedicated waiting-room Redis Cluster**, separate from the inventory cluster, so write load scales with the number of primaries
- A **slot dispatcher** runs every 100ms and issues **signed entry tokens** (JWTs) to the next N users in the sorted set, where N = estimated capacity of the reservation service at that moment

Entry tokens:
- JWT signed with HMAC-SHA256
- 5-minute TTL
- Payload: `{user_id, issued_at, drop_id, nonce}` — bound to user; not transferable
- Validated at the API gateway (zero origin hit for invalid/expired tokens)

## Alternatives Considered

| Option | Why rejected |
|---|---|
| Pure rate limiting (token bucket) | Doesn't preserve fairness; doesn't absorb initial surge; users get errors, not positions |
| CDN-level queue (Cloudflare Waiting Room) | Fully managed, battle-tested; but requires Cloudflare as CDN; adds vendor dependency; less flexibility in token issuance logic |
| Queue-based (SQS FIFO) | Strictly ordered but limited to 300 TPS (SQS FIFO limit); can't enqueue 10M users in the first seconds |
| PostgreSQL-backed queue | ACID ordering; but can't handle 10M concurrent inserts at drop-open time |
| In-memory queue in a single service | No horizontal scale; not HA |
| Lottery / random access | Maximum throughput; perceived as deeply unfair; rejected by product |

## Rationale for Redis Sorted Set

- `ZADD` is O(log N): 10M members → ~23 operations per insert. One Redis primary handles ~100K ZADD/sec, so a single key would need ~100 seconds for a 10M burst. Sharding across 128 sorted sets on ~32 primaries gives ≈3M ZADD/sec, so the burst enqueues in a few seconds. Throughput is limited by the number of primaries (each runs commands on one thread), not by the number of keys. Users are shown an estimated position immediately while the backend catches up.
- `ZRANGE` for position lookup is O(log N + M): fast enough for 2-second polling intervals at 10M members.
- `ZRANGE ... BYSCORE LIMIT 0 N` to retrieve next N users to admit: O(log N + N) per dispatcher tick.
- Total memory: 10M members × 64 bytes ≈ 640 MB, about 5 MB per shard. Replicated via Redis Cluster for HA.
- Each shard uses its own hash tag (`wr:{drop_id:n}`), so the 128 keys land on different slots and primaries. One shared tag would pin everything to one node and bring back the ~100-second bottleneck.

## Fairness Trade-off

True global FIFO requires linearizable ordering across all insertions. This requires a consensus system (Paxos/Raft), which caps throughput at ~50K–100K writes/sec — not enough for 10M simultaneous arrivals in 2–3 seconds.

**Decision**: Accept approximate FIFO. Users who arrive within the same 500ms window are assigned a random position within that window. Users who arrive 1+ seconds apart are strictly ordered. This is perceived as fair by users (you couldn't distinguish 10ms arrival differences anyway) and avoids a linearizability bottleneck.

## Position Estimation

Users don't poll Redis directly (would create a read storm at 10M × every-2-seconds = 5M reads/sec). Instead:
- Position is estimated locally: `position ≈ (arrival_score - current_head_score) / average_processing_rate`
- A background job publishes the current head score and processing rate to a Redis key every 500ms; clients read this single key to compute their estimated position
- Actual position is verified when the entry token is issued

## Consequences

**Positive:**
- Converts thundering herd into metered flow; reservation service sees controlled throughput
- Users have a positive experience (waiting room page with live progress) instead of error pages
- Natural kill switch: stop the slot dispatcher to pause the entire drop without code change
- Position fairness aligns with user expectations for limited-inventory drops

**Negative / Mitigations:**
- 10M sorted set members: 640MB Redis RAM required in total. Mitigation: spread across 128 shards and a dedicated cluster sized before the drop.
- Users who close the browser and reopen lose their position. Mitigation: position token stored in localStorage + server-side by user_id; re-join restores position for authenticated users.
- Bot farms can join the waiting room before drop opens. Mitigation: proof-of-work challenge (Turnstile) required before position is assigned; bot detection at entry token issuance.
