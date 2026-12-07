# ADR 003: Virtual Waiting Room via Redis Sorted Set

**Status**: Accepted  
**Date**: 2026-11-29  
**Deciders**: Platform Engineering

---

## Context

Without traffic shaping at the edge, 10M simultaneous users hit the reservation service the moment a drop opens. This is the thundering herd problem. The reservation service (and Redis, PSP) cannot handle 10M simultaneous requests; we need to convert the uncontrolled stampede into a metered, ordered flow.

## Decision

Implement a **virtual waiting room** backed by a **Redis Sorted Set**:
- Member: `user_id` (or a device-fingerprint-based ID for pre-auth users) — never a per-session ID, so `ZADD NX` really gives one place per user
- Score: Redis `TIME` in ms + `random(0, 500)` (jitter within the same 500ms arrival window), computed inside the join script and clamped above the shard's copy of the watermark so a skewed pod clock cannot jump the queue
- The room is split into **128 sorted sets** (`wr:{drop_id:n}`, n = hash(member) % 128, so one user always maps to one shard) on a **dedicated waiting-room Redis Cluster** of 24 primaries, separate from the inventory cluster, so write load scales with the number of primaries
- **Join**: `ZADD NX` (one place per user; per device only for unscheduled spikes, since scheduled drops require a logged-in session) and a **signed ticket** carrying the score read back with `ZSCORE`, the member and the drop is returned. The join script refuses while the shard has no fresh watermark copy, because otherwise a join could be scored at or below the watermark and be admitted instantly (confirmed by `verification/waiting_room_model.py`)
- **Status**: a public `{admitted_up_to_score, expired_before_score, admit_rate, state}` object (`state` = open, paused or sold_out), cached at the CDN for 2 s, from which each client computes its own position and learns of a sell-out without any per-user work
- A **slot dispatcher** runs every 100ms and advances `admitted_up_to_score` to admit about N/10 more users, where N = min(reservation-service capacity, PSP rate cap ÷ expected conversion), reduced while Kafka lag or the error rate is rising, and paused once `outstanding` (tickets inside the 5-minute claim window `(expired_before_score, admitted_up_to_score]`, minus units taken) exceeds remaining inventory × 1.5. The canonical watermark is persisted (waiting-room Redis, mirrored in the CDN status object) and restored monotonically after a failover, never rebuilt as "now"; two dispatcher instances hold a lease, and while the drop is paused the dispatcher keeps copying the watermark so joins stay accepted
- **Enter**: a logged-in client whose ticket score is at or below the watermark calls `enter`. The service checks the ticket signature and its binding to the drop, claims the ticket once, and returns a signed entry token (one per user). Users are pulled in by their own claim, so the origin only ever sees admitted users

Entry tokens:
- JWT signed with EdDSA (Ed25519), key id in `kid`; the edge holds only the public key, and tickets and entry tokens use different `typ` values
- 5-minute TTL
- Payload: `{user_id, device_id, issued_at, drop_id, nonce}` — bound to user and device; not transferable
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

- `ZADD` is O(log N): 10M members → ~23 operations per insert. One Redis primary handles ~100K ZADD/sec. The brief's peak is 500K requests/sec in total, so joins arrive at ≤500K/sec and 10M members take at least 20 seconds to accumulate. The join script runs four commands (`TIME`, `ZADD NX`, `ZSCORE`, a watermark read), so a primary sustains about 60K joins/sec. Sharding across 128 sorted sets on 24 primaries gives ≈1.4M/sec, about 0.8M/sec after allowing for uneven hashing of 128 keys onto 24 primaries (the busiest primary can carry about 2x the mean), roughly 1.6x headroom. Throughput is limited by the number of primaries (each runs commands on one thread), not by the number of keys.
- Tickets are signed and carry their score, so the queue survives losing the sorted sets (for example on a region failover): existing tickets stay valid against the watermark and only the dedupe set is lost. A user who re-joins afterwards holds two valid tickets, so `enter` dedupes per authenticated user (`SET NX entered:{drop_id}:{user_id}`, kept for the whole drop, minimum 24 h), not per ticket, and each ticket can be claimed only once (`SET NX ticket_used:{drop_id}:{ticket_id}`).
- Position is never looked up per user: the client computes it from its ticket score and the cached status object, so there is no per-poll Redis read.
- The dispatcher locates the new watermark with a binary search of about 18 `ZCOUNT` probes per shard per 100 ms tick (scores are milliseconds over minutes), roughly 25K ops/sec: cheap at any queue size.
- Total memory: 10M members × ~150 bytes (member, score, skip-list overhead) ≈ 1.5 GB, about 12 MB per shard. Replicated via Redis Cluster for HA.
- Each shard uses its own hash tag (`wr:{drop_id:n}`), so the 128 keys land on different slots and primaries. One shared tag would pin everything to one node and bring back the ~100-second bottleneck.

## Fairness Trade-off

True global FIFO requires linearizable ordering across all insertions. This requires a consensus system (Paxos/Raft), which caps throughput at ~50K–100K writes/sec — not enough for 10M simultaneous arrivals in 2–3 seconds.

**Decision**: Accept approximate FIFO. Users who arrive within the same 500ms window are assigned a random position within that window. Users who arrive 1+ seconds apart are strictly ordered. This is perceived as fair by users (you couldn't distinguish 10ms arrival differences anyway) and avoids a linearizability bottleneck.

## Position Estimation

Polling is the real scale risk: 10M users polling every 2 seconds would be 5M requests/sec, ten times the whole 500K/sec peak. So:
- Position is estimated locally: `position ≈ (ticket_score - admitted_up_to_score) / admit_rate`
- The dispatcher publishes `{admitted_up_to_score, expired_before_score, admit_rate}` every 500ms as one public object served through the CDN with a 2 s TTL, so every poll is a cache hit and the origin sees none of them
- Polling is adaptive: ~60 s when far back, 2 s near the front, always jittered. The average over 10M users is well over 45 s, so about 220K polls/sec, all served by the CDN
- Admission is verified server-side when the client calls `enter` with its ticket

## Consequences

**Positive:**
- Converts thundering herd into metered flow; reservation service sees controlled throughput
- Users have a positive experience (waiting room page with live progress) instead of error pages
- Natural kill switch: set `drop:{drop_id}:status = paused`; the dispatcher stops advancing the watermark and the gateway rejects `/reserve`, pausing the entire drop without code change
- Position fairness aligns with user expectations for limited-inventory drops

**Negative / Mitigations:**
- 10M sorted set members: ~1.5 GB Redis RAM in total. Mitigation: spread across 128 shards and a dedicated 24-primary cluster sized before the drop.
- Users who close the browser and reopen lose their position. Mitigation: position token stored in localStorage + server-side by user_id; re-join restores position for authenticated users.
- Bot farms can join the waiting room before drop opens. Mitigation: proof-of-work challenge (Turnstile) required before position is assigned; bot detection at entry token issuance.
