# Appendix: Protocol Details

> The main proposal ([PROPOSAL.md](PROPOSAL.md)) describes the design at a high level. This appendix keeps the
> implementation-level detail behind it: how the waiting room admits users, the exact hold lifecycle in Redis,
> the idempotency lifecycle, and the failure and failover procedures. None of it changes the design; it is here so
> a reader who wants to probe a mechanism can. The Lua scripts are in [scripts/redis/](../scripts/redis/) and the
> models and tests that check this protocol are in [verification/](../verification/).

---

## A.1 Waiting-Room Mechanics (detail for PROPOSAL 2.2)

**CDN / Edge (CloudFront or Fastly)**

All static assets, catalog pages, and event detail pages are cached at the CDN. During a drop, 95%+ of traffic is read-heavy browsing — serving this from edge cache eliminates it from the origin entirely. Cache TTL for inventory counts (the "X remaining" display) is set to 10 seconds; this is the deliberate freshness trade-off.

**Virtual Waiting Room**

The waiting room is the first line of defense against the thundering herd. When a drop goes live:

1. **Join** — after the bot challenge, `POST /waiting-room/join` does `ZADD NX` into one of 128 sorted sets (member = user ID, or a device ID before login; shard = hash(member) % 128, so the same user always lands on the same shard and `NX` gives exactly one place per user/device; score = Redis `TIME` in ms + `random(0, 500)`, computed inside the join script and clamped above that shard's copy of the watermark, so a pod with a skewed clock can never mint a ticket that jumps the queue) then reads the stored score back with `ZSCORE` and returns a **signed ticket** containing it, the member and the drop (signed together). A repeated join therefore returns the original place and never a fresh random score, so a user cannot hold two tickets with different positions. This is the only per-user write at arrival. Shard clocks differ only by NTP skew (tens of milliseconds), far inside the 500 ms jitter window, so cross-shard ordering stays approximately FIFO. For scheduled drops joining requires an authenticated session (users log in while they wait for the drop to open, so login is off the 500K/sec path) and the member is the user ID; for unscheduled spikes a device-bound ticket is allowed and is bound to the first user who claims it. The join script refuses (the client retries) while the shard has no fresh watermark copy (one written in the last 2 s), because without it a join could be scored at or below the watermark and be admitted instantly; the model check in `verification/` shows this rule is necessary.
2. **Status (CDN-cached)** — `GET /waiting-room/status` returns one small public object, `{admitted_up_to_score, expired_before_score, admit_rate, state}` (`state` is `open`, `paused` or `sold_out`), identical for every user and cached at the CDN for 2 seconds. The client computes its own position from its ticket score, so 10M waiting users cost the origin nothing. Polling is adaptive: every ~60 s when far back, every 2 s near the front, always with jitter. Across 10M users the average interval is well over 45 s, so about 220K requests/sec, all CDN hits (the edge peak is therefore ~500K join calls plus ~220K cached polls).
3. **Admission** — a **slot dispatcher** runs every 100 ms and advances `admitted_up_to_score` just far enough to admit `N/10` more users (it locates the new watermark with a binary search of about 18 `ZCOUNT` probes per shard per tick, since scores are milliseconds over minutes: ~25K ops/sec) and copies the new watermark to every shard so the join script can clamp against it. The canonical watermark is stored in the waiting-room Redis and mirrored in the CDN status object; after a failover it is restored monotonically from the last published status object (never rebuilt as "now", which would admit every outstanding ticket at once), and two dispatcher instances run with a lease so a stall of one does not stop copying. While the drop is paused the dispatcher keeps copying the watermark (so joins stay accepted) and only stops advancing it. `N = min(reservation-service capacity, PSP rate cap ÷ expected conversion rate)`, and it is cut back while Kafka consumer lag or the error rate is rising. Admission is also bounded by inventory, with one definition used everywhere: `outstanding` = tickets with score in (`expired_before_score`, `admitted_up_to_score`] minus units taken in that window, and admission pauses once `outstanding` exceeds remaining units × 1.5 (some admitted users abandon). `expired_before_score` is the watermark as it was 5 minutes ago, so an admitted ticket has a 5-minute claim window and then expires; users who never claim (closed tabs, stuffed device tickets) drop out of the count instead of stalling admission. When the counter has reached the floor (0 unless the floor kill switch is set) and no live hold can still return a unit, `state` flips to `sold_out` and all 10M waiting clients show "sold out" from the CDN cache instead of waiting or calling `enter`.
4. **Claim** — when a client sees its score at or below the watermark, it calls `POST /waiting-room/enter` with its ticket. The caller must be logged in (this is the first step that needs authentication, and only ~N users/sec reach it). The service checks the signature, that the ticket is bound to this drop, and that its score is inside the claim window (`expired_before_score` < score ≤ `admitted_up_to_score`), then in one Lua script claims the ticket (`SET NX ticket_used:{drop_id}:{ticket_id}`, so a copied ticket cannot mint a second token) and the user together, so a crash cannot burn a ticket without issuing a token, and mints an **entry token** (JWT signed with EdDSA, key id in `kid`, 5-minute TTL, bound to user + device, one per user via `SET NX entered:{drop_id}:{user_id}` (kept for the whole drop, minimum 24 h, so a user whose token expired unused cannot claim again with a second ticket); the minted token is stored under that key, so a client whose response was lost gets the same token back, and a token that expires unused spends the ticket: the user is told their turn expired and is not re-queued, since they were admitted and did not use it). Only admitted users ever reach this endpoint, about N per second.
5. Only users holding a valid entry token can hit `/reserve`. The API gateway validates the token at the edge — no origin request for invalid or expired tokens. Only `/reserve` needs the token; `/checkout` needs the reservation, so a user who reserves near the end of the token's 5 minutes can still pay within the 10-minute hold.

This converts an uncontrolled stampede into a metered flow. It also gives a natural kill switch: stop issuing entry tokens to pause the sale.

Redis sorted set sizing: 10M members × ~150 bytes each (member, score and skip-list overhead) ≈ 1.5 GB in total, about 12 MB per shard, so memory is not the constraint — write throughput is. One Redis primary executes commands on a single thread (≈100K `ZADD`/sec), so one key could never take the arrival rate. The peak is 500K requests/sec in total, so 10M members take at least 20 seconds to accumulate, and the join rate is at most ~500K/sec. The room is therefore split into 128 sorted sets (`wr:{drop_id:n}`, n = hash(member) % 128) on a **dedicated waiting-room Redis Cluster** of 24 primaries, separate from the inventory cluster so a stampede on the queue can never slow inventory decrements. Throughput scales with the number of primaries, not keys. The join script runs four commands (`TIME`, `ZADD NX`, `ZSCORE`, a watermark read), so a primary sustains roughly 60K joins/sec rather than the ~100K of a bare `ZADD`. 24 primaries give ≈1.4M/sec, and about 0.8M/sec after allowing for 128 keys not hashing evenly onto 24 primaries (the busiest primary can carry about 2x the mean): roughly 1.6x headroom over the 500K/sec peak. 128 logical shards leave room to add primaries later without re-keying.

**Rate Limiting**

Layered rate limiting:
- Per-IP: 600 req/min to `/reserve` at the API gateway (Nginx + Lua or Kong rate limit plugin); high enough for carrier-grade NAT and shared offices, since the per-user limit is the real control
- Per-user (authenticated): 3 reservation attempts per drop (enforced in Redis counter with drop-scoped key)
- Join, status and enter traffic (up to ~500K rps during the join burst) is rate-limited at the edge by the CDN/WAF, not by Redis counters: a Redis `INCR` per request at that rate would cost more than the joins themselves. Redis-backed per-user and per-IP counters apply only to `/reserve` (~10K rps).
- Global limit on payment calls: capped at ~90% of the PSP's rate limit (≈4,500 of an assumed 5,000 API requests/sec). A charge costs two calls (create the payment, then confirm it), so charges are capped at ≈2,250/sec, and the remaining ~10% of the limit covers retrieves, cancels and refunds, so the PSP is never the first thing to fail. Holds are bounded by inventory (50K units), so even at 2,250 charges/sec the whole inventory can be paid within ~22 seconds — far inside the 10-minute hold.

**Bot Protection**

- Bot challenge at the CDN/WAF edge (for example AWS WAF Bot Control with CAPTCHA, or Cloudflare Turnstile verified in an edge worker). The result is a signed edge cookie that an edge worker verifies before the request reaches the join endpoint (the edge both mints and verifies it, so its HMAC key never leaves the edge), so there is no external verification call per join; a per-join call to a third-party verifier could not sustain 500K/sec
- Behavioral analysis at the edge: uniform timing, missing browser headers, known datacenter IP ranges → challenged or rejected
- Tickets and entry tokens are signed with EdDSA (Ed25519, key id in `kid`; the edge holds only the public key, and tickets and tokens carry different `typ` values so one cannot be replayed as the other), and are bound to user ID + device fingerprint; not reusable

**Request Coalescing**

For inventory count reads (the "X remaining" display), the API gateway coalesces identical reads: within a 500ms window, 10,000 requests for `GET /items/X/count` return the same cached response. This is implemented via a request coalescing layer (nginx `proxy_cache_lock`) or a shared Redis read-through cache.

---

## A.2 Inventory Reservation Protocol (detail for PROPOSAL 2.3)

**Atomic Decrement via Redis Lua Script**

```lua
-- reserve.lua: atomically take one unit and create the hold. All keys share the {drop_id} hash tag, so
-- they live in one Redis Cluster slot.
-- KEYS[1] inventory:{drop_id}:item_id     counter
-- KEYS[2] hold:{drop_id}:reservation_id   hold record, a HASH {user, state, psp_id, pinned_at}
-- KEYS[3] holds:{drop_id}:item_id         expiry index (sorted set; member "reservation_id|user_id", score = unix expiry)
-- KEYS[4] drop:{drop_id}:floor            optional safety-stock floor (kill switch); absent = 0
-- KEYS[5] void:{drop_id}:reservation_id   tombstone written when a charge was voided
-- KEYS[6] active:{drop_id}:user_id        the user's current reservation (one unit per user per drop)
-- KEYS[7] drop:{drop_id}:status           "paused" blocks new holds (kill switch, failover re-seed)
-- ARGV[1] hold seconds (600)   ARGV[2] user_id   ARGV[3] reservation_id
-- Returns {1,"OK"} | {1,"ALREADY_HELD"} | {0,"VOIDED"} | {0,"LIMIT",active_reservation_id} | {0,"PAUSED"} | {0,"SOLD_OUT"}
if redis.call('EXISTS', KEYS[5]) == 1 then
    return {0, "VOIDED"}
end
local member = ARGV[3] .. '|' .. ARGV[2]
if redis.call('EXISTS', KEYS[2]) == 1 or redis.call('ZSCORE', KEYS[3], member) then
    return {1, "ALREADY_HELD"}
end

local active = redis.call('GET', KEYS[6])
if active and active ~= ARGV[3] then
    return {0, "LIMIT", active}
end

if redis.call('GET', KEYS[7]) == 'paused' then
    return {0, "PAUSED"}
end

local count = tonumber(redis.call('GET', KEYS[1]))
local floor = tonumber(redis.call('GET', KEYS[4])) or 0
if count == nil or count <= floor then
    return {0, "SOLD_OUT"}
end

redis.call('DECR', KEYS[1])
redis.call('HSET', KEYS[2], 'user', ARGV[2], 'state', 'held')
redis.call('EXPIRE', KEYS[2], tonumber(ARGV[1]) + 120) -- outlives the index score: only the reaper releases
redis.call('SET', KEYS[6], ARGV[3], 'EX', 86400)
redis.call('ZADD', KEYS[3], redis.call('TIME')[1] + tonumber(ARGV[1]), member)
return {1, "OK"}
```

This runs as a single atomic operation in Redis. No race condition is possible — Redis is single-threaded for command execution. The key design properties:

- The `inventory:{drop_id}:item_id` counter is pre-seeded before the drop goes live (e.g., `SET inventory:{drop123}:item456 50000`)
- Each successful decrement creates a **hold record** (`hold:{drop_id}:reservation_id`; 10-minute nominal hold, but the key itself lives 120 s longer so the reaper, never a native Redis expiry, is what returns a unit) and an entry in the per-item **expiry index** (`holds:{drop_id}:item_id`, a sorted set scored by expiry time). The hold key is the lookup/audit record; the index exists because Redis cannot be asked "which keys are about to expire", while a sorted set can be range-queried by time.
- The `{drop_id}` hash tag puts the counter, hold and index in the same Redis Cluster slot. Multi-key Lua scripts require this; without it Redis rejects the script with `CROSSSLOT`.
- `reservation_id` is derived deterministically from `(user_id, drop_id, idempotency_key)` (e.g., UUIDv5). A retry of the same request therefore hits the `EXISTS` check at the top of the script instead of decrementing a second time — even if the first attempt crashed right after the decrement. A retry that sees `ALREADY_HELD` (the hold key exists, or its index entry still does) skips the decrement and resumes at checkout, whose PSP call is itself idempotent (same key, same result), so a retry after a crash, a timeout or a `Pin` can never double-sell or double-charge.
- **One unit per user per drop** (the script supports exactly one; allowing more would need a counter, not a marker): the script stores `active:{drop_id}:user_id` = reservation_id and refuses a different reservation for the same user (`LIMIT`, returning the existing reservation so a client that lost its response and retries with a new key gets its unit back) until that hold is released or reaped. A confirmed or pinned hold keeps the marker, so a user cannot buy twice. The marker lives for the drop plus 24 h (the script's `EX 86400` is a default to be set from the drop length), and Postgres backs it with a partial unique index on `(drop_id, user_id)` for confirmed orders, so a duplicate purchase after the marker is gone is refused when the order is persisted and refunded. The "3 attempts" limit counts tries, not units.
- **Payment succeeds → `Confirm`**: removes the hold from the pinned index and marks the hold `confirmed` (24 h TTL, same as the idempotency key). It is marked, not deleted, so a late retry still sees the hold and cannot decrement again, and the reaper can never return a paid unit. `Confirm` is idempotent, also accepts a pinned (`pending_psp`) hold, and refuses a reservation that has a void tombstone. It fails only when no hold exists at all — it expired and was reaped while the charge was in flight — and then the service voids/refunds that charge and tells the user.
- **Payment definitively fails → `Release`**: in one atomic script, removes the hold and index entry and increments the counter. It also clears the user's `active` marker so they can try again (the user comes from the hold hash, or from the index member if the hold key has already expired). It does nothing if the hold is already settled, so it is safe to call twice and a confirmed hold is never released.
- **Void tombstone**: before reconciliation releases a pinned hold that has no charge, and before any component (reconciliation, a failed `Confirm`, an Order Worker refusal) voids or refunds a charge, the shared refund service writes `void:{drop_id}:reservation_id` (24 h). The reserve script and `Confirm` both refuse a tombstoned reservation, so a stale or retried attempt can never confirm a unit whose charge was voided (a sold unit with a refunded payment). The user retries with a new idempotency key. The refund service writes the tombstone with `void.lua`, one atomic step that also clears the user's `active` marker (so `LIMIT` never returns a refunded reservation and the user is not locked out) and marks the hold `voided`; the tombstone lives at least as long as the drop. If the process dies after the tombstone but before the release, the hold simply stays pinned and the next reconciliation run repeats the idempotent release. Reconciliation also acts on a pinned hold only after a grace period longer than the maximum attempt duration (60 s against the 8 s gateway deadline). This assumes no attempt outlives its 8 s deadline: a pod stalled for more than 60 s is treated as dead, and anything it later tries is stopped by the pin state, the tombstone and the idempotent PSP calls. A PSP replays the original success for a repeated idempotency key even after a refund, so tombstones are authoritative: the re-seed recreates them for every charge we voided, and the service reads the PSP payment status before calling `Confirm` (a separate step, since a Lua script cannot call the PSP); correctness comes from the tombstone being written before any refund and checked atomically by `Confirm`.
- **Payment starts → `Pin` (before the PSP call)**: moves the hold from the expiry index to a **pinned index** (`pinned:{drop_id}:item_id`, scored by pin time, same `reservation_id|user_id` member), sets its state to `pending_psp` and extends its life to 24 h. From this moment the reaper can never return the unit, whatever happens next: a pod crash after the charge, a stalled attempt or a PSP timeout. If the hold is already gone (it expired before the user reached checkout), the checkout is refused before any charge is made. Pin accepts any hold still in the expiry index, including one just past its nominal expiry that the reaper has not reached yet (a short grace, never a double sale), and it is a no-op on a pinned or confirmed hold, so it can never downgrade `confirmed`. Success then calls `Confirm`, a definitive failure calls `Release`, and a timeout or crash leaves the hold pinned: after the 60 s grace period reconciliation reads the pinned index (never a keyspace scan) and retrieves the PSP payment by the ID stored in the hold. If the ID was never stored (a crash between the create and the write) it repeats the same idempotent create (all its parameters are server-derived, so the call is identical and returns the original payment, or creates an unconfirmed one) to get the ID back, retrieves the payment, and confirms the hold if it succeeded; a payment that has not succeeded is cancelled at the PSP so no late charge can land, while one still `processing` is left alone and re-checked. It then calls `Confirm` (a charge exists) or tombstone-then-`Release` (none). A user can pin at most one unit (the `active` marker), only admitted users hold entry tokens, and a card declined by the PSP is a definitive failure that releases at once, so junk checkouts are bounded by the admission rate and do not pin for long.

**TTL-Based Holds and Release**

- A **reaper** worker runs every 500 ms. It reads up to 2,000 expired members from the expiry index (`ZRANGEBYSCORE holds:{drop_id}:item_id -inf <Redis TIME> LIMIT 0 2000`) and sends one `release.lua` call per member, pipelined. `release.lua` declares every key it touches (hold, counter, both indexes, the user's `active` marker), so nothing is accessed by name behind Redis's back and the scripts are safe under Redis Cluster key routing and ACLs. The user comes from the index member (`reservation_id|user_id`), so the `active` marker is cleared even if the hold key already expired because the reaper was down, and only if it still equals that reservation_id. Each call is a short atomic step, so the sweep interleaves with live traffic instead of blocking the primary for one long script.
- Throughput and bounds: 2,000 releases per 500 ms is about 4,000 units/sec. A hold that is never paid for returns to inventory within TTL + ~1 s, and even if all 50K holds expire together they drain in ~13 s. Confirmed and pinned holds are never in the expiry index, so the reaper cannot return them, and a release racing a pin or confirm is harmless because `release.lua` acts only while the member is still in the expiry or pinned index.
- The scripts (`reserve`, `pin`, `confirm`, `release`, `void`, `set_psp_id`) are in `scripts/redis/`, each with its KEYS and ARGV documented in its header, and `verification/redis_scripts_test.py` runs them against real Redis servers (standalone and cluster mode), including a mutation check that the tests catch each deliberate break.
- Redis keyspace `expired` notifications are deliberately **not** used: they are fire-and-forget (lost if the consumer is down), and by the time one fires the hold key is already gone, so a release has nothing left to check for idempotency. The sorted-set index is durable and can be re-swept at any time.
- The reservation service also explicitly releases on definitive payment failure, so units return immediately instead of waiting for the reaper.
- A periodic reconciliation job (every 5 minutes) cross-checks: holds in Redis vs. confirmed orders in Postgres vs. inventory counter — alerts on any discrepancy.

**Hot-Key Handling**

A single popular item creates a single hot key. Redis handles ~100K ops/sec on a single key, but we can shard further:

- **Counter sharding (not needed at the stated scale; a later safety valve)**: one slot sustains ~100K simple Redis ops/sec and the peak is ~10K reservations/sec (~40K Redis ops/sec), so a single counter is enough. If a hotter item ever needs more, split the counter into N sub-counters, each with its **own** hash tag (`inventory:{drop_id:k}:item_id`, with that shard's hold keys and expiry index under the same tag) so they land on different nodes — a shared `{drop_id}` tag would keep them all on one node and gain nothing. The shard number is encoded in the `reservation_id` so `Confirm`/`Release` find the right shard. Requests route by `hash(user_id) % N`, each shard holds `total_inventory / N` units, and a shard that reads 0 is probed against the others before the caller is told SOLD_OUT.
- **Rejected — per-pod local unit cache**: letting each pod batch-claim units and serve reservations from memory would bypass the hold, expiry index and `Confirm`/`Release` accounting (a crashed pod's units would be invisible until reconciliation) and make the sold-out signal inexact, all to save load that one slot already handles.

---

## A.3 Idempotency Lifecycle (detail for PROPOSAL 3.6)

**Idempotency key lifecycle:**

```
1. User clicks "Reserve" →
2. Frontend generates idempotency_key = UUID (stored in localStorage) →
3. Reservation Service claims the key in Redis: SET idempotency:{drop_id}:{user_id}:{key} "processing" NX EX 30
   - Key holds a final result → return it (no processing)
   - Key is "processing" → another request is in flight; return 202 pending, client retries after 1s
   - Claimed → proceed (the claim comes first, so a retry can never decrement twice) →
4. Redis Lua: atomic DECR + hold + expiry-index entry (idempotent per reservation_id); responding here ends the hold step →
5. Checkout: Pin the hold (leaves the expiry index, `pending_psp`). If the hold is gone, refuse before any charge →
6. Create the PSP payment (an idempotent create whose parameters are all server-derived: amount, currency, user reference, reservation_id metadata), store its PSP-side ID in the hold, then confirm it with the client's payment method. A crash between the create and the store is recovered by repeating the same create, which returns the original payment →
7. Confirm the payment. Success → Confirm the hold (settled). Definitive failure → Release. Timeout or crash → the hold stays pinned and reconciliation resolves it →
8. Publish order.created to Kafka (with idempotency_key); if the publish fails, write it to an outbox (a Redis list) that reconciliation drains; Redis is not durable, so the PSP charge — whose metadata carries reservation, user, item and drop — is the ultimate source reconciliation uses to rebuild a lost event →
9. Store the final result under idempotency:{drop_id}:{user_id}:{key} (24h TTL) and respond to the user →
10. Order Worker checks Postgres: does an order with this idempotency_key exist?
   - Yes → skip (Kafka at-least-once + idempotent consumer = exactly-once effect)
   - No → INSERT order record and, in the same transaction, an outbox row for order.confirmed (a relay publishes it, so a crash between commit and publish cannot lose the notification)
```

**PSP idempotency:** Most major PSPs (Stripe, Braintree, Adyen) support idempotency keys on charge requests. We set the key to our internal `idempotency_key` UUID. If we retry after a timeout, the PSP returns the original charge result — no double charge.

**PSP lookups:** most PSPs have no "look up by idempotency key" call, and searching by metadata is only eventually consistent. So the payment is created first (an idempotent create) and its PSP-side ID is stored in the pinned hold and in Postgres; every later check retrieves by that ID, which is strongly consistent. PSP status checks, refunds and voids count against the PSP rate limit, which is why charges are capped at ~90% of it.

**Kafka consumer idempotency:** Order Worker commits Kafka offsets only after the Postgres transaction commits (`enable.auto.commit=false`), so a crash replays the event, and the insert is idempotent: it checks for an existing order by `idempotency_key` before inserting. The `INSERT ... ON CONFLICT (drop_id, idempotency_key) DO NOTHING` Postgres pattern handles the rare race condition between parallel consumers.

---

## A.4 Partial Failures and Failover Re-derivation (detail for PROPOSAL 3.7)

| Failure Scenario | Detection | Recovery |
|---|---|---|
| Payment succeeded, order write failed | PSP returns charge_id, but the Kafka publish or the Postgres insert fails | Kafka publish fails: event goes to an outbox that reconciliation re-publishes (charge and idempotency key are known). Postgres insert fails: Order Worker retries; idempotency key prevents re-charge or duplicate order; dead-letter queue for manual review after 5 retries |
| Hold expires before the user starts checkout | Hold passes its expiry score in `holds:{drop_id}:item_id` | Reaper returns the unit; a later checkout finds no hold and is refused before any charge. Once checkout starts the hold is pinned, so expiry cannot happen mid-payment |
| Pod crashes after the charge, before `Confirm` | The hold is already pinned, so the reaper cannot return the unit | After the grace period reconciliation retrieves the payment by its stored ID and calls `Confirm`: the user keeps the unit and the order is built from PSP metadata |
| Queue consumer crash mid-processing | Kafka offset not committed | Consumer group rebalance; event reprocessed (idempotency prevents duplicate order) |
| PSP timeout, outcome unknown | No response within 5s | The hold is already pinned. After the 60 s grace period reconciliation retrieves the payment by its stored PSP ID: if a charge exists → `Confirm` and create the order; if none → write the void tombstone, then `Release` the hold |
| Redis node failure | Redis Cluster detects and elects new primary | < 30s failover; in-flight reservations during this window may fail (returned as 503, user retries). Replication is asynchronous, so the new primary can be missing the last second of decrements: an ElastiCache failover event (SNS) triggers automation that pauses the drop within seconds, a script runs the re-derivation below, and a human approves reopening. The inventory path is therefore back in minutes, inside the 5-minute RTO, not in the 30 s the node failover itself takes |
| Database write failure | Postgres returns error | Order Worker retries with backoff; falls back to dead-letter topic after max retries; reconciliation job detects and alerts |

**Reconciliation Job (runs every 5 minutes):**
- Every 5 minutes, for pinned holds and recent charges (each retrieved by its stored PSP ID): PSP payments vs. orders in Postgres vs. holds in Redis. A full ledger comparison against the PSP's own report runs daily
- Alerts on: charge with no order, order with no charge, inventory counter below zero, inventory counter mismatch with confirmed orders
- Can auto-resolve: order with no Kafka event (re-publishes); pinned hold whose PSP check shows a charge (confirms it) or no charge (releases it)
- All refunds and voids, whoever triggers them (a failed `Confirm`, reconciliation, or an Order Worker refusal), go through one refund service keyed by `refund:{drop_id}:{idempotency_key}`, so a reservation is refunded at most once

**Counter re-derivation after a Redis failover (the "no oversell" backstop):**
- Pause the drop: no new entry tokens, and existing tokens are rejected at the gateway so no new `/reserve` can race the re-seed. The reserve script itself also refuses new holds while `drop:{drop_id}:status` is `paused` (the key lives in the inventory cluster, in the drop's slot), so a stale gateway or a direct pod call cannot race it either; pin, confirm and release stay allowed so in-flight payments can finish. Then wait for in-flight payments to drain (longer than the 5 s PSP timeout).
- Run reconciliation to completion first: resolve every pinned hold and void every orphan charge (a charge whose unit was already returned and resold). Otherwise two charges can exist for one unit and the formula below goes negative.
- Re-seed into a **new key epoch**. In every key name, the tag `{drop_id}` stands for `{<drop_id>.<epoch>}`. Replication is asynchronous, so the promoted replica still holds nearly all the old holds, index entries, `active` markers and tombstones; if they stayed reachable the reaper would later "return" units that the new counter already counts as free (the model check reproduces this). Bumping the epoch makes every old key unreachable, lets them expire on their own TTLs, and avoids scanning the keyspace. In the new epoch: set the counter to `initial_inventory − (non-voided charges)`; recreate a `confirmed` hold marker for the reservation behind every non-voided charge, a void tombstone for every charge we voided or refunded, and the `active` marker of every user behind a non-voided charge; and re-apply the floor and the drop status from configuration. The markers matter: idempotency keys are lost with the old epoch, so without them a paid user's retry would see SOLD_OUT (and be refunded) or take a second unit. Unpaid holds are dropped on purpose: their owners re-reserve, and a late successful charge is voided because `Confirm` finds no hold.
- The charge set comes from our own durable records first: pinned holds with a stored PSP ID, Postgres orders, Kafka-retained `order.created` events and the outbox, each retrieved by ID (strongly consistent). A PSP listing by metadata (eventually consistent) fills the gap for payments whose pin was lost in the last second of replication; the re-seed waits for the drain period plus the listing's consistency lag (assumed at most 2 minutes, to be confirmed with the PSP). Anything found later goes through the daily ledger comparison and is refunded, and the Postgres guard below is the final backstop against overselling. If charges ever exceed the initial inventory, the earliest `created_at` keeps the unit and the rest are refunded through the refund service.
- Final guard in Postgres: the Order Worker inserts orders in batches and, in the same transaction, runs `UPDATE item_inventory SET sold = sold + n WHERE item_id = ? AND sold + n <= total`, where `n` is the number of rows actually inserted (`INSERT … ON CONFLICT DO NOTHING … RETURNING`), so duplicate events cannot inflate `sold` and trigger false refusals later. This is one update per batch (not per order), so the hot-row problem does not return. If a batch would exceed the total it is rolled back and retried one event at a time, each as its own guarded insert. An order that does not fit is stored as a `refused` row under the same idempotency key **in the same transaction**, so a redelivered event hits `ON CONFLICT` instead of being refused and refunded a second time; one refund job keyed by that idempotency key issues exactly one PSP refund.
