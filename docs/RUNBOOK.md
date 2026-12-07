# Incident Runbook: Live Drop

This runbook covers the most common failure scenarios during or around a live flash sale or ticketing drop. All kill switches listed can be executed **without a code deployment** unless otherwise noted.

---

## Pre-Drop Checklist (T-30 minutes)

- [ ] Inventory counter pre-seeded: `redis-cli SET inventory:{drop_id}:{item_id} {count}`
- [ ] Waiting room service healthy: `kubectl get pods -l app=waiting-room`
- [ ] Waiting-room Redis cluster at full size (24 primaries) and the `/waiting-room/status` object served from the CDN (cache hit, 2 s TTL)
- [ ] Reservation service scaled: target pod count confirmed in Kubernetes
- [ ] CDN cache warm: run `scripts/cache_warmer.sh {drop_id}`
- [ ] Alert silence window open in Grafana (expected high traffic noise)
- [ ] Status page prepared (pre-write update: "Drop opens at HH:MM")
- [ ] On-call engineer and backup alerted; both on Slack
- [ ] Runbook link shared in `#incidents` channel
- [ ] Kill switch access verified (ops dashboard reachable)

---

## Kill Switch Reference

> All of these are executable via the ops dashboard or Redis CLI. No deploy required.

| Kill Switch | Command / Action | Effect | Reversible? |
|---|---|---|---|
| Pause the drop | `redis-cli SET drop:{drop_id}:status paused` | Waiting room stops issuing entry tokens; existing token holders get "High demand" page | Yes: set to `active` |
| Stop all reservations | `kubectl scale deployment/reservation-service --replicas=0` | All `/reserve` calls return 503; waiting room holds users | Yes: scale back up |
| Inventory floor | `redis-cli SET drop:{drop_id}:floor 500` | The reserve script stops selling once remaining ≤ 500 (holds back 500 units as safety stock) | Yes: set to 0 |
| Tighten rate limit | Update Kong rate limit plugin via Admin API (no deploy) | Halve per-user and per-IP limits | Yes: revert config |
| Enable PSP bypass | Feature flag: `redis-cli SET ff:psp_bypass 1` | Queue payments for async processing; the user sees "payment pending", never "confirmed", and the already-pinned hold is confirmed only when the async charge succeeds (released, and the user told, if it fails); bypass holds are marked and reconciliation applies the 30-minute queue SLA to them instead of the 60 s grace | Yes: set to 0; watch for payment failure rate |
| Redirect to waiting room | CDN rule: return 302 to `/waiting-room` for all `/reserve` paths | Sends all users to waiting room; buys time | Yes: remove CDN rule |
| CDN cache purge | Fastly/CloudFront purge for `{drop_id}` prefix | Forces fresh content from origin | N/A |

---

## Incident Scenarios

---

### Scenario 1: p99 Latency Spike (> 2 seconds on reservation path)

**Detection**: `reservation_p99_latency_ms > 2000` alert fires. Grafana dashboard shows rising latency.

**Step 1: Identify the bottleneck**
```
Grafana: reservation-service → check per-span latency in Jaeger
  - Redis span > 500ms? → Redis bottleneck (see Redis section below)
  - PSP span > 2000ms? → PSP degradation (see PSP section below)
  - Queue depth > 10K? → Reservation service needs more pods
```

**Step 2: If Redis is the bottleneck**
- Check Redis Cluster health: `redis-cli CLUSTER INFO`
- Check connection pool saturation in Grafana (`redis_pool_active / redis_pool_capacity`)
- If a Redis node is unhealthy: Cluster will auto-failover within 30s; watch and confirm
- If pool is saturated: restart reservation-service pods to drain and reconnect: `kubectl rollout restart deployment/reservation-service`

**Step 3: If Kafka consumer lag is high (> 1000 messages)**
- Scale Order Worker: `kubectl scale deployment/order-worker --replicas=50`
- Watch lag decrease in Grafana over 2–3 minutes

**Step 4: If PSP is slow**
- Check PSP status page (bookmark it pre-drop)
- If PSP is globally degraded: enable PSP bypass kill switch
- Notify product manager: confirmation emails will be delayed

**Step 5: If nothing else resolves it**
- Pause the drop: `redis-cli SET drop:{drop_id}:status paused`
- Post to status page: "High demand — sale temporarily paused; your place in line is held"
- Diagnose root cause before resuming

---

### Scenario 2: Oversell Detected

**Detection**: Reconciliation job alert: `confirmed_orders > inventory_total`. Or: `inventory_remaining < 0` alert.

**This is a P0 incident. Escalate immediately.**

**Step 1: Stop new reservations immediately**
```bash
redis-cli SET drop:{drop_id}:status paused
kubectl scale deployment/reservation-service --replicas=0
```

**Step 2: Count the damage**
```sql
-- How many confirmed orders exist?
SELECT COUNT(*) FROM orders WHERE drop_id = '{drop_id}' AND status = 'confirmed';

-- What is initial inventory? (should be in the drop configuration table)
SELECT inventory FROM drops WHERE drop_id = '{drop_id}';
```
```bash
# What is the current Redis counter?
redis-cli GET "inventory:{drop_id}:{item_id}"
```

**Step 3: Identify how many excess sales occurred**
```
excess = confirmed_order_count - initial_inventory
```

**Step 4: Decision (product manager must be involved)**
- If `excess` is small (< 10): contact affected users directly; offer upgrades, refunds, or equivalent inventory
- If `excess` is large: initiate refunds for the last N orders (sorted by order confirmation time descending) through the keyed refund service, which writes the void tombstone first (`void.lua`); a manual refund outside it can be undone by a retry, because the PSP replays the original success for a repeated key

**Step 5: Root cause**
- Was the Redis Lua script executing correctly? Check for Lua errors in Redis logs
- Was there a counter sharding bug (shard counts don't add up to total)?
- Was there a reconciliation job that incremented the counter incorrectly?

**Step 6: Resume**
- Fix root cause
- Re-seed the inventory counter with the Scenario 4 procedure (new key epoch, `confirmed` and `active` markers recreated for every non-voided charge), not by setting a bare number
- Resume the drop with a reduced inventory count
- Post status update: "We're sorry for the delay; sale resuming with [N] remaining units"

---

### Scenario 3: PSP Timeout / Payment Failures Elevated

**Detection**: `psp_timeout_rate > 5%` alert. Users reporting "payment failed" errors.

**Step 1: Check PSP status page**
- If PSP is globally degraded: enable PSP bypass; payments queued for async processing
- If PSP is partially degraded (timeout, not error): reduce concurrent PSP calls via rate limit on reservation service

**Step 2: Check for duplicate charges**
```sql
-- Any duplicate psp_charge_id?
SELECT drop_id, psp_charge_id, COUNT(*) as cnt
FROM orders
GROUP BY drop_id, psp_charge_id
HAVING COUNT(*) > 1;
```
If found: **P0 escalation** — contact PSP and begin refund process for duplicates.

**Step 3: Check idempotency**
- If users report being charged twice: check idempotency_key in Redis for their session
- Cross-check with the PSP: retrieve the payment by the PSP ID stored in the pinned hold (`hold:{drop_id}:{reservation_id}`) or in Postgres; PSPs have no reliable "look up by idempotency key" call
- If charge exists in PSP but not in Postgres orders: Order Worker likely failed; check DLQ topic

**Step 4: Clear backlog**
- If PSP recovers: payments in the async queue will process automatically
- Monitor Kafka lag on `order.created` topic; it should drain

---

### Scenario 4: Redis Cluster Node Failure

**Detection**: `redis_node_failure` alert. Redis Cluster rebalancing in progress.

**What Redis Cluster does automatically** (within 10–30 seconds):
1. Detects failed node
2. Promotes replica to primary
3. Updates Cluster topology
4. All clients reconnect

**During the failover window (up to 30 seconds)**:
- In-flight reservation attempts will fail with connection errors
- Circuit breaker (CB1) opens; reservation service returns 503 to users
- Waiting room holds users (they don't see the error)

**Monitoring**:
- Watch `redis_cluster_node_count` in Grafana — should return to normal within 30s
- Watch `circuit_breaker_state{target="redis"}` — should close within 60s of Redis recovery
- Reservation success rate will dip and recover; this is expected

**Manual action required only if**:
- Circuit breaker doesn't close after 2 minutes → restart reservation-service pods
- Redis Cluster doesn't elect a new primary → manually trigger failover: `redis-cli CLUSTER FAILOVER`
- Inventory counter is lost or suspect (node holding the inventory key was the primary with no replica, or it failed over and may be missing the last second of decrements) → do **not** simply `SET` a number while sales are live:
  1. Pause the drop: `redis-cli SET drop:{drop_id}:status paused`
  2. Wait for in-flight payments to drain (longer than the 5 s PSP timeout)
  3. Run reconciliation to completion (resolve pinned holds, void orphan charges), then compute `remaining = initial_inventory − non-voided PSP charges`
  4. Bump the drop's key epoch (the tag in every key becomes `{drop_id.epoch}`, so holds, indexes and markers that survived on the promoted replica become unreachable), then reseed in the new epoch: `redis-cli SET "inventory:{drop_id.epoch}:{item_id}" {remaining}` and recreate a `confirmed` hold marker (`hold:{drop_id}:{reservation_id}`, a hash with `state` = `confirmed`, 24 h TTL) for the reservation behind every non-voided charge, plus an `active:{drop_id}:{user_id}` marker for each of those users, and re-apply the floor (`drop:{drop_id}:floor`) from configuration; otherwise a paid user's retry is told SOLD_OUT or can buy a second unit
  5. Resume: set the drop status back to `active`

---

### Scenario 5: Database (PostgreSQL) Failure

**Detection**: `postgres_connection_failure` alert. Order Worker returning errors.

**What happens automatically**:
- RDS Multi-AZ triggers failover to standby (30–60 seconds)
- Order Worker circuit breaker (CB3) opens; Kafka events accumulate (not lost — Kafka retains them)
- When Postgres recovers, Order Worker resumes consuming and processes the backlog

**During the outage**:
- Reservation path is NOT affected (Redis handles the reservation; Postgres is off the hot path)
- Users receive reservation confirmation normally
- Order persistence is delayed (Kafka events are queued); users may not receive confirmation email for a few minutes

**Monitor**:
- `kafka_consumer_lag{topic="order.created"}` will spike during the outage and drain after recovery
- `postgres_rds_failover_in_progress` metric

**After recovery**:
- Order Worker catches up automatically
- Run reconciliation job manually to verify no gaps: check `confirmed_orders_count` vs. `initial_inventory - redis_counter`

---

### Scenario 6: Stuck Reservations (Holds Not Released)

**Detection**: `expired_holds_overdue` (index entries more than 30 s past expiry, so the reaper is behind) or `pending_psp_holds_age` > 5 minutes.

**Symptoms**: Inventory counter shows units held but not being sold; users who paid are not getting orders.

**Step 1: Identify stuck holds**
```bash
# Expired holds the reaper has not yet returned (score = expiry unix time). A count that keeps
# growing means the reaper is down: check and restart it first.
redis-cli ZCOUNT "holds:{drop_id}:{item_id}" -inf "$(date +%s)"
redis-cli ZRANGEBYSCORE "holds:{drop_id}:{item_id}" -inf "$(date +%s)" LIMIT 0 20

# Holds waiting on an unknown PSP outcome are in the pinned index, scored by pin time (never scan the keyspace).
# Any pinned more than 5 minutes ago with no order in Postgres are stuck:
redis-cli ZRANGEBYSCORE "pinned:{drop_id}:{item_id}" -inf "$(( $(date +%s) - 300 ))" LIMIT 0 20
```

**Step 2: Check Order Worker**
```bash
kubectl logs -l app=order-worker --tail=100
# Look for errors, panics, or connectivity issues
```

**Step 3: Check DLQ**
- Look at dead-letter Kafka topic for failed order events
- Replay failed events if safe (after fixing the root cause)

**Step 4: Release stuck holds** (only if the PSP confirms no charge exists for the reservation)

Never `INCR` the counter by hand: if the reaper or a retry also releases the same hold, the unit is counted twice and inventory is inflated. Use the same atomic, idempotent release the service uses (it returns the unit only if the hold is still in the expiry index or the pinned index, and it clears the user's `active` marker):
Write the void tombstone **first** (so a stale or retried attempt can never confirm this reservation afterwards), wait at least the 60 s reconciliation grace period since the hold was pinned, then release:
```bash
redis-cli --eval scripts/redis/void.lua "void:{drop_id}:{reservation_id}" "active:{drop_id}:{user_id}" "hold:{drop_id}:{reservation_id}" , "{reservation_id}" 86400
redis-cli --eval scripts/redis/release.lua \
  "hold:{drop_id}:{reservation_id}" "inventory:{drop_id}:{item_id}" "holds:{drop_id}:{item_id}" \
  "pinned:{drop_id}:{item_id}" "active:{drop_id}:{user_id}" , "{reservation_id}" "{user_id}"
# Returns {1,"RELEASED"} if a unit was returned, {0,"ALREADY_SETTLED"} if the hold was already settled (safe to run twice).
```
If the PSP shows a charge exists, do the opposite: confirm the order instead of releasing.

---

## Communication Templates

**Status Page Update — Drop Paused:**
> We're experiencing high demand for [event name]. We've temporarily paused the sale to ensure a fair experience for everyone in line. Your position in the queue is saved. We'll resume in approximately [X] minutes. Thank you for your patience.

**Status Page Update — Delay in Confirmation:**
> You have a confirmed reservation for [event name]. Due to high processing volume, your confirmation email may be delayed by up to [X] minutes. Your spot is secured — no action needed.

**Status Page Update — Oversell (Requires Product Decision):**
> We're very sorry — due to a technical error, we issued more reservations than available inventory for [event name]. We're working to make this right and will contact affected customers individually within [X] hours. We sincerely apologize for this experience.

---

## Post-Incident

After every incident during a drop (even a minor one):
1. File a postmortem within 24 hours: root cause, timeline, action items
2. Update this runbook with any new failure modes discovered
3. File Jira tickets for all action items with owners and due dates
4. Schedule a game day to simulate the failure mode in staging before the next drop
