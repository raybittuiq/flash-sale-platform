# ADR 004: UUID Idempotency Keys for Payment and Order Safety

**Status**: Accepted  
**Date**: 2026-11-29  
**Deciders**: Platform Engineering

---

## Context

The original system charged users without creating orders (payment succeeded, DB write failed). It had no mechanism to safely retry a timed-out PSP call — retrying naively charges twice. We need an idempotency strategy that makes the entire reservation-to-payment-to-order path safe to retry at any step without double-charging or double-ordering.

## Decision

Generate a **UUID idempotency key** per reservation attempt. This key is:
1. Generated client-side on the first "Reserve" click (stored in `localStorage` for the session)
2. Sent with every reservation request to the Reservation Service
3. Stored in Redis with the reservation result (24-hour TTL)
4. Passed to the PSP as the PSP's idempotency key in its server-derived form (a hash of user, drop and client key), never the raw client value
5. Written to the Postgres orders table, unique together with `drop_id` (a unique index on a partitioned table must include the partition key)
6. Included in every Kafka event for the order pipeline

7. Used, together with the authenticated user and the drop, to derive the `reservation_id` deterministically (e.g., UUIDv5), so the inventory Lua script can recognise a retry of the same reservation and skip the decrement

The scope of one idempotency key is one reservation attempt for one user for one drop. If the user abandons and retries (new session), a new key is generated.

## Idempotency Check Flow

```
Request arrives with idempotency_key →
  Redis GET idempotency:{drop_id}:{user_id}:{key} →   (scoped by the authenticated user)
    Hit: return cached result immediately (no processing)
    Miss:
      SET idempotency:{drop_id}:{user_id}:{key} = "processing" (NX, EX 30s) → lock
      If lock fails: another request with same key is in-flight →
        wait and return "pending" (client retries after 1s)
      Process reservation →
      SET idempotency:{drop_id}:{user_id}:{key} = {result_json} (EX 86400)
```

The `NX` (set if not exists) on the lock prevents two simultaneous requests with the same key from both processing.

## PSP Idempotency

Stripe, Braintree, and Adyen all support idempotency keys on charge requests (`Idempotency-Key` header on Stripe; equivalent on others). We pass our internal `idempotency_key` as the PSP idempotency key.

Behavior: if a PSP call times out and we retry with the same key, the PSP returns the original charge result (success or failure). No new charge is created. This is the contractual guarantee from the PSP.

Most PSPs offer no "look up by idempotency key" call, and searching by metadata is only eventually consistent, so neither is relied on: the payment is created and confirmed in one idempotent call, its PSP-side ID is stored in the hold and in Postgres, and every later check retrieves by that ID. If the ID is lost in a crash, repeating the same idempotent call returns the original payment.

## Order Worker Idempotency

The Order Worker may receive the same `order.created` Kafka event multiple times (Kafka's at-least-once delivery). The idempotency key on the event is used to prevent duplicate order writes:

```sql
INSERT INTO orders (reservation_id, user_id, item_id, psp_charge_id, idempotency_key, ...)
VALUES (...)
ON CONFLICT (drop_id, idempotency_key) DO NOTHING;
```

If the conflict fires, the row already exists — the event is a duplicate and is safely discarded. A reservation refused because the per-item total is already sold is stored as a `refused` row under the same key in the same transaction, so a redelivered event cannot be refused (and refunded) twice.

## Alternatives Considered

| Option | Why rejected |
|---|---|
| DB-level unique constraint only | Doesn't prevent double PSP charge (the constraint only catches duplicate DB writes) |
| Redis-only idempotency (no DB column) | Redis TTL means old idempotency keys are lost; a replay of old events could re-insert |
| Server-generated idempotency key | Requires client to persist the server-issued key across page refreshes; client-generated is simpler |
| Session-based deduplication | Session expiry doesn't align with reservation TTL; more complex |

## Consequences

**Positive:**
- Double-charge prevention: contractually guaranteed by PSP + enforced at our layer
- Safe to retry: any step of the pipeline can be retried with the same key; the result is deterministic
- Kafka at-least-once + idempotent consumer = exactly-once business effect
- Audit trail: idempotency key links reservation, payment, and order records across all systems

**Negative / Mitigations:**
- Client-side key generation requires the frontend to persist the key across retries. Mitigation: `localStorage` with a session-scoped key; server also stores it and can return it to a re-authenticated user.
- 24-hour Redis TTL means keys expire. Mitigation: Postgres `idempotency_key` column is permanent; for events older than 24 hours, the DB check is authoritative.
- Key collision (UUID4): probability of collision across 50K reservations per drop is astronomically small (~10^-28 by the birthday bound for 50K random 122-bit values; keys are also scoped per user, so lower still). Not a practical concern.
