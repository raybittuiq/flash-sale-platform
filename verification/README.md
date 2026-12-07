# Protocol model check

`reservation_model.py` is an exhaustive model of the reservation protocol in `docs/PROPOSAL.md` (sections 2.3, 3.6, 3.7): attempts with retries and crashes, PSP outcomes including timeouts and late charges, the reaper, claim expiry, reconciliation and one Redis failover. It explores every interleaving and checks, in every reachable state, that

- the counter plus held units always equals the inventory, and never goes negative;
- confirmed units never exceed inventory (no oversell);
- every confirmed unit is paid for;
- a held unit is always in the expiry index;

and, in every terminal state, that every paid user has a confirmed unit and no hold is stuck.

```
python3 verification/reservation_model.py <units> <users> <attempts_per_user> <flags>
```

Flags (each switches one design decision on, so its necessity can be tested):

| Flag | Meaning |
|---|---|
| `pinfirst` | the hold is pinned before the PSP call (adopted) |
| `markers` | the failover re-seed recreates `confirmed` hold markers for non-voided charges (adopted) |
| `recon_first` | reconciliation runs to completion before the re-seed (adopted) |
| `voidmark` | void tombstone, written by every refund path and checked by the reserve script and `Confirm` (adopted) |
| `keeptomb` | the re-seed recreates tombstones for voided charges (adopted) |
| `idxcheck` | the reserve script treats a missing hold key whose index entry still exists as already held (adopted) |
| `quiet` | timing rules: reconciliation waits out the grace period, and the idempotency claim outlives an attempt (adopted) |
| `nativettl` | adversarial environment: a hold key can expire natively before the reaper runs |
| `replay_stale` | adversarial environment: the PSP replays the original success for a refunded charge's idempotency key |

`ATT_LIMITS=2,1` gives user 0 two attempts and user 1 one, which keeps the interleavings that matter and shrinks the state space. The 1-unit/2-user runs take seconds to minutes.

Adopted design: `pinfirst,markers,recon_first,voidmark,keeptomb,idxcheck,quiet`, checked with both adversarial environment flags on.

| Design | Result |
|---|---|
| As first documented (no flags) | Violations: failover loses a paid user's unit, oversell after a stale `Confirm`, negative counter, and a user who paid, crashed and was refunded |
| Adopted design, 1 unit / 2 users / 2 attempts, and 2 units / 3 users / 1 attempt | No violations |
| Adopted design, 2 units / 2 users / 2 attempts | No violations |
| Without `idxcheck` (2 units, `nativettl`) | A unit leaks: the hold key expires natively, the retry decrements again, and the reaper can never return the first |
| Without `keeptomb` (`replay_stale`) | A refunded charge is re-confirmed after a failover (sold unit, refunded payment) |
| Without `pinfirst` | A user who paid and then crashed is refunded because the reaper returned and resold the unit |
| Without `markers` or without `recon_first` | Violations return at failover |
| Without `quiet` | Reconciliation can release a hold while its payment is still in flight |

The terminal check also fails any user who observed a successful payment but ended refunded without a unit.

Not modeled here: the per-user unit cap (`active` marker), the 120 s key-TTL margin, PSP outage pin storms, multiple drops, or Redis-side script atomicity (assumed).

## Order pipeline model

`order_pipeline_model.py` models the Kafka -> Order Worker -> Postgres path (at-least-once delivery, duplicate publishes, consumer crashes before and after the database commit, batched idempotent inserts, the `sold <= total` guard, refusal and refund).

```
python3 verification/order_pipeline_model.py <item_total> <paid_reservations> <flags>
```

Flags: `count_new` (the guard counts rows actually inserted), `tomb_txn` (a refusal is recorded in the same transaction as the inserts). The model splits a failed batch per event, as the proposal specifies; it does not model the `order.confirmed` outbox or the partition-key unique index.

| Design | Result |
|---|---|
| Guard counts events in the batch (`n` = batch size) | `sold` drifts above the real order count after a duplicate event |
| Guard counts inserted rows, refusal recorded only when the refund runs | A consumer crash before the offset commit refunds the same reservation twice |
| `count_new,tomb_txn` (adopted) | No violations (1 unit/2 reservations, 1/3, 2/3) |
