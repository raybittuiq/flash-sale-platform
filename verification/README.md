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

Flags: `markers` (re-seed recreates confirmed hold markers), `recon_first` (reconcile before re-seeding), `voidmark` (void tombstone), `pinfirst` (pin before the PSP call), `quiet` (reconciliation and claim expiry wait for in-flight attempts). The 1-unit, 2-user, 2-attempt runs take about a minute each.

| Design | Result |
|---|---|
| As first documented (no flags) | Violations: failover loses a paid user's unit, oversell after a stale `Confirm`, negative counter |
| `markers,recon_first` only | Still violates: confirmed unit without a payment |
| `markers,recon_first,voidmark` (adopted) | No violations (1 unit/2 users/2 attempts, and 2 units/3 users/1 attempt) |
| `pinfirst,markers,recon_first,quiet` | No violations; shows a timing-based alternative also works |
| Remove `markers`, or `recon_first`, from the adopted design | Violations return, so both are needed |

The model covers one item and the Redis, PSP and reconciliation interactions. It does not model Kafka, Postgres batching, the waiting room or multi-region routing, so it supports the inventory/payment correctness claims only.

## Order pipeline model

`order_pipeline_model.py` models the Kafka -> Order Worker -> Postgres path (at-least-once delivery, duplicate publishes, consumer crashes before and after the database commit, batched idempotent inserts, the `sold <= total` guard, refusal and refund).

```
python3 verification/order_pipeline_model.py <item_total> <paid_reservations> <flags>
```

Flags: `count_new` (the guard counts rows actually inserted), `tomb_txn` (a refusal is recorded in the same transaction as the inserts).

| Design | Result |
|---|---|
| Guard counts events in the batch (`n` = batch size) | `sold` drifts above the real order count after a duplicate event |
| Guard counts inserted rows, refusal recorded only when the refund runs | A consumer crash before the offset commit refunds the same reservation twice |
| `count_new,tomb_txn` (adopted) | No violations (1 unit/2 reservations, 1/3, 2/3) |
