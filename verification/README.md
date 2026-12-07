# Protocol model check

`reservation_model.py` is an exhaustive model of the reservation protocol in `docs/PROPOSAL.md` (sections 2.3, 3.6, 3.7, detailed in `docs/APPENDIX-protocol-details.md` A.2 to A.4): attempts with retries and crashes, PSP outcomes including timeouts and late charges, the reaper, claim expiry, reconciliation and one Redis failover. It explores every interleaving and checks, in every reachable state, that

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
| `epoch` | the failover re-seed moves to a new key epoch, so old keys are unreachable (adopted) |
| `nativettl` | adversarial environment: a hold key can expire natively before the reaper runs |
| `replica_keeps` | adversarial environment: replication is asynchronous, so the promoted replica still has the unpaid holds and index entries |
| `replay_stale` | adversarial environment: the PSP replays the original success for a refunded charge's idempotency key |

`ATT_LIMITS=2,1` gives user 0 two attempts and user 1 one, which keeps the interleavings that matter and shrinks the state space. The 1-unit/2-user runs take seconds to minutes.

Adopted design: `pinfirst,markers,recon_first,voidmark,keeptomb,idxcheck,quiet,epoch`, checked with the adversarial environment flags (`nativettl`, `replay_stale`, `replica_keeps`) on.

| Design | Result |
|---|---|
| As first documented (no flags) | Violations: failover loses a paid user's unit, oversell after a stale `Confirm`, negative counter, and a user who paid, crashed and was refunded |
| Adopted design, 1 unit / 2 users / 2 attempts, and 2 units / 3 users / 1 attempt | No violations |
| Adopted design, 2 units / 2 users / 2 attempts | No violations |
| `replica_keeps` without `epoch` (2 units) | The surviving hold is still reachable after the re-seed, the reaper later returns its unit, and the counter ends above the truth (counter 2 + 1 held ≠ 2 units): oversell |
| `replica_keeps` with `epoch` | No violations |
| Without `idxcheck` (2 units, `nativettl`) | A unit leaks: the hold key expires natively, the retry decrements again, and the reaper can never return the first |
| Without `keeptomb` (`replay_stale`) | A refunded charge is re-confirmed after a failover (sold unit, refunded payment) |
| Without `pinfirst` | A user who paid and then crashed is refunded because the reaper returned and resold the unit |
| Without `markers` or without `recon_first` | Violations return at failover |
| Without `quiet` | Reconciliation can release a hold while its payment is still in flight |

The terminal check also fails any user who observed a successful payment but ended refunded without a unit.

Not modeled here, and so supported only by reasoning (the failover also keeps the waiting-room watermark across a failover, an assumption justified by restoring it monotonically from the CDN status object): the per-user unit cap (`active` marker) and a user retrying with a new idempotency key after a release or void (the model has one reservation identity per user, which makes its tombstone stricter than the design); the hold-hash schema and the pinned index; the 120 s key-TTL margin; PSP outage pin storms; multiple drops; and Redis-side script atomicity (assumed). Reconciliation is given exact knowledge of whether a charge exists. The design justifies that by recovering a lost PSP ID with the same idempotent create-and-confirm call and cancelling any payment that has not succeeded, but that recovery step is not itself modeled. Failover happens once, at quiescence.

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

## Waiting-room model

`waiting_room_model.py` models join (a score from Redis `TIME`, clamped above the shard's watermark copy, stored with `ZADD NX`, ticket carrying the stored score), the dispatcher advancing the watermark and copying it to the shards, `enter` (one token per ticket and per user), a ticket being copied to another user, and a waiting-room Redis failover that loses the sorted sets, the watermark copies and the dedupe markers.

```
python3 verification/waiting_room_model.py <users> <time_horizon> <flags>
```

Flags: `refuse_nowm` (the join script refuses while the shard has no watermark copy), `tkt_once` (`ticket_used` marker), `user_once` (`entered` marker).

Checked in every state: no ticket is issued with a score at or below the watermark; no token is minted for a score above it; and, before any failover, at most one token per ticket and per user. After a failover the dedupe markers are lost, so duplicate tokens are possible; the per-user unit cap (`active` marker) in the inventory cluster bounds the damage, which is why that property is asserted only before a failover.

| Design | Result |
|---|---|
| As first documented (no refusal while the watermark copy is missing) | Queue jump: right after a failover a join is scored at the watermark and admitted instantly |
| `refuse_nowm,tkt_once,user_once` (adopted), 2 users / horizon 4 and 3 users / horizon 3 | No violations |
| Without `tkt_once` | A copied ticket mints a second token |
| Without `user_once` | One user mints two tokens by holding two tickets |

None of the three models covers multi-region routing, the edge or real throughput; those rest on the arithmetic in `docs/PROPOSAL.md` section 3.9 and need load tests.

## Unit-cap model

`unit_cap_model.py` models the one-unit-per-user rule: two users, each able to reserve under two different idempotency keys, with the `active` marker, the reaper being down so a hold key expires natively, a pinned hold, and a failover re-seed. Checked in every state: conservation, at most one live reservation per user, and (when nothing is in flight) no `active` marker pointing at a reservation that is gone and no live reservation without its marker.

```
python3 verification/unit_cap_model.py <units> <users> <flags>      # flags: member_user, reseed_active
```

| Design | Result |
|---|---|
| `member_user,reseed_active` (adopted), 2 and 3 units | No violations |
| Reaper learns the user only from the hold key | A stranded marker: the hold key expires, the reaper returns the unit but cannot clear `active`, and the user is locked out |
| Failover re-seed does not restore markers | A user with a confirmed unit reserves a second one |

## Lua scripts against real Redis

`redis_scripts_test.py` starts throwaway `redis-server` processes on private ports (it never touches another Redis), runs the scripts in `scripts/redis/` in standalone and single-node cluster mode, and checks each documented behaviour (97 checks): reserve, retry, `LIMIT`, `VOIDED`, `PAUSED`, floor and sold-out, pin, confirm, `void.lua`, release and reaper idempotency, a reaper sweep when the hold key has already expired, hash-tag slot sharing (and the `CROSSSLOT` error when keys do not share a tag), and a 3,000-operation randomized check that conservation and one-unit-per-user hold. Each of eight deliberate breaks of the scripts (ignoring an index entry whose hold key expired, not clearing the active marker, ignoring the tombstone, releasing without the index check, pin not leaving the expiry index, ignoring the paused status, `void.lua` not clearing the marker, and clearing it unconditionally) is caught by the suite.

```
python3 verification/redis_scripts_test.py
```
