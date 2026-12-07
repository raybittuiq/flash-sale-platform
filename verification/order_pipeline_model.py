"""
Exhaustive model of the order pipeline (PROPOSAL 2.4, 3.6, 3.7): Kafka at-least-once delivery,
duplicate publishes (producer retry, outbox republish), consumer crashes before/after the DB commit,
batched idempotent inserts, the per-item sold-count guard, dead-letter and refund.

Flags:
  count_new   : the guard increments `sold` by the number of rows actually inserted (not events in batch)
  tomb_txn    : a refusal writes a row under the same idempotency key in the SAME transaction as the inserts, so a late
                duplicate event hits ON CONFLICT DO NOTHING
"""
import sys
from collections import deque

T = int(sys.argv[1]) if len(sys.argv) > 1 else 1        # item total
R = int(sys.argv[2]) if len(sys.argv) > 2 else 2        # paid reservations (R > T tests the backstop)
FLAGS = set((sys.argv[3] if len(sys.argv) > 3 else "").split(","))
MAX_PUB = 2   # publishes per reservation (original + one duplicate/republish)

# state: (queue tuple of events, pubs per r, orders frozenset, tomb frozenset, refunded frozenset,
#         sold, inflight batch (tuple) or None, db_done bool, dlq tuple)
def succ(s):
    queue, pubs, orders, tomb, refunded, sold, batch, db_done, dlq = s
    out = []
    # producer republish / duplicate
    for r in range(R):
        if pubs[r] < MAX_PUB:
            np = pubs[:r] + (pubs[r] + 1,) + pubs[r + 1:]
            out.append((f"publish(r{r})", (queue + (r,), np, orders, tomb, refunded, sold, batch, db_done, dlq)))
    # consumer
    if batch is None and queue:
        b = queue[:2]
        out.append((f"poll{b}", (queue, pubs, orders, tomb, refunded, sold, b, False, dlq)))
    if batch is not None:
        if not db_done:
            # one DB transaction for the batch
            new = []
            for r in batch:
                if r not in orders and r not in tomb and r not in new:
                    new.append(r)
            n = len(new) if "count_new" in FLAGS else len(batch)
            if sold + n <= T:
                no, ns = orders | frozenset(new), sold + n
                if "count_new" not in FLAGS:
                    pass
                out.append(("db-commit-batch", (queue, pubs, no, tomb, refunded, ns, batch, True, dlq)))
            else:
                # batch rolled back; split: handle events one at a time, extras dead-lettered
                no, ns, nt, ndlq = orders, sold, tomb, dlq
                for r in batch:
                    if r in no or r in nt:
                        continue
                    if ns + 1 <= T:
                        no, ns = no | {r}, ns + 1
                    else:
                        ndlq = ndlq[:r] + (min(2, ndlq[r] + 1),) + ndlq[r + 1:]
                        if "tomb_txn" in FLAGS:
                            nt = nt | {r}   # refusal row written in the SAME transaction
                out.append(("db-commit-split+dlq", (queue, pubs, no, nt, refunded, ns, batch, True, ndlq)))
            out.append(("CRASH-before-commit", (queue, pubs, orders, tomb, refunded, sold, None, False, dlq)))
        else:
            out.append(("commit-offset", (queue[len(batch):], pubs, orders, tomb, refunded, sold, None, False, dlq)))
            out.append(("CRASH-after-db", (queue, pubs, orders, tomb, refunded, sold, None, False, dlq)))
    # refund of dead-lettered reservations
    for r in range(R):
        if dlq[r] > refunded[r]:
            nt = tomb | {r} if "tombstone" in FLAGS else tomb
            nr = refunded[:r] + (refunded[r] + 1,) + refunded[r + 1:]
            out.append((f"refund(r{r})", (queue, pubs, orders, nt, nr, sold, batch, db_done, dlq)))
    return out

def violations(s):
    queue, pubs, orders, tomb, refunded, sold, batch, db_done, dlq = s
    v = []
    if len(orders) > T:
        v.append(f"OVERSELL: {len(orders)} orders for {T} units")
    if sold != len(orders):
        v.append(f"sold counter {sold} != orders {len(orders)} (guard drifted)")
    for r in range(R):
        if refunded[r] > 1:
            v.append(f"r{r} refunded {refunded[r]} times (double refund)")
        if refunded[r] and r in orders:
            v.append(f"r{r} was refunded and also has an order (paid-for unit sold twice or refund of a fulfilled order)")
    return v

def terminal_violations(s):
    queue, pubs, orders, tomb, refunded, sold, batch, db_done, dlq = s
    v = []
    for r in range(R):
        if (r in orders) == (refunded[r] > 0):
            v.append(f"r{r}: order={r in orders} refunds={refunded[r]} (must be exactly one outcome)")
    return v

def main():
    start = (tuple(range(R)), tuple(1 for _ in range(R)), frozenset(), frozenset(), tuple(0 for _ in range(R)), 0, None, False, tuple(0 for _ in range(R)))
    parent = {start: None}; q = deque([start]); found = {}; nterm = 0
    while q:
        s = q.popleft()
        for m in violations(s):
            found.setdefault(m.split(":")[0].split(" ")[0] + m[:20], (m, s))
        sc = succ(s)
        # terminal = nothing but the producer publishing more, with queue drained and no batch
        busy = [a for a, _ in sc if not a.startswith("publish")]
        if not busy:
            nterm += 1
            for m in terminal_violations(s):
                found.setdefault("END" + m[:12], (m, s))
        for act, ns in sc:
            if ns not in parent:
                parent[ns] = (s, act); q.append(ns)
    print(f"total={T} reservations={R} flags={sorted(f for f in FLAGS if f)}: {len(parent)} states, {nterm} terminal")
    if not found:
        print("  NO VIOLATIONS"); return 0
    for k, (m, s) in found.items():
        tr = []; cur = s
        while parent[cur] is not None:
            cur, a = parent[cur][0], parent[cur][1]; tr.append(a)
        tr.reverse()
        print(f"  VIOLATION: {m}\n    trace: " + " -> ".join(tr))
    return 1

if __name__ == "__main__":
    sys.exit(main())
