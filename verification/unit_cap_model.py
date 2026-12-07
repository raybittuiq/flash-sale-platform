"""
Exhaustive model of the one-unit-per-user rule (PROPOSAL 2.3 and appendix A.2: the `active` marker), with each user able to
reserve under two different idempotency keys (reservation ids A and B), the reaper being down long enough
for a hold key to expire natively, a user retrying with a new key, and a failover re-seed.

Per reservation state: N none, H held (in the expiry index), G held but the hold key has expired natively
(the index entry remains), P pinned (payment may exist), C confirmed.

Properties:
  conservation   counter + units in H/G/P/C == total units
  cap            no user ever holds more than one live reservation
  stranded       when nothing is in flight, an `active` marker never points at a reservation that is gone
  unprotected    when nothing is in flight, a user with a live reservation always has the marker
                 (otherwise a second purchase is possible)

Flags: member_user  the reaper learns the user from the index member (reservation_id|user_id), so it can
                    clear the marker even when the hold key already expired (the adopted design)
       reseed_active the failover re-seed restores the marker of every user behind a confirmed unit
"""
import sys
from collections import deque

UNITS = int(sys.argv[1]) if len(sys.argv) > 1 else 2
USERS = int(sys.argv[2]) if len(sys.argv) > 2 else 2
FLAGS = set((sys.argv[3] if len(sys.argv) > 3 else "").split(","))
RIDS = 2
N, H, G, P, C = "N", "H", "G", "P", "C"

# state: (counter, act, st, failed)   act: tuple per user of rid or None; st: tuple of tuple per user per rid
def set_st(st, u, r, v):
    row = list(st[u]); row[r] = v
    return st[:u] + (tuple(row),) + st[u + 1:]

def set_act(act, u, v):
    return act[:u] + (v,) + act[u + 1:]

def succ(s):
    c, act, st, failed = s
    out = []
    for u in range(USERS):
        for r in range(RIDS):
            cur = st[u][r]
            if cur == N:
                if act[u] is not None and act[u] != r:
                    continue  # LIMIT: the user already has another reservation
                if c > 0:
                    out.append((f"reserve(u{u},k{r})", (c - 1, set_act(act, u, r), set_st(st, u, r, H), failed)))
            if cur == H:
                out.append((f"hold-key-native-expiry(u{u},k{r})", (c, act, set_st(st, u, r, G), failed)))
            if cur in (H, G):
                out.append((f"pin(u{u},k{r})", (c, act, set_st(st, u, r, P), failed)))
                # reaper returns an expired, unsettled hold
                if cur == H or "member_user" in FLAGS:
                    na = set_act(act, u, None) if act[u] == r else act
                else:
                    na = act  # old design: the hold key is gone, so the reaper cannot name the user
                out.append((f"reaper(u{u},k{r})", (c + 1, na, set_st(st, u, r, N), failed)))
            if cur == P:
                out.append((f"confirm(u{u},k{r})", (c, act, set_st(st, u, r, C), failed)))
                na = set_act(act, u, None) if act[u] == r else act
                out.append((f"release-after-failure(u{u},k{r})", (c + 1, na, set_st(st, u, r, N), failed)))
    # failover once, when nothing is mid-payment: unpaid holds are lost, confirmed units survive
    if not failed:
        nst = tuple(tuple(C if v in (C, P) else N for v in row) for row in st)
        kept = sum(1 for row in nst for v in row if v == C)
        nact = tuple((next((r for r in range(RIDS) if nst[u][r] == C), None) if "reseed_active" in FLAGS else None) for u in range(USERS))
        out.append(("FAILOVER+RESEED", (UNITS - kept, nact, nst, True)))
    return out

def violations(s):
    c, act, st, failed = s
    v = []
    live = sum(1 for row in st for x in row if x != N)
    if c + live != UNITS:
        v.append(f"conservation broken: counter {c} + live units {live} != {UNITS}")
    for u in range(USERS):
        n_live = sum(1 for x in st[u] if x != N)
        if n_live > 1:
            v.append(f"cap broken: user{u} holds {n_live} units")
    inflight = any(x in (H, G, P) for row in st for x in row)
    if not inflight:
        for u in range(USERS):
            a = act[u]
            if a is not None and st[u][a] == N:
                v.append(f"stranded marker: user{u} active={a} but that reservation is gone (locked out until the marker expires)")
            if a is None and any(x == C for x in st[u]):
                v.append(f"unprotected: user{u} owns a confirmed unit but has no active marker (a second purchase is possible)")
    return v

def main():
    start = (UNITS, tuple(None for _ in range(USERS)), tuple(tuple(N for _ in range(RIDS)) for _ in range(USERS)), False)
    parent = {start: None}; q = deque([start]); found = {}
    while q:
        s = q.popleft()
        for m in violations(s):
            found.setdefault(m.split(":")[0] + m.split(":")[0], (m, s))
        for act, ns in succ(s):
            if ns not in parent:
                parent[ns] = (s, act); q.append(ns)
    print(f"units={UNITS} users={USERS} flags={sorted(f for f in FLAGS if f)}: {len(parent)} states")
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
