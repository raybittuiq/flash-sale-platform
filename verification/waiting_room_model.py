"""
Exhaustive model of the waiting-room admission protocol (PROPOSAL 2.2, appendix A.1, ADR 003).

Join: ZADD NX into a shard with a score taken from Redis TIME, clamped above the shard's copy of the
watermark; a signed ticket carrying the stored score is returned. A dispatcher advances the watermark W
and copies it to the shards. Enter: a logged-in client presents a ticket whose score is <= W and receives
one entry token. A waiting-room Redis failover loses the sorted sets, the watermark copies and the
dedupe markers; clients keep their signed tickets.

Properties checked in every reachable state:
  Q  no ticket is ever issued with a score <= W (queue jump)
  T  a token is minted only for a ticket whose score <= W
  D  before any failover: at most one token per ticket and at most one token per user
(After a failover duplicates are possible because the dedupe markers are lost; the per-user unit cap in
the inventory cluster is what bounds the damage, so D is only asserted before a failover.)

Flags: refuse_nowm  (the join script refuses while the shard has no watermark copy)
       tkt_once     (ticket_used marker)   user_once  (entered marker)
"""
import sys
from collections import deque

USERS = int(sys.argv[1]) if len(sys.argv) > 1 else 2
TMAX = int(sys.argv[2]) if len(sys.argv) > 2 else 4
FLAGS = set((sys.argv[3] if len(sys.argv) > 3 else "").split(","))

# state: (now, W, wm_present, zset, tickets, used, entered, tokens, failed, copies, bad)
#   zset: tuple per user of stored score or None
#   tickets: tuple per user of frozenset of scores the user holds
#   tokens: tuple per user of ticket-score tuples minted (to detect per-ticket duplicates)
def succ(s):
    now, W, wm, zset, tickets, used, entered, tokens, failed, copies, bad = s
    out = []
    if now < TMAX:
        out.append(("tick", (now + 1, W, wm, zset, tickets, used, entered, tokens, failed, copies, bad)))
    if W < now:
        out.append(("dispatch", (now, W + 1, True, zset, tickets, used, entered, tokens, failed, copies, bad)))
    for u in range(USERS):
        # join
        if "refuse_nowm" in FLAGS and not wm:
            pass
        else:
            if zset[u] is None:
                score = max(now, (W + 1) if wm else 0)
                nz = zset[:u] + (score,) + zset[u + 1:]
            else:
                score = zset[u]
                nz = zset
            nb = bad
            if score <= W and not (score in tickets[u]):
                nb = bad + (f"user{u} issued a ticket with score {score} <= watermark {W} (queue jump)",)
            nt = tickets[:u] + (tickets[u] | {score},) + tickets[u + 1:]
            if nz != zset or nt != tickets or nb != bad:
                out.append((f"join(u{u})", (now, W, wm, nz, nt, used, entered, tokens, failed, copies, nb)))
        # enter
        for sc in tickets[u]:
            if sc > W:
                continue
            if "tkt_once" in FLAGS and sc in used:
                continue
            if "user_once" in FLAGS and u in entered:
                continue
            nk = tokens[:u] + (tokens[u] + (sc,),) + tokens[u + 1:]
            out.append((f"enter(u{u},score={sc})", (now, W, wm, zset, tickets, used | {sc}, entered | {u}, nk, failed, copies, bad)))
    # a ticket can be copied to another user (bearer token before login), once
    if copies == 0:
        for u in range(USERS):
            for v in range(USERS):
                if u != v:
                    for sc in tickets[u]:
                        if sc not in tickets[v]:
                            nt = tickets[:v] + (tickets[v] | {sc},) + tickets[v + 1:]
                            out.append((f"copy(u{u}->u{v},score={sc})", (now, W, wm, zset, nt, used, entered, tokens, failed, 1, bad)))
    # waiting-room Redis failover: sets, watermark copies and dedupe markers are lost
    if not failed:
        out.append(("FAILOVER", (now, W, False, tuple(None for _ in range(USERS)), tickets, frozenset(), frozenset(), tokens, True, copies, bad)))
    return out

def violations(s):
    now, W, wm, zset, tickets, used, entered, tokens, failed, copies, bad = s
    v = list(bad)
    for u in range(USERS):
        for sc in tokens[u]:
            if sc > W:
                v.append(f"user{u} holds a token for score {sc} > watermark {W}")
    if not failed:
        allt = [sc for u in range(USERS) for sc in tokens[u]]
        for sc in set(allt):
            if allt.count(sc) > 1:
                v.append(f"ticket score {sc} minted {allt.count(sc)} tokens before any failover")
        for u in range(USERS):
            if len(tokens[u]) > 1:
                v.append(f"user{u} minted {len(tokens[u])} tokens before any failover")
    return v

def main():
    start = (0, 0, True, tuple(None for _ in range(USERS)), tuple(frozenset() for _ in range(USERS)),
             frozenset(), frozenset(), tuple(() for _ in range(USERS)), False, 0, ())
    parent = {start: None}; q = deque([start]); found = {}
    while q:
        s = q.popleft()
        for m in violations(s):
            k = m.split(" ")[1] + m[:30]
            found.setdefault(k, (m, s))
        for act, ns in succ(s):
            if ns not in parent:
                parent[ns] = (s, act); q.append(ns)
    print(f"users={USERS} tmax={TMAX} flags={sorted(f for f in FLAGS if f)}: {len(parent)} states")
    if not found:
        print("  NO VIOLATIONS"); return 0
    shown = 0
    for k, (m, s) in found.items():
        tr = []; cur = s
        while parent[cur] is not None:
            cur, a = parent[cur][0], parent[cur][1]; tr.append(a)
        tr.reverse()
        print(f"  VIOLATION: {m}\n    trace: " + " -> ".join(tr))
        shown += 1
        if shown >= 4: break
    return 1

if __name__ == "__main__":
    sys.exit(main())
