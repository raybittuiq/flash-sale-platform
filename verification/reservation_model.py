"""
Exhaustive model of the documented reservation protocol (PROPOSAL 2.3 / 3.6 / 3.7 and appendix A.2 to A.4).

Explores EVERY interleaving of: attempts (with retries and crashes), PSP outcomes (including timeouts
and late charges), the reaper, claim expiry, reconciliation, and one Redis failover, and checks
safety invariants in every reachable state plus end-state consistency in every terminal state.

Variants let us test the documented design against candidate fixes.
"""
import sys, itertools
from collections import deque

N_UNITS = int(sys.argv[1]) if len(sys.argv) > 1 else 1
N_USERS = int(sys.argv[2]) if len(sys.argv) > 2 else 2
N_ATT = int(sys.argv[3]) if len(sys.argv) > 3 else 2
VARIANT = sys.argv[4] if len(sys.argv) > 4 else "doc"
# VARIANT flags (comma separated):
#   doc            : design as currently documented
#   markers        : failover re-seed also recreates confirmed hold markers (proposed fix)
#   recon_first    : failover first resolves pinned holds and orphan charges (proposed fix)
FLAGS = set(VARIANT.split(","))

N, H, P, C, G = "N", "H", "P", "C", "G"  # hold states: none / held / pinned(pending_psp) / confirmed

# user = (hold, idx, expired, key, psp, late, pspfail, attempts, vm, lk)  vm = voided tombstone, lk = user was told payment succeeded
import os
ATT_LIMITS = [int(x) for x in os.environ.get("ATT_LIMITS", "").split(",") if x] or [N_ATT] * 16
def U0(i=0):
    lim = ATT_LIMITS[i]
    return (N, 0, 0, None, None, False, False, tuple("idle" if a < lim else "done" for a in range(N_ATT)), False, False)

def with_(u, **kw):
    names = ["hold", "idx", "expired", "key", "psp", "late", "pspfail", "att", "vm", "lk"]
    d = dict(zip(names, u)); d.update(kw)
    return tuple(d[n] for n in names)

def set_user(state, i, u):
    c, users, fo = state
    return (c, users[:i] + (u,) + users[i + 1:], fo)

def set_c(state, c):
    return (c, state[1], state[2])

def successors(state):
    c, users, fo = state
    out = []
    for i, u in enumerate(users):
        hold, idx, exp, key, psp, late, pspfail, att, vm, lk = u
        # ---- attempts ----
        for a, pc in enumerate(att):
            def upd(newpc, **kw):
                na = att[:a] + (newpc,) + att[a + 1:]
                return with_(u, att=na, **kw)
            if pc == "idle":
                if a > 0 and att[a - 1] == "idle":
                    continue
                if key is None:
                    out.append((f"u{i}a{a}:claim", set_user(state, i, upd("claimed", key="P"))))
                else:
                    out.append((f"u{i}a{a}:claim-seen", set_user(state, i, upd("done"))))
            elif pc == "claimed":
                if vm and "voidmark" in FLAGS:
                    out.append((f"u{i}a{a}:lua-VOIDED", set_user(state, i, upd("done", key=None))))
                elif hold != N and not (hold == G and "idxcheck" not in FLAGS):
                    out.append((f"u{i}a{a}:lua-ALREADY_HELD", set_user(state, i, upd("held"))))
                elif c > 0:
                    s = set_user(set_c(state, c - 1), i, upd("held", hold=H, idx=1, expired=0))
                    out.append((f"u{i}a{a}:lua-OK", s))
                else:
                    out.append((f"u{i}a{a}:lua-SOLDOUT", set_user(state, i, upd("done", key="D"))))
            elif pc == "held" and "pinfirst" in FLAGS:
                if idx == 1:
                    out.append((f"u{i}a{a}:pin-before-pay", set_user(state, i, upd("pinned", hold=P, idx=0))))
                elif hold in (P, C):
                    out.append((f"u{i}a{a}:pin-before-pay-idem", set_user(state, i, upd("pinned"))))
                else:
                    out.append((f"u{i}a{a}:hold-expired-no-charge", set_user(state, i, upd("done", key=None))))
            elif pc in ("held", "pinned"):
                if "replay_stale" in FLAGS and psp == "V":
                    out.append((f"u{i}a{a}:psp-replay-STALE-OK", set_user(state, i, upd("psp_ok", lk=True))))
                elif pspfail or psp == "V":
                    out.append((f"u{i}a{a}:psp-replay-fail", set_user(state, i, upd("psp_fail"))))
                elif psp == "Ch":
                    out.append((f"u{i}a{a}:psp-replay-ok", set_user(state, i, upd("psp_ok", lk=True))))
                else:
                    out.append((f"u{i}a{a}:psp-ok", set_user(state, i, upd("psp_ok", psp="Ch", late=False, lk=True))))
                    out.append((f"u{i}a{a}:psp-timeout-charged", set_user(state, i, upd("psp_to", psp="Ch", late=False))))
                    out.append((f"u{i}a{a}:psp-timeout-late", set_user(state, i, upd("psp_to", late=True))))
                    if not late:
                        out.append((f"u{i}a{a}:psp-fail", set_user(state, i, upd("psp_fail", pspfail=True))))
            elif pc == "psp_ok":
                if vm and "voidmark" in FLAGS:
                    out.append((f"u{i}a{a}:confirm-REFUSED-voided", set_user(state, i, upd("done", psp="V", key=None))))
                elif hold in (H, P):
                    out.append((f"u{i}a{a}:confirm", set_user(state, i, upd("confirmed", hold=C, idx=0))))
                elif hold == C:
                    out.append((f"u{i}a{a}:confirm-idem", set_user(state, i, upd("confirmed"))))
                else:  # no hold: void the charge
                    out.append((f"u{i}a{a}:confirm-NOHOLD-void", set_user(state, i, upd("done", psp="V", key=None, vm=("voidmark" in FLAGS)))))
            elif pc == "confirmed":
                out.append((f"u{i}a{a}:store-result", set_user(state, i, upd("done", key="D"))))
            elif pc == "psp_fail":
                if idx == 1 or hold == P:
                    s = set_user(set_c(state, c + 1), i, upd("done", hold=N, idx=0, key=None))
                else:
                    s = set_user(state, i, upd("done", key=None))
                out.append((f"u{i}a{a}:release", s))
            elif pc == "psp_to":
                if "pinfirst" in FLAGS:
                    out.append((f"u{i}a{a}:timeout-stay-pinned", set_user(state, i, upd("done"))))
                elif idx == 1:
                    out.append((f"u{i}a{a}:pin", set_user(state, i, upd("done", hold=P, idx=0))))
                else:
                    out.append((f"u{i}a{a}:pin-nohold", set_user(state, i, upd("done"))))
            if pc in ("claimed", "held", "pinned", "psp_ok", "psp_to", "psp_fail", "confirmed"):
                out.append((f"u{i}a{a}:CRASH", set_user(state, i, upd("dead"))))
        # ---- background actors ----
        if idx == 1 and not exp:
            out.append((f"u{i}:expire", set_user(state, i, with_(u, expired=1))))
        if "nativettl" in FLAGS and hold == H and idx == 1 and exp:
            out.append((f"u{i}:hold-key-native-expiry", set_user(state, i, with_(u, hold=G))))
        if idx == 1 and exp:
            out.append((f"u{i}:reaper", set_user(set_c(state, c + 1), i, with_(u, hold=N, idx=0, expired=0))))
        alive = any(pc in ("claimed", "held", "pinned", "psp_ok", "psp_to", "psp_fail", "confirmed") for pc in att)
        if key == "P" and not (alive and "quiet" in FLAGS):
            out.append((f"u{i}:claim-expire", set_user(state, i, with_(u, key=None))))
        if late and psp is None:
            out.append((f"u{i}:psp-late-lands", set_user(state, i, with_(u, psp="Ch", late=False))))
        if hold == P and not (alive and "quiet" in FLAGS):
            if psp == "Ch":
                out.append((f"u{i}:recon-confirm-pinned", set_user(state, i, with_(u, hold=C))))
            else:
                out.append((f"u{i}:recon-release-pinned", set_user(set_c(state, c + 1), i, with_(u, hold=N, vm=("voidmark" in FLAGS)))))
        if psp == "Ch" and hold == N and not (alive and "quiet" in FLAGS):
            out.append((f"u{i}:recon-void-orphan", set_user(state, i, with_(u, psp="V", vm=("voidmark" in FLAGS)))))
    # ---- failover (once, when no attempt is in flight) ----
    if not fo and all(pc in ("idle", "done", "dead") for u in users for pc in u[7]):
        us = list(users)
        cc = c
        if "recon_first" in FLAGS:
            for i, u in enumerate(us):
                if u[0] == P:
                    if u[4] == "Ch":
                        us[i] = with_(u, hold=C)
                    else:
                        us[i] = with_(u, hold=N); cc += 1
            for i, u in enumerate(us):
                if u[4] == "Ch" and u[0] == N:
                    us[i] = with_(us[i], psp="V")
        charged = sum(1 for u in us if u[4] == "Ch")
        newc = N_UNITS - charged
        new_users = []
        for u in us:
            hold = C if (u[4] == "Ch" and "markers" in FLAGS) else N
            nu = with_(u, hold=hold, idx=0, expired=0, key=None, vm=("keeptomb" in FLAGS and u[4] == "V"))
            # adversarial environment: replication is asynchronous, so the promoted replica still has the
            # unpaid holds and index entries; unless the re-seed moves to a new key epoch they stay reachable
            if "replica_keeps" in FLAGS and "epoch" not in FLAGS and u[0] in (H, G) and u[4] != "Ch":
                nu = with_(nu, hold=u[0], idx=u[1], expired=u[2])
            new_users.append(nu)
        out.append(("FAILOVER+RESEED", (newc, tuple(new_users), True)))
    return out

def violations(state):
    c, users, fo = state
    v = []
    live = sum(1 for u in users if u[0] != N)
    if c < 0:
        v.append(f"negative counter c={c}")
    if c + live != N_UNITS:
        v.append(f"conservation broken: counter {c} + held units {live} != {N_UNITS}")
    if sum(1 for u in users if u[0] == C) > N_UNITS:
        v.append("OVERSELL: more confirmed holds than units")
    for i, u in enumerate(users):
        if u[1] == 1 and u[0] not in (H, G):
            v.append(f"user{i}: in expiry index but hold={u[0]}")
        if u[0] == C and u[4] != "Ch":
            v.append(f"user{i}: confirmed unit without a payment")
    return v

def terminal_violations(state):
    c, users, fo = state
    v = []
    for i, u in enumerate(users):
        paid = u[4] == "Ch"
        if paid and u[0] != C:
            v.append(f"user{i}: charged but has no confirmed unit (hold={u[0]})")
        if u[0] in (H, P, G):
            v.append(f"user{i}: hold stuck in {u[0]}")
        if u[4] == "V" and u[9]:
            v.append(f"user{i}: was told payment succeeded but ended refunded with no unit")
    return v

def main():
    start = (N_UNITS, tuple(U0(i) for i in range(N_USERS)), False)
    parent = {start: None}
    q = deque([start])
    found = {}
    n_terminal = 0
    while q:
        s = q.popleft()
        for msg in violations(s):
            if msg.split(":")[0] not in found:
                found[msg.split(":")[0]] = (msg, s)
        succ = successors(s)
        if not succ:
            n_terminal += 1
            for msg in terminal_violations(s):
                key = "END " + msg.split(":")[1].strip().split(" (")[0] if ":" in msg else msg
                if key not in found:
                    found[key] = (msg, s)
        for act, ns in succ:
            if ns not in parent:
                parent[ns] = (s, act)
                q.append(ns)
    print(f"variant={VARIANT} units={N_UNITS} users={N_USERS} attempts={N_ATT}: "
          f"{len(parent)} states, {n_terminal} terminal states")
    if not found:
        print("  NO VIOLATIONS: all invariants hold in every reachable state and every terminal state")
        return 0
    for k, (msg, s) in found.items():
        trace = []
        cur = s
        while parent[cur] is not None:
            cur, act = parent[cur][0], parent[cur][1]
            trace.append(act)
        trace.reverse()
        print(f"  VIOLATION: {msg}")
        print("    shortest trace: " + " -> ".join(trace))
    return 1

if __name__ == "__main__":
    sys.exit(main())
