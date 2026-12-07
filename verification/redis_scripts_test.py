"""
Runs the real Lua scripts in scripts/redis/ against throwaway Redis servers started on private ports
(a standalone server and a single-node cluster-mode server), so nothing touches any other Redis.

    python3 verification/redis_scripts_test.py

Needs `redis-server` on the PATH. Standard library only.
"""
import os, random, shutil, socket, subprocess, sys, tempfile, time

HERE = os.path.dirname(os.path.abspath(__file__))
LUA = os.environ.get("LUA_DIR") or os.path.join(HERE, "..", "scripts", "redis")
DROP, ITEM = "d1", "i1"
PORT_STANDALONE, PORT_CLUSTER = 6490, 6491


def load(name):
    with open(os.path.join(LUA, name)) as f:
        return f.read()


SCRIPTS = {n: load(n + ".lua") for n in ("reserve", "pin", "confirm", "release", "set_psp_id", "void")}


class Redis:
    def __init__(self, port):
        self.s = socket.create_connection(("127.0.0.1", port), timeout=5)
        self.f = self.s.makefile("rb")

    def cmd(self, *args):
        out = b"*%d\r\n" % len(args)
        for a in args:
            a = a if isinstance(a, bytes) else str(a).encode()
            out += b"$%d\r\n%s\r\n" % (len(a), a)
        self.s.sendall(out)
        return self._read()

    def _read(self):
        line = self.f.readline().rstrip(b"\r\n")
        t, rest = line[:1], line[1:]
        if t == b"+":
            return rest.decode()
        if t == b"-":
            raise RuntimeError(rest.decode())
        if t == b":":
            return int(rest)
        if t == b"$":
            n = int(rest)
            if n < 0:
                return None
            data = self.f.read(n + 2)[:-2]
            return data.decode()
        if t == b"*":
            n = int(rest)
            return None if n < 0 else [self._read() for _ in range(n)]
        raise RuntimeError("bad reply %r" % line)

    def eval(self, name, keys, args):
        return self.cmd("EVAL", SCRIPTS[name], len(keys), *keys, *args)


def k(kind, ident=None, tag=DROP):
    base = {"counter": f"inventory:{{{tag}}}:{ITEM}", "idx": f"holds:{{{tag}}}:{ITEM}", "pinned": f"pinned:{{{tag}}}:{ITEM}",
            "floor": f"drop:{{{tag}}}:floor", "status": f"drop:{{{tag}}}:status"}
    if kind in base:
        return base[kind]
    return {"hold": f"hold:{{{tag}}}:{ident}", "void": f"void:{{{tag}}}:{ident}", "active": f"active:{{{tag}}}:{ident}"}[kind]


class Svc:
    """Thin wrapper: one method per script, with the exact KEYS/ARGV documented in the Lua headers."""

    def __init__(self, r):
        self.r = r

    def reserve(self, rid, user, hold=600):
        return self.r.eval("reserve", [k("counter"), k("hold", rid), k("idx"), k("floor"), k("void", rid), k("active", user), k("status")], [hold, user, rid])

    def pin(self, rid, user):
        return self.r.eval("pin", [k("hold", rid), k("idx"), k("pinned"), k("void", rid)], [rid, user, 86400])

    def confirm(self, rid, user):
        return self.r.eval("confirm", [k("hold", rid), k("pinned"), k("void", rid)], [rid, user, 86400])

    def void(self, rid, user):
        return self.r.eval("void", [k("void", rid), k("active", user), k("hold", rid)], [rid, 86400])

    def release(self, rid, user):
        return self.r.eval("release", [k("hold", rid), k("counter"), k("idx"), k("pinned"), k("active", user)], [rid, user])

    def reap(self, limit=2000):
        now = int(self.r.cmd("TIME")[0])
        out = 0
        for member in self.r.cmd("ZRANGEBYSCORE", k("idx"), "-inf", now, "LIMIT", 0, limit) or []:
            rid, user = member.split("|", 1)
            if self.release(rid, user)[0] == 1:
                out += 1
        return out

    def counter(self):
        v = self.r.cmd("GET", k("counter"))
        return int(v) if v is not None else None


results = []


def check(name, cond, detail=""):
    results.append((name, bool(cond)))
    print(("PASS " if cond else "FAIL ") + name + ((" :: " + str(detail)) if not cond and detail else ""))


def run_suite(label, port):
    r = Redis(port)
    svc = Svc(r)
    r.cmd("FLUSHALL")
    r.cmd("SET", k("counter"), 3)
    p = lambda s: f"[{label}] {s}"

    a = svc.reserve("r1", "u1")
    check(p("reserve ok"), a == [1, "OK"], a)
    check(p("reserve decrements counter"), svc.counter() == 2)
    check(p("hold is a hash with user and state"), r.cmd("HGET", k("hold", "r1"), "user") == "u1" and r.cmd("HGET", k("hold", "r1"), "state") == "held")
    ttl = r.cmd("TTL", k("hold", "r1"))
    check(p("hold key lives 120 s past the nominal hold"), 700 <= ttl <= 720, ttl)
    score = float(r.cmd("ZSCORE", k("idx"), "r1|u1"))
    check(p("index score derived from Redis TIME (~now+600)"), abs(score - (int(r.cmd("TIME")[0]) + 600)) <= 2, score)
    check(p("active marker set"), r.cmd("GET", k("active", "u1")) == "r1")

    b = svc.reserve("r1", "u1")
    check(p("retry is ALREADY_HELD and does not decrement"), b == [1, "ALREADY_HELD"] and svc.counter() == 2, b)
    c = svc.reserve("r2", "u1")
    check(p("second key for the same user is LIMIT and returns the existing reservation"), c == [0, "LIMIT", "r1"], c)
    check(p("LIMIT does not decrement"), svc.counter() == 2)

    check(p("pin ok"), svc.pin("r1", "u1") == [1, "PINNED"])
    check(p("pin moves index entry to pinned index"), r.cmd("ZSCORE", k("idx"), "r1|u1") is None and r.cmd("ZSCORE", k("pinned"), "r1|u1") is not None)
    check(p("pin sets state and extends life to 24 h"), r.cmd("HGET", k("hold", "r1"), "state") == "pending_psp" and r.cmd("TTL", k("hold", "r1")) > 80000)
    check(p("pin is idempotent"), svc.pin("r1", "u1") == [1, "ALREADY_PINNED"])
    check(p("retry while pinned is ALREADY_HELD"), svc.reserve("r1", "u1") == [1, "ALREADY_HELD"] and svc.counter() == 2)
    check(p("reaper cannot return a pinned unit"), svc.reap() == 0 and svc.counter() == 2)
    check(p("set_psp_id stores on an existing hold"), r.eval("set_psp_id", [k("hold", "r1")], ["pi_123"]) == 1 and r.cmd("HGET", k("hold", "r1"), "psp_id") == "pi_123")
    check(p("set_psp_id refuses a missing hold"), r.eval("set_psp_id", [k("hold", "nope")], ["x"]) == 0 and r.cmd("EXISTS", k("hold", "nope")) == 0)

    check(p("confirm ok"), svc.confirm("r1", "u1") == [1, "CONFIRMED"])
    check(p("confirm is idempotent"), svc.confirm("r1", "u1") == [1, "ALREADY_CONFIRMED"])
    check(p("release never returns a confirmed unit"), svc.release("r1", "u1") == [0, "ALREADY_SETTLED"] and svc.counter() == 2)
    check(p("confirmed user keeps the active marker"), r.cmd("GET", k("active", "u1")) == "r1")
    check(p("pin after confirm is a no-op"), svc.pin("r1", "u1") == [1, "ALREADY_CONFIRMED"])

    # release path
    svc.reserve("r3", "u2")
    check(p("release returns the unit once"), svc.release("r3", "u2") == [1, "RELEASED"] and svc.counter() == 2)
    check(p("release clears the active marker"), r.cmd("GET", k("active", "u2")) is None)
    check(p("release is idempotent"), svc.release("r3", "u2") == [0, "ALREADY_SETTLED"] and svc.counter() == 2)
    check(p("user can reserve again after release"), svc.reserve("r4", "u2") == [1, "OK"])

    # reaper with the hold key already gone (reaper was down past the key TTL): user comes from the member
    r.cmd("DEL", k("hold", "r4"))
    r.cmd("ZADD", k("idx"), 1, "r4|u2")  # expired long ago
    check(p("reaper returns the unit even though the hold key expired"), svc.reap() == 1 and svc.counter() == 2)
    check(p("reaper clears the active marker using the user from the member"), r.cmd("GET", k("active", "u2")) is None)
    check(p("index entry is gone after the reap"), r.cmd("ZSCORE", k("idx"), "r4|u2") is None)
    check(p("a retry of a reservation whose key expired but whose entry remains is ALREADY_HELD, not a second decrement"),
          (svc.reserve("r5", "u3"), r.cmd("DEL", k("hold", "r5")), svc.reserve("r5", "u3"))[2] == [1, "ALREADY_HELD"] and svc.counter() == 1)
    svc.release("r5", "u3")

    # void tombstone
    r.cmd("SET", k("void", "r9"), 1)
    check(p("tombstone blocks reserve"), svc.reserve("r9", "u4") == [0, "VOIDED"] and svc.counter() == 2)
    svc.reserve("r10", "u4")
    svc.pin("r10", "u4")
    r.cmd("SET", k("void", "r10"), 1)
    check(p("tombstone blocks confirm"), svc.confirm("r10", "u4") == [0, "VOIDED"])
    check(p("tombstone blocks pin"), svc.pin("r10", "u4") == [0, "VOIDED"])
    svc.release("r10", "u4")

    # pause is enforced by the reserve script itself
    r.cmd("FLUSHALL"); r.cmd("SET", k("counter"), 3)
    svc.reserve("p1", "pu1")
    r.cmd("SET", k("status"), "paused")
    check(p("paused blocks a new hold"), svc.reserve("p2", "pu2") == [0, "PAUSED"] and svc.counter() == 2)
    check(p("paused still lets an existing reservation retry"), svc.reserve("p1", "pu1") == [1, "ALREADY_HELD"])
    check(p("paused does not block pin and confirm for in-flight payments"), svc.pin("p1", "pu1") == [1, "PINNED"] and svc.confirm("p1", "pu1") == [1, "CONFIRMED"])
    r.cmd("DEL", k("status"))
    check(p("resuming allows new holds"), svc.reserve("p2", "pu2") == [1, "OK"])

    # void.lua: tombstone + active marker + hold state in one step
    check(p("void returns 1"), svc.void("p1", "pu1") == 1)
    check(p("void writes the tombstone"), r.cmd("EXISTS", k("void", "p1")) == 1)
    check(p("void clears the user's active marker"), r.cmd("GET", k("active", "pu1")) is None)
    check(p("void marks the hold voided"), r.cmd("HGET", k("hold", "p1"), "state") == "voided")
    check(p("after a void the same reservation is refused (VOIDED)"), svc.reserve("p1", "pu1") == [0, "VOIDED"])
    check(p("after a void the user can reserve under a new key"), svc.reserve("p7", "pu1") == [1, "OK"])
    check(p("void does not clear a marker that points at a different reservation"), (svc.void("p1", "pu1"), r.cmd("GET", k("active", "pu1")))[1] == "p7")

    # floor and sold out
    r.cmd("FLUSHALL"); r.cmd("SET", k("counter"), 2); r.cmd("SET", k("floor"), 1)
    check(p("floor holds back safety stock"), svc.reserve("f1", "x1") == [1, "OK"] and svc.reserve("f2", "x2") == [0, "SOLD_OUT"] and svc.counter() == 1)
    r.cmd("FLUSHALL"); r.cmd("SET", k("counter"), 1)
    svc.reserve("s1", "y1")
    check(p("sold out at zero"), svc.reserve("s2", "y2") == [0, "SOLD_OUT"] and svc.counter() == 0)

    # randomized conservation check across all scripts
    rng = random.Random(7)
    N_UNITS, USERS = 5, 6
    r.cmd("FLUSHALL"); r.cmd("SET", k("counter"), N_UNITS)
    state = {}  # rid -> user
    ok = True
    for step in range(3000):
        user = f"u{rng.randrange(USERS)}"
        rid = f"{user}-k{rng.randrange(3)}"
        op = rng.choice(["reserve", "reserve", "pin", "confirm", "release", "reap", "expire", "dropkey"])
        if op == "reserve": svc.reserve(rid, user)
        elif op == "pin": svc.pin(rid, user)
        elif op == "confirm": svc.confirm(rid, user)
        elif op == "release": svc.release(rid, user)
        elif op == "reap":
            for m in (r.cmd("ZRANGEBYSCORE", k("idx"), "-inf", "+inf") or [])[:3]:
                r.cmd("ZADD", k("idx"), 1, m)
            svc.reap()
        elif op == "expire":
            m = f"{rid}|{user}"
            if r.cmd("ZSCORE", k("idx"), m) is not None: r.cmd("ZADD", k("idx"), 1, m)
        elif op == "dropkey":
            if r.cmd("ZSCORE", k("idx"), f"{rid}|{user}") is not None: r.cmd("DEL", k("hold", rid))
        live = (r.cmd("ZCARD", k("idx")) or 0) + (r.cmd("ZCARD", k("pinned")) or 0)
        confirmed = sum(1 for key in [f"hold:{{{DROP}}}:u{u}-k{x}" for u in range(USERS) for x in range(3)] if r.cmd("HGET", key, "state") == "confirmed")
        if svc.counter() + live + confirmed != N_UNITS:
            ok = False
            check(p(f"randomized conservation holds (broke at step {step} after {op})"), False, f"counter={svc.counter()} idx+pinned={live} confirmed={confirmed}")
            break
        per_user_live = {}
        for u in range(USERS):
            n = 0
            for x in range(3):
                m = f"u{u}-k{x}|u{u}"
                if r.cmd("ZSCORE", k("idx"), m) is not None or r.cmd("ZSCORE", k("pinned"), m) is not None or r.cmd("HGET", k("hold", f"u{u}-k{x}"), "state") == "confirmed":
                    n += 1
            if n > 1:
                ok = False
                check(p(f"randomized one-unit-per-user holds (broke at step {step} after {op}, user u{u} has {n})"), False)
                break
        if not ok: break
    if ok:
        check(p("randomized conservation and one-unit-per-user hold over 3000 random operations"), True)


def run_cluster_checks(port):
    r = Redis(port)
    r.cmd("FLUSHALL")
    r.cmd("SET", k("counter"), 3)
    svc = Svc(r)
    check("[cluster] all six reserve keys share a slot (no CROSSSLOT)", svc.reserve("c1", "cu1") == [1, "OK"])
    check("[cluster] pin / confirm / release declared keys share a slot", svc.pin("c1", "cu1") == [1, "PINNED"] and svc.confirm("c1", "cu1") == [1, "CONFIRMED"])
    try:
        r.eval("reserve", [k("counter"), k("hold", "z1", tag="other"), k("idx"), k("floor"), k("void", "z1"), k("active", "zu"), k("status")], [600, "zu", "z1"])
        check("[cluster] keys with different hash tags are rejected (the tag is required)", False, "no error raised")
    except RuntimeError as e:
        check("[cluster] keys with different hash tags are rejected (the tag is required)", "CROSSSLOT" in str(e) or "same slot" in str(e).lower(), str(e)[:80])


def main():
    if not shutil.which("redis-server"):
        print("redis-server not found on PATH"); return 2
    tmp = tempfile.mkdtemp(prefix="redis-scripts-test-")
    procs = []
    try:
        common = ["--bind", "127.0.0.1", "--save", "", "--appendonly", "no", "--dir", tmp]
        procs.append(subprocess.Popen(["redis-server", "--port", str(PORT_STANDALONE), *common], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
        procs.append(subprocess.Popen(["redis-server", "--port", str(PORT_CLUSTER), "--cluster-enabled", "yes",
                                       "--cluster-config-file", os.path.join(tmp, "nodes.conf"), *common],
                                      stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
        for port in (PORT_STANDALONE, PORT_CLUSTER):
            for _ in range(50):
                try:
                    Redis(port).cmd("PING"); break
                except OSError:
                    time.sleep(0.1)
        Redis(PORT_CLUSTER).cmd("CLUSTER", "ADDSLOTSRANGE", 0, 16383)
        for _ in range(50):
            if "cluster_state:ok" in Redis(PORT_CLUSTER).cmd("CLUSTER", "INFO"):
                break
            time.sleep(0.1)
        run_suite("standalone", PORT_STANDALONE)
        run_suite("cluster", PORT_CLUSTER)
        run_cluster_checks(PORT_CLUSTER)
    finally:
        for pr in procs:
            pr.terminate()
        for pr in procs:
            try: pr.wait(timeout=5)
            except Exception: pr.kill()
        shutil.rmtree(tmp, ignore_errors=True)
    failed = [n for n, ok in results if not ok]
    print(f"\n{len(results) - len(failed)}/{len(results)} checks passed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
