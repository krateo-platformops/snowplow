"""#1781: the portal's live-refetch window (5000 ms vs 1000 ms), priced.

What is pinned here, in plain terms:
  1. The tab MODEL (ViewerHub), against the portal's rules as the frontend owner gave them (1.8.189, relayed):
     one GET per window per widget on a continuously-changing key, a trailing GET that opens a new window,
     6 in flight per tab, a FIFO queue that dedups and never skips, the window timer starting at enqueue.
     `model_violations` states each rule as a check; every MUTANT (a hub that breaks one rule) must be caught.
  2. The JUDGE (bench/refetchwindow.py): a B arm equal to A is FREE (the false-FAIL control); a B arm with
     extra latency DEPARTS; a cap-saturated B arm (a slow server) is VALID with its shortfall reported and
     DEPARTS, never INVALID; an arm whose load was not applied is INVALID.
  3. The whole driver against a fake snowplow (real HTTP, real /refreshes stream, real object writes to a fake
     Kubernetes API): the pipeline end to end, offline.
  4. The fixtures: seeded only by this step, in namespaces of their own; the other steps' seeding is unchanged.
"""

from __future__ import annotations

import http.server
import json
import math
import random
import re
import threading
import time
import urllib.parse

import pytest

from bench import custlat, data606, load606, refetchwindow as rw

# ─── 1. the tab model ───────────────────────────────────────────────────────────────────────────────────────


class _Pool:
    """A pool whose tasks run only when the test lets them: a GET stays 'in flight' until completed."""

    def __init__(self):
        self.pending = []

    def submit(self, fn, *a, **k):
        self.pending.append((fn, a, k))

    def run_one(self):
        fn, a, k = self.pending.pop(0)
        fn(*a, **k)


class _Client:
    base = "http://fake"

    def __init__(self, clock):
        self.clock, self.gets = clock, []

    def get(self, path, token):
        self.gets.append((self.clock(), path))
        return load606.Response(200, b"{}", 1.0, refresh=(self.keyof(path), "restactions"))

    @staticmethod
    def keyof(path):
        return "K-" + path


class _NoStream:
    def __init__(self, *a, **k):
        pass

    def start(self):
        return self

    def close(self):
        pass


def _hub(clock, pool, sink, *, window_s, cap, cls=load606.ViewerHub):
    c = _Client(clock)
    h = cls(c, pool, sink, stream_factory=_NoStream, throttle_s=window_s, max_inflight=cap, clock=clock)
    return h, c


def _arm(h, widgets, user="u"):
    entries = [{"path": w, "key": "K-" + w, "coords": {"class": "restactions", "name": w}} for w in widgets]
    h.view(user, "tok", entries)


def model_violations(hub_cls) -> list[str]:
    """Each rule of the portal's refetch model, run against `hub_cls`. [] = the hub follows the rules."""
    bad = []

    # a) one GET per window per widget on a continuously-changing key
    for window_s, lo, hi in ((1.0, 9, 11), (5.0, 2, 3)):
        t = [0.0]
        pool = _Pool()
        h, c = _hub(lambda: t[0], pool, lambda r: None, window_s=window_s, cap=6, cls=hub_cls)
        _arm(h, ["w1"])
        while t[0] < 10.0:
            h.on_refresh("u", "K-w1", t[0])                    # a frame every 100 ms: the key never rests
            h.flush_trailing()
            while pool.pending:
                pool.run_one()
            t[0] = round(t[0] + 0.1, 3)
        n = len(c.gets)
        if not lo <= n <= hi:
            bad.append(f"window {window_s}s: {n} GETs in 10 s of continuous frames, want {lo}..{hi}")

    # a2) frames inside one window collapse to ONE trailing GET at the window's end (a burst, then quiet)
    t = [0.0]
    pool = _Pool()
    h, c = _hub(lambda: t[0], pool, lambda r: None, window_s=1.0, cap=6, cls=hub_cls)
    _arm(h, ["w1"])
    while t[0] < 3.0:
        if t[0] < 0.5:
            h.on_refresh("u", "K-w1", t[0])
        h.flush_trailing()
        while pool.pending:
            pool.run_one()
        t[0] = round(t[0] + 0.05, 3)
    n = [round(x[0], 2) for x in c.gets]
    if len(n) != 2 or not 1.0 <= n[1] <= 1.1:
        bad.append(f"trailing: GETs at {n} for a burst of frames, want the leading edge and ONE trailing GET at ~1.0 s")

    # b) 6 in flight per tab across widgets; the rest queue FIFO (never skipped)
    t = [0.0]
    pool = _Pool()
    h, c = _hub(lambda: t[0], pool, lambda r: None, window_s=1.0, cap=6, cls=hub_cls)
    ws = [f"w{i}" for i in range(10)]
    _arm(h, ws)
    for w in ws:
        h.on_refresh("u", "K-" + w, t[0])
    if len(pool.pending) != 6:
        bad.append(f"cap: {len(pool.pending)} GETs in flight at once, want 6")
    order = []
    while pool.pending:
        pool.run_one()
    order = [p for _, p in c.gets]
    if order != ws:
        bad.append(f"queue: GETs ran in order {order}, want FIFO {ws}")

    # c) the queue dedups and never skips; the window timer starts at ENQUEUE (a window can end while queued)
    t = [0.0]
    pool = _Pool()
    h, c = _hub(lambda: t[0], pool, lambda r: None, window_s=1.0, cap=6, cls=hub_cls)
    _arm(h, ws)
    for w in ws:
        h.on_refresh("u", "K-" + w, t[0])               # w6..w9 queued; their windows started now
    t[0] = 1.5                                          # their windows ended while they still wait
    for w in ws[6:]:
        h.on_refresh("u", "K-" + w, t[0])               # a new frame for a widget already queued: pending
    h.flush_trailing()                                  # the window ended: the trailing GET would enqueue it again
    queued = [e[1] for e in h.queue.get("u", [])]
    if len(queued) != len(set(queued)):
        bad.append(f"dedup: a widget is in the queue twice: {queued}")
    if set(queued) != set(ws[6:]):
        bad.append(f"never skips: queued {queued}, want every waiting widget {ws[6:]}")
    return bad


class _NoWindow(load606.ViewerHub):
    """MUTANT: the window is always 5 s whatever the arm says."""

    def __init__(self, *a, **k):
        k["throttle_s"] = 5.0
        super().__init__(*a, **k)


class _NoTrailing(load606.ViewerHub):
    """MUTANT: a window that ends with a pending frame drops it (no trailing GET)."""

    def flush_trailing(self):
        with self.lock:
            for w in self.window.values():
                w["pending"] = None
        super().flush_trailing()


class _NoDedup(load606.ViewerHub):
    """MUTANT: the queue adds a widget again when it is already queued."""

    def _schedule(self, user, key, path, t_event):
        now = self.clock()
        with self.lock:
            w = self.window.get((user, path))
            if w and now < w["until"]:
                w["pending"] = (key, t_event)
                return
            self.window[(user, path)] = {"until": now + self.throttle_s, "pending": None}
            if self.inflight.get(user, 0) >= self.max_inflight:
                q = self.queue.setdefault(user, [])
                q.append((key, path, t_event, len(q) + 1))
                return
            self.inflight[user] = self.inflight.get(user, 0) + 1
        self.pool.submit(self._refetch, user, key, path, t_event)


class _NoCap(load606.ViewerHub):
    """MUTANT: the per-tab cap is ignored."""

    def __init__(self, *a, **k):
        k["max_inflight"] = 10 ** 6
        super().__init__(*a, **k)


class _SkipsWhenFull(load606.ViewerHub):
    """MUTANT: a full tab skips the widget instead of queueing it."""

    def _schedule(self, user, key, path, t_event):
        with self.lock:
            if self.inflight.get(user, 0) >= self.max_inflight:
                return
        super()._schedule(user, key, path, t_event)


def test_the_real_hub_follows_the_portal_rules():
    assert model_violations(load606.ViewerHub) == []


@pytest.mark.parametrize("mutant", [_NoWindow, _NoTrailing, _NoDedup, _NoCap, _SkipsWhenFull])
def test_a_hub_that_breaks_a_rule_is_caught(mutant):
    assert model_violations(mutant), f"{mutant.__name__} passed the model checks"


def test_a_push_refetch_says_what_the_visitor_waited():
    t = [10.0]
    pool = _Pool()
    out = []
    h, c = _hub(lambda: t[0], pool, out.append, window_s=1.0, cap=1)
    _arm(h, ["a", "b"])
    h.on_refresh("u", "K-a", 9.0)          # the frame arrived at 9.0
    h.on_refresh("u", "K-b", 9.5)          # b waits behind a (cap 1)
    t[0] = 10.2
    pool.run_one()
    t[0] = 10.4
    pool.run_one()
    r = [x for x in out if x["kind"] == "push_refetch"]
    assert [x["path"] for x in r] == ["a", "b"]
    assert r[1]["done_ms"] == pytest.approx((10.4 - 9.5) * 1000, abs=1) and r[1]["queue_depth"] == 1
    assert h.stats["queue_max_depth"] == 1 and h.config() == {"window_ms": 1000, "max_inflight_per_tab": 1}
    assert h.frames_by_path == {"a": 1, "b": 1}


# ─── 2. the judge ───────────────────────────────────────────────────────────────────────────────────────────


@pytest.fixture
def small_blocks(monkeypatch):
    """The judge's block length is a module constant sized for 300 s spans; the synthetic arms are 40 s."""
    monkeypatch.setattr(custlat, "BLOCK_S", 2.0)
    monkeypatch.setattr(rw, "MIN_REFETCH_SAMPLES", 100)
    monkeypatch.setattr(rw, "BLOCK_S_BY_SERIES", {"get_ms": None, "done_ms": None, "cpu_m": 8.0, "heap_mb": None})


def synth(cell="list1000@0.4", *, b_extra_ms=0.0, b_queue_ms=0.0, b_rate=1.0, span=40.0, seed=7, writes_ok=True,
          frames_ok=True, drops=0, body_ok=True, hub_window=None, cpu_b=1.0, tabs=50, changing=4, keys=None):
    """The records of one cell's four arms (A B B A): latency noise lognormal around 20 ms; B differs by the
    knobs. `b_rate` < 1 is a refetch-rate shortfall (a saturated cap)."""
    rnd = random.Random(seed)
    recs, tops = [{"kind": "rf_plan", "plan": {"shares": [0.4], "kinds": ["list1000"], "widgets_per_tab": 10,
                                            "windows_ms": [5000, 1000], "users": tabs}}], []
    t = 1000.0
    for pos, w in enumerate(rw.ARM_ORDER):
        win = rw.WINDOWS_MS[w]
        isb = win == rw.WINDOWS_MS[1]
        arm = f"{cell}/{pos}/w{win}"
        t0, t1 = t + 30.0, t + 30.0 + span
        rate = (1000.0 / win) * (b_rate if isb else 1.0)          # refetches per changing widget per second
        n = int(rate * tabs * changing * span / 4)                 # sampled 1 in 4: enough points for a p99, small test
        for i in range(n):
            ts = t0 + span * (i + 0.5) / n
            lat = rnd.lognormvariate(math.log(20.0), 0.25) + (b_extra_ms if isb else 0.0)
            q = (b_queue_ms if isb else 0.0) * rnd.random()
            recs.append({"kind": "push_refetch", "arm": arm, "t_done": ts, "status": 200, "wall_ms": lat,
                         "start_lag_ms": q, "done_ms": lat + q + 5.0})
        for k in range(int(span / 2)):
            recs.append({"kind": "mem", "arm": arm, "span": True, "t": t0 + 2 * k + 1,
                         "heap_inuse_mb": 400.0 + rnd.random()})
            tops.append({"kind": "top", "t": t0 + 2 * k + 1, "raw": f"snowplow-x {int(300 * (cpu_b if isb else 1.0) + rnd.randint(0, 5))}m 900Mi"})
        target = 8.0
        recs.append({"kind": "rf_load", "arm": arm, "errors": 0, "no_key": 0, "body_mismatch": 0 if body_ok else 3,
                     "body_checked": 40, "distinct_keys_changing": {"rf-list1000-1": keys or list("abcde")}})
        recs.append({
            "kind": "rf_arm_end", "arm": arm, "cell": cell, "pos": pos, "window_ms": win, "cap": 6, "t0": t0, "t1": t1,
            "span_s_measured": span, "tabs": tabs, "changing_per_tab": changing,
            "frames_per_changing_widget_s": (1.0 / (win / 1000.0)) * (1.0 if frames_ok else 0.2),
            "changing_frames": int((1.0 / (win / 1000.0)) * (1.0 if frames_ok else 0.2) * tabs * changing * span),
            "churn": {"target_rate": target, "achieved_rate": target if writes_ok else 0.0, "failed": 0, "issued": 100},
            "load": {"errors": 0, "no_key": 0, "body_mismatch": 0 if body_ok else 3, "body_checked": 40},
            "stream_drops_in_span": drops if isb else 0,
            "hub": {"refetches": int(rate * tabs * changing * span), "queue_deduped": 0},
            "hub_config": {"window_ms": hub_window or win, "max_inflight_per_tab": 6},
            "queue_max_depth": 3, "queued_max_sampled": 2, "tick_lag_p95_ms": 4.0, "driver_cpu_cores": 0.5,
            "sys_mb_end": 1000.0})
        t = t1 + 5
    return recs, tops


def judge(recs, tops):
    return rw.evaluate(recs, tops, restarts_before=0, restarts_after=0)["cells"][0]


def test_b_equal_to_a_is_free(small_blocks):
    cell = judge(*synth())
    assert cell["status"] == "FREE", cell.get("departed") or cell["invalid_reasons"]


def test_b_with_extra_latency_departs(small_blocks):
    cell = judge(*synth(b_extra_ms=40.0))
    assert cell["status"] == "DEPARTS"
    assert any(x.startswith("get_ms") for x in cell["departed"])


def test_b_with_more_cpu_departs(small_blocks):
    cell = judge(*synth(cpu_b=1.5))
    assert cell["status"] == "DEPARTS" and any(x.startswith("cpu_m") for x in cell["departed"])


def test_a_saturated_cap_is_a_finding_not_an_invalid_run(small_blocks):
    """A slow server queues B's refetches: the rate falls short of 1/window and the visitor waits. The load WAS
    offered (frames arrived), so the cell is valid, the shortfall is reported, and it departs."""
    v = rw.evaluate(*synth(b_rate=0.4, b_queue_ms=900.0, b_extra_ms=15.0), restarts_before=0, restarts_after=0)
    cell = v["cells"][0]
    assert cell["status"] == "DEPARTS" and cell["valid"] and not cell["invalid_reasons"]
    b = [a for a in cell["arms"] if a["window_ms"] == 1000][0]["result"]
    assert b["refetch_per_changing_widget_s"] < 0.5 * b["refetch_target_per_widget_s"]
    assert b["queue_wait_ms"]["p99"] > 500 and v["first_departure"] == "list1000@0.4"


@pytest.mark.parametrize("knob,check", [
    ({"writes_ok": False}, "writes_at_target"),          # frames injected, not made by writes
    ({"frames_ok": False}, "frames_offered"),            # the stream did not deliver: load not applied
    ({"drops": 1}, "no_stream_drop"),
    ({"body_ok": False}, "right_body_class"),
    ({"hub_window": 5000}, "window_as_run"),             # an arm labelled 1000 that ran the 5000 hub
])
def test_an_arm_whose_load_was_not_applied_is_invalid(small_blocks, knob, check):
    cell = judge(*synth(**knob))
    assert cell["status"] == "INVALID" and any(check in r for r in cell["invalid_reasons"]), cell["invalid_reasons"]


def test_a_restart_or_an_unread_pod_state_is_invalid(small_blocks):
    recs, tops = synth()
    assert rw.evaluate(recs, tops, restarts_before=0, restarts_after=1)["cells"][0]["status"] == "INVALID"
    assert rw.evaluate(recs, tops, restarts_before=None, restarts_after=None)["cells"][0]["status"] == "INVALID"


def test_too_few_answers_for_a_p99_is_invalid_not_a_pass(small_blocks):
    cell = judge(*synth(tabs=3))
    assert cell["status"] == "INVALID" and any("measured_something" in r for r in cell["invalid_reasons"])


def test_no_cpu_samples_is_invalid_not_zero(small_blocks):
    recs, _ = synth()
    assert rw.evaluate(recs, [], restarts_before=0, restarts_after=0)["cells"][0]["status"] == "INVALID"


# ─── 3. the driver, end to end, against a fake snowplow ───────────────────────────────────────────────────────


class _Fake(http.server.ThreadingHTTPServer):
    daemon_threads = True


def _fake_snowplow(plan, patched):
    """/call (a RESTAction answer with its key and class), /refreshes (SSE), /debug/vars, /readyz and the Kubernetes
    PATCH of a ConfigMap. A PATCH publishes a frame on every subscribed key whose widget depends on that object."""
    subs, lock = [], threading.Lock()
    depends = {}
    for kind in plan["kinds"]:
        for ra, tgt in zip(plan["ras"][kind], plan["targets"][kind] * 4 if kind != "shared" else plan["targets"][kind]):
            depends[ra] = tuple(tgt)
    for q in plan["quiet"]:
        depends[q] = ("never", q)

    class H(http.server.BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *a):
            pass

        def _send(self, code, body, headers=None):
            raw = body if isinstance(body, bytes) else json.dumps(body).encode()
            self.send_response(code)
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Content-Type", "application/json")
            for k, v in (headers or {}).items():
                self.send_header(k, v)
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self):
            u = urllib.parse.urlsplit(self.path)
            q = urllib.parse.parse_qs(u.query)
            if u.path == "/readyz":
                return self._send(200, b"ok")
            if u.path == "/debug/vars":
                return self._send(200, {"memstats": {"HeapInuse": 400 << 20, "Sys": 900 << 20, "NumGC": 3}})
            if u.path == "/call":
                name = q["name"][0]
                kind = next((k for k in plan["kinds"] if name in plan["ras"][k]), None)
                n = plan["expected_items"].get(kind, 1) if kind else 1
                with lock:
                    count = patched.get(depends.get(name), 0)
                cls = "c" + str(hash(self.headers.get("Authorization", "")) % 2) if kind and kind != "shared" else ""
                key = f"K-{name}{cls}"
                return self._send(200, {"status": [{"name": f"i{i}", "v": str(count)} for i in range(n)]},
                                  {"X-Snowplow-Refresh-Key": key, "X-Snowplow-Refresh-Class": "restactions"})
            self._send(404, b"")

        def do_POST(self):
            n = int(self.headers.get("Content-Length") or 0)
            coords = json.loads(self.rfile.read(n) or b"[]")
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            cls = "c" + str(hash(self.headers.get("Authorization", "")) % 2)
            mine = {c["name"]: f"K-{c['name']}" + (cls if not c["name"].startswith("rf-shared") else "") for c in coords}
            ev = threading.Event()
            box = {"q": []}
            with lock:
                subs.append((mine, box, ev))
            try:
                while True:
                    ev.wait(0.2)
                    ev.clear()
                    with lock:
                        out, box["q"] = box["q"], []
                    for k in out:
                        data = f"event: refresh\ndata: {k}\n\n".encode()
                        self.wfile.write(b"%x\r\n%s\r\n" % (len(data), data))
                    if not out:
                        data = b": keepalive\n\n"
                        self.wfile.write(b"%x\r\n%s\r\n" % (len(data), data))
                    self.wfile.flush()
            except (OSError, ValueError):
                return

        def do_PATCH(self):
            n = int(self.headers.get("Content-Length") or 0)
            self.rfile.read(n)
            parts = self.path.split("/")
            tgt = (parts[4], parts[6])
            with lock:
                patched[tgt] = patched.get(tgt, 0) + 1
                for mine, box, ev in subs:
                    for ra, key in mine.items():
                        if depends.get(ra) == tgt:
                            box["q"].append(key)
                            ev.set()
            self._send(200, {})

    srv = _Fake(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv


def _run_driver(tmp_path, monkeypatch, shards, cells=("shared@0.2",)):
    """The driver against the fake snowplow: `shards` processes (threads here), each its own users, one absolute
    schedule. Returns (records, t_start, writes the fake API server counted, the plan)."""
    monkeypatch.setattr(load606, "RF_MEM_EVERY_S", 0.25)
    users = 4
    p = rw.plan_scaled(rw.plan(span_s=3.0, warm_s=0.6, cap=2, write_rate=6.0, windows_ms=(900, 300), users=users,
                               shards=shards), 0.01)
    p["shares"], p["kinds"] = [0.2], ["shared", "list100"]
    p.update(load_s=2.0, close_s=0.2, login_s=0.2)
    patched: dict = {}
    srv = _fake_snowplow(p, patched)
    port = srv.server_address[1]
    sa = tmp_path / "sa"
    sa.mkdir(exist_ok=True)
    (sa / "token").write_text("sa-token")
    recs, lock = [], threading.Lock()

    def sink(r):
        with lock:
            recs.append(r)
    t_start = time.time() + 1.0
    errs = []

    def shard_run(i):
        names = [u for u in range(users) if u % shards == i]
        tokens = {f"u{u}": f"tok-u{u}" for u in names}
        try:
            load606.run_refetch(
                p, client=load606.HttpClient(f"http://127.0.0.1:{port}"), login_all=lambda: tokens,
                debug_token="dbg", sink=sink, only=set(cells), t_start=t_start, shard=i, shards=shards,
                mutate=lambda ns, name, m: load606.incluster_annotate_configmap(
                    ns, name, m, sa_dir=str(sa), api=f"http://127.0.0.1:{port}"))
        except Exception as e:  # noqa: BLE001
            errs.append(repr(e))
    try:
        ts = [threading.Thread(target=shard_run, args=(i,)) for i in range(shards)]
        [t.start() for t in ts]
        [t.join() for t in ts]
    finally:
        srv.shutdown()
    assert not errs, errs
    return recs, t_start, patched, p


def _tops(t_start, kind="top"):
    return [{"kind": kind, "t": t_start + 0.25 * i, "raw": "snowplow-x 250m 900Mi"} for i in range(int(60 / 0.25))]


@pytest.mark.serial
@pytest.mark.parametrize("shards", [1, 2])
def test_the_whole_driver_against_a_fake_snowplow(tmp_path, monkeypatch, small_blocks, shards):
    monkeypatch.setattr(rw, "MIN_REFETCH_SAMPLES", 5)
    recs, t_start, patched, p = _run_driver(tmp_path, monkeypatch, shards)
    ends = [r for r in recs if r.get("kind") == "rf_arm_end"]
    assert sorted({e["window_ms"] for e in ends}) == [300, 900] and len(ends) == 4 * shards
    for e in ends:
        assert e["hub_config"] == {"window_ms": e["window_ms"], "max_inflight_per_tab": 2}
        assert e["stream_drops_in_span"] == 0 and e["late_s"] <= 0
        # only shard 0 writes: the write rate is the plan's whatever the shard count
        assert (e["churn"] is not None) == (e["shard"] == 0)
        if e["churn"]:
            assert e["churn"]["failed"] == 0 and e["churn"]["issued"] > 5
    # the arms are the same instants in every shard (one absolute schedule)
    for arm in {e["arm"] for e in ends}:
        t0s = [e["t0"] for e in ends if e["arm"] == arm]
        assert max(t0s) - min(t0s) < 0.5, (arm, t0s)
    writer_ends = [e for e in ends if e["shard"] == 0]
    assert sum(patched.values()) >= sum(e["churn"]["issued"] for e in writer_ends) - 4
    # a 300 ms window re-fetches more per widget than a 900 ms one (the model, end to end)
    merged, _ = rw.merge_shards(recs)
    rate = {w: [e["hub"]["refetches"] for e in merged if e["window_ms"] == w] for w in (900, 300)}
    assert min(rate[300]) > max(rate[900])
    assert all(e["tabs"] == 4 for e in merged)
    v = rw.evaluate(recs, _tops(t_start), restarts_before=0, restarts_after=0)
    cell = v["cells"][0]
    assert cell["cell"] == "shared@0.2" and cell["status"] != "INVALID", cell["invalid_reasons"]


@pytest.mark.serial
def test_a_shard_that_is_missing_or_late_makes_the_arm_invalid(tmp_path, monkeypatch, small_blocks):
    monkeypatch.setattr(rw, "MIN_REFETCH_SAMPLES", 5)
    recs, t_start, _, _ = _run_driver(tmp_path, monkeypatch, 2)
    tops = _tops(t_start)
    # MUTANT 1: shard 1's records are lost (its pod's stream was not copied)
    lost = [r for r in recs if r.get("shard") != 1 or r.get("kind") not in ("rf_arm_end",)]
    c = rw.evaluate(lost, tops, restarts_before=0, restarts_after=0)["cells"][0]
    assert c["status"] == "INVALID" and any("every_shard_present_and_on_time" in x for x in c["invalid_reasons"])
    # MUTANT 2: shard 1 armed its tabs after the writes began
    late = [dict(r, late_s=2.0) if r.get("kind") == "rf_arm_end" and r.get("shard") == 1 else r for r in recs]
    c = rw.evaluate(late, tops, restarts_before=0, restarts_after=0)["cells"][0]
    assert c["status"] == "INVALID" and any("every_shard_present_and_on_time" in x for x in c["invalid_reasons"])
    # MUTANT 3: a whole shard of tabs is absent from the arm (tabs != the plan's users)
    short = [dict(r, tabs=1) if r.get("kind") == "rf_arm_end" and r.get("shard") == 1 else r for r in recs]
    c = rw.evaluate(short, tops, restarts_before=0, restarts_after=0)["cells"][0]
    assert c["status"] == "INVALID" and any("every_tab_present" in x for x in c["invalid_reasons"])


# ─── 3b. CPU comes from the measure step's own in-cluster source ───────────────────────────────────────────────


def _stage_body():
    src = open(__file__.replace("tests/test_1781_refetch_window.py", "run606.sh")).read()
    return src[src.index("rf_observer_start() {"):src.index('log "run budget: ${budget_line}')] \
        if "rf_observer_start() {" in src else ""


def cpu_source_violations(stage: str) -> list[str]:
    """The stage's CPU must come from the observer Job (render-observe: bench.sampler runs `kubectl top` INSIDE the
    cluster, the source custlat.cpu_per_phase reads for the measure step), never from a kubectl on the operator
    machine."""
    bad = []
    if "render-observe" not in stage or "observer_signal top" not in stage:
        bad.append("the stage does not start the observer's top segment")
    if "rf_observer_collect" not in stage or "top.jsonl" not in stage:
        bad.append("the stage does not collect the observer's top.jsonl")
    for line in stage.splitlines():
        code = line.split("#", 1)[0]
        if re.search(r'"\$\{K\[@\]\}"[^|;]* top ', code) or "top-sample" in code or " top pod" in code and "--no-headers" in code \
                and "observer" not in code:
            bad.append(f"an operator-side kubectl top: {line.strip()[:80]}")
    return bad


def test_the_refetch_stages_cpu_comes_from_the_observer():
    body = _stage_body()
    assert body and cpu_source_violations(body) == []


def test_an_operator_side_kubectl_top_is_caught():
    body = _stage_body()
    mutant = body.replace("  rf_observer_start ||", '  python3 -m bench.refetchwindow top-sample --out x -- "${K[@]}" -n krateo-system top pod --no-headers &\n  true ||', 1)
    assert mutant != body and cpu_source_violations(mutant)
    mutant2 = body.replace("observer_signal top", "true", 1)
    assert cpu_source_violations(mutant2)


def test_only_the_observers_top_records_are_cpu_samples():
    """top_boot samples (the boot's, another segment) and failed samples are never an arm's CPU."""
    rows = [{"kind": "top", "t": 1.0, "raw": "snowplow-a 300m 1Gi"}, {"kind": "top_boot", "t": 2.0, "raw": "snowplow-a 9000m 1Gi"},
            {"kind": "top", "t": 3.0, "failed": True}, {"t": 4.0, "raw": "snowplow-a 8000m 1Gi"}]
    assert rw._top_series(rows) == [(1.0, 300.0)]


# ─── 3c. the load generator holds the worst cell ───────────────────────────────────────────────────────────────


def test_the_worst_cell_is_sized_and_sharded_from_the_plan():
    r = rw.load_requirements(1000)
    assert r["requests_per_s"] == 4000 and r["worst_cell"].startswith("list5000@0.4 at 1000 ms")
    assert r["bytes_per_s_decoded"] == 4000 * rw.LIST5000_BODY_BYTES
    assert r["shards"] == 12 and r["requests_per_s_per_shard"] <= rw.PROC_CORE_BUDGET * 1000 / rw.GET_CPU_MS + 1
    assert rw.plan()["shards"] == 12 and rw.plan(users=1000)["users"] == 1000
    # the same sizing at the rehearsal's scale
    assert rw.load_requirements(20)["shards"] == 1


def test_a_loadgen_node_that_cannot_hold_it_is_refused_before_anything_is_created(tmp_path):
    import os
    import subprocess
    from tests import test_1004_full_widen as t
    e = dict(os.environ, **t.fake_registry(tmp_path))
    e.update(HOME=str(tmp_path), OUT=str(tmp_path / "out"), RUN_NAME=t.RUN_NAME, INSTALLER_VERSION="0.3.422",
             SNOWPLOW_TAG="1.12.46", THINK_S="0", BENCH_606_DRY_RUN="1", EXPECTED_IMAGE_DIGEST=t.FAKE_DIGEST,
             PYTHONPATH=str(t.BENCH_DIR), BENCH_1781_GO="x", LOADGEN_MACHINE_TYPE="n2-standard-8")
    p = subprocess.run(["bash", str(t.BENCH_DIR / "run606.sh")], env=e, capture_output=True, text=True, timeout=300)
    assert p.returncode == 2 and "cannot carry the worst cell" in p.stderr, p.stderr[-800:]
    assert rw.machine_cpus("n2-standard-16") == 16 and rw.machine_cpus("n2-standard-8") == 8


def test_a_shard_count_that_cannot_carry_the_worst_cell_is_caught(monkeypatch):
    def carries(plan):
        r = rw.load_requirements(plan["users"])
        return plan["shards"] * rw.PROC_CORE_BUDGET * 1000 / rw.GET_CPU_MS >= r["requests_per_s"]
    assert carries(rw.plan())
    assert not carries(rw.plan(shards=1))                       # MUTANT: left unsharded
    monkeypatch.setattr(rw, "GET_CPU_MS", 0.1)                  # MUTANT: a per-GET cost 15x too small sizes 1 shard
    assert rw.load_requirements(1000)["shards"] == 1
    monkeypatch.undo()
    assert rw.load_requirements(1000)["shards"] == 12


# ─── 4. the fixtures ────────────────────────────────────────────────────────────────────────────────────────────


def test_the_fixtures_live_in_namespaces_of_their_own():
    nss = {rw.RA_NS, rw.SHARED_NS, *rw.LIST_NS.values()}
    assert all(n.startswith("bench-rf") for n in nss)
    assert not any(n.startswith("bench-ns-") for n in nss)
    docs = rw.namespaces_rbac_yaml() + rw.restactions_yaml() + rw.configmaps_yaml(rw.configmap_objects(0.01))
    assert "bench-ns-" not in docs and "scaleuser" not in docs
    assert len(rw.configmap_objects()) == 4 + 9 + 100 + 1000 + 5000


def test_the_other_steps_seeding_does_not_mention_the_refetch_fixtures():
    """run35e and the pair runs must stay byte-for-byte the same workload: the data step never seeds the
    refetch fixtures, and nothing in the common step list runs the refetch step unless its own go is given."""
    import inspect
    src = inspect.getsource(data606)
    assert "bench-rf" not in src and "refetchwindow" not in src
    sh = open(__file__.replace("tests/test_1781_refetch_window.py", "run606.sh")).read()
    assert "BENCH_1781_GO" in sh and 'if [[ -n "$REFETCH_GO" ]]; then step refetch s_refetch; fi' in sh


def test_the_plan_records_what_the_run_used():
    p = rw.plan()
    assert p["windows_ms"] == [5000, 1000] and p["arm_order"] == [0, 1, 1, 0] and p["cap"] == 6
    assert p["shares"] == [0.1, 0.4] and p["widgets_per_tab"] == 10
    cells = load606.refetch_cells(p)
    assert [c["changing"] for c in cells] == [1] * 4 + [4] * 4 and len(cells) == 8
    ch, quiet = load606.refetch_tab_paths(p, cells[-1])
    assert len(ch) == 4 and len(quiet) == 6
    assert rw.wall_time_s(p)["total_s"] == 8 * (120 + 4 * (90 + 90 + 300 + 30))


# ─── 5. run606.sh: the stage's place and its budget ──────────────────────────────────────────────────────────


def _dry(tmp_path, **env):
    """tests/test_1004_full_widen.py's dry pass, with a bound that survives a loaded host (a dry pass is ~1-5 min)."""
    import os
    import subprocess
    from tests import test_1004_full_widen as t
    tmp_path.mkdir(parents=True, exist_ok=True)
    e = dict(os.environ, **t.fake_registry(tmp_path))
    for k in ("BENCH_1004_GO", "BENCH_1781_GO"):
        e.pop(k, None)
    e.update(HOME=str(tmp_path), OUT=str(tmp_path / "out"), RUN_NAME=t.RUN_NAME, INSTALLER_VERSION="0.3.422",
             SNOWPLOW_TAG="1.12.46", THINK_S="0", BENCH_606_DRY_RUN="1", EXPECTED_IMAGE_DIGEST=t.FAKE_DIGEST,
             PYTHONPATH=str(t.BENCH_DIR), **env)
    return subprocess.run(["bash", str(t.BENCH_DIR / "run606.sh")], env=e, capture_output=True, text=True, timeout=1500)


def test_the_dry_pass_places_the_refetch_stage_after_run_complete_and_budgets_every_term(tmp_path):
    from tests.test_1004_full_widen import _budget
    off = _dry(tmp_path / "off")
    on = _dry(tmp_path / "on", BENCH_1781_GO="anything-in-a-dry-pass", LOADGEN_MACHINE_TYPE="n2-standard-16")
    assert off.returncode == 0 and on.returncode == 0, (off.stderr + on.stderr)[-3000:]
    log_off = (tmp_path / "off" / "out" / "run.log").read_text()
    log_on = (tmp_path / "on" / "out" / "run.log").read_text()
    assert "=== step refetch ===" not in log_off
    assert log_on.index("run complete: ") < log_on.index("=== step refetch ===")
    assert "DRY: refetch window (#1781): after the evaluate step" in log_on
    b_off, _ = _budget(off.stderr)
    b_on, line = _budget(on.stderr)
    wall = rw.wall_time_s(rw.plan())["total_s"]
    # 2 applies x COLLECT 300 + 2 ready terms x 300 (the observer's pod, the Job's pods) + seed 2400 (DATA) + the
    # workload + (9 reads + one copy per shard) x 300 + delete 2400
    shards = rw.load_requirements(1000)["shards"]
    smoke = 300 + 2 * 300 + 2 * 300 + rw.wall_time_s(rw.smoke_plan(shards))["total_s"] + (9 + shards) * 300 + 300
    assert b_on - b_off == smoke + 2 * 300 + 2 * 300 + 2400 + wall + (9 + shards) * 300 + 2400
    assert "(smoke " in line and "exit 70" in log_on
    # all the fixtures are seeded first, then the smoke, then the measured stage
    assert log_on.index("FIRST seed ALL the fixtures") < log_on.index("THEN the live SMOKE") < log_on.index("THEN the measured stage")
    assert "list_views_correct" in log_on and "fixtures_seeded" in log_on
    assert "refetch window" in line and "refetch window" not in _budget(off.stderr)[1]


# ─── the test-only floor seam ─────────────────────────────────────────────────────────────────────────────────

def test_the_minimum_answer_floor_seam_is_loud_recorded_and_unset_in_real_runs():
    import os
    import subprocess
    import sys
    bench = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    code = "from bench import refetchwindow as r; print(r.MIN_REFETCH_SAMPLES)"
    env = {k: v for k, v in os.environ.items() if k != "BENCH_TEST_REFETCH_MIN_SAMPLES"}
    q = subprocess.run([sys.executable, "-c", code], cwd=bench, env=env, capture_output=True, text=True)
    assert q.stdout.strip() == "1000" and "WARNING" not in q.stderr
    q = subprocess.run([sys.executable, "-c", code], cwd=bench, env=dict(env, BENCH_TEST_REFETCH_MIN_SAMPLES="7"),
                       capture_output=True, text=True)
    assert q.stdout.strip() == "7" and "BENCH_TEST_REFETCH_MIN_SAMPLES is set (7)" in q.stderr
    for f in ("run606.sh", "bench/load606.py", "bench/load606_job.py"):       # nothing in the kit sets it
        assert "BENCH_TEST_REFETCH_MIN_SAMPLES" not in open(os.path.join(bench, f)).read()
    recs, tops = synth()
    assert "test_seam_min_refetch_samples" in rw.evaluate(recs, tops, restarts_before=0, restarts_after=0)


# ─── 5. the live SMOKE stage (Diego's ruling): first on the real cluster, before any measured cell ────────────────


def _good_fixtures():
    return dict(rw.fixture_counts())


def _view_recs(p):
    return [{"kind": "rf_view", "user": v["user"], "class": v["class"], "list_kind": k, "status": 200,
             "items": n, "expected": n} for v in p["views"] for k, n in v["expected"].items()]


def _smoke_recs(*, keys=("a",), mutate=None, tops_n=None, **knobs):
    """The smoke's records: the synthetic cell cut to the smoke plan's two arms (A then B), 20 tabs, 1 changing widget."""
    recs, tops = synth(cell="shared@0.1", tabs=20, changing=1, span=40.0, keys=list(keys), **knobs)
    recs = [r for r in recs if r.get("kind") == "rf_plan" or "/0/" in r.get("arm", "") or "/1/" in r.get("arm", "")]
    sp = rw.smoke_plan(12)
    recs[0] = {**recs[0], "plan": {**recs[0]["plan"], "smoke": True, "arm_order": [0, 1], "kinds": ["shared"],
                                   "shares": [0.1], "users": 20, "views": sp["views"],
                                   "views_sampled": sp["views_sampled"], "fixture_counts": sp["fixture_counts"]}}
    recs += _view_recs(sp)
    tops = [t for t in tops if t["t"] < 1000.0 + 30 + 40 + 5 + 30 + 40 + 5 + 1]
    if mutate:
        recs, tops = mutate(recs, tops)
    return recs, tops


def _smoke(recs, tops, before=0, after=0, fixtures="good"):
    return rw.evaluate_smoke(recs, tops, restarts_before=before, restarts_after=after,
                             fixtures=_good_fixtures() if fixtures == "good" else fixtures)


def test_the_smoke_plan_is_the_small_cell_with_the_real_shard_count():
    p = rw.smoke_plan(12)
    assert p["smoke"] is True and p["users"] == 20 and p["shards"] == 12
    assert p["kinds"] == ["shared"] and p["shares"] == [0.1] and p["windows_ms"] == [5000, 1000]
    assert [p["windows_ms"][i] for i in p["arm_order"]] == [5000, 1000]          # both windows, once each
    cell = load606.refetch_cells(p)
    assert len(cell) == 1 and cell[0]["changing"] == 1
    assert rw.wall_time_s(p)["total_s"] <= 6 * 60                                  # short: the whole step is minutes
    assert rw.smoke_plan(12)["shards"] == rw.load_requirements(1000)["shards"]      # the Job is sharded live
    with pytest.raises(ValueError):
        rw.smoke_plan(21)


def test_the_smoke_plan_records_the_fixtures_and_the_sampled_views():
    p = rw.smoke_plan(12)
    assert p["fixture_counts"] == {rw.SHARED_NS: rw.CHANGING_MAX + rw.QUIET, **{rw.LIST_NS[k]: n for k, n in rw.LIST_SIZES.items()}}
    assert [v["expected"] for v in p["views"]] == [{"list100": 100, "list1000": 1000, "list5000": 5000}] * 3
    # deterministic: the same classes every time, three distinct ones, recorded by user index and class hash
    assert p["views"] == rw.smoke_plan(12)["views"] and len({v["class"] for v in p["views"]}) == 3
    assert len(rw.view_sample()) == 3 and all("groups" in v for v in rw.view_sample())
    # the plan records the sampled class count and the exact (class, list kind) pairs the output must hold
    assert p["views_sampled"]["classes"] == 3 and len(p["views_sampled"]["pairs"]) == 9
    assert p["views_sampled"]["pairs"] == sorted([v["class"], k] for v in p["views"] for k in rw.LIST_SIZES)
    # largest, smallest (non-admin) and admins' class are three DIFFERENT classes, or the plan is refused loudly
    ids = [v["class"] for v in rw.view_sample()]
    assert len(set(ids)) == 3
    with pytest.raises(ValueError):
        rw.view_sample(users=10, namespaces=1)          # one team: every user the same plain class: not 3 classes
    with pytest.raises(ValueError):
        rw.view_sample(users=5, namespaces=50)          # 5 users, all admins: no non-admin class
    assert all("groups" not in v for v in p["views"])                       # the plan names no group
    # the expected count comes from the class's groups: base group = every object, no base group = none
    assert rw.expected_view(["devs", "bench-team-01"], "list100", {"list100": 100}) == 100
    assert rw.expected_view(["bench-team-01"], "list100", {"list100": 100}) == 0
    # a scaled rehearsal's plan agrees with its seeding
    q = rw.smoke_plan(12, scale=0.01)
    assert q["fixture_counts"][rw.LIST_NS["list5000"]] == 50 and q["views"][0]["expected"]["list5000"] == 50


def test_a_clean_smoke_passes_without_the_1000_answer_floor_and_names_its_mode():
    recs, tops = _smoke_recs()
    v = _smoke(recs, tops)
    assert v["mode"] == "smoke" and v["refetch_smoke"] == "PASS" and v["failed_checks"] == [], v["failed_checks"]
    n = [a["result"] for a in v["arms"]]
    assert all(r["errors_in_span"] == 0 for r in n)
    # far fewer than 1000 answers per arm: the measured judge would call this INVALID, the smoke's mechanics check does not
    assert all(len([x for x in recs if x.get("arm") == a["arm"] and x.get("kind") == "push_refetch"]) < rw.MIN_REFETCH_SAMPLES
               for a in v["arms"])
    assert rw.MIN_REFETCH_SAMPLES == 1000 and rw._TEST_FLOOR is None                # the BENCH_TEST_* seam is not involved
    assert "no knee" in v["not_judged"] and "cells" not in v


def _wrong_view_count(recs, tops):
    done = []
    for r in recs:
        if r.get("kind") == "rf_view" and r["list_kind"] == "list1000" and not any(d.get("hit") for d in done):
            r = {**r, "items": r["items"] - 1, "hit": True}
        done.append(r)
    return done, tops


def _plan_one_class(recs, tops):
    """MUTANT: view_sample returned 1 class; the plan and the output are consistent with each other, and short."""
    p = recs[0]["plan"]
    one = p["views"][:1]
    sampled = {"classes": 1, "pairs": sorted([one[0]["class"], k] for k in one[0]["expected"])}
    keep = {one[0]["class"]}
    recs = [dict(recs[0], plan=dict(p, views=one, views_sampled=sampled))] + [
        r for r in recs[1:] if r.get("kind") != "rf_view" or r["class"] in keep]
    return recs, tops


def _driver_two_classes(recs, tops):
    """MUTANT: the plan names 3 classes, the driver read 2 of them."""
    gone = recs[0]["plan"]["views"][2]["class"]
    return [r for r in recs if not (r.get("kind") == "rf_view" and r["class"] == gone)], tops


def _duplicate_pair(recs, tops):
    """MUTANT: the count is right (9 reads) but one pair was read twice and another never."""
    vs = [r for r in recs if r.get("kind") == "rf_view"]
    out = [dict(vs[0]) if r is vs[1] else r for r in recs]
    return out, tops


def _extra_pair(recs, tops):
    extra = dict(next(r for r in recs if r.get("kind") == "rf_view"), list_kind="list999")
    return recs + [extra], tops


def _wrong_user(recs, tops):
    cut = next(r for r in recs if r.get("kind") == "rf_view")
    return [dict(r, user=r["user"] + 1) if r is cut else r for r in recs], tops


def _missing_view(recs, tops):
    cut = next(r for r in recs if r.get("kind") == "rf_view")
    return [r for r in recs if r is not cut], tops


def _forbidden_view(recs, tops):
    cut = next(r for r in recs if r.get("kind") == "rf_view")
    return [dict(r, status=403, items=None) if r is cut else r for r in recs], tops


def _drop_arm(recs, tops):
    return [r for r in recs if "/1/" not in r.get("arm", "")], tops


def _shard_missing(recs, tops):
    return [dict(r, shards=2) if r.get("kind") == "rf_arm_end" else r for r in recs], tops


def _shard_late(recs, tops):
    return [dict(r, late_s=3.0) if r.get("kind") == "rf_arm_end" else r for r in recs], tops


def _tabs_short(recs, tops):
    return [dict(r, tabs=7) if r.get("kind") == "rf_arm_end" else r for r in recs], tops


def _no_observer(recs, tops):
    return recs, []


def _no_cpu_kind(recs, tops):
    return recs, [{k: v for k, v in t.items() if k != "kind"} for t in tops]


@pytest.mark.parametrize("name,kw,expect", [
    ("no real writes", dict(writes_ok=False), "writes_at_target"),
    ("no frames", dict(frames_ok=False), "frames_offered"),
    ("a stream dropped", dict(drops=1), "no_stream_drop"),
    ("wrong body class", dict(body_ok=False), "right_body_class"),
    ("the hub ran another window", dict(hub_window=777), "window_as_run"),
    ("more than one key for the shared kind", dict(keys=("a", "b")), "key_kind_as_declared"),
    ("an arm is missing", dict(mutate=_drop_arm), "arms_present"),
    ("one class sees the wrong count of one list kind", dict(mutate=_wrong_view_count), "list_views_correct"),
    ("the plan samples only one class", dict(mutate=_plan_one_class), "list_views_correct"),
    ("the driver reads 2 of the 3 classes", dict(mutate=_driver_two_classes), "list_views_correct"),
    ("a (class, kind) pair duplicated in place of another", dict(mutate=_duplicate_pair), "list_views_correct"),
    ("an extra, unplanned read", dict(mutate=_extra_pair), "list_views_correct"),
    ("a read as the wrong user", dict(mutate=_wrong_user), "list_views_correct"),
    ("a list view was never read", dict(mutate=_missing_view), "list_views_correct"),
    ("a list view answered 403", dict(mutate=_forbidden_view), "list_views_correct"),
    ("a shard did not report", dict(mutate=_shard_missing), "every_shard_present_and_on_time"),
    ("a shard armed late", dict(mutate=_shard_late), "every_shard_present_and_on_time"),
    ("a shard's tabs are missing", dict(mutate=_tabs_short), "every_tab_present"),
    ("the observer's CPU is absent", dict(mutate=_no_observer), "smoke_mechanics_ran"),
    ("CPU samples that are not the observer's top segment", dict(mutate=_no_cpu_kind), "smoke_mechanics_ran"),
])
def test_each_smoke_check_failing_fails_the_smoke(name, kw, expect):
    recs, tops = _smoke_recs(**kw)
    v = _smoke(recs, tops)
    assert v["refetch_smoke"] == "FAIL" and any(expect in c for c in v["failed_checks"]), (name, v["failed_checks"])


def test_a_missing_seeded_object_or_namespace_fails_the_smoke():
    recs, tops = _smoke_recs()
    fx = _good_fixtures()
    fx[rw.LIST_NS["list1000"]] -= 1                         # MUTANT: one object of list1000 was not seeded
    v = _smoke(recs, tops, fixtures=fx)
    assert v["refetch_smoke"] == "FAIL" and any("fixtures_seeded" in c for c in v["failed_checks"])
    fx = _good_fixtures()
    del fx[rw.LIST_NS["list5000"]]                          # MUTANT: a whole namespace is missing
    assert any("fixtures_seeded" in c for c in _smoke(recs, tops, fixtures=fx)["failed_checks"])
    # MUTANT: no read-back at all is a failure, never a pass
    assert any("fixtures_seeded" in c for c in _smoke(recs, tops, fixtures=None)["failed_checks"])
    # an extra object (a stale one) is wrong too: the count is exact
    fx = _good_fixtures()
    fx[rw.SHARED_NS] += 1
    assert any("fixtures_seeded" in c for c in _smoke(recs, tops, fixtures=fx)["failed_checks"])


def test_the_refetch_driver_reads_every_list_kind_as_each_sampled_class():
    p = rw.smoke_plan(12, scale=0.01)
    seen, got = [], []

    class C:
        def get(self, path, token):
            seen.append((path, token))
            n = {"rf-list100-1": 1, "rf-list1000-1": 10, "rf-list5000-1": 50}[path.split("name=")[1].split("&")[0]]
            return load606.Response(200, json.dumps({"status": [{} for _ in range(n)]}).encode(), 1.0)
    n = load606.run_refetch_views(p, client=C(), view_login=lambda i: f"tok{i}", sink=got.append)
    assert n == 9 and len(seen) == 9 and {t for _, t in seen} == {f"tok{v['user']}" for v in p["views"]}
    assert all(r["items"] == r["expected"] for r in got) and {r["list_kind"] for r in got} == {"list100", "list1000", "list5000"}
    # only shard 0 reads, and only a plan that carries views
    recs, rec = [], []
    load606.run_refetch(dict(p, kinds=[], views=p["views"]), client=C(), login_all=lambda: {}, debug_token=None,
                        mutate=None, sink=recs.append, shard=1, shards=2, view_login=lambda i: "t")
    assert not [r for r in recs if r.get("kind") == "rf_view"]
    load606.run_refetch(dict(p, kinds=[], views=p["views"]), client=C(), login_all=lambda: {}, debug_token=None,
                        mutate=None, sink=rec.append, shard=0, shards=2, view_login=lambda i: "t")
    assert len([r for r in rec if r.get("kind") == "rf_view"]) == 9


def test_a_snowplow_restart_fails_the_smoke():
    recs, tops = _smoke_recs()
    v = _smoke(recs, tops, before=0, after=1)
    assert v["refetch_smoke"] == "FAIL" and any("no_snowplow_restart" in c for c in v["failed_checks"])


def test_smoke_records_never_enter_the_measured_judge_and_the_reverse():
    recs, tops = _smoke_recs()
    with pytest.raises(ValueError, match="SMOKE"):
        rw.evaluate(recs, tops, restarts_before=0, restarts_after=0)
    # MUTANT: smoke arms mixed into a measured stream: the plan record of the smoke is still there, and is refused
    measured, mtops = synth()
    with pytest.raises(ValueError, match="SMOKE"):
        rw.evaluate(recs[:1] + measured, mtops, restarts_before=0, restarts_after=0)
    # and a measured stream is not a smoke
    with pytest.raises(ValueError, match="smoke"):
        rw.evaluate_smoke(measured, mtops, restarts_before=0, restarts_after=0)
    # the measured cell, judged alone, carries none of the smoke's arms
    v = rw.evaluate(measured, mtops, restarts_before=0, restarts_after=0)
    assert all("shared@0.1" not in a["arm"] for c in v["cells"] for a in c["arms"])


def test_the_smoke_cli_exits_and_prints_by_the_verdict(tmp_path, capsys):
    import json as j
    for name, kw, rc, line in (("ok", {}, 0, "refetch_smoke: PASS"),
                               ("bad", dict(writes_ok=False), 1, "refetch smoke FAILED: ")):
        recs, tops = _smoke_recs(**kw)
        sp, tp, out = tmp_path / f"{name}.jsonl", tmp_path / f"{name}-top.jsonl", tmp_path / f"{name}.json"
        sp.write_text("".join(j.dumps(r) + "\n" for r in recs))
        tp.write_text("".join(j.dumps(t) + "\n" for t in tops))
        pod = tmp_path / "pod.jsonl"
        pod.write_text('{"restarts": 0}\n')
        fxf = tmp_path / "fixtures.txt"
        fxf.write_text("".join(f"{ns}\n" * n for ns, n in _good_fixtures().items()))
        got = rw.main(["evaluate-smoke", "--stream", str(sp), "--top", str(tp), "--out", str(out),
                       "--pod-before", str(pod), "--pod-after", str(pod), "--fixtures", str(fxf)])
        assert got == rc and capsys.readouterr().out.startswith(line)
        assert j.loads(out.read_text())["refetch_smoke"] == ("PASS" if rc == 0 else "FAIL")   # evidence written either way


def _rf_stage():
    src = open(__file__.replace("tests/test_1781_refetch_window.py", "run606.sh")).read()
    return src, src[src.index("s_refetch() {"):src.index("# #1297: the orchestrator's own load.")]


def smoke_order_violations(stage: str) -> list[str]:
    """The smoke comes first and gates the measured cells: nothing measured is planned, seeded or run before its
    verdict, a failed verdict leaves through rf_fail (which exits), and the measured judge reads no smoke stream."""
    bad = []
    body = stage[stage.index('  mkdir -p "$RF_DIR/smoke"'):]
    i_smoke, i_judge = body.find("plan --smoke"), body.find("refetchwindow evaluate-smoke")
    i_gate = body.find("rf_fail", i_judge)
    i_measured = body.find("RF_PHASE=measured")
    if not 0 <= i_smoke < i_judge < i_gate < i_measured:
        bad.append("the smoke is not planned, judged and gated before the measured phase begins")
    if "RF_PHASE=smoke" not in body or body.find("RF_PHASE=smoke") > i_smoke:
        bad.append("the smoke's phase is not set before it runs")
    i_seed, i_run, i_back = body.find("rf_seed "), body.find('rf_run "$RF_DIR/smoke"'), body.find("get configmaps -A")
    if body.count("rf_seed ") != 1 or not 0 <= i_seed < i_back < i_run < i_judge:
        bad.append("the fixtures are not seeded once and read back before the smoke runs")
    if "--no-lists" in body:
        bad.append("the smoke seeds a partial fixture")
    if "--fixtures" not in body[i_judge:i_judge + 600]:
        bad.append("the smoke's judge is not given the read-back")
    if i_measured >= 0:
        tail = body[i_measured:]
        for what in ("--scale", "plan.json", "evaluate --stream"):
            if what not in tail:
                bad.append(f"the measured phase lost its {what}")
        if "smoke" in tail.split("evaluate --stream", 1)[-1].split("\n", 1)[0]:
            bad.append("the measured judge reads a smoke stream")
        if "evaluate-smoke" in tail:
            bad.append("the smoke is judged after the measured cells")
    ev = [ln for ln in body.splitlines() if ln.strip().startswith("python3 -m bench.refetchwindow evaluate --stream")]
    if len(ev) != 1 or "smoke" in ev[0]:
        bad.append("the measured judge must read the measured streams only")
    return bad


def test_the_stage_runs_the_smoke_first_and_it_gates_the_measured_cells():
    src, stage = _rf_stage()
    assert smoke_order_violations(stage) == []
    assert 'RF_SMOKE_RC=70' in src and "exit \"$RF_SMOKE_RC\"" in src and rw.SMOKE_EXIT_CODE == 70
    assert "refetch smoke FAILED: $*" in src


def test_the_smoke_ordering_mutants_are_caught():
    _, stage = _rf_stage()
    # MUTANT 1: the measured phase starts before the smoke's verdict
    m1 = stage.replace("  RF_PHASE=measured\n", "", 1).replace('  mkdir -p "$RF_DIR/smoke"', '  RF_PHASE=measured\n  mkdir -p "$RF_DIR/smoke"', 1)
    assert smoke_order_violations(m1)
    # MUTANT 2: a failed verdict no longer leaves through rf_fail
    m2 = stage.replace('    rf_fail "${msg#refetch smoke FAILED: }"', "    true", 1)
    assert smoke_order_violations(m2)
    # MUTANT 3: the measured judge reads the smoke's streams
    m3 = stage.replace('evaluate --stream "$RF_DIR"/out/refetch-*.jsonl', 'evaluate --stream "$RF_DIR"/smoke/out/refetch-*.jsonl "$RF_DIR"/out/refetch-*.jsonl', 1)
    assert smoke_order_violations(m3)
    # MUTANT 5: seeding moved to the measured phase (the smoke would run on whatever was there)
    m5 = stage.replace('  rf_seed "$RF_SEED_S" --scale "$RF_SCALE" || return 1\n', "", 1).replace(
        "  RF_PHASE=measured\n", '  RF_PHASE=measured\n  rf_seed "$RF_SEED_S" --scale "$RF_SCALE" || return 1\n', 1)
    assert smoke_order_violations(m5)
    # MUTANT 6: the judge is not given the read-back
    m6 = stage.replace('--fixtures "$RF_DIR/smoke/fixtures.txt" ', "", 1)
    assert smoke_order_violations(m6)
    # MUTANT 4: the smoke is judged by the measured judge
    m4 = stage.replace("refetchwindow evaluate-smoke", "refetchwindow evaluate", 1)
    assert smoke_order_violations(m4)


def test_a_failure_in_the_smoke_exits_70_and_in_the_measured_phase_returns(tmp_path):
    """rf_fail run for real, with its collaborators stubbed: in the smoke it logs the smoke line, cleans up and
    EXITS 70 (the EXIT trap's teardown then runs); in the measured phase it only returns 1."""
    import subprocess
    src, _ = _rf_stage()
    fn = src[src.index("RF_PHASE=measured\n# a failure inside the SMOKE"):src.index("rf_read() {")]
    pre = ('record_failure() { echo "RECORDED: $1"; }\nrf_cleanup() { echo CLEANED; }\nRF_SMOKE_RC=70\n' + fn)
    smoke = subprocess.run(["bash", "-c", pre + 'RF_PHASE=smoke; rf_fail "a check"; echo AFTER'], capture_output=True, text=True)
    assert smoke.returncode == 70 and "RECORDED: refetch smoke FAILED: a check" in smoke.stdout
    assert "CLEANED" in smoke.stdout and "AFTER" not in smoke.stdout
    meas = subprocess.run(["bash", "-c", pre + 'RF_PHASE=measured; rf_fail "x"; echo "RC=$?"'], capture_output=True, text=True)
    assert meas.returncode == 0 and "RECORDED: refetch window FAILED: x" in meas.stdout and "RC=1" in meas.stdout
