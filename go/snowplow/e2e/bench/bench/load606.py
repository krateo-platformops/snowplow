"""#606 production-scale load driver, freshness probe, expvar sampler, verdict.

STDLIB ONLY and no `bench.*` imports: the file is shipped as a ConfigMap into
a python:3 pod on the bench cluster's `loadgen` pool, so 1000 virtual users
never share a node (or a laptop uplink) with what they measure.

What it does
------------
drive    N virtual users replay the portal SPA over HTTP: GET a page widget,
         follow every GET+allowed `status.resourcesRefs.items[].path`, level
         by level, `per_user_parallel` at a time (a browser's per-host limit),
         until the tree is exhausted. One NAVIGATION = one page walk; its wall
         time is first request start → last response end. Users think for an
         exponential delay between navigations (open loop: the schedule does
         not slow down when snowplow does — scheduling lag is recorded and a
         lagging driver INVALIDATES the run rather than flattering it).
fresh    Mutate a probe object (caller-supplied `mutate(marker)`, kubectl in
         practice) and poll a /call path every `poll_ms` until the decoded body
         contains the marker. Latency = patch-returned → marker visible.
churn    Background event generator: `rate` mutations/s spread over many
         compositions, the independent variable of the #603 fan-out law.
sample   GET /debug/vars every `interval` s, keep the refresh-economics
         counters (refresher, dirty-mark attribution, resolved cache).
evaluate Turn the JSONL outputs into the north-star verdict (see THRESHOLDS).

Honesty rules baked in (see feedback memories cited in the run plan):
  - the READ denominator is the driver's own request count, never a server
    counter that correlates with reads (#552 contaminates hit_total);
  - a counter that is absent reads as None and fails the verdict closed;
  - a driver that could not keep its schedule marks the run INVALID.
"""

from __future__ import annotations

import argparse
import base64
import calendar
import concurrent.futures
import gzip
import hashlib
import http.client
import itertools
import json
import math
import os
import random
import re
import socket
import ssl
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field, asdict
from typing import Callable, Iterable

__all__ = [
    "THRESHOLDS",
    "HttpClient",
    "extract_refs",
    "walk_page",
    "Driver",
    "freshness_probe",
    "ChurnDriver",
    "summarize_vars",
    "economics",
    "pct",
    "evaluate",
    "list_dep_fixture_yaml",
    "call_path",
    "main",
]

# North-star bars (project_north_star: 1s cold / 500ms warm / 1s fresh; #506
# ruling: zero cold navigations is a REQUIREMENT). The driver's own validity
# bars are below them.
# The synthetic scale users' fixed TEST password (throwaway users on a
# throwaway cluster). Single definition: lifecycle._scaleuser_password() and
# run606.sh read it from here, and run606.sh redacts it from every log line.
SCALEUSER_PASSWORD = "ScaleTest2026!"

THRESHOLDS = {
    "warm_nav_p95_ms": 500,
    "cold_nav_p95_ms": 1000,
    "fresh_p95_ms": 1000,
    # Zero cold navigations, judged on the client's wall time: every FIRST navigation of a
    # (user, page) must itself meet the WARM bar, and no navigation at all may
    # exceed the cold bar. Snowplow does stamp each counted /call serve with its cache outcome
    # (X-Snowplow-Serve-Outcome); bench/serveoutcome.py REPORTS it against these bars, it does not judge.
    "first_nav_p95_ms_for_zero_cold": 500,
    "max_nav_ms_for_zero_cold": 1000,
    # Driver validity.
    "max_sched_lag_p95_ms": 1000,
    "max_error_rate": 0.01,
    "min_fresh_samples": 30,
    "min_warm_navs": 200,
}


def pct(values: Iterable[float], p: float) -> float | None:
    """Nearest-rank percentile; None on empty input."""
    xs = sorted(v for v in values if v is not None)
    if not xs:
        return None
    k = max(0, min(len(xs) - 1, math.ceil(p / 100.0 * len(xs)) - 1))
    return xs[k]


# ─── HTTP ───────────────────────────────────────────────────────────────────


def _decode(body: bytes, headers) -> bytes:
    enc = (headers.get("Content-Encoding") or "").lower() if headers else ""
    if enc == "gzip" or body[:2] == b"\x1f\x8b":
        try:
            return gzip.decompress(body)
        except OSError:
            return body
    return body


@dataclass
class Response:
    status: int
    body: bytes
    ms: float
    error: str = ""
    # (X-Snowplow-Refresh-Key, X-Snowplow-Refresh-Class) when snowplow keyed
    # the /call response — what the SPA arms its /refreshes stream with.
    refresh: tuple | None = None
    # X-Snowplow-Stage-Outcomes, verbatim (see parse_stage_outcomes); None
    # when the response did not carry it
    stage_outcomes: str | None = None
    # where the time went (HttpClient's timed connection): ms from the request's start to its TCP
    # connect, and to the answer's first byte; None = that point was never reached. error_class: the
    # failure's own class when no HTTP answer came (status 0): TimeoutError, ConnectionRefusedError,
    # RemoteDisconnected, ... ("" otherwise)
    connect_ms: float | None = None
    first_byte_ms: float | None = None
    error_class: str = ""

    def attempt(self) -> dict:
        """This request as one recorded attempt: status, elapsed_ms, connect_ms, first_byte_ms, and,
        when no HTTP answer came, error_class, error and `stalled_at`, the phase it never got past
        (connect: no TCP connection; first_byte: connected, no byte of an answer; body: the answer
        began and did not complete). Never the body."""
        rec = {"status": self.status, "elapsed_ms": round(self.ms, 1),
               "connect_ms": None if self.connect_ms is None else round(self.connect_ms, 1),
               "first_byte_ms": None if self.first_byte_ms is None else round(self.first_byte_ms, 1)}
        if self.status == 0:
            rec.update(error_class=self.error_class, error=self.error[:200],
                       stalled_at=("connect" if self.connect_ms is None else
                                   "first_byte" if self.first_byte_ms is None else "body"))
        return rec


REFRESH_HEADER_KEY = "X-Snowplow-Refresh-Key"
REFRESH_HEADER_CLASS = "X-Snowplow-Refresh-Class"
REFRESH_CLASSES = ("widgets", "widgetContent", "restactions")
STAGE_OUTCOMES_HEADER = "X-Snowplow-Stage-Outcomes"
# snowplow's closed set of stage reasons (resolvers/restactions/api/stage_outcomes.go)
STAGE_REASONS = ("StageNotExecuted", "Forbidden", "NotFound", "Unauthorized", "NotRun", "Error",
                 "Skipped", "Aborted")


def parse_stage_outcomes(value: str | None):
    """X-Snowplow-Stage-Outcomes as snowplow renders it (StageOutcomes.
    HeaderValue, resolvers/restactions/api/stage_outcomes.go): a JSON array of
    the stages that did NOT succeed, in topological order, each
    {"name","ok":false,"reason"[,"dependsOn"]} ([] = every stage succeeded),
    or {"truncated":true,"failed":N} past its size cap. Which /calls carry it
    depends on the image: from 1.12.57 (#904, #911) every RESTAction /call,
    cold resolve and L1 hit alike (dispatchers/restactions.go:481,
    stage_outcomes_header.go:51); 1.12.56 sets it on an INLINE resolve only
    (restactions.go:453-475), so a stored RESTAction's /call has none there.
    Returns None when absent, {"unparsed": <first 80 chars>} when it is not
    that shape; only names, reason codes and dependsOn are kept."""
    if value is None:
        return None
    try:
        v = json.loads(value)
    except ValueError:
        return {"unparsed": value[:80]}
    if isinstance(v, dict) and v.get("truncated") is True and isinstance(v.get("failed"), int):
        return {"truncated": True, "failed": v["failed"]}
    if not isinstance(v, list) or not all(
            isinstance(x, dict) and isinstance(x.get("name"), str) and x.get("reason") in STAGE_REASONS
            for x in v):
        return {"unparsed": value[:80]}
    return [{k: x[k] for k in ("name", "reason", "dependsOn") if isinstance(x.get(k), str)} for x in v]


def _refresh_headers(headers) -> tuple | None:
    key = headers.get(REFRESH_HEADER_KEY) if headers else None
    cls = headers.get(REFRESH_HEADER_CLASS) if headers else None
    return (key, cls) if key and cls in REFRESH_CLASSES else None


# A request with no reply within this long is a failed request (status 0):
# mem606's readyz probe uses it (memwatch's client is HttpClient's default), so
# readyz 0 means "no reply within HTTP_TIMEOUT_S"; custlat's paired verdict
# reads the same bound for k6's requests in a stretch the sampler could not see.
HTTP_TIMEOUT_S = 30.0


# The timed connection: every HttpClient request says WHERE its time went (runs 26j/27's boot window:
# "/debug/vars answered 0" could not tell a connection that never opened from a server that never
# sent a byte). The connection opened for a request times its TCP connect and the first byte of the
# answer (a 1-byte MSG_PEEK before http.client parses it; on TLS, whose records cannot be peeked, the
# parsed status line) into the timing dict of the request that opened it (_TIMING.t, set by
# HttpClient.get on the request's own thread), while the request runs: a watcher on another thread
# can see a request that is connected and still has no byte.
_TIMING = threading.local()


class _TimedConnection:
    def __init__(self, *args, **kw):
        super().__init__(*args, **kw)
        self._timing = getattr(_TIMING, "t", None)
        if self._timing is None:
            self._timing = {"t0": time.perf_counter()}

    def _ms(self) -> float:
        return (time.perf_counter() - self._timing["t0"]) * 1000

    def connect(self):
        super().connect()
        self._timing["connect_ms"] = self._ms()

    def getresponse(self):
        if self.sock is not None and not isinstance(self.sock, ssl.SSLSocket):
            if self.sock.recv(1, socket.MSG_PEEK):    # b"": the peer closed without a byte (http.client says so)
                self._timing["first_byte_ms"] = self._ms()
        r = super().getresponse()
        self._timing.setdefault("first_byte_ms", self._ms())
        return r


class _TimedHTTPConnection(_TimedConnection, http.client.HTTPConnection):
    pass


class _TimedHTTPSConnection(_TimedConnection, http.client.HTTPSConnection):
    pass


class _TimedHTTPHandler(urllib.request.HTTPHandler):
    def http_open(self, req):
        return self.do_open(_TimedHTTPConnection, req)


class _TimedHTTPSHandler(urllib.request.HTTPSHandler):
    def https_open(self, req):
        return self.do_open(_TimedHTTPSConnection, req, context=self._context)


def error_class(e: BaseException) -> str:
    """The class of a failure that left no HTTP answer: urllib's URLError by its cause (a refused or
    timed-out connect, a name that does not resolve), any other exception by itself."""
    if isinstance(e, urllib.error.URLError) and isinstance(e.reason, BaseException):
        return type(e.reason).__name__
    return type(e).__name__


class HttpClient:
    def __init__(self, base_url: str, timeout: float = HTTP_TIMEOUT_S):
        self.base = base_url.rstrip("/")
        self.timeout = timeout
        self._opener = urllib.request.build_opener(_TimedHTTPHandler, _TimedHTTPSHandler)

    def get(self, path: str, token: str | None, timing: dict | None = None) -> Response:
        """One GET, bounded by the client's timeout. `timing` (optional): the dict this request fills
        while it runs (t0, then connect_ms, first_byte_ms), for a caller watching from another thread."""
        headers = {"Accept-Encoding": "gzip"}
        if token:
            headers["Authorization"] = "Bearer " + token
        req = urllib.request.Request(self.base + path, headers=headers)
        t0 = time.perf_counter()
        tm = timing if timing is not None else {}
        tm["t0"] = t0
        _TIMING.t = tm

        def done(status, body, error="", cls="", **kw):
            return Response(status, body, (time.perf_counter() - t0) * 1000, error,
                            connect_ms=tm.get("connect_ms"), first_byte_ms=tm.get("first_byte_ms"),
                            error_class=cls, **kw)
        try:
            with self._opener.open(req, timeout=self.timeout) as r:
                raw = r.read()
                return done(r.status, _decode(raw, r.headers), refresh=_refresh_headers(r.headers),
                            stage_outcomes=r.headers.get(STAGE_OUTCOMES_HEADER))
        except urllib.error.HTTPError as e:
            return done(e.code, b"", f"http {e.code}")
        except Exception as e:  # noqa: BLE001 — every failure is a sample
            return done(0, b"", f"{type(e).__name__}: {e}", error_class(e))
        finally:
            _TIMING.t = None


# ─── /refreshes viewers (#764) ──────────────────────────────────────────────
#
# The portal arms ONE multiplexed /refreshes stream per tab over every widget
# it rendered, and refetches a widget's /call when a `refresh` frame carries
# its key (frontend ui/src/hooks/refreshSse.ts; snowplow
# docs/howto-frontend-live-refresh-sse.md). Without it, snowplow's #710
# stale-then-push path and #740 viewer-gated retries have no viewer and never
# run (run 8: stale_retry_viewers 0 in all 351 samples). The bench mirrors the
# SPA's protocol, not its own:
#   - coordinates from the widget's own /call query + the verbatim
#     X-Snowplow-Refresh-Class (refreshSse.ts buildRefreshCoords);
#   - POST /refreshes with the JSON coordinate array, Bearer auth; GET
#     ?sub=<base64url> when the server answers 404/405 (refreshSse.ts open());
#   - <= 512 coordinates per stream (MAX_WIDGETS);
#   - on `event: refresh`, refetch the matching widget(s): leading edge, one
#     trailing catch-up per 5 s window (REFRESH_THROTTLE_MS), at most 6
#     refetches in flight per tab (MAX_INFLIGHT_REFETCH);
#   - reconnect with capped, jittered backoff 1 s .. 30 s.
# SIZING: one stream (one reader thread) per virtual user = 1000 concurrent
# streams for the 1000-user run, i.e. one tab per user, the production shape.
# Threads are created with a 512 KiB stack (VIEWER_STACK_BYTES): ~1000
# threads fit easily in the driver pod (3 CPU / 4Gi); they are idle in a
# socket read between frames (keepalive every 20 s).

REFRESH_MAX_COORDS = 512
REFRESH_THROTTLE_S = 5.0
REFRESH_MAX_INFLIGHT = 6
REFRESH_BACKOFF_BASE_S = 1.0
REFRESH_BACKOFF_MAX_S = 30.0
VIEWER_STACK_BYTES = 512 * 1024
DEAD_TAB_SAMPLE_S = 60.0     # viewer_dead: tabs armed on a rotated-away key (#817)


def refresh_coords(path: str, cls: str) -> dict | None:
    """A widget's subscription coordinates from the /call query it was fetched
    with (refreshSse.ts buildRefreshCoords). None when they can't form one."""
    if cls not in REFRESH_CLASSES or not path.startswith("/call?"):
        return None
    q = urllib.parse.parse_qs(path.split("?", 1)[1])
    api = (q.get("apiVersion") or [""])[0]
    resource = (q.get("resource") or [""])[0]
    name = (q.get("name") or [""])[0]
    if not api or not resource or not name:
        return None
    group, _, version = api.rpartition("/")
    coords = {"class": cls, "group": group, "version": version, "resource": resource,
              "namespace": (q.get("namespace") or [""])[0], "name": name}
    for k in ("page", "perPage"):
        v = (q.get(k) or [None])[0]
        if v is not None:
            try:
                coords[k] = int(v)
            except ValueError:
                pass
    extras = (q.get("extras") or [None])[0]
    if extras:
        try:
            coords["extras"] = json.loads(extras)
        except ValueError:
            pass
    return coords


def _b64url(s: str) -> str:
    return base64.urlsafe_b64encode(s.encode()).decode().rstrip("=")


def parse_sse(lines: Iterable[str]):
    """Yield (event, data) per SSE block; comments (`: keepalive`) skipped."""
    event, data = None, []
    for raw in lines:
        line = raw.rstrip("\r\n")
        if line == "":
            if event is not None or data:
                yield event, "\n".join(data) if data else None
            event, data = None, []
            continue
        if line.startswith(":"):
            continue
        if line.startswith("event:"):
            event = line[6:].strip()
        elif line.startswith("data:"):
            data.append(line[5:][1:] if line[5:6] == " " else line[5:])


class RefreshStream:
    """One tab's /refreshes stream: a reader thread that calls
    on_refresh(key, t) per `refresh` frame, reconnecting until close()."""

    def __init__(self, base_url: str, token: str, coords: list[dict],
                 on_refresh: Callable[[str, float], None], *,
                 on_state: Callable[[str, dict], None] | None = None,
                 clock: Callable[[], float] = time.time):
        self.base = base_url.rstrip("/")
        self.token = token
        self.coords = coords[:REFRESH_MAX_COORDS]
        self.truncated = max(0, len(coords) - REFRESH_MAX_COORDS)
        self.on_refresh = on_refresh
        self.on_state = on_state or (lambda s, d: None)
        self.clock = clock
        self.closed = threading.Event()
        self._resp = None
        self._lock = threading.Lock()
        self.thread = threading.Thread(target=self._loop, daemon=True)

    def start(self) -> "RefreshStream":
        self.thread.start()
        return self

    def _open(self):
        hdrs = {"Authorization": "Bearer " + self.token, "Accept": "text/event-stream"}
        body = json.dumps(self.coords).encode()
        req = urllib.request.Request(self.base + "/refreshes", data=body, method="POST",
                                     headers=dict(hdrs, **{"Content-Type": "application/json"}))
        try:
            return urllib.request.urlopen(req, timeout=90)
        except urllib.error.HTTPError as e:
            if e.code not in (404, 405):
                raise
        sub = _b64url(json.dumps(self.coords))
        return urllib.request.urlopen(
            urllib.request.Request(f"{self.base}/refreshes?sub={sub}", headers=hdrs), timeout=90)

    def _loop(self):
        attempt = 0
        while not self.closed.is_set():
            try:
                resp = self._open()
                with self._lock:
                    if self.closed.is_set():
                        resp.close()
                        return
                    self._resp = resp
                attempt = 0
                self.on_state("open", {"coords": len(self.coords), "truncated": self.truncated})
                lines = (b.decode("utf-8", "replace") for b in resp)
                for event, data in parse_sse(lines):
                    if event == "refresh" and data:
                        self.on_refresh(data, self.clock())
                if self.closed.is_set():
                    return
                self.on_state("eof", {})
            except Exception as e:  # noqa: BLE001 — a dropped stream reconnects
                if self.closed.is_set():
                    return
                self.on_state("error", {"error": f"{type(e).__name__}: {e}"[:200]})
            attempt += 1
            delay = min(REFRESH_BACKOFF_MAX_S, REFRESH_BACKOFF_BASE_S * 2 ** (attempt - 1))
            self.closed.wait(delay * random.uniform(0.75, 1.25))

    def close(self):
        self.closed.set()
        with self._lock:
            r, self._resp = self._resp, None
        if r is not None:
            abort_response(r)


def abort_response(resp) -> None:
    """Close a response that another thread is blocked reading, without
    waiting for it. HTTPResponse.close() takes the reader's buffer lock, so it
    returns only when the reader wakes: on the next frame or the 90 s read
    timeout (run 9: closing 1000 viewers one by one took 31 min, #817).
    Shutting the socket down first wakes the reader at once."""
    try:
        s = socket.socket(fileno=os.dup(resp.fileno()))
    except (OSError, ValueError, AttributeError):   # already closed
        s = None
    if s is not None:
        try:
            s.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        finally:
            s.close()
    try:
        resp.close()
    except Exception:  # noqa: BLE001
        pass


class ViewerHub:
    """Every virtual user's open tab: the widgets of the shell plus the
    current page are armed on that user's single stream; a `refresh` frame
    refetches the widget like the SPA does (throttled, capped in flight) and
    records one `push_refetch` sample."""

    def __init__(self, client: HttpClient, pool: concurrent.futures.Executor,
                 sink: Callable[[dict], None], *,
                 stream_factory=RefreshStream,
                 throttle_s: float = REFRESH_THROTTLE_S,
                 max_inflight: int = REFRESH_MAX_INFLIGHT,
                 clock: Callable[[], float] = time.time,
                 on_open: Callable[[str, float], None] | None = None):
        self.client = client
        self.pool = pool
        self.sink = sink
        # on_open(user, t): the user's stream is open = the tab is armed
        # (#830: view-feed measures the arm lag from it)
        self.on_open = on_open
        self.stream_factory = stream_factory
        self.throttle_s = throttle_s
        self.max_inflight = max_inflight
        self.clock = clock
        self.lock = threading.Lock()
        # Serializes re-arms: a navigation's view and a refetch's key re-arm
        # must not interleave (the later one would arm a stale page).
        self.view_lock = threading.Lock()
        self.streams: dict[str, RefreshStream] = {}
        self.paths: dict[str, dict[str, list[str]]] = {}     # user -> key -> paths
        self.entries: dict[str, list[dict]] = {}              # user -> armed entries
        self.tokens: dict[str, str] = {}
        self.window: dict[tuple, dict] = {}                   # (user, path) -> {until, pending}
        self.inflight: dict[str, int] = {}
        self.queue: dict[str, list] = {}
        self.stats = {"streams_opened": 0, "frames": 0, "frames_unmatched": 0,
                      "refetches": 0, "deferred": 0, "rearmed_key_changed": 0,
                      "nav_key_rotations": 0, "disarmed_no_headers": 0,
                      "queue_deduped": 0, "queue_max_depth": 0}
        # #1781: frames received per widget path (a frame on a key counts once for each widget armed on
        # it), so the refetch-window workload can state how many frames its changing widgets were OFFERED
        self.frames_by_path: dict[str, int] = {}
        # Keys seen to rotate away (#817 re-gate): a key string names one
        # cell for one identity class, so a tab still armed on one gets no
        # frame for that widget again — a dead tab, whoever saw the rotation.
        self.dead_keys: set[str] = set()
        self.closed = False

    def view(self, user: str, token: str, entries: list[dict]) -> None:
        """The user's tab now shows exactly `entries` (a navigation): re-arm
        (one stream). A widget that stays on screen under a different key is a
        rotation the navigation picked up."""
        with self.view_lock:
            with self.lock:
                before = {e["path"]: e["key"] for e in self.entries.get(user) or []}
                for e in entries:
                    old = before.get(e["path"])
                    if old is not None and old != e["key"]:
                        self.stats["nav_key_rotations"] += 1
                        self.dead_keys.add(old)
            self._view(user, token, entries)

    def _update_entry(self, user: str, path: str, key: str | None) -> None:
        """A refetch of `path` answered 200 with a different refresh key, or
        with none. A different key: the cell's key rotated (it folds identity
        inputs that change, e.g. the RBAC sub-generation) and the armed one is
        dead — the SPA re-arms (refreshSse.ts recordRefreshHeaders -> the arm
        hook's entry.key). No key: the SPA deletes the entry and disarms the
        widget (refreshSse.ts:245-253). The tab does the same (#817)."""
        with self.view_lock:
            with self.lock:
                if self.closed:
                    return
                ents = self.entries.get(user) or []
                hit = [e for e in ents if e["path"] == path and e["key"] != key]
                if not hit:
                    return                      # re-armed meanwhile, or navigated away
                if key is None:
                    ents = [e for e in ents if e["path"] != path]
                    self.stats["disarmed_no_headers"] += 1
                else:
                    ents = [dict(e, key=key) if e["path"] == path else e for e in ents]
                    self.stats["rearmed_key_changed"] += 1
                    self.dead_keys.update(e["key"] for e in hit)
                token = self.tokens[user]
            self._view(user, token, ents)

    def dead_tabs(self) -> dict:
        """How many tabs are armed on a key seen to rotate away (no frame will
        come for it), now."""
        with self.lock:
            dead = {u for u, ents in self.entries.items()
                    if u in self.streams and any(e["key"] in self.dead_keys for e in ents)}
            return {"tabs_dead": len(dead), "tabs_armed": len(self.streams),
                    "dead_keys_seen": len(self.dead_keys)}

    def _view(self, user: str, token: str, entries: list[dict]) -> None:
        by_key: dict[str, list[str]] = {}
        coords, seen = [], set()
        for e in entries:
            by_key.setdefault(e["key"], [])
            if e["path"] not in by_key[e["key"]]:
                by_key[e["key"]].append(e["path"])
            c = json.dumps(e["coords"], sort_keys=True)
            if c not in seen:
                seen.add(c)
                coords.append(e["coords"])
        with self.lock:
            if self.closed:
                return                          # close_all ran: never open another stream
            old = self.streams.pop(user, None)
            self.paths[user] = by_key
            self.entries[user] = list(entries)
            self.tokens[user] = token
        if old is not None:
            old.close()
        if not coords:
            return
        s = self.stream_factory(self.client.base, token, coords,
                                lambda key, t, u=user: self.on_refresh(u, key, t),
                                on_state=lambda st, d, u=user: self._state(u, st, d))
        with self.lock:
            self.streams[user] = s
            self.stats["streams_opened"] += 1
        s.start()

    def _state(self, user, state, detail):
        if state != "open":
            self.sink({"kind": "viewer", "user": user, "state": state, "t": self.clock(), **detail})
        elif self.on_open is not None:
            self.on_open(user, self.clock())

    def on_refresh(self, user: str, key: str, t_event: float) -> None:
        with self.lock:
            self.stats["frames"] += 1
            paths = list((self.paths.get(user) or {}).get(key, []))
            if not paths:
                self.stats["frames_unmatched"] += 1
            for p in paths:
                self.frames_by_path[p] = self.frames_by_path.get(p, 0) + 1
        for p in paths:
            self._schedule(user, key, p, t_event)

    def _schedule(self, user, key, path, t_event):
        now = self.clock()
        with self.lock:
            w = self.window.get((user, path))
            if w and now < w["until"]:
                w["pending"] = (key, t_event)        # one trailing catch-up
                self.stats["deferred"] += 1
                return
            self.window[(user, path)] = {"until": now + self.throttle_s, "pending": None}
            if self.inflight.get(user, 0) >= self.max_inflight:
                q = self.queue.setdefault(user, [])
                # the portal's queue dedups: a widget already queued is not added twice (it never skips).
                # The earlier entry stays, so the wait it records runs from the first frame it waited for
                # (frontend owner, 1.8.189, relayed)
                if any(e[1] == path for e in q):
                    self.stats["queue_deduped"] += 1
                    return
                q.append((key, path, t_event, len(q) + 1))
                self.stats["queue_max_depth"] = max(self.stats["queue_max_depth"], len(q))
                return
            self.inflight[user] = self.inflight.get(user, 0) + 1
        self.pool.submit(self._refetch, user, key, path, t_event)

    def _refetch(self, user, key, path, t_event, depth=0):
        try:
            t_start = self.clock()
            r = self.client.get(path, self.tokens.get(user))
            # key is a cache-key hash: a prefix is enough to correlate, and no
            # body or identity is recorded.
            t_done = self.clock()
            self.sink({"kind": "push_refetch", "user": user, "key": key[:16], "path": path[:200],
                       "t_event": t_event,
                       "start_lag_ms": round(max(0.0, t_start - t_event) * 1000, 1),
                       "wall_ms": round(r.ms, 1), "status": r.status,
                       # #1781: what the visitor waited: the frame's arrival to the answer (queue wait + GET),
                       # and how many were queued ahead of this one in its tab when it was enqueued
                       "t_done": t_done,
                       "done_ms": round(max(0.0, t_done - t_event) * 1000, 1),
                       "queue_depth": depth})
            with self.lock:
                self.stats["refetches"] += 1
            if r.status == 200 and (r.refresh or (None,))[0] != key:
                self._update_entry(user, path, r.refresh[0] if r.refresh else None)
        finally:
            nxt = None
            with self.lock:
                self.inflight[user] = max(0, self.inflight.get(user, 1) - 1)
                q = self.queue.get(user)
                if q:
                    nxt = q.pop(0)
                    self.inflight[user] += 1
            if nxt is not None:
                self.pool.submit(self._refetch, user, *nxt)

    def queued(self) -> int:
        """Widgets waiting for a slot, over every tab, now."""
        with self.lock:
            return sum(len(q) for q in self.queue.values())

    def config(self) -> dict:
        """The window and cap this hub runs with (what a run records, never the module defaults)."""
        return {"window_ms": round(self.throttle_s * 1000), "max_inflight_per_tab": self.max_inflight}

    def flush_trailing(self) -> None:
        """Fire the trailing catch-up of every window that has expired."""
        now = self.clock()
        due = []
        with self.lock:
            for (u, p), w in list(self.window.items()):
                if now >= w["until"]:
                    del self.window[(u, p)]
                    if w["pending"]:
                        due.append((u, p, w["pending"]))
        for u, p, (key, t_event) in due:
            self._schedule(u, key, p, t_event)

    def close_all(self) -> dict:
        """Close every tab, for good: under view_lock with `closed` set, so a
        refetch still in flight cannot re-arm (open a stream nobody closes)."""
        with self.view_lock:
            dead = self.dead_tabs()
            with self.lock:
                self.closed = True
                streams = list(self.streams.values())
                self.streams.clear()
        for s in streams:
            s.close()
        return {**self.stats, "tabs_dead_at_close": dead["tabs_dead"],
                "dead_keys_seen": dead["dead_keys_seen"]}


def login(authn_url: str, user: str, password: str, timeout: float = 30) -> str:
    creds = base64.b64encode(f"{user}:{password}".encode()).decode()
    req = urllib.request.Request(authn_url.rstrip("/") + "/basic/login",
                                 headers={"Authorization": "Basic " + creds})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.load(r)["accessToken"]


# ─── SPA walk ───────────────────────────────────────────────────────────────


#: the API groups of the two answer kinds the SPA walk can meet behind a /call ref (the frontend's contract:
#: ui/src/components/WidgetRenderer/WidgetRenderer.tsx reads a widget's status.resourcesRefs / status.widgetData;
#: ui/src/widgets/Form/useFieldOptions.ts reads a RESTAction's status as a LIST)
WIDGET_GROUP = "widgets.templates.krateo.io"
RESTACTION_GROUP = "templates.krateo.io"
WIDGET, RESTACTION, LISTING, REFUSED = "widget", "restaction", "list", "refused"


def _json_type(v) -> str:
    return ("null" if v is None else "boolean" if isinstance(v, bool) else
            "number" if isinstance(v, (int, float)) else "string" if isinstance(v, str) else
            "array" if isinstance(v, list) else "object")


def _group(api_version) -> str:
    return api_version.partition("/")[0] if isinstance(api_version, str) and "/" in api_version else ""


def ref_identity(path: str) -> dict:
    """What a /call ref path names: {apiVersion, resource, name}. Never a namespace, user or query extra."""
    q = urllib.parse.parse_qs(urllib.parse.urlsplit(path or "").query)

    def one(k):
        return (q.get(k) or [""])[0]
    return {"apiVersion": one("apiVersion"), "resource": one("resource"), "name": one("name")}


def _expected_kind(path: str) -> tuple[str | None, str]:
    """(the kind the REF says the answer is, why not when it names none this walker models)."""
    if path.startswith("/list"):
        return LISTING, ""
    if not path.startswith("/call"):
        return None, f"the ref {path.split('?', 1)[0]!r} is neither a /call nor a /list read"
    ident = ref_identity(path)
    return ref_kind(ident["apiVersion"], ident["resource"], ident["name"])


def ref_kind(api_version: str, resource: str, name: str = "") -> tuple[str | None, str]:
    """(the kind a ref's apiVersion / resource names, why not when it is one this walk does not model): the ONE
    definition of the ref side, used by the walk and by the offline chart check (bench/answer_kinds.py)."""
    group = _group(api_version)
    if group == WIDGET_GROUP:
        return WIDGET, ""
    if group == RESTACTION_GROUP and resource == "restactions":
        return RESTACTION, ""
    return None, (f"the ref names {api_version or '(no apiVersion)'} / {resource or '(no resource)'}"
                  f" / {name or '(no name)'}, a kind this walk does not model")


def object_kind(api_version, kind) -> str | None:
    """The kind an object says it is, by its own apiVersion / kind (the answer side), None when this walk does not model it."""
    group = _group(api_version)
    if group == WIDGET_GROUP and isinstance(kind, str) and kind:
        return WIDGET
    if group == RESTACTION_GROUP and kind == "RESTAction":
        return RESTACTION
    return None


@dataclass(frozen=True)
class Answer:
    """One /call (or /list) answer, classified from BOTH sides: the kind its ref names and the kind it says it is.
    `status` is what the kind allows to be read: a widget's status OBJECT, a RESTAction's status (any JSON value),
    the body of a /list read, None for a refused answer. `why` says why the answer is REFUSED (an unmodelled kind,
    or a disagreement)."""
    kind: str
    status: object = None
    why: str = ""

    @property
    def widget_status(self) -> dict:
        """The one place a widget's status is read: its object for a widget, {} for every other kind (a RESTAction
        has no children and no widgetData; a REFUSED answer is recorded by the walk, never read)."""
        return self.status if self.kind == WIDGET else {}


def classify_answer(doc, path: str | None = None) -> Answer:
    """The kind of one answer. With `path` (the ref it was fetched by) the ref's expectation must agree with the
    answer's own apiVersion / kind; without it only the answer is judged (a site that holds a doc and no ref).
      widget      apiVersion group widgets.templates.krateo.io, a kind, status an OBJECT
      restaction  templates.krateo.io RESTAction: its status is the filter's output, ANY JSON value
                  (a form-options RESTAction answers a list; null when the filter yields nothing); no children
      list        a /list read (not a widget, not a RESTAction): any JSON, no children
    Anything else is REFUSED with the ref's resource/apiVersion/name and the answer's kind."""
    expected = None
    if path is not None:
        expected, why = _expected_kind(path)
        if expected is None:
            return Answer(REFUSED, why=why)
        if expected == LISTING:
            return Answer(LISTING, doc)
    if not isinstance(doc, dict):
        return Answer(REFUSED, why=f"the answer is a JSON {_json_type(doc)}, not an object")
    api, kind = doc.get("apiVersion"), doc.get("kind")
    got = object_kind(api, kind)
    if got is None:
        return Answer(REFUSED, why=f"the answer is {kind!r} of {api!r}, a kind this walk does not model")
    if expected is not None and expected != got:
        return Answer(REFUSED, why=f"the ref names a {expected} but the answer is a {got} ({kind!r} of {api!r})")
    status = doc.get("status")
    if got == WIDGET and not isinstance(status, dict):
        # snowplow's widget resolver writes status only as an object: status.widgetData and status.resourcesRefs,
        # or status.error on failure: every write is maps.SetNestedField(.., "status", <key>), at
        # go/snowplow/internal/resolvers/widgets/resolve.go@fef54c4a:211/245/278/334 (error), :249 (widgetData),
        # :316 (resourcesRefs). Pinned to that commit: a bare line number goes stale.
        # A null or scalar status is off-contract, so it is refused, never read as "no refs"
        who = ""
        if path is not None:
            r = ref_identity(path)
            who = f" (ref {r['apiVersion']}/{r['resource']}/{r['name']})"
        return Answer(REFUSED, why=f"the widget {kind!r}{who} answers a status that is a JSON "
                                   f"{_json_type(status)}, not an object")
    return Answer(got, status)


def is_get_ref(item: dict) -> bool:
    """The verb rule of what the SPA walk follows: a ref with no verb is a GET, and only a GET is fetched (a DELETE / POST / PUT
    ref is an action's target, fired on a click). ONE definition: extract_refs and _allowed_ref_paths use it on a resolved
    widget's status items, and the offline chart check (bench/answer_kinds.py) on the spec's items."""
    return (item.get("verb") or "GET").upper() == "GET"


def extract_refs(doc) -> list[str]:
    """Paths the SPA would fetch next from one resolved widget.

    GET + allowed refs under status.resourcesRefs.items whose path is a
    snowplow /call. A ref already embedded server-side (`rendered`, #72
    inline children) is NOT fetched — the browser does not fetch it either.
    A RESTAction answer (or a refused one) has no widget status, hence no refs.
    """
    items = ((classify_answer(doc).widget_status.get("resourcesRefs") or {})
             .get("items") or [])
    out = []
    for it in items:
        if not isinstance(it, dict):
            continue
        if not is_get_ref(it) or not it.get("allowed"):
            continue
        if it.get("rendered"):
            continue
        p = it.get("path") or ""
        if p.startswith("/call"):
            out.append(p)
    return out


@dataclass
class NavResult:
    user: str
    page: str
    visit: int            # 1 = this user's first visit of this page
    start: float          # epoch seconds
    wall_ms: float
    calls: int
    errors: int
    bytes: int
    slowest_call_ms: float
    sched_lag_ms: float = 0.0
    error_samples: list = field(default_factory=list)


def _allowed_ref_paths(doc) -> dict[str, str]:
    """id -> /call path for every GET + allowed, not-yet-rendered ref."""
    items = ((classify_answer(doc).widget_status.get("resourcesRefs") or {})
             .get("items") or [])
    out = {}
    for it in items:
        if not isinstance(it, dict) or not it.get("id"):
            continue
        if not is_get_ref(it) or not it.get("allowed"):
            continue
        if it.get("rendered"):
            continue
        p = it.get("path") or ""
        if p.startswith("/call"):
            out[it["id"]] = p
    return out


# ─── What the SPA actually fetches (frontend ui/src, read 2026-10-14) ───────
#
# A widget's children are fetched ONLY when a container RENDERS them, i.e. when
# a render slot in widgetData names their resourceRefId and RefChild /
# WidgetRenderer mounts it (components/RefChild/RefChild.tsx:60-64). A
# `resourcesRefs` entry that no slot names is NOT fetched. Slots by kind:
#   Flex/Col/Row/Form/ButtonGroup/Steps/Filters/List/PageHeader/Card body:
#       widgetData.items[].resourceRefId           (Flex.tsx:15, Col.tsx:23,
#       Row.tsx:64, Form.tsx:584, ButtonGroup.tsx:27, Steps.tsx:21,
#       Filters.tsx:54, List.tsx:50, PageHeader.tsx:75, Card.tsx:211)
#   Card: also cover, extraRefId, footer[].resourceRefId (Card.tsx:34-54)
#   Table: dataSource[][].resourceRefId per rendered cell (Table.tsx:168-236)
#   Layout: header, content, footer, sider.resourceRefId, effects[]
#       (Layout.tsx:20-23, 41-47, 74)
#   Tabs: ONLY the active tab — antd mounts an inactive pane on first
#       activation; default = first item (Tabs.tsx:18-45)
# NOT fetched on render:
#   Menu: its items only REGISTER routes (Menu.tsx:35-43); a route's page is
#       fetched when the route is visited (WidgetPage.tsx:41, 90).
#   widgetActions / actions (openDrawer, navigate, rest): on click only
#       (Drawer.tsx:94, Modal.tsx:84 render the target when opened).

_LAYOUT_SLOTS = ("header", "content", "footer")
_NEVER_EAGER_KEYS = ("widgetActions", "actions")


def _collect_ref_ids(node, out: list) -> None:
    if isinstance(node, dict):
        for k, v in node.items():
            if k in _NEVER_EAGER_KEYS:
                continue
            if k in ("resourceRefId", "extraRefId", "cover") and isinstance(v, str):
                out.append(v)
            else:
                _collect_ref_ids(v, out)
    elif isinstance(node, list):
        for v in node:
            _collect_ref_ids(v, out)


def eager_refs(doc) -> list[str]:
    """The /call paths the SPA fetches when it RENDERS this widget."""
    ans = classify_answer(doc)
    if ans.kind != WIDGET:
        return []
    kind = doc.get("kind")
    wd = ans.widget_status.get("widgetData") or {}
    paths = _allowed_ref_paths(doc)
    if kind == "Menu":
        return []
    ids: list[str] = []
    if kind == "Layout":
        ids += [wd.get(k) for k in _LAYOUT_SLOTS if isinstance(wd.get(k), str)]
        sider = wd.get("sider")
        if isinstance(sider, dict) and isinstance(sider.get("resourceRefId"), str):
            ids.append(sider["resourceRefId"])
        ids += [e for e in (wd.get("effects") or []) if isinstance(e, str)]
    elif kind == "Tabs":
        items = wd.get("items") or []
        if items and isinstance(items[0], dict) and items[0].get("resourceRefId"):
            ids.append(items[0]["resourceRefId"])
    else:
        _collect_ref_ids(wd, ids)
    seen, out = set(), []
    for i in ids:
        p = paths.get(i)
        if p and p not in seen:
            seen.add(p)
            out.append(p)
    return out


_TEMPLATE = re.compile(r"\{[^}]+\}")


def _route_slug(path: str) -> str:
    """navModel.ts routeSlug: drop {param} segments + leading '/', '/'→'-'."""
    s = re.sub(r"/?\{[^}]+\}", "", path or "").lstrip("/").replace("/", "-")
    return s or "home"


def menu_routes(menu_doc, frontend_ns: str) -> list[dict]:
    """Routes the sidebar Menu registers, in menu order (navModel.ts:56-78).

    content endpoint: the item's resourceRefId → that ref's path; else the
    convention flexes/page-<slug> in item.namespace or FRONTEND_NAMESPACE.
    An item whose resourceRefId was DENIED is not a visible route (RBAC gate,
    navModel.ts isNavEntryAllowed). Templated paths ({param}) cannot be
    navigated without a value and are returned with templated=True.
    """
    wd = classify_answer(menu_doc).widget_status.get("widgetData") or {}
    paths = _allowed_ref_paths(menu_doc)
    out = []
    items = sorted((i for i in (wd.get("items") or []) if isinstance(i, dict)),
                   key=lambda i: i.get("order", 0))
    for it in items:
        if it.get("type") == "divider" or not it.get("path"):
            continue
        ref = it.get("resourceRefId")
        if ref:
            if ref not in paths:
                continue                       # denied / dangling → not visible
            endpoint = paths[ref]
        else:
            ns = it.get("namespace") if it.get("namespace") is not None else frontend_ns
            endpoint = ("/call?apiVersion=widgets.templates.krateo.io%2Fv1beta1"
                        f"&resource=flexes&name=page-{it.get('page') or _route_slug(it['path'])}"
                        f"&namespace={ns}")
        out.append({"path": it["path"], "endpoint": endpoint,
                    "templated": bool(_TEMPLATE.search(it["path"]))})
    return out


@dataclass
class WalkResult:
    wall_ms: float
    calls: int
    errors: int
    bytes: int
    slowest_ms: float
    samples: list
    statuses: dict
    docs: dict            # path -> parsed doc (only when keep_docs)
    depth: int = 0        # levels of the tree actually fetched (1 = root only)
    # The widgets a viewer would arm: [{"path", "key", "coords"}] for every
    # 200 response that carried the refresh headers (#764).
    armed: list = field(default_factory=list)
    # The answers by kind (classify_answer): {"widget": n, "restaction": n, "list": n}, the refusals ({"path",
    # "ref", "why"}: the ref's resource/apiVersion/name, never an identity) and every RESTAction met
    # ({"resource", "apiVersion", "name"}, once each).
    kinds: dict = field(default_factory=dict)
    refusals: list = field(default_factory=list)
    restactions: list = field(default_factory=list)


def walk(client: HttpClient, token: str, roots: list[str], *,
         pool: concurrent.futures.Executor, children=eager_refs,
         inject: dict | None = None, per_user_parallel: int = 6,
         max_depth: int = 12, max_calls: int = 5000,
         keep_docs: bool = False) -> WalkResult:
    """Fetch like the SPA: level by level (a child is requested only after its
    parent arrived), at most `per_user_parallel` in flight (a browser's
    per-host limit). `children(doc)` decides what a rendered widget fetches;
    `inject[path]` adds requests the app makes once `path` arrived (e.g. the
    Layout's HeaderChrome → header-context, Shell.tsx:26-33)."""
    inject = inject or {}
    seen = set(roots)
    level = list(roots)
    calls = errors = nbytes = 0
    slowest = 0.0
    samples: list[str] = []
    statuses: dict[str, int] = {}
    docs: dict[str, dict] = {}
    armed: list[dict] = []
    kinds: dict[str, int] = {}
    refusals: list[dict] = []
    restactions: dict[str, dict] = {}
    t0 = time.perf_counter()
    depth = 0
    while level and depth <= max_depth and calls < max_calls:
        nxt: list[str] = []
        for i in range(0, len(level), per_user_parallel):
            chunk = level[i:i + per_user_parallel]
            for path, resp in zip(chunk, pool.map(
                    lambda p: client.get(p, token), chunk)):
                calls += 1
                slowest = max(slowest, resp.ms)
                nbytes += len(resp.body)
                key = str(resp.status)
                statuses[key] = statuses.get(key, 0) + 1
                for extra in inject.get(path, ()):
                    if extra not in seen:
                        seen.add(extra)
                        nxt.append(extra)
                if resp.status != 200:
                    errors += 1
                    if len(samples) < 5:
                        samples.append(f"{resp.status} {path[:160]} "
                                       f"{(resp.body or b'')[:240].decode('utf-8', 'replace') or resp.error}")
                    continue
                ref = getattr(resp, "refresh", None)
                if ref:
                    coords = refresh_coords(path, ref[1])
                    if coords is not None:
                        armed.append({"path": path, "key": ref[0], "coords": coords})
                try:
                    doc = json.loads(resp.body or b"null")
                except ValueError:
                    continue
                if keep_docs:
                    docs[path] = doc
                ans = classify_answer(doc, path)
                kinds[ans.kind] = kinds.get(ans.kind, 0) + 1
                if ans.kind == REFUSED:
                    # an answer of a kind this walk does not model is NOT "a leaf": the ref is named and counted as
                    # an error, and the preflight refuses the run on it
                    ident = ref_identity(path)
                    refusals.append({"path": path.split("?", 1)[0], "ref": ident, "why": ans.why})
                    errors += 1
                    if len(samples) < 5:
                        samples.append(f"refused {ident['resource']}/{ident['apiVersion']}/{ident['name']}: {ans.why}")
                    continue
                if ans.kind == RESTACTION:
                    restactions.setdefault(path, ref_identity(path))
                for ref in (children(doc) if ans.kind == WIDGET else ()):
                    if ref not in seen:
                        seen.add(ref)
                        nxt.append(ref)
        level = nxt
        depth += 1
    return WalkResult(round((time.perf_counter() - t0) * 1000, 1), calls, errors,
                      nbytes, round(slowest, 1), samples, statuses, docs, depth, armed,
                      kinds, refusals, sorted(restactions.values(), key=lambda r: (r["resource"], r["name"])))


def walk_closure(client: HttpClient, token: str, root: str, *,
                 pool: concurrent.futures.Executor, per_user_parallel: int = 6,
                 max_depth: int = 8, max_calls: int = 2000) -> WalkResult:
    """The FULL CLOSURE walk's WalkResult (kinds, refusals and the RESTActions met included)."""
    return walk(client, token, [root], pool=pool, children=extract_refs,
                per_user_parallel=per_user_parallel, max_depth=max_depth,
                max_calls=max_calls)


def walk_page(client: HttpClient, token: str, root: str, *,
              pool: concurrent.futures.Executor, per_user_parallel: int = 6,
              max_depth: int = 8, max_calls: int = 2000):
    """The FULL CLOSURE walk: every allowed ref, recursively. NOT a navigation
    (it fetches everything the sidebar menu can reach — 590 calls / 8.4 MB on
    run 6). Kept only for the separately-labelled `full_walk` report metric.
    Returns (wall_ms, calls, errors, bytes, slowest, error_samples)."""
    r = walk_closure(client, token, root, pool=pool, per_user_parallel=per_user_parallel,
                     max_depth=max_depth, max_calls=max_calls)
    return r.wall_ms, r.calls, r.errors, r.bytes, r.slowest_ms, r.samples


@dataclass
class Portal:
    """The portal's boot description, from the frontend's config.json."""
    init: str                     # api.INIT (the app-shell Layout)
    frontend_ns: str = "krateo-system"     # params.FRONTEND_NAMESPACE
    builders_ns: str | None = "krateo-system"   # api.BUILDERS_NAMESPACE

    def header_context(self) -> str:
        """Shell.tsx:28-29 — derived from INIT's namespace."""
        qs = urllib.parse.parse_qs(self.init.split("?", 1)[1] if "?" in self.init else "")
        ns = (qs.get("namespace") or ["krateo-system"])[0]
        return ("/call?resource=flexes&apiVersion=widgets.templates.krateo.io/v1beta1"
                f"&name=header-context&namespace={ns}")

    def builders_list(self) -> str | None:
        """clusterBuilders.ts:4-6,116-122 — one /list read per sign-in."""
        return f"/list?category=builders&ns={self.builders_ns}" if self.builders_ns else None


def first_load(client: HttpClient, token: str, portal: Portal, *,
               pool, per_user_parallel: int = 6) -> tuple[WalkResult, list[dict], WalkResult | None]:
    """(i) First load after sign-in:
      INIT Layout (Shell.tsx:92) + its eager slots; the Layout's header slot
      falls back to HeaderChrome → header-context (Shell.tsx:26-33, Layout.tsx:41);
      the Builders /list read (Shell.tsx:81-85); the sidebar Menu registers
      routes, then `/` redirects to the FIRST route (Menu.tsx:45-50), whose
      content page is fetched with its eager tree (WidgetPage.tsx:41, 90).
    Returns (shell walk, the user's routes, first route's content walk)."""
    roots = [portal.init] + ([portal.builders_list()] if portal.builders_list() else [])
    shell = walk(client, token, roots, pool=pool,
                 inject={portal.init: [portal.header_context()]},
                 per_user_parallel=per_user_parallel, keep_docs=True)
    menu = next((d for d in shell.docs.values()
                 if isinstance(d, dict) and d.get("kind") == "Menu"), None)
    routes = [r for r in menu_routes(menu, portal.frontend_ns) if not r["templated"]]
    content = None
    if routes:
        content = walk(client, token, [routes[0]["endpoint"]], pool=pool,
                       per_user_parallel=per_user_parallel)
    return shell, routes, content


def menu_evidence(client: HttpClient, token: str, shell: WalkResult, routes: list) -> dict:
    """What the sidebar Menu the shell rendered was made of (run 17: "no
    routes" said nothing about why). The Menu /call answers the CR with its
    status resolved: items, resourcesRefs, and status.error when its apiRef
    RESTAction failed (widgets/resolve.go). With no route, ONE more read,
    report-only and not a navigation: the Menu's own spec.apiRef RESTAction,
    as the same identity, for its X-Snowplow-Stage-Outcomes (#904): which
    stage of the per-caller resolve failed, was skipped or did not run."""
    hit = next(((p, d) for p, d in shell.docs.items()
                if isinstance(d, dict) and d.get("kind") == "Menu"), None)
    if hit is None:
        return {"found": False}
    path, doc = hit
    st = classify_answer(doc).widget_status
    wd = st.get("widgetData") or {}
    ref = (doc.get("spec") or {}).get("apiRef") or {}
    out = {"found": True, "path": path, "items": len(wd.get("items") or []),
           "resources_refs": len((st.get("resourcesRefs") or {}).get("items") or []),
           "routes": len(routes), "error": (str(st["error"])[:400] if st.get("error") else None),
           "api_ref": ({"name": ref.get("name"), "namespace": ref.get("namespace")}
                       if ref.get("name") else None)}
    if not routes and out["api_ref"]:
        ra = ("/call?apiVersion=templates.krateo.io%2Fv1&resource=restactions"
              f"&name={ref['name']}&namespace={ref.get('namespace') or ''}")
        r = client.get(ra, token)
        so = parse_stage_outcomes(getattr(r, "stage_outcomes", None))
        out["api_ref_call"] = {"path": ra, "status": r.status, "stage_outcomes": so,
                               "stage_outcomes_header": "absent" if so is None else "present"}
    return out


def menu_reread(client: HttpClient, token: str, menu: dict, routes: list,
                frontend_ns: str) -> dict | None:
    """R1: the same Menu, read again by the same identity after the route
    walk. The sidebar is resolved per caller from what exists NOW (pages,
    their RoleBindings, snowplow's view of both), so a route set that moved
    between two reads seconds apart means the platform was still converging:
    a page CR can be Ready before snowplow has the new bindings and flexes.
    None when there is nothing to compare (no Menu, or no route at all)."""
    if not menu.get("found") or not routes:
        return None
    r = client.get(menu["path"], token)
    try:
        doc = json.loads(r.body or b"null") if r.status == 200 else None
    except ValueError:
        doc = None
    first = {x["path"] for x in routes}
    again = ({x["path"] for x in menu_routes(doc, frontend_ns) if not x["templated"]}
             if isinstance(doc, dict) else None)
    return {"status": r.status, "routes": None if again is None else len(again),
            "added": sorted((again or set()) - first), "removed": sorted(first - (again or set())),
            "same": again == first}


def first_load_failed(shell: WalkResult, routes: list, content: WalkResult | None) -> bool:
    """A first load FAILED (and must be retried) when the user did not get a
    working portal: no routes (no shell / no menu), or any transport failure
    (status 0: refused, reset, timeout) in the shell or the first page. A
    product 5xx inside the page is a finding, not a failed arrival."""
    if not routes:
        return True
    for w in (shell, content):
        if w is not None and w.statuses.get("0"):
            return True
    return False


# ─── Driver ─────────────────────────────────────────────────────────────────


class Driver:
    """Open-loop virtual-user scheduler over the SPA navigation model.

    A user's FIRST navigation is the first load (shell + Builders read +
    redirect to the first menu route). Every later navigation is a ROUTE CLICK:
    only that route's content tree, since the shell stays mounted
    (Shell.tsx:61-69: "only the content swaps on navigation"). Routes come
    from the user's OWN sidebar menu (RBAC-filtered by snowplow). Think time
    is exponential; scheduling lag is recorded.
    """

    def __init__(self, client: HttpClient, tokens: dict[str, str],
                 portal: Portal, *,
                 think_s: float = 60.0, duration_s: float = 1800.0,
                 nav_workers: int = 128, call_workers: int = 512,
                 per_user_parallel: int = 6, seed: int = 606,
                 sink: Callable[[dict], None] | None = None,
                 retry_base_s: float = 5.0, retry_cap_s: float = 120.0,
                 composite_routes: list[str] | None = None,
                 burst_users: list[str] | None = None,
                 burst_at_s: float | None = None,
                 viewers: bool = False,
                 viewer_factory=None,
                 clock: Callable[[], float] = time.time,
                 sleep: Callable[[float], None] = time.sleep):
        self.client = client
        self.tokens = tokens
        self.portal = portal
        # COLD COMPOSITE-PAGE BURST (#710 ruling 3 / #720): a reserved cohort
        # that does NOTHING until burst_at_s, then all of them deep-link to a
        # composite page at the same instant: each one's first-ever load of
        # the shell AND of a nested widget tree.
        self.composite_routes = list(composite_routes or [])
        self.burst_users = [u for u in (burst_users or []) if u in tokens]
        self.burst_at_s = burst_at_s
        self.burst_pending: set[str] = set(self.burst_users)
        if self.burst_users:
            nav_workers = max(nav_workers, len(self.burst_users) + 64)
        self.think_s = think_s
        self.duration_s = duration_s
        self.nav_pool = concurrent.futures.ThreadPoolExecutor(nav_workers)
        self.call_pool = concurrent.futures.ThreadPoolExecutor(call_workers)
        self.per_user_parallel = per_user_parallel
        self.rng = random.Random(seed)
        self.sink = sink or (lambda rec: None)
        self.clock = clock
        self.sleep = sleep
        self.visits: dict[tuple[str, str], int] = {}
        self.routes: dict[str, list[dict]] = {}
        self.busy: set[str] = set()
        self.attempts: dict[str, int] = {}
        self.not_before: dict[str, float] = {}
        self.retry_base_s = retry_base_s
        self.retry_cap_s = retry_cap_s
        self.lock = threading.Lock()
        self.results: list[NavResult] = []
        # #764: each user's tab arms /refreshes over the shell + current page.
        self.shell_armed: dict[str, list] = {}
        self.viewers = None
        if viewers:
            self.viewers = (viewer_factory or ViewerHub)(client, self.call_pool, self.sink,
                                                        clock=clock)

    def _record(self, user, page, kind, started, due, w: WalkResult,
                extra: WalkResult | None = None, routes: int | None = None,
                failed: bool = False, attempt: int | None = None):
        with self.lock:
            if failed:
                visit = 0               # a failed first load is not a visit
            else:
                visit = self.visits.get((user, page), 0) + 1
                self.visits[(user, page)] = visit
        parts = [w] + ([extra] if extra else [])
        res = NavResult(
            user=user, page=page, visit=visit, start=started,
            wall_ms=round(sum(p.wall_ms for p in parts), 1),
            calls=sum(p.calls for p in parts), errors=sum(p.errors for p in parts),
            bytes=sum(p.bytes for p in parts),
            slowest_call_ms=max(p.slowest_ms for p in parts),
            sched_lag_ms=round(max(0.0, started - due) * 1000, 1),
            error_samples=sum((p.samples for p in parts), [])[:5])
        with self.lock:
            self.results.append(res)
        rec = {"kind": "nav", "nav": kind, **asdict(res)}
        if routes is not None:
            rec["routes"] = routes
        if failed:
            rec["first_load_failed"] = True
        if attempt is not None:
            rec["attempt"] = attempt
        self.sink(rec)

    def _nav(self, user: str, due: float) -> None:
        started = self.clock()
        tok = self.tokens[user]
        try:
            if user in self.burst_pending:
                self._composite_first_load(user, tok, started, due)
                return
            if user not in self.routes:
                shell, routes, content = first_load(
                    self.client, tok, self.portal, pool=self.call_pool,
                    per_user_parallel=self.per_user_parallel)
                failed = first_load_failed(shell, routes, content)
                with self.lock:
                    attempt = self.attempts.get(user, 0) + 1
                    self.attempts[user] = attempt
                    if failed:
                        # NOT first-loaded: retry with capped exponential
                        # backoff, so the arrival burst is REPLAYED once
                        # snowplow is back (run 7: users whose first load died
                        # with snowplow never arrived again).
                        self.not_before[user] = self.clock() + min(
                            self.retry_cap_s, self.retry_base_s * (2 ** (attempt - 1)))
                    else:
                        self.routes[user] = routes
                        self.not_before.pop(user, None)
                        self.shell_armed[user] = shell.armed
                if not failed and self.viewers is not None:
                    self.viewers.view(user, tok, shell.armed + (content.armed if content else []))
                page = routes[0]["path"] if routes else "(no-route)"
                self._record(user, page, "first_load", started, due, shell,
                             content, routes=len(routes), failed=failed,
                             attempt=attempt)
                return
            routes = self.routes[user]
            if not routes:
                return
            r = self.rng.choice(routes)
            w = walk(self.client, tok, [r["endpoint"]], pool=self.call_pool,
                     per_user_parallel=self.per_user_parallel)
            if self.viewers is not None:
                self.viewers.view(user, tok, self.shell_armed.get(user, []) + w.armed)
            self._record(user, r["path"], "route", started, due, w)
        finally:
            with self.lock:
                self.busy.discard(user)

    def _composite_first_load(self, user: str, tok: str, started: float, due: float) -> None:
        """Shell + a deep link straight to a composite page (no redirect to
        the first route): the user's first-ever load of a nested tree."""
        portal = self.portal
        roots = [portal.init] + ([portal.builders_list()] if portal.builders_list() else [])
        shell = walk(self.client, tok, roots, pool=self.call_pool,
                     inject={portal.init: [portal.header_context()]},
                     per_user_parallel=self.per_user_parallel, keep_docs=True)
        menu = next((d for d in shell.docs.values()
                     if isinstance(d, dict) and d.get("kind") == "Menu"), None)
        routes = [r for r in menu_routes(menu, portal.frontend_ns) if not r["templated"]]
        by_path = {r["path"]: r for r in routes}
        target = next((by_path[p] for p in self.composite_routes if p in by_path), None)
        content = None
        if target is not None:
            content = walk(self.client, tok, [target["endpoint"]], pool=self.call_pool,
                           per_user_parallel=self.per_user_parallel)
        failed = first_load_failed(shell, routes, content) or target is None
        with self.lock:
            self.burst_pending.discard(user)
            if not failed:
                self.routes[user] = routes          # joins normal navigation
                self.shell_armed[user] = shell.armed
        if not failed and self.viewers is not None:
            self.viewers.view(user, tok, shell.armed + (content.armed if content else []))
        page = target["path"] if target else "(no-composite-route)"
        self._record(user, page, "composite_first_load", started, due, shell, content,
                     routes=len(routes), failed=failed)

    def run(self) -> list[NavResult]:
        t_start = self.clock()
        end = t_start + self.duration_s
        # First loads are spread over one think period so 1000 users do not
        # all arrive at the same instant.
        nxt = {u: t_start + self.rng.uniform(0, self.think_s) for u in self.tokens}
        if self.burst_users and self.burst_at_s is not None:
            for u in self.burst_users:            # all at the SAME instant
                nxt[u] = t_start + self.burst_at_s
        futures = []
        next_dead_sample = t_start
        while True:
            now = self.clock()
            if now >= end:
                break
            for u, t in list(nxt.items()):
                if t > now:
                    continue
                nb = self.not_before.get(u)
                if nb is not None and nb > now:
                    nxt[u] = nb                 # backing off after a failed first load
                    continue
                with self.lock:
                    if u in self.busy:          # a person finishes one navigation first
                        continue
                    self.busy.add(u)
                futures.append(self.nav_pool.submit(self._nav, u, t))
                nxt[u] = t + self.rng.expovariate(1.0 / self.think_s)
            if self.viewers is not None:
                self.viewers.flush_trailing()
                if now >= next_dead_sample:
                    # #817 re-gate: tabs left armed on a key seen to rotate away
                    self.sink({"kind": "viewer_dead", "t": now, **self.viewers.dead_tabs()})
                    next_dead_sample = now + DEAD_TAB_SAMPLE_S
            soonest = min(nxt.values())
            self.sleep(max(0.0, min(0.05, soonest - self.clock())))
        for f in futures:
            f.result()
        if self.viewers is not None:
            self.sink({"kind": "viewer_stats", "t": self.clock(), **self.viewers.close_all()})
        self.nav_pool.shutdown(wait=True)
        self.call_pool.shutdown(wait=True)
        return self.results


# ─── Freshness ──────────────────────────────────────────────────────────────


#: the two spellings a freshness record's `error` takes when the write itself failed (freshness_probe: "mutate
#: failed"; phases.py's probe proof: "mutate_failed")
MUTATE_FAILED_ERRORS = ("mutate failed", "mutate_failed")


def is_mutate_failed(rec: dict) -> bool:
    """#1717: a freshness sample whose write failed: its clock never started (no poll), so it says nothing about
    convergence."""
    return rec.get("error") in MUTATE_FAILED_ERRORS and not rec.get("polls")


def mutate_failed_report(lost: list[dict], total: int) -> dict:
    """One label's lost samples: how many of `total`, by the write's HTTP status and by the failure's class
    (never its message: that can quote a URL)."""
    by_status: dict[str, int] = {}
    by_class: dict[str, int] = {}
    for r in lost:
        st = str(r.get("write_status"))
        by_status[st] = by_status.get(st, 0) + 1
        c = r.get("write_error_class") or "unrecorded"
        by_class[c] = by_class.get(c, 0) + 1
    return {"lost": len(lost), "of": total, "by_write_status": dict(sorted(by_status.items())),
            "by_error_class": dict(sorted(by_class.items())),
            "note": "the write failed, so no freshness clock started; not counted as unconverged"}


def freshness_probe(client: HttpClient, token: str, path: str,
                    mutate: Callable[[str], bool], *, samples: int = 60,
                    poll_ms: int = 100, budget_s: float = 30.0,
                    gap_s: float = 5.0, label: str = "list_dep",
                    sink: Callable[[dict], None] | None = None,
                    healthy: Callable[[], bool] | None = None,
                    pause_poll_s: float = 5.0, max_pause_s: float = 3600.0,
                    push_since: Callable[[float], float | None] | None = None,
                    observe: Callable[["Response"], None] | None = None,
                    viewer: "ProbeViewer | None" = None,
                    deadline: float | None = None,
                    clock: Callable[[], float] = time.time,
                    sleep: Callable[[float], None] = time.sleep) -> list[dict]:
    """Mutate → poll until the marker is visible. One record per sample.

    The clock starts when `mutate` RETURNS (the apiserver has committed the
    write), so the latency is informer → dirty-mark → refresh → serve, not the
    driver's own network hop. A sample that never converges records
    latency_ms=None and converged=False; the verdict fails on it (it is not
    dropped). The poll interval bounds resolution: report it with the result.

    `healthy()` (snowplow /readyz): before each sample the probe PAUSES while
    snowplow is not Ready (a `fresh_pause` record says for how long), and a
    sample during which snowplow stopped being Ready is marked
    valid=False — run 7 recorded 30-second "unconverged" samples against a
    dead snowplow, which measure the outage, not freshness.
    """
    sink = sink or (lambda rec: None)
    healthy = healthy or (lambda: True)
    if viewer is not None and observe is None:
        observe = viewer.observe
    out = []
    for i in range(samples):
        if deadline is not None and clock() >= deadline:
            # The phase's wall-clock share is spent (slow mutates or polls):
            # stop HERE, recorded, so the whole probe stays inside the bound
            # run606's measure wait and the TTL budget are computed from.
            sink({"kind": "fresh_truncated", "label": label, "done": i, "of": samples,
                  "t": clock()})
            break
        if not healthy():
            p0 = clock()
            while not healthy() and clock() - p0 < max_pause_s:
                sleep(pause_poll_s)
            sink({"kind": "fresh_pause", "label": label, "t": p0,
                  "paused_s": round(clock() - p0, 1), "recovered": healthy()})
        marker = f"fresh-{label}-{int(clock() * 1000)}-{i}"
        tw = clock()
        w = mutate(marker)
        if not w.ok:
            rec = {"kind": "fresh", "label": label, "marker": marker,
                   "converged": False, "latency_ms": None, "polls": 0,
                   "error": "mutate failed", "poll_ms": poll_ms, "t": tw,
                   "write_status": w.status, "write_error": w.error,
                   "write_error_class": getattr(w, "error_class", "")}
            out.append(rec)
            sink(rec)
            continue
        t0 = clock()
        polls = 0
        lat = None
        gen0 = viewer.gen if viewer is not None else None
        while clock() - t0 < budget_s:
            polls += 1
            r = client.get(path, token)
            if observe is not None:
                observe(r)                  # the armed viewer follows the cell's key
            if r.status == 200 and marker.encode() in r.body:
                lat = round((clock() - t0) * 1000, 1)
                break
            sleep(poll_ms / 1000.0)
        rec = {"kind": "fresh", "label": label, "marker": marker,
               "converged": lat is not None, "latency_ms": lat,
               "polls": polls, "poll_ms": poll_ms, "t": t0}
        if push_since is not None:
            # #764: the probe's tab is ARMED on its cell; push_ms is mutate →
            # the first `refresh` frame for the cell (what the SPA reacts to).
            tp = push_since(t0)
            rec["armed"] = True
            rec["push_ms"] = (round((tp - t0) * 1000, 1)
                              if tp is not None and tp - t0 <= budget_s else None)
        if viewer is not None:
            # #817 re-gate: which arm this sample ran on, whether a POLL re-armed
            # it meanwhile (a passive tab could not have), and what the
            # never-re-armed control (the passive tab) received.
            rec["arm_gen"] = gen0
            rec["rearmed_during"] = viewer.gen != gen0
            if viewer.control is not None:
                tc = viewer.control_push_since(t0)
                rec["control_push_ms"] = (round((tc - t0) * 1000, 1)
                                          if tc is not None and tc - t0 <= budget_s else None)
        if not healthy():
            rec["valid"] = False
            rec["invalid_reason"] = "snowplow not Ready (/readyz) during the sample"
        out.append(rec)
        sink(rec)
        sleep(gap_s)
    return out


def wait_for_customer_load(client: HttpClient, token: str, *, min_delta: int = 100,
                           poll_s: float = 5.0, max_wait_s: float = 1800.0,
                           clock: Callable[[], float] = time.time,
                           sleep: Callable[[float], None] = time.sleep) -> dict:
    """Block until the load driver's navigations are reaching snowplow.

    The signal is snowplow's own L1 lookup counter (hit + miss) rising by
    `min_delta` from this probe's first reading. It is only a START gate (the
    refresher also adds lookups, #552, so it is never used as a measurement).
    Returns {started, waited_s, delta}; started=False after max_wait_s.

    `token` is the bench's debug reader's (bench/rbac_model.py THE DEBUG READER): snowplow #1365 authorizes
    /debug by RBAC. An HTTP answer that is not 200 (401, 403, 5xx) is a REFUSAL, returned at once with
    `refused` (its status) and `why`: it is not "the load has not started yet", and waiting it out would
    cost the whole max_wait_s for nothing (review of #1471). No HTTP answer at all (status 0) is waited
    out as before: snowplow may be restarting.
    """
    refused: list = []

    def total():
        r = client.get("/debug/vars", token)
        if r.status == 0:
            return None
        if r.status != 200:
            refused.append(r.status)
            return None
        try:
            v = json.loads(r.body)
        except ValueError:
            return None
        s = summarize_vars(v)
        if s["l1_hit"] is None:
            return None
        return s["l1_hit"] + s["l1_miss"]
    t0 = clock()
    base = None
    while clock() - t0 < max_wait_s:
        cur = total()
        if refused:
            return {"started": False, "waited_s": round(clock() - t0, 1), "delta": None, "refused": refused[0],
                    "why": f"/debug/vars answered {refused[0]}: the start gate cannot read snowplow's counters"}
        if cur is not None:
            if base is None:
                base = cur
            elif cur - base >= min_delta:
                return {"started": True, "waited_s": round(clock() - t0, 1),
                        "delta": cur - base}
        sleep(poll_s)
    return {"started": False, "waited_s": round(clock() - t0, 1), "delta": None}


def readyz(client: HttpClient) -> bool:
    return client.get("/readyz", None).status == 200


@dataclass(frozen=True)
class WriteResult:
    """One write to the Kubernetes API (a churn or probe mutate): whether it
    succeeded, the API server's HTTP status when one came back, and — when
    none did, or the write gave up — what failed (#919: run 16's churn
    failures had neither a time nor a code). Never a response body (it can
    name the writer's identity)."""
    ok: bool
    status: int | None = None
    error: str | None = None


class ChurnDriver:
    """`rate` mutations/s over `targets`, round-robin, in a background thread.

    `mutate(target, marker) -> WriteResult`. Records how many it issued and
    how many failed, so the verdict can state the event rate it actually
    achieved, and hands each failed write to `on_failure` as it happens:
    {t (when the write was issued), ms (how long it took), status, error}.
    """

    def __init__(self, targets: list, rate: float,
                 mutate: Callable[[object, str], "WriteResult"], workers: int = 16,
                 on_failure: Callable[[dict], None] | None = None):
        if rate <= 0 or not targets:
            raise ValueError("rate must be > 0 and targets non-empty")
        self.targets = targets
        self.rate = rate
        self.mutate = mutate
        self.on_failure = on_failure
        self.pool = concurrent.futures.ThreadPoolExecutor(workers)
        self.stop_evt = threading.Event()
        self.issued = 0
        self.failed = 0
        self.lock = threading.Lock()
        self.t0 = 0.0
        self.t1 = 0.0
        self.thread = threading.Thread(target=self._loop, daemon=True)

    def _one(self, target, marker):
        t0 = time.time()
        try:
            res = self.mutate(target, marker)
        except Exception as e:  # noqa: BLE001 — a write that raised is a failed write, recorded
            res = WriteResult(False, None, f"{type(e).__name__}: {e}")
        with self.lock:
            self.issued += 1
            if not res.ok:
                self.failed += 1
        # every failure, with or without an HTTP status (a timeout, a refused
        # connection: an API server that does not answer, run 16's case)
        if not res.ok and self.on_failure is not None:
            self.on_failure({"t": round(t0, 3), "ms": round((time.time() - t0) * 1000, 1),
                             "status": res.status, "error": res.error})

    def _loop(self):
        self.t0 = time.time()
        i = 0
        while not self.stop_evt.is_set():
            target = self.targets[i % len(self.targets)]
            self.pool.submit(self._one, target, f"churn-{i}")
            i += 1
            due = self.t0 + i / self.rate
            self.stop_evt.wait(max(0.0, due - time.time()))
        self.t1 = time.time()

    def start(self):
        self.thread.start()
        return self

    def stop(self) -> dict:
        self.stop_evt.set()
        self.thread.join()
        self.pool.shutdown(wait=True)
        span = max(1e-9, self.t1 - self.t0)
        # t0 / t1: the mutation schedule, for the run-14 phase report
        return {"issued": self.issued, "failed": self.failed,
                "t0": round(self.t0, 3), "t1": round(self.t1, 3),
                "target_rate": self.rate,
                "achieved_rate": round((self.issued - self.failed) / span, 2)}


# ─── /debug/vars ────────────────────────────────────────────────────────────


def _sum_l1(lookups) -> tuple[int | None, int | None]:
    if not isinstance(lookups, dict):
        return None, None
    hit = miss = 0
    for cell in lookups.values():
        if isinstance(cell, dict):
            hit += int(cell.get("hit_total", 0))
            miss += int(cell.get("miss_total", 0))
    return hit, miss


def summarize_vars(v: dict) -> dict:
    """Keep the refresh-economics fields of one /debug/vars document.

    Absent keys stay None (never 0): an absent counter is not a zero reading.
    """
    def g(k):
        return v.get(k)

    attr = g("snowplow_deps_dirty_mark_attribution") or {}
    by_class: dict[str, int] = {}
    for b in attr.get("by_bucket") or []:
        if isinstance(b, dict):
            by_class[b.get("class", "?")] = (by_class.get(b.get("class", "?"), 0)
                                             + int(b.get("count", 0)))
    rc = g("snowplow_resolved_cache") or {}
    l1_hit, l1_miss = _sum_l1(g("snowplow_dispatch_l1_lookups"))
    mem = g("memstats") or {}
    return {
        "refresher_enqueue": g("snowplow_refresher_enqueue_total"),
        "refresher_completed": g("snowplow_refresher_completed_total"),
        "refresher_dropped": g("snowplow_refresher_dropped_total"),
        "refresher_failed": g("snowplow_refresher_failed_total"),
        "refresher_queue_depth": g("snowplow_refresher_queue_depth"),
        "dirty_to_fresh_p95_ms": g("snowplow_refresher_dirty_to_fresh_ms_p95"),
        "dirty_to_fresh_max_ms": g("snowplow_refresher_dirty_to_fresh_ms_max"),
        "dirty_to_fresh_samples": g("snowplow_refresher_dirty_to_fresh_samples_total"),
        "marks_by_class": by_class if attr else None,
        "mark_events": attr.get("events_total") if attr else None,
        "marks_unattributed": attr.get("unattributed") if attr else None,
        "cache_entries": rc.get("entries"),
        "cache_bytes": rc.get("bytes"),
        "cache_hit": rc.get("hit_total"),
        "cache_miss": rc.get("miss_total"),
        "l1_hit": l1_hit,
        "l1_miss": l1_miss,
        "prewarm_complete": g("snowplow_prewarm_complete"),
        "heap_inuse": mem.get("HeapInuse"),
        "num_gc": mem.get("NumGC"),
    }


def read_vars(client: HttpClient, token: str) -> dict | None:
    r = client.get("/debug/vars", token)
    if r.status != 200:
        return None
    try:
        return json.loads(r.body)
    except ValueError:
        return None


def _delta(a, b):
    if a is None or b is None:
        return None
    return b - a


def economics(first: dict, last: dict, customer_calls: int) -> dict:
    """Refresh economics over [first, last] (two summarize_vars outputs).

    completions_per_read uses the DRIVER's request count as the denominator.
    """
    completed = _delta(first.get("refresher_completed"),
                       last.get("refresher_completed"))
    enq = _delta(first.get("refresher_enqueue"), last.get("refresher_enqueue"))
    m0 = first.get("marks_by_class") or None
    m1 = last.get("marks_by_class") or None
    marks = list_dep = None
    if m0 is not None and m1 is not None:
        marks = sum(m1.values()) - sum(m0.values())
        list_dep = m1.get("list_dep", 0) - m0.get("list_dep", 0)
    events = _delta(first.get("mark_events"), last.get("mark_events"))
    return {
        "customer_calls": customer_calls,
        "refresher_completed": completed,
        "refresher_enqueued": enq,
        "refresher_dropped": _delta(first.get("refresher_dropped"),
                                    last.get("refresher_dropped")),
        "completions_per_read": (round(completed / customer_calls, 3)
                                 if completed is not None and customer_calls
                                 else None),
        "dirty_marks": marks,
        "list_dep_marks": list_dep,
        "list_dep_share": (round(list_dep / marks, 4)
                           if marks else None),
        "mark_events": events,
        "marks_per_event": (round(marks / events, 2)
                            if marks is not None and events else None),
    }


# ─── Verdict ────────────────────────────────────────────────────────────────


def login_report(curves: list[dict]) -> dict | None:
    """Summary of the adaptive-login records. AUTHN FINDING, not snowplow's:
    each login issues an x509 certificate (CSR) — run 6 measured ~3.2 s per
    login, a user-facing sign-in latency."""
    if not curves:
        return None
    rows = [r for c in curves for r in c.get("curve", [])]
    base = next((r for r in rows if r.get("phase") == "baseline"), {})
    meds = [r["median_ms"] for r in rows if r.get("median_ms") is not None]
    return {"users": sum(c.get("users", 0) for c in curves),
            "failed": sum(c.get("failed", 0) for c in curves),
            "baseline_single_login_ms": base.get("median_ms"),
            "median_login_ms": pct(meds, 50),
            "max_concurrency": max((r.get("concurrency", 1) for r in rows), default=1),
            "total_batch_wall_s": round(sum(r.get("batch_wall_ms") or 0 for r in rows) / 1000, 1),
            "curve": rows,
            "finding": "authn: per-login latency (x509 CSR issued per login) is a user-facing number"}


def restart_check(pods: list[dict] | None) -> dict | None:
    """INVALID when snowplow restarted during the measurement.

    `pods` are `snowplow_pod` records taken before and after measure (restart
    count + lastState per container). None = not provided (unit callers):
    no check. Provided but incomplete = INVALID (unknown is not "no restart").
    """
    if pods is None:
        return None
    before = next((p for p in pods if p.get("phase") == "before"), None)
    after = next((p for p in pods if p.get("phase") == "after"), None)
    if before is None or after is None:
        return {"check": "snowplow.restarts_during_measure", "value": None,
                "bar": "== 0", "result": "FAIL",
                "why": "restart state unknown (missing before/after pod record)"}
    if before.get("pod") is None or after.get("pod") is None:
        # #758: a record with no live pod (none, or only Terminating ones) is
        # unknown on EITHER side — two such records are not "same pod, 0".
        return {"check": "snowplow.restarts_during_measure", "value": None,
                "bar": "== 0", "result": "FAIL",
                "why": "restart state unknown (no live snowplow pod in the "
                       f"{'before' if before.get('pod') is None else 'after'} record)"}
    if after.get("pod") != before.get("pod"):
        return {"check": "snowplow.restarts_during_measure", "value": None,
                "bar": "== 0", "result": "FAIL",
                "why": f"snowplow pod REPLACED during measure: {before.get('pod')} -> {after.get('pod')}"}
    delta = (after.get("restarts") or 0) - (before.get("restarts") or 0)
    if delta > 0:
        ls = (after.get("last_state") or {}).get("terminated") or {}
        return {"check": "snowplow.restarts_during_measure", "value": delta,
                "bar": "== 0", "result": "FAIL",
                "why": f"snowplow restarted {delta}x during measure: last {ls.get('reason')} "
                       f"(exit {ls.get('exitCode')}) at {ls.get('finishedAt')}"}
    return {"check": "snowplow.restarts_during_measure", "value": 0, "bar": "== 0",
            "result": "PASS"}


def pod_record(pod_list: dict, phase: str) -> dict:
    """`kubectl get pods -l <snowplow> -o json` → one `snowplow_pod` record."""
    items = pod_list.get("items") or []
    if not items:
        return {"kind": "snowplow_pod", "phase": phase, "pod": None, "restarts": None,
                "last_state": None, "t": time.time()}
    # The live pod, never a Terminating rollout leftover (deletionTimestamp
    # set): right after the reboot the old ReplicaSet's pod can still sort
    # first, and recording it would read as a replaced pod on another digest.
    live = [p for p in items if not (p.get("metadata") or {}).get("deletionTimestamp")]
    if not live:
        return {"kind": "snowplow_pod", "phase": phase, "pod": None, "restarts": None,
                "last_state": None, "terminating_only": True, "t": time.time()}
    p = live[0]
    cs = ((p.get("status") or {}).get("containerStatuses") or [{}])[0]
    return {"kind": "snowplow_pod", "phase": phase,
            "pod": (p.get("metadata") or {}).get("name"),
            # #1089: which network namespace on the node is snowplow's (bench/netpath.py)
            "uid": (p.get("metadata") or {}).get("uid"),
            "restarts": cs.get("restartCount", 0),
            "ready": cs.get("ready"),
            "last_state": cs.get("lastState") or {},
            "limits": (((p.get("spec") or {}).get("containers") or [{}])[0]
                       .get("resources") or {}).get("limits"),
            "image_id": cs.get("imageID"),
            "digest": image_digest_of(cs.get("imageID")),
            # #922 F3: the pod's boot — created, its container started, Ready
            "created_at": _ts((p.get("metadata") or {}).get("creationTimestamp")),
            "started_at": _ts(((cs.get("state") or {}).get("running") or {}).get("startedAt")),
            "ready_at": _ts(next((c.get("lastTransitionTime") for c in (p.get("status") or {}).get("conditions") or []
                                  if c.get("type") == "Ready" and c.get("status") == "True"), None)),
            "t": time.time()}


def _termination(state: dict | None) -> dict | None:
    t = (state or {}).get("terminated")
    if not t:
        return None
    return {"reason": t.get("reason"), "exit_code": t.get("exitCode"),
            "finished_at": t.get("finishedAt")}


def job_pod_records(pod_list: dict, job: str) -> list[dict]:
    """`kubectl get pods -l job-name=<job> -o json` → one `job_pod` record per
    pod: phase, readiness and how each container ended (#817 review: a driver
    pod's death must reach verdict.json with its reason, not only run.log)."""
    items = pod_list.get("items") or []
    if not items:
        # A deployed Job with no pod at collect: recorded, so it cannot be silent.
        return [{"kind": "job_pod", "job": job, "t": time.time(), "pod": None,
                 "missing": True}]
    out = []
    for p in items:
        st = p.get("status") or {}
        sched = next((c for c in st.get("conditions") or []
                      if c.get("type") == "PodScheduled" and c.get("status") != "True"), None)
        out.append({"kind": "job_pod", "job": job, "t": time.time(),
                    "pod": (p.get("metadata") or {}).get("name"),
                    "phase": st.get("phase"),
                    # pod-level reason (Evicted, ...) and why it never scheduled;
                    # reasons are enum-like, the free-text messages are not kept
                    "reason": st.get("reason"),
                    "unscheduled": (sched or {}).get("reason") if sched else None,
                    "containers": [{"name": cs.get("name"), "ready": cs.get("ready"),
                                    "restarts": cs.get("restartCount", 0),
                                    "terminated": _termination(cs.get("state")),
                                    "last_terminated": _termination(cs.get("lastState"))}
                                   for cs in st.get("containerStatuses") or []]})
    return out


# A driver pod that never starts (#834 review): a native sidecar whose
# startupProbe never passes is restarted forever and holds its pod in Init
# (phase Pending, not Failed), as does a pod no node takes. The driver wait
# fails on it at once, with the reason, instead of at MEASURE_WAIT_S.
#   DRIVER_PENDING_S  a pod still Pending this long after it was created.
#                     Run 11's k6 login initContainer took ~70 s for 1,000
#                     users (driver-k6load-lj2bw.log); image pulls on a new
#                     node add a few minutes.
#   DRIVER_INIT_RESTARTS  an init container (the sidecar) restarted this
#                     often while the pod is still Pending: each restart is a
#                     startup that failed for its whole probe budget.
DRIVER_PENDING_S = 600
DRIVER_INIT_RESTARTS = 2


def _ts(s: str | None) -> float | None:
    try:
        return calendar.timegm(time.strptime(s, "%Y-%m-%dT%H:%M:%SZ")) if s else None
    except ValueError:
        return None


def driver_pod_stuck(pod_list: dict, now: float, *, pending_s: float = DRIVER_PENDING_S,
                     init_restarts: int = DRIVER_INIT_RESTARTS) -> str | None:
    """Why a driver Job's pod will not start, or None. Reasons only (enum-like
    states and counts), never a container's message."""
    for p in pod_list.get("items") or []:
        st = p.get("status") or {}
        if st.get("phase") != "Pending":
            continue
        name = (p.get("metadata") or {}).get("name")
        for cs in st.get("initContainerStatuses") or []:
            n = cs.get("restartCount", 0)
            if n >= init_restarts:
                last = _termination(cs.get("lastState"))
                return (f"pod {name} is still Pending and its init container {cs.get('name')} "
                        f"restarted {n} times" + (f" (last: {last['reason']}, exit "
                                                  f"{last['exit_code']})" if last else "")
                        + ": a sidecar whose startupProbe never passes, or a crashing init step")
        created = _ts((p.get("metadata") or {}).get("creationTimestamp"))
        if created is not None and now - created >= pending_s:
            sched = unscheduled(p)
            waiting = _waiting(st)
            return (f"pod {name} is still Pending {int(now - created)} s after it was created"
                    + (f" (unscheduled: {sched})" if sched else "")
                    + (f" (waiting: {', '.join(waiting)})" if waiting else ""))
    return None


def unscheduled(pod: dict) -> str | None:
    """Why the scheduler has not placed the pod, in its own words: its PodScheduled condition's
    reason and message (the message is the scheduler's FailedScheduling text: "0/5 nodes are
    available: 1 Insufficient memory, ..."; node counts and predicates, nothing of the pod's
    program). None once scheduled, or before the scheduler said anything."""
    c = next((c for c in (pod.get("status") or {}).get("conditions") or []
              if c.get("type") == "PodScheduled" and c.get("status") != "True"), None)
    if c is None:
        return None
    return ": ".join(x for x in (c.get("reason") or "not scheduled", (c.get("message") or "").strip()) if x)


def _waiting(st: dict) -> list[str]:
    """Each waiting container's name and reason (ImagePullBackOff, PodInitializing, ...): reasons only,
    never a container's message (it can echo the program's output)."""
    return [f"{cs.get('name')} {((cs.get('state') or {}).get('waiting') or {}).get('reason')}"
            for cs in (st.get("initContainerStatuses") or []) + (st.get("containerStatuses") or [])
            if (cs.get("state") or {}).get("waiting")]


def pod_why(pod_list: dict | None, job: str) -> str:
    """Where a Job's pod stands, as the API server says it, for a failure line: never empty. Per pod
    its phase, the scheduler's own reason when it is not scheduled (unscheduled), each waiting
    container's reason, the pod's own reason (Evicted, ...). No pod at all, or a listing that holds
    none, is said as such."""
    if not isinstance(pod_list, dict) or not isinstance(pod_list.get("items"), list):
        return f"the pods of job {job} could not be read (no pod listing): where its pod stands is unknown"
    if not pod_list["items"]:
        return f"job {job} has no pod (the Job controller created none, or it was deleted)"
    out = []
    for p in pod_list["items"]:
        st = p.get("status") or {}
        sched, waiting = unscheduled(p), _waiting(st)
        out.append(f"pod {(p.get('metadata') or {}).get('name')} {st.get('phase') or 'with no phase'}"
                   + (f" ({st['reason']})" if st.get("reason") else "")
                   + (f", not scheduled: {sched}" if sched else "")
                   + (f", waiting: {', '.join(waiting)}" if waiting else "")
                   + ("" if sched or waiting or (p.get("spec") or {}).get("nodeName")
                      else ", the scheduler has not said why yet"))
    return "; ".join(out)


def job_pod_checks(recs: list[dict]) -> list[dict]:
    """A validity check per in-cluster Job pod: one whose container died
    (non-zero exit, a restart, phase Failed) makes the run INVALID, and the
    verdict says how it died. A pod still lingering for collect is a PASS."""
    out = []
    for r in recs:
        why = []
        if r.get("unreadable"):
            out.append({"check": f"{r.get('job')}.pod", "value": None,
                        "bar": "the deployed Job's pods readable at collect", "result": "FAIL",
                        "why": f"{r.get('job')} pod state unreadable at collect ({r.get('why')}): how it "
                               f"ended is unknown — not that it never started"})
            continue
        if r.get("missing"):
            out.append({"check": f"{r.get('job')}.pod", "value": None,
                        "bar": "the deployed Job has a pod at collect", "result": "FAIL",
                        "why": f"no {r.get('job')} pod at collect: it never started, "
                               f"or it was deleted"})
            continue
        if r.get("phase") == "Failed":
            why.append("the pod Failed" + (f" ({r['reason']})" if r.get("reason") else ""))
        elif r.get("phase") in ("Pending", "Unknown"):
            why.append(f"the pod is {r['phase']} at collect"
                       + (f" ({r['unscheduled']})" if r.get("unscheduled") else "")
                       + (f" ({r['reason']})" if r.get("reason") else "")
                       + ": it did not run, or its node is unreachable")
        for c in r.get("containers") or []:
            for label, t in (("terminated", c.get("terminated")),
                             ("earlier run terminated", c.get("last_terminated"))):
                if t and t.get("exit_code") not in (0, None):
                    why.append(f"container {c.get('name')} {label}: {t.get('reason')} "
                               f"(exit {t.get('exit_code')}) at {t.get('finished_at')}")
            if c.get("restarts"):
                why.append(f"container {c.get('name')} restarted {c['restarts']}x")
        out.append({"check": f"{r.get('job')}.pod[{r.get('pod')}]",
                    "value": {"phase": r.get("phase"),
                              "containers": r.get("containers")},
                    "bar": "ran; no container death or restart",
                    "result": "FAIL" if why else "PASS",
                    **({"why": "; ".join(why)} if why else {})})
    return out


# ─── image digest gate (run 8: a pod on any other digest makes the run VOID) ─

DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}$")


def image_digest_of(image_id: str | None) -> str | None:
    """`ghcr.io/x/snowplow@sha256:<hex>` (or `docker-pullable://…@sha256:…`)
    → `sha256:<hex>`; None when the status carries no pulled digest."""
    if not image_id:
        return None
    tail = str(image_id).rsplit("@", 1)[-1]
    return tail if DIGEST_RE.match(tail) else None


def image_digest_gate(pod_list: dict, expected: str, require_settled: bool = False,
                      kind: str = "image_digest", what: str = "snowplow") -> dict:
    """`kubectl get pods -l <snowplow> -o json` → one `image_digest` record.

    `kind` / `what`: the record's kind and the component its messages name;
    the frontend's gate (FRONTEND_TAG, run 26) is the same gate over the
    frontend's pods, recorded as `frontend_image_digest`, so the snowplow
    check never reads it.

    MATCH only when the expected digest is well formed, at least one live
    snowplow pod exists, and EVERY container status of EVERY live pod reports
    exactly that digest (read from status.containerStatuses[].imageID — what
    the kubelet pulled, not the tag the spec asked for). Anything else —
    a different digest, an empty imageID, no pods — is VOID. Pods already
    terminating (deletionTimestamp set: the rollout's leftovers) are recorded
    but not judged.
    """
    rec = {"kind": kind, "expected": expected, "t": time.time(),
           "pods": [], "result": "VOID", "why": None}
    if not DIGEST_RE.match(expected or ""):
        rec["why"] = "expected digest is not sha256:<64 hex>"
        return rec
    live = 0
    bad = []
    for p in pod_list.get("items") or []:
        meta = p.get("metadata") or {}
        terminating = bool(meta.get("deletionTimestamp"))
        statuses = (p.get("status") or {}).get("containerStatuses") or []
        if not terminating:
            live += 1
            if not statuses:
                bad.append(f"{meta.get('name')}: no container status")
        for cs in statuses:
            d = image_digest_of(cs.get("imageID"))
            row = {"pod": meta.get("name"), "container": cs.get("name"),
                   "image": cs.get("image"), "image_id": cs.get("imageID"),
                   "digest": d, "terminating": terminating, "match": d == expected}
            rec["pods"].append(row)
            if not terminating and d != expected:
                bad.append(f"{meta.get('name')}/{cs.get('name')}: {d or 'no digest'}")
    leftovers = sorted({r["pod"] for r in rec["pods"] if r["terminating"]})
    rec["terminating"] = leftovers
    if live == 0:
        rec["why"] = f"no live {what} pod"
    elif bad:
        rec["why"] = "digest mismatch: " + "; ".join(bad)
    elif leftovers and require_settled:
        # Not a verdict yet: the old ReplicaSet's pod is still Terminating
        # (`rollout status` returns before it is gone). run606 waits, bounded.
        rec["result"] = "UNSETTLED"
        rec["why"] = "still Terminating: " + ", ".join(leftovers)
    else:
        rec["result"] = "MATCH"
    return rec


def digest_check(expected: str | None, gates: list[dict],
                 pods: list[dict] | None, kind: str = "image_digest", what: str = "snowplow") -> dict | None:
    """Validity check over the gate record(s) and the before/after pod records.
    None when no digest is expected (unit callers). `kind` / `what`: as
    image_digest_gate's (the frontend's: `frontend_image_digest`, no pod records)."""
    if not expected:
        return None
    c = {"check": f"{what}.image_digest", "bar": f"== {expected}"}
    seen = [g for g in gates if g.get("kind") == kind]
    if not seen:
        return dict(c, value=None, result="FAIL",
                    why="VOID: no image-digest gate record (the gate did not run)")
    if any(g.get("result") != "MATCH" or g.get("expected") != expected for g in seen):
        bad = next(g for g in seen if g.get("result") != "MATCH" or g.get("expected") != expected)
        return dict(c, value=[r.get("digest") for r in bad.get("pods") or []], result="FAIL",
                    why=f"VOID: {bad.get('why') or 'gate expected a different digest'}")
    for pr in pods or []:
        if pr.get("pod") is not None and pr.get("digest") != expected:
            return dict(c, value=pr.get("digest"), result="FAIL",
                        why=f"VOID: {what} pod ({pr.get('phase')}) runs {pr.get('digest')}")
    return dict(c, value=expected, result="PASS")


def frontend_image_report(tag: str | None, expected: str | None, gates: list[dict]) -> dict | None:
    """The run's frontend image when the run overrode it (FRONTEND_TAG +
    EXPECTED_FRONTEND_DIGEST, run 26): the tag rendered into
    componentValues.frontend.image.tag, the digest expected, the digests the
    last gate read off the live frontend pods, and every gate record. None when
    the run did not override it (the installer's pin ran, as before)."""
    if not tag and not expected:
        return None
    seen = [g for g in gates if g.get("kind") == "frontend_image_digest"]
    last = seen[-1] if seen else {}
    observed = sorted({r.get("digest") or "no digest" for r in last.get("pods") or [] if not r.get("terminating")})
    return {"override_tag": tag, "expected": expected, "observed": observed or None,
            "result": last.get("result"), "gate": seen or None}


def memory_report(mem: list[dict]) -> dict | None:
    """Summary of the memwatch trajectory (metadata only)."""
    rows = [m for m in mem if m.get("kind") == "mem" and m.get("heap_inuse_mb") is not None]
    if not rows:
        return None
    heap = [m["heap_inuse_mb"] for m in rows]
    sysm = [m.get("sys_mb") for m in rows if m.get("sys_mb") is not None]
    first_ready = next((m for m in rows if m.get("readyz") == 200), None)
    return {"samples": len(rows),
            "heap_inuse_mb_at_first_ready": (first_ready or {}).get("heap_inuse_mb"),
            "heap_inuse_mb_max": max(heap), "sys_mb_max": max(sysm) if sysm else None,
            "not_ready_samples": sum(1 for m in mem if m.get("kind") == "mem" and m.get("readyz") != 200),
            "heap_profiles": [m.get("profile") for m in mem if m.get("kind") == "heap_profile"]}


# ─── CPU profiles, GC and scheduler (run 12) ───────────────────────────────
#
# Report-only, with one validity bar: the storm window's profiles are the
# reason the profiler exists, so a run whose storm window they do not cover
# is INVALID. `cpu_storm_min_coverage` allows ~2 of the 20 planned 30 s
# profiles to be lost (a failed request, a restart's gap).
CPU_STORM_MIN_COVERAGE = 0.9


def _merged(iv: list[tuple[float, float]], gap: float = 0.0) -> list[tuple[float, float]]:
    out: list[list[float]] = []
    for a, b in sorted(iv):
        if out and a <= out[-1][1] + gap:
            out[-1][1] = max(out[-1][1], b)
        else:
            out.append([a, b])
    return [(a, b) for a, b in out]


def _covered(iv: list[tuple[float, float]], a: float, b: float) -> float:
    return sum(max(0.0, min(y, b) - max(x, a)) for x, y in _merged(iv))


def cpu_profile_windows(mem: list[dict]) -> dict | None:
    """The CPU-profile plan the mem606 stream announced (mem_start cpu_plan),
    the windows it meant (anchored where memwatch anchored them: the first
    load_detected sample, else mem_start) and how much of each the written
    profiles cover. None when the stream announced no plan."""
    start = next((r for r in mem if r.get("kind") == "mem_start" and r.get("cpu_plan")), None)
    if start is None:
        return None
    plan = start["cpu_plan"]
    anchor = next((r["t"] for r in mem if r.get("kind") == "mem" and r.get("load_detected")),
                  start["t"])
    end_t = next((r["t"] for r in mem if r.get("kind") == "mem_end"),
                 max((r.get("t") or 0) for r in mem))
    profs = sorted((r for r in mem if r.get("kind") == "cpu_profile" and r.get("profile")),
                   key=lambda r: r["t_start"])
    # coverage from what each profile recorded itself (its own start and
    # duration); the request interval only for a profile without them
    iv = [((r["prof_start"], r["prof_start"] + r["prof_duration_s"])
           if r.get("prof_start") is not None else (r["t_start"], r["t_end"])) for r in profs]

    def window(a, b):
        b = min(b, end_t)
        span = b - a
        return {"t0": a, "t1": b, "planned_s": round(max(span, 0.0), 1),
                "covered_s": round(_covered(iv, a, b), 1),
                "coverage": round(_covered(iv, a, b) / span, 3) if span > 0 else None}
    burst_at = plan.get("burst_at_s")
    return {"plan": plan, "anchor_t": anchor,
            "anchor_is": ("the load first seen (mem sample load_detected)"
                          if anchor != start["t"] else "mem606's start (no load was seen)"),
            "storm": window(anchor, anchor + plan["storm_s"]),
            "burst": (window(anchor + burst_at - plan["burst_pre_s"],
                             anchor + burst_at + plan["burst_post_s"])
                      if burst_at is not None else None),
            "profiles": [{"profile": r["profile"], "window": r["window"],
                          "t_start": a, "t_end": b} for r, (a, b) in zip(profs, iv)],
            # requests that took > profile_s + 5 s (queued or slow transfer)
            "slow_requests": sum(1 for r in profs if r.get("slow_request")),
            "failed": [{"window": r.get("window"), "t_start": r.get("t_start"),
                        "error": r.get("error")}
                       for r in mem if r.get("kind") == "cpu_profile" and not r.get("profile")]}


PROFILING_KEPT_OUT = "kept_out_of_gated_phases"
PROFILING_IN_GATED = "profiled_gated_phases"
PROFILING_LEGACY = "legacy_plan_profiled_gated_phases"


def profiling_policy(win: dict | None) -> str | None:
    """#1717: what the plan said about the gated phases (storm, churn, steady): kept out (the bench's choice:
    profiles only inside the burst window), profiled them (`--cpu-profile-gated`: a profiling run), or, for a plan
    recorded before #1717 (no `profile_gated` key), the old behaviour: back-to-back profiles through the storm
    and periodic ones after it."""
    if win is None:
        return None
    pg = win["plan"].get("profile_gated")
    return PROFILING_LEGACY if pg is None else PROFILING_IN_GATED if pg else PROFILING_KEPT_OUT


def profiled_by_phase(win: dict) -> dict:
    """The seconds the written profiles cover, by gate phase: the storm window, the burst window (the only phase no
    latency gate judges) and everything else (churn and steady, the periodic profiles' share), from what each
    profile recorded itself."""
    iv = [(p["t_start"], p["t_end"]) for p in win["profiles"]]
    total = _covered(iv, float("-inf"), float("inf"))
    storm = _covered(iv, win["storm"]["t0"], win["storm"]["t1"])
    burst = _covered(iv, win["burst"]["t0"], win["burst"]["t1"]) if win.get("burst") else 0.0
    return {"profiles": len(win["profiles"]), "profiled_s": round(total, 1),
            "in_storm_s": round(storm, 1), "in_burst_s": round(burst, 1),
            "in_churn_or_steady_s": round(max(0.0, total - storm - burst), 1)}


def profiling_gate_check(win: dict | None) -> dict | None:
    """#1717 validity: the profiler stayed out of the gated phases, or the run says it did not. None for a plan
    recorded before #1717 (its profiled seconds are reported, profiling_report), PASS for a plan that kept out
    and did, FAIL for one that kept out and profiled a gated phase anyway, and FAIL for a plan that opted in
    (`--cpu-profile-gated`): a run whose gated phases were profiled is a profiling run, not a gate run, and its
    latency gates are not judged."""
    pol = profiling_policy(win)
    if pol is None or pol == PROFILING_LEGACY:
        return None
    by = profiled_by_phase(win)
    gated_s = round(by["in_storm_s"] + by["in_churn_or_steady_s"], 1)
    c = {"check": "mem606.profiling_gated_phases", "value": gated_s, "bar": "== 0 s profiled in storm, churn or steady",
         "profiled_by_phase": by}
    if pol == PROFILING_IN_GATED:
        return dict(c, result="FAIL", why="the plan profiles the gated phases (--cpu-profile-gated): this is a "
                                          "profiling run, its latency gates are not judged")
    if gated_s > 0:
        return dict(c, result="FAIL", why=f"the plan keeps the profiler out of the gated phases, and "
                                          f"{gated_s} s of profile fall in them (storm {by['in_storm_s']} s, churn "
                                          f"or steady {by['in_churn_or_steady_s']} s)")
    return dict(c, result="PASS")


def cpu_storm_check(win: dict | None) -> dict | None:
    if win is None:
        return None
    if profiling_policy(win) == PROFILING_KEPT_OUT:
        return None         # #1717: the plan does not profile the storm, so its coverage is not owed
    cov = win["storm"]["coverage"]
    c = {"check": "mem606.cpu_profiles_storm", "value": cov,
         "bar": f">= {CPU_STORM_MIN_COVERAGE} of the storm window "
                f"({win['storm']['planned_s']} s) covered by CPU profiles"}
    if cov is not None and cov >= CPU_STORM_MIN_COVERAGE:
        return dict(c, result="PASS")
    return dict(c, result="FAIL",
                why=f"the login storm's CPU profiles are missing: {win['storm']['covered_s']} s "
                    f"of {win['storm']['planned_s']} s covered, {len(win['failed'])} profile "
                    f"request(s) failed; they are the reason the profiler runs")


def _lat(ms: list[float]) -> dict | None:
    return ({"n": len(ms), "p50_ms": pct(ms, 50), "p95_ms": pct(ms, 95), "max_ms": max(ms)}
            if ms else None)


def latency_by_profiling(loads: list[tuple[float, float]], win: dict) -> dict:
    """Page loads (start epoch, ms) that started inside a CPU profile vs
    outside one: everywhere, and in the steady part of the run (outside the
    storm and burst windows), where only the periodic profiles fall and the
    load is the same inside and out — the comparison that shows whether
    profiling itself moved latency."""
    iv = _merged([(p["t_start"], p["t_end"]) for p in win["profiles"]])
    busy = [(win["storm"]["t0"] - 1e12, win["storm"]["t1"])] + (
        [(win["burst"]["t0"], win["burst"]["t1"])] if win["burst"] else [])

    def inside(t, ivs):
        return any(a <= t < b for a, b in ivs)
    out = {}
    for name, rows in (("all", loads), ("steady", [x for x in loads if not inside(x[0], busy)])):
        out[name] = {"inside_profile": _lat([ms for t, ms in rows if inside(t, iv)]),
                     "outside_profile": _lat([ms for t, ms in rows if not inside(t, iv)])}
    return out


def _pauses(rows: list[dict]) -> dict | None:
    ps = [p for r in rows for p in (r.get("gc_pauses_ms") or [])]
    return ({"n": len(ps), "p50_ms": pct(ps, 50), "p95_ms": pct(ps, 95),
             "p99_ms": pct(ps, 99), "max_ms": max(ps)} if ps else None)


GC_BUCKET_S = 60


def gc_over_time(rows: list[dict], bucket_s: float = GC_BUCKET_S) -> list[dict]:
    """Per minute of the run: the GC pauses' p95 / max, how many GCs, the
    GC CPU fraction at the minute's last sample (Go's GCCPUFraction is
    cumulative since the process started: its slope is the minute's share),
    heap allocated and the next GC target at their peak."""
    if not rows:
        return []
    t0 = rows[0]["t"]
    buckets: dict[int, list[dict]] = {}
    for r in rows:
        buckets.setdefault(int((r["t"] - t0) // bucket_s), []).append(r)
    out = []
    for k in sorted(buckets):
        b = buckets[k]
        ps = [x for r in b for x in (r.get("gc_pauses_ms") or [])]
        frac = [r["gc_cpu_fraction"] for r in b if r.get("gc_cpu_fraction") is not None]
        heap = [r["heap_alloc_mb"] for r in b if r.get("heap_alloc_mb") is not None]
        nxt = [r["next_gc_mb"] for r in b if r.get("next_gc_mb") is not None]
        out.append({"t": t0 + k * bucket_s, "gcs": len(ps),
                    "pause_p95_ms": pct(ps, 95), "pause_max_ms": max(ps) if ps else None,
                    "gc_cpu_fraction": frac[-1] if frac else None,
                    "heap_alloc_mb_max": max(heap) if heap else None,
                    "next_gc_mb_max": max(nxt) if nxt else None})
    return out


def gc_sched_report(mem: list[dict], win: dict | None) -> dict | None:
    """GC pause distribution, GC CPU share and goroutines from the mem
    samples (each sample carries the pauses since the previous one), by
    window when the profiling plan defines them."""
    rows = [r for r in mem if r.get("kind") == "mem" and "gc_pauses_ms" in r]
    if not rows:
        return None
    phases = {"all": rows}
    if win is not None:
        st, bu = win["storm"], win["burst"]
        phases["storm"] = [r for r in rows if r["t"] < st["t1"]]
        if bu:
            phases["burst"] = [r for r in rows if bu["t0"] <= r["t"] < bu["t1"]]
        phases["steady"] = [r for r in rows if r["t"] >= st["t1"]
                            and not (bu and bu["t0"] <= r["t"] < bu["t1"])]
    gor = {k: [r["goroutines"] for r in v if r.get("goroutines") is not None]
           for k, v in phases.items()}
    frac = [r["gc_cpu_fraction"] for r in rows if r.get("gc_cpu_fraction") is not None]
    sched = [r["sched_latencies"] for r in rows if r.get("sched_latencies") is not None]
    return {"gc_pauses": {k: _pauses(v) for k, v in phases.items()},
            "gc_pauses_lost": sum(int(r.get("gc_pauses_lost") or 0) for r in rows),
            "gc_cpu_fraction_last": frac[-1] if frac else None,
            "over_time": gc_over_time(rows),
            "goroutines": {k: ({"p50": pct(v, 50), "max": max(v)} if v else None)
                           for k, v in gor.items()},
            "sched_latencies": (sched[-1] if sched else
                                f"not exposed: no {SCHED_LATENCY_KEY} expvar on snowplow's "
                                f"/debug/vars")}


# What a CPU profile costs snowplow, measured on kind (2026-10-22, snowplow
# 1.12.52, CPU limit 2): a fixed open-loop load (authenticated /debug/vars,
# 2000 req/s, ~0.36 cores) with and without one 30 s profile in flight, 10
# ABBA pairs per arm. Two clean arms; a third ran beside an unrelated busy
# process and is not counted. Reported with every verdict; the run's own
# inside / outside comparison is report.profiling.latency.
CPU_PROFILE_OVERHEAD_KIND = {
    "measured": "2026-10-22, kind, snowplow 1.12.52, 2000 req/s /debug/vars, 10 ABBA pairs x 2 arms",
    "cpu_overhead_pct_mean_by_arm": [0.67, -1.8],
    "cpu_overhead_pct_median_pair_by_arm": [0.93, -0.87],
    "per_pair_noise_pct": "-8.8 .. +9.1",
    "request_p95_ms": {"no_profile": [0.61, 0.63], "profiling": [0.62, 0.60]},
    "request_p99_ms": {"no_profile": [2.41, 4.62], "profiling": [7.4, 3.62]},
    "reading": "below the measurement's resolution (|mean| < 2 % at ~0.36 cores); "
               "p95 unchanged, p99 mixed",
}


# ─── #765 option B shadow and content fills (run 14, report only) ──────────
#
# snowplow_deps_list_narrow (cache/deps_expvar.go:80-84, ListNarrowExpvar in
# deps_list_interest.go): would_avoid_total (list_dep marks B would skip),
# would_change_total (audited skips whose result DID change), audit
# {identical, changed, no_prior, unaudited}, list_dep_marks_total (B's own
# denominator). All cumulative: a phase's value is the sum of the deltas of
# the sample pairs that END inside it, so phases need not be contiguous.
#
# A snowplow restart is decided once per sample PAIR (#855 gate): Go's
# memstats NumGC (counted from the process start) went down, or any counter
# the report reads did. Then every counter of the later sample is taken as
# is — what it counted since the restart — whether or not it had already
# grown past its old value (run 13: 11 of 55 per-GVR series had, 13 fills a
# per-series test missed). `restarts` counts those pairs. No gate reads any of it.
LIST_NARROW_KEY = "snowplow_deps_list_narrow"
DIRTY_MARK_KEY = "snowplow_deps_dirty_mark_attribution"
CONTENT_FILL_GVR_KEY = "snowplow_apistage_content_fill_by_gvr"
CONTENT_FILL_BUCKET_S = 60
# verdict.json carries the GVRs with the most fill bytes; the rest is
# "(other)" (run 13: 44 GVRs x 68 minutes would add 196 KB)
CONTENT_FILL_TOP_GVRS = 10
OTHER_GVRS = "(other)"


def _list_dep_marks(attr) -> int | None:
    """All list_dep marks in one dirty-mark attribution sample."""
    if not isinstance(attr, dict):
        return None
    return sum(int(b.get("count") or 0) for b in attr.get("by_bucket") or []
               if isinstance(b, dict) and b.get("class") == "list_dep")


def _narrow_counters(m: dict) -> dict | None:
    """The cumulative counters list_narrow_report reads from one mem sample."""
    v = (m.get("extra") or {}).get(LIST_NARROW_KEY)
    if not isinstance(v, dict):
        return None
    audit = v.get("audit") if isinstance(v.get("audit"), dict) else {}
    return {"would_avoid": _num(v.get("would_avoid_total")),
            "would_change": _num(v.get("would_change_total")),
            "identical_audits": _num(audit.get("identical")),
            "list_narrow_list_dep_marks": _num(v.get("list_dep_marks_total")),
            "list_dep_marks": _list_dep_marks((m.get("extra") or {}).get(DIRTY_MARK_KEY))}


def _restarted(a: dict, b: dict, ca: dict, cb: dict) -> bool:
    """Did snowplow restart between samples a and b? (see the block comment)"""
    ga, gb = _num(a.get("num_gc")), _num(b.get("num_gc"))
    if ga is not None and gb is not None and gb < ga:
        return True
    return any(ca.get(k) is not None and cb.get(k) is not None and cb[k] < ca[k] for k in cb)


def _deltas(a: dict, b: dict, ca: dict, cb: dict) -> tuple[dict, bool]:
    """Per-counter deltas over one pair, and whether it spans a restart."""
    r = _restarted(a, b, ca, cb)
    return ({k: (cb[k] if r else cb[k] - ca[k]) if cb[k] is not None and (r or ca.get(k) is not None)
             else None for k in cb}, r)


def churn_windows(fresh: list[dict] | None) -> list[tuple[str, float, float, float | None]]:
    """fresh606's mutation schedule: one (label, t0, t1, target_rate) per
    churn phase (fresh_phases: modes outer, rates inner; a phase's churn runs
    while its probe does). From the churn record's own t0/t1 (ChurnDriver,
    from run 14), else from the phase's probe samples (first start, t -
    latency, to the last) — run 13's records carry no times."""
    fr = [f for f in fresh or [] if f.get("kind") == "fresh" and f.get("t") is not None]
    out = []
    for c in (f for f in fresh or [] if f.get("kind") == "churn"):
        label = c.get("label")
        if c.get("t0") is not None and c.get("t1") is not None:
            t0, t1 = c["t0"], c["t1"]
        else:
            ss = [f for f in fr if f.get("label") == label]
            if not ss:
                continue
            t0 = min(f["t"] - (f.get("latency_ms") or 0) / 1000 for f in ss)
            t1 = max(f["t"] for f in ss)
        out.append((label, t0, t1, c.get("target_rate")))
    return out


def run_phases(mem: list[dict], fresh: list[dict] | None) -> list[tuple[str, float, float]]:
    """Time windows by phase, in PRECEDENCE order (the first that holds a
    time wins): storm and burst from the CPU-profile plan's windows
    (cpu_profile_windows), then each fresh606 churn phase as "churn:<label>"
    (churn_windows, the mutation schedule). Anything else is "steady": no
    storm, no burst, no churn. fresh606 churns for its whole run (run 13:
    1/s from 30 s, through the storm, to 4,610 s), so most post-storm time is
    a churn phase."""
    win = cpu_profile_windows(mem)
    out = []
    if win is not None:
        out.append(("storm", float("-inf"), win["storm"]["t1"]))
        if win.get("burst"):
            out.append(("burst", win["burst"]["t0"], win["burst"]["t1"]))
    out += [(f"churn:{label}", t0, t1) for label, t0, t1, _ in churn_windows(fresh)]
    return out


def _phase_of(t: float, phases: list[tuple[str, float, float]]) -> str:
    for name, t0, t1 in phases:
        if t0 <= t < t1:
            return name
    return "steady"


LIST_NARROW_ABSENT = "absent_in_all_samples"


def list_narrow_report(mem: list[dict], fresh: list[dict] | None = None) -> dict:
    """#765 B's shadow, per phase (run_phases; "churn" sums the churn
    phases): would_avoid, would_change, identical audits, and the would-avoid
    share of all list_dep marks (the dirty-mark attribution's list_dep, the
    same per-sample cadence) and of B's own list_dep denominator.

    `status`: "present", or — when no mem sample carried the key (an image
    without it, or mem606 not capturing it) — LIST_NARROW_ABSENT, so an empty
    report reads as MISSING, never as zero (evaluate adds a report warning)."""
    rows = sorted((m for m in mem if m.get("kind") == "mem" and _narrow_counters(m) is not None),
                  key=lambda m: m.get("t") or 0)
    if not rows:
        return {"status": LIST_NARROW_ABSENT,
                "mem_samples": sum(1 for m in mem if m.get("kind") == "mem"),
                "note": f"no mem sample carried {LIST_NARROW_KEY}: the shadow is MISSING "
                        f"(an image without it, or mem606 not capturing it), not zero"}
    phases = run_phases(mem, fresh)
    keys = ("would_avoid", "would_change", "identical_audits", "list_narrow_list_dep_marks",
            "list_dep_marks")
    tot: dict[str, dict] = {}
    restarts = 0
    for a, b in itertools.pairwise(rows):
        d, r = _deltas(a, b, _narrow_counters(a), _narrow_counters(b))
        restarts += r
        bucket = tot.setdefault(_phase_of(b["t"], phases), dict.fromkeys(keys, 0) | {"pairs": 0})
        bucket["pairs"] += 1
        for k, v in d.items():
            if v is not None:
                bucket[k] += v

    def share(n, den):
        return round(n / den, 4) if den else None

    def summed(names):
        s = dict.fromkeys(keys, 0) | {"pairs": 0}
        for n in names:
            for k in s:
                s[k] += tot.get(n, {}).get(k, 0)
        return s
    order = [n for n, _, _ in phases] + ["steady"]
    by_phase = {n: tot[n] for n in order if n in tot}
    churn = [n for n in tot if n.startswith("churn:")]
    if churn:
        by_phase["churn"] = summed(churn)
    by_phase["all"] = summed(list(tot))
    for b in by_phase.values():
        b["would_avoid_share_of_list_dep_marks"] = share(b["would_avoid"], b["list_dep_marks"])
        b["would_avoid_share_of_list_narrow_marks"] = share(b["would_avoid"],
                                                             b["list_narrow_list_dep_marks"])
    last = rows[-1]["extra"][LIST_NARROW_KEY]
    return {"status": "present", "by_phase": by_phase,
            "phase_windows": [{"phase": n, "t0": None if t0 == float("-inf") else t0, "t1": t1}
                              for n, t0, t1 in phases],
            "churn_rates": {f"churn:{label}": rate for label, _, _, rate in churn_windows(fresh)},
            "samples": len(rows), "restarts": restarts,
            "gate_last": last.get("gate") if isinstance(last, dict) else None,
            "note": ("report only: no gate reads it (#765 option B is a shadow). Phases in "
                     "precedence order; steady = no storm, burst or fresh606 churn")}


def _fill_counters(m: dict) -> dict:
    g = (m.get("extra") or {}).get(CONTENT_FILL_GVR_KEY) or {}
    out = {}
    for gvr, v in g.items():
        if isinstance(v, dict):
            out[(gvr, "fills")] = _num(v.get("fills"))
            out[(gvr, "bytes")] = _num(v.get("bytes"))
    return out


def content_fill_report(mem: list[dict], bucket_s: float = CONTENT_FILL_BUCKET_S,
                        top: int = CONTENT_FILL_TOP_GVRS) -> dict | None:
    """Per minute of the run, per GVR: content fills and their bytes (the
    bytes the admission gate charges), from the cumulative
    snowplow_apistage_content_fill_by_gvr; the `top` GVRs by total bytes by
    name, the rest summed as "(other)". A minute lists only GVRs that filled.
    Report only."""
    rows = sorted((m for m in mem if m.get("kind") == "mem"
                   and isinstance((m.get("extra") or {}).get(CONTENT_FILL_GVR_KEY), dict)),
                  key=lambda m: m.get("t") or 0)
    if not rows:
        return None
    t0 = rows[0]["t"]
    raw: dict[int, dict] = {}
    restarts = 0
    for a, b in itertools.pairwise(rows):
        ca, cb = _fill_counters(a), _fill_counters(b)
        d, r = _deltas(a, b, {k: ca.get(k, 0) for k in cb}, cb)
        restarts += r
        for (gvr, what), v in d.items():
            if v:
                m = raw.setdefault(int((b["t"] - t0) // bucket_s), {})
                m.setdefault(gvr, {"fills": 0, "bytes": 0})[what] += v
    total: dict[str, dict] = {}
    for m in raw.values():
        for gvr, v in m.items():
            t = total.setdefault(gvr, {"fills": 0, "bytes": 0})
            t["fills"] += v["fills"]
            t["bytes"] += v["bytes"]
    named = [g for g, _ in sorted(total.items(), key=lambda kv: -kv[1]["bytes"])[:top]]

    def capped(by_gvr):
        out = {g: by_gvr[g] for g in named if g in by_gvr}
        rest = [v for g, v in by_gvr.items() if g not in out]
        if rest:
            out[OTHER_GVRS] = {"fills": sum(v["fills"] for v in rest),
                               "bytes": sum(v["bytes"] for v in rest), "gvrs": len(rest)}
        return out
    return {"bucket_s": bucket_s, "t0": t0, "top_gvrs": top, "gvrs_seen": len(total),
            "per_minute": [{"minute": k, "t": t0 + k * bucket_s, "by_gvr": capped(v)}
                           for k, v in sorted(raw.items())],
            "total_by_gvr": capped(dict(sorted(total.items(), key=lambda kv: -kv[1]["bytes"]))),
            "restarts": restarts,
            "note": "report only; bytes = the fills' bytes, which content-fill admission charges"}


# ─── run 15 (1.12.55): the incremental list cell (#865) and the store's
#     verification re-check (#875) — report only ───────────────────────────
#
# Both from mem606's samples, per phase (run_phases), with a restart decided
# once per sample pair (_deltas). Keys, read from the PR heads:
#   snowplow_list_incremental (#865 @ aec5f1fb, cache/list_cell_expvar.go): a
#     map — live (anchored cells, a gauge), anchors, passes (shadow comparator),
#     refresh_skipped (content-key re-dispatches the cells made unnecessary:
#     the fills avoided), unanchors {reason}, divergences {reason},
#     divergence_total (must be 0), ...; plus the content-fill reason
#     "reanchor" in snowplow_apistage_content_fill_total (already captured).
#   snowplow_store_verification (#875 @ 0934e202, re-checked from 01d32632:
#     two stats added, none renamed; cache/store_verify_stats.go, statsByTag:
#     the map's keys are the stat tags):
#     how the forced pass judges its candidates, read by the mechanism the
#     build publishes (#995, bench/store_verify.py): to 1.12.58 the recheck
#     store_divergence_recheck_gets_total / _cleared_total /
#     _undelivered_total / _unavailable_total; from 1.12.59 (#923 @ 102ed658)
#     the lost-update rule's store_divergence_{cleared,store_ahead,received,
#     undecided,unrecorded}_total, store_divergence_pending_{resolved_lost,
#     resolved_received,superseded}_total, the pending gauges and
#     snowplow_store_verification_pending_by_gvr {gvr}; on both the
#     store_divergent_{lost_update,lost_delete,lost_add,uid_mismatch}_
#     {snapshot,forced}_total findings, store_divergence_candidates_total,
#     store_repairs_fired_total (one per relist the cache.store.repair line
#     announces; a GVR torn down in between logs the line but is not counted),
#     store_repair_{ineffective,unsupported,suppressed}_total; and
#     snowplow_store_verification_skipped_by_reason {reason}.
LIST_INCREMENTAL_KEY = "snowplow_list_incremental"
STORE_VERIFY_KEY = "snowplow_store_verification"
STORE_VERIFY_SKIPPED_KEY = "snowplow_store_verification_skipped_by_reason"
CONTENT_FILL_TOTAL_KEY = "snowplow_apistage_content_fill_total"
REPORT_ABSENT = LIST_NARROW_ABSENT          # the same status, one spelling

_STORE_FINDINGS = tuple(f"store_divergent_{c}_{s}_total"
                        for c in ("lost_update", "lost_delete", "lost_add", "uid_mismatch")
                        for s in ("snapshot", "forced"))
_STORE_REPAIRS = ("store_repairs_fired_total", "store_repair_ineffective_total",
                  "store_repair_unsupported_total", "store_repair_suppressed_total")


def _flat(prefix: str, v) -> dict:
    """A counter map flattened to prefix/key -> number (one level)."""
    return {f"{prefix}/{k}": _num(x) for k, x in v.items()} if isinstance(v, dict) else {}


def _phase_counter_report(mem: list[dict], fresh: list[dict] | None, key: str, extract) -> dict:
    """Per-phase sums of the cumulative counters `extract(sample)` returns
    (None = the sample has no `key`), the seconds each phase's pairs span, and
    the restarts. status = REPORT_ABSENT when no sample carried `key`."""
    rows = sorted((m for m in mem if m.get("kind") == "mem" and extract(m) is not None),
                  key=lambda m: m.get("t") or 0)
    if not rows:
        return {"status": REPORT_ABSENT, "mem_samples": sum(1 for m in mem if m.get("kind") == "mem"),
                "note": f"no mem sample carried {key}: the report is MISSING (an image without it, "
                        f"or mem606 not capturing it), not zero"}
    phases = run_phases(mem, fresh)
    tot: dict[str, dict] = {}
    restarts = 0
    for a, b in itertools.pairwise(rows):
        ca, cb = extract(a), extract(b)
        d, r = _deltas(a, b, {k: ca.get(k, 0) for k in cb}, cb)
        restarts += r
        ph = tot.setdefault(_phase_of(b["t"], phases), {"seconds": 0.0, "pairs": 0, "counters": {}})
        ph["seconds"] += b["t"] - a["t"]
        ph["pairs"] += 1
        for k, v in d.items():
            if v is not None:
                ph["counters"][k] = ph["counters"].get(k, 0) + v
    order = [n for n, _, _ in phases] + ["steady"]
    by_phase = {n: tot[n] for n in order if n in tot}
    churn = [n for n in tot if n.startswith("churn:")]

    def summed(names):
        s = {"seconds": 0.0, "pairs": 0, "counters": {}}
        for n in names:
            s["seconds"] += tot[n]["seconds"]
            s["pairs"] += tot[n]["pairs"]
            for k, v in tot[n]["counters"].items():
                s["counters"][k] = s["counters"].get(k, 0) + v
        return s
    if churn:
        by_phase["churn"] = summed(churn)
    by_phase["all"] = summed(list(tot))
    for p in by_phase.values():
        p["seconds"] = round(p["seconds"], 1)
    return {"status": "present", "by_phase": by_phase, "samples": len(rows), "restarts": restarts,
            "last": rows[-1], "phases": phases}


def _split(counters: dict, prefix: str) -> dict:
    """The prefix/<key> members of a phase's counters, as {key: n} (non-zero)."""
    return {k.split("/", 1)[1]: v for k, v in counters.items() if k.startswith(prefix + "/") and v}


def _list_incremental_counters(m: dict) -> dict | None:
    extra = m.get("extra") or {}
    v = extra.get(LIST_INCREMENTAL_KEY)
    if not isinstance(v, dict):
        return None
    out = {k: _num(v.get(k)) for k in ("divergence_total", "passes", "suspects", "anchors",
                                        "refresh_skipped", "generations")}
    out |= _flat("unanchors", v.get("unanchors")) | _flat("divergences", v.get("divergences"))
    fills = extra.get(CONTENT_FILL_TOTAL_KEY)
    if isinstance(fills, dict):
        out["fills_reanchor"] = _num(fills.get("reanchor"))
    # the largest list cell's fills: the GVR whose single fill is the biggest
    by_gvr = extra.get(CONTENT_FILL_GVR_KEY)
    if isinstance(by_gvr, dict):
        for gvr, row in by_gvr.items():
            if isinstance(row, dict):
                out[f"gvr_fills/{gvr}"] = _num(row.get("fills"))
    return out


def list_incremental_report(mem: list[dict], fresh: list[dict] | None = None) -> dict:
    """#865, per phase: the largest list cell's fills per minute, unanchors
    by reason, divergences (by reason and total: must stay 0), comparator
    passes, the fills the cells avoided (refresh_skipped) and the re-anchor
    fills; the anchored cells (`live`) at the last sample."""
    r = _phase_counter_report(mem, fresh, LIST_INCREMENTAL_KEY, _list_incremental_counters)
    if r["status"] == REPORT_ABSENT:
        return r
    last = r.pop("last")
    r.pop("phases")
    by_gvr = (last.get("extra") or {}).get(CONTENT_FILL_GVR_KEY) or {}
    largest = max((g for g, v in by_gvr.items() if isinstance(v, dict)),
                  key=lambda g: (_num(by_gvr[g].get("max_bytes")) or 0, g), default=None)
    out = {}
    for name, p in r["by_phase"].items():
        c = p["counters"]
        fills = c.get(f"gvr_fills/{largest}", 0) if largest else None
        out[name] = {
            "seconds": p["seconds"], "pairs": p["pairs"],
            "largest_cell_fills": fills,
            "largest_cell_fills_per_min": (round(fills / (p["seconds"] / 60), 3)
                                           if fills is not None and p["seconds"] else None),
            "unanchors_by_reason": _split(c, "unanchors"),
            "divergences_by_reason": _split(c, "divergences"),
            "divergence_total": c.get("divergence_total"),
            "comparator_passes": c.get("passes"),
            "comparator_suspects": c.get("suspects"),
            "anchors": c.get("anchors"),
            "fills_avoided_refresh_skipped": c.get("refresh_skipped"),
            "reanchor_fills": c.get("fills_reanchor"),
        }
    li = (last.get("extra") or {}).get(LIST_INCREMENTAL_KEY) or {}
    return {"status": "present", "by_phase": out, "samples": r["samples"], "restarts": r["restarts"],
            "largest_cell_gvr": largest,
            "largest_cell_max_bytes": _num((by_gvr.get(largest) or {}).get("max_bytes")) if largest else None,
            "anchored_cells_last": _num(li.get("live")),
            "note": ("report only. divergence_total must stay 0; the largest cell = the GVR "
                     "whose single content fill is the biggest (max_bytes, last sample)")}


def _store_verify_counters(m: dict, judging: str | None = None) -> dict | None:
    """One sample's store-verification counters: the families every build
    publishes, and the candidate-judging mechanism's own (#995,
    bench/store_verify.py: `judging`, read once for the whole run)."""
    from bench import store_verify
    extra = m.get("extra") or {}
    v = extra.get(STORE_VERIFY_KEY)
    if not isinstance(v, dict):
        return None
    out = {k: _num(v.get(k)) for k in ("store_divergence_candidates_total", "store_verifications_total",
                                        *_STORE_FINDINGS, *_STORE_REPAIRS)}
    out |= {f"judge/{k}": n for k, n in store_verify.counters(v, judging).items()}
    return out | _flat("skipped", extra.get(STORE_VERIFY_SKIPPED_KEY))


STORE_REPAIR_NOTES = {
    "relist": ("report only. repairs.repairs_fired counts relists the cache.store.repair log line announced "
               "(a GVR torn down in between is logged, not counted)"),
    "build_and_swap": ("report only. repairs.repairs_fired counts builds REQUESTED for a new divergence; "
                       "snowplow_store_swap.store_swaps_total counts builds INSTALLED; the difference is the open "
                       "or aborted builds, by outcome in store_swap_known_stale_builds_total (#870)"),
}


def store_verification_report(mem: list[dict], fresh: list[dict] | None = None) -> dict:
    """Per phase: the verification findings (divergences by class and site,
    raw candidates), the verifications skipped by reason, the repairs (fired,
    and ineffective / unsupported / suppressed), and how the build judged the
    candidates — read by the mechanism it PUBLISHES (#995, bench/store_verify.py):
    the recheck (#875, to 1.12.58: re-check GETs, cleared, undelivered,
    unavailable) or the lost-update rule (#918/#923, from 1.12.59: cleared,
    store-ahead, received, undecided, pending), the shared quantities under one
    name (no_delivery_record; each its own cleared count), the rest `not_published`
    for the other."""
    from bench import store_verify
    # every sample's (mechanism, why): one mechanism on every sample is the
    # run's; a sample that publishes neither or both, or a mid-run change,
    # makes the run read none (#996 review F3/F6)
    seen = {store_verify.mechanism(m.get("extra") or {}) for m in mem
            if m.get("kind") == "mem" and isinstance((m.get("extra") or {}).get(STORE_VERIFY_KEY), dict)}
    mechs = {mm for mm, _ in seen}
    judging = next(iter(mechs)) if len(mechs) == 1 else None
    r = _phase_counter_report(mem, fresh, STORE_VERIFY_KEY, lambda m: _store_verify_counters(m, judging))
    if r["status"] == REPORT_ABSENT:
        return r
    last = r.pop("last")
    r.pop("phases")
    out = {}
    for name, p in r["by_phase"].items():
        c = p["counters"]
        out[name] = {
            "seconds": p["seconds"], "pairs": p["pairs"],
            **({k.split("/", 1)[1]: c.get(k) for k in
                [f"judge/{n}" for n, _ in store_verify.COMMON[judging] + store_verify.OWN[judging]]}
               if judging else {}),
            "verifications": c.get("store_verifications_total"),
            "findings": {k[len("store_divergent_"):-len("_total")]: c.get(k) for k in _STORE_FINDINGS},
            "divergence_candidates": c.get("store_divergence_candidates_total"),
            "skipped_by_reason": _split(c, "skipped"),
            "repairs": {k[len("store_"):-len("_total")]: c.get(k) for k in _STORE_REPAIRS},
        }
    # #969: the open-repair gauge is the mechanism's own (relist: the repair
    # queue; build_and_swap, #870: the known-stale divergence window), read by
    # what the build publishes, never by its version (bench/store_rebuild.py)
    from bench import store_rebuild
    ex = last.get("extra") or {}
    sv = ex.get(STORE_VERIFY_KEY) or {}
    mech, why = store_rebuild.mechanism(ex)
    gauges = {k: _num(sv.get(k)) for k in ("store_gvrs_unverified", "store_gvrs_unverifiable")}
    if mech is not None:
        gauges |= {k: v for k, v in store_rebuild.gauges(ex, mech).items()
                   if not k.endswith(".schema")}
    jwhy = store_verify.mechanism(ex)[1]
    return {"status": "present", "by_phase": out, "samples": r["samples"], "restarts": r["restarts"],
            "mechanism": mech, "mechanism_identified_by": why,
            # how the build judges a forced pass's candidates (#995); several in one run: none is read
            "judging": judging, "judging_identified_by": (
                jwhy if judging else "the samples do not publish one mechanism: "
                + "; ".join(sorted({f"{mm or 'none'} ({w})" for mm, w in seen}))),
            "judging_how": store_verify.MECHANISMS[judging]["how"] if judging else None,
            "judging_note": store_verify.NOTES.get(judging),
            "not_published": list(store_verify.NOT_PUBLISHED[judging]) if judging else None,
            "judging_gauges_last": store_verify.gauges(ex, judging),
            "gauges_last": gauges,
            "note": (STORE_REPAIR_NOTES.get(mech, f"the repair mechanism is not known ({why}): its gauges "
                                                  f"are not read")
                     + "; per-phase builds, windows and pushes: store_rebuild_report_only")}


def profiling_report(mem: list[dict], navs: list[dict],
                     k6_loads: list[tuple[float, float, dict]] | None = None,
                     tops: list[dict] | None = None, fresh: list[dict] | None = None) -> dict | None:
    win = cpu_profile_windows(mem)
    gc = gc_sched_report(mem, win)
    if win is None and gc is None:
        return None
    out = {"cpu": None, "gc_sched": gc, "overhead_measured_on_kind": CPU_PROFILE_OVERHEAD_KIND}
    if win is not None:
        # #1717: what the plan said about the gated phases, how many seconds of profile fell in each phase, and what
        # the profiler cost the pod where the evidence can tell (kubectl top inside vs outside a profile, per phase)
        from bench import instr1717
        out["policy"] = {"profiling": profiling_policy(win), "profiled_by_phase": profiled_by_phase(win),
                         "why": ("profiles are taken only inside the composite burst window, the one phase no "
                                 "latency gate judges (the bench's choice, #1717)"
                                 if profiling_policy(win) == PROFILING_KEPT_OUT else
                                 "this plan profiled the gated phases: its latency is not a gate measurement"
                                 if profiling_policy(win) == PROFILING_IN_GATED else
                                 "a plan recorded before #1717: profiles ran back to back through the storm and "
                                 "periodically after it, inside the gated phases; its latency gates were judged "
                                 "with them (see latency inside / outside a profile, below)")}
        out["profiler_cost"] = instr1717.profiler_cost_report(tops or [], win, run_phases(mem, fresh), _phase_of)
    if win is not None:
        by_window = {}
        for p in win["profiles"]:
            by_window[p["window"]] = by_window.get(p["window"], 0) + 1
        out["cpu"] = dict(win, written_by_window=by_window,
                          # back-to-back profiles as one span (a request's
                          # turnaround apart)
                          profiled_windows=[list(x) for x in _merged(
                              [(p["t_start"], p["t_end"]) for p in win["profiles"]], gap=1.0)])
        out["latency"] = {
            "page_loads": latency_by_profiling(
                [(n["start"], n["wall_ms"]) for n in navs if n.get("start") is not None], win),
            **({"k6_page_loads": latency_by_profiling([(t, ms) for t, ms, _ in k6_loads], win)}
               if k6_loads else {})}
    return out


# ─── Run 8 (#710 rulings, issuecomment-6187374111) ─────────────────────────
#
# Key names as given by architect-ch from the CODE (PR #719 @ 7d8cb8de and
# main eb055b77), not notes. #719's rework, #720 and PR-2b are NOT BUILT yet:
# a key that no sample carries is "not exposed" and FAILS — it never reads as
# a pass. Every check names its key and the snowplow build it was read from.
RUN8_KEYS = {
    "fill_over_ceiling": "snowplow_apistage_content_fill_admission_over_ceiling_bytes",
    "fill_over_ceiling_peak": "snowplow_apistage_content_fill_admission_over_ceiling_bytes_peak",
    "nested_over_ceiling": "snowplow_nested_resolve_admission_over_ceiling_bytes",
    "nested_over_ceiling_peak": "snowplow_nested_resolve_admission_over_ceiling_bytes_peak",
    "stale_to_push": "snowplow_apistage_stale_to_push_ms",
    "stale_overdue": "snowplow_apistage_stale_overdue_total",
    "admission_wait": "snowplow_apistage_content_fill_admission_wait_ms",
    "dirty_to_fresh_p95": "snowplow_refresher_dirty_to_fresh_ms_p95",
    "dirty_to_fresh_max": "snowplow_refresher_dirty_to_fresh_ms_max",
    "build_info": "snowplow_build_info",
    # Q2 — stale serves and their pushes (#710 PR-2b). Names and shapes
    # checked against the /debug/vars the 1.12.50 tree (e47cd719) serves:
    # tests/fixtures/debug_vars_keys_1.12.50.json.
    "stale_serve": "snowplow_apistage_stale_serve_total",            # {"known_stale": n}
    "stale_serve_age": "snowplow_apistage_stale_serve_age_ms",       # histogram
    "stale_push": "snowplow_apistage_stale_push_total",
    "stale_push_unarmed": "snowplow_apistage_stale_push_unarmed_total",
    "stale_withdrawn": "snowplow_apistage_stale_serve_withdrawn_total",  # {"unarmable": n}
    "resolved_cache": "snowplow_resolved_cache",                     # stat -> value map
    # Q3 — users never queue: per-class admission (background/customer/debt).
    "admission_queued": "snowplow_apistage_content_fill_admission_queued",        # class -> gauge
    "admission_timeout": "snowplow_apistage_content_fill_admission_timeout_total",  # class -> n
    "admission_weight": "snowplow_apistage_content_fill_admission_inflight_weight",
    "admission_weight_peak": "snowplow_apistage_content_fill_admission_inflight_weight_peak",
    "customer_inflight": "snowplow_customer_resolve_inflight",
    # Q4 — #740 viewer-gated retries and parked debt.
    "debt_open": "snowplow_apistage_stale_debt_open",
    "debt_parked": "snowplow_apistage_stale_debt_parked",
    "debt_oldest_age": "snowplow_apistage_stale_debt_oldest_age_ms",
    "debt_retries": "snowplow_apistage_stale_debt_retries_total",
    "retry_total": "snowplow_stale_retry_total",                 # kind -> source -> n
    "retry_chains": "snowplow_stale_retry_chains_active",
    "retry_viewers": "snowplow_stale_retry_viewers",
    "retry_backoff": "snowplow_stale_retry_backoff_ms",
    "retry_abandoned": "snowplow_stale_retry_abandoned_total",   # {"no_viewer", "evicted"}
    "retry_resumed": "snowplow_stale_retry_resumed_total",
}
# Members of the snowplow_resolved_cache map the Q2 report reads.
RUN8_RESOLVED_CACHE_STATS = ("hit_total", "stale_served_total", "stale_served_age_ms_max",
                             "known_stale_served_total")
# #1054 (snowplow PR #1059): the slow-call record. A request past slowcall.Bound
# (the page p95 goal, 3 s) is counted by route and phase, and its record and
# up to 2 goroutine snapshots are kept in /debug/vars rings: the snapshot
# reaches the bench ONLY this way (logscrub hashes its stacks whole in the log).
# Covers snowplow_slow_requests_* and snowplow_slow_request_* (bench/slowcall.py).
SLOW_REQUEST_PREFIX = "snowplow_slow_request"
# #1099 (merged on main): the refresh cycle stage by stage, identical vs
# changed Puts per class|tier, the worker wait and the refresh duration per
# tier (bench/cycle_stale.py); outside snowplow_refresher_, which C7 reserves
REFRESH_CYCLE_PREFIX = "snowplow_refresh_cycle_"
# Run 23 (#1189): the connection-reuse reading of the Go 1.27 arm (egress_connections_report).
# Names as snowplow main publishes them (resolvers/restactions/api/external_fetch_metrics.go, its
# expvar.Publish calls; cache-gated): snowplow_egress_connections {egress: {protocol: {opened,
# handovers}}} (#847, credhttp/connections.go: reuse share = 1 - opened / handovers) and
# snowplow_endpoint_retries_total {site: {cause: n}} (#1088, credhttp/send.go). Images before
# them serve neither: absent, never 0.
EGRESS_KEYS = {
    "connections": "snowplow_egress_connections",
    "retries": "snowplow_endpoint_retries_total",
}
# The refresher's resolve memo (snowplow #1284): its lookups and the
# measurement-only would-join count — the misses an in-flight join on the memo
# key would have saved: a produce that started while a produce of the same key
# (its leader) was in flight, counted only when the leader's body was one the
# memo would serve it (stored, and fresh by the memo's #411 rule at hand-over) —
# on /debug/vars as members of the snowplow_resolve_memo map. An image without
# the members reads ABSENT.
RESOLVE_MEMO_KEY = "snowplow_resolve_memo"
# snowplow #1265: the customer /call serves, once each (customer_serves.go). snowplow_customer_serves_total is
# {handler: {outcome: {class_warm: n}}} (outcome fresh | stale | cold | refused), snowplow_customer_serves_cold_total
# the cold ones by cause, {handler: {cause: n}}. Closed sets, identity-free.
CUSTOMER_SERVES_KEY = "snowplow_customer_serves_total"
CUSTOMER_COLD_KEY = "snowplow_customer_serves_cold_total"
RESOLVE_MEMO_COUNTERS = ("hits_total", "misses_total", "stale_misses_total", "would_join_total")
# #1082: stale serve -> the replacing frame written, per serving layer
# (apistage, l1), with the serves left unreplaced past 10 s. Three narrow
# prefixes, never "snowplow_stale_": that one contains snowplow_stale_retry_
# (#740's family, its own entry above), so neither could be removed alone and
# the capture check could not see it (#1121 review B1).
STALE_TO_PUSH_PREFIX = "snowplow_stale_to_push"         # _to_push_ms {layer: hist}
STALE_SERVE_PREFIX = "snowplow_stale_serve"             # _serves_total, _serves_open, _serve_closes_total
STALE_UNREPLACED_PREFIX = "snowplow_stale_unreplaced"   # _unreplaced_total {layer: n}
# #1322's external fetches and their coalescing (flights): every snowplow_external_fetch_* expvar
EXTERNAL_FETCH_PREFIX = "snowplow_external_fetch"
# The /debug/vars prefixes memwatch must capture so every key above is seen.
# run606's MEM_VARS_PREFIXES default IS this tuple (printed by `prefixes`), and
# `check-prefixes` refuses a run-8 run whose prefixes miss any RUN8_KEYS value.
#: #1717: the /debug/vars families whose presence is a fact about the SUT, not about the bench: name -> the expvar
#: key prefix (a family of several keys ends with `_`; a single gauge is its whole name). Names as the SUT publishes
#: them: first_login_lane (dispatchers/first_login_lane.go registerFirstLoginLaneMetrics, snowplow #1646 / PR #1648,
#: NOT on main at 513e7213), build_join (dispatchers/build_flight.go registerBuildFlightMetrics, the same PR) and
#: learned_classes_unseeded_capacity (cache/learned_identities.go publishLearnedClassesExpvar, on main). A family
#: the SUT does not publish is recorded ABSENT per sample (mem_sample `families`), never 0; one the arm DECLARES
#: expected (EXPECTED_EXPVAR_FAMILIES) and the SUT lacks refuses the run at the preflight (expvar_families_read).
TRACKED_FAMILIES = {
    "first_login_lane": "snowplow_first_login_lane_",
    "build_join": "snowplow_build_join_",
    "learned_classes_unseeded_capacity": "snowplow_learned_classes_unseeded_capacity",
}
#: snowplow #1849: the lane's CLAIM counters (snowplow #1718 / PR #1728) are ONE tagged map,
#: `snowplow_first_login_lane` (cache/first_login_lane_stats.go FirstLoginLaneStats), which the family prefix
#: above (with its trailing `_`) never captured. Report only (instr1717.lane_claims_report): how often a customer
#: /call takes over a landing unit the lane had not started (the lane losing the race), never a verdict.
LANE_CLAIMS_KEY = "snowplow_first_login_lane"
LANE_CLAIMS_STATS = ("units_claimed_total", "units_built_total", "units_promoted_total",
                     "units_released_unbuilt_total", "call_joined_claim_total", "call_promoted_total",
                     "call_no_claim_total")


def families_present(doc: dict) -> dict[str, bool]:
    """Which TRACKED_FAMILIES a /debug/vars document carries (a key with the family's prefix)."""
    return {n: any(k.startswith(p) for k in doc) for n, p in TRACKED_FAMILIES.items()}


RUN8_VARS_PREFIXES = (
    "snowplow_apistage_content_fill",     # PR-0 family + #719 admission_*
    "snowplow_nested_resolve_",           # #720 nested gate
    "snowplow_apistage_stale_",           # PR-2b stale_to_push / overdue / debt
    "snowplow_refresher_",                # dirty_to_fresh windowed gauges + run-9 counters
    "snowplow_deps_dirty_mark_",          # run 9 (#765): marks per event
    "snowplow_deps_list_narrow",          # run 14 (#765 B shadow): would_avoid / would_change
    "snowplow_list_incremental",          # run 15 (#865): the incremental list cell
    "snowplow_store_verification",        # run 15 (#875): re-check, findings, repairs, skipped_by_reason
    "snowplow_resolved_cache",
    "snowplow_informer_dispatch_shape",
    "snowplow_build_info",
    "snowplow_customer_resolve_inflight",  # Q3
    "snowplow_stale_retry_",               # Q4 (#740)
    # #817: when does an identity-bound key rotate? (publish_seq, subgen
    # bumps / epoch, the refresher's drift declines, the armed-key gauges)
    "snowplow_rbac_",
    "snowplow_l1_identity_class_drift",
    "snowplow_refresh_broadcaster",
    # run 12: why are first visits cold? learned identity classes (#262),
    # prewarm completion and engine, phase-1 units and readiness exit
    # (expvar keys at 1.12.52: cache/learned_identities.go,
    # cache/prewarm_complete_metric.go, dispatchers/prewarm_engine_metrics.go,
    # dispatchers/phase1_walk_pagination_metrics.go, phase1_readiness_exit.go)
    "snowplow_learned_classes",
    "snowplow_learned_clientconfig_secrets",   # the learned-classes alarm's denominator
    "snowplow_prewarm_complete",
    "snowplow_phase1_units",
    "snowplow_phase1_readiness_exit",
    "snowplow_prewarm_engine",
    "snowplow_work_class",                # #871: units started / completed per work class
    # #919 (#933 review): reflector establishments by wire path — relists,
    # lazy first informer starts and schema relists alike
    # (cache/reflector_path_stats.go) — and ListAndWatch errors
    # (cache/informer_watch_stats.go). Process-wide: snowplow exposes no
    # per-GVR count or time (#932 step 0 adds it).
    "snowplow_reflector_path",
    "snowplow_informer_watch",
    # #969 (#870, 1.12.60): build-and-swap, the known-stale family, and the
    # resolves' fall-throughs to the apiserver (by path|gvr|reason): every
    # prefix bench/store_rebuild.py VARS_PREFIXES reads
    "snowplow_store_swap",
    "snowplow_apiserver_fallthrough_cells",
    "snowplow_resolve_collection_lists",  # #988 (PR #991): a resolve's collection LISTs on the wire
    "snowplow_crd_discovery",             # schema relists / build requests, on both mechanisms
    # #1717: the first-login lane, the build-join and the unseeded-capacity gauge (TRACKED_FAMILIES, one source)
    *TRACKED_FAMILIES.values(),
    LANE_CLAIMS_KEY,                      # snowplow #1849: the lane's claim counters (one tagged map; report only)
    SLOW_REQUEST_PREFIX,                  # #1054: the slow-call record, phase histogram and snapshots
    REFRESH_CYCLE_PREFIX,                 # #1099: refresh-cycle Puts, wait and duration per tier
    STALE_TO_PUSH_PREFIX,                 # #1082: stale serve -> frame written, per layer
    STALE_SERVE_PREFIX,                   # #1082: stale serves per layer, open, closes
    STALE_UNREPLACED_PREFIX,              # #1082: serves unreplaced past 10 s, per layer
    # run 23 (#1189, the Go 1.27 arm's connection-reuse reading): connections opened and handed
    # over per egress and protocol (#847), and every endpoint retry by site and cause (#1088)
    EGRESS_KEYS["connections"],
    "snowplow_endpoint_retries",
    RESOLVE_MEMO_KEY,                     # snowplow #1284: memo lookups and would-joins (resolve_memo_report)
    "snowplow_customer_serves",           # snowplow #1265: customer serves by outcome, cold ones by cause
    # Diego 2026-11-18 (reviewer-1486: run29's "doubling" was the denominator, 1.12.74 sending HALF the stage
    # requests): #1322's external-fetch counters, so a pair can tell coalescing from lost reads:
    # snowplow_external_fetch_total / _by_driver_total / _abandoned_*, _flight_total, _flight_unwaited_panics_total,
    # _conversion_* (resolvers/restactions/api external_fetch_metrics.go, external_fetch_cache.go)
    EXTERNAL_FETCH_PREFIX,
)
# The identity-class inputs whose movement rotates every identity-bound key
# that folds them (rbac/identity_class.go IdentityClassOf), and the refresher's
# own count of cells it found minted under a stale class.
ROTATION_KEYS = ("snowplow_rbac_publish_seq", "snowplow_rbac_subgen_bumps_total",
                 "snowplow_rbac_subgen_epoch", "snowplow_l1_identity_class_drift_declined_total")


# Carried in every verdict's report, so a number read across runs comes with
# what changed under it.
HARNESS_NOTES = (
    "run 10+ (#817): the driver's offered load and scheduling lag are NOT comparable "
    "with runs <= 9. There, closing a /refreshes viewer blocked until its reader "
    "woke (next frame or the 90 s read timeout), on every navigation's re-arm and "
    "for 31 min at close_all; each blocked close held a navigation worker and left "
    "that tab unarmed. Viewers now also re-arm when their cell's refresh key rotates.",
)


def rotation_report(mem: list[dict]) -> dict | None:
    """#817 report-only: every mem sample at which an identity-class input
    moved, with the values. These counters are GLOBAL: a change dates a
    CANDIDATE rotation for some identity, not proof that a given user's key
    rotated (the probe's own key_rotated records are that proof). An armed
    /refreshes key goes dead when its cell's key rotates (the armed set is
    frozen per connection); this dates the candidates so a viewer that
    stopped being pushed can be matched to one."""
    rows = sorted((m for m in mem if m.get("kind") == "mem"
                   and any(k in (m.get("extra") or {}) for k in ROTATION_KEYS)),
                  key=lambda m: m.get("t") or 0)
    if not rows:
        return None
    changes, prev = [], None
    for m in rows:
        cur = {k: _num((m.get("extra") or {}).get(k)) for k in ROTATION_KEYS}
        if prev is not None and cur != prev:
            changes.append({"t": m.get("t"), **{k: v for k, v in cur.items()
                                                 if v != prev.get(k)}})
        prev = cur
    first = {k: _num((rows[0].get("extra") or {}).get(k)) for k in ROTATION_KEYS}
    return {"first": first, "last": prev, "changes": changes}
# Bars: the #710 / #740 rulings, written here — never derived from the
# instrument under test.
STALE_TO_PUSH_P95_BAR_MS = 3000
STALE_TO_PUSH_MAX_BAR_MS = 10000
STALE_TO_PUSH_GOAL_MS = 1000
STALE_PUSH_UNARMED_BAR = 0
STALE_OVERDUE_BAR = 0
BYPASS_QUEUED_BAR = 0
BYPASS_TIMEOUT_BAR = 0
BURST_WINDOW_S = 120.0


# Run 9 (#765 spec, issuecomment-6266045747): what run 8 could not measure —
# dirty marks per event, the refresher's own throughput counters, and fills
# by reason. Names checked against the 1.12.50 /debug/vars
# (tests/fixtures/debug_vars_keys_1.12.50.json).
RUN9_KEYS = {
    "dirty_mark": "snowplow_deps_dirty_mark_attribution",   # by_entry_class, events_total, …
    "enqueue": "snowplow_refresher_enqueue_total",
    "completed": "snowplow_refresher_completed_total",
    "floored": "snowplow_refresher_floored_total",
    "queue_depth": "snowplow_refresher_queue_depth",
    "remarked": "snowplow_refresher_dirty_ended_unfresh_remarked_total",
    "d2f_samples": "snowplow_refresher_dirty_to_fresh_samples_total",
    "fills_by_reason": "snowplow_apistage_content_fill_total",  # {absent, known_stale, refresh_forced}
}


# #1085 (run 22): the refresher's work per tier, the parks of its viewed reserve, and how old a
# change is when a worker dequeues it, per tier (refresher_tiers_report). Names as #1085 publishes
# them (its expvar.Publish calls, 8412e8cc); 1.12.50 serves none of them, so they are not RUN8_KEYS.
# #1244 carries the completions and the ages without the reserve: a build may hold some, not all.
TIER_KEYS = {
    "normal_completed": "snowplow_refresher_normal_completed_total",
    "viewed_completed": "snowplow_refresher_viewed_completed_total",
    "viewed_reserve_parks": "snowplow_refresher_viewed_reserve_parks_total",
    "viewed_dirty_age_p95": "snowplow_refresher_viewed_dirty_age_ms_p95",
    "viewed_dirty_age_max": "snowplow_refresher_viewed_dirty_age_ms_max",
    "unviewed_dirty_age_p95": "snowplow_refresher_unviewed_dirty_age_ms_p95",
    "unviewed_dirty_age_max": "snowplow_refresher_unviewed_dirty_age_ms_max",
}
#: refresher_tiers_report's counters (per-phase deltas) and gauges (per-phase max and median)
REFRESHER_TIER_COUNTERS = ("normal_completed", "viewed_completed", "viewed_reserve_parks")
REFRESHER_TIER_GAUGES = ("viewed_dirty_age_p95", "viewed_dirty_age_max",
                         "unviewed_dirty_age_p95", "unviewed_dirty_age_max")


def prefixes_missing(prefixes) -> list[str]:
    """The RUN8_KEYS / RUN9_KEYS / TIER_KEYS / EGRESS_KEYS values and RESOLVE_MEMO_KEY no prefix in
    `prefixes` captures."""
    ps = tuple(p for p in prefixes if p)
    need = (set(RUN8_KEYS.values()) | set(RUN9_KEYS.values()) | set(TIER_KEYS.values())
            | set(EGRESS_KEYS.values()) | {RESOLVE_MEMO_KEY, CUSTOMER_SERVES_KEY, CUSTOMER_COLD_KEY}
            | set(TRACKED_FAMILIES.values()))
    return sorted(k for k in need if not ps or not k.startswith(ps))


def _hist_cum(h: dict, bound_ms: int) -> int | None:
    b = (h or {}).get("buckets") or {}
    v = b.get(f"le_{bound_ms}")
    return int(v) if v is not None else None


def hist_fraction_le(h: dict, bound_ms: int) -> float | None:
    """Fraction of observations <= bound (cumulative buckets)."""
    count = (h or {}).get("count") or 0
    cum = _hist_cum(h, bound_ms)
    if not count or cum is None:
        return None
    return round(cum / count, 4)


def hist_p95_bound(h: dict) -> str | None:
    """The bucket bound the p95 falls under: "<= 2500", or "> 10000"."""
    count = (h or {}).get("count") or 0
    b = (h or {}).get("buckets") or {}
    if not count:
        return None
    bounds = sorted(int(k[3:]) for k in b if k.startswith("le_") and k[3:].isdigit())
    for x in bounds:
        if b[f"le_{x}"] >= 0.95 * count:
            return f"<= {x}"
    return f"> {bounds[-1]}" if bounds else None


def _parse_quantity(q) -> int | None:
    """A memory quantity in bytes, exactly (bench/incluster.py's parser: every form the API server
    answers, its canonical ones included: 129e6, 1k, 500m, 8Gi); None for no value. A value that is
    not a Kubernetes quantity raises ValueError naming it: never None, which would read as "no
    limit" and silently drop the check that reads it (#1335 follow-up: the old parser returned None
    for 129e6, 1k and 500m)."""
    if q is None:
        return None
    from bench.incluster import mem_bytes
    return mem_bytes(q)


def _extra_values(mem: list[dict], key: str, t0=None, t1=None) -> list:
    out = []
    for m in mem:
        if m.get("kind") != "mem" or key not in (m.get("extra") or {}):
            continue
        t = m.get("t") or 0
        if t0 is not None and not (t0 <= t < t1):
            continue
        out.append(m["extra"][key])
    return out


def _num(v):
    return v if isinstance(v, (int, float)) and not isinstance(v, bool) else None


def _window_peaks(mem, tops, t0, t1) -> dict:
    ms = [m for m in mem if m.get("kind") == "mem" and t0 <= (m.get("t") or 0) < t1]
    ts = [t for t in tops if t0 <= (t.get("t") or 0) < t1]
    heap = [m["heap_inuse_mb"] for m in ms if m.get("heap_inuse_mb") is not None]
    sysm = [m["sys_mb"] for m in ms if m.get("sys_mb") is not None]
    rss = [t["rss_bytes"] for t in ts if t.get("rss_bytes") is not None]
    out = {"samples": len(ms), "heap_inuse_mb_peak": max(heap) if heap else None,
           "sys_mb_peak": max(sysm) if sysm else None,
           "rss_bytes_peak": max(rss) if rss else None}
    for gate in ("fill", "nested"):
        vals = [_num(v) for k in (f"{gate}_over_ceiling", f"{gate}_over_ceiling_peak")
                for v in _extra_values(mem, RUN8_KEYS[k], t0, t1)]
        vals = [v for v in vals if v is not None]
        out[f"{gate}_over_ceiling_bytes_peak"] = max(vals) if vals else None
    return out


def _cumulative_points(sample: dict) -> dict:
    """Every cumulative-since-boot number in one mem sample: memstats NumGC,
    each captured *_total / *_peak scalar, map sums of *_total maps, and each
    histogram's count. A pod restart resets all of them."""
    out = {}
    if sample.get("num_gc") is not None:
        out["memstats.NumGC"] = sample["num_gc"]
    for k, v in (sample.get("extra") or {}).items():
        if isinstance(v, dict) and "count" in v and "buckets" in v:
            out[k + ".count"] = v.get("count") or 0
        elif k.endswith(("_total", "_peak")):
            if _num(v) is not None:
                out[k] = v
            elif isinstance(v, dict):
                vals = [x for x in v.values() if _num(x) is not None]
                if vals:
                    out[k + ".sum"] = sum(vals)
        elif isinstance(v, dict) and k == RUN8_KEYS["admission_wait"]:
            for cls, hh in v.items():
                if isinstance(hh, dict) and "count" in hh:
                    out[f"{k}.{cls}.count"] = hh.get("count") or 0
    return out


def detect_restart(mem: list[dict], pods: list[dict] | None) -> dict | None:
    """A snowplow restart during the run, from ANY of: a drop in a cumulative
    counter between consecutive samples, a change of build_info, or the pod's
    restartCount. Returns {t, signals, ...} or None."""
    signals, t_first = [], None
    rows = sorted((m for m in mem if m.get("kind") == "mem" and m.get("vars_status", 200) == 200),
                  key=lambda m: m.get("t") or 0)
    prev, prev_build = None, None
    for m in rows:
        cur = _cumulative_points(m)
        if prev is not None:
            drops = [k for k, v in cur.items() if k in prev and v < prev[k]]
            if drops:
                signals.append({"t": m.get("t"), "signal": "counter reset",
                                "keys": sorted(drops)[:8]})
                t_first = t_first if t_first is not None else m.get("t")
        build = (m.get("extra") or {}).get(RUN8_KEYS["build_info"])
        if build is not None and prev_build is not None and build != prev_build:
            signals.append({"t": m.get("t"), "signal": "build_info changed"})
            t_first = t_first if t_first is not None else m.get("t")
        prev = cur or prev
        prev_build = build if build is not None else prev_build
    if pods:
        before = next((x for x in pods if x.get("phase") == "before"), None)
        after = next((x for x in pods if x.get("phase") == "after"), None)
        if before and after and (after.get("restarts") or 0) > (before.get("restarts") or 0):
            ls = (after.get("last_state") or {}).get("terminated") or {}
            signals.append({"t": ls.get("finishedAt"), "signal": "pod restartCount",
                            "reason": ls.get("reason"), "exit_code": ls.get("exitCode")})
            if t_first is None and ls.get("finishedAt"):
                # restartCount is the ONLY signal (e.g. no sample landed after
                # the restart): the termination time is the restart time, so
                # the "peak before the restart" fields are still computed.
                import datetime as _dt
                try:
                    t_first = _dt.datetime.fromisoformat(
                        str(ls["finishedAt"]).replace("Z", "+00:00")).timestamp()
                except ValueError:
                    pass
    if not signals:
        return None
    return {"t": t_first, "signals": signals}


def _series(mem: list[dict], key: str) -> list:
    """The values of one captured expvar, in sample-time order."""
    rows = sorted((m for m in mem if m.get("kind") == "mem" and key in (m.get("extra") or {})),
                  key=lambda m: m.get("t") or 0)
    return [m["extra"][key] for m in rows]


def _member(v, name):
    return _num(v.get(name)) if isinstance(v, dict) else None


def _first_last_delta(vals: list) -> dict:
    vals = [v for v in vals if v is not None]
    if not vals:
        return {"first": None, "last": None, "delta": None}
    return {"first": vals[0], "last": vals[-1],
            "delta": vals[-1] - vals[0] if len(vals) >= 2 else None}


def _max(vals):
    vals = [v for v in vals if v is not None]
    return max(vals) if vals else None


def _map_delta(series: list) -> dict:
    """Per-member first→last delta of a flat (or kind→source nested) count map."""
    out = {}
    maps = [s for s in series if isinstance(s, dict)]
    if not maps:
        return out
    first, last = maps[0], maps[-1]
    for k, v in last.items():
        if isinstance(v, dict):
            out[k] = _map_delta([first.get(k) or {}, v]) if len(maps) >= 2 else dict(v)
        elif _num(v) is not None:
            out[k] = v - (_num(first.get(k)) or 0) if len(maps) >= 2 else v
    return out


def _q2_stale(mem: list[dict], chk) -> dict:
    """Q2 — stale serves: share of customer hits and age (resolved cache), the
    apistage stale-serve/push family; push_unarmed is GATED at 0."""
    out = {}
    key = RUN8_KEYS["resolved_cache"]
    rc = [v for v in _series(mem, key) if isinstance(v, dict)]
    missing = [s for s in RUN8_RESOLVED_CACHE_STATS if not any(s in v for v in rc)]
    if missing:
        chk("run8.stale_served.share_of_hits", key, None, "reported", "FAIL",
            "not exposed: " + ", ".join(missing))
    else:
        hit = _first_last_delta([_member(v, "hit_total") for v in rc])
        ss = _first_last_delta([_member(v, "stale_served_total") for v in rc])
        share = (round(ss["delta"] / hit["delta"], 4)
                 if hit["delta"] and ss["delta"] is not None else None)
        reasons = sorted({k for v in rc for k in v
                          if k.startswith("known_stale_served_") and k.endswith("_total")
                          and k != "known_stale_served_total"})
        out["resolved_cache"] = {
            "hit_total_delta": hit["delta"], "stale_served_total_delta": ss["delta"],
            "stale_served_share_of_hits": share,
            # windowed (~one OTLP interval) gauge: the max over every sample
            "stale_served_age_ms_max": _max([_member(v, "stale_served_age_ms_max") for v in rc]),
            "known_stale_served_total_delta":
                _first_last_delta([_member(v, "known_stale_served_total") for v in rc])["delta"],
            "known_stale_served_by_reason_delta":
                {r: _first_last_delta([_member(v, r) for v in rc])["delta"] for r in reasons}}
        chk("run8.stale_served.share_of_hits", key, share, "reported (no bar)", "PASS",
            None if share is not None else "no customer hits between samples")
    for name, k, member in (("apistage_stale_serve", "stale_serve", "known_stale"),
                            ("apistage_stale_push", "stale_push", None),
                            ("apistage_stale_withdrawn", "stale_withdrawn", "unarmable")):
        key = RUN8_KEYS[k]
        s = _series(mem, key)
        vals = [_member(v, member) if member else _num(v) for v in s]
        if not [v for v in vals if v is not None]:
            chk(f"run8.{name}_total", key, None, "reported", "FAIL", "not exposed")
            continue
        out[name + "_total"] = _first_last_delta(vals)
        chk(f"run8.{name}_total", key, out[name + "_total"]["delta"], "reported", "PASS")
    key = RUN8_KEYS["stale_serve_age"]
    hs = [h for h in _series(mem, key) if isinstance(h, dict)]
    if not hs:
        chk("run8.stale_serve_age_ms", key, None, "reported", "FAIL", "not exposed")
    else:
        out["stale_serve_age_ms"] = {"count": hs[-1].get("count"),
                                     "p95_bucket": hist_p95_bound(hs[-1]),
                                     "max_ms": hs[-1].get("max_ms")}
        chk("run8.stale_serve_age_ms", key, out["stale_serve_age_ms"], "reported", "PASS")
    key = RUN8_KEYS["stale_push_unarmed"]
    vals = [v for v in (_num(x) for x in _series(mem, key)) if v is not None]
    if not vals:
        chk("run8.stale_push_unarmed_total", key, None, f"== {STALE_PUSH_UNARMED_BAR}",
            "FAIL", "not exposed")
    else:
        out["stale_push_unarmed_total"] = vals[-1]
        chk("run8.stale_push_unarmed_total", key, vals[-1], f"== {STALE_PUSH_UNARMED_BAR}",
            "PASS" if vals[-1] <= STALE_PUSH_UNARMED_BAR else "FAIL",
            "a stale serve pushed with no armed subscriber: the user is never told")
    return out


_BYPASS = ("customer", "debt")


def _q3_admission(mem: list[dict], chk) -> dict:
    """Q3 — users never queue. Per class (background/customer/debt), all from
    /debug/vars maps: queued (gauge), timeouts, admissions (wait-histogram
    count: a bypass flight records one 0 ms wait at admit)."""
    out = {}
    kq, kt, kw = (RUN8_KEYS["admission_queued"], RUN8_KEYS["admission_timeout"],
                  RUN8_KEYS["admission_wait"])
    qs = [v for v in _series(mem, kq) if isinstance(v, dict)]
    ts = [v for v in _series(mem, kt) if isinstance(v, dict)]
    ws = [v for v in _series(mem, kw) if isinstance(v, dict)]
    note = ("structural: a bypass class is admitted before it can enqueue, so 0 is the "
            "expected reading, not a detection; the user-side evidence is nav latency")
    if not qs or not all(c in qs[-1] for c in _BYPASS):
        chk("run8.users_never_queue.queued", kq, None, f"== {BYPASS_QUEUED_BAR}", "FAIL",
            "not exposed")
    else:
        mx = {c: _max([_member(q, c) for q in qs]) for c in ("background",) + _BYPASS}
        out["queued_max"] = mx
        bad = any((mx[c] or 0) > BYPASS_QUEUED_BAR for c in _BYPASS)
        chk("run8.users_never_queue.queued", kq, {c: mx[c] for c in _BYPASS},
            f"== {BYPASS_QUEUED_BAR}", "FAIL" if bad else "PASS", note)
    if not ts or not all(c in ts[-1] for c in _BYPASS):
        chk("run8.users_never_queue.timeout", kt, None, f"== {BYPASS_TIMEOUT_BAR}", "FAIL",
            "not exposed")
    else:
        last = {c: _member(ts[-1], c) for c in ("background",) + _BYPASS}
        out["timeout_total"] = last
        bad = any((last[c] or 0) > BYPASS_TIMEOUT_BAR for c in _BYPASS)
        chk("run8.users_never_queue.timeout", kt, {c: last[c] for c in _BYPASS},
            f"== {BYPASS_TIMEOUT_BAR}", "FAIL" if bad else "PASS", note)
    if ws:
        last = ws[-1]
        adm = {c: (last.get(c) or {}).get("count") for c in ("background",) + _BYPASS}
        bg = last.get("background") or {}
        lowest = _hist_cum(bg, 10)
        out["bypass_vs_throttled"] = {
            "customer_bypass_admissions": adm["customer"],
            "debt_bypass_admissions": adm["debt"],
            "background_admissions": adm["background"],
            # background flights that waited past the lowest bucket (10 ms)
            "background_waited_over_10ms": (bg.get("count") - lowest
                                            if bg.get("count") is not None and lowest is not None
                                            else None),
            "background_timeouts": (out.get("timeout_total") or {}).get("background"),
            "per_class_wait": {c: {"count": (last.get(c) or {}).get("count"),
                                   "p95_bucket": hist_p95_bound(last.get(c) or {}),
                                   "max_ms": (last.get(c) or {}).get("max_ms")}
                               for c in ("background",) + _BYPASS},
            "note": ("a customer/debt max_ms > 0 is a queued background flight a user "
                     "joined (promoted, admitted at once), timed from the leader's start")}
        chk("run8.admission.bypass_vs_throttled", kw, out["bypass_vs_throttled"],
            "reported (no bar)", "PASS")
    for k in ("customer_inflight", "admission_weight", "admission_weight_peak"):
        key = RUN8_KEYS[k]
        vals = [_num(v) for v in _series(mem, key)]
        if k == "customer_inflight":
            vals += [_num(m.get("customer_resolve_inflight")) for m in mem
                     if m.get("kind") == "mem"]
        out[k + "_max"] = _max(vals)
        if out[k + "_max"] is None:
            chk(f"run8.{k}", key, None, "reported", "FAIL", "not exposed")
    return out


def _q4_retry(mem: list[dict], chk, overdue_vals: list) -> dict:
    """Q4 — #740: debts parked (nobody viewing) vs overdue (viewed, late), and
    the viewer-gated retry engine. overdue is gated by the caller."""
    out = {"stale_overdue_total_last": overdue_vals[-1] if overdue_vals else None}
    for k in ("debt_open", "debt_parked", "debt_oldest_age", "retry_chains",
              "retry_viewers", "retry_backoff"):
        key = RUN8_KEYS[k]
        vals = [_num(v) for v in _series(mem, key)]
        vals = [v for v in vals if v is not None]
        if not vals:
            chk(f"run8.740.{k}", key, None, "reported", "FAIL", "not exposed")
            continue
        out[k] = {"max": max(vals), "last": vals[-1]}
    for k in ("debt_retries", "retry_resumed"):
        key = RUN8_KEYS[k]
        vals = [_num(v) for v in _series(mem, key)]
        if not [v for v in vals if v is not None]:
            chk(f"run8.740.{k}", key, None, "reported", "FAIL", "not exposed")
            continue
        out[k] = _first_last_delta(vals)
    for k in ("retry_total", "retry_abandoned"):
        key = RUN8_KEYS[k]
        s = _series(mem, key)
        if not [v for v in s if isinstance(v, dict)]:
            chk(f"run8.740.{k}", key, None, "reported", "FAIL", "not exposed")
            continue
        out[k + "_delta"] = _map_delta(s)
    # Viewer gate. snowplow_stale_retry_total counts retries SCHEDULED
    # (stale_retry.go:227-231, scheduleLocked), not attempts run; each wake
    # re-checks for a viewer and ABANDONS the chain when there is none
    # (stale_retry.go:258-262, abandoned_total{no_viewer}). So "retries rose
    # while no viewer was sampled" is NOT evidence of retries run without a
    # viewer (run 8's 84 "suspect intervals" were exactly that misreading).
    # What /debug/vars can show is scheduled vs abandoned; an attempt run
    # without a viewer is only visible in the logs.
    sched = (out.get("retry_total_delta") or {}).get("genuine") or {}
    aband = out.get("retry_abandoned_delta") or {}
    n_sched = sum(v for v in sched.values() if _num(v) is not None) if sched else None
    out["viewer_gate"] = {
        "genuine_retries_scheduled": n_sched,
        "abandoned_no_viewer": aband.get("no_viewer"),
        "abandoned_evicted": aband.get("evicted"),
        "viewers_max": (out.get("retry_viewers") or {}).get("max"),
        "note": ("stale_retry_total counts retries SCHEDULED, not run; a wake with no "
                 "viewer is abandoned (abandoned_total{no_viewer}). An attempt run "
                 "without a viewer is not observable here: read the snowplow logs.")}
    parked = (out.get("debt_parked") or {}).get("max")
    chk("run8.740.parked_vs_overdue", RUN8_KEYS["debt_parked"],
        {"parked_max": parked, "overdue_total": out["stale_overdue_total_last"]},
        "reported (parked is NOT overdue; overdue gated separately)",
        "PASS" if parked is not None else "FAIL", None if parked is not None else "not exposed")
    return out


def _run9_refresh(mem: list[dict], chk) -> dict:
    """Run 9 (#765): dirty marks per event, refresher throughput and fills by
    reason over the measured window (first → last sample). Report-only; a key
    no sample carries is "not exposed" and FAILS."""
    out = {}
    rows = sorted((m for m in mem if m.get("kind") == "mem"), key=lambda m: m.get("t") or 0)
    dt = (rows[-1]["t"] - rows[0]["t"]) if len(rows) >= 2 else None
    key = RUN9_KEYS["dirty_mark"]
    dm = [v for v in _series(mem, key) if isinstance(v, dict)]
    if not dm:
        chk("run9.dirty_marks_per_event", key, None, "reported", "FAIL", "not exposed")
    else:
        ev = _first_last_delta([_num(v.get("events_total")) for v in dm])
        cls = _map_delta([v.get("by_entry_class") or {} for v in dm])
        marks = sum(x for x in cls.values() if _num(x) is not None) if cls else None
        per = (round(marks / ev["delta"], 2) if ev["delta"] and marks is not None else None)
        out["dirty_marks"] = {"events_delta": ev["delta"], "marks_delta": marks,
                              "marks_per_event": per,
                              "marks_per_event_by_class": (
                                  {c: round(n / ev["delta"], 3) for c, n in cls.items()}
                                  if ev["delta"] else None),
                              "submit_source_delta": _map_delta(
                                  [v.get("submit_source") or {} for v in dm])}
        chk("run9.dirty_marks_per_event", key, per, "reported (no bar)", "PASS",
            None if per is not None else "no dirty-mark events between samples")
    thr = {}
    for k in ("enqueue", "completed", "floored", "remarked", "d2f_samples"):
        key = RUN9_KEYS[k]
        vals = [_num(v) for v in _series(mem, key)]
        if not [v for v in vals if v is not None]:
            chk(f"run9.refresher.{k}", key, None, "reported", "FAIL", "not exposed")
            continue
        d = _first_last_delta(vals)
        thr[k] = dict(d, per_s=round(d["delta"] / dt, 3) if d["delta"] is not None and dt else None)
    out["refresher"] = thr
    key = RUN9_KEYS["queue_depth"]
    q = [v for v in (_num(x) for x in _series(mem, key)) if v is not None]
    if not q:
        q = [v for v in (_num(m.get("refresher_queue_depth")) for m in rows) if v is not None]
    if not q:
        chk("run9.refresher.queue_depth", key, None, "reported", "FAIL", "not exposed")
    else:
        out["queue_depth"] = {"p50": pct(q, 50), "p90": pct(q, 90), "max": max(q)}
    key = RUN9_KEYS["fills_by_reason"]
    fr = _series(mem, key)
    if not [v for v in fr if isinstance(v, dict)]:
        chk("run9.fills_by_reason", key, None, "reported", "FAIL", "not exposed")
    else:
        out["fills_by_reason_delta"] = _map_delta(fr)
    return out


# Checks that only mean something once a viewer existed and a stale serve
# happened (#764). Without that, a PASS there is "never ran", not "healthy".
EXERCISE_DEPENDENT_CHECKS = ("run8.stale_to_push.p95", "run8.stale_to_push.max",
                             "run8.stale_push_unarmed_total", "run8.stale_overdue_total",
                             "run8.740.parked_vs_overdue")


def client_delivery(fresh: list[dict] | None, push_refetches: list[dict] | None,
                    viewer_stats: list[dict] | None) -> dict:
    """What the CLIENTS observed of #710's push path (#764): streams opened,
    `refresh` frames received, refetches they triggered, and armed probe
    samples whose push arrived (push_ms set). Server counters are not used:
    snowplow_stale_retry_viewers counts viewers on FAILING retry chains only,
    so it reads 0 in a healthy run with 1000 armed tabs."""
    vs = viewer_stats or []
    pr = push_refetches or []
    fr = [f for f in (fresh or []) if f.get("armed")]
    return {"streams_opened": sum(int(v.get("streams_opened") or 0) for v in vs),
            "frames": sum(int(v.get("frames") or 0) for v in vs),
            "push_refetches": len(pr),
            "probe_armed_samples": len(fr),
            # #817 re-gate: delivery to a PASSIVE tab, not to the polling probe
            # (which re-arms on every poll); the probe's own count is reported
            "probe_push_samples": sum(1 for f in fr if passive_push(f)),
            "probe_push_samples_polling": sum(1 for f in fr if f.get("push_ms") is not None)}


def _exercised_710_740(q2: dict, q4: dict, chk, checks: list[dict],
                       delivery: dict) -> dict:
    """Did the #710 stale-then-push path run END TO END? Exercised requires
    BOTH a stale serve (snowplow's apistage_stale_serve_total) AND client-
    observed delivery: viewers opened streams, `refresh` frames reached them
    and triggered refetches, and the armed probe saw pushes. Anything less
    turns every dependent PASS into INCONCLUSIVE (a FAIL stays a FAIL)."""
    serves = (q2.get("apistage_stale_serve_total") or {}).get("last")
    missing = []
    if not serves:
        missing.append("no stale serve (apistage_stale_serve_total 0)")
    if not delivery["streams_opened"]:
        missing.append("no client /refreshes stream")
    if not (delivery["frames"] and delivery["push_refetches"]):
        missing.append("no refresh frame reached a client (viewer_stats.frames / push_refetch)")
    if not delivery["probe_push_samples"]:
        missing.append("no armed probe sample received a push a passive tab would get "
                       "(control_push_ms, or push_ms on arm generation 0)")
    ok = not missing
    out = {"stale_serve_total_last": serves, **delivery,
           "server_retry_viewers_max": (q4.get("retry_viewers") or {}).get("max"),
           "exercised": ok, "missing": missing}
    if not ok:
        why = ("NOT EXERCISED (#764): " + "; ".join(missing)
               + " — this PASS would mean 'never ran'")
        for c in checks:
            if c["check"] in EXERCISE_DEPENDENT_CHECKS and c["result"] == "PASS":
                c["result"] = "INCONCLUSIVE"
                c["why"] = why + (f" ({c['why']})" if c.get("why") else "")
    chk("run8.710_740_exercised", RUN8_KEYS["stale_serve"], out,
        "a stale serve AND client-observed delivery",
        "PASS" if ok else "INCONCLUSIVE", None if ok else "; ".join(missing))
    return out


def run8_report(navs: list[dict], mem: list[dict], tops: list[dict],
                pods: list[dict] | None, *, fresh: list[dict] | None = None,
                push_refetches: list[dict] | None = None,
                viewer_stats: list[dict] | None = None) -> tuple[dict, list[dict]]:
    """(report, checks). Checks: PASS / FAIL / INCONCLUSIVE."""
    checks: list[dict] = []
    builds = [m["extra"].get(RUN8_KEYS["build_info"]) for m in mem
              if m.get("kind") == "mem" and RUN8_KEYS["build_info"] in (m.get("extra") or {})]
    build = builds[-1] if builds else None

    def chk(name, key, value, bar, result, why=None):
        c = {"check": name, "key": key, "value": value, "bar": bar,
             "result": result, "build": build}
        if why:
            c["why"] = why
        checks.append(c)

    # ── memory under the two bursts ──────────────────────────────────────
    limit = None
    for pr in pods or []:
        raw = (pr.get("limits") or {}).get("memory")
        try:
            limit = _parse_quantity(raw) or limit
        except ValueError as e:
            chk("run8.memory_limit", "limits.memory", raw, "a Kubernetes quantity", "FAIL",
                f"snowplow's memory limit cannot be read ({e}): the burst shares against it are unknown")
    unread = [t for t in tops or [] if t.get("rss_unreadable")]
    if unread:
        chk("run8.top_samples", "top", len(unread), "every sample a Kubernetes quantity", "FAIL",
            f"{len(unread)} kubectl top sample(s) unreadable, the first: {unread[0]['rss_unreadable']}")
    windows = {}
    for kind, label in (("first_load", "first_load_burst"),
                        ("composite_first_load", "composite_page_burst")):
        starts = [n["start"] for n in navs if n.get("nav") == kind]
        if not starts:
            windows[label] = None
            continue
        t0 = min(starts)
        w = _window_peaks(mem, tops, t0, t0 + BURST_WINDOW_S)
        w["window"] = [t0, t0 + BURST_WINDOW_S]
        w["navs"] = sum(1 for n in navs if n.get("nav") == kind
                        and t0 <= n["start"] < t0 + BURST_WINDOW_S)
        windows[label] = w
    overall = _window_peaks(mem, tops, float("-inf"), float("inf"))
    peak_rss = overall["rss_bytes_peak"]
    peak_sys = overall["sys_mb_peak"] * 1048576 if overall["sys_mb_peak"] else None
    risk = {"limit_bytes": limit,
            "peak_rss_bytes": peak_rss,
            "peak_rss_share_of_limit": round(peak_rss / limit, 3) if peak_rss and limit else None,
            "peak_go_sys_bytes": peak_sys,
            "peak_go_sys_share_of_limit": round(peak_sys / limit, 3) if peak_sys and limit else None,
            "peak_heap_inuse_mb": overall["heap_inuse_mb_peak"],
            "windows": windows,
            "note": "Diego decides the accepted memory risk from these shares (#710 ruling 2)."}
    if windows.get("composite_page_burst") is None:
        chk("run8.composite_page_burst_ran", None, None, "ran", "FAIL",
            "no composite_first_load navigation recorded")
    if windows.get("first_load_burst") is None:
        chk("run8.first_load_burst_ran", None, None, "ran", "FAIL",
            "no first_load navigation recorded")
    for gate, k in (("content_fill", "fill"), ("nested_resolve", "nested")):
        key = RUN8_KEYS[f"{k}_over_ceiling"]
        seen = _extra_values(mem, key) + _extra_values(mem, RUN8_KEYS[f"{k}_over_ceiling_peak"])
        if not seen:
            chk(f"run8.{gate}.over_ceiling_bytes", key, None, "exposed", "FAIL", "not exposed")
        else:
            vals = [w.get(f"{k}_over_ceiling_bytes_peak") for w in windows.values() if w]
            chk(f"run8.{gate}.over_ceiling_bytes", key, max([v for v in vals if v is not None], default=None),
                "reported (decision: Diego)", "PASS")

    # ── stale_to_push (D2): p95 <= 3 s, max <= 10 s; gap to the 1 s goal ──
    key = RUN8_KEYS["stale_to_push"]
    hs = _extra_values(mem, key)
    h = hs[-1] if hs else None
    stp = None
    if h is None:
        chk("run8.stale_to_push.p95", key, None, f"<= {STALE_TO_PUSH_P95_BAR_MS}", "FAIL", "not exposed")
        chk("run8.stale_to_push.max", key, None, f"<= {STALE_TO_PUSH_MAX_BAR_MS}", "FAIL", "not exposed")
    else:
        f2500, f5000, f1000 = (hist_fraction_le(h, 2500), hist_fraction_le(h, 5000),
                               hist_fraction_le(h, 1000))
        p95 = hist_p95_bound(h)
        stp = {"count": h.get("count"), "p95_bucket": p95, "max_ms": h.get("max_ms"),
               "fraction_le_1000": f1000, "fraction_le_2500": f2500,
               "gap_to_1s_goal": (None if f1000 is None else
                                  f"{round((1 - f1000) * 100, 1)}% of pushes slower than 1 s")}
        f3000 = hist_fraction_le(h, STALE_TO_PUSH_P95_BAR_MS)
        stp["fraction_le_3000"] = f3000
        if not h.get("count"):
            chk("run8.stale_to_push.p95", key, None, f"<= {STALE_TO_PUSH_P95_BAR_MS}",
                "INCONCLUSIVE", "no stale pushes observed")
        elif f3000 is not None:
            # 2b's bounds are exactly 1000/3000/10000 (architect-ch): with a
            # le_3000 bucket the bar is DECIDABLE.
            chk("run8.stale_to_push.p95", key, p95, f"<= {STALE_TO_PUSH_P95_BAR_MS}",
                "PASS" if f3000 >= 0.95 else "FAIL",
                f"fraction <= 3000 ms = {f3000}")
        elif f2500 is not None and f2500 >= 0.95:
            chk("run8.stale_to_push.p95", key, p95, f"<= {STALE_TO_PUSH_P95_BAR_MS}", "PASS")
        elif f5000 is not None and f5000 >= 0.95:
            chk("run8.stale_to_push.p95", key, p95, f"<= {STALE_TO_PUSH_P95_BAR_MS}", "INCONCLUSIVE",
                "p95 <= 5000 (bucket), INCONCLUSIVE vs 3 s")
        else:
            chk("run8.stale_to_push.p95", key, p95, f"<= {STALE_TO_PUSH_P95_BAR_MS}", "FAIL")
        mx = h.get("max_ms")
        chk("run8.stale_to_push.max", key, mx, f"<= {STALE_TO_PUSH_MAX_BAR_MS}",
            "PASS" if mx is not None and mx <= STALE_TO_PUSH_MAX_BAR_MS else "FAIL")

    # ── stale_overdue_total: GATED at 0 (#740: parked debt is NOT overdue) ─
    # Read as the absolute last value — cumulative since the pre-measure
    # reboot, so it is stricter than the in-run delta (also reported).
    key = RUN8_KEYS["stale_overdue"]
    ov_vals = [_num(v) for v in _series(mem, key)]
    ov_vals = [v for v in ov_vals if v is not None]
    overdue = (ov_vals[-1] - ov_vals[0]) if len(ov_vals) >= 2 else (ov_vals[0] if ov_vals else None)
    if not ov_vals:
        chk("run8.stale_overdue_total", key, None, f"== {STALE_OVERDUE_BAR}", "FAIL", "not exposed")
    else:
        chk("run8.stale_overdue_total", key, ov_vals[-1], f"== {STALE_OVERDUE_BAR}",
            "PASS" if ov_vals[-1] <= STALE_OVERDUE_BAR else "FAIL",
            f"since the reboot; in-run delta {overdue}")

    q2 = _q2_stale(mem, chk)
    q3 = _q3_admission(mem, chk)
    q4 = _q4_retry(mem, chk, ov_vals)
    exercised = _exercised_710_740(q2, q4, chk, checks,
                                   client_delivery(fresh, push_refetches, viewer_stats))
    run9 = _run9_refresh(mem, chk)

    # ── background admission wait (and customer: users never queue) ──────
    key = RUN8_KEYS["admission_wait"]
    ws = _extra_values(mem, key)
    wait = None
    if not ws:
        chk("run8.admission_wait_ms.background", key, None, "reported", "FAIL", "not exposed")
    else:
        last = ws[-1] if isinstance(ws[-1], dict) else {}
        wait = {cls: {"count": hh.get("count"), "p95_bucket": hist_p95_bound(hh),
                      "max_ms": hh.get("max_ms")} for cls, hh in last.items()
                if isinstance(hh, dict)}
        chk("run8.admission_wait_ms.background", key, wait.get("background"), "reported",
            "PASS" if "background" in wait else "FAIL",
            None if "background" in wait else "no background class in the map")

    # ── refresher dirty_to_fresh (windowed gauges: max over the whole run) ─
    d2f = {}
    for k in ("dirty_to_fresh_p95", "dirty_to_fresh_max"):
        key = RUN8_KEYS[k]
        vals = [_num(v) for v in _extra_values(mem, key)]
        vals = [v for v in vals if v is not None]
        d2f[k + "_max_over_samples"] = max(vals) if vals else None
        if not vals:
            chk(f"run8.refresher.{k}", key, None, "reported", "FAIL", "not exposed")
    # A restart RESETS every cumulative-since-boot key (histograms, *_total,
    # *_peak): a last-sample read would report only the post-restart tail and
    # could PASS. An OOMKill is the run-8 HEADLINE result, so every run-8
    # check becomes RESTARTED → FAIL, with the restart and the pre-restart peak.
    restart = detect_restart(mem, pods)
    if restart is not None:
        t_r = restart["t"]
        before = [m for m in mem if m.get("kind") == "mem" and t_r is not None
                  and (m.get("t") or 0) < t_r]
        heap_b = [m["heap_inuse_mb"] for m in before if m.get("heap_inuse_mb") is not None]
        sys_b = [m["sys_mb"] for m in before if m.get("sys_mb") is not None]
        rss_b = [t["rss_bytes"] for t in tops if t_r is not None and (t.get("t") or 0) < t_r
                 and t.get("rss_bytes") is not None]
        restart["peak_heap_inuse_mb_before"] = max(heap_b) if heap_b else None
        restart["peak_sys_mb_before"] = max(sys_b) if sys_b else None
        restart["peak_rss_bytes_before"] = max(rss_b) if rss_b else None
        if restart["peak_rss_bytes_before"] and limit:
            restart["peak_rss_share_of_limit_before"] = round(restart["peak_rss_bytes_before"] / limit, 3)
        for c in checks:
            if c["result"] != "FAIL":
                c["result"] = "FAIL"
            c["why"] = ("RESTARTED: snowplow restarted during the run; cumulative counters "
                        "reset, so this reading covers only part of the run"
                        + (f" ({c['why']})" if c.get("why") and not c["why"].startswith("RESTARTED") else ""))
        checks.insert(0, {"check": "run8.no_restart", "key": None, "value": restart["signals"],
                          "bar": "no restart", "result": "FAIL", "build": build,
                          "why": "RESTARTED — the OOMKill/restart is the run-8 headline result"})
    report = {"memory_risk": risk, "stale_to_push": stp, "stale_overdue_delta": overdue,
              "stale_overdue_last": ov_vals[-1] if ov_vals else None,
              "q2_stale": q2, "q3_users_never_queue": q3, "q4_retry_740": q4,
              "exercised_710_740": exercised, "run9_refresh": run9,
              "restart": restart,
              "admission_wait_ms": wait, "refresher_dirty_to_fresh": d2f, "build": build,
              "keys": RUN8_KEYS}
    return report, checks


def push_report(fresh: list[dict]) -> dict:
    """Per label, the ARMED probe's mutate → `refresh` frame time (#764).
    Report-only: the #710 bar is snowplow's own stale_to_push histogram."""
    out = {}
    for label in sorted({f.get("label", "?") for f in fresh if f.get("armed")}):
        rows = [f for f in fresh if f.get("label") == label and f.get("armed")
                and f.get("valid") is not False]
        push = [f["push_ms"] for f in rows if f.get("push_ms") is not None]
        out[label] = {"samples": len(rows), "pushed": len(push),
                      "no_push_within_budget": len(rows) - len(push),
                      "p50_ms": pct(push, 50), "p95_ms": pct(push, 95),
                      "max_ms": max(push) if push else None}
        # #817 re-gate: the probe re-arms on a POLL, which a passive tab never
        # does. Split its pushes by arm generation (0 = the arm a passive tab
        # also holds), and report the never-re-armed control beside it.
        gens = sorted({f["arm_gen"] for f in rows if f.get("arm_gen") is not None})
        if gens:
            out[label]["by_arm_gen"] = {
                str(g): {"samples": sum(1 for f in rows if f.get("arm_gen") == g),
                         "pushed": sum(1 for f in rows if f.get("arm_gen") == g
                                       and f.get("push_ms") is not None)}
                for g in gens}
            out[label]["rearmed_during_sample"] = sum(1 for f in rows if f.get("rearmed_during"))
        ctl = [f for f in rows if "control_push_ms" in f]
        if ctl:
            cpush = [f["control_push_ms"] for f in ctl if f["control_push_ms"] is not None]
            out[label]["control"] = {
                "samples": len(ctl), "pushed": len(cpush),
                "p50_ms": pct(cpush, 50), "p95_ms": pct(cpush, 95),
                # #819 measured: samples after the probe's key rotated
                # (arm_gen > 0) that the passive tab got NO push for
                "no_push_after_rotation": sum(1 for f in ctl if (f.get("arm_gen") or 0) > 0
                                              and f["control_push_ms"] is None)}
    return out


def fresh_viewer_report(fv: list[dict]) -> dict:
    """The probe's viewer (#817): its arms and stream states, every key
    rotation BOUNDED (the last poll that saw the old key .. the first that saw
    the new one) and every disarm; the passive control's states beside it."""
    def states(rows):
        return {s: sum(1 for v in rows if v.get("state") == s)
                for s in sorted({v["state"] for v in rows if v.get("state")})}
    probe = [v for v in fv if v.get("role", "probe") == "probe"]
    return {"arms": sum(1 for v in fv if v.get("armed") is True),
            "states": states(probe),
            "control_states": states([v for v in fv if v.get("role") == "control"]),
            "key_rotations": [{"after": v.get("last_old_t"), "by": v.get("first_new_t", v.get("t"))}
                              for v in probe if v.get("state") == "key_rotated"],
            "disarmed_no_headers_t": [v.get("t") for v in probe
                                      if v.get("state") == "disarmed_no_headers"]}


def passive_push(f: dict) -> bool:
    """A push a PASSIVE tab would have received: the never-re-armed control's,
    or (without a control) one on arm generation 0, before any re-arm."""
    if "control_push_ms" in f:
        return f["control_push_ms"] is not None
    return f.get("push_ms") is not None and (f.get("arm_gen") or 0) == 0


def push_refetch_report(rows: list[dict]) -> dict | None:
    """The driver's viewers: refetches triggered by `refresh` frames (#764)."""
    if not rows:
        return None
    ok = [r for r in rows if r.get("status") == 200]
    return {"refetches": len(rows), "non_200": len(rows) - len(ok),
            "users": len({r.get("user") for r in rows}),
            "wall_p95_ms": pct([r.get("wall_ms") for r in ok], 95),
            "start_lag_p95_ms": pct([r.get("start_lag_ms") for r in rows], 95)}


def _unmeasured(why: str) -> dict:
    return {"status": "UNMEASURED", "why": why}


def refresher_gauges_report(vars_series: list[dict], mem: list[dict], k6_driver: bool) -> dict:
    """The server's refresher queue depth and windowed dirty-to-fresh p95, from
    the driver's own /debug/vars samples: the load606 driver's `vars` records,
    or (the k6 driver, which has no such sampler: run 20 read null) mem606's
    samples. A field whose gauge is in no sample is UNMEASURED with why, never
    null. #1066."""
    if k6_driver:
        src = "mem606's /debug/vars samples"
        rows = sorted((m for m in mem if m.get("kind") == "mem" and m.get("vars_status") == 200),
                      key=lambda m: m.get("t") or 0)
        rows = [{"refresher_queue_depth": m.get("refresher_queue_depth"),
                 "dirty_to_fresh_p95_ms": (m.get("extra") or {}).get(RUN8_KEYS["dirty_to_fresh_p95"])}
                for m in rows]
    else:
        src, rows = "the load606 driver's /debug/vars samples", vars_series

    def series(field, key):
        vals = [v for v in (_num(r.get(field)) for r in rows) if v is not None]
        why = None if vals else (f"{key} is in none of the {len(rows)} {src}" if rows
                                 else f"{src}: none recorded")
        return vals, why

    q, q_why = series("refresher_queue_depth", "snowplow_refresher_queue_depth")
    p, p_why = series("dirty_to_fresh_p95_ms", RUN8_KEYS["dirty_to_fresh_p95"])
    return {"refresher_queue_depth_max": max(q) if q else _unmeasured(q_why),
            "refresher_queue_depth_last": q[-1] if q else _unmeasured(q_why),
            "server_dirty_to_fresh_p95_ms_max_window": max(p) if p else _unmeasured(p_why),
            "server_dirty_to_fresh_p95_ms_median_window": pct(p, 50) if p else _unmeasured(p_why),
            "refresher_gauges_source": f"{src} ({len(rows)})"}


def refresher_tiers_report(mem: list[dict], fresh: list[dict] | None) -> dict:
    """#1085, report only: per phase (run_phases, "churn" summing the churn phases, "all"), the
    deltas of the refresher's per-tier completions and of its viewed reserve's parks, and the max
    and median of the four dirty-age gauges, from mem606's /debug/vars samples. Each value a build
    does not publish is UNMEASURED with why, never zero: #1244 builds carry the completions and the
    ages without the reserve, older builds none of them. `lines` is what the paired verdict prints."""
    mems = [m for m in mem if m.get("kind") == "mem"]
    out: dict = {"source": f"mem606's /debug/vars samples ({len(mems)})"}
    for name in REFRESHER_TIER_COUNTERS:
        key = TIER_KEYS[name]

        def one(m, key=key):
            v = _num((m.get("extra") or {}).get(key))
            return None if v is None else {"n": v}
        r = _phase_counter_report(mem, fresh, key, one)
        out[name] = (_unmeasured(f"{key} is in none of the {len(mems)} mem606 samples: this build does not "
                                 f"publish it, or mem606 did not capture it")
                     if r["status"] != "present" else
                     {"by_phase": {ph: v["counters"].get("n", 0) for ph, v in r["by_phase"].items()},
                      "restarts": r["restarts"], "samples": r["samples"]})
    phases = run_phases(mem, fresh)
    order = [n for n, _, _ in phases] + ["steady"]
    for name in REFRESHER_TIER_GAUGES:
        key = TIER_KEYS[name]
        by: dict[str, list] = {}
        for m in sorted(mems, key=lambda m: m.get("t") or 0):
            v = _num((m.get("extra") or {}).get(key))
            if v is not None and m.get("t") is not None:
                by.setdefault(_phase_of(m["t"], phases), []).append(v)
        if not by:
            out[name] = _unmeasured(f"{key} is in none of the {len(mems)} mem606 samples: this build does not "
                                    f"publish it, or mem606 did not capture it")
            continue
        groups = {n: by[n] for n in order if n in by}
        churn = [v for n, vs in by.items() if n.startswith("churn:") for v in vs]
        if churn:
            groups["churn"] = churn
        groups["all"] = [v for vs in by.values() for v in vs]
        out[name] = {"by_phase": {n: {"max": max(vs), "median": pct(vs, 50), "samples": len(vs)}
                                  for n, vs in groups.items()}}
    out["lines"] = refresher_tier_lines(out)
    return out


def _report_only(fn, *args):
    """A report-only section never changes, nor stops, the verdict: its failure is its own content."""
    try:
        return fn(*args)
    except Exception as e:  # noqa: BLE001
        return {"error": f"{type(e).__name__}: {e}", "lines": [f"report failed: {type(e).__name__}: {e}"]}


def refresher_tier_lines(r: dict) -> list[str]:
    """One line per value: a counter's delta per phase, a gauge's max / median per phase."""
    lines = []
    for name in REFRESHER_TIER_COUNTERS + REFRESHER_TIER_GAUGES:
        v = r.get(name) or {}
        if v.get("status") == "UNMEASURED":
            lines.append(f"{name}: UNMEASURED ({v['why']})")
        elif name in REFRESHER_TIER_COUNTERS:
            lines.append(f"{name}: " + ", ".join(f"{ph} {n:g}" for ph, n in v["by_phase"].items())
                         + (f" ({v['restarts']} restart(s) spanned)" if v.get("restarts") else ""))
        else:
            lines.append(f"{name} (ms, max / median): " + ", ".join(
                f"{ph} {g['max']:g} / {g['median']:g}" for ph, g in v["by_phase"].items()))
    return lines


def _egress_counters(m: dict) -> dict | None:
    """snowplow_egress_connections {egress: {protocol: {opened, handovers}}} as egress/protocol/field."""
    v = (m.get("extra") or {}).get(EGRESS_KEYS["connections"])
    if not isinstance(v, dict):
        return None
    out = {}
    for egress, protos in v.items():
        for proto, c in (protos.items() if isinstance(protos, dict) else ()):
            if isinstance(c, dict):
                for f in ("opened", "handovers"):
                    out[f"{egress}/{proto}/{f}"] = _num(c.get(f))
    return out


def _retry_counters(m: dict) -> dict | None:
    """snowplow_endpoint_retries_total {site: {cause: n}} as site/cause."""
    v = (m.get("extra") or {}).get(EGRESS_KEYS["retries"])
    if not isinstance(v, dict):
        return None
    return {f"{site}/{cause}": _num(n) for site, causes in v.items()
            for cause, n in (causes.items() if isinstance(causes, dict) else ())}


def _absent(key: str, n: int) -> dict:
    return {"status": "ABSENT", "why": f"{key} is in none of the {n} mem606 samples: an image that does not "
                                       f"publish it, or mem606 did not capture it; absent, not 0"}


def egress_connections_report(mem: list[dict], fresh: list[dict] | None) -> dict:
    """Run 23 (#1189), INFO only, never judged: per phase (run_phases, "churn" summing the churn
    phases, "all" the whole measure), per egress and protocol, the connections opened and the
    hand-overs (deltas over mem606's /debug/vars samples, a restart's pair counted from 0), and the
    reuse share = 1 - opened / handovers (#847: read it over a whole phase; no hand-over, no share).
    With them the endpoint retries by site and cause (#1088): a Go 1.27 drain shows only where a
    body is closed early, and a retried 5xx / 429 is one. A build that publishes neither is ABSENT,
    never 0. `lines` (the whole measure) is what run606 and the paired verdict print."""
    n = sum(1 for m in mem if m.get("kind") == "mem")
    out: dict = {"result": "INFO", "source": f"mem606's /debug/vars samples ({n})"}
    lines = []
    r = _phase_counter_report(mem, fresh, EGRESS_KEYS["connections"], _egress_counters)
    if r["status"] != "present":
        out["connections"] = _absent(EGRESS_KEYS["connections"], n)
        lines.append(f"INFO egress connections: ABSENT ({out['connections']['why']})")
    else:
        by_phase = {}
        for ph, v in r["by_phase"].items():
            cells: dict[str, dict] = {}
            for k, x in v["counters"].items():
                cell, f = k.rsplit("/", 1)
                cells.setdefault(cell, {"opened": 0, "handovers": 0})[f] = x
            for c in cells.values():
                c["reuse_share"] = round(1 - c["opened"] / c["handovers"], 6) if c["handovers"] else None
            by_phase[ph] = {"seconds": v["seconds"], "cells": dict(sorted(cells.items()))}
        out["connections"] = {"status": "present", "by_phase": by_phase, "restarts": r["restarts"],
                              "samples": r["samples"]}
        whole = by_phase["all"]
        for cell, c in whole["cells"].items():
            share = "n/a (no hand-over)" if c["reuse_share"] is None else f"{c['reuse_share']:.2%}"
            lines.append(f"INFO egress connections {cell} (whole measure, {whole['seconds']:g} s): opened "
                         f"{c['opened']:g}, handovers {c['handovers']:g}, reuse share {share}")
        if r["restarts"]:
            lines.append(f"INFO egress connections: {r['restarts']} restart(s) spanned (each pair after one "
                         f"counted from 0)")
    rr = _phase_counter_report(mem, fresh, EGRESS_KEYS["retries"], _retry_counters)
    if rr["status"] != "present":
        out["retries"] = _absent(EGRESS_KEYS["retries"], n)
        lines.append(f"INFO endpoint retries: ABSENT ({out['retries']['why']})")
    else:
        out["retries"] = {"status": "present", "restarts": rr["restarts"], "samples": rr["samples"],
                          "by_phase": {ph: {"seconds": v["seconds"], "retries": dict(sorted(v["counters"].items()))}
                                       for ph, v in rr["by_phase"].items()}}
        got = {k: x for k, x in out["retries"]["by_phase"]["all"]["retries"].items() if x}
        lines.append("INFO endpoint retries (whole measure): " + (", ".join(f"{k} {x:g}" for k, x in got.items())
                                                                  or "none"))
    out["lines"] = lines
    return out


def _resolve_memo_counters(m: dict) -> dict | None:
    """snowplow_resolve_memo's lookup and would-join members, or None when the
    sample has none of them (an image that predates them publishes the map
    with its gauges only)."""
    v = (m.get("extra") or {}).get(RESOLVE_MEMO_KEY)
    if not isinstance(v, dict) or not any(k in v for k in RESOLVE_MEMO_COUNTERS):
        return None
    return {k: _num(v.get(k)) for k in RESOLVE_MEMO_COUNTERS}


def _share(n, d) -> float | None:
    return round(n / d, 6) if d else None


def resolve_memo_report(mem: list[dict], fresh: list[dict] | None) -> dict:
    """INFO only, never judged: the refresher memo per phase (run_phases, "churn"
    summing the churn phases, "all" the whole measure) — hits, misses (stale
    included), stale misses and would-joins (deltas over mem606's /debug/vars
    samples, a restart's pair counted from 0), with the hit share
    hits / (hits + misses) and the would-join share would_join / misses: the
    share of the memo's produces an in-flight join would have removed (a joiner
    counts only when its leader's body was still fresh at hand-over). An image
    without the counters is ABSENT, never 0. `lines` is the whole measure."""
    n = sum(1 for m in mem if m.get("kind") == "mem")
    out: dict = {"result": "INFO", "source": f"mem606's /debug/vars samples ({n})"}
    r = _phase_counter_report(mem, fresh, RESOLVE_MEMO_KEY, _resolve_memo_counters)
    if r["status"] != "present":
        out["memo"] = {"status": "ABSENT",
                       "why": f"{RESOLVE_MEMO_KEY} lookup counters are in none of the {n} mem606 samples: an "
                              f"image that does not publish them, or mem606 did not capture them; absent, not 0"}
        out["lines"] = [f"INFO resolve memo: ABSENT ({out['memo']['why']})"]
        return out
    by_phase = {}
    for ph, v in r["by_phase"].items():
        c = {k.removesuffix("_total"): v["counters"].get(k, 0) for k in RESOLVE_MEMO_COUNTERS}
        c["hit_share"] = _share(c["hits"], c["hits"] + c["misses"])
        c["would_join_share"] = _share(c["would_join"], c["misses"])
        by_phase[ph] = {"seconds": v["seconds"], **c}
    out["memo"] = {"status": "present", "by_phase": by_phase, "restarts": r["restarts"], "samples": r["samples"]}
    w = by_phase["all"]

    def pct(x):
        return "n/a" if x is None else f"{x:.2%}"
    lines = [f"INFO resolve memo (whole measure, {w['seconds']:g} s): hits {w['hits']:g}, misses {w['misses']:g} "
             f"(stale {w['stale_misses']:g}), hit share {pct(w['hit_share'])}",
             f"INFO resolve memo would-join (whole measure): {w['would_join']:g} of {w['misses']:g} misses "
             f"({pct(w['would_join_share'])}) would have been saved by joining their key's in-flight produce "
             f"(its body still fresh at hand-over)"]
    if r["restarts"]:
        lines.append(f"INFO resolve memo: {r['restarts']} restart(s) spanned (each pair after one counted from 0)")
    out["lines"] = lines
    return out


def _customer_serves_counters(m: dict) -> dict | None:
    """One mem sample's customer serves, flat: serves/<handler>/<outcome> (class_warm summed) and
    cold/<handler>/<cause>; None when the sample has neither expvar."""
    extra = m.get("extra") or {}
    serves, cold = extra.get(CUSTOMER_SERVES_KEY), extra.get(CUSTOMER_COLD_KEY)
    if not isinstance(serves, dict) and not isinstance(cold, dict):
        return None
    out: dict = {}
    for h, by_outcome in (serves if isinstance(serves, dict) else {}).items():
        for oc, by_class in (by_outcome if isinstance(by_outcome, dict) else {}).items():
            out[f"serves/{h}/{oc}"] = (sum(x for x in (_num(v) for v in by_class.values()) if x is not None)
                                       if isinstance(by_class, dict) else _num(by_class))
    for h, by_cause in (cold if isinstance(cold, dict) else {}).items():
        for cause, n in (by_cause if isinstance(by_cause, dict) else {}).items():
            out[f"cold/{h}/{cause}"] = _num(n)
    return out


def customer_serves_report(mem: list[dict], fresh: list[dict] | None = None) -> dict:
    """INFO only, never judged: snowplow's customer serves by outcome and, for the cold ones, by cause, over the
    load: the delta from the first /debug/vars sample taken once the load was detected (memwatch's load_detected;
    else the first sample) to the last (a restart's pair counted from 0, like every phase counter). Per handler:
    fresh / stale / cold / refused and cold by cause, with each outcome's share of the counted serves. An image
    without the counters is ABSENT, never 0. `lines` is what the run log prints."""
    n = sum(1 for m in mem if m.get("kind") == "mem")
    out: dict = {"result": "INFO", "source": f"mem606's /debug/vars samples ({n}): {CUSTOMER_SERVES_KEY}, "
                                             f"{CUSTOMER_COLD_KEY}"}
    anchor = next((m["t"] for m in sorted(mem, key=lambda m: m.get("t") or 0)
                   if m.get("kind") == "mem" and m.get("load_detected")), None)
    window = [m for m in mem if anchor is None or m.get("kind") != "mem" or (m.get("t") or 0) >= anchor]
    r = _phase_counter_report(window, fresh, CUSTOMER_SERVES_KEY, _customer_serves_counters)
    if r["status"] != "present":
        out["serves"] = {"status": "ABSENT",
                         "why": f"{CUSTOMER_SERVES_KEY} is in none of the {n} mem606 samples: an image without "
                                f"snowplow #1265, or mem606 did not capture it; absent, not 0"}
        out["lines"] = [f"INFO customer serves: ABSENT ({out['serves']['why']})"]
        return out
    c = r["by_phase"]["all"]["counters"]
    by_handler: dict[str, dict] = {}
    for k, v in c.items():
        kind, h, name = k.split("/", 2)
        by_handler.setdefault(h, {"outcomes": {}, "cold_by_cause": {}})[
            "outcomes" if kind == "serves" else "cold_by_cause"][name] = v
    for h in by_handler.values():
        counted = sum(h["outcomes"].get(o, 0) for o in ("fresh", "stale", "cold"))
        h["counted"] = counted
        h["shares"] = {o: _share(h["outcomes"].get(o, 0), counted) for o in ("fresh", "stale", "cold")}
        h["cold_causes_sum"] = sum(h["cold_by_cause"].values())
    out["serves"] = {"status": "present", "window_from": anchor, "seconds": r["by_phase"]["all"]["seconds"],
                     "by_handler": by_handler, "restarts": r["restarts"], "samples": r["samples"]}
    lines = []
    for hn, h in sorted(by_handler.items()):
        sh = h["shares"]
        lines.append(f"INFO customer serves {hn} (load window, {out['serves']['seconds']:g} s): "
                     + ", ".join(f"{o} {h['outcomes'].get(o, 0):g}" for o in ("fresh", "stale", "cold", "refused"))
                     + "; shares of counted: " + ", ".join(f"{o} {'n/a' if sh[o] is None else f'{sh[o]:.1%}'}"
                                                           for o in ("fresh", "stale", "cold")))
        causes = {k: v for k, v in sorted(h["cold_by_cause"].items()) if v}
        lines.append(f"INFO customer serves {hn} cold by cause: "
                     + (", ".join(f"{k} {v:g}" for k, v in causes.items()) or "none"))
    if r["restarts"]:
        lines.append(f"INFO customer serves: {r['restarts']} restart(s) spanned (each pair after one counted from 0)")
    out["lines"] = lines
    return out


def push_refetch_field(rows: list[dict], src: str) -> dict:
    """push_refetch_report over the driver's viewers' records, or UNMEASURED
    with why (#1066): none recorded is not none happened."""
    r = push_refetch_report(rows)
    return ({"status": "present", "source": src, **r} if r is not None
            else _unmeasured(f"no push_refetch record in {src}"))


def _check(name, value, op, bar, checks):
    if value is None:
        checks.append({"check": name, "value": None, "bar": bar,
                       "result": "FAIL", "why": "no data"})
        return
    ok = value <= bar if op == "<=" else value >= bar
    checks.append({"check": name, "value": value, "bar": f"{op} {bar}",
                   "result": "PASS" if ok else "FAIL"})


#: the checks judged on the page loads' wall time: the ones a load generator's CPU stall can move
NAV_CHECKS = ("warm_nav_p95_ms", "cold_nav_p95_ms", "zero_cold_navs.first_nav_p95_ms",
              "zero_cold_navs.navs_over_cold_bar")
#: every wall-time outcome a stall can decide (Diego's ruling, applied without special cases, #1043
#: review): the four bars, a page that timed out, a sign-in that did (#1508), a widget that timed out
WALL_TIME_CHECKS = NAV_CHECKS + ("browser.page_timeouts", "browser.signin_failures", "browser.widget_errors")


def nav_checks(navs: list[dict], th: dict) -> list[dict]:
    """The north-star bars on the page loads' wall time (NAV_CHECKS)."""
    out: list[dict] = []
    first = [n["wall_ms"] for n in navs if n.get("visit") == 1]
    warm = [n["wall_ms"] for n in navs if (n.get("visit") or 0) > 1]
    _check("warm_nav_p95_ms", pct(warm, 95), "<=", th["warm_nav_p95_ms"], out)
    _check("cold_nav_p95_ms", pct(first, 95), "<=", th["cold_nav_p95_ms"], out)
    _check("zero_cold_navs.first_nav_p95_ms", pct(first, 95), "<=",
           th["first_nav_p95_ms_for_zero_cold"], out)
    over = sum(1 for n in navs if n["wall_ms"] > th["max_nav_ms_for_zero_cold"])
    _check("zero_cold_navs.navs_over_cold_bar", over if navs else None, "<=", 0, out)
    return out


def _starvation_judgement(navs: list[dict], delays: list[float], th: dict | None, browser: dict | None,
                          k6th: dict | None, wt: dict) -> tuple[dict, dict]:
    """browser.cpu_starvation's judgement for one set of per-load delays: each WALL_TIME_CHECKS outcome as measured
    and without the delays (the loads' times less them)."""
    from bench import k6eval             # operator side only (this file also runs alone in Job pods)
    fastest = [dict(n, wall_ms=n["wall_ms"] - d) for n, d in zip(navs, delays)]
    as_seen = {c["check"]: c["result"] for c in nav_checks(navs, th)}
    without = {c["check"]: c["result"] for c in nav_checks(fastest, th)}
    # a load past its bound (a page timeout, a sign-in failure): the same subtraction as the four bars (#1508).
    # Without the stall it was within its bound only when how long it really took is KNOWN (it completed) and
    # that time less the stall is within the bound; one that never completed, or one a browser.js before #1508
    # stopped watching at its bound (its time censored there), cannot be flipped
    def flips(n: dict, d: float) -> bool:
        return n.get("completed") is True and n.get("bound_ms") is not None and n["wall_ms"] - d <= n["bound_ms"]

    for chk, signin in (("browser.page_timeouts", False), ("browser.signin_failures", True)):
        late = [(n, d) for n, d in zip(navs, delays) if n.get("timeout") and (n.get("nav") == "login") == signin]
        as_seen[chk] = "FAIL" if late else "PASS"
        without[chk] = "FAIL" if any(not flips(n, d) for n, d in late) else "PASS"
    # a widget that timed out, in a load a stall overlapped: the same
    if browser is not None:
        wc = k6eval.widget_error_check(browser, k6th)
        as_seen["browser.widget_errors"] = wc["result"]
        stalled = {(n.get("session"), n.get("t0")) for n, d in zip(navs, delays) if d}
        dropped = sum(c for k, c in wt.items() if k in stalled)
        v = wc["value"]
        share = (v["loads_with_error_state"] - dropped) / v["loads"] if v["loads"] else None
        cap = dict(k6eval.K6_THRESHOLDS, **(k6th or {}))["max_widget_error_share"]
        without["browser.widget_errors"] = "PASS" if share is not None and share <= cap else "FAIL"
    return as_seen, without


def starvation_check(navs: list[dict], st: dict, th: dict, browser: dict | None = None,
                     k6th: dict | None = None) -> dict:
    """browser.cpu_starvation (Diego's ruling, the browser-starvation issue):
    could the load generator's OWN waiting for a CPU have decided a judged
    page-load outcome?

    The measure: per judged page load, at most how much of its wall time can
    have been Chrome waiting for a CPU (k6eval.possible_delay_ms: its cgroup's
    pressure stall, or the whole overlap where the node had no idle tick).

    The threshold, from what the measure means: a stall only ADDS time, so
    the page loads with their possible delay removed are the fastest the
    browser can have seen snowplow. Every WALL_TIME_CHECKS outcome is
    re-judged on them, against the verdict's OWN bars: the four page-load
    bars on the loads' times; browser.page_timeouts and browser.signin_failures
    with the same subtraction (#1508): a load past its bound whose real time
    less its stall is within the bound (a load that never completed, or whose
    time was censored at the bound, is never flipped); and
    browser.widget_errors without the widget-timeout states of loads a stall
    overlapped. An outcome that differs (a FAIL the stall alone can explain)
    means the load generator, not snowplow, may have decided it: INVALID. No
    other number: high usage with no stall changes nothing (valid); a stall
    that decides nothing changes nothing.

    UNMEASURED when the pressure, the node's CPU, the windows' wall-clock
    anchor, a judged load's start, or its place inside the sampled span
    (#1043 review B2) is missing: those outcomes can then not be told the
    browser's from snowplow's, and evaluate() makes them INCONCLUSIVE:
    missing evidence is never a pass."""
    from collections import Counter

    from bench import k6eval             # operator side only (this file also runs alone in Job pods)
    name = "browser.cpu_starvation"
    missing = [w for w, ok in (("its cgroup CPU pressure (cpu.pressure)", st["pressure"]),
                               ("the loadgen node's CPU (/proc/stat)", st["node"]),
                               ("the samples' wall-clock anchor", st["anchored"]),
                               ("the samples' closing wall-clock anchor (cpu_end)",
                                not st["anchored"] or st.get("end_anchored"))) if not ok]
    if st.get("clock_step_s"):
        # the realtime clock stepped during the drive: the windows (boottime) and the loads (realtime)
        # no longer share one offset, so no load can be placed against them
        missing.append(f"one wall clock for the drive (realtime stepped at least {st['clock_step_s']:g} s "
                       f"against boottime between the samples' two anchors)")
    unplaced = sum(1 for n in navs if n.get("start") is None)
    if unplaced:
        missing.append(f"the start of {unplaced} page load(s)")
    wt, wt_unplaced = k6eval.widget_timeouts_by_load(browser)
    if wt_unplaced:
        missing.append(f"the load of {wt_unplaced} widget-timeout state(s)")
    uncovered = sum(1 for n in navs if n.get("start") is not None and not k6eval.covered(n["start"], n["wall_ms"], st))
    if uncovered and st["windows"]:
        missing.append(f"the stall of {uncovered} page load(s) outside the sampled windows")
    # the owner's ruling (2026-11-17, "Measure it precisely"): with per-renderer evidence each load is charged only
    # its own renderer's stall; a load whose renderer is not known is UNKNOWN, never the container's bound
    rule = st.get("rule") or k6eval.RULE_CONTAINER
    per_load: list[float] | None = None
    per_load_upper: list[float] | None = None
    threads: dict | None = None
    if rule == k6eval.RULE_RENDERER:
        got = [k6eval.renderer_delay(n, st) for n in navs]
        why_unknown = Counter(g["why"] for g in got if g["ms"] is None)
        if why_unknown:
            missing.append(f"the renderer of {sum(why_unknown.values())} page load(s) ("
                           + "; ".join(f"{k}: {v}" for k, v in why_unknown.most_common()) + ")")
        # a renderer thread that exited inside a load's bracket is measured, and what it accrued after its last
        # sample is stated as an under-count bound (k6eval._thread_delta; a thread that STARTED inside it is
        # measured whole: its run_delay began at 0). The judgement below runs twice, on the measured stall and on
        # measured + bound: a bound decides nothing unless it could flip a verdict
        per_load = [g["ms"] or 0.0 for g in got]
        per_load_upper = [g["upper_ms"] or 0.0 for g in got]
        measured = [g for g in got if g["ms"] is not None]
        # the exit bound and (Gap 2, run29) a new renderer's wait before its first sample, apart: each is a bound
        bounds = [g.get("exit_bound_ms", g["bound_ms"]) for g in measured if g.get("exit_bound_ms", g["bound_ms"])]
        pre = [g["pre_ms"] for g in measured if g.get("lower") == "process_start"]
        threads = {"loads_measured": len(measured),
                   "loads_with_thread_exit": sum(1 for g in measured if g["exited"]),
                   "loads_with_thread_start": sum(1 for g in measured if g["started"]),
                   # each new thread in a load's bracket, counted whole: exact (it started inside the bracket) or an
                   # upper bound (an earlier start, or no clock to tell); summed over the loads
                   "new_threads_exact": sum(g["started_exact"] for g in measured),
                   "new_threads_upper_bound": sum(g["started_upper"] for g in measured),
                   "undercount_bound_ms_max": round(max(bounds), 1) if bounds else 0.0,
                   "undercount_bound_ms_total": round(sum(bounds), 1),
                   # Gap 2: loads with no renderer sample before them, bracketed below by the renderer's process
                   # start; what it waited before its first sample is a bound, never measured stall
                   "loads_bracketed_by_process_start": len(pre),
                   "process_start_bound_ms_max": round(max(pre), 1) if pre else 0.0,
                   "process_start_bound_ms_total": round(sum(pre), 1)}
    value = {"rule": rule, "rule_text": k6eval.RULE_TEXT[rule],
             "stall_share": st["stall_share"], "saturated_windows": st["saturated_windows"],
             "windows": len(st["windows"]), "node_cpus": st["node_cpus"],
             **({"renderer_threads": threads} if threads is not None else {})}
    if missing or not st["windows"]:
        return {"check": name, "value": value, "bar": "measured: no judged outcome decided by the stall",
                "result": "UNMEASURED",
                "why": "UNMEASURED: " + ("; ".join(missing) if missing else "no sample windows")
                       + " was not sampled: whether the load generator slowed a judged page is unknown "
                         f"(unmeasured, not 'not starved'; rule: {rule})"}
    delays = per_load if per_load is not None else [k6eval.possible_delay_ms(n["start"], n["wall_ms"], st) for n in navs]
    shares = sorted(d / n["wall_ms"] for n, d in zip(navs, delays) if n["wall_ms"])
    value.update({"page_delay_ms_max": round(max(delays), 1) if delays else None,
                  "page_delay_share_p95": round(pct(shares, 95), 4) if shares else None,
                  "slack_s": st.get("slack_s")})
    as_seen, without = _starvation_judgement(navs, delays, th, browser, k6th, wt)
    # #1529 review: the exit bound (an exited renderer thread's run_delay after its last sample, up to one sample
    # gap) swamps a ~150 ms load, so measured + bound would excuse every load with an exit. It decides nothing
    # unless it could flip a verdict: the judgement again on measured + bound; where the two disagree, the outcome
    # is not known, named with the bound and the loads that carry it. Where they agree (the measured stall alone
    # already decides an outcome, or neither does) the bound changes nothing and the verdict below stands
    if per_load_upper is not None and per_load_upper != delays:
        _, without_upper = _starvation_judgement(navs, per_load_upper, th, browser, k6th, wt)
        flip = [c for c in WALL_TIME_CHECKS if c in as_seen and without.get(c) != without_upper.get(c)]
        if flip:
            exits = sum(1 for g in got if g["ms"] is not None and g.get("exit_bound_ms", g["bound_ms"]))
            parts = []
            if exits:
                parts.append(f"the under-count bound of {exits} page load(s) whose renderer lost a "
                             f"thread inside it (up to {threads['undercount_bound_ms_max']} ms each, "
                             f"{threads['undercount_bound_ms_total']} ms in all: an exited thread's run_delay after "
                             f"its last sample)")
            if threads["loads_bracketed_by_process_start"]:
                parts.append(f"the bound of {threads['loads_bracketed_by_process_start']} page load(s) bracketed "
                             f"below by their new renderer's process start (up to "
                             f"{threads['process_start_bound_ms_max']} ms each, "
                             f"{threads['process_start_bound_ms_total']} ms in all: what the renderer waited before "
                             f"its first sample, which may lie before the load)")
            return {"check": name, "value": value, "bar": "measured: no judged outcome decided by the stall",
                    "result": "UNMEASURED",
                    "why": ("UNMEASURED: " + " and ".join(parts) + " could flip "
                            + "; ".join(f"{c} ({without[c]} without the measured stall, {without_upper[c]} without it "
                                        f"and the bound)" for c in flip)
                            + f": whether the load generator slowed a judged page is unknown (rule: {rule})")}
    decided = [c for c in WALL_TIME_CHECKS if c in as_seen and as_seen.get(c) != without.get(c)]
    if decided:
        return {"check": name, "value": value, "bar": "no judged outcome decided by the stall",
                "result": "FAIL",
                "why": (f"the load generator's CPU stall could have decided {', '.join(decided)} "
                        f"({', '.join(f'{as_seen[c]} as measured, {without[c]} without the stall' for c in decided)}): "
                        f"Chrome stalled {value['stall_share']:.2%} of the drive, the node had no idle CPU in "
                        f"{value['saturated_windows']} window(s); up to {value['page_delay_ms_max']} ms of a page load "
                        f"may be the load generator's (rule: {k6eval.RULE_TEXT[rule]})")}
    return {"check": name, "value": value, "bar": "no judged outcome decided by the stall", "result": "PASS"}


def evaluate(navs: list[dict], fresh: list[dict], vars_series: list[dict],
             *, thresholds: dict | None = None,
             login_curves: list[dict] | None = None,
             preflights: list[dict] | None = None,
             snowplow_pods: list[dict] | None = None,
             mem: list[dict] | None = None,
             tops: list[dict] | None = None,
             run8: bool = False,
             expected_digest: str | None = None,
             image_digests: list[dict] | None = None,
             frontend_tag: str | None = None,
             expected_frontend_digest: str | None = None,
             frontend_digests: list[dict] | None = None,
             push_refetches: list[dict] | None = None,
             viewer_stats: list[dict] | None = None,
             fresh_truncated: list[dict] | None = None,
             driver_streams: list[dict] | None = None,
             fresh_viewers: list[dict] | None = None,
             mem_streams: list[dict] | None = None,
             job_pods: list[dict] | None = None,
             viewer_dead: list[dict] | None = None,
             k6: dict | None = None,
             churns: list[dict] | None = None,
             api_outages: list[dict] | None = None,
             profile_dir: str | None = None,
             collect_copies: list[dict] | None = None) -> dict:
    """North-star verdict from the run's JSONL records.

    Returns {"verdict": PASS|FAIL|INVALID, "checks": [...], "economics": ...}.
    INVALID (the driver, not snowplow, failed) wins over FAIL; every INVALID
    reason is spelled out in "invalid_reasons".
    `driver_streams` (driver_stream(), one per collected driver file) proves
    the navigation records are the driver's WHOLE output; None = not checked
    (callers that hand in records directly).
    `k6` (#830, run 11): {"k6", "browser": k6eval.read_k6_out(...), "sessions",
    "thresholds"}; `navs` are then the real-browser page loads.
    `churns`: fresh606's churn records (the per-phase reports' schedule).
    `profile_dir`: where mem606's CPU profiles were copied (the run's heap/
    dir), for the #871 work-class CPU report; None = not attributed.
    `collect_copies`: run606 collect_copy's records (collect-copies.jsonl): a copy that came out short or failed is
    collect.copies FAIL, the run INVALID (its streams are not what the pods held); none recorded (evidence from
    before it): no such check.
    """
    if k6 is not None:
        # operator side only: this file also runs alone inside the Job pods
        from bench import k6eval
    th = dict(THRESHOLDS, **(thresholds or {}))
    checks: list[dict] = []
    validity: list[dict] = []
    signin_failed: list[dict] = []
    after_failed: list[dict] = []
    if k6 is not None:
        # #1508: a class whose sign-in never completed signed nobody in: its later navigations are no page loads
        navs, signin_failed, after_failed = k6eval.split_after_failed_signin(navs)

    first = [n["wall_ms"] for n in navs if n.get("visit") == 1]
    warm = [n["wall_ms"] for n in navs if (n.get("visit") or 0) > 1]
    calls = sum(int(n.get("calls", 0)) for n in navs)
    errors = sum(int(n.get("errors", 0)) for n in navs)

    checks.extend(nav_checks(navs, th))
    starved = None
    if k6 is not None:
        starved = starvation_check(navs, k6eval.starvation(k6.get("browser"), "browser"), th,
                                   k6.get("browser"), k6.get("thresholds"))
        validity.append(starved)

    # Ruling 2026-10-14: freshness GATES at the 10 events/s churn step; the
    # other rates (1, 50) are REPORTED as the curve. Labels are
    # "list_dep@<rate>"; a label without "@" (single-rate run) gates.
    # Run 9: one label family per churn MODE ("list_dep" = annotation churn,
    # "list_dep_status" = status-condition churn); the 10/s step gates in
    # EVERY mode present. An annotation-only run gates exactly as before.
    gate_labels = set(th.get("fresh_gate_labels", ("list_dep@10",)))
    curve = {}
    mutate_failed: dict[str, dict] = {}
    labels = sorted({f.get("label", "?") for f in fresh})
    rated = [l for l in labels if "@" in l]
    gate_rate = th.get("fresh_gate_rate", "10")
    modes = sorted({l.split("@", 1)[0] for l in rated})
    gate_labels |= {f"{m}@{gate_rate}" for m in modes if m != "list_dep"}
    for m in modes:
        want = {g for g in gate_labels if g.split("@", 1)[0] == m}
        if not (want & set(rated)):
            checks.append({"check": f"fresh_p95_ms[{'/'.join(sorted(want))}]",
                           "value": None, "bar": f"<= {th['fresh_p95_ms']}",
                           "result": "FAIL", "why": "no samples at the gate churn rate"})
    for label in labels:
        # A sample taken while snowplow was not Ready measures the outage, not
        # freshness: it is excluded from the gate and counted in the report.
        rows = [f for f in fresh if f.get("label") == label and f.get("valid") is not False]
        # #1717: a sample whose WRITE failed never started a freshness clock (polls=0): the probe lost it, snowplow
        # did not fail to converge. It leaves the convergence count and is reported apart (mutate_failed), and
        # the phase's validity says how many samples were lost this way
        lost = [f for f in rows if is_mutate_failed(f)]
        rows = [f for f in rows if not is_mutate_failed(f)]
        lat = [f["latency_ms"] for f in rows if f.get("converged")]
        unconverged = sum(1 for f in rows if not f.get("converged"))
        if lost:
            mutate_failed[label] = mutate_failed_report(lost, len(rows) + len(lost))
        if "@" in label and label not in gate_labels:
            curve[label] = {"samples": len(rows), "unconverged": unconverged, "mutate_failed": len(lost),
                            "p50_ms": pct(lat, 50), "p95_ms": pct(lat, 95),
                            "max_ms": max(lat) if lat else None}
            continue
        if unconverged:
            # A sample that never converged is the worst latency there is; it
            # fails the bar rather than leaving the percentile.
            checks.append({"check": f"fresh_p95_ms[{label}]", "value": None,
                           "bar": f"<= {th['fresh_p95_ms']}", "result": "FAIL",
                           "why": f"{unconverged}/{len(rows)} samples never "
                                  f"converged"})
        else:
            _check(f"fresh_p95_ms[{label}]", pct(lat, 95), "<=",
                   th["fresh_p95_ms"], checks)
        _check(f"fresh_samples[{label}]", len(rows), ">=",
               th["min_fresh_samples"], validity)
        validity[-1]["mutate_failed"] = len(lost)
        if lost:
            validity[-1]["note"] = (f"{len(lost)} sample(s) lost to a failed write (mutate_failed): not counted "
                                    f"here, and not counted as unconverged")
    if not fresh:
        _check("fresh_p95_ms", None, "<=", th["fresh_p95_ms"], checks)

    if k6 is not None:
        # #830 run 11: navs are the REAL-BROWSER page loads; the load comes
        # from k6, whose own validity (stream, dropped iterations, errors,
        # route table) and the browser sessions' replace load606's driver checks.
        validity.extend(k6eval.k6_checks(k6.get("k6"), k6.get("thresholds")))
        validity.extend(k6eval.browser_checks(k6.get("browser"), k6.get("sessions"),
                                              k6.get("thresholds")))
        # report only (Diego's ruling): usage above a reservation is not starvation
        report_cpu = k6eval.cpu_check(k6.get("browser"), "browser", k6.get("thresholds"))
        if k6.get("viewers", True):
            validity.extend(k6eval.viewer_checks(k6.get("viewer"), k6.get("k6"),
                                                 k6.get("thresholds")))
        # #1508: a page load past its bound, counted from the loads themselves: never a class's sign-in (that is
        # browser.signin_failures, once) nor a navigation of a context that never signed in; each says how long
        # it really took, or that it never completed
        late = [n for n in navs if n.get("timeout") and n.get("nav") != k6eval.SIGNIN_METHOD]
        from collections import Counter
        said = Counter(k6eval.outcome_kind(n) for n in late)
        checks.append({"check": "browser.page_timeouts", "value": len(late), "bar": "== 0",
                       "result": "PASS" if not late else "FAIL",
                       **({} if not late else
                          {"loads": [{"session": n.get("session"), "class": n.get("class"), "page": n.get("page"),
                                      "outcome": k6eval.load_outcome(n)} for n in late],
                           "why": f"{len(late)} real-browser page load(s) did not finish within their bound ("
                                  + ", ".join(f"{k} {v}" for k, v in sorted(said.items()))
                                  + "): the worst page load there is"})})
        checks.append(k6eval.signin_failure_check(signin_failed, after_failed))
        checks.append(k6eval.widget_error_check(k6.get("browser"), k6.get("thresholds")))
        # #1508, judged by cause (the owner's ruling, 2026-11-17): a session lost while a recorded environment event
        # overlapped its last stretch is INVALID by environment; one lost with none is a product FAIL
        last_act: dict = {}
        for n in navs + after_failed:
            if isinstance(n.get("start"), (int, float)):
                e = n["start"] + float(n.get("wall_ms") or 0) / 1000
                last_act[n.get("session")] = max(last_act.get(n.get("session"), e), e)
        events, events_why = k6.get("env_events") if k6.get("env_events") is not None else (None, "not given")
        starts = [t for t in ((k6.get("browser") or {}).get("frame_times") or {}).get("start", []) if t is not None]
        # #1517 ("saturation = environment, stated honestly", 2026-11-17): with the evidence of a bench from #1517 on
        # (its per-renderer records), the load generator measured saturated during a lost session's window is an
        # environment event too; older evidence has the control-plane operations only (the owner's ruling)
        bst = k6eval.starvation(k6.get("browser"), "browser")
        sess, lost_check = k6eval.sessions_check(
            k6eval.session_ends(k6.get("browser"), k6.get("sessions"), k6.get("logs")),
            len(navs) + len(after_failed), events, events_why, last_act, min(starts) if starts else None,
            (lambda a, b: k6eval.saturation_events(bst, a, b)) if bst["rule"] == k6eval.RULE_RENDERER else None)
        validity.append(sess)
        if lost_check is not None:
            checks.append(lost_check)
        # the renderers sidecar's own CPU record: a pod that had the helper must have measured it
        helper = k6eval.helper_cpu_check(k6.get("browser"))
        if helper is not None:
            validity.append(helper)
        # and every per-renderer record a run configured with the watch owes
        records = k6eval.renderer_records_check(k6.get("browser"))
        if records is not None:
            validity.append(records)
    else:
        _check("driver.sched_lag_p95_ms",
               pct([n.get("sched_lag_ms", 0) for n in navs], 95), "<=",
               th["max_sched_lag_p95_ms"], validity)
        _check("driver.error_rate", round(errors / calls, 4) if calls else None,
               "<=", th["max_error_rate"], validity)
        _check("driver.warm_navs", len(warm), ">=", th["min_warm_navs"], validity)
    if not navs:
        validity.append({"check": "driver.navs_recorded", "value": 0, "bar": ">= 1",
                         "result": "FAIL",
                         "why": ("no real-browser page load was recorded" if k6 is not None
                                 else "the driver recorded zero navigations") +
                                ": there are no page-load times to evaluate"})
    if driver_streams is not None and k6 is None:      # run 11 has no load606 driver
        validity.extend(driver_stream_checks(driver_streams))
    if mem_streams is not None:
        # Required once mem606 was deployed (it has a job_pod record): a
        # memory capture that never arrived is INVALID, not silently absent.
        validity.extend(framed_stream_checks(
            MEM_FRAMING, mem_streams,
            required=any(r.get("job") == "mem606" for r in job_pods or [])))
    validity.extend(job_pod_checks(job_pods or []))
    # Diego 2026-11-18 (run 29 N2): every collected copy verified against its pod, a short one named
    from bench import collect_copy as _collect_copy
    copies, copy_warnings = _collect_copy.copies_check(collect_copies or [])
    if copies is not None:
        validity.append(copies)
    storm = cpu_storm_check(cpu_profile_windows(mem or []))
    if storm is not None:
        validity.append(storm)
    # #1717: the profiler stayed out of the gated phases (or the plan said it would not), and every expvar family
    # the arm declared expected was carried by the SUT's samples
    from bench import instr1717
    for c in (profiling_gate_check(cpu_profile_windows(mem or [])), instr1717.families_check(preflights, mem or [])):
        if c is not None:
            validity.append(c)

    econ = None
    if len(vars_series) >= 2:
        econ = economics(vars_series[0], vars_series[-1], calls)
    # #1066: the k6 driver's open tabs are the viewer sidecar's (k6/viewer.jsonl):
    # their refetches feed this report and run 8's delivery alike
    refetches, refetch_src = push_refetches or [], "the load606 driver's viewer records"
    viewer_recs: list[dict] = []
    if k6 is not None:
        vo = k6.get("viewer")
        viewer_recs = (vo or {}).get("records") or []
        refetches = [r for r in viewer_recs if r.get("kind") == "push_refetch"]
        refetch_src = ("k6/viewer.jsonl: the run drove no viewers" if not k6.get("viewers", True)
                       else "k6/viewer.jsonl: not collected" if vo is None
                       else f"k6/viewer.jsonl ({len(viewer_recs)} records)")
    report = {
        "navs": len(navs), "first_navs": len(first), "warm_navs": len(warm),
        "calls": calls, "errors": errors,
        "warm_p50_ms": pct(warm, 50), "warm_p95_ms": pct(warm, 95),
        "first_p50_ms": pct(first, 50), "first_p95_ms": pct(first, 95),
        "max_nav_ms": max((n["wall_ms"] for n in navs), default=None),
        **refresher_gauges_report(vars_series, mem or [], k6 is not None),
        "fresh_curve_report_only": curve,
        # #1717: samples whose write failed (the mutator refused, polls=0), per label; not convergence
        "fresh_mutate_failed_report_only": mutate_failed,
        # churn modes present ("list_dep" = annotation, "list_dep_status" =
        # status condition); each gates at its own @10 label
        "fresh_modes": modes,
        "fresh_push_report_only": push_report(fresh),
        "push_refetch_report_only": push_refetch_field(refetches, refetch_src),
        # #817: the probe's viewer, incl. every time its cell's key rotated
        # under it (it re-arms, like the SPA; run 9 armed once and lost it).
        "fresh_viewer": fresh_viewer_report(fresh_viewers or []),
        # #817 re-gate: the driver's tabs left armed on a rotated-away key
        "viewer_dead_report_only": ({
            "samples": len(viewer_dead),
            "tabs_dead_max": max(int(v.get("tabs_dead") or 0) for v in viewer_dead),
            "tabs_dead_last": viewer_dead[-1].get("tabs_dead"),
            "dead_keys_seen_last": viewer_dead[-1].get("dead_keys_seen")}
            if viewer_dead else None),
        "fresh_truncated": fresh_truncated or [],
        "nav_kinds": {k: sum(1 for n in navs if n.get("nav") == k)
                      for k in sorted({n.get("nav") for n in navs if n.get("nav")})},
        "login": login_report(login_curves or []),
        "preflight": (preflights or [None])[-1],
    }

    restart = restart_check(snowplow_pods)
    if restart is not None:
        validity.append(restart)
    dig = digest_check(expected_digest, image_digests or [], snowplow_pods)
    if dig is not None:
        validity.append(dig)
    report["image_digest"] = {"expected": expected_digest, "gate": image_digests or None}
    # run 26: the frontend's image, when the run overrode it (FRONTEND_TAG): the same gate and check
    fdig = digest_check(expected_frontend_digest, frontend_digests or [], None,
                        kind="frontend_image_digest", what="frontend")
    if fdig is not None:
        validity.append(fdig)
    fimg = frontend_image_report(frontend_tag, expected_frontend_digest, frontend_digests or [])
    if fimg is not None:
        report["frontend_image"] = fimg
    report["snowplow_pod"] = snowplow_pods
    report["memory"] = memory_report(mem or [])
    report["key_rotation_report_only"] = rotation_report(mem or [])
    # the per-phase reports' schedule: the probe samples AND fresh606's churn
    # records (run_phases reads the churn windows from those; `fresh` alone
    # put every churn second in "steady")
    phase_src = list(fresh) + list(churns or [])
    report["list_narrow_shadow_report_only"] = list_narrow_report(mem or [], phase_src)
    # #1085: the refresher's tiers per phase, on the same schedule
    report["refresher_tiers_report_only"] = _report_only(refresher_tiers_report, mem or [], phase_src)
    # run 23 (#1189): connection reuse per egress and protocol, and the endpoint retries, INFO only
    report["egress_connections_report_only"] = _report_only(egress_connections_report, mem or [], phase_src)
    # snowplow #1284: the refresher memo's lookups and would-joins per phase, INFO only
    report["resolve_memo_report_only"] = _report_only(resolve_memo_report, mem or [], phase_src)
    # snowplow #1265: the customer serves by outcome and cold cause over the load, and what the clients saw per
    # /call (X-Snowplow-Serve-Outcome), INFO only
    report["customer_serves_report_only"] = _report_only(customer_serves_report, mem or [], phase_src)
    if k6 is not None:
        from bench import serveoutcome   # operator side only (this file also runs alone in Job pods)
        report["serve_outcome_report_only"] = _report_only(
            serveoutcome.report, k6.get("browser"), THRESHOLDS["max_nav_ms_for_zero_cold"], k6.get("k6"))
    # report-only warnings: a report that came out empty says so (run606
    # logs each one; the verdict never reads them)
    report["report_warnings"] = (
        [(f"{LIST_NARROW_KEY} absent in all {report['list_narrow_shadow_report_only']['mem_samples']} "
          f"mem samples: the #765 B shadow report is missing, not zero")]
        if report["list_narrow_shadow_report_only"]["status"] == LIST_NARROW_ABSENT else [])
    report["report_warnings"] += copy_warnings
    report["content_fill_by_gvr_report_only"] = content_fill_report(mem or [])
    report["list_incremental_report_only"] = list_incremental_report(mem or [], phase_src)
    report["store_verification_report_only"] = sv = store_verification_report(mem or [], phase_src)
    if sv["status"] == "present" and sv.get("judging") is None:
        report["report_warnings"].append(
            f"store verification: how the build judges a forced pass's candidates is not read: "
            f"{sv['judging_identified_by']}")
    # #969: store rebuilds (repairs and schema changes) under the build's own
    # mechanism — relist (to 1.12.59) or build-and-swap (#870, 1.12.60) — with
    # the same quantities on both, and the paired run's three watches
    from bench import store_rebuild
    report["store_rebuild_report_only"] = sr = store_rebuild.report(
        mem or [], snowplow_pods or [], run_phases(mem or [], phase_src), _phase_of, _deltas)
    if sr["status"] != "present":
        report["report_warnings"].append(f"store rebuilds: {sr['status']}: {sr['note']}")
    report["report_warnings"] += (sr.get("claim_violations") or []) + (sr.get("warnings") or [])
    for name, key, what in (("list_incremental_report_only", LIST_INCREMENTAL_KEY,
                             "the #865 incremental list cell report"),
                            ("store_verification_report_only", STORE_VERIFY_KEY,
                             "the #875 store verification report")):
        if report[name]["status"] == REPORT_ABSENT:
            report["report_warnings"].append(
                f"{key} absent in all {report[name]['mem_samples']} mem samples: "
                f"{what} is missing, not zero")
    report["profiling"] = profiling_report(
        mem or [], navs,
        k6eval.k6_page_loads(k6.get("k6")) if k6 is not None else None, tops or [], phase_src)
    # #1717: the first-login lane, build-join and unseeded-capacity families, and the viewed-tier enqueue bursts
    report["expvar_families_report_only"] = _report_only(instr1717.families_report, mem or [], phase_src)
    report["viewed_burst_report_only"] = _report_only(instr1717.viewed_burst_report, mem or [], phase_src)
    # snowplow #1849: how often the lane loses the race for a landing unit (report only, never a verdict gate)
    report["first_login_lane_claims_report_only"] = _report_only(instr1717.lane_claims_report, mem or [], phase_src)
    # #1054: the slow-call record per run (report only; UNMEASURED on a build without it)
    from bench import slowcall
    report["slow_requests"] = slowcall.report(mem or [], SLOW_REQUEST_PREFIX)
    # #1099 / #1082 (report only; UNMEASURED on a build without them)
    from bench import cycle_stale
    report["refresh_cycle"] = cycle_stale.refresh_cycle(mem or [])
    report["stale_push_by_layer"] = cycle_stale.stale_push_by_layer(mem or [])
    # #871 — the work-class label: CPU per class from the profiles, units per
    # class from the expvar. Report only; local import (load606.py alone runs
    # in the cluster).
    from bench import workclass
    report["work_class_report_only"] = {
        "cpu": workclass.cpu_report(cpu_profile_windows(mem or []), mem or [], profile_dir),
        "units": workclass.units_report(mem or [], phase_src, _phase_counter_report)}
    wc = report["work_class_report_only"]
    if wc["units"]["status"] == REPORT_ABSENT:
        report["report_warnings"].append(
            f"{workclass.EXPVAR_KEY} absent in all {wc['units']['mem_samples']} mem samples: "
            f"the #871 work-class unit counts are missing, not zero")
    # a run with no CPU profile at all is the profiling report's business
    # (mem606.cpu_profiles_storm); this warns only when profiles exist but
    # cannot be attributed (an image without the label, files not handed over)
    if wc["cpu"]["status"] != "present" and any(m.get("kind") == "cpu_profile" and m.get("profile")
                                                for m in mem or []):
        report["report_warnings"].append(f"#871 work-class CPU report: {wc['cpu']['note']}")
    report["harness_notes"] = list(HARNESS_NOTES)
    if k6 is not None:
        report["page_loads_are"] = "real Chrome sessions (k6 browser), first visit vs warm per session"
        report["browser"] = k6eval.browser_report(k6.get("browser"))
        # Diego's ruling: the 80 %-of-request line is reported, never validity
        report["browser_cpu_headroom"] = dict(report_cpu, result="REPORT", judged_by="browser.cpu_starvation")
        report["browser_starvation"] = starved["value"] if starved else None
        report["k6_report_only"] = k6eval.k6_report(k6.get("k6"))
        report["viewer_report_only"] = k6eval.viewer_report(k6.get("viewer"))
        report["load_generator_cpu_report_only"] = {
            c: k6eval.cpu_stats(((k6.get("k6") or {}).get("cpu") or {}).get(c)) for c in ("k6", "viewer")}
        # the browser pod's two containers, each its own cgroup: Chrome's, and the renderers sidecar's (Diego
        # 2026-11-17: the helper's cost measured directly, its resolution from the arm's own spread)
        report["browser_pod_cpu"] = {
            c: k6eval.container_cpu_report(((k6.get("browser") or {}).get("cpu") or {}).get(c))
            for c in ("browser", "renderers")}
        # the paired gate's input (custlat pair reads it from both runs'
        # verdicts); in one run's verdict it is report only
        from bench import custlat
        report["customer_latency"] = custlat.report(k6.get("k6"), k6.get("browser"), mem or [],
                                                    fresh, churns, tops or [], snowplow_pods,
                                                    outages=api_outages)
    report["first_loads_failed"] = sum(1 for n in navs if n.get("first_load_failed"))
    fv = [f for f in fresh if f.get("valid") is False]
    report["fresh_invalid_samples"] = len(fv)

    if run8:
        # The k6 driver (#830): its first loads and composite deep links are k6's
        # own page loads, tagged by kind (navs are Chrome's, by method: run 20's
        # bursts ran and read as "not recorded"); its open tabs are the viewer
        # sidecar's (run 20: 264,239 streams read as 0)
        burst_navs, r8_viewers = navs, viewer_stats
        if k6 is not None:
            burst_navs = k6eval.k6_burst_navs(k6.get("k6"))
            r8_viewers = [r for r in viewer_recs if r.get("kind") == "viewer_stats"][-1:]   # cumulative: the last
        r8, r8_checks = run8_report(burst_navs, mem or [], tops or [], snowplow_pods,
                                    fresh=fresh, push_refetches=refetches,
                                    viewer_stats=r8_viewers)
        r8["burst_and_delivery_source"] = (
            "k6's page loads by kind; the viewer sidecar's viewer_stats / push_refetch" if k6 is not None
            else "the load606 driver's navigations and viewer records")
        report["run8"] = r8
        checks.extend(r8_checks)

    if starved is not None and starved["result"] == "UNMEASURED":
        for c in checks:
            if c["check"] in WALL_TIME_CHECKS and c["result"] in ("PASS", "FAIL"):
                c["why"] = (f"{c['result']} as measured, but " + starved["why"]
                            + (f" ({c['why']})" if c.get("why") else ""))
                c["result"] = "INCONCLUSIVE"
    if any(c["result"] == "FAIL" for c in validity):
        verdict = "INVALID"
    elif any(c["result"] == "FAIL" for c in checks):
        verdict = "FAIL"
    elif any(c["result"] == "INCONCLUSIVE" for c in checks):
        # e.g. stale_to_push p95 lands in the le_5000 bucket: cannot claim <= 3 s.
        verdict = "INCONCLUSIVE"
    else:
        verdict = "PASS"
    invalid_reasons = [f"{c['check']}: " + (c.get("why") or f"{c.get('value')} vs {c.get('bar')}")
                       for c in validity if c["result"] == "FAIL"]
    return {"verdict": verdict, "invalid_reasons": invalid_reasons, "checks": checks,
            "validity": validity, "report": report, "economics": econ, "thresholds": th}


# ─── Fixtures + kubectl mutation (operator side) ────────────────────────────

FRESH_ANNOTATION = "snowplow-bench/fresh-marker"
FRESH_RA_NAME = "bench-fresh-listdep"


def list_dep_fixture_yaml(ns: str, group: str, version: str, plural: str,
                          ra_ns: str = "bench-ns-01") -> str:
    """A RESTAction whose only stage LISTs one namespace of compositions and
    projects each item's freshness annotation.

    Served through the informer, so an annotation patch on ANY composition in
    `ns` reaches this cell ONLY through a list_dep edge (keyed on GVR + ns) —
    the exact edge #603 narrows. No query string: #618, the informer LIST
    ignores ?labelSelector/limit and would serve the unselected list.
    """
    path = f"/apis/{group}/{version}/namespaces/{ns}/{plural}"
    jq = ('[.comps.items[] | {name: .metadata.name, marker: '
          f'(.metadata.annotations["{FRESH_ANNOTATION}"] // "")}}]')
    return f"""\
apiVersion: templates.krateo.io/v1
kind: RESTAction
metadata:
  name: {FRESH_RA_NAME}
  namespace: {ra_ns}
  labels:
    app: scaletest
spec:
  api:
  - name: comps
    path: "{path}"
    filter: '{jq}'
"""


# ─── Status-condition churn (run 9, #765 spec issuecomment-6266045747) ─────
#
# Run 8 churned annotations only. Production changes are mostly status
# (controllers flipping conditions), and Diego's C decision depends on how
# status churn performs. The status mode writes the marker into a condition of
# .status.conditions THROUGH THE STATUS SUBRESOURCE (as a controller does) and
# polls a sibling RESTAction that projects that condition, so the marker lives
# in the field the mode churns, exactly like architect-623's in-process
# harness. The compositions are not reconciled (data606 holds their
# controller), so nothing else rewrites the condition.
FRESH_STATUS_TYPE = "SnowplowBenchFresh"
FRESH_STATUS_RA_NAME = "bench-fresh-listdep-status"
FRESH_MODES = ("annotation", "status")
FRESH_MODE_LABEL = {"annotation": "list_dep", "status": "list_dep_status"}


def list_dep_status_fixture_yaml(ns: str, group: str, version: str, plural: str,
                                 ra_ns: str = "bench-ns-01") -> str:
    """The status-mode twin of list_dep_fixture_yaml: same LIST (same
    list_dep edge), projecting the SnowplowBenchFresh condition's message."""
    path = f"/apis/{group}/{version}/namespaces/{ns}/{plural}"
    jq = ('[.comps.items[] | {name: .metadata.name, marker: '
          f'([(.status.conditions // [])[] | select(.type == "{FRESH_STATUS_TYPE}") '
          '| .message][0] // "")}]')
    return f"""\
apiVersion: templates.krateo.io/v1
kind: RESTAction
metadata:
  name: {FRESH_STATUS_RA_NAME}
  namespace: {ra_ns}
  labels:
    app: scaletest
spec:
  api:
  - name: comps
    path: "{path}"
    filter: '{jq}'
"""


def with_fresh_condition(obj: dict, value: str, now: str) -> dict:
    """`obj` with its SnowplowBenchFresh condition set to `value`, FLIPPING
    the condition status (True <-> False) like a controller transition; every
    other condition is kept as is."""
    obj = json.loads(json.dumps(obj))
    status = obj.setdefault("status", {}) or {}
    obj["status"] = status
    conds = [c for c in (status.get("conditions") or []) if isinstance(c, dict)]
    prev = next((c for c in conds if c.get("type") == FRESH_STATUS_TYPE), None)
    new = {"type": FRESH_STATUS_TYPE,
           "status": "False" if (prev or {}).get("status") == "True" else "True",
           "reason": "BenchChurn", "message": value, "lastTransitionTime": now}
    status["conditions"] = [c for c in conds if c.get("type") != FRESH_STATUS_TYPE] + [new]
    return obj


def incluster_status_condition(group: str, version: str, plural: str, ns: str,
                               name: str, value: str, *, sa_dir: str | None = None,
                               api: str = "https://kubernetes.default.svc",
                               timeout: float = 30, attempts: int = 3) -> WriteResult:
    """GET the object, set the SnowplowBenchFresh condition, PUT it to the
    /status subresource with its resourceVersion (409 → re-read, retry)."""
    import ssl
    sa_dir = sa_dir or _SA_DIR
    try:
        with open(os.path.join(sa_dir, "token")) as fh:
            tok = fh.read().strip()
        ctx = ssl.create_default_context(cafile=os.path.join(sa_dir, "ca.crt"))
        url = f"{api}/apis/{group}/{version}/namespaces/{ns}/{plural}/{name}"
        hdr = {"Authorization": "Bearer " + tok}
        last = WriteResult(False, None, "no attempt")
        for _ in range(attempts):
            try:
                with urllib.request.urlopen(urllib.request.Request(url, headers=hdr),
                                            timeout=timeout, context=ctx) as r:
                    obj = json.loads(r.read())
            except Exception as e:  # noqa: BLE001
                return write_failure(e, "get")
            now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
            body = json.dumps(with_fresh_condition(obj, value, now)).encode()
            req = urllib.request.Request(url + "/status", data=body, method="PUT",
                                         headers=dict(hdr, **{"Content-Type": "application/json"}))
            try:
                with urllib.request.urlopen(req, timeout=timeout, context=ctx) as r:
                    return WriteResult(200 <= r.status < 300, r.status)
            except urllib.error.HTTPError as e:
                last = write_failure(e, "put")
                if e.code != 409:
                    return last
        return WriteResult(False, last.status, f"{last.error} on all {attempts} attempts")
    except Exception as e:  # noqa: BLE001 — a failed mutate is recorded, not raised
        return write_failure(e)


def kubectl_status_condition(kubeconfig: str, context: str, resource: str, ns: str,
                             name: str, value: str, timeout: int = 30) -> WriteResult:
    """Operator-side twin: `kubectl get -o json` + `kubectl replace
    --subresource=status`, explicit kubeconfig + context."""
    import subprocess
    base = ["kubectl", f"--kubeconfig={kubeconfig}", f"--context={context}", "-n", ns]
    try:
        g = subprocess.run(base + ["get", resource, name, "-o", "json"],
                           capture_output=True, timeout=timeout)
        if g.returncode != 0:
            return kubectl_write_failure(g, "get")
        now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        body = json.dumps(with_fresh_condition(json.loads(g.stdout), value, now))
        r = subprocess.run(base + ["replace", "--subresource=status", "-f", "-"],
                           input=body.encode(), capture_output=True, timeout=timeout)
        return WriteResult(True) if r.returncode == 0 else kubectl_write_failure(r, "replace")
    except Exception as e:  # noqa: BLE001
        return write_failure(e)


def kubectl_write_failure(p, stage: str) -> WriteResult:
    """A failed operator-side kubectl write: kubectl prints no HTTP code, so
    its error is reduced to the API server's reason (`Error from server
    (Conflict)`) by bench/identity.py's error_summary, never its free text,
    which can name the operator (operator-side only: the in-cluster fresh606
    never runs kubectl)."""
    from bench import identity
    return WriteResult(False, None, f"{stage}: kubectl rc={p.returncode}: "
                                    f"{identity.error_summary((p.stderr or b'').decode('utf-8', 'replace'))}")


def call_path(group: str, version: str, plural: str, name: str, ns: str) -> str:
    return (f"/call?apiVersion={group}%2F{version}&resource={plural}"
            f"&name={name}&namespace={ns}")


def kubectl_annotate(kubeconfig: str, context: str, resource: str, ns: str,
                     name: str, value: str, timeout: int = 30) -> WriteResult:
    """`kubectl annotate --overwrite` with an EXPLICIT kubeconfig + context:
    the operator's ambient context is never consulted."""
    import subprocess
    argv = ["kubectl", f"--kubeconfig={kubeconfig}", f"--context={context}",
            "annotate", "--overwrite", resource, name, "-n", ns,
            f"{FRESH_ANNOTATION}={value}"]
    try:
        p = subprocess.run(argv, capture_output=True, timeout=timeout)
        return WriteResult(True) if p.returncode == 0 else kubectl_write_failure(p, "annotate")
    except Exception as e:  # noqa: BLE001
        return write_failure(e)


# ─── CLI ────────────────────────────────────────────────────────────────────


def _jsonl_sink(path: str):
    lock = threading.Lock()
    fh = open(path, "a", buffering=1)

    def _w(rec):
        with lock:
            fh.write(json.dumps(rec, default=str) + "\n")
    return _w


def _read_jsonl(path: str) -> list[dict]:
    """Records from a JSONL file. `kubectl logs` interleaves the driver's
    stderr diagnostics with its JSONL; non-JSON lines are skipped and counted
    (a `{"kind": "skipped"}` record) so nothing disappears silently. A `.gz`
    file is read as gzip (bench.sampler writes one member per record); a
    member cut by a killed writer ends the file, said in the skipped record."""
    return list(iter_jsonl(path))


def iter_jsonl(path: str) -> Iterable[dict]:
    """_read_jsonl's records one at a time (the APF stream is read so: its
    scrapes hold millions of series in all)."""
    skipped = 0
    cut = None
    opener = gzip.open if path.endswith(".gz") else open
    with opener(path, "rt") as fh:
        try:
            for line in fh:
                line = line.strip()
                if not line:
                    continue
                if not line.startswith("{"):
                    skipped += 1
                    continue
                try:
                    rec = json.loads(line)
                except ValueError:
                    skipped += 1
                    continue
                yield rec
        except (EOFError, OSError) as e:          # a cut last gzip member
            cut = f"{type(e).__name__}: {e}"
    if skipped or cut:
        yield {"kind": "skipped", "path": path, "lines": skipped, **({"truncated": cut} if cut else {})}


# A framed stream (#817): a file one in-cluster writer produces, which must
# prove it is that writer's WHOLE output: its start record first, its end
# record (how many items it wrote) last, then the pod wrapper's exit record.
# `kinds` are the record kinds only that writer emits: a file holding any of
# them is that writer's stream.
@dataclass(frozen=True)
class Framing:
    name: str           # check prefix
    who: str            # subject of a reason
    kinds: frozenset
    start: str
    end: str
    exit: str
    item: str           # the counted record kind
    count: str          # the end record's count field
    noun: str           # what `count` counts
    lost: str           # what was lost when the counts differ


DRIVER_KINDS = frozenset({"drive_start", "drive_end", "drive_exit", "nav", "login_curve",
                          "viewer_config", "viewer", "viewer_stats", "viewer_dead",
                          "push_refetch", "vars"})
DRIVER_FRAMING = Framing("driver", "the driver", DRIVER_KINDS, "drive_start", "drive_end",
                         "drive_exit", "nav", "navs", "navigations", "navigation")
MEM_FRAMING = Framing("mem606", "the mem606 sampler",
                      frozenset({"mem_start", "mem_end", "mem_exit", "mem", "heap_profile",
                                 "cpu_profile"}),
                      "mem_start", "mem_end", "mem_exit", "mem", "samples",
                      "memory samples", "memory sample")


def framed_stream(f: Framing, path: str, recs: list[dict]) -> dict | None:
    """The framing of one collected file for writer `f`: its first record, its
    end / exit records and how many items it holds. None when the file holds
    no record of that writer."""
    own = [r for r in recs if r.get("kind") in f.kinds]
    if not own:
        return None
    return {"path": os.path.basename(path), "first": own[0].get("kind"),
            "first_t": own[0].get("t", own[0].get("t_event")),
            "end": next((r for r in own if r["kind"] == f.end), None),
            "exit": next((r for r in own if r["kind"] == f.exit), None),
            "items": sum(1 for r in own if r["kind"] == f.item)}


def framed_stream_checks(f: Framing, streams: list[dict], *, required: bool) -> list[dict]:
    """One validity check per stream; a stream that cannot prove it is the
    writer's whole output makes the run INVALID, with the reason. Run 9: the
    driver's stream started mid-run (container log rotation cut its head) and
    held no navigation at all; the verdict only said `warm_navs 0`."""
    if not streams:
        if not required:
            return []
        return [{"check": f"{f.name}.stream", "value": None,
                 "bar": f"one collected {f.name} stream", "result": "FAIL",
                 "why": f"no {f.name} output was collected: no file holds a {f.name} record"}]
    out = []
    for s in streams:
        why = []
        if s["first"] != f.start:
            why.append(f"the stream starts mid-run (first record: {s['first']} at "
                       f"t={s['first_t']}): its head is missing, as when the container "
                       f"log rotated before it was read")
        end, ex = s["end"], s["exit"]
        if end is None:
            why.append(f"no {f.end} record: {f.who} did not finish, or the "
                       f"stream's tail is missing")
        else:
            if end.get(f.count) != s["items"]:
                why.append(f"{f.end} counts {end.get(f.count)} {f.noun}, the stream "
                           f"holds {s['items']}: {f.lost} records were lost")
            if not end.get("ok", True):
                why.append(f"{f.who} failed: {end.get('reason')}")
        if ex is None:
            why.append(f"no {f.exit} record: {f.who}'s pod died before its "
                       f"wrapper recorded the exit code")
        elif ex.get("rc") != 0:
            why.append(f"{f.who} exited rc={ex.get('rc')}")
        out.append({"check": f"{f.name}.stream_complete[{s['path']}]",
                    "value": {f.count: s["items"],
                              f"{f.end}_{f.count}": (end or {}).get(f.count),
                              "exit_rc": (ex or {}).get("rc")},
                    "bar": f"{f.start} .. {f.end} (ok, all {f.count}) .. {f.exit} rc=0",
                    "result": "FAIL" if why else "PASS",
                    **({"why": "; ".join(why)} if why else {})})
    return out


def driver_stream(path: str, recs: list[dict]) -> dict | None:
    return framed_stream(DRIVER_FRAMING, path, recs)


def driver_stream_checks(streams: list[dict]) -> list[dict]:
    return framed_stream_checks(DRIVER_FRAMING, streams, required=True)


_TIMED_OUT = re.compile(r"(?i)\b(timed out|timeout)\b|TimeoutError")


def classify(resp: "Response") -> str:
    """ok | config (a request the cluster cannot serve: 404, or snowplow's
    'no matches for <GVR>' for an unserved type — run 6) | forbidden |
    timeout / unreachable (no HTTP answer: the client's bound passed, or no
    server was reached) | product (any other non-2xx: a FINDING, recorded,
    never a tooling stop)."""
    if 200 <= resp.status < 300:
        return "ok"
    if resp.status == 0:
        # no HTTP answer at all (HttpClient: status 0 with the exception in `error`): a timeout, or a server
        # that could not be reached; never a status snowplow answered
        return "timeout" if _TIMED_OUT.search(resp.error or "") else "unreachable"
    body = (resp.body or b"")[:2000].decode("utf-8", "replace")
    if resp.status == 404 or "no matches for" in body:
        return "config"
    if resp.status == 403:
        return "forbidden"
    return "product"


def adaptive_login(users: list[str], login_fn: Callable[[str], str], *,
                   start: int = 2, cmax: int = 64, baseline_n: int = 3,
                   grow_below: float = 1.25, shrink_above: float = 1.6,
                   rounds: int = 3, progress_every: int = 50,
                   log: Callable[[str], None] = lambda m: print(m, file=sys.stderr, flush=True),
                   clock: Callable[[], float] = time.perf_counter):
    """Log every user in, with SELF-ADAPTING concurrency.

    Baseline = median of `baseline_n` serial logins. Then batches of size c:
    the batch's median per-login latency vs the baseline decides the next c —
    double while it stays below grow_below×baseline, halve on any error or
    above shrink_above×baseline, hold in between. Failed users are retried in
    later rounds. Progress every `progress_every` users. Returns
    (tokens, curve, failed): `curve` is the latency/concurrency record the
    report keeps (authn issues an x509 certificate per login — run 6 measured
    ~3.2s each — which is itself a finding for authn).
    """
    tokens: dict[str, str] = {}
    curve: list[dict] = []
    errors_seen: dict[str, str] = {}

    def one(u):
        t0 = clock()
        try:
            tok = login_fn(u)
            return u, tok, (clock() - t0) * 1000, None
        except Exception as e:  # noqa: BLE001
            return u, None, (clock() - t0) * 1000, f"{type(e).__name__}: {e}"

    pending = list(users)
    base_lat = []
    for u in pending[:baseline_n]:
        u, tok, ms, err = one(u)
        if tok:
            tokens[u] = tok
            base_lat.append(ms)
        else:
            errors_seen[u] = err or "?"
    baseline = pct(base_lat, 50) or 1.0
    curve.append({"phase": "baseline", "concurrency": 1, "n": len(base_lat),
                  "median_ms": round(baseline, 1), "errors": len(pending[:baseline_n]) - len(base_lat)})
    log(f"[login] baseline {baseline:.0f} ms/login (serial, n={len(base_lat)})")
    pending = [u for u in users if u not in tokens]
    c = max(1, start)
    last_mark = 0
    for rnd in range(rounds):
        failed: list[str] = []
        i = 0
        with concurrent.futures.ThreadPoolExecutor(cmax) as pool:
            while i < len(pending):
                batch = pending[i:i + c]
                i += len(batch)
                t0 = clock()
                res = list(pool.map(one, batch))
                wall = (clock() - t0) * 1000
                lats = [ms for _, tok, ms, _ in res if tok]
                errs = 0
                for u, tok, ms, err in res:
                    if tok:
                        tokens[u] = tok
                    else:
                        errs += 1
                        failed.append(u)
                        errors_seen[u] = err or "?"
                med = pct(lats, 50)
                curve.append({"phase": f"round{rnd + 1}", "concurrency": c,
                              "n": len(batch), "errors": errs,
                              "median_ms": round(med, 1) if med else None,
                              "p95_ms": round(pct(lats, 95), 1) if lats else None,
                              "batch_wall_ms": round(wall, 1),
                              "ratio_to_baseline": round(med / baseline, 2) if med else None})
                if errs or (med is not None and med > shrink_above * baseline):
                    c = max(1, c // 2)
                elif med is not None and med <= grow_below * baseline:
                    c = min(cmax, c * 2)
                done = len(tokens)
                if done // progress_every > last_mark // progress_every or done == len(users):
                    log(f"[login] {done}/{len(users)} logged in; concurrency {c}; "
                        f"batch median {med or 0:.0f} ms ({(med or 0) / baseline:.2f}x baseline); "
                        f"errors this batch {errs}")
                    last_mark = done
        pending = failed
        if not pending:
            break
        c = max(1, c // 2)
        log(f"[login] retry round {rnd + 2}: {len(pending)} users")
    return tokens, curve, pending


def portal_from_config_json(text: str) -> dict:
    """The frontend's config.json (ConfigMap frontend-config-vars) →
    {init, frontend_ns, builders_ns}. The boot root is api.INIT
    (ConfigContext.tsx:10, Shell.tsx:92) — never a hard-coded page name."""
    cfg = json.loads(text)
    api, params = cfg.get("api") or {}, cfg.get("params") or {}
    init = api.get("INIT") or ""
    if not init.startswith("/call"):
        raise ValueError(f"config.json api.INIT is not a /call path: {init!r}")
    return {"init": init,
            "frontend_ns": params.get("FRONTEND_NAMESPACE") or "krateo-system",
            "builders_ns": api.get("BUILDERS_NAMESPACE") or ""}


# The portal stack behind ONE origin (exposure.type=Gateway, gatewayMode=path): one Gateway listener,
# a path per component (/ the frontend, a prefix each for authn, snowplow and sse-proxy, rewritten to
# /), and the frontend's config.json naming each peer at <origin><its prefix>. WHICH prefix, and which
# config.json key carries it, is the installer chart's (its pins' gatewayPath and configKeys): the run
# derives the table from the chart it installs (bench/installer_routes.py, $OUT/portal-routes.json),
# and nothing here holds a path. (Until installer 0.3.636 authn's was /auth; from 0.3.639 it is
# /authn. A table fixed here read the second as the installer's defect.)


def portal_origin(text: str, routes: dict) -> dict:
    """The frontend's config.json → {origin, snowplow_url, urls}, or {origin: None, why, ...}: the
    SPA's peers (snowplow, authn, sse-proxy) must share ONE origin, each at the path the installer
    chart routes it at (`routes`: bench.installer_routes' table: paths = config.json key -> path).
    Four origins make every Bearer-header fetch cross-origin, and its preflight is the server's to
    answer (run 17 attempt 5: sse-proxy 401s it, so /notifications never opened).

    A config that does not pass says which way (`wrong`): "incomplete" (a key is not an absolute URL
    yet: the installer has not rendered it), "origins" (more than one origin), or "paths" (one
    origin, every key present, and a key's path is not the chart's: the frontend is told a path the
    gateway does not route, which no wait resolves)."""
    from urllib.parse import urlsplit
    paths = routes["paths"]
    api = (json.loads(text).get("api") or {})
    urls = {k: api.get(k) or "" for k in paths}
    origins, missing, off = set(), [], []
    for k, path in paths.items():
        u = urlsplit(urls[k])
        if not (u.scheme and u.netloc):
            missing.append(f"{k}={urls[k]!r} is not an absolute URL")
            continue
        origins.add(f"{u.scheme}://{u.netloc}")
        if u.path.rstrip("/") != path.rstrip("/"):
            off.append(f"{k}={urls[k]!r}: path {u.path or '/'!r}, and the installer chart routes it at "
                       f"{path or '/'!r}")
    wrong = missing + off + ([f"{len(origins)} origins: {sorted(origins)}"] if len(origins) > 1 else [])
    if wrong:
        kind = "incomplete" if missing else "origins" if len(origins) > 1 else "paths"
        return {"origin": None, "urls": urls, "wrong": kind, "why": "; ".join(wrong)}
    origin = origins.pop()
    return {"origin": origin, "urls": urls, "snowplow_url": urls[routes["snowplow_key"]].rstrip("/")}


def _cmd_portal_origin(a) -> int:
    from bench import installer_routes
    try:
        routes = installer_routes.load(a.routes)
    except installer_routes.Refused as e:
        print(f"portal not same-origin: {e}", file=sys.stderr)
        return 1
    r = portal_origin(sys.stdin.read(), routes)
    if r["origin"] is None:
        print(f"portal not same-origin: {r['why']}", file=sys.stderr)
        return 1
    import shlex
    print(f"export PORTAL_ORIGIN={shlex.quote(r['origin'])}")
    print(f"export PORTAL_SNOWPLOW_URL={shlex.quote(r['snowplow_url'])}")
    return 0


def _cmd_portal_config(a) -> int:
    p = portal_from_config_json(sys.stdin.read())
    import shlex
    print(f"export PORTAL_INIT={shlex.quote(p['init'])}")
    print(f"export PORTAL_FRONTEND_NS={shlex.quote(p['frontend_ns'])}")
    print(f"export PORTAL_BUILDERS_NS={shlex.quote(p['builders_ns'])}")
    return 0


def _cmd_preflight_composite(a) -> int:
    """preflight JSONL on stdin -> the composite route paths, one per line."""
    for line in sys.stdin:
        line = line.strip()
        if line.startswith("{"):
            try:
                r = json.loads(line)
            except ValueError:
                continue
            if r.get("kind") == "preflight":
                for path in r.get("composite_routes") or []:
                    print(path)
    return 0


def _cmd_preflight_summary(a) -> int:
    rec = None
    for line in sys.stdin:
        line = line.strip()
        if line.startswith("{"):
            try:
                r = json.loads(line)
            except ValueError:
                continue
            if r.get("kind") == "preflight":
                rec = r
    if rec is None:
        print("[preflight] no result line", flush=True)
        return 1
    print(f"[preflight] ok={rec.get('ok')} init_status={rec.get('init_status')} "
          f"routes={len(rec.get('routes') or [])} login_ms={rec.get('login_ms')}", flush=True)
    fl = rec.get("first_load_shell")
    if fl:
        print(f"[preflight] first-load shell: {fl.get('calls')} calls, "
              f"{fl.get('wall_ms')} ms, statuses {fl.get('statuses')}", flush=True)
    m = rec.get("menu")
    if m:
        print("[preflight] sidebar menu: " + (
            "no Menu in the shell" if not m.get("found") else
            f"{m.get('path')} items={m.get('items')} resourcesRefs={m.get('resources_refs')} "
            f"routes={m.get('routes')} error={m.get('error')} api_ref={m.get('api_ref')}"
            + (f" api_ref_call={m['api_ref_call'].get('status')} "
               f"stage_outcomes={m['api_ref_call'].get('stage_outcomes')} "
               f"(header {m['api_ref_call'].get('stage_outcomes_header')})" if m.get("api_ref_call") else "")
            + (f" reread: routes={m['reread'].get('routes')} same={m['reread'].get('same')}"
               if m.get("reread") else "")),
            flush=True)
    ef = rec.get("expvar_families")
    if ef:
        said = ", ".join(f"{n}={'present' if v else 'ABSENT'}" for n, v in sorted((ef.get("families") or {}).items()))
        print(f"[preflight] expvar families (#1717): {said or 'not read: ' + str(ef.get('why'))}; declared expected: "
              f"{', '.join(ef.get('expected') or []) or 'none'}", flush=True)
    for x in rec.get("refused") or []:
        print(f"[preflight] REFUSED {x.get('path')} -> {x.get('status')}: "
              f"{(x.get('body') or '')[:200]}", flush=True)
    for x in rec.get("product_errors") or []:
        print(f"[preflight] PRODUCT ERROR (recorded, not fatal) {x.get('path')} -> "
              f"{x.get('status')}: {(x.get('body') or '')[:200]}", flush=True)
    print(f"[preflight] composite pages (nested trees, for the cold burst): "
          f"{rec.get('composite_routes') or 'NONE'}", flush=True)
    fw = rec.get("full_walk_report_only")
    if fw:
        print(f"[preflight] full closure walk (report-only, NOT a navigation): "
              f"{fw.get('calls')} calls, {fw.get('bytes')} bytes, {fw.get('wall_ms')} ms",
              flush=True)
    return 0 if rec.get("ok") else 2


def _portal_from_args(a) -> "Portal":
    return Portal(init=a.init, frontend_ns=a.frontend_ns,
                  builders_ns=a.builders_ns or None)


def composite_routes(rows: list[dict], *, min_depth: int = 3, top: int = 3) -> list[str]:
    """Composite pages = menu routes whose eagerly-rendered tree is NESTED
    (page → container → widgets: depth >= min_depth), ranked by how many
    widgets the first render fetches. Derived from the live menu at
    preflight (#710 ruling 3: run 8 must include a cold composite-page burst;
    the nested-resolve gate no longer queues customers)."""
    comp = [r for r in rows if (r.get("tree_depth") or 0) >= min_depth and not r.get("tree_errors")]
    comp.sort(key=lambda r: (-(r.get("tree_calls") or 0), r["path"]))
    return [r["path"] for r in comp[:top]]


def preflight(client: HttpClient, token: str, portal: "Portal", *,
              full_walk: bool = False, per_user_parallel: int = 6) -> dict:
    """The preflight record (see _preflight), every string in it passed
    through the bench's one identity redaction: snowplow answers carry raw
    error text (a Menu's status.error is the apiRef resolve's err.Error(),
    e.g. a Forbidden naming `User "<name>"`), and the record is printed by
    the in-cluster Job and kept as preflight.jsonl."""
    from bench import identity      # in the Job: /opt/load606/bench/identity.py (load606_job)
    return _redact_strings(_preflight(client, token, portal, full_walk=full_walk,
                                      per_user_parallel=per_user_parallel), identity.redact_identity)


def _redact_strings(obj, redact):
    if isinstance(obj, str):
        return redact(obj)
    if isinstance(obj, dict):
        return {k: _redact_strings(v, redact) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_redact_strings(v, redact) for v in obj]
    return obj


#: what a boot root that is not 200 means, by its class (classify)
BOOT_ROOT_WHY = {"forbidden": "its groups are not granted the portal's shell",
                 "config": "the portal has no such object, or its type is not served",
                 "product": "snowplow or the API server failed the call",
                 "timeout": "the call timed out: no answer within the client's bound",
                 "unreachable": "the call reached no server"}


def _preflight(client: HttpClient, token: str, portal: "Portal", *,
               full_walk: bool = False, per_user_parallel: int = 6) -> dict:
    """Seconds-scale check BEFORE stamping data or mass logins.

    Refuses (ok=False) when the BOOT ROOT (INIT) does not answer 200 for this
    user, whatever it answers: every call of a navigation hangs off it, so a
    user that cannot read it has no portal (run 26j: 403 for every bench user,
    recorded as a product error, "preflight OK" logged, and the run stopped
    one step later on a message about composite pages). Refuses too on a
    CONFIG error of a menu route's content page (404 or an unserved type).
    THE LINE: a product 5xx / 403 of any call that is NOT the boot root (a
    route's page, a widget of its tree) is RECORDED and does not refuse. Also
    records the navigation shape (first-load calls, routes) and, with
    full_walk, the closure-walk size as a separately labelled metric.
    """
    out: dict = {"kind": "preflight", "init": portal.init, "refused": [],
                 "product_errors": [], "forbidden": [], "routes": []}
    with concurrent.futures.ThreadPoolExecutor(per_user_parallel) as pool:
        r = client.get(portal.init, token)
        cls = classify(r)
        out["init_status"] = r.status
        if cls != "ok":
            body = (r.body or b"")[:400].decode("utf-8", "replace")
            said = (f"after {r.ms:.0f} ms, {r.error}" if cls in ("timeout", "unreachable") else
                    f"body: {body}" if body.strip() else "an empty body")
            out["refused"].append({"path": portal.init, "status": r.status, "class": cls, "boot_root": True, "body": (
                f"the portal's boot root did not answer 200 for this login ({BOOT_ROOT_WHY.get(cls, cls)}; {said})")})
            out["ok"] = False
            return out
        shell, routes, content = first_load(client, token, portal, pool=pool,
                                            per_user_parallel=per_user_parallel)
        out["first_load_shell"] = {"calls": shell.calls, "errors": shell.errors,
                                   "wall_ms": shell.wall_ms, "statuses": shell.statuses}
        walks = [shell] + ([content] if content is not None else [])
        out["menu"] = menu_evidence(client, token, shell, routes)
        if not routes:
            out["refused"].append({"path": "(sidebar menu)", "status": None,
                                   "body": "the shell rendered no sidebar Menu with routes"})
        for rt in routes:
            rr = client.get(rt["endpoint"], token)
            c = classify(rr)
            row = {"path": rt["path"], "endpoint": rt["endpoint"], "status": rr.status}
            if c == "ok":
                tree = walk(client, token, [rt["endpoint"]], pool=pool,
                            per_user_parallel=per_user_parallel)
                row.update({"tree_calls": tree.calls, "tree_depth": tree.depth,
                            "tree_bytes": tree.bytes, "tree_errors": tree.errors})
                walks.append(tree)
            out["routes"].append(row)
            if c == "config":
                out["refused"].append({**row, "body": (rr.body or b"")[:400].decode("utf-8", "replace")})
            elif c in ("product", "timeout", "unreachable"):
                out["product_errors"].append({**row, "class": c, "body": (
                    (rr.body or b"")[:400].decode("utf-8", "replace") if c == "product" else rr.error)})
            elif c == "forbidden":
                out["forbidden"].append(row)
        again = menu_reread(client, token, out["menu"], routes, portal.frontend_ns)
        if again is not None:
            out["menu"]["reread"] = again
            if not again["same"]:
                out["refused"].append({"path": "(sidebar menu)", "status": again["status"], "body": (
                    f"the sidebar menu changed during the preflight: {len(routes)} routes, then "
                    f"{again['routes']} on a second read (added {again['added']}, removed "
                    f"{again['removed']}): the platform is still converging")})
        out["composite_routes"] = composite_routes(out["routes"])
        if full_walk:
            full = walk_closure(client, token, portal.init, pool=pool, max_depth=12, max_calls=5000)
            walks.append(full)
            out["full_walk_report_only"] = {"calls": full.calls, "errors": full.errors,
                                            "bytes": full.bytes, "wall_ms": round(full.wall_ms, 1),
                                            # what the closure walk met, by answer kind, and every RESTAction by
                                            # resource/apiVersion/name (never an identity)
                                            "answer_kinds": dict(sorted(full.kinds.items())),
                                            "restactions": full.restactions}
        # an answer of a kind the walk does not model refuses the run, once per ref, whichever walk met it
        seen_refused: set = set()
        for w in walks:
            for r in w.refusals:
                if r["path"] + json.dumps(r["ref"], sort_keys=True) in seen_refused:
                    continue
                seen_refused.add(r["path"] + json.dumps(r["ref"], sort_keys=True))
                out["refused"].append({"path": r["path"], "status": 200, "answer_kind_refusal": True,
                                       "ref": r["ref"], "body": f"an answer this walk cannot classify: {r['why']}"})
    out["ok"] = not out["refused"]
    return out


def parse_expected_families(text: str | None) -> list[str]:
    """The arm's EXPECTED_EXPVAR_FAMILIES (space- or comma-separated TRACKED_FAMILIES names), sorted and without
    repeats. A name that is not tracked is refused at once (a typo would otherwise declare nothing)."""
    names = sorted({x for x in (text or "").replace(",", " ").split() if x})
    bad = [x for x in names if x not in TRACKED_FAMILIES]
    if bad:
        raise ValueError(f"EXPECTED_EXPVAR_FAMILIES names {', '.join(bad)}: not a tracked family "
                         f"({', '.join(sorted(TRACKED_FAMILIES))})")
    return names


def _cmd_families_parse(a) -> int:
    try:
        print(" ".join(parse_expected_families(a.declared)))
    except ValueError as e:
        print(f"refusing: {e}", file=sys.stderr)
        return 2
    return 0


#: how long the preflight's one /debug/vars read for the declared families keeps trying (read_answered)
FAMILIES_READ_S = 60.0


def expvar_families_read(client: HttpClient, token: str, expected: list[str], *, deadline: float,
                         clock: Callable[[], float] = time.time,
                         sleep: Callable[[float], None] = time.sleep) -> dict:
    """#1717: which TRACKED_FAMILIES the SUT publishes now, and whether every one the arm DECLARED expected
    (EXPECTED_EXPVAR_FAMILIES) is among them. {"status": "read" | "unread", "families": {name: bool}, "expected":
    [...], "missing": [declared and absent], "unknown": [declared, not a tracked name], "why"}. A read that got no
    JSON document is "unread" and refuses like a missing family: a declaration is never checked against nothing."""
    out: dict = {"kind": "expvar_families", "status": "unread", "families": None, "expected": sorted(expected),
                 "missing": [], "unknown": sorted(x for x in expected if x not in TRACKED_FAMILIES), "why": None}
    r, attempts = read_answered(client, "/debug/vars", token, deadline=deadline, clock=clock, sleep=sleep)
    if r is None:
        out["why"] = f"/debug/vars gave no answer in {len(attempts)} attempt(s) before the preflight's bound"
        return out
    if r.status != 200:
        out["why"] = f"/debug/vars answered {r.status}"
        return out
    try:
        doc = json.loads(r.body)
    except ValueError:
        doc = None
    if not isinstance(doc, dict):
        out["why"] = "/debug/vars answered no JSON object"
        return out
    out.update(status="read", families=families_present(doc))
    out["missing"] = sorted(x for x in expected if x in TRACKED_FAMILIES and not out["families"][x])
    return out


#: the longest exception message the preflight's fallback result line carries
PREFLIGHT_EXC_MSG_MAX = 200


def _cmd_preflight(a) -> int:
    """The preflight command. It ALWAYS writes exactly one result line (the Job's record, kept as preflight.jsonl):
    an exception nothing below models (run 35e: an AttributeError in the walk) is the result too, ok False with the
    exception's type, its message (through the bench's one identity redaction) and the raising frame's file:line,
    never a document or a body, and the exit is nonzero. Without it the Job died with a traceback and the run
    reported only "failed without a result"."""
    def emit(rec: dict) -> None:
        print(json.dumps(rec, default=str), flush=True)

    try:
        return _cmd_preflight_run(a, emit)
    except Exception as e:  # noqa: BLE001 - the one boundary: every exception becomes the result line
        import traceback
        from bench import identity      # in the Job: /opt/load606/bench/identity.py (load606_job)
        frames = traceback.extract_tb(e.__traceback__)
        where = f"{os.path.basename(frames[-1].filename)}:{frames[-1].lineno}" if frames else "unknown"
        # the message is redacted, THEN cut to a fixed length: an exception quoting a response fragment can
        # never carry a body into the record
        msg = identity.redact_identity(str(e))[:PREFLIGHT_EXC_MSG_MAX]
        emit(_redact_strings({"kind": "preflight", "ok": False, "unexpected_exception": True,
                              "refused": [{"path": "(preflight)", "status": None,
                                           "body": f"the preflight raised {type(e).__name__}: {msg} (at {where})"}]},
                             identity.redact_identity))
        print(f"preflight FAILED: {type(e).__name__} at {where}", file=sys.stderr, flush=True)
        return 2


def _cmd_preflight_run(a, emit) -> int:
    client = HttpClient(a.snowplow_url)
    t0 = time.perf_counter()
    try:
        tok = login(a.authn_url, a.user, a.password)
    except Exception as e:  # noqa: BLE001
        emit({"kind": "preflight", "ok": False,
              "refused": [{"path": "/basic/login", "status": None,
                           "body": f"{type(e).__name__}: {e}"}]})
        return 2
    login_ms = (time.perf_counter() - t0) * 1000
    res = preflight(client, tok, _portal_from_args(a), full_walk=a.full_walk)
    res["login_ms"] = round(login_ms, 1)
    if a.debug_user:
        # #1717: the SUT's tracked expvar families, read as the debug reader; a family the arm declared and the SUT
        # lacks (or a read that did not happen) refuses the run here, before any data or load
        try:
            fams = expvar_families_read(client, login(a.authn_url, a.debug_user, a.password),
                                        list(a.expect_family or ()), deadline=time.time() + FAMILIES_READ_S)
        except Exception as e:  # noqa: BLE001
            fams = {"kind": "expvar_families", "status": "unread", "families": None,
                    "expected": sorted(a.expect_family or ()), "missing": [], "unknown": [],
                    "why": f"the debug reader's login failed ({type(e).__name__})"}
        res["expvar_families"] = fams
        problems = ([f"declared expected, absent from this SUT: {n}" for n in fams["missing"]]
                    + [f"declared, not a tracked family: {n}" for n in fams["unknown"]]
                    + ([f"the families could not be read: {fams['why']}"]
                       if fams["status"] != "read" and a.expect_family else []))
        for why in problems:
            res["refused"].append({"path": "(expvar families)", "status": None, "body": why})
        if problems:
            res["ok"] = False
    emit(res)
    if not res["ok"]:
        print("preflight REFUSED: " + "; ".join(
            f"{x['path']} -> {x['status']}" for x in res["refused"]), file=sys.stderr, flush=True)
        return 2
    return 0


#: snowplow's own account of the GC settings its process runs with, on /debug/vars
#: (go/snowplow/internal/memlimit/expvar.go, in 1.12.69 and 1.12.70): read from runtime/metrics at each
#: read, so it is what the runtime HAS, whatever set it (the env, or snowplow deriving its memory limit
#: from the container's cgroup limit: chart 1.12.70 sets no GOMEMLIMIT, and the process still runs
#: with one)
GO_RUNTIME_VAR = "snowplow_go_runtime"
GO_RUNTIME_FIELDS = ("gogc", "memory_limit_bytes", "memory_limit_source", "cgroup_memory_limit_bytes")


def go_runtime_record(status: int | None, body, why: str | None = None) -> dict:
    """The record of one read of /debug/vars' snowplow_go_runtime: {"kind": "go_runtime", "ok",
    "effective": {gogc, memory_limit_bytes, memory_limit_source, cgroup_memory_limit_bytes}} or
    ok False with why (the login, the status, a body that is not JSON, an image that does not
    publish the key, a field that is missing). Never a default in place of a value."""
    rec: dict = {"kind": "go_runtime", "ok": False, "effective": None, "why": why}
    if why:
        return rec
    if status != 200:
        rec["why"] = f"/debug/vars answered {status}"
        return rec
    try:
        doc = json.loads(body)
    except (TypeError, ValueError):
        rec["why"] = "/debug/vars answered no JSON"
        return rec
    g = doc.get(GO_RUNTIME_VAR) if isinstance(doc, dict) else None
    if not isinstance(g, dict):
        rec["why"] = (f"/debug/vars holds no {GO_RUNTIME_VAR}: this snowplow image does not publish the settings "
                      f"its Go runtime runs with")
        return rec
    missing = [f for f in GO_RUNTIME_FIELDS if f not in g]
    if missing:
        rec["why"] = f"{GO_RUNTIME_VAR} lacks {', '.join(missing)}"
        return rec
    rec.update(ok=True, effective={f: g[f] for f in GO_RUNTIME_FIELDS})
    return rec


# ─── a read that must be ANSWERED, inside a step's budget (runs 26j/27) ──────
#
# Runs 26j and 27 (2026-11-16, all three arms of each, 1.12.70/71/72): the Go runtime read landed
# 6-11 s after the rebooted pod's Ready, ~2.5 min before snowplow's boot converged, got no byte for
# HTTP_TIMEOUT_S and failed the arm on "/debug/vars answered 0", the record keeping neither the error
# nor where the time went. The rule is the start gate's (wait_for_customer_load): a real HTTP answer
# that is not 200 (401, 403, 5xx) is a refusal and ends the read at once; NO answer (status 0: no
# connection, or no byte within the bound) is tried again, every READ_POLL_S, each attempt keeping
# HTTP_TIMEOUT_S, while a whole attempt still fits before the step's deadline. Every attempt is
# recorded (Response.attempt), and a read answered only after attempts with no answer says so
# (read_summary "stall": how many, and the seconds from the first attempt to the answer): retrying
# never hides the stall.
READ_POLL_S = 5.0          # wait_for_customer_load's poll_s: the start gate's pace for the same endpoint


def read_answered(client: HttpClient, path: str, token: str | None, *, deadline: float,
                  poll_s: float = READ_POLL_S, clock: Callable[[], float] = time.time,
                  sleep: Callable[[float], None] = time.sleep,
                  on_attempt: Callable[[dict], None] | None = None,
                  track: Callable[[], tuple[dict, Callable[[], None]]] | None = None
                  ) -> tuple["Response | None", list[dict]]:
    """GET `path` until it is ANSWERED (any HTTP status), within `deadline` (epoch s): (the answer, or
    None when no attempt got one; every attempt, each Response.attempt with n and t, its start).
    An attempt starts only while its whole bound (client.timeout) fits before the deadline. `track`
    (optional): a live timing dict for each attempt and the call that ends it (BootWindow.track: the
    boot window watches the attempt while it runs)."""
    attempts: list[dict] = []
    while clock() + client.timeout <= deadline:
        t = clock()
        timing, done = track() if track is not None else ({}, lambda: None)
        try:
            r = client.get(path, token, timing=timing)
        finally:
            done()
        att = dict(r.attempt(), n=len(attempts) + 1, t=round(t, 3), t_end=round(clock(), 3))
        attempts.append(att)
        if on_attempt is not None:
            on_attempt(att)
        if r.status != 0:
            return r, attempts
        if clock() + poll_s + client.timeout > deadline:
            break
        sleep(poll_s)
    return None, attempts


def attempt_text(a: dict | None) -> str:
    """One recorded attempt, as a line says it (no body, no identity: there is none in it)."""
    if not isinstance(a, dict):
        return "no attempt"
    if a.get("status"):
        return f"HTTP {a['status']} after {a.get('elapsed_ms')} ms"
    where = {"connect": "no TCP connection", "first_byte": "connected, no byte of an answer",
             "body": "the answer began and did not complete"}.get(a.get("stalled_at"), "no answer")
    conn = "" if a.get("connect_ms") is None else f" (connected in {a['connect_ms']} ms)"
    return f"{a.get('error_class') or 'no answer'} after {a.get('elapsed_ms')} ms: {where}{conn}"


def read_summary(attempts: list[dict], *, deadline: float, t_start: float, timeout_s: float,
                 poll_s: float = READ_POLL_S) -> dict:
    """What a read_answered read did, as its record keeps it: attempts, no_answer (how many had no
    HTTP answer), answered (the answer's status, None when none came), seconds_to_answer (first
    attempt's start to the answer's end), budget_s (what was left of the step's budget at t_start),
    and `stall`: None when the first attempt was answered, else {no_answer_attempts,
    seconds_to_answer (None: no answer), answered, first, last} (first and last no-answer attempts)."""
    no = [a for a in attempts if not a.get("status")]
    ans = next((a for a in attempts if a.get("status")), None)
    secs = round(ans["t_end"] - attempts[0]["t"], 1) if ans is not None else None
    out = {"attempts": len(attempts), "no_answer": len(no), "answered": ans["status"] if ans else None,
           "answered_at": ans["t_end"] if ans else None,
           "seconds_to_answer": secs, "budget_s": round(deadline - t_start, 1),
           "timeout_s": timeout_s, "poll_s": poll_s, "stall": None}
    if no:
        out["stall"] = {"no_answer_attempts": len(no), "seconds_to_answer": secs,
                        "answered": out["answered"], "first": no[0], "last": no[-1]}
    if not attempts:
        out["why"] = (f"the step's budget left {out['budget_s']} s at the read's start: not one attempt "
                      f"({timeout_s:g} s) fits")
    elif ans is None:
        out["why"] = (f"no answer to {len(no)} attempt(s) over {round(no[-1]['t_end'] - no[0]['t'], 1)} s "
                      f"(each bounded at {timeout_s:g} s, {poll_s:g} s apart, within the step's budget of "
                      f"{out['budget_s']} s); the last: {attempt_text(no[-1])}")
    return out


def go_runtime_read(client: HttpClient, token: str, *, deadline: float, poll_s: float = READ_POLL_S,
                    clock: Callable[[], float] = time.time, sleep: Callable[[float], None] = time.sleep,
                    sink: Callable[[dict], None] = lambda r: None,
                    track: Callable[[], tuple[dict, Callable[[], None]]] | None = None) -> dict:
    """The go_runtime record of /debug/vars read by the start gate's rule (read_answered), each attempt
    streamed to `sink` as a go_runtime_attempt line as it ends, the read's summary in rec["read"]; with
    a 200, the GC fields of the same document in rec["read"]["gc"] (metadata only)."""
    t0 = clock()
    r, attempts = read_answered(client, "/debug/vars", token, deadline=deadline, poll_s=poll_s, clock=clock,
                                sleep=sleep, on_attempt=lambda a: sink(dict(a, kind="go_runtime_attempt")),
                                track=track)
    read = read_summary(attempts, deadline=deadline, t_start=t0, timeout_s=client.timeout, poll_s=poll_s)
    rec = (go_runtime_record(None, None, f"/debug/vars: {read['why']}") if r is None
           else go_runtime_record(r.status, r.body))
    if r is not None and r.status == 200:
        read["gc"] = vars_gc(r.body)
    rec["read"] = read
    return rec


# ─── the boot window: what else answers while the Go runtime read is waiting ──
#
# The runs 26j/27 diagnosis (read-only, 2026-11-16): every failed read hit a pod Kubernetes had marked
# Ready, through the ClusterIP Service, the old pod gone; the 4 GOGC=50 boots gave no byte on /debug/vars
# for 30 s, the 2 GOGC=100 boots answered; the CPU was not saturated. So the measuring run's own read
# carries the probe (owner's ruling): while the Go runtime read runs, from its start, every BOOT_EVERY_S,
# CONCURRENTLY, /readyz (anonymous) and the portal's boot root (/call, the preflight user), each a new
# connection timed to its connect and its first byte, until the read has ended, then one more round.
# Whenever any request of the window (a probe, or an attempt of the read itself) is past BOOT_STALL_S
# without a byte, ONE goroutine dump (/debug/pprof/goroutine?debug=2, the debug reader) is taken, once
# per window, and printed in the Job's log as gzip+base64 chunks (the only body ever printed); a dump
# that stalls too is recorded so. No round, attempt or dump starts that could not end before the
# step's deadline. Report-only: nothing of the window changes a run's verdict.
BOOT_EVERY_S = 5.0
BOOT_STALL_S = 5.0
BOOT_DUMP_CHUNK = 12000        # base64 chars per log line: well under a container runtime's line split


def vars_gc(body) -> dict | None:
    """The GC and boot fields of one /debug/vars document (metadata only), None when it is not one."""
    try:
        v = json.loads(body)
    except (TypeError, ValueError):
        return None
    if not isinstance(v, dict):
        return None
    m = v.get("memstats") if isinstance(v.get("memstats"), dict) else {}
    g = v.get(GO_RUNTIME_VAR) if isinstance(v.get(GO_RUNTIME_VAR), dict) else {}
    return {"num_gc": m.get("NumGC"), "pause_total_ns": m.get("PauseTotalNs"),
            "gc_cpu_fraction": m.get("GCCPUFraction"), "heap_alloc": m.get("HeapAlloc"),
            "last_gc": m.get("LastGC"), "gogc": g.get("gogc"), "prewarm_complete": v.get("snowplow_prewarm_complete")}


class BootWindow:
    """The boot window's probes and its one dump (see the section's comment). `tokens`: {"debug_reader",
    "preflight_user"} -> token (None when that login failed: its route is probed without one and
    answers 401, recorded); `sink`: every record, from several threads (serialised here)."""

    def __init__(self, client: HttpClient, init: str, tokens: dict, *, deadline: float,
                 sink: Callable[[dict], None], every_s: float = BOOT_EVERY_S, stall_s: float = BOOT_STALL_S,
                 dump_client: HttpClient | None = None, clock: Callable[[], float] = time.time,
                 tick_s: float = 0.25):
        self.client, self.dump_client = client, dump_client or client
        self.init, self.tokens, self.deadline = init, dict(tokens), deadline
        self.every_s, self.stall_s, self.clock, self.tick_s = every_s, stall_s, clock, tick_s
        self._sink, self._lock = sink, threading.Lock()
        self.inflight: dict = {}         # id -> {"route", "t", "timing"}
        self._n = itertools.count()
        self.dump: dict | None = None    # the one dump: its trigger, then its record
        self.threads: list[threading.Thread] = []
        self.rounds, self.skipped = 0, None
        self._read_over = threading.Event()
        self._loop = threading.Thread(target=self._run, daemon=True)

    def sink(self, rec: dict) -> None:
        with self._lock:
            self._sink(rec)

    def track(self, route: str = "vars") -> tuple[dict, Callable[[], None]]:
        """A live timing dict for one request of the window, and the call that ends its tracking."""
        timing: dict = {}
        k = next(self._n)
        with self._lock:
            self.inflight[k] = {"route": route, "t": self.clock(), "timing": timing}

        def done():
            with self._lock:
                self.inflight.pop(k, None)
        return timing, done

    def _get(self, route: str, timing: dict) -> Response:
        if route == "readyz":
            return self.client.get("/readyz", None, timing=timing)
        return self.client.get(self.init, self.tokens.get("preflight_user"), timing=timing)

    def _probe(self, route: str, rnd: int) -> None:
        t = self.clock()
        timing, done = self.track(route)
        try:
            r = self._get(route, timing)
        finally:
            done()
        self.sink({"kind": "boot_probe", "route": route, "round": rnd, "t": round(t, 3), **r.attempt()})

    def _dump(self, trigger: dict) -> None:
        t = self.clock()
        timing, done = self.track("dump")
        try:
            r = self.dump_client.get("/debug/pprof/goroutine?debug=2", self.tokens.get("debug_reader"),
                                     timing=timing)      # every goroutine, with its wait
        finally:
            done()
        data = base64.b64encode(gzip.compress(r.body)).decode() if r.status == 200 and r.body else ""
        chunks = [data[i:i + BOOT_DUMP_CHUNK] for i in range(0, len(data), BOOT_DUMP_CHUNK)]
        self.sink({"kind": "boot_dump", "t": round(t, 3), "trigger": trigger, **r.attempt(),
                   "bytes": len(r.body or b""), "chunks": len(chunks)})
        for i, c in enumerate(chunks):
            self.sink({"kind": "boot_dump_chunk", "i": i, "n": len(chunks), "data": c})

    def watch(self) -> None:
        """One look at the window's requests in flight: the first past stall_s with no byte takes the
        window's one dump (when it fits before the deadline)."""
        now = self.clock()
        with self._lock:
            if self.dump is not None:
                return
            late = [v for v in self.inflight.values() if v["route"] != "dump"
                    and v["timing"].get("first_byte_ms") is None and now - v["t"] > self.stall_s]
            if not late:
                return
            v = min(late, key=lambda x: x["t"])
            self.dump = {"route": v["route"], "waited_s": round(now - v["t"], 1)}
        if now + self.dump_client.timeout > self.deadline:
            self.sink({"kind": "boot_dump", "t": round(now, 3), "trigger": self.dump, "status": None,
                       "skipped": "the step's deadline is nearer than the dump's bound"})
            return
        th = threading.Thread(target=self._dump, args=(self.dump,), daemon=True)
        th.start()
        self.threads.append(th)

    def _run(self) -> None:
        t0 = self.clock()
        while True:
            now = self.clock()
            if now >= t0 + self.rounds * self.every_s:
                if now + self.client.timeout > self.deadline:
                    self.skipped = "the step's deadline is nearer than a probe's bound"
                    break
                over = self._read_over.is_set()      # the read has ended: this round is the one more
                for route in ("readyz", "call"):
                    th = threading.Thread(target=self._probe, args=(route, self.rounds), daemon=True)
                    th.start()
                    self.threads.append(th)
                self.rounds += 1
                if over:
                    break
            self.watch()
            time.sleep(self.tick_s)
        while any(th.is_alive() for th in list(self.threads)):
            self.watch()
            time.sleep(self.tick_s)

    def start(self) -> "BootWindow":
        self.sink({"kind": "boot_window_start", "t": round(self.clock(), 3), "every_s": self.every_s,
                   "stall_s": self.stall_s, "timeout_s": self.client.timeout, "routes": ["readyz", "call", "vars"]})
        self._loop.start()
        return self

    def finish(self) -> dict:
        """The read has ended: one more round, then every probe and the dump end (each within the deadline)."""
        self._read_over.set()
        self._loop.join()
        while any(th.is_alive() for th in list(self.threads)):
            time.sleep(self.tick_s)
        end = {"kind": "boot_window_end", "t": round(self.clock(), 3), "rounds": self.rounds,
               "dump": self.dump is not None, "skipped": self.skipped}
        self.sink(end)
        return end


def _cmd_go_runtime(a) -> int:
    """The runtime606 Job's whole output: a go_runtime_attempt line per attempt and the boot window's
    lines (boot_probe, boot_dump[_chunk]) as they come, then the go_runtime record, last. Exit 2 when
    the settings could not be read; the record says why."""
    lock = threading.Lock()

    def sink(rec):
        with lock:
            print(json.dumps(rec), flush=True)
    try:
        tok = login(a.authn_url, a.user, a.password)
    except Exception as e:  # noqa: BLE001
        sink(go_runtime_record(None, None, f"the login failed ({type(e).__name__})"))
        return 2
    try:
        pf = login(a.authn_url, a.preflight_user, a.password)
    except Exception as e:  # noqa: BLE001 — the window probes the boot root without a token: its 401 says so
        sink({"kind": "boot_login_error", "who": "preflight_user", "error_class": error_class(e)})
        pf = None
    client = HttpClient(a.snowplow_url)
    win = BootWindow(client, a.init, {"debug_reader": tok, "preflight_user": pf}, deadline=a.deadline,
                     sink=sink).start()
    rec = go_runtime_read(client, tok, deadline=a.deadline, sink=sink, track=win.track)
    win.finish()
    sink(rec)
    return 0 if rec["ok"] else 2


def _cmd_login_tokens(a) -> int:
    """#830: sign users start..end in through authn (the adaptive ramp, capped
    at --max-concurrency) and write their bearer tokens, in user order, to
    --out — a file INSIDE the k6 pod (an emptyDir), never collected or logged.
    Exit 2 when any user could not sign in: a partial population is refused,
    as `drive` refuses it."""
    users = [f"{a.user_prefix}{i:04d}" for i in range(a.user_start, a.user_end + 1)]
    tokens, curve, failed = adaptive_login(
        users, lambda u: login(a.authn_url, u, a.password), cmax=a.max_concurrency)
    print(json.dumps({"kind": "login_curve", "users": len(users), "failed": len(failed),
                      "cmax": a.max_concurrency, "curve": curve}), flush=True)
    if failed:
        print(f"only {len(tokens)}/{len(users)} users signed in; refusing a partial population",
              file=sys.stderr, flush=True)
        return 2
    fd = os.open(a.out, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as fh:
        json.dump([tokens[u] for u in users], fh)
    return 0


def _feed_entries(armed: list[dict]) -> list[dict]:
    """A feed line's widgets ({path, key, cls}) as ViewerHub entries; a widget
    whose /call cannot form coordinates is not armed (as in `walk`)."""
    out = []
    for e in armed or []:
        coords = refresh_coords(e.get("path") or "", e.get("cls") or "")
        if coords is not None and e.get("key"):
            out.append({"path": e["path"], "key": e["key"], "coords": coords})
    return out


def _cmd_view_feed(a) -> int:
    """#830 (run 11, option A): the users' open tabs, as a sidecar of the k6
    pod. Tails k6's navigation feed (k6/navigate.js: one JSON line per page
    load, with the refresh key/class each widget actually answered with) and
    re-arms that user's /refreshes stream on exactly those widgets, the shell's
    plus the page's, through ViewerHub — so frames, refetches, rotation re-arms
    and close are the run 9/10 driver's. Writes a framed stream to --out:
    viewer_start, viewer_armed (arm lag = k6 nav end -> stream open),
    viewer / push_refetch / viewer_dead (ViewerHub), viewer_stats, viewer_end.
    Ends at the feed's feed_end, or when --stop-file appears (k6 exited) and
    the feed is drained: then rc 3, the feed was cut."""
    sink = _jsonl_sink(a.out)
    sink({"kind": "viewer_start", "t": time.time()})
    with open(a.tokens) as fh:
        tokens = json.load(fh)
    threading.stack_size(VIEWER_STACK_BYTES)        # one reader thread per tab (#764)
    client = HttpClient(a.snowplow_url)
    pool = concurrent.futures.ThreadPoolExecutor(a.refetch_workers)
    lock = threading.Lock()
    pending: dict[str, tuple[str, float]] = {}       # user -> (nav, k6 nav end)

    def on_open(user: str, t: float) -> None:
        with lock:
            p = pending.pop(user, None)
        if p is not None:
            sink({"kind": "viewer_armed", "user": user, "nav": p[0], "t": t,
                  "arm_lag_ms": round(max(0.0, t - p[1]) * 1000, 1)})

    hub = ViewerHub(client, pool, sink, on_open=on_open)
    shell: dict[str, list[dict]] = {}
    seen = {"navs": 0, "navs_failed": 0, "bad_lines": 0, "feed_start": False}
    ended_by = None
    fh, buf = None, ""
    stopping = False
    next_dead = time.time() + DEAD_TAB_SAMPLE_S
    while ended_by is None:
        if fh is None and os.path.exists(a.feed):
            fh = open(a.feed)  # noqa: SIM115 — tailed across the loop, closed below
        chunk = fh.readline() if fh is not None else ""
        if chunk:
            buf += chunk
            if not buf.endswith("\n"):
                continue                         # a line still being written
            line, buf = buf, ""
            try:
                rec = json.loads(line)
            except ValueError:
                seen["bad_lines"] += 1
                continue
            kind = rec.get("kind")
            if kind == "feed_start":
                seen["feed_start"] = True
            elif kind == "feed_end":
                ended_by = "feed_end"
            elif kind == "nav":
                seen["navs"] += 1
                if not rec.get("ok"):
                    seen["navs_failed"] += 1     # no working portal: nothing to arm
                    continue
                idx = int(rec["user"])
                user = f"{a.user_prefix}{idx:04d}"
                if "shell" in rec:               # a first load: the shell stays mounted
                    shell[user] = _feed_entries(rec["shell"])
                entries = shell.get(user, []) + _feed_entries(rec.get("page"))
                if entries:
                    with lock:
                        pending[user] = (str(rec.get("nav")), float(rec.get("t_end") or 0))
                hub.view(user, tokens[idx - 1], entries)
            continue
        if stopping:
            ended_by = "k6 exited without feed_end: the feed is cut"
            break
        hub.flush_trailing()
        now = time.time()
        if now >= next_dead:
            sink({"kind": "viewer_dead", "t": now, **hub.dead_tabs()})
            next_dead = now + DEAD_TAB_SAMPLE_S
        if os.path.exists(a.stop_file):
            stopping = True                      # drain what is left, then stop
            continue
        time.sleep(a.poll_s)
    if fh is not None:
        fh.close()
    stats = hub.close_all()
    sink({"kind": "viewer_stats", "t": time.time(), **stats})
    pool.shutdown(wait=True, cancel_futures=True)
    rc = 0 if ended_by == "feed_end" else 3
    sink({"kind": "viewer_end", "t": time.time(), "ok": rc == 0, "rc": rc,
          "ended_by": ended_by, **seen})
    return rc


def _cmd_drive(a) -> int:
    """The driver's stream is framed so the evaluator can prove it complete
    (#817): `drive_start` is its first record and `drive_end` (navigation
    count, ok, reason) its last; the pod wrapper appends `drive_exit`. Run 9
    lost every navigation to a stream cut at its head, and nothing said so."""
    sink = _jsonl_sink(a.out)
    sink({"kind": "drive_start", "t": time.time(), "user_start": a.user_start,
          "user_end": a.user_end, "duration_s": a.duration_s, "think_s": a.think_s})
    navs: list[NavResult] = []
    try:
        rc, reason = _drive(a, sink, navs)
    except Exception as e:  # noqa: BLE001 — recorded in drive_end, then re-raised
        sink(drive_end_record(navs, 1, f"driver crashed: {type(e).__name__}: {e}"[:300]))
        raise
    if rc == 0 and not navs:
        rc, reason = 3, "the driver recorded zero navigations"
    if rc != 0:
        print(f"FATAL: {reason}", file=sys.stderr, flush=True)
    sink(drive_end_record(navs, rc, reason))
    return rc


def drive_end_record(navs: list["NavResult"], rc: int, reason: str | None) -> dict:
    return {"kind": "drive_end", "t": time.time(), "ok": rc == 0, "rc": rc,
            "reason": reason, "navs": len(navs)}


def _drive(a, sink, navs: list["NavResult"]) -> tuple[int, str | None]:
    client = HttpClient(a.snowplow_url)
    portal = _portal_from_args(a)
    users = [f"{a.user_prefix}{i:04d}" for i in range(a.user_start, a.user_end + 1)]
    # Guard in seconds, BEFORE the login burst: the first user's INIT must be
    # servable (the run606 preflight already checked; this keeps `drive`
    # standalone-safe — run 6 spent 54 min logging in before discovering it).
    try:
        tok0 = login(a.authn_url, users[0], a.password)
    except Exception as e:  # noqa: BLE001
        return 2, f"first login failed: {e}"
    r0 = client.get(portal.init, tok0)
    if classify(r0) == "config":
        return 2, f"INIT {portal.init} -> {r0.status}: not servable on this cluster; refusing"
    tokens, curve, failed = adaptive_login(
        users[1:], lambda u: login(a.authn_url, u, a.password))
    tokens[users[0]] = tok0
    sink({"kind": "login_curve", "users": len(users), "failed": len(failed),
          "curve": curve})
    if failed:
        return 2, f"only {len(tokens)}/{len(users)} users logged in; refusing a partial population"
    # snowplow #1365: /debug is authorized by RBAC as a non-resource request. The sampler reads as the
    # bench's debug reader (bench/rbac_model.py THE DEBUG READER), never as a measured user: no measured
    # user holds a /debug grant, so the measurement keeps the customer's RBAC shape
    debug_token = None
    if a.vars_interval > 0:
        if not a.debug_user:
            return 2, "the /debug/vars sampler (--vars-interval > 0) needs the debug reader (--debug-user)"
        try:
            debug_token = login(a.authn_url, a.debug_user, a.password)
        except Exception as e:  # noqa: BLE001
            return 2, f"the debug reader's login failed: {type(e).__name__}"
    stop = threading.Event()

    def _sampler():
        while not stop.is_set():
            v = read_vars(client, debug_token)
            sink({"kind": "vars", "t": time.time(),
                  **(summarize_vars(v) if v else {"unreadable": True})})
            stop.wait(a.vars_interval)

    th = None
    if a.vars_interval > 0:
        th = threading.Thread(target=_sampler, daemon=True)
        th.start()
    burst_users = users[-a.burst_users:] if a.burst_users > 0 else []
    if burst_users and not a.composite_route:
        print("composite burst requested but no --composite-route (none found at "
              "preflight): the burst records FAILED navigations", file=sys.stderr)
    viewers = not a.no_viewers
    if viewers:
        # one reader thread per user's /refreshes stream (#764 sizing)
        threading.stack_size(VIEWER_STACK_BYTES)
    sink({"kind": "viewer_config", "enabled": viewers, "users": len(tokens),
          "max_coords": REFRESH_MAX_COORDS, "throttle_s": REFRESH_THROTTLE_S,
          "max_inflight_per_user": REFRESH_MAX_INFLIGHT})
    d = Driver(client, tokens, portal, think_s=a.think_s, duration_s=a.duration_s,
               nav_workers=a.nav_workers, call_workers=a.call_workers,
               sink=sink, composite_routes=a.composite_route or [],
               burst_users=burst_users,
               burst_at_s=a.burst_at_s if burst_users else None,
               viewers=viewers)
    try:
        d.run()
    finally:
        navs.extend(d.results)
        stop.set()
        if th:
            th.join(timeout=a.vars_interval + 30)
    return 0, None


_SA_DIR = "/var/run/secrets/kubernetes.io/serviceaccount"


def incluster_annotate(group: str, version: str, plural: str, ns: str,
                       name: str, value: str, *, sa_dir: str = _SA_DIR,
                       api: str = "https://kubernetes.default.svc",
                       timeout: float = 30) -> WriteResult:
    """Merge-patch the freshness annotation through the Kubernetes API using
    the pod's ServiceAccount (the fresh606 Job). No kubectl, no kubeconfig."""
    import ssl
    try:
        with open(os.path.join(sa_dir, "token")) as fh:
            tok = fh.read().strip()
        ctx = ssl.create_default_context(cafile=os.path.join(sa_dir, "ca.crt"))
        body = json.dumps({"metadata": {"annotations": {FRESH_ANNOTATION: value}}}).encode()
        req = urllib.request.Request(
            f"{api}/apis/{group}/{version}/namespaces/{ns}/{plural}/{name}",
            data=body, method="PATCH",
            headers={"Authorization": "Bearer " + tok,
                     "Content-Type": "application/merge-patch+json"})
        with urllib.request.urlopen(req, timeout=timeout, context=ctx) as r:
            return WriteResult(200 <= r.status < 300, r.status)
    except Exception as e:  # noqa: BLE001 — a failed mutate is recorded, not raised
        return write_failure(e)


def write_failure(e: BaseException, stage: str | None = None) -> WriteResult:
    """A write that raised: the API server's status when it answered (an
    HTTPError: its code and reason phrase, never its body), else what failed
    (a timeout, a refused connection)."""
    where = f"{stage}: " if stage else ""
    if isinstance(e, urllib.error.HTTPError):
        return WriteResult(False, e.code, f"{where}{e.code} {e.reason}")
    if isinstance(e, urllib.error.URLError):
        return WriteResult(False, None, f"{where}{type(e.reason).__name__}: {e.reason}")
    return WriteResult(False, None, f"{where}{type(e).__name__}: {e}")


# ─── #1781: the portal's live-refetch window, priced ────────────────────────
#
# Question: what does it cost snowplow when the portal re-fetches a continuously-changing widget every
# 1000 ms instead of every 5000 ms (REFRESH_THROTTLE_MS)? The portal's rules are the ViewerHub's (the
# window per widget, one trailing refetch per window, a per-tab cap with a FIFO queue); this driver runs
# them for N tabs at once, over the real /refreshes stream, with frames made ONLY by real object writes
# at a fixed rate (snowplow's own refresher publishes them; nothing here ever writes a frame).
#
# One CELL = one key kind x one share of a tab's widgets on continuously-changing keys. A cell runs four
# ARMS in the order A B B A (window 5000, 1000, 1000, 5000): both windows sit at the same mean time, so a
# linear drift (cache growth, heap) cancels, A1 against A2 gives the between-run term and B1 against B2 is
# reported too. Every arm opens its tabs afresh, warms up, then measures one span. The offline judge is
# bench/refetchwindow.py; this file only drives and records, and records every parameter it ran with.

RF_TICK_S = 0.05             # the span loop's cadence (trailing refetches fire from it)
RF_LOAD_WORKERS = 64
RF_REFETCH_WORKERS = 128
RF_MEM_EVERY_S = 5.0
RF_FRAME_PROBE_KINDS = ("shared", "list100", "list1000", "list5000")


def refetch_cells(plan: dict) -> list[dict]:
    """The cells in run order: shares ascending, then key kinds in the plan's order. `changing` is how
    many of a tab's widgets sit on continuously-changing keys."""
    n = int(plan["widgets_per_tab"])
    return [{"id": f"{kind}@{share:g}", "kind": kind, "share": share, "changing": max(1, round(share * n))}
            for share in sorted(plan["shares"]) for kind in plan["kinds"]]


def refetch_tab_paths(plan: dict, cell: dict) -> tuple[list[str], list[str]]:
    """(changing paths, quiet paths) of one tab in `cell`: the cell's kind's first `changing` widgets,
    then quiet widgets (a key nobody writes) up to widgets_per_tab."""
    ns = plan["ra_namespace"]

    def p(name):
        return call_path("templates.krateo.io", "v1", "restactions", name, ns)
    ch = [p(x) for x in plan["ras"][cell["kind"]][:cell["changing"]]]
    quiet = [p(x) for x in plan["quiet"][:int(plan["widgets_per_tab"]) - len(ch)]]
    return ch, quiet


def refetch_targets(plan: dict, cell: dict) -> list[tuple[str, str]]:
    """The objects whose writes change this cell's keys: one object per changing widget for the shared
    kind, one object for a list kind (every list widget of that size lists it)."""
    t = [tuple(x) for x in plan["targets"][cell["kind"]]]
    return t[:cell["changing"]] if cell["kind"] == "shared" else t[:1]


def body_items(body: bytes) -> int | None:
    """How many items a RESTAction answer carries: its status when that is a list, 1 for an object, None
    when the body is not a decodable answer."""
    try:
        doc = json.loads(body)
    except ValueError:
        return None
    st = doc.get("status") if isinstance(doc, dict) else None
    return len(st) if isinstance(st, list) else (1 if isinstance(st, dict) else None)


def run_refetch_arm(plan: dict, cell: dict, pos: int, window_ms: int, *, client, tokens: dict[str, str],
                    debug_token: str | None, mutate, sink, stream_factory=RefreshStream,
                    clock=time.time, sleep=time.sleep, warm_s: float | None = None,
                    span_s: float | None = None, slot_start: float | None = None, writer: bool = True,
                    shard: int = 0, shards: int = 1) -> dict:
    """One arm of one cell: open every tab on this cell's widgets, warm up under the cell's writes, measure
    one span. Returns the arm's record (also written to the sink as `rf_arm_end`).

    SHARDED (the load is too much for one process: bench/refetchwindow.py load_requirements): every shard runs
    this on its own users against the SAME absolute schedule. The arm's slot starts at `slot_start`; the tabs'
    first load has `plan["load_s"]` to finish; the writes start at slot_start + load_s and the span at
    slot_start + load_s + warm_s, the same instants in every shard. Only the `writer` shard writes, so the
    write rate is the plan's whatever the shard count. A shard whose first load ends after the writes began
    records how late (`late_s`): the judge calls that arm INVALID (its tabs were not armed for the warm-up)."""
    cap = int(plan["cap"])
    load_s = float(plan.get("load_s", 0.0))
    if slot_start is not None:
        sleep(max(0.0, slot_start - clock()))
    t_slot = clock() if slot_start is None else slot_start
    warm_s = plan["warm_s"] if warm_s is None else warm_s
    span_s = plan["span_s"] if span_s is None else span_s
    arm = f"{cell['id']}/{pos}/w{window_ms}"

    drops = {"n": 0, "on": False}      # a stream that errored or ended inside the span = a reconnect

    def tagged(rec):
        if drops["on"] and rec.get("kind") == "viewer" and rec.get("state") in ("error", "eof"):
            drops["n"] += 1
        sink({**rec, "arm": arm})
    changing, quiet = refetch_tab_paths(plan, cell)
    targets = refetch_targets(plan, cell)
    wpt = float(plan["write_rate_per_target"])
    users = sorted(tokens)
    tagged({"kind": "rf_arm_start", "t": clock(), "cell": cell["id"], "cell_kind": cell["kind"],
            "share": cell["share"], "changing_per_tab": len(changing), "widgets_per_tab": len(changing) + len(quiet),
            "pos": pos, "window_ms": window_ms, "cap": cap, "tabs": len(users), "warm_s": warm_s,
            "span_s": span_s, "write_rate_per_target": wpt, "targets": len(targets),
            "write_rate_target": round(wpt * len(targets), 3)})
    load_pool = concurrent.futures.ThreadPoolExecutor(RF_LOAD_WORKERS)
    pool = concurrent.futures.ThreadPoolExecutor(RF_REFETCH_WORKERS)
    hub = ViewerHub(client, pool, tagged, stream_factory=stream_factory, throttle_s=window_ms / 1000.0,
                    max_inflight=cap, clock=clock)
    paths = changing + quiet
    # --- the tabs' first load: every widget once, to learn its key and class (what the SPA arms with) ---
    keys: dict[str, set] = {p: set() for p in paths}      # distinct keys per widget (a short hash of each)
    load = {"gets": 0, "errors": 0, "no_key": 0, "body_mismatch": 0, "body_checked": 0}
    seen_key: set = set()
    lock = threading.Lock()

    def first_load(user):
        entries = []
        for path in paths:
            r = client.get(path, tokens[user])
            with lock:
                load["gets"] += 1
                if r.status != 200:
                    load["errors"] += 1
                    continue
                if not r.refresh:
                    load["no_key"] += 1
                    continue
                keys[path].add(hashlib.sha1(r.refresh[0].encode()).hexdigest()[:8])
                check = (path, r.refresh[0]) not in seen_key
                seen_key.add((path, r.refresh[0]))
            if check and path in changing:        # one body per (widget, key): the right body class
                want = plan["expected_items"].get(cell["kind"])
                got = body_items(r.body)
                with lock:
                    load["body_checked"] += 1
                    if got is None or (want is not None and got != want):
                        load["body_mismatch"] += 1
            coords = refresh_coords(path, r.refresh[1])
            if coords is not None:
                entries.append({"path": path, "key": r.refresh[0], "coords": coords})
        hub.view(user, tokens[user], entries)

    list(load_pool.map(first_load, users))
    load_pool.shutdown(wait=True)
    tagged({"kind": "rf_load", "t": clock(), **load,
            "distinct_keys_changing": {p.split("name=")[1].split("&")[0]: sorted(keys[p]) for p in changing},
            "shard": shard})
    t_writes = t_slot + load_s
    late_s = clock() - t_writes                     # > 0: this shard's tabs were not all armed when the writes began
    sleep(max(0.0, t_writes - clock()))
    # --- warm-up under the cell's writes, then the measured span ---
    churn = (ChurnDriver(targets, wpt * len(targets), lambda t, m: mutate(t[0], t[1], m),
                         on_failure=lambda f: tagged({"kind": "churn_write_failed", **f})).start()
             if writer else None)
    ticks: list[float] = []

    def run_for(secs, lag_sink=None):
        end = clock() + secs
        nxt = clock() + RF_TICK_S
        while True:
            now = clock()
            if now >= end:
                return
            hub.flush_trailing()
            if lag_sink is not None:
                lag_sink.append(max(0.0, clock() - nxt) * 1000)
            nxt += RF_TICK_S
            sleep(max(0.0, nxt - clock()))
    run_for(max(0.0, t_writes + warm_s - clock()))
    frames0, stats0 = dict(hub.frames_by_path), dict(hub.stats)
    cpu0, t0 = time.process_time(), clock()
    drops["on"] = True
    stop_mem = threading.Event()
    mem_n = {"n": 0}

    def mem_loop():
        while not stop_mem.is_set():
            rec = mem_sample(client, debug_token) if debug_token else {"kind": "mem", "t": clock()}
            tagged({**rec, "span": True})
            mem_n["n"] += 1
            stop_mem.wait(RF_MEM_EVERY_S)
    mt = threading.Thread(target=mem_loop, daemon=True)
    mt.start()
    queued_max = [0]

    def span_tick():
        queued_max[0] = max(queued_max[0], hub.queued())
    end_t = max(t0, t_writes + warm_s) + span_s
    nxt_q = t0
    while clock() < end_t:
        run_for(min(1.0, max(0.0, end_t - clock())), ticks)
        if clock() >= nxt_q:
            span_tick()
            nxt_q = clock() + 1.0
    t1 = clock()
    drops["on"] = False
    cpu1 = time.process_time()
    stop_mem.set()
    mt.join(timeout=60)
    end_sample = mem_sample(client, debug_token) if debug_token else {}
    frames1, stats1 = dict(hub.frames_by_path), dict(hub.stats)
    churn_end = churn.stop() if churn else None
    hub_end = hub.close_all()
    pool.shutdown(wait=True, cancel_futures=True)
    ch_frames = sum(frames1.get(p, 0) - frames0.get(p, 0) for p in changing)
    rec = {"kind": "rf_arm_end", "arm": arm, "cell": cell["id"], "pos": pos, "window_ms": window_ms, "cap": cap,
           "t0": round(t0, 3), "t1": round(t1, 3), "span_s_measured": round(t1 - t0, 3),
           "tabs": len(users), "changing_per_tab": len(changing),
           "changing_frames": ch_frames,
           "frames_per_changing_widget_s": round(ch_frames / max(1e-9, len(users) * len(changing) * (t1 - t0)), 4),
           "churn": churn_end, "load": load, "hub_config": hub.config(),
           "shard": shard, "shards": shards, "writer": writer, "late_s": round(late_s, 3),
           "stream_drops_in_span": drops["n"],
           "hub": {k: stats1[k] - stats0.get(k, 0) for k in ("frames", "frames_unmatched", "refetches", "deferred",
                                                            "queue_deduped")},
           "queue_max_depth": hub_end.get("queue_max_depth"), "queued_max_sampled": queued_max[0],
           "tabs_dead_at_close": hub_end.get("tabs_dead_at_close"),
           "tick_lag_p95_ms": round(pct(ticks, 95) or 0.0, 1), "tick_lag_max_ms": round(max(ticks or [0.0]), 1),
           "driver_cpu_cores": round((cpu1 - cpu0) / max(1e-9, t1 - t0), 3),
           "mem_samples": mem_n["n"], "sys_mb_end": end_sample.get("sys_mb"),
           "heap_inuse_mb_end": end_sample.get("heap_inuse_mb")}
    tagged(rec)
    return rec


def run_refetch_views(plan: dict, *, client, view_login, sink, clock=time.time) -> int:
    """The smoke's correctness reads (plan["views"]): each sampled identity class reads one widget of every list kind,
    once, and the item count of the answer is recorded next to the count the class must see. No load: shard 0 does it
    before the schedule starts. Returns the number of reads."""
    n = 0
    for v in plan.get("views") or []:
        token = view_login(int(v["user"]))
        for kind in [k for k in plan["ras"] if k != "shared"]:
            path = call_path("templates.krateo.io", "v1", "restactions", plan["ras"][kind][0], plan["ra_namespace"])
            r = client.get(path, token)
            sink({"kind": "rf_view", "t": clock(), "user": int(v["user"]), "class": v["class"], "list_kind": kind,
                  "status": r.status, "items": body_items(r.body) if r.status == 200 else None,
                  "expected": v["expected"][kind]})
            n += 1
    return n


def run_refetch(plan: dict, *, client, login_all, debug_token, mutate, sink, stream_factory=RefreshStream,
                clock=time.time, sleep=time.sleep, only: set | None = None, warm_s=None, span_s=None,
                t_start: float | None = None, shard: int = 0, shards: int = 1, view_login=None) -> int:
    """Every cell in order, four arms each (plan["arm_order"] indexes plan["windows_ms"]). `login_all()`
    returns {user: bearer}; it runs again at each cell's start, so a token never outlives a cell.

    With `t_start` (an epoch every shard shares) the whole schedule is absolute: a cell's login window, then
    its arms' slots, back to back, so every shard measures the same instants. Shard 0 writes and samples
    memory; the others only read. Without it (one process) each arm starts when the last ended."""
    wsp = plan["warm_s"] if warm_s is None else warm_s
    ssp = plan["span_s"] if span_s is None else span_s
    arm_slot = float(plan.get("load_s", 0.0)) + wsp + ssp + float(plan.get("close_s", 0.0))
    cell_slot = float(plan.get("login_s", 0.0)) + len(plan["arm_order"]) * arm_slot
    sink({"kind": "rf_plan", "t": clock(), "plan": plan, "shard": shard, "shards": shards, "t_start": t_start})
    ran = 0
    if shard == 0 and view_login is not None and plan.get("views"):
        run_refetch_views(plan, client=client, view_login=view_login, sink=sink, clock=clock)
    for cell in refetch_cells(plan):
        if only and cell["id"] not in only:
            continue
        cell_t = None if t_start is None else t_start + ran * cell_slot
        if cell_t is not None:
            sleep(max(0.0, cell_t - clock()))
        tokens = login_all()
        sink({"kind": "rf_cell_start", "t": clock(), "cell": cell["id"], "tabs": len(tokens), "shard": shard})
        for pos, wi in enumerate(plan["arm_order"]):
            slot = None if cell_t is None else cell_t + float(plan.get("login_s", 0.0)) + pos * arm_slot
            run_refetch_arm(plan, cell, pos, int(plan["windows_ms"][wi]), client=client, tokens=tokens,
                            debug_token=debug_token if shard == 0 else None, mutate=mutate, sink=sink,
                            stream_factory=stream_factory, clock=clock, sleep=sleep, warm_s=warm_s, span_s=span_s,
                            slot_start=slot, writer=(shard == 0), shard=shard, shards=shards)
        sink({"kind": "rf_cell_end", "t": clock(), "cell": cell["id"], "shard": shard})
        ran += 1
    sink({"kind": "rf_end", "t": clock()})
    return 0


def incluster_annotate_configmap(ns: str, name: str, value: str, *, sa_dir: str = _SA_DIR,
                                 api: str = "https://kubernetes.default.svc", timeout: float = 30) -> WriteResult:
    """Merge-patch one ConfigMap's change marker through the Kubernetes API with the pod's ServiceAccount
    (the refetch606 Job): a real object write, which snowplow's informer sees and its refresher re-resolves."""
    try:
        with open(os.path.join(sa_dir, "token")) as fh:
            tok = fh.read().strip()
        ctx = (ssl.create_default_context(cafile=os.path.join(sa_dir, "ca.crt"))
               if api.startswith("https") else None)
        body = json.dumps({"metadata": {"annotations": {RF_ANNOTATION: value}}}).encode()
        req = urllib.request.Request(f"{api}/api/v1/namespaces/{ns}/configmaps/{name}", data=body, method="PATCH",
                                     headers={"Authorization": "Bearer " + tok,
                                              "Content-Type": "application/merge-patch+json"})
        with urllib.request.urlopen(req, timeout=timeout, context=ctx) as r:
            return WriteResult(200 <= r.status < 300, r.status)
    except Exception as e:  # noqa: BLE001 — a failed write is recorded, not raised
        return write_failure(e)


RF_ANNOTATION = "snowplow-bench/refetch-marker"


def _cmd_refetch(a) -> int:
    with open(a.plan) as fh:
        plan = json.load(fh)
    client = HttpClient(a.snowplow_url)
    users = [f"{a.user_prefix}{i:04d}" for i in range(a.user_start, a.user_end + 1)]

    def login_all():
        toks, _curve, failed = adaptive_login(users, lambda u: login(a.authn_url, u, a.password))
        if failed:
            raise RuntimeError(f"only {len(toks)}/{len(users)} users logged in; refusing a partial population")
        return toks
    debug_token = login(a.authn_url, a.debug_user, a.password) if a.debug_user else None
    threading.stack_size(VIEWER_STACK_BYTES)
    sink = _jsonl_sink(a.out)

    def mutate(ns, name, marker):
        return incluster_annotate_configmap(ns, name, marker, sa_dir=a.sa_dir, api=a.kube_api)
    return run_refetch(plan, client=client, login_all=login_all, debug_token=debug_token, mutate=mutate,
                       sink=sink, only=set(a.cells) if a.cells else None, warm_s=a.warm_s, span_s=a.span_s,
                       t_start=a.t_start, shard=a.shard, shards=a.shards,
                       view_login=lambda i: login(a.authn_url, f"{a.user_prefix}{i:04d}", a.password))



def _cmd_fresh(a) -> int:
    """Freshness probe at one or more churn rates (labels list_dep@<rate>).

    --mutator kubectl    operator machine; explicit --kubeconfig/--context.
    --mutator incluster  inside the fresh606 Job; Kubernetes API via the
                         pod's ServiceAccount.
    """
    if a.mutator == "kubectl":
        if not a.kubeconfig or not a.context:
            print("--mutator kubectl needs --kubeconfig and --context", file=sys.stderr)
            return 2
        if "krateo-057" in a.context:
            print("refusing: krateo-057 is never a bench target (#606)", file=sys.stderr)
            return 3

        def patch(ns, name, value):
            return kubectl_annotate(a.kubeconfig, a.context, f"{a.plural}.{a.group}",
                                    ns, name, value)

        def patch_status(ns, name, value):
            return kubectl_status_condition(a.kubeconfig, a.context, f"{a.plural}.{a.group}",
                                            ns, name, value)
    else:
        def patch(ns, name, value):
            return incluster_annotate(a.group, a.version, a.plural, ns, name, value)

        def patch_status(ns, name, value):
            return incluster_status_condition(a.group, a.version, a.plural, ns, name, value)
    mutators = {"annotation": patch, "status": patch_status}

    client = HttpClient(a.snowplow_url)
    token = None
    for attempt in range(5):
        try:
            token = login(a.authn_url, a.user, a.password)
            break
        except Exception as e:  # noqa: BLE001
            print(f"fresh: login attempt {attempt + 1} failed: {e}", file=sys.stderr)
            time.sleep(2 * (attempt + 1))
    if token is None:
        return 2
    sink = _jsonl_sink(a.out)
    # The probe object is excluded from churn: churn writes the same
    # annotation key and would overwrite the probe's marker.
    targets = [(f"bench-ns-{n:02d}", f"{a.name_prefix}{n:02d}-{k:02d}")
               for n in range(1, a.churn_namespaces + 1)
               for k in range(1, a.churn_per_ns + 1)
               if (f"bench-ns-{n:02d}", f"{a.name_prefix}{n:02d}-{k:02d}")
               != (a.namespace, a.probe_name)]
    path = call_path("templates.krateo.io", "v1", "restactions",
                     FRESH_RA_NAME, a.ra_namespace)
    # Run 9: churn MODES as separate labelled phases, annotation first. An
    # annotation-only run is unchanged: same path, labels, order and records.
    modes = list(a.modes or ["annotation"])
    paths = {"annotation": path,
             "status": call_path("templates.krateo.io", "v1", "restactions",
                                 FRESH_STATUS_RA_NAME, a.ra_namespace)}
    push_since = None
    stream = None
    if not a.no_viewer:
        push_since, stream = arm_probe_viewer(client, token, paths[modes[0]], sink)
    # Start only once the driver's navigations reach snowplow (run 7's first
    # samples ran during the login phase, with no read load at all).
    if a.wait_for_load:
        # the gate reads /debug/vars, as the bench's debug reader (snowplow #1365); the probe's own reads stay
        # this user's
        if not a.debug_user:
            print("fresh: the start gate (--wait-for-load) reads /debug/vars and needs the debug reader "
                  "(--debug-user)", file=sys.stderr)
            return 2
        try:
            debug_token = login(a.authn_url, a.debug_user, a.password)
        except Exception as e:  # noqa: BLE001
            print(f"fresh: the debug reader's login failed: {type(e).__name__}", file=sys.stderr)
            return 2
        gate = wait_for_customer_load(client, debug_token, min_delta=a.load_min_delta,
                                      max_wait_s=a.load_max_wait_s)
        sink({"kind": "fresh_start_gate", **gate})
        if gate.get("refused"):
            print(f"fresh: REFUSED: {gate['why']}", file=sys.stderr)
            return 2
    rates = a.rates if a.rates else [a.churn_rate]
    fresh_phases(client, token, sink, modes=modes, rates=rates, mutators=mutators,
                 paths=paths, targets=targets, probe=(a.namespace, a.probe_name),
                 samples=a.samples, poll_ms=a.poll_ms, gap_s=a.gap_s,
                 viewer=not a.no_viewer, push_since=push_since, stream=stream)
    return 0


FRESH_BUDGET_S = 30.0        # freshness_probe's per-sample convergence budget
FRESH_PHASE_SLACK = 1.25     # phase share = samples x (budget + gap) x slack


def fresh_phase_budget_s(samples: int, gap_s: float) -> float:
    """A phase's wall-clock share: every sample at its full convergence
    budget plus the gap, +25 % for mutate / last-poll overrun. A phase that
    needs more is truncated (recorded) instead of overrunning the bounds the
    measure wait and the TTL budget are computed from (reviewer-small (d))."""
    return samples * (FRESH_BUDGET_S + gap_s) * FRESH_PHASE_SLACK


def fresh_phases(client, token, sink, *, modes, rates, mutators, paths, targets, probe,
                 samples, poll_ms, gap_s, viewer, push_since=None, stream=None,
                 probe_fn=None, churn_factory=None, arm=None, healthy=None,
                 clock: Callable[[], float] = time.time):
    """Every (mode, rate) phase in order: modes outer, rates inner. Labels are
    "list_dep@<rate>" (annotation, unchanged from run 8) and
    "list_dep_status@<rate>" (status). The probe and the churn of a phase use
    that mode's mutator; the probe polls that mode's RESTAction. The viewer
    for the first mode is armed by the caller (before the start gate, as in
    run 8); each later mode re-arms on its own path."""
    probe_fn = probe_fn or freshness_probe
    churn_factory = churn_factory or ChurnDriver
    arm = arm or arm_probe_viewer
    healthy = healthy or (lambda: readyz(client))
    for i, mode in enumerate(modes):
        mut = mutators[mode]
        if i > 0 and viewer:
            if stream is not None:
                stream.close()
            push_since, stream = arm(client, token, paths[mode], sink)
        for rate in rates:
            rate = float(rate)
            label = f"{FRESH_MODE_LABEL[mode]}@{rate:g}"
            churn = None
            if rate > 0:
                churn = churn_factory(
                    targets, rate, lambda t, m, mut=mut: mut(t[0], t[1], m),
                    on_failure=lambda f, label=label: sink({"kind": "churn_write_failed",
                                                            "label": label, **f})).start()
            probe_fn(
                client, token, paths[mode],
                lambda m, mut=mut: mut(probe[0], probe[1], m),
                samples=samples, poll_ms=poll_ms, gap_s=gap_s,
                label=label, sink=sink, healthy=healthy,
                push_since=push_since, observe=getattr(stream, "observe", None),
                viewer=stream if isinstance(stream, ProbeViewer) else None,
                deadline=clock() + fresh_phase_budget_s(samples, gap_s))
            if churn:
                sink({"kind": "churn", "label": label, **churn.stop()})
    if stream is not None:
        stream.close()


def arm_probe_viewer(client: HttpClient, token: str, path: str, sink,
                     stream_factory=RefreshStream):
    """Arm a /refreshes viewer on the probe cell, like the SPA would after
    rendering it. Returns (push_since, stream); (None, None) when snowplow did
    not stamp the refresh headers (then nothing can be armed — recorded)."""
    r = client.get(path, token)
    ref = r.refresh
    coords = refresh_coords(path, ref[1]) if ref else None
    if coords is None:
        sink({"kind": "fresh_viewer", "armed": False, "status": r.status,
              "why": "no X-Snowplow-Refresh-Key/Class on the probe's /call"})
        return None, None
    viewer = ProbeViewer(client.base, token, coords, ref[0], sink, stream_factory)
    # The passive-tab CONTROL (#817 re-gate): armed once on the same cell and
    # never re-armed, like an SPA tab that is open but not refetching. After a
    # key rotation its pushes stop: that is #819, measured directly.
    viewer.control = ProbeViewer(client.base, token, coords, ref[0], sink, stream_factory,
                                 role="control")
    sink({"kind": "fresh_viewer", "armed": True, "class": ref[1]})
    return viewer.push_since, viewer


class ProbeViewer:
    """The probe tab's /refreshes viewer on its one cell.

    Like the SPA (refreshSse.ts recordRefreshHeaders -> the arm hook's
    entry.key dependency), it RE-ARMS when a /call of the cell answers with a
    different X-Snowplow-Refresh-Key, and disarms when a successful /call
    carries no refresh headers (`observe`, fed every poll): the cell's key
    folds identity inputs that can change while the tab is open (binding UID,
    binding-set digest, RBAC sub-generation), and snowplow's armed set is
    frozen per connection. Run 9: the annotation probe's arm went dead minutes
    in, and 95 min of samples ran with no viewer, unrecorded (#817).

    The probe POLLS (every 100 ms), which a passive tab never does, so every
    arm has a generation (`gen`): samples are tagged with it, and `control`
    (role "control", never re-armed) is the passive-tab baseline."""

    def __init__(self, base: str, token: str, coords: dict, key: str, sink,
                 stream_factory=RefreshStream, clock: Callable[[], float] = time.time,
                 role: str = "probe"):
        self.base, self.token, self.coords = base, token, coords
        self.sink, self.stream_factory, self.clock = sink, stream_factory, clock
        self.role = role
        self.lock = threading.Lock()
        self.events: list[float] = []
        self.key = None
        self.stream = None
        self.gen = -1
        self.last_seen_t = None          # the last poll that still saw self.key
        self.control: "ProbeViewer | None" = None
        self._arm(key)

    def _record(self, state: str, **detail) -> None:
        self.sink({"kind": "fresh_viewer", "role": self.role, "state": state,
                   "t": self.clock(), **detail})

    def _arm(self, key: str | None) -> None:
        stream = None
        if key is not None:
            def on_refresh(k, t, armed=key):
                if k == armed:
                    with self.lock:
                        self.events.append(t)
            stream = self.stream_factory(
                self.base, self.token, [self.coords], on_refresh,
                on_state=lambda st, d: self._record(st, **d)).start()
        with self.lock:
            old, self.stream, self.key = self.stream, stream, key
            self.gen += 1
        if old is not None:
            old.close()

    def observe(self, resp: "Response") -> None:
        """One /call response of the cell: re-arm if its key rotated, disarm
        if a successful response carries no refresh headers (as the SPA)."""
        if resp.status != 200:
            return                       # the SPA records headers on success only
        new = resp.refresh[0] if resp.refresh else None
        now = self.clock()
        with self.lock:
            old, seen = self.key, self.last_seen_t
            if new == old:
                self.last_seen_t = now
                return
            self.last_seen_t = now
        if new is None:
            self._record("disarmed_no_headers", old_key=old[:16], last_old_t=seen)
        else:
            # The rotation happened between the last poll that saw the old key
            # and this one: both are recorded, so its time is bounded.
            self._record("key_rotated" if old else "rearmed",
                         old_key=(old or "")[:16], new_key=new[:16],
                         last_old_t=seen, first_new_t=now)
        self._arm(new)

    def push_since(self, t0: float) -> float | None:
        with self.lock:
            return next((t for t in self.events if t >= t0), None)

    def control_push_since(self, t0: float) -> float | None:
        return self.control.push_since(t0) if self.control else None

    def close(self) -> None:
        with self.lock:
            s, self.stream = self.stream, None
        if s is not None:
            s.close()
        if self.control is not None:
            self.control.close()


_MEM_FIELDS = (("HeapAlloc", "heap_alloc_mb"), ("HeapInuse", "heap_inuse_mb"),
               ("HeapIdle", "heap_idle_mb"), ("HeapReleased", "heap_released_mb"),
               ("HeapSys", "heap_sys_mb"), ("Sys", "sys_mb"), ("NextGC", "next_gc_mb"),
               ("StackInuse", "stack_inuse_mb"))


def gc_pauses(memstats: dict, prev_num_gc: int | None) -> tuple[list[float], int]:
    """The GC pauses (ms) since the sample that saw `prev_num_gc` GCs, from
    memstats' 256-entry ring (PauseNs[(k+255)%256] is GC number k's pause),
    and how many of them the ring no longer holds (more than 256 since)."""
    ring, num = memstats.get("PauseNs") or [], memstats.get("NumGC")
    if prev_num_gc is None or num is None or len(ring) != 256 or num < prev_num_gc:
        return [], 0
    first = max(prev_num_gc + 1, num - 255)
    return ([round(ring[(k + 255) % 256] / 1e6, 3) for k in range(first, num + 1)],
            first - prev_num_gc - 1)


_GOROUTINE_TOTAL = re.compile(rb"^goroutine profile: total (\d+)")
# Scheduler latency is a runtime/metrics histogram (/sched/latencies:seconds).
# snowplow publishes no runtime/metrics on /debug/vars (origin/main 7b3fdcdd),
# so a sample carries it only once an expvar of that name exists.
SCHED_LATENCY_KEY = "/sched/latencies:seconds"


def mem_sample(client: HttpClient, token: str | None,
               extra_prefixes: tuple[str, ...] = (),
               prev_num_gc: int | None = None) -> dict:
    """One memory sample: /readyz + /debug/vars memstats and a few counters,
    plus every expvar whose name starts with one of `extra_prefixes` (e.g. the
    #710 PR-0 fill counters — heap profiles cannot carry pprof labels, so the
    per-GVR / fill-reason attribution has to come from expvar during the
    burst). METADATA ONLY — never cache bodies.
    GC and scheduler evidence (run 12): the GC pauses since the previous
    sample (`prev_num_gc`), the GC's CPU share, and the goroutine count (the
    first line of /debug/pprof/goroutine?debug=1; nothing else of that body
    is kept)."""
    rec = {"kind": "mem", "t": time.time(),
           "readyz": client.get("/readyz", None).status}
    r = client.get("/debug/vars", token)
    rec["vars_status"] = r.status
    if r.status == 200:
        try:
            v = json.loads(r.body)
        except ValueError:
            return rec
        m = v.get("memstats") or {}
        for k, out in _MEM_FIELDS:
            if k in m:
                rec[out] = round(m[k] / 1048576, 1)
        rec["num_gc"] = m.get("NumGC")
        rec["gc_pauses_ms"], rec["gc_pauses_lost"] = gc_pauses(m, prev_num_gc)
        rec["gc_pause_total_ms"] = (round(m["PauseTotalNs"] / 1e6, 3)
                                    if m.get("PauseTotalNs") is not None else None)
        rec["gc_cpu_fraction"] = m.get("GCCPUFraction")
        # #969: the fraction is as of the last GC; its time windows it (store_rebuild.gc_share)
        rec["last_gc"] = m.get("LastGC")
        rec["sched_latencies"] = v.get(SCHED_LATENCY_KEY)
        rec["heap_objects"] = m.get("HeapObjects")
        rec["customer_resolve_inflight"] = v.get("snowplow_customer_resolve_inflight")
        rec["refresher_queue_depth"] = v.get("snowplow_refresher_queue_depth")
        rc = v.get("snowplow_resolved_cache") or {}
        rec["cache_entries"], rec["cache_bytes"] = rc.get("entries"), rc.get("bytes")
        rec["prewarm_complete"] = v.get("snowplow_prewarm_complete")
        hit, miss = _sum_l1(v.get("snowplow_dispatch_l1_lookups"))
        rec["l1_lookups"] = (hit + miss) if hit is not None else None
        # #1717: which tracked families this SUT publishes, read from the whole document (not from the prefixes the
        # capture was asked for): a family the SUT lacks is a recorded state of every sample, not a missing field
        rec["families"] = families_present(v)
        if extra_prefixes:
            rec["extra"] = {k: v[k] for k in sorted(v) if k.startswith(tuple(extra_prefixes))}
        g = client.get("/debug/pprof/goroutine?debug=1", token)
        n = _GOROUTINE_TOTAL.match(g.body) if g.status == 200 else None
        rec["goroutines"] = int(n.group(1)) if n else None
    return rec


# ─── CPU profiles (run 12) ──────────────────────────────────────────────────
#
# Run 11's storm analysis had heap profiles only: CPU cost could only be
# inferred from allocations. mem606 also takes CPU profiles
# (/debug/pprof/profile?seconds=N) on its own thread, so its memstats cadence
# holds while a profile runs:
#   storm     back to back from the sampler's start until `storm_s` after the
#             load is first seen (the login storm);
#   burst     back to back from `burst_pre_s` before to `burst_post_s` after
#             the composite burst (`burst_at_s` after the load is first seen);
#   periodic  one profile every `every_s` otherwise.
# Each one is a `cpu_profile` record with the window it covers; the files are
# cpu-NN-HHMMSS.pb.gz next to the heap profiles.


@dataclass(frozen=True)
class CpuPlan:
    profile_s: int = 30
    storm_s: float = 600.0
    every_s: float = 300.0
    burst_at_s: float | None = None
    burst_pre_s: float = 60.0
    burst_post_s: float = 240.0
    # #1717: may the profiler run in the GATED phases (storm, churn, steady)? A run's latency gates judge those
    # phases; a back-to-back profile in the storm sat on a pod at 3.99 of 4 cores (run 34 attempt 7), a cost nothing
    # measured at that load. The bench's choice (`--cpu-profile-gated` opts in): False, profile only inside the
    # burst window, the one phase no latency gate judges. The windows still define the phases either way. The
    # dataclass default is that choice too; a plan recorded before #1717 has no such key (profiling_policy: "legacy").
    profile_gated: bool = False

    def burst_end(self, anchor: float) -> float | None:
        return None if self.burst_at_s is None else anchor + self.burst_at_s + self.burst_post_s

    def window(self, now: float, anchor: float) -> str | None:
        """The back-to-back window `now` lies in (anchor = when the load was
        first seen, until then the sampler's start), None outside them."""
        if now < anchor + self.storm_s:
            return "storm"
        if self.burst_at_s is not None and \
                anchor + self.burst_at_s - self.burst_pre_s <= now < \
                anchor + self.burst_at_s + self.burst_post_s:
            return "burst"
        return None

    def next_window_start(self, now: float, anchor: float) -> float | None:
        b = None if self.burst_at_s is None else anchor + self.burst_at_s - self.burst_pre_s
        return b if b is not None and b > now else None


def pprof_window(body: bytes) -> tuple[float, float] | None:
    """(start epoch s, duration s) a CPU profile itself recorded: its
    time_nanos (field 9) and duration_nanos (field 10) of profile.proto,
    read from the top level of the (gzipped) message. None if unreadable."""
    try:
        b = gzip.decompress(body) if body[:2] == b"\x1f\x8b" else body
    except (OSError, EOFError):
        return None
    i, got = 0, {}

    def varint(i):
        v = shift = 0
        while True:
            c = b[i]
            v |= (c & 0x7F) << shift
            i += 1
            if not c & 0x80:
                return v, i
            shift += 7
    try:
        while i < len(b):
            key, i = varint(i)
            field, wire = key >> 3, key & 7
            if wire == 0:
                v, i = varint(i)
                if field in (9, 10):
                    got[field] = v
            elif wire == 2:
                n, i = varint(i)
                i += n
            elif wire == 1:
                i += 8
            elif wire == 5:
                i += 4
            else:
                return None
    except IndexError:
        return None
    if 9 not in got or 10 not in got:
        return None
    return got[9] / 1e9, got[10] / 1e9


def cpu_profiler(client: HttpClient, plan: CpuPlan, *, token_fn: Callable[[], str | None],
                 anchor_fn: Callable[[], float], stopped: Callable[[], bool],
                 out_dir: str, sink: Callable[[dict], None],
                 clock: Callable[[], float] = time.time,
                 sleep: Callable[[float], None] = time.sleep,
                 retry_s: float = 5.0) -> int:
    """Take CPU profiles by `plan` until `stopped()`; returns how many were
    written. `client` must time out later than plan.profile_s."""
    n = 0
    last = None
    while not stopped():
        now, anchor = clock(), anchor_fn()
        window = plan.window(now, anchor)
        if not plan.profile_gated:
            # #1717: only a profile that ENDS inside the burst window is taken; anywhere else the profiler waits
            # (for the burst window's start, or, once it is over, until the stream ends)
            end = plan.burst_end(anchor)
            if window != "burst" or end is None or now + plan.profile_s > end:
                nxt = plan.next_window_start(now, anchor)
                sleep(max(0.1, retry_s if nxt is None else min(nxt - now, retry_s)))
                continue
        elif window is None:
            if last is None or now - last >= plan.every_s:
                window = "periodic"
            else:
                due = [t for t in (last + plan.every_s, plan.next_window_start(now, anchor))
                       if t is not None]
                # at least 0.1 s: `now + (due - now)` can round below `due`
                sleep(max(0.1, min(min(due) - now, retry_s)))
                continue
        token = token_fn()
        if not token:
            sleep(retry_s)
            continue
        t0 = clock()
        r = client.get(f"/debug/pprof/profile?seconds={plan.profile_s}", token)
        t1 = clock()
        rec = {"kind": "cpu_profile", "t": t1, "t_start": t0, "t_end": t1,
               "seconds": plan.profile_s, "window": window, "status": r.status}
        if r.status == 200 and r.body:
            n += 1
            name = f"cpu-{n:02d}-{time.strftime('%H%M%S', time.gmtime(t0))}.pb.gz"
            with open(os.path.join(out_dir, name), "wb") as fh:
                fh.write(r.body)
            rec.update(profile=name, bytes=len(r.body))
            # what the profile itself covers (#839 gate): the request's own
            # interval also holds its queueing and transfer
            pw = pprof_window(r.body)
            if pw:
                rec.update(prof_start=pw[0], prof_duration_s=round(pw[1], 3))
            if t1 - t0 > plan.profile_s + 5:
                rec["slow_request"] = True
            last = t0
            sink(rec)
        else:
            rec.update(profile=None, error=r.error or f"http {r.status}")
            sink(rec)
            sleep(retry_s)
    return n


def memwatch(client: HttpClient, login_fn: Callable[[], str], *, duration_s: float,
             interval_s: float = 15.0, profile_every_s: float = 120.0,
             out_dir: str = "/out", sink: Callable[[dict], None] = print,
             extra_prefixes: tuple[str, ...] = (),
             burst_interval_s: float = 5.0, burst_window_s: float = 60.0,
             load_min_delta: int = 100,
             stop_file: str | None = None,
             cpu: CpuPlan | None = None, cpu_client: HttpClient | None = None,
             clock: Callable[[], float] = time.time,
             sleep: Callable[[float], None] = time.sleep) -> int:
    """The standard run-time memory capture (run 7 → #710): a memstats sample
    every `interval_s`, and a heap profile (/debug/pprof/heap) at the FIRST
    Ready, every `profile_every_s` while Ready, and at every not-Ready → Ready
    transition (a restart). Profiles are written to out_dir; their names are
    emitted as `heap_profile` records.

    The stream is framed like the driver's (#817): `mem_start` first,
    `mem_end` (how many mem records) last, so a cut file is detected. It ends
    at duration_s, or as soon as `stop_file` exists (the collect step asks for
    the final stream before it copies it).

    With `cpu`, CPU profiles are taken on a second thread (cpu_profiler, on
    `cpu_client`, whose timeout outlasts a profile) by that plan, anchored at
    the load first seen; mem_start carries the plan, mem_end the count."""
    os.makedirs(out_dir, exist_ok=True)
    token = None
    end = clock() + duration_s
    samples = 0
    lock, closed = threading.Lock(), [False]
    raw_sink = sink

    def sink(rec):      # two writers; nothing follows mem_end
        with lock:
            if not closed[0]:
                raw_sink(rec)
    t_start = clock()
    sink({"kind": "mem_start", "t": t_start, "duration_s": duration_s,
          "interval_s": interval_s, "http_timeout_s": getattr(client, "timeout", None),
          **({"cpu_plan": asdict(cpu)} if cpu else {})})
    state = {"token": None, "anchor": t_start}
    stop_cpu = threading.Event()
    cpu_n = [0]
    cpu_thread = None
    if cpu:
        def run_cpu():
            cpu_n[0] = cpu_profiler(cpu_client or client, cpu,
                                    token_fn=lambda: state["token"],
                                    anchor_fn=lambda: state["anchor"],
                                    stopped=stop_cpu.is_set, out_dir=out_dir, sink=sink,
                                    sleep=stop_cpu.wait)
        # started by the loop once a sample authenticated, so the first
        # profile does not wait out the profiler's retry
        cpu_thread = threading.Thread(target=run_cpu, name="cpu-profiler", daemon=True)
    prev_gc = None
    # Burst resolution (#710: heap went 0.6 -> 6.35 GB in 16 s, so 15 s
    # samples see at most one point inside it): sample every burst_interval_s
    # until the load is seen (L1 lookups +load_min_delta from the first
    # reading) and for burst_window_s after that, then every interval_s.
    l1_base = None
    burst_until = None
    was_ready = False
    last_prof = None
    n = 0
    while clock() < end and not (stop_file and os.path.exists(stop_file)):
        if token is None:
            try:
                token = login_fn()
            except Exception as e:  # noqa: BLE001
                sink({"kind": "mem", "t": clock(), "login_error": type(e).__name__})
                samples += 1
        rec = mem_sample(client, token, extra_prefixes, prev_gc)
        rec["t"] = clock()
        prev_gc = rec.get("num_gc", prev_gc)
        if rec.get("vars_status") == 401:
            token = None
        state["token"] = token
        if cpu_thread is not None and token and cpu_thread.ident is None:
            cpu_thread.start()
        l1 = rec.get("l1_lookups")
        if l1 is not None:
            if l1_base is None:
                l1_base = l1
            elif burst_until is None and l1 - l1_base >= load_min_delta:
                burst_until = clock() + burst_window_s
                rec["load_detected"] = True
                state["anchor"] = rec["t"]
        fast = burst_until is None or clock() < burst_until
        rec["interval_s"] = burst_interval_s if fast else interval_s
        sink(rec)
        samples += 1
        ready = rec.get("readyz") == 200
        if ready and token and (not was_ready or last_prof is None
                                or clock() - last_prof >= profile_every_s):
            r = client.get("/debug/pprof/heap", token)
            if r.status == 200 and r.body:
                n += 1
                name = f"heap-{n:02d}-{time.strftime('%H%M%S', time.gmtime(clock()))}" \
                       f"{'-ready' if not was_ready else ''}.pb.gz"
                with open(os.path.join(out_dir, name), "wb") as fh:
                    fh.write(r.body)
                sink({"kind": "heap_profile", "t": clock(), "profile": name,
                      "bytes": len(r.body), "at": "ready" if not was_ready else "load"})
                last_prof = clock()
        was_ready = ready
        sleep(rec["interval_s"])
    stop_cpu.set()
    if cpu_thread is not None and cpu_thread.ident is not None:
        # a profile in flight ends within profile_s; past that, mem_end closes
        # the stream and a late record is dropped
        cpu_thread.join(cpu.profile_s + 30)
    sink({"kind": "mem_end", "t": clock(), "samples": samples, "profiles": n,
          **({"cpu_profiles": cpu_n[0]} if cpu else {}),
          "stopped": bool(stop_file and os.path.exists(stop_file))})
    closed[0] = True
    with open(os.path.join(out_dir, "done"), "w") as fh:
        fh.write("1")
    return n


def _cmd_memwatch(a) -> int:
    client = HttpClient(a.snowplow_url)
    sink = _jsonl_sink(a.out)
    cpu = (CpuPlan(profile_s=a.cpu_profile_s, storm_s=a.cpu_storm_s, every_s=a.cpu_every_s,
                   burst_at_s=a.burst_at_s, profile_gated=a.cpu_profile_gated)
           if a.cpu_profile_s > 0 else None)
    memwatch(client, lambda: login(a.authn_url, a.user, a.password),
             duration_s=a.duration_s, interval_s=a.interval_s,
             profile_every_s=a.profile_every_s, out_dir=a.out_dir, sink=sink,
             extra_prefixes=tuple(a.vars_prefix or ()), stop_file=a.stop_file,
             cpu=cpu, cpu_client=HttpClient(a.snowplow_url, timeout=a.cpu_profile_s + 30))
    # Stay up so the collect step can copy the profiles out (kubectl cp). The
    # mem606 Job's wrapper lingers itself (--linger-s 0), so a crash here
    # still leaves the stream copyable.
    time.sleep(a.linger_s)
    return 0


# driver-stuck's exit when the pod listing proves nothing either way (empty,
# unparseable, no `items`: the API server did not answer). Never a failure:
# run 16 attempt 2 lost 65 healthy minutes of measure to a ~5 min API outage
# read as "the driver never started".
DRIVER_STUCK_UNKNOWN = 3


def _cmd_job_pod_record(a) -> int:
    """job_pod records of one Job. A listing that could not be read (run606's
    --unreadable, or an empty / unparseable / item-less body) is recorded as
    UNREADABLE: how the pods ended is unknown — never "missing", which reads
    as "never started" (run 16's bug, at collect)."""
    why = a.unreadable
    pods = None
    if why is None:
        raw = sys.stdin.read()
        try:
            pods = json.loads(raw) if raw.strip() else None
        except ValueError:
            pods = None
        if not isinstance(pods, dict) or not isinstance(pods.get("items"), list):
            why = "the pod listing was empty or unparseable"
    if why is not None:
        print(json.dumps({"kind": "job_pod", "job": a.job, "t": time.time(), "pod": None,
                          "unreadable": True, "why": why}))
        return 0
    print("\n".join(json.dumps(r) for r in job_pod_records(pods, a.job)))
    return 0


def _cmd_driver_stuck(a) -> int:
    """0 = no driver pod is stuck; 1 = one is, on positive evidence (the
    reason is printed); DRIVER_STUCK_UNKNOWN = the listing proves nothing."""
    raw = sys.stdin.read()
    try:
        pods = json.loads(raw) if raw.strip() else None
    except ValueError:
        pods = None
    if not isinstance(pods, dict) or not isinstance(pods.get("items"), list):
        print("the driver pods could not be read (no pod listing): unknown, not stuck")
        return DRIVER_STUCK_UNKNOWN
    why = driver_pod_stuck(pods, time.time(), pending_s=a.pending_s,
                           init_restarts=a.init_restarts)
    if why:
        print(why)
        return 1
    return 0


def _cmd_pod_why(a) -> int:
    """pod_why of `kubectl get pods -l job-name=<job> -o json` on stdin: one line, never empty."""
    raw = sys.stdin.read()
    try:
        pods = json.loads(raw) if raw.strip() else None
    except ValueError:
        pods = None
    print(pod_why(pods, a.job))
    return 0


def _cmd_pod_record(a) -> int:
    print(json.dumps(pod_record(json.loads(sys.stdin.read() or "{}"), a.phase)))
    return 0


def _cmd_digest_gate(a) -> int:
    rec = image_digest_gate(json.loads(sys.stdin.read() or "{}"), a.expected,
                            require_settled=a.require_settled, kind=a.kind, what=a.what)
    print(json.dumps(rec))
    return {"MATCH": 0, "UNSETTLED": 4}.get(rec["result"], 3)


def _cmd_check_prefixes(a) -> int:
    missing = prefixes_missing(a.prefixes)
    if missing:
        print("run-8 keys no MEM_VARS_PREFIXES entry captures: " + " ".join(missing),
              file=sys.stderr)
        return 2
    return 0


def churn_write_failures_report(recs: list[dict]) -> dict:
    """fresh606's failed churn writes (#919), per churn phase: how many, by
    the API server's status code (or, with none, what failed), and when the
    first and the last were. Report only. A phase whose churn record counts
    failures with no failure record of its own was written before #919."""
    fails = [r for r in recs if r.get("kind") == "churn_write_failed"]
    out: dict[str, dict] = {}
    for c in (r for r in recs if r.get("kind") == "churn"):
        out[c.get("label")] = {"issued": c.get("issued"), "failed": c.get("failed"), "recorded": 0,
                               "by_status": {}, "first_t": None, "last_t": None}
    for f in sorted(fails, key=lambda r: r.get("t") or 0):
        ph = out.setdefault(f.get("label"), {"issued": None, "failed": None, "recorded": 0,
                                             "by_status": {}, "first_t": None, "last_t": None})
        ph["recorded"] += 1
        key = str(f["status"]) if f.get("status") is not None else f"no status: {f.get('error')}"
        ph["by_status"][key] = ph["by_status"].get(key, 0) + 1
        ph["first_t"] = f.get("t") if ph["first_t"] is None else ph["first_t"]
        ph["last_t"] = f.get("t")
    for ph in out.values():
        if ph["failed"] and not ph["recorded"]:
            ph["note"] = "failures counted without a record each (fresh606 before #919): no time or status"
    return out


def _cluster_sample_reports(report: dict, recs: list[dict], apf_path: str | None,
                            k6_calls: list[tuple[float, float]] | None = None, browser: dict | None = None) -> None:
    """#919's report-only sections of verdict.json: run606's kubectl top
    samples (answered / failed), the API server's flow control per phase
    (bench/apf.py, streamed from `apf_path`: run606's apf.jsonl.gz) and
    fresh606's failed churn writes; and the figures #922's acceptance is
    read from (bench/figures.py: boot as its own phase)."""
    from bench import apf, figures, sampler
    report["top_samples_report_only"] = sampler.summary(recs, "top")
    window, boot_facts = figures.boot_window(recs)
    churns = [r for r in recs if r.get("kind") == "churn"]
    fresh = [r for r in recs if r.get("kind") == "fresh"]
    mem = [r for r in recs if r.get("kind") in ("mem_start", "mem", "heap_profile", "cpu_profile", "mem_end")]
    before = [r.get("t") for r in recs if r.get("kind") == "snowplow_pod" and r.get("phase") == "before"
              and r.get("t") is not None]
    have = apf_path is not None and os.path.exists(apf_path)
    rep = apf.report(iter_jsonl(apf_path) if have else [], run_phases(mem, fresh + churns), _phase_of,
                     min(before) if before else None, boot=window)
    if apf_path is not None and not have:
        rep["note"] += f"; {apf_path} does not exist"
    report["apiserver_flowcontrol_report_only"] = rep
    # #1089: the TCP path under snowplow (its pod's SYN retransmits, its node's
    # conntrack, the API server's codes), per phase; the APF stream read again
    from bench import netpath
    report["tcp_path_report_only"] = netpath.report(
        recs, iter_jsonl(apf_path) if have else [], run_phases(mem, fresh + churns), _phase_of,
        min(before) if before else None, boot=window)
    warnings = report.setdefault("report_warnings", [])
    for k, sec in report["tcp_path_report_only"].items():
        if isinstance(sec, dict) and sec.get("status") == netpath.UNMEASURED:
            warnings.append(f"tcp_path {k}: UNMEASURED ({sec.get('why')})")
    if rep["status"] == apf.REPORT_ABSENT:
        warnings.append(f"apiserver_flowcontrol report: {rep['note']}")
    elif not rep["samples"]["answered"]:
        warnings.append(f"apiserver_flowcontrol report: all {rep['samples']['failed']} samples failed "
                        f"({rep['samples']['failed_by_error']}): the flow-control evidence is missing")
    if report["top_samples_report_only"]["failed"]:
        t = report["top_samples_report_only"]
        warnings.append(f"kubectl top: {t['failed']} of {t['failed'] + t['answered']} samples failed "
                        f"(longest unanswered stretch {t['longest_unanswered_s']} s)")
    report["churn_write_failures_report_only"] = churn_write_failures_report(recs)
    report["acceptance_figures_report_only"] = figures.run_figures(report, recs, window, boot_facts, k6_calls,
                                                                   browser)


def measured_phases(recs: list[dict], report: dict) -> list[tuple[str, float | None, float | None]]:
    """#1422: every measured phase the report knows the start and end of, as (name, start, end): boot
    (figures.boot_window: the restart to the new pod's Ready), the storm and the burst
    (cpu_profile_windows: the storm from its own anchor, never run_phases' open -inf), each churn step
    (churn_windows). The customers' calls, hours long, are not one phase: they are marked per latency
    block (measured_blocks)."""
    from bench import figures
    mem = [r for r in recs if r.get("kind") in ("mem_start", "mem", "heap_profile", "cpu_profile", "mem_end")]
    out: list[tuple[str, float | None, float | None]] = []
    boot, _ = figures.boot_window(recs)
    if boot is not None:
        out.append(("boot", boot[0], boot[1]))
    win = cpu_profile_windows(mem)
    for name in ("storm", "burst"):
        if win is not None and win.get(name):
            out.append((name, win[name]["t0"], win[name]["t1"]))
    out += [(f"churn:{label}", t0, t1) for label, t0, t1, _ in churn_windows(
        [r for r in recs if r.get("kind") in ("fresh", "churn")])]
    return out


def measured_blocks(report: dict):
    """#1422: what marks the latency blocks the pair statistics use (clusterops.block_marks): the
    customers' span, the gate's windows (custlat.pooled: storm / burst / churn / steady), custlat's
    BLOCK_S and its split of an interval by phase."""
    from bench import custlat
    cl = report.get("customer_latency") or {}
    wins = custlat.pooled([(n, float(a), float(b)) for n, a, b in cl.get("windows") or []])
    return cl.get("k6_span"), wins, custlat.BLOCK_S, lambda a, b: custlat._seconds(a, b, wins)


def first_request(report: dict, recs: list[dict]) -> tuple[float | None, str]:
    """#1494 (5): (the drivers' first request's START, where it was read): k6's earliest customer call start
    (custlat's k6_first_start: a point's time is the request's end, minus its duration), else the load606
    driver's first navigation start; (None, why) when neither is recorded."""
    t = (report.get("customer_latency") or {}).get("k6_first_start")
    if isinstance(t, (int, float)):
        return float(t), "k6's first customer call, its start: the point's time (the request's end) minus its duration"
    starts = [r["start"] for r in recs if r.get("kind") == "nav" and isinstance(r.get("start"), (int, float))]
    if starts:
        return float(min(starts)), "the load606 driver's first navigation, its start"
    return None, "no driver record holds a request (no k6 call, no navigation)"


def boot_window_overlap(env: dict, recs: list[dict], report: dict) -> dict:
    """#1494 (4): report["boot_window_overlap_report_only"] (bench/bootwindow.py overlap_report) over the
    measured phases (measured_phases) and the gate's (custlat.pooled of the customers' windows). Report-only:
    a failure reads UNKNOWN, never "not overlapped"."""
    from bench import bootwindow, custlat
    try:
        wins = (report.get("customer_latency") or {}).get("windows") or []
        gate = custlat.pooled([(n, float(a), float(b)) for n, a, b in wins])
        return bootwindow.overlap_report((env or {}).get("boot_window"), measured_phases(recs, report), gate)
    except Exception as e:  # noqa: BLE001 — a report-only section never changes, nor stops, the verdict
        why = f"the report failed: {type(e).__name__}: {e}"
        return {"state": "UNKNOWN", "why": why, "phases": [], "gate": {},
                "lines": [f"INFO boot window overlap: UNKNOWN ({why})"]}


MEASURE_PHASE = "measure"


def measure_span(recs: list[dict], report: dict, browser: dict | None = None,
                 phases: list | None = None) -> tuple[str, float | None, float | None]:
    """#1422 (2026-11-16): the whole measure, (MEASURE_PHASE, start, end): from the measured reboot (the boot
    window's restart) to the drivers' last record (the latest end of a measured phase, of k6's customer calls,
    of a real-browser page load and of a load606 driver navigation). No boot record: its start is not recorded
    (an overlap is undecided)."""
    from bench import k6eval
    boot = next((float(r["t_restart"]) for r in recs if r.get("kind") == "boot"
                 and isinstance(r.get("t_restart"), (int, float))), None)
    ends = [t1 for _, _, t1 in (phases if phases is not None else measured_phases(recs, report)) if t1 is not None]
    span = (report.get("customer_latency") or {}).get("k6_span")
    if span:
        ends.append(float(span[1]))
    # the real browsers' page loads (k6), or the load606 driver's navigations
    ends += [n["start"] + float(n.get("wall_ms") or 0) / 1000
             for n in [*k6eval.browser_navs(browser), *(r for r in recs if r.get("kind") == "nav")]
             if isinstance(n.get("start"), (int, float))]
    return MEASURE_PHASE, boot, (max(ends) if ends else None)


def cluster_operations_report(path: str | None, recs: list[dict], report: dict, browser: dict | None = None) -> dict:
    """report["cluster_operations_report_only"] (bench/clusterops.py), and its warnings added to
    report_warnings. A report that fails reads "operations could not be read", like a record that
    is not there: never as no operation. Its first phase is the whole measure (measure_span)."""
    from bench import clusterops
    try:
        phases = measured_phases(recs, report)
        sec = clusterops.report(path, [measure_span(recs, report, browser, phases), *phases], measured_blocks(report),
                                run_report=report)
    except Exception as e:  # noqa: BLE001 — a report-only section never changes, nor stops, the verdict
        why = f"the report failed: {type(e).__name__}: {e}"
        sec = {"state": "UNREADABLE", "why": why, "operations": None, "phases": [],
               "lines": [f"INFO cluster operations: {clusterops.SAID_UNKNOWN}{why}"]}
    if path is not None:      # asked for (run606 always does): an unreadable record, and each overlap, is a warning
        report.setdefault("report_warnings", []).extend(clusterops.warnings(sec))
    return sec


def measured_users_known_at_boot(settle_path: str | None) -> dict:
    """report["measured_users_known_at_boot"]: whether the measure's k6 users were signed in before the measured boot
    (the settle step's warm-up drives them, #1511). A run with no settle step (a bench before #1511) did not; one
    whose settle record is missing is not known."""
    if settle_path is None:
        return {"value": False, "line": "measured users NOT known at boot: no warm-up (a bench before #1511)"}
    try:
        with open(settle_path) as fh:
            rec = json.load(fh)
    except (OSError, ValueError):
        rec = None
    if not isinstance(rec, dict) or not (rec.get("load") or {}).get("started_at"):
        return {"value": None, "line": "measured users known at boot: UNKNOWN (no settle record of a warm-up that ran)"}
    return {"value": True, "warmup_started_at": rec["load"]["started_at"],
            "line": "measured users known at boot (warm-up signed them in, from "
                    f"{rec['load']['started_at']}): not comparable as cold with a run before #1511; the fresh "
                    "never-signed-in identity classes are the cold path"}


def recorded_env_events(path: str | None) -> tuple[list[dict] | None, str]:
    """([{t0, t1, what}], "") the environment events the run recorded, or (None, why they are not known): every
    operation of the run's cluster in its cluster-operations record (one still running at the read lasts to the
    read). A missing or unreadable record is not "no event"."""
    from bench import clusterops
    if path is None:
        return None, "no cluster-operations record was given"
    rec, why = clusterops.load(path)
    if rec is None:
        return None, why
    if not rec.get("readable") or not isinstance(rec.get("operations"), list):
        return None, str(rec.get("unreadable") or "the record holds no operations")
    out = []
    for o in rec["operations"]:
        if o.get("start_t") is None:
            return None, f"operation {o.get('id')} has no start time"
        out.append({"t0": o["start_t"], "t1": o.get("end_t") if o.get("end_t") is not None else rec.get("read_at"),
                    "what": clusterops.op_text(o)})
    return out, ""


def _cmd_evaluate(a) -> int:
    # #1525 review: a real browser is judged by what its pod was configured to do, read from the run's own
    # manifest: without it the judgment would silently fall back to the old (container) rule. Every k6 run's
    # evidence holds its loadgen-job.yaml (run606 writes it before it applies the Jobs; reevaluate passes it)
    if a.browser_out is not None and a.loadgen_job is None:
        print("refusing: --browser-out needs --loadgen-job (the run's loadgen-job.yaml): the renderer watch its "
              "browser pod was configured with decides how its loads are judged", file=sys.stderr)
        return 2
    recs = []
    streams = []
    mem_streams = []
    missing_inputs = []
    for p in a.inputs:
        # an input run606 names and collect never wrote (top-boot.jsonl when the boot outran its sampler):
        # its records are MISSING, said in the report; evaluate crashed on it and left verdict.json empty
        if not os.path.exists(p):
            missing_inputs.append(os.path.basename(p))
            continue
        rs = _read_jsonl(p)
        recs.extend(rs)
        s = driver_stream(p, rs)
        if s is not None:
            streams.append(s)
        ms = framed_stream(MEM_FRAMING, p, rs)
        if ms is not None:
            mem_streams.append(ms)
    navs = [r for r in recs if r.get("kind") == "nav"]
    k6 = None
    if a.k6_out is not None or a.browser_out is not None:
        # #830 run 11: page loads come from the real browsers; k6 is the load
        from bench import k6eval
        k6 = {"k6": k6eval.read_k6_out(a.k6_out, "k6") if a.k6_out else None,
              "browser": k6eval.read_k6_out(a.browser_out, "browser") if a.browser_out else None,
              "viewer": k6eval.read_viewer_out(a.k6_out) if a.k6_out else None,
              "viewers": not a.no_viewers,
              "sessions": a.browser_sessions,
              "logs": a.browser_log,
              # the owner's ruling (2026-11-17): a lost session is judged by the RECORDED environment events
              # that overlapped it: the cluster's control-plane operations (cluster-operations.json)
              "env_events": recorded_env_events(a.cluster_operations)}
        # #1525 review: what the browser pod was CONFIGURED to do (its recorded config's renderer watch) decides
        # which rule judges its loads and which records it owes, never which files happen to exist
        if k6["browser"] is not None:
            k6["browser"]["renderer_watch"], k6["browser"]["renderer_watch_why"] = \
                k6eval.renderer_watch_of(a.loadgen_job)
        navs = k6eval.browser_navs(k6["browser"])
    fresh = [r for r in recs if r.get("kind") == "fresh"]
    vs = sorted((r for r in recs if r.get("kind") == "vars"
                 and not r.get("unreadable")), key=lambda r: r.get("t", 0))
    tops = []
    for r in recs:
        if r.get("kind") == "top":
            parts = (r.get("raw") or "").split()
            try:
                r["rss_bytes"] = _parse_quantity(parts[2]) if len(parts) >= 3 else None
            except ValueError as e:
                r["rss_bytes"], r["rss_unreadable"] = None, str(e)
            tops.append(r)
    result = evaluate(navs, fresh, vs, tops=tops, run8=a.run8,
                      login_curves=[r for r in recs if r.get("kind") == "login_curve"],
                      preflights=[r for r in recs if r.get("kind") == "preflight"],
                      snowplow_pods=[r for r in recs if r.get("kind") == "snowplow_pod"],
                      mem=[r for r in recs if r.get("kind") in
                           ("mem_start", "mem", "heap_profile", "cpu_profile", "mem_end")],
                      expected_digest=a.expect_digest,
                      image_digests=[r for r in recs if r.get("kind") == "image_digest"],
                      frontend_tag=a.frontend_tag, expected_frontend_digest=a.expect_frontend_digest,
                      frontend_digests=[r for r in recs if r.get("kind") == "frontend_image_digest"],
                      push_refetches=[r for r in recs if r.get("kind") == "push_refetch"],
                      viewer_stats=[r for r in recs if r.get("kind") == "viewer_stats"],
                      fresh_truncated=[r for r in recs if r.get("kind") == "fresh_truncated"],
                      driver_streams=streams,
                      fresh_viewers=[r for r in recs if r.get("kind") == "fresh_viewer"],
                      mem_streams=mem_streams,
                      job_pods=[r for r in recs if r.get("kind") == "job_pod"],
                      viewer_dead=sorted((r for r in recs if r.get("kind") == "viewer_dead"),
                                         key=lambda r: r.get("t") or 0),
                      k6=k6,
                      churns=[r for r in recs if r.get("kind") == "churn"],
                      api_outages=[r for r in recs if r.get("kind") == "api_unreachable"],
                      profile_dir=a.profile_dir,
                      collect_copies=[r for r in recs if r.get("kind") == "collect_copy"])
    result["report"]["missing_inputs"] = missing_inputs
    for name in missing_inputs:
        result["report"].setdefault("report_warnings", []).append(
            f"input {name} does not exist: its records are missing from this verdict, not zero")
    # the cluster's shape (gke-shape): "control_plane": "regional" from run 17;
    # runs 14-16 have no record (their control plane was zonal)
    result["report"]["cluster_shape"] = next((r for r in recs if r.get("kind") == "cluster_shape"), None)
    # installer#614: what the bench installed on the cluster BEFORE the installer
    # (cert-manager, mirroring krateo-057's hand install; bench/cert_manager.py),
    # as helm read it back. Shown with the verdict, never judged; none recorded
    # is said, never read as "nothing was installed"
    prereq = [r for r in recs if r.get("kind") == "cluster_prerequisite"]
    result["report"]["cluster_prerequisites"] = prereq
    if not prereq:
        result["report"].setdefault("report_warnings", []).append(
            "cluster prerequisites: no cert-manager record (installer#614): what ran before the installer "
            "is unrecorded, not absent")
    # run 23: was snowplow tracing, with which sampler, and was an OTLP receiver on its node
    # (bench/tracing.py)? INFO lines, never judged; no reading reads UNKNOWN, never "off"
    from bench import tracing
    result["report"]["tracing_report_only"] = tr = _report_only(tracing.report, a.tracing)
    for ln in tr.get("lines") or []:
        print(ln, file=sys.stderr, flush=True)
    # run 24 (INFO, never judged): every node's CPU platform (bench/nodes.py, cluster-shape-nodes.jsonl),
    # snowplow's Go runtime settings (GO* env from the tracing readings; bench/goruntime.py) and k6's
    # customer calls per user bucket (the judged cells pool every bucket)
    from bench import custlat, goruntime, nodes
    result["report"]["nodes_report_only"] = _report_only(nodes.report, recs)
    result["report"]["go_runtime_report_only"] = _report_only(
        goruntime.report, a.tracing, [r for r in recs if r.get("kind") == "mem"])
    result["report"]["user_buckets_report_only"] = _report_only(
        custlat.user_bucket_report, (k6 or {}).get("k6"),
        ((result["report"].get("customer_latency") or {}).get("windows")) or [])
    # #1297 (INFO, never judged): the orchestrator's own host load (bench/hostload.py, host-load.jsonl):
    # the preflight reading, every 15 s sample, and the host's load in each API outage run606's polls saw
    from bench import hostload
    result["report"]["host_load_report_only"] = _report_only(hostload.report, recs)
    # #1297 (INFO): where data606 and the samplers' observer ran (the loadgen node) and with what requests
    from bench import incluster
    result["report"]["incluster_report_only"] = _report_only(incluster.report, recs)
    for sec in ("nodes_report_only", "go_runtime_report_only", "user_buckets_report_only",
                "host_load_report_only", "incluster_report_only"):
        for ln in result["report"][sec].get("lines") or []:
            print(ln, file=sys.stderr, flush=True)
    # the stretches the run's measure / collect loops could not reach the API
    # server (run606 api_seen): shown with the verdict, never judged
    result["report"]["api_unreachable_report_only"] = [r for r in recs if r.get("kind") == "api_unreachable"]
    # every bench command that failed, with its redacted stderr (run606 record_failure)
    result["report"]["command_failures"] = [r for r in recs if r.get("kind") == "command_failure"]
    # the platform's create handshakes (diag606 definitions): WEDGED expected 0, said when not
    from bench import diag606
    plat = diag606.platform_report([r for r in recs if r.get("kind") == "platform_definitions"],
                                   [r for r in recs if r.get("kind") == "platform_definitions_cap"])
    result["report"]["platform"] = plat
    warn = result["report"].setdefault("report_warnings", [])
    for state, n in (("WEDGED", plat.get("wedged")), ("UNKNOWN", plat.get("unknown"))):
        if n:
            warn.append(f"platform: {n} {state} create(s) (expected 0 WEDGED; UNKNOWN = no window to judge "
                        f"by): " + ", ".join(sorted({f["id"] for s in plat["snapshots"] for f in s["flagged"]
                                                     if f["state"] == state})))
    for c in plat.get("cap_hits") or []:
        warn.append(f"platform: the definitions snapshot at {c.get('at')} hit its {c.get('cap_s')} s cap: "
                    f"incomplete")
    from bench import custlat
    _cluster_sample_reports(result["report"], recs, a.apf, custlat.calls((k6 or {}).get("k6")),
                            (k6 or {}).get("browser"))
    # #1422 (INFO, never judged): the GKE operations of the run's own cluster (bench/clusterops.py,
    # cluster-operations.json) against every measured phase: no operation overlapped, overlapped by
    # which, or the operations could not be read (never "none")
    result["report"]["cluster_operations_report_only"] = ops = cluster_operations_report(
        a.cluster_operations, recs, result["report"], (k6 or {}).get("browser"))
    for ln in ops.get("lines") or []:
        print(ln, file=sys.stderr, flush=True)
    # #1422, the owner's ruling (2026-11-16): an overlap that cannot be decided makes the run INVALID by
    # environment; so does a control plane not settled before the measured reboot. #1710: an operation of the
    # cluster invalidates the run only when it overlaps EVERY gate phase or its effect cannot be bounded (the
    # phases it overlaps are INVALID cells of the pair: bench/clusterops.py THE RULE). INVALID wins over FAIL (#1495)
    from bench import clusterops
    env_checks = ([clusterops.overlap_check(ops)] if a.cluster_operations is not None else []) + (
        [clusterops.settle_check(a.settle)] if a.settle is not None else []) + (
        # Spot nodes (owner, 2026-12-19): a node preempted or restarted between gke-up and collect voids the run
        [nodes.restart_check_file(a.nodes)] if a.nodes is not None else [])
    for chk in env_checks:
        result.setdefault("validity", []).append(chk)
        if chk["result"] == "FAIL":
            result["verdict"] = "INVALID"
            result.setdefault("invalid_reasons", []).append(f"{chk['check']}: {chk['why']}")
    # the owner's ruling (2026-11-17): the warm-up signs the measure's users in before the measured boot; accepted,
    # and said, so no one compares this run's measured users as cold with a run before #1511
    result["report"]["measured_users_known_at_boot"] = known = measured_users_known_at_boot(a.settle)
    print(f"INFO {known['line']}", file=sys.stderr, flush=True)
    # the run's declared snowplow env and what its pod had before the measure (bench/snowplow_env.py,
    # snowplow-env.json): INFO; the pair states from it what its arms differ in
    from bench import snowplow_env
    result["report"]["snowplow_env"] = env = _report_only(snowplow_env.report, a.snowplow_env)
    # #1494 (5): the drivers' first request reaching snowplow, from their own records, into the load start
    snowplow_env.with_first_request(env, *first_request(result["report"], recs))
    for ln in env.get("lines") or []:
        print(ln, file=sys.stderr, flush=True)
    if a.snowplow_env is not None:
        # the owner's ruling (2026-11-16): the read runs alongside the load, never before it, so the run
        # counts only if it answered within its deadline (the new pod's Ready + its budget) as declared
        chk = snowplow_env.validity(env)
        result.setdefault("validity", []).append(chk)
        if chk["result"] == "FAIL":
            result["verdict"] = "INVALID"
            result.setdefault("invalid_reasons", []).append(f"{chk['check']}: {chk['why']}")
    if env.get("runtime_read_stall"):
        # the boot-window stall is a finding of its own, whatever the read ended with (runs 26j/27); #1494 (4):
        # the read now runs beside the drivers on the loadgen node
        result["report"].setdefault("report_warnings", []).append(
            f"{snowplow_env.READ_FINDING}: {snowplow_env.read_text(env.get('runtime_read'))}"
            + (f"; {snowplow_env.STALL_SHARED_NODE}" if isinstance(env.get("load_start"), dict) else ""))
    # #1494 (4): the measured and gate phases the boot window's probes or its goroutine dump overlapped
    result["report"]["boot_window_overlap_report_only"] = ov = boot_window_overlap(env, recs, result["report"])
    for ln in ov.get("lines") or []:
        print(ln, file=sys.stderr, flush=True)
    if ov.get("dump") and any(p.get("dump") for p in ov.get("phases") or []):
        result["report"].setdefault("report_warnings", []).append(
            "boot window: the goroutine dump (debug=2, it stops the world) ran inside measured phase(s) "
            + ", ".join(p["phase"] for p in ov["phases"] if p.get("dump")))
    for w in (result.get("report") or {}).get("report_warnings") or []:
        print(f"WARNING: {w}", file=sys.stderr, flush=True)
    print(json.dumps(result, indent=2, default=str))
    return {"PASS": 0, "FAIL": 1, "INVALID": 3, "INCONCLUSIVE": 4}[result["verdict"]]


def _cmd_work_class(a) -> int:
    """#871: one attribution over the given profiles (the ad-hoc root-frame
    scripts of the pre-build check, replaced by the label)."""
    from bench import workclass
    bodies = []
    for path in a.profiles:
        with open(path, "rb") as fh:
            bodies.append(fh.read())
    print(json.dumps(workclass.attribute(bodies), indent=2))
    return 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="load606")
    sub = p.add_subparsers(dest="cmd", required=True)
    d = sub.add_parser("drive")
    d.add_argument("--snowplow-url", required=True)
    d.add_argument("--authn-url", required=True)
    d.add_argument("--password", required=True)
    d.add_argument("--user-prefix", default="scaleuser-")
    d.add_argument("--user-start", type=int, default=1)
    d.add_argument("--user-end", type=int, default=1000)
    d.add_argument("--composite-route", action="append", default=None,
                   help="composite page path (from preflight; repeatable, ranked)")
    d.add_argument("--burst-users", type=int, default=0,
                   help="reserve the LAST N users for the cold composite-page burst")
    d.add_argument("--burst-at-s", type=float, default=600.0,
                   help="seconds after the drive starts when the burst cohort arrives together")
    d.add_argument("--init", required=True,
                   help="the frontend config.json api.INIT (the app-shell Layout)")
    d.add_argument("--frontend-ns", default="krateo-system")
    d.add_argument("--builders-ns", default="krateo-system")
    d.add_argument("--think-s", type=float, default=60.0)
    d.add_argument("--duration-s", type=float, default=1800.0)
    d.add_argument("--nav-workers", type=int, default=128)
    d.add_argument("--call-workers", type=int, default=512)
    d.add_argument("--vars-interval", type=float, default=15.0)
    d.add_argument("--debug-user", default=None,
                   help="the identity the /debug/vars sampler reads as (bench/rbac_model.py DEBUG_READER); "
                        "required when --vars-interval > 0")
    d.add_argument("--no-viewers", action="store_true",
                   help="do NOT open /refreshes viewers (#764: then #710/#740 cannot run)")
    d.add_argument("--out", required=True)
    d.set_defaults(func=_cmd_drive)
    f = sub.add_parser("fresh")
    f.add_argument("--snowplow-url", required=True)
    f.add_argument("--authn-url", required=True)
    f.add_argument("--user", required=True)
    f.add_argument("--password", required=True)
    f.add_argument("--kubeconfig", default=None)
    f.add_argument("--context", default=None)
    f.add_argument("--mutator", choices=["kubectl", "incluster"], default="kubectl")
    f.add_argument("--rates", nargs="*", default=None,
                   help="churn rates to step through (overrides --churn-rate)")
    f.add_argument("--group", default="composition.krateo.io")
    f.add_argument("--version", required=True)
    f.add_argument("--plural", required=True)
    f.add_argument("--namespace", default="bench-ns-01")
    f.add_argument("--probe-name", required=True)
    f.add_argument("--ra-namespace", default="bench-ns-01")
    f.add_argument("--samples", type=int, default=60)
    f.add_argument("--poll-ms", type=int, default=100)
    f.add_argument("--gap-s", type=float, default=5.0)
    f.add_argument("--wait-for-load", action="store_true",
                   help="start only after the driver's navigations reach snowplow")
    f.add_argument("--load-min-delta", type=int, default=100)
    f.add_argument("--load-max-wait-s", type=float, default=1800.0)
    f.add_argument("--debug-user", default=None,
                   help="the identity the start gate reads /debug/vars as (bench/rbac_model.py DEBUG_READER); "
                        "required with --wait-for-load")
    f.add_argument("--churn-rate", type=float, default=0.0)
    f.add_argument("--churn-namespaces", type=int, default=50)
    f.add_argument("--churn-per-ns", type=int, default=20)
    f.add_argument("--name-prefix", default="bench-app-")
    f.add_argument("--modes", nargs="*", choices=list(FRESH_MODES), default=None,
                   help="churn modes as separate phases (default: annotation only)")
    f.add_argument("--no-viewer", action="store_true",
                   help="do NOT arm a /refreshes viewer on the probe cell (#764)")
    f.add_argument("--out", required=True)
    f.set_defaults(func=_cmd_fresh)
    pf = sub.add_parser("preflight")
    pf.add_argument("--snowplow-url", required=True)
    pf.add_argument("--authn-url", required=True)
    pf.add_argument("--user", required=True)
    pf.add_argument("--password", required=True)
    pf.add_argument("--init", required=True)
    pf.add_argument("--frontend-ns", default="krateo-system")
    pf.add_argument("--builders-ns", default="krateo-system")
    pf.add_argument("--full-walk", action="store_true",
                    help="also record the closure walk (report-only metric)")
    pf.add_argument("--debug-user", default=None,
                    help="#1717: also read /debug/vars as this identity (the debug reader) and record which "
                         "tracked expvar families the SUT publishes")
    pf.add_argument("--expect-family", action="append", default=None,
                    help="#1717: a family (TRACKED_FAMILIES name) the arm declares the SUT must publish "
                         "(repeatable); absent = the preflight refuses")
    pf.set_defaults(func=_cmd_preflight)
    fp = sub.add_parser("families-parse", help="#1717: check an arm's EXPECTED_EXPVAR_FAMILIES declaration "
                                               "(offline) and print its names")
    fp.add_argument("--declared", default="")
    fp.set_defaults(func=_cmd_families_parse)
    gr = sub.add_parser("go-runtime", help="the GC settings the snowplow process runs with "
                                           "(/debug/vars snowplow_go_runtime), and its boot window, as JSON lines")
    for flag in ("--snowplow-url", "--authn-url", "--user", "--password", "--preflight-user", "--init"):
        gr.add_argument(flag, required=True)
    gr.add_argument("--deadline", type=float, required=True,
                    help="epoch s: the step's own deadline (run606 GO_RUNTIME_S from the Job's apply); no "
                         "attempt, probe round or dump starts that could not end before it")
    gr.set_defaults(func=_cmd_go_runtime)
    pc = sub.add_parser("portal-config",
                        help="config.json on stdin -> PORTAL_* shell exports")
    pc.set_defaults(func=_cmd_portal_config)
    po = sub.add_parser("portal-origin",
                        help="config.json on stdin -> PORTAL_ORIGIN / PORTAL_SNOWPLOW_URL exports; "
                             "exit 1 (the reason on stderr) unless snowplow, authn and sse-proxy share "
                             "one origin, each at the path the installer chart routes it at")
    po.add_argument("--routes", required=True,
                    help="the run's portal route table (bench.installer_routes: $OUT/portal-routes.json)")
    po.set_defaults(func=_cmd_portal_origin)
    ps = sub.add_parser("preflight-summary", help="preflight JSONL on stdin -> summary")
    ps.set_defaults(func=_cmd_preflight_summary)
    pcx = sub.add_parser("preflight-composite", help="preflight JSONL on stdin -> composite routes")
    pcx.set_defaults(func=_cmd_preflight_composite)
    mw = sub.add_parser("memwatch", help="in-cluster memstats + heap profile sampler")
    mw.add_argument("--snowplow-url", required=True)
    mw.add_argument("--authn-url", required=True)
    mw.add_argument("--user", required=True)
    mw.add_argument("--password", required=True)
    mw.add_argument("--duration-s", type=float, required=True)
    mw.add_argument("--interval-s", type=float, default=15.0)
    mw.add_argument("--profile-every-s", type=float, default=120.0)
    mw.add_argument("--out-dir", default="/out")
    mw.add_argument("--linger-s", type=float, default=3600.0)
    mw.add_argument("--stop-file", default=None,
                    help="end the capture early once this file exists (collect)")
    mw.add_argument("--vars-prefix", action="append", default=None,
                    help="also capture every expvar starting with this prefix (repeatable)")
    mw.add_argument("--out", default="/dev/stdout")
    mw.add_argument("--cpu-profile-s", type=int, default=30,
                    help="CPU profile length (s); 0 = no CPU profiles")
    mw.add_argument("--cpu-storm-s", type=float, default=600.0,
                    help="back-to-back CPU profiles until this long after the load is seen")
    mw.add_argument("--cpu-every-s", type=float, default=300.0,
                    help="one CPU profile every this many seconds outside the windows")
    mw.add_argument("--burst-at-s", type=float, default=None,
                    help="the composite burst, seconds after the load is seen")
    mw.add_argument("--cpu-profile-gated", action="store_true",
                    help="#1717: also profile in the gated phases (storm, churn, steady); default: only in the "
                         "burst window")
    mw.set_defaults(func=_cmd_memwatch)
    ds = sub.add_parser("driver-stuck", help="kubectl get pods -l job-name=<job> -o json on "
                        "stdin -> exit 1 + the reason when a driver pod will not start")
    ds.add_argument("--pending-s", type=float, default=DRIVER_PENDING_S)
    ds.add_argument("--init-restarts", type=int, default=DRIVER_INIT_RESTARTS)
    ds.set_defaults(func=lambda a: _cmd_driver_stuck(a))
    pw = sub.add_parser("pod-why", help="kubectl get pods -l job-name=<job> -o json on stdin -> where its "
                        "pod stands (the scheduler's own reason when it is not scheduled), one line")
    pw.add_argument("--job", required=True)
    pw.set_defaults(func=_cmd_pod_why)
    jp = sub.add_parser("job-pod-record",
                        help="kubectl get pods -l job-name=<job> -o json on stdin -> job_pod records")
    jp.add_argument("--job", required=True)
    jp.add_argument("--unreadable", default=None,
                    help="the listing could not be read (why): recorded as unreadable, never as missing")
    jp.set_defaults(func=_cmd_job_pod_record)
    lt = sub.add_parser("login-tokens", help="#830: sign users in; bearer tokens to a pod-local file")
    lt.add_argument("--authn-url", required=True)
    lt.add_argument("--password", required=True)
    lt.add_argument("--user-prefix", default="scaleuser-")
    lt.add_argument("--user-start", type=int, required=True)
    lt.add_argument("--user-end", type=int, required=True)
    lt.add_argument("--max-concurrency", type=int, default=64)
    lt.add_argument("--out", required=True)
    lt.set_defaults(func=_cmd_login_tokens)
    vf = sub.add_parser("view-feed", help="#830: open tabs for k6's navigations (sidecar)")
    vf.add_argument("--snowplow-url", required=True)
    vf.add_argument("--tokens", required=True, help="login-tokens' file (user order)")
    vf.add_argument("--user-prefix", default="scaleuser-")
    vf.add_argument("--feed", required=True, help="k6's console feed (JSON lines)")
    vf.add_argument("--stop-file", required=True, help="appears when k6 has exited")
    vf.add_argument("--out", required=True)
    vf.add_argument("--refetch-workers", type=int, default=64)
    vf.add_argument("--poll-s", type=float, default=0.2)
    vf.set_defaults(func=_cmd_view_feed)
    rf = sub.add_parser("refetch", help="#1781: price the portal's live-refetch window (5000 vs 1000 ms)")
    rf.add_argument("--snowplow-url", required=True)
    rf.add_argument("--authn-url", required=True)
    rf.add_argument("--password", required=True)
    rf.add_argument("--user-prefix", default="scaleuser-")
    rf.add_argument("--user-start", type=int, default=1)
    rf.add_argument("--user-end", type=int, default=1000)
    rf.add_argument("--debug-user", default=None,
                    help="the identity the memory samples read /debug/vars as (bench/rbac_model.py DEBUG_READER)")
    rf.add_argument("--plan", required=True, help="bench.refetchwindow plan JSON: the arms, cells, cap and fixtures")
    rf.add_argument("--cells", nargs="*", default=None, help="run only these cell ids (a rehearsal)")
    rf.add_argument("--warm-s", type=float, default=None, help="override the plan's warm-up (a rehearsal)")
    rf.add_argument("--span-s", type=float, default=None, help="override the plan's span (a rehearsal)")
    rf.add_argument("--shard", type=int, default=0, help="this process's shard (the Job's completion index)")
    rf.add_argument("--shards", type=int, default=1)
    rf.add_argument("--t-start", type=float, default=None,
                    help="the epoch every shard's schedule counts from (sharded runs: arms are absolute slots)")
    rf.add_argument("--kube-api", default="https://kubernetes.default.svc")
    rf.add_argument("--sa-dir", default=_SA_DIR)
    rf.add_argument("--out", required=True)
    rf.set_defaults(func=_cmd_refetch)
    pr = sub.add_parser("pod-record", help="kubectl get pods -o json on stdin -> snowplow_pod record")
    pr.add_argument("--phase", required=True, choices=["before", "after"])
    pr.set_defaults(func=_cmd_pod_record)
    dg = sub.add_parser("digest-gate",
                        help="kubectl get pods -o json on stdin -> image_digest record; exit 3 = VOID")
    dg.add_argument("--expected", required=True, help="sha256:<64 hex>")
    dg.add_argument("--require-settled", action="store_true",
                    help="exit 4 (UNSETTLED) while any snowplow pod is still Terminating")
    dg.add_argument("--kind", default="image_digest",
                    help="the record's kind (the frontend's gate: frontend_image_digest)")
    dg.add_argument("--what", default="snowplow", help="the component the record's messages name")
    dg.set_defaults(func=_cmd_digest_gate)
    cp = sub.add_parser("check-prefixes",
                        help="exit 2 unless the prefixes capture every RUN8_KEYS / RUN9_KEYS / TIER_KEYS / EGRESS_KEYS value "
                             "and RESOLVE_MEMO_KEY")
    cp.add_argument("prefixes", nargs="*")
    cp.set_defaults(func=_cmd_check_prefixes)
    vp = sub.add_parser("prefixes", help="print RUN8_VARS_PREFIXES (run606's default)")
    vp.set_defaults(func=lambda a: print(" ".join(RUN8_VARS_PREFIXES)) or 0)
    e = sub.add_parser("evaluate")
    e.add_argument("inputs", nargs="+")
    e.add_argument("--expect-digest", default=None,
                   help="INVALID (VOID) unless the image-digest gate and pod records show this digest")
    e.add_argument("--frontend-tag", default=None,
                   help="run 26: the frontend tag the run rendered (FRONTEND_TAG); recorded in report.frontend_image")
    e.add_argument("--expect-frontend-digest", default=None,
                   help="run 26: INVALID (VOID) unless the frontend_image_digest gate shows this digest")
    e.add_argument("--k6-out", default=None,
                   help="#830: the k6 pod's collected /out (k6.json.gz, summary, exit)")
    e.add_argument("--browser-out", default=None,
                   help="#830: the browser pod's collected /out; its page loads are the verdict's")
    e.add_argument("--browser-sessions", type=int, default=None)
    e.add_argument("--apf", default=None,
                   help="#919: run606's apf.jsonl.gz (the API server's flow-control scrapes), read as a "
                        "stream; the report is per phase, report only")
    e.add_argument("--tracing", default=None,
                   help="run 23: run606's tracing.json (bench/tracing.py), shown as INFO lines, never "
                        "judged; a missing file reads UNKNOWN")
    e.add_argument("--snowplow-env", default=None,
                   help="run606's snowplow-env.json (bench/snowplow_env.py): the declared snowplow env and the "
                        "pod's reading before the measure, INFO")
    e.add_argument("--cluster-operations", default=None,
                   help="#1422: run606's cluster-operations.json (bench/clusterops.py): the measure and each "
                        "measured phase are marked with the GKE operations that overlapped them; one that overlapped "
                        "makes the run INVALID by environment (the owner's ruling, 2026-11-16), and so does a "
                        "missing or unreadable record (undecided), never 'none'")
    e.add_argument("--nodes", default=None,
                   help="run606's cluster-shape-nodes.jsonl (bench/nodes.py): a node of the up reading that is gone, "
                        "new, recreated, rebooted or not Ready at the collect reading (a Spot preemption, a repair) "
                        "makes the run INVALID by environment, and so does a missing or untaken reading (undecided)")
    e.add_argument("--settle", default=None,
                   help="#1422: run606's settle.json (bench/clusterops.py settle): a missing record, or one that "
                        "does not say SETTLED, makes the run INVALID by environment")
    e.add_argument("--browser-log", action="append", default=None,
                   help="#1508: the browser driver's log (driver-k6browser-*.log, repeatable): which session's "
                        "iteration threw, for a browser.js that recorded no session end (before #1508)")
    e.add_argument("--no-viewers", action="store_true",
                   help="#830: the run had no open tabs (VIEWERS=0): no viewer checks")
    e.add_argument("--loadgen-job", default=None,
                   help="#1525 review: the run's loadgen-job.yaml (its k6browser ConfigMap's browser config): the "
                        "renderer watch it was configured with decides the per-renderer rule and its records")
    e.add_argument("--run8", action="store_true",
                   help="add the #710 run-8 memory-risk / stale_to_push report and checks")
    e.add_argument("--profile-dir", default=None,
                   help="#871: where mem606's CPU profiles were copied (the run's heap/ dir); "
                        "attributes their CPU by the snowplow_work label")
    e.set_defaults(func=_cmd_evaluate)
    wcp = sub.add_parser("work-class",
                         help="#871: CPU per snowplow_work class over the given CPU profiles")
    wcp.add_argument("profiles", nargs="+")
    wcp.set_defaults(func=_cmd_work_class)
    a = p.parse_args(argv)
    return int(a.func(a))


if __name__ == "__main__":
    sys.exit(main())
