"""NO ANSWER is not a refusal: the one classification and bounded retry for every remote read that
can refuse a run, before any cluster exists (run 25: ghcr_pull; run 26: cert-manager's helm pull).

Run 25's N1 refused the whole run on one manifest read's 30 s timeout, as "the token does not
resolve". Run 26's N1B refused it on one `helm pull` of cert-manager from quay ("failed to perform
"Fetch" on source: Get "https://cdn01.quay.io/...?X-Amz-...": <cause>"), its recorded reason cut at
300 characters inside the signed URL, so the cause itself was lost. The other arms passed both.

  - CLASSIFY. A call that ends with NO ANSWER (its whole bound passed; the connection timed out, was
    reset, aborted or dropped; a TLS connection that ended; HTTP 408 / 429 / 5xx: the registry cannot
    answer now) is not evidence about what it asked for. So is UNREACHABLE (#1771): no HTTP answer at
    all because this host cannot reach the registry, a name that does not resolve (EAI_NONAME "nodename
    nor servname provided" as much as EAI_AGAIN), a refused connection, no route. It is said as
    "registry unreachable from this host" (UNREACHABLE), never as the token's or the pin's fault, and
    it is asked again within the bound like any call with no answer (the run35e rehearsal lost 21
    charts to a local DNS outage of ten minutes, inside the bound).
    `unanswered` reads a Python exception; `unanswered_text` reads a helm / Go error's text. Any other
    failure is the registry's ANSWER (401, 403, 404, manifest unknown, a certificate that does not
    verify): refused at once, as before.
  - RETRY within the bound the reads already derive (every call at its own whole bound), never a new
    knob: `Budget` turns it into a deadline. A read with no answer is asked again while what is left
    holds another whole attempt; a call with no answer counts its whole bound (the rest of it is waited
    out after a fast reset), so how often follows from the bound alone. Only when the bound is spent
    is it refused, as NO ANSWER, naming the call, its attempts and the bound. The pre-cluster registry
    reads of one run (the installer source, cert-manager's source, the CRD charts, the ghcr pull
    token's charts and images) spend ONE bound together (`Budget.shared`, a file in the run's OUT, each
    step adding its own calls' share): what one step's answered calls did not use pays for another's
    retry.
  - TELL A DEAD PIN FROM A DOWN NETWORK (#1773). Every call names its host; the Budget (shared across the run's steps)
    remembers each host's answers and unreachables in order (one counter for all hosts, never wall time). A host is
    condemned (a pin or a name that points at a host nobody can reach: not asked again, reported as the pin) only with
    FRESH evidence that the network is up when it fails: it has failed twice, and a host known up answers a probe right
    then, at every judged failure (`probe_url`: an unauthenticated GET of its registry API base, /v2/; any HTTP
    status, a 401 too, is an answer). An answer from between the two failures is not fresh: a local outage may have
    begun since. Only a plain `hostname[:port]` is ever noted or probed (`valid_host`): a string that could carry
    credentials (user:pw@host) is dropped at the door, and the pull path reports such a pin as it always has. A probe that is itself unreachable
    says the network is down: no condemnation, the host is waited out within the bound, and every host unreachable
    is reported as this host's DNS or network (a ten-minute DNS outage that began after ghcr.io last answered never
    condemns quay.io, #1771). One failure is a hiccup and is asked again. No new knob: the bound is the one the reads
    derive, the probe's host list is the Budget's own evidence, its timeout a registry call's.
  - SAY THE CAUSE. `cause` keeps a failure's whole text, its signed query strings and credentials
    redacted (`redact`); when it must be shortened, the END is kept: a helm / Go error ends with its
    cause ("...: context deadline exceeded", "...: 503 Service Unavailable").
"""

from __future__ import annotations

import errno
import fcntl
import http.client
import json
import os
import re
import socket
import ssl
import subprocess
import tempfile
import threading
import time
import unicodedata
import urllib.error
import urllib.parse
import urllib.request

__all__ = ["NoAnswer", "Refused", "Budget", "UNREACHABLE", "unanswered", "unanswered_text", "redact", "cause", "attempt",
           "phase", "helm", "host_of", "redact_ref"]


class NoAnswer(Exception):
    """No answer within a call's bound: not evidence about what was asked."""


class Refused(Exception):
    """The registry's own answer: what was asked for does not resolve (its cause, redacted)."""


#: what ends a call with no answer: a timeout; a connection reset, aborted or dropped mid-answer; a TLS
#: connection that ended (every call is https: a dropped connection usually surfaces as an SSL EOF); and
#: UNREACHABLE (#1771): no HTTP answer at all, this host cannot reach the registry (a name that does not
#: resolve, whatever the resolver's errno; a refused connection; no route). Never a certificate that does
#: not verify: an answer.
NO_ANSWER_ERRORS = (TimeoutError, ConnectionResetError, ConnectionAbortedError, BrokenPipeError,
                    http.client.IncompleteRead)
SSL_DROPS = (ssl.SSLEOFError, ssl.SSLZeroReturnError, ssl.SSLSyscallError)
SSL_DROP_REASONS = frozenset({"UNEXPECTED_EOF_WHILE_READING"})
#: the one phrase for a call that never reached the registry: not the token's or the pin's fault
UNREACHABLE = "registry unreachable from this host"
UNREACHABLE_ERRNOS = frozenset({errno.ECONNREFUSED, errno.ENETUNREACH, errno.EHOSTUNREACH, errno.ENETDOWN})
#: HTTP statuses that say the registry cannot answer NOW (request timeout, too many requests) besides
#: every 5xx (its own failure): no answer about the reference
NO_ANSWER_STATUS = frozenset({408, 429})


def unanswered(e: BaseException) -> str | None:
    """Why the exception `e` is no answer, or None when it is an answer."""
    if isinstance(e, TimeoutError):
        return "timed out"
    if isinstance(e, NO_ANSWER_ERRORS):
        return f"the connection ended ({type(e).__name__})"
    if isinstance(e, SSL_DROPS) or (isinstance(e, ssl.SSLError) and getattr(e, "reason", None) in SSL_DROP_REASONS):
        reason = getattr(e, "reason", None)
        return f"the TLS connection ended ({type(e).__name__}{': ' + reason if reason else ''})"
    if isinstance(e, socket.gaierror):          # EAI_NONAME ("nodename nor servname provided", errno 8) too
        return f"{UNREACHABLE}: name resolution failed ({e.strerror or e.errno})"
    if isinstance(e, ConnectionRefusedError) or (isinstance(e, OSError) and e.errno in UNREACHABLE_ERRNOS):
        return f"{UNREACHABLE}: {e.strerror or type(e).__name__}"
    return None


#: the same classes as Go's net/http and helm say them (helm pull / show over OCI or a chart repo)
_NO_ANSWER_TEXT = [
    re.compile(p, re.I) for p in (
        r"context deadline exceeded", r"i/o timeout", r"Client\.Timeout exceeded",
        r"TLS handshake timeout", r"timeout awaiting response headers",
        r"connection reset by peer", r"broken pipe", r"unexpected EOF", r"(?:^|[\s:])EOF\s*$",
        r"read: connection timed out",                         # ETIMEDOUT on an open connection
        r"stream error: stream ID \d+; INTERNAL_ERROR",         # an HTTP/2 RST_STREAM from the CDN
        r"http2: client connection lost",
        r"server sent GOAWAY", r"server closed idle connection",
        r"server misbehaving",
        r"status code:? (?:408|429|5\d\d)\b", r"\b(?:408|429|5\d\d) (?:Request Timeout|Too Many Requests|"
        r"Internal Server Error|Bad Gateway|Service Unavailable|Gateway Timeout|Network Authentication Required)")]


#: what Go's resolver and dialer say when the host never reached the registry (helm pull over OCI)
_UNREACHABLE_TEXT = [
    re.compile(p, re.I) for p in (
        r"no such host", r"temporary failure in name resolution", r"nodename nor servname provided",
        r"name or service not known", r"connection refused", r"network is unreachable", r"no route to host")]


#: what helm prints of a registry's own HTTP answer, as opposed to a local failure ("permission denied", "executable
#: file not found in $PATH"). Strings as helm v3.19.0 (oras-go) prints them, observed against a local HTTP server:
#:   `... GET "http://h/v2/x/y/manifests/1": response status code 401: Unauthorized` (403: Forbidden alike; an older
#:   oras-go says "unexpected status code 403: Forbidden", tests/test_run26_registry_reads_no_answer.py), a token
#:   exchange's `failed to authorize: ... 401 Unauthorized`, and a missing reference `h/x/y:1.0.0: not found`.
_ANSWER_TEXT = re.compile(r"(?:response|unexpected) status code (?:401|403|404)\b|\b(?:401 Unauthorized|403 Forbidden|404 Not Found)\b"
                          r"|/\S+:[^\s:]+: not found\s*$", re.I | re.M)


def unanswered_text(text: str) -> str | None:
    """The no-answer phrase in a helm / Go error's text, or None when the text is an answer. A host that
    never reached the registry says UNREACHABLE first."""
    for line in (text or "").splitlines() or [""]:
        for rx in _UNREACHABLE_TEXT:
            m = rx.search(line)
            if m:
                return f"{UNREACHABLE}: {m.group(0).strip(' :')}"
    for rx in _NO_ANSWER_TEXT:
        for line in (text or "").splitlines() or [""]:
            m = rx.search(line)
            if m:
                return m.group(0).strip(" :")
    return None


_URL_QUERY = re.compile(r"(https?://[^\s\"'?]+)\?[^\s\"']*")
_USERINFO = re.compile(r"(https?://)[^/\s\"'@]+@")
_AUTH = re.compile(r"\b(Basic|Bearer)\s+[A-Za-z0-9._~+/=-]+", re.I)
_SECRET_PARAM = re.compile(r"\b(X-Amz-[A-Za-z-]+|token|access_token|signature|sig|Signature|Expires|Policy|"
                           r"Key-Pair-Id)=[^\s&\"']+", re.I)


def redact(text: str) -> str:
    """`text` without what authenticates a read: every URL's query string (a signed CDN URL's
    X-Amz-* / token / signature), any URL userinfo, Basic / Bearer credentials, a loose secret
    parameter. Everything else, the cause above all, is kept."""
    t = _URL_QUERY.sub(r"\1?<redacted>", text or "")
    t = _USERINFO.sub(r"\1<redacted>@", t)
    t = _AUTH.sub(r"\1 <redacted>", t)
    return _SECRET_PARAM.sub(lambda m: f"{m.group(1)}=<redacted>", t)


#: how much of a failure's text a record keeps: a whole helm error, redacted, fits many times over;
#: past it the START is cut, never the end, where helm / Go say the cause
CAUSE_MAX = 4096


def cause(stderr: str) -> str:
    """A failure's text for the record: redacted, its lines joined, and, when longer than CAUSE_MAX,
    shortened from the START (the cause is at the end)."""
    t = " | ".join(ln.strip() for ln in redact(stderr).splitlines() if ln.strip())
    return t if len(t) <= CAUSE_MAX else "..." + t[-CAUSE_MAX:]


class Budget:
    """The reads' bound, as a deadline (see the module doc). `extend` adds a share once its calls are
    known; `holds(s)` says whether what is left holds `s` more seconds. `shared(path)`: the one bound
    of a run's pre-cluster registry reads, kept in `path` across their processes (wall clock).

    The file is shared by the threads of a step (crd_schema pulls charts in parallel) and by its processes: every
    change is ONE critical section under an exclusive flock on a sidecar lock file (`path`.lock), held across the
    read of the file, the change, the write and the rename, so concurrent notes never lose an update; each write goes
    through its own temporary file (mkstemp in the same directory), never a name two writers share."""

    FIELDS = ("answered", "unreachable", "prev_unreachable", "up_since", "judged", "condemned")

    def __init__(self, clock=time.monotonic, sleep=time.sleep, path: str | None = None):
        self.clock, self.sleep, self.path = clock, sleep, path
        self.deadline: float | None = None
        self.total = 0.0
        #: host -> {"answered": n, "unreachable": n, "prev_unreachable": n, "up_since": n, ...}: the sequence number
        #: (`seq`, one counter for every host) of its latest answer, of its latest and of its previous unreachable,
        #: and of its first answer after its latest unreachable (0: never, or unreachable again since) (#1773)
        self.hosts: dict[str, dict[str, int]] = {}
        self.seq = 0
        self._lock = threading.RLock()        # the threads of this process (the file lock does not order them)
        self._judging = threading.Lock()      # one judgement (one probe) at a time
        #: prober(host) -> "answered" | "unreachable" | None: one unauthenticated read of `host`'s registry API base,
        #: asked when a host fails again (pin_dead). The default reads https://<host>/v2/; a caller whose calls go
        #: elsewhere sets its own.
        self.prober = probe_registry

    @classmethod
    def shared(cls, path: str, sleep=time.sleep) -> "Budget":
        b = cls(clock=time.time, sleep=sleep, path=path)
        b._refresh()                           # the first step of the run finds no file: a new bound
        return b

    def _refresh(self) -> None:
        """This object's state from the file (an atomic rename: always a whole document), if there is one."""
        if not self.path:
            return
        with self._lock:          # it replaces this object's state: never under another thread's change in flight
            try:
                with open(self.path) as fh:
                    d = json.load(fh)
                deadline, total = float(d["deadline"]), float(d["total"])
                hosts = {str(h): {k: int(v.get(k) or 0) for k in self.FIELDS}
                         for h, v in (d.get("hosts") or {}).items()}
                seq = int(d.get("seq") or 0)
            except (OSError, ValueError, KeyError, TypeError):
                return
            self.deadline, self.total, self.hosts, self.seq = deadline, total, hosts, seq

    def _txn(self, change) -> None:
        """`change()` applied to the file's CURRENT state and written back, as one critical section."""
        with self._lock:
            if not self.path:
                change()
                return
            lock = os.open(self.path + ".lock", os.O_CREAT | os.O_RDWR, 0o600)
            try:
                fcntl.flock(lock, fcntl.LOCK_EX)
                self._refresh()
                change()
                self._save()
            finally:
                os.close(lock)                 # releases the flock

    def _save(self) -> None:
        if not self.path or self.deadline is None:
            return
        fd, tmp = tempfile.mkstemp(prefix=os.path.basename(self.path) + ".", suffix=".part",
                                   dir=os.path.dirname(self.path) or ".")
        try:
            try:
                fh = os.fdopen(fd, "w")
            except BaseException:
                os.close(fd)                   # fdopen did not take the descriptor over
                raise
            with fh:
                json.dump({"kind": "registry_read_bound", "deadline": self.deadline, "total": self.total,
                           "hosts": self.hosts, "seq": self.seq}, fh)
            os.replace(tmp, self.path)
        except BaseException:
            if os.path.exists(tmp):
                os.unlink(tmp)
            raise

    def extend(self, s: float) -> None:
        def change():
            now = self.clock()
            self.deadline = max(now, self.deadline if self.deadline is not None else now) + s
            self.total += s
        self._txn(change)

    def note(self, host: str | None, outcome: str) -> None:
        """`host` ANSWERED ("answered": an HTTP response arrived, a refusal too) or was "unreachable" (a call that never
        reached it), at the next sequence number. Any other no answer (a timeout) says nothing about reachability and
        is not noted."""
        if not valid_host(host):
            return

        def change():
            self.seq += 1
            h = self.hosts.setdefault(host, dict.fromkeys(self.FIELDS, 0))
            if outcome == "unreachable":
                h["prev_unreachable"] = h["unreachable"]
                h["up_since"] = 0
            h[outcome] = self.seq
            if outcome == "answered" and not h["up_since"]:
                h["up_since"] = self.seq
        self._txn(change)

    def answered(self) -> list[str]:
        with self._lock:                       # one consistent snapshot: the refresh and the read under one hold
            self._refresh()
            return sorted(h for h, v in self.hosts.items() if v["answered"])

    def dead(self) -> list[str]:
        """Hosts whose every try so far gave unreachable: never an answer."""
        with self._lock:
            self._refresh()
            return sorted(h for h, v in self.hosts.items() if v["unreachable"] and not v["answered"])

    def pin_dead(self, host: str | None) -> bool:
        """`host` never answered, failed twice, and the network is up as it fails again: a host known up answers a probe
        now (`prober`), at every judged failure, never an answer from earlier. Decided once per failure (the first ask
        after it is the decision): a probe that is unreachable too means the network is down, which is waited out
        within the bound, never a condemnation. Not so after a single failure however many hosts answered before it
        (a hiccup: it is asked again)."""
        with self._judging:                    # the probe is a network call: never under the file or state lock
            with self._lock:                   # one consistent snapshot of the evidence
                self._refresh()
                h = self.hosts.get(host or "")
                if not h or not h["unreachable"] or h["answered"] or not h["prev_unreachable"]:
                    return False
                if h["judged"] == h["unreachable"]:
                    return h["condemned"] == h["unreachable"]
                latest = h["unreachable"]
                known_up = sorted(g for g, v in self.hosts.items() if g != host and v["up_since"])
            condemned = False
            for g in known_up:
                got = self.prober(g) if self.prober else None
                if got:
                    self.note(g, got)          # the probe is evidence: noted at its own sequence number
                    condemned = got == "answered"
                    break

            def change():
                cur = self.hosts[host]
                cur["judged"] = latest
                cur["condemned"] = latest if condemned else 0
            self._txn(change)
            return condemned

    def holds(self, s: float) -> bool:
        return self.deadline is not None and self.deadline - self.clock() >= s


def probe_registry(host: str, timeout: float | None = None, open_=None) -> str | None:
    """One unauthenticated GET of https://<host>/v2/ (the registry API base): "answered" for ANY HTTP status (a 401 is
    the registry answering), "unreachable" when it never got there (a name that does not resolve, a refused
    connection, no route), None for any other no answer (a timeout says nothing). No token, no pull: the request
    carries no credentials at all."""
    return probe_url(f"https://{host}/v2/", timeout, open_)


def probe_url(url: str, timeout: float | None = None, open_=None) -> str | None:
    from bench import ghcr_pull
    open_ = open_ or urllib.request.build_opener(_NoRedirect).open
    timeout = ghcr_pull.HTTP_BOUND_S if timeout is None else timeout
    try:
        with open_(urllib.request.Request(url, method="GET"), timeout=timeout):
            return "answered"
    except urllib.error.HTTPError:
        return "answered"
    except Exception as e:                      # noqa: BLE001 - classified, never raised
        why = unanswered(e.reason if isinstance(e, urllib.error.URLError) and isinstance(e.reason, BaseException) else e)
        return "unreachable" if why and UNREACHABLE in why else None


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *a, **k):
        return None                             # a redirect is an answer too: HTTPError, never followed


_HOST = re.compile(r"[A-Za-z0-9.-]+(:[0-9]+)?")


def valid_host(host: str | None) -> bool:
    """A plain `hostname[:port]`: no userinfo (user:pw@host would make urllib send Basic credentials with a probe), no
    path, no brackets."""
    return bool(host) and _HOST.fullmatch(host) is not None


def host_of(ref: str) -> str | None:
    """The registry host a reference names (oci://host/..., https://host/..., host/...), None when it is not a plain
    hostname[:port] (`valid_host`): such a reference is pulled and reported as it always was, never noted or probed."""
    r = (ref or "").split("://", 1)[-1]
    h = r.partition("/")[0]
    return h if valid_host(h) else None

#: `scheme://` (RFC 3986 scheme) then an authority: everything up to the first '/', '?', '#' or whitespace
_SCHEME_AUTH = re.compile(r"((?:[A-Za-z][A-Za-z0-9+.-]*://)?)([^/?#\s]*)")
#: an '@' that is an OCI digest (`name@sha256:<hex>`), not userinfo
_DIGEST_AT = re.compile(r"@[a-z0-9]+:[0-9a-fA-F]{16,}")
WITHHELD = "<reference withheld: userinfo-like text>"
_DECODE_ROUNDS = 8


def _normalized(t: str) -> str | None:
    """`t` as a URL parser could come to read it: NFKC (a full-width '\uff20' is '@'), then percent-decoded until
    stable. None when it is still changing after _DECODE_ROUNDS rounds (nesting nobody writes honestly)."""
    n = unicodedata.normalize("NFKC", t)
    for _ in range(_DECODE_ROUNDS):
        m = unicodedata.normalize("NFKC", urllib.parse.unquote(n, errors="replace"))
        if m == n:
            return n
        n = m
    return None


def _redact_token(tok: str) -> str:
    lead = tok[:len(tok) - len(tok.lstrip("'\"(<"))]            # a quote or bracket the word is wrapped in is kept
    t = tok[len(lead):]
    norm = _normalized(t)
    if norm is None:
        return WITHHELD
    if norm != t:
        # the word reads differently once normalized: if that reading carries an '@' that is no digest, an encoded or
        # look-alike '@' may hide userinfo and no literal cut maps back safely: withhold the whole word
        return WITHHELD if "@" in _DIGEST_AT.sub("", norm) else tok
    if "@" not in t:
        return tok
    m = _SCHEME_AUTH.match(t)
    scheme, auth, rest = m.group(1), m.group(2), t[m.end():]
    if "@" in auth:
        cut = auth.rindex("@")
        if scheme or not _DIGEST_AT.fullmatch(auth[cut:]):    # `name@sha256:<hex>` with no host is a digest, not userinfo
            # userinfo is cut at the LAST '@' of the authority; what is left must be a plain host[:port]
            if not valid_host(auth[cut + 1:]):
                return WITHHELD
            t = scheme + auth[cut + 1:] + rest
    if "@" in _DIGEST_AT.sub("", t):
        return WITHHELD                                       # an '@' that is no digest and no cut userinfo: unparsable
    return lead + t


def redact_ref(text: str) -> str:
    """A repository / chart / image reference, or a message that carries some, with URL userinfo removed: the ONE renderer
    every print and record site of the bench calls (#1782).

    Applied word by word (whitespace-delimited; a leading quote or bracket is kept). GUARANTEED: no word of the result
    holds an '@' that is not an OCI digest (`@algo:hex`), whether read as written OR after NFKC normalization and repeated
    percent-decoding (`%40`, `%2540`, a full-width '\uff20' are '@'). A word that has such an '@':
      - as literal userinfo of a `scheme://` or schemeless authority that leaves a plain host[:port] is cut at the last
        '@' of the authority: `oci://u:pw@h:5000/x` -> `oci://h:5000/x`, `u:pw@h/x` -> `h/x`;
      - in any other shape (nothing left as a host, a '/' inside the password, an encoded or look-alike '@', a decode
        that never settles) is replaced WHOLE by WITHHELD, never echoed in part.
    A word with no such '@' is returned unchanged. NOT guaranteed: a credential that is not userinfo (a `?token=` query,
    a bare secret in a path); noanswer.redact handles query strings of http(s) URLs in error text."""
    return "".join(w if not w or w.isspace() else _redact_token(w) for w in re.split(r"(\s+)", text or ""))


def attempt(what: str, bound_s: float, fn, budget: Budget | None, host: str | None = None):
    """fn(): one call, `what`, bounded by `bound_s`. Within a budget, no answer names the call and
    counts as the call's whole bound (the rest of it is waited out after a fast reset). Without one,
    fn's own NoAnswer is raised as it is. The NoAnswer raised is of fn's own class. `host`: whom the call
    asks; what it learns (answered, or unreachable) is noted in the budget (#1773)."""
    if budget is None:
        return fn()
    t0 = budget.clock()
    try:
        out = fn()
    except NoAnswer as e:
        if UNREACHABLE in str(e):
            budget.note(host, "unreachable")
        budget.sleep(max(0.0, t0 + bound_s - budget.clock()))
        raise type(e)(f"no answer from the {redact_ref(what)} ({e})") from None
    except urllib.error.HTTPError:
        budget.note(host, "answered")               # a refusal (401, 404...) is a response: the host is up
        raise
    budget.note(host, "answered")                   # fn returned: the response was read
    return out


def phase(budget: Budget, items: list, share: float, one, no_answer, host_of=None) -> tuple[list, list[int]]:
    """`one(item)` for every item within the bound, extended by `share` per item: each once, then each
    whose result is NO ANSWER (`no_answer(result)`) again, the least-tried first, while what is left
    holds one more whole share. Returns the results (in `items`' order) and each one's attempts. An
    answer (a refusal) is never asked again, and neither is one whose host is unreachable while another host
    answered (`host_of(item)`, Budget.pin_dead: #1773, waiting cannot help)."""
    budget.extend(len(items) * share)
    out = [one(x) for x in items]
    tries = [1] * len(items)
    while True:
        open_ = [k for k in range(len(items)) if no_answer(out[k])
                 and not (host_of and budget.pin_dead(host_of(items[k])))]
        if not open_ or not budget.holds(share):
            return out, tries
        k = min(open_, key=lambda k: (tries[k], k))
        out[k] = one(items[k])
        tries[k] += 1


def helm_read_bound() -> float:
    """One helm read of a registry (pull, show) at its WHOLE bound, from the registry calls' own
    bounds (bench/ghcr_pull.py): its token exchange and its manifest at a registry call's, its chart
    blob at a blob's. A chart repo's read (index.yaml, then the archive) is within it too."""
    from bench import ghcr_pull
    return 2 * ghcr_pull.HTTP_BOUND_S + ghcr_pull.BLOB_BOUND_S


def helm(argv: list[str], what: str, bound_s: float, budget: Budget | None = None, run=subprocess.run,
         host: str | None = None):
    """`argv`, a helm read of a registry (pull, show), bounded by `bound_s`: its CompletedProcess once
    it succeeds. A definitive failure raises Refused(its cause); no answer (the bound passed, or the
    error's text is no answer) is asked again, the attempt counted at its whole bound, while `budget`
    holds another; then NoAnswer naming `what`, the cause, the attempts and the bound. The caller's
    share of the budget includes this call's `bound_s`. `host`: the registry it reads (#1773): noted in the
    budget; a host unreachable while another answered is not asked again."""
    host_txt = redact_ref(host) if host else host      # #1782: the host as said in a message; `host` itself keys the budget
    what = redact_ref(what)                 # #1782: no caller can leak the call's name (it carries the reference it reads)
    clock = budget.clock if budget else time.monotonic
    n = 0
    while True:
        n += 1
        t0 = clock()
        try:
            p = run(argv, capture_output=True, text=True, timeout=bound_s)
        except subprocess.TimeoutExpired:
            why = f"no whole answer within its {bound_s:g} s bound"
        else:
            if p.returncode == 0:
                if budget:
                    budget.note(host, "answered")
                return p
            why = redact_ref(cause(p.stderr or f"exit {p.returncode}"))    # #1782: helm echoes the reference it read
            no = unanswered_text(why)
            if no is None:
                if budget and _ANSWER_TEXT.search(why):
                    budget.note(host, "answered")
                raise Refused(why)
            if budget and no.startswith(UNREACHABLE):
                budget.note(host, "unreachable")
        if budget is None:
            raise NoAnswer(f"no answer from the {what} ({why})")
        budget.sleep(max(0.0, t0 + bound_s - clock()))
        if budget.pin_dead(host):
            raise NoAnswer(f"NO ANSWER from the {what} ({why}): {host_txt} is unreachable while "
                           f"{', '.join(budget.answered())} answered in this run, so this host's network is up: not "
                           f"asked again, check the pin's host {host_txt}, not this host's DNS")
        if not budget.holds(bound_s):
            raise NoAnswer(f"NO ANSWER from the {what} ({why}) in {n} attempt(s) of its {bound_s:g} s bound, the "
                           f"registry reads' {budget.total:g} s bound spent: whether it resolves is unknown")
