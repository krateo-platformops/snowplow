# Frontend guide — integrating snowplow's live-refresh SSE (per widget)

**Audience:** Krateo portal frontend. **Snowplow feature:** live-refresh-coherence (Ship 1).
**Status:** implemented + released on the 1.5.x line; default-ON when the cache is on.

---

## 1. What it gives you

When a cluster object behind a widget changes, snowplow's cache re-resolves the
affected entry in the background and then **pushes a one-line signal** to the
browser saying *"this widget's data is fresh — refetch it."* You get live UI
updates **without polling**, and the refetch is a warm cache **hit** (no apiserver
load).

It is **signal-only**: the SSE event carries *just a cache key*, never data. You
always get the actual content from a normal `GET /call` (which re-applies the
user's RBAC at serve time). So the stream can be shared/coalesced without ever
leaking another user's row-level visibility.

```
object changes ─▶ snowplow informer ─▶ dirty-mark ─▶ background re-resolve
                                                          │
   browser ◀── event: refresh\ndata: <l1Key> ◀───────────┘   (GET /refreshes)
      │
      └─▶ GET /call (same widget)  ──▶ warm L1 HIT, fresh content ──▶ update UI
```

---

## 2. The contract (what to build against)

### 2.1 Endpoint
```
GET /refreshes?sub=<base64-url(JSON coordinate array)>
Content-Type: text/event-stream
```
One **multiplexed** stream **per browser tab** — *not* one per widget. You arm all
the widgets the tab has mounted on a single connection. `POST /refreshes` is the same with
the JSON array itself as the body, and has no URL limit (§5.1).

### 2.2 Auth — cookie or header (EventSource can't set headers)
A browser `EventSource` cannot set the `Authorization` header, so snowplow reads
the JWT from a **session cookie**:
```js
new EventSource(url, { withCredentials: true })   // sends the session cookie
```
- Cookie name is deploy-configurable (`REFRESH_SESSION_COOKIE`, default
  **`krateo-session`**). Confirm the portal's actual session-cookie name with ops.
- The token is **never** put in the URL (it would leak in logs/referrer).
- A client that opens the stream with `fetch` (§4) sends the cookie with `credentials: 'include'`, or
  `Authorization: Bearer <jwt>` instead.
- Is the page on another origin than snowplow? Then the browser lets it use the cookie only if the install lists the
  page's origin in the chart value `cors.allowedOrigins` ([the allowed origins](../../../docs/configuration.md#the-allowed-origins)).
  With the default, `*`, open the stream with `fetch` and the `Authorization` header (§4).

### 2.3 Arming — send widget **coordinates**, not keys
`?sub=` is base64 of a JSON **array**, one object per widget you want notified
about. **You send coordinates; snowplow derives the cache key under the
authenticated identity** (you can't subscribe to someone else's key — it's
forgery-proof by construction):

```jsonc
[
  {
    "class": "widgets",          // the X-Snowplow-Refresh-Class from /call — see §2.5
    "group": "widgets.templates.krateo.io",
    "version": "v1beta1",
    "resource": "barcharts",     // the widget's GVR…
    "namespace": "demo",
    "name": "cpu-by-node",       // …and name — exactly as in your /call
    "perPage": 0,
    "page": 0,
    "extras": { "compositionId": "fsa-y8" },  // same extras you passed to /call
    "held": "v1.0a8f…",          // optional: the X-Snowplow-Refresh-Digest of the answer you show (§9)
    "key": "3f2a9c…"             // optional: the X-Snowplow-Refresh-Key of the same answer (§2.7)
  }
]
```
**The coordinates must match the widget's `/call` exactly** (same GVR, ns, name,
page, extras) — that's what makes the derived key equal the key the event will
carry. How much one subscription may hold, and where snowplow says it: §5.1.

### 2.4 Matching events back to widgets — the `X-Snowplow-Refresh-Key` + `X-Snowplow-Refresh-Class` headers
Every `GET /call` response that was cache-keyed carries TWO headers:
```
X-Snowplow-Refresh-Key:   <l1Key>
X-Snowplow-Refresh-Class: <class>   # widgets | widgetContent | restactions
```
- `X-Snowplow-Refresh-Key` is the exact key this widget's refresh events will
  arrive under. **Store `l1Key → widget` when you render**, then match incoming
  events by it. If you send `key` (§2.7), match by the one you sent on the open stream instead.
- `X-Snowplow-Refresh-Class` is the class snowplow actually keyed this response
  under. **Arm the subscription with this class verbatim** — no guessing. (You
  arm by *coordinates + class*; you match by *key*. Both resolve to the same
  `l1Key`.)

Both headers are additive and only present when the response was cache-keyed
(absent on a cache-off / RBAC-skipped / identity-less response — in which case
there is nothing to arm). They are in the CORS `ExposedHeaders` list so a
cross-origin fetch can read them.

Two more response headers are in the same CORS `ExposedHeaders` list, for a
browser-side reader (the bench's Chrome driver); the SPA ignores both.
`X-Snowplow-Serve-Outcome` is `fresh`, `stale` or `cold` on every counted
customer `/call`. `stale` also covers an answer made from a type of which nothing has been
heard for 75 s although its watch sends periodic signs, or nothing on any watch; its key then gets one `refresh`
event at the start and one at the end. `stale` alone is no reason to show the person a note: an
ordinary change is `stale` too until its refresh has run, and that can end without an event when the
new bytes are the same. The ending `.old` of `X-Snowplow-Refresh-Digest` is what a note goes by
([digest guide](howto-frontend-refresh-digest-catch-up.md), §2). `X-Snowplow-Serve-Cause` is present exactly when the outcome is
`cold`, with one closed token: `never_stored`, `declined`, `evicted`,
`evicted_memory` (#1724: the LRU sweep removed the cell under memory pressure; never one an open page watches while there is another, #1887),
`stale_input_resolve`, `expired_ttl`, `evicted_maxage`, `ineligible_key`,
`dry_run` or `cache_off`. Neither header ever carries an identity, a key, a
resource name or a body (`docs/architecture/observability.md`, "Customer
serves").

### 2.5 `class` — read it from the response, don't guess
**Send back the value of `X-Snowplow-Refresh-Class` from the `/call` response.**
That is the class snowplow keyed the response under, so it is always the
armable one:

| You rendered | `X-Snowplow-Refresh-Class` you'll get back |
|---|---|
| a RESTAction (`/call?resource=<ra>`) | `restactions` |
| an RBAC-*sensitive* widget (`/call?resource=<widget>`) | `widgets` |
| an RBAC-*insensitive* widget (shared shell) | `widgetContent` |

This resolves the earlier widgets-vs-widgetContent ambiguity: RBAC-insensitive
widgets are served from a shared shell keyed under `widgetContent`, and the
header now tells you that directly — no need to arm both classes. Other internal
classes (`apistage`, `raFullList`) are never stamped on a `/call` response, so
the frontend never arms them.

### 2.6 The event frames
```
event: refresh
data: <l1Key>

: keepalive
```
- **`event: refresh`** is a **named** event → listen with
  `es.addEventListener('refresh', …)`, **not** `es.onmessage`.
- `: keepalive` is an SSE **comment** (every 20 s) — `EventSource` ignores it; it
  keeps the connection alive. A connection can also be lost without a word: if nothing at all has come for well over
  20 s, open the stream again as after any other end. The same for an opening that never gets an answer. Only a client that reads the bytes itself (§4) can see that.
- `event: resync` comes before snowplow ends a stream that fell behind. The stream ends right after it:
  open it again as after any other end.
- With `key` in the set, `data` has a second word (§2.7).

### 2.7 `key`: the name you know a part by
Send the key you know with each coordinate. **Every event for that part carries it**, whatever key snowplow uses itself, and
says after it which key the stream follows the part under from now on:

```
event: refresh
data: <the key you sent> <the key the stream is on, or none>
```

| field | type | meaning |
|---|---|---|
| `key` | string | the `X-Snowplow-Refresh-Key` of the most recent `/call` answer this widget rendered: 64 characters, `0-9a-f` |

- **Send it only to a snowplow that says so:** `X-Snowplow-Refreshes-Accepts: key` is on every `/call` answer that carries
  `X-Snowplow-Refresh-Key` and on the answers of `/refreshes`. It lists the optional fields, separated by commas.
  The token `refreshes.key` in `GET /capabilities` says the same, also for a page that has no answer with a refresh key yet
  (all its reads were refused, say).
- **Always together with `held`**, both from the same answer, except as below. `held` decides whether you missed something (§9), also when the key is
  another one now: same content, no event. Without `held` snowplow can't tell, and a part whose key is another one now gets one event.
- **Match events by the first word, the `key` you sent on this stream**, for as long as the stream is open, whatever the answers say since.
  Several widgets with the same `key` get one event together, and you find them all by it.
- **The second word is the key that this person's answer would have now**, also where no such answer is stored. `none`: the stream follows
  nothing for the part, and the event doesn't say why. A widget that is deleted while the stream is
  open keeps its key until an event names another one. As soon as one coordinate has a `key`, every event of the stream has a second word; without any `key`, none has.
- **The one rule: if your newest answer for a part has another key than the one the stream is on, open the stream again.** The stream is on the key you sent
  when it opened, then on the one each event names. Send the newest `key` and `held` of every part; nothing is lost in between,
  because snowplow compares `held` when the stream opens.
  - **Read a part again that was being read while the stream opened**, or that has another `held` by the time `/refreshes` answers than the one you sent: snowplow compared
    what you sent, and the answer that came since can be from a moment when the content was another one.
  - Compare only an answer that no event has overtaken: if one came while you were reading, read again (§3) and compare that answer.
  - A `403` or `404` has no key: there is nothing to compare until the part is served. The same for a read that fails, which is no answer at all.
  - An answer (`2xx`) without `X-Snowplow-Refresh-Key` opens the stream once, then not again until an answer has a key. But as long as the last
    event for the part says `none`, it opens the stream again and again, with the growing waits below: the stream follows nothing, and no event says when it could.
  - So no new stream is needed when an event has named the key of your answer already. One is needed when your answer has a key that no event has named:
    for instance if a widget is edited, or deleted and created with other `extras`, before you have read.
- **Wait 1 s before you open it, and compare again when the second is over:** often an event or an answer has settled it by then. Don't start the
  wait again at each further answer of the part, or a busy part never opens the stream. **Every part has a wait of its own**, and the first one that is over and still
  differs opens the stream for all: every opening sends the newest `key` of every part, so it ends the waits of the others too. If the answer of a part
  after an opening differs again, that part waits twice as long the next time, up to 1 minute; it goes back to 1 s once its answer has the key that an event on this stream has named.
  That the answer has the key you sent when the stream opened says nothing yet: the event with another one can be on its way. An answer without a key ends no long wait. Two cases need this, because there an opening can't help: a kind that snowplow can't look up while `/call` serves it, and
  several snowplows (both below). With one wait for the whole page, such a part would delay the live updates of all others by up to 1 minute.
- **A part that can't be subscribed to**, for whatever reason, gets one event when the stream opens. Refetch as for any other event:
  the answer says what is the matter. Snowplow can try such a part again while the stream is open, but it doesn't when its object is created or its kind can be looked up again. If
  these are the only parts you sent, the stream opens all the same (`200`) and stays open.
- **A part can get an event at any time**, sometimes two, also if its content is the same: read it again.
- **If `/call` doesn't serve the part** (`403`, `404`), keep it in the next stream with its last `key`, and with `"held": "none"`: it gets one event
  at each opening until it is served again. Leaving out `held` or sending it empty isn't enough: if the part is served again under the
  same key, there is no event then. If already the first read isn't served, or its answer has no `X-Snowplow-Refresh-Key`, so that you have no `key`, send one of your own making
  (64 characters, `0-9a-f`, another one for each part, the same at every opening) with the class `widgets`, or `restactions` for a
  RESTAction.
- **A read that fails** (network, `429`, `5xx`) is not an answer: read again (§3), and until then send the `key` and `held` you have.
  When your retries are used up (for instance at the fourth read that fails, with the waits of §4), put an error in the place of the content, as for a first read that fails, and keep reading.
  **Give every read an end, and count a hanging read as failed:** break it off after the time you allow a read anyway (30 s in the example, only as a figure).
  **The time in the queue of §9 counts too:** the 30 s begin when the part is due, not when its request is sent, and a part that has waited that long has failed. Then the limit is the same for 30 parts and for 100,
  also while 6 reads that hang hold back all others. The price: if snowplow is so slow that parts wait in the queue
  for 30 s four times in a row, they show an error until their turn comes. **The spread of §9 (up to 30 s) doesn't count:** a part is due when its moment in the spread has come.
- While snowplow is starting, a stream with a `key` opens, and there are no events until snowplow is ready.
- **A part that snowplow can't look up** when it derives the key (it has lost touch with the widget's kind) gets its event, with `none`.
  If `/call` serves the part all the same, with a key or without, the rule above opens the stream again, with the growing waits. Until an opening finds the kind again, up to
  1 minute after the lookup works, the part has no live updates; each opening makes the page read it once.
- `key` is only sent back to you. It subscribes to nothing: what is armed still follows from the coordinates and the token.
- Absent, empty, or not the form of a key: as if you had not sent it.
- **Run one snowplow** if pages use live refresh (`replicaCount: 1`, the default of the chart), or two behind a gateway that sends each person always to the same one
  ([Running two copies](../../../docs/configuration.md#running-two-copies)). With several and requests spread at random, a stream reports the changes of the answers
  that the snowplow at its other end has stored: if it has none yet for a part, there is one event when the stream opens, and the next when it stores one.
  The keys of parts that depend on the person differ from one snowplow to the other, so a page can open its stream again and again, with the growing waits.
  With many parts it can go on at up to one opening a second while two snowplows answer and the parts change, for instance while one version takes the place of another: each part has a wait of its own, and whenever an answer
  has the key of the last event by chance, that wait is 1 s again. Each opening can make the page read every part that the snowplow at its other end hasn't stored, or has with other content. It ends with one snowplow left; until then only the queue of §9 holds the reads back.
  An event can also come from one snowplow and the read that follows reach another one, which has the change a moment later. The next event or the next opening makes the page read again.
- An answer without `X-Snowplow-Refresh-Key` is not stored. The part stays in the stream, and an event can come
  when an answer is stored under the key the stream is on. If the last event said `none`, or the widget has got other `extras` meanwhile, so that its answer is stored under another key,
  the event comes at the next opening.
- **If the last answer had no `X-Snowplow-Refresh-Digest`, read the part once after each opening:** without `held` snowplow can't compare it.
- **Open the stream again also when**
  - the set of parts changes, or a part has its first answer;
  - you hold a new token: a stream belongs to the token it was opened with;
  - the stream has ended.
- **A snowplow without `key`** names parts by its own keys, and its events have one word. It is an older one: its answer of `/refreshes` lacks `X-Snowplow-Refreshes-Accepts: key`.
  The token `refreshes.key` in `GET /capabilities` says the same, also for a page that has no answer with a refresh key yet.
  The page can't match the names of an older snowplow with the keys it has from another one. **Read every part when a stream has ended or you hold a new token**, that is, once when such an answer (`200`, `400` or `413`)
  - comes to the first opening after a stream has ended or an opening has failed,
  - comes to the first opening with a new token: closing the old stream yourself counts like its end. End an opening that is still on its way with the old token too, and ignore its answer, or
  - comes to an opening that you sent with `key`.

  Every part means also one that wasn't in that opening because its first read is still going on: read it again when that read has ended.

  When it comes to any other opening, read the parts for which you hold a key from an answer that said `key`: while a newer snowplow ends, its streams go on for up to 30 s, and the older one can answer
  a read of one part meanwhile. After a `400` or `413` to **any** opening, read every part. The page then has no stream until it opens one for another reason.

  Your answers then have its keys, and the one rule above opens the stream again. A `5xx`, for instance of a gateway, says nothing about `key`.

  When a newer snowplow follows, its answer says `key` again: open the stream at once, now with `key` and `held`, and read nothing by yourself.
- **No event says that a missing object has been created**, unless somebody's read stores its answer under the key of before. A `404` that answers an event is final (§10):
  don't try again at once. Read the part again when the part that lists it changes; with `"held": "none"` the next opening makes you read it too. Only a `404` to a first read, without
  an event, is tried again as you do today.
- **Leave out a RESTAction with a step that writes.** Every event makes the page read the part, and so can every opening: each read would write again.
- **A widget with `krateo.io/external-cache-ttl-seconds`** is announced when a read stores other content, also to the page that read. The page reads once more, gets the stored answer, and it ends there. With content that always changes and a lifetime
  shorter than one read takes, or than the pause that a page makes between two reads (§3), the page's own reads keep it reading. Choose a longer one.

---

## 3. Per-widget integration flow

1. **On render**, call `GET /call` for the widget as you do today, and keep three response
   headers for it, beside its coordinates: **`X-Snowplow-Refresh-Key`**, **`X-Snowplow-Refresh-Class`** and
   **`X-Snowplow-Refresh-Digest`**. Every later answer replaces them. An answer without them: §2.7.
2. **Collect coordinates** for every mounted widget: the same params you passed to
   `/call`, the kept class as `class`, the digest as `held`, and the key as `key` if snowplow accepts it (§2.7).
3. **Open one stream** for the tab (§2.1), and record which `key` you sent for which widget: this
   record belongs to this stream.
4. **On `refresh`** (`addEventListener('refresh', …)`): `e.data` is an `l1Key` →
   look up the widget(s) with that key (if you send `key`, the first word is the one you sent, and the second one is the key the stream is on: keep it, §2.7) →
   **refetch their `/call`** (warm hit, fresh data) → update the UI.
   **If an event for a part arrives while you are reading it, read it again after that
   answer:** the answer can be from before the event, and no other event has to follow.
   **If the read fails** (network, `429`, `5xx`, or it doesn't end: §2.7), read again, for the same reason. `403` and `404` are
   answers: remove the content. When your retries are used up, put an error in its place (§2.7) and keep reading, with waits that grow.
   An answer must never replace a newer one: read a part in one place only,
   the first read included, and abort the read when the widget leaves the page.
5. **Refetch at once, a few at a time.** All reads of the page go through one queue (6 in flight, §9). A pause between two reads of a widget isn't needed:
   events that come during a read make one more read together, snowplow announces changed content at most once in 250 ms for a key, and an answer that is already stored brings no event.
   (Other events can come beside that. They don't repeat by themselves.)
   So reading ends when the content stands still. Content that never does is read up to about 4 times a second. What must not go on fast by itself has waits
   that grow: reads that fail, and openings that don't help (§2.7). A page may still make a pause (a few seconds for each widget): nothing depends on it, but the person sees a
   second change that much later, and the page must read when the pause is over: an event comes once.
6. **Open the stream again** (and close the old one) when a widget comes or goes, when the newest answer has another
   `X-Snowplow-Refresh-Key` than the one the stream is on for the widget (§2.7 says how long to wait), when you hold a new token (it counts like the end of the stream, §2.7),
   or when the stream has ended. Then send the newest `key` and `held` of every part, and read those again that were being read meanwhile (§2.7). Keep it to one connection per tab.

---

## 4. Reference implementation (TypeScript)

It uses `fetch`, because an `EventSource` opens an ended stream again with the `held` of before and doesn't show a `401`.

```ts
/** As in the widget's /call. */
type Coords = {
  group: string; version: string; resource: string;
  namespace: string; name: string;
  perPage?: number; page?: number;
  extras?: Record<string, unknown>;
};

/** One widget on the page. Other coordinates (another page, another filter) are another part. */
type Part = {
  coords: Coords;
  call: (signal: AbortSignal) => Promise<Response>;
  show: (status: number, body: string, failures: number) => void;
  gone: AbortController;                         // aborted when the widget leaves the page
  key: string;                                   // of the newest answer that had one: the one to send; until then a name of the page's own
  class: string;                                 // of the same answer; until then a guess
  held?: string;                                 // the digest of what the page shows; 'none': nothing; undefined: it had none
  now?: string;                                  // the key of the last answer, '' if it had none; undefined: it was no 2xx
  on?: string;                                   // the key the stream is on for the part: what was sent, then what each event says ('none': nothing)
  told: boolean;                                 // an event on this stream has named the part: until then `on` is only what the page has sent
  named: boolean;                                // `key` is of a snowplow that takes it: an older one may not know the part by it
  keyless: boolean;                              // the stream was opened after an answer without a key, and none with one has come since
  wait: number;                                  // before the stream is opened for another key; grows while that doesn't help
  compare?: ReturnType<typeof setTimeout>;       // when that wait is over
  answered: boolean;                             // only then the part is in the stream
  reading: boolean;
  again: boolean;                                // an event came while it was being read
  failures: number;
  notBefore: number;                             // after a read that has failed: the next one
  later?: ReturnType<typeof setTimeout>;
};

const ownName = () =>                            // 64 characters 0-9a-f, another one for each part
  [...crypto.getRandomValues(new Uint8Array(32))].map((b) => b.toString(16).padStart(2, '0')).join('');

const acceptsKey = (h: Headers) =>
  (h.get('X-Snowplow-Refreshes-Accepts') ?? '').split(',').some((field) => field.trim() === 'key');

class RefreshManager {
  private parts = new Set<Part>();
  private accepts = false;                       // whether snowplow takes `key`
  private stream?: AbortController;
  private opening?: ReturnType<typeof setTimeout>;
  private opensAt = Infinity;                    // when `opening` is due
  private failures = 0;
  private dropped = false;                       // a stream has ended, an opening has failed or there is a new token, and none has been answered since

  /** `signIn` starts the sign-in. Call newToken() after it, and whenever the page gets a new token. It can be asked again while it is still going on. */
  constructor(private signIn: () => void) {}

  /** Ends what goes on with the old token, and opens the stream with the new one. That counts like the end of a stream (§2.7). */
  newToken() {
    this.stream?.abort();                        // or the opening that is still on its way: its answer must not count any more
    this.stream = undefined;
    this.dropped = true;
    this.openAgain();
  }

  /**
   * Puts a widget on the page; the function it returns takes it off. `call` waits for its turn in the page's queue (§9) and
   * sends the GET /call. Its `signal` ends both: the 30 s of a read begin before the queue, and a part whose time is over
   * gives up its place there. The place is free again only when the body has come too, or the signal has ended it. `show` brings an
   * answer into the UI: 2xx is content, anything else (403, 404) removes it. If `failures` isn't 0, it is no answer but
   * that many reads in a row that have failed, the last one with this status (0: no network): once they are too many for
   * you, put an error in the place of the content. The reading goes on. Nobody else may read or show the part.
   */
  mount(coords: Coords, call: Part['call'], show: Part['show']): () => void {
    const part: Part = {
      coords, call, show, gone: new AbortController(), key: ownName(), held: 'none',
      class: coords.resource === 'restactions' ? 'restactions' : 'widgets',
      told: false, named: false, keyless: false, wait: 1000, answered: false, reading: false, again: false, failures: 0, notBefore: 0,
    };
    this.parts.add(part);
    void this.read(part);
    return () => {
      this.parts.delete(part);
      part.gone.abort();
      clearTimeout(part.later);
      clearTimeout(part.compare);
      if (part.answered) this.openAgain();       // the set of parts changes
    };
  }

  /** The one place that reads a part: never two reads at a time, so no old answer can come last. */
  private async read(part: Part) {
    part.later = undefined;
    part.reading = true;
    let answer: Response | undefined;
    let body = '';
    const limit = new AbortController();
    const over = setTimeout(() => limit.abort(), 30_000); // the time you allow a read, with its wait in the queue: one that hangs would hold back every event
    try {
      answer = await part.call(AbortSignal.any([part.gone.signal, limit.signal]));
      body = await answer.text();
    } catch { answer = undefined; }
    clearTimeout(over);
    part.reading = false;
    if (part.gone.signal.aborted) return;
    if (!answer || answer.status === 429 || answer.status >= 500) {
      // No answer: read again, for the event doesn't come a second time.
      part.notBefore = Date.now() + Math.min(40_000, 1000 * 2 ** part.failures++);
      part.again = true;
      part.show(answer?.status ?? 0, '', part.failures);
    } else {
      part.failures = 0;
      part.show(answer.status, body, 0);
      this.note(part, answer);
    }
    if (part.again) {
      part.again = false;
      this.schedule(part);
    }
  }

  /** Keeps what the next stream has to say of the part. Plans one if the part is new, or its answer has another key than the stream is on. */
  private note(part: Part, answer: Response) {
    const key = answer.headers.get('X-Snowplow-Refresh-Key');
    const cls = answer.headers.get('X-Snowplow-Refresh-Class');
    const first = !part.answered;
    part.answered = true;
    if (!answer.ok) {
      part.now = undefined;
      part.held = 'none';                        // the last key stays
    } else if (!key || !cls) {
      part.now = '';
      part.held = undefined;                     // an answer that is not stored: the last key stays
    } else {
      this.accepts = part.named = acceptsKey(answer.headers);
      part.now = part.key = key;
      part.keyless = false;
      part.class = cls;
      part.held = answer.headers.get('X-Snowplow-Refresh-Digest') ?? undefined;
    }
    if (first) this.openAgain();
    else if (this.needsStream(part)) part.compare ??= setTimeout(() => {
      part.compare = undefined;
      if (this.needsStream(part)) void this.open(); // it can have settled by now
    }, part.wait);
    else if (part.told && part.now === part.on) part.wait = 1000; // the last opening has helped
  }

  /** Whether the last answer has another key than the stream is on. For answers without a key one opening is enough, unless the stream follows nothing. */
  private differs(p: Part) {
    return p.now !== undefined && p.now !== p.on && !(p.now === '' && p.keyless && p.on !== 'none');
  }

  /** The same, for the newest answer only: while a read is still to come, that one will tell. */
  private needsStream(p: Part) {
    return this.differs(p) && !p.reading && !p.again && !p.later;
  }

  /** For any other reason than a key: at the latest after `wait` ms. Reasons that come until then share the opening, and none puts it off. */
  private openAgain(wait = 1000) {
    if (Date.now() + wait >= this.opensAt) return;
    clearTimeout(this.opening);
    this.opensAt = Date.now() + wait;
    this.opening = setTimeout(() => void this.open(), wait);
  }

  private async open() {
    clearTimeout(this.opening);
    this.opensAt = Infinity;
    this.stream?.abort();
    const stream = this.stream = new AbortController();
    const sent = [...this.parts].filter((p) => p.answered);
    if (sent.length === 0) return;
    const withKey = this.accepts;
    const names = new Map<string, Part[]>();     // the keys sent on THIS stream; no later answer changes them
    for (const p of sent) names.set(p.key, [...(names.get(p.key) ?? []), p]);
    const held = sent.map((p) => p.held);
    for (const p of sent) {                      // this opening serves them all
      if (p.on !== undefined && this.needsStream(p)) p.wait = Math.min(60_000, 2 * p.wait); // if it doesn't help
      clearTimeout(p.compare);
      p.compare = undefined;
      p.keyless ||= p.now === '';
      p.on = p.now;
      p.told = false;
    }
    const body = JSON.stringify(sent.map((p) =>
      ({ ...p.coords, class: p.class, held: p.held, key: withKey ? p.key : undefined })));
    try {
      const res = await fetch('/refreshes', {
        method: 'POST', credentials: 'include', signal: stream.signal, body,
        headers: { 'Content-Type': 'application/json' },
      });
      if (stream.signal.aborted) return;         // the answer was there already when another opening or a new token took its place
      if (res.status === 401) return this.signIn(); // the same token gets the same answer
      const refused = res.status === 400 || res.status === 413;
      if (!res.ok && !refused) throw new Error(`/refreshes: ${res.status}`);
      this.accepts = acceptsKey(res.headers);
      if (this.accepts && !withKey) return this.openAgain(0); // now with `key`
      // An older snowplow names the parts by its own keys, and its answers tell them (§2.7).
      // Also a part that wasn't sent, because its first answer isn't there yet.
      if (!this.accepts) for (const p of this.parts) if (refused || this.dropped || withKey || p.named) this.schedule(p);
      this.dropped = false;
      if (refused) return;                       // the same set gets the same answer (§5)
      if (!res.body) throw new Error('/refreshes: no body');
      this.failures = 0;
      // Snowplow compares what was sent. Where the page has another answer now, or one is on its way, or it sent none: read.
      sent.forEach((p, i) => { if (p.reading || p.held === undefined || p.held !== held[i]) this.schedule(p); });
      await this.follow(res.body, names);
    } catch { /* lost, or closed by the next open() */ }
    // It has ended: open the next one, with the newest `key` and `held` of every part (±25 %: §9).
    if (this.stream !== stream) return;
    this.dropped = true;
    this.openAgain(Math.min(30_000, 1000 * 2 ** this.failures++) * (0.75 + Math.random() / 2));
  }

  private async follow(body: ReadableStream<Uint8Array>, names: Map<string, Part[]>) {
    const reader = body.getReader();
    const decoder = new TextDecoder();
    let text = '';
    for (;;) {                                   // a connection that is lost without a word never ends this: §2.6
      const { done, value } = await reader.read();
      if (done) return;
      const frames = (text + decoder.decode(value, { stream: true })).split('\n\n');
      text = frames.pop() ?? '';                 // not complete yet
      for (const frame of frames) {
        const event = /^event: refresh\ndata: (\S+)(?: (\S+))?$/.exec(frame); // the key that was sent, and the one the stream is on
        if (event) for (const p of names.get(event[1]) ?? []) {
          p.on = event[2] ?? p.on;               // an older snowplow doesn't say it
          p.told = true;
          if (p.now === p.on) p.wait = 1000;
          this.schedule(p);
        }
      }
    }
  }

  private schedule(part: Part) {
    if (part.gone.signal.aborted) return;
    if (part.reading) part.again = true;         // its answer can be from before this change
    else part.later ??= setTimeout(() => void this.read(part), Math.max(0, part.notBefore - Date.now())); // later, never not at all
  }
}
```

**What the page does after an opening.** No event reaches it between two streams. `held` makes up for that: snowplow compares each
part with what the page shows, and sends one event for each that is behind. The page reads those. A part with `"held": "none"` gets
its event at every opening. A part whose last answer had no digest can't be compared, so the page reads it once by itself. The same
for a part that was being read while the stream opened: that answer can be from a moment when the content was another one, and
snowplow compares the one before it.

**How often it reads.** At once for each event, and one more time if others have come during the read. There is no pause between two reads: after them all is quiet, unless the content changes again. A read that
fails is repeated after 1, 2, 4, 8, 16 and 32 s, then every 40 s, also if events come meanwhile.

**How often it opens.** At most once a second while widgets come or go. Forty widgets that come onto the page one every 250 ms, none of them served at first, make
about a dozen openings, never more than one a second. Each sends the whole set. When forty widgets get other keys together, there is no opening at all: the events name
the new keys. While snowplow can't look up a kind that `/call` serves, with a key or without, there are about 15 openings in the first 10 minutes, then one a minute.
Many such parts fall in step, because each opening serves them all: a few openings more at first if they come one after the other, then one a minute for all together. The other parts keep their 1 s.

**What the example leaves out, and a page needs:** the check for a connection that is lost without a word (§2.6: nothing at all, not even a `: keepalive`, for well over 20 s)
and for an opening that gets no answer, the one queue for all reads (§9: without it many events at once make the page read all those parts at the same moment. It belongs inside `call`, so that the 30 s count the wait too,
and gives up a part's place when `signal` says so: §2.7), the spread of §9 (it belongs before the read, so that the 30 s don't count it), a set that is over the limits (§5.1), and trying again after a `404`
to a first read (§10): the example takes every `404` as final.

---

## 5. Graceful degradation & edge cases

- **Feature off / cache off** → `/refreshes` returns a clean **idle stream**
  (heartbeats only, *zero* refresh events). Your code simply never fires a
  `refresh` → fall back to your own polling/throttle. No errors, no hangs.
- **`400`** → malformed `sub` (bad base64, no JSON array), nothing in it that you may arm (and no `key` for it, §2.7), or none at all (§12).
- **`413`** → more than one stream takes (§5.1). Nothing is armed, and the same set is never accepted: don't retry it.
- **Coordinates the user can't access** are **silently skipped** (fail-closed) —
  you won't get events for them; that's correct, not an error. §2.7 says what `key` changes.
- **Always refetch via `/call`** on a signal — never treat the event `data` as
  content. RBAC is re-applied at `/call` serve time.
- **One connection per tab.** Arming 512 widgets on one stream is fine; opening
  512 EventSources is not.
- **After an ended stream** open a new one that sends the newest `held` of every part, or read every
  part again (§9). A native `EventSource` reconnects by itself, but with the `?sub=` of before, so with
  an old `held` or none: close it and open a new one.
- **A stream ends at the latest when its token expires** (#1934), armed or idle:
  when `/refreshes` would no longer accept the token, which is its `exp` plus the
  validator's 5 seconds for clock differences. There is no special event; it looks
  like a lost connection. Reconnect with the token you hold **now**: one renewed
  since then goes on without anybody noticing, the old one gets `401
  TokenExpired`, and section 9 applies (sign in again, do not retry). Until then a
  stream stayed open for as long as the tab did. A stream belongs to
  its token, so open it again when you get a new one (§2.7). It also ends when the person's
  sign-in is ended (`401 SessionEnded`, [the 401 causes](howto-frontend-credential-401-causes.md), 2j).
- **Fires on CONTENT CHANGE, not on every reconcile.** A `refresh` event is
  emitted only when the widget's *resolved rendered output* actually changes —
  not on every Kubernetes reconcile of the underlying resource. A resource that
  reconciles repeatedly but produces **stable output** (e.g. a stuck or erroring
  composition whose status keeps re-writing to the same values) will **never**
  publish a refresh. This is by design (it avoids spurious refetches), but it
  confounds a naive test: *"I watched a failing composition and got nothing"* is
  expected, not a bug. **When testing, pick a target whose rendered content
  actually changes** (e.g. scale a deployment, edit a value the widget displays)
  — and use `/debug/refreshes` (`published` climbing) to confirm the server is
  emitting at all.

### 5.1 How much one subscription may hold

Every answer of `/refreshes` to an accepted token (`200`, `400`, `413`) says it:

| Header | Meaning | Value |
|---|---|---|
| `X-Snowplow-Refreshes-Max-Bytes` | the most bytes of the JSON array, in UTF-8 and before base64 | `524288` |
| `X-Snowplow-Refreshes-Max-Entries` | the most entries of the array | `512` |
| `X-Snowplow-Refreshes-Accepts` | the optional fields a coordinate may carry (§2.7) | `key` |

The two limits are inclusive, both hold for `GET` and `POST`, and a page on another address can read the headers. Read the
values, don't build them in: they may change. **Without the headers** it is an older snowplow, whose limits are 16384 bytes and
512 entries; it answers `400` above them.

- Measure bytes, not characters: `new TextEncoder().encode(json).length`. `json.length` is less when a name in `extras` isn't ASCII.
- Snowplow never shortens a set. If the page does, the widgets it leaves out don't update: say so to the person, or open a
  second stream for them.
- In a URL, the ingress stops a `sub` of about 8 to 16 KB with `431` long before these limits. Use `POST` for more than about 20 widgets.
- The stream arms fewer keys than you sent when a widget doesn't exist or you may not read it (above). No answer says how many.

---

## 6. Config knobs (ops / snowplow side, for reference)

| Env | Default | Meaning |
|---|---|---|
| `REFRESH_SSE_ENABLED` | on (when cache on) | master toggle for the layer |
| `REFRESH_SESSION_COOKIE` | `krateo-session` | cookie name the JWT is read from |
| `REFRESH_COALESCE_WINDOW_MS` | `250` | server-side per-key dedup window |
| `REFRESH_EVICTION_PUBLISH_RATE_PER_SECOND` | `5` (provisional) | per-subscriber release rate of eviction-driven frames (§10); excess deferred, never dropped |
| `REFRESH_EVICTION_PUBLISH_BURST` | `10` (provisional) | per-subscriber burst released before the rate applies (§10) |

Live-refresh requires `CACHE_ENABLED=true` (it rides the cache's refresher).

---

## 7. Quick smoke test (non-browser)

```sh
SUB=$(printf '[{"class":"restactions","group":"templates.krateo.io","version":"v1",
  "resource":"restactions","namespace":"demo","name":"blueprints-list","extras":{}}]' \
  | base64 | tr '+/' '-_' | tr -d '=')

curl -N -H "Authorization: Bearer $JWT" \
  "https://<snowplow>/refreshes?sub=$SUB"
# → ': keepalive' every 20s; 'event: refresh / data: <l1Key>' when that RA's data changes (no second word: no `key` is sent here).
```

---

## 8. Resolved items

- ✅ **`widgets` vs `widgetContent` class** ambiguity (§2.5) — **RESOLVED**.
  snowplow now stamps `X-Snowplow-Refresh-Class` on every cache-keyed `/call`
  response with the exact class it keyed under (`widgets` for RBAC-sensitive
  widgets, `widgetContent` for the shared shell, `restactions` for RESTActions).
  **Arm the subscription with that header value verbatim** — no arm-both, no
  guessing. (snowplow 1.5.5+ / the `X-Snowplow-Refresh-Class` header is in the
  CORS `ExposedHeaders` list.)

---

## 9. Recovery after an interruption — the CLIENT owns it

**Snowplow offers no replay, deliberately.** The handler sends no `id:` field, keeps no ring, and
honours no `Last-Event-ID`. A frame published while a browser was disconnected is gone. This is a
design choice, not a gap: the frames are idempotent key pings, so N missed frames for key K are
equivalent to one refetch of K — and "refetch what I am displaying" is a strictly smaller, always-
correct recovery than replaying a delta stream that may have rolled past, reset on a pod restart,
or been armed against a different widget set.

The consequence for the SPA is a contract, not an optimisation:

> After a stream drops and reconnects, the client MUST re-fetch every armed widget once, except those
> for which the new stream was sent the `held` of the newest answer: snowplow compares them when the stream
> opens, and sends an event for each that is behind. Nothing else will tell it what changed while it was away.
> The exception holds only if the answer of the new stream has `X-Snowplow-Refreshes-Accepts: key`. From an older
> snowplow the client re-fetches every widget once: it can't match the events of keys it doesn't know (§2.7).

**#1324: the arm/disarm re-opens and the /call→arm window.** These are not drops, so the rule
above does not re-validate them. A frame published while the stream was being re-opened, or
before a new widget's key was armed, would otherwise be lost. Echo each widget's
`X-Snowplow-Refresh-Digest` as `held` when arming, and snowplow sends one frame for every key the
tab is behind on, and none for the rest. See
[howto-frontend-refresh-digest-catch-up.md](howto-frontend-refresh-digest-catch-up.md).

Three properties that recovery must have, and why each is load-bearing:

1. **Gate on CAUSE, not on "is this the first connect".** Arming and disarming abort and re-open
   the stream — every widget mount does. Re-validating on that path fires the whole armed set on
   every page navigation: the same amplification this section exists to bound, triggered by
   routine use instead of by a fault. Re-validate only when the stream dropped for a transport
   reason or a server idle-close, and in the cases of section 2.7.
2. **Bound concurrency and arrival rate with ONE queue.** Re-validation and frame-driven refetches
   must enqueue onto the same bounded queue (6 in flight per tab). Two separate caps do not bound
   their sum, and a stagger placed *beside* a cap only spreads an unbounded burst. Spread the
   re-validation over `W = min(30 s, N × 300 ms)`: the cap bounds how many run at once, the spread
   bounds how fast they arrive, and a fleet reconnecting together needs both. The spread doesn't
   count in the 30 s limit of a read (§2.7): that begins when the part's moment has come.
3. **Jitter the reconnect backoff (±25 %).** Without it, tabs that dropped together retry in
   lockstep forever, turning one outage into a synchronised herd on every subsequent attempt.

**A 401 is not a transport error.** Retrying it re-presents the same dead token until the backoff
ceiling, forever, with no path back to a live stream — measured as 553 `reason=JwtAuth` rejections
at the gateway in one 4½-day window. The stream must raise the app's session-resume flow instead
and stop. On a successful session resume the client MUST re-open the stream itself (a fresh token
is read at connect); re-authentication does not re-arm widgets — the arm hook does not re-run when
the widget key is unchanged, so nothing else re-opens the stream (frontend#259 does this via
`scheduleReconnect`; a logout leaves the stream closed).

---

## 10. Eviction now publishes a frame — and what a 404 means afterwards

From snowplow 1.12.6, a **DELETE-semantics eviction publishes a paced `refresh` frame** (token
bucket per subscriber). Two things follow for the browser, and both change existing behaviour.

**The induced refetch is a cold MISS by construction.** The entry was just evicted, so the `/call`
it triggers cannot be served from L1 and goes to the resolver. That is why the server paces
publication, and why the client must cap its own in-flight refetches: an unbounded fan-out of cold
misses is the failure mode, not the refetch itself.

**A 404 answering a frame-triggered refetch is a CONFIRMED DELETE.** This inverts the normal
policy, and only for that case. A 404 is otherwise transient — right after page load snowplow can
404 a widget whose CR exists while its informer is still cold, and retrying is what stops an error
flash on first paint. But when the refetch was triggered by a frame, snowplow has just said this
object changed, and 404 is the answer. Retrying cannot discover anything new: at 3 retries with
700/1400/2800 ms backoff it costs **four requests and ~4.9 s per widget**, a fourfold amplification
of exactly the bulk delete the server is pacing. An object that is created again later is read when the part that lists it
changes, or when the stream opens the next time (§2.7).

So the client must carry one bit — *was this refetch triggered by a frame?* — from its stream
handler into its retry policy, and treat 404 as terminal when it is set. Keep that bit as narrow as
possible: a single boolean keyed by widget id is enough, and it lets the retry policy stay ignorant
of the transport. Failing fast also shows the not-found state in ~0 s instead of ~4.9 s.

**An answer that snowplow removes from its store also publishes a frame**, if a page is armed for
it: for its age, for lack of room, because it may no longer be stored, or because it can no longer be
refreshed. It is the same frame as for a change, without content: for a part sent with `key`, the key
that you sent and the one the stream is on (§2.7). The refetch is answered like any first read. The
object usually still exists. If its source fails at that moment, the refetch gets that error.

Most answers never leave for their age. Only one whose last refresh failed, or whose changes
snowplow cannot follow completely, has a limit: past an hour it leaves when something reads it, and
past a day also in snowplow's regular pass, without a read. One with a lifetime of its own (such as
`krateo.io/external-cache-ttl-seconds`, §2.7) leaves when something reads it after that.

**A page can get two frames for one part close together**, for example when its key changes and the
answer under the old key is removed as well. Treat the second like any other: it costs one more
refetch at most.

A refresh that fails deterministically for a NON-404 reason is not a deletion: since #547 it evicts
nothing (the 1.12.6 drop-point eviction is retired), and the failed refresh itself publishes nothing —
the cell stays resident and KNOWN-STALE, pinned silent by snowplow's S1d drop-point test. What a retry
that fails after it publishes is said in the next paragraph.

**A known-stale cell heals on the next read (#547).** When any client reads a known-stale cell
(its last refresh failed), snowplow serves the cached body and revalidates it in the background
under that reader's identity. If the revalidation is accepted, every tab armed for the key
receives an ordinary `refresh` frame — the same frame a refresher re-Put sends — so a mounted page
updates without a reload. Nothing new to handle on the client: refetch on `refresh` as usual.
Without a read, snowplow tries the failed refresh again while a tab is armed for the key (after 1 s, then up to
once a minute), and the same frame follows when it succeeds (#740). When the first such retry has
failed as well, the tab gets one `refresh` frame: its refetch gets the answer as it is, and snowplow then
tries under that reader's identity. If that succeeds, an ordinary frame follows when the bytes differ from
the old ones, and none when they are the same: the tab then shows the right content already. If it
fails too, one more frame comes, and the answer the tab then reads has a digest that ends in `.old`.
For the class `widgetContent`, which no reader's request renews, the FIRST frame's refetch already carries
that ending, and there is no second frame before the end. In both cases a last frame follows when it is
over, also when the bytes are the same. An answer last stored more than an
hour ago (`RESOLVED_CACHE_TTL_SECONDS`) is removed by the first retry instead: the refetch then shows what
the source says now, which can be the error itself ([digest guide](howto-frontend-refresh-digest-catch-up.md), §2).

---

## 11. Gateway configuration hazards — what must never be attached to this route

The stream survives the gateway today: no route policy buffers, times out, or cuts the hop at any
duration. That is **one config edit away from being false**, and the damage is invisible without
delivery metrics — every stream simply stops, and the browser degrades to looking merely stale.

None of the following may be added to `agentgateway-policies-platform-snowplow`. This belongs in
the chart review checklist as well as here, because the edit that would cause it lives in the
agentgateway-policies chart, not in snowplow or the SPA.

| never add | why it breaks the stream |
|---|---|
| `traffic.timeouts.request` | Per the CRD it covers "the time from when the request first starts being sent from the gateway to when the **full response has been received**". An SSE response never completes, so **any** value hard-cuts **every** stream at exactly that duration. It is also the only timeout this API exposes — there is no idle, stream-idle or max-duration knob — so a well-meaning "add a reasonable timeout" edit has **no safe form here**. |
| `traffic.buffer` (either direction) | Accumulates the unbounded SSE body until completion. The browser receives nothing, then gets a 502 at the 2 Mi FailClosed default. |
| `traffic.retry` | Meaningless on a streamed response, and per the CRD retry requires buffering the request body for replay. |
| `rateLimit` on this route | Not a substitute for the per-subscriber token bucket: it sheds `/call` and `/refreshes` alike at the edge, turning a paced notification into a user-facing error. |

---

## 12. For other services: does this sign-in still stand?

A service that holds something open for a person (sse-proxy with its notification streams, for example)
can ask snowplow whether the person's sign-in still stands, without reading a credential Secret (#1970):

```
GET /refreshes
Authorization: Bearer <the person's token>
```

Send **no query at all**. Snowplow checks the token, then the person's sign-in, and only then looks for a
subscription. There is none, so nothing is subscribed and no stream is opened. The answer is the same whether live
updates are switched on or off.

**`X-Snowplow-Sign-In: current` is the one "yes".** It has no other value, and no answer without it means "yes". The cause
is `details.causes[0].reason` of the JSON body:

| Status | Cause | `X-Snowplow-Sign-In` | Meaning | What to do |
|---|---|---|---|---|
| `400`, with `X-Snowplow-Refreshes-Cause: SubscriptionMissing` (plain text, no JSON) | none | `current` | the token and the sign-in are fine | go on |
| `401` | `TokenAudienceMismatch` | `current` | the token is meant for another service, and is otherwise in order; the sign-in stands | go on, if the token is meant for you |
| `401` | `SessionEnded` | none | the sign-in was ended after the token was issued | end it. Final for this token |
| `401` | `SessionCredentialMissing` | none | this person has neither a session nor a step-up Secret at this moment | not a "yes". Asking again changes it only if the person signs in, or if you asked before the Secret was written |
| `401` | `TokenExpired`, `TokenInvalid`, `KeyNotPublished` | none | this token no longer counts. Nothing is said about the sign-in | this token is of no more use |
| `401` | `TokenMissing` | none | no token arrived: a fault in the caller | end nobody's stream for it |
| `503`, `Retry-After: 5` | `SignInUnknown` | none | snowplow can't tell at the moment: what it has in memory isn't sure, and the apiserver didn't answer in time; or it has its cache switched off or no `AUTHN_NAMESPACE` | ask again |
| `503`, `Retry-After: 5` | `SignInBlocked` | none | the person is blocked, and no end of the sign-in covers this token | ask again: normally `SessionEnded` follows |
| `503` | none | none | the key that signed the token could not be fetched from authn. The message is always `token signing key unavailable` | ask again |
| anything else, or no answer | | none | **unknown** | ask again |

These answers are a promise, and a test holds them. The 400's body is still the plain text `missing 'sub' query parameter`.
The `401` causes are described in [the 401 howto](howto-frontend-credential-401-causes.md).

**What is judged.** The person's session Secret and step-up Secret, under the exact and the legacy name, and only a Secret that
is theirs. If one of the two was ended, the sign-in was ended. A delegated token is judged by the same two Secrets. "Ended"
compares the token's `iat` with the moment on the Secret, never with a clock. A Secret whose credential was taken out, without such a moment,
still counts as a sign-in.

**What `current` doesn't say.** It compares neither the token's groups with the person's groups of today, nor whether the token's own
step-up or delegated Secret is still there: one of the person's two Secrets is enough. A token with older groups is `current` until its
sign-in is ended. So don't take `current` for "these groups still hold" or "this step-up still holds".

**A token for another service** is answered only if its audience is its one fault. It opens nothing: no subscription, no other route.
Snowplow does see it, though: ask only with tokens that snowplow may see. Whoever holds the token learns whether the sign-in stands,
and nothing else.

**Which versions.** Look for `X-Snowplow-Sign-In`, not for a version. A snowplow that never sends it gives less exact answers: its
`401` with a cause means what the table says, and every other answer is **unknown**, the `400` and a `200` with an event stream
included. Close such a stream.

**How old an answer can be.** Snowplow answers from memory while it follows the Secrets and has one of the person's there. In every
other case it reads the person's own Secrets, two to four names, from the apiserver, and judges their current state. So:

- **Normally** the end of a sign-in is seen well under a second after authn has written it. The time is that of the watch on the Secrets.
- **In the first moments after a sign-in** the watch hasn't brought the Secret yet: it is read, so the answer is `current` as soon as the
  Secret is written.
- **When the connection to the apiserver breaks** and snowplow can see it (it is closed, refused, or answers with an error), every
  question is answered by a read from that moment on, until news has arrived that is newer than the break: the next change of a Secret in that
  namespace, or the apiserver's bookmark, which comes about once a minute. While the apiserver can't be reached the answer is `503`.
- **When snowplow has to read the whole list of the Secrets anew**, the same holds, from the moment it asks for the list.
- **After a restart** snowplow normally has read all the Secrets before it takes a request. If it hasn't, it reads the person's.
- **When the connection dies without a word**, nobody can see it at first. The Kubernetes client sends a ping after 30 seconds without
  anything received, and closes the connection when no answer comes within 15 seconds. **For up to about 45 seconds `current` can therefore be
  an old answer.** (`HTTP2_READ_IDLE_TIMEOUT_SECONDS` and `HTTP2_PING_TIMEOUT_SECONDS` set the two figures.) Whoever asks at an interval adds it:
  with a question every 30 seconds an end is noticed after up to about 75 seconds. The ping belongs to HTTP/2, which is the normal case. If something
  in between makes the connection HTTP/1.1 there is none, and these figures don't hold.
- **What snowplow can't see at all:** something in between that keeps the connection alive and holds back what the apiserver sends, or an apiserver
  that lags behind itself. There is no maximum for that.
- **When the apiserver ends the watch in order**, every few minutes, a question is answered by a read until the next watch is open.
- **A signing key that authn has withdrawn** is normally noticed within `JWT_JWKS_CACHE_TTL` (5 minutes by default).
- **An expired token** is refused from 5 seconds after its `exp`.

So `current` is an answer for this moment: ask again while you keep something open.

**It doesn't wait for calls.** The question takes no place that a `/call` could hold, so a service may ask while snowplow is waiting for that
very service. It doesn't slow the preparation of answers in the background either.

**What a read costs.** One GET for each of the person's names, with snowplow's own rights and only for a token that is in order apart from
its audience. Questions about the same person that come during a read share the next one. Snowplow reads for as many people at once as a resolve
makes calls (`RESOLVER_ITER_PARALLELISM`, by default the number of CPUs). An answer waits for the apiserver for one second at most, its turn
included; then it is `503`. Nothing that was read is kept.

**Several replicas.** Each pod answers from its own memory, so for a moment one can say `401` and another `current`. The first
`401 SessionEnded` is final for that token: the end of a sign-in is never taken back, so don't let a later `current` undo it. (One
exception: a moment on the Secret that can't be read also gives `SessionEnded`, until somebody repairs it and the pod that is asked has received the repair.)

**What an operator sees**, in `/debug/vars` of each pod: `snowplow_sign_in_checks` counts the questions by outcome: `stands`, `ended`,
`cannot_tell` (`SignInUnknown`), `blocked` (`SignInBlocked`) and `no_secret` (`SessionCredentialMissing`). A token with another
fault than its audience is not in it. `snowplow_live_refresh_arming.sign_in_checks_total` counts those answered `400`; they don't raise
`subscribe_arrived_total` or `subscribe_rejected_total`, which show refused browsers. The questions answered `SessionEnded` are also in
`snowplow_sign_in_refusals`, together with every other request refused for it. A token for another service that asks here doesn't raise
`snowplow_token_audience_mismatch`. `snowplow_sign_in_check_reads` counts the reads: `read`, and of these `failed`.
