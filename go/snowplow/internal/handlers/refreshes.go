// refreshes.go — Ship 1 (live-refresh-coherence, option A).
//
// /refreshes is the per-subject live-refresh SSE stream (design §3). A browser
// opens ONE multiplexed stream per tab and arms the widgets it has mounted by
// sending their resource coordinates.
//
// TWO TRANSPORTS (#560): GET with the set base64'd into `?sub=`, and POST with
// the same JSON array in the body. The GET form is kept byte-identical for
// backward compatibility, but it is structurally dead above ~22 widgets — the
// URL grows ~361 bytes per widget and the ingress answers 431 before this
// process sees it. POST has no request-line limit. The client opens the stream
// with fetch + ReadableStream (NOT EventSource, despite what this comment said
// before 2026-10-09), so POST needs no transport change on its side. When the
// refresher commits a fresh L1 entry for an armed key (resolve_populate.go:291
// -> cache.PublishRefresh), this stream emits `event: refresh\ndata: <l1Key>`.
// The frontend then refetches /call and reads the freshly-committed L1 as a
// HIT — no apiserver read (the cache-respecting invariant, falsifier 9.1).
//
// SIGNAL-ONLY, no payload: data carries just the l1Key. The body that flows
// to the client comes from the subsequent /call, which re-applies per-user
// RBAC gating at serve time. So a shared (widgetContent) signal never leaks
// another subject's row-level visibility (falsifier 9.4b).
//
// AUTH: middleware.RefreshAuth (refreshauth.go) places UserInfo on ctx from a
// cookie-or-header JWT. ISOLATION: every armed key is re-derived UNDER that
// connection's identity via dispatchers.DeriveSubscriptionKey (forgery-proof;
// design §5). ZERO apiserver reads: the only external touch is the in-process
// RBAC snapshot inside the derivation.
//
// TRANSPARENT FALLBACK (project_cache_off_is_transparent_fallback): when the
// SSE layer is disabled (REFRESH_SSE_ENABLED=false) or cache is off
// (CACHE_ENABLED=false), the endpoint serves a clean idle stream — heartbeats
// only, zero refresh events — so a connected client degrades to its own 5s
// throttle and never hangs or errors.

package handlers

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/http/response"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/handlers/dispatchers"
	"github.com/krateo-platformops/snowplow/internal/redact"
)

const (
	// refreshHeartbeatInterval keeps intermediaries from idling the
	// connection and lets the client detect a dead link. 20s beats the
	// server IdleTimeout (30s, main.go:905) with margin. It is the stream's
	// liveness contract (cache.RefreshLivenessInterval), shared with the
	// write deadline below and the broadcaster's pending-drain stall bound.
	refreshHeartbeatInterval = cache.RefreshLivenessInterval

	// refreshResyncFrame ends a stream the broadcaster force-resynced (#484
	// overflow rule). The SPA ignores unknown events (refreshSse.ts handles
	// only `refresh`); what repairs the tab is the stream END that follows,
	// which the SPA treats as a transport loss and answers with a full
	// re-validation on reconnect. The named frame makes the cause visible on
	// the wire.
	refreshResyncFrame = "event: resync\ndata: pending-overflow\n\n"

	// refreshSubMaxEntries caps how many widgets one connection may arm in a
	// single subscribe. It bounds what a stream costs while it is open: its keys
	// are kept, the payload of a POST is not (a GET's stays, in the URL).
	refreshSubMaxEntries = 512

	// refreshSubEntryMaxBytes is the room a full subscription has for one entry on
	// average: the longest class, group, version, resource, namespace and name that
	// Kubernetes allows, page, perPage and held need less than 900 bytes of JSON
	// (TestRefreshesLimit_TheLongestNamesFit), and the rest is for the extras.
	refreshSubEntryMaxBytes = 1024

	// refreshSubMaxBytes caps the decoded payload, which is in memory while the
	// connection arms (extras have no length of their own; POST /call/read takes
	// twice as much of them). It follows from the two above, so that the number of
	// entries is the limit a page meets first.
	refreshSubMaxBytes = refreshSubMaxEntries * refreshSubEntryMaxBytes
)

// The two limits above, on every answer of /refreshes once the token is
// accepted, for the client that cuts or splits its set: it need not know them
// in advance, and an older snowplow sends neither. Bytes are those of the JSON
// array in UTF-8, before base64. In the CORS ExposedHeaders.
const (
	RefreshesMaxBytesHeader   = "X-Snowplow-Refreshes-Max-Bytes"
	RefreshesMaxEntriesHeader = "X-Snowplow-Refreshes-Max-Entries"
)

// errSubscriptionTooLarge is a subscription over one of the two limits: 413, and
// nothing is armed. The same set can never be accepted.
var errSubscriptionTooLarge = errors.New("subscription too large")

// refreshWriteDeadlineNS bounds EVERY frame write (#484); it defaults to the
// heartbeat interval. It is re-armed before each write, which also defeats
// the server's 300s WriteTimeout (main.go:904) for a long-lived stream. A
// client that cannot accept one small frame within a heartbeat interval is
// not keeping up with the stream's own liveness signal: the write fails, the
// handler returns, the subscriber is released, and the SPA's transport-loss
// path (refreshSse.ts scheduleRetry → revalidateArmed) re-fetches every armed
// widget on reconnect. Before #484 the deadline was CLEARED, so one wedged
// client parked this goroutine in Write forever and its sink filled. An
// atomic only so the wedged-client arm can shorten it; production never
// changes it.
var refreshWriteDeadlineNS atomic.Int64

func init() { refreshWriteDeadlineNS.Store(int64(refreshHeartbeatInterval)) }

func refreshWriteDeadline() time.Duration { return time.Duration(refreshWriteDeadlineNS.Load()) }

// subRequest is one widget's arm request inside ?sub=. It is the JSON form of
// dispatchers.SubscriptionCoordinates. Identity is NOT carried here — it
// comes from the connection's authenticated ctx (the forgery-proof property).
type subRequest struct {
	Class     string         `json:"class"`
	Group     string         `json:"group"`
	Version   string         `json:"version"`
	Resource  string         `json:"resource"`
	Namespace string         `json:"namespace"`
	Name      string         `json:"name"`
	PerPage   int            `json:"perPage"`
	Page      int            `json:"page"`
	Extras    map[string]any `json:"extras"`
	// Held (#1324, optional) is the X-Snowplow-Refresh-Digest the tab's /call
	// for this widget answered with: what the tab HOLDS. On subscribe a key
	// whose current served digest differs (or whose cell is gone) gets one
	// catch-up frame. Absent or "" means no catch-up (today's behaviour). It
	// is never part of the key derivation.
	Held string `json:"held,omitempty"`
}

// Refreshes returns the GET /refreshes SSE handler. It takes no verification
// key: identity is already resolved onto ctx by middleware.RefreshAuth and the
// handler never re-validates the token. (It previously accepted the signing key
// "for symmetry and future use" and ignored it; the asymmetric-signing
// migration replaced that key with a fetched-and-cached JWKS key source, and
// threading an unused one through here would only invite the reader to think
// this handler verifies something. It does not.)
//
// @Summary Live-refresh stream (Server-Sent Events)
// @Description One multiplexed stream per browser tab. The client arms the widgets it shows by sending their coordinates (the class read from the /call answer's X-Snowplow-Refresh-Class, group, version, resource, namespace, name, page, perPage, extras, and optionally held, the X-Snowplow-Refresh-Digest it holds). snowplow derives each key under the caller's own identity, so a client cannot arm another user's key. The array is in `sub`, base64-encoded; when it is too long for a URL, use POST /refreshes.
// @Description The stream sends `event: refresh` with `data: <key>` when the data behind an armed key changes (the key is the /call answer's X-Snowplow-Refresh-Key; the client then calls /call again), `: keepalive` comments as heartbeats, and `event: resync` before it ends a stream that fell behind. It carries no data and makes no Kubernetes API call. With live refresh or the cache off, it is a stream of heartbeats only. The stream ends, without a special event, at the latest when its token expires, and when the person's sign-in is ended: connect again with the token held now. Contract: https://github.com/krateo-platformops/snowplow/blob/main/go/snowplow/docs/howto-frontend-live-refresh-sse.md.
// @Description **Sign-in check**: a request with a token and no query at all asks whether the token still counts, and subscribes nothing. 401 with the cause SessionEnded (the sign-in was ended), TokenExpired, TokenInvalid or KeyNotPublished: it no longer does. 401 with the cause TokenMissing or TokenAudienceMismatch, or without a cause, is a fault of the caller or the configuration, or unknown: it says nothing about the person, so end no stream for it. 400 with `X-Snowplow-Refreshes-Cause: SubscriptionMissing`: the token and the sign-in are fine, as far as this pod has seen. Anything else, the 200 of an install with live refresh or the cache off included, means unknown. Contract: section 12 of the same guide.
// @Tags refreshes
// @ID refreshesGet
// @Security Bearer
// @Param  sub   query  string        false  "The coordinate array, JSON then base64 (standard or URL-safe), at most 512 KiB decoded and 512 entries; without it nothing is subscribed (400)"
// @Produce text/event-stream
// @Success 200 {string} string "The event stream"
// @Failure 400 {string} string "missing or malformed subscription, or no key the caller may arm (plain text)"
// @Header  400 {string} X-Snowplow-Refreshes-Cause "SubscriptionMissing when there is no subscription; absent on every other 400"
// @Failure 401 {object} response.Status "no valid token (Authorization header or session cookie), or the person's sign-in was ended; details.causes[0].reason says which"
// @Failure 413 {string} string "more bytes or entries than the two headers allow (plain text)"
// @Failure 503 {object} response.Status "authn's keys cannot be fetched, or snowplow cannot tell yet whether the sign-in still stands (then with Retry-After)"
// @Header  200,400,413 {integer} X-Snowplow-Refreshes-Max-Bytes "The most bytes of JSON one stream takes"
// @Header  200,400,413 {integer} X-Snowplow-Refreshes-Max-Entries "The most entries one stream takes"
// @Router /refreshes [get]
func Refreshes() http.HandlerFunc { return refreshes(context.WithDeadline) }

// The OpenAPI operation of POST /refreshes, which Refreshes serves too: a blank
// function carries it, so that it has an operation id of its own
// (call_openapi.go says why).
//
// @Summary Live-refresh stream (Server-Sent Events), with the subscription in the body
// @Description One multiplexed stream per browser tab. The client arms the widgets it shows by sending their coordinates (the class read from the /call answer's X-Snowplow-Refresh-Class, group, version, resource, namespace, name, page, perPage, extras, and optionally held, the X-Snowplow-Refresh-Digest it holds). snowplow derives each key under the caller's own identity, so a client cannot arm another user's key. The array is the JSON body, which has no URL length limit; everything else is as on GET /refreshes.
// @Description The stream sends `event: refresh` with `data: <key>` when the data behind an armed key changes (the key is the /call answer's X-Snowplow-Refresh-Key; the client then calls /call again), `: keepalive` comments as heartbeats, and `event: resync` before it ends a stream that fell behind. It carries no data and makes no Kubernetes API call. With live refresh or the cache off, it is a stream of heartbeats only. The stream ends, without a special event, at the latest when its token expires, and when the person's sign-in is ended: connect again with the token held now. Contract: https://github.com/krateo-platformops/snowplow/blob/main/go/snowplow/docs/howto-frontend-live-refresh-sse.md.
// @Tags refreshes
// @ID refreshesPost
// @Security Bearer
// @Accept json
// @Param  body  body   []subRequest  true  "The coordinate array, at most 512 KiB and 512 entries"
// @Produce text/event-stream
// @Success 200 {string} string "The event stream"
// @Failure 400 {string} string "missing or malformed subscription, or no key the caller may arm (plain text)"
// @Failure 401 {object} response.Status "no valid token (Authorization header or session cookie), or the person's sign-in was ended; details.causes[0].reason says which"
// @Failure 413 {string} string "more bytes or entries than the two headers allow (plain text)"
// @Failure 503 {object} response.Status "authn's keys cannot be fetched, or snowplow cannot tell yet whether the sign-in still stands (then with Retry-After)"
// @Header  200,400,413 {integer} X-Snowplow-Refreshes-Max-Bytes "The most bytes of JSON one stream takes"
// @Header  200,400,413 {integer} X-Snowplow-Refreshes-Max-Entries "The most entries one stream takes"
// @Router /refreshes [post]
func _() {}

// refreshes is Refreshes with the clock that ends a stream with its token (#1934,
// untilTokenExpires) as an argument: a test expires a stream once it is open.
func refreshes(deadline deadlineFunc) http.HandlerFunc {
	return func(wri http.ResponseWriter, req *http.Request) {
		log := xcontext.Logger(req.Context())

		// (0) #560 — count the ARRIVAL first, before every branch below.
		// The defect this answers is that an 18 KB `?sub=` URL is rejected by
		// the ingress with 431 and NEVER REACHES THIS LINE, so snowplow could
		// not distinguish "nobody subscribed" from "every subscriber was
		// refused upstream". Counting here — ahead of the cache-off branch and
		// ahead of validation — means an arrival is recorded even when snowplow
		// itself goes on to refuse it, which is exactly the distinction.
		// #1970 — a sign-in check is no arrival: nobody tried to subscribe.
		signInCheck := isSignInCheck(req)
		if !signInCheck {
			cache.BumpRefreshSubscribeArrived()
		}

		wri.Header().Set(RefreshesMaxBytesHeader, strconv.Itoa(refreshSubMaxBytes))
		wri.Header().Set(RefreshesMaxEntriesHeader, strconv.Itoa(refreshSubMaxEntries))

		// (0b) #1934 — RefreshAuth refused a token whose sign-in was already
		// ended; the stream watches for an end that comes later.
		signIn := &signInWatch{}

		// (0c) #1934 — and it ends, armed or idle, when its token does.
		ctx, release := untilTokenExpires(req.Context(), deadline)
		defer release()
		req = req.WithContext(ctx)

		// (1) Disabled / cache-off -> clean idle stream (transparent
		// fallback). No subscription validation, no apiserver touch; the
		// client gets heartbeats only and falls back to its own throttle.
		if !cache.RefreshSSEEnabled() {
			// #587 — an idle stream is a HEALTHY outcome, but it leaves
			// streams_open flat, which before this counter was
			// indistinguishable from the len(armed)==0 refusal below.
			cache.BumpRefreshIdleServedCacheOff()
			serveIdleSSE(wri, req, signIn)
			return
		}

		// (2) Identity is already on ctx (RefreshAuth). Defence in depth.
		ui, err := xcontext.UserInfo(req.Context())
		if err != nil {
			response.Unauthorized(wri, err)
			return
		}

		// (3) Validate + re-derive the requested key-set UNDER THIS subject.
		// #819: take the class signal BEFORE deriving, so a class move during
		// the derivation is re-checked at the first loop turn.
		classMoved := cache.IdentityClassesMayHaveMoved()
		armed, rotation, held, derr := validateSubscription(req)
		if signInCheck && derr != nil {
			// #1970 — the answer to the question, not a refused browser.
			cache.BumpRefreshSignInCheck()
			refuseSubscription(wri, derr)
			return
		}
		if derr != nil {
			// #560 — an arrival snowplow refused ITSELF: visible here and as a
			// 400 or 413, while a rejection upstream is visible only as arrivals
			// that never happen.
			cache.BumpRefreshSubscribeRejected()
			refuseSubscription(wri, derr)
			return
		}
		if len(armed) == 0 {
			// #68: distinguish a TRANSIENT empty (the post-redeploy warmup
			// window — informer/RBAC snapshot not yet synced, so
			// DeriveSubscriptionKey skips every coord) from a GENUINELY empty
			// one (warm, but all coords NotFound / RBAC-denied — the blessed
			// C64-1 honest-400). During warmup, serve the documented idle
			// stream (keepalives only; the browser stays connected and starts
			// delivering once warm) instead of a 400 the frontend must back off
			// from. The gate keys STRICTLY on warmup readiness
			// (refreshWarmupIncomplete = !IsPhase1Done || RBACGen==0), NOT on
			// the armed count or WHY coords were skipped — so a warm
			// all-NotFound/all-denied subscription still gets the correct 400
			// (the divert cannot mask "armed nothing valid" once warm).
			if refreshWarmupIncomplete() {
				// #587 — healthy: connected, and publishes start once warm.
				// Counted so it is not mistaken for the refusal below, which
				// produces the SAME arrived/rejected/streams_open reading.
				cache.BumpRefreshIdleServedWarmup()
				serveIdleSSE(wri, req, signIn)
				return
			}
			// #587 — THE MISSED REFUSAL. This is the blessed C64-1 honest-400:
			// warm, but nothing the requester asked for is cached or permitted
			// (on a userAccessFilter-backed page, #561, this is the expected
			// outcome). It is every bit as much a snowplow-side refusal as the
			// validateSubscription error above, and before this bump
			// subscribe_rejected_total read 0 while every subscriber was being
			// turned away. Measured on 057: six subscribes, all answered 400
			// here, left the counter at zero.
			cache.BumpRefreshSubscribeRejected()
			http.Error(wri, "no valid subscription keys", http.StatusBadRequest)
			return
		}

		// (4) SSE headers + a PER-WRITE deadline (#484, refreshWriteDeadlineNS)
		// in place of the 300s WriteTimeout (design §3.2, §6). Go 1.20+
		// ResponseController, supported on go 1.25.x (go.mod).
		rc := http.NewResponseController(wri)
		deadlineOK := true
		if err := rc.SetWriteDeadline(time.Now().Add(refreshWriteDeadline())); err != nil {
			// Some ResponseWriters (test recorders) don't support deadlines;
			// that's non-fatal — the stream still works, and the broadcaster's
			// stall rule still releases a wedged subscriber's backlog.
			deadlineOK = false
			log.Debug("refreshes: SetWriteDeadline unsupported; continuing",
				slog.String("subsystem", "cache"), redact.UpstreamErr(err))
		}
		// writeFrame writes one SSE frame under a fresh write deadline and
		// flushes it; false means the client is gone (or wedged past the
		// deadline) and the stream must end.
		writeFrame := func(frame string) bool {
			if deadlineOK {
				_ = rc.SetWriteDeadline(time.Now().Add(refreshWriteDeadline()))
			}
			if _, werr := io.WriteString(wri, frame); werr != nil {
				return false
			}
			if ferr := rc.Flush(); ferr != nil && !errors.Is(ferr, http.ErrNotSupported) {
				return false
			}
			return true
		}
		wri.Header().Set("Content-Type", "text/event-stream")
		wri.Header().Set("Cache-Control", "no-cache")
		wri.Header().Set("Connection", "keep-alive")
		wri.Header().Set("X-Accel-Buffering", "no") // disable proxy buffering
		wri.WriteHeader(http.StatusOK)
		// Track 2 (gzip) C-1: emit a `: connected` SSE comment BEFORE the
		// first flush so response headers commit at connect. Under the gzhttp
		// wrapper (middleware.Gzip) WriteHeader only saves the status and a
		// Flush with ZERO buffered body bytes returns without touching the
		// underlying writer (the ExceptContentTypes exclusion engages at the
		// FIRST body write). Without a body byte, an armed-but-quiet stream
		// would withhold headers up to the 20s heartbeat, stranding EventSource
		// in CONNECTING and tripping intermediary time-to-first-header
		// timeouts. A `:`-prefixed comment line is a non-empty write (→ the
		// content-type filter runs → startPlain → headers commit) yet is
		// invisible to EventSource clients per the spec — byte-neutral to the
		// consumer, unconditional so the fix holds with or without the wrapper.
		if !writeFrame(": connected\n\n") {
			// #587 — armed and headers committed, but the client vanished
			// before the first frame landed. Counted so this does not present
			// as the same "arrived, nothing happened" shape as a refusal.
			cache.BumpRefreshConnectWriteFailed()
			return
		}

		// (5) Subscribe + stream until the client disconnects.
		// #1062 — the stream is this user's: the stale-push ledger pairs a frame
		// written here only with this user's stale serves (cache.StaleSubject,
		// the same derivation the dispatchers' hit sites use).
		stream := cache.SubscribeRefreshStreamAs(cache.StaleSubject(ui.Username), armed)
		defer stream.Unsub()

		// #560 — the open-stream GAUGE, paired with its decrement so a
		// disconnect cannot leak it. This is the denominator that makes the arm
		// counter readable: widgets arming (arm_stamped_total climbing) while
		// streams_open sits at 0 means no subscription is reaching this process.
		cache.RefreshStreamOpened()
		defer cache.RefreshStreamClosed()

		log.Info("refreshes: subscribed",
			slog.String("subsystem", "cache"),
			slog.Int("armed_keys", len(armed)),
		)

		// #1324 — the arm catch-up: /refreshes keeps no replay, so a frame
		// published while this tab's key was not armed (between its /call and
		// this arm, or while the SPA re-opened its stream on a mount/unmount)
		// reached nobody. Every key whose `held` digest is not the digest of
		// what its /call would answer NOW for this identity, or whose cell is
		// gone, gets exactly one frame, at once. Checked AFTER subscribing, so
		// a change landing during the check is either seen here or published
		// to this stream.
		//
		// #1325 m1 — CatchUp is the arm's last step and runs on EVERY arm (an
		// empty behind list included): a key this arm already offered (the #710
		// owed emit, the #870 ledger arm, a publish since subscribe) is not
		// offered again, and CatchUp then closes the arm. One arm, at most one
		// frame per key.
		//
		// #1325 m3 — the check reads on the #101 arm ctx (informer-only), the
		// same derivation validateSubscription's arm reads use: the invariant
		// holds by construction if the gate it runs ever grows an objects.Get.
		// #1430 — it is the tracker's: built on that arm ctx, with the identity
		// digested once for the connection.
		cache.NoteRefreshArmHeld(len(held))
		// #1328 — seed what this tab is served from each gated key (read the
		// class first: an RBAC change after it moves the class again, and the
		// classMoved turn below re-checks).
		rotation.ArmGated()
		behind := rotation.Behind(held)
		if stream.CatchUp != nil {
			stream.CatchUp(behind)
		}

		// #819: only a connection with an identity-bound key can rotate, or
		// (#1328) with a gated key whose served view an RBAC change can move;
		// a nil channel never fires.
		if !rotation.Tracking() {
			classMoved = nil
		}

		heartbeat := time.NewTicker(refreshHeartbeatInterval)
		defer heartbeat.Stop()
		if signIn.ended(req.Context()) { // an end between RefreshAuth and here
			return
		}
		for {
			// The end of the token or of the sign-in, then a force-resync, win over
			// queued keys. The resync's backlog was released, so the stream must
			// end now for the SPA to re-validate.
			if req.Context().Err() != nil {
				return // client gone, or the token expired
			}
			select {
			case <-signIn.moved:
				if signIn.ended(req.Context()) {
					return
				}
			default:
			}
			select {
			case <-stream.Resync:
				writeResyncFrame(writeFrame, stream)
				return
			default:
			}
			select {
			case <-req.Context().Done():
				return // client gone, or the token expired
			case <-signIn.moved:
				continue // checked at the top of the loop
			case <-stream.Resync:
				writeResyncFrame(writeFrame, stream)
				return
			case k, ok := <-stream.Keys:
				if !ok {
					// Hub closed the channel (disabled mid-stream) — degrade
					// to idle; the client falls back to its throttle.
					return
				}
				if !writeRefreshFrame(writeFrame, stream, k) {
					return // client write failed or exceeded the deadline — disconnect
				}
				// #1328 — the tab's refetch reads at least the view served now.
				rotation.NoteFrameWritten(k)
			case <-classMoved:
				// #819: an RBAC publish or the #682 epoch may have moved this
				// identity's class. Re-acquire first (coalesced: notes during the
				// check fold into one more turn), then announce every armed key
				// minted under another class — once — on its OLD key, so the tab
				// refetches and re-arms under the key its cell now lives at.
				classMoved = cache.IdentityClassesMayHaveMoved()
				if rotated := rotation.Rotated(); len(rotated) > 0 {
					stream.Rotated(rotated)
				}
				// #1328 — a gated key folds no class and never rotates, but what
				// THIS identity is served from it can move with the class: one
				// frame per gated key whose served view is not the tab's.
				if moved := rotation.GatedMoved(); len(moved) > 0 && stream.GatedMoved != nil {
					stream.GatedMoved(moved)
				}
			case <-heartbeat.C:
				if !writeFrame(": keepalive\n\n") {
					return
				}
			}
		}
	}
}

// refreshWarmupIncomplete reports whether the pod is still in its post-(re)deploy
// warmup window — the ~4-min span where the informer/RBAC substrate is not yet
// synced, so DeriveSubscriptionKey legitimately skips every coord (#68). It is
// the disjunction of the two readiness gates already used elsewhere:
//   - !cache.IsPhase1Done() — the Tag-B startup warmup gate (the /readyz signal,
//     phase1.go); false until the prewarm walk completes.
//   - cache.RBACGen() == 0 — no RBAC snapshot published yet (rbac_snapshot.go);
//     EvaluateRBAC fails closed until the first publish, so every identity-bound
//     coord derives the empty/denied key pre-publish.
//
// BOTH disjuncts are required: phase1 can complete while the RBAC snapshot is
// momentarily unpublished (and vice-versa) — either alone leaves
// DeriveSubscriptionKey unable to produce a real armed key.
//
// It deliberately does NOT consult the armed count or the skip reason — so a
// WARM pod (both gates satisfied) with a genuinely-empty/all-denied
// subscription still falls through to the honest 400 (C64-1), not the idle
// stream. The divert is STRICTLY warmup-gated by construction.
func refreshWarmupIncomplete() bool {
	return !cache.IsPhase1Done() || cache.RBACGen() == 0
}

// serveIdleSSE serves a heartbeat-only SSE stream for the disabled / cache-off
// path (transparent fallback). It opens the stream, defeats the write
// deadline, and emits only `: keepalive` comment frames until the client
// disconnects. Never emits a refresh event (there is no broadcaster).
func serveIdleSSE(wri http.ResponseWriter, req *http.Request, signIn *signInWatch) {
	rc := http.NewResponseController(wri)
	// #484: the same per-write deadline as the armed path (re-armed before
	// every write), so a wedged client cannot park this goroutine forever.
	deadlineOK := rc.SetWriteDeadline(time.Now().Add(refreshWriteDeadline())) == nil
	wri.Header().Set("Content-Type", "text/event-stream")
	wri.Header().Set("Cache-Control", "no-cache")
	wri.Header().Set("Connection", "keep-alive")
	wri.Header().Set("X-Accel-Buffering", "no")
	wri.WriteHeader(http.StatusOK)
	// Track 2 (gzip) C-1: emit a `: connected` SSE comment BEFORE the first
	// flush so headers commit at connect under the gzhttp wrapper. This idle
	// path is the more critical of the two sites — serveIdleSSE serves the
	// disabled/cache-off fallback AND the #68 warmup window, both of which
	// idle indefinitely with no event, so without the preamble headers would
	// never commit until the first 20s heartbeat. See the armed-path comment
	// in Refreshes for the full mechanism (gzhttp WriteHeader saves status,
	// zero-byte Flush is a no-op; a comment byte forces startPlain).
	fmt.Fprint(wri, ": connected\n\n")
	_ = rc.Flush()

	heartbeat := time.NewTicker(refreshHeartbeatInterval)
	defer heartbeat.Stop()
	if signIn.ended(req.Context()) {
		return
	}
	for {
		select {
		case <-req.Context().Done():
			return
		case <-signIn.moved:
			if signIn.ended(req.Context()) {
				return
			}
		case <-heartbeat.C:
			if deadlineOK {
				_ = rc.SetWriteDeadline(time.Now().Add(refreshWriteDeadline()))
			}
			if _, err := fmt.Fprint(wri, ": keepalive\n\n"); err != nil {
				return
			}
			_ = rc.Flush()
		}
	}
}

// validateSubscription decodes the ?sub= base64-JSON coordinate array and
// re-derives each key UNDER the request's authenticated identity (the
// connection ctx), returning the validated armed-key set. A coordinate that
// fails derivation (foreign identity / unknown class / cache-off) is silently
// skipped (fail-closed) — only keys the connection's OWN identity legitimately
// produces are armed (design §5.2). Returns an error only on a malformed or
// oversized ?sub= payload (a client protocol error), never on a per-entry
// derivation failure.
// readSubscriptionPayload returns the subscription coordinate array as JSON
// bytes, from whichever transport carried it — #560.
//
// WHY THERE ARE TWO. The GET form puts the whole set in `?sub=` as base64, so
// the URL grows ~361 encoded bytes per widget. A 50-widget page produces an
// 18,098-character URL and the INGRESS answers 431 before the request reaches
// this process: live refresh is structurally dead above ~22 widgets on an 8 KiB
// request-line limit, and snowplow never even sees the attempt. Raising that
// limit is not a fix — it moves the cliff, and a denser page re-breaks it
// silently.
//
// The POST form carries the same array in the BODY, which has no request-line
// limit and needs no base64 (so the 1.33x encoding inflation disappears too).
// This is available with no client transport change because the frontend opens
// the stream with `fetch` + ReadableStream, not EventSource (refreshSse.ts:16-22,
// :521, :565) — the comment at the top of this file still says "EventSource",
// which is stale and has already misled one probe of this very defect.
//
// GET IS KEPT, BYTE-IDENTICAL. Both transports are accepted so the server can
// land ahead of the client and roll back independently: nothing about the GET
// path changes, and a frontend that never switches keeps working exactly as it
// does today (it just keeps hitting the ingress cliff on dense pages).
//
// NOT A NEW ENDPOINT, and not an exposure change. Same path, same semantics,
// same per-widget coordinate set, same auth (middleware.RefreshAuth), still ZERO
// apiserver reads. The stream is read-only — it carries l1Keys, never bodies —
// so there is nothing for a cross-site POST to mutate, and a cross-origin JSON
// POST requires a CORS preflight, which the equivalent cross-origin GET does
// not. If anything this form is the harder one to reach.
func readSubscriptionPayload(req *http.Request) ([]byte, error) {
	if req.Method == http.MethodPost {
		// Read at most the cap + 1 byte, so an oversized body is REFUSED rather
		// than silently truncated into a valid-looking shorter subscription —
		// a truncated set would arm some widgets and quietly drop the rest,
		// which is the failure mode the frontend's own MAX_SUB_BYTES cap already
		// produces and warns about.
		body, err := io.ReadAll(io.LimitReader(req.Body, refreshSubMaxBytes+1))
		if err != nil {
			return nil, fmt.Errorf("cannot read subscription body: %w", err)
		}
		if len(body) == 0 {
			return nil, fmt.Errorf("empty subscription body")
		}
		if len(body) > refreshSubMaxBytes {
			return nil, fmt.Errorf("%w: more than %d bytes", errSubscriptionTooLarge, refreshSubMaxBytes)
		}
		return body, nil
	}

	raw := req.URL.Query().Get("sub")
	if raw == "" {
		return nil, errSubscriptionMissing
	}
	decoded, err := base64.StdEncoding.DecodeString(raw)
	if err != nil {
		// Tolerate URL-safe base64 too (query-encoded URLs).
		decoded, err = base64.RawURLEncoding.DecodeString(raw)
		if err != nil {
			return nil, fmt.Errorf("invalid 'sub' encoding: not base64")
		}
	}
	if len(decoded) > refreshSubMaxBytes {
		return nil, fmt.Errorf("%w: more than %d bytes", errSubscriptionTooLarge, refreshSubMaxBytes)
	}
	return decoded, nil
}

// decodeSubscription reads the coordinate array entry by entry and stops at the
// first one over the limit: a payload of empty entries would otherwise become
// hundreds of times that many in memory before anybody counts them.
func decodeSubscription(payload []byte) ([]subRequest, error) {
	malformed := errors.New("invalid 'sub' payload: not a JSON coordinate array")
	dec := json.NewDecoder(bytes.NewReader(payload))
	if first, err := dec.Token(); err != nil || first != json.Delim('[') {
		return nil, malformed
	}
	var reqs []subRequest
	for dec.More() {
		if len(reqs) == refreshSubMaxEntries {
			return nil, fmt.Errorf("%w: more than %d entries", errSubscriptionTooLarge, refreshSubMaxEntries)
		}
		var s subRequest
		if err := dec.Decode(&s); err != nil {
			return nil, malformed
		}
		reqs = append(reqs, s)
	}
	if _, err := dec.Token(); err != nil { // the closing bracket
		return nil, malformed
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) { // and nothing after it
		return nil, malformed
	}
	if len(reqs) == 0 {
		return nil, errors.New("'sub' payload is an empty array")
	}
	return reqs, nil
}

// refuseSubscription answers with derr's text: 413 for one over a limit, else
// 400, which names the cause when there is no subscription at all (#1970).
func refuseSubscription(wri http.ResponseWriter, derr error) {
	status := http.StatusBadRequest
	switch {
	case errors.Is(derr, errSubscriptionTooLarge):
		status = http.StatusRequestEntityTooLarge
	case errors.Is(derr, errSubscriptionMissing):
		wri.Header().Set(RefreshesCauseHeader, CauseSubscriptionMissing)
	}
	http.Error(wri, derr.Error(), status)
}

// validateSubscription (see the comment above readSubscriptionPayload) also
// returns, since #819, the rotation tracker holding the class each
// identity-bound armed key was derived under.
// refreshArmCtx is the ctx of every /refreshes arm-time read (#101): the
// request's, marked informer-only, so no arm read can reach the apiserver
// fall-through (the route carries UserInfo but no UserConfig). The key
// derivation (validateSubscription) and the #1324 catch-up check
// (BehindKeys) both read on it (#1325 m3).
func refreshArmCtx(req *http.Request) context.Context {
	return cache.WithInformerOnlyReads(req.Context())
}

func validateSubscription(req *http.Request) (map[string]struct{}, *dispatchers.SubscriptionRotationTracker, map[string]dispatchers.HeldDigests, error) {
	decoded, err := readSubscriptionPayload(req)
	if err != nil {
		return nil, nil, nil, err
	}

	reqs, err := decodeSubscription(decoded)
	if err != nil {
		return nil, nil, nil, err
	}

	// #101: the /refreshes arming reads MUST be informer-only. The route is
	// authed by middleware.RefreshAuth (UserInfo but DELIBERATELY no UserConfig),
	// so subscriptionKeyExtras's per-coord objects.Get cannot reach the apiserver
	// fall-through without dying at the endpoint read (378-error storm). The
	// marker makes an informer GET-miss a quiet NotFound-shaped skip instead.
	armCtx := refreshArmCtx(req)

	rotation := dispatchers.NewSubscriptionRotationTracker(armCtx)
	armed := make(map[string]struct{}, len(reqs))
	// #1324 — the digests the tab holds, per armed key (only non-empty ones).
	held := map[string]dispatchers.HeldDigests{}
	var skippedInformerMiss, skippedOther int
	for _, s := range reqs {
		key, ok, reason := rotation.Derive(armCtx, dispatchers.SubscriptionCoordinates{
			Class:     s.Class,
			Group:     s.Group,
			Version:   s.Version,
			Resource:  s.Resource,
			Namespace: s.Namespace,
			Name:      s.Name,
			PerPage:   s.PerPage,
			Page:      s.Page,
			Extras:    s.Extras,
		})
		if !ok {
			// fail-closed: skip keys this identity can't produce.
			switch reason {
			case dispatchers.SubscriptionSkipInformerMiss:
				skippedInformerMiss++
			default:
				skippedOther++
			}
			continue
		}
		armed[key] = struct{}{}
		if s.Held != "" { // absent or "" — no catch-up for this coordinate
			h := held[key]
			h.Class = s.Class
			h.Digests = append(h.Digests, s.Held)
			held[key] = h
		}
	}

	// #101 ARM condition: per-subscription INFO summary REPLACING the per-coord
	// ERROR storm. ONE line per /refreshes connection with the armed count and
	// the skip breakdown — so a "did admin's dashboard arm?" question is
	// answerable from a single grep, and the informer-miss coords (the transient
	// post-storm state) are visible as a count, not 378 ERROR lines. INFO, not
	// ERROR: an informer-miss skip is expected/self-healing, not a fault.
	xcontext.Logger(req.Context()).Info("refreshes.subscription.summary",
		slog.String("subsystem", "cache"),
		slog.Int("requested", len(reqs)),
		slog.Int("armed", len(armed)),
		slog.Int("skipped_informer_miss", skippedInformerMiss),
		slog.Int("skipped_other", skippedOther),
	)
	return armed, rotation, held, nil
}

// writeRefreshFrame writes k's refresh frame and, only when the write
// SUCCEEDED, tells the store-swap push ledger (#870 C2): a written frame is the
// latest point the server can observe; an offer, or a failed write, is not one.
func writeRefreshFrame(writeFrame func(string) bool, stream cache.RefreshStream, k string) bool {
	if !writeFrame("event: refresh\ndata: " + k + "\n\n") {
		return false
	}
	stream.Wrote(k)
	return true
}

// writeResyncFrame writes the resync frame and, only when the write
// SUCCEEDED, tells the ledger: the SPA re-reads every armed key, so the
// stream's refreshed entries close as pushed_resync. A failed write closes
// nothing (#870 C2).
func writeResyncFrame(writeFrame func(string) bool, stream cache.RefreshStream) {
	if writeFrame(refreshResyncFrame) {
		stream.WroteResync()
	}
}
