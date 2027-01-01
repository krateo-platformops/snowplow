// demand_revalidate.go — #547 item 2: revalidate a KNOWN-STALE identity-bound
// cell on demand, under the requester.
//
// A customer hit on a known-stale cell (its latest dirty mark ended without an
// accepted re-Put — cache/known_stale.go) still SERVES the cell: zero cold
// navigations. After the body is written, the handler hands the request to
// revalidateKnownStale, which claims the key's single revalidation slot for the
// stale generation (key, t0) and re-runs THIS handler's cold path on a detached
// copy of the request:
//
//   - IDENTITY AND CREDENTIAL: the requester's. The copy keeps every value of the
//     request ctx (identity, its own UserConfig endpoint) — exactly what the
//     customer's cold read uses, which is the read known to work where the
//     background refresh fails (#547 trace row 7). The requester derived THIS key,
//     so their resolve is a valid body for it, and it becomes the cell's
//     representative (the #444 re-pick with repSourceHitter = the requester): the
//     cold path's Put records cacheInputs, which carry the requester.
//   - DETACHED AND BOUNDED: context.WithoutCancel (the response is already
//     written and the request may end), under DemandRevalidationDeadline — the
//     server's own write deadline, the longest any customer resolve may run. It
//     runs on its own goroutine and never blocks the response.
//   - TERMINAL: the cold path's own generation-guarded PutIfGen, which reports
//     its outcome to the revalidation's sink; an accepted write ends the
//     known-stale state and settles the revalidation (#884, owner ruling F5:
//     known-stale means the last refresh FAILED). If the data moved during the
//     resolve, the cell stays an ordinary open window the refresher replaces;
//     otherwise the window closes (a dirty→fresh sample). The cold path's
//     publishIfSubscribed announces the write over SSE.
//   - FAILURE (owner ruling 1): no Put → the slot is released, the cell stays
//     resident, served and counted; the next read or change retries. Never an
//     eviction.
//   - ABSORBED READ (#740): a read that finds the slot held earns the attempt
//     in flight ONE rerun if it settles still known-stale with no accepted Put
//     (it may have read its inputs before the state that reader needs; #884: an
//     accepted Put never reruns). The slot stays claimed across
//     the rerun; with no absorbed read the first settle releases it.
//   - SUPPRESSED (team ruling (b)): a key suppressed because no refresh can
//     replace its cell (an unsupported kind, an external-TTL cell, #1262) is NOT
//     revalidated, and the skip is counted (ClaimDemandRevalidation).
//   - ENDED SIGN-IN (#1934): the attempt re-enters the handler BEHIND the auth
//     middleware, with a request kept from earlier, so the question the
//     middleware asks is asked again before every attempt. When the person's
//     sign-in was ended, nothing runs, the kept request and its credential are
//     dropped, and no retry is scheduled on it. The cell is then repaired by the
//     next viewer's own request: one refresh frame asks the tabs that still view
//     the cell to read it again, and that read, a hit on a known-stale cell,
//     starts a revalidation under ITS requester. The refresher's own retries are a
//     chain of their own and go on meanwhile (cache/stale_retry.go).
//   - ASKED FOR (cache/failed_renewal.go): when the refresher's own retry has failed
//     and no person has tried, one refresh frame asks the tabs that view the cell to
//     read it. An attempt that fails is noted: once both have failed, the answer
//     says that it may be old.
//
// The re-entered handler skips both L1 lookups (it must resolve, not hit), the
// customer-in-flight mark (no customer is waiting on it) and the live-caller
// observation (the real request already made it); its per-call record carries
// l1_hit="revalidate".
package dispatchers

import (
	"context"
	"log/slog"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/pagebudget"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"github.com/krateo-platformops/snowplow/internal/slowcall"
	"github.com/krateo-platformops/snowplow/internal/workclass"
)

// isDemandRevalidation reports whether req is a #547 demand revalidation.
func isDemandRevalidation(req *http.Request) bool {
	_, ok := cache.DemandRevalidationFromContext(req.Context())
	return ok
}

// revalidateKnownStale starts the single demand revalidation of key when key is
// known-stale and none is in flight. h is the handler that served the hit; req
// the customer request. Never blocks.
func revalidateKnownStale(h http.Handler, req *http.Request, key string) {
	if key == "" || isDemandRevalidation(req) || cache.Inert(req.Context()) {
		return
	}
	t0, reason, ok := cache.KnownStale(key)
	if !ok {
		return
	}
	if !cache.ClaimDemandRevalidation(key, t0) {
		// Absorbed into the attempt in flight (or skipped as suppressed): the
		// newest same-key request becomes the template its rerun and any
		// viewer-gated retry run (#740 Q3).
		if _, held := cache.DemandSlotDone(key); held {
			setDemandTemplate(key, req)
		}
		return
	}
	tpl := setDemandTemplate(key, req)
	demandRevalidationsRunning.Add(1)
	go func() {
		defer demandRevalidationsRunning.Add(-1)
		// #871 — measurement only: detached work no user waits on. The
		// goroutine was started by a customer dispatch and inherited its
		// label; it is fill_bg (each attempt's re-entered ServeHTTP counts
		// the unit).
		_, endWork := workclass.Continue(context.Background(), workclass.FillBG)
		defer endWork()
		res := runDemandRevalidation(h, tpl, key, t0, reason)
		demandAfterSettle(h, key, reason, res)
	}()
}

// demandRevalidationsRunning counts the goroutines that revalidateKnownStale has started and
// that have not returned. Such a goroutine outlives its slot (cache.DemandRevalidationsInFlight):
// it opens the retries after that. Only tests read it, to take nothing down under one.
var demandRevalidationsRunning atomic.Int64

// demandRun is one demand revalidation's final settle and its last attempt's
// duration.
type demandRun struct {
	cache.DemandSettle
	dur time.Duration
	// tpl is the request the last attempt was for.
	tpl *demandTemplate
	// ended (#1934): nothing ran, because the sign-in of tpl's person was
	// ended; tpl has been dropped.
	ended bool
}

// runDemandRevalidation runs key's demand revalidation on its claimed slot: one
// attempt, then — #740 — one more for each read absorbed into the attempt in
// flight while the cell is still known-stale (the slot stays claimed across
// them). Driven by reads: with no absorbed read the first settle releases the
// slot. Each attempt runs the NEWEST same-key request (Q3), unless that
// person's sign-in was ended since (#1934): the attempt then settles unrun.
func runDemandRevalidation(h http.Handler, tpl *demandTemplate, key string, t0 time.Time, reason string) demandRun {
	for {
		start := time.Now()
		cur := currentDemandTemplate(key, tpl)
		ended := api.CheckRequestSignIn(cur.req.Context()) != nil
		var s cache.DemandSettle
		if ended {
			demandTemplates.CompareAndDelete(key, cur) // a newer request stays
			_, settle := cache.BeginDemandRevalidation(cur.req.Context(), key, t0)
			s = settle()
		} else {
			s = demandRevalidateOnce(h, cur.req, key, t0, reason)
		}
		if !s.Rerun {
			if !ended && !s.Fresh && !s.Refused {
				cache.NotePersonsRenewalFailed(key, t0)
			}
			return demandRun{DemandSettle: s, dur: time.Since(start), tpl: cur, ended: ended}
		}
	}
}

// demandAfterSettle opens or joins key's viewer-gated chain when its demand
// revalidation settled still known-stale (#740): refused ⇒ transient, anything
// else ⇒ genuine (Q4); a suppressed key opens no chain. Otherwise it drops the
// request template, unless a chain of its own still holds it. A revalidation that did not
// run because the sign-in was ended (#1934) opens no chain: it asks the cell's
// viewers to read it again.
func demandAfterSettle(h http.Handler, key, reason string, res demandRun) {
	if res.ended {
		askViewersToReadAgain(key)
		return
	}
	if stale, resident := cache.KnownStaleRetryState(key); !res.Fresh && stale && resident {
		kind := cache.StaleRetryGenuine
		if res.Refused {
			kind = cache.StaleRetryTransient
		}
		// #1934 — the chain retries this request: a chain that ended meanwhile
		// may have released it (demandRetrySpec's Release is by key).
		demandTemplates.LoadOrStore(key, res.tpl)
		cache.StaleRetryFailed(key, kind, res.dur, demandRetrySpec(h, key, reason))
		return
	}
	if !cache.StaleRetryHolds(key, cache.StaleRetryDemand) { // only a chain of ours drops the template itself
		demandTemplates.Delete(key)
	}
}

// demandRetrySpec is key's viewer-gated chain on the demand slot. Each attempt
// claims the slot and runs the newest template; if an attempt is already in
// flight it waits for that one (it was absorbed, so that attempt reruns). With
// no template left (abandoned, then nobody read the cell again) there is
// nothing to retry under: the chain ends, and the next read starts over.
func demandRetrySpec(h http.Handler, key, reason string) cache.StaleRetrySpec {
	return cache.StaleRetrySpec{
		Source: cache.StaleRetryDemand,
		Attempt: func(ctx context.Context) cache.StaleRetryOutcome {
			t0, _, ok := cache.KnownStale(key)
			tpl := loadDemandTemplate(key)
			if !ok || tpl == nil {
				return cache.StaleRetryFresh
			}
			if !cache.ClaimDemandRevalidation(key, t0) {
				if done, held := cache.DemandSlotDone(key); held {
					ctx, cancel := context.WithTimeout(ctx, cache.DemandRevalidationDeadline())
					defer cancel()
					select {
					case <-done:
					case <-ctx.Done():
					}
				}
				if stale, _ := cache.KnownStaleRetryState(key); stale {
					return cache.StaleRetryGenuine
				}
				return cache.StaleRetryFresh
			}
			res := runDemandRevalidation(h, tpl, key, t0, reason)
			switch {
			case res.ended:
				// #1934 — the chain ends here (StillStale: no template left),
				// unless a newer request has already brought its own.
				askViewersToReadAgain(key)
				return cache.StaleRetryGenuine
			case res.Fresh:
				return cache.StaleRetryFresh
			case res.Refused:
				return cache.StaleRetryTransient
			}
			return cache.StaleRetryGenuine
		},
		Dependents: func() []string { return []string{key} },
		StillStale: func() (bool, bool) {
			stale, resident := cache.KnownStaleRetryState(key)
			return stale && loadDemandTemplate(key) != nil, resident
		},
		Release: func() { demandTemplates.Delete(key) },
	}
}

// demandTemplate is the newest same-key request a demand revalidation of key
// runs (#740 Q3): a detached clone (the response it belonged to is long
// written), replaced on each claim and absorbed read, dropped when the slot is
// released with no chain left or when the chain stops holding it. Same key only
// by construction: the map is keyed by the cell's L1 key, which folds the
// identity inputs. An expired credential in it surfaces as a genuine failure;
// it is never minted or extended — the next read replaces it.
//
// It is immutable: a newer request is a new template, so dropping one
// (CompareAndDelete, #1934) never drops a request that arrived meanwhile.
type demandTemplate struct {
	req *http.Request
}

var demandTemplates sync.Map // L1 key → *demandTemplate

func setDemandTemplate(key string, req *http.Request) *demandTemplate {
	// #1054 — the clone outlives the request it copies: its attempts' time is
	// not that request's slow-call record. #1115 — nor is it under that
	// request's page budget.
	clone := req.Clone(slowcall.Detach(pagebudget.Detach(req.Context())))
	clone.Header.Del("Cache-Control") // it renews the stored answer, for everybody: live
	t := &demandTemplate{req: clone}
	demandTemplates.Store(key, t)
	return t
}

// askViewersToReadAgain sends one refresh frame for key to the tabs that view
// it (#1934). The cell has NOT changed: it is known-stale, and the request that
// would have repaired it is gone. A tab's read of it serves the cell and starts
// a revalidation under that tab's own person. With nobody viewing it, the next
// read does the same. It cannot repeat by itself: each frame follows a dropped
// request, and a person whose sign-in was ended has no open stream to answer it.
func askViewersToReadAgain(key string) {
	if cache.HasRefreshSubscriber(key) {
		cache.PublishRefresh(key)
	}
}

func loadDemandTemplate(key string) *demandTemplate {
	v, ok := demandTemplates.Load(key)
	if !ok {
		return nil
	}
	return v.(*demandTemplate)
}

// currentDemandTemplate is the newest request for key: the shared template if
// one is registered, else own's.
func currentDemandTemplate(key string, own *demandTemplate) *demandTemplate {
	if t := loadDemandTemplate(key); t != nil {
		return t
	}
	return own
}

// demandRevalidateOnce runs one demand revalidation attempt of key on a
// detached, bounded copy of req and settles it (#740: the settle reports a
// rerun and a refused Put).
func demandRevalidateOnce(h http.Handler, req *http.Request, key string, t0 time.Time, reason string) (s cache.DemandSettle) {
	// #710 PR-2b — a customer started it and is looking at the stale body: its
	// content and nested fills bypass like a debt's (top priority, never queued
	// behind background work), ahead of any origin rule. #740 — stamped on EVERY
	// attempt, the absorbed-read reruns included.
	ctx, cancel := context.WithTimeout(cache.WithCustomerTriggeredRefresh(pagebudget.Detach(req.Context())), cache.DemandRevalidationDeadline())
	defer cancel()
	// #871 — measurement only: the template is a customer request and carries
	// its label; the attempt is fill_bg. The re-entered ServeHTTP labels its
	// goroutine from this ctx and restores it to this ctx's labels on return.
	ctx = workclass.Label(ctx, workclass.FillBG)
	ctx, settle := cache.BeginDemandRevalidation(ctx, key, t0)
	defer func() {
		if p := recover(); p != nil {
			xcontext.Logger(ctx).ErrorContext(ctx, "demand revalidation panicked; cell stays known-stale",
				slog.String("subsystem", "cache"),
				slog.String("key_hash", key),
				slog.Any("panic", p),
			)
		}
		s = settle()
		xcontext.Logger(ctx).Debug("demand revalidation settled",
			slog.String("subsystem", "cache"),
			slog.String("key_hash", key),
			slog.String("known_stale_reason", reason),
			slog.Bool("fresh", s.Fresh),
			slog.Bool("rerun", s.Rerun),
		)
	}()
	h.ServeHTTP(&discardResponseWriter{}, req.Clone(ctx))
	return s
}

// discardResponseWriter swallows the re-entered handler's response: the
// customer already has theirs.
type discardResponseWriter struct{ h http.Header }

func (w *discardResponseWriter) Header() http.Header {
	if w.h == nil {
		w.h = http.Header{}
	}
	return w.h
}
func (w *discardResponseWriter) Write(b []byte) (int, error) { return len(b), nil }
func (w *discardResponseWriter) WriteHeader(int)             {}
