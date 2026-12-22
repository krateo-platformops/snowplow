//go:build paired1884

// paired_lane_1884_test.go — #1884: sign-ins on a full store, through the REAL
// first-login lane with its production admission, the real seed primitives, store
// and widgetsHandler. The same file compiles on the base. Only the resolve itself
// is a stub (its cost is not the subject).
//
// People who used the store before (OLD) read their landing page; other readers
// fill the store past its bound; then new people sign in one after the other,
// their page is asked for once the lane is done with them, and after each of them
// one OLD person comes back. One JSON line: sign-ins refused or handed back
// incomplete, cold share of the new people's landing pages and of the returning
// people's.
package dispatchers

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

func TestPairedLane1884(t *testing.T) {
	const nOld, nNew, bound = 20, 60, 600
	t.Setenv("RESOLVED_CACHE_MAX_ENTRIES", fmt.Sprint(bound))
	var users []string
	for i := 0; i < nOld; i++ {
		users = append(users, fmt.Sprintf("old%d", i))
	}
	for i := 0; i < nNew; i++ {
		users = append(users, fmt.Sprintf("new%d", i))
	}
	env := l1646Setup(t, users...)
	// The harness's lane admits everybody; this one has the production admission.
	env.lane.ready = func() bool { return false }
	lctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	env.lane = newFirstLoginLane(lctx, env.deps)
	env.lane.ready = func() bool { return true }
	cache.RegisterFirstLoginHook(env.lane.onFirstLogin)

	visit := func(user string) (cold int) {
		ctx := l262CustomerCtx(user, []string{l262Group})
		for _, e := range env.landing {
			rec := l1646Serve(env, ctx, e)
			if rec.Code != 200 {
				t.Fatalf("%s: %d %s", user, rec.Code, rec.Body.String())
			}
			if rec.Header().Get(ServeOutcomeHeader) == serveOutcomeNames[serveOutcomeCold] {
				cold++
			}
		}
		return cold
	}
	fill := func(n int, tag string) {
		_, h := l1646Key(t, l262CustomerCtx("old0", []string{l262Group}), env.landing[0])
		for i := 0; i < n; i++ {
			putFixture(h, fmt.Sprintf("%s-%d", tag, i), &cache.ResolvedEntry{RawJSON: []byte("{}")})
		}
	}
	fill(bound, "read-before-everybody")
	for i := 0; i < nOld; i++ {
		visit(fmt.Sprintf("old%d", i))
	}

	var newCold, oldCold, oldAsked int
	for i := 0; i < nNew; i++ {
		done := func() uint64 { return laneCompleted.Load() + laneRejected.Load() + laneHandedBack.Load() }
		before := done()
		l1646Login(t, env, fmt.Sprintf("new%d", i))
		l1646WaitFor(t, "the lane to be done with the sign-in", func() bool { return done() > before })
		newCold += visit(fmt.Sprintf("new%d", i))
		oldCold += visit(fmt.Sprintf("old%d", i%nOld))
		oldAsked += len(env.landing)
	}
	b, _ := json.Marshal(map[string]any{
		"logins": nNew, "logins_refused": laneRejected.Load(), "logins_handed_back": laneHandedBack.Load(), "landing_cells": len(env.landing),
		"new_cold_share":       float64(newCold) / float64(nNew*len(env.landing)),
		"returning_cold_share": float64(oldCold) / float64(oldAsked),
	})
	fmt.Printf("P1884LANE %s\n", b)
}
