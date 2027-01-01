//go:build unit

package api

// caller_left_stage_test.go: a caller that leaves while a stage's call is out. The
// stage's failure site writes one DEBUG line (client_canceled) and no failure line,
// while a page budget that ran out is still the ERROR it was. On a request that
// several readers wait for, the one that leaves changes nothing for the others. A
// failure of the rule starts with "RED:".

import (
	"context"
	"log/slog"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/jwtutil"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"github.com/krateo-platformops/snowplow/internal/pagebudget"
	"k8s.io/client-go/rest"
)

func TestCallerLeft_AStageIsNoFailure(t *testing.T) {
	for _, c := range []struct {
		name   string
		left   time.Duration // what is left of the page's budget
		leaves bool
	}{
		{"the caller leaves", pagebudget.PageMaxGoal, true},
		{"CONTROL: the budget runs out", 1500 * time.Millisecond, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			credhttp.ResetRetryReserveForTest()
			arrived := make(chan struct{}, 4)
			srv := newX1106Srv(t, false, func(_ http.ResponseWriter, r *http.Request) {
				arrived <- struct{}{}
				<-r.Context().Done()
			})
			defer srv.srv.CloseClientConnections()
			x1106Env(t, "", map[string]map[string]string{x1106Ref: x1106Secret(srv.srv.URL)})

			rec := &c1705Log{}
			ctx := xcontext.BuildContext(context.Background(),
				xcontext.WithUserInfo(jwtutil.UserInfo{Username: x1106User, Groups: []string{"tenants"}}),
				xcontext.WithLogger(slog.New(rec)))
			ctx, sink := cache.WithStageErrorSink(ctx)
			ctx = pagebudget.WithCustomer(ctx, time.Now().Add(c.left-pagebudget.PageMaxGoal))
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			done := make(chan struct{})
			go func() {
				defer close(done)
				ResolveWithFailure(ctx, ResolveOptions{
					RC:                  &rest.Config{Host: "http://127.0.0.1:1"},
					AuthnNS:             x1106NS,
					Items:               []*templates.API{x1106Stage("feed", http.MethodGet, "/caller-left")},
					RESTActionNamespace: x1106NS,
					RESTActionName:      "ra-caller-left",
				})
			}()
			select {
			case <-arrived:
			case <-time.After(10 * time.Second):
				t.Fatal("SETUP: the stage's call never reached the service")
			}
			if c.leaves {
				cancel()
			}
			select {
			case <-done:
			case <-time.After(20 * time.Second):
				t.Fatal("RED: the resolve did not end")
			}

			rec.mu.Lock()
			lines := slices.Clone(rec.lines)
			rec.mu.Unlock()
			var failures, errorLines []string
			for _, l := range lines {
				if strings.Contains(l, "api call response failure") {
					failures = append(failures, l)
				}
				if strings.HasPrefix(l, "ERROR") {
					errorLines = append(errorLines, l)
				}
			}
			if sink.Count() != 1 {
				t.Errorf("RED: %d stage errors: an answer that lacks the stage must not be stored", sink.Count())
			}
			if c.leaves {
				if len(failures)+len(errorLines) != 0 {
					t.Errorf("RED: the caller left, logged as a failure: %q %q", failures, errorLines)
				}
				if n := rec.debugCanceled(); n != 1 {
					t.Errorf("RED: the caller left: %d DEBUG lines with client_canceled, want 1", n)
				}
				if got := pagebudget.Outcome(ctx); got != pagebudget.Within {
					t.Errorf("RED: the caller left, the request's result is %v", got)
				}
				return
			}
			if len(failures) != 1 || !strings.HasPrefix(failures[0], "ERROR") ||
				!strings.Contains(failures[0], "the page's 10s budget ran out while waiting for the answer (") {
				t.Errorf("RED: the budget ran out, want its one ERROR line, got %q", failures)
			}
			if rec.debugCanceled() != 0 || pagebudget.Outcome(ctx) != pagebudget.ExhaustedAnswer {
				t.Errorf("RED: the budget ran out: %d client_canceled lines, result %v", rec.debugCanceled(), pagebudget.Outcome(ctx))
			}
		})
	}
}

func TestCallerLeft_TheOtherReadersOfARequestAreUnaffected(t *testing.T) {
	for _, starter := range []bool{true, false} {
		name := "a reader that joined leaves"
		if starter {
			name = "the reader that started it leaves"
		}
		t.Run(name, func(t *testing.T) {
			c := wireCache(t)
			o := newWireOrigin(t, heldOriginHandler)
			opts := o.read("alice", "/events")
			lctx, leave := context.WithCancel(customerCtx(pagebudget.PageMaxGoal))
			defer leave()
			sctx := customerCtx(pagebudget.PageMaxGoal)
			first, second := sctx, lctx
			if starter {
				first, second = lctx, sctx
			}
			a := goShared(c, first, opts)
			if !eventually(10*time.Second, func() bool { return o.requests.Load() == 1 }) {
				t.Fatal("SETUP: the request never reached the service")
			}
			b := goShared(c, second, opts)
			if !eventually(10*time.Second, func() bool { return c.flightJoined.Load() == 1 }) {
				t.Fatal("SETUP: the second reader did not join")
			}
			leaver, stayer := b, a
			if starter {
				leaver, stayer = a, b
			}
			leave()
			if got := recvWire(t, leaver, "the reader that left"); got.outcome() != "error(code=500 cancelled=true)" {
				t.Errorf("RED: the reader that left got %s (%v), want the cancellation", got.outcome(), got.err)
			}
			if got := pagebudget.Outcome(lctx); got != pagebudget.Within {
				t.Errorf("RED: the reader left, its request's result is %v", got)
			}
			if o.cancelled.Load() != 0 {
				t.Error("RED: the request was cancelled under the reader that stays")
			}
			o.open1()
			mustWireOK(t, recvWire(t, stayer, "the reader that stays"), "the reader that stays")
			if got := pagebudget.Outcome(sctx); got != pagebudget.Within {
				t.Errorf("RED: the result of the reader that stays is %v", got)
			}
			if n := o.requests.Load(); n != 1 {
				t.Errorf("RED: %d requests, want 1", n)
			}
		})
	}
}
