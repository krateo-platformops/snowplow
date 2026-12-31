//go:build !(js && wasm)

// main_public_routes_table_1334_test.go — #1334: the public identity is served
// on GET /call, and on no other route main mounts.
//
// The check goes over the recorded route table (specRouteRecorder), not over a
// list of routes: a route mounted later is in it by itself, and has to answer a
// request with no Authorization header 401 TokenMissing, or be entered below as
// one that serves everybody or as one that serves the public identity.
package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/krateo-platformops/plumbing/server/use"
	"github.com/krateo-platformops/snowplow/internal/handlers/middleware"
)

// publicRoutes1334 are the routes that serve the public identity.
var publicRoutes1334 = []string{"GET /call"}

// noIdentityRoutes1334 are the routes that ask nobody who they are, with the
// public identity on or off.
var noIdentityRoutes1334 = []string{
	"GET /api-info/names",
	"GET /capabilities",
	"GET /health",
	"GET /readyz",
	"GET /swagger/",
}

// publicRouteGaps1334 sends every pattern a request with no Authorization
// header and returns what disagrees with the two lists.
func publicRouteGaps1334(mux http.Handler, patterns []string) []string {
	reached := func() int64 {
		return middleware.PublicIdentityOutcome("served") + middleware.PublicIdentityOutcome("unavailable")
	}
	var gaps []string
	for _, p := range patterns {
		rec := httptest.NewRecorder()
		before := reached()
		mux.ServeHTTP(rec, requestFor(p))
		public := reached() != before
		missing := rec.Code == http.StatusUnauthorized && causeOf1334(rec.Body.Bytes()) == "TokenMissing"
		switch {
		case slices.Contains(publicRoutes1334, p):
			if !public {
				gaps = append(gaps, fmt.Sprintf("%s: does not serve the public identity (answered %d)", p, rec.Code))
			}
		case public:
			gaps = append(gaps, p+": serves the public identity")
		case slices.Contains(noIdentityRoutes1334, p):
			if missing {
				gaps = append(gaps, p+": needs a token, take it off noIdentityRoutes1334")
			}
		case !missing:
			gaps = append(gaps, fmt.Sprintf("%s: answered %d (cause %q) without a token, want 401 TokenMissing", p, rec.Code, causeOf1334(rec.Body.Bytes())))
		}
	}
	slices.Sort(gaps)
	return gaps
}

func publicRouteTable1334(t *testing.T) *specRouteRecorder {
	t.Helper()
	r := newSpecRouteRecorder()
	mountAsMainWithPublic(r, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}), publicIdentityOn1334(t))
	return r
}

func TestIssue1334_RouteTable_OnlyGetCallServesThePublicIdentity(t *testing.T) {
	r := publicRouteTable1334(t)
	for _, p := range slices.Concat(publicRoutes1334, noIdentityRoutes1334) {
		if !slices.Contains(r.patterns, p) {
			t.Errorf("%s is listed here, but main does not mount it", p)
		}
	}
	for _, gap := range publicRouteGaps1334(r.mux, r.patterns) {
		t.Error(gap)
	}
}

// A route somebody adds is reported whichever way it isn't closed.
func TestIssue1334_RouteTable_AnOpenNewRouteIsReported(t *testing.T) {
	r := publicRouteTable1334(t)
	ok := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	r.Handle("GET /zq1334-public", use.NewChain(
		middleware.UserConfigOrPublic(debugAuthTestKeys, "krateo-system", publicIdentityOn1334(t))).Then(ok))
	r.Handle("GET /zq1334-open", ok)
	r.Handle("GET /zq1334-token", use.NewChain(
		middleware.UserConfig(debugAuthTestKeys, "krateo-system")).Then(ok))
	gaps := publicRouteGaps1334(r.mux, r.patterns)
	if len(gaps) != 2 || !strings.HasPrefix(gaps[0], "GET /zq1334-open: answered 200") ||
		gaps[1] != "GET /zq1334-public: serves the public identity" {
		t.Errorf("gaps = %q, want the two routes that need no token and not the third", gaps)
	}
}
