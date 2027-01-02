//go:build !(js && wasm)

package main

// main_sign_in_all_routes_test.go: every address snowplow answers on requires a
// sign-in, except those in routesWithoutSignIn, each with its reason.
//
//   - EveryRoute goes over the routes as main mounts them (mountAsMainIn), so a
//     route added later is in it by itself. Each is asked without a token, with one
//     that cannot be read, with an expired one and with one from a sign-in that was
//     ended, and has to answer 401 with the cause and the challenge of GET /call.
//   - GoesRed: an open route, and an entry of the list that is no longer true, are
//     both reported.
//   - WhatSignedInPeopleGet: the three addresses that answer everybody alike
//     (/api-info/names, /capabilities, /swagger/), with a sign-in and without.
//
// The public identity of GET /call, off unless an install turns it on, has its own
// table: main_public_routes_table_1334_test.go.

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/jwtutil"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/testsupport/signedtoken"
)

// routesWithoutSignIn are the routes that answer without a sign-in, with the reason.
var routesWithoutSignIn = map[string]string{
	"GET /health": "Kubernetes asks it whether the pod is alive, and has no sign-in",
	"GET /readyz": "Kubernetes asks it whether the pod is ready, and has no sign-in",
}

// signInAsks are the requests that no route may answer: the Authorization header,
// and the cause the 401 has to name.
func signInAsks(t *testing.T) []struct{ what, header, cause string } {
	t.Helper()
	const user = "some.person"
	now := time.Now().Truncate(time.Second)
	end := now.Add(-10 * time.Minute)
	s1934MainEnded(t, user, end)
	groups := []string{"devs"}
	expired, err := signedtoken.CreateAt(jwtutil.CreateTokenOptions{Username: user, Groups: groups, Duration: -time.Hour,
		KeyID: debugAuthTestKeyID, PrivateKey: debugAuthTestPrivateKey}, now.Add(-2*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	return []struct{ what, header, cause string }{
		{"no token", "", "TokenMissing"},
		{"a token that cannot be read", "Bearer not-a-token", "TokenInvalid"},
		{"an expired token", "Bearer " + expired, "TokenExpired"},
		{"a token of an ended sign-in", "Bearer " + s1934MainToken(t, user, groups, end.Add(-time.Minute)), "SessionEnded"},
	}
}

// signInGaps asks every pattern every question and returns what disagrees with the
// list except.
func signInGaps(t *testing.T, mux http.Handler, patterns []string, except map[string]string) []string {
	t.Helper()
	asks := signInAsks(t)
	var gaps []string
	for p := range except {
		if !slices.Contains(patterns, p) {
			gaps = append(gaps, p+": on the list, but main does not mount it")
		}
	}
	for _, p := range patterns {
		reason, open := except[p]
		if open && strings.TrimSpace(reason) == "" {
			gaps = append(gaps, p+": on the list without a reason")
		}
		for _, ask := range asks {
			req := requestFor(p)
			if p == "GET /refreshes" { // without a query it is a question about the sign-in itself
				req.URL.RawQuery = "q=1"
			}
			if ask.header != "" {
				req.Header.Set("Authorization", ask.header)
			}
			rec := httptest.NewRecorder()
			mux.ServeHTTP(rec, req)
			cause := causeOf1334(rec.Body.Bytes())
			refused := rec.Code == http.StatusUnauthorized && cause == ask.cause &&
				strings.HasPrefix(rec.Header().Get("WWW-Authenticate"), "Bearer")
			switch {
			case open && rec.Code == http.StatusUnauthorized:
				gaps = append(gaps, fmt.Sprintf("%s: requires a sign-in (%s), take it off the list", p, ask.what))
			case !open && !refused:
				gaps = append(gaps, fmt.Sprintf("%s: %s is answered %d (cause %q), want 401 %s", p, ask.what, rec.Code, cause, ask.cause))
			}
		}
	}
	slices.Sort(gaps)
	return gaps
}

// signInRoutes are main's routes, the browser telemetry turned on: off, it answers
// 404 to everybody.
func signInRoutes(t *testing.T) *specRouteRecorder {
	t.Helper()
	cache.ResetRouteScopeRegistryForTest()
	t.Cleanup(cache.ResetRouteScopeRegistryForTest)
	r := newSpecRouteRecorder()
	mountAsMainIn(r, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) }), nil, "krateo-system")
	return r
}

// okf-feature: sign-in
func TestSignInAllRoutes_EveryRoute(t *testing.T) {
	r := signInRoutes(t)
	if len(r.patterns) < len(debugRoutePatterns)+len(noStoreRoutes) {
		t.Fatalf("SETUP: only %d routes were recorded", len(r.patterns))
	}
	for _, gap := range signInGaps(t, r.mux, r.patterns, routesWithoutSignIn) {
		t.Error("RED: " + gap)
	}
}

func TestSignInAllRoutes_GoesRed(t *testing.T) {
	r := signInRoutes(t)
	r.Handle("GET /zq-open", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }))
	r.Handle("GET /zq-other-401", http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusUnauthorized) }))
	except := map[string]string{"GET /zq-gone": "no longer there", "GET /list": "no longer true"}
	for p, reason := range routesWithoutSignIn {
		except[p] = reason
	}
	except["GET /health"] = " "
	gaps := signInGaps(t, r.mux, r.patterns, except)
	count := map[string]int{}
	for _, gap := range gaps {
		p, _, _ := strings.Cut(gap, ":")
		count[p]++
	}
	// Four questions each; the two others are one line each.
	want := map[string]int{"GET /zq-open": 4, "GET /zq-other-401": 4, "GET /list": 4, "GET /zq-gone": 1, "GET /health": 1}
	if fmt.Sprint(count) != fmt.Sprint(want) {
		t.Errorf("RED: reported %v, want %v:\n%s", count, want, strings.Join(gaps, "\n"))
	}
}

// okf-feature: sign-in
func TestSignInAllRoutes_WhatSignedInPeopleGet(t *testing.T) {
	cache.ResetPluralsStoreForTest()
	t.Cleanup(cache.ResetPluralsStoreForTest)
	send := noStoreServer(t)
	for _, c := range []struct {
		target, has string
		code        int
	}{
		{"/api-info/names?apiVersion=v1&kind=ConfigMap", `"configmaps"`, http.StatusOK},
		{"/api-info/names?apiVersion=v1&kind=Gizmo", `"NotFound"`, http.StatusNotFound}, // the kind is not served
		{"/api-info/names?kind=ConfigMap", "missing 'apiVersion'", http.StatusBadRequest},
		{"/capabilities", `"call.dryRun"`, http.StatusOK},
		{"/swagger/index.html", `"NotFound"`, http.StatusNotFound},
		{"/swagger/doc.json", `"/call"`, http.StatusOK}, // the spec itself
	} {
		out := send("", http.MethodGet, c.target, "")
		if out.Code != http.StatusUnauthorized || causeOf1334(out.Body.Bytes()) != "TokenMissing" || strings.Contains(out.Body.String(), c.has) {
			t.Errorf("RED: %s without a sign-in: %d %.200s, want 401 TokenMissing", c.target, out.Code, out.Body.String())
		}
		// Somebody without any right of their own: a sign-in is enough.
		in := send(noStoreOther, http.MethodGet, c.target, "")
		if in.Code != c.code || !strings.Contains(in.Body.String(), c.has) {
			t.Errorf("RED: %s with a sign-in: %d %.200s, want %d with %s", c.target, in.Code, in.Body.String(), c.code, c.has)
		}
		for what, rec := range map[string]*httptest.ResponseRecorder{"without": out, "with": in} {
			if got := rec.Result().Header.Values("Cache-Control"); !slices.Equal(got, []string{"no-store"}) {
				t.Errorf("RED: %s %s a sign-in: Cache-Control %q, want no-store as on GET /call", c.target, what, got)
			}
		}
	}
}
