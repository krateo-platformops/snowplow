//go:build !(js && wasm)

package main

// main_nosniff_test.go: every answer says X-Content-Type-Options: nosniff.
//
//   - EveryRoute goes over the routes as main mounts them (signInRoutes), behind
//     the handler the pod serves (newServerHandler), so a route added later is in
//     it by itself; and over what is no route: a 404, a 405, a redirect, a
//     preflight.
//   - SignedIn: answers to somebody who is signed in, successes and failures.
//   - AStreamThatIsOpen: /refreshes has the header and still flushes.

import (
	"bufio"
	"context"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"
	"time"
)

func noSniffCheck(t *testing.T, what string, code int, header http.Header) {
	t.Helper()
	if got := header.Values("X-Content-Type-Options"); !slices.Equal(got, []string{"nosniff"}) {
		t.Errorf("RED: %s: a %d with X-Content-Type-Options %q, want nosniff", what, code, got)
	}
}

func TestNoSniff_EveryRoute(t *testing.T) {
	r := signInRoutes(t)
	served := newServerHandler(r.mux)
	ask := func(what string, req *http.Request, codes ...int) {
		t.Helper()
		rec := httptest.NewRecorder()
		served.ServeHTTP(rec, req)
		if len(codes) > 0 && !slices.Contains(codes, rec.Code) {
			t.Errorf("SETUP: %s answered %d, this case is about %v", what, rec.Code, codes)
		}
		noSniffCheck(t, what, rec.Code, rec.Result().Header)
	}
	if len(r.patterns) < len(debugRoutePatterns)+len(noStoreRoutes) {
		t.Fatalf("SETUP: only %d routes were recorded", len(r.patterns))
	}
	for _, p := range r.patterns {
		if _, open := routesWithoutSignIn[p]; open {
			ask(p, requestFor(p), http.StatusOK, http.StatusServiceUnavailable)
			continue
		}
		ask(p, requestFor(p), http.StatusUnauthorized)
	}
	ask("no such address", httptest.NewRequest(http.MethodGet, "/zq-nothing", nil), http.StatusNotFound)
	ask("a method the route does not take", httptest.NewRequest(http.MethodPatch, "/health", nil), http.StatusMethodNotAllowed)
	ask("a redirect", httptest.NewRequest(http.MethodGet, "/swagger", nil), http.StatusMovedPermanently, http.StatusTemporaryRedirect)
	preflight := httptest.NewRequest(http.MethodOptions, "/call", nil)
	preflight.Header.Set("Origin", "https://portal.example")
	preflight.Header.Set("Access-Control-Request-Method", http.MethodGet)
	ask("a preflight", preflight, http.StatusOK, http.StatusNoContent)
}

func TestNoSniff_SignedIn(t *testing.T) {
	send := noStoreServer(t)
	for _, c := range []struct {
		user, method, target, body string
		code                       int
	}{
		{noStoreReader, http.MethodGet, "/call?apiVersion=v1&resource=configmaps&namespace=s200&name=cm", "", 200},
		{noStoreReader, http.MethodGet, "/call?apiVersion=v1&resource=configmaps&namespace=s404&name=cm", "", 404},
		{noStoreBroken, http.MethodGet, "/call?apiVersion=v1&resource=configmaps&namespace=s200&name=cm", "", 500},
		{noStoreReader, http.MethodGet, "/call", "", 400},
		{noStoreOther, http.MethodGet, "/capabilities", "", 200},
		{noStoreOther, http.MethodGet, "/swagger/doc.json", "", 200},
		{noStoreOther, http.MethodGet, "/swagger/index.html", "", 404},
		{noStoreOther, http.MethodPost, "/jq", `{"query":".a","data":{"a":1}}`, 200},
		{noStoreOther, http.MethodPost, "/jq", `{"query":".a |"}`, 400},
	} {
		what := c.method + " " + c.target
		rec := send(c.user, c.method, c.target, c.body)
		if rec.Code != c.code {
			t.Errorf("SETUP: %s answered %d, this case is about %d: %.300s", what, rec.Code, c.code, rec.Body.String())
		}
		noSniffCheck(t, what, rec.Code, rec.Result().Header)
	}
}

func TestNoSniff_AStreamThatIsOpen(t *testing.T) {
	const user = "some.person"
	now := time.Now().Truncate(time.Second)
	end := now.Add(-10 * time.Minute)
	s1934MainEnded(t, user, end)
	t.Setenv("RESOLVED_CACHE_ENABLED", "false") // the stream that only keeps itself alive
	token := s1934MainToken(t, user, []string{"devs"}, now)
	r := signInRoutes(t)
	srv := httptest.NewServer(newServerHandler(r.mux))
	t.Cleanup(srv.Close)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel() // before srv.Close, which waits for the handler
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/refreshes?sub=a", nil)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+token)
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatalf("RED: no answer while the stream is open: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != "text/event-stream" {
		t.Fatalf("SETUP: answered %d %q, want an open stream", resp.StatusCode, resp.Header.Get("Content-Type"))
	}
	noSniffCheck(t, "GET /refreshes", resp.StatusCode, resp.Header)
	line, err := bufio.NewReader(resp.Body).ReadString('\n')
	if err != nil || line != ": connected\n" {
		t.Fatalf("RED: the open stream did not flush its first line: %q, %v", line, err)
	}
}
