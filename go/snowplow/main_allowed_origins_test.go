//go:build !(js && wasm)

package main

// main_allowed_origins_test.go: the origins whose pages may read the answers in a
// browser can be set (CORS_ALLOWED_ORIGINS, chart value cors.allowedOrigins).
//
//   - Read: what the setting accepts and refuses. The lists of entries are in
//     testdata/allowed-origins.json, which the chart's test renders too
//     (internal/cache/allowed_origins_chart_test.go).
//   - EveryRoute: each route as main mounts it, and an address that is none, through
//     newServerHandler, asked by pages of several origins and without an origin.
//   - ByDefault: every origin, and without Access-Control-Allow-Credentials, on each route.
//   - SessionCookie: a page of a listed origin can read the routes that take the
//     session cookie, no other page can.
//   - VaryStays: nothing behind the CORS layer takes its Vary away.
//
// The same through main() itself: main_allowed_origins_program_test.go.

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

const (
	aoPortal = "https://portal.example.com"
	aoOther  = "https://portal.example.com:8443"
)

func TestAllowedOrigins_Read(t *testing.T) {
	raw, err := os.ReadFile(filepath.Join("testdata", "allowed-origins.json"))
	if err != nil {
		t.Fatal(err)
	}
	var lists struct{ Good, Bad [][]string }
	if err := json.Unmarshal(raw, &lists); err != nil {
		t.Fatal(err)
	}
	if len(lists.Good) < 20 || len(lists.Bad) < 50 {
		t.Fatalf("SETUP: only %d good and %d bad lists were read", len(lists.Good), len(lists.Bad))
	}
	for _, l := range lists.Good {
		if got, err := corsOrigins(strings.Join(l, ",")); err != nil || !slices.Equal(got, l) {
			t.Errorf("RED: %q is read as %q (%v)", l, got, err)
		}
	}
	for _, l := range lists.Bad { // the last entry is the wrong one
		got, err := corsOrigins(strings.Join(l, ","))
		if err == nil {
			t.Errorf("RED: %q is accepted, as %q", l, got)
		} else if want := fmt.Sprintf("entry %q ", l[len(l)-1]); !strings.Contains(err.Error(), want) {
			t.Errorf("RED: %q: the error does not name the entry: %v", l, err)
		}
	}
	for _, c := range []struct {
		setting string
		want    []string
	}{
		{"", []string{"*"}},
		{" \t\n", []string{"*"}},
		{" * ", []string{"*"}},
		{" " + aoPortal + " ,\n" + aoOther + " ", []string{aoPortal, aoOther}},
	} {
		if got, err := corsOrigins(c.setting); err != nil || !slices.Equal(got, c.want) {
			t.Errorf("RED: the setting %q is read as %q (%v), want %q", c.setting, got, err, c.want)
		}
	}
	for _, setting := range []string{",", aoPortal + ",", "," + aoPortal} {
		if got, err := corsOrigins(setting); err == nil || !strings.Contains(err.Error(), `entry "" `) {
			t.Errorf("RED: the setting %q is read as %q (%v), want an error about the empty entry", setting, got, err)
		}
	}
}

// aoSend sends req from a page of origin ("" is a request that comes from no page).
func aoSend(h http.Handler, req *http.Request, origin string) *httptest.ResponseRecorder {
	if origin != "" {
		req.Header.Set("Origin", origin)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// aoPreflight is the question a browser asks before a page's request of pattern.
func aoPreflight(pattern string) *http.Request {
	method, path, _ := strings.Cut(pattern, " ")
	req := httptest.NewRequest(http.MethodOptions, path, nil)
	req.Header.Set("Access-Control-Request-Method", method)
	req.Header.Set("Access-Control-Request-Headers", "authorization")
	return req
}

// aoReadable reports whether a browser lets a page of origin read an answer with these
// headers; withCookie: when the page sent the person's cookies along.
func aoReadable(h http.Header, origin string, withCookie bool) bool {
	allowed := h.Values("Access-Control-Allow-Origin")
	if len(allowed) != 1 {
		return false
	}
	if withCookie {
		return allowed[0] == origin && h.Get("Access-Control-Allow-Credentials") == "true"
	}
	return allowed[0] == "*" || allowed[0] == origin
}

func aoVaryOrigin(h http.Header) bool {
	for _, v := range h.Values("Vary") {
		for _, name := range strings.Split(v, ",") {
			if strings.EqualFold(strings.TrimSpace(name), "Origin") {
				return true
			}
		}
	}
	return false
}

func aoCORSHeaders(h http.Header) []string {
	var names []string
	for name := range h {
		if strings.HasPrefix(name, "Access-Control-") {
			names = append(names, name)
		}
	}
	return names
}

func TestAllowedOrigins_EveryRoute(t *testing.T) {
	r := signInRoutes(t)
	h := newServerHandler(r.mux, aoPortal, aoOther)
	asked := append(slices.Clone(r.patterns), "GET /not-there")
	if len(asked) < len(debugRoutePatterns)+len(noStoreRoutes) {
		t.Fatalf("SETUP: only %d routes were recorded", len(asked))
	}
	may := []string{
		aoPortal, aoOther,
		// A browser never sends these two. They are the same origins, and get themselves back.
		"HTTPS://PORTAL.example.com", "https://Portal.Example.com:8443",
	}
	mayNot := []string{
		"", "*", aoPortal + "," + aoOther,
		// A page without an origin of its own: a file, a sandboxed frame.
		"null",
		"https://elsewhere.example.com",
		"http://portal.example.com",
		// A browser leaves the usual port out.
		"https://portal.example.com:443",
		"https://portal.example.com:9443",
		"https://portal.example.com/",
		"https://portal.example.com.evil.example",
		"https://a.portal.example.com",
		"https://aportal.example.com",
	}
	for _, p := range asked {
		without := aoSend(r.mux, requestFor(p), "")
		for i, origin := range slices.Concat(may, mayNot) {
			allowed := i < len(may)
			rec := aoSend(h, requestFor(p), origin)
			pre := aoSend(h, aoPreflight(p), origin)
			if rec.Code != without.Code {
				t.Errorf("RED: %s from %q is answered %d, without the CORS layer %d", p, origin, rec.Code, without.Code)
			}
			if pre.Code != http.StatusOK || pre.Body.Len() != 0 {
				t.Errorf("RED: the preflight of %s from %q is answered %d %q", p, origin, pre.Code, pre.Body.String())
			}
			for what, got := range map[string]http.Header{"the answer": rec.Result().Header, "the preflight": pre.Result().Header} {
				if !aoVaryOrigin(got) {
					t.Errorf("RED: %s, %s for %q: Vary %q does not name Origin", p, what, origin, got.Values("Vary"))
				}
				if allowed && !aoReadable(got, origin, true) {
					t.Errorf("RED: %s, %s for %q: Allow-Origin %q, Allow-Credentials %q, want the origin itself and true", p, what, origin,
						got.Values("Access-Control-Allow-Origin"), got.Values("Access-Control-Allow-Credentials"))
				}
				if names := aoCORSHeaders(got); !allowed && len(names) != 0 {
					t.Errorf("RED: %s, %s for %q has %q, want no such header", p, what, origin, names)
				}
			}
		}
	}
}

func TestAllowedOrigins_ByDefault(t *testing.T) {
	r := signInRoutes(t)
	asked := append(slices.Clone(r.patterns), "GET /not-there")
	if len(asked) < len(debugRoutePatterns)+len(noStoreRoutes) {
		t.Fatalf("SETUP: only %d routes were recorded", len(asked))
	}
	handlers := map[string]http.Handler{"no origins": newServerHandler(r.mux)}
	for _, setting := range []string{"", "*"} {
		origins, err := corsOrigins(setting)
		if err != nil {
			t.Fatal(err)
		}
		handlers[fmt.Sprintf("setting %q", setting)] = newServerHandler(r.mux, origins...)
	}
	// All of the Access-Control headers there are, and no Allow-Credentials among them.
	want := map[string][]string{
		"the answer":    {"Access-Control-Allow-Origin", "Access-Control-Expose-Headers"},
		"the preflight": {"Access-Control-Allow-Headers", "Access-Control-Allow-Methods", "Access-Control-Allow-Origin", "Access-Control-Max-Age"},
	}
	for name, h := range handlers {
		for _, p := range asked {
			for _, origin := range []string{"", "null", aoPortal} {
				for what, req := range map[string]*http.Request{"the answer": requestFor(p), "the preflight": aoPreflight(p)} {
					got := aoSend(h, req, origin).Result().Header
					if !aoVaryOrigin(got) {
						t.Errorf("RED: %s, %s, %s for %q: no Vary: Origin", name, p, what, origin)
					}
					names := aoCORSHeaders(got)
					if origin == "" {
						if len(names) != 0 {
							t.Errorf("RED: %s, %s, %s without an origin has %q", name, p, what, names)
						}
						continue
					}
					if slices.Sort(names); !slices.Equal(names, want[what]) {
						t.Errorf("RED: %s, %s, %s for %q has %q, want %q", name, p, what, origin, names, want[what])
					}
					if allow := got.Values("Access-Control-Allow-Origin"); !slices.Equal(allow, []string{"*"}) {
						t.Errorf("RED: %s, %s, %s for %q: Allow-Origin %q, want *", name, p, what, origin, allow)
					}
				}
			}
		}
	}
}

func TestAllowedOrigins_SessionCookie(t *testing.T) {
	t.Setenv("REFRESH_SESSION_COOKIE", "krateo-session")
	i1362Watcher(t, i1362World(t)...)
	s1934MainEnded(t, i1362Operator.user, time.Now().Add(-10*time.Minute).Truncate(time.Second))
	token := s1934MainToken(t, i1362Operator.user, i1362Operator.groups, time.Now().Truncate(time.Second))
	r := signInRoutes(t)
	for _, c := range []struct {
		pattern, query string
		code           int // of somebody who is signed in
	}{
		{"GET /refreshes", "sub=", http.StatusBadRequest}, // the subscription is read after the sign-in
		{"GET /debug/vars", "", http.StatusOK},
		{"POST /telemetry/v1/traces", "", http.StatusNoContent},
	} {
		for _, origin := range []string{aoPortal, "https://elsewhere.example.com"} {
			for what, h := range map[string]http.Handler{"listed": newServerHandler(r.mux, aoPortal), "every origin": newServerHandler(r.mux, "*")} {
				req := requestFor(c.pattern)
				req.URL.RawQuery = c.query
				req.AddCookie(&http.Cookie{Name: "krateo-session", Value: token})
				rec := aoSend(h, req, origin)
				if rec.Code != c.code {
					t.Fatalf("SETUP: %s with the cookie is answered %d %.200s, want %d", c.pattern, rec.Code, rec.Body.String(), c.code)
				}
				if got := rec.Result().Header.Values("Access-Control-Allow-Credentials"); what == "every origin" && len(got) != 0 {
					t.Errorf("RED: %s, %s, for %s: Allow-Credentials %q, want none", c.pattern, what, origin, got)
				}
				if got, want := aoReadable(rec.Result().Header, origin, true), what == "listed" && origin == aoPortal; got != want {
					t.Errorf("RED: %s, %s: a page of %s can read the answer with the cookie: %v, want %v", c.pattern, what, origin, got, want)
				}
			}
		}
	}
}

func TestAllowedOrigins_VaryStays(t *testing.T) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /large", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`"` + strings.Repeat("a", 64<<10) + `"`))
	})
	req := httptest.NewRequest(http.MethodGet, "/large", nil)
	req.Header.Set("Accept-Encoding", "gzip")
	rec := aoSend(newServerHandler(mux, aoPortal), req, "")
	if rec.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("SETUP: the answer is not compressed: %v", rec.Header())
	}
	if !aoVaryOrigin(rec.Result().Header) {
		t.Errorf("RED: a compressed answer: Vary %q does not name Origin", rec.Result().Header.Values("Vary"))
	}

	send := noStoreServer(t)
	for i, rt := range slices.Concat(noStoreRoutes, noStoreExports) {
		target := rt.path + "?apiVersion=v1&resource=configmaps&namespace=s200&name=cm"
		if i >= len(noStoreRoutes) {
			target += "&page=1&perPage=5&format=json"
		}
		rec := send(noStoreReader, rt.method, target, rt.body)
		if rec.Code != http.StatusOK {
			t.Fatalf("SETUP: %s %s: %d %.300s", rt.method, rt.path, rec.Code, rec.Body.String())
		}
		if !aoVaryOrigin(rec.Result().Header) {
			t.Errorf("RED: %s %s for somebody signed in: Vary %q does not name Origin", rt.method, rt.path, rec.Result().Header.Values("Vary"))
		}
	}
}
