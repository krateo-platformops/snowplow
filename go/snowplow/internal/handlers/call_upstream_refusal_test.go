package handlers

// call_upstream_refusal_test.go — the /call twin of
// list_upstream_refusal_test.go. The raw /call passthrough relays the
// apiserver's answer through credhttp.Do (nonOKEnvelope): its code, reason and
// message. So a refusal of the public identity or of an authenticated caller
// reaches the caller as that code, and a 5xx stays a 5xx-class error. This
// arm pins it for the same shapes GET /list was fixed for; it is GREEN on main
// as well (the /call passthrough never had the defect) and guards it from
// regressing.

import (
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"testing"

	"github.com/krateo-platformops/plumbing/endpoints"
	xenv "github.com/krateo-platformops/plumbing/env"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/plumbing/server/use"
	"k8s.io/client-go/rest"

	"github.com/krateo-platformops/snowplow/internal/handlers/middleware"
)

func TestCallUpstreamRefusal_ReachesTheCallerAsItsOwnStatus(t *testing.T) {
	prev := xenv.TestMode()
	xenv.SetTestMode(true)
	t.Cleanup(func() { xenv.SetTestMode(prev) })
	t.Setenv("CLIENT_MAX_RETRIES", "0")

	const target = "/call?apiVersion=v1&resource=configmaps&namespace=" + refusalNS + "&name=page"
	for _, tc := range []struct {
		name           string
		public         bool
		upstream, want int
	}{
		{"public identity, upstream 403", true, http.StatusForbidden, http.StatusForbidden},
		{"authenticated, upstream 403", false, http.StatusForbidden, http.StatusForbidden},
		{"public identity, upstream 404", true, http.StatusNotFound, http.StatusNotFound},
		{"authenticated, upstream 404", false, http.StatusNotFound, http.StatusNotFound},
		{"public identity, upstream 503", true, http.StatusServiceUnavailable, http.StatusServiceUnavailable},
		{"authenticated, upstream 503", false, http.StatusServiceUnavailable, http.StatusServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var users []string
			api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				users = append(users, r.Header.Get("Impersonate-User"))
				mu.Unlock()
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(tc.upstream)
				_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","message":"refused","code":` +
					strconv.Itoa(tc.upstream) + `}`))
			}))
			t.Cleanup(api.Close)

			var w *httptest.ResponseRecorder
			if tc.public {
				i1334Grants(t)
				public := middleware.NewPublicIdentity(
					func() (*endpoints.Endpoint, error) {
						return &endpoints.Endpoint{ServerURL: api.URL, Token: refusalSAToken}, nil
					},
					func() (*rest.Config, error) { return &rest.Config{Host: api.URL, BearerToken: refusalSAToken}, nil })
				h := use.NewChain(middleware.UserConfigOrPublic(jwtutil.NewStaticKeySource(nil), "krateo-system", public)).Then(Call())
				w = httptest.NewRecorder()
				h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, target, nil))
			} else {
				w = serve443(Call(), endpoints.Endpoint{ServerURL: api.URL}, http.MethodGet, target, "")
			}
			// A 5xx is asserted by class: a GET's retry client reports the
			// upstream 5xx it gave up on as snowplow's 500 (credhttp send
			// policy), still a 5xx.
			if w.Code != tc.want && !(tc.want >= 500 && w.Code >= 500 && w.Code <= 599) {
				t.Fatalf("GET /call answered %d, want %d (upstream %d). body=%s", w.Code, tc.want, tc.upstream, w.Body.String())
			}
			mu.Lock()
			defer mu.Unlock()
			if len(users) == 0 {
				t.Fatalf("precondition: the apiserver was never asked")
			}
			wantUser := ""
			if tc.public {
				wantUser = middleware.PublicUsername
			}
			// One request, or a read's retries of a 5xx: every one of them
			// for the request's identity.
			for _, u := range users {
				if u != wantUser {
					t.Fatalf("the apiserver was asked as Impersonate-User=%q, want %q", u, wantUser)
				}
			}
		})
	}
}
