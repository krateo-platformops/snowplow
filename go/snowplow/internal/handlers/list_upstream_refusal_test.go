package handlers

// list_upstream_refusal_test.go — GET /list answered 500 when the apiserver
// refused the caller's discovery read. Driven end to end: the REAL auth
// middleware (UserConfigOrPublic, public identity on) and the REAL List()
// handler for a token-less request; the REAL List() handler for an
// authenticated caller; and a fake apiserver that refuses /api and /apis.
//
// The default RBAC grants discovery (system:discovery) to system:authenticated
// only, so the public identity (krateo:public, group system:unauthenticated)
// is refused discovery with a 403 unless the install binds it. List() turned
// every non-partial Discover error into a 500, so the refusal reached the
// caller as snowplow's own failure.
//
// The arms:
//   - public identity + upstream 403 → 403 (the request had an identity, the
//     public one, and the apiserver refused it);
//   - authenticated caller + upstream 403 → 403;
//   - authenticated caller + upstream 401 → 401;
//   - public identity + upstream 401 → 500: the token the apiserver refused is
//     snowplow's own ServiceAccount token, and the visitor did nothing wrong;
//   - upstream 429 → 429, with the apiserver's retryAfterSeconds;
//   - upstream 404 → 500: /apis itself is missing, so the server at that address
//     is not an apiserver;
//   - upstream 5xx stays a 5xx-class error (500, as before);
// and on every refusal the body names nothing the apiserver said: no user,
// no token, no upstream text — the code, its reason, the status text and the
// wait.

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	xenv "github.com/krateo-platformops/plumbing/env"
	"github.com/krateo-platformops/plumbing/http/response"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/plumbing/server/use"
	"k8s.io/client-go/rest"

	"github.com/krateo-platformops/snowplow/internal/handlers/middleware"
)

const (
	refusalSAToken   = "sa-token-list-refusal"
	refusalUserToken = "user-token-list-refusal"
	refusalUser      = "dev-list-refusal"
	refusalCategory  = "krateorefusal"
	refusalNS        = "tenant-refusal"
)

// refusalWait is the wait the fake asks for on a 429.
const refusalWait = 7

type refusalHit struct{ path, user, authz string }

// refusalAPIServer refuses discovery with code: /api and /apis both for a 401,
// 403 or 429 (an apiserver treats both alike), /apis only for a 404 (client-go
// tolerates a 404 on /api), and /apis only for a 5xx. The refusal's message
// names the requesting user, as the apiserver's does. text answers it as
// text/plain (a proxy or an aggregated API in front of the apiserver), which
// client-go keeps verbatim as the error's message: the arm where the upstream
// text, user name and token included, does reach snowplow's error value.
func refusalAPIServer(t *testing.T, code int, text bool) (*httptest.Server, func() []refusalHit) {
	t.Helper()
	var mu sync.Mutex
	var hits []refusalHit
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := refusalHit{path: r.URL.Path, user: r.Header.Get("Impersonate-User"), authz: r.Header.Get("Authorization")}
		mu.Lock()
		hits = append(hits, h)
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		who := refusalUser
		if h.user != "" {
			who = h.user
		}
		refuse := func() {
			reason := map[int]string{401: "Unauthorized", 403: "Forbidden", 404: "NotFound", 429: "TooManyRequests", 503: "ServiceUnavailable"}[code]
			raw := `forbidden: User "` + who + `" cannot get path "` + r.URL.Path + `" (token ` + refusalUserToken + `)`
			if text {
				w.Header().Set("Content-Type", "text/plain; charset=utf-8")
				w.WriteHeader(code)
				_, _ = w.Write([]byte(raw))
				return
			}
			msg, _ := json.Marshal(raw)
			details := `{"name":"` + who + `"}`
			if code == http.StatusTooManyRequests {
				details = `{"name":"` + who + `","retryAfterSeconds":` + strconv.Itoa(refusalWait) + `}`
			}
			w.WriteHeader(code)
			_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","metadata":{},"status":"Failure","message":` +
				string(msg) + `,"reason":"` + reason + `","details":` + details + `,"code":` + strconv.Itoa(code) + `}`))
		}
		switch r.URL.Path {
		case "/api":
			if code == http.StatusUnauthorized || code == http.StatusForbidden || code == http.StatusTooManyRequests {
				refuse()
				return
			}
			_, _ = w.Write([]byte(`{"kind":"APIVersions","versions":["v1"]}`))
		case "/apis":
			refuse()
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}`))
		}
	}))
	t.Cleanup(srv.Close)
	return srv, func() []refusalHit {
		mu.Lock()
		defer mu.Unlock()
		return append([]refusalHit(nil), hits...)
	}
}

// serveListPublic drives a token-less GET /list through the real middleware,
// public identity on, against api.
func serveListPublic(t *testing.T, api *httptest.Server) *httptest.ResponseRecorder {
	t.Helper()
	i1334Grants(t)
	public := middleware.NewPublicIdentity(
		func() (*endpoints.Endpoint, error) {
			return &endpoints.Endpoint{ServerURL: api.URL, Token: refusalSAToken}, nil
		},
		func() (*rest.Config, error) { return &rest.Config{Host: api.URL, BearerToken: refusalSAToken}, nil })
	// Any JWT is refused (the key source holds no key): only the token-less
	// path reaches List().
	h := use.NewChain(middleware.UserConfigOrPublic(jwtutil.NewStaticKeySource(nil), "krateo-system", public)).Then(List())
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/list?category="+refusalCategory+"&ns="+refusalNS, nil))
	return w
}

// serveListUser drives GET /list for an authenticated caller whose
// clientconfig dials api. (plumbing's kubeconfig drops a token-only
// endpoint's token here, so the arm pins the dial is not the impersonating
// one; the fake decides by the code it was given.)
func serveListUser(t *testing.T, api *httptest.Server) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/list?category="+refusalCategory+"&ns="+refusalNS, nil)
	req = req.WithContext(xcontext.BuildContext(req.Context(),
		xcontext.WithAccessToken("jwt-list-refusal"),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: refusalUser, Groups: []string{"devs"}}),
		xcontext.WithUserConfig(endpoints.Endpoint{ServerURL: api.URL, Token: refusalUserToken}),
	))
	w := httptest.NewRecorder()
	List().ServeHTTP(w, req)
	return w
}

func TestListUpstreamRefusal_ReachesTheCallerAsItsOwnStatus(t *testing.T) {
	prev := xenv.TestMode()
	xenv.SetTestMode(true) // keep the injected ServerURL (plumbing rewrites it otherwise)
	t.Cleanup(func() { xenv.SetTestMode(prev) })
	t.Setenv("CLIENT_MAX_RETRIES", "0")

	for _, tc := range []struct {
		name     string
		public   bool
		upstream int
		want     int
		text     bool
	}{
		{"public identity, upstream 403", true, http.StatusForbidden, http.StatusForbidden, false},
		{"authenticated, upstream 403", false, http.StatusForbidden, http.StatusForbidden, false},
		{"public identity, upstream 401", true, http.StatusUnauthorized, http.StatusInternalServerError, false},
		{"authenticated, upstream 401", false, http.StatusUnauthorized, http.StatusUnauthorized, false},
		{"public identity, upstream 404", true, http.StatusNotFound, http.StatusInternalServerError, false},
		{"authenticated, upstream 404", false, http.StatusNotFound, http.StatusInternalServerError, false},
		{"public identity, upstream 429", true, http.StatusTooManyRequests, http.StatusTooManyRequests, false},
		{"authenticated, upstream 429", false, http.StatusTooManyRequests, http.StatusTooManyRequests, false},
		{"public identity, upstream 503", true, http.StatusServiceUnavailable, http.StatusInternalServerError, false},
		{"authenticated, upstream 503", false, http.StatusServiceUnavailable, http.StatusInternalServerError, false},
		{"public identity, upstream 403 as text", true, http.StatusForbidden, http.StatusForbidden, true},
		{"authenticated, upstream 403 as text", false, http.StatusForbidden, http.StatusForbidden, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			api, hits := refusalAPIServer(t, tc.upstream, tc.text)
			var w *httptest.ResponseRecorder
			if tc.public {
				w = serveListPublic(t, api)
			} else {
				w = serveListUser(t, api)
			}
			if w.Code != tc.want {
				t.Fatalf("GET /list answered %d, want %d (upstream %d). body=%s", w.Code, tc.want, tc.upstream, w.Body.String())
			}

			// The apiserver decided for the identity the request carried.
			seen := hits()
			if len(seen) == 0 {
				t.Fatalf("precondition: the apiserver was never asked")
			}
			for _, h := range seen {
				if tc.public && (h.user != middleware.PublicUsername || h.authz != "Bearer "+refusalSAToken) {
					t.Fatalf("the public request reached the apiserver as user=%q authz=%q, want impersonated %s", h.user, h.authz, middleware.PublicUsername)
				}
				if !tc.public && (h.user != "" || h.authz == "Bearer "+refusalSAToken) {
					t.Fatalf("the authenticated request reached the apiserver as user=%q authz=%q, want the caller's own clientconfig, never impersonated", h.user, h.authz)
				}
			}

			if tc.want >= 500 {
				return // the 500 is unchanged
			}
			// A refusal is a Status of the caller's code and its reason, and
			// carries nothing the apiserver said.
			var st response.Status
			if err := json.Unmarshal(w.Body.Bytes(), &st); err != nil {
				t.Fatalf("body is not a Status: %v: %s", err, w.Body.String())
			}
			wantReason := response.New(tc.want, nil).Reason
			if st.Code != tc.want || st.Status != response.StatusFailure || st.Reason != wantReason || st.Kind != "Status" {
				t.Fatalf("body = %+v, want a Failure Status code=%d reason=%s", st, tc.want, wantReason)
			}
			var wantDetails *response.StatusDetails
			if tc.want == http.StatusTooManyRequests {
				wantDetails = &response.StatusDetails{RetryAfterSeconds: refusalWait}
			}
			if !reflect.DeepEqual(st.Details, wantDetails) {
				t.Fatalf("a relayed refusal carries the apiserver's wait and no other details (no pre-dispatch cause): %+v, want %+v", st.Details, wantDetails)
			}
			for _, leak := range []string{refusalUser, middleware.PublicUsername, refusalUserToken, refusalSAToken, "jwt-list-refusal", "cannot get path"} {
				if strings.Contains(w.Body.String(), leak) {
					t.Fatalf("MUST NEVER: the error body carries %q: %s", leak, w.Body.String())
				}
			}
			if v := w.Header().Get("WWW-Authenticate"); v != "" {
				t.Fatalf("an upstream refusal is relayed without snowplow's pre-dispatch challenge, got WWW-Authenticate=%q", v)
			}
			if !slices.ContainsFunc(seen, func(h refusalHit) bool { return h.path == "/api" || h.path == "/apis" }) {
				t.Fatalf("precondition: discovery was not asked: %+v", seen)
			}
		})
	}
}
