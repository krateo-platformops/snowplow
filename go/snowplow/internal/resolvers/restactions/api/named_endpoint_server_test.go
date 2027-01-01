package api

// named_endpoint_server_test.go — a call to a named endpoint goes to that
// endpoint's server, whatever the stage's path and headers hold. Every arm has a
// second server listening, whose address the path or a header holds: it gets no
// request. What the endpoint's own server gets is written down as it is today.

import (
	"encoding/base64"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"
)

type namedEndpointHit struct {
	Host, URI string
	Header    http.Header
}

// namedEndpointServer records every request that reaches it.
type namedEndpointServer struct {
	url, host string
	mu        sync.Mutex
	hits      []namedEndpointHit
}

func newNamedEndpointServer(t *testing.T) *namedEndpointServer {
	t.Helper()
	s := &namedEndpointServer{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		s.hits = append(s.hits, namedEndpointHit{Host: r.Host, URI: r.RequestURI, Header: r.Header.Clone()})
		s.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{}`)
	}))
	t.Cleanup(srv.Close)
	s.url, s.host = srv.URL, strings.TrimPrefix(srv.URL, "http://")
	return s
}

// take returns the requests since the last call.
func (s *namedEndpointServer) take() []namedEndpointHit {
	s.mu.Lock()
	defer s.mu.Unlock()
	hits := s.hits
	s.hits = nil
	return hits
}

// namedEndpointGot requires that the endpoint's server got exactly one request,
// for its own host, with exactly this Authorization, and the other server none.
func namedEndpointGot(t *testing.T, what string, ep, other *namedEndpointServer, auth string) (namedEndpointHit, bool) {
	t.Helper()
	if n := len(other.take()); n != 0 {
		t.Errorf("RED: %s: %d requests reached the other server", what, n)
	}
	hits := ep.take()
	if len(hits) != 1 {
		t.Errorf("RED: %s: the endpoint's server got %d requests, want 1", what, len(hits))
		return namedEndpointHit{}, false
	}
	if hits[0].Host != ep.host {
		t.Errorf("RED: %s: the request names the host %q, want the endpoint's %q", what, hits[0].Host, ep.host)
	}
	if got := hits[0].Header.Values("Authorization"); !slices.Equal(got, []string{auth}) {
		t.Errorf("RED: %s: the Authorization that arrived is %q, want only %q", what, got, auth)
	}
	return hits[0], true
}

func namedEndpointBasic(user, password string) string {
	return "Basic " + base64.StdEncoding.EncodeToString([]byte(user+":"+password))
}

// okf-feature: external-endpoints
func TestNamedEndpoint_AStagesPathGoesToTheEndpointsServer(t *testing.T) {
	ep, other := newNamedEndpointServer(t), newNamedEndpointServer(t)
	o := other.host
	for _, base := range []string{"", "/base"} {
		x1106Env(t, "", map[string]map[string]string{x1106Ref: {"server-url": ep.url + base, "token": "made-up"}})
		for _, tc := range []struct {
			path, value string
			want        string // the request target; "" when the call is refused
		}{
			{path: "@" + o + "/x", want: "/@" + o + "/x"},
			{path: "/@" + o + "/x", want: "/@" + o + "/x"},
			{path: `\` + o + "/x", want: "/%5C" + o + "/x"},
			{path: `\\` + o + "/x", want: "/%5C%5C" + o + "/x"},
			{path: "//" + o + "/x", want: "//" + o + "/x"},
			{path: "http://" + o + "/x", want: "/http://" + o + "/x"},
			{path: "?x=@" + o, want: "/?x=@" + o},
			{path: "#@" + o + "/x", want: "/"},
			{path: "/x%0d%0aHost:%20" + o, want: "/x%0d%0aHost:%20" + o},
			{path: "/x\nHost: " + o},
			{path: "/x\r\nHost: " + o},
			// The same out of a value the path is made with.
			{path: `${ "/a/" + .v }`, value: "@" + o, want: "/a/@" + o},
			{path: `${ "/a/" + .v }`, value: `\` + o, want: "/a/%5C" + o},
			{path: `${ "/a/" + .v }`, value: "x\nHost", want: "/a/x%0AHost"},
			{path: `${ "/a/" + .v }`, value: "//" + o + "/x"},
			{path: `${ "/a/" + .v }`, value: "http://" + o + "/x"},
		} {
			what := "path " + strings.ReplaceAll(tc.path+" "+tc.value, "\n", `\n`)
			out := x1106Resolve(t, map[string]any{"v": tc.value}, x1106Stage("s", http.MethodGet, tc.path))
			if tc.want == "" {
				if n, m := len(ep.take()), len(other.take()); n != 0 || m != 0 || out.outcomes == "[]" {
					t.Errorf("RED: %s: %d requests at the endpoint's server, %d at the other, outcomes %s; want none and a failed stage", what, n, m, out.outcomes)
				}
				continue
			}
			if hit, ok := namedEndpointGot(t, what, ep, other, "Bearer made-up"); ok && hit.URI != base+tc.want {
				t.Errorf("RED: %s: the endpoint's server was asked for %q, want %q", what, hit.URI, base+tc.want)
			}
		}
	}
}

// A stage's Host is not sent. A stage's Authorization is sent instead of the
// endpoint's token or password, never beside it.
//
// okf-feature: external-endpoints
func TestNamedEndpoint_AStagesHostAndAuthorization(t *testing.T) {
	ep, other := newNamedEndpointServer(t), newNamedEndpointServer(t)
	for _, c := range []struct {
		name string
		data map[string]string
		auth string
	}{
		{"token", map[string]string{"token": "made-up"}, "Bearer made-up"},
		{"user and password", map[string]string{"username": "u", "password": "made-up"}, namedEndpointBasic("u", "made-up")},
		{"password only", map[string]string{"password": "made-up"}, namedEndpointBasic("", "made-up")},
	} {
		c.data["server-url"] = ep.url
		x1106Env(t, "", map[string]map[string]string{x1106Ref: c.data})
		for _, h := range []struct{ header, auth string }{
			{"", c.auth},
			{"Host: " + other.host, c.auth},
			{"host: " + other.host, c.auth},
			{"Authorization: Bearer of-the-stage", "Bearer of-the-stage"},
			{"authorization: Basic of-the-stage", "Basic of-the-stage"},
		} {
			s := x1106Stage("s", http.MethodGet, "/x")
			if h.header != "" {
				s.Headers = []string{h.header}
			}
			x1106Resolve(t, nil, s)
			namedEndpointGot(t, c.name+", header "+h.header, ep, other, h.auth)
		}
	}
}

// These headers arrive as the stage wrote them, beside the endpoint's
// credential, and none of them chooses the server.
//
// okf-feature: external-endpoints
func TestNamedEndpoint_TheHeadersBesideTheCredential(t *testing.T) {
	ep, other := newNamedEndpointServer(t), newNamedEndpointServer(t)
	headers := [][2]string{
		{"X-Forwarded-Host", other.host},
		{"Forwarded", "host=" + other.host},
		{"Proxy-Authorization", "Basic of-the-stage"},
		{"Connection", "X-Made-Up"},
	}
	for _, c := range []struct {
		name string
		data map[string]string
		auth string
	}{
		{"token", map[string]string{"token": "made-up"}, "Bearer made-up"},
		{"password only", map[string]string{"password": "made-up"}, namedEndpointBasic("", "made-up")},
	} {
		c.data["server-url"] = ep.url
		x1106Env(t, "", map[string]map[string]string{x1106Ref: c.data})
		s := x1106Stage("s", http.MethodGet, "/x")
		for _, h := range headers {
			s.Headers = append(s.Headers, h[0]+": "+h[1])
		}
		x1106Resolve(t, nil, s)
		hit, ok := namedEndpointGot(t, c.name, ep, other, c.auth)
		if !ok {
			continue
		}
		for _, h := range headers {
			if got := hit.Header.Values(h[0]); !slices.Equal(got, []string{h[1]}) {
				t.Errorf("RED: %s: the %s that arrived is %q, want %q", c.name, h[0], got, h[1])
			}
		}
	}
}

// The endpoint's server-url and credential change between two calls: each call
// goes to the server of the moment, with the credential of the moment.
//
// okf-feature: external-endpoints
func TestNamedEndpoint_AChangedServerURL(t *testing.T) {
	a, b := newNamedEndpointServer(t), newNamedEndpointServer(t)
	for _, c := range []struct {
		name string
		key  string
		auth func(string) string
	}{
		{"token", "token", func(v string) string { return "Bearer " + v }},
		{"password only", "password", func(v string) string { return namedEndpointBasic("", v) }},
	} {
		for i, to := range []struct {
			ep, other  *namedEndpointServer
			credential string
		}{{a, b, "of-a"}, {b, a, "of-b"}, {a, b, "of-a"}, {b, a, "of-b-new"}} {
			x1106Env(t, "", map[string]map[string]string{x1106Ref: {"server-url": to.ep.url, c.key: to.credential}})
			x1106Resolve(t, nil, x1106Stage("s", http.MethodGet, "/x"))
			namedEndpointGot(t, c.name+", call "+string(rune('1'+i)), to.ep, to.other, c.auth(to.credential))
		}
	}
}
