package credhttp

// named_endpoint_server_test.go — a call to an endpoint goes to that endpoint's
// server, whatever its path holds, and through the proxy its settings give.

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/plumbing/http/response"
	"github.com/krateo-platformops/plumbing/ptr"
	"k8s.io/client-go/transport"
)

// namedEndpointServer records, for every request that reaches it, the request
// target and the Authorization.
type namedEndpointServer struct {
	url, host string
	mu        sync.Mutex
	hits      []string
}

func newNamedEndpointServer(t *testing.T) *namedEndpointServer {
	t.Helper()
	s := &namedEndpointServer{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		s.hits = append(s.hits, r.RequestURI+" with "+strings.Join(r.Header.Values("Authorization"), " and "))
		s.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{}`)
	}))
	t.Cleanup(srv.Close)
	s.url, s.host = srv.URL, strings.TrimPrefix(srv.URL, "http://")
	return s
}

// take returns the requests since the last call.
func (s *namedEndpointServer) take() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	hits := s.hits
	s.hits = nil
	return hits
}

func namedEndpointDo(ctx context.Context, ep endpoints.Endpoint, path string) *response.Status {
	return Do(ctx, request.RequestOptions{
		RequestInfo: request.RequestInfo{Path: path, Verb: ptr.To(http.MethodGet)},
		Endpoint:    &ep,
	})
}

func TestNamedEndpoint_APathGoesToTheEndpointsServer(t *testing.T) {
	t.Setenv("CLIENT_MAX_RETRIES", "0")
	ep, other := newNamedEndpointServer(t), newNamedEndpointServer(t)
	o := other.host
	for _, tc := range []struct{ path, want string }{ // want "": refused, nothing is sent
		{"@" + o + "/x", "/@" + o + "/x"},
		{`\` + o + "/x", "/%5C" + o + "/x"},
		{`\\` + o + "/x", "/%5C%5C" + o + "/x"},
		{"//" + o + "/x", "//" + o + "/x"},
		{"http://" + o + "/x", "/http://" + o + "/x"},
		{"/x\nHost: " + o, ""},
		{"/x\r\nHost: " + o, ""},
	} {
		st := namedEndpointDo(context.Background(), endpoints.Endpoint{ServerURL: ep.url, Token: "made-up"}, tc.path)
		if n := len(other.take()); n != 0 {
			t.Errorf("RED: path %q: %d requests reached the other server", tc.path, n)
		}
		var want []string
		if tc.want != "" {
			want = []string{tc.want + " with Bearer made-up"}
		}
		if got := ep.take(); !slices.Equal(got, want) {
			t.Errorf("RED: path %q: the endpoint's server got %q, want %q", tc.path, got, want)
		}
		if refused := st.Status == response.StatusFailure; refused != (tc.want == "") {
			t.Errorf("RED: path %q: %s %q", tc.path, st.Status, st.Message)
		}
	}
}

const namedEndpointProxyChild = "SNOWPLOW_NAMED_ENDPOINT_PROXY_CHILD"

// An endpoint that names no proxy is reached through the one of the process's
// environment, one that names its own through that one. net/http reads the
// environment once per process, so the calls are made in a child process. The
// endpoint's server has a name nothing answers for: only a proxy can answer.
func TestNamedEndpoint_TheProxyIsTheEndpointsOrTheEnvironments(t *testing.T) {
	if own := os.Getenv(namedEndpointProxyChild); own != "" {
		namedEndpointProxyCalls(t, own)
		return
	}
	environment, own := newNamedEndpointServer(t), newNamedEndpointServer(t)
	cmd := exec.Command(os.Args[0], "-test.run=^TestNamedEndpoint_TheProxyIsTheEndpointsOrTheEnvironments$", "-test.v")
	cmd.Env = append(os.Environ(), namedEndpointProxyChild+"="+own.url, "CLIENT_MAX_RETRIES=0",
		"HTTP_PROXY="+environment.url, "http_proxy="+environment.url, "HTTPS_PROXY=", "https_proxy=",
		"NO_PROXY=", "no_proxy=", "REQUEST_METHOD=")
	out, err := cmd.CombinedOutput()
	if err != nil || !strings.Contains(string(out), "--- PASS: TestNamedEndpoint_TheProxyIsTheEndpointsOrTheEnvironments") {
		t.Errorf("RED: the calls of the child process failed: %v\n%s", err, out)
	}
	for _, p := range []struct {
		name  string
		proxy *namedEndpointServer
		path  string
	}{{"the environment's proxy", environment, "/names-none"}, {"the endpoint's own proxy", own, "/names-its-own"}} {
		want := []string{
			"http://endpoint.invalid" + p.path + "/do with Bearer made-up",
			"http://endpoint.invalid" + p.path + "/stage with Bearer made-up",
		}
		if got := p.proxy.take(); !slices.Equal(got, want) {
			t.Errorf("RED: %s got %q, want %q", p.name, got, want)
		}
	}
}

// namedEndpointProxyCalls sends one call on each chain an endpoint is sent on.
func namedEndpointProxyCalls(t *testing.T, own string) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, c := range []struct{ path, proxyURL string }{{"/names-none", ""}, {"/names-its-own", own}} {
		ep := endpoints.Endpoint{ServerURL: "http://endpoint.invalid", ProxyURL: c.proxyURL, Token: "made-up"}
		if st := namedEndpointDo(ctx, ep, c.path+"/do"); st.Status == response.StatusFailure {
			t.Errorf("%s: %s", c.path, st.Message)
		}
		proxy, err := EndpointProxy(&ep)
		if err != nil {
			t.Fatal(err)
		}
		rt, err := NewEndpointTransport(&transport.Config{Proxy: proxy, BearerToken: ep.Token})
		if err != nil {
			t.Fatal(err)
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, ep.ServerURL+c.path+"/stage", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := Send(SendSiteStage, &http.Client{Transport: rt}, req)
		if err != nil {
			t.Errorf("%s: %v", c.path, err)
			continue
		}
		_ = resp.Body.Close()
	}
}
