package credhttp

// endpoint_settings_test.go — an endpoint's server-url and proxy-url are checked
// before they are used, and what they hold is in no error and no log line. Every
// value here is made up.

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/plumbing/http/response"
	"github.com/krateo-platformops/plumbing/ptr"
)

const (
	wantServerURLText = "the endpoint's server-url must be an absolute http or https URL with a host, without spaces or line breaks"
	wantProxyURLText  = "the endpoint's proxy-url must be an http, https or socks5 URL with a host and without a path, query, fragment, spaces or line breaks"
)

// settingsServer counts the requests that reach it, on ln or on a loopback port.
func settingsServer(t *testing.T, ln net.Listener) (srv *httptest.Server, hits *atomic.Int64) {
	t.Helper()
	t.Setenv("CLIENT_MAX_RETRIES", "0")
	hits = new(atomic.Int64)
	srv = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{}`)
	}))
	if ln != nil {
		_ = srv.Listener.Close()
		srv.Listener = ln
	}
	srv.Start()
	t.Cleanup(srv.Close)
	return srv, hits
}

func settingsDo(ctx context.Context, ep endpoints.Endpoint, path string) *response.Status {
	return Do(ctx, request.RequestOptions{
		RequestInfo:     request.RequestInfo{Path: path, Verb: ptr.To(http.MethodGet)},
		Endpoint:        &ep,
		ResponseHandler: func(rc io.ReadCloser) error { _, err := io.Copy(io.Discard, rc); return err },
	})
}

func TestEndpointSettings_AServerURLNamesItsOwnHost(t *testing.T) {
	srv, hits := settingsServer(t, nil)
	host := strings.TrimPrefix(srv.URL, "http://")
	_, port, _ := net.SplitHostPort(host)
	for _, serverURL := range []string{"", "/", "//", "http:", "http:/", "http://", "http:///", "https://", "http://:" + port,
		"//" + host, host, "localhost:" + port, "ftp://" + host, "http://made-up@", "http://made-up:1x@" + host + ":made-up", srv.URL + "\x7f"} {
		for _, path := range []string{"", "/x", host + "/x", "/" + host + "/x", "//" + host + "/x"} {
			st := settingsDo(context.Background(), endpoints.Endpoint{ServerURL: serverURL, Token: "made-up"}, path)
			if n := hits.Swap(0); n != 0 {
				t.Errorf("RED: server-url %q with path %q: %d requests were sent", serverURL, path, n)
			}
			if st.Status != response.StatusFailure || st.Message != wantServerURLText {
				t.Errorf("RED: server-url %q with path %q: %s %q, want %q", serverURL, path, st.Status, st.Message, wantServerURLText)
			}
		}
	}
}

func TestEndpointSettings_EveryUsableServerURLStillWorks(t *testing.T) {
	srv, hits := settingsServer(t, nil)
	host := strings.TrimPrefix(srv.URL, "http://")
	_, port, _ := net.SplitHostPort(host)
	usable := map[string]*atomic.Int64{}
	for _, serverURL := range []string{srv.URL, srv.URL + "/", srv.URL + "/base", srv.URL + "/base/", srv.URL + "?a=b", "HTTP://" + host,
		"Http://LocalHost:" + port, "http://made-up:made-up@" + host} {
		usable[serverURL] = hits
	}
	if ln, err := net.Listen("tcp6", "[::1]:0"); err == nil {
		srv6, hits6 := settingsServer(t, ln)
		usable[srv6.URL] = hits6
	} else {
		t.Logf("no IPv6 loopback here, that form was not tried: %v", err)
	}
	for serverURL, n := range usable {
		for _, path := range []string{"", "/x", "x", "//x", "/x?q=1"} {
			if st := settingsDo(context.Background(), endpoints.Endpoint{ServerURL: serverURL}, path); st.Code != http.StatusOK || n.Swap(0) != 1 {
				t.Errorf("RED: server-url %q with path %q was not sent once: %d %q", serverURL, path, st.Code, st.Message)
			}
		}
	}
}

func TestEndpointSettings_AProxyURLIsNotQuoted(t *testing.T) {
	srv, hits := settingsServer(t, nil)
	host := strings.TrimPrefix(srv.URL, "http://")
	_, port, _ := net.SplitHostPort(host)
	for _, proxyURL := range []string{"http://made-up:made-up@proxy.invalid:31 28", "http://made-up:made/up@proxy.invalid", "://made-up",
		"made-up:made-up@proxy.invalid:3128", "ftp://made-up@proxy.invalid", "made-up", "http://proxy.invalid/made-up\x7f", "http://" + host + "\n",
		// The host ends at the first "/", "?" or "#", so this server would be the proxy.
		"http://" + host + "/made-up@proxy.invalid:3128", "http://" + host + "/made-up", "http://" + host + "//",
		"http://" + host + "?made-up@proxy.invalid:3128", "http://" + host + "#made-up@proxy.invalid:3128",
		"http://:" + port, "http://made-up@:" + port, "http://", "http:///", "socks5://"} {
		st := settingsDo(context.Background(), endpoints.Endpoint{ServerURL: srv.URL, ProxyURL: proxyURL, Token: "t"}, "/x")
		if want := "unable to create HTTP Client for endpoint: " + wantProxyURLText; st.Status != response.StatusFailure || st.Message != want {
			t.Errorf("RED: proxy-url %q: %s %q, want %q", proxyURL, st.Status, st.Message, want)
		}
		if n := hits.Swap(0); n != 0 {
			t.Errorf("RED: proxy-url %q: %d requests were sent without the proxy", proxyURL, n)
		}
	}
	// A usable one is used: only the proxy can answer for this name.
	for _, proxyURL := range []string{srv.URL, srv.URL + "/", "http://made-up:made%2Fup@" + host} {
		st := settingsDo(context.Background(), endpoints.Endpoint{ServerURL: "http://origin.invalid", ProxyURL: proxyURL}, "/x")
		if n := hits.Swap(0); st.Code != http.StatusOK || n != 1 {
			t.Errorf("RED: the usable proxy-url %q was not used: %d %q, %d requests", proxyURL, st.Code, st.Message, n)
		}
	}
}

func TestEndpointSettings_ErrorsAndLogsShowTheOriginOnly(t *testing.T) {
	srv, _ := settingsServer(t, nil)
	srv.Close() // nothing listens: the connection is refused
	origin := srv.URL
	ep := endpoints.Endpoint{ServerURL: strings.Replace(origin, "://", "://made-up:made-up@", 1) + "/hook/made-up?made-up=made-up", Debug: true}
	var logs bytes.Buffer
	ctx := xcontext.BuildContext(context.Background(), xcontext.WithLogger(slog.New(slog.NewJSONHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))))
	for path, want := range map[string]string{
		"/x":     `Get "` + origin + `": `,
		"/x#%zz": `invalid URL escape "%zz"`,
	} {
		st := settingsDo(ctx, ep, path)
		if st.Status != response.StatusFailure || !strings.Contains(st.Message, want) || strings.Contains(st.Message, "made-up") {
			t.Errorf("RED: path %q: %q, want it to contain %q and nothing else of the server-url", path, st.Message, want)
		}
	}
	if out := logs.String(); !strings.Contains(out, `"url":"`+origin+`"`) || strings.Contains(out, "made-up") {
		t.Errorf("RED: the debug line must show %q and nothing else of the server-url: %s", origin, out)
	}
}
