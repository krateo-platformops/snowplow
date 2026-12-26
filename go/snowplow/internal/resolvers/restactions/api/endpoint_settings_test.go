//go:build unit
// +build unit

package api

// endpoint_settings_test.go — a stage whose endpoint has an unusable server-url
// or proxy-url says which setting is wrong and on which stage, never what it
// holds. Every value here is made up.

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/endpoints"
	httpcall "github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/plumbing/http/response"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"github.com/krateo-platformops/snowplow/internal/tracing"
	"go.opentelemetry.io/otel"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"k8s.io/client-go/rest"
)

const (
	wantServerURLText = "the endpoint's server-url must be an absolute http or https URL with a host, without spaces or line breaks"
	wantProxyURLText  = "the endpoint's proxy-url must be an http, https or socks5 URL with a host and without a path, query, fragment, spaces or line breaks"
)

func settingsServer(t *testing.T) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	ac6FailFast(t)
	hits := new(atomic.Int64)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{}`)
	}))
	t.Cleanup(srv.Close)
	return srv, hits
}

func settingsFetch(ep endpoints.Endpoint, path string) (*response.Status, error) {
	st, _, _, err := httpFetchAllowingNonJSON(context.Background(), httpcall.RequestOptions{
		Endpoint:    &ep,
		RequestInfo: httpcall.RequestInfo{Verb: ptr.To(http.MethodGet), Path: path},
	})
	return st, err
}

func TestEndpointSettings_AStagesServerURLNamesItsOwnHost(t *testing.T) {
	srv, hits := settingsServer(t)
	host := strings.TrimPrefix(srv.URL, "http://")
	for _, serverURL := range []string{"", "http:", "http://", "//" + host, "ftp://" + host, "http://made-up:made/up@" + host} {
		for _, path := range []string{"/x", host + "/x", "//" + host + "/x"} {
			st, err := settingsFetch(endpoints.Endpoint{ServerURL: serverURL, Token: "made-up"}, path)
			if n := hits.Swap(0); n != 0 {
				t.Errorf("RED: server-url %q with path %q: %d requests were sent", serverURL, path, n)
			}
			if err == nil || err.Error() != wantServerURLText || st.Status != response.StatusFailure || st.Message != wantServerURLText {
				t.Errorf("RED: server-url %q with path %q: %+v, %v; want %q", serverURL, path, st, err, wantServerURLText)
			}
		}
	}
	for _, serverURL := range []string{srv.URL, srv.URL + "/base/", "HTTP://" + host} {
		if st, err := settingsFetch(endpoints.Endpoint{ServerURL: serverURL, Token: "t"}, "/x"); err != nil || st.Status == response.StatusFailure || hits.Swap(0) != 1 {
			t.Errorf("RED: server-url %q was not used: %+v, %v", serverURL, st, err)
		}
	}
}

// Each builder of a stage's client: snowplow's own, plumbing's for a shape
// snowplow does not build, and plumbing's for settings snowplow cannot read.
func TestEndpointSettings_AStagesProxyURLIsNotQuoted(t *testing.T) {
	srv, hits := settingsServer(t)
	host := strings.TrimPrefix(srv.URL, "http://")
	for name, ep := range map[string]endpoints.Endpoint{
		"own":                   {ServerURL: srv.URL, Token: "t"},
		"plumbing's by shape":   {ServerURL: srv.URL, Password: "p"},
		"plumbing's by content": {ServerURL: srv.URL, Token: "t", CertificateAuthorityData: "!!! not a CA !!!"},
	} {
		for _, proxyURL := range []string{"http://made-up:made-up@proxy.invalid:31 28", "made-up:made-up@proxy.invalid:3128", "ftp://made-up@proxy.invalid",
			"http://" + host + "/made-up@proxy.invalid:3128", "http://" + host[strings.LastIndex(host, ":"):]} {
			ep.ProxyURL = proxyURL
			st, err := settingsFetch(ep, "/x")
			if n := hits.Swap(0); n != 0 {
				t.Errorf("RED: %s, proxy-url %q: %d requests were sent without the proxy", name, proxyURL, n)
			}
			if want := "unable to create HTTP Client for endpoint: " + wantProxyURLText; err == nil || err.Error() != want || st.Message != want {
				t.Errorf("RED: %s, proxy-url %q: %+v, %v; want %q", name, proxyURL, st, err, want)
			}
		}
		ep.ServerURL = "http://origin.invalid" // only the proxy can answer for this name
		for _, proxyURL := range []string{srv.URL, srv.URL + "/"} {
			ep.ProxyURL = proxyURL
			if st, err := settingsFetch(ep, "/x"); err != nil || st.Status == response.StatusFailure || hits.Swap(0) != 1 {
				t.Errorf("RED: %s: the usable proxy-url %q was not used: %+v, %v", name, proxyURL, st, err)
			}
		}
	}
}

func TestEndpointSettings_AFailedStageNamesTheSettingNotItsValue(t *testing.T) {
	srv, _ := settingsServer(t)
	srv.Close() // nothing listens: the connection is refused
	hook := strings.Replace(srv.URL, "://", "://made-up:made-up@", 1) + "/hook/made-up?made-up=made-up"
	for name, c := range map[string]struct {
		ep         endpoints.Endpoint
		want, host string
	}{
		"refused connection":  {endpoints.Endpoint{ServerURL: hook}, `Get "` + srv.URL + `": `, srv.URL},
		"unusable server-url": {endpoints.Endpoint{ServerURL: "http://made-up:made/up@h.invalid"}, wantServerURLText, "<unparseable>"},
		"unusable proxy-url":  {endpoints.Endpoint{ServerURL: hook, ProxyURL: "made-up:made-up@proxy.invalid:3128"}, wantProxyURLText, srv.URL},
	} {
		for _, goesOn := range []bool{true, false} {
			rec := &s503Capture{}
			ctx := xcontext.BuildContext(context.Background(),
				xcontext.WithUserInfo(jwtutil.UserInfo{Username: "settings-user"}),
				xcontext.WithLogger(slog.New(rec.handler())))
			ctx = cache.WithInternalEndpoint(ctx, &c.ep)
			answer, failure := ResolveWithFailure(ctx, ResolveOptions{
				RC: &rest.Config{},
				Items: []*templates.API{{Name: "stage-a", Path: "/x", Verb: ptr.To(http.MethodGet),
					ContinueOnError: ptr.To(goesOn), ErrorKey: ptr.To("stageErr")}},
				RESTActionNamespace: "ns-a", RESTActionName: "action-a",
			})
			said, _ := json.Marshal(answer["stageErr"])
			plain := strings.ReplaceAll(string(said), `\"`, `"`)
			if !strings.Contains(plain, c.want) || strings.Contains(plain, "made-up") {
				t.Errorf("RED: %s: the answer has %s, want %q and nothing the settings hold", name, said, c.want)
			}
			if goesOn == (failure != nil) {
				t.Errorf("PRE: %s: continueOnError=%v and failure %+v", name, goesOn, failure)
			}
			if failure != nil && strings.Contains(failure.Message, "made-up") {
				t.Errorf("RED: %s: the stage's failure quotes a setting: %s", name, failure.Message)
			}
			line := 0
			for _, r := range rec.snapshot() {
				if strings.Contains(r.all, "made-up") || strings.Contains(r.all, "made/up") {
					t.Errorf("RED: %s: a log line quotes a setting: %s", name, r.all)
				}
				if r.msg == "api call response failure" {
					line++
					if a := r.attrs; !strings.Contains(a["err"], c.want) || a["host"] != c.host || a["name"] != "stage-a" || a["restaction_namespace"] != "ns-a" || a["restaction_name"] != "action-a" {
						t.Errorf("RED: %s: the failure line must name the stage, its RESTAction, %q and %q: %s", name, c.host, c.want, r.all)
					}
				}
			}
			if line != 1 {
				t.Errorf("RED: %s: %d failure lines, want 1", name, line)
			}
		}
	}
}

// Each request of a call to a named endpoint, a redirect's and a retry's included, has a span
// with the endpoint's origin. A call to the cluster's own API server keeps its path.
func TestEndpointSettings_ASpanOfANamedEndpointShowsItsOrigin(t *testing.T) {
	ac6FailFast(t)
	t.Setenv(tracing.EnvTracingEnabled, "true")
	exp := tracetest.NewInMemoryExporter()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSyncer(exp))
	prev := otel.GetTracerProvider()
	otel.SetTracerProvider(tp)
	t.Cleanup(func() { otel.SetTracerProvider(prev); _ = tp.Shutdown(context.Background()) })
	var again atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/again") && again.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/moved") {
			http.Redirect(w, r, "/hook/made-up/x?made-up=made-up", http.StatusFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{}`)
	}))
	t.Cleanup(srv.Close)
	urls := func(ctx context.Context, path string) (out []string) {
		exp.Reset()
		_, _, _, _ = httpFetchAllowingNonJSON(ctx, httpcall.RequestOptions{
			Endpoint:    &endpoints.Endpoint{ServerURL: srv.URL + "/hook/made-up", Token: "t"},
			RequestInfo: httpcall.RequestInfo{Verb: ptr.To(http.MethodGet), Path: path},
		})
		for _, s := range exp.GetSpans() {
			for _, a := range s.Attributes {
				if a.Key == "url.full" {
					out = append(out, a.Value.AsString())
				}
			}
			if raw, _ := json.Marshal(s.Attributes); path != "/own" && strings.Contains(s.Name+s.Status.Description+string(raw), "made-up") {
				t.Errorf("RED: a span shows a setting: %s %s %s", s.Name, s.Status.Description, raw)
			}
		}
		return out
	}
	if got := strings.Join(urls(credhttp.WithHeldCredential(context.Background()), "/own"), " "); got != srv.URL+"/hook/made-up/own" {
		t.Errorf("RED: the span of the cluster's own call has %q, want its URL", got)
	}
	named := credhttp.WithHeldCredentialValue(context.Background(), false)
	if got := strings.Join(urls(named, "/moved?q=1"), " "); got != srv.URL+" "+srv.URL {
		t.Errorf("RED: the spans have %q, want %q twice", got, srv.URL)
	}
	t.Setenv("CLIENT_MAX_RETRIES", "1") // 503, then 200
	if got := strings.Join(urls(named, "/again"), " "); got != srv.URL+" "+srv.URL || again.Load() != 2 {
		t.Errorf("RED: the spans of a call sent again have %q after %d requests, want %q twice", got, again.Load(), srv.URL)
	}
	t.Setenv("CLIENT_MAX_RETRIES", "0")
	srv.Close() // a connection that is refused has a span too
	if got := strings.Join(urls(named, "/x"), " "); got != srv.URL {
		t.Errorf("RED: the span of a refused connection has %q, want %q", got, srv.URL)
	}
}
