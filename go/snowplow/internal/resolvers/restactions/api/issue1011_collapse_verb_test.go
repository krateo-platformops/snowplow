package api

// issue1011_collapse_verb_test.go — #1011: the cluster-list collapse replaces
// an iterator stage's per-item calls with ONE cluster-scope GET LIST. It is a
// read optimisation, so it may only stand in for calls that are themselves a
// plain GET. Before the fix it had no verb gate: once the cluster-list cell
// was warm, a write iterator (POST per item to a namespaced collection) was
// rewritten into that GET, and its writes were silently never sent (200, an
// empty X-Snowplow-Stage-Outcomes).
//
// The upstream is an httptest server that counts every request by
// "METHOD path"; "sent" is a count at the upstream, never an inference from
// the dict.
//
// #1815 removed the collapse: every iterator item is its own call, whatever
// its verb. The arms below stay as the regression guard on the property #1011
// was about — a non-GET iterator sends every item on every call — and no
// longer need a warm cluster-list cell (there is none). The collapse-only arms
// (R: a read iterator collapses; P: the prewarm roster's verb filter; B: who
// builds the collapsed call) went with the code they pinned.
//
// ARMS
//   W  a write iterator sends every write on every call (two calls).
//   WE the same write iterator through a named endpointRef.
//   H  a HEAD iterator is never rewritten into a GET: every HEAD is sent on
//      every call.

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/krateo-platformops/plumbing/env"
	"github.com/krateo-platformops/plumbing/kubeutil"
	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
)

const (
	ns1011     = "krateo-system"
	extRef1011 = "ext-1011"
	path1011   = `${ "/apis/widgets.krateo.io/v1/namespaces/" + .ns + "/widgets" }`
	iter1011   = `[{"ns":"team-a"},{"ns":"team-b"},{"ns":"team-c"}]`
)

// up1011 is the upstream every stage dials: it counts requests by
// "METHOD path" and answers 200 with an empty list.
type up1011 struct {
	srv   *httptest.Server
	mu    sync.Mutex
	count map[string]int
}

func newUp1011(t *testing.T) *up1011 {
	t.Helper()
	u := &up1011{count: map[string]int{}}
	u.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		u.mu.Lock()
		u.count[r.Method+" "+r.URL.Path]++
		u.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodHead {
			return
		}
		_, _ = w.Write([]byte(`{"apiVersion":"widgets.krateo.io/v1","kind":"WidgetList","metadata":{},"items":[]}`))
	}))
	t.Cleanup(u.srv.Close)
	return u
}

// sent is the number of requests with method to the namespaced widgets path
// of each iterator namespace.
func (u *up1011) sent(method string) int {
	u.mu.Lock()
	defer u.mu.Unlock()
	n := 0
	for _, ns := range []string{"team-a", "team-b", "team-c"} {
		n += u.count[method+" /apis/widgets.krateo.io/v1/namespaces/"+ns+"/widgets"]
	}
	return n
}

// setup1011 builds a cache-on watcher whose user may list widgets
// cluster-wide, and publishes the user's clientconfig and a named endpoint
// Secret, both pointing at u.
func setup1011(t *testing.T, u *up1011) context.Context {
	t.Helper()
	newClusterListWatcher(t)
	t.Setenv("CLIENT_MAX_RETRIES", "0")
	prevTM := env.TestMode()
	env.SetTestMode(true)
	t.Cleanup(func() { env.SetTestMode(prevTM) })
	cache.ResetSecretsInformerForTest()
	cache.ResetSecretsSnapshotForTest()
	own := kubeutil.MakeDNS1123Compatible(clusterListBroadUser) + "-clientconfig"
	cache.PublishSecretsSnapshotForTest(&cache.SecretsSnapshot{ByName: map[string]*corev1.Secret{
		own: {ObjectMeta: authnMeta(ns1011, own, clusterListBroadUser),
			Data: map[string][]byte{"server-url": []byte(u.srv.URL), "token": []byte("tok")}},
		extRef1011: {ObjectMeta: metav1.ObjectMeta{Namespace: ns1011, Name: extRef1011},
			Data: map[string][]byte{"server-url": []byte(u.srv.URL), "token": []byte("ext-tok")}},
	}})
	cache.ForceSecretsCacheReadyForTest(ns1011)
	t.Cleanup(func() { cache.ResetSecretsSnapshotForTest(); cache.ResetSecretsInformerForTest() })
	return ctxWithUser(clusterListBroadUser)
}

func stage1011(verb string) *templates.API {
	s := &templates.API{
		Name:            "notify",
		Verb:            ptr.To(verb),
		Path:            path1011,
		DependsOn:       &templates.Dependency{Iterator: ptr.To(iter1011)},
		ContinueOnError: ptr.To(true),
		ErrorKey:        ptr.To("notifyErr"),
	}
	if verb == http.MethodPost {
		s.Payload = ptr.To(`{"apiVersion":"widgets.krateo.io/v1","kind":"Widget","metadata":{"name":"exported"}}`)
	}
	return s
}

// resolve1011 runs one /call-shaped resolve and returns the stage-outcomes
// header.
func resolve1011(t *testing.T, ctx context.Context, u *up1011, stage *templates.API) string {
	t.Helper()
	ctx, outcomes := WithStageOutcomes(ctx)
	_, _ = ResolveWithFailure(ctx, ResolveOptions{
		RC:                  &rest.Config{Host: u.srv.URL},
		AuthnNS:             ns1011,
		Items:               []*templates.API{stage},
		RESTActionNamespace: ns1011,
		RESTActionName:      "ra-1011",
	})
	raw := outcomes.HeaderValue()
	var rows []json.RawMessage
	if err := json.Unmarshal([]byte(raw), &rows); err != nil {
		t.Fatalf("X-Snowplow-Stage-Outcomes is not a JSON array: %v (%s)", err, raw)
	}
	return raw
}

func writesOnEveryCall1011(t *testing.T, named bool) {
	u := newUp1011(t)
	ctx := setup1011(t, u)
	stage := stage1011(http.MethodPost)
	if named {
		stage.EndpointRef = &templates.Reference{Name: extRef1011, Namespace: ns1011}
	}

	resolve1011(t, ctx, u, stage)
	if n := u.sent(http.MethodPost); n != 3 {
		t.Fatalf("cold call: %d POSTs reached the upstream, want 3 (one per item)", n)
	}
	raw := resolve1011(t, ctx, u, stage)
	if n := u.sent(http.MethodPost) - 3; n != 3 {
		t.Fatalf("#1011 RED: the second call sent %d POSTs, want 3; outcomes %s", n, raw)
	}
	if get := u.sent(http.MethodGet); get != 0 {
		t.Fatalf("a write iterator sent %d per-item GETs; it must send only its writes", get)
	}
}

func TestIssue1011_W_AWriteIteratorSendsEveryWriteOnEveryCall(t *testing.T) {
	writesOnEveryCall1011(t, false)
}

func TestIssue1011_WE_ANamedEndpointWriteIteratorSendsEveryWriteOnEveryCall(t *testing.T) {
	writesOnEveryCall1011(t, true)
}

func TestIssue1011_H_AHeadIteratorIsNotRewrittenIntoAGet(t *testing.T) {
	u := newUp1011(t)
	ctx := setup1011(t, u)
	stage := stage1011(http.MethodHead)
	resolve1011(t, ctx, u, stage)
	raw := resolve1011(t, ctx, u, stage)
	if n := u.sent(http.MethodHead); n != 6 {
		t.Fatalf("a HEAD iterator sent %d HEADs over two calls, want 6 (one per item per call); outcomes %s", n, raw)
	}
	if get := u.sent(http.MethodGet); get != 0 {
		t.Fatalf("a HEAD iterator sent %d GETs; it must never be rewritten into a GET", get)
	}
	if strings.Contains(raw, "notify") {
		t.Fatalf("the HEAD stage reported a failure: %s", raw)
	}
}
