package api

// s7_freshness_1664_test.go — #1664: the S7 RESTAction's GET stage on the
// caller's own ConfigMap records its dependency edge on the exact coordinate
// (gvr, ns, name) WHETHER OR NOT the object exists. The edge is recorded from
// the stage path before the dial, so a 404 that errorKey maps to a default
// keeps the edge, and a later CREATE of that name marks the cell (the cache
// half: TestS7Freshness_* in internal/cache).
//
// Driven through the real api.Resolve over a real httptest apiserver, with the
// stage dialled as the caller (no endpointRef) and the path built with sha256.

import (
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
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

const (
	s7Ns   = "krateo-user-layouts"
	s7User = "alice"
	// first 16 hex of sha256("alice")
	s7Hash = "2bd806c97f0e00af"
)

func TestS7Freshness_404StageRecordsTheEdge(t *testing.T) {
	var mu sync.Mutex
	exists := false
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		mu.Lock()
		ok := exists
		mu.Unlock()
		if !strings.HasSuffix(r.URL.Path, "/configmaps/dashboard-"+s7Hash) || !ok {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}`))
			return
		}
		_, _ = w.Write([]byte(`{"apiVersion":"v1","kind":"ConfigMap","metadata":{"namespace":"` + s7Ns + `","name":"dashboard-` + s7Hash + `"}}`))
	}))
	t.Cleanup(srv.Close)

	t.Setenv("CLIENT_MAX_RETRIES", "0")
	watcher1080(t) // CACHE_ENABLED=true and a synced watcher
	prevTM := env.TestMode()
	env.SetTestMode(true)
	t.Cleanup(func() { env.SetTestMode(prevTM) })
	cache.ResetSecretsInformerForTest()
	cache.ResetSecretsSnapshotForTest()
	secret := kubeutil.MakeDNS1123Compatible(s7User) + "-clientconfig"
	cache.PublishSecretsSnapshotForTest(&cache.SecretsSnapshot{ByName: map[string]*corev1.Secret{
		secret: {ObjectMeta: authnMeta("krateo-system", secret, s7User),
			Data: map[string][]byte{"server-url": []byte(srv.URL), "token": []byte("tok")}},
	}})
	cache.ForceSecretsCacheReadyForTest("krateo-system")
	t.Cleanup(func() { cache.ResetSecretsSnapshotForTest(); cache.ResetSecretsInformerForTest() })
	cache.ResetDepsForTest()
	t.Cleanup(cache.ResetDepsForTest)

	stage := &templates.API{
		Name: "layout", Verb: ptr.To(http.MethodGet),
		Path:            `${ "/api/v1/namespaces/` + s7Ns + `/configmaps/dashboard-" + (.username | sha256 | .[0:16]) }`,
		ContinueOnError: ptr.To(true), ErrorKey: ptr.To("layoutError"),
	}
	const l1Key = "L1-s7-ra-cell"
	ctx := cache.WithL1KeyContext(ctxWithUser(s7User, "devs"), l1Key)
	dict := Resolve(ctx, ResolveOptions{
		RC: &rest.Config{Host: srv.URL}, AuthnNS: "krateo-system", Items: []*templates.API{stage},
		Extras:              map[string]any{"username": s7User},
		RESTActionNamespace: "krateo-system", RESTActionName: "layout",
	})

	if dict["layoutError"] == nil {
		t.Fatalf("PRE: the 404 must reach errorKey, dict=%v", dict)
	}
	want := cache.DepKey{GVR: schema.GroupVersionResource{Version: "v1", Resource: "configmaps"},
		Namespace: s7Ns, Name: "dashboard-" + s7Hash}
	var found bool
	for _, e := range cache.Deps().EdgesUnder(l1Key) {
		found = found || e == want
	}
	if !found {
		t.Fatalf("a 404 GET of the caller's own ConfigMap recorded no edge on %+v (edges: %+v): a later CREATE would not mark the cell",
			want, cache.Deps().EdgesUnder(l1Key))
	}

	// The CREATE: the exact edge marks the cell and enqueues the refresher.
	var enq []string
	var emu sync.Mutex
	cache.Deps().SetRefreshHook(func(k string, _ schema.GroupVersionResource) {
		emu.Lock()
		enq = append(enq, k)
		emu.Unlock()
	})
	mu.Lock()
	exists = true
	mu.Unlock()
	if n := cache.Deps().OnAdd(want.GVR, want.Namespace, want.Name); n != 1 {
		t.Fatalf("a CREATE of the missing object marked %d cells, want 1", n)
	}
	emu.Lock()
	defer emu.Unlock()
	if len(enq) != 1 || enq[0] != l1Key {
		t.Fatalf("the refresher was enqueued with %v, want [%s]", enq, l1Key)
	}
}
