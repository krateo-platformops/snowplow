package handlers

// refreshes_key_while_derived_test.go — the key changes while it is derived. A key names a
// binding and a class, which are two reads, and the tests change it between them. Over the
// real chain, as refreshes_eviction_test.go.

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/handlers/dispatchers"
	"github.com/krateo-platformops/snowplow/internal/rbac"
	"k8s.io/apimachinery/pkg/runtime/schema"
	dynamicfake "k8s.io/client-go/dynamic/fake"
)

var restActionGVR = schema.GroupVersionResource{Group: "templates.krateo.io", Version: "v1", Resource: "restactions"}

// gvrOf is the kind of the parts that a class of answers is made of.
func gvrOf(class string) schema.GroupVersionResource {
	if class == "restactions" || class == cache.CacheEntryClassRAFullList {
		return restActionGVR
	}
	return panelGVR
}

func asUserA() context.Context {
	return cache.WithInformerOnlyReads(xcontext.BuildContext(context.Background(),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: "userA", Groups: []string{"devs"}})))
}

// keyNow is the key that a part has now, "" for none.
func keyNow(class, name string) string {
	gvr := gvrOf(class)
	key, _ := dispatchers.DeriveSubscriptionKey(asUserA(), dispatchers.SubscriptionCoordinates{Class: class,
		Group: gvr.Group, Version: gvr.Version, Resource: gvr.Resource, Namespace: evictTestNS, Name: name, PerPage: 5, Page: 1})
	return key
}

func coordinateOf(class, name string) map[string]any {
	gvr := gvrOf(class)
	return map[string]any{"class": class, "group": gvr.Group, "version": gvr.Version, "resource": gvr.Resource,
		"namespace": evictTestNS, "name": name, "perPage": 5, "page": 1}
}

// bindingTo gives the person's group a role.
func bindingTo(role, name string) map[string]any {
	b := crb819(name, "devs")
	b["roleRef"].(map[string]any)["name"] = role
	return b
}

func readerOf(class string) string {
	if gvrOf(class) == restActionGVR {
		return "restaction-reader"
	}
	return "panel-reader"
}

// twoReads is one setting: roles for each kind of part, and one for what is in the parts.
type twoReads struct {
	dyn       *dynamicfake.FakeDynamicClient
	delivered atomic.Int64 // events of RBAC objects that have reached snowplow's handler
	late      atomic.Int64 // the handler waits at this one, 0 for none
	atLate    chan struct{}
	goOnLate  chan struct{}
	markers   int
}

func setupTwoReads(t *testing.T, names ...string) *twoReads {
	t.Helper()
	s := &twoReads{dyn: setup819(t, names...), atLate: make(chan struct{}), goOnLate: make(chan struct{})}
	cache.SeedBindingsIndexFromSnapshotForTest(nil)
	for role, gvr := range map[string]schema.GroupVersionResource{"restaction-reader": restActionGVR, "content-reader": {Resource: "configmaps"}} {
		create819(t, s.dyn, cr819GVR, map[string]any{"apiVersion": "rbac.authorization.k8s.io/v1", "kind": "ClusterRole", "metadata": map[string]any{"name": role},
			"rules": []any{map[string]any{"apiGroups": []any{gvr.Group}, "resources": []any{gvr.Resource}, "verbs": []any{"get", "list"}}}})
		awaitPublished(t, role, func(s *cache.RBACSnapshot) bool { return s.ClusterRolesByName[role] != nil })
	}
	if err := cache.Global().WaitRBACQuiescentForTest(10 * time.Second); err != nil {
		t.Fatalf("HARNESS: %v", err)
	}
	t.Cleanup(cache.SetRBACHandlerScheduledHookForTest(func() {
		if n := s.delivered.Add(1); n == s.late.Load() {
			close(s.atLate)
			<-s.goOnLate
		}
	}))
	return s
}

// change makes changes of bindings and returns when they are published and snowplow has noted
// all of them. A binding for nobody comes last: when the handler has been given that one, it is
// done with those before it.
func (s *twoReads) change(t *testing.T, bindings int64, changes func()) {
	t.Helper()
	before := s.delivered.Load()
	changes()
	s.markers++
	marker := fmt.Sprintf("marker-%d", s.markers)
	create819(t, s.dyn, crb819GVR, crb819(marker, "nobody"))
	for end := time.Now().Add(10 * time.Second); s.delivered.Load() < before+bindings+1; time.Sleep(time.Millisecond) {
		if time.Now().After(end) {
			t.Fatalf("HARNESS: %d events of %d were delivered", s.delivered.Load()-before, bindings+1)
		}
	}
	awaitPublished(t, marker, hasCRB(marker))
	if err := cache.Global().WaitRBACQuiescentForTest(10 * time.Second); err != nil {
		t.Fatalf("HARNESS: %v", err)
	}
}

func (s *twoReads) bind(t *testing.T, role, name string) {
	t.Helper()
	s.change(t, 1, func() { create819(t, s.dyn, crb819GVR, bindingTo(role, name)) })
}

// held stops one derivation of a part's key for a stream.
type held struct {
	at, on chan struct{}
	once   atomic.Bool
}

func (h *held) goOn() {
	if h.once.CompareAndSwap(false, true) {
		close(h.on)
	}
}

func (h *held) wait(t *testing.T) {
	t.Helper()
	select {
	case <-h.at:
	case <-time.After(10 * time.Second):
		t.Fatal("HARNESS: no key was derived for the part")
	}
}

// holdRead stops the next derivation when snowplow has just looked whether the part is served,
// with the verdict that is given. For a shared part that is the only look; for the others it is
// the one that finds the binding, and the class is another read.
func holdRead(t *testing.T, class, name string, served bool) *held {
	t.Helper()
	return holdLook(t, class, name, func(o rbac.EvaluateOptions, may bool) bool {
		return may == served && o.SkipBindingUID == (class == cache.CacheEntryClassWidgetContent)
	})
}

// holdLook stops a stream at its next look at the part for which `is` says yes.
func holdLook(t *testing.T, class, name string, is func(rbac.EvaluateOptions, bool) bool) *held {
	t.Helper()
	h := &held{at: make(chan struct{}), on: make(chan struct{})}
	var taken atomic.Bool
	rbac.SetShadowHook(func(ctx context.Context, _ *cache.RBACSnapshot, o rbac.EvaluateOptions, may bool) {
		if o.Name == name && o.Verb == "get" && o.Resource == gvrOf(class).Resource && cache.InformerOnlyReadsFromContext(ctx) &&
			is(o, may) && taken.CompareAndSwap(false, true) {
			close(h.at)
			<-h.on
		}
	})
	rbac.SetShadowParityEnabled(true)
	t.Cleanup(func() {
		h.goOn()
		rbac.SetShadowParityEnabled(false)
		rbac.SetShadowHook(nil)
	})
	return h
}

// A stream opens, and the key changes while it is derived, because another binding is now the
// one that it names. The stream is on the key of now, or an event comes.
func TestRefreshesKey_AnotherBindingWhileAStreamOpens(t *testing.T) {
	for _, class := range []string{"restactions", "widgets", cache.CacheEntryClassRAFullList} {
		t.Run(class, func(t *testing.T) {
			const w = "opens"
			s := setupTwoReads(t, w)
			s.bind(t, readerOf(class), "m-binding") // for a widget "devs-bind" comes first
			known := keyNow(class, w)
			h := holdRead(t, class, w, true)
			done := make(chan struct{})
			go func() {
				defer close(done)
				defer h.goOn()
				h.wait(t)
				s.bind(t, readerOf(class), "a-binding") // the first by its name
			}()
			raw, _ := json.Marshal([]any{coordinateOf(class, w)})
			frames, cancel := openArmedStreamSub(t, refreshServer(t), base64.StdEncoding.EncodeToString(raw), nil)
			defer cancel()
			<-done
			now := keyNow(class, w)
			if now == known || now == "" || known == "" {
				t.Fatalf("HARNESS: the other binding has not changed the key")
			}
			got := drain1324(frames, twice)
			if len(got) == 0 && !cache.HasRefreshSubscriber(now) {
				t.Errorf("RED: %s, the opening: the stream is not on the key of now, and no event comes", class)
			}
			t.Logf("%s, the opening: %d events, on the key of before: %v", class, len(got), len(got) > 0 && got[0] == known)
		})
	}
}
