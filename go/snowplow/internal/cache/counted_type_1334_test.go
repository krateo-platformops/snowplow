package cache

// counted_type_1334_test.go: what a caller's request can add to the maps of this
// package by the names it uses (counted_type.go, list_cell.go,
// plurals_resolver.go, type_read.go).
//
//	L  the counters' type label
//	W  the same for a list counted on the wire
//	C  the list cells of a type nothing watches
//	K  the kinds of /api-info/names
//	G  the navigation-discovered groups

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

// caller1334 is the context of a caller's request.
func caller1334() context.Context {
	return WithFallthroughScope(xcontext.BuildContext(context.Background(),
		xcontext.WithUserInfo(jwtutil.UserInfo{Username: "u1334"})), ScopeCallWidgets)
}

func size1334(m interface{ Range(func(k, v any) bool) }) int {
	n := 0
	m.Range(func(_, _ any) bool { n++; return true })
	return n
}

func TestIssue1334_L2_WhatDiscoverySaidCounts(t *testing.T) {
	t.Setenv("CACHE_ENABLED", "true")
	ResetResourceVerbsMemoForTest()
	t.Cleanup(ResetResourceVerbsMemoForTest)
	const listed, other = "g.example/v1, Resource=things", "g.example/v1, Resource=nothings"
	ctx := caller1334()
	if got := CountedType(ctx, listed); got != UnlistedGVR {
		t.Fatalf("PRE: nothing is known yet and the type counts as %q", got)
	}
	holdResourceVerbs("g.example/v1", &metav1.APIResourceList{APIResources: []metav1.APIResource{{Name: "things"}}})
	if got := CountedType(ctx, listed); got != listed {
		t.Errorf("RED: a type that discovery listed for its registration counts as %q", got)
	}
	if got := CountedType(ctx, other); got != UnlistedGVR {
		t.Errorf("RED: an invented name counts as %q", got)
	}
	if got := CountedType(WithDiscoveredTypes(ctx), other); got != other {
		t.Errorf("RED: a type that discovery named to the request itself counts as %q", got)
	}
}

func TestIssue1334_L_ACounterNamesOnlyTheClustersTypes(t *testing.T) {
	c854Anchor(t, 1) // c854GVR is watched
	reset988(t)
	prev := servedTypeName.Load()
	t.Cleanup(func() { servedTypeName.Store(prev) })
	served := schema.GroupVersionResource{Group: "g.example", Version: "v1", Resource: "things"}
	SetServedTypeName(func(gvr schema.GroupVersionResource) (schema.GroupVersionResource, bool) {
		if gvr == served || gvr == served.GroupVersion().WithResource("thing") {
			return served, true
		}
		return gvr, false
	})
	invented := schema.GroupVersionResource{Group: "g.example", Version: "v1", Resource: "nothings"}
	pods := schema.GroupVersionResource{Version: "v1", Resource: "pods"}
	for _, c := range []struct{ name, label, want string }{
		{"watched", c854GVR.String(), c854GVR.String()},
		{"built in", pods.String(), pods.String()},
		{"listed by discovery", served.String(), served.String()},
		{"its singular", served.GroupVersion().WithResource("thing").String(), served.String()},
		{"invented", invented.String(), UnlistedGVR},
		{"invented version", c854GVR.GroupResource().WithVersion("v7").String(), UnlistedGVR},
		{"built-in kind", pods.GroupVersion().WithKind("Pod").String(), pods.GroupVersion().WithKind("Pod").String()},
		{"invented kind", pods.GroupVersion().WithKind("Nothing").String(), UnlistedGVR},
		{"no type", "", ""},
		{"not a type", "x", UnlistedGVR},
	} {
		if got := CountedType(caller1334(), c.label); got != c.want {
			t.Errorf("RED: %s: %q counts as %q, want %q", c.name, c.label, got, c.want)
		}
		if got := CountedType(WithBackgroundResolve(caller1334()), c.label); got != c.label {
			t.Errorf("RED: %s: snowplow's own work counts %q as %q", c.name, c.label, got)
		}
	}

	// Through the counters: both families, and the totals count every one.
	before := FallthroughTotal()
	for i := 0; i < 1000; i++ {
		name := invented.GroupVersion().WithResource(fmt.Sprintf("n%d", i)).String()
		RecordApiserverFallthrough(caller1334(), ReasonClientBuild, name)
		RecordApiserverFallthrough(caller1334(), ReasonResolverPluralsMiss, name)
	}
	if n, d := size1334(&fallthroughCounters), size1334(&diagnosticCounters); n != 1 || d != 1 {
		t.Errorf("RED: 1,000 invented names made %d and %d counter cells, want 1 and 1", n, d)
	}
	if got := FallthroughCount(ScopeCallWidgets, UnlistedGVR, ReasonClientBuild); got != 1000 || FallthroughTotal()-before != 1000 {
		t.Errorf("RED: %d counted as unlisted, total moved by %d, want 1000 and 1000", got, FallthroughTotal()-before)
	}
}

func TestIssue1334_W_AListOnTheWire(t *testing.T) {
	c854Anchor(t, 1)
	reset988(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer srv.Close()
	cli := credhttp.Client(&http.Client{})
	list := func(path string) {
		req, err := http.NewRequestWithContext(caller1334(), http.MethodGet, srv.URL+path, nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := cli.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		_ = resp.Body.Close()
	}
	list("/apis/c854.krateo.io/v1/things")
	for i := 0; i < 200; i++ {
		list(fmt.Sprintf("/apis/g%d.example/v1/things", i))
	}
	got := credhttp.ResolveCollectionLists()
	known := credhttp.ResolveListKey{GVR: c854GVR.String(), Reason: credhttp.ReasonUnattributed}
	other := credhttp.ResolveListKey{GVR: UnlistedGVR, Reason: credhttp.ReasonUnattributed}
	if len(got) != 2 || got[known] != 1 || got[other] != 200 {
		t.Errorf("RED: %v, want the watched type once and 200 lists as unlisted", got)
	}
}

func TestIssue1334_C_NoListCellsForATypeNothingWatches(t *testing.T) {
	c854Anchor(t, 1)
	before := size1334(&listCellsByGVR)
	if before == 0 {
		t.Fatal("PRE: the watched type has no cells")
	}
	for i := 0; i < 100; i++ {
		gvr := c854GVR.GroupVersion().WithResource(fmt.Sprintf("n%d", i))
		BeginListCell("k", gvr, "", c854Funcs()).Abandon()
	}
	if n := size1334(&listCellsByGVR); n != before {
		t.Errorf("RED: %d sets of list cells after 100 names nothing watches, %d before", n, before)
	}
	f := BeginListCell("k", c854GVR, "", c854Funcs())
	if f == nil {
		t.Error("RED: no cell for the watched type")
	}
	f.Abandon()
}

func TestIssue1334_K_AnUnknownKindLeavesNothing(t *testing.T) {
	resetPluralsForTest(t)
	t.Setenv("CACHE_ENABLED", "true")
	fake := &fakeDiscoveryClient{gv: "g.example/v1", resources: []metav1.APIResource{{Name: "things", Kind: "Thing"}}}
	installFakePluralsBuilder(t, fake)
	gv := schema.GroupVersion{Group: "g.example", Version: "v1"}
	for i := 0; i < 100; i++ {
		info, err := PluralFor(caller1334(), gv.WithKind(fmt.Sprintf("N%d", i)), &rest.Config{})
		if err != nil || info.Plural != "" {
			t.Fatalf("PRE: an unknown kind: %+v, %v", info, err)
		}
	}
	if f, r, c := size1334(&pluralsStore), size1334(&pluralsKindReverseStore), size1334(&fallthroughCounters); f != 0 || r != 0 || c != 1 {
		t.Errorf("RED: 100 unknown kinds left %d kinds, %d types and %d counter cells, want 0, 0 and 1", f, r, c)
	}
	// Installed since: found at once.
	fake.resources = append(fake.resources, metav1.APIResource{Name: "n7s", Kind: "N7"})
	if info, err := PluralFor(caller1334(), gv.WithKind("N7"), &rest.Config{}); err != nil || info.Plural != "n7s" {
		t.Errorf("RED: a kind installed since: %+v, %v", info, err)
	}
}

func TestIssue1334_G_AGroupJoinsWithItsType(t *testing.T) {
	rw, _ := c854Anchor(t, 1)
	ResetNavigationDiscoveredGroupsForTest()
	t.Cleanup(ResetNavigationDiscoveredGroupsForTest)
	rw.SetDiscoveryClient(noTypes1334{})
	for i := 0; i < 100; i++ {
		gvr := schema.GroupVersionResource{Group: fmt.Sprintf("g%d.example", i), Version: "v1", Resource: "things"}
		if added, synced := rw.EnsureNavigatedType(caller1334(), gvr); added || synced == nil {
			t.Fatalf("RED: %v: added %v, channel %v", gvr, added, synced)
		}
	}
	if got := NavigationDiscoveredGroupsSnapshot(); len(got) != 0 {
		t.Errorf("RED: %d groups after 100 names discovery doesn't list", len(got))
	}
	rw.RemoveResourceType(c854GVR)
	if rw.GroupRegistered(c854GVR.Group) {
		t.Error("RED: a group without a registered type counts as registered")
	}
	rw.EnsureNavigatedType(WithBackgroundResolve(caller1334()), c854GVR)
	if !rw.GroupRegistered(c854GVR.Group) || !IsNavigationDiscoveredGroup(c854GVR.Group) {
		t.Error("RED: a registered type left its group out")
	}
}

// noTypes1334 is a discovery that knows no group/version, and fails on the groups.
type noTypes1334 struct{}

func (noTypes1334) ServerResourcesForGroupVersion(gv string) (*metav1.APIResourceList, error) {
	return nil, fmt.Errorf("no %s", gv)
}
