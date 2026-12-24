package api

// shared_list_2018_test.go — #2018: elements that each LIST one namespace of a type and
// share one read of the type's list get what separate lists give, and nothing else.
//
// The arms run the REAL Resolve over newWorld1883 (a real watcher; widgets in team-a and
// team-b, none in team-c; team-d and team-e do not exist). u375 may list widgets in all
// namespaces, u1883Team only in team-a and team-c, so its elements never share a read.
//
//	A  the answer equals the answer of separate lists, byte for byte.
//	E  the cell depends on the named namespaces: an event marks it only there, after the
//	   resolve and between the read and the Put.
//	N  an object in a named namespace that was empty or did not exist renews the cell.
//	O  many namespaces are one read, and no part of a list is stored.

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/krateo-platformops/plumbing/endpoints"
	httpcall "github.com/krateo-platformops/plumbing/http/request"
	"github.com/krateo-platformops/plumbing/ptr"
	templates "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
)

const filter2018 = `[.ra.items[] | {ns: .metadata.namespace, name: .metadata.name}]`

func stage2018(filter string, namespaces ...string) *templates.API {
	elements := make([]string, len(namespaces))
	for i, ns := range namespaces {
		elements[i] = fmt.Sprintf(`{"ns":%q}`, ns)
	}
	s := iter1883("ra", `${ "/apis/widgets.krateo.io/v1/namespaces/" + .ns + "/widgets" }`, "["+strings.Join(elements, ",")+"]", "")
	if filter != "" {
		s.Filter = ptr.To(filter)
	}
	return s
}

// separate2018 answers the stage without a shared read.
func separate2018(w *world1883, user, key string, stage *templates.API) out1883 {
	prev := clusterListCollapseEnabled
	clusterListCollapseEnabled = false
	defer func() { clusterListCollapseEnabled = prev }()
	return w.resolve(user, key, nil, stage)
}

// warm2018 stores the list in all namespaces, which the stages share from then on.
func warm2018(t *testing.T, w *world1883) string {
	t.Helper()
	withClusterListCollapseEnabledForTest(t)
	got := w.resolve(u375, "L1_2018_warm", nil, list1883("all", p1883Widgets))
	v := jsonOf(t, got.dict["all"])
	if !strings.Contains(v, "widget-team-a") || !strings.Contains(v, "widget-team-b") {
		t.Fatalf("PRE: the list in all namespaces is %s", v)
	}
	return v
}

func shared2018() uint64 { n, _ := cache.ClusterListCellCounters(); return n }

func TestIssue2018_A_TheAnswerIsThatOfSeparateLists(t *testing.T) {
	for _, c := range []struct {
		what       string
		user       string
		namespaces []string
		shares     bool // the elements share one read
	}{
		{"some namespaces", u375, []string{"team-a", "team-c"}, true},
		{"the order of the elements", u375, []string{"team-b", "team-a"}, true},
		{"a namespace named twice", u375, []string{"team-a", "team-c", "team-a"}, true},
		{"every namespace", u375, []string{"team-a", "team-b", "team-c"}, true},
		{"only namespaces without objects", u375, []string{"team-c", "team-d"}, true},
		{"one namespace", u375, []string{"team-a"}, false},
		{"one namespace named twice", u375, []string{"team-a", "team-a"}, false},
		{"no namespace", u375, nil, false},
		{"rights in some namespaces", u1883Team, []string{"team-a", "team-c"}, false},
		{"rights in some of the named namespaces", u1883Team, []string{"team-a", "team-b", "team-c"}, false},
	} {
		for _, filter := range []string{"", filter2018} {
			t.Run(fmt.Sprintf("%s/filter=%v", c.what, filter != ""), func(t *testing.T) {
				w := newWorld1883(t)
				warm2018(t, w)
				want := separate2018(w, c.user, "L1_2018_separate", stage2018(filter, c.namespaces...))
				before := shared2018()
				got := w.resolve(c.user, "L1_2018_shared", nil, stage2018(filter, c.namespaces...))
				if used := shared2018() - before; (used == 1) != c.shares {
					t.Fatalf("PRE: the stage took the shared read %d times, want it: %v", used, c.shares)
				}
				if g, s := jsonOf(t, got.dict), jsonOf(t, want.dict); g != s {
					t.Errorf("RED: the answer differs from that of separate lists\n got %s\nwant %s", g, s)
				}
				if got.header != want.header || got.unread != want.unread || got.forb != want.forb {
					t.Errorf("RED: header %q, unread %q, refused %d; separate lists: %q, %q, %d",
						got.header, got.unread, got.forb, want.header, want.unread, want.forb)
				}
				if g, s := strings.Join(got.edges, " "), strings.Join(want.edges, " "); g != s {
					t.Errorf("RED: the cell depends on [%s], with separate lists on [%s]", g, s)
				}
				// Independent of the comparison: nothing of a namespace nobody named.
				v := jsonOf(t, got.dict["ra"])
				for _, ns := range []string{"team-a", "team-b"} {
					named := strings.Contains(strings.Join(c.namespaces, " "), ns) && (c.user == u375 || ns == "team-a")
					if strings.Contains(v, "widget-"+ns) != named {
						t.Errorf("RED: the answer holds the object of %s: %v, want %v: %s", ns, !named, named, v)
					}
				}
			})
		}
	}
}

// A, with a userAccessFilter: its refilter narrows each element's list in place.
func TestIssue2018_A_AFilteredStageThatNamesANamespaceTwice(t *testing.T) {
	w := newWorld1883(t)
	t.Cleanup(SetServiceAccountEndpointForTest(func() (*endpoints.Endpoint, error) {
		return &endpoints.Endpoint{ServerURL: "http://test.invalid", Token: "sa"}, nil
	}))
	stage := func() *templates.API {
		s := stage2018("", "team-a", "team-c", "team-a")
		s.UserAccessFilter = &templates.UserAccessFilterSpec{Verb: "list", Group: f1WidgetsGVR.Group, Resource: "widgets", NamespaceFrom: ".metadata.namespace"}
		return s
	}
	warm2018(t, w)
	want := jsonOf(t, separate2018(w, u375, "L1_2018_uaf_separate", stage()).dict)
	before := shared2018()
	got := jsonOf(t, w.resolve(u375, "L1_2018_uaf", nil, stage()).dict)
	if shared2018() != before+1 {
		t.Fatal("PRE: the stage did not take the shared read")
	}
	if got != want || strings.Count(got, "widget-team-a") != 2 || strings.Contains(got, "widget-team-b") {
		t.Errorf("RED: the answer differs from that of separate lists\n got %s\nwant %s", got, want)
	}
}

func TestIssue2018_E_OnlyTheNamedNamespacesRenewTheCell(t *testing.T) {
	for _, user := range []string{u375, u1883Team} {
		t.Run(user, func(t *testing.T) {
			w := newWorld1883(t)
			warm2018(t, w)
			const key = "L1_2018_e"
			got := w.resolve(user, key, nil, stage2018(filter2018, "team-a", "team-c"))
			if want := "widgets/team-a/* widgets/team-c/*"; strings.Join(got.edges, " ") != want {
				t.Errorf("RED: the cell depends on %v, want %s", got.edges, want)
			}
			hook, marks := depRecordCapturedHook()
			cache.Deps().SetRefreshHook(hook)
			for _, c := range []struct {
				namespace string
				want      int
			}{{"team-b", 0}, {"team-e", 0}, {"team-a", 1}, {"team-c", 1}} {
				before := fc3CountKey(marks(), key)
				cache.Deps().OnAdd(f1WidgetsGVR, c.namespace, "new-"+c.namespace)
				if n := fc3CountKey(marks(), key) - before; n != c.want {
					t.Errorf("RED: a write in %s marked the cell %d times, want %d", c.namespace, n, c.want)
				}
			}
		})
	}
}

// The write comes after the read and before the Put, when the cell is not stored yet:
// the check at the Put decides.
func TestIssue2018_E_AWriteBeforeThePut(t *testing.T) {
	for _, user := range []string{u375, u1883Team} {
		for _, c := range []struct {
			namespace string
			want      int
		}{{"team-b", 0}, {"team-a", 1}, {"team-c", 1}} {
			t.Run(user+"/"+c.namespace, func(t *testing.T) {
				w := newWorld1883(t)
				warm2018(t, w)
				remarks := observeRemarks375(t)
				const key = "L1_2018_put"
				store := cache.ResolvedCache()
				gen := store.CaptureGen(key)
				got := w.resolve(user, key, nil, stage2018(filter2018, "team-a", "team-c"))
				cache.BumpCoordinateForTest(f1WidgetsGVR, c.namespace, "new")
				if !store.PutResolvedIfGen(got.ctx, fixtureStoreVerdict, key, &cache.ResolvedEntry{RawJSON: []byte(`{}`)}, gen) {
					t.Fatal("PRE: the Put was refused")
				}
				if n := remarks.get(key); n != c.want {
					t.Errorf("RED: a write in %s during the resolve renews the cell %d times, want %d", c.namespace, n, c.want)
				}
			})
		}
	}
}

func TestIssue2018_N_AnEmptyNamedNamespaceRenewsTheCell(t *testing.T) {
	for _, c := range []struct{ user, namespace string }{
		{u375, "team-c"},
		{u375, "team-d"}, // does not exist yet
		{u1883Team, "team-c"},
	} {
		t.Run(c.user+"/"+c.namespace, func(t *testing.T) {
			w := newWorld1883(t)
			warm2018(t, w)
			const key = "L1_2018_n"
			got := w.resolve(c.user, key, nil, stage2018(filter2018, "team-a", c.namespace))
			if v := jsonOf(t, got.dict["ra"]); strings.Contains(v, c.namespace) {
				t.Fatalf("PRE: %s is not empty: %s", c.namespace, v)
			}
			hook, marks := depRecordCapturedHook()
			cache.Deps().SetRefreshHook(hook)
			churn375(t, w.dyn, f1WidgetsGVR, "Widget", c.namespace, "first")
			wait1883(t, "the first object of "+c.namespace+" to mark the cell", func() bool { return fc3CountKey(marks(), key) > 0 })
			got = w.resolve(c.user, key, nil, stage2018(filter2018, "team-a", c.namespace))
			if v := jsonOf(t, got.dict["ra"]); !strings.Contains(v, `"first"`) {
				t.Errorf("RED: the renewed answer does not hold the new object: %s", v)
			}
		})
	}
}

func TestIssue2018_O_OneReadAndNoStoredPart(t *testing.T) {
	w := newWorld1883(t)
	prev := dispatchViaInformerFn
	defer func() { dispatchViaInformerFn = prev }()
	var mu sync.Mutex
	var reads []string
	dispatchViaInformerFn = func(ctx context.Context, call httpcall.RequestOptions) ([]byte, bool, context.Context) {
		mu.Lock()
		reads = append(reads, call.Path)
		mu.Unlock()
		return prev(ctx, call)
	}
	whole := warm2018(t, w)
	if len(reads) != 1 {
		t.Fatalf("PRE: the list in all namespaces took the reads %v", reads)
	}
	for _, namespaces := range [][]string{{"team-a", "team-b", "team-c", "team-d"}, {"team-a", "team-c"}} {
		stats, before := cache.ResolvedCache().Stats(), shared2018()
		got := w.resolve(u375, "L1_2018_o", nil, stage2018(filter2018, namespaces...))
		if len(reads) != 1 || len(w.dialed()) != 0 {
			t.Errorf("RED: %v took the reads %v and the dials %v, want none", namespaces, reads[1:], w.dialed())
		}
		if hits := cache.ResolvedCache().Stats().HitTotal - stats.HitTotal; hits != 1 || shared2018() != before+1 {
			t.Errorf("RED: %v read %d stored lists, want one", namespaces, hits)
		}
		if v := jsonOf(t, got.dict["ra"]); !strings.Contains(v, "widget-team-a") {
			t.Errorf("the answer is %s", v)
		}
		for _, ns := range namespaces {
			if _, ok := cache.ResolvedCache().GetNoTouch(cache.ComputeKey(contentKeyInputs(f1WidgetsGVR, ns, ""))); ok {
				t.Errorf("RED: a list of %s was stored", ns)
			}
		}
	}
	// The stage that names no namespace, and one with other rights, still get theirs.
	if v := jsonOf(t, w.resolve(u375, "L1_2018_o_all", nil, list1883("all", p1883Widgets)).dict["all"]); v != whole {
		t.Errorf("RED: the stored list changed\n got %s\nwant %s", v, whole)
	}
	if got := w.resolve(u1883Team, "L1_2018_o_team", nil, stage2018("", "team-a", "team-b")); got.forb != 1 ||
		!strings.Contains(jsonOf(t, got.dict["ra"]), "widget-team-a") || strings.Contains(jsonOf(t, got.dict["ra"]), "widget-team-b") {
		t.Errorf("RED: a requester without the right to team-b got %s (refused %d)", jsonOf(t, got.dict["ra"]), got.forb)
	}
}
