package api

// named_lists_2018_test.go — #2018: a stage that lists one namespace per element gets the
// lists of the namespaces its elements name, and depends on those and no others, also when
// the list of every namespace is stored and the requester may read it.
//
// The arms run the REAL Resolve over newWorld1883 (a real watcher; widgets in team-a and
// team-b, none in team-c; team-d and team-e do not exist). u375 may list widgets in all
// namespaces, u1883Team only in team-a and team-c.
//
//	A  the answer holds the objects of the named namespaces, as often as they are named.
//	E  the cell depends on the named namespaces: an event marks it only there, after the
//	   resolve and between the read and the Put.
//	N  an object in a named namespace that was empty or did not exist renews the cell.
//	O  every named namespace has its own stored list, and the whole list is not read.
//
// RED before #2018: A, E and O, wherever u375 names less than every namespace. N is a
// guard: a page that depended on every namespace was renewed there too.

import (
	"context"
	"fmt"
	"slices"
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

// whole2018 stores the list in all namespaces.
func whole2018(t *testing.T, w *world1883) string {
	t.Helper()
	got := w.resolve(u375, "L1_2018_whole", nil, list1883("all", p1883Widgets))
	v := jsonOf(t, got.dict["all"])
	if !strings.Contains(v, "widget-team-a") || !strings.Contains(v, "widget-team-b") {
		t.Fatalf("PRE: the list in all namespaces is %s", v)
	}
	if !stored2018("") {
		t.Fatal("PRE: the list in all namespaces is not stored")
	}
	return v
}

// stored2018 reports whether the list of ns ("" = of every namespace) is stored.
func stored2018(ns string) bool {
	_, ok := cache.ResolvedCache().GetNoTouch(cache.ComputeKey(contentKeyInputs(f1WidgetsGVR, ns, "")))
	return ok
}

func TestIssue2018_A_TheAnswerIsThatOfTheNamedNamespaces(t *testing.T) {
	for _, c := range []struct {
		what       string
		user       string
		namespaces []string
		refused    int64
	}{
		{"some namespaces", u375, []string{"team-a", "team-c"}, 0},
		{"the order of the elements", u375, []string{"team-b", "team-a"}, 0},
		{"a namespace named twice", u375, []string{"team-a", "team-c", "team-a"}, 0},
		{"every namespace", u375, []string{"team-a", "team-b", "team-c"}, 0},
		{"only namespaces without objects", u375, []string{"team-c", "team-d"}, 0},
		{"one namespace", u375, []string{"team-a"}, 0},
		{"rights in some namespaces", u1883Team, []string{"team-a", "team-c"}, 0},
		{"rights in some of the named namespaces", u1883Team, []string{"team-a", "team-b", "team-c"}, 1},
	} {
		for _, filter := range []string{"", filter2018} {
			t.Run(fmt.Sprintf("%s/filter=%v", c.what, filter != ""), func(t *testing.T) {
				w := newWorld1883(t)
				whole2018(t, w)
				got := w.resolve(c.user, "L1_2018_a", nil, stage2018(filter, c.namespaces...))
				v := jsonOf(t, got.dict["ra"])
				var edges []string
				for _, ns := range []string{"team-a", "team-b", "team-c", "team-d"} {
					named := 0
					for _, n := range c.namespaces {
						if n == ns && (c.user == u375 || ns != "team-b") {
							named++
						}
					}
					if named > 0 {
						edges = append(edges, "widgets/"+ns+"/*")
					}
					if ns != "team-a" && ns != "team-b" { // these have no objects
						continue
					}
					if n := strings.Count(v, `"widget-`+ns+`"`); n != named {
						t.Errorf("RED: the answer holds the object of %s %d times, want %d: %s", ns, n, named, v)
					}
				}
				if !slices.Equal(got.edges, edges) {
					t.Errorf("RED: the cell depends on %v, want %v", got.edges, edges)
				}
				if got.forb != c.refused {
					t.Errorf("RED: %d elements were refused, want %d", got.forb, c.refused)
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
	s := stage2018("", "team-a", "team-c", "team-a")
	s.UserAccessFilter = &templates.UserAccessFilterSpec{Verb: "list", Group: f1WidgetsGVR.Group, Resource: "widgets", NamespaceFrom: ".metadata.namespace"}
	whole2018(t, w)
	got := jsonOf(t, w.resolve(u375, "L1_2018_uaf", nil, s).dict["ra"])
	if strings.Count(got, `"widget-team-a"`) != 2 || strings.Contains(got, "widget-team-b") {
		t.Errorf("RED: the answer is not that of the named namespaces: %s", got)
	}
}

func TestIssue2018_E_OnlyTheNamedNamespacesRenewTheCell(t *testing.T) {
	for _, user := range []string{u375, u1883Team} {
		t.Run(user, func(t *testing.T) {
			w := newWorld1883(t)
			whole2018(t, w)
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
				whole2018(t, w)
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
			whole2018(t, w)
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

func TestIssue2018_O_EveryNamedNamespaceHasItsOwnStoredList(t *testing.T) {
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
	whole := whole2018(t, w)
	for _, c := range []struct {
		what string
		want []string
	}{
		{"the first time", []string{p1883WidgetsA, p1883WidgetsC}},
		{"the second time", nil}, // from the stored lists
	} {
		reads = nil
		got := w.resolve(u375, "L1_2018_o", nil, stage2018(filter2018, "team-a", "team-c"))
		slices.Sort(reads)
		if !slices.Equal(reads, c.want) || len(w.dialed()) != 0 {
			t.Errorf("RED: %s the stage read %v and dialled %v, want the reads %v", c.what, reads, w.dialed(), c.want)
		}
		if v := jsonOf(t, got.dict["ra"]); !strings.Contains(v, "widget-team-a") || strings.Contains(v, "widget-team-b") {
			t.Errorf("RED: %s the answer is %s", c.what, v)
		}
	}
	for ns, want := range map[string]bool{"team-a": true, "team-b": false, "team-c": true} {
		if stored2018(ns) != want {
			t.Errorf("RED: the list of %s is stored: %v, want %v", ns, !want, want)
		}
	}
	// The stage that names no namespace still gets the whole list.
	if v := jsonOf(t, w.resolve(u375, "L1_2018_o_all", nil, list1883("all", p1883Widgets)).dict["all"]); v != whole {
		t.Errorf("RED: the stored list changed\n got %s\nwant %s", v, whole)
	}
}
