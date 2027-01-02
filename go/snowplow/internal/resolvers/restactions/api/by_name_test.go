// by_name_test.go: a list with fieldSelector=metadata.name=<x> looks the name up
// in the informer's store. The answer is, byte for byte, the one that reading the
// whole partition and filtering it gives (byNameWhole, the way it was), for the
// person's own read, for the part that people share, for the refresher's read and
// for the incremental list cell.
package api

import (
	"context"
	"fmt"
	"math/rand"
	"net/http"
	"net/url"
	"reflect"
	"strings"
	"testing"

	"github.com/krateo-platformops/snowplow/internal/cache"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/rest"
)

// byNameWhole answers path from the WHOLE partition: read it, apply the whole
// selector, apply the person's rights, render.
func byNameWhole(t *testing.T, ctx context.Context, rw *cache.ResourceWatcher, path string, shared bool) ([]byte, error) {
	t.Helper()
	gvr, ns, name, ok := cache.ParseAPIServerPathToDep(path)
	q := planListQuery(path, true, ns != "")
	if !ok || name != "" || !q.applicable {
		t.Fatalf("PRECONDITION: %s is no list that the informer answers", path)
	}
	apiVersion, listKind := gvr.GroupVersion().String(), listKindForResource(gvr.Resource)
	if shared {
		raws, ok := rw.ListRawServable(ctx, gvr, ns)
		if !ok {
			t.Fatalf("PRECONDITION: %s is not servable", gvr)
		}
		kept, ok := q.filterRaw(raws)
		if !ok {
			t.Fatalf("PRECONDITION: %s: an object does not decode", path)
		}
		out, err := marshalAsListRaw(apiVersion, listKind, kept)
		if err != nil {
			t.Fatal(err)
		}
		return out, nil
	}
	items, ok := rw.ListObjectsServable(ctx, gvr, ns)
	if !ok {
		t.Fatalf("PRECONDITION: %s is not servable", gvr)
	}
	kept := make([]*unstructured.Unstructured, 0, len(items))
	for _, it := range items {
		if q.matches(it.GetName(), it.GetNamespace(), it.GetLabels()) {
			kept = append(kept, it)
		}
	}
	_, rawQuery, _ := splitPathQuery(path)
	kept, err := filterListByRBAC(ctx, gvr, ns, rawQuery, kept)
	if err != nil {
		return nil, err
	}
	out, err := marshalAsList(apiVersion, listKind, kept)
	if err != nil {
		t.Fatal(err)
	}
	return out, nil
}

// byNamePaths is every kind of list that asks for a name (and a few that do not)
// over the names of byNameSeed.
func byNamePaths() []string {
	field := func(s string) string { return "fieldSelector=" + url.QueryEscape(s) }
	const boards = "/apis/widgets.krateo.io/v1/boards"
	var out []string
	for _, n := range []string{"n0", "n1", "n2", "n3", "nobody", "", "a,b", "a=b", `a\b`} {
		v := fields.EscapeValue(n)
		for _, sel := range []string{
			field("metadata.name=" + v),
			field("metadata.name==" + v),
			field("metadata.name!=" + v),
			field("metadata.name=" + v + ",metadata.name!=n1"),
			field("metadata.name=" + v + ",metadata.name=n2"),
			field("metadata.name="+v) + "&labelSelector=env%3Dprod",
			"labelSelector=env%21%3Dprod&" + field("metadata.name="+v),
		} {
			out = append(out, q618ClusterPath+"?"+sel, boards+"?"+sel, q618NSPath("team-a")+"?"+sel, q618NSPath("team-b")+"?"+sel)
		}
		out = append(out,
			q618NSPath("team-a")+"?"+field("metadata.namespace=team-a,metadata.name="+v),
			q618NSPath("team-a")+"?"+field("metadata.name="+v+",metadata.namespace=team-b"),
			q618NSPath("team-a")+"?"+field("metadata.name="+v+",metadata.namespace!=team-a"),
			q618NSPath("empty")+"?"+field("metadata.name="+v))
	}
	return out
}

func byNameSeed(rng *rand.Rand) []runtime.Object {
	names := []string{"n0", "n1", "n2", "n3", "a,b", "a=b", `a\b`}
	label := func() map[string]any {
		return []map[string]any{nil, {"env": "prod"}, {"env": "dev"}}[rng.Intn(3)]
	}
	var out []runtime.Object
	for _, n := range names {
		for _, ns := range []string{"team-d", "team-b", "team-a", "team-c"} {
			if rng.Intn(3) > 0 {
				out = append(out, byNameObj("Widget", ns, n, label(), rng.Intn(20)))
			}
		}
		if rng.Intn(3) > 0 {
			out = append(out, byNameObj("Board", "", n, label(), rng.Intn(20)))
		}
	}
	rng.Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })
	return out
}

func TestByName_TheAnswerIsTheWholePartitionsFiltered(t *testing.T) {
	for seed := int64(1); seed <= 4; seed++ {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) {
			rw := byNameWatcher(t, byNameSeed(rand.New(rand.NewSource(seed))))
			resetInternalClientCacheForTest()
			t.Cleanup(resetInternalClientCacheForTest)
			// Nobody listens there: a read that the informer does not answer fails.
			rc := &rest.Config{Host: "https://127.0.0.1:1", BearerToken: "fake-sa-jwt"}
			own := ownClusterCtx(cache.WithServeWatcher(cache.WithInternalRESTConfig(context.Background(), rc), rw))
			full, several, denied := 0, 0, 0
			for _, path := range byNamePaths() {
				call := buildCall(http.MethodGet, path)
				for _, user := range []string{byNameAll, byNameTeam, byNameOne} {
					for _, shared := range []bool{false, true} {
						ctx := byNameCtx(user)
						if shared {
							ctx = cache.WithApistageContentResolve(ctx)
						}
						want, wantErr := byNameWhole(t, ctx, rw, path, shared)
						got, served, _, err := dispatchViaInformer(ctx, call)
						if isRegateDenied(wantErr) {
							denied++
							if served || !isRegateDenied(err) {
								t.Errorf("RED: %s as %s: served=%v err=%v, want the refusal", path, user, served, err)
							}
							continue
						}
						if wantErr != nil || err != nil || !served {
							t.Errorf("RED: %s as %s, shared=%v: served=%v err=%v (the whole partition: %v)", path, user, shared, served, err, wantErr)
							continue
						}
						if string(got) != string(want) {
							t.Errorf("RED: %s as %s, shared=%v: another answer than the whole partition's\n got  %s\n want %s", path, user, shared, got, want)
						}
						switch n := strings.Count(string(want), `"spec":`); {
						case n > 1:
							several++
						case n == 1:
							full++
						}
					}
				}
				// The refresher's own read.
				gvr, ns, _, _ := cache.ParseAPIServerPathToDep(path)
				q := planListQuery(path, true, ns != "")
				want, ok := rw.ListServableEnvelopeJSONWhere(own, gvr, ns, func(u *unstructured.Unstructured) bool {
					return q.matches(u.GetName(), u.GetNamespace(), u.GetLabels())
				})
				got, served, err := dispatchViaInternalRESTConfig(own, call)
				if !ok || !served || err != nil {
					t.Errorf("RED: the refresher's read of %s: served=%v err=%v", path, served, err)
				} else if string(got) != string(want) {
					t.Errorf("RED: the refresher's read of %s: another answer than the whole partition's\n got  %s\n want %s", path, got, want)
				}
			}
			if full == 0 || several == 0 || denied == 0 {
				t.Fatalf("the test says little: %d answers with one object, %d with several, %d refusals", full, several, denied)
			}
		})
	}
}

// TestByName_TheWorkDoesNotGrowWithTheKind: 2,000 objects or 20, one of them is
// asked for. Reading the others allocates for each of them.
func TestByName_TheWorkDoesNotGrowWithTheKind(t *testing.T) {
	measure := func(t *testing.T, n int) (person, shared float64) {
		byNameWatcher(t, byNameMany(n, 50))
		call := buildCall(http.MethodGet, byNameManyPath)
		run := func(ctx context.Context) float64 {
			return testing.AllocsPerRun(50, func() {
				if raw, served, _, err := dispatchViaInformer(ctx, call); err != nil || !served || !strings.Contains(string(raw), "widget-00007") {
					t.Fatalf("PRECONDITION: served=%v err=%v", served, err)
				}
			})
		}
		return run(byNameCtx(byNameAll)), run(cache.WithApistageContentResolve(byNameCtx(byNameAll)))
	}
	var few, many [2]float64
	t.Run("few", func(t *testing.T) { few[0], few[1] = measure(t, 20) })
	t.Run("many", func(t *testing.T) { many[0], many[1] = measure(t, 2000) })
	for i, way := range []string{"the person's own read", "the shared part"} {
		if many[i] > few[i]+500 {
			t.Errorf("RED: %s: %.0f allocations among 2000 objects, %.0f among 20: the other objects are read", way, many[i], few[i])
		}
	}
}

// TestByName_TheListCellFollows: the incremental cell of a list by name, through
// changes of that name, of other names and of the same name elsewhere, is at every
// step what the whole partition gives.
func TestByName_TheListCellFollows(t *testing.T) {
	dyn := newInc854Watcher(t, 0)
	store := cache.ResolvedCache()
	w := &inc854World{t: t, dyn: dyn, exist: map[[2]string]bool{}}
	const byName = "?fieldSelector=metadata.name%3Dn2"
	for i := 0; i < 4; i++ {
		w.apply(r1Ns, fmt.Sprintf("n%d", i), "create", 1, "prod")
		w.apply(inc854OtherNS, fmt.Sprintf("n%d", i), "create", 1, "")
	}
	paths := []string{inc854NSPath + byName, inc854ClusterPath + byName, inc854ClusterPath + byName + "&labelSelector=env%3Dprod"}
	for _, p := range paths {
		inc854Anchor(t, store, inc854Call(p))
	}
	rng := rand.New(rand.NewSource(2))
	for step := 0; step < 80; step++ {
		ns := []string{r1Ns, inc854OtherNS}[rng.Intn(2)]
		name := fmt.Sprintf("n%d", 1+rng.Intn(3))
		op := "update"
		if !w.exist[[2]string{ns, name}] {
			op = "create"
		} else if rng.Intn(4) == 0 {
			op = "delete"
		}
		w.apply(ns, name, op, 1+rng.Intn(4), []string{"", "prod", "dev"}[rng.Intn(3)])
		for _, p := range paths {
			at := fmt.Sprintf("RED: step %d, %s %s/%s", step, op, ns, name)
			inc854Same(t, at, store, inc854Call(p))
			full, _ := inc854Full(t, inc854Call(p))
			want, _ := byNameWhole(t, r1Ctx(), cache.Global(), p, true)
			if string(full) != string(want) {
				t.Fatalf("%s: %s: a full fill is not the whole partition's answer\n got  %s\n want %s", at, p, full, want)
			}
		}
	}
}

// TestByName_AnInformerThatMayBeBehindIsNotAsked: as for every other list, the
// read goes to the API server.
func TestByName_AnInformerThatMayBeBehindIsNotAsked(t *testing.T) {
	rw := byNameWatcher(t, byNameMany(20, 10))
	call := buildCall(http.MethodGet, byNameManyPath)
	if _, served, _, err := dispatchViaInformer(byNameCtx(byNameAll), call); !served || err != nil {
		t.Fatalf("PRECONDITION: served=%v err=%v", served, err)
	}
	rw.FireWatchError(byNameWidgets)
	for _, ctx := range []context.Context{byNameCtx(byNameAll), cache.WithApistageContentResolve(byNameCtx(byNameAll))} {
		if _, served, _, err := dispatchViaInformer(ctx, call); served || err != nil {
			t.Errorf("RED: after a watch error: served=%v err=%v, want the API server to be asked", served, err)
		}
	}
}

// TestByName_TheDependencyRecordIsTheLists: what the stored part depends on is
// unchanged: the list of its partition, as without a selector.
func TestByName_TheDependencyRecordIsTheLists(t *testing.T) {
	byNameWatcher(t, byNameMany(40, 10))
	store := cache.ResolvedCache()
	edges := func(path string) []cache.DepKey {
		call := inc854Call(path)
		if _, served, ok, _, err := apistageContentServe(byNameCtx(byNameAll), store, call, false); !served || !ok || err != nil {
			t.Fatalf("PRECONDITION: %s: served=%v ok=%v err=%v", path, served, ok, err)
		}
		return cache.Deps().EdgesUnder(inc854Key(t, call))
	}
	for _, p := range []string{q618ClusterPath, q618NSPath("team-07")} {
		want, got := edges(p), edges(p+"?fieldSelector=metadata.name%3Dwidget-00007")
		if len(want) == 0 || !reflect.DeepEqual(got, want) {
			t.Errorf("RED: %s by name depends on %v, without a selector on %v", p, got, want)
		}
	}
}
