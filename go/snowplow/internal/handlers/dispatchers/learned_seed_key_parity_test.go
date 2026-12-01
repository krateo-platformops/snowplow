package dispatchers

// learned_seed_key_parity_test.go — bench run 33: for 470 of 470 brand-new
// users the same widgets were served COLD on the first dashboard after sign-in.
// This arm asks the one question that can be answered without a cluster: is the
// cell the learned-class seed Puts for a freshly signed-in identity stored under
// the key the real /call handler reads for the request the browser sends?
//
// BOTH SIDES RUN REAL CODE.
//
//   - seed side: a `<user>-clientconfig` Secret → the production Secrets
//     informer → the learned registry → rePrewarmLearnedClasses (the class-seed
//     scope) → enumerateResident → reseedTargets → seedOneWidget /
//     seedOneRestaction, over units the REAL harvesters recorded
//     (harvestNavWidget with the pagination prewarmPaginationFor derives from
//     the child's /call path, exactly as the walk does). The key is whatever
//     those primitives minted; it is read back off the stored cell, never
//     re-derived here.
//   - dispatch side: the real Widgets() / RESTAction() ServeHTTP, handed the
//     request URL the SPA builds (useWidgetQuery.ts: the ref's path, with
//     `extras=<json>` appended only when non-empty). Outcome is read off
//     X-Snowplow-Serve-Outcome (fresh = the handler found the seeded cell);
//     when it is cold the handler's own cold fill stores a cell, and that cell's
//     Inputs are the key components the dispatch minted.
//
// Only the resolver edges are stubbed (widgetsResolveFn, the RA fetch, the
// dispatched-CR fetch), as in the #262 / #1265 arms.
//
// A divergence is NOT fixed here. The table `wantDiverge` pins today's measured
// divergences by component; when one is fixed the arm fails and the entry is
// deleted, so the pin cannot rot silently. Every shape NOT in the table must be
// key-equal. The PR description carries the answer.
//
// What this does NOT cover: the nav walk itself (which widgets get harvested).
// The harvest is fed the way the walk feeds it; whether the walk reaches a given
// widget on the live portal is a property of the live nav tree.

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

// lsk is the shape table's one row: a widget CR, the /call path the walk
// reached it by (that path's page/perPage is the harvest pagination), and the
// extras the SPA volunteers on the first dashboard load.
type lskShape struct {
	name string
	spec map[string]any
	// path is the child ref path the walk followed; only its query matters.
	path string
	// browserExtras is the `extras` JSON the SPA sends ("" = param omitted).
	browserExtras map[string]any
	// uaf makes the (stubbed) resolve mark the UAF sink, as a UAF RESTAction does.
	uaf bool
}

const lskAPIRefRA = "l262-ra-0"

func lskAPIRef(extras map[string]any) map[string]any {
	ref := map[string]any{"name": lskAPIRefRA, "namespace": h1NS}
	if extras != nil {
		ref["extras"] = extras
	}
	return ref
}

// lskShapes are the shapes of the 11 widgets served cold in run 33.
func lskShapes() []lskShape {
	const pagedPath = "/call?apiVersion=widgets.templates.krateo.io/v1beta1&resource=panels&namespace=krateo-system&name=%s&page=1&perPage=50"
	return []lskShape{
		{name: "plain-apiref", spec: map[string]any{"apiRef": lskAPIRef(nil)}},
		{name: "paginated-p1pp50", spec: map[string]any{"apiRef": lskAPIRef(nil)},
			path: fmt.Sprintf(pagedPath, "paginated-p1pp50")},
		{name: "inline-apiref-extras", spec: map[string]any{"apiRef": lskAPIRef(map[string]any{"scope": "all"})}},
		{name: "keyextras-declared-none-sent", spec: map[string]any{
			"apiRef": lskAPIRef(nil), "keyExtras": []any{"name"}}},
		// Not a dashboard shape (a route param is not in scope on /dashboard);
		// the control that shows the declared-key fold is request-side only.
		{name: "keyextras-declared-route-sent", spec: map[string]any{
			"apiRef": lskAPIRef(nil), "keyExtras": []any{"name"}},
			browserExtras: map[string]any{"name": "some-composition"}},
		{name: "uaf-bearing", spec: map[string]any{"apiRef": lskAPIRef(nil)}, uaf: true},
		{name: "identity-username", spec: map[string]any{
			"apiRef": lskAPIRef(nil), "identityContext": []any{"username"}}},
		{name: "identity-groups", spec: map[string]any{
			"apiRef": lskAPIRef(nil), "identityContext": []any{"groups"}}},
		{name: "nested-parent", spec: map[string]any{"apiRef": lskAPIRef(nil),
			"resourcesRefs": map[string]any{"items": []any{map[string]any{
				"id": "c", "apiVersion": h1WidgetGVR.Group + "/" + h1WidgetGVR.Version,
				"resource": "panels", "namespace": h1NS, "name": "nested-child", "verb": "GET"}}}}},
		{name: "nested-child", spec: map[string]any{"apiRef": lskAPIRef(nil)}},
		{name: "inline-get-parent", spec: map[string]any{"apiRef": lskAPIRef(nil),
			"resourcesRefs": map[string]any{"items": []any{map[string]any{
				"id": "c", "apiVersion": h1WidgetGVR.Group + "/" + h1WidgetGVR.Version,
				"resource": "panels", "namespace": h1NS, "name": "nested-child", "verb": "GET", "inline": true}}}}},
	}
}

func (s lskShape) cr() *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": h1WidgetGVR.Group + "/" + h1WidgetGVR.Version,
		"kind":       "Panel",
		"metadata":   map[string]any{"name": s.name, "namespace": h1NS},
		"spec":       s.spec,
	}}
}

// browserURL is the request the SPA sends for the shape.
func (s lskShape) browserURL() string {
	q := url.Values{}
	q.Set("apiVersion", h1WidgetGVR.Group+"/"+h1WidgetGVR.Version)
	q.Set("resource", "panels")
	q.Set("namespace", h1NS)
	q.Set("name", s.name)
	if s.path != "" {
		if u, err := url.Parse(s.path); err == nil {
			for _, k := range []string{"page", "perPage"} {
				if v := u.Query().Get(k); v != "" {
					q.Set(k, v)
				}
			}
		}
	}
	if len(s.browserExtras) > 0 {
		b, _ := json.Marshal(s.browserExtras)
		q.Set("extras", string(b))
	}
	return "/call?" + q.Encode()
}

// lskFolded is every component ComputeKey folds, as printable strings. The
// Representative* fields are not folded and are deliberately absent.
func lskFolded(in *cache.ResolvedKeyInputs) map[string]string {
	ex := "{}"
	if len(in.Extras) > 0 {
		b, _ := json.Marshal(in.Extras)
		ex = string(b)
	}
	return map[string]string{
		"class":                    in.CacheEntryClass,
		"gvr/ns/name":              fmt.Sprintf("%s/%s/%s %s/%s", in.Group, in.Version, in.Resource, in.Namespace, in.Name),
		"BindingUID":               in.BindingUID,
		"SubjectBindingSet":        in.SubjectBindingSet,
		"RBACSubGen":               fmt.Sprint(in.RBACSubGen),
		"pagination(perPage,page)": fmt.Sprintf("%d,%d", in.PerPage, in.Page),
		"Stage":                    in.Stage,
		"Query":                    in.Query,
		"Extras":                   ex,
	}
}

// lskDiff names the components that differ between two folded inputs.
func lskDiff(a, b *cache.ResolvedKeyInputs) []string {
	fa, fb := lskFolded(a), lskFolded(b)
	var out []string
	for k, v := range fa {
		if fb[k] != v {
			out = append(out, fmt.Sprintf("%s: seed=%q dispatch=%q", k, v, fb[k]))
		}
	}
	sort.Strings(out)
	return out
}

// lskCells snapshots the resolved store's cells of one class by name.
func lskCells(t *testing.T, class string) map[string][]cacheCell {
	t.Helper()
	store := cache.ResolvedCache()
	if store == nil {
		t.Fatal("no resolved cache store")
	}
	out := map[string][]cacheCell{}
	var metas []cache.ResolvedEntryMeta
	store.RangeMetadata(func(m cache.ResolvedEntryMeta) bool {
		if m.CacheEntryClass == class {
			metas = append(metas, m)
		}
		return true
	})
	for _, m := range metas {
		if e, ok := store.GetNoTouch(m.KeyHash); ok && e.Inputs != nil {
			out[m.Name] = append(out[m.Name], cacheCell{key: m.KeyHash, in: e.Inputs})
		}
	}
	return out
}

type cacheCell struct {
	key string
	in  *cache.ResolvedKeyInputs
}

// lskResult is one shape's verdict for one identity.
type lskResult struct {
	seeded   bool
	fresh    bool // the real handler found a seeded cell
	diff     []string
	cold     string // the handler's cold cause when not fresh
	noInputs bool   // cold, and the handler stored nothing to read inputs from
}

// lskIdentity is one fresh sign-in shape.
type lskIdentity struct {
	name   string
	user   string
	groups []string
	// ownBinding gives the user a User-subject binding no group representative
	// holds, so the class is its own learned target instead of deduping onto
	// the group representative.
	ownBinding bool
}

// lskRun seeds a fresh identity through the learned-class path and serves every
// shape through the real handler. It returns per-shape results.
func lskRun(t *testing.T, id lskIdentity, shapes []lskShape) map[string]lskResult {
	t.Helper()
	t.Setenv("WIDGET_CONTENT_L1_ENABLED", "false") // the per-identity cell is under test
	opts := l262Opts{secrets: []*corev1.Secret{
		l262ClientconfigSecret(t, id.user+"-clientconfig", id.user, id.groups, time.Now().Add(-time.Minute), "1"),
	}}
	if id.ownBinding {
		opts.extraUsers = []string{id.user}
	}
	env := l262Setup(t, opts)
	l262Stubs(t, l262StubOpts{})
	l262WaitLearned(t, 1)

	// The stubbed widget resolve marks the UAF sink for a UAF-bearing widget,
	// on BOTH the seed and the handler path (one seam).
	byName := map[string]lskShape{}
	for _, s := range shapes {
		byName[s.name] = s
	}
	prevResolve := widgetsResolveFn
	widgetsResolveFn = func(ctx context.Context, o widgets.ResolveOptions) (*widgets.Widget, error) {
		if o.In != nil {
			if s, ok := byName[o.In.GetName()]; ok && s.uaf {
				cache.BumpUAFTouched(ctx)
			}
		}
		return prevResolve(ctx, o)
	}
	t.Cleanup(func() { widgetsResolveFn = prevResolve })

	// The resident units, recorded by the REAL harvesters the way the walk does.
	navHarv := newNavWidgetHarvester()
	raHarv := newContentPrewarmHarvester()
	for _, s := range shapes {
		w := s.cr()
		navHarv.harvestNavWidget(w, h1WidgetGVR, prewarmPaginationFor(context.Background(), s.path))
		raHarv.harvestApiRef(w)
	}
	env.deps = rePrewarmDeps{harvester: raHarv, navHarv: navHarv, authnNS: l262AuthnNS}

	// SEED: the class-seed scope over the fresh class.
	if err := rePrewarmLearnedClasses(context.Background(), env.deps); err != nil {
		t.Fatalf("rePrewarmLearnedClasses: %v", err)
	}
	seeded := lskCells(t, "widgets")

	// DISPATCH: the real handler, the SPA's request, the customer's identity.
	crs := map[string]*unstructured.Unstructured{}
	for _, s := range shapes {
		crs[s.name] = s.cr()
	}
	r1 := setFetchObjectForTest(func(req *http.Request) objects.Result {
		return objects.Result{GVR: h1WidgetGVR, Unstructured: crs[req.URL.Query().Get("name")].DeepCopy()}
	})
	t.Cleanup(r1)
	r2 := setCheckDispatchRBACForTest(func(context.Context, schema.GroupVersionResource, string) bool { return true })
	t.Cleanup(r2)

	out := map[string]lskResult{}
	for _, s := range shapes {
		res := lskResult{}
		cells := seeded[s.name]
		res.seeded = len(cells) > 0
		before := lskCells(t, "widgets")[s.name]
		rec := httptest.NewRecorder()
		req := httptest.NewRequest("GET", s.browserURL(), nil).WithContext(l262CustomerCtx(id.user, id.groups))
		Widgets().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("%s: handler status %d: %s", s.name, rec.Code, rec.Body.String())
		}
		res.fresh = rec.Header().Get(ServeOutcomeHeader) == "fresh"
		if !res.fresh {
			res.cold = "cold"
			after := lskCells(t, "widgets")[s.name]
			var minted []cacheCell
			for _, c := range after {
				isNew := true
				for _, b := range before {
					if b.key == c.key {
						isNew = false
					}
				}
				if isNew {
					minted = append(minted, c)
				}
			}
			switch {
			case len(minted) == 0:
				res.noInputs = true
			case len(cells) == 0:
				// nothing to diff against: not seeded
			default:
				res.diff = lskDiff(cells[0].in, minted[0].in)
			}
		}
		out[s.name] = res
	}

	// RESTAction arm: the harvested RA the widgets' apiRef names, requested
	// the way a page-level RESTAction read is (no extras, no pagination).
	raCR := h1RAUnstructured()
	raCR.SetName(lskAPIRefRA)
	rf := setFetchObjectForTest(func(*http.Request) objects.Result {
		return objects.Result{GVR: h1RAGVR, Unstructured: raCR.DeepCopy()}
	})
	t.Cleanup(rf)
	rr := setRestactionsResolveForTest(func(context.Context, restactions.ResolveOptions) (*templatesv1.RESTAction, error) {
		o := &templatesv1.RESTAction{}
		o.SetName(lskAPIRefRA)
		o.SetNamespace(h1NS)
		return o, nil
	})
	t.Cleanup(rr)
	raSeeded := lskCells(t, "restactions")[lskAPIRefRA]
	rec := httptest.NewRecorder()
	raReq := httptest.NewRequest("GET", "/call?apiVersion=templates.krateo.io/v1&resource=restactions&namespace="+h1NS+"&name="+lskAPIRefRA, nil).
		WithContext(l262CustomerCtx(id.user, id.groups))
	RESTAction().ServeHTTP(rec, raReq)
	rres := lskResult{seeded: len(raSeeded) > 0, fresh: rec.Header().Get(ServeOutcomeHeader) == "fresh"}
	if !rres.fresh {
		for _, c := range lskCells(t, "restactions")[lskAPIRefRA] {
			known := false
			for _, b := range raSeeded {
				known = known || b.key == c.key
			}
			if !known && len(raSeeded) > 0 {
				rres.diff = lskDiff(raSeeded[0].in, c.in)
			}
		}
		rres.noInputs = len(rres.diff) == 0
	}
	out["restaction:"+lskAPIRefRA] = rres
	return out
}

// lskWantDiverge pins TODAY's measured divergences: identity case → shape →
// the components that differ. A shape absent from the table must be fresh.
// Delete an entry when the divergence is fixed (the arm then demands parity).
var lskWantDiverge = map[string]map[string][]string{
	// #1644 flipped the identity-groups and inline-get-parent pins to equal: the
	// seed's UserInfo is the credential's own groups, as a request's is, so the
	// key folds {"groups":["l262-devs"]} on both sides (no system:authenticated).
	"fresh-group-only-user": {
		"keyextras-declared-route-sent": {lskExtrasDiff(`{}`, `{"name":"some-composition"}`)},
	},
	"fresh-user-with-own-binding": {
		"keyextras-declared-route-sent": {lskExtrasDiff(`{}`, `{"name":"some-composition"}`)},
	},
}

func lskExtrasDiff(seed, dispatch string) string {
	return fmt.Sprintf("Extras: seed=%q dispatch=%q", seed, dispatch)
}

// lskWantUnseeded pins the shapes the class-seed leaves with no cell at all.
//
// #1644 divergence 3: a group-only class seeds as the group representative, which
// has no username, so a widget whose key folds the username (a declared
// identityContext: [username], or an inline-embedding parent) is skipped, counted
// as prewarm_resolve_skipped{site=widget_seed,reason=needs_username}, instead of
// stored under a key no member reads.
var lskWantUnseeded = map[string]map[string]bool{
	"fresh-group-only-user": {"identity-username": true, "inline-get-parent": true},
}

func TestLearnedSeedKeyEqualsDispatchKey(t *testing.T) {
	ids := []lskIdentity{
		{name: "fresh-group-only-user", user: "fresh-alice", groups: []string{l262Group}},
		{name: "fresh-user-with-own-binding", user: "fresh-bob", groups: []string{l262Group}, ownBinding: true},
	}
	for _, id := range ids {
		id := id
		t.Run(id.name, func(t *testing.T) {
			shapes := lskShapes()
			skipBefore := backgroundResolveSkipped[bgSkipSiteWidgetSeed][bgSkipReasonNeedsUsername].Load()
			got := lskRun(t, id, shapes)
			if n := len(lskWantUnseeded[id.name]); n > 0 {
				if d := backgroundResolveSkipped[bgSkipSiteWidgetSeed][bgSkipReasonNeedsUsername].Load() - skipBefore; d < uint64(n) {
					t.Errorf("%s: %d username-folding widgets left unseeded but needs_username counted only %d", id.name, n, d)
				}
			}
			var report strings.Builder
			fmt.Fprintf(&report, "\nidentity=%s (seen only via its clientconfig Secret)\n", id.name)
			names := make([]string, 0, len(got))
			for n := range got {
				names = append(names, n)
			}
			sort.Strings(names)
			for _, n := range names {
				r := got[n]
				switch {
				case !r.seeded:
					fmt.Fprintf(&report, "  %-32s NOT SEEDED by the class-seed (handler: %s)\n", n, map[bool]string{true: "fresh", false: "cold"}[r.fresh])
				case r.fresh:
					fmt.Fprintf(&report, "  %-32s seeded, dispatch key EQUAL (fresh)\n", n)
				case r.noInputs:
					fmt.Fprintf(&report, "  %-32s seeded, dispatch COLD, handler stored no cell to diff\n", n)
				default:
					fmt.Fprintf(&report, "  %-32s seeded, dispatch COLD, differing components: %s\n", n, strings.Join(r.diff, "; "))
				}
			}
			t.Log(report.String())
			for _, n := range names {
				r := got[n]
				wantUnseeded := lskWantUnseeded[id.name][n]
				if wantUnseeded != !r.seeded {
					t.Errorf("%s/%s: seeded=%v, pinned unseeded=%v", id.name, n, r.seeded, wantUnseeded)
					continue
				}
				if !r.seeded {
					continue
				}
				want, pinned := lskWantDiverge[id.name][n]
				if !pinned {
					if !r.fresh {
						t.Errorf("%s/%s: seeded cell is NOT the one the handler reads; differing components: %v",
							id.name, n, r.diff)
					}
					continue
				}
				if r.fresh {
					t.Errorf("%s/%s: pinned as divergent %v but the handler now hits the seeded cell: delete the pin", id.name, n, want)
					continue
				}
				if strings.Join(r.diff, "|") != strings.Join(want, "|") {
					t.Errorf("%s/%s: divergence changed\n got  %v\n want %v", id.name, n, r.diff, want)
				}
			}
		})
	}
}

var (
	_ = sync.Mutex{}
	_ = schema.GroupVersionResource{}
	_ = templatesv1.ObjectReference{}
	_ = restactions.ResolveOptions{}
)
