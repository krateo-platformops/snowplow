// issue1871_key_collision_test.go — #1871: a declared request extra equal to an
// inline extra of the same name must not share a key with the request that does
// not carry it, and NO other key may move (the key format is frozen; owner
// decision 2026-12-22).
//
//	Equivalence — over generated widgets, requests, identities and pages, the key
//	              the production builders mint differs from the key the frozen
//	              derivation (copied below, unchanged) mints exactly when a declared
//	              request extra equals the inline value of the same name.
//	Soundness   — over every combination of a small value domain: same key implies
//	              same resolve input.
//	End to end  — the real dispatcher, the refresher's resolve and /refreshes.
package dispatchers

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/rand"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"testing"

	xcontext "github.com/krateo-platformops/plumbing/context"
	"github.com/krateo-platformops/plumbing/jwtutil"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/resolvers/widgets"
)

// ---------------------------------------------------------------------------
// The frozen derivation: effectiveKeyExtras and cache.ComputeKey as they were at
// 143c45c842a85f13278a3221369c093ffa74b5ae, before #1871. Do not "fix" them to
// follow the production code: a difference is what the test is for.
// ---------------------------------------------------------------------------

func frozen1871KeyExtras(ctx context.Context, cr, request map[string]any) map[string]any {
	out := map[string]any{}
	for k, v := range widgets.GetApiRefExtras(cr) {
		out[k] = v
	}
	for k, v := range widgets.GetResourcesRefsExtras(cr) {
		out[k] = v
	}
	for _, k := range widgets.GetKeyExtras(cr) {
		if v, ok := request[k]; ok {
			out[k] = v
		}
	}
	for k, v := range widgets.DeclaredIdentity(ctx, cr) {
		out[k] = v
	}
	if hasInlineGETRef(cr) {
		if ui, err := xcontext.UserInfo(ctx); err == nil {
			for k, v := range widgets.IdentityExtras(ui, []string{"username", "groups"}) {
				out[k] = v
			}
		}
	}
	return out
}

func frozen1871Canonical(t *testing.T, m map[string]any) []byte {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	out := []byte{'{'}
	for i, k := range keys {
		if i > 0 {
			out = append(out, ',')
		}
		kb, err := json.Marshal(k)
		if err != nil {
			t.Fatal(err)
		}
		out = append(append(out, kb...), ':')
		if nested, ok := m[k].(map[string]any); ok {
			out = append(out, frozen1871Canonical(t, nested)...)
			continue
		}
		vb, err := json.Marshal(m[k])
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, vb...)
	}
	return append(out, '}')
}

// frozen1871Key hashes in's coordinates and identity with the frozen extras.
func frozen1871Key(t *testing.T, in cache.ResolvedKeyInputs, extras map[string]any) string {
	h := sha256.New()
	for _, s := range []string{"v8", in.CacheEntryClass, in.Group, in.Version, in.Resource, in.Namespace, in.Name} {
		h.Write([]byte(s))
		h.Write([]byte{0})
	}
	if in.CacheEntryClass != cache.CacheEntryClassWidgetContent {
		h.Write([]byte(in.BindingUID))
		h.Write([]byte{0xff})
		h.Write([]byte(in.SubjectBindingSet))
		h.Write([]byte{0xfd})
		var sg [8]byte
		binary.LittleEndian.PutUint64(sg[:], in.RBACSubGen)
		h.Write(sg[:])
		h.Write([]byte{0xfe})
	}
	for _, n := range []int{in.PerPage, in.Page} {
		h.Write([]byte(strconv.Itoa(n)))
		h.Write([]byte{0})
	}
	if len(extras) > 0 {
		h.Write(frozen1871Canonical(t, extras))
	}
	h.Write([]byte{0})
	return hex.EncodeToString(h.Sum(nil))
}

// ---------------------------------------------------------------------------
// fixtures
// ---------------------------------------------------------------------------

type shape1871 struct {
	apiRef, rrt  map[string]any // inline maps; nil = block absent
	declared     []string       // spec.keyExtras
	identity     []string       // spec.identityContext
	inlineParent bool
}

func (s shape1871) cr() map[string]any {
	names := func(in []string) []any {
		out := make([]any, len(in))
		for i, v := range in {
			out[i] = v
		}
		return out
	}
	spec := map[string]any{}
	if s.apiRef != nil {
		spec["apiRef"] = map[string]any{"name": "ra", "namespace": "ns-a", "extras": s.apiRef}
	}
	if s.rrt != nil {
		spec["resourcesRefsTemplateExtras"] = s.rrt
	}
	if len(s.declared) > 0 {
		spec["keyExtras"] = names(s.declared)
	}
	if len(s.identity) > 0 {
		spec["identityContext"] = names(s.identity)
	}
	if s.inlineParent {
		spec["resourcesRefs"] = map[string]any{"items": []any{map[string]any{"id": "c", "verb": "GET", "inline": true}}}
	}
	return map[string]any{"spec": spec}
}

// asRequest is v as a request delivers it: through JSON.
func asRequest(t *testing.T, v any) any {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	var out any
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	return out
}

// collides1871 is the rule, stated without the production helpers: some declared
// name whose request value is the inline value the key folds without it
// (resourcesRefsTemplateExtras over apiRef.extras).
func collides1871(t *testing.T, s shape1871, request map[string]any) bool {
	for _, name := range s.declared {
		rv, sent := request[name]
		iv, inline := s.rrt[name]
		if !inline {
			iv, inline = s.apiRef[name]
		}
		if sent && inline && reflect.DeepEqual(asRequest(t, iv), asRequest(t, rv)) {
			return true
		}
	}
	return false
}

func ctx1871(user string, groups ...string) context.Context {
	return xcontext.BuildContext(context.Background(), xcontext.WithUserInfo(jwtutil.UserInfo{Username: user, Groups: groups}))
}

// ---------------------------------------------------------------------------
// equivalence
// ---------------------------------------------------------------------------

func TestIssue1871_OnlyTheCollidingKeysMove(t *testing.T) {
	goldenPublish(t, goldenParityWorld())
	enableWidgetContentL1(t)

	names := []string{"x", "y", "région", "username", "groups", "slice"}
	// Inline values are what a CR read through the informer holds (int64); request
	// values are the same pool through JSON (float64), plus near misses.
	pool := func() []any {
		return []any{"a", "b", "", "1", int64(1), int64(0), 1.5, true, false, nil, "a\u0001", "<&>",
			"golden-alice", []any{"golden-devs"}, []any{}, []any{int64(1), "a"},
			map[string]any{}, map[string]any{"b": int64(1), "a": map[string]any{"c": "d"}}}
	}
	ids := []context.Context{
		ctx1871("golden-alice", "golden-devs"),
		ctx1871("golden-bob", "golden-devs", "golden-other"),
		ctx1871("", "golden-devs"), // a seed's group representative
	}
	pages := [][2]int{{-1, -1}, {5, 1}, {5, 3}, {50, 1}}

	rng := rand.New(rand.NewSource(1871))
	pickMap := func(absentOneIn int) map[string]any {
		if rng.Intn(absentOneIn) == 0 {
			return nil
		}
		m := map[string]any{}
		for _, n := range names {
			if rng.Intn(2) == 0 {
				p := pool()
				m[n] = p[rng.Intn(len(p))]
			}
		}
		return m
	}
	pickNames := func(from []string) (out []string) {
		for _, n := range from {
			if rng.Intn(2) == 0 {
				out = append(out, n)
			}
		}
		return out
	}

	const rounds = 20000
	var moved, kept, equalUndeclared, equalApiRefOnly int
	for i := 0; i < rounds; i++ {
		s := shape1871{apiRef: pickMap(4), rrt: pickMap(4), declared: pickNames(names), inlineParent: rng.Intn(4) == 0}
		if rng.Intn(3) == 0 {
			s.identity = pickNames([]string{"username", "groups"})
		}
		request := map[string]any{}
		for n, v := range pickMap(5) {
			request[n] = asRequest(t, v)
		}
		// Half of the names a widget sets inline are requested with an inline
		// value, so equality is common and not a coincidence of the pool.
		for _, m := range []map[string]any{s.apiRef, s.rrt} {
			for n, v := range m {
				if rng.Intn(2) == 0 {
					request[n] = asRequest(t, v)
				}
			}
		}
		ctx, pg := ids[rng.Intn(len(ids))], pages[rng.Intn(len(pages))]

		cr := s.cr()
		frozenExtras := frozen1871KeyExtras(ctx, cr, request)
		extras := effectiveKeyExtras(ctx, cr, request)
		wantMove := collides1871(t, s, request)

		perUser, _, perUserIn := dispatchCacheLookupKey(ctx, "widgets",
			"widgets.templates.krateo.io", "v1beta1", "panels", "ns-a", "w", pg[0], pg[1], extras)
		content, _, contentIn := dispatchWidgetContentKey(ctx,
			"widgets.templates.krateo.io", "v1beta1", "panels", "ns-a", "w", pg[0], pg[1], extras)
		if perUserIn == nil || contentIn == nil {
			t.Fatal("PRECONDITION: both widget classes must mint a key")
		}
		for _, k := range []struct {
			class, key string
			in         *cache.ResolvedKeyInputs
		}{{"widgets", perUser, perUserIn}, {"widgetContent", content, contentIn}} {
			if didMove := k.key != frozen1871Key(t, *k.in, frozenExtras); didMove != wantMove {
				t.Fatalf("round %d, class %s: key moved=%v, want %v\n shape   %+v\n request %#v", i, k.class, didMove, wantMove, s, request)
			}
		}
		// The key the seed and the prewarm mint (no request extras) never moves.
		seedKey, _, seedIn := dispatchCacheLookupKey(ctx, "widgets",
			"widgets.templates.krateo.io", "v1beta1", "panels", "ns-a", "w", pg[0], pg[1], effectiveKeyExtras(ctx, cr, nil))
		if seedKey != frozen1871Key(t, *seedIn, frozen1871KeyExtras(ctx, cr, nil)) {
			t.Fatalf("round %d: the key of a request without extras moved: %+v", i, s)
		}

		if wantMove {
			moved++
			continue
		}
		kept++
		declared := map[string]bool{}
		for _, n := range s.declared {
			declared[n] = true
		}
		for n, rv := range request {
			if iv, ok := s.apiRef[n]; ok && reflect.DeepEqual(asRequest(t, iv), rv) {
				if !declared[n] {
					equalUndeclared++
				} else {
					equalApiRefOnly++ // the other inline map overrides it in the key
				}
			}
		}
	}
	// The generator must have produced every kind it claims to cover.
	t.Logf("%d rounds: %d keys moved, %d unchanged (of these: %d undeclared equal values, %d equal to apiRef.extras while resourcesRefsTemplateExtras differs)",
		rounds, moved, kept, equalUndeclared, equalApiRefOnly)
	for what, n := range map[string]int{"moved": moved, "unchanged": kept, "undeclared but equal": equalUndeclared, "equal to the overridden inline map": equalApiRefOnly} {
		if n < 200 {
			t.Errorf("the generator produced only %d cases of %q: the test proves little", n, what)
		}
	}
}

// ---------------------------------------------------------------------------
// soundness: same key ⇒ same resolve input
// ---------------------------------------------------------------------------

// resolveInput1871 is everything of a request a widget resolve reads, built with
// the functions Resolve uses: the apiRef fetch's extras, the request extras and
// identity the templates get, and (inline parent) the extras its children get.
func resolveInput1871(t *testing.T, ctx context.Context, s shape1871, request map[string]any) string {
	cr := s.cr()
	kept, _ := widgets.StripRequestExtras(cr, request)
	b, err := json.Marshal([]any{widgets.ApiRefExtras(ctx, cr, request), kept, widgets.DeclaredIdentity(ctx, cr)})
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

func TestIssue1871_SameKeyMeansSameResolveInput(t *testing.T) {
	const absent = "\x00absent"
	set := func(kv ...string) map[string]any {
		m := map[string]any{}
		for i := 0; i < len(kv); i += 2 {
			if kv[i+1] != absent {
				m[kv[i]] = kv[i+1]
			}
		}
		return m
	}
	inlineDomain := []string{absent, "a", "b"}
	requestDomain := []string{absent, "a", "b", "c"}
	ctx := ctx1871("alice", "devs")

	shapes, requests := 0, 0
	for _, declared := range [][]string{nil, {"x"}, {"y"}, {"x", "y"}} {
		// Identity-owned NAMES (username, groups) are left out on purpose: on an
		// inline parent the key folds the caller's identity over a declared request
		// extra of that name, whatever its value. That is a separate, older gap, and
		// closing it would move keys #1871 may not move.
		for _, identity := range [][]string{nil, {"username", "groups"}} {
			for _, inlineParent := range []bool{false, true} {
				for _, ax := range inlineDomain {
					for _, ay := range inlineDomain {
						for _, tx := range inlineDomain {
							for _, ty := range inlineDomain {
								s := shape1871{apiRef: set("x", ax, "y", ay), rrt: set("x", tx, "y", ty),
									declared: declared, identity: identity, inlineParent: inlineParent}
								shapes++
								byKey := map[string]string{}
								from := map[string]map[string]any{}
								for _, rx := range requestDomain {
									for _, ry := range requestDomain {
										requests++
										req := set("x", rx, "y", ry)
										key := cache.HashExtras(effectiveKeyExtras(ctx, s.cr(), req))
										in := resolveInput1871(t, ctx, s, req)
										if prev, ok := byKey[key]; ok && prev != in {
											t.Fatalf("one key, two resolve inputs\n shape %+v\n request %v resolves %s\n request %v resolves %s",
												s, from[key], prev, req, in)
										}
										byKey[key], from[key] = in, req
									}
								}
								// And no needless split: as many keys as resolve inputs.
								inputs := map[string]bool{}
								for _, in := range byKey {
									inputs[in] = true
								}
								if len(inputs) != len(byKey) {
									t.Fatalf("%d keys for %d resolve inputs: %+v", len(byKey), len(inputs), s)
								}
							}
						}
					}
				}
			}
		}
	}
	t.Logf("%d widget shapes, %d requests", shapes, requests)
}

// ---------------------------------------------------------------------------
// end to end
// ---------------------------------------------------------------------------

// Whichever of the two requests comes first, each gets its own render. x=other
// is the control: its key was always its own.
func TestIssue1871_Dispatcher_InlineEqualToRequestExtra(t *testing.T) {
	const q = `{"x":"inline-value"}`
	for _, tc := range []struct {
		name          string
		first, second string // queries
		want1, want2  string // titles
	}{
		{"no x, then x=inline", "", extrasQuery(q), "none", "inline-value"},
		{"x=inline, then no x", extrasQuery(q), "", "inline-value", "none"},
		{"control: no x, then x=other", "", extrasQuery(`{"x":"other"}`), "none", "other"},
		{"control: x=other, then x=inline", extrasQuery(`{"x":"other"}`), extrasQuery(q), "other", "inline-value"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := k1793Setup(t)
			spec := inlineXSpec("x")
			for i, step := range []struct{ query, want string }{{tc.first, tc.want1}, {tc.second, tc.want2}, {tc.first, tc.want1}} {
				if body := e.serve(spec, step.query); !strings.Contains(body, fmt.Sprintf(`"title":%q`, step.want)) {
					t.Fatalf("serve %d (/call%s): want title %q, got %s", i+1, step.query, step.want, psTrunc(body, 300))
				}
			}
			// Both cells are stored: the last serves were hits, not re-resolves.
			for _, js := range []string{tc.first, tc.second} {
				var req map[string]any
				if js != "" {
					req = parseExtrasQuery(t, js)
				}
				if _, stored := e.cellFor(spec, req); !stored {
					t.Fatalf("no cell stored for %q", js)
				}
			}
		})
	}
}

// The refresher re-resolves the marked cell from its stored inputs: same body,
// and the inputs re-derive the cell's own key (the refresher writes under it).
func TestIssue1871_Refresher_KeepsTheMarkedCell(t *testing.T) {
	e := k1793Setup(t)
	spec := inlineXSpec("x")
	r := k1793ParityRun(t, e, spec, extrasQuery(`{"x":"inline-value"}`))
	if r.dispatcher != "inline-value" || r.refresher != r.dispatcher {
		t.Fatalf("dispatcher %v, refresher %v", r.dispatcher, r.refresher)
	}
	cr := h1WidgetUnstructured(spec)
	key, h, _ := dispatchCacheLookupKey(e.ctx(), "widgets", h1WidgetGVR.Group, h1WidgetGVR.Version, h1WidgetGVR.Resource,
		h1NS, h1WName, -1, -1, effectiveKeyExtras(e.ctx(), cr.Object, map[string]any{"x": "inline-value"}))
	ent, ok := h.Get(key)
	if !ok || cache.ComputeKey(*ent.Inputs) != key {
		t.Fatalf("the stored inputs do not re-derive the cell's key (stored=%v)", ok)
	}
	if !reflect.DeepEqual(ent.Inputs.RequestExtras, map[string]any{"x": "inline-value"}) {
		t.Fatalf("the refresher's request extras must be plain values: %#v", ent.Inputs.RequestExtras)
	}
}

// /refreshes arms the same keys /call stores under, for both widget classes.
func TestIssue1871_SubscriptionArmsTheMarkedKey(t *testing.T) {
	inline := map[string]any{"region": "eu"}
	buildWidgetParityWatcher(t, true, inline, "region")
	enableWidgetContentL1(t)
	ctx := ctxUserA()
	cr := shape1871{apiRef: inline, declared: []string{"region"}}.cr()

	for _, class := range []string{classWidgets, cache.CacheEntryClassWidgetContent} {
		keys := map[string]bool{}
		for _, request := range []map[string]any{nil, {"region": "eu"}, {"region": "us"}} {
			sub, ok := DeriveSubscriptionKey(ctx, panelCoords(class, request))
			if !ok {
				t.Fatalf("%s: the subscription did not arm", class)
			}
			c := panelCoords(class, nil)
			extras := effectiveKeyExtras(ctx, cr, request)
			var call string
			if class == classWidgets {
				call, _, _ = dispatchCacheLookupKey(ctx, class, c.Group, c.Version, c.Resource, c.Namespace, c.Name, -1, -1, extras)
			} else {
				call, _, _ = dispatchWidgetContentKey(ctx, c.Group, c.Version, c.Resource, c.Namespace, c.Name, -1, -1, extras)
			}
			if sub != call {
				t.Fatalf("%s, request %v: armed %s, /call stores %s", class, request, sub, call)
			}
			keys[sub] = true
		}
		if len(keys) != 3 {
			t.Fatalf("%s: no region, region=eu (the inline value) and region=us need 3 keys, got %d", class, len(keys))
		}
	}
}
