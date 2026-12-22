package apiref

// issue1902_early_end_test.go — #1902: what a resolve that ended early leaves for
// the next ones, through the REAL apiref.Resolve → restactions.Resolve.
//
//   M1  two widgets on one RESTAction and one resolve memo. The first resolve's
//       time runs out between its two stages. Its retry and the sibling both
//       resolve in full; the whole result is then shared as before.
//   S1  a paginated widget's first sight resolves the page in full and then the
//       full list only in part: the client left, the time ran out, or a stage
//       failed. No slicing verdict is recorded, and the next request records the
//       right one.
//   S2  a paginated widget with a stage that always fails resolves its page once
//       per visit, and not the full list too.
//
// Mutations (logic-only): drop `memoEffects.Retryable()` in storeMemo → M1 RED;
// drop the #1902 return after the full resolve in raFullListServe → S1 RED on all
// three; drop the one after the page resolve → S2 RED.

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/plumbing/ptr"
	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"github.com/krateo-platformops/snowplow/internal/testsupport/limitctx"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/rest"
)

const inner1902 = "i1902-inner"

func raObj1902(name string, spec map[string]any) *unstructured.Unstructured {
	return &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "templates.krateo.io/v1",
		"kind":       "RESTAction",
		"metadata":   map[string]any{"name": name, "namespace": edge3BackingNS},
		"spec":       spec,
	}}
}

// twoStageRA1902 answers its first stage through the in-process nested resolver
// (nested1902) and lists the namespace's RESTActions, informer-served, in its
// second.
func twoStageRA1902(name, filter string) *unstructured.Unstructured {
	const ras = "/apis/templates.krateo.io/v1/namespaces/" + edge3BackingNS + "/restactions"
	return raObj1902(name, map[string]any{"filter": filter, "api": []any{
		map[string]any{"name": "first", "verb": "GET", "path": ras + "/" + inner1902, "resolve": true},
		map[string]any{"name": "items", "verb": "GET", "path": ras, "dependsOn": map[string]any{"name": "first"}},
	}})
}

// nested1902 registers the nested resolver: at runs on every call with the call's
// number, before the stage answers body.
func nested1902(t *testing.T, body string, at func(ctx context.Context, n int64) error) *atomic.Int64 {
	t.Helper()
	calls := &atomic.Int64{}
	restactionsapi.RegisterNestedCallResolver(func(ctx context.Context, _ templatesv1.ObjectReference, _, _ int, _ map[string]any) ([]byte, error) {
		if err := at(ctx, calls.Add(1)); err != nil {
			return nil, err
		}
		return []byte(body), nil
	})
	t.Cleanup(func() { restactionsapi.RegisterNestedCallResolver(nil) })
	return calls
}

// resolve resolves raName for one widget cell under parent (which carries the
// identity), on the sinks a Put site installs.
func (h *i912Harness) resolve1902(parent context.Context, l1Key, raName string, perPage, page int) (map[string]any, error) {
	ctx := cache.WithL1KeyContext(parent, l1Key)
	ctx, _ = cache.WithExternalTouchedSink(ctx)
	ctx, _ = cache.WithStageErrorSink(ctx)
	ctx, _ = cache.WithPerIdentityForbiddenSink(ctx)
	ctx = cache.WithInternalEndpoint(ctx, &endpoints.Endpoint{ServerURL: h.up.URL})
	return Resolve(ctx, ResolveOptions{PerPage: perPage, Page: page, RC: &rest.Config{Host: h.up.URL},
		ApiRef: templatesv1.ObjectReference{Reference: templatesv1.Reference{Name: raName, Namespace: edge3BackingNS},
			Resource: "restactions", APIVersion: "templates.krateo.io/v1"}})
}

func TestIssue1902_M1_ACutResolveIsNotShared(t *testing.T) {
	const raName = "i1902-memo"
	h := newI912Harness(t, twoStageRA1902(raName, `{first: .first.v, n: ((.items.items // []) | length)}`),
		raObj1902(inner1902, map[string]any{}))
	base := f6CtxWithUser(t, "admin", []string{"system:masters"})
	memo := cache.NewSeedResolveMemo()

	cut, pass := limitctx.New(base)
	calls := nested1902(t, `{"v":"one"}`, func(ctx context.Context, n int64) error {
		if n == 1 {
			pass()
			<-ctx.Done()
		}
		return nil
	})
	count := func(label string, out map[string]any, err error) int {
		t.Helper()
		if err != nil || out["first"] != "one" {
			t.Fatalf("PRE (%s): the first stage must answer: out=%v err=%v", label, out, err)
		}
		n, _ := out["n"].(float64)
		return int(n)
	}

	out, err := h.resolve1902(cache.WithSeedResolveMemo(cut, memo), "w-1902-a", raName, 0, 0)
	if n := count("the cut resolve", out, err); n != 0 || calls.Load() != 1 {
		t.Fatalf("PRE: the second stage must not run once the time is up (items %d, first-stage calls %d)", n, calls.Load())
	}
	live := cache.WithSeedResolveMemo(base, memo)
	out, err = h.resolve1902(live, "w-1902-a", raName, 0, 0)
	if n := count("the retry", out, err); n < 2 {
		t.Fatalf("#1902 RED: the retry of a cut resolve got the cut result back from the memo (items %d, first-stage calls %d)", n, calls.Load())
	}
	out, err = h.resolve1902(live, "w-1902-b", raName, 0, 0)
	if n := count("the sibling", out, err); n < 2 {
		t.Fatalf("#1902 RED: the sibling widget got the cut result (items %d)", n)
	}
	if hits, _ := memo.Stats(); hits != 1 || calls.Load() != 2 {
		t.Fatalf("a whole result must still be shared: memo hits %d (want 1), first-stage calls %d (want 2)", hits, calls.Load())
	}
}

// pageRun1902 numbers S1's RESTActions: slicing verdicts live as long as the
// process, so each arm, and each -count repetition, needs a key of its own.
var pageRun1902 atomic.Int64

func TestIssue1902_S1_NoSlicingVerdictFromAPartialFullList(t *testing.T) {
	const filter = `(.slice.offset // 0) as $o
| (((.first.list // []) + ((.items.items // []) | map({n: .metadata.name}))) | sort_by(.n)) as $all
| (.slice.perPage // ($all | length)) as $pp
| {items: $all[$o:($o + $pp)]}`
	for name, end := range map[string]func(cancel, pass func(), ctx context.Context) error{
		"the client left":  func(cancel, _ func(), ctx context.Context) error { cancel(); <-ctx.Done(); return nil },
		"the time ran out": func(_, pass func(), ctx context.Context) error { pass(); <-ctx.Done(); return nil },
		"one stage failed": func(_, _ func(), _ context.Context) error { return errors.New("upstream 1902") },
	} {
		t.Run(name, func(t *testing.T) {
			raName := fmt.Sprintf("i1902-page-%d", pageRun1902.Add(1))
			h := newI912Harness(t, twoStageRA1902(raName, filter), raObj1902(inner1902, map[string]any{}))
			raKey := h.raKey(raName)
			shape := seedFullListShape(gvr(), edge3BackingNS, raName,
				&templatesv1.RESTAction{Spec: templatesv1.RESTActionSpec{Filter: ptr.To(filter)}})
			base := f6CtxWithUser(t, "admin", []string{"system:masters"})
			limited, pass := limitctx.New(base)
			var parent context.Context = limited
			cancel := func() {}
			if name == "the client left" {
				parent, cancel = context.WithCancel(base)
			}
			defer cancel()
			// First sight resolves the page (call 1), then the full list (call 2).
			calls := nested1902(t, `{"list":[{"n":"a1"},{"n":"a2"}]}`, func(ctx context.Context, n int64) error {
				if n == 2 {
					return end(cancel, pass, ctx)
				}
				return nil
			})

			out, err := h.resolve1902(parent, "w-1902-page", raName, 3, 1)
			if items, _ := out["items"].([]any); err != nil || len(items) != 3 || calls.Load() != 2 {
				t.Fatalf("PRE: the page must be whole and the full list be resolved after it (items %d, calls %d, err %v)", len(items), calls.Load(), err)
			}
			if sliceable, known := cache.SliceabilityLookupCtx(context.Background(), raKey, shape); known {
				t.Fatalf("#1902 RED: a page was compared with a partial full list and the verdict sliceable=%v was recorded for "+
					"everyone who shares the key", sliceable)
			}
			if _, stored := cache.ResolvedCache().GetNoTouch(raKey); stored {
				t.Fatal("#1902 RED: the partial full list was stored")
			}

			if _, err := h.resolve1902(base, "w-1902-page", raName, 3, 1); err != nil {
				t.Fatalf("the next request: %v", err)
			}
			if sliceable, known := cache.SliceabilityLookupCtx(context.Background(), raKey, shape); !known || !sliceable {
				t.Fatalf("the next request must record the right verdict: known=%v sliceable=%v", known, sliceable)
			}
			if _, stored := cache.ResolvedCache().GetNoTouch(raKey); !stored {
				t.Fatal("the next request must store the full list")
			}
		})
	}
}

func TestIssue1902_S2_AnAlwaysFailingStageCostsOneResolvePerVisit(t *testing.T) {
	raName := fmt.Sprintf("i1902-page-%d", pageRun1902.Add(1))
	h := newI912Harness(t, twoStageRA1902(raName, `(.slice.offset // 0) as $o
| ((.items.items // []) | map({n: .metadata.name}) | sort_by(.n)) as $all
| (.slice.perPage // ($all | length)) as $pp
| {items: $all[$o:($o + $pp)]}`), raObj1902(inner1902, map[string]any{}))
	base := f6CtxWithUser(t, "admin", []string{"system:masters"})
	calls := nested1902(t, "", func(context.Context, int64) error { return errors.New("not installed 1902") })
	for visit := int64(1); visit <= 3; visit++ {
		out, err := h.resolve1902(base, "w-1902-failing", raName, 1, 1)
		if items, _ := out["items"].([]any); err != nil || len(items) != 1 {
			t.Fatalf("PRE: visit %d must answer its page from the other stage (items %d, err %v)", visit, len(items), err)
		}
		if n := calls.Load(); n != visit {
			t.Fatalf("S2 RED: after %d visit(s) the failing stage ran %d times, want one resolve per visit: the full list is "+
				"resolved too, for a verdict that is never recorded", visit, n)
		}
	}
}
