package dispatchers

// issue1882_not_installed_start_test.go — #1882: a platform's start, with many pages that
// name the same missing types. What is asked, and what is logged?
//
// REAL: the start's own sequence (phase1WarmupWith: the walk, the wait for every first
// list, the pass that warms shared content, the seed of every group of people) and the
// resolver. REDUCED: the walk resolves each page's RESTAction as snowplow itself, without
// the widgets above it.
//
//   - The walk finds the first 404, and that starts the two informers. Until they have
//     listed, every read of a missing type is asked and logged at ERROR, as before.
//   - The start waits for every first list before it fills pages. So whatever follows is
//     answered without a request, and logs one INFO line per type, whatever the number of
//     pages and people.
//
// Mutation: a 404 starts no informer → RED.

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	templatesv1 "github.com/krateo-platformops/snowplow/apis/templates/v1"
	"github.com/krateo-platformops/snowplow/internal/cache"
	"github.com/krateo-platformops/snowplow/internal/objects"
	"github.com/krateo-platformops/snowplow/internal/resolvers/restactions"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

const (
	start1882Failed = "api call response failure"
	start1882Known  = "cache.type_not_installed"
)

// start1882Counts counts the lines of buf since the last call, by level and message.
func start1882Counts(t *testing.T, buf *syncBuffer, from *int) map[string]int {
	t.Helper()
	n := map[string]int{}
	if buf.Len() == 0 {
		return n
	}
	lines := lines1882(t, buf, slog.LevelInfo)
	for _, l := range lines[*from:] {
		n[l]++
	}
	*from = len(lines)
	return n
}

func TestIssue1882N_S_AStartWithManyPagesOfMissingTypes(t *testing.T) {
	const pages = 40
	types := []schema.GroupVersionResource{n1882Agents, n1882Servers, n1882Proposals}
	groups := []ident681{n1882Alice, n1882Dora}
	for _, tc := range []struct {
		name string
		late bool // the CRDs are listed only after the walk: the most that can be asked
	}{{"the CRDs are listed after the walk", true}, {"the CRDs are listed at once", false}} {
		t.Run(tc.name, func(t *testing.T) {
			engineLatchTestMu.Lock()
			defer engineLatchTestMu.Unlock()
			e := n1882Setup(t)
			resetExitWorld(t)
			release := func() {}
			if tc.late {
				release = e.holdList(n1882CRDs)
			}

			var stages []map[string]any
			for _, gvr := range types {
				stages = append(stages, n1882UAF(gvr))
			}
			e.page(stages...)
			byName := map[string]*unstructured.Unstructured{n1882RA: e.ra}
			var roots []navigationRoot
			var refs []templatesv1.ObjectReference
			content := newContentPrewarmHarvester()
			for i := 0; i < pages; i++ {
				ra := e.ra
				if i > 0 {
					ra = e.ra.DeepCopy()
					ra.SetName(fmt.Sprintf("%s-%02d", n1882RA, i))
					e.apply(h1RAGVR, ra)
					byName[ra.GetName()] = ra
				}
				roots = append(roots, navigationRoot{Root: ra, GVR: h1RAGVR})
				ref := templatesv1.ObjectReference{Reference: templatesv1.Reference{Name: ra.GetName(), Namespace: h1NS},
					APIVersion: h1RAGVR.Group + "/" + h1RAGVR.Version, Resource: h1RAGVR.Resource}
				refs = append(refs, ref)
				content.refs[ref.Namespace+"/"+ref.Name] = ref
			}
			get := func(_ context.Context, ref templatesv1.ObjectReference) objects.Result {
				return objects.Result{GVR: h1RAGVR, Unstructured: byName[ref.Name].DeepCopy()}
			}
			prevSeed, prevBack, prevEnum, prevTarget := seedObjectsGetFn, backgroundRESTActionGetFn, enumeratePrewarmTargetsForGVRFn, restActionTargetGVRFn
			t.Cleanup(func() {
				seedObjectsGetFn, backgroundRESTActionGetFn, enumeratePrewarmTargetsForGVRFn, restActionTargetGVRFn = prevSeed, prevBack, prevEnum, prevTarget
			})
			seedObjectsGetFn, backgroundRESTActionGetFn = get, get
			enumeratePrewarmTargetsForGVRFn = func(gvr schema.GroupVersionResource, verb string) (out []cache.PrewarmTarget) {
				for _, id := range groups {
					out = append(out, cache.PrewarmTarget{BindingUID: "uid-" + id.groups[0], Subject: cache.SubjectIdentity{Groups: id.groups},
						GVR: gvr, Verb: verb, CollapsedBindings: 1})
				}
				return out
			}
			restActionTargetGVRFn = func(context.Context, templatesv1.ObjectReference) (schema.GroupVersionResource, string) {
				return n1882Agents, raTargetFound
			}

			buf := &syncBuffer{}
			prevLog := slog.Default()
			slog.SetDefault(slog.New(slog.NewJSONHandler(buf, &slog.HandlerOptions{Level: slog.LevelInfo})))
			t.Cleanup(func() { slog.SetDefault(prevLog) })

			walked := 0
			resolve := func(ctx context.Context, root navigationRoot) error {
				if walked++; walked == len(roots) {
					defer release()
				}
				var ra templatesv1.RESTAction
				if err := runtime.DefaultUnstructuredConverter.FromUnstructured(root.Root.Object, &ra); err != nil {
					return err
				}
				_, err := restactions.Resolve(withPhase1SAContext(ctx, e.saEP, e.saRC),
					restactions.ResolveOptions{In: &ra, SArc: e.saRC, AuthnNS: n1882AuthnNS, PerPage: -1, Page: -1})
				return err
			}
			var walkReads, contentReads, seen int
			var walkLines, contentLines map[string]int
			ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
			defer cancel()
			before := e.count()
			err := phase1WarmupWith(ctx, e.rw, func(context.Context) ([]navigationRoot, error) { return roots, nil }, resolve,
				func(ctx context.Context) {
					walkReads, walkLines = e.count()-before, start1882Counts(t, buf, &seen)
					runContentPrewarmPass(ctx, content, e.saEP, e.saRC, n1882AuthnNS)
					contentReads, contentLines = e.count()-before-walkReads, start1882Counts(t, buf, &seen)
				}, nil,
				func(ctx context.Context) error {
					return seedScopeYielding(ctx, refs, nil, e.saEP, e.saRC, n1882AuthnNS, seedModeBoot)
				}, nil)
			if err != nil {
				t.Fatalf("SETUP: the start failed: %v", err)
			}
			seedReads, seedLines := e.count()-before-walkReads-contentReads, start1882Counts(t, buf, &seen)
			t.Logf("%d pages, %d missing types, %d groups: requests walk %d, shared content %d, seed %d; ERROR lines %d, %d, %d; INFO lines of a failed call %d, %d, %d; %s %d",
				pages, len(types), len(groups), walkReads, contentReads, seedReads,
				walkLines["ERROR "+start1882Failed], contentLines["ERROR "+start1882Failed], seedLines["ERROR "+start1882Failed],
				walkLines["INFO "+start1882Failed], contentLines["INFO "+start1882Failed], seedLines["INFO "+start1882Failed],
				start1882Known, seedLines["INFO "+start1882Known])

			// The walk asks at most once per page and type, and only what it asked is an ERROR.
			most := pages * len(types)
			if walkReads == 0 || walkReads > most || (tc.late && walkReads != most) {
				t.Fatalf("SETUP: the walk made %d requests, want %d at most, and as many if the CRDs come late", walkReads, most)
			}
			if n := walkLines["ERROR "+start1882Failed]; n != walkReads {
				t.Errorf("the walk made %d requests that got a 404 and logged %d of them", walkReads, n)
			}
			if contentReads+seedReads != 0 {
				t.Errorf("RED #1882: after the first lists the start still asked %d times for types that are not installed", contentReads+seedReads)
			}
			for what, lines := range map[string]map[string]int{"shared content": contentLines, "seed": seedLines} {
				for l, n := range lines {
					if strings.HasPrefix(l, "ERROR ") || strings.HasSuffix(l, start1882Failed) {
						t.Errorf("RED #1882: %s: %d lines %q for a cluster that is as it should be", what, n, l)
					}
				}
			}
			if n := seedLines["INFO "+start1882Known]; n != len(types) {
				t.Errorf("RED #1882: %d lines say that a type is not installed, want one per type (%d)", n, len(types))
			}

			// The pages are there for the first visitor of either group.
			for _, id := range groups {
				if _, ok := e.stored(id); !ok {
					t.Errorf("RED #1882: the start did not store the page of %s", id.user)
					continue
				}
				a := e.visit(id)
				for _, gvr := range types {
					n1882Want(a, gvr.Resource)
				}
				if a.reads != 0 || len(a.log) != 0 {
					t.Errorf("RED #1882: the first visit of %s made %d requests and logged %v", id.user, a.reads, a.log)
				}
			}
		})
	}
}
