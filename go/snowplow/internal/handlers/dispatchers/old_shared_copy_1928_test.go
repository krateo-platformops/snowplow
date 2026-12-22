package dispatchers

// old_shared_copy_1928_test.go — #1928: an answer that is stored for the first time
// between a change and the refresh of the shared copy it reads must not keep the old
// content.
//
// Real, end to end: the watcher and its events, the rights, restActionHandler.ServeHTTP
// and seedOneRestaction, the stored copies, and the real refresher running
// resolveAndPopulateL1. As in production it has snowplow's own endpoint and REST config:
// without a REST config a RESTAction's refresh runs no stage and stores an empty answer. The refresher is held while the first answer is built, so the order is
// always the same: a copy is read and stored, the object changes, somebody else gets
// their first answer, the refresher runs until it has nothing left to do.
//
//	S1  the copy of one object read by name. The first answer is a visitor's, or the
//	    prewarm's.
//	S2  the copy of a list across namespaces: as snowplow stores it, and as a plain
//	    copy, which it still is whenever a list cannot follow events.
//	S3  the first answer begins while the change has its number and has not reached the
//	    object's bucket: the old copy still looks unchanged, and the answer's own
//	    beginning is not before the change.
//
// Control in every case: the answer that was stored before the change ends up fresh.
// RED on main: all of them.
//
// Mutations: accept a plain copy without a question → S1, S2 RED; do not note the age of
// the copy → S3 RED.

import (
	"bytes"
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/snowplow/internal/cache"
	restactionsapi "github.com/krateo-platformops/snowplow/internal/resolvers/restactions/api"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/client-go/rest"
)

const (
	old1928 = "PUBDATA-681" // what c681Setup puts into pub/p
	new1928 = "NEWDATA-1928"
)

type env1928 struct {
	*c681Env
	base cache.RefresherWork
	run  func() // lets the held refresher go on
}

// setup1928 is the #681 world with its RESTAction ra, a running refresher that is held
// at its first refresh, and rights to list ConfigMaps in every namespace if everywhere.
func setup1928(t *testing.T, ra *unstructured.Unstructured, everywhere bool) *env1928 {
	t.Helper()
	i187RefresherEnv(t)
	cache.ResetRefresherForTest()
	e := &env1928{c681Env: c681Setup(t)}
	t.Cleanup(cache.ResetRefresherForTest)
	e.ra = ra
	e.create(t, h1RAGVR, ra)
	e.create(t, h1RAGVR, ra1902(inner1902, map[string]any{})) // what S3's second stage names
	if _, ch := e.rw.EnsureResourceType(h1RAGVR); ch != nil {
		select {
		case <-ch:
		case <-time.After(5 * time.Second):
			t.Fatal("SETUP: the restactions informer did not sync")
		}
	}
	if !k547WaitFor(t, 5*time.Second, "the RESTAction", func() bool {
		_, ok := e.rw.GetObject(context.Background(), h1RAGVR, h1NS, c681RA)
		return ok && e.rw.IsServable(h1RAGVR)
	}) {
		t.Fatal("SETUP: the RESTAction never reached the informer")
	}
	e.rw.WaitTypesWatchedForTest(t, h1RAGVR) // #1787: its event refreshes every page
	if everywhere {
		before := e.key(t, c681A)
		e.update(t, c681CRGVR, c681CR("grantable681", c681GetCM))
		e.waitKeyMoves(t, c681A, before, "the right to list everywhere")
	}

	held := make(chan struct{})
	e.run = sync.OnceFunc(func() { close(held) })
	var dials atomic.Int64
	server, token := c681SAServer(t, &dials), s425SAToken()
	for _, class := range []string{"restactions", cache.CacheEntryClassApistage} {
		cache.RegisterRefreshFunc(class, func(ctx context.Context, _ string, in cache.ResolvedKeyInputs) error {
			<-held
			return resolveAndPopulateL1(ctx, in, &endpoints.Endpoint{ServerURL: server.URL, Token: token}, &rest.Config{Host: server.URL, BearerToken: token})
		})
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(func() { e.run(); cancel() })
	cache.StartRefresher(ctx)
	e.base = cache.RefresherWorkSnapshot()
	return e
}

// change writes the new value into pub/p and waits until its event was counted.
func (e *env1928) change(t *testing.T) {
	t.Helper()
	before := cache.DepGenEpochNow()
	for try := 0; try < 5; try++ { // again if the watch was not there yet
		e.update(t, c681CMs, c681CMObj("pub", "p", new1928))
		if k547WaitFor(t, 2*time.Second, "the change", func() bool {
			return cache.ContentCoordinateMovedSince(c681CMs, "pub", "p", before)
		}) {
			return
		}
	}
	t.Fatal("PRECONDITION: the change never arrived")
}

// sharedCopy is the stored copy of a ConfigMap read by name, or of the list in ns ("" =
// in every namespace).
func sharedCopy1928(ns, name string) (*cache.ResolvedEntry, bool) {
	return cache.ResolvedCache().GetNoTouch(cache.ComputeKey(cache.ResolvedKeyInputs{
		CacheEntryClass: cache.CacheEntryClassApistage, Version: c681CMs.Version, Resource: c681CMs.Resource, Namespace: ns, Name: name}))
}

// afterTheChange changes the object, has first build the first answer for c681B (it
// returns what a visitor got), lets the refresher finish, and checks both stored answers.
func (e *env1928) afterTheChange(t *testing.T, ns, name string, plain bool, first func() []byte) {
	t.Helper()
	e.change(t)
	shared, ok := sharedCopy1928(ns, name)
	if !ok {
		t.Fatal("PRECONDITION: the shared copy is gone")
	}
	switch isPlain := shared.ListCell() == nil; {
	case plain && !isPlain:
		t.Fatal("PRECONDITION: the shared copy is not a plain one")
	case isPlain && (!bytes.Contains(shared.Raw(), []byte(old1928)) || bytes.Contains(shared.Raw(), []byte(new1928))):
		t.Fatalf("PRECONDITION: the shared copy is not the old one: %s", s425Trunc(shared.Raw()))
	}
	if _, ok := e.cell(c681B, t); ok {
		t.Fatal("PRECONDITION: the second answer was stored before")
	}
	if got := first(); got != nil && !bytes.Contains(got, []byte(new1928)) {
		t.Errorf("RED: a visitor who came after the change was answered with the old content: %s", s425Trunc(got))
	}
	e.finish(t)
}

// finish lets the held refresher work until it has nothing left to do: then both stored
// answers must hold the new content.
func (e *env1928) finish(t *testing.T) {
	t.Helper()
	if _, ok := e.cell(c681B, t); !ok {
		t.Fatal("PRECONDITION: the first answer was not stored")
	}
	e.run()
	if !k547WaitFor(t, 20*time.Second, "the refresh", func() bool {
		body, ok := e.cell(c681A, t)
		return ok && bytes.Contains(body, []byte(new1928))
	}) {
		body, ok := e.cell(c681A, t)
		t.Fatalf("CONTROL: the answer stored before the change never became fresh (stored %v): %s", ok, s425Trunc(body))
	}
	if _, err := cache.WaitRefresherQuiescentForTest(e.base, 20*time.Second); err != nil {
		t.Fatalf("PRECONDITION: the refresher is not finished: %v", err)
	}
	if body, ok := e.cell(c681B, t); !ok || bytes.Contains(body, []byte(old1928)) || !bytes.Contains(body, []byte(new1928)) {
		t.Errorf("RED: everything is refreshed and the answer stored after the change still holds the old content (stored %v): %s", ok, s425Trunc(body))
	}
}

func TestOldSharedCopy1928_S1_OneObjectByName(t *testing.T) {
	for _, who := range []string{"a visitor", "the prewarm"} {
		t.Run(who, func(t *testing.T) {
			e := setup1928(t, c681RAObj("/api/v1/namespaces/pub/configmaps/p"), false)
			e.call(t, c681A)
			if _, ok := e.cell(c681A, t); !ok {
				t.Fatal("PRECONDITION: the answer before the change was not stored")
			}
			e.afterTheChange(t, "pub", "p", true, func() []byte {
				if who == "a visitor" {
					body, _ := e.call(t, c681B)
					return body
				}
				var dials atomic.Int64
				e.seed(t, seedTarget{Groups: c681B.groups}, c681SAServer(t, &dials).URL)
				return nil
			})
		})
	}
}

// listEverywhere1928 is a RESTAction that lists the ConfigMaps of two namespaces, which
// snowplow answers from one list across all of them.
func listEverywhere1928() *unstructured.Unstructured {
	ra := c681RAObj()
	ra.Object["spec"] = map[string]any{"api": []any{map[string]any{"name": "maps",
		"path":      `${ "/api/v1/namespaces/" + (.) + "/configmaps" }`,
		"dependsOn": map[string]any{"name": "", "iterator": `["pub","x"]`}}}}
	return ra
}

func TestOldSharedCopy1928_S2_AListAcrossNamespaces(t *testing.T) {
	for _, plain := range []bool{false, true} {
		name := "as it is stored"
		if plain {
			name = "a plain copy"
		}
		t.Run(name, func(t *testing.T) {
			if plain {
				t.Cleanup(cache.SetListCellAnchoringForTest(false))
			}
			e := setup1928(t, listEverywhere1928(), true)
			e.call(t, c681A) // finds no shared list, answers from one list per namespace, starts filling it
			restactionsapi.WaitClusterListAsyncIdleForTest()
			if _, ok := e.cell(c681A, t); !ok {
				t.Fatal("PRECONDITION: the answer before the change was not stored")
			}
			if _, ok := sharedCopy1928("", ""); !ok {
				t.Fatal("PRECONDITION: there is no shared list")
			}
			warm, _ := cache.ClusterListCellCounters()
			e.afterTheChange(t, "", "", plain, func() []byte {
				body, _ := e.call(t, c681B)
				if got, _ := cache.ClusterListCellCounters(); got != warm+1 {
					t.Fatalf("PRECONDITION: the second answer did not use the shared list (%d uses)", got-warm)
				}
				return body
			})
		})
	}
}

func TestOldSharedCopy1928_S3_TheChangeHasItsNumberButHasNotReachedTheObject(t *testing.T) {
	ra := ra1902(c681RA, map[string]any{"filter": filter1902, "api": []any{cmStage1902(""), nestedStage1902("cm")}})
	e := setup1928(t, ra, false)
	var betweenReadAndWrite atomic.Pointer[func()] // run by the second stage, after the ConfigMap was read
	nested1902(t, func(context.Context, int64) string {
		if f := betweenReadAndWrite.Swap(nil); f != nil {
			(*f)()
		}
		return "one"
	})
	e.call(t, c681A)
	if _, ok := e.cell(c681A, t); !ok {
		t.Fatal("PRECONDITION: the answer before the change was not stored")
	}

	numbered, goOn := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(goOn) })
	t.Cleanup(release)
	var first atomic.Bool
	t.Cleanup(cache.SetDepBumpHookForTest(func(stage string) {
		if stage == "after_add" && first.CompareAndSwap(false, true) {
			close(numbered)
			<-goOn
		}
	}))
	marks := cache.Deps().Stats().DirtyMarkTotal
	for try := 0; !first.Load() && try < 5; try++ { // again if the watch was not there yet
		e.update(t, c681CMs, c681CMObj("pub", "p", new1928))
		k547WaitFor(t, 2*time.Second, "the change", first.Load)
	}
	select {
	case <-numbered:
	case <-time.After(time.Second):
		t.Fatal("PRECONDITION: the change never arrived")
	}
	event := func() { // the change reaches the object and marks what depends on it
		release()
		if !k547WaitFor(t, 10*time.Second, "the marks", func() bool { return cache.Deps().Stats().DirtyMarkTotal > marks }) {
			t.Error("PRECONDITION: the change marked nothing")
		}
	}
	betweenReadAndWrite.Store(&event)
	if body, _ := e.call(t, c681B); !bytes.Contains(body, []byte(old1928)) || betweenReadAndWrite.Load() != nil {
		t.Fatalf("PRECONDITION: this answer was not built from the old copy: %s", s425Trunc(body))
	}
	e.finish(t)
}
