package dispatchers

// issue1787_discovery_flap_test.go — #1787, FV-F and FV-U: a type that IS
// synced and stops being servable is OUTSIDE the rule.
//
// Every other arm of the first-view harness has a type whose informer has not
// delivered its first LIST. These two start from a type that is servable
// (synced, watch healthy, confirmed by discovery) and take servability away
// through discovery: a successful answer that omits the type (the watcher
// un-confirms it), then one that lists it again. The watch keeps working
// throughout, so the type's events still reach the cells: what is stored for it
// can be invalidated, and it is stored and served as before #1787.
//
// The counts FV-F pins are the ones measured on main (1cd4b295) with this same
// sequence. An earlier form of the rule (every "not servable" read is awaited)
// measured differently on the changed-object step: viewers were served the
// object from before the change, out of the known-stale content cell, and the
// cell flipped between served and unserved at every refresh.
//
//	FV-F  two served cells, two keys.
//	      the flap alone: no work, the cells are still served;
//	      a mark per cell, nothing of the type changed: one re-resolve per
//	        cell, answered from the stored per-object content, no apiserver
//	        call, no signal;
//	      the object changes (a real informer event): the dependency watcher
//	        retries it on the refresher's budget, then marks the cells; one
//	        re-resolve and one apiserver call per cell, one frame, and the
//	        cells are SERVED, holding the apiserver's answer;
//	      every later mark: one re-resolve, one apiserver call, one frame per
//	        cell; every read is a hit of the apiserver's latest answer;
//	      no cell is ever provisional, no record is held, no mark is dropped;
//	      the re-confirmation: no work; the next event of the object is read
//	        from the informer again.
//	FV-U  THE OPEN CASE, pinned as it is on main: a FIRST view (no cell yet)
//	      of a type that is synced and not servable stores nothing and carries
//	      no refresh key; every read of it is the requester's own dial; the
//	      first read after the type is servable again stores and arms.

import (
	"bytes"
	"context"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/endpoints"
	"github.com/krateo-platformops/snowplow/internal/cache"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
)

// fv1787Disco is the discovery client of the arm: it answers every
// group/version successfully, with the resources of the harness minus the
// ones the arm has taken away.
type fv1787Disco struct {
	mu     sync.Mutex
	serves map[schema.GroupVersionResource]struct{}
	absent map[schema.GroupVersionResource]struct{}
}

func (d *fv1787Disco) ServerResourcesForGroupVersion(gv string) (*metav1.APIResourceList, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := &metav1.APIResourceList{GroupVersion: gv}
	for gvr := range d.serves {
		if _, gone := d.absent[gvr]; gone || gvr.GroupVersion().String() != gv {
			continue
		}
		out.APIResources = append(out.APIResources, metav1.APIResource{
			Name: gvr.Resource, Namespaced: true, Verbs: metav1.Verbs{"get", "list", "watch"},
		})
	}
	return out, nil
}

func (d *fv1787Disco) omit(gvr schema.GroupVersionResource, gone bool) {
	d.mu.Lock()
	defer d.mu.Unlock()
	if gone {
		d.absent[gvr] = struct{}{}
		return
	}
	delete(d.absent, gvr)
}

// fv1787WireDiscovery gives the harness watcher a discovery client that serves
// every registered type and also, and confirms them all.
func fv1787WireDiscovery(t *testing.T, e *c681Env, also schema.GroupVersionResource) *fv1787Disco {
	t.Helper()
	d := &fv1787Disco{
		serves: map[schema.GroupVersionResource]struct{}{also: {}},
		absent: map[schema.GroupVersionResource]struct{}{},
	}
	for _, gvr := range e.rw.RegisteredGVRs() {
		d.serves[gvr] = struct{}{}
	}
	e.rw.SetDiscoveryClient(d)
	e.rw.RefreshDiscovery(context.Background())
	for gvr := range d.serves {
		if gvr != also && !e.rw.IsServable(gvr) {
			t.Fatalf("PRE: %s must stay servable once discovery is wired", gvr)
		}
	}
	return d
}

// fv1787Changed marks the object as changed during the flap, fv1787Recovered
// as changed again after it.
const (
	fv1787Changed   = "CHANGED-1787-FLAP"
	fv1787Recovered = "CHANGED-1787-AFTER"
)

// fv1787Signals is the number of refresh signals published so far, for every
// key (a signal suppressed by the per-key coalesce window is counted too).
func fv1787Signals() uint64 {
	st := cache.RefreshBroadcasterStatsSnapshot()
	return st.Published + st.Coalesced
}

// fv1787DrainFrames returns the frames the stream delivers, per key, until it
// has been quiet for a second (longer than the coalesce window, so a trailing
// frame is in).
func fv1787DrainFrames(frames <-chan string) map[string]int {
	got := map[string]int{}
	for {
		select {
		case k := <-frames:
			got[k]++
		case <-time.After(time.Second):
			return got
		}
	}
}

// fv1787Flap is the two arms' start: the type servable with its object in the
// informer, a discovery client wired, the content cell's refresher registered
// as production does (RegisterRefreshHandlers registers one function for every
// class), and a 1 ms backoff (the dependency watcher retries an event of a type
// that is not servable on the refresher's backoff and budget).
func fv1787Flap(t *testing.T, k fv1787Kind) (*fv1787Env, *fv1787Disco) {
	t.Helper()
	e := fv1787Setup(t, k, fv1787Opts{paths: []string{k.path}, refresher: true, token: c681A.token(), backoffMS: "1"})
	tok := c681A.token()
	cache.RegisterRefreshFunc(cache.CacheEntryClassApistage, func(ctx context.Context, _ string, in cache.ResolvedKeyInputs) error {
		return resolveAndPopulateL1(ctx, in, &endpoints.Endpoint{ServerURL: e.user.URL, Token: tok}, &rest.Config{Host: e.user.URL, BearerToken: tok})
	})
	e.createObject(t) // before the type is registered: it is in the informer's first LIST
	e.release()       // nothing holds that LIST in these arms
	d := fv1787WireDiscovery(t, e.c681Env, k.gvr)
	n1080WaitServable(t, k.gvr)
	return e, d
}

// flap takes the type out of discovery's answer (gone) or puts it back, and
// runs the discovery pass.
func (d *fv1787Disco) flap(t *testing.T, e *fv1787Env, gone bool) {
	t.Helper()
	d.omit(e.kind.gvr, gone)
	e.rw.RefreshDiscovery(context.Background())
	if !e.rw.IsRegistered(e.kind.gvr) || !e.rw.IsSynced(e.kind.gvr) || e.rw.IsServable(e.kind.gvr) == gone {
		t.Fatalf("PRE: the discovery pass must leave the type registered, synced and servable=%v", !gone)
	}
}

// objDials is the number of apiserver calls made for the object itself.
func (e *fv1787Env) objDials() int64 {
	if n, ok := e.pathDials.Load(e.kind.path); ok {
		return n.(*atomic.Int64).Load()
	}
	return 0
}

func TestIssue1787_FVF_ADiscoveryFlapOfAServableType(t *testing.T) {
	fv1787EachKind(t, func(t *testing.T, k fv1787Kind) {
		const arm = "FV-F"
		ctx := context.Background()
		e, d := fv1787Flap(t, k)

		cells := []struct {
			id  ident681
			key string
		}{{c681A, e.key}, {c681B, e.c681Env.key(t, c681B)}}
		if cells[0].key == cells[1].key {
			t.Fatal("PRE: the two viewers must have a cell each")
		}
		nCells := int64(len(cells))
		// holdsOne: key's cell is resident, ORDINARY (served) and holds want;
		// holds: every cell is.
		holdsOne := func(key, want string) bool {
			cell, ok := cache.ResolvedCache().GetNoTouch(key)
			return ok && !cell.Provisional() && bytes.Contains(cell.RawJSON, []byte(want))
		}
		holds := func(want string) bool { return holdsOne(cells[0].key, want) && holdsOne(cells[1].key, want) }
		// served: the next /call of every viewer is a hit of its cell, holding
		// want: no apiserver call.
		served := func(when, want string) {
			t.Helper()
			for _, c := range cells {
				rec, dials := e.serve(t, c.id)
				if dials != 0 || !bytes.Contains(rec.Body.Bytes(), []byte(want)) || !holdsOne(c.key, want) {
					t.Fatalf("%s RED: %s, %s is not answered from a served cell holding %s (dials %d): %s",
						arm, when, c.id.user, want, dials, s425Trunc(rec.Body.Bytes()))
				}
			}
		}
		// counts: re-resolves of the cells by the refresher, apiserver calls for
		// the object, refresh signals.
		type counts struct {
			resolves, objDials int64
			signals            uint64
		}
		now := func() counts { return counts{e.refreshes.Load(), e.objDials(), fv1787Signals()} }
		since := func(c0 counts) counts {
			c := now()
			return counts{c.resolves - c0.resolves, c.objDials - c0.objDials, c.signals - c0.signals}
		}
		// want: the work since c0 is exactly n re-resolves, n apiserver calls
		// for the object when dialled, n signals when announced, and frames
		// frames per armed key.
		frames, unsub := cache.SubscribeRefresh(map[string]struct{}{cells[0].key: {}, cells[1].key: {}})
		defer unsub()
		want := func(step string, c0 counts, n int64, dialled, announced bool) {
			t.Helper()
			exp := counts{resolves: n}
			perKey := 0
			if dialled {
				exp.objDials = n
			}
			if announced {
				exp.signals = uint64(n)
				perKey = int(n / nCells)
			}
			got := fv1787DrainFrames(frames) // also lets what is in flight land
			if c := since(c0); c != exp {
				t.Fatalf("%s RED: %s cost %+v, want %+v (as measured on main)", arm, step, c, exp)
			}
			for _, c := range cells {
				if got[c.key] != perKey || len(got) > len(cells) {
					t.Fatalf("%s RED: %s pushed frames %v, want %d per armed key", arm, step, got, perKey)
				}
			}
		}

		served("PRE: with the type servable", fv1787Marker) // the first /call fills each cell from the informer
		served("PRE: on the second read", fv1787Marker)
		fv1787DrainFrames(frames) // the fills' own announcements
		skipped0 := cache.RefreshSkippedUnservedForTest()

		// THE FLAP: discovery answers, and omits the type. By itself: no work.
		c0 := now()
		d.flap(t, e, true)
		served("after the flap began", fv1787Marker)
		want("the flap alone", c0, 0, false, false)

		// A mark per cell, nothing of the type changed: the re-resolve is
		// answered from the stored per-object content.
		e.ownDialAnswers(t) // what the apiserver would answer for the object (rv 1)
		c0 = now()
		for _, c := range cells {
			cache.DirtyMarkForTest(c.key)
		}
		i1126WaitFor(t, 10*time.Second, arm+": one re-resolve per cell", func() bool { return since(c0).resolves >= nCells })
		want("a mark per cell with the type unchanged", c0, nCells, false, false)
		served("after that mark", fv1787Marker)

		// The object changes: the watch is healthy, so the informer event
		// arrives. The dependency watcher cannot trust the informer, retries,
		// then marks; the cells' refresh asks the apiserver.
		c0 = now()
		cur, err := e.dyn.Resource(k.gvr).Namespace("pub").Get(ctx, fv1787Name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		cur.SetLabels(map[string]string{"changed": fv1787Changed})
		if _, err := e.dyn.Resource(k.gvr).Namespace("pub").Update(ctx, cur, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		i1126WaitFor(t, 20*time.Second, arm+" RED: the object's change during the flap did not reach the cells as SERVED cells holding the apiserver's answer", func() bool {
			return holds(fv1787OwnDial)
		})
		want("the object's change", c0, nCells, true, true)
		served("after the object changed", fv1787OwnDial)

		// Every later mark: one re-resolve, one apiserver call, one frame per
		// cell, and every read is a hit of the apiserver's latest answer.
		const rounds = 3
		for i := 0; i < rounds; i++ {
			rv := `"resourceVersion":"` + strconv.Itoa(i+2) + `"`
			fv1787OwnDialAnswers(t, e.c681Env, k, strconv.Itoa(i+2)) // the object changes again at the apiserver
			c0 = now()
			for _, c := range cells {
				cache.DirtyMarkForTest(c.key)
			}
			i1126WaitFor(t, 10*time.Second, arm+" RED: a mark during the flap did not bring the apiserver's latest answer into served cells", func() bool {
				return holds(rv)
			})
			want("a mark per cell during the flap", c0, nCells, true, true)
			served("during the flap", rv)
			e.rw.RefreshDiscovery(ctx) // a further pass that still omits the type
		}
		if got := cache.RefreshSkippedUnservedForTest() - skipped0; got != 0 {
			t.Fatalf("%s RED: %d marks were dropped as work for an unserved cell: a synced type is not awaited", arm, got)
		}
		if _, _, _, held := cache.ServableRemarkStatsForTest(); held != 0 {
			t.Fatalf("%s RED: %d records are held against a type that has synced", arm, held)
		}

		// THE TYPE IS CONFIRMED AGAIN: no work.
		c0 = now()
		d.flap(t, e, false)
		e.rw.RefreshDiscovery(ctx) // a further pass
		want("the re-confirmation", c0, 0, false, false)
		served("after the re-confirmation", `"resourceVersion":"`+strconv.Itoa(rounds+1)+`"`)

		// The object's next event is read from the informer again.
		c0 = now()
		cur, err = e.dyn.Resource(k.gvr).Namespace("pub").Get(ctx, fv1787Name, metav1.GetOptions{})
		if err != nil {
			t.Fatal(err)
		}
		cur.SetLabels(map[string]string{"changed": fv1787Recovered})
		if _, err := e.dyn.Resource(k.gvr).Namespace("pub").Update(ctx, cur, metav1.UpdateOptions{}); err != nil {
			t.Fatal(err)
		}
		i1126WaitFor(t, 20*time.Second, arm+" RED: after the re-confirmation the object's next change did not reach the cells from the informer", func() bool {
			return holds(fv1787Recovered)
		})
		fv1787DrainFrames(frames)
		if c := since(c0); c.objDials != 0 {
			t.Fatalf("%s RED: after the re-confirmation the object's change cost %d apiserver calls: the informer answers", arm, c.objDials)
		}
		t.Logf("%s measured, the object's next change after the re-confirmation: %+v", arm, since(c0))
		served("after the object changed again", fv1787Recovered)
	})
}

// FV-U — THE OPEN CASE, pinned as it is on main. A first view (no cell yet) of
// a type that is synced and not servable is not in the rule: the requester's
// own dial answers, nothing is stored and the response carries no refresh key,
// so that page is not pushed to until it is read again. Not a special case to
// add here: the PR's open list has its reachability.
func TestIssue1787_FVU_AFirstViewOfASyncedTypeThatIsNotServable(t *testing.T) {
	fv1787EachKind(t, func(t *testing.T, k fv1787Kind) {
		const arm = "FV-U"
		e, d := fv1787Flap(t, k)
		d.flap(t, e, true)
		e.ownDialAnswers(t)
		for i := 0; i < 2; i++ {
			d0 := e.objDials()
			rec, _ := e.serve(t, c681A)
			dials := e.objDials() - d0 // the object's own: a first touch of a named group also asks discovery
			_, stored := cache.ResolvedCache().GetNoTouch(e.key)
			if dials != 1 || !bytes.Contains(rec.Body.Bytes(), []byte(fv1787OwnDial)) || stored || rec.Header().Get(refreshKeyHeader) != "" {
				t.Fatalf("%s: read %d of a synced, not servable type with no cell: dials %d, stored %v, refresh key %q; pinned as one own dial, nothing stored, no key: %s",
					arm, i+1, dials, stored, rec.Header().Get(refreshKeyHeader), s425Trunc(rec.Body.Bytes()))
			}
		}
		if _, _, _, held := cache.ServableRemarkStatsForTest(); held != 0 {
			t.Fatalf("%s RED: %d records are held against a type that has synced", arm, held)
		}
		d.flap(t, e, false)
		d0 := e.objDials()
		rec, _ := e.serve(t, c681A)
		dials := e.objDials() - d0
		cell, stored := cache.ResolvedCache().GetNoTouch(e.key)
		if dials != 0 || !stored || cell.Provisional() || !bytes.Contains(rec.Body.Bytes(), []byte(fv1787Marker)) || rec.Header().Get(refreshKeyHeader) != e.key {
			t.Fatalf("%s RED: the first read after the type is servable again is not answered by the informer, stored and armed (dials %d, stored %v)", arm, dials, stored)
		}
	})
}
