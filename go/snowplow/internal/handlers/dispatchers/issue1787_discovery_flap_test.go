package dispatchers

// issue1787_discovery_flap_test.go — #1787, FV-F: a discovery flap.
//
// Every other arm of the first-view harness makes a type "registered and not
// servable" by holding its informer's first LIST. This one starts from a type
// that IS servable (synced, watch healthy, confirmed by discovery) with two
// SERVED cells filled from its informer, and takes servability away the other
// way: a successful discovery answer that omits the type (the watcher
// un-confirms it), then one that lists it again.
//
// What it pins, per cell:
//
//	the flap alone changes nothing: the cell is still served from the cache;
//	a refresh of the cell during the flap (any dependency mark) replaces it
//	  with a cell that is not served: one re-resolve, one apiserver call by
//	  the refresher, one signal to the armed page;
//	every read during the flap is live (one apiserver call each, the answer
//	  as the apiserver has it then), and re-resolves and announces nothing,
//	  whatever marks and discovery passes arrive meanwhile;
//	the re-confirmation re-resolves the cell exactly once, from the informer
//	  (no apiserver call), announces it once, and the cell is served again; a
//	  further discovery pass does nothing.

import (
	"bytes"
	"context"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/krateo-platformops/snowplow/internal/cache"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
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

func TestIssue1787_FVF_ADiscoveryFlapOfAServableType(t *testing.T) {
	fv1787EachKind(t, func(t *testing.T, k fv1787Kind) {
		const arm = "FV-F"
		ctx := context.Background()
		e := fv1787Setup(t, k, fv1787Opts{paths: []string{k.path}, refresher: true, token: c681A.token()})
		e.createObject(t) // before the type is registered: it is in the informer's first LIST
		e.release()       // nothing holds that LIST in this arm
		d := fv1787WireDiscovery(t, e.c681Env, k.gvr)
		n1080WaitServable(t, k.gvr)

		cells := []struct {
			id  ident681
			key string
		}{{c681A, e.key}, {c681B, e.c681Env.key(t, c681B)}}
		if cells[0].key == cells[1].key {
			t.Fatal("PRE: the two viewers must have a cell each")
		}
		nCells := int64(len(cells))
		ordinary := func(key string) bool {
			cell, ok := cache.ResolvedCache().GetNoTouch(key)
			return ok && !cell.Provisional()
		}
		// served: the next /call of every viewer is answered from its cell.
		served := func(when string) {
			t.Helper()
			for _, c := range cells {
				rec, dials := e.serve(t, c.id)
				if dials != 0 || !bytes.Contains(rec.Body.Bytes(), []byte(fv1787Marker)) || !ordinary(c.key) {
					t.Fatalf("%s RED: %s, %s is not answered from a served cell holding the informer's object (dials %d): %s",
						arm, when, c.id.user, dials, s425Trunc(rec.Body.Bytes()))
				}
			}
		}
		served("PRE: with the type servable") // the first /call fills each cell from the informer
		served("PRE: on the second read")
		frames, unsub := cache.SubscribeRefresh(map[string]struct{}{cells[0].key: {}, cells[1].key: {}})
		defer unsub()

		// THE FLAP: discovery answers, and omits the type.
		r0, d0, s0 := e.refreshes.Load(), e.dials.Load(), fv1787Signals()
		d.omit(k.gvr, true)
		e.rw.RefreshDiscovery(ctx)
		if !e.rw.IsRegistered(k.gvr) || e.rw.IsServable(k.gvr) || !e.rw.IsSynced(k.gvr) {
			t.Fatal("PRE: the flap must leave the type registered, synced and not servable")
		}
		// The flap alone refreshes nothing: until a refresh, the cells are
		// served as before.
		served("after the flap began, before any refresh")
		if got := fv1787DrainFrames(frames); len(got) != 0 || e.refreshes.Load() != r0 || e.dials.Load() != d0 || fv1787Signals() != s0 {
			t.Fatalf("%s RED: the flap alone caused work (frames %v, re-resolves %d, dials %d, signals %d)",
				arm, got, e.refreshes.Load()-r0, e.dials.Load()-d0, fv1787Signals()-s0)
		}

		// A refresh of each cell during the flap: any dependency change.
		e.ownDialAnswers(t) // what the apiserver answers for the object now (rv 1)
		for _, c := range cells {
			cache.DirtyMarkForTest(c.key)
		}
		i1126WaitFor(t, 20*time.Second, arm+": the refresh during the flap replaces each served cell", func() bool {
			return !ordinary(cells[0].key) && !ordinary(cells[1].key)
		})
		got := fv1787DrainFrames(frames)
		for _, c := range cells {
			fv1787WantProvisional(t, arm+" (refreshed during the flap)", k.gvr, c.key, nil)
			if got[c.key] != 1 {
				t.Fatalf("%s RED: the page armed on a cell that stopped being served got %d frames, want 1 (%v)", arm, got[c.key], got)
			}
		}
		if rs, ds, ss := e.refreshes.Load()-r0, e.dials.Load()-d0, fv1787Signals()-s0; rs != nCells || ds != nCells || ss != uint64(nCells) {
			t.Fatalf("%s RED: the refresh during the flap cost %d re-resolves, %d dials, %d signals for %d cells, want one of each per cell", arm, rs, ds, ss, nCells)
		}

		// Reads during the flap: each is live and current. Dependency marks and
		// further discovery passes that still omit the type re-resolve nothing.
		const rounds = 3
		r1, d1, s1, skipped1 := e.refreshes.Load(), e.dials.Load(), fv1787Signals(), cache.RefreshSkippedUnservedForTest()
		for i := 0; i < rounds; i++ {
			rv := strconv.Itoa(i + 2)
			fv1787OwnDialAnswers(t, e.c681Env, k, rv) // the object changes; no informer event counts
			for _, c := range cells {
				cache.DirtyMarkForTest(c.key)
				rec, dials := e.serve(t, c.id)
				if dials != 1 || !bytes.Contains(rec.Body.Bytes(), []byte(`"resourceVersion":"`+rv+`"`)) {
					t.Fatalf("%s RED: during the flap %s's read was not live (dials %d): %s", arm, c.id.user, dials, s425Trunc(rec.Body.Bytes()))
				}
				fv1787WantProvisional(t, arm+" (read during the flap)", k.gvr, c.key, rec.Body.Bytes())
			}
			e.rw.RefreshDiscovery(ctx)
		}
		if got := fv1787DrainFrames(frames); len(got) != 0 {
			t.Fatalf("%s RED: frames were pushed during the flap: %v", arm, got)
		}
		if rs, ds, ss, sk := e.refreshes.Load()-r1, e.dials.Load()-d1, fv1787Signals()-s1, cache.RefreshSkippedUnservedForTest()-skipped1; rs != 0 || ds != rounds*nCells || ss != 0 || sk != uint64(rounds*nCells) {
			t.Fatalf("%s RED: during the flap, %d live reads cost %d re-resolves, %d dials, %d signals, %d marks dropped; want 0, %d, 0, %d",
				arm, rounds*nCells, rs, ds, ss, sk, rounds*nCells, rounds*nCells)
		}

		// THE TYPE IS CONFIRMED AGAIN.
		r2, d2, s2 := e.refreshes.Load(), e.dials.Load(), fv1787Signals()
		d.omit(k.gvr, false)
		e.rw.RefreshDiscovery(ctx)
		if !e.rw.IsServable(k.gvr) {
			t.Fatal("PRE: the type must be servable again")
		}
		for _, c := range cells {
			fv1787WantOrdinary(t, arm+" (confirmed again)", k.gvr, c.key)
		}
		e.rw.RefreshDiscovery(ctx) // a further pass finds no record
		got = fv1787DrainFrames(frames)
		for _, c := range cells {
			if got[c.key] != 1 {
				t.Fatalf("%s RED: at the re-confirmation the armed page got %d frames, want 1 (%v)", arm, got[c.key], got)
			}
		}
		if rs, ds, ss := e.refreshes.Load()-r2, e.dials.Load()-d2, fv1787Signals()-s2; rs != nCells || ds != 0 || ss != uint64(nCells) {
			t.Fatalf("%s RED: the re-confirmation cost %d re-resolves, %d dials, %d signals for %d cells, want one re-resolve and one signal per cell and no dial", arm, rs, ds, ss, nCells)
		}
		if _, _, _, held := cache.ServableRemarkStatsForTest(); held != 0 {
			t.Fatalf("%s RED: %d records outlived the re-confirmation", arm, held)
		}
		served("after the type was confirmed again")
		t.Logf("%s measured, %d cells: flap alone 0 re-resolves; first refresh in the flap %d re-resolves, %d dials, %d signals; %d live reads %d dials, 0 re-resolves, 0 signals; re-confirmation %d re-resolves, 0 dials, %d signals",
			arm, nCells, r1-r0, d1-d0, s1-s0, rounds*nCells, rounds*nCells, e.refreshes.Load()-r2, fv1787Signals()-s2)
	})
}
