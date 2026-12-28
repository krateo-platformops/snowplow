package cache

// list_passes_its_mark_on_test.go — a widget is cut from a stored full list that is already
// marked as old. The widget is stored without a mark of its own, because the change came
// before. The list's next version tells it. If the list's refresh ends without one, the end
// of that refresh does.
//
// Real: the store, the refresher's queue, its worker and the marks. The resolves are the
// test's own and follow the full-list serve: a list that is absent or known to be old is
// resolved anew, any other one is cut.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/runtime/schema"
)

type markedRow struct {
	Name string `json:"name"`
	V    int64  `json:"v"`
}

type markedListRig struct {
	t    *testing.T
	c    *ResolvedCacheStore
	r    *refresher
	rows int
	of   map[string]string // widget -> its list
	in   map[string]ResolvedKeyInputs
	now  map[string]*atomic.Int64 // list -> the number that its rows have now

	renew func(ctx context.Context, list string) (done bool) // instead of the list's refresh, if set
	fail  error                                              // what the list's refresh returns, if set

	mu   sync.Mutex
	runs map[string]int
	// The order of what TestListPassesItsMarkOn_Speed asks about: when a widget was last begun
	// to be resolved, and when a mark last found a list gone.
	seq         int
	begun, gone map[string]int
}

// newMarkedListRig stores lists full lists and cut widgets from each. room is the most
// that the store keeps, 0 for enough.
func newMarkedListRig(t *testing.T, workers, lists, cut, rows, room int) *markedListRig {
	t.Helper()
	CompleteRBACSnapshotForTest(t)
	terminalEnv(t)
	if room > 0 {
		t.Setenv(envResolvedCacheMaxEntries, fmt.Sprint(room))
	}
	t.Cleanup(withCleanRefresher(t, workers, 0))
	m := &markedListRig{t: t, c: ResolvedCache(), r: refresherSingleton(), rows: rows, of: map[string]string{},
		in: map[string]ResolvedKeyInputs{}, now: map[string]*atomic.Int64{}, runs: map[string]int{},
		begun: map[string]int{}, gone: map[string]int{}}
	Deps().SetStore(m.c)
	RegisterRefreshFunc("widgets", func(ctx context.Context, key string, _ ResolvedKeyInputs) error {
		m.ran(key)
		gen := m.c.CaptureGen(key)
		ctx = WithL1KeyContext(ctx, key)
		stored := m.c.replaceIfGenRefresh(ctx, key, m.widget(ctx, key), gen).Stored()
		NoteRefreshWrite(ctx, key, stored)
		return nil
	})
	RegisterRefreshFunc(CacheEntryClassRAFullList, func(ctx context.Context, key string, _ ResolvedKeyInputs) error {
		m.ran(key)
		if m.fail != nil {
			return m.fail
		}
		if m.renew != nil && m.renew(ctx, key) {
			return nil
		}
		gen := m.c.CaptureGen(key)
		ctx = WithL1KeyContext(ctx, key)
		stored := m.c.replaceIfGenRefresh(ctx, key, m.list(key), gen).Stored()
		NoteRefreshWrite(ctx, key, stored)
		return nil
	})
	for l := range lists {
		in := RAFullListKeyInputsForTest("templates.krateo.io", "v1", "restactions", "ns", fmt.Sprintf("list-%d", l), "C:uid", nil)
		list := ComputeKey(in)
		m.in[list], m.now[list] = in, new(atomic.Int64)
		for w := range cut {
			in := ResolvedKeyInputs{CacheEntryClass: "widgets", Group: "widgets.templates.krateo.io", Version: "v1beta1",
				Resource: "tables", Namespace: "ns", Name: fmt.Sprintf("list-%d-widget-%d", l, w)}
			key := ComputeKey(in)
			m.in[key], m.of[key] = in, list
		}
	}
	return m
}

func (m *markedListRig) ran(key string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.runs[key]++
}

func (m *markedListRig) note(in map[string]int, key string) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.seq++
	in[key] = m.seq
}

func (m *markedListRig) json(v any) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		m.t.Errorf("SETUP: %v", err)
	}
	return b
}

// list resolves the full list as it is now.
func (m *markedListRig) list(key string) *ResolvedEntry {
	rows, in := make([]markedRow, m.rows), m.in[key]
	for i := range rows {
		rows[i] = markedRow{Name: fmt.Sprintf("row-%04d", i), V: m.now[key].Load()}
	}
	return &ResolvedEntry{RawJSON: m.json(rows), Inputs: &in}
}

// widget resolves a widget: cut from the stored list, or from one resolved anew, which is
// stored on the way.
func (m *markedListRig) widget(ctx context.Context, key string) *ResolvedEntry {
	m.note(m.begun, key)
	list, in := m.of[key], m.in[key]
	full, ok := m.c.GetNoTouch(list)
	if ok && !KnownStaleReadThrough(list) {
		m.c.NoteRAFullListSlice(ctx, list, full)
	} else {
		m.c.ForgetRAFullListConsumer(list, key)
		gen := m.c.CaptureGen(list)
		full = m.list(list)
		m.c.putIfGen(WithL1KeyContext(context.Background(), list), list, full, gen)
	}
	var rows []markedRow
	if err := json.Unmarshal(full.RawJSON, &rows); err != nil {
		m.t.Errorf("SETUP: the list: %v", err)
	}
	return &ResolvedEntry{RawJSON: m.json(rows[:min(5, len(rows))]), Inputs: &in}
}

// visit stores the widget as the first request for it does.
func (m *markedListRig) visit(key string) {
	gen := m.c.CaptureGen(key)
	ctx := WithL1KeyContext(context.Background(), key)
	m.c.putIfGen(ctx, key, m.widget(ctx, key), gen)
}

// old reports whether the widget is stored with something else than its list has now.
func (m *markedListRig) old(key string) bool {
	e, ok := m.c.GetNoTouch(key)
	if !ok {
		return false
	}
	var rows []markedRow
	if err := json.Unmarshal(e.RawJSON, &rows); err != nil || len(rows) == 0 {
		m.t.Errorf("SETUP: the widget holds %s: %v", e.RawJSON, err)
		return false
	}
	return rows[0].V != m.now[m.of[key]].Load()
}

// step lets the only worker take one key. The caller knows that one comes.
func (m *markedListRig) step() {
	m.t.Helper()
	if !m.r.processNext(context.Background()) {
		m.t.Fatal("SETUP: the refresher has stopped")
	}
}

// rest works through what waits.
func (m *markedListRig) rest() {
	m.t.Helper()
	for n := 0; m.r.queue.Len() > 0; n++ {
		if n == 20 {
			m.t.Fatalf("RED: %d refreshes with nothing changed, and still %d waiting", n, m.r.queue.Len())
		}
		m.step()
	}
}

// oneMarkedList is a list and a widget cut from it. The worker is the test itself, and the
// marks reach the refresher as in production.
func oneMarkedList(t *testing.T) (m *markedListRig, list, widget string) {
	t.Helper()
	m = newMarkedListRig(t, 1, 1, 1, 30, 0)
	Deps().SetRefreshHook(func(k string, _ schema.GroupVersionResource) { m.r.onDirtyMark(k, schema.GroupVersionResource{}, nil) })
	Deps().SetRefreshMultiTriggerHook(m.r.onDirtyMark)
	for widget, list = range m.of {
	}
	m.visit(widget)
	if !m.c.Has(list) || !m.c.Has(widget) || m.old(widget) || m.r.queue.Len() != 0 {
		t.Fatalf("SETUP: list stored %v, widget stored %v, waiting %d", m.c.Has(list), m.c.Has(widget), m.r.queue.Len())
	}
	return m, list, widget
}

// cutFromTheMarkedList changes the list and refreshes the widget first, so that it is
// stored with the old content and counts as fresh. The list's refresh waits.
func (m *markedListRig) cutFromTheMarkedList(list, widget string) {
	m.t.Helper()
	m.now[list].Add(1)
	terminalMark([]string{widget, list})
	m.step()
	if m.runs[widget] != 1 || m.runs[list] != 0 || !m.old(widget) || InputsMovedSincePut(widget) || !InputsMovedSincePut(list) {
		m.t.Fatalf("PRECONDITION: refreshes of the widget %d and of the list %d, widget old %v and marked %v, list marked %v",
			m.runs[widget], m.runs[list], m.old(widget), InputsMovedSincePut(widget), InputsMovedSincePut(list))
	}
}

func (m *markedListRig) wantRenewed(widget string, runs int) {
	m.t.Helper()
	m.rest()
	if m.old(widget) {
		m.t.Errorf("RED: the widget keeps the old content, marked: %v", InputsMovedSincePut(widget))
	}
	if m.runs[widget] != runs {
		m.t.Errorf("RED: the widget was refreshed %d times, want %d", m.runs[widget], runs)
	}
}

// The first place: the list's refresh ends, or never begins, and the list stays as it was.
func TestListPassesItsMarkOn_ItsRefreshFails(t *testing.T) {
	for _, how := range []string{"nothing_is_stored", "given_up", "never_begins"} {
		t.Run(how, func(t *testing.T) {
			m, list, widget := oneMarkedList(t)
			m.cutFromTheMarkedList(list, widget)
			runs := 1
			switch how {
			case "nothing_is_stored":
				m.renew = func(context.Context, string) bool { return true }
				m.step()
				m.renew = nil
			case "given_up":
				m.fail = errors.New("the list cannot be resolved")
				for m.r.droppedTotal.Load() == 0 {
					m.step() // tried again after 2 ms at most
				}
				m.fail, runs = nil, 1+maxRefreshRequeues
			case "never_begins":
				if !NoteRefreshDecline(list, "test", true) {
					t.Fatal("SETUP: the list's refreshes are not stopped")
				}
				m.step()
				runs = 0
			}
			if _, _, ok := KnownStale(list); !ok || m.runs[list] != runs {
				t.Fatalf("PRECONDITION: the list is known to be old: %v; refreshes %d, want %d", ok, m.runs[list], runs)
			}
			m.wantRenewed(widget, 2)
		})
	}
}

// The second place: the list leaves the store while it waits for its refresh, or during it.
func TestListPassesItsMarkOn_ItLeavesTheStore(t *testing.T) {
	for _, during := range []bool{false, true} {
		t.Run(fmt.Sprintf("during_its_refresh=%v", during), func(t *testing.T) {
			m, list, widget := oneMarkedList(t)
			m.cutFromTheMarkedList(list, widget)
			if during {
				m.renew = func(context.Context, string) bool { m.c.DeleteForTest(list); return false }
			} else {
				m.c.DeleteForTest(list)
			}
			m.step()
			if m.c.Has(list) {
				t.Fatal("PRECONDITION: the list is still stored")
			}
			m.wantRenewed(widget, 2)
			if !m.c.Has(list) {
				t.Error("RED: the widget was refreshed without the list being stored again")
			}
		})
	}
}

// The third place: the list's refresh has failed already when what was cut from it is
// stored, or is looked up in the memo.
func TestListPassesItsMarkOn_ItsRefreshHasFailedMeanwhile(t *testing.T) {
	m, list, widget := oneMarkedList(t)
	m.now[list].Add(1)
	gen := m.c.CaptureGen(widget)
	ctx := WithL1KeyContext(context.Background(), widget)
	cut := m.widget(ctx, widget)
	memo := NewSeedResolveMemo()
	memo.StoreLayered("cut", []byte(`{"v":1}`), nil, DepGenEpochNow(), LayeredSourcesSince(ctx, 0))
	if _, _, _, ok := memo.Load("cut"); !ok {
		t.Fatal("PRECONDITION: the memo does not reuse the cut while the list is unchanged")
	}

	terminalMark([]string{list})
	m.renew = func(context.Context, string) bool { return true }
	m.c.ForgetRAFullListConsumer(list, widget) // only what is stored now may tell of the list
	m.step()
	m.renew = nil
	if _, _, ok := KnownStale(list); !ok || m.r.queue.Len() != 0 {
		t.Fatalf("PRECONDITION: the list is known to be old: %v; waiting: %d", ok, m.r.queue.Len())
	}
	if _, _, _, ok := memo.Load("cut"); ok {
		t.Error("RED: the memo reuses what was cut from a list that is known to be old")
	}
	if !m.c.putIfGen(ctx, widget, cut, gen) || !m.old(widget) {
		t.Fatal("PRECONDITION: the old cut is not stored")
	}
	m.wantRenewed(widget, 1)
}

// Nothing more than needed: a list that is renewed with the same content tells nobody, and
// one with new content tells the widget once, as before.
func TestListPassesItsMarkOn_RenewedAsUsual(t *testing.T) {
	for _, changed := range []bool{false, true} {
		t.Run(fmt.Sprintf("changed=%v", changed), func(t *testing.T) {
			m, list, widget := oneMarkedList(t)
			want := 1
			if changed {
				want = 2
				m.now[list].Add(1)
			}
			terminalMark([]string{widget, list})
			m.wantRenewed(widget, want)
			if m.runs[list] != 1 {
				t.Errorf("RED: the list was refreshed %d times, want 1", m.runs[list])
			}
		})
	}
}

// What a paired comparison of two builds reads: 200 lists with 5 widgets each, all changed
// 20 times, while visitors ask for the widgets that are no longer stored. Once with room for
// everything and once with room for three quarters, where marked lists leave the store.
func TestListPassesItsMarkOn_Speed(t *testing.T) {
	const lists, cut, rounds = 200, 5, 20
	for _, c := range []struct {
		name string
		room int
	}{{"room", 0}, {"full", lists * (1 + cut) * 3 / 4}} {
		t.Run(c.name, func(t *testing.T) {
			m := newMarkedListRig(t, 4, lists, cut, 200, c.room)
			widgets := make([]string, 0, lists*cut)
			for w := range m.of {
				widgets = append(widgets, w)
				m.visit(w)
			}
			t.Cleanup(SetRefreshHookResidencyCheckedHookForTest(func(k string, stored bool) {
				if _, list := m.now[k]; list && !stored {
					m.note(m.gone, k)
				}
			}))
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			StartRefresher(ctx)
			start := time.Now()
			for range rounds {
				base := RefresherWorkSnapshot()
				for _, n := range m.now {
					n.Add(1)
				}
				for _, w := range widgets { // the widgets first: they are cut from marked lists
					DirtyMarkForTest(w)
				}
				for l := range m.now {
					DirtyMarkForTest(l)
				}
				for _, w := range widgets {
					if !m.c.Has(w) {
						m.visit(w)
					}
				}
				if _, err := WaitRefresherQuiescentForTest(base, time.Minute); err != nil {
					t.Fatalf("RED: the refresher never comes to rest: %v", err)
				}
			}
			took := time.Since(start)
			old, byThat := 0, 0
			for _, w := range widgets {
				if m.old(w) && !InputsMovedSincePut(w) {
					old++
					// Nobody has told it: the list is gone, and its mark came after that and after
					// the widget was cut from it. A list that is stored again would have told it.
					m.mu.Lock()
					if l := m.of[w]; !m.c.Has(l) && m.gone[l] > m.begun[w] {
						byThat++
					}
					m.mu.Unlock()
				}
			}
			m.mu.Lock()
			defer m.mu.Unlock()
			n := 0
			for _, k := range m.runs {
				n += k
			}
			t.Logf("SPEED case=%s refreshes=%d old_and_fresh=%d evicted=%d rounds_per_second=%.2f mark_found_the_list_gone=%d", c.name, n, old,
				m.c.evictLRUTotal.Load(), rounds/took.Seconds(), byThat)
		})
	}
}

var markedListRows = schema.GroupVersionResource{Group: "dep.example.io", Version: "v1", Resource: "rows"}

// cutAndGone is the moment before a mark of the list finds it gone: the widget has just been
// stored with the old content and has no mark, and now the list leaves the store.
func (m *markedListRig) cutAndGone(list, widget string) {
	m.t.Helper()
	if !m.c.Has(list) || !m.old(widget) || InputsMovedSincePut(widget) || m.r.queue.Len() != 0 {
		m.t.Fatalf("PRECONDITION: list stored %v, widget old %v and marked %v, waiting %d",
			m.c.Has(list), m.old(widget), InputsMovedSincePut(widget), m.r.queue.Len())
	}
	m.c.DeleteForTest(list)
}

// The fourth place: the list has left the store when its mark comes, so no refresh of the
// list waits that could find it gone.
func TestListPassesItsMarkOn_ItIsGoneWhenItsMarkComes(t *testing.T) {
	ctx := context.Background()
	t.Run("a_change_marks_the_widget_first", func(t *testing.T) {
		m, list, widget := oneMarkedList(t)
		listFirst, reached, before := false, false, 0
		Deps().SetRefreshHook(func(k string, gvr schema.GroupVersionResource) {
			m.r.onDirtyMark(k, gvr, nil)
			listFirst = listFirst || k == list
			if k == widget && !listFirst {
				m.step() // the widget is refreshed before the event comes to the list
				reached = true
				m.cutAndGone(list, widget)
			}
		})
		Deps().SetRefreshMultiTriggerHook(m.r.onDirtyMark)
		for n := 0; !reached; n++ { // an event marks its keys in any order
			if n == 200 {
				t.Fatal("PRECONDITION: the list was marked first 200 times")
			}
			m.rest()
			listFirst, before = false, m.runs[widget]
			for _, k := range []string{list, widget} {
				Deps().Record(ctx, k, markedListRows, "ns", "rows")
			}
			m.now[list].Add(1)
			if marked := Deps().OnUpdate(markedListRows, "ns", "rows"); marked != 2 {
				t.Fatalf("PRECONDITION: the event marked %d keys, want 2", marked)
			}
		}
		m.wantRenewed(widget, before+2)
	})
	t.Run("between_its_store_and_its_second_mark", func(t *testing.T) {
		m, list, widget := oneMarkedList(t)
		m.c.DeleteForTest(widget)
		m.c.DeleteForTest(list)
		gen, listCtx := m.c.CaptureGen(list), WithL1KeyContext(ctx, list)
		Deps().Record(listCtx, list, markedListRows, "ns", "rows")
		full := m.list(list)
		m.now[list].Add(1) // the list is resolved already and not stored yet
		if marked := Deps().OnUpdate(markedListRows, "ns", "rows"); marked != 1 {
			t.Fatalf("PRECONDITION: the event marked %d keys, want 1", marked)
		}
		reached := false
		t.Cleanup(SetDepGenRemarkObserverForTest(func(k, reason string) {
			if k == list && reason == "moved" && !reached {
				reached = true
				m.visit(widget)
				m.cutAndGone(list, widget)
			}
		}))
		if !m.c.putIfGen(listCtx, list, full, gen) || !reached {
			t.Fatalf("PRECONDITION: the list is not stored, or not marked again: %v", reached)
		}
		m.wantRenewed(widget, 1)
	})
}

// What a paired comparison of two builds reads: marks of 2,000 parts that are not stored,
// while 2,000 widgets are that were cut from 2,000 lists. First every list is stored, then
// none of them is. event is how such marks come: one event that all the parts depend on.
// hook is the refresher's part of it alone.
func TestListPassesItsMarkOn_MarksOfPartsThatAreNotStored(t *testing.T) {
	const parts, lists, events, repeats = 2000, 2000, 100, 5
	m := newMarkedListRig(t, 1, lists, 1, 30, 0)
	mark := func(k string, gvr schema.GroupVersionResource) { m.r.onDirtyMark(k, gvr, nil) }
	Deps().SetRefreshHook(mark)
	Deps().SetRefreshMultiTriggerHook(m.r.onDirtyMark)
	for w := range m.of {
		m.visit(w) // stores the list
		m.visit(w) // is cut from it
	}
	keys := make([]string, parts)
	for i := range keys {
		keys[i] = ComputeKey(ResolvedKeyInputs{CacheEntryClass: "widgets", Name: fmt.Sprintf("not-stored-%d", i)})
		Deps().Record(context.Background(), keys[i], markedListRows, "ns", "rows")
	}
	for _, where := range []string{"stored", "gone"} {
		stored := 0
		for l := range m.now {
			if where == "gone" {
				m.c.DeleteForTest(l)
			}
			if m.c.Has(l) {
				stored++
			}
		}
		if cutFrom, _ := m.c.RAFullListLayerStatsForTest(); cutFrom != lists || stored != map[string]int{"stored": lists}[where] {
			t.Fatalf("PRECONDITION: %s: widgets are cut from %d lists, want %d, and %d lists are stored", where, cutFrom, lists, stored)
		}
		for _, c := range []struct {
			name string
			run  func()
		}{
			{"event", func() { Deps().OnUpdate(markedListRows, "ns", "rows") }},
			{"hook", func() {
				for _, k := range keys {
					mark(k, markedListRows)
				}
			}},
		} {
			var took []time.Duration
			dropped := EnqueueDroppedNonResidentTotal()
			for range repeats {
				start := time.Now()
				for range events {
					c.run()
				}
				took = append(took, time.Since(start))
			}
			slices.Sort(took)
			if n := EnqueueDroppedNonResidentTotal() - dropped; n != parts*events*repeats {
				t.Fatalf("PRECONDITION: %d marks found their part gone, want %d", n, parts*events*repeats)
			}
			t.Logf("SPEED case=%s lists=%s marks_per_second=%.0f", c.name, where, parts*events/took[repeats/2].Seconds())
		}
	}
	if n := m.r.queue.Len(); n != 0 {
		t.Errorf("RED: %d refreshes wait, and nothing that is stored has changed", n)
	}
}
