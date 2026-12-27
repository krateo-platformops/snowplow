package cache

// lists_that_are_gone_test.go — raLayerIndex.gone holds exactly the full lists that widgets
// which are stored were cut from and that are not stored themselves. A mark that finds its
// key not stored asks nothing else (residentOrCut): one list too few and its widgets stay
// old, one too many and marks do work for nothing.
//
// Real: the store and the index. Compared with the index and the store themselves, under
// their locks, after every step.

import (
	"context"
	"fmt"
	"math/rand"
	"slices"
	"sync"
	"testing"
)

// goneNow returns the lists that the store holds as gone, and those that are.
func (m *markedListRig) goneNow() (held, are []string) {
	m.c.mu.Lock()
	defer m.c.mu.Unlock()
	m.c.layers.mu.Lock()
	defer m.c.layers.mu.Unlock()
	for l := range m.c.layers.gone {
		held = append(held, l)
	}
	for l := range m.c.layers.byRA {
		if _, stored := m.c.index[l]; !stored {
			are = append(are, l)
		}
	}
	slices.Sort(held)
	slices.Sort(are)
	return held, are
}

func TestListsThatAreGone_ExactAfterEveryStep(t *testing.T) {
	m := newMarkedListRig(t, 1, 1, 2, 30, 0)
	var list string
	var widgets []string
	for w, l := range m.of {
		list, widgets = l, append(widgets, w)
	}
	a, b := widgets[0], widgets[1]
	storeList := func() {
		m.c.putIfGen(WithL1KeyContext(context.Background(), list), list, m.list(list), m.c.CaptureGen(list))
	}
	leaves := func(key string) func() { return func() { m.c.DeleteForTest(key) } }
	cut := func(w string, meanwhile func()) func() {
		return func() {
			gen, ctx := m.c.CaptureGen(w), WithL1KeyContext(context.Background(), w)
			e := m.widget(ctx, w)
			meanwhile()
			m.c.putIfGen(ctx, w, e, gen)
		}
	}
	nothing := func() {}
	for i, s := range []struct {
		what string
		do   func()
		gone bool
	}{
		{"the list is stored", storeList, false},
		{"it leaves, and nothing was cut from it", leaves(list), false},
		{"it is stored again", storeList, false},
		{"a widget is cut from it", cut(a, nothing), false},
		{"a second one", cut(b, nothing), false},
		{"the list leaves", leaves(list), true},
		{"it comes back", storeList, false},
		{"it is replaced by the same", storeList, false},
		{"it is put out for want of room", func() {
			m.c.mu.Lock()
			m.c.removeElementLocked(m.c.index[list], absenceEvictedMemory)
			m.c.unlockAndTell()
		}, true},
		{"one widget leaves", leaves(a), true},
		{"the other one too", leaves(b), false},
		{"the list is stored, and leaves while a widget that was cut from it is not stored yet", func() {
			storeList()
			cut(a, leaves(list))()
		}, true},
		{"that widget is resolved anew, which stores the list", cut(a, nothing), false},
		{"it is cut from it again, and the list leaves", func() { cut(a, nothing)(); leaves(list)() }, true},
		{"the widget is about to be resolved anew", func() { m.c.ForgetRAFullListConsumer(list, a) }, false},
		{"the list is stored, a widget cut from it, and the list leaves", func() {
			storeList()
			cut(a, nothing)()
			leaves(list)()
		}, true},
		{"the widget is stored with content from elsewhere", func() {
			in := m.in[a]
			m.c.put(a, &ResolvedEntry{RawJSON: []byte(`[{"name":"x","v":0}]`), Inputs: &in})
		}, false},
	} {
		s.do()
		held, are := m.goneNow()
		if (len(are) == 1) != s.gone {
			t.Fatalf("PRECONDITION: step %d, %s: %d lists are gone, want %v", i, s.what, len(are), s.gone)
		}
		if !slices.Equal(held, are) {
			t.Fatalf("RED: step %d, %s: held as gone %d, gone are %d", i, s.what, len(held), len(are))
		}
		if resident, cut := m.c.residentOrCut(list); resident != m.c.Has(list) || cut != s.gone {
			t.Fatalf("RED: step %d, %s: a mark of the list sees stored %v and cut %v, want %v and %v", i, s.what, resident, cut, m.c.Has(list), s.gone)
		}
	}
}

// At random and from four sides at once, in a store that has room for half of it.
func TestListsThatAreGone_ExactAtRandom(t *testing.T) {
	const lists, cut, steps = 20, 3, 3000
	m := newMarkedListRig(t, 1, lists, cut, 30, lists*(1+cut)/2)
	var widgets []string
	for w := range m.of {
		widgets = append(widgets, w)
	}
	slices.Sort(widgets)
	var wg sync.WaitGroup
	var mu sync.Mutex
	seen, wrong := map[int]int{}, ""
	for side := range 4 {
		wg.Go(func() {
			r := rand.New(rand.NewSource(int64(side)))
			for n := range steps {
				w := widgets[r.Intn(len(widgets))]
				l := m.of[w]
				switch r.Intn(6) {
				case 0:
					m.c.DeleteForTest(w)
				case 1:
					m.c.DeleteForTest(l)
				case 2:
					m.now[l].Add(1)
					m.c.putIfGen(WithL1KeyContext(context.Background(), l), l, m.list(l), m.c.CaptureGen(l))
				default:
					m.visit(w)
				}
				held, are := m.goneNow()
				mu.Lock()
				seen[len(are)]++
				if !slices.Equal(held, are) && wrong == "" {
					wrong = fmt.Sprintf("side %d, step %d: held as gone %d, gone are %d", side, n, len(held), len(are))
				}
				mu.Unlock()
			}
		})
	}
	wg.Wait()
	if wrong != "" {
		t.Error("RED: " + wrong)
	}
	if m.c.evictLRUTotal.Load() == 0 || len(seen) < 3 {
		t.Errorf("PRECONDITION: %d put out for want of room, and the number of lists that are gone was only %v", m.c.evictLRUTotal.Load(), seen)
	}
}
