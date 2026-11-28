// narrow_scope.go — #603 step 2: the per-L1-key scope of the list-interest
// commit.
//
// Every resolve of a cell (a widget with several apiRefs, an apiRef's
// RESTAction, a RESTAction, a RESTAction nested in it) records its list edges
// under ONE L1 key, and the cell's output depends on all of them. Whether an
// event may be skipped for a list edge therefore depends on every read of every
// resolve under the key, not on the resolve that recorded the edge. The scope
// is that shared state. It is installed where the L1 key is established
// (WithL1KeyContext, WithL1KeyContextFromEpoch), so no resolver kind creates its
// own and a new one cannot miss it.
//
// The scope holds one fact: some call under the key read an input the
// dependency graph does not cover (restactions/api/narrow.go (a')). The fact is
// monotone, so it needs no "finish" hook: every run registers a widen callback,
// the first MarkUntracked calls them all (edges already committed narrowed are
// widened now), and a run that commits later reads Untracked() and widens its
// own. Either order ends with every edge of the key all.
package cache

import (
	"context"
	"sync"
)

// NarrowScope is the list-interest commit state shared by every resolve under
// one L1 key.
type NarrowScope struct {
	key       string
	mu        sync.Mutex
	untracked bool
	widen     []func()
}

type ctxKeyNarrowScopeType struct{}

var ctxKeyNarrowScope = ctxKeyNarrowScopeType{}

// NewNarrowScope returns a scope for key.
func NewNarrowScope(key string) *NarrowScope { return &NarrowScope{key: key} }

func withNarrowScope(ctx context.Context, key string) context.Context {
	return context.WithValue(ctx, ctxKeyNarrowScope, NewNarrowScope(key))
}

// NarrowScopeFromContext returns the scope WithL1KeyContext installed for key,
// or nil when ctx carries none for that key.
func NarrowScopeFromContext(ctx context.Context, key string) *NarrowScope {
	if ctx == nil {
		return nil
	}
	if sc, _ := ctx.Value(ctxKeyNarrowScope).(*NarrowScope); sc != nil && sc.key == key {
		return sc
	}
	return nil
}

// Register adds a callback that widens one run's edges; it runs at the first
// MarkUntracked.
func (s *NarrowScope) Register(widen func()) {
	s.mu.Lock()
	s.widen = append(s.widen, widen)
	s.mu.Unlock()
}

// Untracked reports whether an untracked read has been seen under the key.
func (s *NarrowScope) Untracked() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.untracked
}

// MarkUntracked records an untracked read. The first call widens every edge of
// every registered run (callbacks run outside the lock).
func (s *NarrowScope) MarkUntracked() {
	s.mu.Lock()
	if s.untracked {
		s.mu.Unlock()
		return
	}
	s.untracked = true
	cbs := append([]func(){}, s.widen...)
	s.mu.Unlock()
	for _, f := range cbs {
		f()
	}
}
