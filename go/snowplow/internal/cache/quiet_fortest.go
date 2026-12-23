package cache

// quiet_fortest.go — a fixture's one wait for "nothing of the start is still under way".
//
// client-go says that a first LIST is in the store before the handlers have been told of
// its objects, and since #1787 a registration's sync channel closes at that moment. What
// follows (counters, an RBAC rebuild after an object) would fall into an arm that counts.
// Production waits where it matters (waitAndPublishInitialRBACSnapshot).

import "time"

// WaitQuietForTest is WaitToldForTest, and then waits until the RBAC snapshot has been
// published and no rebuild is under way. Production code MUST NOT call this.
func (rw *ResourceWatcher) WaitQuietForTest(t interface {
	Helper()
	Fatalf(string, ...any)
}) {
	t.Helper()
	rw.WaitToldForTest(t)
	if err := rw.WaitRBACQuiescentForTest(quietPatience); err != nil {
		t.Fatalf("not quiet: %v", err)
	}
}

const quietPatience = 30 * time.Second

// WaitToldForTest waits, for every type whose first LIST is done, until its event is over
// (#1787) and every handler has been told of every object in the store. It does not wait
// for a type that has not listed, nor for the first RBAC publish: a fixture that holds
// that one uses this. Nobody may change objects meanwhile. Production code MUST NOT call
// this.
func (rw *ResourceWatcher) WaitToldForTest(t interface {
	Helper()
	Fatalf(string, ...any)
}) {
	t.Helper()
	for end := time.Now().Add(quietPatience); ; time.Sleep(time.Millisecond) {
		left := rw.unfinishedStartsForTest()
		if len(left) == 0 {
			return
		}
		if time.Now().After(end) {
			t.Fatalf("not quiet within %s: %v", quietPatience, left)
		}
	}
}

func (rw *ResourceWatcher) unfinishedStartsForTest() (left []string) {
	rw.mu.RLock()
	defer rw.mu.RUnlock()
	for gvr, gi := range rw.informers {
		if !gi.Informer().HasSynced() {
			continue
		}
		if _, ok := rw.servableLocked(gvr); ok {
			select {
			case <-rw.typeWatched[gvr]: // a nil channel, no event yet, never answers
			default:
				left = append(left, gvr.Resource+": its event")
			}
		}
		in := rw.instances[gvr]
		if in == nil {
			continue
		}
		keys := gi.Informer().GetStore().ListKeys()
		for _, a := range in.adaptersSnapshot() {
			a.mu.Lock()
			for _, k := range keys {
				if _, told := a.seen[k]; !told {
					left = append(left, gvr.Resource+": handler "+a.name)
					break
				}
			}
			a.mu.Unlock()
		}
	}
	return left
}
