// secrets_watch_recovery_1959_test.go — #1959: the state after a LIST or WATCH
// error on the Secrets ends only once the published snapshot was built from a
// later list. These arms drive the real handler, rebuild and predicate over a
// hand-held informer handle, so that each step can be stopped at. The whole path
// over HTTP is internal/handlers/middleware/secrets_watch_recovery_1959_test.go.
package cache

import (
	"errors"
	"io"
	"log/slog"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	clientcache "k8s.io/client-go/tools/cache"
)

// hand1959 is the informer as the recovery sees it. The indexer is client-go's,
// and so is the position it has applied.
type hand1959 struct {
	idx      clientcache.Indexer
	received atomic.Pointer[string]
	onSynced atomic.Pointer[func()] // run once, inside the recovery rule
	watchErr func(*clientcache.Reflector, error)
}

// receive is the reflector's half of a list, apply the indexer's.
func (h *hand1959) receive(rv string) { h.received.Store(&rv) }
func (h *hand1959) apply(t *testing.T, rv string, version int) {
	t.Helper()
	sec := mkSecret("ns", "s", map[string]string{"v": strconv.Itoa(version)})
	sec.ResourceVersion = rv
	if err := h.idx.Replace([]interface{}{sec}, rv); err != nil {
		t.Fatal(err)
	}
}
func (h *hand1959) fail() { h.watchErr(nil, errors.New("synthetic")) }

func version1959(s *SecretsSnapshot) int {
	if s == nil || s.ByName["s"] == nil {
		return -1
	}
	v, _ := strconv.Atoi(string(s.ByName["s"].Data["v"]))
	return v
}

func newHand1959(t *testing.T) *hand1959 {
	t.Helper()
	t.Setenv("CACHE_ENABLED", "true")
	resetSecretsForTest(t)
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	t.Cleanup(func() {
		waitFor(t, 5*time.Second, "the last rebuild to end", func() bool { return !secretsRebuildLock.Load() })
		resetSecretsForTest(t)
		slog.SetDefault(prev)
	})
	h := &hand1959{idx: clientcache.NewIndexer(clientcache.MetaNamespaceKeyFunc, clientcache.Indexers{})}
	received := func() string { return *h.received.Load() }
	h.watchErr = secretsWatchErrorHandler(received)
	ForceSecretsCacheReadyForTest("ns")
	secretsInformerHandlePtr.Store(&secretsInformerHandle{
		indexer: h.idx,
		hasSynced: func() bool {
			if f := h.onSynced.Swap(nil); f != nil {
				(*f)()
			}
			return true
		},
		received: received,
		applied:  h.idx.LastStoreSyncResourceVersion,
	})
	h.receive("10")
	h.apply(t, "10", 1)
	rebuildSecretsSnapshot()
	if !SecretsCacheServable() || version1959(SecretsSnapshotLoad()) != 1 || h.idx.LastStoreSyncResourceVersion() != "10" {
		t.Fatal("PRE: want a servable snapshot of version 1 and an indexer that knows its position (AtomicFIFO)")
	}
	return h
}

// Each step of a recovery, in order: the state holds until the last one.
func TestIssue1959_NotServableUntilTheNewListIsInTheSnapshot(t *testing.T) {
	h := newHand1959(t)
	still := func(step string) {
		t.Helper()
		rebuildSecretsSnapshot() // as any Secrets event would
		if SecretsCacheServable() || !SecretsWatchBroken() {
			t.Fatalf("%s: the copy may be old, it must not be used", step)
		}
		if v := version1959(SecretsSnapshotLoad()); v != 1 {
			t.Fatalf("%s: snapshot version %d, want 1", step, v)
		}
	}
	h.fail()
	still("after the error")
	h.receive("12")
	still("the list is received, not yet in the indexer")

	h.apply(t, "12", 2)
	if SecretsCacheServable() {
		t.Fatal("the list is in the indexer, not yet in the snapshot: the asking call itself must not use it")
	}
	waitFor(t, 5*time.Second, "the recovery", func() bool {
		if !SecretsCacheServable() {
			return false
		}
		if v := version1959(SecretsSnapshotLoad()); v != 2 {
			t.Fatalf("servable with version %d, want 2", v)
		}
		return true
	})
	if SecretsWatchBroken() {
		t.Fatal("SecretsWatchBroken after the recovery")
	}
}

// An error that comes with events of before it still in the queue: the indexer
// catching up with them is no new list.
func TestIssue1959_CatchingUpWithTheOldQueueIsNoRecovery(t *testing.T) {
	h := newHand1959(t)
	h.receive("11")
	h.fail()
	h.apply(t, "11", 2)
	rebuildSecretsSnapshot()
	if SecretsCacheServable() {
		t.Fatal("the indexer only applied what was received before the error")
	}
}

// A second error while the first one's recovery is under way.
func TestIssue1959_ANewErrorDuringTheRecoveryStands(t *testing.T) {
	h := newHand1959(t)
	h.fail()
	h.receive("12")
	h.apply(t, "12", 2)
	again := h.fail
	h.onSynced.Store(&again)
	rebuildSecretsSnapshot()
	if h.onSynced.Load() != nil {
		t.Fatal("PRE: the second error did not come during the recovery")
	}
	if secretsWatchBrokenAt.Load() == nil {
		t.Fatal("the recovery from the first error cleared the second one")
	}
	h.receive("13")
	h.apply(t, "13", 3)
	rebuildSecretsSnapshot()
	if !SecretsCacheServable() || version1959(SecretsSnapshotLoad()) != 3 {
		t.Fatal("want it servable with version 3 after the next list")
	}
}

// slowIndexer1959 holds the first List back after it has read the items.
type slowIndexer1959 struct {
	clientcache.Indexer
	first       atomic.Bool
	read, leave chan struct{}
}

func (s *slowIndexer1959) List() []interface{} {
	items := s.Indexer.List()
	if s.first.CompareAndSwap(false, true) {
		close(s.read)
		<-s.leave
	}
	return items
}

// While the snapshot is being built from the new list, the old one is still what
// a reader would get: not yet.
func TestIssue1959_NotServableWhileTheSnapshotIsBuilt(t *testing.T) {
	h := newHand1959(t)
	slow := &slowIndexer1959{Indexer: h.idx, read: make(chan struct{}), leave: make(chan struct{})}
	was := secretsInformerHandlePtr.Load()
	secretsInformerHandlePtr.Store(&secretsInformerHandle{indexer: slow, hasSynced: was.hasSynced, received: was.received, applied: was.applied})
	h.fail()
	h.receive("12")
	h.apply(t, "12", 2)
	done := make(chan struct{})
	go func() { defer close(done); rebuildSecretsSnapshot() }()
	<-slow.read
	early, v := secretsWatchBrokenAt.Load() == nil, version1959(SecretsSnapshotLoad())
	close(slow.leave)
	<-done
	if early || v != 1 {
		t.Fatalf("before the publish: in use=%v, snapshot version %d; want it out of use with version 1", early, v)
	}
	if !SecretsCacheServable() || version1959(SecretsSnapshotLoad()) != 2 {
		t.Fatal("want it in use with version 2 after the publish")
	}
}

// Errors, lists, recoveries and readers at the same time. A reader notes the
// version the last error left behind, and a copy that counts as healthy after
// that must be at least as new.
func TestIssue1959_RaceOfErrorsRecoveriesAndReaders(t *testing.T) {
	h := newHand1959(t)
	const versions = 400
	var gap, used atomic.Int64
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
				}
				min := gap.Load()
				if !SecretsCacheServable() {
					continue
				}
				used.Add(1)
				if v := version1959(SecretsSnapshotLoad()); int64(v) < min {
					t.Errorf("healthy with version %d, although version %d was written during a gap", v, min)
					return
				}
			}
		}()
	}
	for v := 2; v <= versions; v++ {
		h.fail()
		gap.Store(int64(v)) // written while the watch is down
		rv := strconv.Itoa(10 + v)
		if v%2 == 0 { // the indexer may be ahead of the position, or behind it
			h.apply(t, rv, v)
			h.receive(rv)
		} else {
			h.receive(rv)
			h.apply(t, rv, v)
		}
		if v%5 == 0 { // otherwise the next error meets the recovery
			waitFor(t, 10*time.Second, "a recovery", SecretsCacheServable)
		}
	}
	waitFor(t, 10*time.Second, "the last recovery", SecretsCacheServable)
	if v := version1959(SecretsSnapshotLoad()); v != versions {
		t.Errorf("final version %d, want %d", v, versions)
	}
	waitFor(t, 10*time.Second, "the readers to use the copy", func() bool { return used.Load() > 0 })
	close(stop)
	wg.Wait()
}
