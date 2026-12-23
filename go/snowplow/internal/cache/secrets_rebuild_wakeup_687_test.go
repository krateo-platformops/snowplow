package cache

// secrets_rebuild_wakeup_687_test.go — the loop that rebuilds the Secrets
// snapshot (runSecretsRebuildLoop), the sister of #687's: a panicking rebuild is
// retried without another event and without spinning, and under concurrent
// schedulers there is one rebuild at a time and the last change is published.
// The window itself, with what a person sees of it, is in
// internal/handlers/secrets_rebuild_wakeup_687_test.go.

import (
	"io"
	"log/slog"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	clientcache "k8s.io/client-go/tools/cache"
)

// watchedIndexer687 runs onList at every walk of a rebuild.
type watchedIndexer687 struct {
	clientcache.Indexer
	onList func()
}

func (w *watchedIndexer687) List() []interface{} { w.onList(); return w.Indexer.List() }

// setup687 installs an informer handle over an indexer the test writes to.
func setup687(t *testing.T, onList func()) (put func(version int)) {
	t.Helper()
	t.Setenv("CACHE_ENABLED", "true")
	resetSecretsForTest(t)
	prev := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(io.Discard, nil)))
	idx := clientcache.NewIndexer(clientcache.MetaNamespaceKeyFunc, clientcache.Indexers{})
	secretsInformerHandlePtr.Store(&secretsInformerHandle{indexer: &watchedIndexer687{idx, onList}, hasSynced: func() bool { return true }})
	t.Cleanup(func() {
		resetSecretsForTest(t)
		waitFor(t, 10*time.Second, "the rebuild to end", func() bool { return !secretsRebuildLock.Load() })
		secretsRebuildDirty.Store(false)
		ResetSecretsSnapshotForTest()
		slog.SetDefault(prev)
	})
	return func(version int) {
		if err := idx.Update(mkSecret("ns", "s", map[string]string{"v": strconv.Itoa(version)})); err != nil {
			t.Error(err)
		}
	}
}

func published687() string {
	if s := SecretsSnapshotLoad(); s != nil && s.ByName["s"] != nil {
		return string(s.ByName["s"].Data["v"])
	}
	return ""
}

func TestSecretsRebuild687_APanickingRebuildIsRetriedWithoutSpinning(t *testing.T) {
	var walks atomic.Int64
	var broken atomic.Bool
	broken.Store(true)
	put := setup687(t, func() {
		walks.Add(1)
		if broken.Load() {
			panic("synthetic rebuild panic")
		}
	})
	put(1)
	scheduleSecretsRebuild() // the only event of this test
	waitFor(t, 5*time.Second, "a second attempt", func() bool { return walks.Load() >= 2 })
	time.Sleep(300 * time.Millisecond)
	// 10 ms, doubling: the 7th attempt comes after 630 ms.
	if n := walks.Load(); n > 12 {
		t.Errorf("%d attempts in about 300 ms: the loop spins", n)
	}
	broken.Store(false)
	waitFor(t, 10*time.Second, "the change to be published without another event", func() bool { return published687() == "1" })
}

func TestSecretsRebuild687_ConcurrentSchedulersOneRebuildAtATimeAndTheLastChange(t *testing.T) {
	var running, most atomic.Int32
	put := setup687(t, func() {
		if n := running.Add(1); n > most.Load() {
			most.Store(n)
		}
		runtime.Gosched()
		running.Add(-1)
	})
	for round := 1; round <= 300; round++ {
		put(round)
		var wg sync.WaitGroup
		for range 8 {
			wg.Add(1)
			go func() { defer wg.Done(); scheduleSecretsRebuild() }()
		}
		wg.Wait()
		want := strconv.Itoa(round) // no further event: this round's own must be enough
		for deadline := time.Now().Add(5 * time.Second); published687() != want; runtime.Gosched() {
			if time.Now().After(deadline) {
				t.Fatalf("round %d: published version %q (slot=%v dirty=%v)", round, published687(), secretsRebuildLock.Load(), secretsRebuildDirty.Load())
			}
		}
	}
	if n := most.Load(); n > 1 {
		t.Fatalf("%d rebuilds ran at the same time", n)
	}
}
