package cache

// secrets_rebuild_wakeup_687_test.go — the loop that rebuilds the Secrets
// snapshot (runSecretsRebuildLoop), the sister of #687's: a panicking rebuild is
// retried without another event and without spinning, and under concurrent
// schedulers there is one rebuild at a time and the last change is published. The
// first snapshot takes the same slot as every later one, so there is one writer.
// The window itself, with what a person sees of it, is in
// internal/handlers/secrets_rebuild_wakeup_687_test.go.

import (
	"context"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"log/slog"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"k8s.io/client-go/kubernetes/fake"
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

// The start ends although its rebuild panics, and the loop publishes the first
// snapshot without another event. Servable needs a published copy.
func TestSecretsRebuild687_TheStartEndsAlthoughItsRebuildPanics(t *testing.T) {
	setup687(t, func() {})
	resetSecretsForTest(t)
	sec := mkSecret("ns", "s", map[string]string{"v": "1"})
	sec.Data["token"] = []byte("t") // a key the informer keeps
	t.Cleanup(SetSecretsClientForTest(fake.NewSimpleClientset(sec)))
	var broken atomic.Bool
	broken.Store(true)
	SetSecretsRebuildHookForTest(func() {
		if broken.Load() {
			panic("synthetic rebuild panic")
		}
	})
	t.Cleanup(func() { SetSecretsRebuildHookForTest(nil) })
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	type end struct {
		err      error
		panicked any
	}
	ended := make(chan end, 1)
	go func() {
		var e end
		defer func() { e.panicked = recover(); ended <- e }()
		e.err = StartSecretsInformer(ctx, nil, "ns")
	}()
	select {
	case e := <-ended:
		if e.panicked != nil {
			t.Fatalf("RED: the rebuild's panic reached the caller of the start: %v", e.panicked)
		}
		if e.err != nil {
			t.Fatal(e.err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("RED: the start waits for a rebuild that panics every time")
	}
	if SecretsSnapshotLoad() != nil {
		t.Fatal("PRE: a snapshot was published although every rebuild panics")
	}
	if SecretsCacheServable() {
		t.Error("the cache is servable without a first snapshot")
	}
	broken.Store(false)
	waitFor(t, 10*time.Second, "the first snapshot to be published without another event", func() bool {
		s := SecretsSnapshotLoad()
		return s != nil && s.ByName["s"] != nil && SecretsCacheServable()
	})
}

// The first snapshot takes the same slot as every later one, so there is one
// writer. This reads the package's sources: a new caller must take the slot, or be
// named here with its reason.
func TestSecretsRebuild687_EveryPublishGoesThroughTheSlot(t *testing.T) {
	allowed := map[string][]string{
		"scheduleSecretsRebuild":          nil, // anybody
		"publishSecretsSnapshotUnderSlot": nil, // anybody
		"runSecretsRebuildLoop":           {"scheduleSecretsRebuild"},
		"drainSecretsRebuild":             {"runSecretsRebuildLoop", "publishSecretsSnapshotUnderSlot"},
		"rebuildSecretsSnapshot":          {"drainSecretsRebuild"},
		// Tests install a copy of their own; the name says so.
		"publishSecretsSnapshot": {"rebuildSecretsSnapshot", "PublishSecretsSnapshotForTest", "PublishPartialSecretsSnapshotForTest"},
		"secretsRebuildLock": {"scheduleSecretsRebuild", "runSecretsRebuildLoop", "publishSecretsSnapshotUnderSlot",
			"SecretsRebuildStateForTest"},
		"secretsSnap.Swap":           {"publishSecretsSnapshot"},
		"secretsSnap.Store":          {"ResetSecretsSnapshotForTest"},
		"secretsSnap.CompareAndSwap": {},
	}
	seen := map[string]bool{}
	files, err := os.ReadDir(".")
	if err != nil {
		t.Fatal(err)
	}
	fset := token.NewFileSet()
	for _, f := range files {
		if !strings.HasSuffix(f.Name(), ".go") || strings.HasSuffix(f.Name(), "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, f.Name(), nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range file.Decls {
			in, declared := "", (*ast.Ident)(nil)
			if fn, ok := d.(*ast.FuncDecl); ok {
				in, declared = fn.Name.Name, fn.Name
			}
			check := func(name string, at token.Pos) {
				who, known := allowed[name]
				if !known {
					return
				}
				seen[name] = true
				if who != nil && !slices.Contains(who, in) {
					t.Errorf("%s: %s is used in %q, which does not hold the slot for it", fset.Position(at), name, in)
				}
			}
			ast.Inspect(d, func(n ast.Node) bool {
				switch n := n.(type) {
				case *ast.ValueSpec: // the declaration of the variables themselves
					for _, v := range n.Values {
						ast.Inspect(v, func(m ast.Node) bool {
							if id, ok := m.(*ast.Ident); ok {
								check(id.Name, id.Pos())
							}
							return true
						})
					}
					return in != ""
				case *ast.SelectorExpr:
					if x, ok := n.X.(*ast.Ident); ok {
						check(x.Name+"."+n.Sel.Name, n.Pos())
					}
				case *ast.Ident:
					if n != declared {
						check(n.Name, n.Pos())
					}
				}
				return true
			})
		}
	}
	for name, who := range allowed {
		if len(who) > 0 && !seen[name] {
			t.Errorf("%s was not found: this check no longer sees what it names", name)
		}
	}
}
