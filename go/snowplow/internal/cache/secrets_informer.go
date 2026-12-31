// secrets_informer.go — Ship D.2 (0.30.143). Stock-client-go
// kubeinformers.SharedInformerFactory infrastructure for the
// AUTHN_NAMESPACE-scoped Secrets cache. Sibling to the dynamic
// factory in watcher.go (kept separate so the dynamic factory's
// cluster-scope is never widened to include Secrets — see
// secrets_snapshot.go header).
//
// LIFECYCLE.
//
//   - StartSecretsInformer (called from main.go after SetRESTConfig):
//     builds kubernetes.NewForConfig(rc), constructs the namespace-
//     scoped factory, wires the snapshot event handler, installs the
//     SetWatchErrorHandler for conjunct-3 servability, starts the
//     factory, waits for cache sync (bounded), then publishes the
//     initial snapshot synchronously.
//   - SecretsCacheServable: started AND a snapshot of the whole list
//     (SecretsSnapshot.Synced) AND no watch error since the last list
//     (#1959) AND !cache.Disabled(). Consulted
//     by FromInformerSecret BEFORE the snapshot lookup. Design §2.4
//     elides conjuncts 1 (registered) and 4 (resourceTypeConfirmed)
//     because Secrets are a core/v1 type — always served by every
//     conformant apiserver — and the informer is a process-wide
//     singleton (always wired or always absent, never racy).
//   - AssertSecretsInformerWired: boot-time assertion in the
//     AssertRBACSnapshotWired lineage. PM-ratified test/prod
//     asymmetry: panic in test (env.TestMode()==true), log ERROR +
//     increment snowplow_assertion_violations_total{check=
//     "secrets_informer_wired"} in prod. The pod stays up in prod.
package cache

import (
	"context"
	"fmt"
	"log/slog"
	"sync/atomic"
	"time"

	"github.com/krateo-platformops/plumbing/env"
	"github.com/krateo-platformops/snowplow/internal/credhttp"
	"github.com/krateo-platformops/snowplow/internal/redact"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	clientcache "k8s.io/client-go/tools/cache"
)

// secretsInformerState holds the sibling infrastructure for the
// AUTHN_NAMESPACE Secrets cache. Wired exactly once at startup via
// StartSecretsInformer; subsequent reads are lock-free (atomic loads
// + indexer reads).
//
// Lifetime: process-scoped. The factory's stop channel is bound to
// the cacheCtx in main.go — process shutdown closes it.
var (
	// secretsInformerStarted is set to true after the initial cache
	// sync completes in StartSecretsInformer. Read by
	// SecretsCacheServable.
	secretsInformerStarted atomic.Bool

	// secretsInformerHandle holds the *informers.GenericInformer-ish
	// pieces we need to read post-start: the indexer (for the
	// rebuild walk) and the HasSynced predicate (for servability).
	// Set once under secretsInformerInitMu, read lock-free
	// afterwards via the atomic.Pointer.
	secretsInformerHandlePtr atomic.Pointer[secretsInformerHandle]

	// secretsWatchBrokenAt is the reflector's latest LIST or WATCH error, nil
	// while there is none (conjunct-3 servability signal). Set by
	// secretsWatchErrorHandler; cleared only by rebuildSecretsSnapshot, once
	// the snapshot it published was built from a list made after that error
	// (#1959). Every error is a new pointer, so a recovery that read an older
	// one cannot clear a newer one.
	secretsWatchBrokenAt atomic.Pointer[secretsWatchError]

	// secretsCacheNamespace holds the AUTHN_NAMESPACE whose Secrets
	// this process is to read (SetSecretsNamespace). Set before the
	// informer is built; read lock-free afterwards. Empty string means
	// "no Secrets are to be read".
	secretsCacheNamespaceStr atomic.Pointer[string]

	// secretsInformerWired is the snowplow-side flag set by
	// StartSecretsInformer; AssertSecretsInformerWired panics (or
	// log+counts) when this stays false in cache=on mode.
	secretsInformerWired atomic.Bool

	// secretsInformerAssertionDisabled, when true, makes
	// AssertSecretsInformerWired a no-op. TEST-ONLY — same posture
	// as rbacSnapshotAssertionDisabled (rbac_snapshot.go).
	secretsInformerAssertionDisabled atomic.Bool

	// secretsAssertionViolationsTotal — production-mode counter
	// bumped by AssertSecretsInformerWired when the informer is
	// unwired in non-test mode. Mirrors assertionViolationsTotal
	// (fallthrough_assert.go) shape.
	secretsAssertionViolationsTotal atomic.Uint64
)

// secretsInformerHandle bundles what rebuildSecretsSnapshot and the recovery
// rule need post-start: the indexer (for List()), the informer's HasSynced
// predicate and the rule's two positions. Held as an atomic.Pointer so the
// initial Store happens-before any rebuild can run.
type secretsInformerHandle struct {
	indexer   clientcache.Indexer
	hasSynced func() bool
	// received is the reflector's position (LastSyncResourceVersion): what it
	// has put in the informer's queue. applied is the indexer's own
	// (LastStoreSyncResourceVersion): what has come out of the queue into it.
	received func() string
	applied  func() string
}

// secretsWatchError is one LIST or WATCH error of the Secrets reflector:
// position is what it had received when the error came.
type secretsWatchError struct{ position string }

// secretsListedSince reports whether the indexer holds a list made after e.
//
// The rule is watchHealed (servable.go), the one the other informers have: the
// reflector starts over with a LIST after every error it reports, so its
// position moves past e's only once that LIST succeeded. The LIST reaches the
// indexer through a queue, so the indexer must also have applied everything
// received up to that position; the queue keeps the order, and the LIST is in
// it before the position moves.
//
// The LIST can answer with the very position of the error, when no Secret of the
// cluster changed in between. The copy then stays unused until the position moves:
// with the next change, or with the bookmark the apiserver sends on an open
// watch about once a minute, whose position follows etcd's and not only the
// Secrets'. Reads go to the apiserver until then.
//
// With client-go's AtomicFIFO off (it is on by default) the indexer has no
// position and this stays false.
func secretsListedSince(h *secretsInformerHandle, e *secretsWatchError) bool {
	if h == nil || h.hasSynced == nil || h.received == nil || h.applied == nil {
		return false
	}
	received := h.received()
	return watchHealed(received, e.position, h.hasSynced()) && h.applied() == received
}

// secretsInitialSyncWait bounds how long the start waits for the first
// list. A test shortens it (SetSecretsInitialSyncWaitForTest).
var secretsInitialSyncWait = 30 * time.Second

// SetSecretsNamespace names the AUTHN_NAMESPACE whose Secrets this process
// is to read. main calls it before the cache starts, so the namespace is
// known whatever becomes of that start (api.CheckSignInFromMemory asks for
// it). A no-op with the cache off or with an empty namespace: nothing is to
// be read then.
func SetSecretsNamespace(namespace string) {
	if Disabled() || namespace == "" {
		return
	}
	secretsCacheNamespaceStr.Store(&namespace)
}

// SecretsCacheNamespace returns the AUTHN_NAMESPACE whose Secrets this
// process is to read (SetSecretsNamespace). Empty string means there are
// none to read. It does not say that they were read: SecretsCacheServable
// and SecretsSnapshot.Synced do.
//
// FromInformerSecret consults this to refuse lookups whose ref
// namespace doesn't match — those are uncacheable by construction
// (the informer's WithNamespace option scopes the LIST/WATCH).
func SecretsCacheNamespace() string {
	p := secretsCacheNamespaceStr.Load()
	if p == nil {
		return ""
	}
	return *p
}

// SecretsCacheServable reports whether the Secrets cache can vouch
// for a lookup. Returns false when:
//
//   - cache=off (Disabled()==true) — cache mechanism inert,
//   - the informer has not been started (e.g. AUTHN_NAMESPACE empty
//     at boot),
//   - no snapshot of the whole list has been published yet
//     (SecretsSnapshot.Synced): a synced informer is not enough, its
//     list reaches readers with the next rebuild,
//   - a LIST failed or a WATCH could not be started, and the snapshot is not
//     yet built from a later list (secretsWatchBrokenAt, #1959).
//
// The two are separate questions: a watch error leaves Synced as it is, because
// what was read before the error was read (api.CheckSignInFromMemory).
//
// Returns true otherwise — the snapshot is current and
// FromInformerSecret can serve. Lock-free while there is no watch error
// (atomic loads).
//
// After a watch error the first call that finds the new list in the indexer
// schedules the rebuild that ends the state: a list in which nothing changed
// sends no event that would. That call and the ones until the rebuild is done
// still get false.
func SecretsCacheServable() bool {
	if Disabled() {
		return false
	}
	if !secretsInformerStarted.Load() {
		return false
	}
	if e := secretsWatchBrokenAt.Load(); e != nil {
		if secretsListedSince(secretsInformerHandlePtr.Load(), e) {
			scheduleSecretsRebuild()
		}
		return false
	}
	snap := secretsSnap.Load()
	return snap != nil && snap.Synced
}

// SecretsWatchBroken reports whether the in-memory credential lookup is off
// because of a watch error: the secrets_watch_broken state of
// snowplow_informer_servable (#1959). It asks SecretsCacheServable first, so a
// pod without traffic recovers too.
func SecretsWatchBroken() bool {
	return !Disabled() && !SecretsCacheServable() && secretsWatchBrokenAt.Load() != nil
}

// StartSecretsInformer constructs the AUTHN_NAMESPACE-scoped typed
// Secrets informer and wires it for the Ship D.2 snapshot. Idempotent
// — re-calls after a successful start are no-ops (the
// secretsInformerStarted flag gates re-entry).
//
// Errors at construction time (client build, factory start) leave
// the cache inert — FromInformerSecret then falls back to upstream
// FromSecret on every call (the pre-D.2 behavior). Soft-fail by
// design (design §2.7).
//
// When `namespace == ""`, the informer is NOT started — the caller
// (main.go) gates on the AUTHN_NAMESPACE flag. SecretsCacheServable
// then stays false and every call falls through to upstream.
func StartSecretsInformer(ctx context.Context, rc *rest.Config, namespace string) error {
	if Disabled() {
		// Cache-off — invariant inert. Honors
		// project_caching_is_provisional.
		return nil
	}
	if namespace == "" {
		// AUTHN_NAMESPACE empty — production sets it via the chart;
		// dev/test path may legitimately leave it blank. Log + no-op.
		slog.Info("cache.secrets.informer.no_authn_ns",
			slog.String("subsystem", "cache"),
			slog.String("hint", "AUTHN_NAMESPACE empty — Secrets cache not wired (upstream FromSecret on every call)"),
		)
		return nil
	}
	if secretsInformerStarted.Load() {
		// Idempotent re-call.
		return nil
	}

	// Recorded BEFORE anything can fail, and before the informer starts, so
	// FromInformerSecret's namespace-match guard sees the correct value even
	// during the bounded sync wait.
	SetSecretsNamespace(namespace)

	// Test-injection path takes precedence: SetSecretsClientForTest
	// installs a fake clientset that the factory uses INSTEAD of
	// kubernetes.NewForConfig(rc). When unset, build the production
	// client from rc.
	client, err := buildSecretsClient(rc)
	if err != nil {
		return fmt.Errorf("cache.secrets.informer: build client: %w", err)
	}

	factory := informers.NewSharedInformerFactoryWithOptions(
		client,
		0, // resync period 0 — pure event-driven (matches existing dynamic factory policy at watcher.go:317-322)
		informers.WithNamespace(namespace),
		informers.WithTweakListOptions(func(opts *metav1.ListOptions) {
			// Same bounded-paging policy as the dynamic factory's
			// listOptionsTweak (watcher.go:35-37) — keep the
			// initial LIST page-bounded to avoid an OOM in the
			// pathological "thousands of Secrets in
			// AUTHN_NAMESPACE" scenario.
			opts.Limit = listPageLimit
		}),
		// #510 — reduce every Secret to what this store's consumers
		// actually read BEFORE it enters the indexer, so no unread
		// `data` key is resident for the process lifetime. The option
		// records the transform on the factory; the factory installs
		// it on the informer in InformerFor, i.e. at the
		// `factory.Core().V1().Secrets().Informer()` call below —
		// strictly before factory.Start, which is the boundary
		// client-go enforces (SetTransform refuses a started
		// informer). See secrets_transform.go for the traced consumer
		// set and the retained-key list.
		informers.WithTransform(transformSecretForCache),
	)

	gi := factory.Core().V1().Secrets()
	inf := gi.Informer()

	// Snapshot event handler — every ADD/UPDATE/DELETE schedules a
	// rebuild via the dirty-bit + tryLock pattern. Handler body
	// returns immediately; the indexer walk runs on the detached
	// rebuild goroutine.
	if _, err := inf.AddEventHandler(clientcache.ResourceEventHandlerFuncs{
		AddFunc:    func(_ interface{}) { scheduleSecretsRebuild() },
		UpdateFunc: func(_, _ interface{}) { scheduleSecretsRebuild() },
		DeleteFunc: func(_ interface{}) { scheduleSecretsRebuild() },
	}); err != nil {
		// Informer already started — pre-Start install must succeed;
		// log and proceed (we'll still publish on the bounded sync
		// wait below).
		slog.WarnContext(ctx, "cache.secrets.informer.add_event_handler_failed",
			slog.String("subsystem", "cache"),
			redact.UpstreamErr(err),
		)
	}

	// Conjunct-3 servability — the handler sets secretsWatchBrokenAt when a
	// LIST fails or a WATCH cannot be started. Recovery: the snapshot rebuild
	// after the next successful list clears it (rebuildSecretsSnapshot).
	installSecretsWatchErrorHandler(inf)

	// Publish the handle BEFORE Start so the first event-driven
	// rebuild can find the indexer. The factory's Start is non-
	// blocking; the actual LIST/WATCH runs on goroutines spawned
	// from this call.
	secretsInformerHandlePtr.Store(&secretsInformerHandle{
		indexer:   inf.GetIndexer(),
		hasSynced: inf.HasSynced,
		received:  inf.LastSyncResourceVersion,
		applied:   inf.GetIndexer().LastStoreSyncResourceVersion,
	})

	// Start the factory. ctx.Done() is the stop signal — process
	// shutdown closes cacheCtx, which propagates here.
	factory.Start(stopCh(ctx))

	// Bounded WaitForCacheSync — 30 s default (the design §2.7
	// references the same pattern as main.go:247-260 for RBAC).
	// Soft-fail: a timeout leaves the cache servable=false (the
	// HasSynced predicate continues to return false until the
	// sync completes), and FromInformerSecret falls through.
	syncCtx, syncCancel := context.WithTimeout(ctx, secretsInitialSyncWait)
	defer syncCancel()
	if ok := clientcache.WaitForCacheSync(syncCtx.Done(), inf.HasSynced); !ok {
		slog.WarnContext(ctx, "cache.secrets.informer.initial_sync_timeout",
			slog.String("subsystem", "cache"),
			slog.String("namespace", namespace),
			slog.String("hint", "Secrets cache will become servable when HasSynced flips; "+
				"FromInformerSecret falls back to upstream until then"),
		)
		// Note: we do NOT return an error. The factory is started;
		// HasSynced may flip true after the function returns. The
		// cache will start serving once the sync completes; no
		// crash, no data loss.
		//
		// The first list then asks for its own rebuild: a namespace
		// without a Secret sends no event, and an event's rebuild can
		// run just before HasSynced says so.
		go func() {
			select {
			case <-inf.HasSyncedChecker().Done():
				scheduleSecretsRebuild()
			case <-ctx.Done():
			}
		}()
	}

	// Publish the initial snapshot synchronously so the very first
	// FromInformerSecret call after StartSecretsInformer returns
	// sees a populated snapshot (rather than the pre-readiness nil).
	// The first snapshot takes the same slot as every later one, so there
	// is one writer.
	publishSecretsSnapshotUnderSlot()

	secretsInformerStarted.Store(true)
	secretsInformerWired.Store(true)

	slog.Info("cache.secrets.informer.started",
		slog.String("subsystem", "cache"),
		slog.String("namespace", namespace),
		slog.Int("initial_count", initialSecretCount()),
	)
	return nil
}

// initialSecretCount reads the freshly-published snapshot's
// cardinality for the startup log line. Cheap; doesn't appear on the
// hot path.
func initialSecretCount() int {
	s := secretsSnap.Load()
	if s == nil {
		return 0
	}
	return len(s.ByName)
}

// installSecretsWatchErrorHandler wires the conjunct-3 WATCH-error
// handler onto the Secrets informer. Mirrors installWatchErrorHandler in
// servable.go — same closure shape (note the error + WARN once until the
// recovery), same recovery rule (secretsListedSince).
func installSecretsWatchErrorHandler(inf clientcache.SharedIndexInformer) {
	handler := secretsWatchErrorHandler(inf.LastSyncResourceVersion)
	if err := inf.SetWatchErrorHandler(handler); err != nil {
		// Reachable only if the informer already started — the
		// caller guarantees against (installed pre-Start). Log a
		// WARN so the regression is visible without failing the
		// boot.
		// log-ctx-waiver: boot: wired once, before the Secrets informer starts
		slog.Warn("cache.secrets.watch.set_error_handler_failed",
			slog.String("subsystem", "cache"),
			redact.UpstreamErr(err), // #1684: client-go's own "informer has already started"
		)
	}
}

// secretsWatchErrorHandler builds the secrets reflector error handler. Named
// rather than inline (1.12.7 review C-2) so an arm can drive the REAL handler
// twice and pin that the count sits ABOVE the one-shot. position is the
// reflector's; client-go calls the handler from the reflector goroutine with no
// lock held, between two attempts, so it cannot move while it is read.
func secretsWatchErrorHandler(position func() string) func(*clientcache.Reflector, error) {
	return func(_ *clientcache.Reflector, err error) {
		// 1.12.7 — count EVERY error, ABOVE the one-shot: an increment below
		// it would record one error however long the watch stays broken.
		recordWatchError()
		if secretsWatchBrokenAt.Swap(&secretsWatchError{position: position()}) != nil {
			// Already broken — suppress duplicate WARN.
			return
		}
		// log-ctx-waiver: informer-event: a watch error on the reflector goroutine
		slog.Warn("cache.secrets.watch.broken",
			slog.String("subsystem", "cache"),
			redact.UpstreamErr(err), // #1684
			slog.String("effect", "SecretsCacheServable=false until the reflector lists again; "+
				"FromInformerSecret falls through to upstream"),
		)
	}
}

// AssertSecretsInformerWired panics (in test mode) or logs ERROR +
// increments the assertion-violations counter (in prod) when the
// Secrets informer was not wired despite cache=on mode.
//
// PM-ratified test/prod asymmetry — same posture as
// AssertReadPathsScoped (fallthrough_assert.go) and
// AssertRBACSnapshotWired (rbac_snapshot.go).
//
// Called from main.go after StartSecretsInformer returns. A wiring
// regression that bypasses StartSecretsInformer (or whose
// StartSecretsInformer call no-ops on a missing AUTHN_NAMESPACE)
// surfaces here.
func AssertSecretsInformerWired() {
	if secretsInformerAssertionDisabled.Load() {
		return
	}
	if Disabled() {
		// Cache-off mode — invariant inert. Mirrors the
		// fallthrough_assert.go gate.
		return
	}
	if SecretsCacheNamespace() == "" {
		// AUTHN_NAMESPACE empty — the informer was deliberately
		// not started. Production must set it; the assertion fires
		// to surface the misconfiguration. Same posture as
		// AssertReadPathsScoped on a missing required route.
		if env.TestMode() {
			panic("cache.AssertSecretsInformerWired: AUTHN_NAMESPACE is empty in cache=on mode — " +
				"Secrets cache is NOT wired (every /call falls back to apiserver FromSecret)")
		}
		secretsAssertionViolationsTotal.Add(1)
		// log-ctx-waiver: boot: main checks the wiring once before serving
		slog.Error("cache.secrets.informer.assertion_violation",
			slog.String("subsystem", "cache"),
			slog.String("check", "secrets_informer_wired"),
			slog.String("hint", "AUTHN_NAMESPACE is empty; Secrets cache is offline. "+
				"Set authn-namespace via the chart values."),
		)
		return
	}
	if !secretsInformerWired.Load() {
		if env.TestMode() {
			panic("cache.AssertSecretsInformerWired: Secrets informer was not wired " +
				"despite cache=on + AUTHN_NAMESPACE set — StartSecretsInformer was not called " +
				"or returned an error")
		}
		secretsAssertionViolationsTotal.Add(1)
		// log-ctx-waiver: boot: main checks the wiring once before serving
		slog.Error("cache.secrets.informer.assertion_violation",
			slog.String("subsystem", "cache"),
			slog.String("check", "secrets_informer_wired"),
			slog.String("namespace", SecretsCacheNamespace()),
			slog.String("hint", "StartSecretsInformer did not complete — F-3 cache offline"),
		)
	}
}

// SecretsAssertionViolationsTotal returns the cumulative count of
// secrets-informer assertion violations observed in production mode.
// Exported for the AC-D2.3 test gate.
func SecretsAssertionViolationsTotal() uint64 {
	return secretsAssertionViolationsTotal.Load()
}

// stopCh returns a stop channel that closes when ctx is canceled.
// Used by factory.Start which takes a <-chan struct{}.
func stopCh(ctx context.Context) <-chan struct{} {
	ch := make(chan struct{})
	go func() {
		<-ctx.Done()
		close(ch)
	}()
	return ch
}

// buildSecretsClient builds a typed kubernetes.Interface from the
// passed-in rest config. Routed through this helper so test code can
// inject a fake clientset via SetSecretsClientForTest.
//
// In production: main.go passes a *rest.Config and we call
// kubernetes.NewForConfig. In tests: the override returns the fake
// clientset without touching rc.
func buildSecretsClient(rc *rest.Config) (kubernetes.Interface, error) {
	// Test injection path takes precedence so a fake client backs
	// the informer in unit tests without requiring a live apiserver.
	if cli := secretsTestClient.Load(); cli != nil && *cli != nil {
		resetSecretsStreamForTest(true) // a fake has no connection that could break
		return *cli, nil
	}
	if rc == nil {
		return nil, fmt.Errorf("StartSecretsInformer: rest.Config is nil and no test client set")
	}
	return credhttp.Kubernetes(followSecretsWatch(rc))
}

// secretsTestClient holds an injectable fake clientset for tests.
// Set via SetSecretsClientForTest; nil in production. Atomic.Pointer
// so SetSecretsClientForTest is goroutine-safe (the AC-D2.5 race
// test sets it on one goroutine and reads it on others).
var secretsTestClient atomic.Pointer[kubernetes.Interface]

// SetSecretsClientForTest injects a fake kubernetes.Interface that
// buildSecretsClient will use INSTEAD of kubernetes.NewForConfig(rc).
// TEST-ONLY — production code MUST NOT call it. Returns a restore
// closure (clears the override).
func SetSecretsClientForTest(cli kubernetes.Interface) func() {
	secretsTestClient.Store(&cli)
	return func() {
		var none kubernetes.Interface
		secretsTestClient.Store(&none)
	}
}

// ResetSecretsInformerForTest clears the package-level informer
// state. TEST-ONLY — production code MUST NOT call it. Mirrors
// ResetSecretsSnapshotForTest pattern.
func ResetSecretsInformerForTest() {
	secretsInformerStarted.Store(false)
	secretsWatchBrokenAt.Store(nil)
	secretsInformerHandlePtr.Store(nil)
	var noneNS string
	secretsCacheNamespaceStr.Store(&noneNS)
	secretsInformerWired.Store(false)
	secretsAssertionViolationsTotal.Store(0)
	secretsInformerAssertionDisabled.Store(false)
	resetSecretsStreamForTest(false)
}

// SecretsInformerSyncedForTest reports whether the informer has its first list,
// whether or not a copy of it was published. TEST-ONLY.
func SecretsInformerSyncedForTest() bool {
	h := secretsInformerHandlePtr.Load()
	return h != nil && h.hasSynced()
}

// SetSecretsInitialSyncWaitForTest shortens the start's bounded wait for the
// first list. Returns a restore closure. TEST-ONLY.
func SetSecretsInitialSyncWaitForTest(d time.Duration) func() {
	prev := secretsInitialSyncWait
	secretsInitialSyncWait = d
	return func() { secretsInitialSyncWait = prev }
}

// SetSecretsCacheNamespaceForTest names the namespace of the published snapshot
// without making the cache servable: the state after the watch broke (#1934).
// TEST-ONLY.
func SetSecretsCacheNamespaceForTest(namespace string) {
	secretsCacheNamespaceStr.Store(&namespace)
}

// DisableSecretsInformerAssertionForTest sets the assertion-disabled
// flag so AssertSecretsInformerWired is a no-op. TEST-ONLY — same
// posture as DisableRBACSnapshotForTest. Returns a restore closure.
func DisableSecretsInformerAssertionForTest() func() {
	prev := secretsInformerAssertionDisabled.Swap(true)
	return func() {
		secretsInformerAssertionDisabled.Store(prev)
	}
}

// ForceSecretsCacheReadyForTest synthesizes the post-startup state of
// the Secrets cache, so SecretsCacheNamespace returns the passed-in
// namespace and SecretsCacheServable returns true as soon as the test
// publishes a snapshot (PublishSecretsSnapshotForTest) — without
// requiring the test to actually start an informer + fake clientset.
// TEST-ONLY — production code MUST NOT call it.
//
// Used by the AC-D2 namespace-mismatch test and any test that wants
// to exercise FromInformerSecret's cache-hit path against a
// hand-published snapshot.
func ForceSecretsCacheReadyForTest(namespace string) {
	ns := namespace
	secretsCacheNamespaceStr.Store(&ns)
	// No rebuild may run over a hand-published snapshot
	// (PublishSecretsSnapshotForTest): a handle without an indexer.
	secretsInformerHandlePtr.Store(&secretsInformerHandle{
		indexer:   nil, // not needed for the lookup path
		hasSynced: func() bool { return true },
	})
	secretsInformerStarted.Store(true)
	secretsInformerWired.Store(true)
	secretsWatchBrokenAt.Store(nil)
	resetSecretsStreamForTest(true)
}
