// secrets_snapshot.go — Ship D.2 (0.30.143). In-process cache of the
// per-user `<user>-clientconfig` Secrets in AUTHN_NAMESPACE, attacking
// F-3 (60.1% of snowplow-attributable apiserver request traffic per
// the tester's Ship D attribution table — 134/60 s baseline at
// 0.30.141).
//
// Pattern reuse — mirrors Ship B's RBAC snapshot
// (internal/cache/rbac_snapshot.go) line-for-line: typed-pointer
// indexer entries published via atomic.Pointer[SecretsSnapshot],
// single-writer rebuild loop with atomic.Bool tryLock + dirty-bit
// re-rebuild, panic-recovering writer goroutine, max one in-flight
// rebuild at a time.
//
// Sibling infrastructure — the Secrets informer runs on a NEW typed
// SharedInformerFactory scoped to AUTHN_NAMESPACE, NOT the existing
// dynamic factory (watcher.go:317-322). The dynamic factory is
// metav1.NamespaceAll cluster-scoped; adding the Secrets GVR to it
// would watch every Secret cluster-wide (helm/SA-token/dockerconfig/
// per-pod garbage → thousands at production scale — catastrophic).
// See design §2.1 for the team-lead-verified rationale.
//
// Concurrency invariants (§3 / AC-D2.5):
//
//  1. Snapshot is IMMUTABLE post-Store. The writer constructs a fresh
//     *SecretsSnapshot (new map, new pointers) and Store()s it;
//     previously-published snapshots are never mutated.
//  2. The pointed-to *corev1.Secret objects are owned by the client-
//     go indexer. Readers MUST NOT mutate sec.Data — client-go's
//     contract says the indexer hands out a SHARED pointer; an
//     UPDATE event delivers a NEW *corev1.Secret (the indexer never
//     mutates in place).
//  3. Atomic publish — atomic.Pointer.Store / .Load is a single
//     memory-ordered write/read. No torn read; no half-built
//     snapshot visible to a reader.
//  4. Single writer enforced via secretsRebuildLock atomic.Bool
//     tryLock; max one in-flight rebuild goroutine.
//  5. Cache-toggle compliance — Disabled() short-circuits
//     every reader-side helper (FromInformerSecret, SecretsCacheServable);
//     the writer infrastructure is never wired in cache=off mode
//     (StartSecretsInformer is gated upstream in main.go).
//
// AC-D2.13 explicit constraints satisfied:
//   - No upstream patch — every line of this file is snowplow-side.
//   - No new public API on `cache` beyond the documented set
//     (SecretsSnapshotLoad / SecretsCacheNamespace /
//     SecretsCacheServable / StartSecretsInformer /
//     AssertSecretsInformerWired plus the SecretsSnapshot type).
//   - No hardcoded special-cases — AUTHN_NAMESPACE comes from
//     StartSecretsInformer's `namespace` argument, sourced from the
//     CLI flag / env var at startup. No namespace literals here.
package cache

import (
	"log/slog"
	"runtime/debug"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
)

// SecretsSnapshot is an immutable, atomically-published view of the
// Secrets in the configured AUTHN_NAMESPACE — built by an informer
// event handler in secrets_informer.go, read lock-free by
// FromInformerSecret in internal/resolvers/restactions/api/endpoints_cache.go.
//
// Immutable post-publish: none of these fields is ever mutated after
// secretsSnap.Store(s) completes. Readers MUST treat the map AND the
// pointed-to *corev1.Secret as read-only — the client-go indexer
// owns the Secret objects (its List() returns shared pointers;
// mutating sec.Data would corrupt every other reader).
type SecretsSnapshot struct {
	// ByName indexes Secrets by their object name. The namespace is
	// implicit — it equals the AUTHN_NAMESPACE the informer was
	// constructed with (SecretsCacheNamespace() returns it). A flat
	// per-name map is enough; the resolver mapper doesn't carry a
	// (ns, name) tuple at this level.
	ByName map[string]*corev1.Secret

	// Synced reports whether the informer had finished its initial LIST
	// (HasSynced) BEFORE this snapshot read the indexer, as
	// RBACSnapshot.Synced does; rbacInformersSynced says why that means the
	// whole list is in it. The start publishes a snapshot also when that list
	// is late (Synced false). An informer never goes back to unsynced, so once a
	// Synced snapshot is published every later one is Synced, a broken watch
	// included.
	Synced bool
}

// secretsSnap is the sole publish container. Single-writer / many-
// reader atomic.Pointer[SecretsSnapshot]. Load() returns nil before
// the initial rebuild publishes — reader-side helpers MUST treat nil
// as "soft miss → fall back to upstream FromSecret" (AC-D2.12 pre-
// readiness fallback).
var secretsSnap atomic.Pointer[SecretsSnapshot]

// secretsRebuildLock + secretsRebuildDirty: single-writer atomic.Bool
// tryLock with a dirty-bit re-rebuild. Mirrors the Ship B RBAC
// rebuild pattern (rbac_snapshot.go:120-122) — same goroutine-
// accounting guarantee (max one in-flight rebuild goroutine).
var (
	secretsRebuildLock  atomic.Bool
	secretsRebuildDirty atomic.Bool
)

// secretsSnapshotPublishSeq is bumped on every successful publish.
// Used only for log correlation; not load-bearing for correctness.
// Mirrors rbacSnapshotPublishSeq (rbac_snapshot.go:144).
var secretsSnapshotPublishSeq atomic.Uint64

// SecretsSnapshotLoad returns the current published Secrets snapshot,
// or nil if no snapshot has been published yet (pre-readiness /
// cache=off). Lock-free single atomic load.
//
// Readers MUST treat the returned *SecretsSnapshot as read-only.
func SecretsSnapshotLoad() *SecretsSnapshot {
	return secretsSnap.Load()
}

// scheduleSecretsRebuild flips the dirty bit; if no rebuild is in
// flight, spawns ONE goroutine that drains the bit by looping:
// rebuild → check dirty → if dirty rebuild again. Exits when dirty is
// false on a check made after the slot is released (runSecretsRebuildLoop).
//
// Bounded goroutines: at most one in-flight rebuild goroutine.
// Mirrors scheduleRBACRebuild (rbac_snapshot.go:206) precisely.
//
// k8s informer event-handler bodies MUST be non-blocking: the dirty
// flip + tryLock + maybe-spawn is a few atomics — the handler returns
// immediately. The actual indexer walk runs on the detached rebuild
// goroutine.
func scheduleSecretsRebuild() {
	// Mark dirty FIRST. If a rebuild is already in flight, it will
	// see this bit on its post-rebuild re-check and loop again.
	secretsRebuildDirty.Store(true)

	// Try to take the writer slot. CompareAndSwap from false→true
	// succeeds for exactly one goroutine; everyone else returns
	// immediately, leaving their dirty flip for the in-flight
	// rebuild to absorb.
	if !secretsRebuildLock.CompareAndSwap(false, true) {
		return
	}

	go runSecretsRebuildLoop()
}

// runSecretsRebuildLoop is the single writer; it holds the slot
// (secretsRebuildLock) whenever it rebuilds.
//
// NO LOST WAKEUP: the pattern of runRBACRebuildLoop (rbac_snapshot.go, #687),
// where the reasoning is written out. A change to one belongs in the other. The
// slot is released FIRST and dirty is checked again AFTER that: an event whose
// scheduler found the slot taken set dirty before the release, so this check
// sees it. Without it, an event that landed between the last check and the
// release was not in the snapshot until the next Secret event, and since #1934
// the snapshot is what says that a sign-in was ended.
//
// A rebuild that panicked is retried by the same check, after the RBAC loop's
// bounded backoff, so one that panics every time cannot spin.
func runSecretsRebuildLoop() {
	panicBackoff := time.Duration(0)
	for {
		if drainSecretsRebuild() {
			panicBackoff = nextRBACRebuildPanicBackoff(panicBackoff)
		} else {
			panicBackoff = 0
		}
		if h := secretsRebuildExitHookForTest.Load(); h != nil {
			(*h)() // after the last dirty check, before the release
		}
		secretsRebuildLock.Store(false)
		if !secretsRebuildDirty.Load() {
			return
		}
		if panicBackoff > 0 {
			time.Sleep(panicBackoff)
		}
		if !secretsRebuildLock.CompareAndSwap(false, true) {
			return // another scheduler owns the slot and will see dirty
		}
	}
}

// publishSecretsSnapshotUnderSlot is the SYNCHRONOUS form of
// scheduleSecretsRebuild: it returns once its rebuild has published, or has
// panicked; the loop then retries it. The first snapshot takes the same slot as
// every later one, so there is one writer.
func publishSecretsSnapshotUnderSlot() {
	secretsRebuildDirty.Store(true)
	for !secretsRebuildLock.CompareAndSwap(false, true) {
		time.Sleep(time.Millisecond)
	}
	drainSecretsRebuild()
	secretsRebuildLock.Store(false)
	if secretsRebuildDirty.Load() { // after the release, as in the loop
		scheduleSecretsRebuild()
	}
}

// drainSecretsRebuild rebuilds until dirty is false on a fresh check after a
// rebuild. Each iteration clears dirty BEFORE rebuilding, so events arriving
// MID-rebuild force another one (clearing AFTER would lose them). Returns true
// when a rebuild panicked: the panic is recovered and logged, and dirty is set
// again so that the caller retries.
func drainSecretsRebuild() (panicked bool) {
	defer func() {
		if r := recover(); r != nil {
			panicked = true
			secretsRebuildDirty.Store(true)
			// log-ctx-waiver: worker: the debounced Secrets snapshot rebuild goroutine
			slog.Error("cache.secrets.snapshot.rebuild_panic",
				slog.String("subsystem", "cache"),
				slog.Any("recovered", r),
				slog.String("stack", string(debug.Stack())),
			)
		}
	}()
	for {
		secretsRebuildDirty.Store(false)
		rebuildSecretsSnapshot()
		if !secretsRebuildDirty.Load() {
			return false
		}
	}
}

// secretsRebuildExitHookForTest, when non-nil, runs between the rebuild loop's
// last dirty check and the release of the slot. Tests only.
var secretsRebuildExitHookForTest atomic.Pointer[func()]

// SetSecretsRebuildExitHookForTest installs (or, with nil, removes) that hook.
// Tests only.
func SetSecretsRebuildExitHookForTest(fn func()) {
	if fn == nil {
		secretsRebuildExitHookForTest.Store(nil)
		return
	}
	secretsRebuildExitHookForTest.Store(&fn)
}

// secretsRebuildHookForTest, when non-nil, runs at the beginning of every
// rebuild. Tests only.
var secretsRebuildHookForTest atomic.Pointer[func()]

// SetSecretsRebuildHookForTest installs (or, with nil, removes) that hook.
// Tests only.
func SetSecretsRebuildHookForTest(fn func()) {
	if fn == nil {
		secretsRebuildHookForTest.Store(nil)
		return
	}
	secretsRebuildHookForTest.Store(&fn)
}

// SecretsRebuildStateForTest reports whether a rebuild holds the slot and
// whether one is asked for. Tests only.
func SecretsRebuildStateForTest() (running, pending bool) {
	return secretsRebuildLock.Load(), secretsRebuildDirty.Load()
}

// rebuildSecretsSnapshot walks the Secrets indexer once and publishes
// a fresh *SecretsSnapshot. The previous snapshot is replaced
// atomically; existing readers holding the old pointer continue using
// it safely (invariant 1 above).
//
// Failure modes:
//   - Informer not yet started (e.g. cache=off, or AUTHN_NAMESPACE
//     empty at boot): secretsInformer == nil → no-op return. The
//     event handler that called us was wired by StartSecretsInformer,
//     so reaching here with a nil indexer is a wiring regression.
//   - Indexer item is not a *corev1.Secret: skipped with a WARN.
//     Defensive; the typed factory guarantees the type assertion.
//
// Only drainSecretsRebuild calls it, with the slot held: one writer. A test
// reads the package's sources for that.
//
// It is also the only place that ends the state after a watch error (#1959):
// whether the indexer holds a later list is asked BEFORE the walk, and the
// state ends AFTER the publish, only if that error is still the latest one.
func rebuildSecretsSnapshot() {
	h := secretsInformerHandlePtr.Load()
	brokenAt := secretsWatchBrokenAt.Load()
	listed := brokenAt != nil && secretsListedSince(h, brokenAt)
	gap := secretsGap.Load() // the same rule (secrets_watch_stream.go)
	closed := gap != nil && secretsListedSince(h, gap)

	if h == nil || h.indexer == nil {
		// Wiring not in place — leave the snapshot at whatever it
		// was (likely nil). Readers fall back to upstream.
		return
	}

	if hook := secretsRebuildHookForTest.Load(); hook != nil {
		(*hook)()
	}
	synced := h.hasSynced() // before the indexer is read: see SecretsSnapshot.Synced
	items := h.indexer.List()
	snap := &SecretsSnapshot{
		ByName: make(map[string]*corev1.Secret, len(items)),
		Synced: synced,
	}
	typed := make([]*corev1.Secret, 0, len(items))
	for _, it := range items {
		sec, ok := it.(*corev1.Secret)
		if !ok {
			// log-ctx-waiver: worker: the Secrets snapshot rebuild, a pod-wide rebuild
			slog.Warn("cache.secrets.snapshot.skip_non_typed",
				slog.String("subsystem", "cache"),
				slog.String("got_type", goTypeOfSecret(it)),
				slog.String("hint", "indexer entry was not *corev1.Secret — "+
					"typed factory invariant broken"),
			)
			continue
		}
		snap.ByName[sec.Name] = sec
		typed = append(typed, sec)
	}

	publishSecretsSnapshot(snap)
	secretsSnapshotPublishSeq.Add(1)

	// #262 S1 — reconcile the learned identity classes with the clientconfig
	// Secrets (a certificate is parsed only when its ResourceVersion moved).
	syncLearnedFromSecrets(typed)

	if closed {
		secretsGap.CompareAndSwap(gap, nil)
	}
	if listed && secretsWatchBrokenAt.CompareAndSwap(brokenAt, nil) {
		slog.Info("cache.secrets.watch.recovered",
			slog.String("subsystem", "cache"),
			slog.String("reason", "the reflector listed again and the snapshot is built from that list"),
		)
	}

	slog.Debug("cache.secrets.snapshot.published",
		slog.String("subsystem", "cache"),
		slog.Int("count", len(snap.ByName)),
		slog.Uint64("seq", secretsSnapshotPublishSeq.Load()),
	)
}

// publishSecretsSnapshot replaces the published snapshot and, when it carries an
// end of a sign-in the previous one did not, wakes the open streams (#1934,
// sign_in_signal.go). Single writer, as the rebuild is.
func publishSecretsSnapshot(snap *SecretsSnapshot) {
	if prev := secretsSnap.Swap(snap); signInEndsMoved(prev, snap) {
		noteSignInEndsMoved()
	}
}

// goTypeOfSecret returns a short type name for the WARN log when a
// non-typed entry surfaces. Allocation-cheap; mirrors the no-reflect
// approach in rbac_snapshot.go's goTypeOf.
func goTypeOfSecret(obj interface{}) string {
	switch obj.(type) {
	case *corev1.Secret:
		return "*corev1.Secret"
	case nil:
		return "<nil>"
	default:
		return "<other>"
	}
}

// PublishSecretsSnapshotForTest installs `s` as the current snapshot.
// Used only by tests that build snapshots manually (e.g. the
// AC-D2.5 race test, the AC-D2.12 pre-readiness fallback test).
// Production code MUST NOT call this — production publishes go
// through the slot only: scheduleSecretsRebuild or
// publishSecretsSnapshotUnderSlot. It takes no slot itself. The snapshot
// counts as the whole list (Synced).
func PublishSecretsSnapshotForTest(s *SecretsSnapshot) {
	if s != nil {
		whole := *s
		whole.Synced = true
		s = &whole
	}
	publishSecretsSnapshot(s)
}

// PublishPartialSecretsSnapshotForTest publishes a snapshot that is not the
// whole list (Synced false). TEST-ONLY.
func PublishPartialSecretsSnapshotForTest(byName map[string]*corev1.Secret) {
	publishSecretsSnapshot(&SecretsSnapshot{ByName: byName})
}

// ResetSecretsSnapshotForTest clears the published snapshot and the
// publish-seq counter. TEST-ONLY — production code MUST NOT call it.
// Mirrors the established Reset*ForTest pattern.
func ResetSecretsSnapshotForTest() {
	secretsSnap.Store(nil)
	secretsSnapshotPublishSeq.Store(0)
}
