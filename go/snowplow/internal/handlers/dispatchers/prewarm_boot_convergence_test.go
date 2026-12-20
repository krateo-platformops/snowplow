// prewarm_boot_convergence_test.go — #105 falsifiers for the re-walk re-enqueue
// bound (docs/105-marketplace-rewalk-boot-budget-trace-2026-07-24.md §7, PM
// conditions C-105-1/2/3/5), and the #1858 arms: one rule for every pass kind,
// progress measured on the failing set only.
//
// THE BOUNDARY DRIVEN FOR REAL (feedback_falsifier_must_drive_real_boundary_not_
// install_crossed_state): every arm drives the REAL seedScopeYielding
// re-invocation ≥N times through a REAL local engine worker's processScope →
// AddRateLimited requeue → re-Get → re-invoke loop. The engine-lived
// bootConvergenceState is installed by the REAL processScope on every scope
// kind, accumulates the series across the REAL passes and triggers, and the REAL
// finalizeBootReEnqueue tail decides re-enqueue. Nothing crossed-over is
// hand-installed: the state persists because the REAL scope requeues, exactly
// as in production. The ONLY things stubbed are the per-target seed OUTCOMES
// via the seedOneWidgetFn / seedOneRestactionFn seams (the design's named
// injection points §7) + prewarmScopeTimeoutFn (never a real deadline).
//
// OUTCOME MODELING (#1858). Progress is measured on the FAILING set only: a
// unit failing for the first time in the series, or a failing unit answered for
// the first time in the series. A stub that returns nil is an ANSWERED unit
// (success / fresh-skip at the real primitive); the failer stub returns a
// deterministic non-apierror/non-ctx error every pass (recorded into the pass
// failedSet by the REAL classifyEngineSeedErr). Cache keys are not read at all,
// so a healthy target's per-pass Put or a key rotation can never read as
// progress (the #1858 B4 defect: the pre-#1858 seeded-SET growth did).
//
// DISCRIMINATION (feedback_falsifier_shape_must_discriminate): every arm carries
// ≥1 healthy always-answered target ALONGSIDE the failer. A total-failure toy is
// inadmissible.
//
// Hermetic, -race, seams only. Serializes on engineLatchTestMu (shared counters
// + the process singleton is untouched here — every arm uses a LOCAL
// newTestEngine()). Never touches ./internal/rbac. Per-arm evidence transcripts
// go to each test's own t.TempDir() (arch Note A — no shared filesystem state
// across a concurrent package run); the path is t.Logf'd.

package dispatchers

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/krateo-platformops/plumbing/endpoints"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"

	"github.com/krateo-platformops/snowplow/internal/cache"
)

// newServiceUnavailableErr is a 503 — operational (IsServiceUnavailable),
// NOT a ctx error, so it reaches the REAL classifyEngineSeedErr (and the pass
// failedSet) rather than aborting the pass at the ctx.Err() guard. This is the
// transient shape whose LATER success answers a failing unit (progress → the
// no-progress counter resets, Arm B).
func newServiceUnavailableErr(name string) error {
	return fmt.Errorf("resolve widget krateo-system/%s: %w", name,
		&apierrors.StatusError{ErrStatus: metav1.Status{Code: 503, Reason: metav1.StatusReasonServiceUnavailable}})
}

// ── shared #105 harness ──────────────────────────────────────────────────

// bootConvOutcome is the per-target seed behavior a #105 arm injects.
type bootConvOutcome int

const (
	// outcomeHealthy: ANSWERED every pass (the real primitive's Put or
	// fresh-skip). Returns nil.
	outcomeHealthy bootConvOutcome = iota
	// outcomeDeterministicFail: FAILS every pass with a synthetic non-apierror,
	// non-ctx error (a "resolve filter: expected a string"-shaped errors.New —
	// jq-agnostic, NOT marketplace-detail). The REAL classifySeedErr fail-loud
	// default classifies it operational → recorded into the pass failedSet.
	outcomeDeterministicFail
	// outcomeTransientThenSucceed: FAILS on pass 1 with a ctx-deadline (the
	// canonical transient shape classifySeedErr maps to operational)… wait: a
	// ctx-error aborts the pass BEFORE the classifier (seedWidgetTarget checks
	// ctx.Err()). So the transient shape here uses an IsServiceUnavailable 503
	// (operational, NOT a ctx error) so it reaches the classifier + failedSet on
	// the early passes, then SUCCEEDS from transientClearsAtPass onward (a failing
	// unit answered → progress → counter resets).
	outcomeTransientThenSucceed
	// outcomeFailsOnPasses: FAILS (deterministic error) exactly on the 1-based
	// passes in failOn, ANSWERED on every other pass (#1858 flip-flop arm).
	outcomeFailsOnPasses
)

// bootConvTarget is one injected widget target: its name + outcome + (for the
// transient) the pass at which it starts succeeding.
type bootConvTarget struct {
	name                  string
	outcome               bootConvOutcome
	transientClearsAtPass int // 1-based; only for outcomeTransientThenSucceed
	failOn                map[int]struct{}
}

// detFailErr is a deterministic non-apierror, non-ctx seed error — the #105
// marketplace-detail class (a jq-eval error), jq-agnostic.
func detFailErr(name string) error {
	return fmt.Errorf("resolve widget krateo-system/%s: unable to resolve filter: expected a string", name)
}

// runBootConvergence drives the REAL engine worker over N boot passes with the
// given targets, returning per-pass observations (runConvergence with one boot
// trigger). It:
//   - builds a LOCAL engine (real processScope installs the real
//     engine-lived bootConvergenceState on every scope ctx),
//   - sets prewarmScopeTimeoutFn to never-deadline,
//   - swaps seedOneWidgetFn to the outcome-modeling stub (nil for an answered
//     unit; the deterministic/transient error otherwise),
//   - sets scopeHandler = a closure that calls the REAL seedScopeYielding with
//     the injected widget entries + the seam enumerator returning ONE cohort,
//   - runs the worker loop: enqueue boot → process → (re-enqueue?) → re-process,
//     capped, recording rewalk_complete + converged_with_skips from the logs.
//
// The pass counter is shared with the stub so the transient can flip at a given
// pass and the healthy target can model TTL re-Put oscillation.
type bootConvObs struct {
	rewalkCompletes int
	converged       bool
	givenUp         []string
	passesField     float64
	logText         string
	handlerCalls    int
	kinds           []prewarmScopeKind
	convergedLines  int
}

func runBootConvergence(t *testing.T, targets []bootConvTarget, maxIters int, _ bool) bootConvObs {
	t.Helper()
	return runConvergence(t, targets, []prewarmScopeKind{scopeKindBoot}, maxIters)
}

// runConvergence drives the REAL engine worker (a LOCAL engine) through the
// given external triggers in order, each fired only once the queue drained
// (the passes it caused ran to their end). Every pass kind runs the REAL
// seedScopeYielding in its own mode; processScope installs the REAL engine-lived
// series on every kind. maxIters caps the TOTAL passes (a non-converging RED).
func runConvergence(t *testing.T, targets []bootConvTarget, triggers []prewarmScopeKind, maxIters int) bootConvObs {
	t.Helper()
	engineLatchTestMu.Lock()
	defer engineLatchTestMu.Unlock()
	zeroCustomerInFlight()

	// Isolation (arch Note A): reset the process-global first-nav latch before
	// every boot-driving arm — the seedScopeYielding flat-seed loop fires the
	// latch (currentFirstNavLatch()), so a latch left FIRED by a sibling test (or
	// a concurrent-package run) would let our passes no-op the fire and could
	// perturb an assertion via bleed.
	resetFirstNavLatchForTest()

	t.Setenv("CACHE_ENABLED", "true")

	buf := captureDefaultSlogForTest(t, slog.LevelInfo)

	prevTO := prewarmScopeTimeoutFn
	prewarmScopeTimeoutFn = func(prewarmScope) time.Duration { return time.Hour }
	t.Cleanup(func() { prewarmScopeTimeoutFn = prevTO })

	// The seam enumerator returns ONE cohort (a single representative identity).
	// makeTargets(1) gives Username "user-0".
	prevEnum := enumeratePrewarmTargetsForGVRFn
	enumeratePrewarmTargetsForGVRFn = func(schema.GroupVersionResource, string) []cache.PrewarmTarget {
		return makeTargets(1)
	}
	t.Cleanup(func() { enumeratePrewarmTargetsForGVRFn = prevEnum })

	// Shared pass counter (incremented once per seedScopeYielding pass, at the
	// scopeHandler entry) so the stub knows which pass it is running in.
	pass := 0

	prevSeed := seedOneWidgetFn
	seedOneWidgetFn = func(ctx context.Context, e navWidgetEntry, _ string, _ seedScopeMode) error {
		var tgt *bootConvTarget
		for i := range targets {
			if targets[i].name == e.Name {
				tgt = &targets[i]
				break
			}
		}
		if tgt == nil {
			return nil
		}
		switch tgt.outcome {
		case outcomeDeterministicFail:
			return detFailErr(e.Name)
		case outcomeTransientThenSucceed:
			if pass >= tgt.transientClearsAtPass {
				return nil
			}
			// 503 — operational (reaches the classifier + failedSet), NOT a ctx
			// error (which would abort the pass before classification).
			return newServiceUnavailableErr(e.Name)
		case outcomeFailsOnPasses:
			if _, ok := tgt.failOn[pass]; ok {
				return detFailErr(e.Name)
			}
		}
		return nil
	}
	t.Cleanup(func() { seedOneWidgetFn = prevSeed })

	widgets := make([]navWidgetEntry, 0, len(targets))
	for _, tg := range targets {
		widgets = append(widgets, makeWidgetEntry("krateo-system", tg.name))
	}

	e := newTestEngine()
	e.yieldPoll = 2 * time.Millisecond
	var kinds []prewarmScopeKind
	e.scopeHandler = func(ctx context.Context, s prewarmScope) error {
		mode := seedModeBoot
		switch s.kind {
		case scopeKindBoot:
		case scopeKindGVRDiscovered:
			mode = seedModeGVRDiscovered
		case scopeKindKeepwarm:
			mode = seedModeKeepwarm
		default:
			return nil
		}
		pass++
		kinds = append(kinds, s.kind)
		// REAL seedScopeYielding — the boundary under test.
		return seedScopeYielding(ctx,
			nil /* restactionRefs */, widgets,
			endpoints.Endpoint{}, nil /* saRC */, "test-authn-ns", mode)
	}

	// DETERMINISTIC synchronous drive through the REAL processScope (which
	// installs the engine-lived series on every scope kind and REUSES it across
	// passes and triggers) exactly as runWorker would, minus the goroutine timing.
	ctx := context.Background()
	iters := 0
	for _, trig := range triggers {
		e.enqueueScope(prewarmScope{kind: trig})
		for ; iters < maxIters && e.queue.Len() > 0; iters++ {
			s, shutdown := e.queue.Get()
			if shutdown {
				break
			}
			e.processScope(ctx, s) // Done + Forget/re-Add handled inside
		}
	}

	logText := buf.String()
	obs := bootConvObs{
		rewalkCompletes: strings.Count(logText, "prewarm.engine.boot.rewalk_complete"),
		handlerCalls:    len(kinds),
		kinds:           kinds,
		convergedLines:  strings.Count(logText, "prewarm.engine.boot.converged_with_skips"),
		logText:         logText,
	}
	if rec := findLogRecord(t, logText, "prewarm.engine.boot.converged_with_skips"); rec != nil {
		obs.converged = true
		if p, ok := rec["passes"].(float64); ok {
			obs.passesField = p
		}
		if gu, ok := rec["given_up_targets"].([]any); ok {
			for _, v := range gu {
				if s, ok := v.(string); ok {
					obs.givenUp = append(obs.givenUp, s)
				}
			}
		}
	}
	return obs
}

// write105Artifact writes a per-arm evidence transcript under the test's OWN
// t.TempDir() (arch Note A hardening) — a per-test, auto-cleaned directory, so a
// concurrent package run never shares filesystem state across arms (the shared
// /tmp/105 could collide under -shuffle / parallel package runs). t.TempDir()
// creates the dir + registers cleanup; the path is logged so the transcript is
// locatable while the test binary runs.
func write105Artifact(t *testing.T, name, body string) {
	t.Helper()
	path := t.TempDir() + "/" + name
	if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
		t.Logf("write105Artifact %s: %v (non-fatal)", path, err)
		return
	}
	t.Logf("#105 falsifier artifact: %s", path)
}

// ── Arm A — the shape-of-the-real-bug arm (double-RED) ───────────────────
//
// A healthy always-answered target ALONGSIDE a deterministic non-apierror/
// non-ctx failer. The boot re-walk is BOUNDED: the failer's first pass is
// progress (its retries start), then bootMaxNoProgressPasses consecutive
// no-progress passes trip the bound and converged_with_skips fires with ONLY the
// failer given up. The healthy target's per-pass answer is never progress (the
// #1858 key-rotation arm, issue1858_requeue_test.go, drives that with real
// binding ADDs).
func TestArmA_SetDelta_BoundsRewalk_ConvergesWithOnlyFailerGivenUp(t *testing.T) {
	targets := []bootConvTarget{
		{name: "healthy-w", outcome: outcomeHealthy},
		{name: "det-failer-w", outcome: outcomeDeterministicFail},
	}
	// maxIters is a generous safety cap for a non-converging RED.
	obs := runBootConvergence(t, targets, 20, true /*healthyRePutEveryPass*/)

	if !obs.converged {
		t.Fatalf("Arm A: the bound must CONVERGE (fire converged_with_skips) — the boot re-walk is bounded; it did not. handlerCalls=%d logs:\n%s", obs.handlerCalls, obs.logText)
	}
	// Bound: passes ≤ bootMaxNoProgressPasses+1 (pass 1: the failer's first
	// failure → progress; then bootMaxNoProgressPasses no-progress passes).
	if obs.handlerCalls > bootMaxNoProgressPasses+1 {
		t.Fatalf("Arm A: re-walk not bounded — handlerCalls=%d, want ≤ %d (bootMaxNoProgressPasses+1)", obs.handlerCalls, bootMaxNoProgressPasses+1)
	}
	// ONLY the deterministic failer is given up (the healthy target is NOT).
	if len(obs.givenUp) != 1 || obs.givenUp[0] != "widget/krateo-system/det-failer-w" {
		t.Fatalf("Arm A: given_up_targets must be EXACTLY [widget/krateo-system/det-failer-w]; got %v", obs.givenUp)
	}
	if obs.passesField != float64(bootMaxNoProgressPasses) {
		t.Fatalf("Arm A: converged_with_skips passes field = %v; want %d", obs.passesField, bootMaxNoProgressPasses)
	}
	write105Artifact(t, "armA_setdelta_bounds_rewalk.txt",
		fmt.Sprintf("bound: converged=%v handlerCalls=%d (≤%d) givenUp=%v passes=%v\nhealthy target NOT given up; only the deterministic failer.\n",
			obs.converged, obs.handlerCalls, bootMaxNoProgressPasses+1, obs.givenUp, obs.passesField))
}

// ── Arm B — transient still retries (the fix doesn't kill legitimate retry) ─
//
// A healthy always-succeeds target PLUS a transient (503) target that FAILS on
// passes 1..2 then SUCCEEDS from pass 3: a failing unit answered → progress,
// and that pass is a clean full walk → the series ends; converged_with_skips
// does NOT fire. Discriminator: a degenerate "give up after N unconditionally"
// would kill this arm; only "give up after N *consecutive-no-progress*" passes
// it.
func TestArmB_TransientEventuallySeeds_NoConvergedWithSkips(t *testing.T) {
	targets := []bootConvTarget{
		{name: "healthy-w", outcome: outcomeHealthy},
		{name: "transient-w", outcome: outcomeTransientThenSucceed, transientClearsAtPass: 3},
	}
	obs := runBootConvergence(t, targets, 20, false /*fresh-skip healthy after pass1*/)

	if obs.converged {
		t.Fatalf("Arm B: converged_with_skips must NOT fire — the transient eventually seeds (progress on the failing set resets the counter). givenUp=%v handlerCalls=%d logs:\n%s", obs.givenUp, obs.handlerCalls, obs.logText)
	}
	// The boot must have run enough passes for the transient to clear (≥3) then
	// complete cleanly (a clean pass with empty failedSet → no re-enqueue → stop).
	if obs.handlerCalls < 3 {
		t.Fatalf("Arm B: expected ≥3 passes (transient clears at pass 3); got %d", obs.handlerCalls)
	}
	write105Artifact(t, "armB_transient_retries.txt",
		fmt.Sprintf("transient cleared; converged_with_skips did NOT fire; handlerCalls=%d (≥3). The failing set's progress kept the re-walk going until the transient was answered.\n", obs.handlerCalls))
}

// ── Arm C — mixed (all three classes) ────────────────────────────────────
//
// always-succeeds + deterministic-fail + transient-then-succeed in ONE scope.
// Converge with EXACTLY the deterministic one given up (healthy seeded,
// transient eventually seeded, deterministic given up). Proves the bound is
// per-failing-target-set-progress, not whole-scope, AND that a still-making-
// progress scope (transient not yet resolved) is not prematurely given up while
// the deterministic one is pending.
func TestArmC_Mixed_ExactlyDeterministicGivenUp(t *testing.T) {
	targets := []bootConvTarget{
		{name: "healthy-w", outcome: outcomeHealthy},
		{name: "det-failer-w", outcome: outcomeDeterministicFail},
		{name: "transient-w", outcome: outcomeTransientThenSucceed, transientClearsAtPass: 2},
	}
	obs := runBootConvergence(t, targets, 20, false)

	if !obs.converged {
		t.Fatalf("Arm C: must converge_with_skips (the deterministic failer never clears). handlerCalls=%d logs:\n%s", obs.handlerCalls, obs.logText)
	}
	if len(obs.givenUp) != 1 || obs.givenUp[0] != "widget/krateo-system/det-failer-w" {
		t.Fatalf("Arm C: given_up_targets must be EXACTLY [widget/krateo-system/det-failer-w] (transient seeded, healthy seeded); got %v", obs.givenUp)
	}
	write105Artifact(t, "armC_mixed.txt",
		fmt.Sprintf("mixed 3-class converge; givenUp=%v (EXACTLY the deterministic one); handlerCalls=%d. "+
			"The transient's pass-2 clear kept the counter from tripping prematurely.\n", obs.givenUp, obs.handlerCalls))
}

// ── C-105-1 (RED) — slow-convergence safety: a failing unit answered on the
// grace-edge pass is progress, converged_with_skips does NOT fire. #1858: the
// progress is the FAILING set's (a failing unit now answered); a merely new or
// re-keyed healthy cell is not progress any more. RED against a bound that
// trips on a raw pass count.
func TestC1051_NewTargetOnLaterPass_ResetsCounter_NoConverged(t *testing.T) {
	// The late target fails until pass bootMaxNoProgressPasses+1 — the EXACT pass
	// the raw no-progress counter would otherwise trip — and is answered there:
	// progress, and a clean full walk that ends the series. A raw-pass-count
	// bound would have given it up.
	clearAt := bootMaxNoProgressPasses + 1 // the grace-edge pass
	targets := []bootConvTarget{
		{name: "healthy-w", outcome: outcomeHealthy},
		{name: "late-arrival-w", outcome: outcomeTransientThenSucceed, transientClearsAtPass: clearAt},
	}
	obs := runBootConvergence(t, targets, 30, false)
	if obs.converged {
		t.Fatalf("C-105-1: a NEW target reached on a later pass must RESET the counter → converged_with_skips must NOT fire "+
			"(50K slow-convergence safety); it fired. givenUp=%v handlerCalls=%d logs:\n%s", obs.givenUp, obs.handlerCalls, obs.logText)
	}
	if obs.handlerCalls < clearAt {
		t.Fatalf("C-105-1: expected ≥%d passes (new target arrives at the grace-edge pass); got %d", clearAt, obs.handlerCalls)
	}
	write105Artifact(t, "c1051_new_target_resets.txt",
		fmt.Sprintf("late target (pass %d, the grace edge) answered → progress on the failing set; "+
			"converged_with_skips did NOT fire; handlerCalls=%d. Proves the bound is set-PROGRESS, not a raw pass count.\n", clearAt, obs.handlerCalls))
}

// ── C-105-2 (RED) — config-vars redrive after give-up RE-ARMS with fresh empty
// sets. After a boot converges-with-skips (deterministic failer given up), a
// config-vars redrive (new topology) must clear the engine-lived convergence
// state so the next boot re-attempts the failer with an empty series and a
// zeroed no-progress counter. Drives the REAL clearBootConvergenceState
// teardown on the singleton path used by enqueueBootReDrive; here we assert the
// engine-level teardown wired to config-vars redrive drops the state.
func TestC1052_ConfigVarsRedrive_ReArmsFreshState(t *testing.T) {
	engineLatchTestMu.Lock()
	defer engineLatchTestMu.Unlock()

	e := newTestEngine()
	key := prewarmScope{kind: scopeKindBoot}.key()

	// Simulate a converged series: the failer failed, the bound was reached.
	st := e.bootConvergenceStateForKey(key)
	failer := map[string]struct{}{"widget/krateo-system/det-failer-w": {}}
	none := map[string]struct{}{}
	for i := 0; i <= bootMaxNoProgressPasses; i++ {
		st.evaluatePass(failer, none, true)
	}
	if reEnq, _, _ := st.evaluatePass(failer, none, true); reEnq {
		t.Fatalf("C-105-2 setup: a converged series must not re-enqueue an unchanged failure")
	}

	// A config-vars redrive clears the state (the enqueueBootReDrive teardown
	// point — here exercised directly on this engine to keep the arm local).
	e.clearBootConvergenceState(key)

	// The NEXT access re-arms with a FRESH empty state (new nav topology gets a
	// genuine fresh attempt).
	st2 := e.bootConvergenceStateForKey(key)
	if st2 == st {
		t.Fatalf("C-105-2: config-vars redrive must TEAR DOWN the state (delete, not reuse) so a new instance is created; got the same pointer")
	}
	if st2.consecutiveNoProgressPasses != 0 || len(st2.failedEver) != 0 || len(st2.healed) != 0 {
		t.Fatalf("C-105-2: re-armed state must be EMPTY (fresh attempt): noProg=%d failedEver=%d healed=%d",
			st2.consecutiveNoProgressPasses, len(st2.failedEver), len(st2.healed))
	}
	// And the given-up failer is NOT carried forward: failing again on the fresh
	// state is a first failure in the new series → re-enqueue, no give-up.
	reEnq, givenUp, _ := st2.evaluatePass(failer, map[string]struct{}{"widget/krateo-system/healthy-w": {}}, true)
	if !reEnq || len(givenUp) != 0 {
		t.Fatalf("C-105-2: the FIRST pass after re-arm must re-enqueue (fresh attempt) and NOT give up; reEnq=%v givenUp=%v", reEnq, givenUp)
	}
	write105Artifact(t, "c1052_configvars_rearm.txt",
		"config-vars redrive tore down the converged state; the re-armed state is empty and re-attempts the previously-given-up target (no carry-forward).\n")
}

// ── C-105-3 / C-105-5 — the terminal (converged) pass returns NIL through the
// clean completion path (NOT an error-return that would divert to the
// scope_incomplete/AddRateLimited requeue door and re-open the loop). We assert
// at the engine level: on the converged pass the scope is FORGOTTEN (not
// AddRateLimited-requeued) and no scope_incomplete/scope_requeued log fires —
// i.e. the terminal path is byte-identical to a clean boot (nil→Forget), which
// in production reaches boot.complete + the already-fired first-nav latch. (The
// latch/readyz-backstop firing itself is on the untouched rePrewarmBootScoped
// path, covered by the FIX-F/F5 latch tests; this arm pins the #105 terminal
// contribution: converged ⇒ nil return ⇒ Forget, never an error-requeue.)
func TestC1053_ConvergedPass_NilReturn_ForgetNotRequeue(t *testing.T) {
	targets := []bootConvTarget{
		{name: "healthy-w", outcome: outcomeHealthy},
		{name: "det-failer-w", outcome: outcomeDeterministicFail},
	}
	obs := runBootConvergence(t, targets, 20, true)
	if !obs.converged {
		t.Fatalf("C-105-3 setup: expected convergence; logs:\n%s", obs.logText)
	}
	// The clean terminal path must NOT emit the error-requeue lines. If the
	// terminal pass had error-returned, processScope would emit
	// prewarm.engine.scope_incomplete + scope_requeued and AddRateLimited it —
	// re-opening the loop by the other door (the C-105-5 hazard).
	if strings.Contains(obs.logText, "prewarm.engine.scope_incomplete") {
		t.Fatalf("C-105-5: the converged terminal pass must NOT error-return (no scope_incomplete). It must return nil → boot.complete→Forget. logs:\n%s", obs.logText)
	}
	if strings.Contains(obs.logText, "prewarm.engine.scope_requeued") {
		t.Fatalf("C-105-5: the converged terminal pass must NOT AddRateLimited-requeue (no scope_requeued). logs:\n%s", obs.logText)
	}
	write105Artifact(t, "c1053_terminal_nil_return.txt",
		"converged terminal pass returned nil → Forget, no scope_incomplete/scope_requeued (C-105-5: never diverts to the error-requeue door).\n")
}

// ── #1858 — one rule for every pass kind, progress on the failing set ───────

func failOn(passes ...int) map[int]struct{} {
	m := make(map[int]struct{}, len(passes))
	for _, p := range passes {
		m[p] = struct{}{}
	}
	return m
}

func kindsOf(kinds ...prewarmScopeKind) string { return fmt.Sprint(kinds) }

// Two units that take turns failing (a on odd passes, b on even) never give a
// clean pass. Each unit's first failure and first answer is progress ONCE per
// series, so the re-walks stop: 5 passes. Mutant killed: counting every answer
// of a failing unit as progress (no `healed` memory) re-walks forever (cap).
func TestC1858_FlipFlopUnits_Bounded(t *testing.T) {
	targets := []bootConvTarget{
		{name: "healthy-w", outcome: outcomeHealthy},
		{name: "a-w", outcome: outcomeFailsOnPasses, failOn: failOn(1, 3, 5, 7, 9, 11, 13, 15, 17, 19, 21, 23, 25, 27, 29)},
		{name: "b-w", outcome: outcomeFailsOnPasses, failOn: failOn(2, 4, 6, 8, 10, 12, 14, 16, 18, 20, 22, 24, 26, 28, 30)},
	}
	obs := runBootConvergence(t, targets, 30, false)
	if obs.handlerCalls != 5 || obs.convergedLines != 1 {
		t.Fatalf("flip-flopping units must converge in 5 passes with 1 converged_with_skips; got %d passes, %d converged\nlogs:\n%s",
			obs.handlerCalls, obs.convergedLines, obs.logText)
	}
}

// After the series converged on one failer, a unit that fails for the FIRST time
// (a later trigger) gets the same retries as the first did: its trigger pass +
// bootMaxNoProgressPasses re-walks, and its own converged_with_skips. Mutant
// killed: not counting a first failure as progress (the new failer would get no
// re-walk at all).
func TestC1858_NewFailureAfterConvergence_GetsItsRetries(t *testing.T) {
	targets := []bootConvTarget{
		{name: "healthy-w", outcome: outcomeHealthy},
		{name: "det-failer-w", outcome: outcomeDeterministicFail},
		{name: "late-failer-w", outcome: outcomeFailsOnPasses, failOn: failOn(4, 5, 6, 7, 8, 9, 10)},
	}
	obs := runConvergence(t, targets, []prewarmScopeKind{scopeKindBoot, scopeKindGVRDiscovered}, 30)
	want := kindsOf(scopeKindBoot, scopeKindBoot, scopeKindBoot, scopeKindGVRDiscovered, scopeKindBoot, scopeKindBoot)
	if got := fmt.Sprint(obs.kinds); got != want || obs.convergedLines != 2 {
		t.Fatalf("pass sequence: want %s with 2 converged_with_skips; got %s with %d\nlogs:\n%s", want, got, obs.convergedLines, obs.logText)
	}
}

// A clean FULL walk (a gvr-discovered pass on which the failer is answered)
// ends the series: when the unit fails again on the next trigger it is a new
// series with its full retries. Mutant killed: never ending the series on a
// clean full walk (the recurrence would get one re-walk fewer: 6 passes).
func TestC1858_CleanFullWalk_EndsTheSeries(t *testing.T) {
	targets := []bootConvTarget{
		{name: "healthy-w", outcome: outcomeHealthy},
		{name: "flaky-w", outcome: outcomeFailsOnPasses, failOn: failOn(1, 2, 3, 5, 6, 7, 8, 9, 10)},
	}
	obs := runConvergence(t, targets, []prewarmScopeKind{scopeKindBoot, scopeKindGVRDiscovered, scopeKindGVRDiscovered}, 30)
	want := kindsOf(scopeKindBoot, scopeKindBoot, scopeKindBoot, scopeKindGVRDiscovered,
		scopeKindGVRDiscovered, scopeKindBoot, scopeKindBoot)
	if got := fmt.Sprint(obs.kinds); got != want || obs.convergedLines != 2 {
		t.Fatalf("pass sequence: want %s with 2 converged_with_skips; got %s with %d\nlogs:\n%s", want, got, obs.convergedLines, obs.logText)
	}
}

// A keep-warm pass never ends the series, clean or not: keep-warm visits only
// some cohorts, so "no failure" there says nothing about the units it did not
// visit. Driven on evaluatePass directly, because in both harnesses a keep-warm
// pass visits no unit (no identity is ranked). Mutants killed: ending the series
// on ANY clean pass (the recurrence would restart with its full retries), and
// installing the series on the boot scope only (B3 and the epoch arm).
func TestC1858_KeepwarmPass_DoesNotEndTheSeries(t *testing.T) {
	set := func(us ...string) map[string]struct{} {
		m := map[string]struct{}{}
		for _, u := range us {
			m[u] = struct{}{}
		}
		return m
	}
	type step struct {
		failed, answered map[string]struct{}
		full             bool
		wantRe           bool
		wantGivenUp      int
	}
	cases := map[string][]step{
		// The keep-warm pass ANSWERS the failer: healed once (one more re-walk on
		// the recurrence), not a new series (which would give two).
		"keep-warm answers the failer": {
			{set("f"), set(), true, true, 0},
			{set("f"), set(), true, true, 0},
			{set("f"), set(), true, false, 1},
			{set(), set("f", "h"), false, false, 0},
			{set("f"), set("h"), true, true, 0},
			{set("f"), set("h"), true, false, 1},
		},
		// The keep-warm pass visits nothing: the converged series goes on, so the
		// recurrence gets no re-walk and no second converged_with_skips.
		"keep-warm visits nothing": {
			{set("f"), set(), true, true, 0},
			{set("f"), set(), true, true, 0},
			{set("f"), set(), true, false, 1},
			{set(), set(), false, false, 0},
			{set("f"), set("h"), true, false, 0},
		},
	}
	for name, steps := range cases {
		st := newBootConvergenceState(nil)
		for i, s := range steps {
			re, gu, _ := st.evaluatePass(s.failed, s.answered, s.full)
			if re != s.wantRe || len(gu) != s.wantGivenUp {
				t.Fatalf("%s, pass %d: reEnqueue=%v givenUp=%v; want reEnqueue=%v and %d given up",
					name, i+1, re, gu, s.wantRe, s.wantGivenUp)
			}
		}
	}
}

// Review F2: the pass-mode mapping at the tail (prewarm_engine_boot.go,
// evaluatePass(..., mode != seedModeKeepwarm)) through the REAL engine. A
// deterministic failer converges; a keep-warm tick that visits no failing unit
// follows; then a gvr-discovered pass fails the unit again. The keep-warm tick
// must not end the series, so the gvr pass queues NO boot re-walk and no second
// converged_with_skips. Mutant killed (M12b): passing fullWalk=true for every
// mode (the keep-warm tick ends the series; the gvr pass starts a new one and
// re-walks twice more).
func TestC1858_EngineKeepwarmTick_DoesNotEndTheSeries(t *testing.T) {
	targets := []bootConvTarget{
		{name: "healthy-w", outcome: outcomeHealthy},
		{name: "det-failer-w", outcome: outcomeDeterministicFail},
	}
	obs := runConvergence(t, targets, []prewarmScopeKind{scopeKindBoot, scopeKindKeepwarm, scopeKindGVRDiscovered}, 30)
	want := kindsOf(scopeKindBoot, scopeKindBoot, scopeKindBoot, scopeKindKeepwarm, scopeKindGVRDiscovered)
	if got := fmt.Sprint(obs.kinds); got != want || obs.convergedLines != 1 {
		t.Fatalf("pass sequence: want %s with 1 converged_with_skips; got %s with %d\nlogs:\n%s", want, got, obs.convergedLines, obs.logText)
	}
}
