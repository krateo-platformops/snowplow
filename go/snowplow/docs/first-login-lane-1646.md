# First-login lane and single-flight join (#1646)

Owner ruling of 2026-11-29: a brand-new identity's first page is built by a
first-login lane, and a /call for a cell that is already being built joins that
build instead of resolving it again.

## Why

Paid bench run 33: first visits of new users were 43% cold (dashboard 56%), warm
visits 0%. The same 11 widgets were cold for 470 of 470 new users. The learned-class
seed that should have built them ran on the engine's one prewarm worker,
coalesced, parked behind every in-flight customer call (`yield_total` 42 to
39,356), and walked about 1,000 resident units before seeding anything: one pass
per about 55 s while a new class arrived every about 34 s. The clientconfig
Secret precedes the first /call by about 0.5 s.

## What runs

1. **Trigger.** `syncLearnedFromSecrets` registers a class from a clientconfig
   Secret. `cache.RegisterFirstLoginHook` callbacks fire for every class that call
   creates, before the plain class hooks. A class that appears from live traffic
   does not fire it. A re-login (a new Secret ResourceVersion) is a new
   registration in the existing registry (detach and re-attach), so it fires too;
   the lane's liveness skip makes that near free for live cells.
2. **Readiness guard.** The lane takes a login only when `cache.IsPhase1Done()`.
   Classes the Secrets informer registers while the pod boots stay with the boot seed.
3. **Landing set** (`landingUnits`). From the nav harvest, no enumeration: the
   first nav root the walk visited, `Branch` 0 (the root widget, the shell) and
   `Branch` 1 (the subtree of its first walked child, the first route in the root's
   own order), in `NavOrder`. `navWidgetEntry.Branch` is stamped at harvest time by
   the walk: 0 root, k the k-th walked child of the root, -1 outside a root descent
   (the deep-page drain). No widget list, page, kind or depth literal.
4. **Lane** (`first_login_lane.go`). Bounded, separate from the engine worker.
   Admission is the memory side of the learned-class bound (`learnedMemoryInputs`):
   units already in the lane plus the job's units must fit the L1 byte and entry
   headroom and the adaptive admission ceiling. Width is min(GOMAXPROCS, ceiling /
   per-unit estimate), floor 1. Every unit passes `enterSeedUnit`. Each unit is
   built with the engine's own reseed primitive in `seedModeRBACShift` (liveness
   skip, terminal-Put guard). No new env knob.
5. **No customer yield.** The lane does not park on in-flight customer calls: it
   is anticipatory customer work (the call arrives about 0.5 s later), and the
   parking was the defect. Other customers are protected by the bounds above.
6. **Release.** A job refused at admission, cut, or with a failed unit is handed
   to the engine: ownership cleared, class re-merged into the pending set, the
   engine's class-seed scope enqueued. Nothing is lost. A COMPLETED class is
   released the same way: the landing set is built, and the engine's class-seed
   scope seeds the rest of the class (the cells outside the landing set), skipping
   the landing cells by the rbac-shift liveness rule.
7. **Engine dedup.** While the lane works on a class, `rePrewarmLearnedClasses`
   drops it from the pending set it drains, before the resident enumeration.
8. **Single flight** (`build_flight.go`). One registry keyed by L1 key. Leaders:
   the seed primitives (registered after the memory admission, before the resolve)
   and a /call that missed and is about to resolve (`widgets.go`, `restactions.go`).
   A /call joins before its L1 lookup: it waits for the in-flight build of its own
   key (bound to its own ctx), then runs the unchanged lookup and is served by the
   ordinary hit path. A /call leader ends its flight where it knows whether the
   cell was stored (a resolve error, or the end of the Put-gate chain), not at
   handler exit. A seed that finds a build in flight waits, then re-applies its
   mode's own `seedSkipDecision` (gvr-discovered never skips, keepwarm skips by
   age, boot and rbac-shift skip a live cell). It never receives anything from the build. A failed or
   cancelled build wakes the joiners; they resolve for themselves once. Demand
   revalidations, ineligible keys (#95) and nested loopback re-entries (the guard
   headers) never join and never lead.

## Metrics (`/debug/vars`, no identity, no key)

`snowplow_first_login_lane_{enqueued,started,completed,handed_back,rejected,no_units,units}_total`,
`_running`, `_queue_depth`, `_secret_to_complete_seconds` (histogram: buckets,
count, sum_sec); `snowplow_build_inflight`, `snowplow_build_join_{waiting,total,fell_through_total,cancelled_total}`,
`snowplow_build_join_wait_seconds`.

Reading them: `rejected_total` and `handed_back_total` rising means the lane's
admission is binding and the engine is carrying classes again. `no_units_total`
means no landing set was harvested yet. `join_fell_through_total` is joiners whose
lookup after the wait still missed (the build failed or its cell was declined).

## Known risk

If the shell widgets are reached from a branch other than the first, the landing
set misses them; `X-Snowplow-Serve-Cause` on first visits shows it. The remedy
would be a harvest-derived rule, not a list.

## Measurement (not yet run)

Scheduling change: paired throughput before PASS. Paired paid bench, run-33 shape,
A = main, B = this branch. Deciding figures: first-visit cold share by cause
(`X-Snowplow-Serve-Cause`, #1645) on the landing widgets; first-navigation p95;
paired throughput (B not below A beyond the pair's noise). See the plan comment on
#1646.
