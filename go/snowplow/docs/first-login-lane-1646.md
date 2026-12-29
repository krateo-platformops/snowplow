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
3. **Landing set** (`landing_set.go`), declared by the portal; spec:
   frontend#839. Landing set = the SHELL plus the HOME PAGE, both read from the
   declared tree the walk harvested
   (`navWidgetEntry.Children`: every declared child the walk saw below a widget,
   recorded for each recursed child whether or not it had already been visited, so
   the declared tree is a DAG; the walk also records the nav roots it entered, INIT
   first).
   - **Shell.** INIT's widget (the Layout) and its declared subtree: whatever
     the Layout lists in `resourcesRefs`, which includes the sider, the sidebar
     nav, the header-context widget (Layout `widgetData.headerContext` names it;
     listing it in `resourcesRefs` puts it in the declared tree) and that
     widget's own subtree. A widget that declares nav items
     is a leaf of the shell: its refs are the routes' pages. "Declares nav items"
     is decided from the widget's RESOLVED output (`status.widgetData.items[]` with
     a `path`), which the walk already produces and records on the harvested entry
     (`navWidgetEntry.DeclaresNav`): the portal's nav stores `items: []` and fills
     it by `widgetDataTemplate`, so the stored spec cannot say it.
   - **RESTAction children (#1850).** A declared child is classified by the
     handler that serves its /call path (`templatesv1.RouteKey`, the routing the
     /call dispatcher applies). A child the RESTAction handler serves (a form's
     option source, for example) is not a widget: the walk records it as a known
     leaf of the declared tree (`navWidgetEntry.RESTAction`, read through
     `declaredSnapshot`; never in the widget harvest the seed loops drain) and
     does not resolve it, and the lane builds it through the RESTAction seed under
     the class's identity, at the pagination its path carries: the cell the
     RESTAction handler serves the browser's call from. Before #1850 the walk
     resolved it as a widget, which failed on every walk, so every page listing
     one had an unknown boundary and the lane handed every class back.
   - **Home page.** The nav widget is resolved under the class's identity and
     `landingOf` (one function, the frontend's rule verbatim from the
     `items[].home` schema description) picks the item: candidates are items with
     `path` and not `linkOnly`, stable-sorted by `order` (missing = 100); allowed
     is the frontend's `isNavEntryAllowed` (no `resourceRefId`; or the ref is
     present in the resolved `resourcesRefs`; or the ref failed; or nothing was
     checked or denied at all); the result is the first allowed item with
     `home: true`, else the first allowed candidate, and if no route item is
     allowed, the first route item (the browser keeps `routes[0]`; the schema line
     of frontend#839, `items[].home`), else no home page. The
     item's ref names the page root; the page root and its declared subtree are
     built.
   - **Absent fields.** A portal without `home` (for example 1.8.238) has no
     marked item, so the rule's own fallback applies: the first allowed
     candidate. That is the rule, not a guess. The shell is built as declared in
     either shape. An item with no `resourceRefId` has no declared page to build
     (the frontend derives such an endpoint from a naming convention, which is a
     name this code does not read): the lane builds the shell only
     (`home_unresolved_total`) and the engine seeds the rest.
   - **Every parent is kept.** A widget shared by two pages (the walk visits it
     once, under the first) hangs under both, so each page's subtree is complete
     whichever page the walk met it under first.
   - **An unknown boundary is not "no".** `navWidgetEntry.NavKnown` says whether
     the walk ever resolved the widget. A widget it never resolved (a failed
     resolve, or a declined-external replay that descended without one) has an
     UNKNOWN nav boundary. The lane does not read it as "not a nav" and expand into
     what may be the whole tree of pages: the shell stops at that widget, the lane
     builds what is known, counts it (`nav_boundary_unknown_total`) and hands the
     class back to the engine. The alternative, deciding it from the lane's own
     resolve of the widget under the class identity, was not chosen: the harvest
     holds no children below a widget whose walk resolve failed, so a later
     successful resolve could not supply the subtree to build; handing back to the
     engine, which re-walks, is the clearer way to complete it.
   - **No names.** No route, page, widget or kind literal: only the field names
     the frontend schemas declare. One extra resolve of the nav widget per class
     is the price of resolving it under the class's own identity.
4. **Lane** (`first_login_lane.go`). Bounded, separate from the engine worker.
   Admission (`laneStoreRoom`): units already in the lane plus the job's reservation (the shell plus the largest page below a nav widget, known before the class's own home page is) must fit the
   L1 store's byte and entry bounds, however full it is, and the adaptive admission
   ceiling. A full store takes a landing page in place of its oldest cells, as it
   takes a customer's Put (#1907). The reservation counts page cells only, not the
   lists their builds store nor what other people write meanwhile. What the engine prepares on its own account still
   needs free room (`learnedMemoryInputs`), so on a full store the rest of a new
   class is built when it is asked for. Width is min(GOMAXPROCS, ceiling /
   per-unit estimate), floor 1: since #1849 it bounds the lane's units in flight,
   lane-wide, whichever classes they belong to (and the classes worked on at
   once). A job builds its class's units concurrently in those slots
   (`first_login_lane_units.go`): the shell's first, the nav-declaring widgets at
   their head, then the home page's as soon as the Nav is known; the Nav is built
   once per job and always dispatched first. Slots are first come, first served
   (a freed slot goes to the oldest waiter), and every resolve the lane starts
   holds one, the Nav's fallback direct resolve included. Every unit passes
   `enterSeedUnit`. Each unit is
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
   age, boot and rbac-shift skip a live cell). It never receives anything from the build. It
   stops waiting when the build sends a call whose answer it can't share (`build_flight.go`,
   "WHO STOPS WAITING"), and resolves for itself. A failed or
   cancelled build wakes the joiners; they resolve for themselves once. Demand
   revalidations, ineligible keys (#95) and nested loopback re-entries (the guard
   headers) never join and never lead.

## Metrics (`/debug/vars`, no identity, no key)

`snowplow_first_login_lane_{enqueued,started,completed,handed_back,rejected,no_units,units}_total`,
`home_unresolved_total`, `nav_boundary_unknown_total`, `_running`, `_queue_depth`, `_secret_to_complete_seconds` (histogram: buckets,
count, sum_sec); `snowplow_build_inflight`, `snowplow_build_join_{waiting,total,fell_through_total,cancelled_total}`,
`snowplow_build_join_wait_seconds`.

Reading them: `rejected_total` rising means the sign-ins under way together exceed
the store's size or the process is short of memory (a full store alone refuses
nobody, #1907); `handed_back_total` rising means the engine is carrying classes again. `no_units_total`
means no landing set was harvested yet. `join_fell_through_total` is joiners whose
lookup after the wait still missed (the build failed or its cell was declined).

## Tests on the real portal

`testdata/portal_d3a3ef22` holds fixtures rendered from krateo-platformops/portal
at d3a3ef222c6811c66cfbab1e52921489bc357bac (`helm template`): layout.app-shell,
menu.sidebar-nav, restaction.sidebar-nav, flex.sider-content, flex.header-context,
tenant-chip, project-select, the shell's brand and theme widgets, and the widgets
of the dashboard and blueprints page charts. `landing_set_portal_1646_test.go`
emulates the walk from those CRs through the production harvester primitives (the
Menu's items and refs come from the portal's own widgetDataTemplate and
resourcesRefsTemplate over the portal's own RESTAction filter, evaluated with the
production jq engine) and asserts the landing set equals the shell plus the home
page's subtree and not the other pages. The frontend#839 shape (`headerContext`,
`items[].home`) has no portal render yet: it is the same render plus those two
fields.

## Claims (#1718)

A lane job registers every landing key as a CLAIM in the same single-flight registry
(`build_flight.go`) before it builds anything: the shell's keys first (the Nav is among them,
built as an ordinary claimed unit and read back from its cell), then the home page's keys once
the Nav is known. A claim is unstarted until the unit is past the RBAC-snapshot wait and the
seed admission gate and begins to resolve.

- A /call for an UNSTARTED claim takes it over (promotion): it builds the key itself and ends the
  claim; the lane's unit finds it promoted and skips. A /call for a STARTED claim waits for it to
  end and reads the cell. Nobody resolves a claimed key twice, and nobody waits behind an
  unrelated unit.
- Waiting is bounded only by the claim's own end. It never waits on a parked lane: every park of
  a unit (RBAC snapshot, admission gate, an earlier unit) happens while its claim is unstarted,
  so a /call promotes it instead. The seed skip decision is asked once more past the gate, so a
  unit that parked while a customer built its key does not rebuild it.
- Every exit of a job ends every claim it still holds (`defer releaseAll`); a started claim ends
  with its resolve (deferred); a promoted claim ends with the request that took it, hit or not.
- The claimed key is minted by `seedWidgetKey`, the derivation the unit's own build uses (walk
  pagination, inline extras, class identity), so it is the key the unit's Put and the customer's
  /call use.
- Counters: `snowplow_first_login_lane` (tagged family, /debug/vars and OTLP `stat` label) and the
  `snowplow_first_login_lane_*` scalars; see `docs/architecture/observability.md`.

Known limits: claims are registered when a worker takes the job, not at enqueue (a class queued
behind a full lane has none yet); the home page's keys exist only once the Nav is known, so a /call
for a home-page widget before that finds no claim; the claim step waits for a complete RBAC
snapshot (as every unit does before it mints a key).

## Known risk

The landing set is only as complete as the declared tree: a portal whose Layout
does not list a shell widget in `resourcesRefs`, or a home page chosen by a
convention instead of a `resourceRefId`, is left to the engine.
`X-Snowplow-Serve-Cause` on first visits shows it.

## Measurement (not yet run)

Scheduling change: paired throughput before PASS. Paired paid bench, run-33 shape,
A = main, B = this branch. Deciding figures: first-visit cold share by cause
(`X-Snowplow-Serve-Cause`, #1645) on the landing widgets; first-navigation p95;
paired throughput (B not below A beyond the pair's noise). See the plan comment on
#1646.
