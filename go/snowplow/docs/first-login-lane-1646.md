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
   does not fire it. A re-login (another certificate in the Secret, or another
   `authn.krateo.io/` annotation) is a new registration in the existing registry (detach
   and re-attach), so it fires too; the lane's liveness skip makes that near free for live
   cells. A Secret that is written anew and says the same about the sign-in (a label, an
   owner, somebody else's annotation) fires nothing and ends nothing.
2. **Readiness guard.** The lane takes a login only when `cache.IsPhase1Done()`.
   Classes the Secrets informer registers while the pod boots stay with the boot seed.
3. **Landing set** (`first_login_lane_follow.go`, `landing_set.go`): the frame, and from
   there what the person's own resolved answers name, as a browser asks for it.
   - **The frame** is INIT's widget (the Layout): the first nav root the walk entered.
   - **What is next.** A widget's answer names a part when its ref
     (`status.resourcesRefs.items[]`) is allowed and a `GET`, and the ref's id occurs as a
     value somewhere in the answer's `status.widgetData`. A ref that `widgetData` doesn't
     name is a state or a branch that isn't shown: it is left to the background
     preparation. The path says which part (`templatesv1.RouteKey`: a widget, or a
     RESTAction such as a form's option source, #1850) and at which `page` and `perPage`.
   - **Where the answer comes from.** The unit's own build, whether or not it could be
     stored; else the cell (it was there already, or the person's own request took the key
     over: then that build is waited for); else one resolve in a lane slot. A failed unit
     names nothing.
   - **A menu is a leaf, except for the home page.** An answer that declares nav items
     (`status.widgetData.items[]` with a `path`) is a menu. `landingOf` (one function, the
     frontend's rule verbatim from the `items[].home` schema description, frontend#839)
     picks the page that `/` opens: candidates are items with `path` and not `linkOnly`,
     stable-sorted by `order` (missing = 100); allowed is the frontend's
     `isNavEntryAllowed` (no `resourceRefId`; or the ref is present in the resolved
     `resourcesRefs`; or the ref failed; or nothing was checked or denied at all); the
     result is the first allowed item with `home: true`, else the first allowed candidate,
     and if no route item is allowed, the first route item (the browser keeps `routes[0]`),
     else no home page.
   - **Absent fields.** A portal without `home` (for example 1.8.238) has no marked item,
     so the rule's own fallback applies: the first allowed candidate. An item with no
     `resourceRefId` has no declared page to build (the frontend derives such an endpoint
     from a naming convention, which is a name this code does not read): the lane builds
     the frame only (`home_unresolved_total`) and the engine seeds the rest.
   - **No names.** No route, page, widget or kind literal: only the field names the
     frontend schemas declare.
   - **The declared tree** the walk harvested (`navWidgetEntry.Children`: every declared
     child, under every parent) only bounds what admission reserves, before anything of
     the person is resolved: the frame's subtree plus the largest page below a menu
     (`landingReserve`). When the walk never resolved a widget of the frame, what is below
     it is not in the figure (`nav_boundary_unknown_total`).
4. **Lane** (`first_login_lane.go`). Bounded, separate from the engine worker.
   Admission (`laneStoreRoom`): units already in the lane plus the job's reservation (the shell plus the largest page below a nav widget, known before the class's own home page is) must fit the
   L1 store's byte and entry bounds, however full it is, and the adaptive admission
   ceiling. A full store takes a landing page in place of its oldest cells, as it
   takes a customer's Put (#1907). The reservation counts the page cells and the answers of RESTActions
   that the job keeps for them (`laneSources`: the different ones that these widgets read), each at the store's mean entry size; not the
   lists their builds store nor what other people write meanwhile. What the engine prepares on its own account still
   needs free room (`learnedMemoryInputs`), so on a full store the rest for a
   person with new rights, the parts that the first page doesn't show, is not prepared ahead: it is built
   when somebody asks for it. Width is min(GOMAXPROCS, ceiling /
   per-unit estimate), floor 1: since #1849 it bounds the lane's units in flight,
   lane-wide, whichever classes they belong to. It doesn't bound the people: every
   admitted class is worked on from its sign-in on. A job asks for one slot at a time
   and a freed slot goes to the oldest waiter, so the slots go round. Units
   that have a slot build concurrently (`first_login_lane_units.go`); each is built once
   per job, however many answers name it, and every resolve the lane starts holds a
   slot, the resolve of a widget whose build left no answer included. Every unit passes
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
means no landing set was harvested yet. `_queue_depth` is units waiting for a slot. `join_fell_through_total` is joiners whose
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

A lane job registers a landing key as a CLAIM in the same single-flight registry
(`build_flight.go`) as soon as an answer of the person names the unit, before the unit asks for
a slot; the frame's key as soon as the job starts. A claim is unstarted until the unit is past the
RBAC-snapshot wait and the seed admission gate and begins to resolve.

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

Known limits: a key exists only once the answer above it is there, so a /call that is ahead of the
lane finds no claim and leads its own build, which the lane then waits for; the claim step waits
for a complete RBAC snapshot (as every unit does before it mints a key).

## One computation per person

The parts of a first page read the same few RESTActions. While the lane works on a person, each
RESTAction's answer is computed once for them (`internal/cache/first_login_share.go`,
`internal/resolvers/widgets/apiref/first_login_share.go`): the first part that needs it computes
it, a part that comes meanwhile waits, a later one takes it. It ends with the job. There is no
timer and no size limit.

- **Who takes part.** The lane's own units, and the person's own `GET /call` of a widget. Not a call
  with a delegated token, a dry run, an export, `POST /call/read`, the renewal of an answer known to
  be old, a request that a resolve sends back to snowplow, or one whose `Cache-Control` says
  anything but `max-stale` or `stale-if-error` (or that has a `Pragma`): those compute for themselves.
- **For whom.** One user name with one set of groups. The key holds both, their rights at that
  moment, the RESTAction with the version that was read, the values handed to it and the page.
  A page behind a cursor stays out.
- **What is not passed on.** Data of a third party; anything read with the token of who asks; anything
  read from a Secret; a RESTAction that writes; an answer in which a nested widget shows who asks; a
  failed, cut or uncertain computation; one built from an answer known to be old; one whose inputs
  or whose person's rights changed while it was computed; one that depends on the widget that asked
  (next point). Each has a counter
  (`snowplow_first_login_lane`, `shared_refused_*_total`). A kept answer is checked again at every
  use, and is gone once something it was built from has changed. The first five stay out for the
  whole job; after the others, the next one who comes computes for others again.
- **A RESTAction that leads back to the widget that reads it.** Such a nested resolve stops and gives
  the stored object, so the answer depends on who asks. An answer in which something above the
  computation stopped a nested resolve is not passed on, and a kept one is not taken by a widget
  that was resolved inside it. Every widget gets the answer that it would have computed alone.
- **Waiting.** It ends with the computation, or with the waiting request. When the one who computes is
  cut, one of those who wait takes over. When the computation asks a third party or sends the
  person's token, everybody stops waiting at once. A resolve inside another one neither waits nor takes,
  so nobody waits in a ring. `shared_waited_total` and `shared_wait_ms_total` say how often and how long.
- **When memory is short**, a part of the lane queues for it (the nested resolve, the filling of a list), and
  a person's own request never does. So a person's request doesn't wait for a computation that queues: the
  first one that comes, or that waits already, computes in its place, and everybody else waits for that one,
  the lane's other parts included. With ten requests waiting, one computes and nine get its answer. Without a
  request of the person the lane's parts go on waiting, since they would queue as well. The part that queued
  finishes its own work when its turn comes, so that source is computed twice.
- **A sign-out** ends it at once, also when the person has made calls of their own: nothing is kept or
  taken any more. So does a new sign-in of the same person while the job runs. A Secret written anew for the
  same sign-in doesn't (point 1 of "What runs").
- **Cost.** What a sign-in needs is read from the widgets in memory without a copy of them, and not at all for
  a person whom the lane works on already. A change in the cluster asks nothing of the kept answers, however many jobs are open: each
  use checks the inputs of its own answer. An answer that is out of date keeps its memory until it is
  asked for or the job ends.
- **Limits.** Only what widgets read through `apiRef`. A request for a part that the lane is building itself waits
  for that build, also while it queues for memory, as it did before. A direct `/call` of a RESTAction computes for
  itself. After the job, what isn't stored is computed anew. The reservation doesn't hold what the
  person's own requests for other pages compute meanwhile. Who computes never waits for another
  part, so the wait ends.

## Known risk

The landing set is only as complete as the answers: a part whose id isn't in `widgetData`,
a frame that doesn't list a widget in `resourcesRefs`, or a home page chosen by a convention
instead of a `resourceRefId`, is left to the engine or to the person's own request.
`X-Snowplow-Serve-Cause` on first visits shows it. A part behind a click whose id is in
`widgetData` (the other tabs of a tab list) is built although the first page doesn't show it.

## Measurement (not yet run)

Scheduling change: paired throughput before PASS. Paired paid bench, run-33 shape,
A = main, B = this branch. Deciding figures: first-visit cold share by cause
(`X-Snowplow-Serve-Cause`, #1645) on the landing widgets; first-navigation p95;
paired throughput (B not below A beyond the pair's noise). See the plan comment on
#1646.
