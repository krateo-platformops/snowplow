#!/usr/bin/env bash
# #606 — production-scale bench (1000 users x 50K compositions) on a
# TEMPORARY dedicated GKE cluster, torn down afterwards. NEVER on krateo-057.
#
# Creating the cluster spends cloud money and needs Diego's explicit go PER RUN:
#   BENCH_606_GO=<YYYYMMDD>-<RUN_NAME>   (today's UTC date + this run's name)
# A go from a previous day, or for a different run name, refuses to start.
#
# Teardown layers (any one deletes the cluster):
#   1. `trap teardown EXIT` below (+ INT/TERM/HUP → exit → EXIT trap);
#   2. the in-cluster ttl-self-destruct CronJob applied by `gke-up`, which proves
#      on every run that the CronJob's identity (the bench node SA) may delete
#      snowplow-bench-* clusters and no other (GKE API calls on two non-existent
#      names from a Job of its own pod spec, $OUT/ttl-proof.json; run 26h):
#      a run whose CronJob is not applied or not proven stops (#1383);
#   3. `python -m bench.gke gke-reap --yes` (first step of every run; also by hand;
#      each delete verified by its describe's NotFound);
#   4. the ttl-expires label, which 2 and 3 read.
# What each cluster leaves in GCE (owner, 2026-12-17): after gke-down, on every exit path, the
# end-of-run sweep (bench/sweep.py --run) deletes what is left of THIS cluster (its load balancers'
# firewall rules, forwarding rules, target pools, backend services, health checks and addresses, its
# nodes, its PVC disks), verifies by listing again, and the run's kubeconfig goes; a leftover or a
# list that did not answer is SWEEP FAILED and a non-zero exit. The start of `up` sweeps the
# leftovers of every expired bench run (bench/sweep.py --expired: a cluster its TTL CronJob deleted).
#
# What GKE does to the cluster during the run (#1422): gke-up adds a maintenance
# exclusion over the cluster's TTL window (scope no_upgrades), reads it back and
# stops the run when the cluster does not hold it ($OUT/maintenance-exclusion.json),
# so no control-plane or node upgrade starts mid-run. Control-plane resizes and
# repairs ignore maintenance policies (run 26i: RESIZE_CLUSTER, at different times
# per arm): collect records the cluster's operations ($OUT/cluster-operations.json)
# and evaluate marks every measured phase one overlapped. The owner's ruling of
# 2026-11-16 ("warm up until settled, then measure"): before the measured reboot
# the settle step drives the arm's real load until GKE's control plane has settled
# (bench/clusterops.py settle, $OUT/settle.json), within a deadline derived from
# the operations GKE ran on bench clusters (bench/gke_operations_evidence.json);
# an arm not settled by then is INVALID by environment and is not measured, and
# an operation that still overlaps the measure makes the arm INVALID by
# environment (evaluate), so its pair is INVALID too.
#
# A paid run is not finished until its evidence is safe (#1194, bench/evidence.py):
# OUT defaults to the durable run directory, and before gke-down the teardown
# publishes the whole of OUT to its own evidence directory and verifies it, then
# once more after gke-down for teardown.json and the end of run.log. A publish
# that fails is logged as EVIDENCE NOT SAFE and the run exits non-zero; it never
# holds gke-down, and OUT keeps what it could not copy.
#
# BENCH_606_DRY_RUN=1 prints every command and runs none (no cloud calls);
# BENCH_606_FAIL_AT=<step> makes that step fail — the teardown test uses both.
#
# Kube context: the AMBIENT kubeconfig / current-context is never read. The
# cluster lifecycle goes through `python -m bench.gke` (GKE by project + name,
# no kube context, its own name/label guards). Every in-cluster step uses this
# run's DEDICATED kubeconfig ($KCFG, written by get-credentials and holding
# only the bench cluster) and its context ($KCTX), exported below as
# KUBECONFIG and BENCH_GKE_CONTEXT, so the harness's context guard pins to the
# bench cluster — never to the operator's context, never to 057.
set -Eeuo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$HERE"

DRY="${BENCH_606_DRY_RUN:-0}"
FAIL_AT="${BENCH_606_FAIL_AT:-}"
RUN_NAME="${RUN_NAME:?set RUN_NAME=snowplow-bench-<mmdd-hhmm>}"
case "$RUN_NAME" in
  snowplow-bench-*) ;;
  *) echo "RUN_NAME must start with snowplow-bench-" >&2; exit 2 ;;
esac
PROJECT="${PROJECT:-operations-dev-krateo-io}"
ZONE="${ZONE:-europe-west4-a}"      # every node's zone
# A ZONE, never a region: REGION is derived from it below, and a region here
# would put the nodes in "europe-west4" and the control plane in "europe" (#899
# F2). The same pattern as bench/gke.py ZONE_PATTERN; refused before anything.
if ! [[ "$ZONE" =~ ^[a-z]+-[a-z]+[0-9]+-[a-z]$ ]]; then
  echo "ZONE must be a zone (e.g. europe-west4-a), got '$ZONE': every node goes in it and the control plane in its region" >&2
  exit 2
fi
# The control plane is REGIONAL (3 replicas; run 16 attempt 2 lost B's zonal
# one for 5+ minutes): gcloud and the kube context name the region.
REGION="${ZONE%-*}"
# The cluster's TTL (the self-destruct CronJob and gke-reap read it), in
# hours. Unset (the default): DERIVED from the plan itself, its worst case +
# the margin rounded up to the hour (see the budget below), so the bound
# follows the plan's terms with no number to re-tune. Set by hand: it must fit
# that same plan, or the run is refused before any cloud call, with the
# numbers; a hand-set TTL is never raised.
TTL_HOURS="${TTL_HOURS:-}"
INSTALLER_CHART="${INSTALLER_CHART:-oci://ghcr.io/krateo-platformops/charts/installer}"
# Installer source: ONLY the published OCI chart (INSTALLER_VERSION).
# Local-chart mode cannot work for this installer (run 4): its self-CD pulls
# its own chart from the registry at .Chart.Version (self-bootstrap.yaml:215;
# the cdc SA and CR version derive from it too: self-bootstrap.yaml:71-72,
# ordered-teardown.yaml:30), so a locally stamped version never converges.
if [[ -n "${INSTALLER_GIT_REF:-}" || -n "${INSTALLER_CHART_DIR:-}" ]]; then
  echo "refusing: local-chart installs cannot work for this installer (self-bootstrap.yaml:215 pulls its own chart at .Chart.Version from the registry). Release it and set INSTALLER_VERSION." >&2
  exit 2
fi
INSTALLER_VERSION="${INSTALLER_VERSION:?set INSTALLER_VERSION (read the live 057 helm release, or the released version under test; do not copy it from notes)}"
# VERIFY483=1: the registry preflight also requires the #483 pins, and the
# verify483 step runs after the platform step.
VERIFY483="${VERIFY483:-0}"
SNOWPLOW_TAG="${SNOWPLOW_TAG:?set SNOWPLOW_TAG (the image under test)}"
# The registry digest of SNOWPLOW_TAG. After the reboot and BEFORE any load,
# every live snowplow pod's status.containerStatuses[].imageID must carry
# exactly this digest, or the run is VOID (aborted, torn down). Read it from
# the registry for the tag under test; never copy it from notes.
EXPECTED_IMAGE_DIGEST="${EXPECTED_IMAGE_DIGEST:?set EXPECTED_IMAGE_DIGEST=sha256:<64 hex> (the registry digest of SNOWPLOW_TAG)}"
if [[ ! "$EXPECTED_IMAGE_DIGEST" =~ ^sha256:[0-9a-f]{64}$ ]]; then
  echo "refusing: EXPECTED_IMAGE_DIGEST must be sha256:<64 lowercase hex>, got '${EXPECTED_IMAGE_DIGEST}'" >&2
  exit 2
fi
# #1656: a CANDIDATE arm (bench/candidate.py): the image was BUILT for this run from the verified commit into the run's private
# registry (tag = the full commit SHA, digest = the build's). It arrives whole (registry, repository, PRs, commit, digest) or not
# at all; the declaration is checked here (the dry pass too), its live facts by the kit's conditions and the build's read-back.
SNOWPLOW_IMAGE_REGISTRY="${SNOWPLOW_IMAGE_REGISTRY:-}"
SNOWPLOW_IMAGE_REPOSITORY="${SNOWPLOW_IMAGE_REPOSITORY:-}"
CANDIDATE_PRS="${CANDIDATE_PRS:-}"
CANDIDATE_COMMIT="${CANDIDATE_COMMIT:-}"
CANDIDATE_RECORD="${CANDIDATE_RECORD:-}"
if ! cand_msg="$(python3 -m bench.candidate check-env --label "${BENCH_ARM:-run}" --tag "$SNOWPLOW_TAG" \
      --digest "$EXPECTED_IMAGE_DIGEST" --registry "$SNOWPLOW_IMAGE_REGISTRY" --repository "$SNOWPLOW_IMAGE_REPOSITORY" --prs "$CANDIDATE_PRS" \
      --commit "$CANDIDATE_COMMIT" --record "$CANDIDATE_RECORD" 2>&1)"; then
  echo "${cand_msg}" >&2
  exit 2
fi
# Run 26: the frontend image, overridden per run like snowplow's (optional;
# BOTH or NEITHER). FRONTEND_TAG is rendered as componentValues.frontend.image.tag
# (the frontend chart's own key: values.yaml image.tag, empty = its appVersion,
# chart 1.8.34; deployment.yaml renders image.registry/image.repository:image.tag),
# the registry preflight renders and resolves the frontend chart with it, and
# after the reboot, BEFORE any load, every live frontend pod's imageID must
# carry EXPECTED_FRONTEND_DIGEST, or the run is VOID, exactly as snowplow's.
# Unset: the installer's pinned frontend runs, and nothing here changes.
# Either way (run 26d), with LOAD_DRIVER=k6 the frontend that runs must carry the login form
# contract k6/browser.js signs in through (frontend#659, first in 1.8.36): the login-contract
# step refuses an older one by name, before any cluster (bench/login_contract.py).
FRONTEND_TAG="${FRONTEND_TAG:-}"
EXPECTED_FRONTEND_DIGEST="${EXPECTED_FRONTEND_DIGEST:-}"
# The run's DECLARED snowplow environment (bench/snowplow_env.py), optional: space-separated
# KEY=VALUE, Go runtime keys only, each an explicit value (SNOWPLOW_ENV="GOGC=100": the Go default
# is declared by its value; there is no "unset", a fresh install takes the installer's own default
# for a key the values leave out). It is applied ONLY through the installer's values
# (componentValues.snowplow.env), rendered by the pulled chart before anything is created (the
# snowplow-env step, in the dry pass too), and read back from the running pod before any load (the
# measure step): a pod that does not have every declared key as declared fails the run there.
# Unset: the installer's own values apply, and nothing here changes.
SNOWPLOW_ENV="${SNOWPLOW_ENV:-}"
python3 -m bench.snowplow_env parse --declared "$SNOWPLOW_ENV" >/dev/null || exit 2
# #1717: the /debug/vars families this run's SUT must publish (bench.load606 TRACKED_FAMILIES: first_login_lane,
# build_join, learned_classes_unseeded_capacity), declared per arm like the snowplow env (an image that has a family
# is declared to; a candidate carrying snowplow PR #1648 declares first_login_lane build_join). The declaration is
# checked here, offline, and the live SUT at the preflight step: a declared family it does not publish refuses the
# run before any data or load. Nothing declared: the sampler still records each family present or ABSENT per sample.
EXPECTED_EXPVAR_FAMILIES="${EXPECTED_EXPVAR_FAMILIES:-}"
EXPECTED_EXPVAR_FAMILIES="$(python3 -m bench.load606 families-parse --declared "$EXPECTED_EXPVAR_FAMILIES")" || exit 2
# In a launch of several runs (run606_pair.sh sets it): this run's label, in its snowplow-env record. A Go
# runtime key NO run declared (GOMEMLIMIT, GOMAXPROCS, ...) that differs between two runs makes their pair
# INVALID, named; it is compared AFTER the measure, from each run's recorded reading (custlat pair and
# replica, bench/snowplow_env.py agreement), so no run waits for another before its load (the owner's
# ruling, 2026-11-16: every arm's load starts right after its pod's Ready).
BENCH_ARM="${BENCH_ARM:-}"
# BENCH_606_REHEARSAL=env: a ONE-CLUSTER rehearsal of what touches GCP and the installer, no load:
# gke-up (the maintenance exclusion, read back), the install with SNOWPLOW_ENV, the pod's Go runtime
# reading and its comparison with the declaration, the cluster's operations record, one final block
# that prints all of it, then the teardown. No data, no drivers, no verdict. It creates a cluster,
# so it needs BENCH_606_GO like any run.
REHEARSAL="${BENCH_606_REHEARSAL:-}"
case "$REHEARSAL" in ""|env) ;; *) echo "refusing: BENCH_606_REHEARSAL must be 'env' or unset, got '${REHEARSAL}'" >&2; exit 2 ;; esac
if [[ -n "$FRONTEND_TAG" || -n "$EXPECTED_FRONTEND_DIGEST" ]]; then
  if [[ -z "$FRONTEND_TAG" || -z "$EXPECTED_FRONTEND_DIGEST" ]]; then
    echo "refusing: FRONTEND_TAG and EXPECTED_FRONTEND_DIGEST are set together or not at all (FRONTEND_TAG='${FRONTEND_TAG}', EXPECTED_FRONTEND_DIGEST='${EXPECTED_FRONTEND_DIGEST}')" >&2
    exit 2
  fi
  if [[ ! "$FRONTEND_TAG" =~ ^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$ ]]; then
    echo "refusing: FRONTEND_TAG must be an image tag ([A-Za-z0-9_][A-Za-z0-9_.-]{0,127}), got '${FRONTEND_TAG}'" >&2
    exit 2
  fi
  if [[ ! "$EXPECTED_FRONTEND_DIGEST" =~ ^sha256:[0-9a-f]{64}$ ]]; then
    echo "refusing: EXPECTED_FRONTEND_DIGEST must be sha256:<64 lowercase hex>, got '${EXPECTED_FRONTEND_DIGEST}'" >&2
    exit 2
  fi
fi
# The variable an operator sets this run's frontend with, named in the login-contract refusal
# (s_login_contract): FRONTEND_TAG here, FRONTEND_TAG_<L> when run606_pair.sh launches run L.
FRONTEND_TAG_VAR="${FRONTEND_TAG_VAR:-FRONTEND_TAG}"
if [[ ! "$FRONTEND_TAG_VAR" =~ ^FRONTEND_TAG(_[A-Za-z0-9]+)?$ ]]; then
  echo "refusing: FRONTEND_TAG_VAR must be FRONTEND_TAG or FRONTEND_TAG_<run>, got '${FRONTEND_TAG_VAR}'" >&2
  exit 2
fi
FRONTEND_POD_SELECTOR="${FRONTEND_POD_SELECTOR:-app.kubernetes.io/name=frontend}"
# Bound on waiting for the old ReplicaSet's Terminating pod to go before the
# digest gate judges (10x the default 30 s termination grace period).
DIGEST_SETTLE_S="${DIGEST_SETTLE_S:-300}"
DIGEST_POLL_S="${DIGEST_POLL_S:-5}"
# Bound on each kubectl read in the collect step (it also runs from the
# teardown trap after a failed measure, #763).
COLLECT_TIMEOUT_S="${COLLECT_TIMEOUT_S:-300}"
DRIVE_POLL_S="${DRIVE_POLL_S:-30}"     # measure: is every driver pod Ready (drive over)?
DRIVER_PENDING_S="${DRIVER_PENDING_S:-$(python3 -c 'from bench import load606; print(load606.DRIVER_PENDING_S)')}"  # measure: a driver pod still Pending/Init this long never started
LOG_STREAM_RETRY_S="${LOG_STREAM_RETRY_S:-5}"   # snowplow log stream: reconnect pause
MEM_STOP_WAIT_S="${MEM_STOP_WAIT_S:-180}"       # collect: mem606 writes its final stream
MEASURE_STARTED=0
SCALE="${SCALE:-50000}"
USERS="${USERS:-1000}"
NAMESPACES="${NAMESPACES:-50}"
THINK_S="${THINK_S:-60}"
# K6_SPAN=churn (paired runs, #865): DRIVE_S is derived below; set by hand it
# would fight the derivation.
DRIVE_S_GIVEN="${DRIVE_S:+1}"
DRIVE_S="${DRIVE_S:-1800}"
# #830 (run 11): the load = k6 (1,000 users, arrival-rate) + real Chrome
# sessions whose page loads the north-star bars judge. load606 = the Python
# driver of runs 1-10, kept for comparison.
LOAD_DRIVER="${LOAD_DRIVER:-k6}"
case "$LOAD_DRIVER" in k6|load606) ;; *) echo "refusing: LOAD_DRIVER must be k6 or load606" >&2; exit 2 ;; esac
BROWSER_SESSIONS="${BROWSER_SESSIONS:-5}"
# k6 + Chrome need ~8.35 CPU of requests on the load node: only an
# n2-standard-16 fits them (bench/k6_job.loadgen_fit refuses the render otherwise).
if [[ "$LOAD_DRIVER" == "k6" ]]; then LOADGEN_MACHINE_TYPE="${LOADGEN_MACHINE_TYPE:-n2-standard-16}"
else LOADGEN_MACHINE_TYPE="${LOADGEN_MACHINE_TYPE:-n2-standard-8}"; fi
BROWSER_THINK_S="${BROWSER_THINK_S:-15}"
# The browser loads the portal from ITS OWN origin, as krateo-057's users do
# (run 19 ruling: same-origin like 057's gateway): the installer routes the
# portal stack through the platform gateway (s_install: exposure.type=Gateway,
# gatewayMode=path) and the frontend's live config.json names that origin
# (wait_portal_origin). No localhost forwards: they gave the SPA four origins,
# and sse-proxy 401s the preflight of a cross-origin Bearer fetch, so run 17
# attempt 5 opened no /notifications stream.
CHURN_RATES="${CHURN_RATES:-1 10 50}"
FRESH_SAMPLES="${FRESH_SAMPLES:-60}"
FRESH_GAP_S="${FRESH_GAP_S:-5}"
HOLD_PROBE_WAIT_S="${HOLD_PROBE_WAIT_S:-60}"
ENDPOINT_MODE="${ENDPOINT_MODE:-incluster}"
# external = the per-component LoadBalancer IPs; the portal now rides ONE
# gateway origin (s_install: exposure Gateway, path mode), whose Services are
# ClusterIP: no such IP ever exists. Refused here, before any cloud call.
if [[ "$ENDPOINT_MODE" != "incluster" ]]; then
  echo "refusing: ENDPOINT_MODE=${ENDPOINT_MODE}: the portal is exposed through one gateway origin (path mode, as on 057); its components have no LoadBalancer IP of their own. Use ENDPOINT_MODE=incluster" >&2
  exit 2
fi
# The read-only ghcr pull token (bench/ghcr_pull.py): the agentgateway charts
# the portal's gateway needs are PRIVATE (krateo-agentiko/*; run 19 died on
# their 401 at the platform step). The bench installs with registryAuth
# exactly as 057 does, from this operator-written file (mode 0600,
# GHCR_PULL_USERNAME + GHCR_PULL_TOKEN). Without it: refused here, before any
# cloud call; never a run without it.
# exported: bench.diag606 reads the same file (never argv) to redact the pull
# account from every bundle, whether the path is the default or an override
# #1194: the default survives a reboot; an override in a temporary directory does
# not (run 21's override, in /tmp, went with the reboot of 2026-11-06), so it is refused.
export GHCR_PULL_ENV_FILE="${GHCR_PULL_ENV_FILE:-$HOME/.config/snowplow-bench/ghcr-pull.env}"
python3 -m bench.evidence durable-path --what GHCR_PULL_ENV_FILE "$GHCR_PULL_ENV_FILE" || exit 2
python3 -m bench.ghcr_pull check --env-file "$GHCR_PULL_ENV_FILE" || exit 2
ENDPOINT_WAIT_S="${ENDPOINT_WAIT_S:-600}"
ENDPOINT_POLL_S="${ENDPOINT_POLL_S:-15}"
REQUIRED_DEPLOYMENTS="${REQUIRED_DEPLOYMENTS:-snowplow frontend authn}"
PLATFORM_TIMEOUT_S="${PLATFORM_TIMEOUT_S:-2700}"
FRONTEND_CONFIGMAP="${FRONTEND_CONFIGMAP:-frontend-config-vars}"
PREFLIGHT_TIMEOUT_S="${PREFLIGHT_TIMEOUT_S:-300}"
PREFLIGHT_POLL_S="${PREFLIGHT_POLL_S:-3}"
SNOWPLOW_POD_SELECTOR="${SNOWPLOW_POD_SELECTOR:-app.kubernetes.io/name=snowplow}"
# The period of run606's cluster samples (kubectl top, the API server's APF
# metrics; bench/sampler.py) and each sample's bound: a sample still
# unanswered when the next one is due has failed, recorded as such (#919).
TOP_POLL_S="${TOP_POLL_S:-15}"
# Extra /debug/vars key prefixes mem606 records verbatim every sample.
# Default = load606.RUN8_VARS_PREFIXES (single source): the #710 PR-0 fill and
# admission counters, the nested gate, the stale serve/push/debt family, the
# #740 retry engine, the resolved cache, customer in-flight, dispatch shape and
# build_info. Space-separated. With RUN8_REPORT=1 a value that misses any
# run-8 key is refused below, before any cloud call.
MEM_VARS_PREFIXES="${MEM_VARS_PREFIXES-$(python3 -m bench.load606 prefixes)}"
# Run 8 (#710 issuecomment-6187374111): a COLD COMPOSITE-PAGE BURST — the last
# COMPOSITE_BURST_USERS users stay idle, then all arrive together at
# COMPOSITE_BURST_AT_S, each deep-linking to a composite page (nested widget
# tree) the preflight derived from the live menu. 0 disables.
COMPOSITE_BURST_USERS="${COMPOSITE_BURST_USERS:-200}"
COMPOSITE_BURST_AT_S="${COMPOSITE_BURST_AT_S:-$(( DRIVE_S / 2 ))}"
RUN8_REPORT="${RUN8_REPORT:-1}"
# #764: every virtual user keeps ONE /refreshes stream armed over the widgets
# of its shell + current page (the SPA's per-tab stream), and refetches a
# widget on its `refresh` frame; fresh606 arms one on the probe cell. Without
# viewers the #710 stale-then-push and #740 viewer paths never run (run 8).
# Sizing: USERS concurrent streams (1000 = one tab per user), one 512 KiB-stack
# reader thread each in the driver pod. VIEWERS=0 turns them off (then the
# run-8 report marks those checks NOT EXERCISED).
VIEWERS="${VIEWERS:-1}"
# Run 9 (#765 spec): fresh606 churn MODES as separate labelled phases at every
# CHURN_RATES step: "annotation" (run 8's churn) and "status" (a condition in
# .status.conditions written through the status subresource). 10/s gates in
# each mode. FRESH_MODES=annotation reproduces run 8's probe exactly.
FRESH_MODES="${FRESH_MODES:-annotation status}"
for m in $FRESH_MODES; do
  case "$m" in annotation|status) ;; *) echo "refusing: FRESH_MODES has unknown mode '$m'" >&2; exit 2 ;; esac
done
# The measure wait is DERIVED from the work it waits for, and fresh606 is
# itself BOUNDED to that work (reviewer-small (d)): each (mode, rate) phase
# gets samples x (30 s budget + gap) x 1.25 of wall clock and stops there,
# recorded (load606.fresh_phase_budget_s). Run 8 waited a fixed DRIVE_S+3600
# = 5400 s while fresh606 needed up to 3 x 60 x 35 s ~ 6300 s: the wait
# expired at list_dep@50 30/60.
FRESH_BUDGET_S=30                 # load606.FRESH_BUDGET_S
FRESH_LOAD_WAIT_MAX_S=1800        # fresh --load-max-wait-s default (start gate)
FRESH_LAST_SAMPLE_OVERRUN_S=60    # the phase's last sample: mutate + last poll overrun
DRIVER_LOGIN_BUDGET_S=900         # adaptive logins before the driver's DRIVE_S
n_modes=$(echo $FRESH_MODES | wc -w | tr -d ' ')
n_rates=$(echo $CHURN_RATES | wc -w | tr -d ' ')
FRESH_PHASE_S=$(( FRESH_SAMPLES * (FRESH_BUDGET_S + ${FRESH_GAP_S%.*}) * 5 / 4 ))
FRESH_EST_S=$(( ${THINK_S%.*} + FRESH_LOAD_WAIT_MAX_S
                + n_modes * n_rates * (FRESH_PHASE_S + FRESH_LAST_SAMPLE_OVERRUN_S) ))
# K6_SPAN (Diego 2026-10-23, paired runs for #865): "drive" (default) = k6's
# customers run DRIVE_S, as in runs 11-14, which ended inside fresh606's
# first (1/s) step. "churn" = they stay on through EVERY churn step: DRIVE_S
# is the longest fresh606 can run once its start gate opened — THINK_S plus
# every (mode, rate) phase's own bound — so the storm and burst phases stay
# where they were (COMPOSITE_BURST_AT_S keeps its 1800 / 2 default) and the
# churn steps all have customers. custlat.pair checks it (k6's last call
# after the last step ended), never assumes it.
K6_SPAN="${K6_SPAN:-drive}"
case "$K6_SPAN" in
  drive) ;;
  churn)
    [[ "$LOAD_DRIVER" == "k6" ]] || { echo "refusing: K6_SPAN=churn keeps k6's customers on; LOAD_DRIVER=${LOAD_DRIVER}" >&2; exit 2; }
    [[ -z "$DRIVE_S_GIVEN" ]] || { echo "refusing: K6_SPAN=churn derives DRIVE_S; do not set it" >&2; exit 2; }
    DRIVE_S=$(( ${THINK_S%.*} + n_modes * n_rates * (FRESH_PHASE_S + FRESH_LAST_SAMPLE_OVERRUN_S) )) ;;
  *) echo "refusing: K6_SPAN must be drive or churn" >&2; exit 2 ;;
esac
DRIVER_EST_S=$(( ${DRIVE_S%.*} + DRIVER_LOGIN_BUDGET_S ))
MEASURE_WAIT_S="${MEASURE_WAIT_S:-$(( (FRESH_EST_S > DRIVER_EST_S ? FRESH_EST_S : DRIVER_EST_S) + 600 ))}"
# Every other bounded step (seconds). Each one is ENFORCED where it runs.
# gke-up: the sum of its parts' own budgets (bench/gke.py UP_BUDGET_PARTS: the create with its node
# pools, the TTL backstop's proof, the maintenance exclusion and its read-back), never a number of
# its own: a part added to gke-up is counted here, in RUN_BUDGET_S and so in the TTL
UP_BUDGET_S="${UP_BUDGET_S:-$(python3 -c 'from bench import gke; print(gke.up_budget_s())')}"
INSTALL_TIMEOUT_S="${INSTALL_TIMEOUT_S:-900}"  # helm install --wait --timeout
# installer#614 (s_cert_manager): cert-manager's install and its waits share ONE
# bound, helm's own default --timeout (5m0s), the one cert-manager's documented
# `helm install` runs under. Not a knob: it goes away with the step.
CERT_MANAGER_TIMEOUT_S=300
DEPLOY_WAIT_S="${DEPLOY_WAIT_S:-1800}"        # snowplow/frontend/authn Available
DATA_TIMEOUT_S="${DATA_TIMEOUT_S:-2400}"      # data606 (run 8: 1041 s)
ROLLOUT_TIMEOUT_S="${ROLLOUT_TIMEOUT_S:-2700}" # reboot: rollout status
COLLECT_CAP_S="${COLLECT_CAP_S:-1800}"        # collect + evaluate, all reads together
DIAG_CAP_S="${DIAG_CAP_S:-900}"               # diag606 snapshot on failure
# diag606 definitions, once at the platform step's end and once at teardown:
# two lists, the two controllers' logs (each read bounded at 120 s) and their
# images' build info (two registry reads, reused at teardown). Its own cap, so
# neither the platform step nor the teardown is held by it; a cap hit is said
# and recorded (platform-definitions.jsonl, the verdict's platform section).
DEFS_CAP_S="${DEFS_CAP_S:-300}"
# #1194: the publish before gke-down (the one after it holds no cluster). It
# bounds a hung disk, not a slow copy: it is the diagnostics' bound, and at a
# modest 100 MB/s that is 90 GB. A cap hit is EVIDENCE NOT SAFE, never a held teardown.
EVIDENCE_CAP_S="${EVIDENCE_CAP_S:-900}"
DOWN_BUDGET_S="${DOWN_BUDGET_S:-900}"         # gke-down
# bench.sweep, after gke-down (the cluster is gone: nothing left bills by the hour, so it is not in
# RUN_BUDGET_S nor the TTL) and at the start of up (before any cluster): a HARD bound on every gcloud call
# of one sweep together; its default is bench/sweep.py's, which bench.vm606 counts in the VM's lifetime
SWEEP_BUDGET_S="${SWEEP_BUDGET_S:-$(python3 -c 'from bench import sweep; print(int(sweep.DEFAULT_BUDGET_S))')}"
# evaluate runs after collect while the cluster is still up: run 15 measured
# it at 809 s (A) and 828 s (B) ("=== step evaluate ===" -> "verdict exit=" in
# snowplow-bench-run15{a,b}-983b17d8/run.log); the larger is its budget term
EVALUATE_EST_S="${EVALUATE_EST_S:-828}"
TTL_MARGIN_S="${TTL_MARGIN_S:-1800}"
if [[ "$RUN8_REPORT" == "1" ]]; then
  # shellcheck disable=SC2086
  python3 -m bench.load606 check-prefixes $MEM_VARS_PREFIXES \
    || { echo "refusing: MEM_VARS_PREFIXES does not capture every run-8 key" >&2; exit 2; }
fi
# TTL budget (reviewer-small (d)): the whole run's worst case, every bounded
# step at its maximum, must fit inside the cluster's TTL minus a margin, or
# the TTL reaper could delete the cluster mid-measure (or a hung step could
# outlive it). Refused here, before any cloud call.
# the menu classes k6 drives, each one more preflight (s_classes)
CLASS_COUNT=0
if [[ "$LOAD_DRIVER" == "k6" ]]; then
  CLASS_COUNT="$(python3 -m bench.load606_job --menu-classes --users "$USERS" --namespaces "$NAMESPACES" \
      --browser-sessions "$BROWSER_SESSIONS" --burst-users "$COMPOSITE_BURST_USERS" --snowplow-url - \
      --authn-url - --password - --init - --driver k6 | grep -c .)" \
    || { echo "refusing: the menu classes k6 drives could not be listed (bench.load606_job --menu-classes)" >&2; exit 2; }
fi
# the portal-origin gate's own window (#1005): ENDPOINT_WAIT_S for the platform
# gateway's address (the one LoadBalancer the bench waits for; in-cluster
# endpoints need none), then 2 x the installer cdc's resync + one poll. The
# resync is read from the cluster at the gate; the budget takes the cdc's
# compiled default (bench/origin_gate.py), and the gate logs a read interval
# that exceeds it.
ORIGIN_RESYNC_BUDGET_S="$(python3 -c 'import math; from bench import origin_gate; print(math.ceil(origin_gate.COMPILED_DEFAULT_S))')"
ORIGIN_GATE_S="$(python3 -c 'import math, sys; print(math.ceil(float(sys.argv[1]) + 2 * float(sys.argv[2]) + float(sys.argv[3])))' \
    "$ENDPOINT_WAIT_S" "$ORIGIN_RESYNC_BUDGET_S" "${PLATFORM_POLL_S:-60}")"
# the pre-drive PSI check (#1042): one more preflight Job, on the k6 driver only (its browser)
PSI_JOBS=0
[[ "$LOAD_DRIVER" == "k6" ]] && PSI_JOBS=1
# #1004: the full-widen stage (s_full_widen), after the evaluate step, ONLY with
# Diego's go for it on this run: BENCH_1004_GO=<YYYYMMDD>-<RUN_NAME> is its one
# switch (no go, no stage; a go for another day or run is refused below). Its
# terms: EVERY bounded wait it makes, each enforced where it runs:
#   applies  its single applies outside the Job's window (the CRD, the read +
#            identity, the Job), each under COLLECT_TIMEOUT_S, every request
#            of it bounded too (KAPPLY_REQUEST_TIMEOUT_S);
#   ready    the CRD's Established wait (PREFLIGHT_TIMEOUT_S);
#   objects  the data step's bound: it installs the same count (N = the data
#            step's proven compositions, = SCALE) of the same body, batched the
#            same way (bench/full_widen.py);
#   job      one preflight's window (the Job starts, signs in) + the register
#            read until it serves (FW_BOUND_S) + the widen wait (the
#            operator's armed poll, its widened apply, its exec) + the settle
#            from the widen (FW_BOUND_S). FW_BOUND_S = ROLLOUT_TIMEOUT_S: the
#            build_and_swap and register bound (#1004 ruling Q3); a relist
#            build's bound is derived from the live Deployment at the stage and
#            must fit it;
#   reads    its reads (the Deployment, the ConfigMaps, the count, snowplow's
#            pods before and after, every CRD before and after (Q2's
#            attribution), the Job's /out, snowplow's log), each
#            COLLECT_TIMEOUT_S;
#   deletes  each cleanup delete (COLLECT_TIMEOUT_S), then the CRD's: the data
#            step's bound again, its deletion removes N objects.
FULL_WIDEN_GO="${BENCH_1004_GO:-}"
FW_S=0
FW_EXEC_S=60               # one kubectl exec's bound, as mem_stop's
FW_APPLIES=3
FW_READS=9
FW_DELETES="$(python3 -m bench.full_widen cleanup-count)"
FW_BOUND_S="$ROLLOUT_TIMEOUT_S"
FW_CREATE_S="$DATA_TIMEOUT_S"
FW_DELETE_S="$DATA_TIMEOUT_S"
FW_WIDEN_WAIT_S=$(( PREFLIGHT_TIMEOUT_S + COLLECT_TIMEOUT_S + FW_EXEC_S ))
FW_JOB_S=$(( PREFLIGHT_TIMEOUT_S + FW_BOUND_S + FW_WIDEN_WAIT_S + FW_BOUND_S ))
[[ -n "$FULL_WIDEN_GO" ]] && FW_S=$(( FW_APPLIES * COLLECT_TIMEOUT_S + PREFLIGHT_TIMEOUT_S + FW_CREATE_S + FW_JOB_S
                                     + FW_READS * COLLECT_TIMEOUT_S + FW_DELETES * COLLECT_TIMEOUT_S + FW_DELETE_S ))

# #1781: the refetch-window stage (s_refetch), after the evaluate step, ONLY with a dated go of its own. It prices the
# portal's live-refetch window (5000 ms against 1000 ms) with the workload bench/refetchwindow.py plans and
# load606.py `refetch` drives: its own fixtures (namespaces bench-rf*, seeded only here), its own Job, its own
# verdict ($OUT/refetch-window.json). It runs outside every measured window of the run, and the run's other
# steps seed and measure exactly what they did without it.
REFETCH_GO="${BENCH_1781_GO:-}"
RF_SCALE="${REFETCH_SCALE:-1}"                 # 1 = lists of 100 / 1000 / 5000; a rehearsal runs a fraction
RF_SPAN_S="${REFETCH_SPAN_S:-300}"
RF_WARM_S="${REFETCH_WARM_S:-90}"
RF_CELLS="${REFETCH_CELLS:-}"                  # a rehearsal runs these cells only (ids, space separated)
RF_APPLIES=2                                   # the observer and the Job (the fixtures are the seed term)
RF_SHARDS=1
RF_READS=0                                     # 9 + one copy per shard (below, once the shards are known)
RF_S=0
RF_WALL_S=0
RF_SMOKE_S=0                                   # the live smoke that opens the stage (below)
RF_SMOKE_RC=70                                 # run606's exit when the smoke FAILS (bench.refetchwindow.SMOKE_EXIT_CODE)
RF_SEED_S="$DATA_TIMEOUT_S"
RF_DELETE_S="$DATA_TIMEOUT_S"
if [[ -n "$REFETCH_GO" ]]; then
  RF_WALL_S="$(python3 -c 'import sys; from bench import refetchwindow as r; print(int(r.wall_time_s(r.plan(span_s=float(sys.argv[1]), warm_s=float(sys.argv[2])))["total_s"]))' "$RF_SPAN_S" "$RF_WARM_S")" \
    || { echo "refusing: the refetch stage's wall time could not be derived" >&2; exit 2; }
  RF_SHARDS="$(python3 -c 'import sys; from bench import refetchwindow as r; print(r.load_requirements(int(sys.argv[1]))["shards"])' "$USERS")" \
    || { echo "refusing: the refetch stage's shard count could not be derived" >&2; exit 2; }
  RF_READS=$(( 9 + RF_SHARDS ))
  # two ready terms: the observer pod's start and the Job's pods' start (t_start is that far ahead)
  RF_SMOKE_WALL_S="$(python3 -c 'import sys; from bench import refetchwindow as r; print(int(r.wall_time_s(r.smoke_plan(int(sys.argv[1])))["total_s"]))' "$RF_SHARDS")" \
    || { echo "refusing: the refetch smoke's wall time could not be derived" >&2; exit 2; }
  # the smoke: the read-back of the seeded objects (one bounded read; the seeding itself is the seed term, done
  # once before the smoke), the observer + Job applies and ready terms, its workload (its list-view reads run in the
  # Job's ready term), its reads and copies, and the Job's delete before the measured cells (one bounded call)
  RF_SMOKE_S=$(( COLLECT_TIMEOUT_S + RF_APPLIES * COLLECT_TIMEOUT_S + 2 * PREFLIGHT_TIMEOUT_S + RF_SMOKE_WALL_S + RF_READS * COLLECT_TIMEOUT_S + COLLECT_TIMEOUT_S ))
  RF_S=$(( RF_SMOKE_S + RF_APPLIES * COLLECT_TIMEOUT_S + 2 * PREFLIGHT_TIMEOUT_S + RF_SEED_S + RF_WALL_S + RF_READS * COLLECT_TIMEOUT_S + RF_DELETE_S ))
  # the worst cell (list5000 x 40 % x 1000 ms: 4000 GET/s) must fit the load generator, or the paid run goes
  # INVALID at its end: refused here, before anything is created (bench/refetchwindow.py load_requirements)
  if ! RF_LOAD_MSG="$(python3 -m bench.refetchwindow load-requirements --users "$USERS" --machine-type "$LOADGEN_MACHINE_TYPE" 2>&1 >/dev/null)"; then
    echo "refusing: ${RF_LOAD_MSG} (set LOADGEN_MACHINE_TYPE to a larger type, or unset BENCH_1781_GO)" >&2
    exit 2
  fi
fi
# #1297: the in-cluster Jobs' own waits (bench/incluster.py): the observer's pod start (env), the
# data606 pod's start, its result's last poll and its bounded calls (INC_FINISH_CALLS: the loadgen room's 2
# reads, its /out copy, its init log (or, for a pod that never started, job_pod_why's read in its place),
# /out/collected, 3 deletes), and the teardown's in-cluster collect + deletes
INC_FINISH_CALLS=8
# the Go runtime read's budget (go_runtime_start/finish: its deadline is the new pod's Ready + this, alongside the
# load; in the env rehearsal, its own start + this): the preflight Job's own bound
GO_RUNTIME_S="$PREFLIGHT_TIMEOUT_S"
INC_POLL_S="$(python3 -c 'import math, sys; print(math.ceil(float(sys.argv[1])))' "$PREFLIGHT_POLL_S")"   # data606_wait's poll, rounded up
INC_S=$(( PREFLIGHT_TIMEOUT_S + PREFLIGHT_TIMEOUT_S + INC_POLL_S + INC_FINISH_CALLS * COLLECT_TIMEOUT_S + COLLECT_CAP_S ))
# #1422 (the owner's ruling of 2026-11-16): the settle step's terms, DERIVED from the operations GKE ran on
# bench clusters (bench/clusterops.py cadence over bench/gke_operations_evidence.json): GKE's check period,
# the two-check window, the longest burst seen and the deadline (two windows + that burst, from the warm-up
# load's start), and the poll. Its whole bound: the warm-up driver's start (a preflight's bound), the
# deadline, one poll, the last poll's reads (the listing's LIST_TIMEOUT_S, the pod read's 70 s) and the
# warm-up's stop (one bounded delete)
eval "$(python3 -m bench.clusterops terms)" \
  || { echo "refusing: the settle's terms could not be derived from bench/gke_operations_evidence.json" >&2; exit 2; }
SETTLE_LIST_S="$(python3 -c 'from bench import clusterops; print(int(clusterops.LIST_TIMEOUT_S))')"
SETTLE_BOUND_S="$(python3 -c 'import math, sys; print(math.ceil(float(sys.argv[1]) + float(sys.argv[2]) + float(sys.argv[3]) + float(sys.argv[4]) + 70))' \
    "$PREFLIGHT_TIMEOUT_S" "$SETTLE_DEADLINE_S" "$SETTLE_POLL_S" "$SETTLE_LIST_S")"
SETTLE_STEP_S=$(( SETTLE_BOUND_S + COLLECT_TIMEOUT_S ))
RUN_BUDGET_S=$(( INC_S + UP_BUDGET_S + PSI_JOBS * PREFLIGHT_TIMEOUT_S + CERT_MANAGER_TIMEOUT_S + INSTALL_TIMEOUT_S + PLATFORM_TIMEOUT_S + DEPLOY_WAIT_S
                 + ORIGIN_GATE_S + (1 + CLASS_COUNT) * PREFLIGHT_TIMEOUT_S + DATA_TIMEOUT_S + SETTLE_STEP_S
                 + ROLLOUT_TIMEOUT_S + DIGEST_SETTLE_S + GO_RUNTIME_S + MEASURE_WAIT_S
                 + COLLECT_CAP_S + EVALUATE_EST_S + FW_S + RF_S + DIAG_CAP_S + 2 * DEFS_CAP_S + EVIDENCE_CAP_S + DOWN_BUDGET_S ))
TTL_NEEDED_H=$(( (RUN_BUDGET_S + TTL_MARGIN_S + 3599) / 3600 ))
if [[ -z "$TTL_HOURS" ]]; then
  TTL_HOURS="$TTL_NEEDED_H"
  TTL_HOW="derived: the plan's ${RUN_BUDGET_S} s + margin ${TTL_MARGIN_S} s, rounded up to the hour"
else
  TTL_HOW="set by hand"
fi
TTL_S=$(( ${TTL_HOURS%.*} * 3600 ))
# what the TTL holds past the plan's worst case and the margin: the room a
# portal-origin window longer than its budget term may take (#1006 F8)
TTL_SLACK_S=$(( TTL_S - TTL_MARGIN_S - RUN_BUDGET_S ))
FW_LINE=""
(( FW_S == 0 )) || FW_LINE=" + full widen ${FW_S} (applies ${FW_APPLIES}x${COLLECT_TIMEOUT_S} + ready ${PREFLIGHT_TIMEOUT_S} + objects ${FW_CREATE_S} + job ${FW_JOB_S} (preflight ${PREFLIGHT_TIMEOUT_S} + register ${FW_BOUND_S} + widen wait ${FW_WIDEN_WAIT_S} + settle ${FW_BOUND_S}) + reads ${FW_READS}x${COLLECT_TIMEOUT_S} + deletes ${FW_DELETES}x${COLLECT_TIMEOUT_S} + CRD delete ${FW_DELETE_S})"
RF_LINE=""
(( RF_S == 0 )) || RF_LINE=" + refetch window ${RF_S} (smoke ${RF_SMOKE_S} + applies ${RF_APPLIES}x${COLLECT_TIMEOUT_S} + ready 2x${PREFLIGHT_TIMEOUT_S} + seed ${RF_SEED_S} + workload ${RF_WALL_S} + reads ${RF_READS}x${COLLECT_TIMEOUT_S} + delete ${RF_DELETE_S})"
AGREE_LINE=" + go runtime ${GO_RUNTIME_S}"
budget_line="up ${UP_BUDGET_S} + psi ${PSI_JOBS}x${PREFLIGHT_TIMEOUT_S} + cert-manager ${CERT_MANAGER_TIMEOUT_S} + install ${INSTALL_TIMEOUT_S} + platform ${PLATFORM_TIMEOUT_S} + deploy ${DEPLOY_WAIT_S} + origin gate ${ORIGIN_GATE_S} (gateway ${ENDPOINT_WAIT_S} + 2x${ORIGIN_RESYNC_BUDGET_S} resync + ${PLATFORM_POLL_S:-60}) + preflight ${PREFLIGHT_TIMEOUT_S} + classes ${CLASS_COUNT}x${PREFLIGHT_TIMEOUT_S} + data ${DATA_TIMEOUT_S} + settle ${SETTLE_STEP_S} (warm-up start ${PREFLIGHT_TIMEOUT_S} + deadline ${SETTLE_DEADLINE_S} + poll ${SETTLE_POLL_S} + reads ${SETTLE_LIST_S}+70 + stop ${COLLECT_TIMEOUT_S}) + in-cluster ${INC_S} (observer start ${PREFLIGHT_TIMEOUT_S} + data606 start ${PREFLIGHT_TIMEOUT_S} + its last poll ${INC_POLL_S} + finish ${INC_FINISH_CALLS}x${COLLECT_TIMEOUT_S} + cleanup ${COLLECT_CAP_S}) + reboot ${ROLLOUT_TIMEOUT_S} + digest ${DIGEST_SETTLE_S}${AGREE_LINE} + measure ${MEASURE_WAIT_S} (fresh ${FRESH_EST_S}, driver ${DRIVER_EST_S}) + collect ${COLLECT_CAP_S} + evaluate ${EVALUATE_EST_S}${FW_LINE}${RF_LINE} + diag ${DIAG_CAP_S} + definitions 2x${DEFS_CAP_S} + evidence ${EVIDENCE_CAP_S} + down ${DOWN_BUDGET_S} = ${RUN_BUDGET_S} s"
if (( RUN_BUDGET_S > TTL_S - TTL_MARGIN_S )); then
  echo "refusing: worst-case run ${RUN_BUDGET_S} s exceeds TTL_HOURS=${TTL_HOURS} (${TTL_S} s) minus margin ${TTL_MARGIN_S} s" >&2
  echo "  budget: ${budget_line}" >&2
  echo "  needs TTL_HOURS >= ${TTL_NEEDED_H} (or leave it unset: it is derived from the plan), or fewer FRESH_SAMPLES / CHURN_RATES / FRESH_MODES" >&2
  exit 2
fi
COMPOSITE_ROUTES=()
PLATFORM_POLL_S="${PLATFORM_POLL_S:-60}"
OUT="${OUT:-$(python3 -m bench.evidence run-dir "$RUN_NAME")}"
EVIDENCE_DIR="$(python3 -m bench.evidence dest "$RUN_NAME")"

expected_go="$(date -u +%Y%m%d)-${RUN_NAME}"
if [[ "$DRY" != "1" && "${BENCH_606_GO:-}" != "$expected_go" ]]; then
  echo "refusing: BENCH_606_GO must be '${expected_go}' (Diego's explicit go for THIS run)" >&2
  exit 2
fi
if [[ -n "$FULL_WIDEN_GO" && "$DRY" != "1" && "$FULL_WIDEN_GO" != "$expected_go" ]]; then
  echo "refusing: BENCH_1004_GO must be '${expected_go}' (Diego's go for #1004's full-widen stage on THIS run), or unset (no stage)" >&2
  exit 2
fi
if [[ -n "$REFETCH_GO" && "$DRY" != "1" && "$REFETCH_GO" != "$expected_go" ]]; then
  echo "refusing: BENCH_1781_GO must be '${expected_go}' (Diego's go for #1781's refetch-window stage on THIS run), or unset (no stage)" >&2
  exit 2
fi

# #1194: a directory left by an earlier run is never written over, and a run
# that could not publish its evidence is refused before it costs anything
if [[ "$DRY" != "1" ]]; then
  for f in verdict.json run.log; do
    if [[ -e "$OUT/$f" ]]; then
      echo "refusing: OUT ($OUT) already holds a run ($f): use a new RUN_NAME or OUT" >&2
      exit 2
    fi
  done
fi
python3 -m bench.evidence preflight --dest "$EVIDENCE_DIR" || exit 2

YES="--yes"; [[ "$DRY" == "1" ]] && YES=""
KCFG="$HOME/.kube/snowplow-bench/${RUN_NAME}.kubeconfig"
KCTX="gke_${PROJECT}_${REGION}_${RUN_NAME}"
K=(kubectl "--kubeconfig=${KCFG}" "--context=${KCTX}")
H=(helm --kubeconfig "${KCFG}" --kube-context "${KCTX}")

# Pin everything to the bench cluster and drop the kind/minikube escape hatch,
# so the harness guard is ENFORCED — against $KCTX, not the operator's context.
mkdir -p "$(dirname "$KCFG")"
export KUBECONFIG="$KCFG" BENCH_GKE_CONTEXT="$KCTX"
unset BENCH_ALLOW_NON_GKE

# The synthetic users' fixed TEST password (single definition in load606.py,
# a stdlib-only import). Redacted from every log line.
PW="$(python3 -c 'from bench.load606 import SCALEUSER_PASSWORD as p; print(p)')"

mkdir -p "$OUT"
# #1051: what collect and evaluate COMPLETED, as files: collect runs under
# `capped`, a subshell, so a shell variable set there never reached the
# teardown (a failure after "run complete" re-collected from the cluster as
# it was then and overwrote verdict.json). A previous run's marks never count.
COLLECTED_MARK="$OUT/.collected"
VERDICT_MARK="$OUT/.verdict-final"
rm -f "$COLLECTED_MARK" "$VERDICT_MARK"
# #1194: this run created (or tried to create) a cluster, so it owes its evidence:
# run606_pair.sh verifies the published copy of every run that left this mark
EVIDENCE_DUE_MARK="$OUT/.evidence-due"
EVIDENCE_RUN_ID="${RUN_NAME}-$(date -u +%Y%m%dT%H%M%SZ)-$$"
rm -f "$EVIDENCE_DUE_MARK"
# The record of every failing bench command (record_failure): present from
# the start, so an empty file reads "none failed" and a missing one is a
# missing record, never zero (evaluate reads it like every other stream).
touch "$OUT/command-failures.jsonl"
# Logs go to STDERR (and the run log) so a step's stdout stays pipeable.
log() {
  local msg="$*"
  msg="${msg//"$PW"/<redacted>}"
  printf '[%s] %s\n' "$(date -u +%H:%M:%S)" "$msg" | tee -a "$OUT/run.log" >&2
}
run() {
  if [[ "$DRY" == "1" ]]; then log "DRY: $*"; return 0; fi
  log "RUN: $*"; "$@"
}
# kapply <file>: EVERY manifest this script applies goes through here.
# Server-side apply: client-side apply copies the whole object into the
# kubectl.kubernetes.io/last-applied-configuration annotation, and the API
# caps an object's annotations at 262144 bytes — the load606 ConfigMap ships
# the bench code (~250 KB), so run 15's preflight apply was refused ("The
# ConfigMap \"load606\" is invalid: metadata.annotations: Too long"). Server-
# side apply records field ownership in managedFields instead, no copy.
# KAPPLY_REQUEST_TIMEOUT_S, when a step sets it (#1004's stage), bounds each
# request of the apply.
# (tests/test_apply_size.py: every object this script applies fits the API.)
# Once applied (or refused), the manifest keeps no password on disk: the
# Jobs' command lines, the browser config and #935's user Secrets carry the
# bench users' password, and the run directory outlives the cluster (#939
# review); redact_pw replaces it in place, success or not.
kapply() { local rc=0; run "${K[@]}" apply --server-side --force-conflicts --field-manager=bench606 ${KAPPLY_REQUEST_TIMEOUT_S:+--request-timeout="${KAPPLY_REQUEST_TIMEOUT_S}s"} -f "$1" || rc=$?; redact_pw "$1"; return "$rc"; }
redact_pw() {
  python3 -c 'import sys; p, s = sys.argv[1], sys.argv[2]; t = open(p).read(); open(p, "w").write(t.replace(s, "<redacted>"))' \
      "$1" "$PW"
}
step() {
  local name="$1"; shift
  CUR_STEP="$name"
  log "=== step ${name} ==="
  if [[ "$FAIL_AT" == "$name" ]]; then log "injected failure at ${name}"; return 1; fi
  "$@"
}

# bounded <seconds> cmd...: run cmd, TERM it after <seconds> (portable: macOS
# has no `timeout`). Output and exit status are cmd's own (143 if killed).
# kill_tree <signal> <pid>: the pid and every descendant, children first (#1170). A TERM to a
# python wrapper does not reach the gcloud / kubectl it started: they would run on, orphaned.
# A pgrep -P walk, not a process-group kill: run606_pair.sh's two runs share its group, and a
# group kill could reach the partner run. Its limits: a descendant already re-parented is not
# found, and a parent can react to a child's TERM before its own arrives (gke-up on a failed create
# starts a `gcloud ... delete`, which outlives the walk; it deletes our own cluster, and gke-down
# handles an operation in flight).
kill_tree() {
  local sig="$1" pid="$2" c
  for c in $(pgrep -P "$pid" 2>/dev/null); do kill_tree "$sig" "$c"; done
  kill "-$sig" "$pid" 2>/dev/null || true
}
# halt_tree <signal> <pid>: signal a tree none of which can react to it: each process is frozen
# before its children are signalled, so a step whose command just died cannot start the next one,
# which kill_tree's walk would miss (a collect, stopped in the teardown, ran on into the publish:
# #1194), and a shell whose child just died cannot reap it and report it ("Killed") into the output
# its caller reads (the evidence cap's line, #1552).
halt_tree() {
  local sig="$1" pid="$2" c
  kill -STOP "$pid" 2>/dev/null || return 0
  for c in $(pgrep -P "$pid" 2>/dev/null); do halt_tree "$sig" "$c"; done
  kill "-$sig" "$pid" 2>/dev/null || true
  kill -CONT "$pid" 2>/dev/null || true
}
# At its bound the watchdog stops the command's whole tree; stopping the watchdog stops its own
# sleep (its TERM trap), so neither outlives the call. BOUNDED_PIDS names the call in flight:
# a run that leaves in the middle of one (a signal or a pair stop fires its trap inside `wait`)
# stops it at the start of its teardown instead of leaving it to run out its bound (#1170).
BOUNDED_PIDS=""
bounded() {
  local secs="$1"; shift
  "$@" &
  local pid=$!
  BOUNDED_PIDS="$pid"     # from the fork on: a stop before the watchdog exists still stops the command
  # The watchdog's TERM trap kills `$!`, which bash sets at the fork, so no moment leaves its sleep
  # unnamed; the no-op job first makes `$!` a finished process until the sleep is forked.
  ( : & trap 'kill $! 2>/dev/null; exit 0' TERM
    sleep "$secs" & wait $!; kill_tree TERM "$pid" ) >/dev/null 2>&1 &
  local dog=$!
  BOUNDED_PIDS="$pid $dog"
  local rc=0
  wait "$pid" || rc=$?
  # the watchdog as a tree: its sleep first, then itself. The trap is the second line of defence:
  # alone, it left 1 sleep in 20 calls under macOS's bash 3.2; as a tree, 0 in 600 (#1175 review)
  kill_tree TERM "$dog"; wait "$dog" 2>/dev/null || true
  BOUNDED_PIDS=""
  return "$rc"
}
stop_inflight_bounded() {
  local p
  for p in $BOUNDED_PIDS; do kill_tree TERM "$p"; done
  BOUNDED_PIDS=""
}
# capped <seconds> <label> cmd...: run cmd in the background under ONE
# wall-clock cap; stop early on the cap or when teardown was signalled.
TD_SIGNALED=0
CAPPED_PID=""
CAPPED_HIT=0         # 1 when the last capped call was stopped (cap or signal)
capped() {
  local secs="$1" label="$2"; shift 2
  CAPPED_HIT=0
  ( set +e; "$@" ) &
  CAPPED_PID=$!
  local waited=0
  while kill -0 "$CAPPED_PID" 2>/dev/null; do
    if (( waited >= secs )) || [[ "$TD_SIGNALED" == "1" ]]; then
      CAPPED_HIT=1
      log "${label}: stopped after ${waited}s ($([[ "$TD_SIGNALED" == "1" ]] && echo 'signal during teardown' || echo "cap ${secs}s reached")); continuing"
      halt_tree TERM "$CAPPED_PID"
      break
    fi
    sleep 1 || true      # a process-group SIGINT kills sleep (130): never fatal here
    waited=$(( waited + 1 ))
  done
  wait "$CAPPED_PID" 2>/dev/null || true
  CAPPED_PID=""
}
on_teardown_signal() {
  # A signal DURING teardown must never skip gke-down (reviewer-small (a)):
  # it only cuts the collect/diagnostics short.
  TD_SIGNALED=1
  log "signal during teardown: collect/diagnostics cut short; proceeding to gke-down"
  if [[ -n "$CAPPED_PID" ]]; then
    halt_tree TERM "$CAPPED_PID"
  fi
}

# publish_evidence <stage>: OUT, copied and verified (bench/evidence.py). Shielded like gke-down: a
# signal cuts collect and diagnostics short, but this copy is what the run was paid for. Under its
# own bound, not `capped`, which stops at a signal; KILL, since the shield ignores TERM, so a hung
# disk never holds gke-down; frozen first (halt_tree), so the shield cannot report its killed child
# into the err file this function logs (#1552). A failure says so and returns non-zero; the
# teardown goes on.
publish_evidence() {
  local stage="$1" err="$OUT/.evidence-publish.log" pid t0 rc=0
  local cmd=(python3 -m bench.evidence publish --src "$OUT" --dest "$EVIDENCE_DIR"
             --run-id "$EVIDENCE_RUN_ID" --stage "$stage" --require run.log)
  [[ -f "$VERDICT_MARK" ]] && cmd+=(--require verdict.json)
  if [[ "$DRY" == "1" ]]; then log "DRY: ${cmd[*]}"; return 0; fi
  log "=== evidence (${stage}) -> ${EVIDENCE_DIR} ==="
  ( trap "" INT TERM HUP
    # test hook, like BENCH_606_HOLD_IN=evaluate: a copy that takes this long, or never returns
    if [[ "${BENCH_606_HOLD_IN:-}" == "evidence" ]]; then sleep "${BENCH_606_HOLD_S:-600}"; fi
    exec "${cmd[@]}" ) > "$err" 2>&1 &
  pid=$!
  # the cap on the real clock: a count of 1 s sleeps runs slow under load, and rounds every copy up
  # to the next second, twice a teardown
  t0=$SECONDS
  while kill -0 "$pid" 2>/dev/null; do
    if (( SECONDS - t0 >= EVIDENCE_CAP_S )); then
      halt_tree KILL "$pid"
      rc=124
      echo "stopped at its cap of ${EVIDENCE_CAP_S}s" >> "$err"
      break
    fi
    sleep 0.2 || true    # a process-group SIGINT kills sleep (130): never fatal here
  done
  (( rc != 0 )) || wait "$pid" || rc=$?
  if (( rc == 0 )); then
    log "$(cat "$err")"
    return 0
  fi
  log "EVIDENCE NOT SAFE (${stage}, exit ${rc}): $(cut -c1-2000 "$err")"
  log "this run is NOT finished: its files are in ${OUT}; publish them by hand: ${cmd[*]}"
  return 1
}

CLUSTER_CREATED=0
UP_OK=0   # #985: 1 once gke-up returned 0 (the cluster exists)
IN_TEARDOWN=0
teardown() {
  local rc=$?
  IN_TEARDOWN=1     # from here a signal only cuts collect/diagnostics short (on_signal)
  # FIRST: no signal may abort teardown from here on (the run's INT/TERM/HUP
  # trap is `exit 130`, which inside teardown would skip gke-down).
  trap on_teardown_signal INT TERM HUP
  set +e   # nothing inside teardown may abort it (a Ctrl-C reaches every child: set -e would exit on their 130)
  trap - EXIT
  stop_inflight_bounded   # a bounded call the signal or pair stop interrupted (#1170)
  # and a capped one (a step's collect): left running it would write into OUT beside the
  # teardown's own collect, and during the publish (#1194)
  if [[ -n "$CAPPED_PID" ]]; then halt_tree TERM "$CAPPED_PID"; CAPPED_PID=""; fi
  # #1297: no sampler runs here any more (they are in-cluster: incluster_teardown, below)
  # #1004: the full-widen stage's bodies and its password-bearing manifests
  # never outlive the run, whatever stopped it (no cluster call)
  declare -F fw_local_cleanup >/dev/null && fw_local_cleanup
  declare -F rf_local_cleanup >/dev/null && rf_local_cleanup     # #1781: its sampler (by PID) and its password manifest
  if [[ "$CLUSTER_CREATED" == "1" ]]; then
    # On ANY failure, snapshot the cluster BEFORE it is deleted (shakedown #2
    # tore down with nothing captured). Best effort: it never blocks teardown.
    if [[ "$rc" != "0" ]]; then
      # #763: once measure has started, ANY failure first collects the run's
      # own results (job logs — running Jobs too —, heap profiles, the
      # after-record, snowplow logs) and computes a verdict over whatever was
      # collected. Run 8 lost the driver log, the heap profiles and the
      # snowplow logs this way.
      # #1051: once the run has its verdict, teardown never re-collects nor
      # re-evaluates: the failure is its own outcome beside the intact verdict.
      # Collected but not evaluated: the verdict is computed from what was
      # collected, nothing is read again.
      if [[ "${MEASURE_STARTED:-0}" == "1" && -f "$VERDICT_MARK" ]]; then
        log "failed after the verdict (exit ${rc}): $OUT/verdict.json stands; nothing is re-collected or re-evaluated"
      elif [[ "${MEASURE_STARTED:-0}" == "1" && -f "$COLLECTED_MARK" ]]; then
        log "failed after collect (exit ${rc}): computing the verdict from what was collected before teardown"
        capped "$COLLECT_CAP_S" "evaluate" s_evaluate
      elif [[ "${MEASURE_STARTED:-0}" == "1" ]]; then
        log "measure FAILED or interrupted (exit ${rc}): collecting partial results before teardown"
        capped "$COLLECT_CAP_S" "partial collect" collect_and_evaluate
      fi
      if [[ "$DRY" == "1" ]]; then
        log "DRY: python3 -m bench.diag606 collect --out $OUT/diagnostics"
      elif [[ "$TD_SIGNALED" == "1" ]]; then
        log "signalled: skipping diagnostics, deleting the cluster now"
      elif [[ -s "$KCFG" ]]; then
        log "=== diagnostics before teardown -> $OUT/diagnostics ==="
        capped "$DIAG_CAP_S" "diagnostics" python3 -m bench.diag606 collect \
            --kubeconfig "$KCFG" --context "$KCTX" --out "$OUT/diagnostics" --redact "$PW" \
            --installer-chart "$OUT/installer-pulled"
      else
        log "no kubeconfig yet; no diagnostics to collect"
      fi
    fi
    # every teardown, the run's outcome whatever it is: the definitions and the
    # controller logs once more, before the cluster goes
    if [[ "$TD_SIGNALED" != "1" ]] && { [[ "$DRY" == "1" ]] || [[ -s "$KCFG" ]]; }; then
      capped_definitions teardown
    fi
    # #1297: whatever stopped the run, the in-cluster Jobs' files are copied into OUT (the samplers'
    # streams, data606's proof and log) and their Jobs, ServiceAccounts and RBAC deleted, before
    # the evidence is published. Under its own cap; a signal cuts it short (the cluster's deletion
    # is then the backstop for the objects, and what was not copied is said)
    if [[ "$TD_SIGNALED" != "1" ]] && { [[ "$DRY" == "1" ]] || [[ -s "$KCFG" ]]; }; then
      capped "$COLLECT_CAP_S" "in-cluster teardown" incluster_teardown
    fi
    # Test hook (like BENCH_606_FAIL_AT): a command that fails inside teardown,
    # as one killed by a group signal would. It must not stop the delete.
    [[ "${BENCH_606_TEARDOWN_FAULT:-}" == "1" ]] && false
    # #1194: the run's evidence is safe, or says it is not, before the cluster goes
    publish_evidence before-teardown || rc=$(( rc == 0 ? 1 : rc ))
    log "=== teardown ${RUN_NAME} (exit ${rc}) ==="
    # shielded: a process-group Ctrl-C must not interrupt the delete itself
    down_rc=0
    # #1026: the teardown record ($OUT/teardown.json): the LoadBalancer Services and
    # their release, deleted_disks, leaked_addresses, each backstop's problems
    ( trap "" INT TERM HUP; exec python3 -m bench.gke gke-down --name "$RUN_NAME" --project "$PROJECT" --zone "$ZONE" --budget-s "$DOWN_BUDGET_S" --record "$OUT/teardown.json" ${LB_NEED:+--lb-need "$LB_NEED"} $YES ) || down_rc=$?
    # what the record says about the run's own addresses and disks, in the log
    while IFS= read -r ln; do
      if [[ -n "$ln" ]]; then log "$ln"; fi
    done < <(python3 -c 'import json, sys
r = json.load(open(sys.argv[1]))
if r.get("lb_need_check"):
    print("LoadBalancer Services against the preflight: " + r["lb_need_check"])
if r.get("dry_run") or not str(r.get("outcome", "")).startswith("deleted"):
    sys.exit(0)      # said only once gke-down deleted the cluster
svcs, la = r.get("lb_services"), r.get("leaked_addresses")
print("teardown record: LoadBalancer Services %s (release: %s); leaked_addresses %s; deleted_disks %s" % (
    "unknown" if svcs is None else len(svcs), r.get("lb_release"),
    "unknown" if la is None else (", ".join("%s (%s, %s)" % (a["name"], a["service"],
        "deleted" if a["deleted"] else "NOT deleted") for a in la) or "none"),
    "unknown" if r.get("deleted_disks") is None else len(r["deleted_disks"])))' "$OUT/teardown.json" 2>/dev/null || true)
    if [[ "$down_rc" == "5" && "${UP_OK:-0}" != "1" ]]; then
      # #985: gke-up did not complete and the exact-name describe finds no
      # cluster: the create never made one
      log "no cluster ${RUN_NAME} in ${REGION} (gke-down's exact-name describe: NotFound; gke-up did not complete): nothing to delete"
    elif [[ "$down_rc" == "5" ]]; then
      # gke-up made it, and its region no longer has it: not ours to explain away
      log "TEARDOWN FAILED — the cluster gke-up made is not in ${REGION} (exact-name describe: NotFound); check by hand: gcloud container clusters list --project ${PROJECT}"
      rc=$(( rc == 0 ? 1 : rc ))
    elif [[ "$down_rc" == "6" ]]; then
      # #1383 gap 2: GKE accepted the delete, but its describe never answered NotFound within
      # the budget: the cluster is NOT known to be gone, and its disks and addresses were never checked
      log "cluster ${RUN_NAME}: delete requested, NOT confirmed gone (its describe still answered when gke-down's ${DOWN_BUDGET_S} s budget ran out; its disk and address backstops never ran): check by hand: gcloud container clusters describe ${RUN_NAME} --project ${PROJECT} --region ${REGION}"
      rc=$(( rc == 0 ? 1 : rc ))
    elif [[ "$down_rc" == "4" ]]; then
      # #895: the cluster IS deleted (its describe answered NotFound), but its PVC disks could not be checked or deleted
      # #954: its disks are found by the cluster's ID label (cluster-id-gke-io), not its name
      # label (a disk provisioned late carries the id alone); gke-down's stderr names each disk
      # left and the exact list command
      # #1026: or its addresses (the record says which backstop failed)
      if python3 -c 'import json, sys; sys.exit(0 if json.load(open(sys.argv[1])).get("disk_problems") == [] else 1)' \
           "$OUT/teardown.json" 2>/dev/null; then :; else
        log "cluster ${RUN_NAME} deleted, but DISK BACKSTOP FAILED (gke-down's stderr says why and names the disks left, with the gcloud command that lists them by the cluster's id): its disks may be left"
      fi
      if python3 -c 'import json, sys; sys.exit(0 if json.load(open(sys.argv[1])).get("address_problems") == [] else 1)' \
           "$OUT/teardown.json" 2>/dev/null; then :; else
        log "cluster ${RUN_NAME} deleted, but ADDRESS BACKSTOP FAILED (gke-down's stderr and $OUT/teardown.json say why and name the addresses left): a static address of its LoadBalancer Services may be left RESERVED"
      fi
      rc=$(( rc == 0 ? 1 : rc ))
    elif [[ "$down_rc" != "0" ]]; then
      log "TEARDOWN FAILED — delete by hand: gcloud container clusters delete ${RUN_NAME} --project ${PROJECT} --region ${REGION} --quiet"
      rc=$(( rc == 0 ? 1 : rc ))
    else
      # printed ONLY after gke-down succeeded
      if [[ "$DRY" == "1" ]]; then log "DRY: gke-down only printed; nothing was deleted"; else log "cluster ${RUN_NAME} deleted (gke-down OK)"; fi
    fi
    # The end-of-run sweep (bench/sweep.py, owner 2026-12-17), on EVERY exit path, after gke-down:
    # what is left of THIS cluster in GCE (its load balancers' firewall rules, forwarding rules,
    # target pools, backend services, health checks and addresses; its nodes; its PVC disks), each
    # selected by an identifier GKE wrote for this cluster (never a name prefix), deleted, then
    # listed again. Every list fails closed: one that does not answer is "unknown", never "none
    # left". It refuses while a cluster of this name is listed (gke-down did not confirm it gone).
    # Its result goes in the teardown record ($OUT/teardown.json, "sweep"). Then the run's
    # kubeconfig goes: gke-down's release was its last use. Shielded like gke-down.
    sweep_rc=0
    sweep_mode="--yes"; [[ "$DRY" == "1" ]] && sweep_mode="--print-only"
    ( trap "" INT TERM HUP; exec python3 -m bench.sweep --run "$RUN_NAME" --project "$PROJECT" --record "$OUT/teardown.json" --kubeconfig "$KCFG" --budget-s "$SWEEP_BUDGET_S" "$sweep_mode" ) > "$OUT/sweep.log" 2>&1 || sweep_rc=$?
    while IFS= read -r ln; do
      if [[ -n "$ln" ]]; then log "$ln"; fi
    done < "$OUT/sweep.log"
    if [[ "$sweep_rc" != "0" ]]; then
      log "SWEEP FAILED for ${RUN_NAME} (exit ${sweep_rc}): something of this run is left in GCE, or could not be listed or swept (above, and $OUT/teardown.json \"sweep\"); list it with: python3 -m bench.sweep --run ${RUN_NAME} --project ${PROJECT}"
      rc=$(( rc == 0 ? 1 : rc ))
    fi
    if [[ "$DRY" != "1" && -e "$KCFG" ]]; then
      # the sweep removes it; a sweep that died before it did is said, and the file still goes
      rm -f "$KCFG"
      if [[ -e "$KCFG" ]]; then
        log "KUBECONFIG NOT REMOVED: ${KCFG} is still there after the teardown"
        rc=$(( rc == 0 ? 1 : rc ))
      else
        log "the sweep left the kubeconfig ${KCFG}: removed by the teardown"
      fi
    fi
    # #1297: the host's load through gke-down too, then its file is final for the last publish
    stop_host_load
    # #1194: what only the teardown wrote: teardown.json and the end of run.log
    if publish_evidence final; then
      log "evidence safe: ${EVIDENCE_DIR}"
    else
      rc=$(( rc == 0 ? 1 : rc ))
    fi
  fi
  stop_host_load
  exit "$rc"
}
trap teardown EXIT
# Before teardown a signal ends the run (130) and the EXIT trap tears down;
# INSIDE teardown the same handler only cuts collect/diagnostics short. One
# handler for both closes the window between the EXIT trap firing and
# teardown replacing the traps.
on_signal() {
  if [[ "$IN_TEARDOWN" == "1" ]]; then on_teardown_signal; else exit 130; fi
}
trap on_signal INT TERM HUP
# A PAIR STOP (SIGUSR1, run606_pair.sh when the partner run failed as tooling)
# is not an operator's interrupt: the measurement stops, and the teardown —
# collect, diagnostics, the platform definitions, gke-down and its disk
# backstop — runs IN FULL. Received during the teardown it changes nothing
# (run 17 attempt 4: the pair's stop reached B's teardown as a TERM).
on_pair_stop() {
  if [[ "$IN_TEARDOWN" == "1" ]]; then
    log "pair stop received during teardown: ignored, the teardown finishes in full"
    return 0
  fi
  log "pair stop: the partner run failed as tooling; this run's measurement stops here, its teardown runs in full"
  exit 143
}
trap on_pair_stop USR1

# s_apis (run 26g: three arms each created a cluster, then failed ~10 min later in gke-up because the TTL
# proof's API, cloudresourcemanager, was not enabled in the project): every Google API this run calls, from
# the laptop, this orchestrator and the GKE node SA, derived from the code (bench/gcp_apis.py), must be
# enabled in PROJECT, or the run is refused naming each one, before any cluster exists. One read-only
# `gcloud services list --enabled`; an empty or failed answer refuses too. The dry pass derives the set
# offline and reads nothing from GCP (as every other GCP read of the dry pass); vm606 `up` checks the same set
# from the laptop, dry or not, before it creates anything.
s_apis() {
  local rc=0 ln why dry=()
  [[ "$DRY" == "1" ]] && dry=(--dry)
  python3 -m bench.gcp_apis check --project "$PROJECT" ${dry[@]+"${dry[@]}"} 2>"$KERR" || rc=$?
  (( rc == 0 )) || why="$(sed -n 's/^refusing: //p' "$KERR" | head -1)"
  while IFS= read -r ln; do
    if [[ -n "$ln" ]]; then log "$ln"; fi
  done < "$KERR"
  (( rc == 0 )) && return 0
  : > "$KERR"     # the refusal is the failure's own line, said once
  record_failure "apis FAILED: ${why:-bench.gcp_apis exited ${rc}}"
}
s_source() {
  # Registry preflight, BEFORE any cluster exists (read-only, ghcr only):
  # the chart must resolve at INSTALLER_VERSION and, with VERIFY483=1, its
  # pins must carry the #483 gate. Either failure refuses the run for free.
  # It runs in the dry pass too: s_schema validates against what it pulls.
  local pins=(--no-pins) rc=0
  [[ "$VERIFY483" == "1" ]] && pins=()
  rm -rf "$OUT/installer-pulled"
  # run 26: this run's pre-cluster registry reads (here, cert-manager's source, the CRD charts, the ghcr
  # pull token's charts and images) spend ONE bound together (bench/noanswer.py Budget.shared): a new one
  rm -f "$REGISTRY_BUDGET"
  python3 -m bench.installer_src oci-preflight --chart "$INSTALLER_CHART" \
      --version "$INSTALLER_VERSION" --workdir "$OUT/installer-pulled" \
      --out "$OUT/installer-preflight.json" --budget-file "$REGISTRY_BUDGET" ${pins[@]+"${pins[@]}"} || rc=$?
  case "$rc" in
    0) ;;
    4) record_failure "source FAILED: the registry gave NO ANSWER for the installer chart within the registry reads' bound (above: which read, how often): whether it resolves is unknown"; return 1 ;;
    *) record_failure "source FAILED: the installer chart does not resolve or verify ($OUT/installer-preflight.json)"; return 1 ;;
  esac
  log "installer source: $INSTALLER_CHART --version $INSTALLER_VERSION (registry preflight OK$([[ "$VERIFY483" == "1" ]] && echo ', #483 pins present'))"
  installer_features_check || return 1
  portal_readers
}
# installer_features_check (#1572, the owner's ruling 2026-11-22: the bench's install matches krateo-057's
# installer features): the pulled chart must declare exactly the features of 057's record
# (bench/installer_features.py), which the run's values write, every one; the deviations the owner
# rules on are logged by name. BEFORE any cluster exists, in the dry pass too. $OUT/installer-features.json.
installer_features_check() {
  local rc=0 ln why
  python3 -m bench.installer_features check --installer-pulled "$OUT/installer-pulled" \
      --out "$OUT/installer-features.json" >"$OUT/.installer-features.out" 2>"$KERR" || rc=$?
  while IFS= read -r ln; do
    if [[ -n "$ln" ]]; then log "$ln"; fi
  done < "$OUT/.installer-features.out"
  rm -f "$OUT/.installer-features.out"
  (( rc == 0 )) && return 0
  why="$(sed -n 's/^refusing: //p' "$KERR" | head -1)"
  : > "$KERR"     # the refusal is the failure's own line, said once
  record_failure "source FAILED: installer features: ${why:-bench.installer_features exited ${rc} ($OUT/installer-features.json)}"
  return 1
}
# portal_readers (run 26j: three paid clusters, every bench user's boot call 403): the bench's base
# group must be granted the portal's shell, and the pages its users are driven through must still
# grant it, read from the charts this install pins (bench/portal_readers.py), BEFORE any cluster
# exists, in the dry pass, the rehearsal and every run of a launch: the run's values declare the
# group in the portal's reader groups (bench/installer_values.py), the installer's schema must take
# that key, and the pinned portal chart and each pinned page chart are rendered with the values the
# installer gives them. $OUT/portal-readers.json: what the shell needs (the chart's own reader rules),
# which pages grant the group and which do not. Its registry reads spend the run's one bound.
portal_readers() {
  write_installer_values
  local rc=0 ln why
  python3 -m bench.portal_readers check --installer-pulled "$OUT/installer-pulled" \
      --values "$OUT/installer-values.yaml" --ghcr-env-file "$GHCR_PULL_ENV_FILE" \
      --budget-file "$REGISTRY_BUDGET" --out "$OUT/portal-readers.json" >"$OUT/.portal-readers.out" 2>"$KERR" || rc=$?
  while IFS= read -r ln; do
    if [[ -n "$ln" ]]; then log "$ln"; fi
  done < "$OUT/.portal-readers.out"
  rm -f "$OUT/.portal-readers.out"
  (( rc == 0 )) && return 0
  why="$(sed -n 's/^refusing: //p' "$KERR" | head -1)"
  : > "$KERR"     # the refusal is the failure's own line, said once
  if (( rc == 4 )) && [[ "$why" == *"registry unreachable from this host"* ]]; then
    # #1771: no HTTP answer at all because this host cannot reach the registry (a name that cannot be looked up, a refused connection):
    # not the token's fault and not a pin's
    record_failure "source FAILED: the registry was unreachable from this host while reading the portal's charts (${why}): check this host's DNS and network; whether the bench's base group may read the portal is unknown"
  elif (( rc == 4 )); then
    record_failure "source FAILED: the registry gave NO ANSWER for the portal's charts within the registry reads' bound (${why:-no reason given}): whether the bench's base group may read the portal is unknown"
  else
    record_failure "source FAILED: portal readers: ${why:-bench.portal_readers exited ${rc} ($OUT/portal-readers.json)}"
  fi
  return 1
}
# s_login_contract (run 26d: 0 of 5 browser sessions signed in, frontend 1.8.40 renamed the login
# form): the frontend this install runs (the installer's pin, or FRONTEND_TAG through
# componentValues.frontend.image.tag, read as every pin is read) must carry the login form contract
# k6/browser.js signs in through (frontend#659, bench/login_contract.py), or the run is refused by
# name, BEFORE any cluster exists, in the dry pass too. Only the k6 driver signs in through the UI.
s_login_contract() {
  [[ "$LOAD_DRIVER" == "k6" ]] || { log "login form contract: not checked (LOAD_DRIVER=${LOAD_DRIVER} signs in through no UI)"; return 0; }
  write_installer_values
  local rc=0 ln why
  python3 -m bench.login_contract check --installer-pulled "$OUT/installer-pulled" \
      --values "$OUT/installer-values.yaml" --var "$FRONTEND_TAG_VAR" --out "$OUT/login-contract.json" 2>"$KERR" || rc=$?
  (( rc == 0 )) || why="$(sed -n 's/^refusing: //p' "$KERR" | head -1)"
  while IFS= read -r ln; do
    if [[ -n "$ln" ]]; then log "$ln"; fi
  done < "$KERR"
  (( rc == 0 )) && return 0
  : > "$KERR"     # the refusal is the failure's own line, said once
  record_failure "login-contract FAILED: ${why:-bench.login_contract exited ${rc} ($OUT/login-contract.json)}"
}
# s_schema: every manifest the run applies, rendered offline and validated
# against the CRDs of the components INSTALLER_VERSION pins (bench/crd_schema.py),
# BEFORE any cluster exists, in the dry pass too. Run 17 attempt 4: all 670
# fresh-class Users lacked spec.avatarURL, which authn-crds 0.27.3 requires;
# two paid clusters ran ~40 min to learn it. Every line it prints is logged
# (kinds, counts, field paths, chart versions: no identity); what it could not
# validate faithfully it names.
s_schema() {
  # run 26g: the CRD charts on ghcr.io are fetched with the ghcr pull token, by path (never read here), as
  # the registry step reads every chart: an anonymous pull answered kagent-crds 0.1.6 with 401
  local args=(--installer-pulled "$OUT/installer-pulled" --workdir "$OUT/crd-charts"
              --ghcr-env-file "$GHCR_PULL_ENV_FILE"
              --out "$OUT/crd-check.json" --users "$USERS" --namespaces "$NAMESPACES"
              --fresh-modes $FRESH_MODES --user-prefix "$BENCH_USER_PREFIX")
  [[ "$LOAD_DRIVER" == "k6" ]] && args+=(--fresh-classes --sessions "$BROWSER_SESSIONS"
                                         --browser-think-s "$BROWSER_THINK_S" --duration-s "$DRIVE_S")
  [[ -n "$FULL_WIDEN_GO" ]] && args+=(--full-widen)
  local rc=0 ln
  python3 -m bench.crd_schema check "${args[@]}" --budget-file "$REGISTRY_BUDGET" >/dev/null 2>"$KERR" || rc=$?
  while IFS= read -r ln; do
    if [[ -n "$ln" ]]; then log "$ln"; fi
  done < "$KERR"
  (( rc == 0 )) && return 0
  if (( rc == 4 )); then
    record_failure "schema FAILED: the registry gave NO ANSWER for some of the CRD charts installer ${INSTALLER_VERSION} pins (above): what their CRDs would refuse is unknown"
    return 1
  fi
  # the record keeps the refusals (every line when it failed otherwise, e.g. a traceback)
  if grep -F "crd check FAILED" "$KERR" > "$KERR.refusals"; then mv "$KERR.refusals" "$KERR"; else rm -f "$KERR.refusals"; fi
  record_failure "schema FAILED: the manifests of this run do not satisfy the CRDs installer ${INSTALLER_VERSION} pins (exit ${rc}, $OUT/crd-check.json)"
}
s_reap()   { run python3 -m bench.gke gke-reap --project "$PROJECT" $YES; }
LB_NEED=""   # #1026: the LoadBalancer Services this install creates (s_up), for gke-down's record
# k8s_authz: may this orchestrator be the cluster's admin? (#1307 L7) Its first authorized kubectl
# call, right after the create: one SelfSubjectAccessReview for what the installer's helm install
# needs most (ClusterRoleBindings), answered by GKE's IAM authorizer. From the vm606 VM the
# orchestrator SA holds roles/container.admin only under an IAM condition on request.time (access
# expires with each run, bench/vm606.py); GKE's documentation does not say whether its Kubernetes-API
# authorizer honours that condition, so the run finds out here, by name, and tears down, not in a
# generic error deep in the install. `version` (above) is not authorized by IAM: any caller may read it.
k8s_authz() {
  local ans rc=0
  if [[ "$DRY" == "1" ]]; then
    log "DRY: ${K[*]} auth can-i create clusterrolebindings.rbac.authorization.k8s.io (must answer yes)"
    return 0
  fi
  ans="$("${K[@]}" auth can-i create clusterrolebindings.rbac.authorization.k8s.io 2>"$KERR")" || rc=$?
  if [[ "$ans" != "yes" ]]; then
    record_failure "up FAILED: the Kubernetes API refused this orchestrator cluster-admin (can-i create clusterrolebindings: ${ans:-no answer}, rc ${rc}): from the vm606 VM, the orchestrator SA's conditional container.admin is not honoured by the Kubernetes API (or not yet propagated)"
    return 1
  fi
  log "kubernetes authorization: this orchestrator may create ClusterRoleBindings (can-i: yes)"
}
s_up() {
  # First, before anything is created: the leftovers of every bench run whose cluster is gone and past
  # its TTL (bench/sweep.py --expired; the TTL CronJob deletes a cluster whose operator's machine died,
  # and its PVC disks, load balancers' leftovers and kubeconfig stay). Only snowplow-bench-* names,
  # each leftover selected by what GKE wrote for its cluster; a list that does not answer, or a
  # leftover still there after the sweep, stops the run here ($OUT/expired-sweep.json says which).
  local sw_rc=0 sw_ln
  local sw=(python3 -m bench.sweep --expired --project "$PROJECT" --record "$OUT/expired-sweep.json"
            --budget-s "$SWEEP_BUDGET_S" --yes)
  rm -f "$OUT/expired-sweep.json"
  if [[ "$DRY" == "1" ]]; then
    log "DRY: ${sw[*]}"
  else
    log "RUN: ${sw[*]}"
    "${sw[@]}" > "$OUT/expired-sweep.log" 2>"$KERR" || sw_rc=$?
    while IFS= read -r sw_ln; do
      if [[ -n "$sw_ln" ]]; then log "$sw_ln"; fi
    done < "$OUT/expired-sweep.log"
    # every SWEEP FAILED line (one per leftover or unknown list) in run.log, not only record_failure's last one
    while IFS= read -r sw_ln; do
      if [[ -n "$sw_ln" ]]; then log "$sw_ln"; fi
    done < "$KERR"
  fi
  if (( sw_rc != 0 )); then
    record_failure "up FAILED: the leftovers of expired bench runs were not all swept (bench.sweep --expired exited ${sw_rc}; $OUT/expired-sweep.json); nothing was created"
    return 1
  fi
  log "control plane: regional (${REGION}); every node in ${ZONE}; context ${KCTX}"
  # #1026: each LoadBalancer Service the install creates needs a regional static
  # address (STATIC_ADDRESSES; run 19 attempt 3 waited 45 min for one). How many,
  # derived from what this run installs (the pulled chart, its values), offline,
  # in the dry pass too ($OUT/lb-need.json: the pair sums both runs'); gke-up
  # refuses a run that does not fit, before anything is created.
  local ln lb_rc=0
  rm -f "$OUT/lb-need.json"
  LB_NEED="$(python3 -m bench.lb_need --installer-pulled "$OUT/installer-pulled" \
      --values "$OUT/installer-values.yaml" --out "$OUT/lb-need.json" 2>"$KERR")" || lb_rc=$?
  if (( lb_rc != 0 )); then
    LB_NEED=""
    record_failure "up FAILED: the LoadBalancer Services this install creates could not be derived"
    return 1
  fi
  while IFS= read -r ln; do
    if [[ -n "$ln" ]]; then log "$ln"; fi
  done < "$KERR"
  # #1171: what the run makes in the region (its nodes, each with an external IP,
  # vCPUs, boot disks, node pools, LoadBalancer Services, PVC disks), from the spec
  # gke-up creates with these same flags, offline, in the dry pass too
  # ($OUT/footprint.json: the pair checks both runs' together); gke-up checks it
  # against every regional quota the run consumes (RUN_QUOTAS), before anything
  # is created. Run 21 attempt 2 failed 30 min in on IN_USE_ADDRESSES.
  local fp_rc=0
  rm -f "$OUT/footprint.json"
  python3 -m bench.gke gke-footprint --name "$RUN_NAME" --project "$PROJECT" --zone "$ZONE" \
      --loadgen-machine-type "$LOADGEN_MACHINE_TYPE" --address-need "$LB_NEED" \
      --out "$OUT/footprint.json" 2>"$KERR" || fp_rc=$?
  if (( fp_rc != 0 )); then
    record_failure "up FAILED: the run's footprint in the region could not be derived"
    return 1
  fi
  while IFS= read -r ln; do
    if [[ -n "$ln" ]]; then log "$ln"; fi
  done < "$KERR"
  CLUSTER_CREATED=1   # set BEFORE create: a half-created cluster still bills
  : > "$EVIDENCE_DUE_MARK"
  # #985: gke-up's stderr (its refusals and a failed create's reason, redacted
  # by gke-up) goes through record_failure like every other step's; its
  # progress is on stdout. Run 18 lost both arms with only the RUN line logged.
  # #1422: gke-up adds a maintenance exclusion over the cluster's TTL window (no control-plane or node
  # upgrade starts during the run), reads it back and fails when the cluster does not hold it
  # ($OUT/maintenance-exclusion.json: what was asked, what the cluster answered). It does not cover
  # control-plane resizes and repairs: those are recorded at collect (cluster_operations).
  local up_rc=0
  rm -f "$OUT/quota-check.log" "$OUT/maintenance-exclusion.json"
  run bounded "$UP_BUDGET_S" python3 -m bench.gke gke-up --name "$RUN_NAME" --project "$PROJECT" \
      --zone "$ZONE" --ttl-hours "$TTL_HOURS" --loadgen-machine-type "$LOADGEN_MACHINE_TYPE" \
      --address-need "$LB_NEED" --quota-log "$OUT/quota-check.log" --ttl-proof-out "$OUT/ttl-proof.json" \
      --maintenance-out "$OUT/maintenance-exclusion.json" $YES 2>"$KERR" || up_rc=$?
  # #1173: every pre-check line in the run's log, IN_USE_ADDRESSES's with the number counted
  # from the region's address holders beside the one GCE reports (each launch is the falsifier)
  if [[ -s "$OUT/quota-check.log" ]]; then
    while IFS= read -r ln; do
      if [[ -n "$ln" ]]; then log "quota $ln"; fi
    done < "$OUT/quota-check.log"
  fi
  if [[ -s "$KERR" ]]; then cat "$KERR" >&2; fi
  (( up_rc == 0 )) || { record_failure "up FAILED: gke-up exited ${up_rc}"; return 1; }
  UP_OK=1             # gke-up made the cluster: a teardown that cannot find it is a failure
  run "${K[@]}" version
  k8s_authz || return 1
  # the run's record of the cluster's shape (runs 14-16: zonal control plane;
  # 17+: regional), READ BACK from GKE after create (#899 F1): where the control
  # plane is, where the nodes are and how many — not what the spec asked for.
  # A describe that does not answer records the shape as unknown (never the
  # spec); a dry run records the spec, marked as such.
  local shape_msg
  shape_msg="$(python3 -m bench.gke gke-shape --name "$RUN_NAME" --project "$PROJECT" --zone "$ZONE" \
      --loadgen-machine-type "$LOADGEN_MACHINE_TYPE" $YES 2>&1 >"$OUT/cluster-shape.jsonl")"
  log "$shape_msg"
  node_platforms up
}
# write_installer_values: the installer's values for this run (the registry
# preflight reads their features; s_install applies them). registryAuth is
# 057's, every field (bench/installer_registry_auth.py: the record of its
# Installer CR): enabled, global credentials (registries: []), passwordRef
# krateo-agentiko-pull/token in krateo-system, TLS verified, and
# imagePullSecretName EMPTY. Its username comes from the pull-token file
# at install time, piped into helm: no identity is kept in the run's record
# (and diag606 redacts it from the Installer CR the installer copies it into).
# The IMAGE-pull Secret is the installer's, derived from the token Secret under
# its default name (krateo-registry-image-pull), as on 057. Until run 35 the
# bench set imagePullSecretName to a Secret of its own: installer 0.3.468
# rendered its derived Secret only when coreAgents or specialistAgents was on
# (run 19: ImagePullBackOff for 43 min); fixed in the installer's PR 599, in
# 0.3.754. The kagent chart names the default for every agent pod, so the
# opt-out left run 35's 7 agent pods pulling golang-adk anonymously.
write_installer_values() {
  # #1395: the document is bench/installer_values.py's, ONE source with bench.vm606's laptop-side
  # chart check (which renders the installer's private-image components with these same values
  # before any paid step); run 26: FRONTEND_TAG appends the frontend's image override
  [[ -z "$SNOWPLOW_IMAGE_REPOSITORY" ]] || log "CANDIDATE ARM (#1656): ${cand_msg}; image ${SNOWPLOW_IMAGE_REGISTRY}/${SNOWPLOW_IMAGE_REPOSITORY}:${SNOWPLOW_TAG}, digest ${EXPECTED_IMAGE_DIGEST}"
  python3 -m bench.installer_values --snowplow-tag "$SNOWPLOW_TAG" --frontend-tag "$FRONTEND_TAG" \
      --snowplow-registry "$SNOWPLOW_IMAGE_REGISTRY" --snowplow-repository "$SNOWPLOW_IMAGE_REPOSITORY" --snowplow-env "$SNOWPLOW_ENV" \
      --installer-pulled "$OUT/installer-pulled" --out "$OUT/installer-values.yaml" | while IFS= read -r ln; do log "$ln"; done
}
# snowplow_env_render: the declared snowplow env, as the pulled installer chart renders it with this
# run's values (helm template, offline): every declared key must be in the Installer CR the chart
# would apply (componentValues.snowplow.env), with its value. Before anything is created, in the dry
# pass too: an installer that does not carry the declaration is found here, not on a paid cluster.
snowplow_env_render() {
  local line
  if [[ -z "$SNOWPLOW_ENV" ]]; then
    log "snowplow env: nothing declared (SNOWPLOW_ENV unset): the installer's own values are used"
    return 0
  fi
  if line="$(python3 -m bench.snowplow_env render-check --installer-pulled "$OUT/installer-pulled" \
               --values "$OUT/installer-values.yaml" --declared "$SNOWPLOW_ENV" \
               --out "$OUT/snowplow-env-render.json" 2>"$KERR")"; then
    log "snowplow env declared: $(python3 -m bench.snowplow_env parse --declared "$SNOWPLOW_ENV"); ${line}"
  else
    record_failure "snowplow-env FAILED: the installer does not render the declared snowplow env (${SNOWPLOW_ENV}): ${line}"
    return 1
  fi
}
# s_portal_routes: the portal's route table, from the installer chart this run installs
# (bench/installer_routes.py: the path each component is served at on the ONE portal origin, and the
# frontend config key that must carry it; rendered offline by the chart's own rules). Before anything
# is created, in the dry pass too: the portal-origin gate holds the live frontend config against THIS
# table, never against paths fixed in the bench (installer 0.3.639 moved authn from /auth to /authn,
# and the first paid rehearsal on 0.3.641 found out 26 minutes into a cluster).
s_portal_routes() {
  local line
  if line="$(python3 -m bench.installer_routes table --installer-pulled "$OUT/installer-pulled" \
               --values "$OUT/installer-values.yaml" --out "$OUT/portal-routes.json" 2>"$KERR")"; then
    log "$line"
  else
    record_failure "portal-routes FAILED: the installer chart's portal route table could not be derived"
    return 1
  fi
}
# go_runtime_reading: the GC settings the snowplow PROCESS runs with, before any load: the bench's debug
# reader (debug_reader) logs in from a short Job on the loadgen node (runtime606, like the preflight Job) and
# reads /debug/vars' snowplow_go_runtime (its effective GOGC, its memory limit and where that came
# from, the container's cgroup limit) -> $OUT/go-runtime.jsonl. The pod's env is not that: chart
# 1.12.70 sets no GOMEMLIMIT and the process derives one from its cgroup. No credential from outside
# the cluster: the user is the bench's synthetic one (data606-debug-reader), with the bench's fixed
# test password, which is redacted from the manifest once applied and from every log line. A reading
# that fails leaves a file that says so, or none: the run is then INVALID (a measuring run) or the step fails
# (the env rehearsal).
# Runs 26j/27 (every GOGC=50 arm: no byte on /debug/vars for 30 s, 6-11 s after the rebooted pod's Ready):
# a read with no answer is tried again within GO_RUNTIME_S, a real non-200 ends it, every attempt is a
# line and a stall is its own finding (load606 read_answered). Meanwhile the Job's BOOT WINDOW (load606
# BootWindow, report-only): every 5 s /readyz (anonymous) and the boot root (the preflight user), until
# the read ended and one round more, and ONE goroutine dump (the debug reader) when a request of the
# window passes 5 s without a byte -> $OUT/boot-window.json, $OUT/boot-goroutines.txt.gz, the run log.
# The owner's ruling (2026-11-16): start-up is over when the readiness probe makes the pod Ready, so in a
# measuring run the load starts right after Ready and this read runs ALONGSIDE it, never before it:
# go_runtime_start applies the Job (its deadline = the anchor + GO_RUNTIME_S: the new pod's Ready in a
# measuring run, the same point in every arm), go_runtime_finish waits for it (at most to that deadline)
# once the drivers are applied, and the run counts only if the read answered in time as declared.
GO_RUNTIME_DEADLINE=""
go_runtime_start() {
  local anchor="$1" job=runtime606
  if [[ "$DRY" == "1" ]]; then
    log "DRY: python3 -m bench.load606_job --go-runtime-only --go-runtime-deadline <${anchor} + ${GO_RUNTIME_S}s> --init ${PORTAL_INIT} > $OUT/go-runtime-job.yaml; kapply it (Job bench-loadgen/${job}: the debug reader reads /debug/vars snowplow_go_runtime; a read with no answer is tried again until ${anchor} + ${GO_RUNTIME_S}s, a refusal ends it; its boot window probes /readyz anonymous and the boot root as the preflight user every 5s until one round after the read, one goroutine dump as the debug reader when a request passes 5s without a byte)"
    return 0
  fi
  # ONE deadline for the read and its wait: no attempt, probe round or dump of the Job starts that could not
  # end before it, and go_runtime_finish's wait ends there; whatever the wait outruns is in the Job's log
  GO_RUNTIME_DEADLINE=$(( ${anchor%.*} + GO_RUNTIME_S ))
  python3 -m bench.load606_job --go-runtime-only --snowplow-url "$SNOWPLOW_URL" --authn-url "$AUTHN_URL" \
      --password "$PW" --go-runtime-deadline "$GO_RUNTIME_DEADLINE" --init "${PORTAL_INIT:-}" \
      > "$OUT/go-runtime-job.yaml" 2>"$KERR" \
    || { log "the ${job} Job could not be rendered: $(kerr_line)"; GO_RUNTIME_DEADLINE=""; return 0; }
  kapply "$OUT/go-runtime-job.yaml" >/dev/null \
    || { log "the ${job} Job was not created: $(kerr_line)"; GO_RUNTIME_DEADLINE=""; return 0; }
}
go_runtime_finish() {
  local out="$OUT/go-runtime.jsonl" job=runtime606 ok="" failed=""
  if [[ "$DRY" == "1" ]]; then
    log "DRY: wait for Job bench-loadgen/${job} (at most to its deadline) -> $out"
    log "DRY: python3 -m bench.bootwindow said --effective $out --pod $OUT/pod-before.jsonl --load-start $OUT/load-start.json --dump $OUT/boot-goroutines.txt.gz --out $OUT/boot-window.json (report-only)"
    return 0
  fi
  if [[ -n "$GO_RUNTIME_DEADLINE" ]]; then
    while (( $(date +%s) < GO_RUNTIME_DEADLINE )); do
      ok="$("${K[@]}" -n bench-loadgen get job "$job" -o 'jsonpath={.status.succeeded}' 2>/dev/null || true)"
      failed="$("${K[@]}" -n bench-loadgen get job "$job" -o 'jsonpath={.status.failed}' 2>/dev/null || true)"
      [[ -n "$ok" && "$ok" != "0" ]] && break
      [[ -n "$failed" && "$failed" != "0" ]] && break
      sleep "$PREFLIGHT_POLL_S"
    done
    "${K[@]}" --request-timeout=60s -n bench-loadgen logs "job/$job" > "$out" 2>/dev/null || true
    if [[ -z "$ok" || "$ok" == "0" ]] && [[ -z "$failed" || "$failed" == "0" ]]; then
      log "the ${job} Job did not finish by its deadline (its anchor + ${GO_RUNTIME_S}s): $(job_pod_why "$job")"
    fi
  fi
  # the read's own finding, then the boot window's block (report-only: it never changes the verdict)
  log "$(python3 -m bench.snowplow_env read-said --effective "$out" 2>&1)"
  python3 -m bench.bootwindow said --effective "$out" --pod "$OUT/pod-before.jsonl" --load-start "$OUT/load-start.json" \
      --dump "$OUT/boot-goroutines.txt.gz" --out "$OUT/boot-window.json" 2>&1 | while IFS= read -r ln; do log "$ln"; done || true
}
# snowplow_env_check: the running snowplow container must have every declared key as declared (the reading
# tracing_reading took: the container's env and the ConfigMaps it reads, never the rendered values) and the
# PROCESS must run with it (the Go runtime read). $OUT/snowplow-env.json: declared, observed, effective,
# verified, the read, its boot window and the load start. Returns non-zero when not as declared. A run with
# nothing declared records its reading too: the pair compares the keys no arm declared AFTER the measure
# (bench/snowplow_env.py agreement, in custlat pair and replica), never before the load.
SNOWPLOW_ENV_LINE=""
snowplow_env_check() {
  local rc=0
  if [[ "$DRY" == "1" ]]; then
    log "DRY: python3 -m bench.snowplow_env check --declared '$SNOWPLOW_ENV' --tracing $OUT/tracing.json --effective $OUT/go-runtime.jsonl --boot-window $OUT/boot-window.json --load-start $OUT/load-start.json --out $OUT/snowplow-env.json (the running process must run with every declared setting; the boot window and the load start ride along, report-only)"
    return 0
  fi
  SNOWPLOW_ENV_LINE="$(python3 -m bench.snowplow_env check --declared "$SNOWPLOW_ENV" --tracing "$OUT/tracing.json" \
            --effective "$OUT/go-runtime.jsonl" --boot-window "$OUT/boot-window.json" \
            --load-start "$OUT/load-start.json" --arm "$BENCH_ARM" --out "$OUT/snowplow-env.json" 2>"$KERR")" || rc=$?
  [[ -n "$SNOWPLOW_ENV_LINE" ]] || SNOWPLOW_ENV_LINE="the check gave no line: $(kerr_line)"
  return "$rc"
}
# snowplow_env_gate (the env rehearsal: no restart came before it, so its anchor is the read's own start):
# the read, then the check; not as declared fails the step
snowplow_env_gate() {
  go_runtime_start "$(date +%s)"
  go_runtime_finish
  if ! snowplow_env_check; then
    record_failure "snowplow env NOT as declared: ${SNOWPLOW_ENV_LINE}"
    return 1
  fi
  [[ "$DRY" == "1" ]] || log "snowplow env ${SNOWPLOW_ENV_LINE}"
}


# s_rehearsal (BENCH_606_REHEARSAL=env): after the install and the platform, the preflight (run 26j:
# the preflight user's boot call and the menu's routes, by s_preflight, the measuring run's own step:
# the boot root must answer 200, the menu must list routes, and with COMPOSITE_BURST_USERS > 0 one of
# them must be a composite page; first, since #1482's boot window probes that boot root as that user),
# the pod's reading and the gate (with its boot window), the image the snowplow pod runs (#1468:
# digest_gate, the measuring run's own check, against EXPECTED_IMAGE_DIGEST; no restart came before it
# here, so no leftover pod is expected), the operations record, and ONE
# block with everything the rehearsal exists to show. Each check runs whatever the one before it
# said: the report shows them all, and the rehearsal fails when any of them did.
s_rehearsal() {
  local gate=0
  # the identity the runtime reading logs in as: the bench's debug reader, as the preflight step makes it
  debug_reader || return 1
  tracing_reading before
  # the preflight first: it makes the preflight user and reads the boot root the Go runtime read's boot
  # window probes (as in a measuring run, where the preflight step came long before)
  s_preflight || gate=1
  snowplow_env_gate || gate=$?
  digest_gate snowplow "$SNOWPLOW_POD_SELECTOR" "$EXPECTED_IMAGE_DIGEST" image_digest "$OUT/image-digest.jsonl" \
    "$(( $(date +%s) + DIGEST_SETTLE_S ))" || gate=1
  cluster_operations
  if [[ "$DRY" == "1" ]]; then
    log "DRY: python3 -m bench.snowplow_env rehearsal-report --out-dir $OUT"
    return 0
  fi
  python3 -m bench.snowplow_env rehearsal-report --out-dir "$OUT" 2>&1 | while IFS= read -r ln; do log "$ln"; done
  return "$gate"
}
# s_registry: BEFORE any cluster exists, the pull token must resolve every
# repo-override chart the installer turns on, and every private-image
# component it turns on (inst.privateImageComponents, whatever its repo), at
# its pinned version, AND every ghcr.io image those charts RUN: rendered with
# helm template and the installer's componentValues, each pull-secret path
# tied to the pod that uses it, plus what their values name:
# a bad or under-scoped token costs nothing (bench/ghcr_pull.py preflight;
# $OUT/ghcr-pull-preflight.json names charts, images and versions, never the
# token).
# First the installer's own composition render (bench/installer_render.py): every component the run's Installer CR
# enables, rendered with the spec of the CR a fresh install of these values writes, the cluster-state emission gate
# bypassed in that check's in-memory chart only, so a `fail` guard the composition templates reach fires here
# (bench/installer_render.py says what it cannot see). $OUT/installer-render.json.
s_registry() {
  write_installer_values
  installer_render_check || return 1
  local rc=0 ln override=()
  # run 26: the frontend image the run overrides is rendered and resolved too
  if [[ -n "$FRONTEND_TAG" ]]; then
    override=(--override "frontend=${FRONTEND_TAG}")
    log "frontend image override: componentValues.frontend.image.tag=${FRONTEND_TAG}, expected digest ${EXPECTED_FRONTEND_DIGEST} (gated before any load)"
  fi
  python3 -m bench.ghcr_pull preflight --env-file "$GHCR_PULL_ENV_FILE" --installer-pulled "$OUT/installer-pulled" \
      --values "$OUT/installer-values.yaml" --out "$OUT/ghcr-pull-preflight.json" \
      --budget-file "$REGISTRY_BUDGET" ${override[@]+"${override[@]}"} 2>"$KERR" || rc=$?
  while IFS= read -r ln; do
    if [[ -n "$ln" ]]; then log "$ln"; fi
  done < "$KERR"
  # run 25: exit 4 is NO ANSWER within the step's bound (bench/ghcr_pull.py EXIT_NO_ANSWER): whether the
  # token resolves them is unknown, and the line says so; exit 5 is a component the install runs that does
  # not render with the run's values (EXIT_UNRENDERED: on the cluster it fails the install); any other
  # failure is the registry's own answer
  case "$rc" in
    0) ;;
    5) record_failure "registry FAILED: a component this install runs cannot be rendered with the values the run installs with, so the install would fail on the cluster (above: the component and helm's error)"; return 1 ;;
    6) record_failure "registry FAILED: the registry was unreachable from this host (a name that cannot be looked up, a refused connection: above, per chart and image): not the token's fault and not a pin's, check this host's DNS and network"; return 1 ;;
    7) record_failure "registry FAILED: one registry host is unreachable while another answered (above: which host, per chart and image): this host's DNS and network are up, so check the pin that names that host, not this host and not the token"; return 1 ;;
    4) record_failure "registry FAILED: the registry gave NO ANSWER for some of this install's private charts and images within the step's bound (above: which call, how often): whether the ghcr pull token resolves them is unknown"; return 1 ;;
    *) record_failure "registry FAILED: the ghcr pull token does not resolve this install's private charts and images"; return 1 ;;
  esac
  # #1694: after the token resolved the charts (its own refusals keep their messages), every rendered spec against its chart's required list
  spec_required_check || return 1
  chart_render_check || return 1
}
# installer#614: cert-manager BEFORE the installer, exactly as krateo-057 has it
# (bench/cert_manager.py says what and why). Installer 0.3.506 ships it only
# under features.ingress, which the bench leaves off; the ClickHouse and
# MongoDB operators need cert-manager.io, so without it they and their 5
# dependents are never created (run 21: 33 of 40 declared components). 057
# has it only because it was installed there by hand, outside the installer.
# Both steps go away once the installer ships cert-manager itself.
# The readiness rules are untouched: the declared-vs-created count found this.
#
# s_cert_manager_source: BEFORE any cluster exists, in the dry pass too (a
# registry read, like s_source): the pinned chart is pulled, its archive's
# sha256 verified, and the Deployments and CRDs to wait for derived from it.
s_cert_manager_source() {
  local rc=0 ln
  python3 -m bench.cert_manager preflight --workdir "$OUT/cert-manager" \
      --out "$OUT/cert-manager-preflight.json" --budget-file "$REGISTRY_BUDGET" 2>"$KERR" || rc=$?
  while IFS= read -r ln; do
    if [[ -n "$ln" ]]; then log "$ln"; fi
  done < "$KERR"
  case "$rc" in      # run 26: exit 4 is NO ANSWER within the registry reads' bound, not a chart that fails
    0) ;;
    4) record_failure "cert-manager source FAILED: the registry gave NO ANSWER for the pinned chart within the registry reads' bound (above: which read, how often): whether it verifies is unknown"; return 1 ;;
    *) record_failure "cert-manager source FAILED: the pinned chart did not verify ($OUT/cert-manager-preflight.json)"; return 1 ;;
  esac
}
# cm_field <field>: one field of the preflight's record (a list, space-joined)
cm_field() {
  python3 -c 'import json, sys; v = json.load(open(sys.argv[1]))[sys.argv[2]]; print(" ".join(v) if isinstance(v, list) else v)' \
      "$OUT/cert-manager-preflight.json" "$1"
}
# installer_render_check: the installer's composition render of the CR this run's values write; the values'
# internalTls.certManagerNamespace must be in that CR and be cert-manager's --cluster-resource-namespace, as the
# bench's cert-manager step's verified render has it.
installer_render_check() {
  local rc=0 ln why
  python3 -m bench.installer_render check --installer-pulled "$OUT/installer-pulled" \
      --values "$OUT/installer-values.yaml" --cert-manager-preflight "$OUT/cert-manager-preflight.json" \
      --out "$OUT/installer-render.json" >"$OUT/.installer-render.out" 2>"$KERR" || rc=$?
  while IFS= read -r ln; do
    if [[ -n "$ln" ]]; then log "$ln"; fi
  done < "$OUT/.installer-render.out"
  rm -f "$OUT/.installer-render.out"
  (( rc == 0 )) && return 0
  why="$(sed -n 's/^refusing: //p' "$KERR" | head -1)"
  : > "$KERR"
  record_failure "registry FAILED: installer render: ${why:-bench.installer_render exited ${rc} ($OUT/installer-render.json)}"
  return 1
}
# spec_required_check (#1694): every component spec that render rendered, held to its pinned chart's values.schema.json `required` lists
# (bench/spec_required.py), so a CR the API server would refuse on the cluster ("spec.acme: Required value", run 34) fails here. The charts are
# read in-process with the ghcr pull token, by path. $OUT/spec-required.json.
spec_required_check() {
  local rc=0 ln why
  python3 -m bench.spec_required check --render "$OUT/installer-render.json" --installer-pulled "$OUT/installer-pulled" \
      --env-file "$GHCR_PULL_ENV_FILE" --cache-dir "$OUT/chart-cache" --out "$OUT/spec-required.json" >"$OUT/.spec-required.out" 2>"$KERR" || rc=$?
  while IFS= read -r ln; do
    if [[ -n "$ln" ]]; then log "$ln"; fi
  done < "$OUT/.spec-required.out"
  rm -f "$OUT/.spec-required.out"
  (( rc == 0 )) && return 0
  why="$(sed -n 's/^refusing: //p' "$KERR" | head -1)"
  : > "$KERR"
  record_failure "registry FAILED: spec required fields: ${why:-bench.spec_required exited ${rc} ($OUT/spec-required.json)}"
  return 1
}
# chart_render_check (#1702): every component the installer will create, its pinned chart rendered by `helm template` with the values the cluster
# would give it (the composition spec defaulted by the chart's own schema, the CDC's global values injected), so a chart `fail` chart-inspector
# would answer "400 TemplateRefused" to (run 34 attempt 6: builder-gate gate.yaml:27) refuses here (bench/chart_render.py). The archives are the
# required-fields check's cache. $OUT/chart-render.json.
chart_render_check() {
  local rc=0 ln why
  python3 -m bench.chart_render check --render "$OUT/installer-render.json" --installer-pulled "$OUT/installer-pulled" \
      --env-file "$GHCR_PULL_ENV_FILE" --cache-dir "$OUT/chart-cache" --out "$OUT/chart-render.json" \
      --answer-kinds-out "$OUT/answer-kinds.json" >"$OUT/.chart-render.out" 2>"$KERR" || rc=$?
  while IFS= read -r ln; do
    if [[ -n "$ln" ]]; then log "$ln"; fi
  done < "$OUT/.chart-render.out"
  rm -f "$OUT/.chart-render.out"
  (( rc == 0 )) && return 0
  why="$(sed -n 's/^refusing: //p' "$KERR" | head -1)"
  : > "$KERR"
  record_failure "registry FAILED: chart render: ${why:-bench.chart_render exited ${rc} ($OUT/chart-render.json)}"
  return 1
}
# s_cert_manager: the verified archive installed (never a second pull), then
# its Deployments Available and its CRDs Established, all under one bound
# (CERT_MANAGER_TIMEOUT_S); then the run's record, as helm reads it back,
# compared with 057's reading ($OUT/cert-manager.jsonl, the verdict's report).
s_cert_manager() {
  local t0=$SECONDS left chart values ns d c deps=() crds=()
  # the namespace is bench/cert_manager.py NAMESPACE, from the record (ONE definition: the installer's
  # internalTls.certManagerNamespace is written from it too, bench/installer_values.py)
  chart="$(cm_field chart_file)" && values="$(cm_field values_file)" && ns="$(cm_field namespace)" && [[ -n "$ns" ]] \
    || { record_failure "cert-manager FAILED: its preflight record is unreadable"; return 1; }
  for d in $(cm_field deployments); do deps+=("deployment/$d"); done
  for c in $(cm_field crds); do crds+=("crd/$c"); done
  (( ${#deps[@]} > 0 && ${#crds[@]} > 0 )) \
    || { record_failure "cert-manager FAILED: its preflight record names no Deployment or no CRD to wait for"; return 1; }
  run "${H[@]}" install cert-manager "$chart" -n "$ns" --create-namespace -f "$values" \
      --wait --timeout "${CERT_MANAGER_TIMEOUT_S}s" 2>"$KERR" \
    || { record_failure "cert-manager FAILED: helm install"; return 1; }
  left=$(( CERT_MANAGER_TIMEOUT_S - (SECONDS - t0) )); (( left > 0 )) || left=1
  run "${K[@]}" -n "$ns" wait --for=condition=Available --timeout="${left}s" "${deps[@]}" >/dev/null 2>"$KERR" \
    || { record_failure "cert-manager FAILED: its Deployments not Available within ${CERT_MANAGER_TIMEOUT_S}s"; return 1; }
  left=$(( CERT_MANAGER_TIMEOUT_S - (SECONDS - t0) )); (( left > 0 )) || left=1
  run "${K[@]}" wait --for=condition=Established --timeout="${left}s" "${crds[@]}" >/dev/null 2>"$KERR" \
    || { record_failure "cert-manager FAILED: its CRDs not Established within ${CERT_MANAGER_TIMEOUT_S}s"; return 1; }
  if [[ "$DRY" == "1" ]]; then
    log "DRY: helm list / get values -n $ns -> python3 -m bench.cert_manager record -> $OUT/cert-manager.jsonl"
    return 0
  fi
  # the readback, under what is left of the step's one bound
  left=$(( CERT_MANAGER_TIMEOUT_S - (SECONDS - t0) )); (( left > 0 )) || left=1
  bounded "$left" "${H[@]}" list -n "$ns" -o json > "$OUT/cert-manager-helm-list.json" 2>"$KERR" \
    || { record_failure "cert-manager FAILED: helm list (within ${CERT_MANAGER_TIMEOUT_S}s)"; return 1; }
  left=$(( CERT_MANAGER_TIMEOUT_S - (SECONDS - t0) )); (( left > 0 )) || left=1
  bounded "$left" "${H[@]}" get values cert-manager -n "$ns" -o json > "$OUT/cert-manager-helm-values.json" 2>"$KERR" \
    || { record_failure "cert-manager FAILED: helm get values (within ${CERT_MANAGER_TIMEOUT_S}s)"; return 1; }
  local rc=0 ln
  python3 -m bench.cert_manager record --preflight "$OUT/cert-manager-preflight.json" \
      --helm-list "$OUT/cert-manager-helm-list.json" --helm-values "$OUT/cert-manager-helm-values.json" \
      --out "$OUT/cert-manager.jsonl" 2>"$KERR" || rc=$?
  while IFS= read -r ln; do
    if [[ -n "$ln" ]]; then log "$ln"; fi
  done < "$KERR"
  (( rc == 0 )) || { record_failure "cert-manager FAILED: the installed release does not mirror krateo-057's"; return 1; }
}
s_install() {
  [[ -s "$OUT/installer-values.yaml" ]] || write_installer_values
  # #1276: krateo-system before anything of the install exists in it
  tracing_preinstall
  # registryAuth's token Secret, created BEFORE the install renders: the installer derives the
  # image-pull Secret from it (as on 057). The token goes through a pipe into kubectl's stdin:
  # never argv, a variable, a log, a file or the run dir.
  if [[ "$DRY" == "1" ]]; then
    log "DRY: kubectl create namespace krateo-system; bench.ghcr_pull token | kubectl -n krateo-system create secret generic krateo-agentiko-pull --from-file=token=/dev/stdin"
  else
    run "${K[@]}" create namespace krateo-system
    log "RUN: bench.ghcr_pull token | kubectl -n krateo-system create secret generic krateo-agentiko-pull --from-file=token=/dev/stdin"
    python3 -m bench.ghcr_pull token --env-file "$GHCR_PULL_ENV_FILE" \
      | "${K[@]}" -n krateo-system create secret generic krateo-agentiko-pull --from-file=token=/dev/stdin \
          >/dev/null 2>"$KERR" \
      || { record_failure "install FAILED: creating the ghcr pull Secret"; return 1; }
  fi
  # #1335 follow-up (R6): the installer is installed from the chart s_source pulled and verified
  # (INSTALLER_VERSION, its pins checked), never read from the registry a second time once the cluster
  # exists: a registry with no answer here would cost a paid cluster, and the copy is the one checked
  local INSTALLER_LOCAL="$OUT/installer-pulled/${INSTALLER_CHART##*/}"
  if [[ ! -f "$INSTALLER_LOCAL/Chart.yaml" ]]; then
    record_failure "install FAILED: the verified installer chart is not at $INSTALLER_LOCAL (s_source pulls it)"
    return 1
  fi
  # registryAuth.username through a pipe into helm's `-f -` (helm reads that
  # values document from stdin): no file holds it, so no exit path can leave
  # one behind (#1007 review F2)
  if [[ "$DRY" == "1" ]]; then
    run "${H[@]}" install installer "$INSTALLER_LOCAL" \
        -n krateo-system --create-namespace -f "$OUT/installer-values.yaml" -f - \
        --wait --timeout "${INSTALL_TIMEOUT_S}s"
    return
  fi
  python3 -m bench.ghcr_pull username --env-file "$GHCR_PULL_ENV_FILE" \
    | run "${H[@]}" install installer "$INSTALLER_LOCAL" \
        -n krateo-system --create-namespace -f "$OUT/installer-values.yaml" -f - \
        --wait --timeout "${INSTALL_TIMEOUT_S}s"
}
s_verify483() {
  # installer#483 acceptance. Items 1-4 gate (a FAIL aborts the run with
  # diagnostics before teardown); item 5 is recorded only.
  run python3 -m bench.diag606 verify483 --kubeconfig "$KCFG" --context "$KCTX" \
      --installer-chart "$OUT/installer-pulled" --out "$OUT/verify483.json"
}
# platform_definitions <platform_end|teardown>: every RestDefinition and
# CompositionDefinition (its create markers, Ready/Synced, what it manages;
# WEDGED = a pending create past provider-runtime's recovery window) and the
# oasgen-provider / core-provider logs IN FULL, appended to
# platform-definitions.jsonl (evaluate's platform section) and kept under
# platform-logs/<at>/. Evidence: it never fails the run.
platform_definitions() {
  local at="$1"
  if [[ "$DRY" == "1" ]]; then
    log "DRY: python3 -m bench.diag606 definitions --at $at --out $OUT/platform-definitions.jsonl --logs-dir $OUT/platform-logs/$at (capped at ${DEFS_CAP_S}s)"
    return 0
  fi
  python3 -m bench.diag606 definitions --kubeconfig "$KCFG" --context "$KCTX" --at "$at" \
      --out "$OUT/platform-definitions.jsonl" --logs-dir "$OUT/platform-logs/$at" --redact "$PW" >&2 \
    || log "platform definitions at ${at}: not recorded (exit $?)"
}
# capped_definitions <at>: platform_definitions under DEFS_CAP_S; a cap hit is
# said loudly and recorded, so an incomplete record never reads as a whole one
capped_definitions() {
  local at="$1"
  capped "$DEFS_CAP_S" "platform definitions at ${at}" platform_definitions "$at"
  if [[ "$CAPPED_HIT" == "1" ]]; then
    log "PLATFORM DEFINITIONS CAP HIT at ${at}: stopped after ${DEFS_CAP_S}s; its record and the controller logs may be incomplete or missing"
    printf '{"kind": "platform_definitions_cap", "at": "%s", "cap_s": %s, "t": %s}\n' \
        "$at" "$DEFS_CAP_S" "$(date +%s)" >> "$OUT/platform-definitions.jsonl"
  fi
}
# wait_portal_origin (#1005): the frontend's live config.json must name ONE
# origin for snowplow, authn and sse-proxy, at 057's paths (load606
# portal-origin). Two hops: the installer's cdc renders the Frontend
# composition's spec.config from a lookup of the platform gateway's address
# on every resync, then the frontend's cdc renders frontend-config-vars. The
# gate's OWN window (bench/origin_gate.py), never what the platform's earlier
# waits left: up to ENDPOINT_WAIT_S for the gateway's address, then 2 x the
# installer cdc's EFFECTIVE resync (read from the cluster by the cdc's own
# semantics) + one poll, from the latest reading with the address. A resync
# that cannot be honoured (an ambiguous cdc, one that cannot start, or a
# window past what the TTL holds) stops it at once. Every poll records three
# read-only readings (the gateway's address, what the installer RENDERED into
# the Frontend composition, the cdc's availability), and a gate that runs out
# names its failure from the last one.
PORTAL_GATEWAY_SVC="krateo-agent-gateway-platform"   # internalDataPlane: <gatewayRef>-platform carries the portal (installer compositions.yaml)
wait_portal_origin() {
  local why="" t0 now t_addr="" end resync_s resync_src refuse v rc_d rc_c rc_g rc_f g="$OUT/.gate"
  if [[ "$DRY" == "1" ]]; then
    log "DRY: read the installer cdc's resync interval; read $FRONTEND_CONFIGMAP config.json until load606 portal-origin --routes $OUT/portal-routes.json passes (gateway $PORTAL_GATEWAY_SVC address, then 2 x resync) -> $OUT/portal-origin.env"
    # the dry origin, with snowplow at the path the chart's table gives it
    python3 -c 'import json, sys
t = json.load(open(sys.argv[1]))
print("export PORTAL_ORIGIN=http://dry-run-gateway PORTAL_SNOWPLOW_URL=http://dry-run-gateway" + t["paths"][t["snowplow_key"]])' \
        "$OUT/portal-routes.json" > "$OUT/portal-origin.env"
    # shellcheck disable=SC1091
    source "$OUT/portal-origin.env"
    return 0
  fi
  mkdir -p "$g"; rm -f "$g/clock"
  t0="$(python3 -m bench.origin_gate now --state "$g/clock")"
  rc_d=0; rc_c=0
  "${K[@]}" -n krateo-system get deploy -o json > "$g/deploy.json" 2>"$g/err" || rc_d=$?
  "${K[@]}" -n krateo-system get configmap -o json > "$g/cm.json" 2>>"$g/err" || rc_c=$?
  python3 -m bench.origin_gate resync --deployments "$g/deploy.json" --deployments-rc "$rc_d" \
      --configmaps "$g/cm.json" --configmaps-rc "$rc_c" --errors "$g/err" > "$OUT/portal-origin-resync.json"
  rm -f "$g/cm.json"
  refuse="$(python3 -c 'import json, sys; print(json.load(open(sys.argv[1]))["refuse"] or "")' "$OUT/portal-origin-resync.json")"
  if [[ -n "$refuse" ]]; then
    record_failure "portal origin FAILED: the installer cdc's resync cannot be honoured: $refuse" || true
    return 1
  fi
  resync_s="$(python3 -c 'import json, math, sys; print(math.ceil(json.load(open(sys.argv[1]))["seconds"]))' "$OUT/portal-origin-resync.json")"
  resync_src="$(python3 -c 'import json, sys; print(json.load(open(sys.argv[1]))["source"])' "$OUT/portal-origin-resync.json")"
  log "portal origin gate: the installer cdc resyncs every ${resync_s}s (${resync_src}); window: up to ${ENDPOINT_WAIT_S}s for the gateway's address, then 2 x ${resync_s}s + one ${PLATFORM_POLL_S}s poll"
  # #1006 F8: a resync past the budget's term widens the window into the TTL's
  # slack (the derived TTL cannot know it: it is read after the cluster
  # exists). Within the slack: said; past it: the reaper could take the
  # cluster mid-run, so the run stops here.
  if (( resync_s > ORIGIN_RESYNC_BUDGET_S )); then
    if (( 2 * (resync_s - ORIGIN_RESYNC_BUDGET_S) > TTL_SLACK_S )); then
      record_failure "portal origin FAILED: the installer cdc resyncs every ${resync_s}s: its window exceeds the run budget's ${ORIGIN_RESYNC_BUDGET_S}s term by more than the TTL's ${TTL_SLACK_S}s slack" || true
      return 1
    fi
    log "WARNING: the cdc's resync (${resync_s}s) exceeds the run budget's ${ORIGIN_RESYNC_BUDGET_S}s: the gate's window runs into the TTL's ${TTL_SLACK_S}s slack"
  fi
  : > "$OUT/portal-origin-wait.jsonl"
  while :; do
    "${K[@]}" -n krateo-system get configmap "$FRONTEND_CONFIGMAP" \
        -o 'jsonpath={.data.config\.json}' > "$OUT/frontend-config.json" 2>"$KERR" || true
    if python3 -m bench.load606 portal-origin --routes "$OUT/portal-routes.json" < "$OUT/frontend-config.json" \
        > "$OUT/portal-origin.env" 2>"$OUT/.portal-origin.err"; then
      # shellcheck disable=SC1091
      source "$OUT/portal-origin.env"
      log "portal origin (config.json): $PORTAL_ORIGIN; snowplow at $PORTAL_SNOWPLOW_URL"
      rm -rf "$g"
      return 0
    fi
    why="$(cut -c1-600 "$OUT/.portal-origin.err")"
    rc_g=0; rc_f=0; rc_d=0
    "${K[@]}" -n krateo-system get svc "$PORTAL_GATEWAY_SVC" -o json > "$g/svc.json" 2>"$g/svc.err" || rc_g=$?
    "${K[@]}" -n krateo-system get frontends.composition.krateo.io -o json > "$g/fe.json" 2>"$g/fe.err" || rc_f=$?
    "${K[@]}" -n krateo-system get deploy -o json > "$g/deploy.json" 2>/dev/null || rc_d=$?
    (( rc_d == 0 )) || : > "$g/deploy.json"
    "${K[@]}" -n krateo-system get installers.composition.krateo.io -o json > "$g/installers.json" 2>/dev/null \
      || : > "$g/installers.json"
    now="$(python3 -m bench.origin_gate now --state "$g/clock")"
    python3 -m bench.origin_gate reading --t "$now" --gateway-json "$g/svc.json" --gateway-rc "$rc_g" \
        --gateway-err "$g/svc.err" --frontends-json "$g/fe.json" --frontends-rc "$rc_f" --frontends-err "$g/fe.err" \
        --deployments-json "$g/deploy.json" --installers-json "$g/installers.json" \
        --routes "$OUT/portal-routes.json" >> "$OUT/portal-origin-wait.jsonl"
    # the installer rendered every URL on one origin, and a path that is not its own chart's route: no
    # wait resolves that, so the gate stops here (its verdict says which two things disagree)
    if python3 -c 'import json, sys
rows = [json.loads(x) for x in open(sys.argv[1]) if x.strip()]
sys.exit(0 if rows and rows[-1].get("rendered") == "wrong_paths" else 1)' "$OUT/portal-origin-wait.jsonl"; then
      log "portal not same-origin, and waiting cannot fix it: $why"
      break
    fi
    # the window counts from when the current address was first read: a reading of NO address
    # restarts it; one that could not be taken (a transient API error) does not (#1006 R2-1)
    t_addr="$(python3 -m bench.origin_gate address-since --readings "$OUT/portal-origin-wait.jsonl")"
    end="$(python3 -m bench.origin_gate deadline --t0 "$t0" --t-addr "$t_addr" --resync "$resync_s" \
        --poll "$PLATFORM_POLL_S" --lb-wait "$ENDPOINT_WAIT_S")"
    python3 -c 'import sys; sys.exit(0 if float(sys.argv[1]) < float(sys.argv[2]) else 1)' "$now" "$end" || break
    log "portal not same-origin yet: $why"
    sleep "$PLATFORM_POLL_S"
  done
  v="$(python3 -m bench.origin_gate verdict --readings "$OUT/portal-origin-wait.jsonl" \
      --resync "$OUT/portal-origin-resync.json" --why "${why:-config.json unreadable}" \
      --routes "$OUT/portal-routes.json")"
  rm -rf "$g"
  record_failure "portal origin FAILED: $(python3 -c 'import json, sys; v = json.loads(sys.argv[1]); print(v["kind"] + ": " + v["message"])' "$v")" || true
  return 1
}
s_wait_platform() {
  # Polled, not a blind wait: prints which components are Ready (and why the
  # others are not) every PLATFORM_POLL_S, so a stall shows WHERE.
  # The pulled chart (source step) gives inst.coreFeatures: what the
  # Installer CR declares is read with the chart's own feature rule.
  # The components it declares must be exactly the ones this run's values
  # rendered before any cluster (installer-render.json, #1598): a feature the
  # CR lost on the way would otherwise only shorten what is waited for.
  # Its failure is NAMED (platform-reason.txt): a pod whose image cannot be
  # pulled is reported with its image and the pull Secrets it references at
  # the poll it appears, and is the failure's reason, not "timeout".
  local prc=0
  rm -f "$OUT/platform-reason.txt"
  run python3 -m bench.diag606 wait-installer --kubeconfig "$KCFG" \
      --context "$KCTX" --timeout-s "$PLATFORM_TIMEOUT_S" \
      --interval-s "$PLATFORM_POLL_S" --installer-chart "$OUT/installer-pulled" \
      --rendered "$OUT/installer-render.json" --reason-out "$OUT/platform-reason.txt" || prc=$?
  # the platform step's end, READY or not: a platform that never got ready is
  # the case the definitions and the controller logs explain
  capped_definitions platform_end
  if (( prc != 0 )); then
    record_failure "platform FAILED: $(cat "$OUT/platform-reason.txt" 2>/dev/null || echo "wait-installer exited $prc with no reason")" || true
    return "$prc"
  fi
  # NEVER wait on the umbrella Installer being Ready: on a credential-free
  # bench it never is (github-provider-kog stays 401, installer#484). Wait on
  # the specific components the bench uses: their Deployments Available and
  # their Services present (checked by the env step).
  run "${K[@]}" -n krateo-system wait --for=condition=Available \
      $(printf 'deploy/%s ' $REQUIRED_DEPLOYMENTS) --timeout="${DEPLOY_WAIT_S}s"
  wait_portal_origin || return 1
  # Record WHERE snowplow runs: a pod outside the dedicated pool shares CPU.
  run "${K[@]}" -n krateo-system get pods -l app.kubernetes.io/name=snowplow \
      -o wide | tee -a "$OUT/snowplow-placement.txt" || true
}
s_env() {
  # ENDPOINT_MODE=incluster (default): Service DNS for the in-cluster Jobs —
  # every step that talks HTTP to snowplow/authn runs in-cluster, so no
  # external IP is needed (run 5: LBs pending, IN_USE_ADDRESSES quota).
  # ENDPOINT_MODE=external: LoadBalancer IPs with a bounded, reporting wait.
  log "endpoint mode: $ENDPOINT_MODE"
  if [[ "$DRY" == "1" ]]; then
    log "DRY: python3 -m bench.gke gke-env --name $RUN_NAME --mode $ENDPOINT_MODE > $OUT/env.sh"
    printf 'export SNOWPLOW_URL=http://snowplow.krateo-system.svc:8081 AUTHN_URL=http://authn.krateo-system.svc:8082\n' > "$OUT/env.sh"
  else
    python3 -m bench.gke gke-env --name "$RUN_NAME" --project "$PROJECT" --zone "$ZONE" \
        --mode "$ENDPOINT_MODE" --wait-s "$ENDPOINT_WAIT_S" \
        --interval-s "$ENDPOINT_POLL_S" > "$OUT/env.sh"
  fi
  # shellcheck disable=SC1091
  source "$OUT/env.sh"
  # gke-env re-exports these; re-assert the pin regardless of what it printed.
  export KUBECONFIG="$KCFG" BENCH_GKE_CONTEXT="$KCTX" EXPECTED_IMAGE_TAG="$SNOWPLOW_TAG"
  # The platform is up: snowplow's log is streamed from here to collect, and
  # the API server's flow control sampled (#919) — in-cluster, by the observer
  # on the loadgen node (#1297), never from this machine.
  # #1297 review M1: the loadgen node can hold data606's need (run 23's share) in its live room,
  # checked before the observer and long before the data load; s_data checks it again before it applies
  if [[ "$DRY" == "1" ]]; then log "DRY: loadgen room (env): the live loadgen node's allocatable - what the scheduler counts against it - the observer's, refused when it does not hold data606's need (run 23's share)"
  else loadgen_room env "$OUT/.loadgen-room-env.json" || return 1; fi
  start_observer || return 1
  apf_preflight || return 1
  start_netns_sampler
  flowcontrol_attribution || return 1
  otlp_receiver_gate || return 1
}
# otlp_receiver_gate (#1575): where the run's values give the node-local OTLP agent the snowplow pool's
# toleration (bench/installer_component_values.py: only where the installer can express it, and then
# snowplow's OTLP switches are 057's), an agent must be Running and Ready on snowplow's node before any
# load, or the env step fails: snowplow would export into a closed port. Where the values carry no such
# toleration the bench's recorded deviation says so, and nothing is read. $OUT/otlp-receiver.json.
otlp_receiver_gate() {
  local line rc=0
  if [[ "$DRY" == "1" ]]; then
    log "DRY: python3 -m bench.tracing receiver-gate --values $OUT/installer-values.yaml --out $OUT/otlp-receiver.json -- ${K[*]} (an OTLP agent on snowplow's node, required where the run's values give it the snowplow pool's toleration)"
    return 0
  fi
  line="$(bounded "$COLLECT_TIMEOUT_S" python3 -m bench.tracing receiver-gate --values "$OUT/installer-values.yaml" \
            --out "$OUT/otlp-receiver.json" --selector "$SNOWPLOW_POD_SELECTOR" --timeout-s "$COLLECT_TIMEOUT_S" \
            -- "${K[@]}" 2>"$KERR")" || rc=$?
  if (( rc == 0 )); then
    log "$line"
    return 0
  fi
  record_failure "env FAILED: ${line:-the OTLP receiver on the snowplow node could not be read: $(kerr_line)}"
  return 1
}
# start_netns_sampler (#1089): the TCP path under snowplow, from here (the boot
# included) to collect — every TOP_POLL_S, ONE pod on the snowplow node
# (hostPID + hostNetwork, CAP_SYS_PTRACE only, reading /proc: the snowplow image has
# no shell) records each pod network namespace's SYN retransmits / retransmitted
# segments and the node's conntrack failures into its /out/netns.jsonl
# (bench/netns606.py). Report only: a sampler that cannot start never stops the
# run, and its figures read UNMEASURED.
start_netns_sampler() {
  if [[ "$DRY" == "1" ]]; then
    log "DRY: netns606 Job on the snowplow pool (hostPID, hostNetwork; /proc only, every ${TOP_POLL_S}s) -> /out/netns.jsonl"
    return 0
  fi
  python3 -m bench.netns606 render --every-s "$TOP_POLL_S" > "$OUT/netns-job.yaml"
  kapply "$OUT/netns-job.yaml" \
    || log "WARNING: the netns606 sampler could not be applied: the TCP path under snowplow will read UNMEASURED"
}
# flowcontrol_attribution (#922 F3, #924 review M2/M3): which APF flow schema
# serves snowplow's ServiceAccount, the requests it sends as a bench user, and
# the bench's own drivers — ASKED of the API server (one LIST as each, by
# kubectl impersonation; the response's X-Kubernetes-PF-* headers), never
# re-derived. Each then gets a FlowSchema of its own at the priority level it
# landed in (one precedence below the schema that took it: same level, same
# queuing), applied through kapply, and a second probe proves each lands in
# its own schema — so the figures under snowplow's schemas are snowplow's
# alone, and the bench's churn is apart. bench/flowcontrol.py; names only are
# recorded. Without it the run's #922 figures cannot be attributed: the step
# fails, before the data load is paid for.
flowcontrol_attribution() {
  local fc=(python3 -m bench.flowcontrol --users "$USERS" --namespaces "$NAMESPACES"
            --timeout-s "$COLLECT_TIMEOUT_S")
  if [[ "$DRY" == "1" ]]; then
    log "DRY: ${fc[*]} probe -> bench-flowschemas.yaml (kapply) -> verify -> $OUT/flowcontrol-config.jsonl"
    return 0
  fi
  "${fc[@]}" probe --out "$OUT/.flowcontrol-probe.json" -- "${K[@]}" 2>"$KERR" \
    || { record_failure "flow control FAILED: the API server's APF classification could not be read"; return 1; }
  "${fc[@]}" render --probe "$OUT/.flowcontrol-probe.json" > "$OUT/bench-flowschemas.yaml" 2>"$KERR" \
    || { record_failure "flow control FAILED: rendering the bench FlowSchemas"; return 1; }
  kapply "$OUT/bench-flowschemas.yaml"
  if ! "${fc[@]}" verify --probe "$OUT/.flowcontrol-probe.json" -- "${K[@]}" > "$OUT/flowcontrol-config.jsonl" 2>"$KERR"; then
    record_failure "flow control FAILED: an identity does not land in its bench FlowSchema: $(cut -c1-600 "$OUT/flowcontrol-config.jsonl")" || true
    return 1
  fi
  log "flow control: $(cut -c1-600 "$OUT/flowcontrol-config.jsonl")"
}
# run_preflight_job <job> <out.jsonl> <what>: wait (PREFLIGHT_TIMEOUT_S) for
# an applied preflight Job, keep its record, and refuse the run when it
# refused (naming what) or did not finish.
run_preflight_job() {
  local job="$1" out="$2" what="$3"
  [[ "$job" == preflight606 ]] || kapply "${out%.jsonl}-job.yaml"
  local deadline=$(( $(date +%s) + PREFLIGHT_TIMEOUT_S )) ok="" failed=""
  while (( $(date +%s) < deadline )); do
    ok="$("${K[@]}" -n bench-loadgen get job "$job" -o 'jsonpath={.status.succeeded}' 2>/dev/null || true)"
    failed="$("${K[@]}" -n bench-loadgen get job "$job" -o 'jsonpath={.status.failed}' 2>/dev/null || true)"
    [[ -n "$ok" && "$ok" != "0" ]] && break
    [[ -n "$failed" && "$failed" != "0" ]] && break
    sleep "$PREFLIGHT_POLL_S"
  done
  "${K[@]}" -n bench-loadgen logs "job/$job" > "$out" 2>&1 || true
  local summary why
  summary="$(python3 -m bench.load606 preflight-summary < "$out" 2>&1 || true)"
  printf '%s\n' "$summary" >&2
  if [[ -n "$failed" && "$failed" != "0" ]]; then
    # name WHAT was refused (run 17: "(sidebar menu) -> None: the shell
    # rendered no sidebar Menu with routes" was logged as an unserved type / 404)
    why="$(printf '%s\n' "$summary" | sed -n 's/^\[preflight\] REFUSED //p' | awk 'NR<=3' | tr '\n' ';')"
    log "PREFLIGHT REFUSED: ${why:-no refusal line (the preflight Job failed without a result)} (${what}) — see $out"
    return 1
  fi
  if [[ -z "$ok" || "$ok" == "0" ]]; then
    log "PREFLIGHT did not finish within ${PREFLIGHT_TIMEOUT_S}s (${what}): $(job_pod_why "$job")"
    return 1
  fi
  log "preflight OK (${what}: the boot root answered 200; a product error of any other call, if any, is recorded, not fatal)"
}
# s_psi (#1042): right after the loadgen node exists, before any install or
# drive time: the browser's starvation evidence needs what the gate reads. A
# container on the loadgen pool (the browser's pin) reads its cgroup's
# cpu.pressure, the node's /proc/stat, and /proc/self/cgroup (`0::/`: its
# cgroup is its own); any of them missing refuses the run here, with the
# reason, and teardown runs as for any failed step. The Job is deleted once
# read.
s_psi() {
  if [[ "$LOAD_DRIVER" != "k6" ]]; then
    log "psi: not checked (LOAD_DRIVER=${LOAD_DRIVER}: no browser, no starvation gate)"
    return 0
  fi
  if [[ "$DRY" == "1" ]]; then
    log "DRY: psi606 Job on the loadgen pool reads cpu.pressure, /proc/stat and /proc/self/cgroup -> $OUT/psi.jsonl"
    return 0
  fi
  python3 -m bench.k6_job psi-job > "$OUT/psi-job.yaml"
  kapply "$OUT/psi-job.yaml"
  local deadline=$(( $(date +%s) + PREFLIGHT_TIMEOUT_S )) ok="" failed="" why rc=0
  while (( $(date +%s) < deadline )); do
    ok="$("${K[@]}" -n bench-loadgen get job psi606 -o 'jsonpath={.status.succeeded}' 2>/dev/null || true)"
    failed="$("${K[@]}" -n bench-loadgen get job psi606 -o 'jsonpath={.status.failed}' 2>/dev/null || true)"
    [[ -n "$ok" && "$ok" != "0" ]] && break
    [[ -n "$failed" && "$failed" != "0" ]] && break
    sleep "$PREFLIGHT_POLL_S"
  done
  if [[ -z "$ok" || "$ok" == "0" ]] && [[ -z "$failed" || "$failed" == "0" ]]; then
    why="$(job_pod_why psi606)"
    : > "$KERR"          # the reason is what the API server said, in the line
    "${K[@]}" -n bench-loadgen delete job psi606 --wait=false >/dev/null 2>&1 || true
    record_failure "psi FAILED: the psi606 Job did not finish within ${PREFLIGHT_TIMEOUT_S}s (${why}): the browser's starvation evidence could not be checked; refused before any drive time" || true
    return 1
  fi
  "${K[@]}" -n bench-loadgen logs job/psi606 > "$OUT/psi.jsonl" 2>&1 || true
  "${K[@]}" -n bench-loadgen delete job psi606 --wait=false >/dev/null 2>&1 || true
  why="$(python3 -m bench.k6_job psi-check < "$OUT/psi.jsonl")" || rc=$?
  if (( rc != 0 )); then
    record_failure "psi FAILED: the loadgen node's kernel does not give the browser's starvation evidence (${why}): every judged page load would be UNMEASURED; refused before any drive time" || true
    return 1
  fi
  log "psi: readable on the loadgen node (${why})"
}
# portal_readers_live (run 26j, review of #1471): the grant the source stage held against the CHARTS, read
# from the LIVE cluster before any load, in the rehearsal and in every measuring run: the Installer CR
# carries the reader group, the Portal CR carries it (an installer that drops a nested componentValues key
# without a default never passes it on: installer #173/#174), and in krateo-system a RoleBinding binds the
# group to what the chart's reader template grants. The listing goes through a pipe, never a file (the
# Installer CR carries the registry username); $OUT/portal-readers-live.json keeps the reader groups and the
# group's bindings only. Any link missing refuses the arm, naming which.
portal_readers_live() {
  local line rc=0
  line="$(bounded "$COLLECT_TIMEOUT_S" "${K[@]}" --request-timeout="${COLLECT_TIMEOUT_S}s" -n krateo-system get \
            installers.composition.krateo.io,portals.composition.krateo.io,roles,rolebindings -o json 2>"$KERR" \
          | python3 -m bench.portal_readers live --record "$OUT/portal-readers.json" \
              --out "$OUT/portal-readers-live.json")" || rc=$?
  log "$line"
  (( rc == 0 )) && return 0
  record_failure "preflight FAILED before any load: the portal's shell is not granted to the bench's base group on the live cluster ($OUT/portal-readers-live.json)"
}
# preflight_user: the bench's own preflight user, made once a run (the rehearsal's preflight runs in
# its own step)
PREFLIGHT_USER_MADE=""
preflight_user() {
  [[ -z "$PREFLIGHT_USER_MADE" ]] || return 0
  run python3 -m bench data606-preflight-user >&2 || return 1
  PREFLIGHT_USER_MADE=1
}
# debug_reader (snowplow #1365: /debug is authorized by RBAC as a non-resource request, in every image
# after 1.12.70): the ONE identity every /debug read of the run is done as (the Go runtime read, mem606,
# the driver's sampler, the browser's learned-class counters, the full-widen watch), with its
# ClusterRole (get on exactly the bench's /debug paths) bound to its own group: bench/rbac_model.py THE
# DEBUG READER. No measured user holds a /debug grant. Made once a run, before the first /debug read.
DEBUG_READER_MADE=""
debug_reader() {
  [[ -z "$DEBUG_READER_MADE" ]] || return 0
  run python3 -m bench data606-debug-reader >&2 || return 1
  DEBUG_READER_MADE=1
}
s_preflight() {
  # SECONDS-scale, right after env and BEFORE stamping or any login burst
  # (run 6 discovered stale page roots 54 minutes in). The boot root is the
  # frontend's own config.json INIT — never a hard-coded page name.
  if [[ "$DRY" == "1" ]]; then
    log "DRY: kubectl -n krateo-system get installers.composition.krateo.io,portals.composition.krateo.io,roles,rolebindings -o json | python3 -m bench.portal_readers live --record $OUT/portal-readers.json --out $OUT/portal-readers-live.json (the arm is refused unless all three links carry the grant)"
    log "DRY: read frontend-config-vars config.json -> PORTAL_INIT; preflight606 Job"
    # the identities this step makes, said in the dry pass too (each prints its command)
    preflight_user
    debug_reader
    export PORTAL_INIT="/call?resource=layouts&apiVersion=widgets.templates.krateo.io/v1beta1&name=app-shell&namespace=krateo-system"
    export PORTAL_FRONTEND_NS=krateo-system PORTAL_BUILDERS_NS=krateo-system
    return 0
  fi
  portal_readers_live || return 1
  "${K[@]}" -n krateo-system get configmap "$FRONTEND_CONFIGMAP" \
      -o 'jsonpath={.data.config\.json}' > "$OUT/frontend-config.json"
  python3 -m bench.load606 portal-config < "$OUT/frontend-config.json" > "$OUT/portal.env"
  # shellcheck disable=SC1091
  source "$OUT/portal.env"
  log "portal boot root (config.json INIT): $PORTAL_INIT"
  preflight_user
  debug_reader
  # #1717: the same Job reads the SUT's tracked expvar families as the debug reader (made above) and refuses a
  # declared one the SUT does not publish
  local fam_args=()
  local f
  for f in $EXPECTED_EXPVAR_FAMILIES; do fam_args+=(--expect-family "$f"); done
  python3 -m bench.load606_job --preflight-only --snowplow-url "$SNOWPLOW_URL" \
      --authn-url "$AUTHN_URL" --password "$PW" --init "$PORTAL_INIT" \
      --frontend-ns "$PORTAL_FRONTEND_NS" --builders-ns "$PORTAL_BUILDERS_NS" \
      --check-families ${fam_args[@]+"${fam_args[@]}"} \
      > "$OUT/preflight-job.yaml"
  kapply "$OUT/preflight-job.yaml"
  run_preflight_job preflight606 "$OUT/preflight.jsonl" "the run" || return 1
  local r
  while IFS= read -r r; do [[ -n "$r" ]] && COMPOSITE_ROUTES+=("$r"); done \
    < <(python3 -m bench.load606 preflight-composite < "$OUT/preflight.jsonl")
  if (( COMPOSITE_BURST_USERS > 0 )) && (( ${#COMPOSITE_ROUTES[@]} == 0 )); then
    # refused HERE, before data and reboot: the k6 driver cannot render a
    # composite burst without a composite route (bench/k6_job.py k6_config
    # raises at the measure step), and load606's would record only FAILED
    # navigations
    log "PREFLIGHT REFUSED: COMPOSITE_BURST_USERS=${COMPOSITE_BURST_USERS} but the live menu has no composite page (bench.load606 composite_routes found none) — see $OUT/preflight.jsonl"
    return 1
  fi
  log "composite pages for the cold burst: ${COMPOSITE_ROUTES[*]:-NONE}"
}
s_data() {
  # Data stamping is kubectl-only. User LOGINS need authn over HTTP: in
  # in-cluster mode they are deferred to the in-cluster driver.
  # #1297: data606 runs IN-CLUSTER, as a Job on the loadgen node under its own
  # ServiceAccount (bench/incluster.py), with exactly the arguments it ran
  # with here; its proof and its log come back into OUT (data-proof.json,
  # data606/), its Job, ServiceAccount and RBAC are deleted, and its pod is
  # gone before the step ends (the drivers come after it, on the same node).
  local login=() args mf="$OUT/data606-job.yaml"
  [[ "$ENDPOINT_MODE" == "incluster" ]] && login=(--no-login)
  args=(--scale "$SCALE" --users "$USERS" --namespaces "$NAMESPACES" --hold-probe-wait-s "$HOLD_PROBE_WAIT_S"
        ${login[@]+"${login[@]}"})
  # shellcheck disable=SC2206
  [[ "$FRESH_MODES" == "annotation" ]] || args+=(--fresh-modes $FRESH_MODES)
  if [[ "$DRY" == "1" ]]; then
    log "DRY: ${INC[*]} render-data606 --context $KCTX --timeout-s $DATA_TIMEOUT_S --room <the live loadgen node's room: allocatable - what the scheduler counts - the observer; data606 requests its need (run 23's share), refused when the room does not hold it> -- ${args[*]} > $mf; kapply; the pod on the loadgen node; wait for /out/done; copy /out -> $OUT/data606 (data-proof.json); delete the Job, its ServiceAccount and RBAC"
  else
    # its requests: its need, once the live loadgen node's room (the observer there included) holds it
    loadgen_room data "$OUT/loadgen-room.json" || return 1
    "${INC[@]}" render-data606 --context "$KCTX" --timeout-s "$DATA_TIMEOUT_S" --linger-s "$COLLECT_CAP_S" \
        --room "$OUT/loadgen-room.json" -- "${args[@]}" > "$mf"
    : > "$OUT/.data606-applied"     # from here the teardown collects and deletes it, whatever happens
    kapply "$mf"
    if ! incluster_started data606 "$mf" "$PREFLIGHT_TIMEOUT_S" || ! data606_wait; then
      data606_finish || true
      return 1
    fi
    data606_finish || return 1
  fi
  if [[ "$LOAD_DRIVER" == "k6" ]]; then fresh_classes_create || return 1; fi
}
# fresh_classes_create (#935): the fresh identity classes each Chrome session
# switches to through the run (bench/fresh_classes.py: a new user per class,
# never logged in, and a RoleBinding naming it alone), created before the
# reboot — nothing warms a class before its own login. One class per two
# route cycles: cycle_s = 2 x len(routes) x BROWSER_THINK_S; per session
# ceil(DRIVE_S / cycle_s) classes, its initial user's included. Applied with
# kapply, its output discarded: it names the users; an error line goes
# through bench/identity.py (kerr_line).
fresh_classes_create() {
  local pwf="$OUT/.bench-password"
  if [[ "$DRY" == "1" ]]; then
    log "DRY: python3 -m bench.fresh_classes plan --sessions $BROWSER_SESSIONS --browser-think-s $BROWSER_THINK_S --duration-s $DRIVE_S -> $OUT/fresh-classes.json; kapply $OUT/fresh-classes.yaml"
    return 0
  fi
  (umask 077; printf '%s' "$PW" > "$pwf")
  local rc=0
  python3 -m bench.fresh_classes plan --preflight-file "$OUT/preflight.jsonl" --sessions "$BROWSER_SESSIONS" \
      --browser-think-s "$BROWSER_THINK_S" --duration-s "$DRIVE_S" --namespaces "$NAMESPACES" \
      --user-prefix "$BENCH_USER_PREFIX" --password-file "$pwf" --out "$OUT/fresh-classes.json" \
      --manifest "$OUT/fresh-classes.yaml" 2>"$KERR" || rc=$?
  rm -f "$pwf"
  (( rc == 0 )) || { record_failure "fresh classes FAILED: the plan could not be made"; return 1; }
  log "$(kerr_line)"
  if [[ ! -s "$OUT/fresh-classes.yaml" ]]; then
    log "no fresh identity class: the browser's run is shorter than one class cycle"
    return 0
  fi
  kapply "$OUT/fresh-classes.yaml" >/dev/null 2>"$KERR" || record_failure "fresh classes FAILED: applying their manifest"
}
# fresh_classes_cleanup (#935): every object fresh_classes_create made, and
# each fresh user's clientconfig Secret authn wrote at its login; bounded,
# best effort (the cluster's deletion is the backstop), output discarded.
fresh_classes_cleanup() {
  [[ -f "$OUT/fresh-classes.json" ]] || return 0
  local args
  while read -r -a args; do
    bounded "$COLLECT_TIMEOUT_S" "${K[@]}" --request-timeout="${COLLECT_TIMEOUT_S}s" "${args[@]}" \
        >/dev/null 2>"$KERR" || log "fresh classes cleanup: $(kerr_line)"
  done < <(python3 -m bench.fresh_classes cleanup --plan "$OUT/fresh-classes.json")
  log "fresh classes cleaned up"
}
# s_classes (run 17 attempt 5): the portal filters its menu by RBAC, so each
# menu class k6 drives (bench/rbac_model.menu_class: a user's groups less
# those whose grants the bench's RBAC confines to its data namespaces) gets
# its own route table: the preflight606 walk, signed in as a DEDICATED
# identity per class (bench/menu_classes: exactly the class's kept groups;
# no k6 user shares its identity class, so the walk teaches snowplow no
# class the run measures; #999 review N2). After the data step (its RBAC
# exists); the identities are deleted once their walks are done, and again
# at collect (the cluster's deletion is the backstop). Each table is one
# --class-preflight LABEL=FILE of the measure step.
CLASS_PREFLIGHTS=()
s_classes() {
  local label user k=0 f pwf="$OUT/.bench-password" rc=0
  if [[ "$DRY" == "1" ]]; then
    log "DRY: python3 -m bench.menu_classes plan -> $OUT/menu-classes.json; kapply $OUT/menu-classes.yaml; a preflight606-cN Job per class"
  fi
  (umask 077; printf '%s' "$PW" > "$pwf")
  python3 -m bench.menu_classes plan --users "$USERS" --namespaces "$NAMESPACES" \
      --browser-sessions "$BROWSER_SESSIONS" --burst-users "$COMPOSITE_BURST_USERS" \
      $([[ "$DRY" == "1" ]] && printf -- "--dry-run") --user-prefix "$BENCH_USER_PREFIX" \
      --password-file "$pwf" --out "$OUT/menu-classes.json" --manifest "$OUT/menu-classes.yaml" 2>"$KERR" || rc=$?
  rm -f "$pwf"
  (( rc == 0 )) || { record_failure "menu classes FAILED: the plan could not be made"; return 1; }
  if [[ "$DRY" != "1" ]]; then
    kapply "$OUT/menu-classes.yaml" >/dev/null 2>"$KERR" \
      || { record_failure "menu classes FAILED: applying their identities"; return 1; }
  else
    # nothing sends the manifest to a cluster in a dry pass, so nothing redacted it: the run
    # directory keeps no password (#939), dry or not
    redact_pw "$OUT/menu-classes.yaml"
  fi
  while IFS=$'\t' read -r label user; do
    [[ -n "$label" ]] || continue
    k=$(( k + 1 ))
    f="$OUT/class-preflight-${k}.jsonl"
    log "menu class ${label}: preflight as its own identity"
    if [[ "$DRY" == "1" ]]; then
      log "DRY: preflight606-c${k} Job -> $f"
      continue
    fi
    python3 -m bench.load606_job --preflight-only --preflight-job-name "preflight606-c${k}" \
        --preflight-user "$user" --snowplow-url "$SNOWPLOW_URL" --authn-url "$AUTHN_URL" \
        --password "$PW" --init "$PORTAL_INIT" --frontend-ns "$PORTAL_FRONTEND_NS" \
        --builders-ns "$PORTAL_BUILDERS_NS" > "$OUT/class-preflight-${k}-job.yaml"
    run_preflight_job "preflight606-c${k}" "$f" "menu class ${label}" || { menu_classes_cleanup; return 1; }
    CLASS_PREFLIGHTS+=("${label}=${f}")
  done < <(python3 -m bench.menu_classes list --plan "$OUT/menu-classes.json")
  menu_classes_cleanup
  (( k > 0 )) || { log "no menu class: k6 drives no user"; return 1; }
}
# menu_classes_cleanup: the class identities s_classes made, and each one's
# clientconfig Secret authn wrote at its login; bounded, best effort,
# output discarded (it names the users).
menu_classes_cleanup() {
  [[ "$DRY" != "1" && -f "$OUT/menu-classes.json" ]] || return 0
  local args
  while read -r -a args; do
    bounded "$COLLECT_TIMEOUT_S" "${K[@]}" --request-timeout="${COLLECT_TIMEOUT_S}s" "${args[@]}" \
        >/dev/null 2>"$KERR" || log "menu classes cleanup: $(kerr_line)"
  done < <(python3 -m bench.menu_classes cleanup --plan "$OUT/menu-classes.json")
}
# s_settle (#1422, the owner's ruling of 2026-11-16: "warm up until settled, then measure"): GKE resizes a
# bench cluster's control plane by itself, at a different time per arm, and run 27c N2's resize during its
# measure stalled snowplow's apiserver dials for ~10 s. So before the measured reboot the arm drives its
# real load on the loaded cluster (the warm-up Job, bench/load606_job.py WARMUP_JOB: the measure's customer
# load, no browser, no fresh606, no mem606) until GKE's control plane has SETTLED (bench/clusterops.py
# settle: nothing runs on the cluster and nothing ran in its last two checks under that load, read from
# `gcloud container operations list`, fail closed), then stops it. Every poll, and the operations it read,
# go into $OUT/settle.json. Not settled by the deadline (DERIVED from the evidence, see SETTLE_* above): the
# arm is INVALID by environment, its verdict.json says so, and it is not measured. A warm-up that never ran
# fails the step (tooling).
s_settle() {
  local mf="$OUT/warmup-job.yaml" rc=0 container
  # the data load and the warm-up never share the loadgen node (and nothing is rendered, with the bench users'
  # password in it, before that is known)
  data606_gone || return 1
  container="$(python3 -c 'import sys; from bench import load606_job; print(load606_job.WARMUP_CONTAINER[sys.argv[1]])' "$LOAD_DRIVER")"
  # shellcheck disable=SC2046
  python3 -m bench.load606_job --warmup --users "$USERS" --shards 1 \
      --think-s "$THINK_S" --duration-s "$SETTLE_BOUND_S" --linger-s "$COLLECT_TIMEOUT_S" \
      --snowplow-url "$SNOWPLOW_URL" --authn-url "$AUTHN_URL" --password "$PW" \
      --init "$PORTAL_INIT" --frontend-ns "$PORTAL_FRONTEND_NS" --builders-ns "$PORTAL_BUILDERS_NS" \
      --namespaces "$NAMESPACES" \
      --burst-users "$COMPOSITE_BURST_USERS" --burst-at-s "$COMPOSITE_BURST_AT_S" \
      ${COMPOSITE_ROUTES[@]+$(printf -- '--composite-route %q ' "${COMPOSITE_ROUTES[@]}")} \
      $([[ "$VIEWERS" == "1" ]] || printf -- '--no-viewers') \
      --driver "$LOAD_DRIVER" --preflight-file "$OUT/preflight.jsonl" $([[ "$DRY" == "1" ]] && printf -- "--dry-run") \
      --browser-sessions "$BROWSER_SESSIONS" --browser-think-s "$BROWSER_THINK_S" \
      --loadgen-machine-type "$LOADGEN_MACHINE_TYPE" \
      ${CLASS_PREFLIGHTS[@]+$(printf -- '--class-preflight %q ' "${CLASS_PREFLIGHTS[@]}")} \
      --browser-origin "$PORTAL_ORIGIN" --browser-snowplow-url "$PORTAL_SNOWPLOW_URL" \
      > "$mf"
  if [[ "$DRY" == "1" ]]; then
    redact_pw "$mf"
    log "DRY: kapply $mf (Job bench-loadgen/warmup606: the measure's customer load, ${LOAD_DRIVER}); python3 -m bench.clusterops settle --name $RUN_NAME --job warmup606 --container $container --start-within $PREFLIGHT_TIMEOUT_S --out $OUT/settle.json --verdict-out $OUT/verdict.json -- <kubectl> (settled: nothing ran on the cluster in the last ${SETTLE_WINDOW_S} s under the load and nothing runs; read every ${SETTLE_POLL_S} s; deadline the load's start + ${SETTLE_DEADLINE_S} s, else INVALID by environment, not measured); delete job/warmup606 (its pod gone before the reboot)"
    return 0
  fi
  kapply "$mf"
  bounded "$SETTLE_BOUND_S" python3 -m bench.clusterops settle --name "$RUN_NAME" --project "$PROJECT" --zone "$ZONE" \
      --created-from "$OUT/maintenance-exclusion.json" --job warmup606 --container "$container" \
      --start-within "$PREFLIGHT_TIMEOUT_S" --out "$OUT/settle.json" --verdict-out "$OUT/verdict.json" \
      -- "${K[@]}" > "$OUT/.settle.out" 2>"$KERR" || rc=$?
  local line
  while IFS= read -r line; do
    [[ -n "$line" ]] && log "settle: $line"
  done < "$OUT/.settle.out"
  (( rc == 0 || rc == 3 )) || log "settle: $(kerr_line)"
  warmup_stop || return 1
  case "$rc" in
    0) return 0 ;;
    3) : > "$VERDICT_MARK"
       local r
       while IFS= read -r r; do
         [[ -n "$r" ]] && log "INVALID: $r"
       done < <(python3 -c 'import json, sys; print("\n".join(json.load(open(sys.argv[1])).get("invalid_reasons") or []))' \
                  "$OUT/verdict.json" 2>/dev/null || true)
       log "the arm is not measured: $OUT/verdict.json"
       return 1 ;;
    *) record_failure "settle FAILED (exit ${rc}): $(python3 -c 'import json, sys; r = json.load(open(sys.argv[1])); print(r.get("state"), "-", r.get("why"))' "$OUT/settle.json" 2>/dev/null || echo 'no settle record')" || true
       return 1 ;;
  esac
}
# warmup_stop: the warm-up Job and its pods are gone before the measured reboot (the measure's drivers have
# the loadgen node to themselves); a pod still listed fails the step
warmup_stop() {
  local left
  bounded "$COLLECT_TIMEOUT_S" "${K[@]}" --request-timeout="${COLLECT_TIMEOUT_S}s" -n bench-loadgen delete \
      job/warmup606 --cascade=foreground --wait=true --ignore-not-found >/dev/null 2>"$KERR" \
    || log "warm-up: deleting job/warmup606: $(kerr_line)"
  "${K[@]}" --request-timeout=60s -n bench-loadgen delete configmap/warmup606 --ignore-not-found >/dev/null 2>&1 || true
  if ! left="$("${K[@]}" --request-timeout=60s -n bench-loadgen get pods -l job-name=warmup606 -o name 2>"$KERR")"; then
    record_failure "settle FAILED: whether the warm-up's pod is gone could not be read" || true
    return 1
  fi
  if [[ -n "$left" ]]; then
    record_failure "settle FAILED: the warm-up's pod is still listed (${left//$'\n'/ }): it would overlap the measure" || true
    return 1
  fi
  log "warm-up stopped: no warmup606 pod left"
}
s_reboot() {
  # Cold start at 50K: restart once the data exists, time Ready (#594/#637).
  # #922 F3: boot is its own phase — its restart time here (boot.jsonl; the
  # new pod's start and Ready times come from its before-record), and kubectl
  # top through it (kind top_boot, apart from the measure's samples, stopped
  # when the measure starts its own).
  observer_signal top_boot
  # #1297: the data load and the drivers never share the loadgen node: data606's pod is gone (s_data waited
  # for it), read here, before the restart, so nothing of variable time stands between Ready and the load
  data606_gone || return 1
  [[ "$DRY" == "1" ]] || python3 -c 'import json, time; print(json.dumps({"kind": "boot", "t_restart": time.time()}))' \
      > "$OUT/boot.jsonl"
  run "${K[@]}" -n krateo-system rollout restart deploy/snowplow
  run "${K[@]}" -n krateo-system rollout status deploy/snowplow --timeout="${ROLLOUT_TIMEOUT_S}s"
}
s_digest() {
  # VOID gate (run 8): after the reboot, before any load. Reads what the
  # kubelet PULLED (status.containerStatuses[].imageID) for every live
  # snowplow pod; the record (expected, every pod's imageID and digest) is
  # kept in $OUT/image-digest.jsonl and fed to the verdict. Run 26: with
  # FRONTEND_TAG, the same gate over every live frontend pod against
  # EXPECTED_FRONTEND_DIGEST ($OUT/frontend-digest.jsonl), before any load too,
  # once its rollout is complete (a pod still Pending is not judged). The whole
  # step is bounded by DIGEST_SETTLE_S, its share of the run budget.
  local deadline=$(( $(date +%s) + DIGEST_SETTLE_S ))
  digest_gate snowplow "$SNOWPLOW_POD_SELECTOR" "$EXPECTED_IMAGE_DIGEST" image_digest "$OUT/image-digest.jsonl" \
    "$deadline" || return 1
  [[ -n "$FRONTEND_TAG" ]] || return 0
  local left=$(( deadline - $(date +%s) ))
  if (( left < 1 )); then
    log "FAILED: the digest step's ${DIGEST_SETTLE_S}s bound is spent before the frontend's rollout could be read; no load is applied"
    return 1
  fi
  if ! run "${K[@]}" -n krateo-system rollout status deploy/frontend --timeout="${left}s"; then
    log "FAILED: the frontend's rollout did not complete within the digest step's ${DIGEST_SETTLE_S}s bound; no load is applied"
    return 1
  fi
  digest_gate frontend "$FRONTEND_POD_SELECTOR" "$EXPECTED_FRONTEND_DIGEST" frontend_image_digest \
    "$OUT/frontend-digest.jsonl" "$deadline"
}
# digest_gate <what> <pod selector> <expected digest> <record kind> <record file> <deadline (epoch s)>
digest_gate() {
  local what="$1" sel="$2" expected="$3" kind="$4" rec="$5" deadline="$6"
  if [[ "$DRY" == "1" ]]; then
    log "DRY: ${what} pods imageID == $expected (else VOID)"
    return 0
  fi
  # `rollout status` returns once the old ReplicaSet reports 0 replicas, while
  # its pod may still be Terminating: wait (bounded, by the step's deadline)
  # until no such pod has a deletionTimestamp, so neither this gate nor the
  # before-record can read a leftover. A leftover that never clears fails the
  # step, by name.
  local rc
  while true; do
    rc=0
    "${K[@]}" -n krateo-system get pods -l "$sel" -o json \
      | python3 -m bench.load606 digest-gate --expected "$expected" --kind "$kind" --what "$what" \
          --require-settled > "$rec" || rc=$?
    (( rc == 4 )) || break
    if (( $(date +%s) >= deadline )); then
      log "digest gate: a ${what} pod is still Terminating after ${DIGEST_SETTLE_S}s: $(cut -c1-600 "$rec")"
      log "FAILED: rollout leftovers did not clear; no load is applied"
      return 1
    fi
    log "digest gate: waiting for Terminating ${what} pod(s) to go ($(python3 -c 'import json,sys; print(" ".join(json.load(sys.stdin)["terminating"]))' < "$rec"))"
    sleep "$DIGEST_POLL_S"
  done
  log "image digest gate: $(cut -c1-600 "$rec" 2>/dev/null)"
  if (( rc != 0 )); then
    log "VOID: a ${what} pod does not run ${expected} (gate exit ${rc}); no load is applied"
    return 1
  fi
  log "image digest MATCH: every live ${what} pod runs ${expected}"
}
s_measure() {
  # Load: in-cluster on the tainted loadgen pool, one Indexed-Job pod per
  # shard. Each pod writes its JSONL to /out/nav.jsonl (per nav, flushed),
  # turns Ready when the drive is over, and stays up so the collect step can
  # `kubectl cp` the file (#817: run 9 read it from stdout with `kubectl
  # logs`, which after log rotation returned only the last ~10 minutes and
  # none of the navigations). The page roots are the
  # harness's known page widgets; drive's preflight refuses if any is not 200
  # on this portal version.
  # Both Jobs run IN-CLUSTER on the loadgen pool and reach snowplow/authn by
  # the endpoints the env step resolved (Service DNS in incluster mode):
  #   load606   the 1000-user driver;
  #   fresh606  the list_dep freshness probe, stepping CHURN_RATES (labels
  #             list_dep@<rate>; the verdict gates at 10/s, reports the rest),
  #             mutating through the Kubernetes API with its own SA.
  # shellcheck disable=SC2086
  python3 -m bench.load606_job --users "$USERS" --shards 1 \
      --think-s "$THINK_S" --duration-s "$DRIVE_S" \
      --linger-s "$(( MEASURE_WAIT_S + COLLECT_CAP_S ))" \
      --snowplow-url "$SNOWPLOW_URL" --authn-url "$AUTHN_URL" --password "$PW" \
      --init "$PORTAL_INIT" --frontend-ns "$PORTAL_FRONTEND_NS" \
      --builders-ns "$PORTAL_BUILDERS_NS" \
      --fresh-rates $CHURN_RATES --fresh-samples "$FRESH_SAMPLES" \
      --fresh-gap-s "$FRESH_GAP_S" --fresh-delay-s "$THINK_S" \
      --namespaces "$NAMESPACES" \
      --mem-duration-s "$MEASURE_WAIT_S" \
      $([[ "${CPU_PROFILE_GATED:-0}" != "1" ]] || printf -- '--cpu-profile-gated') \
      $([[ "$FRESH_MODES" == "annotation" ]] || printf -- '--fresh-modes %s' "$FRESH_MODES") \
      $(for x in $MEM_VARS_PREFIXES; do printf -- '--mem-vars-prefix %s ' "$x"; done) \
      --burst-users "$COMPOSITE_BURST_USERS" --burst-at-s "$COMPOSITE_BURST_AT_S" \
      ${COMPOSITE_ROUTES[@]+$(printf -- '--composite-route %q ' "${COMPOSITE_ROUTES[@]}")} \
      $([[ "$VIEWERS" == "1" ]] || printf -- '--no-viewers') \
      --driver "$LOAD_DRIVER" --preflight-file "$OUT/preflight.jsonl" $([[ "$DRY" == "1" ]] && printf -- "--dry-run") \
      --browser-sessions "$BROWSER_SESSIONS" --browser-think-s "$BROWSER_THINK_S" \
      $([[ -f "$OUT/fresh-classes.json" ]] && printf -- "--fresh-classes %s" "$OUT/fresh-classes.json") \
      --loadgen-machine-type "$LOADGEN_MACHINE_TYPE" \
      ${CLASS_PREFLIGHTS[@]+$(printf -- '--class-preflight %q ' "${CLASS_PREFLIGHTS[@]}")} \
      --browser-origin "$PORTAL_ORIGIN" --browser-snowplow-url "$PORTAL_SNOWPLOW_URL" \
      > "$OUT/loadgen-job.yaml"
  # snowplow's restart state BEFORE measure (the verdict compares after/before:
  # any restart or OOM during measure makes the run INVALID, with its reason); its Ready is the anchor of
  # the load start and of the Go runtime read's deadline, the same point in every arm
  snowplow_pod_record before
  local ready=""
  if [[ "$DRY" != "1" ]]; then
    ready="$(python3 -c 'import json, sys; r = json.loads(open(sys.argv[1]).readline()); print(r["ready_at"] if isinstance(r.get("ready_at"), (int, float)) else "")' "$OUT/pod-before.jsonl" 2>/dev/null || true)"
    if [[ ! "$ready" =~ ^[0-9]+(\.[0-9]+)?$ ]]; then
      record_failure "measure FAILED: the new snowplow pod's Ready time could not be read ($OUT/pod-before.jsonl): the load start and the Go runtime read have no anchor; no load is applied" || true
      return 1
    fi
  fi
  # The owner's ruling (2026-11-16): start-up is over when the readiness probe makes the pod Ready, so the
  # load starts RIGHT AFTER the reboot, the digest gate and this pod record, in every arm; nothing of
  # variable time stands before it (the Go runtime read, the tracing reading and the observer's switch
  # come after it, alongside the load)
  MEASURE_STARTED=1
  kapply "$OUT/loadgen-job.yaml"
  local applied
  applied="$(python3 -c 'import time; print(round(time.time(), 3))')"     # to the ms, like Ready's own record
  local deadline=$(( ${applied%.*} + MEASURE_WAIT_S ))
  if [[ "$DRY" == "1" ]]; then
    log "DRY: load start: the drivers applied right after the pod record -> $OUT/load-start.json (Ready + <offset> s, the same point in every arm)"
  else
    python3 -c 'import json, sys; r, a = float(sys.argv[1]), float(sys.argv[2]); print(json.dumps({"kind": "load_start", "ready_at": r, "applied_at": a, "offset_s": round(a - r, 1), "after": "the reboot, the digest gate and the pod record"}))' \
        "$ready" "$applied" > "$OUT/load-start.json"
    log "load start: the drivers applied at Ready + $(python3 -c 'import json, sys; print(json.load(open(sys.argv[1]))["offset_s"])' "$OUT/load-start.json") s (right after the reboot, the digest gate and the pod record; the Go runtime read runs alongside, to Ready + ${GO_RUNTIME_S} s)"
  fi
  # the declared snowplow env, proven from the running process ALONGSIDE the load: its deadline is
  # Ready + GO_RUNTIME_S; the run counts only if it answered in time as declared (evaluate: INVALID, named,
  # otherwise), it never delays the load
  go_runtime_start "${ready:-Ready}"
  # Standard memory capture (#710): kubectl top every TOP_POLL_S from here
  # (each sample bounded by it, #919), plus the in-cluster mem606 Job
  # (memstats + heap profiles, metadata only). The boot's own samples end here:
  # the observer switches top_boot to top at once (#1297).
  observer_signal top
  local top_at
  top_at="$(python3 -c 'import time; print(round(time.time(), 3))')"
  tracing_reading before
  # #1494 (6): the top switch and the tracing read, as times, into the load start's record (offsets from it in
  # the report)
  if [[ "$DRY" != "1" ]]; then
    python3 -c 'import json, sys, time
p, top = sys.argv[1], float(sys.argv[2])
r = json.load(open(p))
r.update(top_switch_at=top, tracing_read_at=round(time.time(), 3))
open(p + ".part", "w").write(json.dumps(r))' "$OUT/load-start.json" "$top_at" \
      && mv "$OUT/load-start.json.part" "$OUT/load-start.json" \
      || log "WARNING: the top switch and the tracing read could not be added to $OUT/load-start.json"
  fi
  go_runtime_finish
  if snowplow_env_check; then
    [[ "$DRY" == "1" ]] || log "snowplow env ${SNOWPLOW_ENV_LINE}"
  else
    log "INVALID (evaluate says it again): snowplow env ${SNOWPLOW_ENV_LINE}; the load runs on, and this run does not count"
  fi
  # The teardown trap collects what exists before the cluster goes (#763).
  wait_drive_done "$deadline" || return 1
  # The wait's own "timed out waiting for the condition" is the verdict: the
  # watch ran (the API answered) for its whole --timeout, which is what was
  # left to the deadline. Otherwise a failed wait is a verdict only when the
  # API server ANSWERED it with an error, twice (read_verdict); anything else
  # (a connection lost, a TLS / dial timeout, a 5xx) is retried to the same
  # deadline (run 16 attempt 2).
  local rv
  while poll_sent && ! kwait "${K[@]}" -n bench-loadgen wait job/fresh606 --for=condition=Complete \
      --timeout="$(( deadline > $(date +%s) ? deadline - $(date +%s) : 1 ))s"; do
    if grep -q 'timed out waiting for the condition' "$KERR" 2>/dev/null; then
      api_seen ok
      log "measure FAILED: fresh606 not Complete within ${MEASURE_WAIT_S}s"
      return 1
    fi
    rv=0
    read_verdict "${K[@]}" --request-timeout=60s -n bench-loadgen get job/fresh606 -o name || rv=$?
    case "$rv" in
      0|4) api_seen ok
           record_failure "measure FAILED: waiting for fresh606 failed $(verdict_why "$rv")" || true
           return 1 ;;
      2) api_seen ok ;;
      *) api_seen down "wait job/fresh606" ;;
    esac
    if (( $(date +%s) >= deadline )); then
      record_failure "measure FAILED: fresh606 not seen Complete within ${MEASURE_WAIT_S}s (last error)" || true
      return 1
    fi
    sleep "$DRIVE_POLL_S"
  done
  api_seen ok
}
# kwait <kubectl wait ...>: like run, with kubectl's stderr kept in $KERR (the
# failed wait is classified from it) and its first line logged.
kwait() {
  if [[ "$DRY" == "1" ]]; then log "DRY: $*"; return 0; fi
  log "RUN: $*"
  "$@" 2>"$KERR" && return 0
  local rc=$?
  log "  wait failed (rc=$rc): $(kerr_line)"
  return "$rc"
}
# api_answers: does the bench cluster's API server answer at all? (/readyz on
# the same bench kubeconfig and context.)
api_answers() { "${K[@]}" --request-timeout=30s get --raw=/readyz >/dev/null 2>&1; }
KERR="$OUT/.kubectl-last-error"
# run 26: the ONE bound this run's pre-cluster registry reads spend together (bench/noanswer.py
# Budget.shared; s_source starts it, each read step adds its own calls' share)
REGISTRY_BUDGET="$OUT/.registry-read-bound.json"
# kerr_line: kubectl's first error line, for the log and collect's record —
# every identity redacted first by bench/identity.py, the bench's ONE identity
# redaction (bench.gke's error summary uses it too): 'User "…"', 'users "…"',
# whatever follows "authenticated as" (an e-mail, a numeric id,
# system:serviceaccount:…), any e-mail address. A redactor that does not run
# withholds the line: it is never logged unredacted.
kerr_line() {
  # EVERY line the command wrote, not the first: run606's own "RUN: ..." line shares
  # the captured stderr and came first (run 17 attempt 4 logged only that, and lost
  # its 670 identical errors); identical lines counted once
  [[ -s "$KERR" ]] || return 0
  local out
  if out="$(python3 "${HERE:-.}/bench/identity.py" --summary < "$KERR" 2>/dev/null)"; then
    printf '%s\n' "$out"
  else
    echo "<kubectl's error withheld: the identity redactor did not run>"
  fi
}
# record_failure <message>: a failing bench command's evidence, said in the
# log ("<message>: <its stderr>") AND kept for the verdict
# (command-failures.jsonl, evaluate's report.command_failures): the message,
# the step, and the command's stderr summarized and redacted (kerr_line).
# Returns 1, so `cmd || record_failure "x FAILED: ..."` fails the step.
record_failure() {
  local what="$1" parts kl
  kl="$(kerr_line)"
  log "${what}${kl:+: ${kl}}"       # no dangling ": " when the command wrote nothing
  parts="$(python3 "${HERE:-.}/bench/identity.py" --summary-json < "$KERR" 2>/dev/null || echo '["<withheld: the identity redactor did not run>"]')"
  python3 -c 'import json, sys, time
print(json.dumps({"kind": "command_failure", "step": sys.argv[1], "what": sys.argv[2], "t": time.time(),
                  "stderr": json.loads(sys.argv[3] or "[]")}))' "${CUR_STEP:-}" "$what" "$parts" \
      >> "$OUT/command-failures.jsonl" \
    || log "could not record this failure in $OUT/command-failures.jsonl: the verdict will not carry it"
  return 1
}
# local_error: kubectl failed BEFORE reaching any API server — its own
# client-side configuration: an unknown flag or command, a kubeconfig that
# cannot be loaded, a context that does not exist, no server configured (the
# localhost:8080 default). Deterministic: a verdict at once, with the reason,
# never waited out as "API server unreachable". "You must be logged in
# (Unauthorized)" is NOT one: the operator can re-authenticate, so it waits.
local_error() {
  grep -qE '^error: (unknown (shorthand )?flag|unknown command|error loading config file|context "[^"]*" does not exist|no context exists|invalid configuration)|The connection to the server localhost:8080 was refused' "$KERR" 2>/dev/null
}
# answered_error: kubectl's error (in $KERR) is the API server's own ANSWER —
# the request reached it and it refused: NotFound, Forbidden, Unauthorized,
# BadRequest, Invalid. Anything else — "Unable to connect", a TLS / dial /
# client timeout, EOF, a 5xx, a 429 — is waited out, never a verdict: the
# read that spans an outage's END times out (up to ~75 s) while the server
# comes back, so /readyz right after it answers (#898 re-review: run 16
# attempt 2 again). The error itself decides, not a probe taken after it.
answered_error() {
  # self-contained (a reviewer's classifier copies this function alone): the
  # server's own refusals, and — a verdict too, said at once by read_verdict —
  # local_error's patterns, the same text (a test pins that the two agree)
  grep -qE 'Error from server \((NotFound|Forbidden|Unauthorized|BadRequest|Invalid)\)|^error: (unknown (shorthand )?flag|unknown command|error loading config file|context "[^"]*" does not exist|no context exists|invalid configuration)|The connection to the server localhost:8080 was refused' "$KERR" 2>/dev/null
}
# read_verdict <re-read cmd...>: a read just failed (its stderr in $KERR).
#   4  a verdict at once: kubectl's own local configuration (local_error);
#   0  a verdict: it was ANSWERED with an error, /readyz answers, and the one
#      re-read (<re-read cmd...>) was answered with an error again;
#   2  the re-read succeeded: the API answers, no verdict — poll again;
#   1  waited out: not an answered error, or /readyz or the re-read did not
#      answer.
read_verdict() {
  local_error && return 4
  answered_error || return 1
  api_answers || return 1
  if "$@" >/dev/null 2>"$KERR"; then return 2; fi
  answered_error && return 0
  return 1
}
# verdict_why <rv>: how a read_verdict verdict (0 or 4) is said in the log
verdict_why() {
  if [[ "$1" == "4" ]]; then echo "before reaching any API server (kubectl's local configuration)"
  else echo "while the API server answers"; fi
}
# err_kind: what kubectl's last error (in $KERR) says of the API server
err_kind() {
  if local_error; then echo "kubectl's local configuration"
  elif answered_error; then echo "the API answered"
  else echo "API did not answer"; fi
}
# poll_sent: stamp a poll's SEND time, just before the polled kubectl call
# (#917 review F1). A poll's outcome is known only when the call returns — an
# unanswered one up to its --request-timeout later — but what it says is about
# the time it was sent from on: api_seen records send times, never the moment
# kubectl gave up. Every call whose outcome api_seen records stamps first.
POLL_SENT=""
poll_sent() { POLL_SENT=$(date +%s); }
# api_seen <ok|down> [what]: the API server's reachability as the measure /
# collect loops see it, from the poll just made (sent at POLL_SENT). Logged on a
# change of state only (start and end of an outage, each with its time). Each
# outage is recorded in api-outages.jsonl with its window bounded by run606's
# own polls, as wide as they can bound it: t0 = the SEND time of the last poll
# the API answered (it answered at some moment after that), first_unanswered =
# the SEND time of the first poll it did not answer, t1 = the moment the first
# poll it answered again RETURNED. The paired verdict judges the whole [t0, t1]
# (an A outage is excluded from both runs; of B's, the part an A outage covers
# is the vantage's, the rest is judged by B's k6 requests).
API_DOWN_SINCE="" API_DOWN_AT="" API_DOWN_WHAT="" API_LAST_OK=""
api_seen() {
  local now sent
  now=$(date +%s)
  sent=${POLL_SENT:-$now}
  if [[ "$1" == "down" ]]; then
    if [[ -z "$API_DOWN_SINCE" ]]; then
      API_DOWN_SINCE=$sent API_DOWN_AT="$(date -u -r "$sent" +%H:%M:%S 2>/dev/null || date -u -d "@$sent" +%H:%M:%S)"
      API_DOWN_WHAT="${2:-}"
      log "API server unreachable since ${API_DOWN_AT} (${API_DOWN_WHAT}): waiting it out, not a verdict"
    fi
  else
    if [[ -n "$API_DOWN_SINCE" ]]; then
      log "API server reachable again at $(date -u +%H:%M:%S), after $(( now - API_DOWN_SINCE )) s (unreachable since ${API_DOWN_AT})"
      api_record "$now" false
    fi
    API_LAST_OK=$sent
  fi
}
# api_record <t1> <open>: one outage into the run's record. t0 = the send time
# of the last poll the API answered before it (else of the first that went
# unanswered), t1 = when the first it answered after returned (or now, still
# open).
api_record() {
  printf '{"kind":"api_unreachable","t0":%s,"t1":%s,"seconds":%s,"first_unanswered":%s,"seen_by":"%s","open":%s,"source":"run606 polls: the last answered poll before to the first answered poll after"}\n' \
    "${API_LAST_OK:-$API_DOWN_SINCE}" "$1" "$(( $1 - ${API_LAST_OK:-$API_DOWN_SINCE} ))" "$API_DOWN_SINCE" \
    "$API_DOWN_WHAT" "$2" >> "$OUT/api-outages.jsonl"
  API_DOWN_SINCE=""
}
# api_reachable_for_collect: before collect reads anything, wait out an API
# outage within half of COLLECT_CAP_S (collect's own cap; the other half is
# for the reads), so results are not declared missing over a blip. An outage
# still open then is recorded as open.
api_reachable_for_collect() {
  local until=$(( $(date +%s) + COLLECT_CAP_S / 2 ))
  while poll_sent && ! bounded "$COLLECT_TIMEOUT_S" "${K[@]}" --request-timeout="${COLLECT_TIMEOUT_S}s" \
        -n bench-loadgen get jobs -o name >/dev/null 2>&1; do
    api_seen down "collect"
    if (( $(date +%s) >= until )); then
      log "collect: the API server still unreachable after $(( COLLECT_CAP_S / 2 )) s; collecting what answers"
      api_record "$(date +%s)" true
      return 0
    fi
    sleep "$DRIVE_POLL_S"
  done
  api_seen ok
}
# driver_jobs: the in-cluster Jobs that drive the load. load606: the Python
# driver; k6 (#830, run 11): the k6 1,000-user load and the real-Chrome
# sessions. Each one's pods turn Ready when their run is over and their
# results under /out are final; they then stay up for collect.
driver_jobs() { if [[ "$LOAD_DRIVER" == "k6" ]]; then echo "k6load k6browser"; else echo "load606"; fi; }
# wait_drive_done <deadline>: every driver Job's pods are Ready (readinessProbe
# on /out/done), so the Jobs are NOT Complete here. A failed driver pod fails
# the step at once, not at the deadline; so does one that never starts (#834
# review: a pod held in Init, e.g. by an init container that keeps failing),
# checked on EVERY driver Job at each poll (the browser pod's would
# otherwise wait behind k6load's whole run).
wait_drive_done() {
  local deadline="$1" st ready failed want j k stuck pods src rv
  if [[ "$DRY" == "1" ]]; then log "DRY: wait until every $(driver_jobs) pod is Ready (run over)"; return 0; fi
  for j in $(driver_jobs); do
    log "waiting for the driver: $j pods Ready = run over, results final"
    while true; do
      # A read the API server did not answer proves nothing: it is waited out
      # (to the measure deadline), never concluded (run 16 attempt 2). Only a
      # read it ANSWERED with an error, twice (read_verdict), fails the step.
      poll_sent
      if st="$("${K[@]}" --request-timeout=60s -n bench-loadgen get "job/$j" \
               -o jsonpath='{.status.ready}/{.status.failed}/{.spec.completions}' 2>"$KERR")"; then
        api_seen ok
      else
        st="" rv=0
        read_verdict "${K[@]}" --request-timeout=60s -n bench-loadgen get "job/$j" -o name || rv=$?
        case "$rv" in
          0|4) api_seen ok
               record_failure "measure FAILED: reading job/$j failed $(verdict_why "$rv")" || true
               return 1 ;;
          2) api_seen ok ;;
          *) api_seen down "get job/$j" ;;
        esac
      fi
      IFS=/ read -r ready failed want <<< "$st"
      want="${want:-1}"
      if [[ -n "$st" && "${ready:-0}" -ge "$want" ]]; then
        driver_exit_codes "$j" "${ready}/${want}"
        DRIVERS_OVER+="$j "      # its end is taken: never judged again as ending early
        break
      fi
      if [[ "${failed:-0}" -ge 1 ]]; then
        log "measure FAILED: a $j driver pod failed before its results were final"
        return 1
      fi
      driver_ended_early "$j" || return 1
      for k in $(driver_jobs); do
        # only positive evidence fails the step: a pod seen Pending past
        # DRIVER_PENDING_S (its own creationTimestamp) or a restarting init step
        poll_sent
        if ! pods="$("${K[@]}" --request-timeout=60s -n bench-loadgen get pods -l "job-name=$k" -o json 2>"$KERR")"; then
          rv=0
          read_verdict "${K[@]}" --request-timeout=60s -n bench-loadgen get pods -l "job-name=$k" -o name || rv=$?
          case "$rv" in
            0|4) api_seen ok
                 record_failure "measure FAILED: listing the $k driver pods failed $(verdict_why "$rv")" || true
                 return 1 ;;
            2) api_seen ok ;;
            *) api_seen down "get pods job-name=$k" ;;
          esac
          continue
        fi
        api_seen ok
        src=0
        stuck="$(printf '%s' "$pods" | python3 -m bench.load606 driver-stuck --pending-s "$DRIVER_PENDING_S")" || src=$?
        if [[ "$src" == "1" ]]; then
          log "measure FAILED: the $k driver never started: $stuck"
          return 1
        fi
      done
      if (( $(date +%s) >= deadline )); then
        log "measure FAILED: $j not done within ${MEASURE_WAIT_S}s (${ready:-0}/${want} Ready)"
        return 1
      fi
      sleep "$DRIVE_POLL_S"
    done
  done
}
# driver_ended_early <job being waited on>: run 26d measured for hours with 0 browser sessions:
# every session's sign-in failed in its first minute, the k6browser pod's run was over (Ready),
# and this wait only looked at it once k6load's whole drive was. Now every OTHER driver Job is
# read at each poll: one whose run is over (its pods Ready) with a non-zero exit, while the drive
# goes on, fails the step at once, by name (k6/browser.js's sign-in gate aborts its test with
# k6's threshold exit, 99, when no session signed in within its bound). Only positive evidence
# fails: a read that does not answer says nothing here (the wait's own reads judge the API).
# A driver over with exit 0, or one this wait already saw end, is left alone (DRIVERS_OVER): after
# the drive a non-zero exit stays the verdict's to judge (driver_exit_codes).
DRIVERS_OVER=" "
driver_ended_early() {
  local j="$1" k st ready want names p rc bad why
  for k in $(driver_jobs); do
    [[ "$k" != "$j" && "$DRIVERS_OVER" != *" $k "* ]] || continue
    st="$("${K[@]}" --request-timeout=60s -n bench-loadgen get "job/$k" \
             -o jsonpath='{.status.ready}/{.status.failed}/{.spec.completions}' 2>/dev/null)" || continue
    IFS=/ read -r ready _ want <<< "$st"
    [[ -n "$st" && "${ready:-0}" -ge "${want:-1}" ]] || continue
    names="$("${K[@]}" --request-timeout=60s -n bench-loadgen get pods -l "job-name=$k" -o name 2>/dev/null)" || continue
    [[ -n "$names" ]] || continue
    bad="" why=""
    for p in $names; do
      rc="$(bounded 60 "${K[@]}" --request-timeout=60s -n bench-loadgen exec "${p#pod/}" -- cat /out/done 2>/dev/null | tr -d '[:space:]')"
      [[ -n "$rc" ]] || continue 2          # unread: nothing is concluded at this poll
      [[ "$rc" == "0" ]] || bad+=" ${p#pod/}=rc${rc}"
      if [[ "$k" == "k6browser" && "$rc" == "99" ]]; then
        why=": no browser session signed in within k6/browser.js's sign-in bound (its sign-in gate, browser_first_signins, aborted the test; the browser log names each session's failed step)"
      fi
    done
    if [[ -z "$bad" ]]; then
      DRIVERS_OVER+="$k "
      continue
    fi
    : > "$KERR"      # this failure's evidence is its own line
    record_failure "measure FAILED: the $k driver's run ended while $j still drives:${bad}${why}" || true
    return 1
  done
  return 0
}
# driver_exit_codes <job> <ready>: Ready only says the run is OVER; each
# pod's /out/done holds its exit code, and the log says which it was. A
# non-zero exit is not a measure failure (fresh606 still runs and its samples
# stand); the verdict makes the run INVALID with the reason. A listing the API
# server did not answer says nothing: "unknown", never "every run exited 0".
driver_exit_codes() {
  local j="$1" p rc bad="" names
  if ! names="$("${K[@]}" --request-timeout=60s -n bench-loadgen get pods -l "job-name=$j" -o name 2>"$KERR")" \
      || [[ -z "$names" ]]; then
    log "driver $j exit codes unknown ($(err_kind): $(kerr_line)); the collected results say how it ended"
    return 0
  fi
  for p in $names; do
    rc="$(bounded 60 "${K[@]}" --request-timeout=60s -n bench-loadgen exec "${p#pod/}" -- cat /out/done 2>/dev/null | tr -d '[:space:]')"
    [[ "$rc" == "0" ]] || bad+=" ${p#pod/}=rc${rc:-?}"
  done
  if [[ -z "$bad" ]]; then
    log "driver done: $2 $j pod(s) Ready, every run exited 0"
  else
    log "driver FAILED:${bad} (run over, results kept; verdict.json says why)"
  fi
}
snowplow_pod_record() {
  local phase="$1"
  if [[ "$DRY" == "1" ]]; then log "DRY: snowplow pod record ($phase)"; return 0; fi
  bounded "$COLLECT_TIMEOUT_S" "${K[@]}" --request-timeout="${COLLECT_TIMEOUT_S}s" \
      -n krateo-system get pods -l "$SNOWPLOW_POD_SELECTOR" -o json \
    | python3 -m bench.load606 pod-record --phase "$phase" > "$OUT/pod-$phase.jsonl" \
    || log "could not record the snowplow pod ($phase); the verdict will say restart state unknown"
  log "snowplow pod ($phase): $(cat "$OUT/pod-$phase.jsonl" 2>/dev/null | cut -c1-240)"
}
# tracing_reading <before|after> (run 23): was the measured snowplow tracing? Its container's
# effective OTEL_* keys (env + envFrom ConfigMaps, OTEL_* only, never a Secret), the sampler, and
# an OTLP receiver on its node at the endpoint's port (a Running, Ready pod with that hostPort),
# read with kubectl only, into $OUT/tracing.json (bench/tracing.py). Taken with each pod record;
# evaluate shows it as INFO lines, never judged. All of the reading's reads share ONE bound;
# a reading that fails leaves that phase UNKNOWN, never "off".
tracing_reading() {
  local phase="$1" line
  if [[ "$DRY" == "1" ]]; then
    log "DRY: python3 -m bench.tracing read --phase $phase --out $OUT/tracing.json -- ${K[*]} (snowplow pod, krateo-system ConfigMaps, the pods on its node)"
    return 0
  fi
  if line="$(bounded "$COLLECT_TIMEOUT_S" python3 -m bench.tracing read --phase "$phase" --out "$OUT/tracing.json" \
               --selector "$SNOWPLOW_POD_SELECTOR" --timeout-s "$COLLECT_TIMEOUT_S" -- "${K[@]}" 2>"$KERR")"; then
    log "tracing ($phase): $line"
  else
    log "could not record the tracing state ($phase): $(kerr_line); the verdict will say it is UNKNOWN"
  fi
}
# tracing_preinstall (#1276): BEFORE the install step creates anything in krateo-system, whether
# a snowplow pod exists and the NAMES of the namespace's ConfigMaps (nothing else of them), into
# $OUT/tracing.json. An optional envFrom ConfigMap absent then and absent at a reading held
# nothing when the container started (bench/tracing.py); without this reading it stays UNKNOWN.
tracing_preinstall() {
  local line
  if [[ "$DRY" == "1" ]]; then
    log "DRY: python3 -m bench.tracing read --phase preinstall --out $OUT/tracing.json -- ${K[*]} (krateo-system: snowplow pods, ConfigMap names)"
    return 0
  fi
  if line="$(bounded "$COLLECT_TIMEOUT_S" python3 -m bench.tracing read --phase preinstall --out "$OUT/tracing.json" \
               --selector "$SNOWPLOW_POD_SELECTOR" --timeout-s "$COLLECT_TIMEOUT_S" -- "${K[@]}" 2>"$KERR")"; then
    log "tracing ($line)"
  else
    log "could not take the pre-install reading: $(kerr_line); an absent optional ConfigMap will read UNKNOWN"
  fi
}
# node_platforms <up|collect> (run 24): every node's CPU platform — kubectl's node list (pool,
# zone, machine type labels) and, per node, its GCE instance's cpuPlatform (gcloud compute
# instances describe, projected to the platform fields) — one record appended to
# $OUT/cluster-shape-nodes.jsonl, which evaluate reads with the cluster's shape (INFO, never
# judged). Run 23's load-generator nodes ran 11 % apart on one machine type, and nothing said why.
# Spot nodes (owner, 2026-12-19): each node's uid, boot ID and Ready are in the same readings, and ARE
# judged (evaluate --nodes, bench/nodes.py restart_check): the collect reading runs before teardown, and a
# node preempted or restarted since the up reading makes the arm INVALID by environment.
node_platforms() {
  local phase="$1" line
  if [[ "$DRY" == "1" ]]; then
    log "DRY: python3 -m bench.nodes read --phase $phase --project $PROJECT --out $OUT/cluster-shape-nodes.jsonl -- ${K[*]} (kubectl get nodes; gcloud compute instances describe per node)"
    return 0
  fi
  # Spot node pools (2026-12-19): the up reading is the baseline of the node check, so it must be the cluster gke-up
  # asked for (every pool's nodes, all Ready): one that is not, or that could not be taken, fails the step now,
  # not as an INVALID verdict hours of paid time later. The outer bound exceeds the reading's own (its kubectl and
  # describes all under --timeout-s), so the reading ends and writes its record before the bound would kill it.
  local expect=()
  [[ "$phase" == "up" ]] && expect=(--expect-cluster "$RUN_NAME" --zone "$ZONE")
  if line="$(bounded "$(( COLLECT_TIMEOUT_S + 30 ))" python3 -m bench.nodes read --phase "$phase" --project "$PROJECT" \
               --out "$OUT/cluster-shape-nodes.jsonl" --timeout-s "$COLLECT_TIMEOUT_S" ${expect[@]+"${expect[@]}"} \
               -- "${K[@]}" 2>"$KERR")"; then
    log "$line"
    # bench/reevaluate.py NODE_BASELINE_LOG: a re-evaluation of this run dir judges its nodes even if the readings are lost
    [[ "$phase" == "up" ]] && log "the node restart check's baseline (environment.node_restarts) is this up reading"
  elif [[ "$phase" == "up" ]]; then
    [[ -n "$line" ]] && log "$line"
    record_failure "up FAILED: the nodes read after gke-up are not the cluster the run asked for, all Ready (the baseline of the node check)"
    return 1
  else
    log "could not record the node CPU platforms ($phase): $(kerr_line); the verdict will say they are UNKNOWN"
  fi
}
# cluster_operations (#1422): the GKE operations of this run's own cluster (bench/clusterops.py:
# gcloud container operations list for its region, kept to the ones whose target is this cluster or one
# of its node pools), each with its type, status, start and end, into $OUT/cluster-operations.json.
# Run 26i: GKE resized each arm's control plane by itself, at different times per arm, and nothing of
# the run said so. evaluate marks every measured phase an operation overlapped. A listing that fails is
# recorded as could-not-be-read, never as no operation, and so is one that does not hold this cluster's
# own CREATE_CLUSTER, started when GKE says the cluster was created (the creation time gke-up read back,
# in maintenance-exclusion.json): an empty or foreign list proves nothing; the read needs no cluster (it works after the
# delete too), and is bounded like every other read of collect, inside collect's own cap (a run that
# never measured has no phase to mark, and takes no record).
cluster_operations() {
  local line CLUSTER_OPS="$OUT/cluster-operations.json"
  if [[ "$DRY" == "1" ]]; then
    log "DRY: python3 -m bench.clusterops record --name $RUN_NAME --project $PROJECT --zone $ZONE --out $CLUSTER_OPS (gcloud container operations list --region $REGION)"
    return 0
  fi
  if line="$(bounded "$COLLECT_TIMEOUT_S" python3 -m bench.clusterops record --name "$RUN_NAME" --project "$PROJECT" \
               --zone "$ZONE" --created-from "$OUT/maintenance-exclusion.json" --out "$CLUSTER_OPS" --yes 2>"$KERR")"; then
    log "$line"
  else
    # no record at all: evaluate reads a missing file as could-not-be-read too
    rm -f "$CLUSTER_OPS"
    log "could not record the cluster's operations: $(kerr_line); the verdict will say they could not be read"
  fi
}
# ─── #1297: the run's own work, IN-CLUSTER on the loadgen node (bench/incluster.py) ──────────────
# Paid run 24 failed its data step on every arm because THIS machine was loaded (~90 on 8 CPUs): data606
# and every timed sampler ran here. Now they run as Jobs on the run's loadgen node, each under a
# ServiceAccount of its own (exactly its RBAC, created with it and deleted when it is done and at
# teardown), and this script only applies, waits and collects:
#   data606     the data load (s_data);
#   observe606  the API server's APF scrape (#919, apf.jsonl.gz), `kubectl top` of snowplow through
#               the boot (top-boot.jsonl, from s_reboot) and the measure (top.jsonl, from s_measure),
#               and snowplow's scrubbed log stream (#822, snowplow-stream.log; bench/log_stream.sh):
#               from the env step to collect, the same programs (bench/sampler.py, bench/logscrub.py),
#               the same files, which evaluate reads unchanged.
# Each sample is still bounded by its period (#919: a sample unanswered when the next is due is a
# FAILED sample, and the loop carries on), now measured from the loadgen node, not from here.
# Every pod's placement (its node's pool) and requests are verified and recorded
# (incluster-placement.jsonl): one that is not on the loadgen pool with the rendered requests fails
# its step.
INC=(python3 -m bench.incluster)
OBSERVE_STOP_WAIT_S="$MEM_STOP_WAIT_S"
BENCH_USER_PREFIX="${BENCH_USER_PREFIX:-scaleuser-}"   # load606 drive --user-prefix
scrub() { python3 -m bench.logscrub --deny "$PW" --deny "$BENCH_USER_PREFIX" "$@"; }
# incluster_pod <job>: the Job's live pod (empty if none)
incluster_pod() {
  "${K[@]}" --request-timeout=60s -n bench-loadgen get pods -l "job-name=$1" \
      -o jsonpath='{range .items[*]}{.metadata.name}{" "}{.metadata.deletionTimestamp}{"\n"}{end}' \
      2>/dev/null | awk 'NF == 1 {print $1}' | tail -1
}
# job_pod_why <job>: where the bench-loadgen Job's pod stands, for a failure line, never empty
# (bench/load606.py pod_why): its phase, the scheduler's OWN reason while it is not scheduled (the
# FailedScheduling message of its PodScheduled condition: run 24b's data606 sat Pending on
# "Insufficient memory" while its failure line said nothing), each waiting container's reason. One
# bounded read; a read that fails says so, with kubectl's error.
job_pod_why() {
  local job="$1" pods
  if pods="$(bounded "$COLLECT_TIMEOUT_S" "${K[@]}" --request-timeout="${COLLECT_TIMEOUT_S}s" -n bench-loadgen \
               get pods -l "job-name=$job" -o json 2>"$KERR")"; then
    printf '%s' "$pods" | python3 -m bench.load606 pod-why --job "$job"
  else
    printf 'the pods of job %s could not be read (%s): where its pod stands is unknown\n' "$job" \
        "$(kerr_line | tr '\n' ' ' | sed 's/ *$//')"
  fi
}
# incluster_started <job> <manifest> <secs>: its pod runs (its init container fetched kubectl and
# wrote its kubeconfig) within <secs>, on the loadgen pool with the rendered requests; else the step
# fails, with the init container's log kept in OUT/<job>-tools.log, or, for a pod that never
# started, where it stands and why (job_pod_why: the read the init log's would have been)
incluster_started() {
  local job="$1" mf="$2" secs="$3" deadline phase pod
  deadline=$(( $(date +%s) + secs ))
  while true; do
    phase="$("${K[@]}" --request-timeout=60s -n bench-loadgen get pods -l "job-name=$job" \
               -o 'jsonpath={.items[0].status.phase}' 2>"$KERR" || true)"
    case "$phase" in
      Running|Succeeded) break ;;
      Failed) pod="$(incluster_pod "$job")"
              [[ -z "$pod" ]] || bounded "$COLLECT_TIMEOUT_S" "${K[@]}" --request-timeout="${COLLECT_TIMEOUT_S}s" \
                  -n bench-loadgen logs "$pod" -c tools > "$OUT/$job-tools.log" 2>/dev/null
              record_failure "$job FAILED: its pod failed before its program ran (the init container's log: $OUT/$job-tools.log)" || true
              return 1 ;;
    esac
    if (( $(date +%s) >= deadline )); then
      local why
      why="$(job_pod_why "$job")"
      : > "$KERR"          # the reason is what the API server said, in the line; no stale kubectl error after it
      record_failure "$job FAILED: its pod did not start within ${secs}s: ${why}" || true
      return 1
    fi
    sleep "$PREFLIGHT_POLL_S"
  done
  pod="$(incluster_pod "$job")"
  [[ -z "$pod" ]] || bounded "$COLLECT_TIMEOUT_S" "${K[@]}" --request-timeout="${COLLECT_TIMEOUT_S}s" \
      -n bench-loadgen logs "$pod" -c tools > "$OUT/$job-tools.log" 2>/dev/null
  incluster_placement "$job" "$mf"
}
# incluster_placement <job> <manifest>: where its pod runs, recorded; not the loadgen pool, or not the
# rendered requests, fails the step
incluster_placement() {
  local job="$1" mf="$2" rec rc=0 node
  local KR=(bounded "$COLLECT_TIMEOUT_S" "${K[@]}" --request-timeout="${COLLECT_TIMEOUT_S}s")
  if ! "${KR[@]}" -n bench-loadgen get pods -l "job-name=$job" -o json > "$OUT/.pods-$job.json" 2>"$KERR" \
      || ! node="$(python3 -c 'import json, sys; print(next(((p.get("spec") or {}).get("nodeName") or "" for p in json.load(open(sys.argv[1]))["items"]), ""))' "$OUT/.pods-$job.json")" \
      || [[ -z "$node" ]] \
      || ! "${KR[@]}" get node "$node" -o json > "$OUT/.nodes.json" 2>"$KERR"; then
    record_failure "$job FAILED: where its pod runs could not be read" || true
    return 1
  fi
  rec="$("${INC[@]}" placement --job "$job" --pods "$OUT/.pods-$job.json" --nodes "$OUT/.nodes.json" \
            --manifest "$mf")" || rc=$?
  rm -f "$OUT/.pods-$job.json" "$OUT/.nodes.json"
  printf '%s\n' "$rec" >> "$OUT/incluster-placement.jsonl"
  local why
  why="$(printf '%s' "$rec" | python3 -c 'import json, sys; print(json.load(sys.stdin).get("why"))' 2>/dev/null)"
  if (( rc != 0 )); then
    record_failure "$job FAILED: its pod is not where it must run: ${why}" || true
    return 1
  fi
  log "$job: ${why}"
}
# loadgen_room <phase> <out.json>: whether the LIVE loadgen node holds data606's need (review M1): its
# allocatable minus what the scheduler counts against it (every pod bound there and not finished,
# terminating ones and GKE's DaemonSets included, in exact quantities) minus the observer's when it
# is not there yet (bench/incluster.py loadgen_room). The record goes into incluster-placement.jsonl
# and <out.json> (s_data renders data606's requests from it: its need, never the room, so a pod that
# lands after this read cannot make it unschedulable unless it takes more than the recorded slack);
# a room below the need (what data606 had in run 23) fails the step, with the numbers, before data606
# is applied.
loadgen_room() {
  local phase="$1" out="$2" node rec rc=0 why
  local KR=(bounded "$COLLECT_TIMEOUT_S" "${K[@]}" --request-timeout="${COLLECT_TIMEOUT_S}s")
  if ! "${KR[@]}" get nodes -l bench.krateo.io/pool=loadgen -o json > "$OUT/.loadgen-nodes.json" 2>"$KERR" \
      || ! node="$(python3 -c 'import json, sys; i = json.load(open(sys.argv[1]))["items"]; print(i[0]["metadata"]["name"] if len(i) == 1 else "")' "$OUT/.loadgen-nodes.json")" \
      || [[ -z "$node" ]] \
      || ! "${KR[@]}" get pods -A --field-selector "spec.nodeName=${node}" -o json > "$OUT/.loadgen-pods.json" 2>"$KERR"; then
    record_failure "loadgen room FAILED ($phase): the loadgen node or the pods on it could not be read (want one node in the pool)" || true
    return 1
  fi
  rec="$("${INC[@]}" room --nodes "$OUT/.loadgen-nodes.json" --pods "$OUT/.loadgen-pods.json" --phase "$phase" 2>"$KERR")" || rc=$?
  rm -f "$OUT/.loadgen-nodes.json" "$OUT/.loadgen-pods.json"
  if [[ -z "$rec" ]]; then     # it said nothing (it crashed): its error is the reason, and no blank record
    record_failure "loadgen room FAILED ($phase): bench.incluster room gave no record (exit ${rc})" || true
    return 1
  fi
  printf '%s\n' "$rec" >> "$OUT/incluster-placement.jsonl"
  printf '%s\n' "$rec" > "$out"
  why="$(printf '%s' "$rec" | python3 -c 'import json, sys; print(json.load(sys.stdin).get("why"))' 2>/dev/null)"
  if (( rc != 0 )); then
    record_failure "loadgen room FAILED ($phase): ${why}" || true
    return 1
  fi
  log "loadgen room ($phase): ${why}"
}
# incluster_delete <job>: the Job (its pod gone first), its ServiceAccount and RBAC (and the
# observer's Secret), each delete bounded; idempotent (the teardown repeats it)
incluster_delete() {
  local job="$1" ns names rc=0
  while read -r ns names; do
    # shellcheck disable=SC2086
    if [[ "$ns" == "-" ]]; then
      bounded "$COLLECT_TIMEOUT_S" "${K[@]}" --request-timeout="${COLLECT_TIMEOUT_S}s" delete $names \
          --ignore-not-found --wait=true --timeout="${COLLECT_TIMEOUT_S}s" >/dev/null 2>"$KERR" || rc=1
    else
      bounded "$COLLECT_TIMEOUT_S" "${K[@]}" --request-timeout="${COLLECT_TIMEOUT_S}s" -n "$ns" delete $names \
          --ignore-not-found --cascade=foreground --wait=true --timeout="${COLLECT_TIMEOUT_S}s" >/dev/null 2>"$KERR" || rc=1
    fi
  done < <("${INC[@]}" cleanup-names --job "$job")
  if (( rc != 0 )); then
    log "WARNING: $job: its Job, ServiceAccount or RBAC could not all be deleted ($(kerr_line)); the cluster's deletion is the backstop"
    return 1
  fi
  log "$job: its Job, ServiceAccount and RBAC deleted"
}
# data606_wait: until data606's pod is Ready (its /out/done holds data606's exit code) or failed,
# within data606's own bound (enforced in the pod) and one poll. A read the API server does not
# answer is polled again; only the deadline or a failed pod ends the wait.
data606_wait() {
  local deadline st
  deadline=$(( $(date +%s) + DATA_TIMEOUT_S + INC_POLL_S ))   # PREFLIGHT_POLL_S rounded up: it may be fractional
  log "data606: running in-cluster (bounded at ${DATA_TIMEOUT_S}s in its pod); waiting for its result"
  while true; do
    st="$("${K[@]}" --request-timeout=60s -n bench-loadgen get pods -l job-name=data606 \
            -o 'jsonpath={.items[0].status.phase}/{.items[0].status.containerStatuses[0].ready}' 2>"$KERR" || true)"
    case "$st" in
      */true) return 0 ;;
      Failed/*|Succeeded/*) log "data606: its pod ended (${st%/*}) before its result was final"; return 1 ;;
    esac
    if (( $(date +%s) >= deadline )); then
      record_failure "data FAILED: data606 gave no result within ${DATA_TIMEOUT_S}s (+ one poll); its pod reads ${st:-unreadable}" || true
      return 1
    fi
    sleep "$PREFLIGHT_POLL_S"
  done
}
# data606_finish: its /out into OUT/data606 (data-proof.json also at OUT's top, where it always was;
# its log into the console, as when it ran here), then its Job, ServiceAccount and RBAC deleted.
# Fails (with the reason) unless data606 exited 0. The teardown calls it for a data step it cut short.
data606_finish() {
  local pod rc
  local KR=(bounded "$COLLECT_TIMEOUT_S" "${K[@]}" --request-timeout="${COLLECT_TIMEOUT_S}s")
  [[ -f "$OUT/.data606-applied" && ! -f "$OUT/.data606-collected" ]] || return 0
  pod="$(incluster_pod data606)"
  mkdir -p "$OUT/data606"
  if [[ -n "$pod" ]]; then
    collect_copy "data606's proof and log" "$pod" data606 /out "$OUT/data606" dir \
      || log "could not copy data606's /out from $pod whole: its proof and log may be missing"
    "${KR[@]}" -n bench-loadgen logs "$pod" -c tools > "$OUT/data606/tools.log" 2>/dev/null || true
    "${KR[@]}" -n bench-loadgen exec "$pod" -c data606 -- touch /out/collected >/dev/null 2>&1 || true
  else
    log "data606: no pod to copy from: its proof and log are missing"
  fi
  [[ -f "$OUT/data606/data-proof.json" ]] && cp "$OUT/data606/data-proof.json" "$OUT/data-proof.json"
  if [[ -f "$OUT/data606/data606.log" ]]; then
    log "data606's own output (in-cluster; $OUT/data606/data606.log):"
    cat "$OUT/data606/data606.log" >&2
  fi
  incluster_delete data606 || true
  : > "$OUT/.data606-collected"
  rc="$(tr -d '[:space:]' < "$OUT/data606/done" 2>/dev/null || true)"
  if [[ "$rc" != "0" ]]; then
    record_failure "data FAILED: data606 (in-cluster) exited ${rc:-with no exit code recorded}$([[ "$rc" == "124" ]] && echo " (its ${DATA_TIMEOUT_S}s bound)")" || true
    return 1
  fi
  log "data606: done in-cluster: $(python3 -c 'import json, sys; p = json.load(open(sys.argv[1])); print("compositions", p.get("compositions"), "in", p.get("elapsed_s"), "s")' "$OUT/data-proof.json" 2>/dev/null)"
}
# data606_gone: no data606 pod is left on the loadgen node when the drivers are applied. A listing
# that answers with one fails the measure; one that does not answer is said (s_data already waited
# for the pod's deletion).
data606_gone() {
  [[ "$DRY" == "1" ]] && return 0
  local left
  if left="$("${K[@]}" --request-timeout=60s -n bench-loadgen get pods -l job-name=data606 -o name 2>"$KERR")"; then
    if [[ -n "$left" ]]; then
      record_failure "measure FAILED: data606's pod is still on the loadgen node (${left//$'\n'/ }): the data load would overlap the drivers" || true
      return 1
    fi
    log "data606: no pod left on the loadgen node; the drivers have it to themselves"
  else
    log "WARNING: whether data606's pod is gone could not be read ($(kerr_line)); s_data waited for its deletion"
  fi
}
# start_observer: the observer Job, from the env step; it must run (on the loadgen pool) before the
# data load is paid for, or the run would have no APF or log evidence
start_observer() {
  local mf="$OUT/observe-job.yaml"
  if [[ "$DRY" == "1" ]]; then
    log "DRY: ${INC[*]} render-observe --context $KCTX --every-s $TOP_POLL_S --retry-s $LOG_STREAM_RETRY_S > $mf; kapply; the pod on the loadgen node samples apf (and later top_boot, top) every ${TOP_POLL_S}s and streams snowplow's log -> collect"
    return 0
  fi
  "${INC[@]}" render-observe --context "$KCTX" --every-s "$TOP_POLL_S" --retry-s "$LOG_STREAM_RETRY_S" \
      --selector "$SNOWPLOW_POD_SELECTOR" --user-prefix "$BENCH_USER_PREFIX" --password "$PW" \
      --linger-s "$TTL_S" > "$mf"
  : > "$OUT/.observer-started"
  kapply "$mf"
  incluster_started observe606 "$mf" "$PREFLIGHT_TIMEOUT_S" || return 1
  log "observe606: sampling apf every ${TOP_POLL_S}s (each sample bounded by it) and streaming snowplow's log (scrubbed), in-cluster"
}
# observer_exec <cmd...>: one command in the observer's container, bounded
observer_exec() {
  local pod
  pod="$(incluster_pod observe606)"
  if [[ -z "$pod" ]]; then echo "error: no live observe606 pod" > "$KERR"; return 1; fi
  bounded 60 "${K[@]}" --request-timeout=60s -n bench-loadgen exec "$pod" -c observe -- "$@"
}
# observer_signal <top_boot|top>: that sampler segment starts now (top stops top_boot at once)
observer_signal() {
  if [[ "$DRY" == "1" ]]; then log "DRY: observe606: $1 samples from now (kubectl top every ${TOP_POLL_S}s, in-cluster)"; return 0; fi
  if observer_exec touch "/out/ctl/$1" >/dev/null 2>"$KERR"; then
    log "observe606: $1 samples from now (kubectl top every ${TOP_POLL_S}s, each bounded by it)"
  else
    log "WARNING: observe606 could not be told to start its $1 samples ($(kerr_line)): they will read missing"
  fi
}
# apf_preflight: one bounded scrape before the data load, by the observer's own ServiceAccount from
# the loadgen node. The paired run judges #920 by API-server load, so a /metrics the API server
# REFUSES (Forbidden, Unauthorized: deterministic) fails the step now, before the data load and the
# measure are paid for; any other failure is the sampler's to record.
apf_preflight() {
  if [[ "$DRY" == "1" ]]; then log "DRY: observe606: kubectl --request-timeout=${TOP_POLL_S}s get --raw=/metrics (APF preflight, in-cluster)"; return 0; fi
  local n
  if n="$(observer_exec sh -c "kubectl --request-timeout=${TOP_POLL_S}s get --raw=/metrics | grep -c '^apiserver_flowcontrol_'" 2>"$KERR")" \
      && [[ "${n:-0}" =~ ^[0-9]+$ ]] && (( n > 0 )); then
    log "APF preflight: the API server's /metrics has apiserver_flowcontrol_* series (read in-cluster by observe606)"
    return 0
  fi
  if answered_error; then
    record_failure "APF preflight FAILED: the API server refused /metrics (the run would have no flow-control evidence)" || true
    return 1
  fi
  log "WARNING: APF preflight read no apiserver_flowcontrol_* series ($(err_kind): $(kerr_line)); the sampler records every sample"
}
# collect_observer: the observer ends its samples and its stream (/out/stop), and its files come
# into OUT under the names evaluate reads; then its Job, ServiceAccount and RBAC are deleted. Once
# per run (collect, else the teardown); bounded like mem_stop (a wall-clock deadline, every exec in it).
OBSERVE_FILES="apf.jsonl.gz top.jsonl top-boot.jsonl snowplow-stream.log snowplow-stream.err sampler-apf.err sampler-top.err sampler-top_boot.err observe606.json"
collect_observer() {
  [[ -f "$OUT/.observer-started" && ! -f "$OUT/.observer-collected" ]] || return 0
  if [[ "$DRY" == "1" ]]; then log "DRY: observe606: /out/stop, then copy /out -> $OUT ($OBSERVE_FILES)"; return 0; fi
  local pod deadline left f jp
  # review M2: how its pod stands now, before anything stops it: an observer that died (OOM kill,
  # eviction) is recorded with its reason and exit code (observer-pod.jsonl, evaluate's INFO)
  if jp="$(bounded "$COLLECT_TIMEOUT_S" "${K[@]}" --request-timeout="${COLLECT_TIMEOUT_S}s" -n bench-loadgen \
             get pods -l job-name=observe606 -o json 2>"$KERR")"; then
    printf '%s' "$jp" | "${INC[@]}" observer-outcome >> "$OUT/observer-pod.jsonl" \
      || log "could not record how the observe606 pod stands"
  else
    "${INC[@]}" observer-outcome --unreadable "$(err_kind): $(kerr_line)" >> "$OUT/observer-pod.jsonl"
  fi
  pod="$(incluster_pod observe606)"
  if [[ -n "$pod" ]]; then
    if observer_exec touch /out/stop >/dev/null 2>"$KERR"; then
      deadline=$(( $(date +%s) + OBSERVE_STOP_WAIT_S ))
      while ! observer_exec test -f /out/exited >/dev/null 2>&1; do
        left=$(( deadline - $(date +%s) ))
        if (( left <= 0 )); then log "observe606 did not end its samples within ${OBSERVE_STOP_WAIT_S}s: copying them as they are"; break; fi
        sleep "$(( left < 2 ? left : 2 ))"
      done
    else
      log "could not ask observe606 to end its samples ($(kerr_line)): copying them as they are"
    fi
    mkdir -p "$OUT/observe606"
    collect_copy "observe606's samples and log stream" "$pod" observe /out "$OUT/observe606" dir \
      || log "could not copy observe606's /out whole: the APF, top and log streams will read missing or incomplete"
    for f in $OBSERVE_FILES; do
      [[ -f "$OUT/observe606/$f" ]] && mv "$OUT/observe606/$f" "$OUT/$f"
    done
    observer_exec touch /out/collected >/dev/null 2>&1 || true
  else
    log "observe606: no pod to copy from: the APF, top and log streams will read missing"
  fi
  : > "$OUT/.observer-collected"
  incluster_delete observe606 || true
  log "observe606 collected: $(cd "$OUT" && ls $OBSERVE_FILES 2>/dev/null | tr '\n' ' ')"
}
# incluster_teardown: whatever stopped the run, what the in-cluster Jobs hold comes into OUT and
# their Jobs, ServiceAccounts and RBAC are deleted (each step is idempotent: a collect that already
# ran is not repeated)
incluster_teardown() {
  if [[ "$DRY" == "1" ]]; then log "DRY: in-cluster teardown: data606 and observe606 collected if not yet, then deleted with their ServiceAccounts and RBAC"; return 0; fi
  data606_finish || true
  collect_observer
  [[ -f "$OUT/.data606-applied" ]] && incluster_delete data606
  [[ -f "$OUT/.observer-started" ]] && incluster_delete observe606
  return 0
}
# collect_copy <what> <pod> <container or ""> <remote path> <local path> <dir|file>: COLLECT's one way to copy a
# file or a directory out of a bench pod (Diego 2026-11-18, "Fix both bench gaps": run 29 N2's k6 /out copy failed
# 11 s in, its stderr discarded, no retry, and the cut viewer.jsonl it left read as a sidecar that did not finish).
# Before the copy the pod lists what it holds (each file's size and the sha256 of exactly that many bytes:
# bench/collect_copy.py's script); kubectl's stderr is kept in the run log (identities redacted, kerr_line); the copy
# is verified file by file (at least the pod's size, its first <size> bytes hashing to the pod's: a stream still
# appended to is whole, one cut short is not); a failed or short copy is tried again, every attempt and the waits
# between them inside COLLECT_TIMEOUT_S (the bound one copy already had: no new knob; the listing before it is one
# more read, bounded by its own COLLECT_TIMEOUT_S like every collect read); what the last attempt left
# is kept, as before, and the copy is recorded (collect-copies.jsonl: evaluate's collect.copies names a short or
# failed copy; a pod that could not list its files leaves the copy "unverified", a report warning).
collect_copy() {
  local what="$1" pod="$2" ctr="$3" remote="$4" dest="$5" kind="$6"
  local cflag=() deadline left attempts=0 rc vrc outcome="" manifest_ok=1 errs=() stage
  local man="$OUT/.collect-manifest" ver="$OUT/.collect-verify.json" script
  [[ -n "$ctr" ]] && cflag=(-c "$ctr")
  stage="$dest.part"
  rm -f "$ver"
  # first an "interrupted" record: a collect cap that ends this copy before its outcome leaves it named, never
  # silent (copies_check reads each copy's LAST record)
  python3 -m bench.collect_copy record --what "$what" --pod "$pod" --remote "$remote" --dest "$dest" --attempts 0 \
      --outcome interrupted --manifest-ok 0 >> "$OUT/collect-copies.jsonl" || log "COLLECT: $what: could not record the copy"
  script="$(python3 -m bench.collect_copy script)"
  if ! bounded "$COLLECT_TIMEOUT_S" "${K[@]}" --request-timeout="${COLLECT_TIMEOUT_S}s" -n bench-loadgen \
        exec "$pod" ${cflag[@]+"${cflag[@]}"} -- sh -c "$script" _ "$remote" > "$man" 2>"$KERR"; then
    manifest_ok=0
    errs+=("manifest: $(kerr_line | head -n 1)")
    log "COLLECT: $what: $pod could not list what it holds at $remote ($(kerr_line)): the copy will not be verified"
  fi
  deadline=$(( $(date +%s) + COLLECT_TIMEOUT_S ))
  while true; do
    left=$(( deadline - $(date +%s) ))
    (( left > 0 )) || break
    attempts=$(( attempts + 1 ))
    rm -rf "$stage"
    rm -f "$ver"
    [[ "$kind" == "dir" ]] && mkdir -p "$stage"
    rc=0
    bounded "$left" "${K[@]}" --request-timeout="${COLLECT_TIMEOUT_S}s" -n bench-loadgen cp ${cflag[@]+"${cflag[@]}"} \
        "$pod:$remote" "$stage" >/dev/null 2>"$KERR" || rc=$?
    if (( rc != 0 )); then
      errs+=("attempt $attempts: kubectl cp rc=$rc: $(kerr_line | head -n 1)")
      log "COLLECT: $what: copying $remote from $pod failed (attempt $attempts, rc=$rc): $(kerr_line)"
    elif (( manifest_ok == 0 )); then
      outcome=unverified
      break
    else
      vrc=0
      python3 -m bench.collect_copy verify --manifest "$man" --local "$stage" --kind "$kind" > "$ver" || vrc=$?
      if (( vrc == 0 )); then outcome=verified; break; fi
      errs+=("attempt $attempts: copied short")
      log "COLLECT: $what: the copy of $remote from $pod is short (attempt $attempts): $(python3 -c 'import json,sys; print("; ".join(json.load(open(sys.argv[1]))["short"]))' "$ver" 2>/dev/null)"
    fi
    left=$(( deadline - $(date +%s) ))
    (( left > 5 )) || break
    sleep 5
  done
  if [[ -z "${outcome:-}" ]]; then
    if [[ -s "$ver" ]]; then outcome=short; else outcome=failed; fi
    log "COLLECT: $what: $remote from $pod is $outcome after $attempts attempt(s) within ${COLLECT_TIMEOUT_S}s: kept as copied"
  fi
  # the final attempt's copy in place at once, before anything else can stop collect (a directory merged into an
  # existing one, as kubectl cp did)
  if [[ "$kind" == "dir" ]]; then
    mkdir -p "$dest"
    [[ -d "$stage" ]] && cp -R "$stage/." "$dest/" 2>/dev/null
    rm -rf "$stage"
  elif [[ -e "$stage" ]]; then
    mv -f "$stage" "$dest"
  fi
  local eargs=(--dest "$dest") e
  for e in ${errs[@]+"${errs[@]}"}; do eargs+=(--error "$e"); done
  [[ -s "$ver" ]] && eargs+=(--checked "$ver")
  python3 -m bench.collect_copy record --what "$what" --pod "$pod" --remote "$remote" --attempts "$attempts" \
      --outcome "$outcome" --manifest-ok "$manifest_ok" ${eargs[@]+"${eargs[@]}"} \
      >> "$OUT/collect-copies.jsonl" || log "COLLECT: $what: could not record the copy"
  rm -f "$man" "$ver"
  [[ "$outcome" == "verified" || "$outcome" == "unverified" ]]
}
s_collect() {
  local p
  if [[ "$DRY" == "1" ]]; then
    log "DRY: kubectl cp <each load606 pod>:/out/nav.jsonl $OUT/nav-<pod>.jsonl"
    cluster_operations     # #1422: its own DRY line
    return 0
  fi
  # Every piece is best effort and bounded: this also runs from the teardown
  # trap after a failed measure (#763), where Jobs may still be Running
  # (`kubectl logs` / `cp` work on a running pod) and any one read may fail.
  # Each read: --request-timeout AND an outer wall-clock bound, because
  # --request-timeout does not bound an open exec stream (`kubectl cp`). The
  # whole collect + evaluate runs under ONE cap (COLLECT_CAP_S, see `capped`).
  local KR=(bounded "$COLLECT_TIMEOUT_S" "${K[@]}" --request-timeout="${COLLECT_TIMEOUT_S}s")
  COLLECT_DEADLINE=$(( $(date +%s) + COLLECT_CAP_S ))     # collect's own cap (capped)
  # an outage still open from measure, or starting now, is waited out first
  api_reachable_for_collect
  # The driver's results are the FILE on its /out (#817), never its container
  # log: the kubelet rotates that, and `kubectl logs` returns only the current
  # file. The log keeps the driver's diagnostics.
  for p in $("${KR[@]}" -n bench-loadgen get pods -l job-name=load606 -o name); do
    collect_copy "the driver's results" "${p#pod/}" "" /out/nav.jsonl "$OUT/nav-${p#pod/}.jsonl" file \
      || log "could not copy the driver's results (/out/nav.jsonl) from ${p#pod/} whole: the verdict will say the stream is missing or incomplete"
    "${KR[@]}" -n bench-loadgen logs "$p" > "$OUT/driver-${p#pod/}.log" \
      || log "could not read the driver's diagnostics log from ${p#pod/}"
  done
  # #830: the k6 pod's and the browser pod's whole /out (metric stream,
  # summary, exit record) — never their container logs.
  local j dir
  for j in k6load k6browser; do
    dir="$OUT/$([[ "$j" == "k6load" ]] && echo k6 || echo browser)"
    for p in $("${KR[@]}" -n bench-loadgen get pods -l "job-name=$j" -o name); do
      mkdir -p "$dir"
      collect_copy "$j's results" "${p#pod/}" "" /out "$dir" dir \
        || log "could not copy $j's results (/out) from ${p#pod/} whole: the verdict will say the stream is missing or incomplete"
      "${KR[@]}" -n bench-loadgen logs "$p" --all-containers > "$OUT/driver-${p#pod/}.log" \
        || log "could not read $j's diagnostics log from ${p#pod/}"
    done
  done
  for p in $("${KR[@]}" -n bench-loadgen get pods -l job-name=fresh606 -o name); do
    "${KR[@]}" -n bench-loadgen logs "$p" > "$OUT/fresh-${p#pod/}.jsonl" \
      || log "could not read the fresh606 log from ${p#pod/}"
  done
  snowplow_pod_record after
  tracing_reading after
  node_platforms collect
  # #1422: what GKE did to this cluster while the run measured
  cluster_operations
  # #1089: the netns606 samples (the TCP path under snowplow), report only;
  # flushed per line, so a copy at any moment holds whole samples
  for p in $("${KR[@]}" -n bench-loadgen get pods -l job-name=netns606 -o name); do
    collect_copy "the netns606 samples" "${p#pod/}" "" /out/netns.jsonl "$OUT/netns.jsonl" file \
      || log "could not copy the netns606 samples from ${p#pod/} whole: the TCP path under snowplow will read UNMEASURED"
  done
  # How every in-cluster Job pod ended, for the verdict (#817 review): a pod
  # that died (OOMKilled, evicted, a crash), never ran (Pending / Unknown) or
  # has no pod at all makes the run INVALID with its reason in verdict.json.
  # Before mem606's bounded stop, so nothing slow can come between.
  : > "$OUT/job-pods.jsonl"
  local jp rv
  for p in $(driver_jobs) fresh606 mem606; do
    # kubectl's own exit decides: an unanswered read is retried within
    # collect's cap; one still unanswered is recorded "unreadable", never as
    # a pod that is missing ("never started": run 16's bug, at collect)
    # a verdict only when the API ANSWERED with an error, twice (read_verdict)
    while poll_sent && ! jp="$("${KR[@]}" -n bench-loadgen get pods -l "job-name=$p" -o json 2>"$KERR")"; do
      rv=0
      read_verdict "${KR[@]}" -n bench-loadgen get pods -l "job-name=$p" -o name || rv=$?
      case "$rv" in
        1) api_seen down "collect: $p pods" ;;
        0|2) api_seen ok ;;
      esac
      if [[ "$rv" == "0" || "$rv" == "4" ]] || (( $(date +%s) + COLLECT_TIMEOUT_S >= COLLECT_DEADLINE )); then
        log "could not read how the $p pod(s) ended: $(kerr_line)"
        python3 -m bench.load606 job-pod-record --job "$p" \
            --unreadable "$(case "$rv" in
                              1) echo "API did not answer" ;;
                              4) echo "kubectl's local configuration: $(kerr_line)" ;;
                              *) echo "the API answered: $(kerr_line)" ;;
                            esac)" \
            >> "$OUT/job-pods.jsonl"
        continue 2
      fi
      sleep "$DRIVE_POLL_S"
    done
    api_seen ok
    printf '%s' "$jp" | python3 -m bench.load606 job-pod-record --job "$p" >> "$OUT/job-pods.jsonl" \
      || log "could not record how the $p pod(s) ended"
  done
  # mem606: its memstats trajectory and heap profiles, both files in /out
  # (#817: its stdout log was cut at the head too in run 9). Ask it to end
  # its stream first (/out/stop → mem_end, then the wrapper's mem_exit and
  # /out/exited), so the copy is the final, framed stream; a sampler that
  # does not answer in MEM_STOP_WAIT_S is copied as is and the verdict says
  # the tail is missing.
  for p in $("${KR[@]}" -n bench-loadgen get pods -l job-name=mem606 -o name); do
    mem_stop "${p#pod/}"
    mkdir -p "$OUT/heap"
    collect_copy "mem606's trajectory and heap profiles" "${p#pod/}" "" /out "$OUT/heap" dir \
      || log "could not copy mem606's trajectory and heap profiles (/out) from ${p#pod/} whole"
    if [[ -f "$OUT/heap/mem.jsonl" ]]; then
      mv "$OUT/heap/mem.jsonl" "$OUT/mem-${p#pod/}.jsonl"
    else
      log "could not copy the mem606 trajectory (/out/mem.jsonl) from ${p#pod/}"
    fi
  done
  # #822: the streamed log is the run's snowplow log; the one-shot reads below
  # only cover a stream gap at the very end. All of it scrubbed.
  # #1297: the observer's samplers (apf, top) and its log stream end here, and
  # their files come into OUT under the names evaluate reads
  collect_observer
  "${KR[@]}" -n krateo-system logs deploy/snowplow --tail=-1 --timestamps \
    | scrub --kubelet-timestamps > "$OUT/snowplow.log" \
    || log "could not read the snowplow log"
  "${KR[@]}" -n krateo-system logs deploy/snowplow --previous --tail=-1 --timestamps 2>/dev/null \
    | scrub --kubelet-timestamps > "$OUT/snowplow-previous.log"
  [[ -s "$OUT/snowplow-previous.log" ]] || rm -f "$OUT/snowplow-previous.log"
  "${KR[@]}" top nodes > "$OUT/top-nodes.txt" || true
  # #935: the fresh identity classes, once the browser is done with them;
  # the menu classes' identities again (s_classes deleted them already)
  fresh_classes_cleanup
  menu_classes_cleanup
  : > "$COLLECTED_MARK"      # #1051: survives capped's subshell
  log "collected: $(cd "$OUT" && ls nav-*.jsonl fresh-*.jsonl mem-*.jsonl pod-after.jsonl snowplow.log 2>/dev/null | tr '\n' ' ')heap=$(ls "$OUT/heap" 2>/dev/null | wc -l | tr -d ' ')"
}
# mem_stop <pod>: ask mem606 for its final stream and wait until its wrapper
# has written the exit code — against a WALL-CLOCK deadline of
# MEM_STOP_WAIT_S, every exec included and each one bounded by what is left
# (#823 review: counting only the sleeps let 60 s execs run ~39 min, past
# COLLECT_CAP_S, killing collect before job-pods and the snowplow log).
mem_stop() {
  local pod="$1" deadline left
  deadline=$(( $(date +%s) + MEM_STOP_WAIT_S ))
  left=$(( MEM_STOP_WAIT_S < 60 ? MEM_STOP_WAIT_S : 60 ))
  bounded "$left" "${K[@]}" --request-timeout="${left}s" -n bench-loadgen exec "$pod" -- \
      touch /out/stop >/dev/null 2>&1 || { log "could not ask $pod to end its stream"; return 0; }
  while true; do
    left=$(( deadline - $(date +%s) ))
    if (( left <= 0 )); then
      log "$pod did not end its stream within ${MEM_STOP_WAIT_S}s: copying it as is"
      return 0
    fi
    (( left > 60 )) && left=60
    bounded "$left" "${K[@]}" --request-timeout="${left}s" -n bench-loadgen exec "$pod" -- \
        test -f /out/exited >/dev/null 2>&1 && return 0
    left=$(( deadline - $(date +%s) ))
    (( left > 0 )) && sleep "$(( left < 5 ? left : 5 ))"
  done
}
collect_and_evaluate() { s_collect; s_evaluate; }
s_evaluate() {
  shopt -s nullglob
  local files=("$OUT"/nav-*.jsonl "$OUT"/fresh-*.jsonl "$OUT"/preflight.jsonl
               "$OUT"/pod-*.jsonl "$OUT"/mem-*.jsonl "$OUT"/top.jsonl
               "$OUT"/top-boot.jsonl "$OUT"/boot.jsonl "$OUT"/flowcontrol-config.jsonl
               "$OUT"/image-digest.jsonl "$OUT"/job-pods.jsonl "$OUT"/cluster-shape*.jsonl
               "$OUT"/api-outages*.jsonl "$OUT"/platform-definitions.jsonl "$OUT"/command-failures.jsonl
               "$OUT"/cert-manager*.jsonl "$OUT"/host-load.jsonl "$OUT"/incluster-placement.jsonl "$OUT"/observer-pod.jsonl
               "$OUT"/netns*.jsonl "$OUT"/frontend-digest*.jsonl "$OUT"/collect-copies*.jsonl)   # globs: nullglob drops them when no file is there (frontend-digest: run 26, only with FRONTEND_TAG)
  # #919: the API server's flow-control scrapes, read by evaluate as a stream
  # (a file that is not there is reported missing)
  local r8=() k6args=() apfargs=(--apf "$OUT/apf.jsonl.gz")
  # run 23: the tracing readings (tracing_reading), INFO lines; a missing file reads UNKNOWN
  local trargs=(--tracing "$OUT/tracing.json")
  # #1422: the cluster's operations (cluster_operations), marked on every measured phase; a missing or
  # unreadable record reads "operations could not be read", never "none"
  # #1422 (2026-11-16): an operation overlapping the measure makes the arm INVALID by environment, and so does a
  # settle record that is missing or says the control plane had not settled
  # Spot nodes (owner, 2026-12-19): a node preempted, rebooted or replaced between the up and the collect readings of
  # the nodes (node_platforms: uid, boot ID, Ready) makes the arm INVALID by environment, and so does a missing reading
  local opargs=(--cluster-operations "$OUT/cluster-operations.json" --settle "$OUT/settle.json"
                --snowplow-env "$OUT/snowplow-env.json" --nodes "$OUT/cluster-shape-nodes.jsonl")
  # run 26: the frontend override and its digest, judged like snowplow's (none without FRONTEND_TAG)
  local feargs=()
  if [[ -n "$FRONTEND_TAG" ]]; then
    feargs=(--frontend-tag "$FRONTEND_TAG" --expect-frontend-digest "$EXPECTED_FRONTEND_DIGEST")
  fi
  [[ "$RUN8_REPORT" == "1" ]] && r8=(--run8)
  # #830: the page loads are the real browsers'; k6 is the load
  # #1525 review: and the run's own loadgen manifest: the renderer watch it was configured with decides how its
  # browser's loads are judged and which records it owes
  [[ "$LOAD_DRIVER" == "k6" ]] && k6args=(--k6-out "$OUT/k6" --browser-out "$OUT/browser"
                                          --browser-sessions "$BROWSER_SESSIONS" --loadgen-job "$OUT/loadgen-job.yaml")
  [[ "$LOAD_DRIVER" == "k6" && "$VIEWERS" != "1" ]] && k6args+=(--no-viewers)
  # #1508: the browser driver's log, where k6 says which session's iteration threw (a session that ended early)
  local blog
  if [[ "$LOAD_DRIVER" == "k6" ]]; then
    for blog in "$OUT"/driver-k6browser-*.log; do k6args+=(--browser-log "$blog"); done
  fi
  if [[ "$DRY" == "1" ]]; then
    log "DRY: python3 -m bench.load606 evaluate ${files[*]:-<none>} ${r8[*]:-} --profile-dir $OUT/heap ${k6args[*]:-} ${trargs[*]} ${opargs[*]} ${apfargs[*]}${feargs[*]+ ${feargs[*]}}"; return 0
  fi
  if [[ ${#files[@]} -eq 0 ]]; then log "no result files to evaluate"; return 1; fi
  # The verdict is a RESULT, not a tooling failure: record it, do not abort.
  local vrc=0
  # test hook (#1051), like BENCH_606_FAIL_AT=<step>: BENCH_606_HOLD_IN=evaluate
  # holds the step's own run here (a real evaluate takes ~810-830 s) so a signal
  # can land mid-evaluate; the teardown's evaluate is never held
  if [[ "${BENCH_606_HOLD_IN:-}" == "evaluate" && "${IN_TEARDOWN:-0}" != "1" ]]; then
    log "test hold inside evaluate"
    # a bounded call like any other, so a stop mid-hold leaves no sleep behind (#1170)
    bounded 60 sleep 60 || true
  fi
  # #1494: the exact evaluate argv, its run dir as {OUT}, kept with the evidence: `python3 -m bench.reevaluate
  # <run dir> --out F` re-runs it on a fetched copy with any later bench
  python3 -c 'import json, sys; o = sys.argv[1]; print(json.dumps([x.replace(o, "{OUT}") for x in sys.argv[2:]]))' "$OUT" \
      "${files[@]}" ${r8[@]+"${r8[@]}"} --expect-digest "$EXPECTED_IMAGE_DIGEST" --profile-dir "$OUT/heap" \
      ${k6args[@]+"${k6args[@]}"} "${trargs[@]}" "${opargs[@]}" "${apfargs[@]}" ${feargs[@]+"${feargs[@]}"} \
      > "$OUT/evaluate-argv.json" || log "WARNING: the evaluate argv could not be recorded ($OUT/evaluate-argv.json)"
  # #871: --profile-dir attributes mem606's CPU profiles by the snowplow_work label
  python3 -m bench.load606 evaluate "${files[@]}" ${r8[@]+"${r8[@]}"} \
      --expect-digest "$EXPECTED_IMAGE_DIGEST" --profile-dir "$OUT/heap" \
      ${k6args[@]+"${k6args[@]}"} "${trargs[@]}" "${opargs[@]}" "${apfargs[@]}" ${feargs[@]+"${feargs[@]}"} > "$OUT/verdict.json" || vrc=$?
  # evaluate's exit is a verdict only when it wrote one: a crash exits 1 too (FAIL's code) and leaves
  # verdict.json empty. No verdict is a tooling failure: the step fails, and the run never logs
  # "run complete" over an empty verdict.
  if ! python3 -c 'import json, sys
v = json.load(open(sys.argv[1]))
sys.exit(0 if isinstance(v, dict) and v.get("verdict") in ("PASS", "FAIL", "INVALID", "INCONCLUSIVE") else 1)' \
       "$OUT/verdict.json" 2>/dev/null; then
    log "evaluate FAILED (exit ${vrc}): $OUT/verdict.json holds no verdict; this run has none"
    return 1
  fi
  log "verdict exit=${vrc} (0 PASS, 1 FAIL, 3 INVALID, 4 INCONCLUSIVE) -> $OUT/verdict.json"
  : > "$VERDICT_MARK"        # #1051: the verdict is final; teardown never recomputes it
  # Every INVALID reason in the run log, not only in verdict.json (#817: run
  # 9's zero navigations surfaced only as `warm_navs 0`).
  local r
  while IFS= read -r r; do
    [[ -n "$r" ]] && log "INVALID: $r"
  done < <(python3 -c 'import json, sys; print("\n".join(json.load(open(sys.argv[1])).get("invalid_reasons") or []))' \
             "$OUT/verdict.json" 2>/dev/null || true)
  # report-only warnings (e.g. the #765 B shadow absent: missing, not zero)
  while IFS= read -r r; do
    [[ -n "$r" ]] && log "WARNING: $r"
  done < <(python3 -c 'import json, sys; print("\n".join((json.load(open(sys.argv[1])).get("report") or {}).get("report_warnings") or []))' \
             "$OUT/verdict.json" 2>/dev/null || true)
  # run 23: was snowplow tracing, and its connection reuse per egress (INFO, never judged): in the run log
  while IFS= read -r r; do
    [[ -n "$r" ]] && log "$r"
  done < <(python3 -c 'import json, sys; r = json.load(open(sys.argv[1])).get("report") or {}
print("\n".join(ln for k in ("tracing_report_only", "egress_connections_report_only", "nodes_report_only",
                             "go_runtime_report_only", "user_buckets_report_only", "resolve_memo_report_only",
                             "customer_serves_report_only", "serve_outcome_report_only",
                             "host_load_report_only", "incluster_report_only", "cluster_operations_report_only",
                             "snowplow_env", "boot_window_overlap_report_only")
                 for ln in (r.get(k) or {}).get("lines") or []))' \
             "$OUT/verdict.json" 2>/dev/null || true)
  # A verdict is a result, not a tooling failure: the step succeeds whatever
  # it is. Without this the loop's last `[[ -n "" ]]` (no warnings) was the
  # step's status: under set -e runs 12 and 14 exited 1 here, re-collected and
  # re-evaluated in teardown, and never logged "run complete".
  return 0
}

# s_full_widen (#1004): #870's worst case, every object of one GVR changing at
# once (bench/full_widen.py says what and how). After the evaluate step, so the
# verdict is final before it starts and nothing of it reaches a measured cell;
# before teardown. A result is recorded whatever it is ($OUT/full-widen.json,
# its lines in the run log); only tooling fails the step, after its cleanup.
# Every wait is bounded and each bound is a term of FW_S (the budget above).
FW_DIR="$OUT/full-widen"
FW_POD=""
# fw_left <deadline> <cap>: the seconds left to the deadline, at most cap (>= 1)
fw_left() {
  local l=$(( $1 - $(date +%s) ))
  (( l > $2 )) && l=$2
  (( l < 1 )) && l=1
  echo "$l"
}
fw_pod() {
  local l
  l="$(fw_left "$1" 30)"
  FW_POD="$(bounded "$l" "${K[@]}" --request-timeout="${l}s" -n bench-loadgen get pods -l job-name=fullwiden606 \
      -o 'jsonpath={.items[0].metadata.name}' 2>/dev/null || true)"
  [[ -n "$FW_POD" ]]
}
# fw_wait <file in the pod> <deadline>: 0 it exists, 3 the Job exited first, 1
# the deadline; every read in it bounded by what is left of the deadline
fw_wait() {
  local want="$1" deadline="$2" l
  while :; do
    (( $(date +%s) < deadline )) || return 1
    if fw_pod "$deadline"; then
      l="$(fw_left "$deadline" "$FW_EXEC_S")"
      bounded "$l" "${K[@]}" --request-timeout="${l}s" -n bench-loadgen exec "$FW_POD" -- test -f "$want" \
        >/dev/null 2>&1 && return 0
      l="$(fw_left "$deadline" "$FW_EXEC_S")"
      if [[ "$want" != /out/exited ]] && bounded "$l" "${K[@]}" --request-timeout="${l}s" -n bench-loadgen \
           exec "$FW_POD" -- test -f /out/exited >/dev/null 2>&1; then
        return 3
      fi
    fi
    (( $(date +%s) < deadline )) || return 1
    sleep "$PREFLIGHT_POLL_S"
  done
}
# fw_one <batch file> <deadline>: one batch of the stage's objects, re-sent
# after each of the data step's backoffs (server-side apply is idempotent)
fw_one() {
  local f="$1" deadline="$2" b
  for b in 0 $FW_BACKOFFS; do
    (( b == 0 )) || sleep "$b"
    (( $(date +%s) < deadline )) || return 1
    kapply "$f" >/dev/null 2>"$f.err" && { rm -f "$f.err"; return 0; }
  done
  return 1
}
# fw_objects <deadline> <file>...: FW_WORKERS batches at a time, as the data step
fw_objects() {
  local deadline="$1" pids=() p i=0 w bad=0
  shift
  local files=("$@")
  while (( i < ${#files[@]} )); do
    pids=()
    for (( w = 0; w < FW_WORKERS && i < ${#files[@]}; w++, i++ )); do
      fw_one "${files[i]}" "$deadline" &
      pids+=("$!")
    done
    for p in "${pids[@]}"; do wait "$p" || bad=$(( bad + 1 )); done
    (( bad == 0 )) || return 1
  done
}
# fw_local_cleanup: what the stage left on THIS disk, on every exit (the
# teardown calls it too: a signal, a pair stop or an errexit mid-stage): the N
# bodies (~70 MB at 50K), the reads' copies, and the bench password, which
# job.yaml and probe.yaml carry until kapply redacts them (#939: the run
# directory keeps no password). No cluster call.
fw_local_cleanup() {
  local f
  rm -f "$OUT/.bench-password"
  [[ -d "$FW_DIR" ]] || return 0
  rm -f "$FW_DIR"/objects-*.yaml "$FW_DIR"/objects-*.yaml.err "$FW_DIR/snowplow-deploy.json" "$FW_DIR/configmaps.json" \
      "$FW_DIR/crds-raw.json" "$FW_DIR/pods-raw.json"
  for f in "$FW_DIR/job.yaml" "$FW_DIR/probe.yaml"; do
    if [[ -f "$f" ]]; then redact_pw "$f"; fi
  done
}
# fw_cleanup: the local part, then everything the stage made in the cluster,
# each delete bounded; the CRD last, its deletion (the N objects with it)
# waited for within FW_DELETE_S
fw_cleanup() {
  local args t0
  fw_local_cleanup
  [[ -f "$FW_DIR/plan.json" ]] || return 0
  while read -r -a args; do
    bounded "$COLLECT_TIMEOUT_S" "${K[@]}" --request-timeout="${COLLECT_TIMEOUT_S}s" "${args[@]}" \
        >/dev/null 2>"$KERR" || log "full widen cleanup: $(kerr_line)"
  done < <(python3 -m bench.full_widen cleanup --user-prefix "$BENCH_USER_PREFIX")
  t0=$(date +%s)
  if bounded "$FW_DELETE_S" "${K[@]}" delete crd "$FW_CRD" --ignore-not-found --wait=true \
       --timeout="${FW_DELETE_S}s" >/dev/null 2>"$KERR"; then
    log "full widen: CRD ${FW_CRD} and its objects deleted in $(( $(date +%s) - t0 ))s"
  else
    log "full widen: the CRD ${FW_CRD} was not deleted within ${FW_DELETE_S}s ($(kerr_line)); the cluster's deletion is the backstop"
  fi
}
fw_fail() { record_failure "full widen FAILED: $*" || true; fw_cleanup; return 1; }
# fw_read <out file> <kubectl args...>: one bounded read (a FW_READS term)
fw_read() {
  local out="$1"
  shift
  bounded "$COLLECT_TIMEOUT_S" "${K[@]}" --request-timeout="${COLLECT_TIMEOUT_S}s" "$@" > "$out" 2>"$KERR"
}
s_full_widen() {
  local n bounds rc=0 since t_job f files=() pwf="$OUT/.bench-password" ln have
  # every kapply of the stage: each request bounded (kapply reads it)
  local KAPPLY_REQUEST_TIMEOUT_S="$COLLECT_TIMEOUT_S"
  FW_CRD="$(python3 -c 'from bench import full_widen as f; print(f.CRD_NAME)')"
  FW_WORKERS="$(python3 -c 'from bench import data_manifests as d; print(d.COMPOSITION_APPLY_WORKERS)')"
  FW_BACKOFFS="$(python3 -c 'from bench import data_manifests as d; print(*d.APPLY_RETRY_BACKOFFS_S)')"
  if [[ "$DRY" == "1" ]]; then
    log "DRY: full widen (#1004): after the evaluate step (the verdict is final), outside every measured window: N = $OUT/data-proof.json compositions; python3 -m bench.full_widen plan -> $FW_DIR; kapply crd.yaml; kapply the objects, ${FW_WORKERS} batches at a time (bound ${FW_CREATE_S}s); kapply probe.yaml + job.yaml; the Job's register read until it serves (bound ${FW_BOUND_S}s); kapply crd-widened.yaml, then /out/widened (the settle's clock); its settle until the build's end (bound ${FW_BOUND_S}s; job ${FW_JOB_S}s in all); copy /out; python3 -m bench.full_widen evaluate -> $OUT/full-widen.json; delete ${FW_CRD} (bound ${FW_DELETE_S}s)"
    return 0
  fi
  mkdir -p "$FW_DIR"
  since="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  n="$(python3 -m bench.full_widen proof-count < "$OUT/data-proof.json" 2>"$KERR")" \
    || { fw_fail "the data step's proof"; return 1; }
  fw_read "$FW_DIR/snowplow-deploy.json" -n krateo-system get deploy snowplow -o json \
    || { fw_fail "reading the snowplow Deployment (its relist bound)"; return 1; }
  fw_read "$FW_DIR/configmaps.json" -n krateo-system get configmap -o json \
    || { fw_fail "reading the ConfigMaps its env comes from (its relist bound)"; return 1; }
  bounds="$(python3 -m bench.full_widen bounds --deployment "$FW_DIR/snowplow-deploy.json" \
      --configmaps "$FW_DIR/configmaps.json" --rollout-timeout-s "$FW_BOUND_S" 2>"$KERR")" \
    || { fw_fail "the bounds"; return 1; }
  rm -f "$FW_DIR/snowplow-deploy.json" "$FW_DIR/configmaps.json"
  if ! python3 -c 'import json, sys; b = json.loads(sys.argv[1]); sys.exit(0 if all(x["s"] <= float(sys.argv[2]) for x in b.values()) else 1)' \
       "$bounds" "$FW_BOUND_S"; then
    fw_fail "a bound exceeds the run budget's ${FW_BOUND_S}s term: ${bounds}"
    return 1
  fi
  log "full widen: bounds ${bounds}"
  (umask 077; printf '%s' "$PW" > "$pwf")
  python3 -m bench.full_widen plan --n "$n" --scale "$SCALE" --namespaces "$NAMESPACES" --out-dir "$FW_DIR" \
      --user-prefix "$BENCH_USER_PREFIX" --password-file "$pwf" --snowplow-url "$SNOWPLOW_URL" \
      --authn-url "$AUTHN_URL" --bounds "$bounds" --linger-s "$(( FW_JOB_S + FW_READS * COLLECT_TIMEOUT_S ))" \
      --widen-wait-s "$FW_WIDEN_WAIT_S" > "$FW_DIR/objects.list" 2>"$KERR" || rc=$?
  rm -f "$pwf"
  (( rc == 0 )) || { fw_fail "the plan"; return 1; }
  log "$(kerr_line)"
  while IFS= read -r f; do if [[ -n "$f" ]]; then files+=("$f"); fi; done < "$FW_DIR/objects.list"
  bounded "$COLLECT_TIMEOUT_S" kapply "$FW_DIR/crd.yaml" || { fw_fail "creating the CRD ${FW_CRD}"; return 1; }
  bounded "$PREFLIGHT_TIMEOUT_S" "${K[@]}" wait --for=condition=Established "crd/${FW_CRD}" \
      --timeout="${PREFLIGHT_TIMEOUT_S}s" >/dev/null 2>"$KERR" \
    || { fw_fail "the CRD ${FW_CRD} not Established within ${PREFLIGHT_TIMEOUT_S}s"; return 1; }
  t_job=$(date +%s)
  capped "$FW_CREATE_S" "full widen objects" fw_objects "$(( t_job + FW_CREATE_S ))" "${files[@]}"
  (( CAPPED_HIT == 0 )) || { fw_fail "the objects were not created within ${FW_CREATE_S}s"; return 1; }
  rc=0
  have="$(bounded "$COLLECT_TIMEOUT_S" "${K[@]}" --request-timeout="${COLLECT_TIMEOUT_S}s" get "$FW_CRD" -A \
      --no-headers --chunk-size=500 2>"$KERR" | wc -l | tr -d ' ')" || rc=$?
  [[ "$have" == "$n" ]] || { fw_fail "${have:-?} of ${n} objects exist after the batches"; return 1; }
  log "full widen: ${n} objects created in $(( $(date +%s) - t_job ))s"
  rm -f "$FW_DIR"/objects-*.yaml                  # the N bodies: applied and counted
  bounded "$COLLECT_TIMEOUT_S" kapply "$FW_DIR/probe.yaml" >/dev/null 2>"$KERR" || { fw_fail "the stage's read and identity"; return 1; }
  fw_read "$FW_DIR/pods-raw.json" -n krateo-system get pods -l "$SNOWPLOW_POD_SELECTOR" -o json \
    || { fw_fail "reading snowplow's pods before the stage"; return 1; }
  python3 -m bench.full_widen restarts < "$FW_DIR/pods-raw.json" > "$FW_DIR/pods-before.json"
  # Q2 (#1050 F7): every CRD's uid and generation at the window's start (before the Job, so before armed)
  fw_read "$FW_DIR/crds-raw.json" get crd -o json || { fw_fail "reading the CRDs before the stage"; return 1; }
  python3 -m bench.full_widen crds < "$FW_DIR/crds-raw.json" > "$FW_DIR/crds-before.json"
  rm -f "$FW_DIR/crds-raw.json"
  bounded "$COLLECT_TIMEOUT_S" kapply "$FW_DIR/job.yaml" || { fw_fail "the fullwiden606 Job"; return 1; }
  t_job=$(date +%s)
  rc=0
  fw_wait /out/armed "$(( t_job + PREFLIGHT_TIMEOUT_S + FW_BOUND_S ))" || rc=$?
  if (( rc == 0 )); then
    log "full widen: the GVR serves; widening ${FW_CRD}"
    bounded "$COLLECT_TIMEOUT_S" kapply "$FW_DIR/crd-widened.yaml" || { fw_fail "widening the CRD"; return 1; }
    # the settle's clock starts here: the Job sees /out/widened (its widen wait
    # bounds this, FW_WIDEN_WAIT_S)
    if fw_pod "$(( $(date +%s) + FW_EXEC_S ))"; then
      bounded "$FW_EXEC_S" "${K[@]}" --request-timeout="${FW_EXEC_S}s" -n bench-loadgen exec "$FW_POD" -- \
          touch /out/widened >/dev/null 2>&1 || log "full widen: could not tell the Job the widen was applied: it ends never_widened"
    fi
    rc=0
    fw_wait /out/exited "$(( t_job + FW_JOB_S ))" || rc=$?
  elif (( rc == 3 )); then
    log "full widen: the Job ended before its read served (its stream says why)"
    rc=0
  fi
  (( rc == 0 )) || { fw_fail "the fullwiden606 Job did not finish within its ${FW_JOB_S}s"; return 1; }
  # and at its end (the Job has exited, so after its end); a failed read leaves the
  # file out: evaluate refuses the result (unattributable), the stage goes on
  if fw_read "$FW_DIR/crds-raw.json" get crd -o json; then
    python3 -m bench.full_widen crds < "$FW_DIR/crds-raw.json" > "$FW_DIR/crds-after.json"
  else
    log "full widen: the CRDs could not be read after the stage: its rows are unattributed (the stage FAILs)"
  fi
  rm -f "$FW_DIR/crds-raw.json"
  fw_pod "$(( $(date +%s) + COLLECT_TIMEOUT_S ))" || true
  bounded "$COLLECT_TIMEOUT_S" "${K[@]}" --request-timeout="${COLLECT_TIMEOUT_S}s" -n bench-loadgen \
      cp "${FW_POD}:/out" "$FW_DIR/out" >/dev/null 2>&1 \
    || { fw_fail "copying the Job's stream from ${FW_POD:-no pod}"; return 1; }
  fw_read "$FW_DIR/pods-raw.json" -n krateo-system get pods -l "$SNOWPLOW_POD_SELECTOR" -o json \
    || { fw_fail "reading snowplow's pods after the stage"; return 1; }
  python3 -m bench.full_widen restarts < "$FW_DIR/pods-raw.json" > "$FW_DIR/pods-after.json"
  rm -f "$FW_DIR/pods-raw.json"
  rm -f "$FW_DIR/snowplow.log"
  bounded "$COLLECT_TIMEOUT_S" "${K[@]}" --request-timeout="${COLLECT_TIMEOUT_S}s" -n krateo-system logs deploy/snowplow \
      --since-time="$since" --timestamps 2>/dev/null | scrub --kubelet-timestamps > "$FW_DIR/snowplow.log.part" \
    && mv "$FW_DIR/snowplow.log.part" "$FW_DIR/snowplow.log" \
    || log "full widen: could not read snowplow's log since ${since} (diagnostics only)"
  rm -f "$FW_DIR/snowplow.log.part"
  python3 -m bench.full_widen evaluate --stream "$FW_DIR/out/widen.jsonl" --plan "$FW_DIR/plan.json" \
      --pods-before "$FW_DIR/pods-before.json" --pods-after "$FW_DIR/pods-after.json" \
      --crds-before "$FW_DIR/crds-before.json" --crds-after "$FW_DIR/crds-after.json" \
      --out "$OUT/full-widen.json" 2>"$FW_DIR/report.txt" \
    || { fw_fail "evaluating the stage's stream: $(tail -3 "$FW_DIR/report.txt")"; return 1; }
  while IFS= read -r ln; do if [[ -n "$ln" ]]; then log "$ln"; fi; done < "$FW_DIR/report.txt"
  fw_cleanup
  return 0
}

# #1781: the refetch-window stage. After the evaluate step (the verdict is final), outside every measured window,
# before teardown. It seeds ITS OWN namespaces (bench-rf*; nothing the data step seeds), runs ONE Job (load606.py
# refetch: every cell, four arms each, A B B A), samples snowplow's CPU through the in-cluster observer beside it, and judges the
# stream with bench/refetchwindow.py (the paired customer-latency gate's own statistics). The result is recorded
# whatever it is ($OUT/refetch-window.json); only tooling fails the step, after its cleanup. Every wait is bounded
# and each bound is a term of RF_S (the budget above).
RF_DIR="$OUT/refetch"
RF_POD=""
rf_local_cleanup() {
  rm -f "$RF_DIR/job.yaml" "$RF_DIR/observe-job.yaml"       # they carry the bench password
}
# the stage's CPU source is the SAME in-cluster one the measure step's is: the observer Job (observe606:
# bench.sampler runs `kubectl top` inside the cluster, on the loadgen node; top.jsonl, read by custlat.cpu_per_phase
# and by bench/refetchwindow.py). It was collected and deleted at the collect step, so the stage starts its own
# and collects it into its own directory: the measure's top.jsonl is never touched.
rf_observer_start() {
  local mf="$RF_DIR/observe-job.yaml"
  "${INC[@]}" render-observe --context "$KCTX" --every-s "$TOP_POLL_S" --retry-s "$LOG_STREAM_RETRY_S" \
      --selector "$SNOWPLOW_POD_SELECTOR" --user-prefix "$BENCH_USER_PREFIX" --password "$PW" \
      --linger-s "$(( RF_WALL_S + PREFLIGHT_TIMEOUT_S + COLLECT_TIMEOUT_S * RF_READS ))" > "$mf" || return 1
  : > "$OUT/.observer-started"
  kapply "$mf" || return 1
  incluster_started observe606 "$mf" "$PREFLIGHT_TIMEOUT_S" || return 1
  observer_signal top
}
rf_observer_collect() {
  local pod
  pod="$(incluster_pod observe606)"
  [[ -n "$pod" ]] || { log "refetch: no observe606 pod to copy the stage's CPU samples from"; return 1; }
  observer_exec touch /out/stop >/dev/null 2>"$KERR" || log "refetch: could not ask the observer to end its samples ($(kerr_line))"
  mkdir -p "$RF_DIR/observe606"
  collect_copy "the refetch stage's CPU samples" "$pod" observe /out "$RF_DIR/observe606" dir || return 1
  [[ -f "$RF_DIR/observe606/top.jsonl" ]] && mv "$RF_DIR/observe606/top.jsonl" "$RF_DIR/top.jsonl"
  observer_exec touch /out/collected >/dev/null 2>&1 || true
  incluster_delete observe606 || true
  [[ -s "$RF_DIR/top.jsonl" ]]
}
rf_cleanup() {
  local t0
  rf_local_cleanup
  [[ -f "$RF_DIR/seeded" ]] || return 0
  incluster_delete observe606 >/dev/null 2>&1 || true      # a failed stage's observer (a collected one is gone already)
  bounded "$COLLECT_TIMEOUT_S" "${K[@]}" --request-timeout="${COLLECT_TIMEOUT_S}s" -n bench-loadgen \
      delete job/refetch606 sa/refetch606 configmap/refetch-plan --ignore-not-found >/dev/null 2>"$KERR" \
    || log "refetch cleanup: $(kerr_line)"
  t0=$(date +%s)
  if bounded "$RF_DELETE_S" "${K[@]}" delete namespace -l app=scaletest-refetch --ignore-not-found --wait=true \
       --timeout="${RF_DELETE_S}s" >/dev/null 2>"$KERR"; then
    log "refetch: the workload's namespaces deleted in $(( $(date +%s) - t0 ))s"
  else
    log "refetch: the workload's namespaces were not deleted within ${RF_DELETE_S}s ($(kerr_line)); the cluster's deletion is the backstop"
  fi
}
RF_PHASE=measured
# a failure inside the SMOKE stops the whole step before any measured cell: its own line, its own exit code, the
# smoke's evidence already on disk, and the normal teardown (the EXIT trap) after
rf_fail() {
  if [[ "$RF_PHASE" == "smoke" ]]; then
    record_failure "refetch smoke FAILED: $*" || true
    rf_cleanup
    exit "$RF_SMOKE_RC"
  fi
  record_failure "refetch window FAILED: $*" || true
  rf_cleanup
  return 1
}
rf_read() {
  local out="$1"
  shift
  bounded "$COLLECT_TIMEOUT_S" "${K[@]}" --request-timeout="${COLLECT_TIMEOUT_S}s" "$@" > "$out" 2>"$KERR"
}
# rf_seed <seed-files args...>: the fixtures, each file one bounded server-side apply
rf_seed() {
  local bound="$1" f files=()
  shift
  python3 -m bench.refetchwindow seed-files --out-dir "$RF_DIR/seed" "$@" > "$RF_DIR/seed.list" 2>"$KERR" \
    || { rf_fail "the fixtures"; return 1; }
  while IFS= read -r f; do if [[ -n "$f" ]]; then files+=("$f"); fi; done < "$RF_DIR/seed.list"
  : > "$RF_DIR/seeded"
  for f in "${files[@]}"; do
    bounded "$bound" kapply "$f" >/dev/null || { rf_fail "applying ${f##*/}"; return 1; }
  done
  rm -rf "$RF_DIR/seed"
}
# rf_wait_done <deadline> <wall_s> <shards>: the way wait_drive_done waits for the driver Jobs: poll the Job's own
# counts (ready / failed / completions); every pod Ready (its readinessProbe on /out/done) = run over, results final.
# A read the API server did not answer proves nothing and is waited out; a failed pod fails the stage at once.
rf_wait_done() {
  local deadline="$1" wall="$2" shards="$3" st ready failed want
  while true; do
    if st="$("${K[@]}" --request-timeout=60s -n bench-loadgen get job/refetch606 \
             -o jsonpath='{.status.ready}/{.status.failed}/{.spec.completions}' 2>"$KERR")"; then
      IFS=/ read -r ready failed want <<< "$st"
      want="${want:-1}"
      if [[ "${ready:-0}" -ge "$want" ]]; then return 0; fi
      if [[ "${failed:-0}" -ge 1 ]]; then rf_fail "a refetch606 shard pod failed before its results were final"; return 1; fi
    fi
    if (( $(date +%s) >= deadline )); then
      rf_fail "the Job's ${shards} shard(s) did not all finish within ${wall}s (${ready:-0}/${want:-$shards} Ready; $(kerr_line))"
      return 1
    fi
    sleep "$DRIVE_POLL_S"
  done
}
# rf_run <dir> <plan.json> <wall_s> [cells...]: snowplow's pod before, the observer (the CPU source), the sharded Job on one
# absolute schedule, every shard's stream and the observer's samples copied into <dir>, snowplow's pod after, the
# Job removed (the next run of the stage may start its own). It judges nothing: the caller does.
rf_run() {
  local dir="$1" plan="$2" wall="$3" deadline t_start pod i shards cells=()
  shift 3
  if [[ $# -gt 0 ]]; then cells=(--cells "$@"); fi
  mkdir -p "$dir/out"
  rf_read "$dir/pods-before.json" -n krateo-system get pods -l "$SNOWPLOW_POD_SELECTOR" -o json \
    || { rf_fail "reading snowplow's pods before the stage"; return 1; }
  python3 -m bench.load606 pod-record --phase before < "$dir/pods-before.json" > "$dir/pod-before.jsonl"
  rm -f "$dir/pods-before.json"
  rf_observer_start || { rf_fail "starting the observer (the stage's CPU source)"; return 1; }
  # every shard's schedule counts from t_start: after the pods have started (the stage's ready term)
  t_start=$(( $(date +%s) + PREFLIGHT_TIMEOUT_S ))
  (umask 077; python3 -m bench.refetchwindow render-job --plan "$plan" --t-start "$t_start" \
      --snowplow-url "$SNOWPLOW_URL" --authn-url "$AUTHN_URL" --password "$PW" \
      --linger-s "$(( COLLECT_TIMEOUT_S * RF_READS + 600 ))" ${cells[@]+"${cells[@]}"} --out "$RF_DIR/job.yaml") 2>"$KERR" \
    || { rf_fail "rendering the Job"; return 1; }
  shards="$(python3 -c 'import json, sys; print(json.load(open(sys.argv[1]))["shards"])' "$plan")"
  bounded "$COLLECT_TIMEOUT_S" kapply "$RF_DIR/job.yaml" || { rf_fail "the refetch606 Job"; return 1; }
  rm -f "$RF_DIR/job.yaml"
  deadline=$(( t_start + wall ))        # t_start already holds the pods' ready term
  # every shard's pod turns Ready when its /out/done exists (its results are final)
  rf_wait_done "$deadline" "$wall" "$shards" || return 1
  rf_observer_collect || { rf_fail "collecting the observer's CPU samples"; return 1; }
  if [[ "$dir" != "$RF_DIR" ]]; then mv "$RF_DIR/top.jsonl" "$dir/top.jsonl" || { rf_fail "moving the observer's samples"; return 1; }; fi
  i=0
  for pod in $(bounded "$COLLECT_TIMEOUT_S" "${K[@]}" --request-timeout="${COLLECT_TIMEOUT_S}s" -n bench-loadgen get pods \
        -l job-name=refetch606 -o 'jsonpath={.items[*].metadata.name}' 2>/dev/null); do
    bounded "$COLLECT_TIMEOUT_S" "${K[@]}" --request-timeout="${COLLECT_TIMEOUT_S}s" -n bench-loadgen \
        cp "${pod}:/out/refetch.jsonl" "$dir/out/refetch-${i}.jsonl" >/dev/null 2>&1 \
      || { rf_fail "copying a shard's stream from ${pod}"; return 1; }
    i=$(( i + 1 ))
  done
  (( i == shards )) || { rf_fail "${i} of ${shards} shard streams copied"; return 1; }
  rf_read "$dir/pods-after.json" -n krateo-system get pods -l "$SNOWPLOW_POD_SELECTOR" -o json \
    || { rf_fail "reading snowplow's pods after the stage"; return 1; }
  python3 -m bench.load606 pod-record --phase after < "$dir/pods-after.json" > "$dir/pod-after.jsonl"
  rm -f "$dir/pods-after.json"
  # the Job and its pods are gone before anything starts again (foreground: the pods first)
  bounded "$COLLECT_TIMEOUT_S" "${K[@]}" --request-timeout="${COLLECT_TIMEOUT_S}s" -n bench-loadgen \
      delete job/refetch606 sa/refetch606 configmap/refetch-plan --ignore-not-found --cascade=foreground >/dev/null 2>"$KERR" \
    || { rf_fail "removing the Job before the next run of the stage ($(kerr_line))"; return 1; }
}
s_refetch() {
  local KAPPLY_REQUEST_TIMEOUT_S="$COLLECT_TIMEOUT_S" cells=() msg
  if [[ "$DRY" == "1" ]]; then
    log "DRY: refetch window (#1781): after the evaluate step, outside every measured window. FIRST seed ALL the fixtures once (shared + list100/1000/5000: seed-files -> kapply each: namespaces + RBAC, RESTActions, the ConfigMaps; bound ${RF_SEED_S}s) and read them back. THEN the live SMOKE (smoke plan: 20 users, the real ${RF_SHARDS} shards, the identity-independent key, one changing widget, both windows, ~${RF_SMOKE_WALL_S}s; plus each list kind read as 3 sampled identity classes): python3 -m bench.refetchwindow plan --smoke + the observer + the sharded Job + evaluate-smoke (fixtures_seeded, list_views_correct) -> $OUT/refetch-smoke.json; a failure stops the step with 'refetch smoke FAILED: <check>' and exit ${RF_SMOKE_RC}, before any measured cell; a pass records refetch_smoke: PASS and goes on. THEN the measured stage: python3 -m bench.refetchwindow plan (span ${RF_SPAN_S}s, warm ${RF_WARM_S}s, list scale ${RF_SCALE}) -> $RF_DIR/plan.json (the fixtures are already seeded); snowplow's pod before; the observer Job (render-observe, the measure step's own in-cluster CPU source) samples kubectl top every ${TOP_POLL_S}s -> $RF_DIR/top.jsonl; render-job -> kapply the sharded refetch606 Job (one pod per shard, one absolute schedule); every pod's /out/done until the workload's ${RF_WALL_S}s; copy each pod's /out; the observer's; snowplow's pod after; python3 -m bench.refetchwindow evaluate -> $OUT/refetch-window.json; delete the Job and the namespaces labelled app=scaletest-refetch (bound ${RF_DELETE_S}s)"
    return 0
  fi
  mkdir -p "$RF_DIR/smoke"
  # ---- the smoke: a mechanics check on the real cluster before any measured cell ----
  RF_PHASE=smoke
  python3 -m bench.refetchwindow plan --smoke --shards "$RF_SHARDS" --scale "$RF_SCALE" --out "$RF_DIR/smoke/plan.json" \
      2>"$RF_DIR/smoke/plan.txt" || { rf_fail "the plan"; return 1; }
  # ALL the fixtures are seeded here, once, before the smoke (the measured cells need them anyway), then read back:
  # one namespace name per seeded ConfigMap; the smoke's judge counts them against the plan
  rf_seed "$RF_SEED_S" --scale "$RF_SCALE" || return 1
  rf_read "$RF_DIR/smoke/fixtures.txt" get configmaps -A -l app=scaletest-refetch \
      -o 'jsonpath={range .items[*]}{.metadata.namespace}{"\n"}{end}' || { rf_fail "reading the seeded fixtures back"; return 1; }
  rf_run "$RF_DIR/smoke" "$RF_DIR/smoke/plan.json" "$RF_SMOKE_WALL_S" || return 1
  if python3 -m bench.refetchwindow evaluate-smoke --stream "$RF_DIR"/smoke/out/refetch-*.jsonl --top "$RF_DIR/smoke/top.jsonl" \
       --pod-before "$RF_DIR/smoke/pod-before.jsonl" --pod-after "$RF_DIR/smoke/pod-after.jsonl" \
       --fixtures "$RF_DIR/smoke/fixtures.txt" --out "$OUT/refetch-smoke.json" > "$RF_DIR/smoke/summary.txt" 2>"$RF_DIR/smoke/report.txt"; then
    log "$(cat "$RF_DIR/smoke/summary.txt")"
  else
    msg="$(head -1 "$RF_DIR/smoke/summary.txt")"
    [[ -n "$msg" ]] || msg="refetch smoke FAILED: the judge did not answer ($(tail -1 "$RF_DIR/smoke/report.txt"))"
    log "$msg"
    rf_fail "${msg#refetch smoke FAILED: }"      # exits RF_SMOKE_RC
  fi
  # ---- the measured cells ----
  RF_PHASE=measured
  python3 -m bench.refetchwindow plan --span-s "$RF_SPAN_S" --warm-s "$RF_WARM_S" --scale "$RF_SCALE" --users "$USERS" \
      --out "$RF_DIR/plan.json" 2>"$RF_DIR/plan.txt" || { rf_fail "the plan"; return 1; }
  log "refetch window: plan $(cat "$RF_DIR/plan.txt")"
  if [[ -n "$RF_CELLS" ]]; then cells=($RF_CELLS); fi
  rf_run "$RF_DIR" "$RF_DIR/plan.json" "$RF_WALL_S" ${cells[@]+"${cells[@]}"} || return 1
  python3 -m bench.refetchwindow evaluate --stream "$RF_DIR"/out/refetch-*.jsonl --top "$RF_DIR/top.jsonl" \
      --pod-before "$RF_DIR/pod-before.jsonl" --pod-after "$RF_DIR/pod-after.jsonl" \
      --out "$OUT/refetch-window.json" 2>"$RF_DIR/report.txt" > "$RF_DIR/summary.txt" \
    || { rf_fail "evaluating the stage's stream: $(tail -3 "$RF_DIR/report.txt")"; return 1; }
  log "refetch window: $(cat "$RF_DIR/summary.txt")"
  rf_cleanup
  return 0
}

# #1297: the orchestrator's own load. Refused here, before any cloud call, when its 1-minute load
# exceeds its CPU count (run 24: load ~90 on 8 CPUs failed the data step on every arm; bench/hostload.py);
# then recorded every 15 s into host-load.jsonl for the whole run, which evaluate says with the verdict.
# A refusal writes nothing into OUT, so the same RUN_NAME can start once the host is quiet.
host_load_preflight() {
  local msg rc=0
  msg="$(python3 -m bench.hostload check --out "$OUT/host-load.jsonl" $([[ "$DRY" == "1" ]] && printf -- --dry) 2>&1)" || rc=$?
  if (( rc != 0 )); then
    printf '%s\n' "$msg" >&2
    exit 2
  fi
  log "host load: ${msg}"
}
HOST_LOAD_PIDFILE="$OUT/.host-load.pid"
start_host_load() {
  if [[ "$DRY" == "1" ]]; then log "DRY: python3 -m bench.hostload record --every-s 15 --out host-load.jsonl (in OUT)"; return 0; fi
  python3 -m bench.hostload record --every-s 15 --out "$OUT/host-load.jsonl" 2>>"$OUT/host-load.err" &
  echo "$!" > "$HOST_LOAD_PIDFILE"
  log "recording the orchestrator's host load every 15 s -> host-load.jsonl (in OUT)"
}
stop_host_load() {
  local pid
  [[ -f "$HOST_LOAD_PIDFILE" ]] || return 0
  pid="$(cat "$HOST_LOAD_PIDFILE")"
  rm -f "$HOST_LOAD_PIDFILE"       # first: no later caller kills this PID again
  kill -TERM "$pid" 2>/dev/null || true
  wait "$pid" 2>/dev/null || true
}
host_load_preflight
start_host_load
log "run budget: ${budget_line}; fits TTL_HOURS=${TTL_HOURS} (${TTL_S} s; ${TTL_HOW}) minus ${TTL_MARGIN_S} s"
log "k6 customers: K6_SPAN=${K6_SPAN}, DRIVE_S=${DRIVE_S} s, composite burst at ${COMPOSITE_BURST_AT_S} s"
step apis      s_apis
step source    s_source
step login-contract s_login_contract
step cert-manager-source s_cert_manager_source
step schema    s_schema
step registry  s_registry
step snowplow-env snowplow_env_render
step portal-routes s_portal_routes
step reap      s_reap
step up        s_up
step psi       s_psi
step cert-manager s_cert_manager
step install   s_install
step platform  s_wait_platform
if [[ "$VERIFY483" == "1" ]]; then step verify483 s_verify483; fi
step env       s_env
if [[ "$REHEARSAL" == "env" ]]; then
  step rehearsal s_rehearsal
  log "rehearsal complete: $OUT (no load ran; the teardown deletes the cluster)"
  exit 0
fi
step preflight s_preflight
step data      s_data
if [[ "$LOAD_DRIVER" == "k6" ]]; then step classes s_classes; fi
step settle    s_settle
step reboot    s_reboot
step digest    s_digest
step measure   s_measure
step collect   capped "$COLLECT_CAP_S" "collect" s_collect
step evaluate  s_evaluate
log "run complete: $OUT"
# test hook (#1051), like BENCH_606_FAIL_AT=<step>: a failure after the verdict,
# as any step after evaluate would fail
if [[ "$FAIL_AT" == "complete" ]]; then log "injected failure after run complete"; exit 1; fi
# #1004: after "run complete", so the pair reads this run as complete (its
# verdict is final, and teardown never recomputes it: #1051) whatever the
# stage does; its failure is this run's alone
if [[ -n "$FULL_WIDEN_GO" ]]; then step full-widen s_full_widen; fi
if [[ -n "$REFETCH_GO" ]]; then step refetch s_refetch; fi
