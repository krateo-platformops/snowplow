#!/usr/bin/env bash
# #606 / #865 — PAIRED runs (Diego 2026-10-23), generalised to N runs in ONE
# window (run 22, Diego 2026-11-07): every run in parallel, each on its own
# TEMPORARY cluster (one run606.sh each, with its own teardown layers), from
# ONE bench checkout at one commit, on one schedule with k6's customers on
# through every churn step (K6_SPAN=churn). Then one paired customer-latency
# verdict per PAIR (bench/custlat.py pair: the candidate against the baseline
# per phase, the spread from the baseline's own data).
#
# LAUNCH (run 23 on): a paid launch is started DETACHED, never as a child of
# the session that types it. Run 22's launcher was killed when the Claude Code
# session restarted (its SIGTERM reached the process tree) and its teardown did
# not complete; macOS has no setsid(1). From this directory:
#   <every variable below> python3 -m bench.detach --log <LOG> --pidfile <PIDFILE> \
#       -- bash run606_pair.sh
# It prints the pid and returns at once; the launcher runs in a session and a
# process group of its own, re-parented away from the session, SIGHUP ignored,
# stdin /dev/null, stdout and stderr appended to <LOG> (bench/detach.py). Keep
# <LOG> and <PIDFILE> outside every run's OUT and PAIR_OUT. Watch it with
# `tail -f <LOG>` (and PAIR_OUT/pair.log); stop it with
# `kill -TERM "$(cat <PIDFILE>)"`, which stops every run below, each tearing
# its own cluster down. A BENCH_606_DRY_RUN=1 pass needs no detaching.
# From a disposable GCE VM instead of the laptop (Diego 2026-11-10): bench/vm606.py creates the VM
# as the orchestrator service account, copies the pull token, and runs this same detached launch
# there at one bench commit (`python3 -m bench.vm606 --help`; its module doc is the procedure).
#
# RUNS  (default "A B"): the runs' labels, each [A-Z][A-Z0-9]*, two or more.
# PAIRS (default "A:B"): the comparisons, each BASELINE:CANDIDATE, both labels
#       in RUNS. A run may sit in several pairs (run 22: RUNS="R N C",
#       PAIRS="R:C N:C", C shared): every pair reads its runs' collected files.
#       Every run must be in at least one pair: a cluster that no comparison
#       reads is refused. Two runs and one pair is the case PAIRS="A:B" always was.
# REPLICA_PAIR (run 24, Diego 2026-11-09; default: none): one pair of PAIRS
#       declared the launch's A/A replica, e.g. RUNS="N1 N2 N2B" PAIRS="N1:N2
#       N2:N2B" REPLICA_PAIR="N2:N2B": its two runs run the SAME image on two
#       clusters (EXPECTED_IMAGE_DIGEST equal, required; refused otherwise), and it
#       gets no paired verdict of its own: its replica (`custlat replica --in-run`,
#       the same ratios as customer_latency_replica_runs12_13.json, measured on this
#       schedule, steady included) is $PAIR_OUT/replica-<L1>-<L2>.json, and it is
#       the between-run term of EVERY other pair, in place of the committed file.
#       A REPLICA_PAIR not in PAIRS, or with nothing to calibrate (no other pair), is
#       refused. Without REPLICA_PAIR the committed file is the replica, as before.
#       The replica's arms stay up only while a pair it calibrates can be compared.
#
# Per run L (required):  RUN_NAME_L, SNOWPLOW_TAG_L, EXPECTED_IMAGE_DIGEST_L,
#                        BENCH_606_GO_L (Diego's go PER RUN, as run606.sh:
#                        <YYYYMMDD>-<RUN_NAME>); OUT_L optional.
# Per run L (optional, run 26): FRONTEND_TAG_L + EXPECTED_FRONTEND_DIGEST_L, both
#       or neither: run606.sh's frontend override (componentValues.frontend.image.tag,
#       its registry preflight, its digest gate before any load). The same on EVERY
#       run (refused otherwise): a pair compares snowplow only. pair.json and the
#       runs line record it per run; each paired verdict's `frontend` says what
#       both runs' gates observed.
# #1004's full-widen stage (after each run's evaluate step): BENCH_1004_GO_L,
# Diego's go for it PER RUN in the same form; on every run or on none (part of
# a stage cannot be compared), and its one switch.
# Everything else in the environment is shared by every run, so the schedules
# are the same by construction (and custlat pair checks it from the data). The
# per-run names themselves (RUN_NAME, SNOWPLOW_TAG, ...) and K6_SPAN other than
# churn are refused: they would apply to every run or break the pairs. Run
# names are unique; the two runs of a pair run two different images.
#
# Nothing is created before EVERY run passed run606.sh's own refusals: a dry
# pass of each (BENCH_606_DRY_RUN=1) runs first, then ONE quota read for every
# cluster together. BENCH_606_DRY_RUN=1 here stops after it.
#
# Stopping. run606.sh exits 0 once its evaluate step ran, whatever the verdict
# (a verdict is a result); it logs "run complete: <OUT>" then. A run that
# exits non-zero WITHOUT that line failed as tooling or infrastructure: every
# pair it is in can no longer be compared. A run still going is stopped when
# EVERY pair it is in has lost a run, since its cluster then feeds no
# comparison; while one of its pairs can still be compared, it runs on (run
# 22: N failing leaves R:C, so R and C go on; C failing ends both pairs). A
# run that completed and then exited non-zero (e.g. its gke-down failed) is a
# measurement; nothing is stopped. Each run is ONE background simple command
# ending in exec (env -> bash run606.sh), so its PID is run606's own shell
# under bash 3.2 as under 5: a signal reaches run606's trap, which tears its
# cluster down. Background jobs of a non-interactive shell ignore SIGINT, so a
# Ctrl-C (INT) or a TERM to this script is forwarded as TERM to every run.
#
# OUT_L: each run's OUT (default: run606.sh's, per RUN_NAME); an OUT that
# already holds a run (verdict.json or run.log) is refused, and so is a
# PAIR_OUT that holds a pair (pair.json, any paired-verdict-*.json or replica-*.json).
# Out: $PAIR_OUT/pair.json (bench commit, every run's name / tag / digest /
# OUT, the pairs, the replica pair), pair.log, <L>.console, per pair
# paired-verdict-<BASELINE>-<CANDIDATE>.json, and with REPLICA_PAIR
# replica-<L1>-<L2>.json (no verdict of its own). Exit: the pairs' verdicts
# together: 1 when any pair FAILs (a pair's FAIL is that comparison's result,
# whatever another pair says), else 3 when any is INVALID, else 4 when any is
# INCONCLUSIVE, else 6 when any is PARTIAL (#1710: every judged cell passes but a gate phase is INVALID by
# environment: not a PASS), else 0 (every pair PASS); one pair's exit is its own verdict's.
# 2 = refused before anything was created (#1171: every run's footprint,
# together, against every regional quota they consume: bench/gke.py
# RUN_QUOTAS); 5 = the evidence is not safe (#1194): whatever the verdicts
# say, the launch is NOT finished. Each run publishes its own before its
# cluster goes (run606.sh). The launcher publishes pair.json before any run
# starts, and all of PAIR_OUT once the verdicts exist, which is after every
# cluster went: they are computed from files the runs already published, so
# they can be computed again. It then verifies every run's published copy; a
# run that never reached a cluster owes none.
# A restart of a pair's candidate FAILs that pair; a restart of its baseline
# is recorded and its not-Ready time is removed from both runs of the pair
# (bench/custlat.py's module doc): the pair reads each run's k6 stream from
# its OUT for that.
set -Eeuo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$HERE"
DRY="${BENCH_606_DRY_RUN:-0}"
RUN606="$HERE/run606.sh"
REPLICA="$HERE/customer_latency_replica_runs12_13.json"

refuse() { echo "refusing: $*" >&2; exit 2; }
# #1390: the statistics stage (and its helpers: is_replica, verdict_file, pair_cmd, replica_cmd, stat_step), one file
# this launcher and an offline re-run from the durable copy (bench.durable rejudge) both run
source "$HERE/run606_stats.sh"
# one arm's steps (runenv, durable_copy, durable_fetch), the same for run606_single.sh
source "$HERE/run606_arm.sh"
read -r -a LABELS <<< "${RUNS:-A B}"
read -r -a PAIR_LIST <<< "${PAIRS:-A:B}"
(( ${#LABELS[@]} >= 2 )) || refuse "RUNS names ${#LABELS[@]} run(s): a comparison needs two or more"
# a launch measures: the one-cluster rehearsal mode (run606.sh BENCH_606_REHEARSAL: no load, no verdict)
# would turn every run of it into a rehearsal that still creates its cluster
[[ -z "${BENCH_606_REHEARSAL:-}" ]] || refuse "BENCH_606_REHEARSAL is set (${BENCH_606_REHEARSAL}): a launch never carries it (the rehearsal is one run606.sh run, with no load): unset it"
(( ${#PAIR_LIST[@]} >= 1 )) || refuse "PAIRS names no comparison"
is_label() { local x; for x in "${LABELS[@]}"; do [[ "$x" == "$1" ]] && return 0; done; return 1; }
seen=" "
for x in "${LABELS[@]}"; do
  [[ "$x" =~ ^[A-Z][A-Z0-9]*$ ]] || refuse "RUNS: '$x' is not a label ([A-Z][A-Z0-9]*: it names the run's variables, ${x}_...)"
  [[ "$seen" != *" $x "* ]] || refuse "RUNS names $x twice"
  seen="$seen$x "
done
seen=" "
for p in "${PAIR_LIST[@]}"; do
  [[ "$p" =~ ^([A-Z][A-Z0-9]*):([A-Z][A-Z0-9]*)$ ]] || refuse "PAIRS: '$p' is not BASELINE:CANDIDATE"
  is_label "${BASH_REMATCH[1]}" && is_label "${BASH_REMATCH[2]}" \
    || refuse "PAIRS: $p names a run that is not in RUNS (${LABELS[*]})"
  [[ "${BASH_REMATCH[1]}" != "${BASH_REMATCH[2]}" ]] || refuse "PAIRS: $p compares a run with itself"
  [[ "$seen" != *" $p "* ]] || refuse "PAIRS names $p twice"
  seen="$seen$p "
done
# in_pair <label> <pair>: the run is one of the pair's two
in_pair() { [[ "${2%%:*}" == "$1" || "${2##*:}" == "$1" ]]; }
for x in "${LABELS[@]}"; do
  n=0; for p in "${PAIR_LIST[@]}"; do in_pair "$x" "$p" && n=$(( n + 1 )); done
  (( n > 0 )) || refuse "run $x is in no pair (PAIRS: ${PAIR_LIST[*]}): its cluster would feed no comparison"
done
for x in "${LABELS[@]}"; do
  for v in RUN_NAME SNOWPLOW_TAG EXPECTED_IMAGE_DIGEST; do
    # #1656: a candidate arm's digest is the build's, never in the env file
    [[ "$v" == EXPECTED_IMAGE_DIGEST ]] && is_candidate "$x" && continue
    w="${v}_$x"; [[ -n "${!w:-}" ]] || refuse "$w is required (one per run)"
  done
done
for v in RUN_NAME SNOWPLOW_TAG EXPECTED_IMAGE_DIGEST BENCH_606_GO BENCH_1004_GO OUT FRONTEND_TAG EXPECTED_FRONTEND_DIGEST SNOWPLOW_ENV EXPECTED_EXPVAR_FAMILIES SNOWPLOW_IMAGE_REGISTRY SNOWPLOW_IMAGE_REPOSITORY CANDIDATE_PRS CANDIDATE_COMMIT CANDIDATE_RECORD; do
  [[ -z "${!v:-}" ]] || refuse "$v is per run (set ${v}_<run>, one per run of ${LABELS[*]}): unset it"
done
# #1656: a CANDIDATE arm (bench/candidate.py: SNOWPLOW_IMAGE_REPOSITORY_<L>, CANDIDATE_PRS_<L>, CANDIDATE_COMMIT_<L>, with
# SNOWPLOW_TAG_<L> the commit) declares its whole and consistent, offline here (its live facts are the kit's
# conditions: bench.candidate verify). A candidate never stands in the A/A replica pair: a replica runs ONE image twice.
for x in "${LABELS[@]}"; do
  candidate_check "$x" || refuse "${CANDIDATE_MSG#refusing: }"
done
# Run 26: the frontend image, per run like snowplow's (FRONTEND_TAG_<L> and
# EXPECTED_FRONTEND_DIGEST_<L>, both or neither; run606.sh renders and gates it).
# A pair compares SNOWPLOW only: every run runs one frontend, so every run's
# FRONTEND_TAG and EXPECTED_FRONTEND_DIGEST are the same (all unset: the
# installer's pinned frontend on every run, as before).
fx="${LABELS[0]}"
for x in "${LABELS[@]}"; do
  ft="FRONTEND_TAG_$x" fd="EXPECTED_FRONTEND_DIGEST_$x"
  if [[ -n "${!ft:-}" && -z "${!fd:-}" ]] || [[ -z "${!ft:-}" && -n "${!fd:-}" ]]; then
    refuse "$ft and $fd are set together or not at all (run $x)"
  fi
  ftx="FRONTEND_TAG_$fx" fdx="EXPECTED_FRONTEND_DIGEST_$fx"
  [[ "${!ft:-}" == "${!ftx:-}" ]] \
    || refuse "$ft (${!ft:-unset}) and $ftx (${!ftx:-unset}) differ: a pair compares snowplow only, every run runs one frontend"
  [[ "${!fd:-}" == "${!fdx:-}" ]] \
    || refuse "$fd (${!fd:-unset}) and $fdx (${!fdx:-unset}) differ: a pair compares snowplow only, every run runs one frontend"
done
# Each run's DECLARED snowplow environment (SNOWPLOW_ENV_<L>, bench/snowplow_env.py: Go runtime keys,
# explicit values, applied through the installer's values and read back from the pod before load).
# Every run declares the SAME KEYS, or none does: a run that left a key out would take the
# installer's default for it by silence. The values may differ: that is what such a launch compares.
env_args=()
for x in "${LABELS[@]}"; do se="SNOWPLOW_ENV_$x"; env_args+=("${x}=${!se:-}"); done
env_msg="$(python3 -m bench.snowplow_env same-keys "${env_args[@]}" 2>&1)" || refuse "${env_msg#refusing: }"
# same_env <a> <b>: the two runs declare the same snowplow env (key by key)
same_env() {
  local ea="SNOWPLOW_ENV_$1" eb="SNOWPLOW_ENV_$2"
  [[ "$(printf '%s\n' ${!ea:-} | sort)" == "$(printf '%s\n' ${!eb:-} | sort)" ]]
}
[[ -z "${DRIVE_S:-}" ]] || refuse "DRIVE_S is derived by K6_SPAN=churn: unset it"
[[ "${K6_SPAN:-churn}" == "churn" ]] || refuse "a pair runs K6_SPAN=churn (customers on through every churn step)"
[[ "${LOAD_DRIVER:-k6}" == "k6" ]] || refuse "a pair compares k6's customers: LOAD_DRIVER=k6"
for x in "${LABELS[@]}"; do
  for y in "${LABELS[@]}"; do
    [[ "$x" < "$y" ]] || continue
    nx="RUN_NAME_$x" ny="RUN_NAME_$y"
    [[ "${!nx}" != "${!ny}" ]] || refuse "RUN_NAME_$x and RUN_NAME_$y are the same: every cluster needs its own name"
    # the end-of-run sweep leaves a name while a listed cluster's name begins it or starts with it (bench/sweep.py
    # related()): two such arms would each fail the other's sweep
    [[ "${!nx}" != "${!ny}"* && "${!ny}" != "${!nx}"* ]] \
      || refuse "RUN_NAME_$x (${!nx}) and RUN_NAME_$y (${!ny}): one begins the other, so each arm's end-of-run sweep would refuse while the other's cluster is listed"
  done
done
REPLICA_PAIR="${REPLICA_PAIR:-}"
if [[ -n "$REPLICA_PAIR" ]]; then
  [[ " ${PAIR_LIST[*]} " == *" $REPLICA_PAIR "* ]] \
    || refuse "REPLICA_PAIR $REPLICA_PAIR is not in PAIRS (${PAIR_LIST[*]}): the A/A replica must be one of the launch's pairs"
  (( ${#PAIR_LIST[@]} >= 2 )) \
    || refuse "REPLICA_PAIR $REPLICA_PAIR is the only pair: an A/A replica calibrates other pairs, and there is none"
  for x in "${REPLICA_PAIR%%:*}" "${REPLICA_PAIR##*:}"; do
    ! is_candidate "$x" || refuse "REPLICA_PAIR $REPLICA_PAIR: run $x is a candidate arm: an A/A replica runs ONE release image on both arms"
  done
  da="EXPECTED_IMAGE_DIGEST_${REPLICA_PAIR%%:*}" db="EXPECTED_IMAGE_DIGEST_${REPLICA_PAIR##*:}"
  [[ "${!da}" == "${!db}" ]] \
    || refuse "REPLICA_PAIR $REPLICA_PAIR: an A/A replica runs ONE image on both arms; ${da} (${!da}) and ${db} (${!db}) differ"
  same_env "${REPLICA_PAIR%%:*}" "${REPLICA_PAIR##*:}" \
    || refuse "REPLICA_PAIR $REPLICA_PAIR: an A/A replica runs ONE snowplow env on both arms; SNOWPLOW_ENV_${REPLICA_PAIR%%:*} and SNOWPLOW_ENV_${REPLICA_PAIR##*:} differ"
fi
for p in "${PAIR_LIST[@]}"; do
  is_replica "$p" && continue
  da="$(arm_image "${p%%:*}")" db="$(arm_image "${p##*:}")"
  # a pair compares two images, or ONE image under two declared snowplow envs
  if [[ "$da" == "$db" ]] && same_env "${p%%:*}" "${p##*:}"; then
    refuse "pair $p: the two digests are the same image and the two runs declare the same snowplow env: nothing to compare (an A/A replica is declared by REPLICA_PAIR)"
  fi
done
# #1004: the full-widen stage runs on every run or on none
fw=0; for x in "${LABELS[@]}"; do v="BENCH_1004_GO_$x"; [[ -n "${!v:-}" ]] && fw=$(( fw + 1 )); done
(( fw == 0 || fw == ${#LABELS[@]} )) \
  || refuse "BENCH_1004_GO_<run>: set it on every run of ${LABELS[*]} (the full-widen stage on every arm) or on none (${fw} set)"
if [[ "$DRY" != "1" ]]; then
  today="$(date -u +%Y%m%d)"
  for x in "${LABELS[@]}"; do
    go="BENCH_606_GO_$x" fwg="BENCH_1004_GO_$x" nm="RUN_NAME_$x"
    [[ "${!go:-}" == "${today}-${!nm}" ]] || refuse "$go must be '${today}-${!nm}' (Diego's go for run $x)"
    if (( fw > 0 )); then
      [[ "${!fwg}" == "${today}-${!nm}" ]] || refuse "$fwg must be '${today}-${!nm}' (Diego's go for the full-widen stage on run $x)"
    fi
  done
fi
# one commit, nothing uncommitted under the bench: every run executes it
BENCH_SHA="$(git -C "$HERE" rev-parse HEAD)" || refuse "the bench is not a git checkout"
dirty="$(git -C "$HERE" status --porcelain -- . | head -5)"
if [[ -n "$dirty" ]]; then
  [[ "$DRY" == "1" ]] || refuse "uncommitted changes under the bench: every run must be one commit (${dirty//$'\n'/, })"
fi
PAIR_NAME="pair"
for x in "${LABELS[@]}"; do nm="RUN_NAME_$x"; PAIR_NAME="${PAIR_NAME}-${!nm}"; done
PAIR_OUT="${PAIR_OUT:-$(python3 -m bench.evidence run-dir "$PAIR_NAME")}"
for x in "${LABELS[@]}"; do
  out="OUT_$x" nm="RUN_NAME_$x"
  [[ -n "${!out:-}" ]] || printf -v "$out" '%s' "$(python3 -m bench.evidence run-dir "${!nm}")"   # run606.sh's own default OUT
done
for x in "${LABELS[@]}"; do
  for y in "${LABELS[@]}"; do
    [[ "$x" < "$y" ]] || continue
    ox="OUT_$x" oy="OUT_$y"
    [[ "${!ox}" != "${!oy}" ]] || refuse "OUT_$x and OUT_$y are the same directory"
  done
done
REPLICA_FILE=""
if [[ -n "$REPLICA_PAIR" ]]; then
  REPLICA_FILE="$PAIR_OUT/replica-${REPLICA_PAIR%%:*}-${REPLICA_PAIR##*:}.json"
  REPLICA="$REPLICA_FILE"           # every other pair's between-run term: this launch's A/A pair
fi
PAIR_EVIDENCE="$(python3 -m bench.evidence dest "$PAIR_NAME")"
PAIR_RUN_ID="${PAIR_NAME}-$(date -u +%Y%m%dT%H%M%SZ)-$$"
LAUNCH_ID="$PAIR_RUN_ID"            # run606_arm.sh's durable_copy / durable_fetch
# #1390: the evidence bucket every arm's run directory is copied to (bench/durable.py; vm606 up ensures it)
EVIDENCE_BUCKET="$(python3 -m bench.durable bucket ${PROJECT:+"$PROJECT"})"
if [[ "$DRY" != "1" ]]; then
  for x in "${LABELS[@]}"; do
    out="OUT_$x"
    for f in verdict.json run.log; do
      [[ ! -e "${!out}/$f" ]] || refuse "OUT_$x (${!out}) already holds a run ($f): a pair would grade it; use a new RUN_NAME_$x or OUT_$x"
    done
  done
  for f in "$PAIR_OUT/pair.json" "$PAIR_OUT"/paired-verdict*.json "$PAIR_OUT"/replica-*.json; do
    [[ ! -e "$f" ]] || refuse "PAIR_OUT ($PAIR_OUT) already holds a pair (${f##*/}): it is never written over; use new run names or a new PAIR_OUT"
  done
fi
python3 -m bench.evidence preflight --dest "$PAIR_EVIDENCE" || exit 2
mkdir -p "$PAIR_OUT"
log() { printf '[%s] %s\n' "$(date -u +%H:%M:%S)" "$*" | tee -a "$PAIR_OUT/pair.log" >&2; }

# publish_pair <stage> [--require F]...: all of PAIR_OUT, copied and verified (bench/evidence.py)
publish_pair() {
  local stage="$1"; shift
  python3 -m bench.evidence publish --src "$PAIR_OUT" --dest "$PAIR_EVIDENCE" --run-id "$PAIR_RUN_ID" \
      --stage "$stage" --require pair.json "$@"
}

# #1656: a candidate arm's image is BUILT now, on this VM, before any cluster exists (its digest is the build's); a dry pass builds nothing
for x in "${LABELS[@]}"; do
  candidate_build "$x" "$PAIR_OUT" || refuse "${CANDIDATE_MSG#refusing: }: nothing was created"
  candidate_check "$x" || refuse "${CANDIDATE_MSG#refusing: }: nothing was created"
done
runs_line=""
for x in "${LABELS[@]}"; do
  nm="RUN_NAME_$x" tg="SNOWPLOW_TAG_$x" ft="FRONTEND_TAG_$x" fd="EXPECTED_FRONTEND_DIGEST_$x" se="SNOWPLOW_ENV_$x"
  envs="${!se:+, snowplow env ${!se}}"
  cp="CANDIDATE_PRS_$x" cc="CANDIDATE_COMMIT_$x" ir_="SNOWPLOW_IMAGE_REPOSITORY_$x"
  envs="${envs}${!cp:+, CANDIDATE PRs ${!cp} at ${!cc} built into ${!ir_}}"
  if [[ -n "${!ft:-}" ]]; then
    runs_line="${runs_line} ${x}=${!nm} (${!tg}${envs}, frontend ${!ft} ${!fd})"
  else
    runs_line="${runs_line} ${x}=${!nm} (${!tg}${envs})"
  fi
done
log "runs:${runs_line}; pairs (baseline:candidate) ${PAIR_LIST[*]}; bench ${BENCH_SHA}, ${BASH} ${BASH_VERSION}"
for x in "${LABELS[@]}"; do
  runenv "$x"
  rm -f "$PAIR_OUT/dry-$x/footprint.json"   # #1171: only THIS dry pass's derivation counts
  if ! env "${RUNENV[@]}" BENCH_606_DRY_RUN=1 OUT="$PAIR_OUT/dry-$x" "$BASH" "$RUN606" \
       > "$PAIR_OUT/dry-$x.console" 2>&1; then
    tail -5 "$PAIR_OUT/dry-$x.console" >&2
    refuse "run $x's dry pass was refused (${PAIR_OUT}/dry-$x.console): nothing was created"
  fi
  log "run $x: dry pass OK"
done
# What every cluster needs, together (each gke-up alone would see room for
# itself): ONE read for all of them, reads only, nothing is created, so the DRY
# pass runs it too and refuses a launch that cannot start. #1171: each run's
# dry pass derived its footprint from the spec its gke-up creates and the
# LoadBalancer Services its install creates ($OUT/footprint.json); all of them
# together must fit every regional quota they consume (bench/gke.py
# RUN_QUOTAS): the PVC disks (#895), GKE's per-location cluster limit (#985,
# read), the static addresses (#1026), the in-use addresses every node and
# LoadBalancer holds (run 21 attempt 2 failed 30 min in on IN_USE_ADDRESSES),
# vCPUs, instances, disks, forwarding rules.
quota_args=()
[[ -n "${PROJECT:-}" ]] && quota_args+=(--project "$PROJECT")
[[ -n "${ZONE:-}" ]] && quota_args+=(--zone "$ZONE")
for x in "${LABELS[@]}"; do
  [[ -s "$PAIR_OUT/dry-$x/footprint.json" ]] \
    || refuse "run $x's dry pass did not derive its LoadBalancer Services and cluster footprint ($PAIR_OUT/dry-$x/footprint.json): whether the runs fit the region's quotas is unknown; nothing was created"
  quota_args+=(--footprint "$PAIR_OUT/dry-$x/footprint.json")
done
if ! quota_msg="$(python3 -m bench.gke gke-quotas "${quota_args[@]}" 2>&1)"; then
  refuse "${quota_msg//$'\n'/$'\n'refusing: }"
fi
while IFS= read -r ln; do
  if [[ -n "$ln" ]]; then log "$ln"; fi
done <<< "$quota_msg"
# #1297: the orchestrator's load, once for the launch (each run checks it again, and records it every
# 15 s): a 1-minute load above the CPU count refuses the launch before any cluster exists
if ! hl_msg="$(python3 -m bench.hostload check --out "$PAIR_OUT/host-load.jsonl" $([[ "$DRY" == "1" ]] && printf -- --dry) 2>&1)"; then
  refuse "${hl_msg#refusing: }: nothing was created"
fi
log "host load: ${hl_msg}"
if [[ "$DRY" == "1" ]]; then
  # the statistics would read each run's verified durable copy, downloaded to $PAIR_OUT.durable/<its run dir>
  for x in "${LABELS[@]}"; do out="OUT_$x"; printf -v "SRC_$x" '%s' "${PAIR_OUT}.durable/${!out##*/}"; done
  log "DRY: all ${#LABELS[@]} runs would start now; then, per pair:"
  if [[ -n "$REPLICA_PAIR" ]]; then
    replica_cmd; log "DRY:   ${REPLICA_CMD[*]} --completed <0|1> <0|1> > $REPLICA_FILE (the A/A replica, first)"
  fi
  for p in "${PAIR_LIST[@]}"; do
    is_replica "$p" && continue
    pair_cmd "$p"; log "DRY:   ${PAIR_CMD[*]} > $(verdict_file "$p")"
  done
  log "DRY: the launch's record (pair.json) and, as each run exits, its run directory would be copied to gs://${EVIDENCE_BUCKET}/runs/${PAIR_RUN_ID}/ and verified (python3 -m bench.durable upload) before any statistics"
  exit 0
fi

pj_args=("$PAIR_OUT/pair.json" "$BENCH_SHA")
for x in "${LABELS[@]}"; do
  nm="RUN_NAME_$x" tg="SNOWPLOW_TAG_$x" dg="EXPECTED_IMAGE_DIGEST_$x" out="OUT_$x"
  ft="FRONTEND_TAG_$x" fd="EXPECTED_FRONTEND_DIGEST_$x"
  pj_args+=("$x" "${!nm}" "${!tg}" "${!dg}" "${!out}" "${!ft:--}" "${!fd:--}")
done
pj_args+=(-- "${REPLICA_PAIR:--}" "${PAIR_LIST[@]}")
python3 -c 'import json, sys, time
out, sha, rest = sys.argv[1], sys.argv[2], sys.argv[3:]
cut = rest.index("--")
fields, replica, pairs = rest[:cut], rest[cut + 1], rest[cut + 2:]
keys = ("run_name", "tag", "digest", "out")
runs = {}
for i in range(0, len(fields), 7):
    runs[fields[i]] = r = dict(zip(keys, fields[i + 1:i + 5]))
    if fields[i + 5] != "-":          # run 26: the run overrode its frontend (FRONTEND_TAG_<L>)
        r["frontend_tag"], r["frontend_digest"] = fields[i + 5], fields[i + 6]
doc = {"kind": "pair", "bench_sha": sha, "started": time.time(), "runs": runs,
       "pairs": [dict(zip(("baseline", "candidate"), p.split(":"))) for p in pairs]}
if replica != "-":
    doc["replica_pair"] = dict(zip(("first", "second"), replica.split(":")))
json.dump(doc, open(out, "w"), indent=1)' "${pj_args[@]}"
# #1656: a candidate arm is named in the launch's record (its PRs, commit and package), the source of every verdict's naming
for x in "${LABELS[@]}"; do
  candidate_check "$x" "$PAIR_OUT/pair.json" || refuse "${CANDIDATE_MSG#refusing: }: nothing was created"
done
# #1194: a launch that cannot publish its own record spends nothing
if ! msg="$(publish_pair started 2>&1)"; then
  refuse "the pair's evidence could not be published: ${msg}: nothing was created"
fi
log "$msg"
# #1390 item 1: the evidence leaves the VM (gs://$EVIDENCE_BUCKET/runs/$PAIR_RUN_ID/, bench/durable.py): first the
# launch's record (pair.json: its runs, pairs and replica pair), before any run starts, then each run's directory
# as the run exits, each copy verified, before any statistics. A launch whose record cannot be copied (no bucket,
# no grant) spends nothing.
mkdir -p "$PAIR_OUT/plan"
cp "$PAIR_OUT/pair.json" "$PAIR_OUT/plan/pair.json"
if ! msg="$(python3 -m bench.durable upload --bucket "$EVIDENCE_BUCKET" --launch "$PAIR_RUN_ID" --src "$PAIR_OUT/plan" 2>&1)"; then
  refuse "the launch's record could not be copied to the evidence bucket: ${msg}: nothing was created"
fi
log "$msg"
DURABLE_FAILED=0
for x in "${LABELS[@]}"; do printf -v "PID_$x" '%s' ""; printf -v "RC_$x" '%s' ""; printf -v "DONE_$x" '%s' 0
                           printf -v "FAILED_$x" '%s' 0; printf -v "STOPPED_$x" '%s' 0; done
stop_all() {
  local x pid
  for x in "${LABELS[@]}"; do pid="PID_$x"; [[ -z "${!pid}" ]] || kill -TERM "${!pid}" 2>/dev/null || true; done
}
# a signal stops the runs, not the record: each run publishes its own in its teardown
trap 'log "signal: stopping every run (each tears its own cluster down)"; stop_all; wait
      msg="$(publish_pair interrupted 2>&1)" || log "EVIDENCE NOT SAFE (pair): ${msg}"; exit 130' INT TERM HUP
# ONE simple command each, backgrounded: env execs bash, so $! is run606's shell
for x in "${LABELS[@]}"; do
  runenv "$x"
  env "${RUNENV[@]}" "$BASH" "$RUN606" > "$PAIR_OUT/$x.console" 2>&1 &
  printf -v "PID_$x" '%s' "$!"
  pid="PID_$x"; log "run $x pid ${!pid}"
done
completed() { local out="OUT_$1"; grep -q "run complete: " "${!out}/run.log" 2>/dev/null; }
# intact <pair>: neither of its runs failed as tooling
intact() { local fa="FAILED_${1%%:*}" fb="FAILED_${1##*:}"; [[ "${!fa}" != "1" && "${!fb}" != "1" ]]; }
# compared <label>: some pair the run is in has lost no run (its cluster still feeds a comparison);
# the A/A replica feeds one only while a pair it calibrates is intact
compared() {
  local p q
  for p in "${PAIR_LIST[@]}"; do
    in_pair "$1" "$p" || continue
    intact "$p" || continue
    is_replica "$p" || return 0
    for q in "${PAIR_LIST[@]}"; do
      if ! is_replica "$q" && intact "$q"; then return 0; fi
    done
  done
  return 1
}
all_exited() { local x rc; for x in "${LABELS[@]}"; do rc="RC_$x"; [[ -n "${!rc}" ]] || return 1; done; return 0; }
# settle_invalid <label> (#1422): a run whose control plane did not settle before its measure ends there, INVALID by
# environment, with its verdict.json (not measured): said so, by its own reason, never as a tooling failure
settle_invalid() {
  local out="OUT_$1"
  python3 -c 'import json, sys
v = json.load(open(sys.argv[1]))
r = [x for x in v.get("invalid_reasons") or [] if x.startswith("environment.control_plane_settled:")]
sys.exit(1) if v.get("verdict") != "INVALID" or not r else print("is INVALID by environment, not measured (" + r[0] + ")")' \
    "${!out}/verdict.json" 2>/dev/null
}
# bash 3.2 (macOS) has no `wait -n`: poll; a run that FAILED as tooling stops each run left in no comparable pair
while ! all_exited; do
  for x in "${LABELS[@]}"; do
    pid="PID_$x" rc="RC_$x"
    if [[ -z "${!rc}" ]] && ! kill -0 "${!pid}" 2>/dev/null; then
      set +e; wait "${!pid}"; printf -v "$rc" '%s' "$?"; set -e
      if completed "$x"; then printf -v "DONE_$x" '%s' 1; fi
      done_x="DONE_$x"
      log "run $x exited ${!rc} ($([[ "${!done_x}" == "1" ]] && echo 'its evaluate step ran' || echo 'it did not complete'))"
      durable_copy "$x"
      if [[ "${!rc}" != "0" && "${!done_x}" != "1" ]]; then
        printf -v "FAILED_$x" '%s' 1
        for y in "${LABELS[@]}"; do
          orc="RC_$y" ost="STOPPED_$y" opid="PID_$y"
          [[ -z "${!orc}" && "${!ost}" != "1" ]] || continue
          compared "$y" && continue
          # a PAIR STOP (USR1), not a TERM: its measurement stops and its teardown, diagnostics
          # and disk backstop run in full (run 17 attempt 4: the TERM reached B's teardown)
          log "run $x $(settle_invalid "$x" || echo 'failed as tooling'): stopping run $y (every pair it is in has lost a run, so its cluster feeds no comparison): its measurement stops, its teardown runs in full"
          printf -v "$ost" '%s' 1
          kill -USR1 "${!opid}" 2>/dev/null || true
        done
      fi
    fi
  done
  all_exited || sleep "${PAIR_POLL_S:-5}"
done
trap - INT TERM HUP
# #1390 item 2: the statistics read a fresh, verified download of each run's durable copy, never the run's
# directory on this machine: $PAIR_OUT.durable/<run dir> (run606_stats.sh's SRC_<L>). A run with no verified copy
# has no statistics: each pair of it is INVALID, saying so.
STATS_DIR="${PAIR_OUT}.durable"
for x in "${LABELS[@]}"; do durable_fetch "$x" "$STATS_DIR"; done
stats_main
vrc="$STATS_VRC"
log "launch outcome: $(verdict_name "$vrc") (exit ${vrc}; 0 PASS, 1 FAIL, 3 INVALID, 4 INCONCLUSIVE, 6 PARTIAL)"
required=("${STATS_REQUIRED[@]}")
# #1194: the launch is finished when its evidence is safe, whatever the verdicts
safe=1
if msg="$(publish_pair final "${required[@]}" 2>&1)"; then
  log "$msg"
else
  safe=0
  log "EVIDENCE NOT SAFE (pair): ${msg}"
fi
for x in "${LABELS[@]}"; do
  out="OUT_$x" name="RUN_NAME_$x"
  [[ -e "${!out}/.evidence-due" ]] || continue
  if msg="$(python3 -m bench.evidence verify --dest "$(python3 -m bench.evidence dest "${!name}")" --stage final 2>&1)"; then
    log "run $x: $msg"
  else
    safe=0
    log "EVIDENCE NOT SAFE (run $x): ${msg}"
  fi
done
# the evidence directories leave the VM too, once their final stage is published and verified
durable_evidence "pair" "$PAIR_EVIDENCE"
for x in "${LABELS[@]}"; do name="RUN_NAME_$x"; durable_evidence "run $x" "$(python3 -m bench.evidence dest "${!name}")"; done
if [[ "$DURABLE_FAILED" == "1" ]]; then
  safe=0
  log "EVIDENCE NOT DURABLE: a run's directory or its evidence could not be copied to gs://${EVIDENCE_BUCKET}/runs/${PAIR_RUN_ID}/ (above)"
fi
if [[ "$safe" != "1" ]]; then
  log "the launch is NOT finished: its evidence is not safe (exit 5); the paired verdicts, exit ${vrc} together, stand in $PAIR_OUT"
  exit 5
fi
exit "$vrc"
