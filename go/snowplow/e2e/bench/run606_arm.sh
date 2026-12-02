# shellcheck shell=bash disable=SC2034  # sourced: its variables are its launchers'
# run606_arm.sh — one measuring arm's steps, the SAME for every launcher that runs arms (sourced, never run):
# run606_pair.sh (two or more arms and their pairs) and run606_single.sh (one arm, no pair: the one-cluster
# rehearsal off the laptop, Diego 2026-11-17). Each launcher sets, before calling these:
#   log <text>        its own log line
#   EVIDENCE_BUCKET   the evidence bucket (python3 -m bench.durable bucket)
#   LAUNCH_ID         the launch's id: its prefix in the bucket (gs://$EVIDENCE_BUCKET/runs/$LAUNCH_ID/)
#   OUT_<L>, RUN_NAME_<L>, ...  the arm's own variables

# runenv <L>: RUNENV = that run's per-run variables, for `env`
runenv() {
  local name="RUN_NAME_$1" tag="SNOWPLOW_TAG_$1" dig="EXPECTED_IMAGE_DIGEST_$1" go="BENCH_606_GO_$1"
  local out="OUT_$1" fw="BENCH_1004_GO_$1"
  RUNENV=(RUN_NAME="${!name}" SNOWPLOW_TAG="${!tag}" EXPECTED_IMAGE_DIGEST="${!dig}"
          BENCH_606_GO="${!go:-}" BENCH_1004_GO="${!fw:-}" K6_SPAN=churn LOAD_DRIVER=k6 OUT="${!out}"
          FRONTEND_TAG_VAR="FRONTEND_TAG_$1")   # run 26d: its login-contract refusal names this run's variable
  # the run's declared snowplow env and its label (a Go runtime key no run declared must read the same on
  # both arms of a pair: compared after the measure, from each run's record, by custlat pair and replica)
  local se="SNOWPLOW_ENV_$1"
  RUNENV+=(SNOWPLOW_ENV="${!se:-}" BENCH_ARM="$1")
  # #1717: the /debug/vars families this arm's SUT must publish (bench.load606 TRACKED_FAMILIES names), refused at
  # the preflight when one is absent; the declaration is the arm's, like its snowplow env (an arm that has none declares none)
  local ef="EXPECTED_EXPVAR_FAMILIES_$1"
  RUNENV+=(EXPECTED_EXPVAR_FAMILIES="${!ef:-}")
  # #1656: a candidate arm's image repository, PRs and commit (bench/candidate.py), only when it has them
  local ig="SNOWPLOW_IMAGE_REGISTRY_$1" ir="SNOWPLOW_IMAGE_REPOSITORY_$1" cp="CANDIDATE_PRS_$1" cc="CANDIDATE_COMMIT_$1" cr="CANDIDATE_RECORD_$1"
  if [[ -n "${!cp:-}${!cc:-}${!cr:-}" ]]; then
    RUNENV+=(SNOWPLOW_IMAGE_REGISTRY="${!ig:-}" SNOWPLOW_IMAGE_REPOSITORY="${!ir:-}" CANDIDATE_PRS="${!cp:-}" CANDIDATE_COMMIT="${!cc:-}"
             CANDIDATE_RECORD="${!cr:-}")
  fi
  # run 26: the run's frontend override, only when it has one
  local ft="FRONTEND_TAG_$1" fd="EXPECTED_FRONTEND_DIGEST_$1"
  if [[ -n "${!ft:-}" ]]; then
    RUNENV+=(FRONTEND_TAG="${!ft}" EXPECTED_FRONTEND_DIGEST="${!fd}")
  fi
}

# #1390 item 1: the evidence leaves the orchestrator's machine, each arm's run directory as the arm exits.
# durable_copy <L>: the run's directory to the bucket, verified (DURABLE_<L> = 1), or said loudly (DURABLE_FAILED = 1)
durable_copy() {
  local out="OUT_$1" msg
  if msg="$(python3 -m bench.durable upload --bucket "$EVIDENCE_BUCKET" --launch "$LAUNCH_ID" --src "${!out}" 2>&1)"; then
    printf -v "DURABLE_$1" '%s' 1
    log "run $1: ${msg}"
  else
    printf -v "DURABLE_$1" '%s' 0
    DURABLE_FAILED=1
    log "EVIDENCE NOT DURABLE (run $1): ${msg}: its run directory is only on this machine"
  fi
}

# #1390 item 2: durable_fetch <L> <dir>: a fresh download of the arm's durable copy into <dir>, verified against its
# manifest: SRC_<L> = <dir>/<its run dir>, or "" (and DURABLE_FAILED = 1) when the copy cannot be read back. An arm
# with no verified copy (DURABLE_<L> != 1) is skipped: it said so when it was copied
durable_fetch() {
  local out="OUT_$1" dur="DURABLE_$1" msg
  printf -v "SRC_$1" '%s' ""
  [[ "${!dur:-0}" == "1" ]] || return 0
  if msg="$(python3 -m bench.durable download --bucket "$EVIDENCE_BUCKET" --launch "$LAUNCH_ID" \
              --name "${!out##*/}" --dest "$2" 2>&1)"; then
    printf -v "SRC_$1" '%s' "$2/${!out##*/}"
    log "run $1: ${msg}"
  else
    DURABLE_FAILED=1
    log "EVIDENCE NOT DURABLE (run $1): its durable copy could not be downloaded and verified: ${msg}"
  fi
}

# durable_evidence <label> <dir>: the evidence directory (bench.evidence's published copy: the launch's own, a run's),
# once its final stage is published and verified, to the bucket beside the run directories (runs/<launch>/evidence/),
# verified as a run directory is: the VM then holds nothing unique, and `vm606 fetch` needs no scp. A directory that is
# not there (a run that never reached a cluster publishes none) has nothing to copy. Said loudly on failure
# (DURABLE_FAILED = 1)
durable_evidence() {
  local msg
  [[ -d "$2" ]] || { log "evidence ($1): none at $2 (nothing to copy to the bucket)"; return 0; }
  if msg="$(python3 -m bench.durable upload --bucket "$EVIDENCE_BUCKET" --launch "$LAUNCH_ID" --src "$2" --sub evidence 2>&1)"; then
    log "evidence ($1): ${msg}"
  else
    DURABLE_FAILED=1
    log "EVIDENCE NOT DURABLE (evidence $1): ${msg}: that evidence directory is only on this machine"
  fi
}

# is_candidate <L>: the arm declares CANDIDATE_PRS or CANDIDATE_COMMIT (#1656): its image is built for the run, so its
# EXPECTED_IMAGE_DIGEST is not in the env file
is_candidate() { local cp="CANDIDATE_PRS_$1" cc="CANDIDATE_COMMIT_$1" cr="CANDIDATE_RECORD_$1"; [[ -n "${!cp:-}${!cc:-}${!cr:-}" ]]; }
# arm_image <L>: what identifies the arm's image before any build: its digest, else its candidate commit
arm_image() {
  local dg="EXPECTED_IMAGE_DIGEST_$1" cc="CANDIDATE_COMMIT_$1"
  if [[ -n "${!dg:-}" ]]; then echo "${!dg}"; else echo "commit:${!cc:-}"; fi
}

# candidate_check <L> [record file [--single]]: #1656, the arm's candidate declaration (bench/candidate.py check-env, offline):
# whole and consistent (unbuilt as the env file has it, built once candidate_build set the registry, repository and digest), or a
# refusal naming it (CANDIDATE_MSG); with a record file, the candidate is named in it. Returns 1 on refusal.
candidate_check() {
  local tg="SNOWPLOW_TAG_$1" dg="EXPECTED_IMAGE_DIGEST_$1" ig="SNOWPLOW_IMAGE_REGISTRY_$1" ir="SNOWPLOW_IMAGE_REPOSITORY_$1"
  local cp="CANDIDATE_PRS_$1" cc="CANDIDATE_COMMIT_$1" cr="CANDIDATE_RECORD_$1"
  local extra=()
  [[ -z "${2:-}" ]] || extra=(--annotate "$2" ${3:+"$3"})
  CANDIDATE_MSG="$(python3 -m bench.candidate check-env --label "$1" --tag "${!tg}" --digest "${!dg:-}" \
      --registry "${!ig:-}" --repository "${!ir:-}" --prs "${!cp:-}" --commit "${!cc:-}" --record "${!cr:-}" ${extra[@]+"${extra[@]}"} 2>&1)" || return 1
}

# candidate_build <L> <record dir>: #1656, a candidate arm's image, BUILT for the run on this VM (bench/candidate.py build): the
# verified commit, the release Dockerfile and COMMIT_HASH, pushed to the run's private registry (CANDIDATE_REGISTRY, which vm606
# launch gives from the run's record), read back (digest and revision label). Sets the arm's SNOWPLOW_IMAGE_REGISTRY_<L>,
# SNOWPLOW_IMAGE_REPOSITORY_<L> and EXPECTED_IMAGE_DIGEST_<L> from the build record; a launcher's dry pass (DRY=1) builds nothing
# and the digest reads as an all-zero placeholder only the dry gate prints. A release arm: nothing. Returns 1 on refusal (CANDIDATE_MSG).
candidate_build() {
  local L="$1" dir="$2" cc="CANDIDATE_COMMIT_$1" cr="CANDIDATE_RECORD_$1" reg rest rec work dg
  is_candidate "$L" || return 0
  reg="${CANDIDATE_REGISTRY:-}"
  if [[ -z "$reg" ]]; then
    CANDIDATE_MSG="run $L is a candidate arm and CANDIDATE_REGISTRY is not set (vm606 launch gives it: the run's private registry)"
    return 1
  fi
  if [[ "${DRY:-0}" == "1" ]]; then
    dg="sha256:$(printf '0%.0s' {1..64})"
    log "DRY: run $L (candidate): would build ${!cc} from github.com/krateo-platformops/snowplow into ${reg}/snowplow and read it back; its digest is the build's"
  else
    mkdir -p "$dir"
    rec="$dir/candidate-build-$L.json"
    work="$(mktemp -d)"
    if ! CANDIDATE_MSG="$(python3 -m bench.candidate build --record-json "${!cr}" --registry "$reg" --workdir "$work" --out "$rec" 2>&1)"; then
      rm -rf "$work"
      return 1
    fi
    rm -rf "$work"
    log "run $L: ${CANDIDATE_MSG}"
    dg="$(python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["digest"])' "$rec")"
  fi
  rest="${reg#*/}"
  printf -v "SNOWPLOW_IMAGE_REGISTRY_$L" '%s' "${reg%%/*}"
  printf -v "SNOWPLOW_IMAGE_REPOSITORY_$L" '%s' "${rest}/snowplow"
  printf -v "EXPECTED_IMAGE_DIGEST_$L" '%s' "$dg"
}
