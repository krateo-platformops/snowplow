"""Run the paired #606 launch from a DISPOSABLE GCE VM (Diego 2026-11-10: "Execute a run fully relying
on GCP. If you need a workload outside the cluster, spawn a disposable VM.").

Since #1297 the data load and every timed sampler run in-cluster; what is left on the operator's
machine is the orchestration (gcloud / kubectl / helm calls, the wait polls, evaluate, the evidence),
and the laptop it ran on is shared with other sessions that keep it loaded (run 24: load ~90 on 8
CPUs). This module moves that orchestration, unchanged, to a VM of its own that runs as a dedicated
service account and deletes itself at its TTL. The VM runs the SAME launcher (run606_pair.sh, started
DETACHED through bench.detach) at one bench commit; the host-load gate (bench/hostload.py) then
judges the VM.

    python3 -m bench.vm606 plan-iam                         # the roles, derived from the code; prints only
    python3 -m bench.vm606 node-sa [--yes]                   # once: the bench clusters' node SA and its grants
    python3 -m bench.vm606 up --run R --ttl-hours H [--yes]  # grants, firewall, the VM; waits for its bootstrap
    python3 -m bench.vm606 up --run R [--yes]                # resumes an up stopped in its bootstrap wait
    python3 -m bench.vm606 push-secret --run R [--yes]       # the ghcr pull-token file, as an opaque file
    python3 -m bench.vm606 launch --run R --bench-sha SHA --env-file F \\
        --pin-manifest M --pin-sha256 HEX [--yes]            # clone at SHA, dry pass, start detached
    python3 -m bench.vm606 status --run R [--lines N]        # the launcher's log, its liveness, the VM's time left
    python3 -m bench.vm606 fetch --run R                     # run dirs + evidence back, hashes verified
    python3 -m bench.vm606 down --run R [--yes]              # VM, disk, firewall rules, grants: deleted, verified
    python3 -m bench.vm606 reap [--yes]                      # earlier runs' expired SSH rules (up does it first)

Every subcommand that changes something in GCP prints its gcloud argv and runs none of them unless
--yes (as bench.gke). status and fetch create nothing in GCP (an SSH and a copy).

IAM: ACCESS EXPIRES WITH EACH RUN (Diego's ruling, 2026-11-10). Between runs the orchestrator SA holds
nothing. `up` grants it the roles plan-iam derives (the project roles, and iam.serviceAccountUser ON
the GKE node SA), each binding with the IAM condition title "snowplow-bench-<R>", expression
`request.time < timestamp("<the VM's --termination-time>")`, BEFORE the VM exists, and reads both
policies back to verify each binding with that exact condition. `down` removes exactly those bindings
(by that title and that expression form; never an unconditional binding, never another run's) and
verifies they are gone. If the VM's TTL fires first, the grants have already expired with it.
plan-iam SCANS the code for the orchestrator's GCP calls (every `["gcloud", ...]` argv in bench/*.py,
the Cloud Quotas REST read, kubectl / helm against the bench cluster), maps each to the predefined
role that holds its permission, and refuses (exit 1, naming the call) when the code makes a call it
does not cover; `up` grants from the same derivation, of THIS checkout: run vm606 from a checkout at
(or after) the bench commit the VM runs. The operator-side modules' calls are not in the scan
(OPERATOR_SIDE: this module, bench.gcevm it shares with bench.testvm, and bench.testvm): they run on the
laptop as the operator (roles/owner covers them: plan-iam lists them); a scanned module that imports one
of them refuses, since its calls would then run as the SA unscanned. Nor is the in-cluster
ttl-self-destruct CronJob's gcloud (bench.gke.self_destruct_manifest): it runs as the GKE node SA.

THE GKE NODE SA (run 26h; Diego, 2026-11-13). Every bench cluster and node pool runs as one dedicated SA,
snowplow-bench-node@<project>, declared with its exact grants in bench/gke.py (NODE_SA_NAME, NODE_SA_ROLES,
REAPER_PERMISSIONS, reaper_condition): roles/container.defaultNodeServiceAccount on the project, and a
custom role holding only container.clusters.get and delete, bound under a condition that admits clusters
named snowplow-bench-* only, so the TTL CronJob can delete its own cluster and never krateo-057. `node-sa`
makes the SA, the role and both bindings when absent (dry run unless --yes) and reads them back; anything
present but different (a disabled SA, a deleted role or one with more permissions, a binding it does not
grant) refuses and changes nothing. plan-iam prints them; up (dry or not, before it creates anything) refuses
unless all of it reads back exactly as node-sa makes it (node_sa_drift: nothing missing, nothing more); gke-up
proves on every run, as the SA, that the grant reaches bench clusters and stops there.

THE VM (up).
  - e2-standard-8 (8 vCPU, 32 GB). What runs on it: run606_pair.sh and one run606.sh per run (three
    in run 24), their kubectl polls and log streams, #1004's full-widen applies
    (data_manifests.COMPOSITION_APPLY_WORKERS = 32 concurrent kubectl per run), and evaluate over each
    run's OUT (run 23: ~950 MB per run, 475 MB of it k6 streams), the three at once at the end. The
    host-load gate refuses at a 1-minute load above the CPU count, and the laptop's 8 CPUs are the
    only size this orchestration has run at. E2 has its own regional quota (E2_CPUS, 0 of 24 used
    on 2026-11-10), so the VM takes nothing from the N2_CPUS the bench nodes use.
  - Boot disk pd-balanced 50 GB: a three-run launch writes ~3 GB of OUT and the same again as its
    published evidence copy (bench/evidence.py), plus the checkout, the venv and the OS; a balanced
    disk so the evidence publish before each gke-down does not hold a cluster up on a slow disk. It
    counts against SSD_TOTAL_GB (33 of 500 used on 2026-11-10; a run needs 96), which the bench's own
    quota pre-check reads live, so the VM's share is counted, never assumed.
  - Debian 13 (python 3.13; the bench's CI runs 3.12, the laptop 3.14), bootstrapped by a startup
    script to the laptop's versions: kubectl v1.36.2 and helm v3.19.0 (each download checked against
    the sha256 pinned below), google-cloud-cli and gke-gcloud-auth-plugin 561.0.0 from Google's apt
    repository, git, python3-venv. The bench's Python deps go into a venv per run at launch, from
    the bench commit's requirements.txt (as CI installs them).
  - Labels owner=snowplow-bench, run=<R>, ttl-hours=<H>. Auto-delete: GCE's own `--termination-time`
    (now + H hours) with `--instance-termination-action=DELETE` and the boot disk auto-deleted: the
    VM and its disk go at the TTL whatever happens to the session that made it, and the service
    account needs no permission for it. `launch` refuses unless the VM outlives the run's own TTL
    (the `--ttl-hours` its dry pass hands gke-up) plus LAUNCH_MARGIN_S; give `up` the run's TTL plus
    the hours fetch may wait (13 h at 8a395c45 + 2 = 15).
  - AN EPHEMERAL EXTERNAL IP, not Cloud NAT: the project's network has no Cloud Router / NAT
    (`gcloud compute routers list`: [] on 2026-11-10) and the VM must reach github.com, ghcr.io, the
    apt / k8s / helm downloads and the bench's LoadBalancer IPs; a NAT would be permanent shared
    infrastructure for a disposable VM. The IP counts in IN_USE_ADDRESSES, which the bench's quota
    pre-check counts from the instances list (a run needs 18 of 24).
  - SSH THROUGH IAP ONLY. The project's default-allow-ssh admits tcp:22 from 0.0.0.0/0 to every
    instance (no target tags), so the VM carries the network tag vm_name(R) and `up` makes two rules
    for that tag before the VM exists: <vm>-deny-ssh (DENY tcp:22 from 0.0.0.0/0, priority 1000, which
    beats default-allow-ssh's 65534) and <vm>-iap-ssh (ALLOW tcp:22 from IAP's 35.235.240.0/20,
    priority 900). Firewall rules carry no labels: their description says owner and run, and `down`
    deletes only rules with exactly the expected name, target tag and description. GCE never deletes
    a rule, so the description also records the run's expiry (expires=<the VM's termination time>,
    #1383): once it has passed and no instance claims the run, `reap` deletes the rule (exact name
    and tag, one fail-closed list, each delete read back NotFound), and every `up` reaps first. OS Login
    (enable-oslogin=TRUE, project keys blocked). `up` (dry or not, before it creates anything) refuses
    while any Google API the run calls is not enabled in the project, naming each (bench.gcp_apis, run
    26g: the TTL proof's cloudresourcemanager then was not; iap.googleapis.com is among them).
  - A failed `up` says so and names `down`, which removes whatever up made (grants, rules, VM): the
    SSH wait reads every failure (IAP / firewall / OS Login / ssh) and stops at once on one that
    waiting cannot fix, never as a silent timeout. An IAP tunnel failure is read by its close code
    (IAP_CODES, from IAP's own table, https://docs.cloud.google.com/iap/docs/faq#error-codes): 4003
    (port 22 not answering yet) and 4047 (the instance has not completed its startup: run 24's first
    up, 2026-11-11) are waited out within --ssh-ready-timeout-s, 4033 (not authorized) and 4010 (the
    VM closed the connection) stop at once, a code the table does not list is waited out; every
    refusal names the code, the number only.
  - RESUMING. An up that stopped in its bootstrap wait (its record: the VM created, its bootstrap
    never verified, nothing after) is resumed by `up --run R --yes` again, with no --ttl-hours (a
    --project / --zone / --ttl-hours that is not the record's refuses): it reads back everything up
    made against the record (the instance, named, labelled, tagged, deleting itself at the record's
    time and the only one claiming the run; both SSH rules exactly as made; exactly the run's
    conditional bindings; no unconditional one) and then waits for the bootstrap again. Anything
    missing or different refuses and changes nothing (down, then a new --run). Any other record is a
    run in use. push-secret and launch refuse a run whose record holds no verified bootstrap.
  - AS MADE. Wherever an existing resource is trusted (resume, push-secret, launch, status, fetch,
    and right after up creates it), it is read back field for field against what up's create
    commands set: FIREWALL_FIELDS / INSTANCE_FIELDS map each describe field to the create flags that
    set it (a test checks that the flags of firewall_create_argv and create_command are exactly
    these), plus the defaults up relies on (a rule enabled, selecting by source range and target tag
    only). A disabled deny rule, a rule on another network or for other service accounts, the VM on
    another service account, OS Login or project-key blocking switched off, an added ssh-keys item:
    each refuses, naming the field, and changes nothing. down is the exception (ruling on #1331,
    2026-11-11): deleting is the safe direction, so it reads the same fields and reports each that
    drifted (named, no identity: a service account by its role) as a warning, keeps them in the
    run's record (down_drift), and deletes all the same.

ON THE VM, NOTHING NAMES THE OPERATOR. An OS Login home is /home/<the operator's account, as a POSIX
name>, so no remote path this module prints or stores may sit under it. Every remote step runs in
/srv/snowplow-bench/<R> (VM_ROOT, made by the startup script, sticky like /tmp; the run's own
directory mode 0700) with HOME=/srv/snowplow-bench/<R>/home: the launcher's data root, its run and
evidence directories, the pull-token file and every path in its logs live there. USER and LOGNAME are
"snowplow-bench" there too: bench.gke labels each cluster owner=$USER. Each remote script
reaches bash on stdin wrapped in one function called with stdin /dev/null: bash has read all of it
before any of it runs, and no child can read the rest of the script.

THE PULL TOKEN (push-secret). ~/.config/snowplow-bench/ghcr-pull.env goes to the same path under the
launcher's HOME on the VM (/srv/snowplow-bench/<R>/home/.config/snowplow-bench/ghcr-pull.env), mode
0600 in a 0700 directory, by `gcloud compute scp`. This module never opens it: it stats it (presence,
regular file, mode 0600) and hands its path to scp; on the VM it checks presence and mode the same
way. It lives on the boot disk only, so it goes with the VM (down verifies the disk is gone).

LAUNCH. On the VM: clone krateo-platformops/snowplow at exactly --bench-sha (HEAD verified after the
checkout: an annotated tag's object id fetches but checks out its commit), the venv, the pin manifest
(copied by scp, its sha256 checked on the laptop, on the VM, and again in the pair's run directory,
where the laptop launch kept it, so it is published with the pair's evidence, right before the
launch), then the launcher's own dry pass (BENCH_606_DRY_RUN=1, its own PAIR_OUT), then the paid
launch: `python3 -m bench.detach --log <R>/launch.log --pidfile <R>/launch.pid -- bash
run606_pair.sh`. "Launched" is said only once every run has passed its paid-only checks, read from
the launcher's own files: each run's run.log holds its "run budget:" line (run606.sh logs it after the
BENCH_606_GO date, the OUT and evidence preflights and the host-load gate), and a refusal ("refusing:"
in a run's console, or the launcher exiting: a dirty tree, a PAIR_OUT that holds a pair) is reported
as one. The env file holds the laptop launcher's variables, one KEY=VALUE per line (RUNS, PAIRS,
REPLICA_PAIR, RUN_NAME_<L>, SNOWPLOW_TAG_<L>, EXPECTED_IMAGE_DIGEST_<L>, BENCH_606_GO_<L>,
BENCH_1004_GO_<L>, INSTALLER_VERSION, ...): passed as is, run606_pair.sh refuses what it refuses.
Refused here, before any SSH: a variable naming a place on the laptop (OUT_<L>, PAIR_OUT, the data
roots, HOME, PATH, KUBECONFIG, GHCR_PULL_ENV_FILE, any value that is an absolute or ~ path), the pull
token's own keys (GHCR_PULL_*: it travels only as the file), the test hooks (BENCH_606_DRY_RUN,
BENCH_606_FAIL_AT, BENCH_606_HOST_LOAD) and gcloud overrides (CLOUDSDK_*).

ONE ARM (Diego 2026-11-17, "Add a single-arm VM mode first"): the one-cluster rehearsal runs off the laptop
as ONE full measuring arm. The launch's shape is decided once, from the env file (launch_shape): an env file
whose RUNS names exactly one arm L, with no PAIRS and no REPLICA_PAIR, AND `--single L` on up / launch, is the
single shape: a paid single launch is stated twice (#1522 review); a one-arm env file without --single, or a
--single that disagrees with RUNS, refuses. Two or more is a pair; a one-arm env file that also names PAIRS or
REPLICA_PAIR refuses, never guessed. The single shape runs run606_single.sh in place of
run606_pair.sh: the arm's steps a pair takes for each of its arms (run606_arm.sh, shared by both: its dry pass
in $SINGLE_OUT/dry-L, the pair's layout, so its TTL and planned k6 seconds are read from that run.log as a
pair's are; the quota and host-load reads; the launch's record, single.json, copied to the evidence bucket
before the run starts; the run's directory copied there, verified and read back once it exits, #1390) and
none of a comparison's. Its launch directory is single-<RUN_NAME_L> (launch_name), where the pin manifest
goes. The TTL it must outlive has no statistics term (no pair, no statistics stage); the started-check reads
the one arm's run.log; the record carries shape and launch_dir; fetch brings back the record's runs and its
launch directory, whatever its shape; status and down are the same. BENCH_606_REHEARSAL (run606.sh's no-load
test hook) stays refused: this arm measures.

FETCH. Once the launcher has exited (refused while it runs): everything the evidence bucket holds comes from
the bucket, verified per file against the durable manifest (bench.durable: sha256 and size), and only what it
does not hold is packed in one tar on the VM and copied over IAP (its sha256 checked after the copy). The
bucket holds each run's directory (the launcher copies it as the run exits) and, from the launcher that
copies them at its final stage, each evidence directory (runs/<launch>/evidence/); an older launch's
evidence directories, and the launch's own directory, are scp'd (a few MB, not the run's GB: a single scp of
a run's archive truncated for run 31 and failed twice for run 32). The launch id is found in the bucket
(<launch dir>-<time>-<pid>); --launch-id says which when it holds more than one. Everything is unpacked
beside the laptop's trees, every evidence directory verified against its own MANIFEST.json
(bench.evidence.verify, stage final), and only then moved into ~/.local/share/snowplow-bench/
{runs,evidence}/606/; a directory the laptop already holds is never overwritten. An item the bucket holds whose
copy does not verify, and a bucket that cannot be read, REFUSE the fetch (named, exit non-zero): never an scp
in their place. An older launch with nothing in the bucket is scp'd whole.

SELECTION. vm606 passes no `--filter` to gcloud. gcloud 561 parses `name ~ ^(a|b)$` into `name eq
".*(^).*"` and answers an empty list with rc 0 (#1307 re-review N1, --log-http), and `labels.x=y` is
applied client-side by matching rules gcloud says are changing: a filter can fail open. Each resource
is read by its exact name (`describe`: its own NotFound is "absent", any other failure refuses), or
selected by exact equality from one unfiltered list (the project's instances, every zone,
partial-error property false; the enabled services).

THE CHART IS CHECKED BEFORE ANYTHING IS MADE (#1395). `up` takes the env file the launch will take and,
before any GCP call, pulls the installer chart at its INSTALLER_VERSION and renders the installer's
private-image component list with every run's values (chart_check: the derivation the VM's own
preflight runs); a list that cannot be rendered refuses the up, and no VM exists. `launch` checks
its env file the same way before any SSH. Run 26f was refused by that list in the VM's dry pass.

A RUN NAME IS USED ONCE. `up` refuses, before granting anything, a --run of which anything exists: its
laptop record, an instance named or labelled for it in any zone, its firewall rules, bindings under
its condition title; and it refuses while the orchestrator SA holds any unconditional binding (on the
project or the node SA): between runs it holds nothing.

KUBERNETES API. Whether GKE's Kubernetes-API authorizer honours an IAM condition on request.time is not
in GKE's documentation (IAM's attribute reference: request.time "is supported for all Google Cloud
services and resource types"; GKE's IAM page does not mention conditions). run606.sh asks right after
the first cluster exists (kubectl auth can-i create clusterrolebindings, a SelfSubjectAccessReview the
IAM authorizer answers) and stops by name, tearing down, when the answer is no.

THE RUN'S PROJECT AND ZONE COME FROM ITS RECORD. `up` is the only subcommand that takes --project and
--zone; it writes them to the laptop record (state.json) before its first grant. push-secret, launch,
status, fetch and down take neither flag (argparse refuses one) and refuse a run with no record: a
default or a flag that disagreed with where the VM is made a wrong-zone describe answer NotFound and
`down` read the live VM as gone (#1307 round-3 R1). Before any describe there is read as "absent", the
parents are confirmed: the project (`projects describe`: exists, ACTIVE, the record's number) and the
zone (`compute zones describe`); an unknown one refuses up front. gcloud says "The resource
'projects/<p>' was not found" for a missing project in the same words as for a missing resource, so a
NotFound counts only when it names the resource's own full path.

DOWN. Checks everything before deleting anything: the instance in the recorded zone (a 403, a 503, any
answer but its own NotFound refuses); every zone's instances (one unfiltered list): when the recorded
zone answers NotFound, the VM is "already gone" only if no zone holds an instance named vm_name(R) or
labelled run=<R>, and when it answers, it must be labelled owner=snowplow-bench, run=<R>, named
vm_name(R), and be the only instance claiming the run; no launcher running; the launch fetched
(--discard-unfetched says the evidence may go); the firewall rules its own (exact name, target tag,
description) and the grants the orchestrator SA's under the run's exact title. Ownership is that and
nothing more: a field that drifted since up (AS MADE) is a warning, never a reason to leave it. Then
deletes the instance with --delete-disks=all and reads it back (it must answer NotFound before any
rule or grant is touched), the two rules and the run's conditional grants, and reads each back: its
disks answer NotFound (the pull-token file lived on that disk only), no rule and no binding of the
run is left.

PARALLEL RUNS, ANY REGION. A launch is one --run: its VM, labels, firewall rules, IAM condition
title, VM directory and laptop record are all named after it, and every subcommand selects by exact
name (never by prefix), so two launches can go at once (run 24 in europe-west4, run 25 in
europe-west1: a region holds one paired launch, ClustersPerRegion = 3) and `down` / `fetch` of one
never touch the other. The VM's zone (up's --zone, then the run's record) and the bench clusters'
zone (launch --bench-zone, handed to run606_pair.sh as ZONE) are separate. `up` reads the VM's own
footprint against the quotas of the region it sits in (INSTANCES 1, E2_CPUS 8, SSD_TOTAL_GB 50,
IN_USE_ADDRESSES 1, counted from the region's instances / forwarding rules / addresses as the bench's
pre-check counts them) and the project's FIREWALLS (its 2 SSH rules, #1361; each cluster's GKE and
LoadBalancer rules are the run's own pre-check's, bench.gke RUN_QUOTAS); once the VM exists, the bench's own pre-check counts it among the instances
and external IPs of its region when the clusters share it.

THE OPERATOR'S SEQUENCE (the team lead, from the laptop; every step but status/fetch is a dry run
without --yes). The env file is the laptop launcher's variables, e.g. for run 24's shape:

    RUNS="N1 N2 N1B"
    PAIRS="N1:N2 N1:N1B"
    REPLICA_PAIR=N1:N1B
    INSTALLER_VERSION=0.3.545
    RUN_NAME_N1=snowplow-bench-run25n1-<sha8>     # and _N2, _N1B
    SNOWPLOW_TAG_N1=1.12.67                       # and _N2, _N1B
    EXPECTED_IMAGE_DIGEST_N1=sha256:<64 hex>      # and _N2, _N1B, read from the registry
    BENCH_606_GO_N1=<YYYYMMDD>-snowplow-bench-run25n1-<sha8>   # Diego's go per run (UTC date)

    python3 -m bench.vm606 up --run run25 --ttl-hours 15 --env-file run25.env --yes
    python3 -m bench.vm606 push-secret --run run25 --yes
    python3 -m bench.vm606 launch --run run25 --bench-sha <40-hex> --env-file run25.env \\
        --bench-zone europe-west1-b --pin-manifest .../installer-0.3.545-pin-manifest.json \\
        --pin-sha256 1e79f6a7e611d80be2c878694b1adc84038b4f7f181cf162bc39c6af5587c72b --yes
    python3 -m bench.vm606 status --run run25          # as often as wanted; the run survives any disconnect
    python3 -m bench.vm606 fetch --run run25           # once status says the launcher exited
    python3 -m bench.vm606 down --run run25 --yes

Stopping a paid run on the VM: `gcloud compute ssh <vm> --tunnel-through-iap -- 'kill -TERM "$(cat
/srv/snowplow-bench/<R>/launch.pid)"'` (run606_pair.sh forwards it to every run; each tears its
cluster down). A detached launcher survives the SSH session ending (bench.detach: its own session,
SIGHUP ignored; tests/test_vm606.py hangs up the session's process group and checks).

gcloud's error text names the operator's account: a failed gcloud call's refusal says its cause with the
identity removed (bench.gcevm.gcloud_cause, #1361), an SSH / scp failure its code only
(bench.identity.error_summary); the VM's own output is passed through redact_identity.
"""

from __future__ import annotations

import argparse
import collections
import functools
import itertools
import json
import os
import re
import shlex
import shutil
import stat
import sys
import tarfile
import tempfile
import time
from pathlib import Path

from bench import durable, evidence, gcevm, gcp_apis, ghcr_pull, gke, installer_src, installer_values, sweep
from bench.gcevm import (COMPUTE_API, FIREWALL_FIELDS, IAP_CODES, IAP_RANGE, IAP_TUNNEL_CODE,  # noqa: F401
                         NETWORK, SSH_STAGES, TCP_22, Refused, firewall_create_argv, firewall_view, gcloud, iap_code,
                         ssh, ssh_stage)
from bench.gke import DEFAULT_PROJECT, DEFAULT_ZONE, ZONE_PATTERN
from bench.identity import error_summary

# the shared primitives under vm606's own names (bench/gcevm.py says what each one guarantees)
_say = gcevm.say
_where = gcevm.where
_remote_lines = gcevm.remote_lines
_marker = gcevm.marker
_not_found = gcevm.not_found
_get = gcevm.get
_list = gcevm.list_json
_instance = gcevm.instance
_project = gcevm.project_doc
_time_left_s = gcevm.time_left_s
_utc = gcevm.utc
_short = gcevm.short
_diff = gcevm.diff
_sha256 = gcevm.sha256_file
_sha256_text = gcevm.sha256_text
_zone_of = gcevm.zone_of
_named = gcevm.named
_disk_names = gcevm.disk_names
_network_url = gcevm.network_url
firewall_want = gcevm.firewall_want
_failed = functools.partial(gcevm.failed, prefix="vm606:")

BENCH_DIR = Path(__file__).resolve().parent.parent

# ─── what the VM is ─────────────────────────────────────────────────────────

SA_NAME = "snowplow-bench-orchestrator"
VM_PREFIX = "snowplow-bench-orch-"
OWNER = "snowplow-bench"
MACHINE_TYPE = "e2-standard-8"
VM_VCPUS = 8                           # e2-standard-8: in E2_CPUS, the family's own regional quota
BOOT_DISK_GB = 50
BOOT_DISK_TYPE = "pd-balanced"
IMAGE_FAMILY, IMAGE_PROJECT = "debian-13", "debian-cloud"
REPO_URL = "https://github.com/krateo-platformops/snowplow.git"
MAX_TTL_HOURS = 72
# the VM must outlive the run's own TTL and its measured statistics budget (#1390: statistics_budget) by this much
# at launch: the launch-to-gke-up time and the fetch
LAUNCH_MARGIN_S = 3600
# vm606's own bounds, as they were before #1338 moved gcloud() into bench.gcevm (which has none of its own): any
# gcloud call that names no timeout, and each SSH attempt of the bootstrap wait
GCLOUD_TIMEOUT_S = 600
SSH_ATTEMPT_S = 120

# the laptop's tool versions (kubectl version --client, helm version, gcloud version: 2026-11-10)
KUBECTL_VERSION = "v1.36.2"
KUBECTL_SHA256 = "1e9045ec32bea85da43de85f0065358529ea7c7a152eca78154fba5b58c27d82"   # dl.k8s.io .sha256
HELM_VERSION = "v3.19.0"
HELM_SHA256 = "a7f81ce08007091b86d8bd696eb4d86b8d0f2e1b9f6c714be62f82f96a594496"      # get.helm.sh .sha256sum
GCLOUD_APT_VERSION = "561.0.0-0"     # google-cloud-cli and its gke-gcloud-auth-plugin (apt, cloud-sdk main)

# on the VM: identity-free paths only (the module doc)
VM_ROOT = "/srv/snowplow-bench"
BOOTSTRAP_MARKER = f"{VM_ROOT}/.bootstrap/bootstrap.json"
GHCR_FILE_REL = ".config/snowplow-bench/ghcr-pull.env"    # bench.ghcr_pull.DEFAULT_ENV_FILE, from ~

RUN_PATTERN = re.compile(r"[a-z][a-z0-9-]{0,30}[a-z0-9]")
SHA_PATTERN = re.compile(r"[0-9a-f]{40}")
HEX64 = re.compile(r"[0-9a-f]{64}")

def vm_name(run: str) -> str:
    return VM_PREFIX + run


def vm_dir(run: str) -> str:
    """The run's directory on the VM; HOME of every remote step is its home/."""
    return f"{VM_ROOT}/{run}"


def sa_email(project: str) -> str:
    return f"{SA_NAME}@{project}.iam.gserviceaccount.com"


def check_run(run: str) -> str:
    if not RUN_PATTERN.fullmatch(run or ""):
        raise Refused(f"--run {run!r}: lowercase letters, digits and '-', starting with a letter, at most 32 "
                      f"(it names the VM, {VM_PREFIX}<run>, and its run label)")
    return run


def down_hint(run: str) -> str:
    return f"`python3 -m bench.vm606 down --run {run} --yes` removes what up made (grants, firewall rules, VM)"


def state_dir(run: str) -> Path:
    """The laptop's record of one VM launch (beside the runs and evidence trees)."""
    return evidence.data_root() / "vm606" / run


def _state(run: str) -> dict:
    try:
        return json.loads((state_dir(run) / "state.json").read_text())
    except FileNotFoundError:
        return {}


def _save_state(run: str, **kv) -> dict:
    st = {**_state(run), **kv}
    d = state_dir(run)
    d.mkdir(parents=True, exist_ok=True)
    tmp = d / "state.json.tmp"
    tmp.write_text(json.dumps(st, indent=1, sort_keys=True) + "\n")
    os.replace(tmp, d / "state.json")
    return st


# ─── running gcloud (bench.gcevm) ──────────────────────────────────────────

def remote(run: str, body: str, *, in_dir: bool = True) -> str:
    """A remote script. Wrapped in main(), called with stdin /dev/null: bash reads the whole function
    before running any of it, and no child can read the rest of the script. HOME is the run's
    directory under VM_ROOT, so no path names the login user's home; USER / LOGNAME are the bench's,
    not the login user's (bench.gke labels each cluster owner=$USER)."""
    head = ("set -euo pipefail\nexec 2>&1\n"
            "refuse() { echo \"vm606: refusing: $*\"; exit 3; }\n"
            f"R={shlex.quote(vm_dir(run))}\nexport HOME=\"$R/home\" USER={OWNER} LOGNAME={OWNER}\n")
    head += ('[ -d "$R" ] || refuse "no $R on the VM: push-secret makes it"\ncd "$R"\n' if in_dir else "cd /\n")
    return "main() {\n" + head + body + "}\nmain </dev/null\n"


def _present(name: str, project: str, zone: str) -> dict:
    """The run's instance, there and vm606's (push-secret / launch / status / fetch act on nothing else)."""
    inst = _instance(name, project, zone)
    if inst is None:
        raise Refused(f"{name}: GCE answers NotFound in {zone}, the run's recorded zone (its TTL, or a down)")
    return inst


def scp(src: str, dst: str, project: str, zone: str, *, dry: bool = False,
        timeout: float = 3600) -> tuple[int, str, str]:
    return gcloud(["compute", "scp", *_where(project, zone), "--tunnel-through-iap", "--quiet", src, dst],
                  dry=dry, timeout=timeout)


def _parents(project: str, zone: str, st: dict | None = None) -> str:
    """The run's project and zone confirmed (bench.gcevm.parents); a record's project number must be the project's."""
    return gcevm.parents(project, zone, (st or {}).get("project_number"))


def _recorded(run: str) -> tuple[dict, str, str]:
    """(record, project, zone) of a run `up --yes` made: every subcommand acting on an existing run takes
    its project and zone from here, never from a default or a flag (#1307 round-3 R1: a wrong --zone
    read the live VM as gone)."""
    st = _state(run)
    project, zone = st.get("project"), st.get("zone")
    if st.get("vm") != vm_name(run) or not project or not re.fullmatch(ZONE_PATTERN, zone or ""):
        raise Refused(f"no record of `up --yes` for run {run} on this laptop ({state_dir(run) / 'state.json'}): the "
                      f"run's project and zone are read only from it")
    return st, project, zone


def _owned(inst: dict, run: str) -> None:
    """Refuse an instance this module did not make for `run`."""
    labels = inst.get("labels") or {}
    if inst.get("name") != vm_name(run):
        raise Refused(f"instance {inst.get('name')!r} is not {vm_name(run)!r}: refusing")
    if labels.get("owner") != OWNER or labels.get("run") != run:
        raise Refused(f"instance {inst.get('name')!r} is not labelled owner={OWNER}, run={run} "
                      f"(labels: {labels}): refusing")


def node_sa(project: str) -> str:
    """The bench clusters' node SA (bench.gke NODE_SA_NAME, its one declaration): gke-up creates every cluster and
    node pool with it, so the orchestrator acts as it (NODE_SA_ROLE on it); node-sa makes it and its grants."""
    return gke.node_sa_email(project)


# ─── plan-iam: the roles, derived from the code ─────────────────────────────

# (group, resource, verb) of a gcloud argv -> (role, why); "*" = a variable in the argv
NODE_SA_ROLE = "roles/iam.serviceAccountUser"
CALL_ROLES: dict[tuple[str, ...], tuple[str, ...]] = {
    ("container", "clusters", "create"): ("roles/container.admin", NODE_SA_ROLE),
    ("container", "node-pools", "create"): ("roles/container.admin", NODE_SA_ROLE),
    ("container", "clusters", "get-credentials"): ("roles/container.admin",),
    ("container", "clusters", "delete"): ("roles/container.admin",),
    ("container", "clusters", "describe"): ("roles/container.admin",),
    ("container", "clusters", "list"): ("roles/container.admin",),
    ("container", "operations", "wait"): ("roles/container.admin",),
    # #1422: gke-up adds the run's maintenance exclusion (container.clusters.update); collect lists the
    # region's operations for the cluster's own (container.operations.list)
    ("container", "clusters", "update"): ("roles/container.admin",),
    ("container", "operations", "list"): ("roles/container.admin",),
    # #1383 gap 8: gke-up's preflight reads which versions the release channel offers in the region
    ("container", "get-server-config"): ("roles/container.admin",),
    ("compute", "regions", "describe"): ("roles/compute.viewer",),
    ("compute", "project-info", "describe"): ("roles/compute.viewer",),
    ("compute", "instances", "describe"): ("roles/compute.viewer",),
    ("compute", "instances", "list"): ("roles/compute.viewer",),
    ("compute", "disks", "list"): ("roles/compute.viewer",),
    # forwarding-rules / addresses / instances lists (region_list_command, _gce_list_command): compute.*.list
    ("compute", "*", "list"): ("roles/compute.viewer",),
    ("compute", "disks", "delete"): ("roles/compute.storageAdmin",),
    ("compute", "addresses", "delete"): ("roles/compute.publicIpAdmin",),
    # owner 2026-12-17: the end-of-run sweep (bench/sweep.py) deletes what is left of THIS run's cluster in GCE
    ("compute", "forwarding-rules", "delete"): ("roles/compute.loadBalancerAdmin",),
    ("compute", "target-pools", "delete"): ("roles/compute.loadBalancerAdmin",),
    ("compute", "backend-services", "delete"): ("roles/compute.loadBalancerAdmin",),
    ("compute", "health-checks", "delete"): ("roles/compute.loadBalancerAdmin",),
    ("compute", "http-health-checks", "delete"): ("roles/compute.loadBalancerAdmin",),
    ("compute", "firewall-rules", "delete"): ("roles/compute.securityAdmin",),
    ("compute", "instances", "delete"): ("roles/compute.instanceAdmin.v1",),
    ("auth", "print-access-token"): (),          # gcloud's own credential: the VM's metadata token
    # #1390: bench/durable.py copies each arm's run directory to the evidence bucket and reads it back
    ("storage", "cp"): ("roles/storage.objectCreator", "roles/storage.objectViewer"),
    ("storage", "cp", "*"): ("roles/storage.objectCreator", "roles/storage.objectViewer"),   # its source a variable
    ("storage", "objects", "list"): ("roles/storage.objectViewer",),
    # run 26g: run606's `apis` step reads which APIs are enabled in the project (bench.gcp_apis)
    ("services", "list"): ("roles/serviceusage.serviceUsageConsumer",),
}
# #1390 (Diego, 2026-11-13): the only storage roles the orchestrator SA may hold, each ON THE EVIDENCE BUCKET only
# (bench.durable.bucket_name), under the run's expiring condition: create and read objects; never delete or
# overwrite one (objectUser / objectAdmin), never a storage role on the project. check_storage_roles refuses any other.
BUCKET_ROLES = ("roles/storage.objectCreator", "roles/storage.objectViewer")
#: where the evidence bucket lives: one bucket per project, in the bench's default region, whatever region a run uses
EVIDENCE_LOCATION = gke.region_of(gke.DEFAULT_ZONE)
EVIDENCE_RETENTION_S = 7 * 24 * 3600
EVIDENCE_LIFECYCLE = {"rule": [{"action": {"type": "Delete"}, "condition": {"age": 30}}]}
# a Google API the code calls over REST, by host, and a request header that needs a role of its own
REST_ROLES = {"cloudquotas": ("roles/cloudquotas.viewer",)}
HEADER_ROLES = {"x-goog-user-project": ("roles/serviceusage.serviceUsageConsumer",)}
KUBE_ROLE = "roles/container.admin"
# A REST API the orchestrator never calls itself: a module constant (by name, in its file, on its host) whose URL
# only a pod in the bench cluster requests, as the GKE node SA. #1383 gap 3 / run 26h: gke-up's TTL proof Job calls
# the GKE API AS the identity the ttl-self-destruct CronJob runs as (like the CronJob's own gcloud, not in the
# scan), on two cluster names that do not exist. Any other use of the host is scanned like every REST call. Its one
# source is bench.gcp_apis, which also counts it among the APIs the run needs enabled (run 26g).
NODE_SA_REST = gcp_apis.NODE_SA_REST

WHY = {
    "roles/container.admin": (
        "GKE clusters create / node-pools create / get-credentials / describe / list / update (the run's "
        "maintenance exclusion, #1422) / delete, operations wait / list, AND every kubectl / helm call against the bench cluster: the installer's helm install writes "
        "CRDs, ClusterRoles and ClusterRoleBindings; the run uses Jobs, pods/exec and logs. "
        "container.clusterAdmin has no Kubernetes-API access; container.developer cannot create clusters or "
        "write RBAC: container.admin is the one predefined role that holds both. IT IS PROJECT-WIDE: it "
        "covers every GKE cluster in the project, krateo-057 included (GKE grants no per-cluster IAM role); "
        "bounded in time only: up grants it under the run's condition, expiring with the VM."),
    "roles/compute.viewer": (
        "read-only: the run's quota pre-check (regions / project-info describe, instances / forwarding-rules "
        "/ addresses lists), the disk backstop's disks list, the node shape's instances describe."),
    "roles/compute.storageAdmin": (
        "compute.disks.delete for the disk backstop (the cluster's leaked PVC disks): the narrowest "
        "predefined role holding it (instanceAdmin.v1 adds control of every instance)."),
    "roles/compute.publicIpAdmin": (
        "compute.addresses.delete for the #1026 address backstop: the narrowest predefined role holding it "
        "(networkAdmin is far broader)."),
    "roles/compute.loadBalancerAdmin": (
        "compute.forwardingRules / targetPools / backendServices / healthChecks / httpHealthChecks .delete for the "
        "end-of-run sweep (bench/sweep.py): the load balancers GKE made for THIS run's Services, left behind when "
        "the cluster went; the narrowest predefined role holding them (networkAdmin is far broader)."),
    "roles/compute.securityAdmin": (
        "compute.firewalls.delete for the end-of-run sweep (bench/sweep.py): the k8s-fw-* / k8s-*-node-http-hc / "
        "gke-<cluster>-* rules targeting ONLY this run's cluster's node tag; the narrowest predefined role holding "
        "it. It also lets the SA create and change firewall rules and SSL policies, project-wide."),
    "roles/compute.instanceAdmin.v1": (
        "compute.instances.delete for the end-of-run sweep (bench/sweep.py): a node VM GKE labelled for THIS run's "
        "cluster and left behind; the narrowest predefined role holding it. It controls every instance of the "
        "project, the orchestrator VM included."),
    "roles/cloudquotas.viewer": (
        "cloudquotas.quotas.get: the #985 read of ClustersPerRegion over REST."),
    "roles/serviceusage.serviceUsageConsumer": (
        "serviceusage.services.use: the Cloud Quotas request bills the project (x-goog-user-project); and "
        "serviceusage.services.list: run606's apis step reads which Google APIs are enabled (run 26g)."),
    "roles/storage.objectCreator": (
        "storage.objects.create ON THE EVIDENCE BUCKET only (#1390): each arm's run directory, copied off the VM "
        "before the pair statistics; no delete and no overwrite (the bucket's 7-day retention holds every object)."),
    "roles/storage.objectViewer": (
        "storage.objects.get / list ON THE EVIDENCE BUCKET only (#1390): each copy listed back against its manifest, "
        "and the statistics' fresh verified download."),
    NODE_SA_ROLE: (
        "granted ON the bench's node SA only (bench.gke NODE_SA_NAME): clusters / node-pools create pass it as "
        "--service-account (run 26h: never the Compute Engine default SA), and GKE requires actAs on it."),
}
NOT_NEEDED = (
    "firewall writes beyond the sweep's deletes: GKE's own service agent writes the k8s-fw-* rules; the VM's two "
    "SSH rules are the operator's (up / down)",
    "storage roles on the project, or objectUser / objectAdmin: the SA creates and reads objects of the evidence "
    "bucket only (BUCKET_ROLES); fetch copies over IAP SSH",
    "compute.instances.* writes for the VM itself: its TTL delete is GCE's (--termination-time, "
    "--instance-termination-action=DELETE), no permission of the SA",
    "logging / monitoring roles: the bench calls neither",
    "a role for gke-up's TTL proof (#1383, run 26h): its GKE API calls are made from a Job in the bench cluster, as "
    "the GKE node SA (NODE_SA_REST), never as the orchestrator SA; the node SA's own roles are node-sa's (below)",
)

_PY_ARGV = re.compile(r'\[\s*"gcloud"\s*((?:,\s*(?:"[^"]*"|[A-Za-z_][A-Za-z_0-9]*)\s*){1,3})')
_PY_KUBE = re.compile(r'\[\s*"(?:kubectl|helm)"')
_REST_HOST = re.compile(r"https?://([a-z0-9-]+)\.googleapis\.com")
_SH_QUOTED = re.compile(r'"(?:[^"\\]|\\.)*"|\'[^\']*\'')
_SH_COMMENT = re.compile(r"(?:^|\s)#.*$")
_SH_TOOL = re.compile(r"(?:^|[\s;&|(`])(gcloud|kubectl|helm)\b")
# the operator's modules: their calls run on the laptop as the operator, never as the orchestrator SA
OPERATOR_SIDE = gcp_apis.OPERATOR_SIDE
_IMPORTS = re.compile(r"^\s*(?:from\s+bench(?:\.(\w+))?\s+import\s+([\w, ()]+)|import\s+bench\.(\w+))", re.M)


def scan(bench_dir: Path = BENCH_DIR) -> dict:
    """Every GCP call the orchestrator makes, read from the code: {"calls": [(key, where)],
    "rest": [(host, where)], "headers": [(header, where)], "kube": [where], "uncovered": [text]}."""
    calls, rest, headers, kube, uncovered = [], [], [], [], []
    py = sorted(p for p in (bench_dir / "bench").glob("*.py") if p.name not in OPERATOR_SIDE)
    side = {n.removesuffix(".py") for n in OPERATOR_SIDE}
    for f in py:
        src = f.read_text()
        rel = f.relative_to(bench_dir)
        for m in _IMPORTS.finditer(src):
            mods = {m.group(1) or "", m.group(3) or ""} | {x.strip(" ()") for x in (m.group(2) or "").split(",")}
            if mods & side:
                uncovered.append(f"an operator-side module ({', '.join(sorted(mods & side))}) imported, its calls "
                                 f"unscanned ({rel}:{src.count(chr(10), 0, m.start()) + 1})")
        for m in _PY_ARGV.finditer(src):
            toks = [t.strip() for t in m.group(1).split(",") if t.strip()]
            key = tuple(t[1:-1] if t.startswith('"') else "*" for t in toks)
            # the command words only: a flag ends them (`container get-server-config --project`, #1383)
            key = tuple(itertools.takewhile(lambda t: not t.startswith("-"), key))
            key = key[:2] if key[:1] == ("auth",) else key[:3]
            where = f"{rel}:{src.count(chr(10), 0, m.start()) + 1}"
            (calls if key in CALL_ROLES else uncovered).append(
                (key, where) if key in CALL_ROLES else f"gcloud {' '.join(key)} ({where})")
        for m in _REST_HOST.finditer(src):
            where = f"{rel}:{src.count(chr(10), 0, m.start()) + 1}"
            host = m.group(1)
            line = src[src.rfind("\n", 0, m.start()) + 1:m.start()]
            named = re.match(r"\s*([A-Z_][A-Z0-9_]*)\s*=", line)
            if named and NODE_SA_REST.get(named.group(1)) == (rel.name, host):
                continue                    # called in the bench cluster as the GKE node SA, not by the SA
            if host in REST_ROLES:
                rest.append((host, where))
            else:
                uncovered.append(f"REST {host}.googleapis.com ({where})")
        for m in _PY_KUBE.finditer(src):
            kube.append(f"{rel}:{src.count(chr(10), 0, m.start()) + 1}")
        for h in HEADER_ROLES:
            for m in re.finditer(re.escape(h), src):
                headers.append((h, f"{rel}:{src.count(chr(10), 0, m.start()) + 1}"))
    shells = sorted({*bench_dir.glob("run606*.sh"), *(bench_dir / "bench").glob("*.sh")})
    for f in shells:
        rel = f.relative_to(bench_dir)
        for n, line in enumerate(f.read_text().splitlines(), 1):
            code = _SH_COMMENT.sub("", _SH_QUOTED.sub('""', line))
            for m in _SH_TOOL.finditer(code):
                if m.group(1) == "gcloud":
                    uncovered.append(f"gcloud in shell ({rel}:{n}): {line.strip()[:120]}")
                else:
                    kube.append(f"{rel}:{n}")
    return {"calls": calls, "rest": rest, "headers": headers, "kube": kube, "uncovered": uncovered}


def plan(found: dict) -> dict[str, list[str]]:
    """role -> the calls that need it (file:line), in a stable order."""
    need: dict[str, list[str]] = {}
    for key, where in found["calls"]:
        for role in CALL_ROLES[key]:
            need.setdefault(role, []).append(f"gcloud {' '.join(key)}  {where}")
    for host, where in found["rest"]:
        for role in REST_ROLES[host]:
            need.setdefault(role, []).append(f"REST {host}.googleapis.com  {where}")
    for h, where in found["headers"]:
        for role in HEADER_ROLES[h]:
            need.setdefault(role, []).append(f"header {h}  {where}")
    if found["kube"]:
        files = sorted({w.split(":")[0] for w in found["kube"]})
        need.setdefault(KUBE_ROLE, []).append(
            f"kubectl / helm against the bench cluster: {len(found['kube'])} call sites in {', '.join(files)}")
    order = list(WHY)
    return {r: need[r] for r in sorted(need, key=lambda r: order.index(r) if r in order else len(order))}


# ─── the run's grants: conditional, expiring with the VM ────────────────────

OPERATOR_NEEDS = (
    "resourcemanager.projects.setIamPolicy and iam.serviceAccounts.setIamPolicy (on the node SA): up grants the "
    "run's conditional bindings, down removes them",
    "compute.securityAdmin: up makes and down deletes the run's two SSH firewall rules (IAP only); reap (and up, "
    "first) deletes earlier runs' expired ones",
    "compute.instanceAdmin.v1: the VM itself",
    "iam.serviceAccountUser on the orchestrator SA: the VM runs as it",
    "iap.tunnelResourceAccessor and compute.osAdminLogin: SSH and scp to the VM through IAP",
    "resourcemanager.projects.get and compute.zones.get: each subcommand confirms the run's project and zone "
    "before it reads anything there as absent",
    "artifactregistry.repositories.create, .delete, .get, .list, .update (the cleanup policy) and .setIamPolicy: up makes a candidate arm's registry and its two "
    "repository-level bindings, down and reap delete it (a run with no candidate arm calls none)",
    "iam.serviceAccounts.create, iam.roles.create and resourcemanager.projects.setIamPolicy: node-sa makes the bench "
    "clusters' node SA, its reaper role and its project bindings, once",
)


def iam_condition(run: str, terminates_at: str) -> dict:
    """The condition every grant of `run` carries: it ends no later than the VM's own auto-delete."""
    return {"title": f"snowplow-bench-{run}",
            "expression": f'request.time < timestamp("{terminates_at}")',
            "description": f"vm606: expires with {vm_name(run)} (owner={OWNER}, run={run})"}


_EXPIRY_FORM = re.compile(r'request\.time < timestamp\("\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ"\)')


def check_storage_roles(roles) -> None:
    """#1390: refuse a plan holding a storage role other than BUCKET_ROLES (objectUser, objectAdmin, admin, ...):
    those could delete or overwrite evidence, and grant_targets would put them on the project."""
    bad = sorted(r for r in roles if r.startswith("roles/storage.") and r not in BUCKET_ROLES)
    if bad:
        raise Refused(f"the plan derives {', '.join(bad)}: the orchestrator SA holds no storage role but "
                      f"{' and '.join(BUCKET_ROLES)}, on the evidence bucket only (#1390)")


def bucket_url(project: str) -> str:
    return f"gs://{durable.bucket_name(project)}"


def grant_targets(project: str, roles: list[str]) -> list[tuple[str, str, str]]:
    """(kind, resource, role): each project role on the project, iam.serviceAccountUser on the node SA, the
    storage roles on the evidence bucket only (#1390)."""
    check_storage_roles(roles)
    return ([("project", project, r) for r in roles if r != NODE_SA_ROLE and r not in BUCKET_ROLES]
            + ([("sa", node_sa(project), NODE_SA_ROLE)] if NODE_SA_ROLE in roles else [])
            + [("bucket", bucket_url(project), r) for r in roles if r in BUCKET_ROLES])


def grant_policies(project: str) -> list[tuple[str, str]]:
    """(kind, resource) of every IAM policy a vm606 grant can live on: grant_targets of every role the
    plan can derive (CALL_ROLES, REST_ROLES, HEADER_ROLES, KUBE_ROLE). grant() is vm606's only
    add-iam-policy-binding and writes only grant_targets: the project's policy and the node SA's. The
    run-in-use, unconditional-binding and revoke reads all go over this one list (#1307 round-3 L11)."""
    every = {r for roles in (*CALL_ROLES.values(), *REST_ROLES.values(), *HEADER_ROLES.values()) for r in roles}
    return sorted({(k, r) for k, r, _ in grant_targets(project, sorted(every | {KUBE_ROLE}))})


def _binding_argv(verb: str, kind: str, resource: str, project: str, role: str, cond_file: str) -> list[str]:
    member = f"serviceAccount:{sa_email(project)}"
    head = (["projects", f"{verb}-iam-policy-binding", resource] if kind == "project"
            else ["storage", "buckets", f"{verb}-iam-policy-binding", resource] if kind == "bucket"
            else ["iam", "service-accounts", f"{verb}-iam-policy-binding", resource, "--project", project])
    return [*head, "--member", member, "--role", role, "--condition-from-file", cond_file]


def _policy(kind: str, resource: str, project: str) -> dict:
    argv = (["projects", "get-iam-policy", resource, "--format", "json"] if kind == "project"
            else ["storage", "buckets", "get-iam-policy", resource, "--format", "json"] if kind == "bucket"
            else ["iam", "service-accounts", "get-iam-policy", resource, "--project", project, "--format", "json"])
    rc, out, err = gcloud(argv, quiet=True)
    if kind == "bucket" and rc != 0 and _bucket_absent(err, resource):
        return {"bindings": []}          # a bucket that does not exist holds no binding (a dry up before it does)
    try:
        got = json.loads(out) if rc == 0 else None
    except ValueError:
        got = None
    if not isinstance(got, dict):
        raise Refused(f"the IAM policy of {resource} could not be read (rc={rc}; {gcevm.gcloud_cause(err)})")
    return got


def run_bindings(policy: dict, project: str, run: str) -> list[tuple[str, dict]]:
    """(role, condition) of every binding of the orchestrator SA under `run`'s condition title."""
    member = f"serviceAccount:{sa_email(project)}"
    title = f"snowplow-bench-{run}"
    return [(b.get("role"), b.get("condition") or {}) for b in policy.get("bindings") or []
            if member in (b.get("members") or []) and (b.get("condition") or {}).get("title") == title]


def _cond_file(run: str, cond: dict, tag: str) -> str:
    d = state_dir(run)
    d.mkdir(parents=True, exist_ok=True)
    p = d / f"iam-condition-{tag}.json"
    p.write_text(json.dumps(cond, indent=1, sort_keys=True) + "\n")
    return str(p)


def grants_as_made(run: str, project: str, roles: list[str], terminates_at: str) -> list[str]:
    """What differs between the bindings held under the run's title and exactly the ones up grants (each target,
    under the run's condition, nothing else): empty when they are the same."""
    cond = iam_condition(run, terminates_at)
    want = {(res, role, cond["title"], cond["expression"]) for _k, res, role in grant_targets(project, roles)}
    held = {(res, role, c.get("title"), c.get("expression")) for kind, res in grant_policies(project)
            for role, c in run_bindings(_policy(kind, res, project), project, run)}
    return ([f"{role} on {res} is not held under the condition {expr!r}" for res, role, _t, expr in sorted(want - held)]
            + [f"{role} on {res} is held under {t} with {expr!r}, which up does not grant"
               for res, role, t, expr in sorted(held - want)])


def grant(run: str, project: str, roles: list[str], terminates_at: str, *, dry: bool) -> None:
    cond = iam_condition(run, terminates_at)
    f = _cond_file(run, cond, "grant")
    targets = grant_targets(project, roles)
    for kind, res, role in targets:
        rc, _out, err = gcloud(_binding_argv("add", kind, res, project, role, f), dry=dry)
        if rc != 0:
            raise Refused(f"granting {role} on {res} failed (rc={rc}; {gcevm.gcloud_cause(err)}); {down_hint(run)}")
    if dry:
        _say(f"DRY: would read both policies back and verify {len(targets)} bindings under the condition {cond}")
        return
    off = grants_as_made(run, project, roles, terminates_at)
    if off:
        raise Refused(f"after the grant, {'; '.join(off)}; {down_hint(run)}")
    _say(f"granted and read back: {len(targets)} bindings of {sa_email(project)}, each under condition "
         f"{cond['title']}: {cond['expression']}")


def revoke(run: str, project: str, *, dry: bool) -> tuple[int, list[str]]:
    """Remove the run's conditional bindings: the orchestrator SA's, under the run's exact condition title
    (never another's, never an unconditional one), then verify none is left. One whose expression is not
    the expiry form vm606 writes is the run's too and goes, reported as drift (removing access is the safe
    direction). Returns (how many were removed, the drift)."""
    found, drift = [], []
    for kind, res in grant_policies(project):
        for role, cond in run_bindings(_policy(kind, res, project), project, run):
            if not _EXPIRY_FORM.fullmatch(cond.get("expression") or ""):
                drift.append(f"binding {role} on {res} under {cond.get('title')}: expression "
                             f"{_short(cond.get('expression'))}, not the expiry form vm606 writes")
            found.append((kind, res, role, cond))
    for i, (kind, res, role, cond) in enumerate(found):
        f = _cond_file(run, {k: cond[k] for k in ("title", "expression", "description") if k in cond}, f"revoke-{i}")
        rc, _out, err = gcloud(_binding_argv("remove", kind, res, project, role, f), dry=dry)
        if rc != 0:
            raise Refused(f"removing {role} on {res} (condition {cond.get('title')}) failed (rc={rc}; "
                          f"{gcevm.gcloud_cause(err)})")
    if not dry:
        left = [(r, res) for kind, res in grant_policies(project)
                for r, _c in run_bindings(_policy(kind, res, project), project, run)]
        if left:
            raise Refused(f"bindings of run {run} are still held after their removal: {left}")
    return len(found), drift


# ─── the evidence bucket (#1390): ensured by up, every property read back ───

_BUCKET_404 = re.compile(r"not found: 404|NotFoundException|code=404|\b404\b.*[Nn]ot [Ff]ound")


def _bucket_absent(err: str, url: str) -> bool:
    """gcloud's answer for a bucket that does not exist: its own URL, not found (404)."""
    return url in (err or "") and bool(_BUCKET_404.search(err or ""))


def bucket_doc(project: str) -> dict | None:
    """The evidence bucket as the API describes it (`--raw`), or None when it does not exist; any other failure
    refuses."""
    url = bucket_url(project)
    rc, out, err = gcloud(["storage", "buckets", "describe", url, "--raw", "--format", "json"], quiet=True)
    if rc != 0:
        if _bucket_absent(err, url):
            return None
        raise Refused(f"the evidence bucket {url} could not be read (rc={rc}; {gcevm.gcloud_cause(err)})")
    try:
        got = json.loads(out)
    except ValueError:
        got = None
    if not isinstance(got, dict) or got.get("name") != durable.bucket_name(project):
        raise Refused(f"the evidence bucket {url} answered no description of itself")
    return got


def bucket_drift(doc: dict) -> list[str]:
    """Each property of the evidence bucket that is not the one #1390 requires, named."""
    iam = doc.get("iamConfiguration") or {}
    ret = doc.get("retentionPolicy") or {}
    want = {
        "location": (str(doc.get("location") or "").lower(), EVIDENCE_LOCATION),
        "uniform bucket-level access": (bool((iam.get("uniformBucketLevelAccess") or {}).get("enabled")), True),
        "public access prevention": (iam.get("publicAccessPrevention"), "enforced"),
        "retention period": (str(ret.get("retentionPeriod")), str(EVIDENCE_RETENTION_S)),
        "retention locked": (bool(ret.get("isLocked")), False),
        "lifecycle": ((doc.get("lifecycle") or {}).get("rule"), EVIDENCE_LIFECYCLE["rule"]),
    }
    return [f"{k}: {_short(got)}, #1390 requires {_short(w)}" for k, (got, w) in want.items() if got != w]


def ensure_bucket(project: str, run: str, *, dry: bool) -> str:
    """The evidence bucket, created when absent, then READ BACK and every property verified (bucket_drift): a bucket
    that differs refuses (nothing of it is changed: a human looks). Returns what happened."""
    url = bucket_url(project)
    doc = bucket_doc(project)
    if doc is None:
        lf = state_dir(run) / "evidence-lifecycle.json"
        lf.parent.mkdir(parents=True, exist_ok=True)
        lf.write_text(json.dumps(EVIDENCE_LIFECYCLE, indent=1) + "\n")
        rc, _o, err = gcloud(["storage", "buckets", "create", url, "--project", project, "--location", EVIDENCE_LOCATION,
                              "--uniform-bucket-level-access", "--public-access-prevention",
                              "--retention-period", f"{EVIDENCE_RETENTION_S}s", "--lifecycle-file", str(lf)], dry=dry)
        if dry:
            return f"DRY: would create the evidence bucket {url} ({EVIDENCE_LOCATION}) and read it back"
        if rc != 0:
            raise Refused(f"the evidence bucket {url} could not be created (rc={rc}; {gcevm.gcloud_cause(err)})")
        doc = bucket_doc(project)
        if doc is None:
            raise Refused(f"the evidence bucket {url} answers NotFound after its create")
        made = "created"
    else:
        made = "exists"
    off = bucket_drift(doc)
    if off:
        raise Refused(f"the evidence bucket {url} is not as #1390 requires: {'; '.join(off)}: refusing (nothing was "
                      f"changed on it)")
    return (f"the evidence bucket {url} {made}, read back: {EVIDENCE_LOCATION}, uniform access, public access "
            f"prevention enforced, retention {EVIDENCE_RETENTION_S // 86400} days (not locked), lifecycle delete at "
            f"{EVIDENCE_LIFECYCLE['rule'][0]['condition']['age']} days")


def cmd_fetch_evidence(a) -> int:
    """#1390: a launch's evidence from the bucket, verified, and its statistics re-run from it offline (the
    launcher's own statistics stage, bench.durable.rejudge): what a lost VM leaves is enough for its verdicts."""
    dest = a.dest or str(evidence.runs_root() / "606" / f"durable-{a.launch}")
    return durable.rejudge(durable.bucket_name(a.project), a.launch, dest, say=_say, project=a.project)


def cmd_bucket(a) -> int:
    _say(ensure_bucket(a.project, "_bucket", dry=not a.yes))
    return 0


def iam_commands(project: str, roles: list[str]) -> list[str]:
    cmds = [shlex.join(["gcloud", "iam", "service-accounts", "create", SA_NAME, "--project", project,
                        "--display-name", "snowplow bench orchestrator (vm606)",
                        "--description", "Runs run606_pair.sh from a disposable GCE VM (bench/vm606.py)"])]
    for kind, res, role in grant_targets(project, roles):
        cmds.append(shlex.join(["gcloud", *_binding_argv("add", kind, res, project, role, "iam-condition.json")]))
    return cmds


# ─── node-sa: the bench clusters' node SA and its grants (run 26h; bench.gke declares them) ─────

NODE_SA_STATE = "_node-sa"             # node-sa's laptop directory (the reaper condition's file), beside the runs'
NODE_SA_VISIBLE_S = 60                 # a new SA can take seconds to answer its describe (IAM is eventually consistent)


def node_sa_create_argv(project: str) -> list[str]:
    return ["iam", "service-accounts", "create", gke.NODE_SA_NAME, "--project", project,
            "--display-name", gke.NODE_SA_DISPLAY_NAME, "--description", gke.NODE_SA_DESCRIPTION]


def reaper_role_create_argv(project: str) -> list[str]:
    return ["iam", "roles", "create", gke.REAPER_ROLE_ID, "--project", project, "--title", gke.REAPER_ROLE_TITLE,
            "--description", gke.REAPER_ROLE_DESCRIPTION, "--permissions", ",".join(gke.REAPER_PERMISSIONS),
            "--stage", "GA"]


def node_binding_argv(project: str, role: str, cond_file: str | None) -> list[str]:
    """One of the node SA's project bindings: under the condition in `cond_file`, or unconditional (gcloud wants
    --condition=None said when the policy already holds conditional bindings, as the project's does)."""
    return ["projects", "add-iam-policy-binding", project, "--member", f"serviceAccount:{node_sa(project)}",
            "--role", role, *(["--condition-from-file", cond_file] if cond_file else ["--condition=None"])]


def node_sa_plan_lines(project: str, cond_file: str = "reaper-condition.json") -> list[str]:
    """What node-sa makes, as plan-iam and node-sa's dry run print it: the SA, the custom role, each binding."""
    lines = [f"# the bench clusters' node SA (run 26h; declared in bench/gke.py, made by `python3 -m bench.vm606 "
             f"node-sa --yes`): {node_sa(project)}",
             "#   every bench cluster and node pool runs as it (gke-up: --service-account); never the Compute Engine "
             "default SA", shlex.join(["gcloud", *node_sa_create_argv(project)]),
             f"#   {gke.reaper_role(project)}: {', '.join(gke.REAPER_PERMISSIONS)} and nothing else (the TTL CronJob's "
             f"describe and delete)", shlex.join(["gcloud", *reaper_role_create_argv(project)])]
    for role, cond in gke.node_sa_bindings(project):
        if cond:
            lines.append(f"#   {role} only for clusters named {gke.BENCH_NAME_PREFIX}* ({cond_file} holds: "
                         f"{json.dumps(cond, sort_keys=True)})")
        else:
            lines.append(f"#   {role}: GKE's documented minimum for a node SA (logs, metrics), on the project")
        lines.append(shlex.join(["gcloud", *node_binding_argv(project, role, cond_file if cond else None)]))
    lines.append(f"#   the orchestrator SA acts as it during a run only: {NODE_SA_ROLE} ON it, granted by up under the "
                 f"run's expiring condition (above)")
    return lines


def node_sa_doc(project: str) -> dict | None:
    """The node SA as IAM describes it, or None when IAM answers NOT_FOUND for it (the project itself confirmed
    first, so the NotFound is the SA's); any other failure refuses."""
    rc, out, err = gcloud(["iam", "service-accounts", "describe", node_sa(project), "--project", project,
                           "--format", "json"], quiet=True)
    if rc != 0:
        if "NOT_FOUND: Unknown service account" in (err or ""):
            return None
        raise Refused(f"the node SA {node_sa(project)} could not be read (rc={rc}; {gcevm.gcloud_cause(err)})")
    got = gke._json(out)
    if not isinstance(got, dict) or got.get("email") != node_sa(project):
        raise Refused(f"the node SA {node_sa(project)} answered no description of itself")
    return got


def reaper_role_doc(project: str) -> dict | None:
    """The reaper role as IAM describes it, or None when IAM answers that it was not found; any other failure
    refuses."""
    role = gke.reaper_role(project)
    rc, out, err = gcloud(["iam", "roles", "describe", gke.REAPER_ROLE_ID, "--project", project, "--format", "json"],
                          quiet=True)
    if rc != 0:
        if f"The role named {role} was not found" in (err or ""):
            return None
        raise Refused(f"the role {role} could not be read (rc={rc}; {gcevm.gcloud_cause(err)})")
    got = gke._json(out)
    if not isinstance(got, dict) or got.get("name") != role:
        raise Refused(f"the role {role} answered no description of itself")
    return got


def reaper_role_drift(doc: dict) -> list[str]:
    """What of the reaper role is not as bench.gke declares it: deleted (IAM keeps a deleted custom role 7 days), or
    holding other permissions than REAPER_PERMISSIONS."""
    off = []
    if doc.get("deleted"):
        off.append(f"the role {doc.get('name')} is deleted (gcloud iam roles undelete brings it back)")
    got = sorted(doc.get("includedPermissions") or [])
    if got != sorted(gke.REAPER_PERMISSIONS):
        off.append(f"the role {doc.get('name')} holds {got}, not exactly {sorted(gke.REAPER_PERMISSIONS)}")
    return off


Binding = tuple[str, str | None, str | None, str | None]


def _binding_key(role, cond) -> Binding:
    """(role, condition title, expression, description): the whole of what makes a binding one in IAM's policy
    (a condition differing in its description alone is another binding)."""
    c = cond if isinstance(cond, dict) else {}
    return role, c.get("title"), c.get("expression"), c.get("description")


def node_sa_held(policy: dict, project: str) -> collections.Counter[Binding]:
    """Every project binding naming the node SA (_binding_key), counted: two bindings that differ in nothing this
    key reads are two, never one (node-sa's "exactly N bindings" is a count)."""
    member = f"serviceAccount:{node_sa(project)}"
    return collections.Counter(_binding_key(b.get("role"), b.get("condition"))
                               for b in policy.get("bindings") or [] if member in (b.get("members") or []))


def node_sa_want(project: str) -> collections.Counter[Binding]:
    return collections.Counter(_binding_key(role, cond) for role, cond in gke.node_sa_bindings(project))


def _binding_text(b: Binding) -> str:
    role, title, expr, desc = b
    if title is None and expr is None and desc is None:
        return f"{role} unconditionally"
    return f"{role} under {title}: {expr}" + (f" (description: {desc})" if desc is not None else "")


def _bindings(c: collections.Counter[Binding]) -> list[Binding]:
    return sorted(c.elements(), key=str)


def node_sa_drift(project: str) -> list[str]:
    """Everything that differs from what node-sa makes (read-only): the SA (present, enabled), the reaper role
    (present, not deleted, exactly REAPER_PERMISSIONS) and the node SA's project bindings (exactly
    node_sa_bindings: none missing, none more, counted). Empty when all is as declared."""
    return _node_sa_read(project)[0]


def _node_sa_read(project: str) -> tuple[list[str], collections.Counter[Binding]]:
    """node_sa_drift's (what differs, the node SA's project bindings as read)."""
    off = []
    sa = node_sa_doc(project)
    if sa is None:
        off.append(f"the node SA {node_sa(project)} answers NOT_FOUND")
    elif sa.get("disabled"):
        off.append(f"the node SA {node_sa(project)} is disabled")
    role = reaper_role_doc(project)
    off += [f"the role {gke.reaper_role(project)} answers not found"] if role is None else reaper_role_drift(role)
    held, want = node_sa_held(_policy("project", project, project), project), node_sa_want(project)
    off += [f"the node SA does not hold {_binding_text(b)}" for b in _bindings(want - held)]
    off += [f"the node SA holds {_binding_text(b)}, which node-sa does not grant" for b in _bindings(held - want)]
    return off, held


def ensure_node_sa(project: str, *, dry: bool, clock=time.monotonic, sleep=time.sleep) -> list[str]:
    """node-sa: the node SA, the reaper role and the node SA's project bindings, each made when absent, then all READ
    BACK (node_sa_drift). Something present but not as declared (a disabled SA, a deleted role or one with other
    permissions, a binding node-sa does not grant) refuses before anything is changed: a human looks. Dry: the
    reads only, and the argv each step would run."""
    _project(project)                       # the project itself first: a NotFound below is about the SA or role
    out = []
    sa = node_sa_doc(project)
    if sa is not None and sa.get("disabled"):
        raise Refused(f"the node SA {node_sa(project)} exists and is disabled: refusing (nothing was changed)")
    role = reaper_role_doc(project)
    if role is not None and reaper_role_drift(role):
        raise Refused(f"{'; '.join(reaper_role_drift(role))}: refusing (nothing was changed)")
    held, want = node_sa_held(_policy("project", project, project), project), node_sa_want(project)
    extra = held - want
    if extra:
        raise Refused(f"the node SA holds {'; '.join(_binding_text(b) for b in _bindings(extra))}, which node-sa "
                      f"does not grant: refusing (nothing was changed; remove it by hand)")
    if sa is None:
        rc, _o, err = gcloud(node_sa_create_argv(project), dry=dry)
        if rc != 0:
            raise Refused(f"the node SA {node_sa(project)} could not be created (rc={rc}; {gcevm.gcloud_cause(err)})")
        if not dry:
            deadline = clock() + NODE_SA_VISIBLE_S
            while node_sa_doc(project) is None:
                if clock() >= deadline:
                    raise Refused(f"the node SA {node_sa(project)} still answers NOT_FOUND {NODE_SA_VISIBLE_S} s after "
                                  f"its create; node-sa is idempotent: run it again")
                sleep(2)
        out.append(f"{'DRY: would create' if dry else 'created'} the node SA {node_sa(project)}")
    else:
        out.append(f"the node SA {node_sa(project)} exists")
    if role is None:
        rc, _o, err = gcloud(reaper_role_create_argv(project), dry=dry)
        if rc != 0:
            raise Refused(f"the role {gke.reaper_role(project)} could not be created (rc={rc}; "
                          f"{gcevm.gcloud_cause(err)})")
        out.append(f"{'DRY: would create' if dry else 'created'} the role {gke.reaper_role(project)} "
                   f"({', '.join(gke.REAPER_PERMISSIONS)})")
    else:
        out.append(f"the role {gke.reaper_role(project)} exists, with exactly {', '.join(gke.REAPER_PERMISSIONS)}")
    for role_name, cond in gke.node_sa_bindings(project):
        if _binding_key(role_name, cond) in held:
            out.append(f"the node SA holds {role_name}" + (f" under {cond['title']}" if cond else ""))
            continue
        cf = None
        if cond:
            d = state_dir(NODE_SA_STATE)
            d.mkdir(parents=True, exist_ok=True)
            (d / "reaper-condition.json").write_text(json.dumps(cond, indent=1, sort_keys=True) + "\n")
            cf = str(d / "reaper-condition.json")
        rc, _o, err = gcloud(node_binding_argv(project, role_name, cf), dry=dry)
        if rc != 0:
            raise Refused(f"granting {role_name} to the node SA failed (rc={rc}; {gcevm.gcloud_cause(err)}); node-sa "
                          f"is idempotent: run it again")
        out.append(f"{'DRY: would grant' if dry else 'granted'} the node SA {role_name}"
                   + (f" under {cond['title']}" if cond else ""))
    if dry:
        out.append("DRY: nothing was changed; with --yes, everything is read back after")
        return out
    off, got = _node_sa_read(project)
    if off:
        raise Refused(f"after node-sa, {'; '.join(off)}")
    # what was read back, counted (empty drift: the same bindings as node_sa_want, each once)
    out.append(f"read back: {node_sa(project)} enabled, {gke.reaper_role(project)} with exactly "
               f"{', '.join(gke.REAPER_PERMISSIONS)}, and exactly {got.total()} project bindings of it: "
               + "; ".join(_binding_text(b) for b in _bindings(got)))
    return out


def cmd_node_sa(a) -> int:
    if not a.yes:
        for ln in node_sa_plan_lines(a.project):
            _say(ln)
    for ln in ensure_node_sa(a.project, dry=not a.yes):
        _say(ln)
    return 0


def cmd_plan_iam(a) -> int:
    found = scan(Path(a.bench_dir))
    if found["uncovered"]:
        print("refusing: the code makes GCP calls this plan does not cover (add each to CALL_ROLES / "
              "REST_ROLES with the role that holds its permission):\n  " + "\n  ".join(found["uncovered"]),
              file=sys.stderr)
        return 1
    need = plan(found)
    try:
        check_storage_roles(need)
    except Refused as e:
        print(f"refusing: {e}", file=sys.stderr)
        return 1
    _say(f"# vm606 plan-iam: {sa_email(a.project)}")
    _say(f"# derived from the code under {Path(a.bench_dir).resolve()} (every [\"gcloud\", ...] argv in bench/*.py "
         f"but {', '.join(OPERATOR_SIDE)}, REST hosts, kubectl/helm in run606*.sh and bench/*.sh); plan-iam runs nothing")
    _say("")
    for i, (role, uses) in enumerate(need.items(), 1):
        on = (f"  (ON {node_sa(a.project)} only)" if role == NODE_SA_ROLE
              else f"  (ON {bucket_url(a.project)} only)" if role in BUCKET_ROLES else "  (project)")
        _say(f"{i}. {role}{on}")
        _say(f"   why: {WHY.get(role, '')}")
        for u in uses:
            _say(f"   - {u}")
    _say("")
    _say(f"the evidence bucket {bucket_url(a.project)} (#1390): one per project, in {EVIDENCE_LOCATION} (the bench's "
         f"default region) whatever region a run uses, so up's read-back verifies its location exactly; a VM in "
         f"another region pays cross-region egress for its copies (a few cents a run)")
    _say("")
    _say("not needed:")
    for n in NOT_NEEDED:
        _say(f"   - {n}")
    _say("")
    _say("# access expires with each run: between runs the SA holds nothing. Once, the SA itself (it exists):")
    cmds = iam_commands(a.project, list(need))
    _say(cmds[0])
    _say("# per run, `up --yes` runs these BEFORE the VM exists (and reads the policies back), `down --yes` removes "
         "them by exact condition; iam-condition.json holds:")
    _say("#   " + json.dumps(iam_condition("<run>", "<the VM's --termination-time, RFC 3339 UTC>"), sort_keys=True))
    for c in cmds[1:]:
        _say(c)
    _say("")
    _say(f"# a CANDIDATE arm's private registry (#1656), made by `up` only when the env file declares one, deleted and verified absent "
         f"by `down`: repository snowplow-bench-<run> in {registry_location(DEFAULT_ZONE)} ({registry_location(DEFAULT_ZONE)}-docker.pkg.dev); "
         f"REPOSITORY-level bindings only, UNCONDITIONAL (a repository takes no IAM condition; the repository's own lifetime bounds them): {AR_WRITER} for {sa_email(a.project)} (the build pushes), "
         f"{AR_READER} for {node_sa(a.project)} (the cluster's nodes pull); no Artifact Registry role on the project; the "
         f"{gcp_apis.CANDIDATE_API} API must be enabled")
    _say("")
    for ln in node_sa_plan_lines(a.project):
        _say(ln)
    _say("")
    _say("# the operator's own account (up / ssh / scp / down from the laptop) needs, roles/owner covers all:")
    for n in OPERATOR_NEEDS:
        _say(f"#   - {n}")
    return 0


# ─── up ─────────────────────────────────────────────────────────────────────

def startup_script() -> str:
    """The VM's bootstrap, as root at every boot; a no-op once the marker is written."""
    return f"""#!/bin/bash
# bench/vm606.py: the orchestrator VM's tools at the laptop's versions
set -euo pipefail
M={os.path.dirname(BOOTSTRAP_MARKER)}
mkdir -p {VM_ROOT}
chmod 1777 {VM_ROOT}
install -d -m 0755 "$M"
[ -s "$M/bootstrap.json" ] && exit 0
export DEBIAN_FRONTEND=noninteractive
apt-get update -q
apt-get install -y -q --no-install-recommends git python3 python3-venv python3-pip ca-certificates curl gnupg {BOOT_APT_PACKAGES}
if ! apt-cache madison google-cloud-cli | grep -q " {GCLOUD_APT_VERSION} "; then
  curl -fsSL https://packages.cloud.google.com/apt/doc/apt-key.gpg | gpg --dearmor -o /usr/share/keyrings/vm606-cloud.google.gpg
  echo "deb [signed-by=/usr/share/keyrings/vm606-cloud.google.gpg] https://packages.cloud.google.com/apt cloud-sdk main" \\
    > /etc/apt/sources.list.d/vm606-google-cloud-sdk.list
  apt-get update -q
fi
apt-get install -y -q --allow-downgrades google-cloud-cli={GCLOUD_APT_VERSION} google-cloud-cli-gke-gcloud-auth-plugin={GCLOUD_APT_VERSION}
T="$(mktemp -d)"
cd "$T"
curl -fsSLo kubectl https://dl.k8s.io/release/{KUBECTL_VERSION}/bin/linux/amd64/kubectl
echo "{KUBECTL_SHA256}  kubectl" | sha256sum -c -
install -m 0755 kubectl /usr/local/bin/kubectl
curl -fsSLo helm.tgz https://get.helm.sh/helm-{HELM_VERSION}-linux-amd64.tar.gz
echo "{HELM_SHA256}  helm.tgz" | sha256sum -c -
tar -xzf helm.tgz linux-amd64/helm
install -m 0755 linux-amd64/helm /usr/local/bin/helm
cd /
rm -rf "$T"
python3 - > "$M/bootstrap.json.tmp" <<'PY'
import json, subprocess
def out(*a):
    return subprocess.run(a, capture_output=True, text=True, check=True).stdout.strip()
def why(t):
    # the head, then the LAST line that starts with Error: whole (bench/errtail.py's rule; this script cannot import the bench): a bare
    # tail cut run 34's cause off. Without an Error: line, the head and the tail.
    t = t.strip()
    errs = [l.strip() for l in t.splitlines() if l.strip().startswith("Error:")]
    if errs:
        return errs[-1][:400] if t.startswith(errs[-1]) else t[:160] + " ... " + errs[-1][:400]
    return t if len(t) <= 460 else t[:160] + " ... " + t[len(t) - 300:]
def container_start():
    # #1690: ONE throwaway container on a throwaway netavark network, the image the candidate build probe uses (the Dockerfile first
    # stage). Run 34 launch failed here after up had passed: netavark needs nft. The result, or the real error, goes in the record.
    net = "{PROBE_NETWORK}"
    err = ""
    try:
        subprocess.run(["podman", "network", "create", net], capture_output=True, text=True, check=True)
        r = subprocess.run(["podman", "run", "--rm", "--network", net, "{PROBE_IMAGE}", "true"], capture_output=True, text=True, timeout=900)
        err = "" if r.returncode == 0 else "podman run rc=%d: %s" % (r.returncode, (r.stderr or r.stdout).strip())
    except subprocess.CalledProcessError as e:
        err = "podman network create rc=%d: %s" % (e.returncode, (e.stderr or e.stdout or "").strip())
    except Exception as e:
        err = "%s: %s" % (type(e).__name__, e)
    finally:
        subprocess.run(["podman", "network", "rm", "-f", net], capture_output=True, text=True)
    return "ok" if not err else "FAILED: " + why(err)
print(json.dumps({{
    "kubectl": json.loads(out("kubectl", "version", "--client", "-o", "json"))["clientVersion"]["gitVersion"],
    "helm": out("helm", "version", "--template", "{{{{.Version}}}}"),
    "gcloud": json.loads(out("gcloud", "version", "--format", "json"))["Google Cloud SDK"],
    "gke-gcloud-auth-plugin": out("gke-gcloud-auth-plugin", "--version").splitlines()[0],
    "python3": out("python3", "--version"),
    "bash": out("bash", "--version").splitlines()[0],
    "git": out("git", "--version"),
    "podman": out("podman", "--version"),
    "iptables": out("iptables", "--version"),
    "ip6tables": out("ip6tables", "--version"),
    "nft": out("nft", "--version"),
    "aardvark-dns": out("dpkg-query", "-W", "-f=${{Version}}", "aardvark-dns"),
    "container_start": container_start(),
}}))
PY
mv "$M/bootstrap.json.tmp" "$M/bootstrap.json"
"""


def _bootstrapped(st: dict, run: str) -> None:
    """push-secret and launch act only on a VM whose bootstrap up verified (the record's `bootstrap`)."""
    got = st.get("bootstrap")
    if not isinstance(got, dict) or bootstrap_mismatch(got, CANDIDATE_TOOLS if st.get("registry") else ()):
        raise Refused(f"run {run}'s record holds no verified bootstrap of {vm_name(run)}: "
                      f"`python3 -m bench.vm606 up --run {run} --yes` resumes its bootstrap wait")


#: what a CANDIDATE run's build needs on the VM beyond the base tools (#1656): checked by up's readiness, so a VM that lacks them
#: fails the bring-up at once, not at the build
CANDIDATE_TOOLS = ("podman", "iptables", "ip6tables", "nft", "aardvark-dns")
#: #1690: every package the candidate build's podman needs, EXPLICIT (--no-install-recommends skipped the ones podman and netavark only
#: recommend, and run 34's launch refused: "netavark: nftables error: unable to execute nft"). nftables = the `nft` binary netavark's
#: firewall driver runs; aardvark-dns = container DNS on a custom network; iptables brings ip6tables (the metadata block).
BOOT_APT_PACKAGES = "podman iptables nftables aardvark-dns"
#: the container the bootstrap starts on a throwaway network: the candidate build's probe image, the Dockerfile's first stage
#: (go/snowplow/Dockerfile; tests/test_1690 holds the two equal)
PROBE_IMAGE = "golang:1.25.11-trixie"
PROBE_NETWORK = "vm606-bootstrap-probe"


def bootstrap_mismatch(got: dict, need: tuple[str, ...] = ()) -> list[str]:
    want = {"kubectl": KUBECTL_VERSION, "helm": HELM_VERSION, "gcloud": GCLOUD_APT_VERSION.split("-")[0]}
    bad = [f"{k} {got.get(k)!r}, want {v!r}" for k, v in want.items() if got.get(k) != v]
    if not got.get("gke-gcloud-auth-plugin"):
        bad.append("gke-gcloud-auth-plugin missing")
    bad += [f"{t} missing (a candidate arm's build needs it)" for t in need if not got.get(t)]
    if need:
        cs = got.get("container_start")
        if cs != "ok":
            bad.append("the bootstrap's container start is " + ("not recorded" if not cs else
                       f"{cs!r}") + " (a throwaway container on a netavark network is what the candidate build's probe needs)")
    return bad


def termination_time(now: float, ttl_hours: int) -> str:
    return gcevm.rfc3339(now + ttl_hours * 3600)


def firewall_rules(run: str, expires: str) -> dict[str, dict]:
    """The run's two SSH rules, by name (bench.gcevm.ssh_rules): what up makes and the only rules down deletes.
    #1383 gap 6: each description records the run's expiry (`expires`: the VM's own --termination-time), which
    `reap` (and every up, first) honours once the VM is gone (bench.gcevm.reap_rules)."""
    return gcevm.ssh_rules(vm_name(run), gcevm.rule_description("vm606", OWNER, run, expires))


def rule_names(run: str) -> list[str]:
    """The run's two SSH rules' exact names (firewall_rules)."""
    return sorted(firewall_rules(run, ""))


def create_command(run: str, project: str, zone: str, ttl_hours: int, startup_file: str,
                   terminates_at: str) -> list[str]:
    labels = f"owner={OWNER},run={run},ttl-hours={ttl_hours}"
    return ["compute", "instances", "create", vm_name(run), *_where(project, zone),
            "--machine-type", MACHINE_TYPE,
            "--image-family", IMAGE_FAMILY, "--image-project", IMAGE_PROJECT,
            "--boot-disk-size", f"{BOOT_DISK_GB}GB", "--boot-disk-type", BOOT_DISK_TYPE, "--boot-disk-auto-delete",
            "--service-account", sa_email(project), "--scopes", "cloud-platform",
            "--network", NETWORK, "--tags", vm_name(run),
            "--labels", labels,
            "--metadata", "enable-oslogin=TRUE,block-project-ssh-keys=TRUE",
            "--metadata-from-file", f"startup-script={startup_file}",
            "--termination-time", terminates_at,
            "--instance-termination-action", "DELETE",
            "--shielded-secure-boot", "--shielded-vtpm", "--shielded-integrity-monitoring"]


# ─── as made: every field up's create commands set, read back wherever a resource is trusted ───────
# (#1331 review: a read-back of a hand-picked subset let a disabled deny rule, a VM on the node SA, or
# OS Login switched off, read as "as up made them".) Each table maps a field of gcloud's `describe` to
# the create flags that set it; () is a default up relies on that no flag sets (a rule is enabled, and
# selects by source range and target tag only). tests/test_vm606.py checks that the flags of
# firewall_create_argv and create_command are exactly the tables' flags.
SCOPES = {"cloud-platform": "https://www.googleapis.com/auth/cloud-platform"}
INSTANCE_FIELDS = {
    "name": ("<name>",), "zone": ("--project", "--zone"), "machineType": ("--machine-type",),
    "boot image": ("--image-family", "--image-project"),
    "boot disk": ("--boot-disk-size", "--boot-disk-type", "--boot-disk-auto-delete"),
    "serviceAccounts": ("--service-account", "--scopes"), "network": ("--network",), "tags": ("--tags",),
    "labels": ("--labels",), "metadata": ("--metadata", "--metadata-from-file"),
    "terminationTime": ("--termination-time",), "instanceTerminationAction": ("--instance-termination-action",),
    "shieldedInstanceConfig": ("--shielded-secure-boot", "--shielded-vtpm", "--shielded-integrity-monitoring"),
}


def instance_want(run: str, st: dict) -> dict:
    """The VM as create_command makes it for the run's record, in describe's shape (INSTANCE_FIELDS)."""
    name, project, zone = vm_name(run), st["project"], st["zone"]
    zurl = f"{COMPUTE_API}/projects/{project}/zones/{zone}"
    return {"name": name, "zone": zurl, "machineType": f"{zurl}/machineTypes/{MACHINE_TYPE}",
            "boot image": {"project": IMAGE_PROJECT, "family": IMAGE_FAMILY},
            "boot disk": {"disks": 1, "boot": True, "autoDelete": True, "source": f"{zurl}/disks/{name}",
                          "sizeGb": str(BOOT_DISK_GB), "type": f"{zurl}/diskTypes/{BOOT_DISK_TYPE}"},
            "serviceAccounts": [{"email": "the orchestrator SA", "scopes": [SCOPES["cloud-platform"]]}],
            "network": [{"network": _network_url(project), "accessConfigs": ["ONE_TO_ONE_NAT"]}],
            "tags": [name],
            "labels": {"owner": OWNER, "run": run, "ttl-hours": str(st.get("ttl_hours"))},
            "metadata": {"enable-oslogin": "TRUE", "block-project-ssh-keys": "TRUE",
                         "startup-script": _sha256_text(startup_script())},
            "terminationTime": _utc(st.get("terminates_at")), "instanceTerminationAction": "DELETE",
            "shieldedInstanceConfig": {"enableSecureBoot": True, "enableVtpm": True, "enableIntegrityMonitoring": True}}


def _account(email: str | None, project: str) -> str:
    """A service account by its role, never its address (output passes no email)."""
    if email == sa_email(project):
        return "the orchestrator SA"
    if email == node_sa(project):
        return "the GKE node SA"
    return "another account"


def as_made(run: str, project: str, zone: str, ttl_hours, terminates_at) -> dict:
    """What up creates for the run, field for field (INSTANCE_FIELDS, FIREWALL_FIELDS; the startup script by
    its sha256): `up --yes` writes it to the run's record before it creates anything, and every later
    read-back compares against THAT, never against this checkout's constants (a checkout changed between up
    and down must not make the run's own VM read as drifted)."""
    st = {"project": project, "zone": zone, "ttl_hours": ttl_hours, "terminates_at": terminates_at}
    return {"instance": instance_want(run, st),
            "rules": {fw: firewall_want(fw, rule, project)
                      for fw, rule in firewall_rules(run, terminates_at).items()}}


def reap_expired_rules(project: str, *, dry: bool) -> list[str]:
    """#1383 gap 6: delete every vm606 SSH rule of `project` whose run's recorded expiry has passed and whose VM is
    gone (bench.gcevm.reap_rules: exact names and tag, one fail-closed list, each delete's exit code, each read
    back NotFound). The rules deleted; any rule it could not remove refuses."""
    deleted, problems = gcevm.reap_rules(project, tool="vm606", owner=OWNER, rules_of=firewall_rules, vm_of=vm_name,
                                         now=time.time(), dry=dry)
    if problems:
        raise Refused("expired SSH rules of earlier runs are left: " + "; ".join(problems))
    return deleted


# ─── the candidate arm's private registry (#1656) ───────────────────────────
# A candidate arm's image is built for the run, on its orchestrator VM, into an Artifact Registry repository that lives and dies with
# the run: made by `up` (the operator), deleted and verified absent by `down`, swept by `reap` once expired. IAM is REPOSITORY-level
# only: the orchestrator SA may push to that one repository (artifactregistry.writer, unconditional: a repository takes no IAM condition; the repository's lifetime bounds it), the bench
# clusters' node SA may read it (artifactregistry.reader, likewise); neither holds an Artifact Registry role on the project.

AR_WRITER = "roles/artifactregistry.writer"
AR_READER = "roles/artifactregistry.reader"
_AR_404 = re.compile(r"NOT_FOUND|not found|\b404\b", re.I)


def candidate_declared(env: dict[str, str], label: str) -> bool:
    return bool(env.get(f"CANDIDATE_PRS_{label}") or env.get(f"CANDIDATE_COMMIT_{label}") or env.get(f"CANDIDATE_RECORD_{label}"))


def candidate_labels(env: dict[str, str]) -> list[str]:
    return [x for x in (env.get("RUNS") or "").split() if candidate_declared(env, x)]


def registry_name(run: str) -> str:
    from bench import candidate
    return f"{candidate.REPO_PREFIX}{run}"


def registry_location(zone: str) -> str:
    """The run's registry is in the bench cluster's region: its pulls cost no egress."""
    return gke.region_of(zone)


def registry_path(project: str, run: str, zone: str) -> str:
    """<location>-docker.pkg.dev/<project>/snowplow-bench-<run>: where the build pushes (CANDIDATE_REGISTRY)."""
    return f"{registry_location(zone)}-docker.pkg.dev/{project}/{registry_name(run)}"


def _registry_where(project: str, zone: str) -> list[str]:
    return ["--project", project, "--location", registry_location(zone)]


def registry_labels(run: str, ttl_hours: int, terminates_at: str) -> str:
    import datetime
    epoch = int(datetime.datetime.fromisoformat(terminates_at.replace("Z", "+00:00")).timestamp())
    return f"owner={OWNER},run={run},ttl-hours={ttl_hours},expires-at={epoch}"


def registry_cleanup_policies(ttl_hours: int) -> list[dict]:
    """The repository's cleanup policy: delete versions older than the run's lifetime. A backstop only: Artifact Registry evaluates
    cleanup policies on its own schedule (about daily), it deletes image versions and never the repository, and the repository
    itself goes at down, reap or the next up. #1676: `repositories create` has NO cleanup flag (SDK 561.0.0: run 34's up refused
    "unrecognized arguments: --cleanup-policies"); the policy is set by its own command, `set-cleanup-policies`, right after the
    create, and read back (registry_policy_off) before up goes on.
    The file is what the SDK's `--policy` parser takes (googlecloudsdk/command_lib/artifacts/cleanup_policy_util.py:29-109
    ParseCleanupPolicy): a JSON LIST of dicts (:48-51), each with `name` (:59-63), `action` a dict whose `type` is read (:68-81) and
    which goes into the API's enum field BY NAME: the enum's names are DELETE and KEEP (artifactregistry_v1_messages.py:1490-1496), so
    the type is written "DELETE", the enum's own name. (The client sends what the file says: a reviewer's run of the real gcloud against a
    loopback stub showed the request body carries "Delete" as written. The drop of an unknown name is apitools' DECODE of a RESPONSE,
    lib/third_party/apitools/base/py/encoding_helper.py:332-341, not an encode of the request: DELETE is the canonical spelling, not a
    workaround for a client-side drop.); and exactly one of `condition` / `mostRecentVersions` (:82-102), the condition's
    olderThan parsed as a duration (:88-91, "54000s" is read, and sent as "54000.0s")."""
    # tagState ANY, explicitly (#1678): the live API stored a tagState the file did not name (run 34, attempt 3, 19:36Z); the intent is
    # EVERY version older than the run's lifetime, tagged or not. TagStateValueValuesEnum: TAG_STATE_UNSPECIFIED, TAGGED, UNTAGGED, ANY
    # ("Applies to all versions"): artifactregistry_v1_messages.py:1508-1544. Every other CleanupPolicyCondition field is a string or a
    # repeated string with no enum default (moreStaleThan, newerThan, packageNamePrefixes, tagPrefixes, versionNamePrefixes), so tagState is
    # the only one a server can fill in.
    return [{"name": CLEANUP_POLICY_NAME, "action": {"type": "DELETE"},
             "condition": {"tagState": "ANY", "olderThan": f"{ttl_hours * 3600}s"}}]


CLEANUP_POLICY_NAME = "delete-after-the-run"


def registry_set_policy_argv(name: str, project: str, zone: str, policy_file: str) -> list[str]:
    """`gcloud artifacts repositories set-cleanup-policies REPOSITORY --project P --location L --policy FILE --no-dry-run` (SDK
    561.0.0 synopsis: `(REPOSITORY : --location=LOCATION) (--dry-run --policy=POLICY)`: at least one of --dry-run / --policy;
    --no-dry-run, the negation of the boolean --dry-run, keeps the policy ENFORCED rather than only logged)."""
    return ["artifacts", "repositories", "set-cleanup-policies", name, *_registry_where(project, zone),
            "--policy", policy_file, "--no-dry-run"]


def registry_list_policies_argv(name: str, project: str, zone: str) -> list[str]:
    return ["artifacts", "repositories", "list-cleanup-policies", name, *_registry_where(project, zone), "--format", "json"]


def _policy_rows(got) -> list[dict] | None:
    """The cleanup policies exactly as `gcloud artifacts repositories list-cleanup-policies --format json` prints them, or None
    when the answer is not that shape. From the SDK 561.0.0 source (~/google-cloud-sdk/lib):
      surface/artifacts/repositories/list_cleanup_policies.yaml:30-36: `output: format: json`, through
      googlecloudsdk/command_lib/artifacts/cleanup_policy_util.py:118-132 RepositoryToCleanupPoliciesResponse: [] when the repository
      has none (:124-125); else the API's cleanupPolicies map as a LIST sorted by id (:127), each policy a dict with `name` = its id
      (:129), no `id` (:130), `action` = {"type": <the API enum name, DELETE or KEEP>} (:131, generated_clients/apis/artifactregistry/
      v1/artifactregistry_v1_messages.py:1490-1496), and the API's own fields in camelCase (`condition`: {"olderThan": "<N>s"}
      as a proto Duration JSON string; `mostRecentVersions`).
    Anything else (a map, a bare string, a policy with another key set) is not this shape: None."""
    if not isinstance(got, list):
        return None
    rows = []
    for r in got:
        if not (isinstance(r, dict) and isinstance(r.get("name"), str) and isinstance(r.get("action"), dict)
                and isinstance(r["action"].get("type"), str) and "id" not in r):
            return None
        cond = r.get("condition")
        if isinstance(cond, dict):
            cond = dict(cond)
            old = cond.get("olderThan")
            m = re.fullmatch(r"(\d+(?:\.\d+)?)s", old) if isinstance(old, str) else None
            if m:        # a proto Duration string: "54000s" and "54000.0s" are one duration, spelled canonically
                sec = float(m.group(1))
                cond["olderThan"] = (str(int(sec)) if sec == int(sec) else str(sec)) + "s"
        rows.append({"name": r["name"], "action": r["action"]["type"], "condition": cond,
                     "other": sorted(set(r) - {"name", "action", "condition"})})
    return rows


def registry_policy_off(run: str, project: str, zone: str, ttl_hours: int) -> list[str]:
    """What differs between the repository's cleanup policies and what up wrote (exactly one: CLEANUP_POLICY_NAME, action DELETE,
    olderThan the run's lifetime in seconds). Read through `list-cleanup-policies`; a read that fails or answers no list is a
    difference too (never an unread policy taken as set). Empty when it is as written."""
    name = registry_name(run)
    rc, out, err = gcloud(registry_list_policies_argv(name, project, zone), quiet=True)
    if rc != 0:
        return [f"its cleanup policies could not be read (rc={rc}; {gcevm.gcloud_cause(err)})"]
    try:
        got = json.loads(out)
    except ValueError:
        got = None
    # the command also says on stderr whether the policies are enforced (cleanup_policy_util.py:120-123: "Dry run is enabled." /
    # "Dry run is disabled."); `--no-dry-run` must have taken: a policy that is only logged deletes nothing
    if "Dry run is disabled." not in (err or ""):
        return ["its cleanup policies are not enforced: list-cleanup-policies did not say \"Dry run is disabled.\" (dry run is on, or "
                "the answer is unreadable)"]
    rows = _policy_rows(got)
    if rows is None:
        return [f"its cleanup policies are not the list `list-cleanup-policies --format json` prints (name, action.type, condition): "
                f"{json.dumps(got)[:300]}"]
    want = {"name": CLEANUP_POLICY_NAME, "action": "DELETE",
            "condition": {"olderThan": f"{ttl_hours * 3600}s", "tagState": "ANY"}, "other": []}
    if rows != [want]:
        # the whole policy, every condition key AND value, so a mismatch is diagnosable from the log alone (#1678)
        return [f"its cleanup policies are {json.dumps(rows, sort_keys=True)}, not exactly {json.dumps([want], sort_keys=True)}"]
    return []


def registry_doc(run: str, project: str, zone: str) -> dict | None:
    """The run's repository as Artifact Registry describes it, or None when it answers NotFound; any other failure refuses."""
    rc, out, err = gcloud(["artifacts", "repositories", "describe", registry_name(run), *_registry_where(project, zone),
                           "--format", "json"], quiet=True)
    if rc != 0:
        if _AR_404.search(err or ""):
            return None
        raise Refused(f"the registry {registry_name(run)} could not be read (rc={rc}; {gcevm.gcloud_cause(err)}): refusing")
    try:
        got = json.loads(out)
    except ValueError:
        got = None
    if not isinstance(got, dict):
        raise Refused(f"the registry {registry_name(run)} answered no JSON object: refusing")
    return got


def registry_drift(run: str, doc: dict, project: str, zone: str) -> list[str]:
    """What differs between the repository and what up makes: Docker format, this project and region, the run's owner and
    run labels. Empty when it is as made."""
    want = f"projects/{project}/locations/{registry_location(zone)}/repositories/{registry_name(run)}"
    labels = doc.get("labels") or {}
    off = []
    if doc.get("name") != want:
        off.append(f"its name is {doc.get('name')!r}, not {want!r}")
    if doc.get("format") != "DOCKER":
        off.append(f"its format is {doc.get('format')!r}, not DOCKER")
    for k, v in (("owner", OWNER), ("run", run)):
        if labels.get(k) != v:
            off.append(f"its label {k} is {labels.get(k)!r}, not {v!r}")
    return off


def registry_members(project: str) -> list[tuple[str, str]]:
    """(member, role) of the run's two repository bindings: the orchestrator SA pushes, the node SA reads."""
    return [(f"serviceAccount:{sa_email(project)}", AR_WRITER), (f"serviceAccount:{node_sa(project)}", AR_READER)]


def registry_policy(run: str, project: str, zone: str) -> dict:
    rc, out, err = gcloud(["artifacts", "repositories", "get-iam-policy", registry_name(run), *_registry_where(project, zone),
                           "--format", "json"], quiet=True)
    try:
        got = json.loads(out) if rc == 0 else None
    except ValueError:
        got = None
    if not isinstance(got, dict):
        raise Refused(f"the IAM policy of the registry {registry_name(run)} could not be read (rc={rc}; "
                      f"{gcevm.gcloud_cause(err)})")
    return got


#: Artifact Registry repositories take NO IAM condition (run 34 probe, 2026-11-30 20:30Z: `repositories add-iam-policy-binding ...
#: --condition-from-file` answered "INVALID_ARGUMENT: Can't set conditional policy on this resource"). The repository-level bindings are
#: therefore unconditional; their lifetime is the per-run repository's, which `down` deletes and `reap_registries` sweeps by its
#: expires-at label (a repository goes, its bindings go with it). The project, SA and bucket bindings keep their condition (they
#: take one: made live).
REGISTRY_BINDINGS_UNCONDITIONAL = True


def registry_bindings_off(run: str, project: str, zone: str) -> list[str]:
    """What differs between the repository's IAM policy and EXACTLY the run's two bindings, each UNCONDITIONAL (a repository takes no
    condition: REGISTRY_BINDINGS_UNCONDITIONAL)."""
    held = sorted((m, b.get("role"), bool(b.get("condition"))) for b in registry_policy(run, project, zone).get("bindings") or []
                  for m in b.get("members") or [])
    want = sorted((m, role, False) for m, role in registry_members(project))
    return ([f"{r} for {m} is not held" for m, r, c in want if (m, r, c) not in held]
            + [f"{r} for {m} is held {'under a condition' if c else 'unconditionally'}, which up does not grant" for m, r, c in held
               if (m, r, c) not in want])


def registry_preflight(run: str, project: str, zone: str) -> None:
    """Before anything is made: the Artifact Registry API is enabled and no repository of the run's name exists."""
    from bench import candidate  # noqa: F401  (REPO_PREFIX via registry_name)
    try:
        on = gcp_apis.enabled(project, lambda argv: gcloud(argv[1:], quiet=True, env=gke.COMPUTE_LIST_ENV))
    except gcp_apis.Refused as e:
        raise Refused(str(e)) from None
    if gcp_apis.CANDIDATE_API not in on:
        raise Refused(f"{gcp_apis.CANDIDATE_API} is not enabled in {project}: a candidate arm's image is built into a private "
                      f"Artifact Registry repository, which needs it (gcloud services enable {gcp_apis.CANDIDATE_API} "
                      f"--project {project}). Nothing was created")
    if registry_doc(run, project, zone) is not None:
        raise Refused(f"the registry {registry_name(run)} already exists in {project}: `down --run {run}` removes it; a new "
                      f"launch takes a new --run")


def make_registry(run: str, project: str, zone: str, ttl_hours: int, terminates_at: str, *, dry: bool) -> list[str]:
    """Create the run's repository, set its cleanup policy, add its two repository-level bindings (UNCONDITIONAL: a repository takes no
    IAM condition), then read all of it back. ANY failure after the create deletes the repository again (verified absent) before up
    refuses: no leak (#1679: run 34's probe refused at the binding and left the repository). The lines."""
    name = registry_name(run)
    policy = _cond_file(run, registry_cleanup_policies(ttl_hours), "cleanup")
    rc, _o, err = gcloud(["artifacts", "repositories", "create", name, "--repository-format", "docker",
                          *_registry_where(project, zone), "--labels", registry_labels(run, ttl_hours, terminates_at),
                          "--description", f"vm606: candidate arm image of run {run} (owner={OWNER}); deleted by down"], dry=dry)
    if rc != 0:
        raise Refused(f"the registry {name} could not be created (rc={rc}; {gcevm.gcloud_cause(err)}); {down_hint(run)}")

    def refuse(why: str):
        gone = ""
        try:
            gone = delete_registry(run, project, zone, dry=dry)
        except Refused as e:
            gone = f"and it could NOT be deleted again ({e})"
        raise Refused(f"the registry {name} was created but {why}: refusing up; {gone}; {down_hint(run)}")

    # #1676: the cleanup policy is its own command; when it cannot be set or does not read back as written, the repository just made
    # is deleted again (no leak) and up refuses
    rc, _o, err = gcloud(registry_set_policy_argv(name, project, zone, policy), dry=dry)
    if rc != 0:
        refuse(f"its cleanup policy could not be set (rc={rc}; {gcevm.gcloud_cause(err)})")
    if not dry:
        off = registry_policy_off(run, project, zone, ttl_hours)
        if off:
            refuse("; ".join(off))
    for member, role in registry_members(project):
        rc, _o, err = gcloud(["artifacts", "repositories", "add-iam-policy-binding", name, *_registry_where(project, zone),
                              "--member", member, "--role", role], dry=dry)
        if rc != 0:
            refuse(f"granting {role} to {member} failed (rc={rc}; {gcevm.gcloud_cause(err)})")
    if dry:
        return [f"DRY: would set and read back the registry {name}'s cleanup policy, then read the registry and its policy back: Docker "
                f"format, the run's labels, exactly the 2 unconditional repository-level bindings "
                f"({', '.join(f'{r} for {m}' for m, r in registry_members(project))})"]
    try:
        doc = registry_doc(run, project, zone)
    except Refused as e:
        refuse(f"it could not be read back ({e})")
    if doc is None:
        raise Refused(f"the registry {name} answers NotFound after its create; {down_hint(run)}")
    off = (registry_drift(run, doc, project, zone) + registry_policy_off(run, project, zone, ttl_hours)
           + registry_bindings_off(run, project, zone))
    if off:
        refuse(f"it is not as up makes it: {'; '.join(off)}")
    return [f"registry {registry_path(project, run, zone)} made and read back: Docker, labelled, its cleanup policy "
            f"({CLEANUP_POLICY_NAME}, {ttl_hours * 3600}s) set separately and read back, 2 UNCONDITIONAL repository-level bindings "
            f"(the orchestrator SA pushes, the node SA reads; a repository takes no IAM condition; the repository's lifetime bounds "
            f"them: down deletes it, reap sweeps it by its expires-at label)"]


def delete_registry(run: str, project: str, zone: str, *, dry: bool) -> str:
    """Delete the run's repository (its images and bindings go with it) and verify it absent, by describe and by the region's
    list. A repository left behind refuses (a leaked registry is a finding). Returns the line to say."""
    name = registry_name(run)
    doc = registry_doc(run, project, zone)
    if doc is None:
        return f"registry {name}: none (never made, or already gone)"
    rc, _o, err = gcloud(["artifacts", "repositories", "delete", name, *_registry_where(project, zone), "--quiet"], dry=dry)
    if rc != 0:
        raise Refused(f"the registry {name} could not be deleted (rc={rc}; {gcevm.gcloud_cause(err)})")
    if dry:
        return f"DRY: would delete the registry {name} and verify it absent"
    if registry_doc(run, project, zone) is not None:
        raise Refused(f"the registry {name} still answers after its delete: delete it by hand (gcloud artifacts repositories "
                      f"delete {name} --project {project} --location {registry_location(zone)})")
    left = [r for r in registry_list(project, zone) if r["id"] == name]
    if left:
        raise Refused(f"the registry {name} is still listed in {registry_location(zone)} after its delete")
    return f"registry {name} deleted and verified absent"


def registry_list(project: str, zone: str) -> list[dict]:
    """Every bench repository of the region, unfiltered (a fake or a mis-parsed filter cannot read as empty): id, labels."""
    from bench import candidate
    rc, out, err = gcloud(["artifacts", "repositories", "list", *_registry_where(project, zone), "--format", "json"],
                          quiet=True, env=gke.COMPUTE_LIST_ENV)
    try:
        got = json.loads(out) if rc == 0 else None
    except ValueError:
        got = None
    if not isinstance(got, list):      # never a failed "[]"
        raise Refused(f"the region's Artifact Registry repositories could not be listed (rc={rc}; {gcevm.gcloud_cause(err)}): refusing")
    out = []
    for r in got:
        rid = str(r.get("name", "")).rsplit("/", 1)[-1]
        if rid.startswith(candidate.REPO_PREFIX):
            out.append({"id": rid, "labels": r.get("labels") or {}})
    return out


def reap_registries(project: str, zone: str, *, now: float, dry: bool) -> list[str]:
    """Delete every bench registry of the region whose recorded expiry (label expires-at) has passed and that vm606 owns (label
    owner): a run that ended at its TTL, never `down`, leaves none behind. A repository without a readable expiry is said,
    never deleted. Returns the lines."""
    lines = []
    for r in registry_list(project, zone):
        lab = r["labels"]
        if lab.get("owner") != OWNER:
            lines.append(f"registry {r['id']}: not vm606's (owner {lab.get('owner')!r}): left alone")
            continue
        exp = lab.get("expires-at", "")
        if not exp.isdigit():
            lines.append(f"registry {r['id']}: LEFT: no readable expiry (expires-at {exp!r}); `down --run {lab.get('run')}` removes it")
            continue
        if int(exp) > now:
            lines.append(f"registry {r['id']}: in use until its expiry {gcevm.rfc3339(int(exp))}")
            continue
        rc, _o, err = gcloud(["artifacts", "repositories", "delete", r["id"], *_registry_where(project, zone), "--quiet"], dry=dry)
        if rc != 0:
            raise Refused(f"the expired registry {r['id']} could not be deleted (rc={rc}; {gcevm.gcloud_cause(err)})")
        lines.append(f"registry {r['id']}: expired {gcevm.rfc3339(int(exp))}, " + ("would be deleted" if dry else "deleted"))
    if not dry:
        still = [r["id"] for r in registry_list(project, zone) if r["labels"].get("owner") == OWNER
                 and r["labels"].get("expires-at", "").isdigit() and int(r["labels"]["expires-at"]) <= now]
        if still:
            raise Refused(f"expired registries are left: {', '.join(still)}")
    return lines


def cmd_reap(a) -> int:
    reap_expired_rules(a.project, dry=not a.yes)
    for ln in reap_registries(a.project, DEFAULT_ZONE, now=time.time(), dry=not a.yes):
        _say(ln)
    return 0


def _made(st: dict, run: str) -> dict:
    made = st.get("made")
    if not isinstance(made, dict) or not isinstance(made.get("instance"), dict) \
            or set(made.get("rules") or {}) != set(rule_names(run)):
        raise Refused(f"run {run}'s record holds no as-made of what up created ({state_dir(run) / 'state.json'}): "
                      f"its resources cannot be read back")
    return made


def instance_view(inst: dict, disk: dict | None, image: dict | None, project: str) -> dict:
    """bench.gcevm.instance_view with vm606's labels (owner, run, ttl-hours) and its accounts named by role."""
    return gcevm.instance_view(inst, disk, image, label_keys=("owner", "run", "ttl-hours"),
                               account=lambda e: _account(e, project))


def instance_as_made(run: str, st: dict, inst: dict) -> list[str]:
    """What of the run's VM differs from what up made (its boot disk and its image read too); empty when none."""
    project, zone = st["project"], st["zone"]
    disk, image = gcevm.boot_disk_and_image(inst, project, zone)
    return _diff(f"instance {vm_name(run)}", instance_view(inst, disk, image, project),
                 _made(st, run)["instance"])


def rule_as_made(run: str, st: dict, fw: str, r: dict) -> list[str]:
    return _diff(f"firewall rule {fw}", firewall_view(r), _made(st, run)["rules"][fw])


def _trusted(run: str, st: dict, inst: dict) -> dict:
    """The run's instance, vm606's (_owned) and every field as up made it: anything else refuses."""
    _owned(inst, run)
    off = instance_as_made(run, st, inst)
    if off:
        raise Refused(f"{vm_name(run)} is not as up made it: {'; '.join(off)}: refusing; nothing was changed")
    return inst


VM_FOOTPRINT = (("INSTANCES", 1, "the VM", ""),
                ("E2_CPUS", VM_VCPUS, f"its {MACHINE_TYPE}", ""),
                ("SSD_TOTAL_GB", BOOT_DISK_GB, f"its {BOOT_DISK_TYPE} boot disk", " GB"),
                ("IN_USE_ADDRESSES", 1, "its ephemeral external IP", ""))


def vm_footprint(run: str) -> tuple:
    """The VM's own footprint: VM_FOOTPRINT and the project's FIREWALLS its SSH rules take (#1361). The run's
    clusters' rules are its own pre-check's (bench.gke RUN_QUOTAS FIREWALLS, run on this VM, when this VM's rules
    are already in the project's usage)."""
    return (*VM_FOOTPRINT, gcevm.ssh_rules_footprint(rule_names(run)))


def vm_quota_check(project: str, zone: str, run: str) -> tuple[list[str], list[str]]:
    """The VM's own footprint against the quotas of its region and of the project (bench.gcevm.quota_check)."""
    return gcevm.quota_check(project, zone, vm_footprint(run))


def _project_ready(project: str) -> None:
    """Every Google API the run calls enabled (bench.gcp_apis, run 26g: IAP among them, the VM is reached
    through it only), the orchestrator SA there, and the bench clusters' node SA with exactly the grants node-sa
    makes (run 26h)."""
    try:
        for line in gcp_apis.check(project, run=lambda argv: gcloud(argv[1:], quiet=True, env=gke.COMPUTE_LIST_ENV)):
            _say(line)
    except gcp_apis.Refused as e:
        raise Refused(str(e)) from None
    rc, out, err = gcloud(["iam", "service-accounts", "describe", sa_email(project), "--project", project,
                           "--format", "value(email)"], quiet=True)
    if rc != 0 or out.strip() != sa_email(project):
        raise Refused(f"the orchestrator SA {sa_email(project)} could not be read (rc={rc}; {gcevm.gcloud_cause(err)}): "
                      f"create it (plan-iam prints the command)")
    # run 26h: up grants the orchestrator actAs ON the bench clusters' node SA, which gke-up creates every cluster
    # with, and gke-up's TTL proof fails (after the clusters are paid for) unless its grants are exactly node-sa's:
    # any difference (the SA missing or disabled, the role missing, deleted or with other permissions, a binding
    # missing, more, or under another condition) refuses here, before anything is made
    off = node_sa_drift(project)
    if off:
        raise Refused(f"the bench clusters' node SA is not as node-sa makes it: {'; '.join(off)}. Nothing was created. "
                      f"`python3 -m bench.vm606 node-sa --yes` makes what is missing (plan-iam prints it all); a grant "
                      f"it does not make, or a disabled SA, a human removes or fixes by hand")


def resumable(st: dict, run: str) -> bool:
    """up stopped in its bootstrap wait: its record says the VM was created, and nothing after (no verified
    bootstrap, no secret, no launch, no down)."""
    return bool(st.get("vm") == vm_name(run) and st.get("instance_created_at") and not st.get("bootstrap")
                and not any(st.get(k) for k in ("secret_pushed_at", "launched_at", "deleted_at")))


def made_by_up(run: str, st: dict, roles: list[str]) -> list[str]:
    """Everything up makes for `run`, read back against its record: the instance (named, labelled, tagged, its
    termination time and action, the only one claiming the run in any zone), both SSH rules exactly as made,
    exactly the run's conditional bindings, and no unconditional one. What differs; empty when all is."""
    name, project, zone = vm_name(run), st["project"], st["zone"]
    off = []
    inst = _instance(name, project, zone)
    if inst is None:
        off.append(f"instance {name} answers NotFound in {zone}")
    else:
        _owned(inst, run)
        off += instance_as_made(run, st, inst)
    others = [i for i in _instances_of(run, project) if not (i.get("name") == name and _zone_of(i) == zone)]
    if others:
        off.append(f"{_named(others)} claim(s) run {run} too")
    rules = {r.get("name"): r for r in _rule_docs(run, project)}
    for fw in rule_names(run):
        if fw not in rules:
            off.append(f"firewall rule {fw} answers NotFound")
        else:
            off += rule_as_made(run, st, fw, rules[fw])
    off += grants_as_made(run, project, roles, st["terminates_at"])
    off += [f"{sa_email(project)} holds {b} unconditionally" for b in unconditional_bindings(project)]
    return off


def resume_up(run: str, st: dict, a, roles: list[str]) -> int:
    """up again on a run whose up stopped in its bootstrap wait: its project, zone and TTL are the record's (a
    flag that differs refuses); everything up made is read back against the record; then the wait resumes."""
    name = vm_name(run)
    for flag, got, rec in (("--project", a.project, st.get("project")), ("--zone", a.zone, st.get("zone")),
                           ("--ttl-hours", a.ttl_hours, st.get("ttl_hours"))):
        if got is not None and got != rec:
            raise Refused(f"{flag} {got} is not run {run}'s recorded {rec}: a resumed up is the recorded one")
    _st, project, zone = _recorded(run)
    _parents(project, zone, st)
    _project_ready(project)
    off = made_by_up(run, st, roles)
    if off:
        raise Refused(f"run {run}'s up stopped before its bootstrap was verified, and not everything is as up made "
                      f"it: {'; '.join(off)}. Nothing was changed; {down_hint(run)}, and a new launch takes a new "
                      f"--run")
    _say(f"run {run}: {name} ({zone}), its 2 SSH rules and its {len(grant_targets(project, roles))} "
         f"conditional bindings read back as up made them; resuming the bootstrap wait")
    if not a.yes:
        _say(f"DRY: would wait for {BOOTSTRAP_MARKER} on {name}; nothing was changed")
        return 0
    a.project, a.zone = project, zone
    wait_for_bootstrap(run, a)
    return 0


def cmd_up(a) -> int:
    run = check_run(a.run)
    name = vm_name(run)
    st = _state(run)
    if not resumable(st, run):
        if a.ttl_hours is None:
            raise Refused("--ttl-hours: required for a new run")
        if not 1 <= a.ttl_hours <= MAX_TTL_HOURS:
            raise Refused(f"--ttl-hours {a.ttl_hours}: 1 to {MAX_TTL_HOURS} (the run's own TTL + the hours fetch may "
                          f"wait)")
    found = scan(BENCH_DIR)
    if found["uncovered"]:
        raise Refused("the code makes GCP calls plan-iam does not cover: " + "; ".join(found["uncovered"]))
    roles = list(plan(found))
    check_storage_roles(roles)
    # #1395: what the launch will install, checked on the laptop before anything is made or resumed
    env = read_env_file(a.env_file)
    for line in chart_check(env, launch_shape(env, a.single)[1],
                            registry=registry_path(a.project or DEFAULT_PROJECT, run, a.zone or DEFAULT_ZONE)):
        _say(line)
    if resumable(st, run):
        return resume_up(run, st, a, roles)
    a.project, a.zone = a.project or DEFAULT_PROJECT, a.zone or DEFAULT_ZONE
    number = _parents(a.project, a.zone)            # an unknown project or zone refuses before anything
    _project_ready(a.project)
    # #1383 gap 6: first the SSH rules of earlier runs whose recorded expiry has passed (a run that ended at its
    # TTL, never `down`), each verified gone; one that cannot be removed refuses this up
    reap_expired_rules(a.project, dry=not a.yes)
    for ln in reap_registries(a.project, a.zone, now=time.time(), dry=not a.yes):   # #1656: an earlier run's expired registry
        _say(ln)
    used = run_in_use(run, a.project)
    if used:
        raise Refused(f"run {run} is in use: {'; '.join(used)}. `down --run {run}` removes what vm606 made; a new "
                      f"launch takes a new --run")
    held = unconditional_bindings(a.project)
    if held:
        raise Refused(f"{sa_email(a.project)} holds unconditional binding(s): {'; '.join(held)}. Between runs it holds "
                      f"nothing (access expires with each run): remove them first")
    fits, refusals = vm_quota_check(a.project, a.zone, run)
    for msg in fits:
        _say(msg)
    if refusals:
        raise Refused(f"the VM does not fit {gke.region_of(a.zone)}'s or {a.project}'s quotas: " + "; ".join(refusals))
    cand = candidate_labels(env)
    if cand:       # #1656: before anything is made
        registry_preflight(run, a.project, a.zone)
    d = state_dir(run)
    d.mkdir(parents=True, exist_ok=True)
    sf = d / "startup.sh"
    sf.write_text(startup_script())
    terminates_at = termination_time(time.time(), a.ttl_hours)
    if a.yes:
        _save_state(run, made=as_made(run, a.project, a.zone, a.ttl_hours, terminates_at))
        _save_state(run, vm=name, project=a.project, zone=a.zone, ttl_hours=a.ttl_hours, terminates_at=terminates_at,
                    node_sa=node_sa(a.project), project_number=number, created_at=time.time())
    # 0. #1390: the evidence bucket every arm is copied to, created when absent and read back, every property
    # verified, after every refusal above (nothing is created for a refused up) and before any grant names it
    _say(ensure_bucket(a.project, run, dry=not a.yes))
    # 1. the grants, expiring with the VM, before the VM exists
    grant(run, a.project, roles, terminates_at, dry=not a.yes)
    # 1b. #1656: a candidate arm's private registry, its two repository-level bindings (unconditional: #1679)
    if cand:
        if a.yes:
            _save_state(run, registry=registry_path(a.project, run, a.zone), registry_arms=cand)
        for ln in make_registry(run, a.project, a.zone, a.ttl_hours, terminates_at, dry=not a.yes):
            _say(ln)
    # 2. SSH through IAP only, before the VM exists
    for fw, rule in firewall_rules(run, terminates_at).items():
        rc, _out, err = gcevm.create(firewall_create_argv(fw, rule, a.project), dry=not a.yes, poll_s=a.poll_s,
                                    what=f"firewall rule {fw}", hint=down_hint(run))
        if rc != 0:
            raise Refused(f"firewall rule {fw} could not be created (rc={rc}; {gcevm.gcloud_cause(err)}); {down_hint(run)}")
    if a.yes:
        made = {r.get("name") for r in _run_rules(run, a.project, _state(run))}   # each as made, or it refuses
        if made != set(rule_names(run)):
            raise Refused(f"firewall rule(s) {sorted(set(rule_names(run)) - made)} answer NotFound after their "
                          f"create; {down_hint(run)}")
    # 3. the VM
    rc, _out, err = gcevm.create(create_command(run, a.project, a.zone, a.ttl_hours, str(sf), terminates_at),
                                dry=not a.yes, poll_s=a.poll_s, what=f"instance {name}", hint=down_hint(run))
    if not a.yes:
        _say(f"DRY: would wait for {BOOTSTRAP_MARKER} on {name} (kubectl {KUBECTL_VERSION}, helm {HELM_VERSION}, "
             f"gcloud {GCLOUD_APT_VERSION.split('-')[0]}); nothing was created")
        return 0
    if rc != 0:
        raise Refused(f"instances create failed (rc={rc}; {gcevm.gcloud_cause(err)}); {down_hint(run)}")
    _save_state(run, instance_created_at=time.time())
    inst = _instance(name, a.project, a.zone)
    if inst is None:
        raise Refused(f"{name} answers NotFound in {a.zone} after its create; {down_hint(run)}")
    try:
        _trusted(run, _state(run), inst)
    except Refused as e:
        raise Refused(f"{e}; {down_hint(run)}") from None
    _say(f"{name} created; it deletes itself (and its disk) at {terminates_at}, when its grants expire")
    wait_for_bootstrap(run, a)
    return 0


def resume_hint(run: str) -> str:
    return (f"`python3 -m bench.vm606 up --run {run} --yes` resumes this wait (it reads back everything up made "
            f"first), or {down_hint(run)}")


def wait_for_bootstrap(run: str, a) -> None:
    """SSH until the marker answers (bench.gcevm.wait_for_marker: each failure read, one waiting cannot fix
    stops at once, a booting VM's waited out until --ssh-ready-timeout-s); then its tools are checked."""
    name = vm_name(run)
    script = remote(run, f'cat {shlex.quote(BOOTSTRAP_MARKER)} 2>/dev/null || true\n', in_dir=False)
    got = gcevm.wait_for_marker(name, a.project, a.zone, script, ready_timeout_s=a.ssh_ready_timeout_s,
                                timeout_s=a.bootstrap_timeout_s, poll_s=a.poll_s, hint=resume_hint(run),
                                marker_path=BOOTSTRAP_MARKER, attempt_s=SSH_ATTEMPT_S)
    bad = bootstrap_mismatch(got, CANDIDATE_TOOLS if _state(run).get("registry") else ())
    if bad:
        raise Refused(f"{name}'s tools are not the laptop's: {'; '.join(bad)}; {down_hint(run)}")
    _save_state(run, bootstrap=got)
    _say(f"{name} bootstrapped: " + ", ".join(f"{k} {v}" for k, v in sorted(got.items())))


# ─── push-secret ────────────────────────────────────────────────────────────

def _local_secret(path: str) -> None:
    """Presence, a regular file, mode 0600: from its inode only, never its bytes."""
    try:
        st = os.stat(path)
    except FileNotFoundError:
        raise Refused(f"{path} does not exist") from None
    if not stat.S_ISREG(st.st_mode):
        raise Refused(f"{path} is not a regular file")
    if stat.S_IMODE(st.st_mode) != 0o600:
        raise Refused(f"{path} has mode {stat.S_IMODE(st.st_mode):04o}, not 0600")


_MODE_PY = ("python3 -c 'import os,stat,sys; p=sys.argv[1]; "
            "print(oct(stat.S_IMODE(os.stat(p).st_mode))[2:] if os.path.isfile(p) else \"absent\")'")


def remote_ghcr(run: str) -> str:
    return f"{vm_dir(run)}/home/{GHCR_FILE_REL}"


def cmd_push_secret(a) -> int:
    run = check_run(a.run)
    name = vm_name(run)
    st, project, zone = _recorded(run)
    _bootstrapped(st, run)
    local = os.path.expanduser("~/" + GHCR_FILE_REL)
    _local_secret(local)
    _say(f"local {local}: present, mode 0600")
    gdir = os.path.dirname(GHCR_FILE_REL)
    prep = remote(run, f"""\
test -s {shlex.quote(BOOTSTRAP_MARKER)} || refuse "the VM's bootstrap has not finished"
umask 077
mkdir -p "$R/home/{gdir}"
chmod 700 "$R" "$R/home" "$R/home/.config" "$R/home/{gdir}"
rm -f "$R/home/{GHCR_FILE_REL}"
""", in_dir=False)
    verify = remote(run, f"""\
chmod 600 "$R/home/{GHCR_FILE_REL}"
echo "VM606_MODE=$({_MODE_PY} "$R/home/{GHCR_FILE_REL}")"
echo "VM606_DIR_MODE=$(python3 -c 'import os,stat,sys; print(oct(stat.S_IMODE(os.stat(sys.argv[1]).st_mode))[2:])' "$R/home/{gdir}")"
""")
    if not a.yes:
        _say(f"DRY: on {name}: mkdir -m 700 {vm_dir(run)}/home/{gdir}")
        scp(local, f"{name}:{remote_ghcr(run)}", project, zone, dry=True)
        _say(f"DRY: on {name}: chmod 600 {remote_ghcr(run)}; check presence and mode; nothing was copied")
        return 0
    _parents(project, zone, st)
    _trusted(run, st, _present(name, project, zone))
    rc, out, err = ssh(name, project, zone, prep, timeout=300)
    if rc != 0:
        raise _failed("preparing the token's directory on the VM", rc, out, err)
    rc, out, err = scp(local, f"{name}:{remote_ghcr(run)}", project, zone)
    if rc != 0:
        raise Refused(f"scp of the token file failed (rc={rc}; {error_summary(err)})")
    rc, out, err = ssh(name, project, zone, verify, timeout=300)
    mode, dmode = _marker(out, "VM606_MODE"), _marker(out, "VM606_DIR_MODE")
    if rc != 0 or mode != "600" or dmode != "700":
        raise Refused(f"the token file on {name} is {mode or 'unreadable'} in a directory of mode {dmode or '?'} "
                      f"(want present, 600, in 700; rc={rc})")
    _local_secret(local)
    _save_state(run, secret_pushed_at=time.time())
    _say(f"{name}:{remote_ghcr(run)}: present, mode 0600 (directory 0700)")
    return 0


# ─── launch ─────────────────────────────────────────────────────────────────

LAPTOP_ONLY = re.compile(r"^(OUT_[A-Z][A-Z0-9]*|PAIR_OUT|BENCH_RUNS_DIR|BENCH_EVIDENCE_DIR|XDG_DATA_HOME|HOME|PATH|"
                         r"KUBECONFIG|GHCR_PULL_ENV_FILE|PYTHONPATH|BENCH_GKE_CONTEXT)$")
SECRET_KEYS = re.compile(r"^GHCR_PULL_[A-Z0-9_]*$")
TEST_HOOKS = re.compile(r"^(BENCH_606_DRY_RUN|BENCH_606_FAIL_AT|BENCH_606_HOST_LOAD|BENCH_606_REHEARSAL|BENCH_ALLOW_[A-Z_]+|"
                        r"CLOUDSDK_[A-Z_]+)$")
_ENV_LINE = re.compile(r"^(?:export\s+)?([A-Za-z_][A-Za-z0-9_]*)=(.*)$")


def read_env_file(path: str) -> dict[str, str]:
    """The laptop launcher's variables, KEY=VALUE per line (shell quoting allowed, no expansion)."""
    env: dict[str, str] = {}
    for n, raw in enumerate(Path(path).read_text().splitlines(), 1):
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        m = _ENV_LINE.match(line)
        if not m:
            raise Refused(f"{path}:{n}: not KEY=VALUE")
        k, v = m.group(1), m.group(2)
        try:
            toks = shlex.split(v, posix=True) if v else []
        except ValueError as e:
            raise Refused(f"{path}:{n}: {k}: {e}") from None
        if len(toks) > 1 or "$" in v or "`" in v:
            raise Refused(f"{path}:{n}: {k}: one literal value per variable (no expansion, no spaces unquoted)")
        if k in env:
            raise Refused(f"{path}:{n}: {k} is set twice")
        env[k] = toks[0] if toks else ""
    return env


#: the two launch shapes (Diego 2026-11-17, "Add a single-arm VM mode first"), decided ONCE from the env file
#: (launch_shape): every step after that reads the shape, never the env again
PAIR, SINGLE = "pair", "single"
#: each shape's launcher on the VM, and the variable that moves its own directory (its dry pass's)
LAUNCHER = {PAIR: "run606_pair.sh", SINGLE: "run606_single.sh"}
LAUNCHER_OUT = {PAIR: "PAIR_OUT", SINGLE: "SINGLE_OUT"}


def launch_shape(env: dict[str, str], single: str | None = None) -> tuple[str, list[str]]:
    """(the launch's shape, the labels of its runs), from the env file, once: SINGLE when its RUNS names exactly one
    arm and --single names that arm too (`single`: stated twice), PAIR when it names two or more. Refused, never
    guessed: a one-arm env file without --single; --single with an env file whose RUNS is not exactly that arm; a one-arm env file that also names PAIRS or REPLICA_PAIR
    (a launch that states a comparison is not run as one arm); a pair env file without PAIRS."""
    labels = check_env(env)
    if single is not None and labels != [single]:
        raise Refused(f"--single {single}: the env file's RUNS is {env.get('RUNS')!r}, not that one arm (a single-arm "
                      f"launch states its one arm in RUNS too; it is never one arm picked out of a pair's)")
    if len(labels) == 1:
        # #1522 review: a paid single launch is STATED twice, in the env file and on the command line
        if single is None:
            raise Refused(f"the env file names one run ({labels[0]}): a single-arm launch is stated on the command "
                          f"line too: pass --single {labels[0]}")
        for k in ("PAIRS", "REPLICA_PAIR"):
            if env.get(k):
                raise Refused(f"the env file names one run ({labels[0]}) and {k}={env[k]}: a single arm compares "
                              f"nothing, and a launch that names a pair is not run as one arm: unset {k}, or name "
                              f"the pair's runs in RUNS")
        return SINGLE, labels
    if not env.get("PAIRS"):
        raise Refused("the env file lacks PAIRS")
    return PAIR, labels


SINGLE_HELP = ("launch ONE measuring arm, L (run606_single.sh: the one-cluster rehearsal off the laptop): the env "
               "file's RUNS must be exactly L, with no PAIRS (required for one arm: a single launch is stated twice)")


def launch_name(env: dict[str, str], shape: str) -> str:
    """The launch's own directory name: run606_pair.sh's PAIR_NAME (pair_name), or run606_single.sh's SINGLE_NAME,
    "single-<RUN_NAME_L>" (its `SINGLE_NAME="single-${!nm}"` line; tests/test_vm606.py holds them to it)."""
    if shape == SINGLE:
        return "single-" + env["RUN_NAME_" + env["RUNS"].split()[0]]
    return pair_name(env)


def check_env(env: dict[str, str]) -> list[str]:
    """The labels of the runs (RUNS); raises Refused on what cannot travel to the VM (launch_shape decides the
    launch's shape from them)."""
    bad = []
    for k, v in env.items():
        if SECRET_KEYS.match(k):
            bad.append(f"{k} is the pull token's: it travels only as the file push-secret copies")
        elif LAPTOP_ONLY.match(k):
            bad.append(f"{k} names a place on the laptop: unset it (the VM's launcher uses its own defaults)")
        elif TEST_HOOKS.match(k):
            bad.append(f"{k} is a test hook or a gcloud override: a paid run never carries it")
        elif v.startswith("/") or v.startswith("~"):
            bad.append(f"{k}={v} is a path on the laptop, which the VM does not have")
    if bad:
        raise Refused("the env file cannot be launched on the VM:\n  " + "\n  ".join(bad))
    labels = (env.get("RUNS") or "").split()
    if not labels:
        raise Refused("the env file's RUNS names no run (a launcher's own default is not taken: the VM launches "
                      "what the laptop launched, stated)")
    if len(set(labels)) != len(labels):
        raise Refused(f"RUNS names a run twice ({env['RUNS']!r})")
    for x in labels:
        if not re.fullmatch(r"[A-Z][A-Z0-9]*", x):
            raise Refused(f"RUNS: {x!r} is not a label")
        from bench import candidate
        # #1656: a candidate arm's image is BUILT for the run: its digest, registry and repository are the build's, never
        # in the env file; its declaration (PRs, commit, tag = commit) is whole and consistent (its live facts are the
        # kit's conditions' and the build's read-back)
        for v in ("SNOWPLOW_IMAGE_REGISTRY", "SNOWPLOW_IMAGE_REPOSITORY"):
            if env.get(f"{v}_{x}"):
                raise Refused(f"the env file sets {v}_{x}: a candidate arm's image is built into the run's own registry, "
                              f"which gives it")
        for v in ("RUN_NAME", "SNOWPLOW_TAG", "EXPECTED_IMAGE_DIGEST", "BENCH_606_GO"):
            if v == "EXPECTED_IMAGE_DIGEST" and candidate_declared(env, x):
                continue
            if not env.get(f"{v}_{x}"):
                raise Refused(f"the env file lacks {v}_{x} (one per run of RUNS)")
        try:
            candidate.check_declaration(x, env[f"SNOWPLOW_TAG_{x}"], env.get(f"EXPECTED_IMAGE_DIGEST_{x}", ""), "", "",
                                        env.get(f"CANDIDATE_PRS_{x}", ""), env.get(f"CANDIDATE_COMMIT_{x}", ""),
                                        env.get(f"CANDIDATE_RECORD_{x}", ""))
        except candidate.Refused as e:
            raise Refused(str(e)) from None
    if env.get("CANDIDATE_REGISTRY"):
        raise Refused("the env file sets CANDIDATE_REGISTRY: it is the run's own registry, given by `launch` from the run's record")
    if not env.get("INSTALLER_VERSION"):
        raise Refused("the env file lacks INSTALLER_VERSION")
    return labels


#: run606.sh's INSTALLER_CHART default (tests/test_1395_private_render.py holds the two equal): the
#: chart an env file without INSTALLER_CHART installs
INSTALLER_CHART = "oci://ghcr.io/krateo-platformops/charts/installer"


def chart_check(env: dict[str, str], labels: list[str], helm: str = "helm", registry: str = "") -> list[str]:
    """#1395: the installer's private-image component list (inst.privateImageComponents), rendered on
    the LAPTOP from the chart the launch installs and every run's values, before any paid step. Run
    26f: the first place that list was read was the launcher's dry pass ON THE VM, after `up` had
    made it, and it refused there. The same derivation the VM's preflight runs
    (bench.ghcr_pull.private_image_paths: helm template of the published chart pulled at the env
    file's INSTALLER_VERSION, through bench.installer_src as s_source pulls it), with each run's
    values as run606.sh writes them (bench.installer_values: SNOWPLOW_TAG_<L>, FRONTEND_TAG_<L>).
    First, the env file's INSTALLER_VERSION must be the installer 057's features were recorded on
    (bench.installer_features check_kit_version: the kit reads it from 057 at its build), and the chart
    must declare exactly krateo-057's recorded installer features
    (bench.installer_features check_chart: the values write every one of them). Only registryAuth.username is missing: it lives in the pull-token file, which vm606 never
    opens; the VM's preflight renders with it. Registry and helm reads only; no GCP call. Returns
    the lines to say; raises Refused with the reason (fail closed)."""
    chart, version = env.get("INSTALLER_CHART") or INSTALLER_CHART, env["INSTALLER_VERSION"]
    from bench import installer_features
    # the owner's ruling (2026-11-22): the kit's INSTALLER_VERSION is 057's live installer, read at the
    # kit's build (bench.installer_features installer-version); it must be the one 057's features were
    # recorded on, or nothing is pulled
    try:
        lines = installer_features.check_kit_version(version)
    except installer_features.Refused as e:
        raise Refused(f"installer {version}: {e}") from None
    with tempfile.TemporaryDirectory(prefix="vm606-chart-check-") as d:
        pulled = os.path.join(d, "installer-pulled")
        res = installer_src.oci_preflight(chart, version, pulled, requirements=())
        if not res.get("ok"):
            raise Refused(f"the installer chart {chart} {version} could not be pulled on the laptop"
                          f"{' (NO ANSWER from the registry)' if res.get('no_answer') else ''}: "
                          + "; ".join(res.get("failures") or ["no reason given"]))
        # the owner's ruling (2026-11-22): the install runs krateo-057's installer features
        # (bench/installer_features.py); a chart that cannot express them is refused here, on the laptop
        try:
            lines += installer_features.check_chart(pulled)
        except installer_features.Refused as e:
            raise Refused(f"installer {version}: {e}") from None
        # #1588 follow-up: cert-manager's --cluster-resource-namespace, from the verified render of the bench's
        # pinned cert-manager chart, as s_cert_manager_source reads it on the VM: the values' internalTls is held to it
        from bench import cert_manager, installer_render
        cm = cert_manager.preflight(os.path.join(d, "cert-manager"))
        if not cm.get("ok"):
            raise Refused("cert-manager's pinned chart could not be read on the laptop"
                          f"{' (NO ANSWER from the registry)' if cm.get('no_answer') else ''}: "
                          + "; ".join(cm.get("failures") or ["no reason given"]))
        crn = cm.get("cluster_resource_namespace") or ""
        from bench import candidate
        # #1702: the installer's own schema defaults fill what 057 sets and the bench does not record, as the run's values do
        try:
            with open(os.path.join(pulled, "installer", "values.schema.json"), encoding="utf-8") as fh:
                inst_schema = json.load(fh)
        except (OSError, ValueError) as e:
            raise Refused(f"installer {version}: its values.schema.json could not be read ({type(e).__name__}: {e})") from None
        for x in labels:
            from bench import snowplow_env
            try:
                declared = snowplow_env.parse(env.get(f"SNOWPLOW_ENV_{x}", ""))
            except snowplow_env.Refused as e:
                raise Refused(f"run {x}: {e}") from None
            # #1656: a candidate arm's values carry the run's registry (the one `up` makes), as the launch will write them
            host, _, rest = (registry if candidate_declared(env, x) else "").partition("/")
            doc = installer_values.document(env[f"SNOWPLOW_TAG_{x}"], env.get(f"FRONTEND_TAG_{x}", ""), declared,
                                            f"{rest}/{candidate.IMAGE_NAME}" if rest else "", host, inst_schema)
            try:
                values = ghcr_pull._load_yaml(doc, f"run {x}'s installer values: ") or {}
                paths = ghcr_pull.private_image_paths(pulled, values, helm)
            except (ValueError, ghcr_pull._Refused) as e:
                raise Refused(f"installer {version}, run {x}'s values: {e}") from None
            try:
                # every component the run's CR enables, rendered by the installer with that CR's spec: any guard of
                # the installer refuses the launch here (bench/installer_render.py)
                lines += [f"run {x}: {ln}" for ln in installer_render.lines(
                    installer_render.check(pulled, values, crn, helm))]
            except installer_render.Refused as e:
                raise Refused(f"installer {version}, run {x}'s values: {e}") from None
            lines.append(f"installer {version}, run {x}'s values: private-image components (rendered on the laptop, "
                         f"{sum(map(len, paths.values()))} entries): {', '.join(sorted(paths))}")
    return lines


def pair_name(env: dict[str, str]) -> str:
    """run606_pair.sh's PAIR_NAME: "pair" then "-<RUN_NAME_L>" per label of RUNS, in order (its
    `PAIR_NAME="pair"` / `PAIR_NAME="${PAIR_NAME}-${!nm}"` lines; tests/test_vm606.py holds them to it)."""
    return "pair" + "".join(f"-{env['RUN_NAME_' + x]}" for x in env["RUNS"].split())


def _exports(env: dict[str, str]) -> str:
    return "".join(f"export {k}={shlex.quote(v)}\n" for k, v in sorted(env.items()))


_HASH_PY = ("python3 -c 'import hashlib,sys; h=hashlib.sha256(); f=open(sys.argv[1],\"rb\"); "
            "[h.update(b) for b in iter(lambda: f.read(1<<20), b\"\")]; print(h.hexdigest())'")
_TTL_RX = r"bench\.gke gke-up .*--ttl-hours ([0-9]+)"
# #1390: each run's planned k6 seconds, as its dry pass logs them (run606.sh: "k6 customers: K6_SPAN=..., DRIVE_S=N s")
_DRIVE_RX = r"k6 customers: K6_SPAN=\S+, DRIVE_S=([0-9]+) s"


def _bench_vars(sha: str) -> str:
    return (f"SHA={shlex.quote(sha)}\nB=\"$R/snowplow/go/snowplow/e2e/bench\"\nV=\"$R/venv\"\n")


def prepare_script(run: str, sha: str, repo: str, env: dict[str, str], pin_name: str, pin_sha: str,
                   name: str, shape: str = PAIR) -> str:
    """The checkout, the venv, the pin manifest into the launch's own directory (`name`: the pair's, or the single
    arm's), and the shape's launcher's own dry pass (its directory in $R/dry: each arm's dry pass in dry-<L>/, the
    same layout for both launchers), whose arms' run.log hand the TTL and the planned k6 seconds."""
    q = shlex.quote
    return remote(run, _bench_vars(sha) + f"""\
test -s {q(BOOTSTRAP_MARKER)} || refuse "the VM's bootstrap has not finished"
mode="$({_MODE_PY} "$R/home/{GHCR_FILE_REL}")"
[ "$mode" = 600 ] || refuse "the pull-token file is $mode on the VM, not present with mode 600: push-secret first"
[ ! -e "$R/snowplow" ] || refuse "$R/snowplow exists: one launch per --run"
got="$({_HASH_PY} "$R/pin/"{q(pin_name)})"
[ "$got" = {q(pin_sha)} ] || refuse "the pin manifest on the VM has sha256 $got, not {pin_sha}"
git init -q "$R/snowplow"
git -C "$R/snowplow" remote add origin {q(repo)}
git -C "$R/snowplow" fetch -q --depth 1 origin "$SHA"
git -C "$R/snowplow" checkout -q --detach FETCH_HEAD
head="$(git -C "$R/snowplow" rev-parse HEAD)"
[ "$head" = "$SHA" ] || refuse "the checkout is at $head, not $SHA"
echo "vm606: bench checkout at $head"
[ -x "$V/bin/python3" ] || python3 -m venv "$V"
"$V/bin/pip" install -q -r "$B/requirements.txt" pyyaml jsonschema
export PATH="$V/bin:$PATH" USE_GKE_GCLOUD_AUTH_PLUGIN=True
{_exports(env)}cd "$B"
PO="$(python3 -m bench.evidence run-dir {q(name)})"
mkdir -p "$PO"
cp "$R/pin/"{q(pin_name)} "$PO/"{q(pin_name)}
rm -rf "$R/dry"
if ! BENCH_606_DRY_RUN=1 {LAUNCHER_OUT[shape]}="$R/dry" bash {LAUNCHER[shape]} > "$R/dry.log" 2>&1; then
  tail -20 "$R/dry.log"
  refuse "the launcher's dry pass was refused ($R/dry.log)"
fi
echo "vm606: dry pass OK ($R/dry.log)"
python3 - "$R/dry" <<'PY'
import glob, re, sys
hours = []
for f in sorted(glob.glob(sys.argv[1] + "/dry-*/run.log")):
    hours += [int(m.group(1)) for m in re.finditer({_TTL_RX!r}, open(f).read())]
print("VM606_RUN_TTL_HOURS=" + (str(max(hours)) if hours else ""))
drive = []
for f in sorted(glob.glob(sys.argv[1] + "/dry-*/run.log")):
    drive += [int(m.group(1)) for m in re.finditer({_DRIVE_RX!r}, open(f).read())]
print("VM606_RUN_K6_SECONDS=" + (str(max(drive)) if drive else ""))
PY
echo "VM606_PAIR_OUT=$PO"
""")


def launch_script(run: str, sha: str, env: dict[str, str], labels: list[str], pin_name: str, pin_sha: str,
                  name: str, started_timeout_s: int, shape: str = PAIR) -> str:
    """The shape's launcher, detached, and the started-check: every arm's run.log holds its "run budget:" line
    (each arm of a pair, or the single arm: the same check), or an arm's console in the launch's directory
    (`name`) says "refusing:", or the launcher exited."""
    q = shlex.quote
    outs = "".join(f'OUT_{x}="$(python3 -m bench.evidence run-dir {q(env["RUN_NAME_" + x])})"\n' for x in labels)
    return remote(run, _bench_vars(sha) + f"""\
[ -d "$B" ] || refuse "no checkout at $B: the prepare step did not run"
export PATH="$V/bin:$PATH" USE_GKE_GCLOUD_AUTH_PLUGIN=True
cd "$B"
PO="$(python3 -m bench.evidence run-dir {q(name)})"
got="$({_HASH_PY} "$PO/"{q(pin_name)})"
[ "$got" = {q(pin_sha)} ] || refuse "the pin manifest in $PO has sha256 $got, not {pin_sha}"
(umask 077; cat > "$R/launch-env.sh" <<'ENV'
{_exports(env)}ENV
)
{_exports(env)}{outs}# #1522 review: only what THIS launch writes counts. Each file the check reads may hold an earlier launch's lines
# (a run.log of the same RUN_NAME, a console, launch.log, which detach appends to): its size now is where this
# launch's own lines begin, and only the bytes after it are read (by process substitution: under pipefail a grep
# that stops early would fail the pipeline it reads)
size() {{ if [ -f "$1" ]; then wc -c < "$1" | tr -d ' '; else echo 0; fi; }}
since() {{ if [ -f "$1" ]; then tail -c +"$(( $2 + 1 ))" "$1"; fi; }}
L0="$(size "$R/launch.log")"
for x in {" ".join(labels)}; do
  o="OUT_$x"
  printf -v "B0_$x" '%s' "$(size "${{!o}}/run.log")"
  printf -v "C0_$x" '%s' "$(size "$PO/$x.console")"
done
python3 -m bench.detach --log "$R/launch.log" --pidfile "$R/launch.pid" -- bash {LAUNCHER[shape]}
pid="$(cat "$R/launch.pid")"
deadline=$(( $(date +%s) + {int(started_timeout_s)} ))
while :; do
  # liveness is sampled BEFORE the logs are read: a launcher that refuses writes its line and exits at once, and
  # sampled after the read it can write and die between the two, which read as "exited" with its refusal unread
  if kill -0 "$pid" 2>/dev/null; then up=1; else up=0; fi
  ok=0; refused=""
  r="$(grep -m1 '^refusing: ' <(since "$R/launch.log" "$L0") || true)"
  if [ -n "$r" ]; then refused="launcher: $r;"; fi
  for x in {" ".join(labels)}; do
    o="OUT_$x" b0="B0_$x" c0="C0_$x"
    if grep -q "run budget: " <(since "${{!o}}/run.log" "${{!b0}}"); then ok=$((ok + 1)); fi
    r="$(grep -m1 '^refusing: ' <(since "$PO/$x.console" "${{!c0}}") || true)"
    if [ -n "$r" ]; then refused="$refused run $x: $r;"; fi
  done
  # a refusal anywhere is not a start; started is EVERY arm's run budget, written by this launch
  if [ -n "$refused" ]; then echo "VM606_STARTED=refused"; echo "vm606: $refused"; break; fi
  if [ "$ok" -eq {len(labels)} ]; then echo "VM606_STARTED=ok"; break; fi
  if [ "$up" -eq 0 ]; then
    echo "VM606_STARTED=exited"; tail -n 15 "$R/launch.log" | sed 's/^/vm606: launcher: /'; break
  fi
  if [ "$(date +%s)" -ge "$deadline" ]; then echo "VM606_STARTED=timeout"; break; fi
  sleep 1
done
echo "VM606_PID=$pid"
""")


def statistics_records() -> list[str]:
    """Every statistics.jsonl this laptop holds: each fetched launch's, each offline re-judge's (#1390)."""
    root = evidence.runs_root() / "606"
    return sorted(str(p) for p in root.rglob("statistics.jsonl")) if root.exists() else []


def statistics_budget(k6_seconds: str | None, pairs: str, shape: str = PAIR) -> tuple[float, str]:
    """#1390 item 3: the launch's statistics budget, measured (bench.statstime.budget over every recorded step and
    the committed measurement), for its planned k6 seconds per arm (the dry pass) and its steps (each pair of
    PAIRS: the replica's and every other pair's). Unknown refuses: a VM that cannot be shown to outlive its
    statistics is not launched. A single arm has no pair, so no statistics stage: no term."""
    if shape == SINGLE:
        return 0.0, "no statistics stage (one arm, no pair)"
    if not (k6_seconds or "").isdigit():
        raise Refused("the dry pass logged no planned k6 seconds (run606.sh's `k6 customers: K6_SPAN=..., DRIVE_S=N s`):"
                      " the statistics budget is unknown")
    from bench import statstime
    secs, how = statstime.budget(statstime.load_records([statstime.MEASURED, *statistics_records()]),
                                 k6_seconds_per_arm=float(k6_seconds), steps=len(pairs.split()))
    if secs is None:
        raise Refused(how)
    return secs, how


def cmd_launch(a) -> int:
    run = check_run(a.run)
    name = vm_name(run)
    if not SHA_PATTERN.fullmatch(a.bench_sha or ""):
        raise Refused(f"--bench-sha {a.bench_sha!r}: the full 40-hex commit (copy it, never type it)")
    if not HEX64.fullmatch(a.pin_sha256 or ""):
        raise Refused("--pin-sha256: 64 lowercase hex")
    env = read_env_file(a.env_file)
    shape, labels = launch_shape(env, a.single)          # decided once: every step below reads it
    reg0 = ""
    if candidate_labels(env):       # #1656: a candidate arm's values carry the run's registry (read from the record)
        _st0, project0, zone0 = _recorded(run)
        reg0 = registry_path(project0, run, zone0)
    for line in chart_check(env, labels, registry=reg0):      # #1395: before any SSH (the env file may differ from up's)
        _say(line)
    if env.get("ZONE", a.bench_zone) != a.bench_zone:
        raise Refused(f"the env file's ZONE={env['ZONE']} is not --bench-zone {a.bench_zone}: one zone for the clusters")
    env["ZONE"] = a.bench_zone
    pin = Path(a.pin_manifest)
    if not pin.is_file():
        raise Refused(f"{pin} does not exist")
    got = _sha256(str(pin))
    if got != a.pin_sha256:
        raise Refused(f"{pin} has sha256 {got}, not {a.pin_sha256}")
    _say(f"pin manifest {pin.name}: sha256 {got} (verified on the laptop)")
    lname = launch_name(env, shape)
    names = [env[f"RUN_NAME_{x}"] for x in labels]
    st, project, zone = _recorded(run)
    _bootstrapped(st, run)
    if candidate_labels(env):
        # #1656: the run's own registry, as up made it (up made it for exactly this run), given to the launcher as the
        # place its candidate arms are built into; never from the env file
        doc = registry_doc(run, project, zone)
        if doc is None:
            raise Refused(f"the env file declares candidate arm(s) {', '.join(candidate_labels(env))} and the registry "
                          f"{registry_name(run)} does not exist: up made it only when its env file declared one")
        off = (registry_drift(run, doc, project, zone) + registry_policy_off(run, project, zone, st["ttl_hours"])
               + registry_bindings_off(run, project, zone))
        if off:
            raise Refused(f"the registry {registry_name(run)} is not as up made it: {'; '.join(off)}")
        for x in candidate_labels(env):
            rr = json.loads(env[f"CANDIDATE_RECORD_{x}"]).get("run")
            if rr != run:
                raise Refused(f"run {x}'s candidate record is for run {rr!r}, not this launch's {run!r}: verify it again with --run {run}")
        env["CANDIDATE_REGISTRY"] = registry_path(project, run, zone)
        _say(f"candidate arm(s) {', '.join(candidate_labels(env))}: built on the VM into {env['CANDIDATE_REGISTRY']}")
    remote_pin = f"{vm_dir(run)}/pin/{pin.name}"
    prep = prepare_script(run, a.bench_sha, a.repo_url, env, pin.name, got, lname, shape)
    go = launch_script(run, a.bench_sha, env, labels, pin.name, got, lname, a.started_timeout_s, shape)
    if not a.yes:
        _say(f"DRY: on {name}: mkdir {vm_dir(run)}/pin")
        scp(str(pin), f"{name}:{remote_pin}", project, zone, dry=True)
        _say(f"DRY: on {name}: clone {a.repo_url} at {a.bench_sha}, venv, the launcher's dry pass; then, if the VM "
             f"outlives the run's TTL + {LAUNCH_MARGIN_S} s: python3 -m bench.detach --log {vm_dir(run)}/launch.log "
             f"--pidfile {vm_dir(run)}/launch.pid -- bash {LAUNCHER[shape]}, with {len(env)} variables: "
             f"{', '.join(sorted(env))}; launched once every run logs its run budget")
        _say(f"DRY: {'one arm, no pair' if shape == SINGLE else 'runs'} {', '.join(names)}; "
             f"{'launch' if shape == SINGLE else 'pair'} {lname}; clusters in ZONE={a.bench_zone}; nothing was started")
        return 0
    _parents(project, zone, st)
    _trusted(run, st, _present(name, project, zone))
    rc, out, err = ssh(name, project, zone, remote(run, 'umask 077\nmkdir -p "$R/pin"\n'), timeout=300)
    if rc != 0:
        raise _failed("mkdir on the VM", rc, out, err)
    rc, out, err = scp(str(pin), f"{name}:{remote_pin}", project, zone)
    if rc != 0:
        raise Refused(f"scp of the pin manifest failed (rc={rc}; {error_summary(err)})")
    rc, out, err = ssh(name, project, zone, prep, timeout=a.prepare_timeout_s)
    for ln in _remote_lines(out):
        if ln.startswith("vm606:"):
            _say(ln)
    if rc != 0:
        raise _failed("the VM's prepare step", rc, out, err)
    ttl = _marker(out, "VM606_RUN_TTL_HOURS")
    pair_out = _marker(out, "VM606_PAIR_OUT")
    if not (ttl or "").isdigit():
        raise Refused("the dry pass handed gke-up no --ttl-hours (no `bench.gke gke-up ... --ttl-hours N` in any "
                      f"dry-*/run.log under {vm_dir(run)}/dry): how long the run lasts is unknown")
    stats_s, stats_how = statistics_budget(_marker(out, "VM606_RUN_K6_SECONDS"), env.get("PAIRS", ""), shape)
    inst = _trusted(run, st, _present(name, project, zone))
    left = _time_left_s(inst, time.time())
    # the end-of-run sweeps (bench/sweep.py): --expired at the start of up and --run after gke-down, each under its
    # hard budget; the second runs once the cluster is gone, so the run's TTL does not hold it
    sweeps_s = int(sweep.SWEEPS_PER_RUN * sweep.DEFAULT_BUDGET_S)
    need = int(ttl) * 3600 + stats_s + sweeps_s + LAUNCH_MARGIN_S
    if left is None or left < need:
        raise Refused(f"{name} is deleted in {'an unknown time' if left is None else f'{left / 3600:.1f} h'}; the run's "
                      f"TTL is {ttl} h, its {stats_how}, its sweeps {sweeps_s} s, and the launch needs "
                      f"{need / 3600:.1f} h with the {LAUNCH_MARGIN_S} s margin: `down` it and `up` with --ttl-hours "
                      f">= {-(-int(need) // 3600)}")
    _say(f"the run's TTL {ttl} h + its {stats_how} + its sweeps {sweeps_s} s + the {LAUNCH_MARGIN_S} s margin fit "
         f"the VM's {left / 3600:.1f} h left")
    rc, out, err = ssh(name, project, zone, go, timeout=a.started_timeout_s + 300)
    for ln in _remote_lines(out):
        if ln.startswith("vm606:") or ln.startswith("detached:"):
            _say(ln)
    if rc != 0:
        raise _failed("the detached launch", rc, out, err)
    started = _marker(out, "VM606_STARTED") or "unknown"
    _save_state(run, launched_at=time.time(), bench_sha=a.bench_sha, bench_zone=a.bench_zone, runs=names,
                shape=shape, launch_dir=lname, launch_out=pair_out,
                **({"pair": lname, "pair_out": pair_out} if shape == PAIR else {}),
                pin_manifest=pin.name, pin_sha256=got, run_ttl_hours=int(ttl), started=started, fetched=False,
                statistics_budget_s=round(stats_s), statistics_budget=stats_how)
    if started != "ok":
        raise Refused(f"the launcher on {name} did not get every run past its paid-only checks ({started}; the lines "
                      f"above say why). Whatever it wrote is on the VM: `fetch` it, or `down --discard-unfetched`")
    _say(f"launched on {name}: every run passed its paid-only checks (its run budget is logged); "
         f"`python3 -m bench.vm606 status --run {run}`")
    return 0


# ─── status ─────────────────────────────────────────────────────────────────

LAUNCHER_STATE = ("launcher_state() {\n"
                  "  if [ -s \"$R/launch.pid\" ] && kill -0 \"$(cat \"$R/launch.pid\")\" 2>/dev/null; then\n"
                  "    echo \"running $(cat \"$R/launch.pid\")\"\n"
                  "  elif [ -s \"$R/launch.pid\" ]; then echo exited\n"
                  "  else echo never\n  fi\n}\n")


def alive_script(run: str) -> str:
    return remote(run, LAUNCHER_STATE + 'echo "VM606_LAUNCHER=$(launcher_state)"\n', in_dir=False)


def cmd_status(a) -> int:
    run = check_run(a.run)
    name = vm_name(run)
    st, project, zone = _recorded(run)
    _parents(project, zone, st)
    inst = _trusted(run, st, _present(name, project, zone))
    left = _time_left_s(inst, time.time())
    script = remote(run, LAUNCHER_STATE + 'echo "VM606_LAUNCHER=$(launcher_state)"\necho ---\n'
                    f'tail -n {int(a.lines)} "$R/launch.log" 2>/dev/null || true\n', in_dir=False)
    rc, out, err = ssh(name, project, zone, script, timeout=120)
    if rc != 0:
        raise _failed("reading the launcher's state", rc, out, err)
    _say(f"{name}: {inst.get('status')}, deleted in "
         f"{'an unknown time' if left is None else f'{left / 3600:.1f} h'}; launcher "
         f"{_marker(out, 'VM606_LAUNCHER')}")
    body = out.split("---\n", 1)[1] if "---\n" in out else ""
    for ln in _remote_lines(body):
        _say(ln)
    return 0


# ─── fetch ──────────────────────────────────────────────────────────────────

def fetch_script(run: str, sha: str, wanted: list[str]) -> str:
    """The VM packs the `wanted` members (<runs|evidence>/<campaign>/<name>, those the bucket did not give) that
    exist there, and always the launch's own small files."""
    q = shlex.quote
    return remote(run, _bench_vars(sha) + LAUNCHER_STATE + f"""\
case "$(launcher_state)" in running*) refuse "the launcher is still running: fetch once it has exited";; esac
D="$("$V/bin/python3" -c 'import sys; sys.path.insert(0, sys.argv[1]); from bench import evidence; print(evidence.data_root())' "$B")"
members=""
for m in {" ".join(q(m) for m in wanted)}; do
  if [ -d "$D/$m" ]; then members="$members $m"; fi
done
rm -rf "$R/fetch"; mkdir -p "$R/fetch/vm606/{run}"
for f in launch.log dry.log launch-env.sh; do
  if [ -f "$R/$f" ]; then cp "$R/$f" "$R/fetch/vm606/{run}/$f"; fi
done
# the names are the bench's own (snowplow-bench-*, pair-...): no blank in any, word splitting is safe.
# COPYFILE_DISABLE: a bsdtar (macOS) would add AppleDouble ._ members; GNU tar ignores it
COPYFILE_DISABLE=1 tar -cf "$R/fetch.tar" ${{members:+-C "$D" $members}} -C "$R/fetch" "vm606/{run}"
echo "VM606_FETCH_SHA256=$({_HASH_PY} "$R/fetch.tar")"
echo "VM606_FETCH_MEMBERS=$members"
""")


def _dest_of(rel: str, run: str) -> Path | None:
    """Where a member of the fetch tar lands on the laptop."""
    parts = Path(rel).parts
    if len(parts) == 3 and parts[0] == "runs" and parts[1] == evidence.CAMPAIGN:
        return evidence.run_dir(parts[2])
    if len(parts) == 3 and parts[0] == "evidence" and parts[1] == evidence.CAMPAIGN:
        return evidence.evidence_dir(parts[2])
    if parts[:2] == ("vm606", run) and len(parts) == 2:
        return state_dir(run) / "vm"
    return None


def bucket_members(project: str, names: list[str], launch_dir: str, staging: Path, launch_id: str | None,
                   *, say=None) -> tuple[list[str], list[str]]:
    """(members, wanted): what the evidence bucket gave, downloaded into `staging` and verified per file against
    its durable manifest (members: <runs|evidence>/<campaign>/<name>), and what it did not (wanted: for the VM to
    pack). The bucket holds a run's directory (each name but the launch's own) and each evidence directory of
    the launches that copy them; a copy the bucket holds that does not verify, or a bucket that cannot be read, is REFUSED (never an scp in
    its place: it would re-enter the archive transfer that failed for runs 31 and 32); only what the bucket does not
    hold is scp'd."""
    say = say or _say
    every = [f"{t}/{evidence.CAMPAIGN}/{n}" for n in names for t in ("runs", "evidence")]
    bucket = durable.bucket_name(project)
    try:
        ids = durable.launch_ids(bucket, launch_dir)
    except RuntimeError as e:
        raise Refused(f"the evidence bucket could not be read ({e}): nothing is fetched over scp in its place")
    if launch_id:
        if launch_id not in ids:
            raise Refused(f"--launch-id {launch_id}: not a launch of {launch_dir} in gs://{bucket}/runs/ "
                          f"(it holds: {', '.join(ids) or 'none'}): nothing is fetched")
        ids = [launch_id]
    if not ids:
        say(f"gs://{bucket}/runs/{launch_dir}-*: no launch of this name there (a launch before the bucket): "
            "everything is fetched over scp")
        return [], every
    if len(ids) > 1:
        raise Refused(f"gs://{bucket}/runs/ holds {len(ids)} launches of {launch_dir}: {', '.join(ids)}; "
                      "--launch-id says which")
    lid = ids[0]
    got, wanted = [], []
    for n in names:
        for t, sub in (("runs", ""), ("evidence", durable.EVIDENCE)):
            member = f"{t}/{evidence.CAMPAIGN}/{n}"
            if t == "runs" and n == launch_dir:
                wanted.append(member)            # the launch's own directory: small, and the bucket holds its plan only
                continue
            try:
                is_held = durable.held(bucket, lid, n, sub)
            except RuntimeError as e:
                raise Refused(f"{member}: the bucket could not be asked whether it holds it ({e}): nothing is "
                              "fetched over scp in its place")
            if not is_held:
                say(f"{member}: not in the bucket: fetched over scp")
                wanted.append(member)
                continue
            dest = staging / t / evidence.CAMPAIGN
            ok, msg = durable.download(bucket, lid, n, str(dest), sub)
            if not ok:
                # the bucket holds it and it does not verify: a durable-copy defect to see, never an scp (a 1 GB scp
                # failed twice for run 32) in its place
                raise Refused(f"{member}: the bucket's copy does not verify ({msg}); not fetched over scp. "
                              f"Nothing was moved (staging: {staging})")
            got.append(member)
            say(f"{member}: {msg}")
    return got, wanted


def cmd_fetch(a) -> int:
    run = check_run(a.run)
    name = vm_name(run)
    st, project, zone = _recorded(run)
    launch_dir = st.get("launch_dir") or st.get("pair")
    names = [*st.get("runs", []), launch_dir] if launch_dir else []
    if not names:
        raise Refused(f"no launch of {run} is recorded on this laptop ({state_dir(run) / 'state.json'})")
    if st.get("fetched"):
        raise Refused(f"{run} was fetched already ({st.get('fetch_sha256')}); its directories are in place")
    for n in names:
        for dest in (evidence.run_dir(n), evidence.evidence_dir(n)):
            if dest.exists():
                raise Refused(f"{dest} exists on the laptop: a fetch never overwrites a run")
    _parents(project, zone, st)
    _trusted(run, st, _present(name, project, zone))
    d = state_dir(run)
    staging = d / "staging"
    if staging.exists():
        shutil.rmtree(staging)
    staging.mkdir(parents=True)
    from_bucket, wanted = bucket_members(project, names, launch_dir, staging, getattr(a, "launch_id", None))
    rc, out, err = ssh(name, project, zone, fetch_script(run, st["bench_sha"], wanted), timeout=3600)
    if rc != 0:
        raise _failed("packing the run on the VM", rc, out, err)
    want = _marker(out, "VM606_FETCH_SHA256") or ""
    members = (_marker(out, "VM606_FETCH_MEMBERS") or "").split()
    if not HEX64.fullmatch(want):
        raise Refused("the VM reported no sha256 for the fetch archive")
    if not (from_bucket or members):
        raise Refused(f"no run or evidence directory of {', '.join(names)} in the bucket or on the VM")
    tar = d / "fetch.tar"
    rc, _o, err = scp(f"{name}:{vm_dir(run)}/fetch.tar", str(tar), project, zone)
    if rc != 0:
        raise Refused(f"scp of the fetch archive failed (rc={rc}; {error_summary(err)})")
    got = _sha256(str(tar))
    if got != want:
        raise Refused(f"the fetch archive arrived with sha256 {got}, the VM's is {want}: nothing was moved")
    _say(f"fetch archive: sha256 {got} (the VM's), {tar.stat().st_size} bytes "
         f"({len(members)} directories; {len(from_bucket)} came from the bucket)")
    allowed = set(wanted) | {f"vm606/{run}"}
    with tarfile.open(tar) as tf:
        for m in tf.getmembers():
            parts = Path(m.name).parts
            if not any("/".join(parts[:k]) in allowed for k in (2, 3)):
                raise Refused(f"the fetch archive holds {m.name!r}, outside the run's directories: nothing was moved")
        tf.extractall(staging, filter="data")
    members = from_bucket + members
    problems = []
    for n in names:
        ev = staging / "evidence" / evidence.CAMPAIGN / n
        if ev.is_dir():
            bad = evidence.verify(ev, "final")
            problems += bad
            _say(f"evidence {n}: {'NOT verified' if bad else 'verified against its MANIFEST.json (stage final)'}")
        elif (staging / "runs" / evidence.CAMPAIGN / n).is_dir():
            _say(f"evidence {n}: none in the bucket or on the VM (a run that never reached a cluster publishes none)")
        else:
            _say(f"{n}: nothing in the bucket or on the VM")
    if problems:
        raise Refused("the evidence did not verify; nothing was moved (staging: "
                      f"{staging}):\n  " + "\n  ".join(problems[:evidence.MAX_NAMED]))
    moved = []
    for rel in members + [f"vm606/{run}"]:
        src, dest = staging / rel, _dest_of(rel, run)
        if not src.exists() or dest is None:
            continue
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.move(str(src), str(dest))
        moved.append(str(dest))
    shutil.rmtree(staging)
    tar.unlink()
    _save_state(run, fetched=True, fetch_sha256=got, fetched_at=time.time(), fetched_to=moved,
                fetched_from_bucket=from_bucket)
    for m in moved:
        _say(f"in place: {m}")
    return 0


# ─── down ───────────────────────────────────────────────────────────────────

def _rule_docs(run: str, project: str) -> list[dict]:
    """The run's firewall rules that exist, each read by its exact name (bench.gcevm.rule_docs)."""
    return gcevm.rule_docs(rule_names(run), project)


def _owned_rule(run: str, st: dict, r: dict) -> None:
    """A rule of the run's exact name is the run's when its target tag and description are the ones up recorded
    creating: else it is someone else's, and refuses (bench.gcevm.owned_rule)."""
    gcevm.owned_rule(r, _made(st, run)["rules"][r.get("name")], "vm606", run)


def _run_rules(run: str, project: str, st: dict) -> list[dict]:
    """The run's firewall rules that exist; refuses one that is not, field for field, what up recorded making."""
    rows = _rule_docs(run, project)
    for r in rows:
        off = rule_as_made(run, st, r.get("name"), r)
        if off:
            raise Refused(f"firewall rule {r.get('name')!r} is not as vm606 made it for run {run}: {'; '.join(off)}: "
                          f"refusing; nothing was changed")
    return rows


def _instances_of(run: str, project: str) -> list[dict]:
    """Every instance of the project claiming `run` by name or run label (bench.gcevm.instances_claiming); only an
    instance with both, and owner=snowplow-bench, is ever acted on (_owned)."""
    return gcevm.instances_claiming(project, vm_name(run), run)


def run_in_use(run: str, project: str) -> list[str]:
    """What of `run` exists anywhere: its laptop record, an instance (any zone) named or labelled for it,
    its firewall rules, bindings under its condition title. Empty: the name is free."""
    found = []
    if (state_dir(run) / "state.json").exists():
        found.append(f"its record {state_dir(run) / 'state.json'}")
    for i in _instances_of(run, project):
        found.append(f"instance {i.get('name')} ({_zone_of(i)})")
    found += [f"firewall rule {r['name']}" for r in _rule_docs(run, project)]
    for kind, res in grant_policies(project):
        found += [f"binding {role} on {res} under {c.get('title')}"
                  for role, c in run_bindings(_policy(kind, res, project), project, run)]
    return found


def unconditional_bindings(project: str) -> list[str]:
    """Every binding the orchestrator SA holds without a condition, on every policy a vm606 grant can live
    on (grant_policies): between runs it holds nothing there."""
    member = f"serviceAccount:{sa_email(project)}"
    held = []
    for kind, res in grant_policies(project):
        held += [f"{b.get('role')} on {res}" for b in _policy(kind, res, project).get("bindings") or []
                 if member in (b.get("members") or []) and not b.get("condition")]
    return held


def cmd_down(a) -> int:
    run = check_run(a.run)
    name = vm_name(run)
    st, project, zone = _recorded(run)
    # ── every check first ──
    _parents(project, zone, st)
    inst = _instance(name, project, zone)
    claims = _instances_of(run, project)
    disks = [name]
    drift: list[str] = []
    if inst is None:
        # a NotFound in the recorded zone is "gone" only when no zone holds an instance claiming the run
        if claims:
            raise Refused(f"{name} answers NotFound in {zone} (the run's recorded zone), but {_named(claims)} "
                          f"claim(s) run {run} by name or run label: refusing; nothing was changed")
    else:
        _owned(inst, run)                   # ownership: the exact name and owner/run labels, the record's zone
        drift += instance_as_made(run, st, inst)
        others = [i for i in claims if not (i.get("name") == name and _zone_of(i) == zone)]
        if others:
            raise Refused(f"besides {name} ({zone}), {_named(others)} claim(s) run {run} by name or run label: "
                          f"refusing; nothing was changed")
        if st.get("launched_at") and not st.get("fetched") and not a.discard_unfetched:
            raise Refused(f"{run} was launched and not fetched: `fetch` first (--discard-unfetched lets its evidence "
                          f"go with the VM)")
        if not a.skip_launcher_check:
            rc, out, err = ssh(name, project, zone, alive_script(run), timeout=120)
            state = _marker(out, "VM606_LAUNCHER")
            if rc != 0 or not state:
                raise Refused(f"whether the launcher still runs on {name} could not be read (rc={rc}; "
                              f"{ssh_stage(rc, err)[0]}); --skip-launcher-check deletes it anyway")
            if state.startswith("running"):
                raise Refused(f"the launcher is still running on {name} ({state}): deleting the VM would kill every "
                              f"run's teardown; stop it (kill -TERM <pid> on the VM) and wait for it to exit")
        disks = _disk_names(inst)
    rules = _rule_docs(run, project)
    for r in rules:
        _owned_rule(run, st, r)
        drift += rule_as_made(run, st, r["name"], r)
    # what drifted since up is deleted all the same (deleting is the safe direction), and said
    for d in drift:
        _say(f"WARNING: drifted since up, deleted all the same: {d}")
    if a.yes:
        _save_state(run, down_drift=drift)
    # ── then delete, each read back ──
    if inst is not None:
        rc, _o, err = gcloud(["compute", "instances", "delete", name, *_where(project, zone),
                              "--delete-disks", "all", "--quiet"], dry=not a.yes)
        if rc != 0:
            raise Refused(f"instances delete failed (rc={rc}; {gcevm.gcloud_cause(err)})")
        if a.yes and _instance(name, project, zone) is not None:
            raise Refused(f"{name} still answers in {zone} after its delete: its rules and grants are left in place")
    else:
        _say(f"{name}: already gone (its TTL, or an earlier down; no zone of {project} holds an instance of run {run})")
    for r in rules:
        rc, _o, err = gcloud(["compute", "firewall-rules", "delete", r["name"], "--project", project, "--quiet"],
                             dry=not a.yes)
        if rc != 0:
            raise Refused(f"firewall rule {r['name']} could not be deleted (rc={rc}; {gcevm.gcloud_cause(err)})")
    removed, bdrift = revoke(run, project, dry=not a.yes)
    for d in bdrift:
        _say(f"WARNING: drifted since up, removed all the same: {d}")
    if a.yes and bdrift:
        _save_state(run, down_drift=drift + bdrift)
    # #1656: the candidate arm's private registry (no-op for a run that never made one), verified absent
    registry_line = delete_registry(run, project, zone, dry=not a.yes)
    _say(registry_line)
    if not a.yes:
        _say(f"DRY: would verify {name} answers NotFound, its disks {disks}, its {len(rules)} firewall rule(s) and "
             f"its {removed} grant(s) gone; nothing was deleted")
        return 0
    left = [d for d in disks if _get(["compute", "disks", "describe", d, *_where(project, zone)],
                                      f"projects/{project}/zones/{zone}/disks/{d}", f"disk {d}") is not None]
    if left:
        raise Refused(f"disk(s) {left} remain: delete them by hand (gcloud compute disks delete ... --zone "
                      f"{zone}); the pull-token file is on one of them")
    still = [r["name"] for r in _rule_docs(run, project)]
    if still:
        raise Refused(f"firewall rule(s) {still} of {name} remain after their delete")
    _save_state(run, deleted_at=time.time())
    _say(f"{name} gone and verified: disk(s) {disks} (and with them the pull-token file), {len(rules)} firewall "
         f"rule(s), {removed} conditional grant(s) of run {run}"
         + (f"; {len(drift) + len(bdrift)} field(s) had drifted since up (above, and in the run's record)"
            if drift or bdrift else ""))
    return 0


# ─── CLI ────────────────────────────────────────────────────────────────────

def _zone(v: str) -> str:
    if not re.fullmatch(ZONE_PATTERN, v):
        raise argparse.ArgumentTypeError(f"{v!r} is not a zone (e.g. {DEFAULT_ZONE})")
    return v


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="bench.vm606", description="the paired #606 launch from a disposable GCE VM "
                                                                 "(see the module doc)")
    sub = ap.add_subparsers(dest="cmd", required=True)

    def common(p, *, yes=True, place=False):
        p.add_argument("--run", required=True, help=f"the launch's name; the VM is {VM_PREFIX}<run>")
        if place:
            # up only: every later subcommand reads the run's project and zone from up's record, never a flag
            p.add_argument("--project", default=None, help=f"default {DEFAULT_PROJECT} (a resumed up: the record's)")
            p.add_argument("--zone", default=None, type=_zone,
                           help=f"the VM's zone, recorded for the run; default {DEFAULT_ZONE} (a resumed up: the "
                                f"record's)")
        if yes:
            p.add_argument("--yes", action="store_true", help="actually do it (default: dry run)")

    p = sub.add_parser("plan-iam", help="the orchestrator SA's roles, derived from the code (prints only)")
    p.add_argument("--project", default=DEFAULT_PROJECT)
    p.add_argument("--bench-dir", default=str(BENCH_DIR), help=argparse.SUPPRESS)
    p.set_defaults(func=cmd_plan_iam)

    p = sub.add_parser("node-sa", help="run 26h: the bench clusters' node SA, its reaper role and its project "
                                       "bindings (bench.gke declares them), made when absent and read back (dry run "
                                       "unless --yes)")
    p.add_argument("--project", default=DEFAULT_PROJECT)
    p.add_argument("--yes", action="store_true", help="actually do it (default: dry run)")
    p.set_defaults(func=cmd_node_sa)

    p = sub.add_parser("up",help="the run's grants and SSH rules, the VM; wait for its bootstrap")
    common(p, place=True)
    p.add_argument("--ttl-hours", type=int, default=None,
                   help="the VM deletes itself, and its grants expire, after this: the run's TTL + the hours fetch "
                        "may wait")
    p.add_argument("--ssh-ready-timeout-s", type=int, default=300,
                   help="how long a booting VM's SSH may stay unanswered")
    p.add_argument("--bootstrap-timeout-s", type=int, default=1200)
    p.add_argument("--poll-s", type=float, default=15, help=argparse.SUPPRESS)
    p.add_argument("--env-file", required=True,
                   help="the env file the launch will take (#1395: the installer chart it installs is checked "
                        "on the laptop before anything is made)")
    p.add_argument("--single", default=None, metavar="L", help=SINGLE_HELP)
    p.set_defaults(func=cmd_up)

    p = sub.add_parser("push-secret", help="copy the ghcr pull-token file to the VM (never read)")
    common(p)
    p.set_defaults(func=cmd_push_secret)

    p = sub.add_parser("launch", help="clone at the bench SHA and start the launch (a pair, or one arm), detached")
    p.add_argument("--single", default=None, metavar="L", help=SINGLE_HELP)
    common(p)
    p.add_argument("--bench-sha", required=True)
    p.add_argument("--bench-zone", required=True, type=_zone,
                   help="the bench clusters' zone, handed to run606_pair.sh as ZONE (the VM's is up's --zone)")
    p.add_argument("--env-file", required=True, help="the laptop launcher's variables, KEY=VALUE per line")
    p.add_argument("--pin-manifest", required=True)
    p.add_argument("--pin-sha256", required=True)
    p.add_argument("--repo-url", default=REPO_URL, help=argparse.SUPPRESS)
    p.add_argument("--prepare-timeout-s", type=int, default=3600)
    p.add_argument("--started-timeout-s", type=int, default=900,
                   help="how long every run may take to log its run budget (its paid-only checks passed)")
    p.set_defaults(func=cmd_launch)

    p = sub.add_parser("status", help="the launcher's log tail, its liveness, the VM's time left")
    common(p, yes=False)
    p.add_argument("--lines", type=int, default=40)
    p.set_defaults(func=cmd_status)

    p = sub.add_parser("fetch", help="copy the run and evidence directories back, verified: from the evidence "
                                     "bucket what it holds, over scp the rest")
    common(p, yes=False)
    p.add_argument("--launch-id", default=None, help="the launch's id in the bucket (runs/<id>/), when it holds "
                                                     "more than one of this launch's name")
    p.set_defaults(func=cmd_fetch)

    p = sub.add_parser("fetch-evidence", help="#1390: download a launch's durable copy from the evidence bucket, "
                                              "verified, and re-run its statistics from it (offline)")
    p.add_argument("--launch", required=True, help="the launch id (PAIR_RUN_ID, the bucket's runs/<id>/)")
    p.add_argument("--project", default=DEFAULT_PROJECT)
    p.add_argument("--dest", default=None, help="default: <data root>/runs/606/durable-<launch>")
    p.set_defaults(func=cmd_fetch_evidence)

    p = sub.add_parser("bucket", help="#1390: ensure the evidence bucket (create when absent) and verify every "
                                      "property it must have (up does it first)")
    p.add_argument("--project", default=DEFAULT_PROJECT)
    p.add_argument("--yes", action="store_true", help="actually do it (default: dry run)")
    p.set_defaults(func=cmd_bucket)

    p = sub.add_parser("reap", help="#1383: delete the SSH rules of earlier runs whose recorded expiry has passed "
                                    "and whose VM is gone (every up does it first), each verified")
    p.add_argument("--project", default=DEFAULT_PROJECT)
    p.add_argument("--yes", action="store_true", help="actually do it (default: dry run)")
    p.set_defaults(func=cmd_reap)

    p = sub.add_parser("down", help="delete the VM, its disk, its firewall rules and its grants, verified")
    common(p)
    p.add_argument("--discard-unfetched", action="store_true")
    p.add_argument("--skip-launcher-check", action="store_true")
    p.set_defaults(func=cmd_down)

    a = ap.parse_args(argv)
    try:
        with gcevm.call_bound(GCLOUD_TIMEOUT_S):
            return a.func(a)
    except Refused as e:
        print(f"refusing: {e}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
