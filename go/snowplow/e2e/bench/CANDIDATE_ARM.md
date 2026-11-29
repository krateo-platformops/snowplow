# The candidate arm (#1656 part B)

A scheduling change gets its paired throughput run BEFORE it merges (owner ruling, 2026-11-29). A paired run therefore
may measure a reviewed, unmerged PR build: a **candidate arm**. Images are built and tagged from main only, so nothing is
published anywhere: the bench BUILDS the candidate image itself, privately, for the run. The baseline arm stays a release
arm (condition 3 of the kit: the tag's peeled commit on main, the anonymous ghcr digest, the revision label).

## Declaring a candidate arm

Per arm label `L`, in the env file, beside `SNOWPLOW_TAG_L`:

| variable | value |
|---|---|
| `CANDIDATE_PRS_L` | the PR numbers in krateo-platformops/snowplow, space separated (`"1648 1654"`) |
| `CANDIDATE_COMMIT_L` | the candidate commit, 40 hex (a PR head, or the verified combined merge) |
| `SNOWPLOW_TAG_L` | the same commit |

NOT in the env file (refused if present): `EXPECTED_IMAGE_DIGEST_L`, `SNOWPLOW_IMAGE_REGISTRY_L`,
`SNOWPLOW_IMAGE_REPOSITORY_L`, `CANDIDATE_REGISTRY`. The build makes the digest; the run's registry gives the others
(`vm606 launch` hands the launcher `CANDIDATE_REGISTRY` from the run's record). A candidate arm is never in `REPLICA_PAIR`
(an A/A replica runs one release image twice). An arm with none of the candidate variables is a release arm; its installer
values are byte-identical to before.

## Three steps

1. **Live conditions, before `up`** (`python3 -m bench.candidate verify --prs "1648 1654" --commit <sha> --repo-dir <scratch
   checkout> --out candidate.json`; the kit's conditions call it in place of condition 3 for that arm). Exit 0 only when all hold.
   1. each PR is open and its head is a branch of this repository (never a fork);
   2. its live head SHA has a reviewer comment (OWNER / MEMBER / COLLABORATOR) starting `PASS at <full sha>`; a PR held
      open only for the measurement may carry a line `code: PASS at <full sha>` instead;
   3. the candidate commit is that head (one PR), or a merge commit whose parents are main (first) and exactly those PASS
      heads, whose tree equals the clean merge of them (`git merge-tree`): a combined candidate has no code of its own.
   Anything that could not be read is a failure. `candidate.json` records the commit and its tree. A combined merge commit
   must be fetchable from GitHub (a pushed ref of this repository; it publishes nothing).
2. **The build, on the run's own VM, before any cluster** (`python3 -m bench.candidate build`, called by
   `candidate_build` in `run606_arm.sh` from both launchers): clone at exactly the commit (HEAD must be it), `podman build`
   with the commit's `go/snowplow/Dockerfile`, `COMMIT_HASH=<commit>` and `org.opencontainers.image.revision=<commit>`
   (single-arch linux/amd64, what the nodes run), push to the run's registry, then READ THE PUSHED IMAGE BACK through the
   registry API with the VM identity's token: its digest must be the pushed one and its revision label the commit. The digest
   (`candidate-build-<L>.json`, kind `candidate_build/1`) becomes the arm's `EXPECTED_IMAGE_DIGEST`, so `digest_gate` proves
   the pods run exactly it. A launcher's dry pass builds nothing (an all-zero placeholder digest only the dry gate prints).
   podman runs through `sudo -n` (OS Login's admin role): a rootless podman needs subuid ranges an OS Login user lacks.
3. **Offline declaration check** in every launcher, `vm606` and `run606.sh`'s dry pass (`python3 -m bench.candidate
   check-env`; unbuilt in the env file, built once the registry, repository and digest are set): whole and consistent. It proves
   no live fact.

## The registry and its identity scope (`bench/vm606.py`)

Made by `up` ONLY when the env file declares a candidate arm; deleted and verified absent by `down`; swept by `reap` (and
every `up`) once expired. Artifact Registry repository `snowplow-bench-<run>` (Docker) in the bench cluster's region, labelled
`owner`, `run`, `ttl-hours`, `expires-at`. IAM is REPOSITORY-level only, under the run's expiring condition:

* the orchestrator SA (the build machine; never `snowplow-build-1`, which holds no identity) gets `roles/artifactregistry.writer`
  on that repository: it can push there and nothing else (it cannot create or delete repositories);
* the bench node SA gets `roles/artifactregistry.reader` on that repository: the nodes read, never write.

No Artifact Registry role is granted on the project. `up` refuses, before anything is made, unless
`artifactregistry.googleapis.com` is enabled in the project (nothing here enables it) and no repository of the run's name exists;
it reads the repository and its policy back (format, labels, exactly the two bindings). `launch` re-reads them before it injects
`CANDIDATE_REGISTRY`. `down` deletes the repository (its images and bindings go with it) and checks it absent by describe and by
the region's unfiltered list; a repository left behind refuses `down` (a leaked registry is a finding). The kit's leak check
should list the region's repositories too: `gcloud artifacts repositories list --project <p> --location <region>` (anything named
`snowplow-bench-*` after `down` is a leak).

## Cost (kit README line; an estimate, not measured)

Artifact Registry storage is about US$0.10 per GB-month; the image (distroless plus one Go binary) is roughly 50 to 100 MB and
lives hours: well under US$0.01. Same-region pulls cost no egress. The build runs on the orchestrator VM the run already pays
for: a few minutes of e2-standard-8, about US$0.01 to 0.03, plus the Go module download over the VM's existing internet egress.
No second VM, no Cloud Build, nothing on ghcr.

## What the evidence says

`pair.json` / `single.json` name the arm (`runs.L.candidate`: PRs, commit, registry, repository); the `runs:` line of the pair
log says `CANDIDATE PRs ... at <sha> built into <repository>`; every paired verdict carries `candidate_arms` (report only,
never changes PASS/FAIL) and the pair log prints its lines. `durable rejudge` reads the same record from `plan/pair.json`.

## Not proven offline

Everything here is tested with fakes and shims. Three things only a real run shows: that the podman build and push work on the
VM (packages from apt at bootstrap), that the snowplow node pool's default scopes (`devstorage.read_only`) let the nodes pull
from Artifact Registry (the digest gate is the proof, before any load), and the real registry API's answers to the read-back.
