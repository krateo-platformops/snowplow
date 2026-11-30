# The candidate arm (#1656 part B)

A scheduling change gets its paired throughput run BEFORE it merges (owner ruling, 2026-11-29). A paired run therefore
may measure a reviewed, unmerged PR build: a **candidate arm**. Images are built and tagged from main only, so nothing is
published anywhere: the bench BUILDS the candidate image itself, privately, for the run. The baseline arm stays a release
arm (condition 3 of the kit: the tag's peeled commit on main, the anonymous ghcr digest, the revision label).

## Declaring a candidate arm

Per arm label `L`, in the env file, beside `SNOWPLOW_TAG_L`:

| variable | value |
|---|---|
| `CANDIDATE_RECORD_L` | `candidate.json` from `verify`, as ONE JSON line (`verify` prints it): the only evidence the build takes |
| `CANDIDATE_PRS_L` | the PR numbers, space separated; must equal the record's |
| `CANDIDATE_COMMIT_L` | the candidate commit, 40 hex; must equal the record's |
| `SNOWPLOW_TAG_L` | the same commit |

NOT in the env file (refused if present): `EXPECTED_IMAGE_DIGEST_L`, `SNOWPLOW_IMAGE_REGISTRY_L`,
`SNOWPLOW_IMAGE_REPOSITORY_L`, `CANDIDATE_REGISTRY`. The build makes the digest; the run's registry gives the others
(`vm606 launch` hands the launcher `CANDIDATE_REGISTRY` from the run's record, and refuses a record verified for another run).
A candidate arm is never in `REPLICA_PAIR`. An arm with none of the candidate variables is a release arm; its installer values
are byte-identical to before.

## Three steps, and ONE path from the first to the second

1. **Live conditions, before `up`** (`python3 -m bench.candidate verify --run <vm606 run> --baseline-tag <the baseline arm's
   SNOWPLOW_TAG> --prs "1648 1654" --commit <merge sha> --repo-dir <scratch checkout> --out candidate.json`; the kit's conditions
   call it in place of condition 3 for that arm). Exit 0 only when all hold; anything unread is a failure.
   0. the baseline tag peels to a commit that is on main;
   1. each PR is open, its head is a branch of this repository (never a fork), **its base is main** (a stacked PR carries another
      branch's unreviewed commits: refused, single or combined), and its head carries no main commit the baseline lacks (it leaves
      main at the baseline or older);
   2. each PR's live head SHA is passed by the **latest** reviewer verdict comment at that SHA (an OWNER / MEMBER / COLLABORATOR
      comment, read in comment-creation order; an edit never moves a comment, `updated_at` is not read). The form each PR passed
      with is recorded in `candidate.json`, the pair record and the verdict; a later `BLOCKED` or `FAIL` without a code pass
      withdraws an earlier pass, a later PASS restores it, in either order. **The verdict format reviewers must post** (exact,
      case-sensitive, the full 40-hex SHA; anything else in the comment is free prose and is never parsed):
      - **line 1** (the comment's first non-empty line) is exactly one of `PASS at <40-hex>`, `BLOCKED at <40-hex>` or
        `FAIL at <40-hex>`, optionally wrapped in one balanced `**...**`, and nothing else on the line;
      - **code pass**, for a PR held open only for the paired run: a separate line, exactly `code: PASS at <40-hex>`, optionally
        `**...**`-wrapped, and nothing else on the line. It names its own SHA (it is self-contained; the first line's SHA is not
        borrowed). A `BLOCKED` / `FAIL` comment carrying it counts as a code pass;
      - a quoted (`>`) or list-marked line, an indented line, trailing words on the line, a short SHA or other emphasis is not a
        verdict;
   3. the candidate commit is **always** a merge commit whose first parent is **equal to the baseline commit** (the peeled commit of
      the baseline arm's `SNOWPLOW_TAG`, not merely an ancestor of main) and whose other parents are exactly the PASS heads, with a
      tree equal to the clean merge of them (`git merge-tree`). So the pair differs by exactly the named PRs and the candidate has
      no code of its own. One rule for one or many PRs, chosen over "a single PR may be its bare head": a bare head could carry
      main commits the baseline lacks, and proving otherwise needs this same merge. **Where the merge commit lives:** on a branch named
      `bench/candidate-<run>` in this repository (the run is the vm606 run, e.g. `bench/candidate-run34`), pushed by hand; the
      build fetches it from there. Never a version-shaped tag (`N.N.N` tags are release tags and publish images), and never a PR
      opened from it. Pushing a branch triggers no workflow here (the repository's workflows run on `pull_request` and on release
      tags, not on a push to a branch), so the commit publishes nothing and is never built by CI. Delete the branch with the run.
2. **The build, on the run's own VM, before any cluster** (`python3 -m bench.candidate build --record-json ...`, called by
   `candidate_build` in `run606_arm.sh` from both launchers). It takes ONLY `candidate.json`; its `run` must be the registry's run.
   Clone at exactly the record's commit (HEAD must be it), `sudo -n podman build` with the commit's `go/snowplow/Dockerfile`,
   `COMMIT_HASH=<commit>` and `org.opencontainers.image.revision=<commit>` (single-arch linux/amd64), push to the run's registry, then
   READ THE PUSHED IMAGE BACK through the registry API: its digest must be the pushed one and its revision label the commit. The digest
   (`candidate-build-<L>.json`, kind `candidate_build/1`) becomes the arm's `EXPECTED_IMAGE_DIGEST`, so `digest_gate` proves the pods run
   exactly it. A launcher's dry pass builds nothing (an all-zero placeholder digest only the dry gate prints).
   **The build cannot reach the GCE metadata server, and that is proven before the build.** Dockerfile steps run as root with network
   access, and the metadata server would hand them the orchestrator service account's access token, which holds more than the registry
   writer role. GCE serves it on `169.254.169.254` and, to IPv6-enabled VMs, on `fd20:ce::254`, so both are blocked. In order: a podman
   network named `snowplow-bench-build-<run>` is created for the build; `sudo iptables -I FORWARD -d 169.254.169.254 -j REJECT` and
   `sudo ip6tables -I FORWARD -d fd20:ce::254 -j REJECT` are put in place (no build starts if either cannot be); then a throwaway
   container of the Dockerfile's own build image (the first stage's `FROM`, read past `--platform=...` and other flags), ON THAT
   NETWORK, runs three `curl` probes: a POSITIVE CONTROL that must reach `https://proxy.golang.org/` within 10 s (the Go module proxy
   the build needs anyway, so "no network at all" can never read as "blocked", and a slow proxy does not refuse a build), and the two
   metadata addresses within 3 s, each of which must fail. The accepted exit codes for "blocked" are curl 7 (could not connect: the
   REJECT rule, and also "network is unreachable" when the network has no IPv6 route) and 28 (timed out), for both addresses. The
   build refuses if the probe cannot run (podman or curl failing, exit 125-127), if the control fails, if either metadata address
   answers, or if either exit is any other code. Only then does `podman build --network snowplow-bench-build-<run>` start;
   `metadata.google.internal` and `metadata` also resolve to a dead address inside it (`--add-host`).
   The record's `metadata_server_blocked_during_build` and `block_probe` (network, image, the control's and both metadata curl exit codes, the accepted codes) come from the probe,
   never a constant. The rule judges forwarded traffic, that is the build's containers, and not the VM's own, so the host's gcloud keeps
   its credential. The push credential is read AFTER the build, outside it (`gcloud auth print-access-token`, on the host), used through
   a registry auth file in a scratch directory that is removed, and never put in an argv. Both rules and the network are removed when the
   build ends. The VM's startup script installs `podman` and `iptables` (which brings `ip6tables`), and `up` for a candidate run refuses a
   VM whose bootstrap marker lacks any of the three, so a missing tool fails the bring-up, not the build.
   podman runs through `sudo -n` (OS Login's admin role): a rootless podman needs subuid ranges an OS Login user lacks.
3. **Offline declaration check** in every launcher, `vm606` and `run606.sh`'s dry pass (`python3 -m bench.candidate check-env`;
   unbuilt in the env file, built once the registry, repository and digest are set): the declaration and its record are whole and
   consistent. It proves no live fact.

## The registry and its identity scope (`bench/vm606.py`)

Made by `up` ONLY when the env file declares a candidate arm; deleted and verified absent by `down`; swept by `reap` (and
every `up`) once expired. Artifact Registry repository `snowplow-bench-<run>` (Docker) in the bench cluster's region, labelled
`owner`, `run`, `ttl-hours`, `expires-at`. IAM is REPOSITORY-level only and UNCONDITIONAL (Artifact Registry repositories take no IAM condition: run 34's probe, "INVALID_ARGUMENT: Can't
set conditional policy on this resource"; the repository's own lifetime bounds the bindings: `down` deletes it, `reap` sweeps it by its
`expires-at` label, and any failure after the create deletes it again):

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

### How long the repository lives

It persists until `down`, `reap` or the next `up` (the sweep that deletes registries past their `expires-at` label). Nothing else
deletes it. As a backstop the repository gets a cleanup policy (one policy: delete versions older than the run's lifetime), set by its OWN
command right after the create: `gcloud artifacts repositories set-cleanup-policies REPO --project P --location L --policy FILE
--no-dry-run` (`repositories create` has no cleanup flag: run 34's `up` refused on `--cleanup-policies`, #1676), then read back with
`list-cleanup-policies --format json` and required to be exactly that one policy. If it cannot be set or does not read back, `up`
deletes the repository it just made and refuses. It is only a backstop: Artifact Registry evaluates cleanup policies on its own
schedule (about daily), it removes image versions and never the repository. The shape of `list-cleanup-policies`' answer is not
proven offline (the read-back accepts a list or the API's map of id to policy; anything else refuses `up`).

## Cost (kit README line; an estimate, not measured)

Artifact Registry storage is about US$0.10 per GB-month; the image (distroless plus one Go binary) is roughly 50 to 100 MB and
lives hours: well under US$0.01. Same-region pulls cost no egress. The build runs on the orchestrator VM the run already pays
for: a few minutes of e2-standard-8, about US$0.01 to 0.03, plus the Go module download over the VM's existing internet egress.
No second VM, no Cloud Build, nothing on ghcr.

## What the evidence says

`pair.json` / `single.json` name the arm (`runs.L.candidate`: PRs, commit, the baseline tag and commit, the form each PR passed with,
registry, repository; the verdict's lines say `PR #n at <head> passed with PASS at` or `code: PASS`); the `runs:` line of the pair
log says `CANDIDATE PRs ... at <sha> built into <repository>`; every paired verdict carries `candidate_arms` (report only,
never changes PASS/FAIL) and the pair log prints its lines. `durable rejudge` reads the same record from `plan/pair.json`.

## Not proven offline

Everything here is tested with fakes and shims. Four things only a real run shows: that the podman build and push work on the
VM (packages from apt at bootstrap); that the FORWARD rule and the probe behave as the shims say on the VM's real podman network (netavark): the
probe must see the metadata server fail and the Go module proxy answer (the build refuses otherwise, before any image exists); that the snowplow node pool's default scopes
(`devstorage.read_only`) let the nodes pull from Artifact Registry (the digest gate is the proof, before any load); and the real
registry API's answers to the read-back, and the shape of `list-cleanup-policies`' answer (the policy read-back).
