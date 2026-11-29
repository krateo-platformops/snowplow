# The candidate arm (#1656 part B)

A scheduling change gets its paired throughput run BEFORE it merges (owner ruling, 2026-11-29). A paired run therefore
may measure a reviewed, unmerged PR build: a **candidate arm**. The baseline arm stays a release arm (condition 3 of
the kit: the tag's peeled commit on main, the anonymous ghcr digest, the revision label).

## Declaring a candidate arm

Per arm label `L`, in the env file, beside `SNOWPLOW_TAG_L` and `EXPECTED_IMAGE_DIGEST_L`:

| variable | value |
|---|---|
| `CANDIDATE_PRS_L` | the PR numbers in krateo-platformops/snowplow, space separated (`"1648 1654"`) |
| `CANDIDATE_COMMIT_L` | the candidate commit, 40 hex |
| `SNOWPLOW_IMAGE_REPOSITORY_L` | `krateo-platformops/snowplow-candidate` (`bench/candidate.py` `PACKAGE`, the one constant) |
| `SNOWPLOW_TAG_L` | the same commit: the candidate package is tagged by the full SHA only |

All three candidate variables or none. An arm with none is a release arm and its installer values are byte-identical to
before. A candidate arm is never in `REPLICA_PAIR` (an A/A replica runs one release image twice).

## Two checks

* **Live, before a launch** (`python3 -m bench.candidate verify --prs "1648 1654" --commit <sha> --repo-dir <scratch
  checkout> --out candidate.json`; the kit's conditions call it in place of condition 3 for that arm). Exit 0 only when
  all hold, then `candidate.json` (`candidate_arm/1`) holds the verified tag, digest and commit that fill the arm's
  env values.
  1. each PR is open and its head is a branch of this repository (never a fork);
  2. its live head SHA has a reviewer comment (OWNER / MEMBER / COLLABORATOR) starting `PASS at <full sha>`; a PR held
     open only for the measurement may carry a line `code: PASS at <full sha>` instead;
  3. the candidate commit is that head (one PR), or a merge commit whose parents are main (first) and exactly those PASS
     heads, whose tree equals the clean merge of them (`git merge-tree`): a combined candidate has no code of its own;
  4. the digest is resolved from `ghcr.io/krateo-platformops/snowplow-candidate:<commit>` and the image's OCI revision
     label equals the commit.
  Anything that could not be read is a failure. The registry read is anonymous unless the caller gives a bearer provider
  (a private package: the kit passes the bench's read-only pull token at run time; this code reads no credential file).
* **Offline, in every launcher and run606.sh's dry pass** (`python3 -m bench.candidate check-env`, `candidate_check` in
  `run606_arm.sh`; `vm606` checks it on the laptop too): the declaration is whole and consistent. It proves no live fact.

## How the arm runs

`bench/installer_values.py` writes `componentValues.snowplow.image.repository` beside `.image.tag` (the snowplow chart's
own keys). `digest_gate` is unchanged: every snowplow pod's imageID must carry `EXPECTED_IMAGE_DIGEST`, which now comes
from the candidate package.

## What the evidence says

`pair.json` / `single.json` name the arm (`runs.L.candidate`: PRs, commit, package; `runs.L.image_repository`); the
`runs:` line of the pair log says `CANDIDATE PRs ... at <sha> from <package>`; every paired verdict carries
`candidate_arms` (report only, never changes PASS/FAIL) and the pair log prints its lines. `durable rejudge` reads the
same record from `plan/pair.json`.
