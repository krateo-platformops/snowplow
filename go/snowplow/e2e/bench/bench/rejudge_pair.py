"""Judge a FETCHED pair again with the per-phase cluster-operations rule (#1710), offline.

    python3 -m bench.rejudge_pair <pair dir> --a-dir <arm A's run dir> --b-dir <arm B's run dir> --out <NEW file>

`<pair dir>` is the launch's own directory (pair.json and paired-verdict-<A>-<B>.json); the arms' run dirs hold
each arm's verdict.json and its k6 streams. Both are read, never written: `--out` is a NEW file, and the command
refuses a path that already exists, that is a paired-verdict of the pair dir, or that is an arm's verdict.json.
The pair is judged by `custlat pair` exactly as run606_stats.sh calls it (the baseline and the candidate from
pair.json, each arm's digest, the committed replica file unless --replica, pair.json as the launch's record); the
only difference from the original is bench/clusterops.py's rule, which custlat applies from each arm's own recorded
operations, customer windows and span (a verdict written before #1710 included). The new file is the pair verdict
plus `rejudged`: what it was judged from, the original verdict's sha256 and its verdict, and the argv. Exit code
as `custlat pair`s (PASS 0, FAIL 1, INVALID 3, INCONCLUSIVE 4, PARTIAL 5).
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import io
import json
import os
import sys

HERE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
COMMITTED_REPLICA = os.path.join(HERE, "customer_latency_replica_runs12_13.json")


def _sha(path: str) -> str | None:
    try:
        with open(path, "rb") as fh:
            return hashlib.sha256(fh.read()).hexdigest()
    except OSError:
        return None


def table(v: dict) -> list[str]:
    """The per-cell result lines and the pair verdict, as text."""
    out = [f"{c.get('result'):<12} {c.get('phase')} {c.get('metric')}"
           + ("" if c.get("judged") else "  (shown, not judged)") for c in v.get("cells") or []
           if c.get("judged") or c.get("result") == "INVALID"]
    gate = v.get("cluster_operations_gate") or {}
    out.append(f"INVALID cells: {', '.join(gate.get('invalid_cells') or {}) or 'none'}; "
               f"judged: {', '.join(gate.get('judged_cells') or []) or 'see checks'}")
    out.append(f"pair verdict: {v.get('verdict')}")
    return out


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="python3 -m bench.rejudge_pair")
    ap.add_argument("pair_dir")
    ap.add_argument("--a-dir", required=True, help="the baseline arm's run dir (verdict.json, k6/, browser/)")
    ap.add_argument("--b-dir", required=True, help="the candidate arm's run dir")
    ap.add_argument("--out", required=True, help="the NEW verdict file; never an existing one")
    ap.add_argument("--replica", default=COMMITTED_REPLICA)
    ap.add_argument("--launch", default=None, help="the launch id an in-run replica recorded, if any")
    a = ap.parse_args(argv)
    out = os.path.abspath(a.out)
    pd = os.path.abspath(a.pair_dir)
    protected = {os.path.join(os.path.abspath(d), "verdict.json") for d in (a.a_dir, a.b_dir)}
    if (os.path.exists(out) or os.path.dirname(out) == pd and os.path.basename(out).startswith("paired-verdict")
            or out in protected):
        print(f"rejudge_pair: REFUSED: {out} exists, or is a verdict of the run: --out must be a new file",
              file=sys.stderr)
        return 2
    try:
        with open(os.path.join(pd, "pair.json")) as fh:
            rec = json.load(fh)
        pr = rec["pairs"][0]
        la, lb = pr["baseline"], pr["candidate"]
        da, db = rec["runs"][la]["digest"], rec["runs"][lb]["digest"]
    except (OSError, ValueError, KeyError, IndexError, TypeError) as e:
        print(f"rejudge_pair: REFUSED: {pd}/pair.json does not name the pair's runs and digests "
              f"({type(e).__name__}: {e})", file=sys.stderr)
        return 2
    original = os.path.join(pd, f"paired-verdict-{la}-{lb}.json")
    orig = None
    try:
        with open(original) as fh:
            orig = json.load(fh).get("verdict")
    except (OSError, ValueError, AttributeError):
        pass
    argv_c = ["pair", "--a", os.path.join(a.a_dir, "verdict.json"), "--b", os.path.join(a.b_dir, "verdict.json"),
              "--a-dir", a.a_dir, "--b-dir", a.b_dir, "--replica", a.replica, "--expect-a", da, "--expect-b", db,
              "--a-label", la, "--b-label", lb, "--record", os.path.join(pd, "pair.json"),
              *(["--launch", a.launch] if a.launch else [])]
    print("rejudge_pair: python3 -m bench.custlat " + " ".join(argv_c), file=sys.stderr, flush=True)
    from bench import custlat
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        rc = custlat.main(argv_c)
    v = json.loads(buf.getvalue())
    v["rejudged"] = {"rule": "#1710: GKE control-plane operations judged per gate phase (bench/clusterops.py)",
                     "original_verdict_file": original, "original_sha256": _sha(original), "original_verdict": orig,
                     "arms": {"a": {"label": la, "dir": a.a_dir, "verdict_sha256": _sha(os.path.join(a.a_dir, "verdict.json"))},
                              "b": {"label": lb, "dir": a.b_dir, "verdict_sha256": _sha(os.path.join(a.b_dir, "verdict.json"))}},
                     "argv": argv_c}
    with open(out + ".part", "w") as fh:
        json.dump(v, fh, indent=1, default=str)
    os.replace(out + ".part", out)
    for ln in table(v):
        print(ln, file=sys.stderr)
    return rc


if __name__ == "__main__":
    sys.exit(main())
