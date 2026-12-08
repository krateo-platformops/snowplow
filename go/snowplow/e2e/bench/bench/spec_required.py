"""#1694: every component spec the installer renders, held to its pinned chart's own `required` lists, before any cluster exists.

Run 34 (2026-12-01) paid for two clusters, 55 minutes of `platform`, to learn that the CertManagerIssuers CR the installer applies has no
`spec.acme`: the CRD core-provider generates from the chart's values.schema.json requires `internalCA` and `acme` (chart cert-manager-issuers
0.18.0), and the bench's componentValues named only `acmeDns01.enabled` (057 holds `acme: {}`; the record did not copy empty maps). The offline
render (bench/installer_render.py) reached every guard of the installer's templates and said "66 of 66 rendered, every guard passed": the
installer does not check a spec against the component's schema, the API server does, on the cluster. This module does the API server's
`required` check offline.

WHAT IT CHECKS, per rendered component (installer_render's record: name, kind, spec): the pin of that name (component-pins: chart, version,
repo, else the installer's ociRepo) gives the chart; its `values.schema.json` is read from the chart archive; the spec must hold every key the
schema `required`s, recursively into each object the spec holds. The API server fills a missing key's `default` before it validates, so a
required key whose schema declares a `default` is satisfied; a required key with none is an error, named by component, path and chart
("cert-manager-issuers spec.acme: required by cert-manager-issuers 0.18.0's values.schema.json (required: internalCA, acme), absent").
A chart without a values.schema.json asks nothing. A chart that cannot be read is REFUSED (a spec nothing checks is never a pass).

NOT CHECKED (said, not approximated): types, enums, patterns, bounds, `oneOf`/`anyOf`, `dependentRequired`: the API server checks them too;
this is the check that run 34 needed, the one a rendered spec fails by OMISSION. The charts are read in-process with the ghcr pull token as the
registry step reads them (bench.ghcr_pull.fetch_chart); the archive is the pinned version's.

    python3 -m bench.spec_required check --render installer-render.json --installer-pulled D --env-file F --out spec-required.json
"""

from __future__ import annotations

import argparse
import concurrent.futures
import io
import json
import os
import sys
import tarfile

from bench.noanswer import redact_ref

SCHEMA_FILE = "values.schema.json"
SCHEMA_MAX = 5 * 1024 * 1024         # helm's own file limit
WORKERS = 8


class Refused(Exception):
    pass


def required_errors(spec, schema: dict, path: str = "spec") -> list[tuple[str, list[str]]]:
    """[(path, the schema's required list)] of every required key `spec` lacks, recursively into the objects it holds. A missing key whose
    schema declares a `default` is satisfied (the API server defaults before it validates)."""
    out: list[tuple[str, list[str]]] = []
    if not isinstance(schema, dict) or not isinstance(spec, dict):
        return out
    props = schema.get("properties") if isinstance(schema.get("properties"), dict) else {}
    req = [r for r in (schema.get("required") or []) if isinstance(r, str)]
    for k in req:
        sub = props.get(k) if isinstance(props.get(k), dict) else {}
        if k not in spec and "default" not in sub:
            out.append((f"{path}.{k}", req))
    for k, v in spec.items():
        if isinstance(v, dict) and isinstance(props.get(k), dict):
            out += required_errors(v, props[k], f"{path}.{k}")
    return out


def schema_of(archive: bytes) -> dict | None:
    """The chart's own values.schema.json (the top directory's), or None when it has none."""
    with tarfile.open(fileobj=io.BytesIO(archive), mode="r:gz") as tf:
        best = None
        for m in tf:
            parts = m.name.split("/")
            if m.isfile() and len(parts) == 2 and parts[1] == SCHEMA_FILE:
                best = m
                break
        if best is None:
            return None
        if best.size > SCHEMA_MAX:
            raise Refused(f"{best.name} is {best.size} bytes, past helm's own {SCHEMA_MAX} byte file limit")
        try:
            return json.loads(tf.extractfile(best).read())
        except ValueError:
            raise Refused(f"{best.name} is not JSON") from None


def cached(fetch, cache_dir: str):
    """`fetch` with a directory cache of the archives (one file per host/repository:version): the required-fields check and the render check
    (bench/chart_render.py, #1702) read the same pinned charts once. A cache file is an archive fetch_chart already digest-verified."""
    def get(host: str, repository: str, version: str) -> bytes:
        name = f"{host}_{repository}_{version}".replace("/", "_") + ".tgz"
        path = os.path.join(cache_dir, name)
        try:
            with open(path, "rb") as fh:
                return fh.read()
        except OSError:
            pass
        data = fetch(host, repository, version)
        os.makedirs(cache_dir, exist_ok=True)
        tmp = f"{path}.{os.getpid()}.part"
        with open(tmp, "wb") as fh:
            fh.write(data)
        os.replace(tmp, path)
        return data
    return get


def chart_ref(pin: dict, oci_repo: str) -> tuple[str, str, str]:
    """(registry host, repository path, version) of a pin's chart: its own repo, else the installer's ociRepo."""
    repo = (pin.get("repo") or oci_repo or "").rstrip("/")
    if not repo.startswith("oci://"):
        raise Refused(f"{pin['name']}: its chart repo {redact_ref(repo)!r} is not an OCI repository")
    host, _, base = repo[len("oci://"):].partition("/")
    chart = pin.get("chart") or pin["name"]
    return host, f"{base}/{chart}", str(pin["version"])


def check(components: list[dict], pins: list[dict], oci_repo: str, fetch, workers: int = WORKERS) -> dict:
    """The record of the required-fields check of `components` (installer_render's: name, kind, spec) against the pinned charts'
    schemas. `fetch(host, repository, version) -> archive bytes` (the ghcr fetch with the pull token in production). Raises Refused when
    a component has no pin or a chart cannot be read; `errors` names what a spec lacks."""
    by_name = {p["name"]: p for p in pins}
    jobs, unpinned = [], []
    for c in components:
        p = by_name.get(c["name"])
        if p is None:
            raise Refused(f"component {c['name']}: no pin of that name in the installer's component pins")
        if not p.get("version"):
            unpinned.append(c["name"])          # a pin with no version names no archive to read: said, never silently dropped
            continue
        jobs.append((c, p, chart_ref(p, oci_repo)))

    def one(job):
        c, p, (host, repository, version) = job
        try:
            schema = schema_of(fetch(host, repository, version))
        except Refused:
            raise
        except Exception as e:  # noqa: BLE001  (a registry that did not answer, a corrupt archive: refused, never skipped)
            raise Refused(redact_ref(f"{c['name']}: its chart oci://{host}/{repository}:{version} could not be read "
                                     f"({type(e).__name__}: {str(e)[:160]})")) from None
        return c, p, repository, version, schema

    errors, checked, no_schema = [], [], []
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
        for c, p, repository, version, schema in ex.map(one, jobs):
            name = c["name"]
            if schema is None:
                no_schema.append(name)
                continue
            errs = required_errors(c.get("spec") or {}, schema)
            checked.append({"component": name, "chart": f"{repository}:{version}", "kind": c.get("kind"), "errors": len(errs)})
            for path, req in errs:
                errors.append({"component": name, "kind": c.get("kind"), "path": path, "chart": f"{repository}:{version}",
                               "required": req,
                               "why": f"{name} {path}: required by {repository.rsplit('/', 1)[-1]} {version}'s {SCHEMA_FILE} "
                                      f"(required: {', '.join(req)}), absent, and the schema gives it no default"})
    return {"kind": "spec_required_check", "ok": not errors, "components": len(components), "checked": sorted(checked, key=lambda x: x["component"]),
            "no_schema": sorted(no_schema), "unpinned": sorted(unpinned),
            "errors": errors}


def lines(rec: dict) -> list[str]:
    n = len(rec["checked"])
    head = (f"spec required-fields check: {n} of {rec['components']} rendered component specs held to their pinned chart's "
            f"values.schema.json `required` ({len(rec['no_schema'])} chart(s) without a schema, {len(rec['unpinned'])} pin(s) with no version"
            f"{': ' + ', '.join(rec['unpinned']) if rec['unpinned'] else ''}); "
            + ("every required key is present" if rec["ok"] else f"{len(rec['errors'])} MISSING"))
    return [head] + [e["why"] for e in rec["errors"]]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="bench.spec_required")
    sub = ap.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("check", help="the rendered component specs against their pinned charts' required lists")
    c.add_argument("--render", required=True, help="bench.installer_render's record (installer-render.json)")
    c.add_argument("--installer-pulled", required=True)
    c.add_argument("--env-file", required=True, help="the ghcr pull token file (by path)")
    c.add_argument("--cache-dir", default="", help="a directory the pinned chart archives are cached in (shared with bench.chart_render)")
    c.add_argument("--out", required=True)
    a = ap.parse_args(argv)
    try:
        from bench import ghcr_pull, installer_pins
        import yaml
        with open(a.render, encoding="utf-8") as fh:
            render = json.load(fh)
        if render.get("kind") != "installer_render_check" or render.get("ok") is not True:
            raise Refused(f"{a.render} is not the record of a render that passed")
        root = os.path.join(a.installer_pulled, "installer")
        pins = installer_pins.components(root)
        with open(os.path.join(root, "values.yaml"), encoding="utf-8") as fh:
            oci = (yaml.safe_load(fh) or {}).get("ociRepo") or ""
        user, token = ghcr_pull.creds(a.env_file)

        def fetch(host, repository, version):
            if host != ghcr_pull.REGISTRY_HOST:
                raise Refused(redact_ref(f"oci://{host}/{repository}: not on {ghcr_pull.REGISTRY_HOST}, which the pull token "
                                     f"authenticates"))
            return ghcr_pull.fetch_chart(host, repository, version, user, token)[0]
        rec = check(render["components"], pins, oci, cached(fetch, a.cache_dir) if a.cache_dir else fetch)
    except (Refused, OSError, ValueError, KeyError, ImportError) as e:
        print(f"refusing: {type(e).__name__}: {e}" if not isinstance(e, Refused) else f"refusing: {e}", file=sys.stderr)
        return 2
    with open(a.out, "w", encoding="utf-8") as fh:
        json.dump(rec, fh, indent=1, sort_keys=True)
    print("\n".join(lines(rec)))
    if not rec["ok"]:
        print(f"refusing: {len(rec['errors'])} required key(s) missing from a rendered component spec (above): the API server would "
              f"refuse the CR on the cluster", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
