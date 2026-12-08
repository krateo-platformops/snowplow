"""#1702: every component the installer will create, RENDERED by its own pinned chart with the values the cluster would give it, before any
paid step.

Run 34 attempt 6 failed at `platform`: builder-gate 1.8.135 refused to render through chart-inspector (400 TemplateRefused: "execution error
at (builder-gate/templates/gate.yaml:27:4): builder-gate: .Values.instances is empty ..."), a chart `fail` that no schema `required` list shows
(bench/spec_required.py, #1694, cannot see it). The CDC asks chart-inspector to render a composition's chart with the composition's spec; the
render happens in a chart's own templates, with the chart's own guards.

WHAT IT DOES, per component of installer_render's record (name, kind, namespace, spec), the spec the installer writes into the composition CR:
  1. the chart: the pin of that name (chart, version, repo else the installer's ociRepo), the archive of THAT version (the cache the
     required-fields check filled, else fetched with the ghcr pull token);
  2. the values: the spec defaulted by the CHART's values.schema.json the way the API server defaults the composition CR (the
     CompositionDefinition's CRD is generated from that schema, so a default applies only where its parent exists:
     bench/schema_defaults.py), plus the global values the composition-dynamic-controller injects: plumbing helm/utils/values.go:37-66
     InjectGlobalValues (v1.7.3) REPLACES values["global"] (SetNestedField(v, gv, "global"): a spec's own `global` never reaches the chart) with {compositionName, compositionNamespace, compositionId, compositionApiVersion,
     compositionGroup, compositionKind, compositionResource, compositionInstalledVersion, gracefullyPaused, krateoNamespace}; the CDC takes the
     spec as the values (values.go:21-35 ValuesFromSpec) and injects the globals before every install and upgrade
     (composition-dynamic-controller internal/composition/composition.go:254-258, 426-431, 684-688, 1194-1198);
  2b. the composition CRD's admission on that defaulted spec: a key the schema `required`s and the spec still lacks is "Required value" (what the
     API server answers on create; bench/spec_required.py holds the same lists on the un-defaulted spec: this one is after the defaults and the
     pruning, so a null, a default and a defaulted parent's children are seen as the cluster sees them);
  3. `helm template <component name> <archive> --namespace <component namespace> -f -` with those values (helm validates them against the chart's
     values.schema.json too: a type or closed-map violation is a refusal as chart-inspector's ValuesSchemaViolation is);
  4. any helm failure REFUSES the launch, naming the component, chart@version and the chart's own error line (bench/errtail.py: the last
     `Error:` line whole).
The check runs in run606.sh's registry step, after the ghcr preflight and the required-fields check: on the VM in every arm's run and in the
dry pass (on the laptop in the rehearsal), before any cluster exists.

WHAT IT COVERS OF THE REQUIRED-FIELDS CHECK'S KNOWN FALSE NEGATIVES (bench/spec_required.py): `null` counted as present (nulls are pruned before
the defaults, as the API server does, so a null is absent here), the children of a required parent whose own default is `{}` (the default is
applied and the render sees what the chart sees), `items` arrays (defaults apply per element and helm validates each element). NOT COVERED:
`allOf` / `oneOf` / `anyOf` / `$ref` (not defaulted here, said in schema_defaults.py; helm's own schema validation still applies them);
CEL `x-kubernetes-validations` (never evaluated, here or by helm); CRD-level `enum`, `pattern` and `format` (the CRD-admission step, 2b, checks
only `required`; helm's own schema validation, step 3, covers `enum`, `pattern` and `type`, `format` only as far as helm's validator does);
`x-kubernetes-preserve-unknown-fields` (kept, not pruned beneath it).

NOT CONFIRMED (said): values the installer derives from the live cluster, `lookup` (empty under helm template), `.Capabilities` (helm template's
built-in set: a guard keyed on a served API, as builder-gate's, does not fire), and a chart that renders differently inside the CDC than under
`helm template` (post-renderers, the release's namespace and UID).

    python3 -m bench.chart_render check --render installer-render.json --installer-pulled D --env-file F --cache-dir C --out chart-render.json
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import os
import subprocess
import sys
import tempfile
import time

from bench import errtail, schema_defaults, spec_required
from bench.noanswer import redact_ref

HELM_BOUND_S = 120
WORKERS = 8
#: plumbing helm/utils/values.go:48-59 (InjectGlobalValues): the keys, in its order
GLOBAL_KEYS = ("compositionName", "compositionNamespace", "compositionId", "compositionApiVersion", "compositionGroup", "compositionKind",
               "compositionResource", "compositionInstalledVersion", "gracefullyPaused", "krateoNamespace")
KRATEO_NAMESPACE = "krateo-system"
Refused = spec_required.Refused


def _kube_version() -> str:
    from bench import ghcr_pull
    return ghcr_pull.KUBE_VERSION


KUBE_VERSION = _kube_version()      # the bench cluster's Kubernetes (GKE 1.36, as 057): oasgen-provider requires kubeVersion >=1.36.0-0


def composition_plural(kind: str) -> str:
    """The `plural` of the composition CRD for this kind, which is what the CDC's discovery returns as compositionResource. core-provider has
    plumbing's crdgen name the CRD `strings.ToLower(flect.Pluralize(Kind))` (plumbing crdgen/transpile.go:1055, `Names.Plural` at :1079; the older
    controller-gen path is the same call, controller-tools pkg/crd/spec.go:66). bench/flect_pluralize.py is that rule (flect v1.0.3, ported and
    held to flect's own output by tests/test_1703_flect_pluralize.py): kind+"s" is wrong for 16 of the 66 kinds, and a list would drift."""
    from bench import flect_pluralize
    if not kind:
        raise Refused("a composition with no kind: its CRD plural cannot be derived")
    return flect_pluralize.crd_plural(kind)


def injected_globals(component: dict) -> dict:
    """The `global` map the CDC injects for this composition (plumbing values.go:48-59), from the component's rendered record. The UID is not
    known before the object exists: a placeholder; the resource is the plural the composition CRD carries (composition_plural)."""
    api = component.get("apiVersion") or "composition.krateo.io/v0-0-0"
    group, _, version = api.partition("/")
    kind = component.get("kind") or ""
    return {"compositionName": component["name"], "compositionNamespace": component.get("namespace") or "",
            "compositionId": "00000000-0000-0000-0000-000000000000", "compositionApiVersion": api, "compositionGroup": group,
            "compositionKind": kind, "compositionResource": composition_plural(kind), "compositionInstalledVersion": version,
            "gracefullyPaused": "false", "krateoNamespace": KRATEO_NAMESPACE}


def values_of(component: dict, schema: dict | None) -> dict:
    """The values the CDC hands the chart: the spec, defaulted by the chart's schema (the composition CRD's), plus the injected globals."""
    spec = component.get("spec") or {}
    vals = schema_defaults.apply_defaults(spec, schema) if isinstance(schema, dict) else dict(spec)
    vals["global"] = injected_globals(component)      # REPLACED, as the CDC does (plumbing InjectGlobalValues: SetNestedField(v, gv, "global")): a spec's own `global` never reaches the chart
    return vals


def helm_template(name: str, archive: bytes, values: dict, namespace: str, helm: str = "helm", bound_s: float = HELM_BOUND_S) -> tuple[bool, str]:
    """(ok, the chart's own error text) of `helm template name archive -n namespace -f -`."""
    ok, why, _ = helm_render(name, archive, values, namespace, helm, bound_s)
    return ok, why


def helm_render(name: str, archive: bytes, values: dict, namespace: str, helm: str = "helm", bound_s: float = HELM_BOUND_S) -> tuple[bool, str, str]:
    """(ok, the chart's own error text, the rendered manifests) of `helm template name archive -n namespace -f -`."""
    with tempfile.TemporaryDirectory(prefix="chart-render-") as d:
        path = os.path.join(d, "chart.tgz")
        with open(path, "wb") as fh:
            fh.write(archive)
        try:
            p = subprocess.run([helm, "template", name, path, "--namespace", namespace or "default", "--kube-version", KUBE_VERSION, "-f", "-"],
                               input=json.dumps(values), capture_output=True, text=True, timeout=bound_s)
        except subprocess.TimeoutExpired:
            return False, f"helm template did not answer within {bound_s:g} s", ""
        except OSError as e:
            return False, f"helm could not run: {e.strerror}", ""
    return p.returncode == 0, errtail.why(p.stderr or p.stdout), (p.stdout if p.returncode == 0 else "")


def check(components: list[dict], pins: list[dict], oci_repo: str, fetch, helm: str = "helm", workers: int = WORKERS,
          on_manifests=None) -> dict:
    """The record of the render of every component: {"ok", "rendered": [{component, chart, seconds}], "failed": [{component, chart, why}],
    Raises Refused for a component with no pin, a pin with no version, a kind whose CRD plural is not known, or a chart that cannot be read
    (never skipped, never counted and passed). `on_manifests(component name, rendered text)`, when given, receives every render that passed
    (the answer-kind check, bench/answer_kinds.py, reads them: ONE render, not a second helm run)."""
    by_name = {p["name"]: p for p in pins}
    jobs = []
    for c in components:
        p = by_name.get(c["name"])
        if p is None:
            raise Refused(f"component {c['name']}: no pin of that name in the installer's component pins")
        if not p.get("version"):
            raise Refused(f"component {c['name']}: its pin has no version, so its chart cannot be fetched and rendered")
        jobs.append((c, spec_required.chart_ref(p, oci_repo)))

    def one(job):
        c, (host, repository, version) = job
        try:
            archive = fetch(host, repository, version)
        except Refused:
            raise
        except Exception as e:  # noqa: BLE001
            raise Refused(redact_ref(f"{c['name']}: its chart oci://{host}/{repository}:{version} could not be read "
                                     f"({type(e).__name__}: {str(e)[:160]})")) from None
        t0 = time.monotonic()
        schema = spec_required.schema_of(archive)
        vals = values_of(c, schema)
        # the composition CRD's admission, as the API server does it on create: after pruning and defaulting, a key the schema `required`s is
        # still absent = "Required value" (run 34 attempt 5: CertManagerIssuers spec.acme). This is what the cluster answers BEFORE any render.
        missing = spec_required.required_errors({k: v for k, v in vals.items() if k != "global"}, schema) if isinstance(schema, dict) else []
        if missing:
            return (c, f"{repository}:{version}", False,
                    "the composition CRD would refuse the CR: " + "; ".join(f"{path}: Required value" for path, _ in missing)
                    + " (after the schema's pruning and defaults)", round(time.monotonic() - t0, 2))
        ok, why, text = helm_render(c["name"], archive, vals, c.get("namespace") or "", helm)
        if ok and on_manifests is not None:
            on_manifests(c["name"], text)
        return c, f"{repository}:{version}", ok, ("" if ok else "helm template refused: " + why), round(time.monotonic() - t0, 2)

    rendered, failed = [], []
    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
        for c, chart, ok, why, secs in ex.map(one, jobs):
            if ok:
                rendered.append({"component": c["name"], "chart": chart, "seconds": secs})
            else:
                failed.append({"component": c["name"], "chart": chart, "why": why,
                               "line": f"{c['name']} ({chart.rsplit('/', 1)[-1]}): {why}"})
    return {"kind": "chart_render_check", "ok": not failed, "components": len(components),
            "rendered": sorted(rendered, key=lambda x: x["component"]), "failed": failed}


def lines(rec: dict) -> list[str]:
    head = (f"chart render check: {len(rec['rendered'])} of {rec['components']} component charts rendered with `helm template` at their pinned "
            f"version, their composition spec defaulted by the chart's schema and the CDC's globals injected; " + ("every render passed" if rec["ok"] else f"{len(rec['failed'])} REFUSED"))
    return [head] + [f["line"] for f in rec["failed"]]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="bench.chart_render")
    sub = ap.add_subparsers(dest="cmd", required=True)
    c = sub.add_parser("check", help="every rendered component's chart, rendered with the values the cluster would give it")
    c.add_argument("--render", required=True, help="bench.installer_render's record (installer-render.json)")
    c.add_argument("--installer-pulled", required=True)
    c.add_argument("--env-file", required=True, help="the ghcr pull token file (by path)")
    c.add_argument("--cache-dir", required=True, help="the chart archives the required-fields check already fetched (shared)")
    c.add_argument("--helm", default="helm")
    c.add_argument("--out", required=True)
    c.add_argument("--answer-kinds-out", default=None, help="also run the answer-kind check over the rendered manifests "
                   "(bench/answer_kinds.py) and write its record here; a ref the SPA walk does not model refuses")
    a = ap.parse_args(argv)
    t0 = time.monotonic()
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

        def fetch_live(host, repository, version):
            if host != ghcr_pull.REGISTRY_HOST:
                raise Refused(redact_ref(f"oci://{host}/{repository}: not on {ghcr_pull.REGISTRY_HOST}, which the pull token "
                                     f"authenticates"))
            return ghcr_pull.fetch_chart(host, repository, version, user, token)[0]
        kept: dict[str, str] = {}
        rec = check(render["components"], pins, oci, spec_required.cached(fetch_live, a.cache_dir), a.helm,
                    on_manifests=kept.__setitem__ if a.answer_kinds_out else None)
    except (Refused, OSError, ValueError, KeyError, ImportError) as e:
        print(f"refusing: {type(e).__name__}: {e}" if not isinstance(e, Refused) else f"refusing: {e}", file=sys.stderr)
        return 2
    rec["seconds"] = round(time.monotonic() - t0, 1)
    with open(a.out, "w", encoding="utf-8") as fh:
        json.dump(rec, fh, indent=1, sort_keys=True)
    print("\n".join(lines(rec)) + f"\nchart render check took {rec['seconds']} s")
    if a.answer_kinds_out and rec["ok"]:
        from bench import answer_kinds
        ak = answer_kinds.check(kept)
        with open(a.answer_kinds_out, "w", encoding="utf-8") as fh:
            json.dump(ak, fh, indent=1, sort_keys=True)
        print("\n".join(answer_kinds.lines(ak)))
        if not ak["ok"]:
            print(f"refusing: {len(ak['refused'])} ref(s) in the rendered charts name a kind the SPA walk does not model, or an object "
                  f"of another kind than the ref names (above): the preflight would refuse the run on the cluster", file=sys.stderr)
            return 2
    if not rec["ok"]:
        print(f"refusing: {len(rec['failed'])} component chart(s) refused to render with the values the cluster would give them (above): "
              f"chart-inspector would answer 400 TemplateRefused on the cluster", file=sys.stderr)
        return 2
    return 0


if __name__ == "__main__":
    sys.exit(main())
