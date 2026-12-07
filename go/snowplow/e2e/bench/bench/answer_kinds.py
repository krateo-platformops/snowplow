"""The offline answer-kind check: every ref the pinned charts' widgets declare, held to the kinds the SPA walk models, BEFORE any paid step.

Run 35e died in the in-cluster preflight, on a RESTAction ref answered by a list (bench/load606.py classify_answer, #1765). Nothing before the
cluster fed the walk such an answer, so the no-quota rehearsal could not see it. This check reads what the walk WILL meet from the charts
themselves: the manifests `helm template` renders for every component (bench/chart_render.py, ONE render: its `on_manifests` hook hands them
over), exactly as the composition-dynamic-controller renders them.

WHAT IT CHECKS, per rendered object of group widgets.templates.krateo.io (a widget) and per ref it declares, `spec.resourcesRefs.items[]` and
`spec.resourcesRefsTemplate[].template` (the shapes the portal charts use):
  1. the REF's kind, by load606.ref_kind (the walk's own definition of the ref side): a widget (group widgets.templates.krateo.io) or a RESTAction
     (templates.krateo.io, resource restactions). A ref naming anything else REFUSES, naming the owner and the ref's resource / apiVersion / name.
  (The answer side, load606.object_kind, cannot disagree with a ref offline: an object a ref addresses by group + plural + name has the kind that
  group and plural name. The walk's own both-sides check, load606.classify_answer, decides it on the cluster.)
Only refs the walk FOLLOWS count, decided by the walk's own verb rule (load606.is_get_ref, the predicate extract_refs uses): an action target (verb
DELETE / POST / PUT, e.g. a draft's ConfigMap) is counted under `not_get` and never classified.
The kind depends only on apiVersion and resource. A ref whose apiVersion and resource are literal is classified even when its name or namespace
is a jq expression (`${ ... }`, resolved per request by snowplow): it is recorded under `templated_name` as kind-known. Only a ref whose apiVersion
or resource is itself an expression cannot be decided offline: it is listed under `dynamic` with its owner and the templated fields, counted, never
passed as modelled and never silently dropped. A ref to an object no chart renders (a cluster-created CR, or a templated name) is counted under
`external`.

NOT COVERED (said): the SHAPE of a RESTAction's answer (the walk models any JSON status; a form-options RESTAction answering a list is by design,
useFieldOptions requires it), and what a dynamic ref resolves to on the cluster (only the preflight's walk sees that).

    python3 -m bench.chart_render check ... --answer-kinds-out answer-kinds.json      (the registry step's chart render check runs it)
"""

from __future__ import annotations

from bench import load606


def _load_all(text: str) -> list:
    import yaml
    loader = getattr(yaml, "CSafeLoader", yaml.SafeLoader)
    return [d for d in yaml.load_all(text, Loader=loader) if isinstance(d, dict)]


def _templated(v) -> bool:
    """A field that is a jq expression (`${ ... }`, resolved per request by snowplow) or not a string at all."""
    return not isinstance(v, str) or "${" in v


def _group(api_version) -> str:
    return load606._group(api_version)


def _plural(kind: str) -> str:
    from bench import flect_pluralize
    return flect_pluralize.crd_plural(kind)


def refs_of(doc: dict) -> list[dict]:
    """The refs one rendered widget declares: [{"source", "apiVersion", "resource", "name", "namespace", "verb"}]."""
    spec = doc.get("spec") if isinstance(doc.get("spec"), dict) else {}
    out = []
    items = ((spec.get("resourcesRefs") or {}).get("items") or []) if isinstance(spec.get("resourcesRefs"), dict) else []
    for it in items:
        if isinstance(it, dict):
            out.append({"source": "items", **_ref(it)})
    tmpl = spec.get("resourcesRefsTemplate") if isinstance(spec.get("resourcesRefsTemplate"), list) else []
    for t in tmpl:
        body = t.get("template") if isinstance(t, dict) else None
        if isinstance(body, dict):
            out.append({"source": "template", **_ref(body)})
    return out


def _ref(it: dict) -> dict:
    fields = {k: it.get(k) for k in ("apiVersion", "resource", "name", "namespace", "verb")}
    return {**fields, "followed": load606.is_get_ref(it),     # the walk's own verb rule, imported (load606.is_get_ref)
            "templated": [k for k, v in fields.items() if v is not None and _templated(v)]}


def check(manifests: dict[str, str]) -> dict:
    """The record over {component name: rendered manifests}: {"kind": "answer_kinds_check", "ok", "widgets", "refs", "by_kind", "refused", "dynamic",
    "external"}. A manifest that is not YAML is a refusal of that component (never skipped)."""
    rendered, refused, widgets = set(), [], []
    for comp in sorted(manifests):
        try:
            docs = _load_all(manifests[comp])
        except Exception as e:  # noqa: BLE001 - yaml's own errors
            refused.append({"component": comp, "owner": "(manifest)", "why": f"the rendered manifests are not YAML ({type(e).__name__})"})
            continue
        for d in docs:
            meta = d.get("metadata") if isinstance(d.get("metadata"), dict) else {}
            api, kind = d.get("apiVersion"), d.get("kind")
            if isinstance(api, str) and isinstance(kind, str) and isinstance(meta.get("name"), str):
                rendered.add((_group(api), _plural(kind), meta["name"], meta.get("namespace") or ""))
            if load606.object_kind(api, kind) == load606.WIDGET:
                widgets.append((comp, d))
    by_kind: dict[str, int] = {}
    dynamic, templated_name, external, nrefs, not_get, restactions = [], [], 0, 0, 0, set()
    for comp, w in widgets:
        meta = w.get("metadata") or {}
        owner = f"{w.get('kind')}/{meta.get('name')}"
        for r in refs_of(w):
            if "verb" in r["templated"]:
                # the walk follows a ref only if its verb is GET: an expression there is unknowable offline, so it is
                # neither followed nor skipped silently: it refuses, as a ref of no modelled kind does
                refused.append({"component": comp, "owner": owner,
                                "ref": {k: r[k] for k in ("apiVersion", "resource", "name")},
                                "why": "the ref's verb is an expression, so whether the walk follows it is unknown offline"})
                continue
            if not r["followed"]:
                not_get += 1        # an action target (DELETE a draft's ConfigMap): the walk follows GET refs only (load606.is_get_ref)
                continue
            nrefs += 1
            if {"apiVersion", "resource"} & set(r["templated"]):
                # the kind depends only on apiVersion and resource: when either is itself an expression it is unknown offline
                dynamic.append({"component": comp, "owner": owner, "source": r["source"], "templated": r["templated"]})
                continue
            want, why = load606.ref_kind(r["apiVersion"], r["resource"], r["name"])
            if want is None:
                refused.append({"component": comp, "owner": owner,
                                "ref": {k: r[k] for k in ("apiVersion", "resource", "name")}, "why": why})
                continue
            by_kind[want] = by_kind.get(want, 0) + 1
            if r["templated"]:
                # kind KNOWN (apiVersion and resource are literal), only the name / namespace is resolved per request
                templated_name.append({"component": comp, "owner": owner, "source": r["source"], "kind": want,
                                       "templated": r["templated"]})
            elif want == load606.RESTACTION:
                restactions.add((r["apiVersion"], r["resource"], r["name"]))
            if r["templated"] or (_group(r["apiVersion"]), r["resource"], r["name"], r.get("namespace") or "") not in rendered:
                external += 1
    return {"kind": "answer_kinds_check", "ok": not refused, "components": len(manifests), "widgets": len(widgets), "refs": nrefs,
            "by_kind": dict(sorted(by_kind.items())), "refused": refused, "dynamic": dynamic, "templated_name": templated_name,
            "external": external, "not_get": not_get,
            "restactions": [{"apiVersion": a, "resource": r, "name": n} for a, r, n in sorted(restactions)]}


def lines(rec: dict) -> list[str]:
    head = (f"answer kinds: {rec['refs']} GET ref(s) ({rec['not_get']} action ref(s) of another verb are not walked) of {rec['widgets']} rendered widget(s) in {rec['components']} component(s): "
            + ", ".join(f"{n} {k}" for k, n in rec["by_kind"].items()) + f"; {rec['external']} to objects no chart renders; "
            f"{len(rec['templated_name'])} of them with a templated name or namespace (kind known); "
            f"{len(rec['dynamic'])} dynamic (a jq expression in apiVersion or resource: decided only by the preflight's walk); "
            + ("every kind modelled" if rec["ok"] else f"{len(rec['refused'])} REFUSED"))
    return [head] + [f"  {r['component']} {r['owner']}"
                     + (f" -> {r['ref']['resource']} / {r['ref']['apiVersion']} / {r['ref']['name']}" if "ref" in r else "") + f": {r['why']}"
                     for r in rec["refused"]]
