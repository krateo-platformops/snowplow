"""#1702: the schema's DEFAULTS, applied the way the API server applies them (structural defaulting), offline.

Run 34 attempt 6 failed at `platform` because the installer's values.schema.json default for `componentValues.builder-gate.instances` (3
entries) never applied: a structural default fills a field only when its PARENT exists, and the bench's Installer CR had no builder-gate
section. A chart's own `fail` (builder-gate gate.yaml:27: ".Values.instances is empty") then refused the render.

THE RULE has two steps, as the cluster has them. STEP 1, WHAT CRD THE SCHEMA BECOMES: a composition's CRD (and the Installer's, which is itself
a composition of the installer chart) is GENERATED from the chart's values.schema.json by plumbing crdgen (core-provider calls it), and the generator
decides which objects are closed: (a) a node with `properties` is a closed object (plumbing crdgen/transpile.go:376-377 -> fillObject :446-485);
(b) `properties` + an `additionalProperties` SCHEMA is "keep properties + preserve-unknown" (:466-473): the extra keys are kept, untouched; (c) an
`additionalProperties` schema without `properties` is a pure map whose values are typed by it (:474-479); (d) `additionalProperties: true` is
preserve-unknown (:481-482); (e) a typed object with NO properties is an OPEN object, x-kubernetes-preserve-unknown-fields, unless its
`additionalProperties` is `false`, which is the one empty CLOSED object (:386-397, the comment "Typed object with no declared properties -> open
object (accept arbitrary content)"); (f) a node with no usable type is any value (:405-417, untyped :962-978); `["T","null"]` is `nullable`
(:340-342). STEP 2, THE API SERVER on that CRD (k8s.io/apiextensions-apiserver pkg/apiserver/schema/pruning and defaulting): a key a CLOSED object
does not declare is PRUNED (so the installer's rendered spec carries fields -- hitlApproval, rollGuard, vertexAI, agentgateway on the agent
charts -- the chart never receives); a `null` is dropped unless the node is nullable; every property the schema gives a `default` and the object lacks
is set to a deep copy of it; then each property the object holds, the defaulted ones included, is processed by its own schema; a pure map's values
by its additionalProperties schema; `items` every list element. A property with no default is never created, and an object that is absent is
never created for the sake of its children's defaults: that is the whole reason attempt 6 failed.

NOT HANDLED (said, never approximated): `allOf` / `anyOf` / `oneOf` / `$ref` (crdgen inlines none of them into a structural schema's defaults;
a chart that relies on one is not defaulted by them here), `x-kubernetes-preserve-unknown-fields` in the SOURCE schema is honoured as the generator keeps it (fields kept), x-kubernetes-validations (CEL)
are not evaluated, and a value whose schema has no `type` and no `properties` is kept as it is (:405-417).
"""

from __future__ import annotations

import copy


def apply_defaults(value, schema):
    """A deep copy of `value` defaulted by `schema` (module doc). A scalar, or a value whose schema is not a map, comes back as it is."""
    return _walk(copy.deepcopy(value), schema)


def _closed(schema: dict, props: dict, extra) -> bool:
    """Whether the CRD generated from this object schema prunes the keys it does not declare (the module doc, step 1)."""
    if schema.get("x-kubernetes-preserve-unknown-fields") is True:
        return False
    if props:                                              # (a): closed, unless (b) an additionalProperties schema or (d) true keeps the extras
        return extra is not True and not isinstance(extra, dict)
    return schema.get("type") == "object" and extra is False   # (e): a bare typed object is open; only additionalProperties:false closes it


def _nullable(sub) -> bool:
    typ = sub.get("type") if isinstance(sub, dict) else None
    return isinstance(sub, dict) and (sub.get("nullable") is True or (isinstance(typ, list) and "null" in typ))


def _walk(value, schema):
    if not isinstance(schema, dict):
        return value
    if isinstance(value, dict):
        props = schema.get("properties") if isinstance(schema.get("properties"), dict) else {}
        extra = schema.get("additionalProperties")
        if _closed(schema, props, extra):
            for k in [k for k in value if k not in props]:
                del value[k]
        for k in [k for k, v in value.items() if v is None]:
            if not _nullable(props.get(k)):
                del value[k]
        for k, sub in props.items():
            if isinstance(sub, dict) and k not in value and "default" in sub:
                value[k] = copy.deepcopy(sub["default"])
        for k in list(value):
            if k in props:
                value[k] = _walk(value[k], props[k])
            elif isinstance(extra, dict) and not props:    # (c) a pure map; with properties (b) the extras are kept untouched
                value[k] = _walk(value[k], extra)
        return value
    if isinstance(value, list) and isinstance(schema.get("items"), dict):
        return [_walk(x, schema["items"]) for x in value]
    return value


def changes(before, after, path: str = "") -> list[str]:
    """The paths `after` holds that `before` does not (a default that was set), as "path=value", one per leaf."""
    out = []
    if isinstance(after, dict):
        for k, v in after.items():
            sub = f"{path}.{k}" if path else k
            if not isinstance(before, dict) or k not in before:
                out.append(f"{sub}={v!r}")
            else:
                out += changes(before[k], v, sub)
    elif isinstance(after, list) and isinstance(before, list):
        for i, v in enumerate(after[:len(before)]):
            out += changes(before[i], v, f"{path}[{i}]")
    return out
