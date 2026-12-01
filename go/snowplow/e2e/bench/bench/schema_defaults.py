"""#1702: the schema's DEFAULTS, applied the way the API server applies them (structural defaulting), offline.

Run 34 attempt 6 failed at `platform` because the installer's values.schema.json default for `componentValues.builder-gate.instances` (3
entries) never applied: a structural default fills a field only when its PARENT exists, and the bench's Installer CR had no builder-gate
section. A chart's own `fail` (builder-gate gate.yaml:27: ".Values.instances is empty") then refused the render.

THE RULE (k8s.io/apiextensions-apiserver pkg/apiserver/schema/defaulting: Default): for an object value with a schema, (0) a key the schema does not
declare is PRUNED when the schema is an OBJECT schema (`type: object`, or it has `properties`, even an empty list: an object with no `properties` at all
loses EVERY field, as the API server prunes it) and is closed (`additionalProperties` neither true nor a schema, no x-kubernetes-preserve-unknown-fields): a CRD generated from a
chart's schema is structural, and the API server drops unknown fields on create, so the installer's rendered spec carries fields
(hitlApproval, rollGuard, vertexAI, agentgateway on the agent charts) the chart never receives, (1) a key whose value is
`null` is dropped unless the schema marks it nullable (the API server prunes nulls of non-nullable fields before it defaults), (2) every
property the schema gives a `default` and the object lacks is set to a deep copy of that default, (3) then each property the object holds, the
defaulted ones included, is defaulted by its own schema; `additionalProperties` that is a schema defaults the other keys, `items` defaults every
list element. A property with no default is never created, and an object that is absent is never created for the sake of its children's
defaults: that is the whole reason attempt 6 failed.

NOT HANDLED (said, never approximated): `allOf` / `anyOf` / `oneOf` / `$ref` (crdgen inlines none of them into a structural schema's defaults;
a chart that relies on one is not defaulted by them here), `x-kubernetes-preserve-unknown-fields` (its fields are kept, as the API server keeps them; nothing beneath it is
pruned), x-kubernetes-validations (CEL) are not evaluated, and a value whose schema has no `type` and no `properties` is kept as it is.
"""

from __future__ import annotations

import copy


def apply_defaults(value, schema):
    """A deep copy of `value` defaulted by `schema` (module doc). A scalar, or a value whose schema is not a map, comes back as it is."""
    return _walk(copy.deepcopy(value), schema)


def _walk(value, schema):
    if not isinstance(schema, dict):
        return value
    if isinstance(value, dict):
        props = schema.get("properties") if isinstance(schema.get("properties"), dict) else {}
        extra = schema.get("additionalProperties")
        is_object = schema.get("type") == "object" or "properties" in schema
        if is_object and extra is not True and not isinstance(extra, dict) and schema.get("x-kubernetes-preserve-unknown-fields") is not True:
            for k in [k for k in value if k not in props]:
                del value[k]
        for k in [k for k, v in value.items() if v is None]:
            sub = props.get(k) if isinstance(props.get(k), dict) else None
            if not (sub and sub.get("nullable") is True):
                del value[k]
        for k, sub in props.items():
            if isinstance(sub, dict) and k not in value and "default" in sub:
                value[k] = copy.deepcopy(sub["default"])
        for k in list(value):
            if k in props:
                value[k] = _walk(value[k], props[k])
            elif isinstance(extra, dict):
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
