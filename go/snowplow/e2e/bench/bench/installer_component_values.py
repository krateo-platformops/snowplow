"""#1572: krateo-057's componentValues SWITCHES and SIZES, recorded, and written into the bench's values.

The owner's ruling (2026-11-22): "Switches + sizes, recorded." 057's Installer CR carries
spec.componentValues, and some of them change which workloads and images run: its kagent turns the
per-user tool server on (perUserRbac.enabled) and the upstream tools server off
(kagentapp.kagent-tools.enabled), which the bench's ghcr preflight needs to find kagent's injected pull
secret on a pod. Copying those two by hand would be a special case; this module records every switch
and every size 057 sets, read the same way as its features (bench/installer_features.py, one reading
of the one Installer CR), and the bench's values derive from the record.

WHAT IS RECORDED (component_reading), decided by the installer chart's own values schema at the CR's
version (values.schema.json componentValues), never by a value:
  - a SWITCH: a leaf the schema types `boolean`, or a string whose schema enum is within
    {"true", "false"} (e.g. snowplow.env.OTEL_LOGS_ENABLED);
  - a SIZE: a number or a Kubernetes quantity under a `resources` map, or at a key named for a size
    (SIZE_KEYS: replicaCount, replicas, min/maxReplicas, targetCPUUtilizationPercentage, storage,
    instances).
Everything else is NOT recorded, and the record names it by its path and why, never its value:
endpoints, URLs, hostnames, issuers, groups, identities, credential references (none of them is a
switch or a size), lists, and every key the schema does not name: under a closed map
(additionalProperties: false) "not settable through the installer" (no values file can carry it);
under an open one, a free-form map (installer 0.3.697: agentiko's agents by name, frontend.config,
model-configs.models, a ClickHouse map keyed by user name, ...), whose keys may name identities. Under
a key the schema does not name nothing is descended into: the record names the declared parent and
how many keys it holds, so a free-form key (a user's name, say) can never enter it. Both are named as
fidelity gaps by every check.

THE IDENTITY AND OUTSIDE-SERVICE SWITCHES (IDENTITY_OR_OUTSIDE below): a recorded switch that creates
an identity, grants a named identity rights, or opens or reaches an outside service. The owner's
rulings (2026-11-22): OFF on 057, the bench writes the off value (copied_off); ON on 057, the bench
does not copy it (deviations: no value is written, the chart's or the installer's default stands, as
before #1572). Which is which is read from the record, never listed by hand, and every check says
each one. portal.readerGroups is written by the bench itself (bench/installer_values.py: its base
group), never 057's.

EMPTY MAPS (#1694, the owner's ruling 2026-12-01): a path 057 holds as an EMPTY map is written as an empty map, `{}`. It carries no value,
identity or credential, so "switches and sizes, never a value" is not engaged: it is STRUCTURE, and a component's schema may require it.
Run 34 (2026-12-01) failed at `platform` because 057's `cert-manager-issuers.acme: {}` was not copied: the CRD generated from chart
cert-manager-issuers 0.18.0 requires `spec.acme`, 057's empty map satisfies it (the CRD defaults its inner keys), the bench's absence does not.
The record keeps these paths under not_recorded with AN_EMPTY_MAP as their reason (the record file, and its pinned sha256, are unchanged:
they are not recorded as VALUES, because there is none); empty_paths(rec) reads them and installer_values.py writes each as `{}`.

SCHEMA DEFAULTS FOR WHAT IS NOT RECORDED (#1702, the owner's ruling 2026-12-01): where 057 sets a path the bench does not record (every
not_recorded entry but an empty map, which is written as `{}`), the bench writes the INSTALLER'S OWN values.schema.json default for that path, when
the schema declares one (unrecorded_defaults / fill_unrecorded_defaults). No 057 value is copied, so the 2026-11-22 ruling holds: the default is
the installer's, the same one the API server writes into an Installer CR for a path whose parent exists. The point is the parent: a structural
default fills a field only when its parent object exists, so a component 057 configures only through an unrecorded LIST (builder-gate.instances)
got no section in the bench's CR and none of its defaults. Run 34 attempt 6 failed there: the chart's `fail` (builder-gate gate.yaml:27) refused
an empty instances list. A path with no schema default stays omitted; a path the bench itself writes, or a recorded switch or size, is never
overwritten. Every path filled this way, with the default written, is listed in the output of the values CLI (bench.installer_values --installer-pulled: "installer values: N unrecorded path(s) filled") and in
$OUT/installer-values-defaults.json, and nowhere else: no check re-lists them.

Imports nothing from bench but installer_features' Refused; stdlib + PyYAML.
"""

from __future__ import annotations

import os
import re

RECORD_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "installer_component_values_057.json")
RECORD_KIND = "installer_component_values_057"
SIZE_KEYS = frozenset({"replicaCount", "replicas", "minReplicas", "maxReplicas", "targetCPUUtilizationPercentage",
                       "storage", "instances"})
_QTY = re.compile(r"^[0-9]+(\.[0-9]+)?(m|k|Ki|Mi|Gi|Ti|Pi|M|G|T|P)?$")
SWITCH_STRINGS = frozenset({"true", "false"})
#: The keys a container's ResourceList (resources.limits / resources.requests) may carry, as Kubernetes
#: names them (#1575 review B2): a BARE name only from the standard set, cpu, memory, ephemeral-storage
#: and hugepages-<size>; every other resource is an extended one and Kubernetes requires it to be
#: domain-prefixed (vendor.example/foo). A bare word that is none of these (a user's name, say) is no
#: resource name and is never recorded.
STANDARD_RESOURCES = frozenset({"cpu", "memory", "ephemeral-storage"})
_HUGEPAGES = re.compile(r"^hugepages-[0-9]+(Ki|Mi|Gi|Ti|Pi|Ei|k|M|G|T|P|E)?$")
_EXTENDED_RESOURCE = re.compile(r"^[a-z0-9]([-a-z0-9.]*[a-z0-9])?/[A-Za-z0-9]([-A-Za-z0-9_.]*[A-Za-z0-9])?$")


def resource_name(key: str) -> bool:
    """`key` is a Kubernetes container resource name: a standard one, hugepages-<size>, or an extended
    one (its domain prefix and a '/')."""
    return key in STANDARD_RESOURCES or bool(_HUGEPAGES.fullmatch(key)) or bool(_EXTENDED_RESOURCE.fullmatch(key))


def recordable_resource(key: str) -> bool:
    """A ResourceList key the record can hold: a resource name (resource_name) without a '.', since a
    record path is dot-joined and nest() would split such a key into two (an extended resource with a
    dotted domain, nvidia.com/gpu, stays a named gap: 057 sets none)."""
    return resource_name(key) and "." not in key


def _resource_list(segments: list[str]) -> bool:
    """`segments` is a ResourceList: <...>.resources.limits or <...>.resources.requests."""
    return len(segments) >= 2 and segments[-2] == "resources" and segments[-1] in ("limits", "requests")

NOT_A_SWITCH_OR_SIZE = "neither a switch nor a size (the owner's ruling, 2026-11-22: switches and sizes are recorded)"
A_LIST = "a list (neither a switch nor a size)"
AN_EMPTY_MAP = "an empty map (neither a switch nor a size)"   # the record's reason; the bench still writes the empty map (empty_paths)
NOT_SETTABLE = "not settable through the installer: its values schema rejects {n} key(s) here (a fidelity gap)"
FREE_FORM = ("a free-form map: {n} key(s) the schema does not name, not recorded (a free-form key may name an "
             "identity; a fidelity gap)")

#: The owner's rulings (Diego, 2026-11-22): a recorded switch that creates an identity, grants a named
#: identity rights, or opens or reaches an outside service is copied only OFF. ON on 057 the bench does
#: not copy it (a deviation: no value is written, the chart's or the installer's default stands); OFF on
#: 057 the bench writes the off value, as 057 has it. Decided from the record each time (deviations,
#: copied_off), so a switch 057 turns on later becomes a deviation, never a silent copy.
RULING_ON = "the owner (Diego), 2026-11-22: ON on 057, not copied"
RULING_OFF = "the owner (Diego), 2026-11-22: OFF on 057, copied off"
#: the switches those rulings name: {path: what it does}
IDENTITY_OR_OUTSIDE: dict[str, str] = {
    "portal.enableCyberjokerUser": "creates the cyberjoker demo user (basic auth)",
    "portal.enableAdminUser": "creates the admin user (basic auth, cluster-admin)",
    "portal.enableIncidentResponse": "grants the sre-incident-responder identity cluster rights (ClusterRoleBinding)",
    "agentgateway-policies.stt.enabled": "a speech-to-text route to an outside model provider (Vertex); needs the "
                                         "TLS platform listener the bench has not",
    "agentgateway-policies.tts.enabled": "a text-to-speech route to an outside service (Google Cloud TTS); needs the "
                                         "TLS platform listener the bench has not",
    "agentgateway-policies.mcpEntry.enabled": "opens an internet-facing /mcp route (needs a TLS listener)",
    "agentgateway-policies.cors.enabled": "admits outside browser origins",
    "agentgateway-policies.cors.allowCredentials": "admits outside browser origins with credentials",
    "agentgateway-policies.uiTokenHop.impersonation.enabled": "impersonates a named identity",
    "cert-manager-issuers.acmeDns01.enabled": "an ACME issuer through Let's Encrypt and a DNS provider (outside)",
    "krateo-observability.hyperdxLoadBalancer.enabled": "an outside LoadBalancer for HyperDX",
    "frontend.ingress.enabled": "an outside Ingress",
    "frontend.serviceAccount.create": "creates a ServiceAccount identity",
    "frontend.serviceAccount.automount": "mounts that identity's token",
    "gcp-configconnector.configConnector.enabled": "reaches GCP with a service-account key (configConnector is a "
                                                   "feature deviation too)",
    "keycloak-config-kog.auth.bootstrap.enabled": "bootstraps Keycloak identities",
    # described by the installer's schema from 0.3.705 (0.3.704's #1149), so recorded from the 0.3.707 reading on; the
    # owner (Diego), 2026-11-24: identity switches, by this rule. The keycloak feature was off on 057 then; ON on 057 from 2026-11-30, off on the bench.
    "keycloak-config-kog.restDefinitions.clientoptionalclientscope.enabled": "manages Keycloak clients' scopes",
    "keycloak-config-kog.restDefinitions.clientpolicies.enabled": "manages Keycloak client policies",
    "keycloak-config-kog.restDefinitions.clientprofiles.enabled": "manages Keycloak client profiles",
    "keycloak-config-kog.restDefinitions.clientregistrationpolicy.enabled": "manages who may register Keycloak clients",
    "keycloak-config-kog.restDefinitions.clientscopeprotocolmapper.enabled": "manages what Keycloak tokens carry",
    "keycloak-config-kog.restDefinitions.defaultclientregistrationpolicy.enabled": "manages who may register Keycloak clients",
    "krateo-keycloak-realm.agentRegistration.enabled": "lets agents register Keycloak clients",
    "krateo-keycloak-realm.hermesClient.enabled": "creates a Keycloak client",
    # ON on 057 from the 0.3.735 reading (2026-11-30); the owner (Diego), 2026-11-30: the bench keeps Keycloak and
    # its identity stack off (features.keycloak and features.identityLifecycle are deviations too)
    "krateo-keycloak-realm.ideClient.enabled": "creates a Keycloak client for the IDE",
    "krateo-keycloak-realm.identityLifecycle.enabled": "manages identities in Keycloak (the identity lifecycle)",
    "krateo-keycloak-realm.realm.smtp.enabled": "has the realm send mail through an outside SMTP server",
    "zendesk-kog.plugin.webhookReceiver.enabled": "receives Zendesk's webhooks (outside)",
    "zendesk-kog.restDefinitions.request.enabled": "calls Zendesk (outside)",
    "zendesk-kog.restDefinitions.ticket.enabled": "calls Zendesk (outside)",
    "zendesk-kog.restDefinitions.webhook.enabled": "registers a Zendesk webhook (outside)",
    "zendesk-kog.snowplow.restActions.enabled": "snowplow RESTActions that call Zendesk (outside)",
}


#: Switches read against the ruling and found OUTSIDE it, so copied as 057 has them: {path: why}. Said by
#: every check, so a later reader sees why one is copied while a look-alike above is not.
REVIEWED_COPIED: dict[str, str] = {
    "kagent.perUserRbac.enabled": (
        "the owner (Diego), 2026-11-22: copied, not an identity or rights switch. At kagent 0.1.24 "
        "(templates/cert-replay-tools.yaml) it renders one ServiceAccount `kagent-tools` bound to NO role, the "
        "private tool server's Deployment and Service, and the RemoteMCPServer kagent-tool-server; the tool "
        "server then runs kubectl with each caller's own token through the cert-replay hop, so every call has "
        "that user's rights. It creates no per-user identity and grants no rights, and it turns OFF the upstream "
        "kagent-tools subchart, whose ServiceAccount is bound to a `<fullname>-cluster-admin-role`: less "
        "privilege, not more. frontend.serviceAccount.create stays a deviation: it ADDS a ServiceAccount "
        "identity with its token mounted, replacing none"),
}


#: THE OTLP RECEIVER ON SNOWPLOW'S NODE (#1575; the owner (Diego), 2026-11-22). Snowplow exports to the
#: node-local agent (otel-collector-daemonset, http://$(HOST_IP):4318). The bench taints its snowplow pool
#: (bench/gke.py: dedicated=snowplow:NoSchedule) and the agent tolerates no taint, so on the bench nothing
#: receives on snowplow's node; on 057 (untainted nodes, read 2026-11-22) an agent does. The bench gives the
#: agent its pool's toleration at RECEIVER_TOLERATION, as its own topology beside snowplow's nodeSelector and
#: tolerations (bench/installer_values.py), only where the installer's values schema declares that path,
#: read from the schema the record was taken against (installer_schema; the chart check holds the run's
#: chart to it). Where it does not, the bench has no receiver there: a deviation said by every check, and
#: snowplow's own OTLP switches that would export into that closed port (SNOWPLOW_NODE_EXPORTS) are not
#: copied. Where it does, they are copied, and run606's env step requires the agent on snowplow's node
#: (bench/tracing.py receiver-gate).
RECEIVER_TOLERATION = "otel-collector-daemonset.opentelemetry-collector.tolerations"
SNOWPLOW_NODE_EXPORTS = ("snowplow.env.OTEL_LOGS_ENABLED",)
RULING_RECEIVER = "the owner (Diego), 2026-11-22: not copied while the bench has no receiver there"
#: the facts of the installer's values schema the record keeps beside 057's values: {path: declared}
SCHEMA_FACTS = (RECEIVER_TOLERATION,)


def receiver_settable(schema: dict) -> bool:
    """The installer's values schema declares componentValues.<RECEIVER_TOLERATION>."""
    return schema_node(schema, RECEIVER_TOLERATION.split(".")) is not None


def receiver_on_snowplow_node(rec: dict | None = None) -> bool:
    """The bench writes the agent's toleration, so an OTLP agent receives on snowplow's node (the record's
    installer can express it)."""
    rec = load() if rec is None else validate(rec)
    return rec["installer_schema"][RECEIVER_TOLERATION]


def no_receiver_why(rec: dict) -> str:
    return (f"no OTLP receiver on the bench's snowplow node: installer {rec['read']['installer_version']} cannot "
            f"express the daemonset toleration (componentValues.{RECEIVER_TOLERATION} is not in its values schema; "
            f"057 has a receiver there)")


def is_off(value) -> bool:
    """A switch's off value: false, or the string "false" (an enum switch, bench/installer_component_values)."""
    return value is False or value == "false"
#: what the bench writes itself, never 057's (bench/installer_values.py), said by every check
BENCH_OWN = {
    "portal.readerGroups": "the bench's base group (bench/rbac_model.py): its users are in it; 057's groups are "
                           "057's identities (the owner (Diego), 2026-11-22)",
    "internal-ca-bundle.target.namespaces": "the namespace the bench installs krateo into (bench/installer_values.py "
                                            "KRATEO_NAMESPACE), its own topology, never 057's list: features.internalTls "
                                            "cannot render without it (installer 0.3.703 compositions.yaml:1005)",
}


class Refused(ValueError):
    """Why a reading, a record or a merge cannot be used, naming the path."""


# ─── reading 057's componentValues against the installer's schema ──────────

def _children(node: dict | None) -> dict:
    return ((node or {}).get("properties") or {}) if isinstance(node, dict) else {}


def _is_switch(node: dict, value) -> bool:
    t = node.get("type")
    if isinstance(value, bool):
        return t == "boolean" or (isinstance(t, list) and "boolean" in t)
    enum = node.get("enum")
    return (isinstance(value, str) and value in SWITCH_STRINGS and isinstance(enum, list) and bool(enum)
            and set(enum) <= SWITCH_STRINGS)


def _is_size(segments: list[str], value) -> bool:
    if isinstance(value, bool):
        return False
    sized = "resources" in segments[:-1] or segments[-1] in SIZE_KEYS
    return sized and (isinstance(value, (int, float)) or (isinstance(value, str) and bool(_QTY.fullmatch(value))))


# ─── the key allow-list (the owner's ruling, 2026-11-22: "copy them via a key allow-list") ──
#
# A free-form map's keys are recorded ONLY when the installer's values schema says what they name, and
# what they name is a product agent or component: its `description` says it is "keyed by agent name" or
# "keyed by component name" (installer 0.3.697: componentValues.agentiko.agents, "Agents to deploy, keyed
# by agent name."), and its values have a schema of their own (additionalProperties: {...}) whose
# switches and sizes are then recorded as everywhere else. A key must also be a product name (a DNS
# label). Nothing is inferred from a key's text: every other free-form map, above all one keyed by user
# name (a ClickHouse users map), is "a free-form map: N keys, not recorded", a named fidelity gap.
#
# WHERE THE TEXT COMES FROM (2026-12-05, installer 0.3.754): the installer PUBLISHES its values.schema.json without any `description`
# (its release step values-schema-strip), so the rule above can only be applied to the installer's SOURCE schema, once
# bench/installer_schema_source.py has proven that stripping it gives the published chart's bytes. The record keeps the maps the
# text named (product_keyed_maps) and the proof's evidence (read.schema_source); a run's check, which sees only the published
# schema, reads a map as product-keyed only when the RECORD lists its path and the schema still has the structure the rule needs.

PRODUCT_KEYED = re.compile(r"\bkeyed by (?:the )?(?:agent|component) name\b", re.I)
_PRODUCT_NAME = re.compile(r"^[a-z0-9]([a-z0-9-]{0,61}[a-z0-9])?$")


def product_keyed_map(node) -> bool:
    """The schema says this map's keys name a product agent or component (the allow-list above)."""
    return (isinstance(node, dict) and isinstance(node.get("additionalProperties"), dict)
            and bool(PRODUCT_KEYED.search(str(node.get("description") or ""))))


def keyed_map_paths(schema: dict) -> list[str]:
    """The componentValues paths (dotted, below componentValues) of the free-form maps the schema's text says are keyed by product
    names (product_keyed_map): read from a schema that HAS its descriptions, i.e. the installer's source schema once it is proven to
    be the published one (bench/installer_schema_source.py), never from a published chart, which carries none."""
    out: list[str] = []

    def walk(node, segs):
        if not isinstance(node, dict):
            return
        if segs and product_keyed_map(node):
            out.append(".".join(segs))
        for k, v in _children(node).items():
            walk(v, segs + [k])
    walk((schema.get("properties") or {}).get("componentValues"), [])
    return sorted(out)


def _keyed_here(node, segments, keyed) -> bool:
    """Whether the map at `segments` is a product-keyed one: by the schema's own text when `keyed` is None (a schema with its
    descriptions), else by the RECORD's list of keyed map paths (a published schema has no text) AND the structure the rule
    needs (its values have a schema of their own): a path the record does not list is never keyed, whatever the structure."""
    if keyed is None:
        return product_keyed_map(node)
    return ".".join(segments) in keyed and isinstance(node, dict) and isinstance(node.get("additionalProperties"), dict)


def component_reading(component_values, schema: dict, keyed=None) -> tuple[dict, dict]:
    """(recorded {path: switch or size}, not_recorded {path: why}) of an Installer CR's
    spec.componentValues, by the installer chart's values `schema`. `keyed`: the paths of the product-keyed maps when the
    schema has no descriptions (the record's product_keyed_maps); None: the schema's own text decides."""
    if not isinstance(component_values, dict):
        raise Refused("the Installer's spec.componentValues is not a map")
    comps = _children(((schema.get("properties") or {}).get("componentValues")))
    recorded: dict = {}
    not_recorded: dict = {}
    undeclared_top = sum(1 for c in component_values if c not in comps)
    if undeclared_top:
        not_recorded["(componentValues)"] = NOT_SETTABLE.format(n=undeclared_top)

    def walk(value, node, segments):
        path = ".".join(segments)
        if isinstance(value, dict):
            if not value:
                not_recorded[path] = AN_EMPTY_MAP
                return
            kids = _children(node)
            n = 0
            # a Kubernetes ResourceList (resources.limits / resources.requests): a key is recorded only
            # when it is a Kubernetes resource name (resource_name: standard, hugepages-<size>, or
            # domain-prefixed), and its value a size
            resource_list = _resource_list(segments)
            product_keyed = _keyed_here(node, segments, keyed)
            for k, v in value.items():
                if k in kids:
                    walk(v, kids[k], segments + [k])
                elif resource_list and recordable_resource(k) and _is_size(segments + [k], v):
                    recorded[".".join(segments + [k])] = v
                elif product_keyed and _PRODUCT_NAME.fullmatch(k):
                    walk(v, node["additionalProperties"], segments + [k])
                else:
                    n += 1
            if n:
                # a key the schema does not name: rejected under a closed map (additionalProperties: false),
                # free-form under an open one (absent, true, or a schema for the values only)
                closed = isinstance(node, dict) and node.get("additionalProperties") is False
                not_recorded[path] = (NOT_SETTABLE if closed else FREE_FORM).format(n=n)
        elif isinstance(value, list):
            not_recorded[path] = A_LIST
        elif _is_switch(node, value) or _is_size(segments, value):
            recorded[path] = value
        else:
            not_recorded[path] = NOT_A_SWITCH_OR_SIZE

    for comp in sorted(c for c in component_values if c in comps):
        walk(component_values[comp], comps[comp], [comp])
    return dict(sorted(recorded.items())), dict(sorted(not_recorded.items()))


def schema_node(schema: dict, segments: list[str], keyed=None) -> dict | None:
    """The installer chart's values schema node for componentValues.<segments>, or None. `keyed`: as component_reading's."""
    node = (schema.get("properties") or {}).get("componentValues")
    for i, seg in enumerate(segments):
        nxt = _children(node).get(seg)
        if nxt is None and i > 0 and _keyed_here(node, segments[:i], keyed) and _PRODUCT_NAME.fullmatch(seg):
            nxt = node["additionalProperties"]          # a product name under an allow-listed map
        if nxt is None:
            return None
        node = nxt
    return node


def declared(schema: dict, path: str, keyed=None) -> bool:
    """The installer chart's values schema declares componentValues.<path> (a Kubernetes resource name,
    resource_name, under a declared, open resources.limits / resources.requests map counts)."""
    segs = path.split(".")
    if schema_node(schema, segs, keyed) is not None:
        return True
    parent = schema_node(schema, segs[:-1], keyed)
    return (parent is not None and _resource_list(segs[:-1]) and recordable_resource(segs[-1])
            and parent.get("additionalProperties") is not False)


# ─── the record ────────────────────────────────────────────────────────────

def validate(rec) -> dict:
    if not isinstance(rec, dict) or rec.get("kind") != RECORD_KIND:
        raise Refused(f"not an {RECORD_KIND} record")
    read = rec.get("read")
    if not isinstance(read, dict) or not read.get("date") or not read.get("installer_version"):
        raise Refused("the record names no reading (read.date, read.installer_version)")
    recorded, not_recorded = rec.get("recorded"), rec.get("not_recorded")
    if not isinstance(recorded, dict) or not isinstance(not_recorded, dict):
        raise Refused("the record has no recorded / not_recorded maps")
    for path, v in recorded.items():
        segs = path.split(".")
        ok = (isinstance(v, bool) or (isinstance(v, str) and v in SWITCH_STRINGS)
              or _is_size(segs, v))
        if not ok:
            raise Refused(f"recorded {path}: neither a switch nor a size")
        for i in range(len(segs) - 2):
            # under a ResourceList, exactly one key follows, and it is a recordable resource name
            if _resource_list(segs[:i + 2]) and not (len(segs) == i + 3 and recordable_resource(segs[-1])):
                raise Refused(f"recorded {'.'.join(segs[:i + 2])}: a key that is no Kubernetes resource name "
                              f"(standard: {', '.join(sorted(STANDARD_RESOURCES))}, hugepages-<size>; extended: "
                              f"domain/name, without a '.')")
    keyed = rec.get("product_keyed_maps")
    if keyed is not None and not (isinstance(keyed, list) and all(isinstance(k, str) and k for k in keyed)):
        raise Refused("product_keyed_maps is not a list of componentValues paths")
    for path, why in not_recorded.items():
        if not isinstance(why, str) or not why:
            raise Refused(f"not_recorded {path}: no reason")
    if set(recorded) & set(not_recorded):
        raise Refused("a path is both recorded and not recorded")
    facts = rec.get("installer_schema")
    if not isinstance(facts, dict) or set(facts) != set(SCHEMA_FACTS) or \
            not all(isinstance(v, bool) for v in facts.values()):
        raise Refused(f"the record keeps no installer_schema facts ({', '.join(SCHEMA_FACTS)}: declared or not)")
    return rec


def load(path: str = RECORD_PATH) -> dict:
    import json
    with open(path, encoding="utf-8") as fh:
        return validate(json.load(fh))


def _classified(classified: dict | None) -> dict:
    classified = IDENTITY_OR_OUTSIDE if classified is None else classified
    for p, why in classified.items():
        if not (isinstance(why, str) and why):
            raise Refused(f"componentValues.{p}: an identity or outside-service switch that says not what it does")
    both = sorted(set(classified) & set(REVIEWED_COPIED))
    if both:
        raise Refused(f"componentValues.{both[0]}: both an identity or outside-service switch and reviewed as "
                      f"outside the ruling (REVIEWED_COPIED): it is one or the other")
    return classified


def deviations(rec: dict | None = None, classified: dict | None = None) -> dict:
    """{path: (why, ruling)}: the switches ON in the record which the bench does not copy: the identity or
    outside-service ones, and, while the bench has no OTLP receiver on snowplow's node, snowplow's own exports
    into it (the owner's rulings, 2026-11-22)."""
    rec = load() if rec is None else validate(rec)
    out = {p: (why, RULING_ON) for p, why in sorted(_classified(classified).items())
           if p in rec["recorded"] and not is_off(rec["recorded"][p])}
    if not receiver_on_snowplow_node(rec):
        out.update({p: (no_receiver_why(rec), RULING_RECEIVER) for p in SNOWPLOW_NODE_EXPORTS
                    if p in rec["recorded"] and not is_off(rec["recorded"][p])})
    return dict(sorted(out.items()))


def copied_off(rec: dict | None = None, classified: dict | None = None) -> dict:
    """{path: what it does}: the identity or outside-service switches OFF in the record, which the bench
    writes off, as 057 has them (the owner's ruling, 2026-11-22)."""
    rec = load() if rec is None else validate(rec)
    return {p: why for p, why in sorted(_classified(classified).items())
            if p in rec["recorded"] and is_off(rec["recorded"][p])}


def bench_paths(rec: dict | None = None, classified: dict | None = None) -> dict:
    """{path: value} the bench writes from the record: every recorded switch and size, but the deviations
    (an identity or outside-service switch ON on 057)."""
    rec = load() if rec is None else validate(rec)
    skip = deviations(rec, classified)
    return {p: v for p, v in rec["recorded"].items() if p not in skip}


def empty_paths(rec: dict | None = None) -> list[str]:
    """The paths 057 holds as an EMPTY map (the record's not_recorded entries whose reason is AN_EMPTY_MAP), which the bench writes as
    `{}` (#1694): no value, identity or credential in them, and a component's schema may require them (cert-manager-issuers.acme)."""
    rec = load() if rec is None else validate(rec)
    return sorted(p for p, why in rec["not_recorded"].items() if why == AN_EMPTY_MAP)


def with_empty_maps(rec: dict | None = None, classified: dict | None = None) -> dict:
    """{path: value} of everything the bench writes from the record: bench_paths (the switches and sizes) and each empty map as `{}`."""
    rec = load() if rec is None else validate(rec)
    return {**bench_paths(rec, classified), **{p: {} for p in empty_paths(rec)}}


def keyed_of(rec: dict):
    """The record's product-keyed map paths as a set (what a published schema, which has no text, is read with), or None for a record
    taken before the list existed (the schema's own text decides)."""
    ks = rec.get("product_keyed_maps")
    return set(ks) if isinstance(ks, list) else None


def unrecorded_defaults(rec: dict | None, schema: dict) -> dict:
    """{path: the installer schema's own default} of every not_recorded path (an empty map aside: it is written as `{}`) whose schema node
    declares a `default`. The schema is the installer's values.schema.json at the version the run installs."""
    import copy
    rec = load() if rec is None else validate(rec)
    out = {}
    for p, why in sorted(rec["not_recorded"].items()):
        if why == AN_EMPTY_MAP or p.startswith("("):
            continue
        node = schema_node(schema, p.split("."), keyed_of(rec))
        if isinstance(node, dict) and "default" in node:
            out[p] = copy.deepcopy(node["default"])
    return out


def fill_unrecorded_defaults(cv: dict, rec: dict | None, schema: dict) -> dict:
    """Write each unrecorded_defaults path into `cv` (the nested componentValues the bench has built) when nothing is there yet: a path
    the bench or the record already wrote, even as `{}`, and one under a non-map, is left alone. Returns {path: default} of what it wrote."""
    import copy
    filled = {}
    for p, d in unrecorded_defaults(rec, schema).items():
        segs = p.split(".")
        cur, free = cv, True
        for s in segs[:-1]:
            if s not in cur:
                break
            if not isinstance(cur[s], dict):
                free = False
                break
            cur = cur[s]
        else:
            free = free and segs[-1] not in cur
        if not free:
            continue
        cur = cv
        for s in segs[:-1]:
            cur = cur.setdefault(s, {})
        if segs[-1] in cur:
            continue
        cur[segs[-1]] = copy.deepcopy(d)
        filled[p] = d
    return filled


def nest(paths: dict) -> dict:
    out: dict = {}
    for path, v in sorted(paths.items()):
        cur = out
        segs = path.split(".")
        for s in segs[:-1]:
            nxt = cur.setdefault(s, {})
            if not isinstance(nxt, dict):
                raise Refused(f"{path}: {s} is both a value and a map")
            cur = nxt
        cur[segs[-1]] = v
    return out


def merge(recorded: dict, own: dict) -> dict:
    """The componentValues a run writes: the record's (nested) under the bench's own; a path both set
    is refused (the bench wins only where BENCH_OWN names the path; a deviation is never in `recorded`)."""
    import copy
    out = copy.deepcopy(recorded)

    def put(into, frm, prefix):
        for k, v in frm.items():
            p = f"{prefix}.{k}" if prefix else k
            if isinstance(v, dict) and isinstance(into.get(k), dict):
                put(into[k], v, p)
            elif k in into:
                if p not in BENCH_OWN:
                    raise Refused(f"componentValues.{p}: the bench sets it and 057's record does too "
                                  f"(BENCH_OWN must name it)")
                into[k] = copy.deepcopy(v)
            else:
                into[k] = copy.deepcopy(v)
    put(out, own, "")
    return out


def lines(rec: dict | None = None) -> list[str]:
    """What every check says: what is written, what is not and why."""
    rec = load() if rec is None else validate(rec)
    written = bench_paths(rec)
    gaps = {p: w for p, w in rec["not_recorded"].items() if w.startswith(("not settable", "a free-form map"))}
    empties = empty_paths(rec)
    out = [f"component values: {len(written)} switch(es) and size(s) written as 057 (installer "
           f"{rec['read']['installer_version']}, read {rec['read']['date']}) sets them, and {len(empties)} empty map(s) as `{{}}` "
           f"(structure a schema may require: no value in them); "
           f"{len(rec['not_recorded']) - len(empties)} path(s) not recorded (no endpoint, group, identity or credential is ever copied)"]
    out += [f"the bench does not copy componentValues.{p} ({ruling}): {why}"
            for p, (why, ruling) in deviations(rec).items()]
    out += [f"the bench writes componentValues.{p} off, as 057 has it ({RULING_OFF}): {why}"
            for p, why in copied_off(rec).items()]
    out += [f"the bench copies componentValues.{p} as 057 has it ({rec['recorded'][p]}): {why}"
            for p, why in sorted(REVIEWED_COPIED.items()) if p in written]
    out += [f"the bench writes componentValues.{p} itself: {why}" for p, why in sorted(BENCH_OWN.items())]
    if receiver_on_snowplow_node(rec):
        out.append(f"the bench writes componentValues.{RECEIVER_TOLERATION} itself: its snowplow pool's toleration, "
                   f"so the node-local OTLP agent receives on snowplow's node, as on 057 (run606's env step "
                   f"requires it there)")
    else:
        out.append(f"the bench differs from 057 ({RULING_RECEIVER}): {no_receiver_why(rec)}")
    out += [f"fidelity gap, componentValues.{p}: {why}" for p, why in sorted(gaps.items())]
    return out


def record(listed, schema: dict, date: str, version: str, schema_source: dict | None = None) -> dict:
    """The record of an Installer CR's componentValues. `schema` is a schema WITH its descriptions: the installer's source schema, proven
    to be the published chart's with its descriptions put back (bench/installer_schema_source.py; `schema_source` is that proof's
    evidence, kept in the record's `read` block). The product-keyed maps it names are kept in the record (product_keyed_maps), because
    the published schema a run installs has no text to name them again."""
    items = (listed or {}).get("items") if isinstance(listed, dict) else None
    if not isinstance(items, list) or len(items) != 1:
        raise Refused("the reading is not exactly one Installer")
    cv = ((items[0] or {}).get("spec") or {}).get("componentValues") or {}
    recorded, not_recorded = component_reading(cv, schema)
    read = {"date": date, "installer_version": version,
            "object": "installers.composition.krateo.io (the one Installer CR), spec.componentValues",
            "rule": "switches and sizes by installer " + version + "'s values schema; every other path by "
                    "path and reason only, never its value"}
    if schema_source:
        read["schema_source"] = schema_source
    return validate({
        "kind": RECORD_KIND,
        "read": read,
        "recorded": recorded,
        "not_recorded": not_recorded,
        "product_keyed_maps": keyed_map_paths(schema),
        "installer_schema": {RECEIVER_TOLERATION: receiver_settable(schema)},
    })


def drift(rec: dict, listed, schema: dict) -> list[str]:
    items = (listed or {}).get("items") or [{}]
    cv = ((items[0] or {}).get("spec") or {}).get("componentValues") or {}
    recorded, not_recorded = component_reading(cv, schema, keyed_of(rec))
    out = []
    for p in sorted(set(recorded) | set(rec["recorded"])):
        a, b = rec["recorded"].get(p, "absent"), recorded.get(p, "absent")
        if a != b:
            out.append(f"componentValues.{p}: {a} in the record, {b} on 057 now")
    for p in sorted(set(not_recorded) ^ set(rec["not_recorded"])):
        out.append(f"componentValues.{p}: {'no longer' if p in rec['not_recorded'] else 'now'} a not-recorded path")
    if receiver_settable(schema) != rec["installer_schema"][RECEIVER_TOLERATION]:
        out.append(f"installer schema: componentValues.{RECEIVER_TOLERATION} "
                   f"{'declared' if receiver_settable(schema) else 'not declared'} by this chart, "
                   f"{'declared' if rec['installer_schema'][RECEIVER_TOLERATION] else 'not declared'} in the record")
    return out


def check_chart(schema: dict, version: str, rec: dict | None = None) -> None:
    """Refused unless the chart's schema declares every path the bench writes from the record, and agrees
    with the record's installer_schema facts (what decides the bench's own receiver toleration)."""
    rec = load() if rec is None else validate(rec)
    # every path the bench writes: the switches and sizes, and the empty maps (#1694: a closed map would reject a `{}` the schema does not name)
    keyed = keyed_of(rec)
    missing = sorted(p for p in with_empty_maps(rec) if not declared(schema, p, keyed))
    if missing:
        raise Refused(f"installer {version} cannot express {len(missing)} of 057's recorded component value(s): "
                      f"{', '.join(missing[:8])}{' ...' if len(missing) > 8 else ''}")
    has, kept = receiver_settable(schema), rec["installer_schema"][RECEIVER_TOLERATION]
    if has != kept:
        raise Refused(f"installer {version}'s values schema {'declares' if has else 'does not declare'} "
                      f"componentValues.{RECEIVER_TOLERATION}, and the record (installer "
                      f"{rec['read']['installer_version']}) says it {'does' if kept else 'does not'}: record 057 "
                      f"again at this installer (python3 -m bench.installer_features record)")
