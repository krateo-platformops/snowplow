"""The installer's values for one run: ONE source, read by run606.sh (write_installer_values, the
values its registry preflight renders with and s_install installs with) and by bench.vm606's
laptop-side chart check, which renders the installer's private-image component list with the
same values before any paid step exists (#1395: run 26f's dry pass, on the VM, was the first
place that list was read).

The document is the one run606.sh wrote from its own heredoc until #1395, byte for byte
(tests/test_1395_private_render.py holds it to two runs' files written by that heredoc): its
comments say why each value is what it is.

    python3 -m bench.installer_values --snowplow-tag T [--frontend-tag F] --out installer-values.yaml

Its `features:` are krateo-057's (bench/installer_features.py: ONE record of 057's Installer CR,
every feature written, the owner's deviations named; never a list picked here; until run 30 the
heredoc's three hand-picked lines). Every run's document grants the bench's base group the portal's
shell (componentValues.portal.readerGroups: the group is bench/rbac_model.py's BASE_GROUP, never a second
literal). `--snowplow-env` (SNOWPLOW_ENV) adds the run's declared snowplow environment under
componentValues.snowplow.env. `--frontend-tag` (run 26: FRONTEND_TAG) appends the frontend's image override to componentValues;
empty or absent, the document is the one without it. The tags are written as the heredoc wrote
them, inside double quotes, unescaped.
"""

from __future__ import annotations

import argparse
import os
import sys

from bench import cert_manager, installer_features, rbac_model

#: the installer's component whose chart ships the portal's shell: the key of its componentValues
PORTAL_COMPONENT = "portal"
#: the group granted the shell: the one every bench user is in (ONE definition, bench/rbac_model.py)
READER_GROUP = rbac_model.BASE_GROUP
#: #1717 item 7: the page charts whose pages the bench's browser drives beyond the ones that already grant `devs`: their
#: reader groups default to [admins] only (incidents-page, alerts-page, reviews-page, observability-page at portal 1.8.242),
#: so a bench user's menu never listed them (run 34: 69k browser calls, none to them). The page chart's own key,
#: componentValues.<page>.readerGroups (the installer schema declares it on each of the four), is written as the chart's
#: default groups plus the base group: [admins, devs]. A page chart is never granted a cluster role: the chart binds a
#: Role in its own page namespace (rbac.page-readers.yaml)
PAGE_READER_PAGES = ("incidents-page", "alerts-page", "reviews-page", "observability-page")
#: the chart default each of them already grants, kept (the bench adds its group, it does not take the admins' away)
PAGE_DEFAULT_GROUPS = ("admins",)
#: the namespace the bench installs krateo into: s_install's release namespace (run606.sh, `helm install installer
#: -n`) and the installer's namespaces.krateo, which the bench leaves at the chart's default (installer_features
#: check_chart refuses a chart whose default is another)
KRATEO_NAMESPACE = "krateo-system"
#: features.internalTls's CA bundle (installer 0.3.703 compositions.yaml:1005 refuses the umbrella render while its
#: target.namespaces is empty; its own chart, internal-ca-bundle 0.16.0 bundle.yaml:12, too): the bench names the
#: namespace it installs krateo into, its own topology, never 057's list (it happens to equal 057's)
CA_BUNDLE_TARGET = "internal-ca-bundle.target.namespaces"
#: the toleration of the bench's snowplow pool's taint (bench/gke.py: dedicated=snowplow:NoSchedule): snowplow's,
#: and the node-local OTLP agent's where the installer can express it (#1575)
SNOWPLOW_POOL_TOLERATION = {"key": "dedicated", "operator": "Equal", "value": "snowplow", "effect": "NoSchedule"}

TEMPLATE = """\
bootstrap:
  coreProvider:
    enabled: true
# The portal stack behind ONE origin, as krateo-057's installer-platform
# release has it (helm get values, read-only 2026-10-29): exposure Gateway,
# path mode (/ frontend, /auth authn, /content snowplow, /events sse-proxy,
# each prefix rewritten to /), the two-gateway split, the agentgateway. 057
# also sets tls (its own hostname and certificate): the bench has neither, so
# its origin is http://<platform gateway ip>:<platformPort>. 057's
# exposure.port: 80 is left out: inert in Gateway mode (installer 0.3.468
# values.schema.json: "Ignored when type=Gateway"; compositions.yaml reads it
# only for LoadBalancer/NodePort and outside the path-mode branch).
# Comparability: from run 19 on, the browser reaches the portal through the
# agentgateway (runs <= 17 went direct, through a localhost forwarder), so
# browser figures are not comparable across that line; A/B inside one run is
# unaffected, and k6's users still reach snowplow by its Service DNS.
exposure:
  type: Gateway
  gatewayMode: path
  gatewayRef:
    name: krateo-agent-gateway
  internalDataPlane: true
  platformPort: 80
# The installer's features are krateo-057's, every one written (bench/installer_features.py: the
# record of 057's Installer CR, and the deviations the owner rules on, named in every check).
{features}{internal_tls}vertexAI:
  enabled: false
# Installer 0.3.422 schema: top-level additionalProperties=false and the
# engine subchart key is core-provider (the fresh-install runbook's
# krateo-core-provider key is rejected by helm schema validation).
core-provider:
  resources:
    limits:
      memory: 4Gi
# componentValues: krateo-057's recorded switches and sizes (bench/installer_component_values.py: the
# record of 057's Installer CR, less the deviations the owner rules on, named in every check), under the
# bench's own: snowplow's image, its node and the declared snowplow environment, the frontend's image,
# and the portal's reader group. The bench's base group reads the portal's shell (the layout, the
# theme, the header, the sidebar Menu and the shared RESTActions) through the portal chart's own
# value for it: every bench user is in that group (bench/rbac_model.py BASE_GROUP) and nothing else
# grants it the shell. Up to installer 0.3.625 the grant came with the portal's demo user, on by a
# default of the installer's values schema; from 0.3.630 that default is gone, and run 26j's three
# clusters answered 403 on the boot root for every bench user. No demo user is installed.
# bench/portal_readers.py holds the grant against the pinned charts before any cluster exists.
{component_values}registryAuth:
  enabled: true
  # username: set at install from the pull-token file, piped into helm's -f - (not kept)
  passwordRef:
    name: krateo-agentiko-pull
    namespace: {krateo_namespace}
    key: token
  imagePullSecretName: bench-ghcr-image-pull
  insecureSkipVerifyTLS: false
  registries: []
"""


def document(snowplow_tag: str, frontend_tag: str = "", snowplow_env: dict[str, str] | None = None,
             snowplow_repository: str = "", snowplow_registry: str = "", installer_schema: dict | None = None) -> str:
    """The values document (see document_filled); the defaults it filled are what document_filled also returns."""
    return document_filled(snowplow_tag, frontend_tag, snowplow_env, snowplow_repository, snowplow_registry, installer_schema)[0]


def document_filled(snowplow_tag: str, frontend_tag: str = "", snowplow_env: dict[str, str] | None = None,
                    snowplow_repository: str = "", snowplow_registry: str = "",
                    installer_schema: dict | None = None) -> tuple[str, dict]:
    """The values document of a run whose snowplow image tag is `snowplow_tag` (SNOWPLOW_TAG), whose
    frontend image tag override is `frontend_tag` (FRONTEND_TAG; empty: none) and whose declared
    snowplow environment is `snowplow_env` (SNOWPLOW_ENV, bench/snowplow_env.py: Go runtime keys,
    each an explicit value, written as strings under componentValues.snowplow.env; none: the
    document is the one without it, and the installer's own values apply). `snowplow_registry` and
    `snowplow_repository` (#1656: a CANDIDATE arm, bench/candidate.py, built into the run's private registry) are written beside
    the tag as componentValues.snowplow.image.registry and .repository (the chart's own keys, helm/snowplow/values.yaml image.*);
    empty, the document is the one without them."""
    import yaml
    from bench import installer_component_values as icv
    own: dict = {"snowplow": {"image": {"tag": snowplow_tag},
                              "nodeSelector": {"bench.krateo.io/pool": "snowplow"},
                              "tolerations": [dict(SNOWPLOW_POOL_TOLERATION)]},
                 PORTAL_COMPONENT: {"readerGroups": [READER_GROUP]},
                 **{page: {"readerGroups": [*PAGE_DEFAULT_GROUPS, READER_GROUP]} for page in PAGE_READER_PAGES}}
    if snowplow_repository or snowplow_registry:
        own["snowplow"]["image"].update(registry=snowplow_registry, repository=snowplow_repository)
    if snowplow_env:
        own["snowplow"]["env"] = {k: str(v) for k, v in sorted(snowplow_env.items())}
    if frontend_tag:
        own["frontend"] = {"image": {"tag": frontend_tag}}
    comp, *rest = CA_BUNDLE_TARGET.split(".")
    node = own.setdefault(comp, {})
    for seg in rest[:-1]:
        node = node.setdefault(seg, {})
    node[rest[-1]] = [KRATEO_NAMESPACE]
    rec = icv.load()
    if icv.receiver_on_snowplow_node(rec):
        # #1575: the node-local OTLP agent tolerates the bench's snowplow pool, as the bench's own topology
        # (only where the installer can express it; else a deviation, bench/installer_component_values.py)
        comp, *rest = icv.RECEIVER_TOLERATION.split(".")
        node = own.setdefault(comp, {})
        for seg in rest[:-1]:
            node = node.setdefault(seg, {})
        node[rest[-1]] = [dict(SNOWPLOW_POOL_TOLERATION)]
    cv = icv.merge(icv.nest(icv.with_empty_maps(rec)), own)      # #1694: 057's empty maps too, as `{}`
    # #1702: the installer's own schema default for every path 057 sets and the bench does not record, where the schema declares one
    # (no installer schema given: none, as before: the callers that write a run's values pass the pulled installer's)
    filled = icv.fill_unrecorded_defaults(cv, rec, installer_schema) if installer_schema else {}
    feats = installer_features.bench_features()
    text = TEMPLATE.format(features=installer_features.values_block(feats), internal_tls=internal_tls_block(feats),
                           component_values=yaml.safe_dump({"componentValues": cv}, sort_keys=True,
                                                           default_flow_style=False, width=1000),
                           krateo_namespace=KRATEO_NAMESPACE)
    return text, filled


def internal_tls_block(features: dict[str, bool]) -> str:
    """features.internalTls's own value: the namespace cert-manager reads cluster CA Secrets from, which the installer
    copies into the CR a fresh install writes (installer#1145, in 0.3.704; 0.3.703 and older drop it, and their
    composition render fails on it: bench/installer_render.py refuses them before any cluster). It is the namespace
    the bench's cert-manager step installs into (bench/cert_manager.py NAMESPACE, ONE definition), and the render
    check holds it to the --cluster-resource-namespace the verified cert-manager chart renders. Nothing while the
    feature is off."""
    if not features.get("internalTls"):
        return ""
    return f"internalTls:\n  certManagerNamespace: {cert_manager.NAMESPACE}\n"


#: the installer's top-level values the bench writes off where 057 may set them, and why (said by every check;
#: what 057 sets there is never read, so never copied)
TOP_LEVEL_OFF = {
    "vertexAI.enabled": "an outside service (Google Vertex AI) reached with a credential: no endpoint, identity or "
                        "credential is ever copied",
}


def top_level_lines() -> list[str]:
    return [f"the bench writes {k} off: {why}" for k, why in sorted(TOP_LEVEL_OFF.items())]


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="bench.installer_values")
    ap.add_argument("--snowplow-tag", required=True)
    ap.add_argument("--frontend-tag", default="")
    ap.add_argument("--snowplow-registry", default="",
                    help="SNOWPLOW_IMAGE_REGISTRY: a candidate arm's image registry (the run's, bench/candidate.py)")
    ap.add_argument("--snowplow-repository", default="",
                    help="SNOWPLOW_IMAGE_REPOSITORY: a candidate arm's image repository (the run's, bench/candidate.py)")
    ap.add_argument("--snowplow-env", default="",
                    help="SNOWPLOW_ENV: the run's declared snowplow environment (bench/snowplow_env.py)")
    ap.add_argument("--installer-pulled", default="",
                    help="the pulled installer (<dir>/installer/values.schema.json): its schema defaults fill what 057 sets and the bench "
                         "does not record (#1702); with --out, the filled paths go to <out dir>/installer-values-defaults.json")
    ap.add_argument("--out", required=True)
    a = ap.parse_args(argv)
    if not a.snowplow_tag:
        print("refusing: --snowplow-tag is empty", file=sys.stderr)
        return 2
    from bench import snowplow_env
    try:
        env = snowplow_env.parse(a.snowplow_env)
    except snowplow_env.Refused as e:
        print(f"refusing: {e}", file=sys.stderr)
        return 2
    schema = None
    if a.installer_pulled:
        import json
        try:
            with open(os.path.join(a.installer_pulled, "installer", "values.schema.json"), encoding="utf-8") as fh:
                schema = json.load(fh)
        except (OSError, ValueError) as e:
            print(f"refusing: the installer's values.schema.json could not be read ({type(e).__name__}): {e}", file=sys.stderr)
            return 2
    text, filled = document_filled(a.snowplow_tag, a.frontend_tag, env, a.snowplow_repository, a.snowplow_registry, schema)
    tmp = a.out + ".part"
    with open(tmp, "w") as fh:
        fh.write(text)
    os.replace(tmp, a.out)
    if a.installer_pulled:
        import json
        side = os.path.join(os.path.dirname(os.path.abspath(a.out)), "installer-values-defaults.json")
        with open(side, "w", encoding="utf-8") as fh:
            json.dump({"kind": "installer_values_defaults", "rule": "the installer's own values.schema.json default for a path 057 sets "
                       "and the bench does not record (#1702); no 057 value", "filled": filled}, fh, indent=1, sort_keys=True)
        print(f"installer values: {len(filled)} unrecorded path(s) filled with the installer schema's own default"
              + (": " + ", ".join(f"{p}={json.dumps(d, sort_keys=True)}" for p, d in sorted(filled.items())) if filled else ""))
    return 0


if __name__ == "__main__":
    sys.exit(main())
