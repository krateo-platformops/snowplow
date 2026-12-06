"""Shared pytest fixtures for the bench harness (Block 1 scope).

Adds `e2e/bench/` to sys.path so `import bench.cluster` resolves without
requiring an editable install. Sets BENCH_ALLOW_NON_GKE=1 before any
test imports bench.cluster so the module-level gke_context_guard does
NOT exit during test collection.

Risk Register R1.1 mitigation: `reset_k8s_state` fixture (opt-in) nulls
the cluster.py module-level globals so tests don't share state.

Running the suite (#1166), from `go/snowplow/e2e/bench`, in two passes: in
parallel, one pytest-xdist worker per CPU; then, on their own, the tests that
bound real elapsed time (marked `serial` from their source, tests/wallclock.py):

    python3 -m pytest -n auto -m "not docker and not serial" -q -p no:cacheprovider
    python3 -m pytest -m "serial and not docker" -q -p no:cacheprovider

CI (.github/workflows/bench-tests.yaml) runs the same two passes, then the
`docker` tests on their own, one at a time. Each worker is a process of its
own, so environment variables, the working directory and module globals are
per worker. What workers could still share is the host: a test writes under
its own tmp_path, its servers bind port 0, its phase6 run lock is its own
(`run_lock`), and every process it starts is killed when it ends
(tests/procreap.py, #1170).
"""

from __future__ import annotations

import os
import sys
import tempfile
from pathlib import Path

import pytest

# ─── Test isolation: env vars that MUST be set before bench.* imports ────────

# Bypass the GKE context guard — tests should never contact a real cluster.
os.environ.setdefault("BENCH_ALLOW_NON_GKE", "1")

# #1194: no test writes the operator's durable run or evidence trees. These hold for an import
# (bench.expected reads the runs root once); the `run_trees` fixture gives each test its own. And
# pytest's tmp_path sits in a temporary directory, which bench.evidence refuses for real runs.
os.environ["BENCH_RUNS_DIR"] = tempfile.mkdtemp(prefix="bench-suite-runs-")
os.environ["BENCH_EVIDENCE_DIR"] = tempfile.mkdtemp(prefix="bench-suite-evidence-")
os.environ["BENCH_ALLOW_VOLATILE_PATHS"] = "1"

# BENCH_GKE_CONTEXT retargets the pinned context (cluster.canonical_gke_context).
# An operator who exports it in their shell to drive a real bench run would
# otherwise change what the context-pinning tests assert. Clear it so the suite
# is hermetic against the operator's environment; the tests that exercise the
# override set it explicitly via monkeypatch.
os.environ.pop("BENCH_GKE_CONTEXT", None)

# #1297: run606.sh and run606_pair.sh refuse to start on a host whose 1-minute load exceeds its CPU
# count (bench/hostload.py). The suite's own load (one worker per CPU, a parallel CI runner) is not
# what those runs judge: every run606 the suite starts reads this quiet stand-in, as it reads a fake
# ghcr file; tests/test_1297_host_load.py sets its own readings.
os.environ["BENCH_606_HOST_LOAD"] = "0.5 0.5 0.5 8"

# Add e2e/bench/ to sys.path so `import bench.cluster` works without install.
_E2E_BENCH_DIR = Path(__file__).resolve().parent.parent
if str(_E2E_BENCH_DIR) not in sys.path:
    sys.path.insert(0, str(_E2E_BENCH_DIR))


# ─── The ghcr pull token (bench/ghcr_pull.py) ────────────────────────────────
# run606 refuses without the operator's read-only pull-token file and resolves
# the repo-override charts with it before any cluster exists. The suite must
# never read the operator's real file nor reach ghcr.io: every run606 it
# starts (any HOME) inherits a FAKE file (mode 0600) and a fake registry, over
# TLS (the module sends the token over https only), whose self-signed
# certificate is trusted through SSL_CERT_FILE.
#
# The fake registry knows these tokens (`fake_bearer(token)` is the bearer
# its exchange hands out, derived from the token so a leaked bearer is
# visible to a scan):
#   FAKE_GHCR_TOKEN   reads every chart below;
#   "scope401/403"    under-scoped: the exchange succeeds, the private
#                     (krateo-agentiko) manifests answer 401 / 403;
#   "redirect"        the exchange answers a redirect to another host;
#   "imgscope403"     reads the charts, but the private (krateo-agentiko)
#                     IMAGES answer 403;
#   anything else     the exchange answers 401.
# Every chart and image is published at every version except
# FAKE_GHCR_UNPUBLISHED (a 404): the suite's fake pins and the real installer
# charts some tests pull (their real pins) both resolve, and an arm names the
# missing version. A chart's content (GET manifest, then its helm layer) is
# built from FAKE_CHART_VALUES, appVersion = the version asked for; its blob
# is served, as ghcr does, through a redirect to a blob store that REFUSES
# any Authorization header (a client must not forward the registry's bearer).
# Chart versions that misbehave on purpose: FAKE_CHART_BAD_DIGEST (its blob
# does not match the manifest's digest), FAKE_CHART_HTTP_BLOB (its blob
# redirect points at plain http), FAKE_CHART_BIG_MANIFEST (a manifest past
# the distribution spec's 4 MiB), FAKE_CHART_BLOB_OVER_SIZE (a blob larger
# than the size its manifest declares), FAKE_CHART_DRIP (a manifest dripped
# a byte at a time, for ever).
FAKE_GHCR_USER, FAKE_GHCR_TOKEN = "fake-ghcr-user", "fake-ghcr-token-" + "f00d" * 4
FAKE_GHCR_UNPUBLISHED = "9.9.9"
FAKE_CHART_BAD_DIGEST, FAKE_CHART_HTTP_BLOB = "6.6.6", "5.5.5"
FAKE_CHART_BIG_MANIFEST, FAKE_CHART_BLOB_OVER_SIZE, FAKE_CHART_DRIP = "4.4.4", "3.3.3", "7.7.7"
# FAKE_CHART_HEADER_DRIP: the registry answers its status line, then drips a header line every
# 0.3 s, for ever (#1041 review F2: a bound must hold over the headers too)
FAKE_CHART_HEADER_DRIP = "8.8.8"
# FAKE_CHART_HOP_UNRENDERED: an agentgateway-policies whose ui-token-hop renders on a key the
# installer never sets: the pull secret injected at uiTokenHop.image.pullSecrets reaches no pod
# (#1041 review F4)
FAKE_CHART_HOP_UNRENDERED = "1.1.1"
# FAKE_CHART_DEEP: a chart whose values.yaml nests 1,000 deep (2 KB; #1041 review round 4): past
# the preflight's nesting cap (ghcr_pull.NEST_MAX, #1356), a named refusal, never a traceback
FAKE_CHART_DEEP = "2.2.2"
FAKE_CHART_VALUES = {
    # the two private hops, as run 19's dry pass found them: certReplayHop's image is in the values;
    # uiTokenHop is OFF in the chart's own values and names no image there: the installer turns it on
    # through componentValues, and its image is in a template only (#1023 A)
    "agentgateway-policies": {       # as the real 0.2.18 values.yaml: both hops name their image
        "uiTokenHop": {"enabled": False, "image": {"repository": "ghcr.io/krateo-agentiko/ui-token-hop", "tag": ""}},
        "certReplayHop": {"enabled": True,
                          "image": {"repository": "ghcr.io/krateo-agentiko/cert-replay-hop", "tag": ""}},
        "proxy": {"image": {"registry": "cr.agentgateway.dev", "repository": "agentgateway", "tag": "v0.7.0"}}},
    "agentgateway-controller": {"image": {"registry": "cr.agentgateway.dev", "repository": "controller",
                                          "tag": "v0.7.0"}},
    # alert-provider in the REAL 0.2.53 shape (#1041 review N1): a private-image component with no
    # repo of its own (the installer's ociRepo), on through portal; its pull secrets go on its
    # ServiceAccount, and its Deployment and Job only name that ServiceAccount
    "alert-provider": {"imagePullSecrets": [],
                       "image": {"repository": "ghcr.io/krateo-platformops/alert-provider", "tag": ""}},
    # run 26: the frontend in the REAL 1.8.34 shape (helm show values): registry and repository
    # apart, an empty tag = the chart's appVersion; deployment.yaml joins them (krateo.image)
    "frontend": {"global": {"imageRegistry": ""},
                 "image": {"registry": "ghcr.io", "repository": "krateo-platformops/frontend",
                           "pullPolicy": "IfNotPresent", "tag": ""}},
    # the portal, in the REAL 1.8.118 shape (helm show values): no reader group and no demo user by
    # default; the installer's componentValues, or the bench's, name the groups that read the shell
    "portal": {"enableCyberjokerUser": False, "readerGroups": []},
    # #1572: the private-image components coreAgents turns on, their real charts' defaults (see their templates)
    "repo-mcp-server": {"imagePullSecrets": []},
    "config-refs-mcp-server": {"imagePullSecrets": []},
    # installer 0.3.754 added agentiko-mcp-server (the agentiko bridge) to the private-image list: on krateo-057 (read-only, 2026-12-05) its
    # Deployment runs ghcr.io/krateo-agentiko/agentiko-mcp-server:0.3.1 with imagePullSecrets at spec.imagePullSecrets, the installer's
    # injection path (imagePullSecrets)
    "agentiko-mcp-server": {"imagePullSecrets": []},
    "core-provider-agent": {"mcpServers": {"chartGate": {"imagePullSecrets": []}}},
    # run 35: kagent 0.1.27's controller values, as the real chart has them: the agent runtime image
    # (golang-adk, PRIVATE) in parts, and the DEFAULT derived pull secret name the controller starts
    # every agent pod with (the installer does not inject it)
    "kagent": {"kagentapp": {"fullnameOverride": "kagent"},
               "perUserRbac": {"enabled": False, "toolImagePullSecrets": []},
               "registry": "ghcr.io",
               "controller": {"agentImage": {"pullSecret": "krateo-registry-image-pull"},
                              "goAgentImage": {"registry": "ghcr.io", "repository": "krateo-agentiko/golang-adk",
                                               "tag": "v0.10.1-krateo.3"}}},
    # #1762: three shapes of an image named in the values, against what the template renders. toolImage: repository
    # only, the template pulls it BY DIGEST (kagent 0.1.27's toolImage); pinnedImage: an explicit tag in the values,
    # the template pulls the same repository by digest; runtimeImage: repository only, no pod spec names it (an image
    # a controller starts at run time).
    "render-authority": {"toolImage": {"repository": "ghcr.io/krateo-agentiko/tool-by-digest"},
                         "pinnedImage": {"repository": "ghcr.io/krateo-agentiko/tool-pinned", "tag": "1.2.3"},
                         "runtimeImage": {"repository": "ghcr.io/krateo-agentiko/runtime-injected"}},
    # two page charts, as the real ones declare their readers (1.8.118 values.yaml): the dashboard is
    # for admins and devs, the settings for admins alone; each in its own namespace
    "dashboard-page": {"namespace": "krateo-dashboard", "readerGroups": ["admins", "devs"]},
    "settings-page": {"namespace": "krateo-settings", "readerGroups": ["admins"]},
}
#: the reader template of a page chart, as the real page charts have it: a Role and a RoleBinding per
#: reader group, in the page's own namespace
FAKE_PAGE_READERS = """{{- range $g := .Values.readerGroups }}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: {{ $g }}-read-{{ $.Chart.Name }}
  namespace: {{ $.Values.namespace }}
rules:
- apiGroups: [widgets.templates.krateo.io]
  resources: ['*']
  verbs: [get, list]
- apiGroups: [templates.krateo.io]
  resources: [restactions]
  verbs: [get]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: {{ $g }}-read-{{ $.Chart.Name }}
  namespace: {{ $.Values.namespace }}
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: {{ $g }}-read-{{ $.Chart.Name }}
subjects:
- kind: Group
  name: {{ $g }}
  apiGroup: rbac.authorization.k8s.io
{{- end }}
"""
#: portal 1.8.118's templates/rbac.shell-readers.yaml (its rules and bindings, without its comment):
#: who reads the shell in the release namespace
FAKE_PORTAL_SHELL_READERS = """{{- range $g := .Values.readerGroups }}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: {{ $g }}-read-portal-shell
  namespace: {{ $.Release.Namespace }}
rules:
- apiGroups:
  - widgets.templates.krateo.io
  resources:
  - '*'
  verbs:
  - get
  - list
- apiGroups:
  - templates.krateo.io
  resources:
  - restactions
  verbs:
  - get
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: {{ $g }}-read-portal-shell
  namespace: {{ $.Release.Namespace }}
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: {{ $g }}-read-portal-shell
subjects:
- kind: Group
  name: {{ $g }}
  apiGroup: rbac.authorization.k8s.io
{{- end }}
"""
#: the demo grants of portal 1.8.118's templates/rbac.cyberjoker-rbac.yaml, as far as the shell goes:
#: `devs` reads widgets and RESTActions in the release namespace only while the demo user is on
FAKE_PORTAL_DEMO = """{{- if .Values.enableCyberjokerUser }}
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: devs-get-list-any-template-in-krateo-namespace
  namespace: {{ .Release.Namespace }}
rules:
- apiGroups: [widgets.templates.krateo.io]
  resources: ['*']
  verbs: [get, list]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: devs-get-list-any-template-in-krateo-namespace
  namespace: {{ .Release.Namespace }}
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: Role, name: devs-get-list-any-template-in-krateo-namespace}
subjects:
- {kind: Group, name: devs, apiGroup: rbac.authorization.k8s.io}
---
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: devs-get-any-restaction-in-krateo-namespace
  namespace: {{ .Release.Namespace }}
rules:
- apiGroups: [templates.krateo.io]
  resources: [restactions]
  verbs: [get]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: devs-get-any-restaction-in-krateo-namespace
  namespace: {{ .Release.Namespace }}
roleRef: {apiGroup: rbac.authorization.k8s.io, kind: Role, name: devs-get-any-restaction-in-krateo-namespace}
subjects:
- {kind: Group, name: devs, apiGroup: rbac.authorization.k8s.io}
{{- end }}
"""


def _fake_secret_pod(name: str, secrets: str, image: str) -> str:
    """A Deployment running `image` (tag: the chart's appVersion) whose pod pull secrets are the
    values at `secrets`, as the real private-image charts render them."""
    return ("apiVersion: apps/v1\nkind: Deployment\nmetadata:\n  name: " + name + "\nspec:\n  template:\n"
            "    spec:\n      {{- with " + secrets + " }}\n      imagePullSecrets:\n"
            "        {{- toYaml . | nindent 8 }}\n      {{- end }}\n      containers:\n      - name: main\n"
            "        image: \"" + image + ":{{ .Chart.AppVersion }}\"\n")


#: each chart's templates, real Helm templates (rendered by the real helm)
FAKE_CHART_TEMPLATES = {
    "portal": {"templates/rbac.shell-readers.yaml": FAKE_PORTAL_SHELL_READERS,
               "templates/rbac.cyberjoker-rbac.yaml": FAKE_PORTAL_DEMO},
    "dashboard-page": {"templates/rbac.readers.yaml": FAKE_PAGE_READERS},
    "settings-page": {"templates/rbac.readers.yaml": FAKE_PAGE_READERS},
    "agentgateway-policies": {
        "templates/cert-replay-hop.yaml": "{{- if .Values.certReplayHop.enabled }}\n" + """apiVersion: apps/v1
kind: Deployment
metadata:
  name: cert-replay-hop
spec:
  template:
    spec:
      {{- with .Values.certReplayHop.image.pullSecrets }}
      imagePullSecrets:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      containers:
      - name: hop
        image: "{{ .Values.certReplayHop.image.repository }}:{{ .Values.certReplayHop.image.tag | default .Chart.AppVersion }}"
""" + "{{- end }}\n",
        # the dashboard's hop: OFF in the chart's values, its image named only here
        "templates/ui-token-hop.yaml": "{{- if .Values.uiTokenHop.enabled }}\n" + """apiVersion: apps/v1
kind: Deployment
metadata:
  name: ui-token-hop
spec:
  template:
    spec:
      {{- with .Values.uiTokenHop.image.pullSecrets }}
      imagePullSecrets:
        {{- toYaml . | nindent 8 }}
      {{- end }}
      containers:
      - name: hop
        image: "{{ .Values.uiTokenHop.image.repository }}:{{ .Values.uiTokenHop.image.tag | default .Chart.AppVersion }}"
""" + "{{- end }}\n"},
    "alert-provider": {
        "templates/serviceaccount.yaml": """apiVersion: v1
kind: ServiceAccount
metadata:
  name: krateo-alert-provider
{{- with .Values.imagePullSecrets }}
imagePullSecrets:
  {{- toYaml . | nindent 2 }}
{{- end }}
""",
        "templates/deployment.yaml": """apiVersion: apps/v1
kind: Deployment
metadata:
  name: krateo-alert-provider
spec:
  template:
    spec:
      serviceAccountName: krateo-alert-provider
      containers:
      - name: provider
        image: "{{ .Values.image.repository }}:{{ .Values.image.tag | default .Chart.AppVersion }}"
""",
        "templates/job.yaml": """apiVersion: batch/v1
kind: Job
metadata:
  name: hyperdx-key-bootstrap
spec:
  template:
    spec:
      serviceAccountName: krateo-alert-provider
      restartPolicy: Never
      containers:
      - name: bootstrap
        image: "{{ .Values.image.repository }}:{{ .Values.image.tag | default .Chart.AppVersion }}"
"""},
    # an init image hard-coded in a template, named by no values.yaml
    "agentgateway-controller": {"templates/controller.yaml": """apiVersion: apps/v1
kind: Deployment
metadata:
  name: controller
spec:
  template:
    spec:
      initContainers:
      - name: init
        image: "ghcr.io/krateo-agentiko/agw-init:{{ .Chart.AppVersion }}"
      containers:
      - name: c
        image: "{{ .Values.image.registry }}/{{ .Values.image.repository }}:{{ .Values.image.tag }}"
"""},
    # run 26: frontend 1.8.34's deployment.yaml image line, through its krateo.image helper
    "frontend": {"templates/_helpers.tpl": """{{- define "krateo.image" -}}
{{- $g := .global | default dict -}}
{{- $registry := $g.imageRegistry | default .img.registry -}}
{{- $tag := .img.tag | default .defaultTag -}}
{{- if $registry -}}
{{- printf "%s/%s:%s" $registry .img.repository $tag -}}
{{- else -}}
{{- printf "%s:%s" .img.repository $tag -}}
{{- end -}}
{{- end -}}
""", "templates/deployment.yaml": """apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ .Release.Name }}
spec:
  template:
    spec:
      containers:
      - name: frontend
        image: {{ include "krateo.image" (dict "img" .Values.image "global" .Values.global "defaultTag" .Chart.AppVersion) | quote }}
"""},
    # #1572: the private-image components coreAgents turns on (installer 0.3.697's
    # inst.privateImageComponents), in the shape their REAL charts render (helm template, 2026-11-22):
    # the injected pull secret lands on the pod that runs the private image
    "repo-mcp-server": {"templates/deployment.yaml": _fake_secret_pod(
        name="repo-mcp-server", secrets=".Values.imagePullSecrets",
        image="ghcr.io/krateo-agentiko/repo-mcp-server")},
    "config-refs-mcp-server": {"templates/deployment.yaml": _fake_secret_pod(
        name="config-refs", secrets=".Values.imagePullSecrets", image="ghcr.io/krateo-agentiko/config-refs-mcp")},
    "agentiko-mcp-server": {"templates/deployment.yaml": _fake_secret_pod(
        name="agentiko-mcp-server", secrets=".Values.imagePullSecrets", image="ghcr.io/krateo-agentiko/agentiko-mcp-server")},
    "core-provider-agent": {"templates/chart-gate.yaml": _fake_secret_pod(
        name="core-provider-chart-gate-mcp-server", secrets=".Values.mcpServers.chartGate.imagePullSecrets",
        image="ghcr.io/krateo-agentiko/krateo-core-provider-chart-gate-mcp-server")},
    "render-authority": {"templates/pods.yaml": """{{- range $n, $img := dict "tool" "ghcr.io/krateo-agentiko/tool-by-digest@sha256:%s" "pinned" "ghcr.io/krateo-agentiko/tool-pinned@sha256:%s" }}
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ $n }}
spec:
  template:
    spec:
      containers:
      - name: main
        image: {{ $img | quote }}
{{- end }}
""" % ("f" * 64, "e" * 64)},
    # kagent 0.1.24: the upstream controller, ui and tools run PUBLIC ghcr.io/kagent-dev images with no
    # pull secret; the per-user tool server (perUserRbac, off by the chart's default; 057 turns it on in
    # its componentValues) carries perUserRbac.toolImagePullSecrets
    "kagent": {"templates/controller-configmap.yaml": """apiVersion: v1
kind: ConfigMap
metadata:
  name: kagent-controller
data:
  {{- if .Values.controller.agentImage.pullSecret }}
  IMAGE_PULL_SECRET: {{ .Values.controller.agentImage.pullSecret | quote }}
  {{- end }}
  GO_IMAGE_REGISTRY: {{ .Values.controller.goAgentImage.registry | default .Values.registry | quote }}
  GO_IMAGE_REPOSITORY: {{ .Values.controller.goAgentImage.repository | quote }}
  GO_IMAGE_TAG: {{ .Values.controller.goAgentImage.tag | quote }}
""", "templates/upstream.yaml": """{{- range $n := list "kagent-controller" "kagent-ui" }}
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: {{ $n }}
spec:
  template:
    spec:
      containers:
      - name: main
        image: "ghcr.io/kagent-dev/kagent/{{ trimPrefix "kagent-" $n }}:0.10.1"
{{- end }}
{{- if (dig "kagent-tools" "enabled" true (.Values.kagentapp | default dict)) }}
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: kagent-tools
spec:
  template:
    spec:
      containers:
      - name: tools
        image: "ghcr.io/kagent-dev/kagent/tools:0.3.1"
{{- end }}
""", "templates/cert-replay-tools.yaml": "{{- if .Values.perUserRbac.enabled }}\n" + _fake_secret_pod(
        name="kagent-tools", secrets=".Values.perUserRbac.toolImagePullSecrets",
        image="ghcr.io/krateo-agentiko/kagent-tools") + "{{- end }}\n"},
}


#: the `helm template` the suite renders with: the REAL helm (found before any fake is on PATH),
#: except FAKE_HELM_TEMPLATE_FAIL / _EMPTY = a chart name (the release name the preflight passes):
#: that chart's render fails / renders nothing
FAKE_HELM_TEMPLATE = """import os
import sys
REAL = %r
a = sys.argv[1:]
name = a[1] if len(a) > 1 else ""
if os.environ.get("FAKE_HELM_TEMPLATE_FAIL") == name:
    print(f"Error: execution error at ({name}/templates/hop.yaml:3:4): a required value is missing", file=sys.stderr)
    sys.exit(1)
if os.environ.get("FAKE_HELM_TEMPLATE_EMPTY") == name:
    sys.stdin.read()
    sys.exit(0)
if not REAL:
    print("Error: helm is not installed: the suite renders charts with the real helm", file=sys.stderr)
    sys.exit(1)
os.execv(REAL, [REAL, *a])
"""


#: run 26g: the pinned CRD charts, vendored (tests/fixtures/crd_charts). The fake registry serves each one under its
#: name (bench.crd_schema fetches a ghcr.io CRD chart in-process with the pull token, as the registry step does):
#: the vendored chart's CRDs at whatever version is asked for, as the fake publishes every chart at every version
#: (its Chart.yaml says that version). FAKE_CRD_REQUIRE="Kind:field,..." (read from this process's environment when
#: the chart is asked for) serves a CRD whose spec requires one more field, as the run606 harness's fake helm does for
#: the installer's vendored copy.
CRD_FIXTURE_CHARTS = Path(__file__).resolve().parent / "fixtures" / "crd_charts"


def crd_chart_tgz(chart_dir: Path, version: str, require: str = "") -> bytes:
    """The vendored CRD chart `chart_dir` at `version`, as a helm archive (its files under one top directory)."""
    import io
    import tarfile
    import yaml
    req = [x.split(":", 1) for x in require.split(",") if x]
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w:gz") as tf:
        for f in sorted(p for p in chart_dir.rglob("*") if p.is_file()):
            data = f.read_bytes()
            rel = f.relative_to(chart_dir)
            if rel.as_posix() == "Chart.yaml":
                data = yaml.safe_dump(dict(yaml.safe_load(data), version=version)).encode()
            if req and rel.parts[0] == "templates":
                crd = yaml.safe_load(data)
                for kind, field in req:
                    if crd["spec"]["names"]["kind"] == kind:
                        for v in crd["spec"]["versions"]:
                            spec = v["schema"]["openAPIV3Schema"]["properties"]["spec"]
                            spec["required"] = list(spec.get("required") or []) + [field]
                            spec.setdefault("properties", {})[field] = {"type": "string"}
                data = yaml.safe_dump(crd).encode()
            ti = tarfile.TarInfo(f"{chart_dir.name}/{rel.as_posix()}")
            ti.size = len(data)
            tf.addfile(ti, io.BytesIO(data))
    return buf.getvalue()


def fake_bearer(token: str) -> str:
    import hashlib
    return "fake-bearer-" + hashlib.sha256(token.encode()).hexdigest()[:24]


def _fake_ghcr():
    import base64
    import shutil
    import http.server
    import json
    import ssl
    import subprocess
    import tempfile
    import threading

    d = tempfile.mkdtemp(prefix="bench-ghcr-")
    cert, key = os.path.join(d, "cert.pem"), os.path.join(d, "key.pem")
    subprocess.run(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-keyout", key, "-out", cert,
                    "-days", "2", "-subj", "/CN=127.0.0.1", "-addext", "subjectAltName=IP:127.0.0.1"],
                   check=True, capture_output=True)
    known = {FAKE_GHCR_TOKEN, "scope401", "scope403", "redirect", "imgscope403"}
    bearers = {fake_bearer(t): t for t in known}
    blobs, http_blobs = {}, set()

    def chart_tgz(name, version):
        import io
        import tarfile
        import yaml
        chart = name.rsplit("/", 1)[1]
        if (CRD_FIXTURE_CHARTS / chart).is_dir():
            return crd_chart_tgz(CRD_FIXTURE_CHARTS / chart, version, os.environ.get("FAKE_CRD_REQUIRE", ""))
        buf = io.BytesIO()
        with tarfile.open(fileobj=buf, mode="w:gz") as tf:
            files = [("Chart.yaml", {"apiVersion": "v2", "name": chart, "version": version, "appVersion": version}),
                     ("values.yaml", FAKE_CHART_VALUES.get(chart, {}) if version != FAKE_CHART_DEEP
                      else "a: " + "{a: " * 1000 + "1" + "}" * 1000 + "\n")]
            tpls = dict(FAKE_CHART_TEMPLATES.get(chart) or {})
            # FAKE_PORTAL_CHART (read from this process's environment when the chart is asked for):
            # no-readers = a portal chart from before its reader groups (no shell-readers template);
            mode = os.environ.get("FAKE_PORTAL_CHART", "") if chart == "portal" else ""
            if mode == "no-readers":
                tpls.pop("templates/rbac.shell-readers.yaml")
            # other-namespace: one whose reader template binds its readers outside its release namespace
            if mode == "other-namespace":
                tpls["templates/rbac.shell-readers.yaml"] = tpls["templates/rbac.shell-readers.yaml"].replace(
                    "namespace: {{ $.Release.Namespace }}", "namespace: krateo-elsewhere")
            # FAKE_PAGE_READERS_ONLY=<group>: every page chart's own values grant that group alone
            only = os.environ.get("FAKE_PAGE_READERS_ONLY", "")
            if only and isinstance(files[1][1], dict) and "readerGroups" in files[1][1] and chart != "portal":
                files[1] = ("values.yaml", dict(files[1][1], readerGroups=[only]))
            if chart == "agentgateway-policies" and version == FAKE_CHART_HOP_UNRENDERED:
                tpls["templates/ui-token-hop.yaml"] = tpls["templates/ui-token-hop.yaml"].replace(
                    ".Values.uiTokenHop.enabled }}", ".Values.uiTokenHop.neverOn }}", 1)
            files += sorted(tpls.items())
            if chart == "agentgateway-policies":     # a subchart: its own values, its own appVersion
                files += [("charts/hop-sidecar/Chart.yaml", {"apiVersion": "v2", "name": "hop-sidecar",
                                                             "version": "9.0.1", "appVersion": "9.0.1"}),
                          ("charts/hop-sidecar/values.yaml",
                           {"image": {"repository": "ghcr.io/krateo-agentiko/hop-sidecar", "tag": ""}})]
            for fn, doc in files:
                data = (doc if isinstance(doc, str) else yaml.safe_dump(doc)).encode()
                ti = tarfile.TarInfo(f"{chart}/{fn}")
                ti.size = len(data)
                tf.addfile(ti, io.BytesIO(data))
        return buf.getvalue()

    class H(http.server.BaseHTTPRequestHandler):
        def _answer(self, code, body=b"", headers=()):
            self.send_response(code)
            for k, v in headers:
                self.send_header(k, v)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            if self.command != "HEAD":
                self.wfile.write(body)

        def do_GET(self):
            if self.path.startswith("/token"):
                auth = self.headers.get("Authorization") or ""
                try:
                    user, _, token = base64.b64decode(auth[len("Basic "):]).decode().partition(":")
                except ValueError:
                    return self._answer(401)
                if user != FAKE_GHCR_USER or token not in known:
                    return self._answer(401)
                if token == "redirect":
                    return self._answer(307, headers=[("Location", "https://elsewhere.invalid/token")])
                return self._answer(200, json.dumps({"token": fake_bearer(token)}).encode())
            if self.path.startswith("/blobstore/"):
                if self.headers.get("Authorization"):
                    return self._answer(400, b"an Authorization header reached the blob store")
                data = blobs.get(self.path[len("/blobstore/"):])
                return self._answer(200, data) if data is not None else self._answer(404)
            return self.do_HEAD()

        def do_HEAD(self):
            import hashlib
            if self.path.endswith("/manifests/" + FAKE_CHART_HEADER_DRIP):
                import time
                self.wfile.write(b"HTTP/1.1 200 OK\r\n")
                for i in range(200):
                    try:
                        self.wfile.write(b"X-Drip-%d: x\r\n" % i)
                        self.wfile.flush()
                    except OSError:
                        return
                    time.sleep(0.3)
                return
            token = bearers.get((self.headers.get("Authorization") or "")[len("Bearer "):])
            if token is None:
                return self._answer(401)
            if "/blobs/" in self.path:
                digest = self.path.rsplit("/blobs/", 1)[1]
                scheme = "http" if digest in http_blobs else "https"
                return self._answer(307, headers=[("Location", f"{scheme}://127.0.0.1:{self.server.server_address[1]}"
                                                               f"/blobstore/{digest}")])
            name, _, tag = self.path[len("/v2/"):].partition("/manifests/")
            if token in ("scope401", "scope403") and name.startswith("krateo-agentiko/"):
                return self._answer(int(token[-3:]))
            if token == "imgscope403" and name.startswith("krateo-agentiko/") and "/charts/" not in f"/{name}":
                return self._answer(403)
            if tag == FAKE_GHCR_UNPUBLISHED:
                return self._answer(404)
            if self.command == "GET" and "/charts/" in f"/{name}" and tag == FAKE_CHART_DRIP:
                import time
                self.send_response(200)
                self.send_header("Content-Length", "1000000")
                self.end_headers()
                for _ in range(600):
                    try:
                        self.wfile.write(b" ")
                        self.wfile.flush()
                    except OSError:
                        return
                    time.sleep(0.2)
                return
            if self.command == "GET" and "/charts/" in f"/{name}" and tag == FAKE_CHART_BIG_MANIFEST:
                return self._answer(200, b"{" + b" " * (4 * 1024 * 1024 + 10) + b"}")
            if self.command == "GET" and "/charts/" in f"/{name}":
                data = chart_tgz(name, tag)
                digest = "sha256:" + hashlib.sha256(data).hexdigest()
                # tampered IN PLACE (same size): the digest check, not the size bound, must catch it
                blobs[digest] = data[:-1] + bytes([data[-1] ^ 1]) if tag == FAKE_CHART_BAD_DIGEST else data
                if tag == FAKE_CHART_HTTP_BLOB:
                    http_blobs.add(digest)
                size = len(data) - (1 if tag == FAKE_CHART_BLOB_OVER_SIZE else 0)
                return self._answer(200, json.dumps({"schemaVersion": 2, "layers": [
                    {"mediaType": "application/vnd.cncf.helm.chart.content.v1.tar+gzip", "digest": digest,
                     "size": size}]}).encode())
            return self._answer(200)

        def log_message(self, *a):
            pass

    srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), H)
    ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    ctx.load_cert_chain(cert, key)
    srv.socket = ctx.wrap_socket(srv.socket, server_side=True)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    f = os.path.join(d, "ghcr-pull.env")
    with open(os.open(f, os.O_WRONLY | os.O_CREAT, 0o600), "w") as fh:
        fh.write(f"GHCR_PULL_USERNAME={FAKE_GHCR_USER}\nGHCR_PULL_TOKEN={FAKE_GHCR_TOKEN}\n")
    tpl = os.path.join(d, "fake_helm_template.py")
    with open(tpl, "w") as fh:
        fh.write("#!/usr/bin/env python3" + chr(10) + FAKE_HELM_TEMPLATE % shutil.which("helm"))
    os.chmod(tpl, 0o755)
    os.environ["FAKE_HELM_TEMPLATE_BIN"] = tpl
    return f"https://127.0.0.1:{srv.server_address[1]}", f, cert


os.environ["GHCR_API_URL"], os.environ["GHCR_PULL_ENV_FILE"], os.environ["SSL_CERT_FILE"] = _fake_ghcr()


@pytest.fixture
def _require_docker():
    """tests/test_k6_830.py needs_docker: skip unless a Docker daemon answers."""
    import shutil
    import subprocess
    if shutil.which("docker") is None or subprocess.run(["docker", "info"], capture_output=True).returncode != 0:
        pytest.skip("docker is not available")


def pytest_configure(config):
    config.addinivalue_line(
        "markers", "docker: runs containers (k6 / Chrome); deselect on the shared host with "
                   "-m 'not docker', CI runs them, one at a time (tests/test_k6_830.py needs_docker)")


@pytest.fixture(autouse=True)
def _stub_k8s_client_preflight(monkeypatch):
    """#320: cmd_check gate 8 / the cmd_phase6 pre-check call
    cluster._k8s_init(), which loads a real kubeconfig — unit tests must
    never do that (and a successful init leaks K8S_CLIENT_AVAILABLE=True
    across tests). Stub the GATE; tests of the gate itself bind the real
    function at module import time, and wiring tests re-patch explicitly.
    """
    import bench.cli as cli_mod
    monkeypatch.setattr(cli_mod, "_gate_k8s_client",
                        lambda: (True, "k8s_client: PASS (test stub)"))


@pytest.fixture(autouse=True)
def _stub_deploy_fingerprint(monkeypatch):
    """#320: _run_stage fingerprints the live snowplow Deployment around
    every stage (`kubectl get deploy -o json`). Unit tests must never shell
    real kubectl — stub the fingerprint to None (annotation fields become
    None / pod_rerolled_mid_stage=False). Tests that exercise the guard
    re-set `phases._snowplow_deploy_fingerprint` themselves; the real
    function is capturable at test-module import time (collection runs
    before fixtures).
    """
    import bench.phases as phases_mod
    monkeypatch.setattr(phases_mod, "_snowplow_deploy_fingerprint",
                        lambda: None)


@pytest.fixture(autouse=True)
def _stub_conv_discrimination_probes(monkeypatch):
    """Task #334a: browser_measure_stage's VERIFY block now snapshots
    `snowplow_refresher_completed_total` (HTTP /debug/vars) and fetches a
    bounded pod-log window (`kubectl logs --since-time`) to assemble the
    convergence-cell discrimination tuple. Unit tests must never reach the
    live cluster — neutralise BOTH seams so the tuple fails soft to all-None
    (the same path a cache-off pod takes).

    - `_snowplow_pod_log_window` is brand-new and only called from the VERIFY
      path → stub straight to None.
    - `read_snowplow_expvar_int` is a SHARED helper with its own dedicated
      unit tests (test_browser.py) that pass an explicit `base_url=` to drive
      a mocked transport. We delegate to the REAL function ONLY when a
      `base_url` is supplied (those unit tests); the VERIFY-path callers pass
      no base_url and get None. test_phases_s8bc re-binds the attribute
      explicitly and so overrides this wrapper entirely (fixtures apply
      before the test body).
    - `read_snowplow_expvar_map` (Task #217) is the map-valued sibling, called
      with no base_url from _run_stage's per-stage L1 snapshot. Same wrapper:
      delegate to the REAL function only when a base_url is supplied (its
      transport unit tests); base_url-less _run_stage callers get None, so the
      proof's l1_lookup_delta is None — the same path a cache-off pod takes.
    """
    import bench.browser as browser_mod
    _real_expvar = browser_mod.read_snowplow_expvar_int
    _real_expvar_map = browser_mod.read_snowplow_expvar_map

    def _expvar_or_none(key, *, base_url=None, timeout=10):
        if base_url is not None:
            return _real_expvar(key, base_url=base_url, timeout=timeout)
        return None

    def _expvar_map_or_none(key, *, base_url=None, timeout=10):
        if base_url is not None:
            return _real_expvar_map(key, base_url=base_url, timeout=timeout)
        return None

    monkeypatch.setattr(browser_mod, "read_snowplow_expvar_int",
                        _expvar_or_none)
    monkeypatch.setattr(browser_mod, "read_snowplow_expvar_map",
                        _expvar_map_or_none)
    monkeypatch.setattr(browser_mod, "_snowplow_pod_log_window",
                        lambda *a, **k: None)


@pytest.fixture(autouse=True)
def _stub_cache_list_transport(monkeypatch):
    """#178: neutralise the post-VERIFY CONTENT cache-list call by default.

    browser_measure_stage's CONTENT check calls
    `list_composition_names_from_cache(token)` when `cache_mode=="ON"` and a
    token is set — which does a LIVE `http_get` → `urllib.request.urlopen` to
    the default snowplow URL. In a bench UNIT test there is no snowplow, so it
    blocks on `sock.connect` (http_get timeout=120 × retries=3 ≈ 6 min) and
    HANGS the whole suite (#178: test_browser_measure_stage_cyber_uses_intra_
    user_consistency was the one that reached it, via cache_mode="ON").

    Default to None — the CONTENT check treats None as "cache-list transport
    unavailable, skip", so no measure-stage unit test can make a live call.
    This mirrors the expvar / k8s / deploy-fingerprint autouse stubs above (no
    live network from a unit test). It is stubbed at
    `list_composition_names_from_cache` (NOT at `http_get`/`urlopen`) so the
    http_get transport unit tests — which fake urlopen and call http_get with
    base_url=None — are NOT blinded.

    A test that DOES exercise the CONTENT-match path re-monkeypatches
    `list_composition_names_from_cache` explicitly; fixtures apply before the
    test body, so the per-test setattr wins over this default (see the Task
    #181 / #298 CONTENT tests, which are unaffected).
    """
    import bench.browser as browser_mod
    monkeypatch.setattr(browser_mod, "list_composition_names_from_cache",
                        lambda token: None)


@pytest.fixture(autouse=True)
def run_lock(tmp_path, monkeypatch):
    """The phase6 run lock, under the test's tmp_path (#1166). bench.cli takes a HOST-wide
    flock, /tmp/snowplow-bench.lock, so two real bench runs on one host refuse each other;
    BENCH_RUN_LOCK names another file. No test may take the host's lock: two parallel
    workers, or another session's suite on the same host, would refuse each other (exit 5).
    Autouse, so every test that reaches cmd_phase6 (directly, or through a `python -m bench`
    it starts) locks its own file; the lock's own arms take the path from here."""
    path = tmp_path / "snowplow-bench.lock"
    monkeypatch.setenv("BENCH_RUN_LOCK", str(path))
    return path


@pytest.fixture(autouse=True)
def run_trees(tmp_path, monkeypatch):
    """#1194: the durable run and evidence trees, under the test's tmp_path. The same run names
    recur across tests, and a run refuses an evidence directory an earlier run left, so each test
    needs its own; and a test that reaches a default never writes the operator's home."""
    monkeypatch.setenv("BENCH_RUNS_DIR", str(tmp_path / "bench-runs"))
    monkeypatch.setenv("BENCH_EVIDENCE_DIR", str(tmp_path / "bench-evidence"))
    return tmp_path / "bench-runs", tmp_path / "bench-evidence"


@pytest.fixture
def reset_k8s_state():
    """Reset bench.cluster k8s-client module globals between tests.

    Use this fixture in any test that monkey-patches `_k8s_init`,
    flips `K8S_CLIENT_AVAILABLE`, or sets the API client globals. Without
    it, mutations leak between cases.

    Risk Register §I R1.1 mitigation.
    """
    import bench.cluster as cluster_mod
    snapshot = {
        "K8S_CLIENT_AVAILABLE": cluster_mod.K8S_CLIENT_AVAILABLE,
        "_k8s_core": cluster_mod._k8s_core,
        "_k8s_rbac": cluster_mod._k8s_rbac,
        "_k8s_custom": cluster_mod._k8s_custom,
        "_k8s_apiext": cluster_mod._k8s_apiext,
        "_k8s_init_attempted": cluster_mod._k8s_init_attempted,
    }
    yield cluster_mod
    cluster_mod.K8S_CLIENT_AVAILABLE = snapshot["K8S_CLIENT_AVAILABLE"]
    cluster_mod._k8s_core = snapshot["_k8s_core"]
    cluster_mod._k8s_rbac = snapshot["_k8s_rbac"]
    cluster_mod._k8s_custom = snapshot["_k8s_custom"]
    cluster_mod._k8s_apiext = snapshot["_k8s_apiext"]
    cluster_mod._k8s_init_attempted = snapshot["_k8s_init_attempted"]


@pytest.fixture
def mock_kubectl(monkeypatch):
    """Install a recording subprocess.run; yield the call log.

    Each entry in the log is a dict {argv, input, rc, stdout, stderr}.
    By default every call returns rc=0 with empty stdout/stderr; the test
    can pre-load `log.replies` (a list of (rc, stdout, stderr) tuples) to
    return scripted outputs.
    """
    import subprocess as subprocess_mod

    class _Log:
        def __init__(self):
            self.calls: list[dict] = []
            self.replies: list[tuple[int, str, str]] = []

    log = _Log()

    def _fake_run(argv, **kwargs):
        rc, stdout, stderr = (0, "", "")
        if log.replies:
            rc, stdout, stderr = log.replies.pop(0)
        log.calls.append({
            "argv": list(argv),
            "input": kwargs.get("input"),
            "rc": rc,
            "stdout": stdout,
            "stderr": stderr,
        })

        class _FakeCompletedProcess:
            def __init__(self, rc, stdout, stderr):
                self.returncode = rc
                # subprocess.run with capture_output=True returns bytes
                # unless text=True; bench.cluster.kubectl uses bytes.
                if kwargs.get("text"):
                    self.stdout = stdout
                    self.stderr = stderr
                else:
                    self.stdout = stdout.encode() if isinstance(stdout, str) else stdout
                    self.stderr = stderr.encode() if isinstance(stderr, str) else stderr

        return _FakeCompletedProcess(rc, stdout, stderr)

    monkeypatch.setattr(subprocess_mod, "run", _fake_run)
    yield log


@pytest.fixture
def tmp_run_dir(tmp_path):
    """Yield a clean {runs_root}/{tag}/run-{ts}/-shaped path."""
    run_dir = tmp_path / "snowplow-runs" / "test-tag" / "run-20260602-test"
    run_dir.mkdir(parents=True, exist_ok=True)
    return run_dir


# ─── Block 3: Playwright fake-page fixture ──────────────────────────────────


class FakePage:
    """Minimal duck-typed Playwright Page stand-in for unit tests.

    Records every call so tests can assert on invocation order. The DOM
    state is a dict the test pre-populates; `evaluate()` dispatches on
    JS-string prefix to a method that consults the dict.

    Field semantics:
      _skeleton_scoped / _skeleton_raw / _skeleton_widget — return values
        for _WIDGET_SKELETON_COUNT_JS evaluate().
      _call_count — return value for the resource-timing /call probe.
      _errored_count — return value for `.ant-result-error`.count().
      _ui_count — return value for the verify_composition_count_ui JS.
      _has_token — return value for the K_user localStorage probe.
      _nav_timing — dict returned by the navigation-timing JS.
      _waterfall — dict returned by the waterfall-levels JS.
    """

    def __init__(self, *, skeleton_scoped: int = 0, skeleton_raw: int = 0,
                 skeleton_widget: int = 0, call_count: int = 0,
                 errored_count: int = 0, ui_count: int = -1,
                 has_token: bool = True,
                 rendered_cards: int = 0,
                 nav_timing: dict | None = None,
                 waterfall: dict | None = None,
                 url: str = "http://fake/login"):
        self._skeleton_scoped = skeleton_scoped
        self._skeleton_raw = skeleton_raw
        self._skeleton_widget = skeleton_widget
        # Task #284: return value for _RENDERED_COMP_CARDS_JS — the count of
        # composition cards the datagrid rendered on page 1 at nav-time.
        self._rendered_cards = rendered_cards
        self._call_count = call_count
        self._errored_count = errored_count
        self._ui_count = ui_count
        self._has_token = has_token
        self._nav_timing = nav_timing or {"domContentLoaded": 100,
                                          "loadComplete": 200}
        self._waterfall = waterfall or {"callCount": call_count,
                                        "waterfallMs": 0,
                                        "calls": [], "levels": []}
        self.url = url
        self.evaluate_log: list[str] = []
        self.goto_log: list[tuple] = []
        self.screenshot_log: list[str] = []
        self.response_listeners: list = []

    def evaluate(self, js, *args):
        self.evaluate_log.append(js)
        # Match by canonical prefix snippets — keep the heuristic robust
        # to whitespace tweaks in the JS literals.
        # Task #284 rendered-card count: the JS takes a `namePrefix` arg and
        # returns matched.size. Match on the distinctive `matched.size` /
        # `createTreeWalker` shape BEFORE the skeleton branch (the skeleton JS
        # also uses createTreeWalker-free querySelectorAll, so no overlap, but
        # be explicit to keep the dispatch order-robust).
        if "matched.size" in js and "namePrefix" in js:
            return self._rendered_cards
        if "EXCLUDED_ANCESTORS" in js:
            return {"scoped": self._skeleton_scoped,
                    "raw": self._skeleton_raw,
                    "widget_scoped": self._skeleton_widget}
        # Order-sensitive: the verify_composition_count_ui JS contains both
        # `K_user` AND `dashboard-compositions-panel-row-piechart`. Match the
        # more-specific UI-count probe FIRST so the login-token branch does
        # not eat the verify call.
        if "dashboard-compositions-panel-row-piechart" in js:
            return self._ui_count
        if "K_user" in js:
            return self._has_token
        if "performance.clearResourceTimings" in js:
            return None
        if "filter(e => e.name.includes('/call')).length" in js:
            return self._call_count
        if "GAP_MS" in js and "calls.length" in js:
            return dict(self._waterfall, callCount=self._call_count)
        if "navigation" in js and "loadEventEnd" in js:
            return self._nav_timing
        if "scrollIntoView" in js:
            return True
        return None

    def goto(self, url, **kwargs):
        self.goto_log.append((url, kwargs))
        self.url = url

    def click(self, selector, **kwargs):
        # Behavioural no-op for login flow.
        return None

    def wait_for_timeout(self, ms):
        return None

    def wait_for_load_state(self, state, **kwargs):
        return None

    def screenshot(self, path: str, **kwargs):
        self.screenshot_log.append(path)
        # Touch the file so callers that stat() the path see a file exists.
        try:
            from pathlib import Path
            Path(path).parent.mkdir(parents=True, exist_ok=True)
            Path(path).write_bytes(b"\x89PNG\r\n\x1a\n")
        except Exception:
            pass

    def on(self, event, handler):
        self.response_listeners.append((event, handler))

    def remove_listener(self, event, handler):
        self.response_listeners = [
            (e, h) for (e, h) in self.response_listeners
            if not (e == event and h is handler)
        ]

    # keyboard.type and locator are used by login + validation paths.
    @property
    def keyboard(self):
        class _KB:
            def type(self, text, delay=0):
                return None
        return _KB()

    def locator(self, selector):
        page = self

        class _Locator:
            def count(self_inner):
                if selector == ".ant-result-error":
                    return page._errored_count
                return 0
        return _Locator()


@pytest.fixture
def fake_page():
    """Yield a FakePage with sensible defaults (no skeletons, 16 /calls,
    valid token, dashboard-shaped UI count).
    """
    return FakePage(
        skeleton_scoped=0,
        skeleton_raw=0,
        skeleton_widget=0,
        call_count=16,
        errored_count=0,
        ui_count=0,
        has_token=True,
    )
