"""The installer's registryAuth a bench install writes: krateo-057's, from ONE declared record.

WHY (run 35). The bench's values set registryAuth.imagePullSecretName to a Secret of the bench's own
(bench-ghcr-image-pull, since run 19: installer 0.3.468 rendered its derived image-pull Secret only under
coreAgents / specialistAgents). 057 leaves it empty, so the installer derives krateo-registry-image-pull
from registryAuth (templates/imagepull-secret.yaml). The kagent chart names THAT default in its own values
(controller.agentImage.pullSecret) and its controller starts every agent pod with it: on the bench nothing
created it, and all 7 agent pods pulled ghcr.io/krateo-agentiko/golang-adk anonymously (401,
ImagePullBackOff, the platform step failed at 2700 s, both arms). Installer 0.3.754 derives the Secret
under the predicate the injection reads (inst.imagePullOn), so the reason for the opt-out is gone.

THE RECORD (bench/installer_registry_auth_057.json): 057's Installer CR spec.registryAuth, every field
the installer's schema declares, as read, with where: enabled, imagePullSecretName, insecureSkipVerifyTLS,
passwordRef, registries. The username is NEVER read (it is an account name from the operator's pull-token
file, piped into helm at install time); a registries[] entry's username is dropped too. `record` writes it
with the features record (bench.installer_features record); `drift` compares it.

THE BENCH'S registryAuth (values_block) is the record's, field for field, plus the username at install.
Nothing is a deviation: imagePullSecretName stays what 057 has, so the installer derives the Secret the
same way. The bench creates what 057 has before the installer runs: the token Secret passwordRef names.

THE CHART CHECK (check_chart): the installer chart must declare every recorded field (its values.schema.json
registryAuth), and the passwordRef namespace must be the one the bench creates the token Secret in. The
name the installer derives its image-pull Secret under is read by the registry preflight
(bench.ghcr_pull derived_pull_secrets), which refuses any chart that names a pull Secret nothing creates.

Stdlib + PyYAML.
"""

from __future__ import annotations

import json
import os
import re

from bench.noanswer import redact_ref

RECORD_PATH = os.path.join(os.path.dirname(os.path.abspath(__file__)), "installer_registry_auth_057.json")
RECORD_KIND = "installer_registry_auth_057"
_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")
_INSTALLER_GROUP = "composition.krateo.io"
#: the fields recorded: {field: type}; passwordRef and registries by shape below
FIELDS = {"enabled": bool, "imagePullSecretName": str, "insecureSkipVerifyTLS": bool}
REF_KEYS = ("name", "namespace", "key")


class Refused(ValueError):
    """Why a record, a reading or a chart cannot be used, naming what."""


def _ref(ref, what: str) -> dict:
    if not isinstance(ref, dict) or set(ref) - set(REF_KEYS) or not all(isinstance(v, str) for v in ref.values()):
        raise Refused(f"{what}: not a passwordRef of text name / namespace / key")
    return {k: ref[k] for k in REF_KEYS if k in ref}


def _registry_auth(ra, what: str) -> dict:
    """`ra` as the record keeps it, or Refused: every field present, the username never."""
    if not isinstance(ra, dict):
        raise Refused(f"{what}: no registryAuth")
    out = {}
    for f, t in FIELDS.items():
        if not isinstance(ra.get(f), t):
            raise Refused(f"{what}: registryAuth.{f} is absent or not a {t.__name__} (the record names every field "
                          f"057's CR carries, an empty imagePullSecretName included)")
        out[f] = ra[f]
    out["passwordRef"] = _ref(ra.get("passwordRef"), f"{what}: registryAuth.passwordRef")
    regs = ra.get("registries")
    if not isinstance(regs, list):
        raise Refused(f"{what}: registryAuth.registries is absent or not a list")
    out["registries"] = []
    for i, r in enumerate(regs):
        if not isinstance(r, dict) or not isinstance(r.get("repo"), str):
            raise Refused(f"{what}: registryAuth.registries[{i}] has no repo")
        if redact_ref(r["repo"]) != r["repo"]:
            # #1782: credentials in a repo URL are never copied (the record, its drift lines and its values block are
            # printed and written) and never installed without: refused, naming only the redacted reference
            raise Refused(f"{what}: registryAuth.registries[{i}].repo carries credentials in its URL "
                          f"({redact_ref(r['repo'])}); the bench will not copy or install it. Use the registry auth "
                          f"secret (passwordRef) instead")
        e = {"repo": r["repo"]}
        if "insecureSkipVerifyTLS" in r:
            e["insecureSkipVerifyTLS"] = bool(r["insecureSkipVerifyTLS"])
        if "passwordRef" in r:
            e["passwordRef"] = _ref(r["passwordRef"], f"{what}: registryAuth.registries[{i}].passwordRef")
        out["registries"].append(e)
    return out


def validate(rec) -> dict:
    if not isinstance(rec, dict) or rec.get("kind") != RECORD_KIND:
        raise Refused(f"not an {RECORD_KIND} record")
    read = rec.get("read")
    if not isinstance(read, dict) or not _DATE.fullmatch(str(read.get("date") or "")) \
            or not read.get("installer_version"):
        raise Refused("the record names no reading (read.date, read.installer_version)")
    if rec.get("registry_auth") != _registry_auth(rec.get("registry_auth"), "the record"):
        raise Refused("the record's registry_auth holds more than the recorded fields (a username is never kept)")
    return rec


def load(path: str = RECORD_PATH) -> dict:
    with open(path, encoding="utf-8") as fh:
        return validate(json.load(fh))


def cr_reading(listed) -> tuple[str, dict]:
    """(the installer version, registryAuth without its username) of `kubectl get installers.<group> -A -o json`:
    exactly one Installer."""
    items = (listed or {}).get("items") if isinstance(listed, dict) else None
    if not isinstance(items, list) or len(items) != 1 or not isinstance(items[0], dict):
        raise Refused(f"the reading lists {len(items) if isinstance(items, list) else 'no'} Installer(s), want exactly 1")
    group, _, ver = str(items[0].get("apiVersion") or "").partition("/")
    m = re.fullmatch(r"v(\d+)-(\d+)-(\d+)", ver)
    if group != _INSTALLER_GROUP or not m:
        raise Refused(f"the Installer's apiVersion {items[0].get('apiVersion')!r} names no installer version")
    return ".".join(m.groups()), _registry_auth((items[0].get("spec") or {}).get("registryAuth"), "the Installer CR")


def record(listed, date: str) -> dict:
    if not _DATE.fullmatch(date or ""):
        raise Refused(f"--date {date!r} is not YYYY-MM-DD")
    version, ra = cr_reading(listed)
    return validate({"kind": RECORD_KIND,
                     "read": {"date": date, "installer_version": version,
                              "object": f"installers.{_INSTALLER_GROUP} (the one Installer CR), spec.registryAuth "
                                        "(every field but the username, which is never read)"},
                     "registry_auth": ra})


def drift(rec: dict, listed) -> list[str]:
    """What moved between the record and a fresh reading of 057 (empty: nothing)."""
    _, ra = cr_reading(listed)
    now = rec["registry_auth"]
    return [f"registryAuth.{k}: {json.dumps(now.get(k))} in the record, {json.dumps(ra.get(k))} on 057 now"
            for k in sorted(set(now) | set(ra)) if now.get(k) != ra.get(k)]


def values_block(rec: dict | None = None) -> str:
    """The `registryAuth:` map of a values document: the record's fields, the username left to the install."""
    ra = (load() if rec is None else validate(rec))["registry_auth"]
    ref = ra["passwordRef"]
    lines = ["registryAuth:", f"  enabled: {json.dumps(ra['enabled'])}",
             "  # username: set at install from the pull-token file, piped into helm's -f - (not kept)",
             "  passwordRef:"]
    lines += [f"    {k}: {json.dumps(ref[k])}" for k in REF_KEYS if k in ref]
    lines += [f"  imagePullSecretName: {json.dumps(ra['imagePullSecretName'])}",
              f"  insecureSkipVerifyTLS: {json.dumps(ra['insecureSkipVerifyTLS'])}"]
    if ra["registries"]:
        import yaml
        lines.append("  registries:")
        lines += ["    " + ln for ln in yaml.safe_dump(ra["registries"], default_flow_style=False).splitlines()]
    else:
        lines.append("  registries: []")
    return "\n".join(lines) + "\n"


def check_chart(installer_pulled: str, token_namespace: str, rec: dict | None = None) -> list[str]:
    """The lines to say, or Refused: the chart declares every recorded field, the token Secret is created
    where passwordRef reads it."""
    from bench import installer_features
    rec = load() if rec is None else validate(rec)
    ra = rec["registry_auth"]
    version, schema = installer_features.chart_schema(installer_pulled)
    props = (((schema.get("properties") or {}).get("registryAuth") or {}).get("properties")) or {}
    missing = sorted(set(ra) - set(props))
    if missing:
        raise Refused(f"installer {version} declares no registryAuth.{', registryAuth.'.join(missing)}: 057's "
                      f"registryAuth cannot be written as it is")
    ns = ra["passwordRef"].get("namespace") or token_namespace
    if ns != token_namespace:
        raise Refused(f"057's registryAuth.passwordRef is in namespace {ns!r}; the bench creates the token Secret "
                      f"in {token_namespace!r}")
    how = ("the installer derives the image-pull Secret" if not ra["imagePullSecretName"]
           else f"imagePullSecretName {ra['imagePullSecretName']!r} (a Secret the bench would have to create)")
    return [f"registryAuth: 057's (read {rec['read']['date']}, installer {rec['read']['installer_version']}): "
            f"enabled={ra['enabled']}, passwordRef {ra['passwordRef'].get('name')}/{ra['passwordRef'].get('key')}, "
            f"imagePullSecretName {ra['imagePullSecretName']!r}: {how} from the token Secret"]
