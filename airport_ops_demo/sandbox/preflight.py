"""Preflight readiness and org-policy posture checks for the turnkey sandbox."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Any

import google.auth
import requests

from airport_ops_demo.sandbox.config import (
    SandboxConfig,
    get_access_token,
    get_active_account,
    parse_gcloud_json,
    run_cmd,
)

ORG_POLICY_CONSTRAINTS = (
    "compute.skipDefaultNetworkCreation",
    "gcp.resourceLocations",
    "iam.allowedPolicyMemberDomains",
    "iam.automaticIamGrantsForDefaultServiceAccounts",
)

# Canonical regional location prefix groups accepted by gcp.resourceLocations.
_REGION_PREFIX_GROUPS = {
    "us-": ("in:us-locations", "in:northamerica-locations"),
    "northamerica-": ("in:northamerica-locations",),
    "europe-": ("in:europe-locations", "in:eu-locations"),
    "asia-": ("in:asia-locations", "in:apac-locations"),
    "australia-": ("in:australia-locations", "in:apac-locations"),
    "southamerica-": ("in:southamerica-locations",),
    "me-": ("in:me-locations",),
    "africa-": ("in:africa-locations",),
}


@dataclass(frozen=True)
class CheckResult:
    """Single preflight verification check."""

    name: str
    status: str  # PASS | ADAPTED | WARN | FAIL
    detail: str


def _is_region_allowed(region: str, rules: list[dict[str, Any]]) -> tuple[bool, str]:
    """Evaluate gcp.resourceLocations rules conservatively against cfg.region."""
    if not rules:
        return True, "No resourceLocations restriction rules present."

    allowed: set[str] = set()
    denied: set[str] = set()
    allow_all = False
    for rule in rules:
        if rule.get("allowAll"):
            allow_all = True
        values = rule.get("values", {})
        allowed.update(values.get("allowedValues", []) or [])
        denied.update(values.get("deniedValues", []) or [])

    region_tokens = {region, f"in:{region}-locations"}
    for prefix, groups in _REGION_PREFIX_GROUPS.items():
        if region.startswith(prefix):
            region_tokens.update(groups)

    if any(tok in denied for tok in region_tokens):
        return False, f"Region {region} is blocked by deniedValues={sorted(denied)}."

    if allow_all or not allowed:
        return True, f"Region {region} is permitted."

    if any(tok in allowed for tok in region_tokens):
        return True, f"Region {region} matches allowedValues={sorted(allowed)}."

    return (
        False,
        f"Region {region} is not in allowedValues={sorted(allowed)} — choose an allowed --region.",
    )


def _check_identity() -> list[CheckResult]:
    results: list[CheckResult] = []
    active_account = ""
    try:
        active_account = get_active_account()
        results.append(CheckResult("gcloud_identity", "PASS", f"Active account: {active_account}"))
    except Exception as exc:  # noqa: BLE001
        results.append(CheckResult("gcloud_identity", "FAIL", str(exc)))

    try:
        creds, adc_project = google.auth.default(
            scopes=["https://www.googleapis.com/auth/cloud-platform"]
        )
        adc_info = getattr(creds, "service_account_email", None) or (
            f"ADC configured (quota/default project={adc_project or 'unset'})"
        )
        results.append(CheckResult("adc_credentials", "PASS", str(adc_info)))
    except Exception as exc:  # noqa: BLE001
        results.append(
            CheckResult(
                "adc_credentials",
                "FAIL",
                f"ADC unavailable ({exc}). Run `gcloud auth application-default login`.",
            )
        )
    return results


def _check_project_and_billing(cfg: SandboxConfig) -> CheckResult:
    res = run_cmd(
        ["gcloud", "projects", "describe", cfg.project_id, "--format=json"],
        check=False,
    )
    if res.returncode != 0:
        return CheckResult(
            "project_exists",
            "FAIL",
            f"Project {cfg.project_id!r} unreachable: {res.stderr.strip()[:200]}",
        )
    proj = parse_gcloud_json(res.stdout)
    state = proj.get("lifecycleState", "UNKNOWN")
    if state != "ACTIVE":
        return CheckResult(
            "project_exists",
            "FAIL",
            f"Project {cfg.project_id!r} lifecycleState={state} (expected ACTIVE).",
        )

    bill_res = run_cmd(
        ["gcloud", "billing", "projects", "describe", cfg.project_id, "--format=json"],
        check=False,
    )
    if bill_res.returncode != 0:
        return CheckResult(
            "project_billing",
            "WARN",
            "Could not query billing status (ensure Cloud Billing API / permission is granted): "
            f"{bill_res.stderr.strip()[:160]}",
        )
    bill_info = parse_gcloud_json(bill_res.stdout)
    if not bill_info.get("billingEnabled", False):
        return CheckResult(
            "project_billing",
            "FAIL",
            f"Billing is disabled on project {cfg.project_id!r}.",
        )
    return CheckResult(
        "project_and_billing",
        "PASS",
        f"Project {cfg.project_id} (number={proj.get('projectNumber', cfg.project_number)}) "
        f"ACTIVE; billingAccount={bill_info.get('billingAccountName', 'enabled')}.",
    )


def _check_caller_permissions(cfg: SandboxConfig) -> CheckResult:
    try:
        token = get_access_token()
    except Exception as exc:  # noqa: BLE001
        return CheckResult("caller_permissions", "FAIL", f"Token fetch failed: {exc}")

    url = f"https://cloudresourcemanager.googleapis.com/v1/projects/{cfg.project_id}:testIamPermissions"
    required = [
        "resourcemanager.projects.get",
        "resourcemanager.projects.setIamPolicy",
    ]
    extended = required + [
        "serviceusage.services.enable",
        "iam.serviceAccounts.create",
        "bigquery.datasets.create",
        "storage.buckets.create",
    ]
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    resp = requests.post(url, headers=headers, json={"permissions": extended}, timeout=20)
    if resp.status_code == 400:
        resp = requests.post(url, headers=headers, json={"permissions": required}, timeout=20)
    if resp.status_code != 200:
        return CheckResult(
            "caller_permissions",
            "WARN",
            f"testIamPermissions returned HTTP {resp.status_code}: {resp.text[:160]}",
        )
    granted = set(resp.json().get("permissions", []))
    missing_core = [perm for perm in required if perm not in granted]
    if missing_core:
        return CheckResult(
            "caller_permissions",
            "FAIL",
            f"Caller lacks required owner/admin permissions on {cfg.project_id}: {missing_core}",
        )
    return CheckResult(
        "caller_permissions",
        "PASS",
        f"Verified {len(granted)} project admin permissions via testIamPermissions.",
    )


def _check_org_policies(cfg: SandboxConfig) -> list[CheckResult]:
    results: list[CheckResult] = []
    for constraint in ORG_POLICY_CONSTRAINTS:
        res = run_cmd(
            [
                "gcloud",
                "org-policies",
                "describe",
                constraint,
                f"--project={cfg.project_id}",
                "--effective",
                "--format=json",
            ],
            check=False,
        )
        if res.returncode != 0:
            err = res.stderr.strip()
            if "NOT_FOUND" in err or "not found" in err.lower():
                results.append(
                    CheckResult(f"org_policy:{constraint}", "PASS", "Not enforced (default allow).")
                )
            else:
                results.append(
                    CheckResult(
                        f"org_policy:{constraint}",
                        "WARN",
                        f"Could not inspect effective policy (non-blocking): {err[:140]}",
                    )
                )
            continue

        policy = parse_gcloud_json(res.stdout)
        rules = policy.get("spec", {}).get("rules", []) or []
        enforced = any(rule.get("enforce") is True for rule in rules)

        if constraint == "compute.skipDefaultNetworkCreation":
            posture = (
                "Enforced — sandbox provisions custom VPC sandbox-vpc + subnet automatically."
                if enforced
                else "Not enforced — sandbox still provisions isolated custom VPC sandbox-vpc."
            )
            results.append(
                CheckResult(
                    f"org_policy:{constraint}",
                    "ADAPTED" if enforced else "PASS",
                    posture,
                )
            )
        elif constraint == "iam.allowedPolicyMemberDomains":
            has_domain_rule = any(
                (rule.get("values", {}) or {}).get("allowedValues") for rule in rules
            )
            posture = (
                "Enforced — sandbox avoids allUsers/external defaults; use allowed-domain emails for grant-tester."
                if has_domain_rule
                else "No domain restriction active."
            )
            results.append(
                CheckResult(
                    f"org_policy:{constraint}",
                    "ADAPTED" if has_domain_rule else "PASS",
                    posture,
                )
            )
        elif constraint == "iam.automaticIamGrantsForDefaultServiceAccounts":
            posture = (
                "Enforced — sandbox never uses default Compute SA; uses dedicated least-privilege SAs."
                if enforced
                else "Not enforced — sandbox still enforces zero default Compute SA usage."
            )
            results.append(
                CheckResult(
                    f"org_policy:{constraint}",
                    "ADAPTED" if enforced else "PASS",
                    posture,
                )
            )
        elif constraint == "gcp.resourceLocations":
            allowed, detail = _is_region_allowed(cfg.region, rules)
            results.append(
                CheckResult(
                    f"org_policy:{constraint}",
                    "PASS" if allowed else "FAIL",
                    detail,
                )
            )
    return results


def _check_regional_quotas(cfg: SandboxConfig) -> CheckResult:
    res = run_cmd(
        [
            "gcloud",
            "compute",
            "regions",
            "describe",
            cfg.region,
            f"--project={cfg.project_id}",
            "--format=json",
        ],
        check=False,
    )
    if res.returncode != 0:
        err = res.stderr.strip()
        if "API [compute.googleapis.com] not enabled" in err or "has not been used" in err:
            return CheckResult(
                "regional_quota",
                "ADAPTED",
                "compute.googleapis.com not enabled yet (will be enabled during `up`).",
            )
        return CheckResult(
            "regional_quota",
            "WARN",
            f"Unable to inspect compute quotas in {cfg.region}: {err[:160]}",
        )

    info = parse_gcloud_json(res.stdout)
    quotas = {q.get("metric"): q for q in info.get("quotas", []) or [] if q.get("metric")}
    cpus = quotas.get("CPUS")
    if cpus:
        limit = float(cpus.get("limit", 0))
        usage = float(cpus.get("usage", 0))
        avail = limit - usage
        if limit <= 0 or avail < 4:
            return CheckResult(
                "regional_quota",
                "FAIL",
                f"Insufficient regional CPUS quota in {cfg.region}: limit={limit}, usage={usage}.",
            )
        return CheckResult(
            "regional_quota",
            "PASS",
            f"Regional {cfg.region} CPUS available={avail:g} (limit={limit:g}, usage={usage:g}).",
        )
    return CheckResult("regional_quota", "PASS", f"Compute region {cfg.region} reachable.")


def run_preflight(cfg: SandboxConfig) -> dict[str, Any]:
    """Run all turnkey sandbox preflight checks and return a structured report."""
    checks: list[CheckResult] = []
    checks.extend(_check_identity())
    checks.append(_check_project_and_billing(cfg))
    checks.append(_check_caller_permissions(cfg))
    checks.extend(_check_org_policies(cfg))
    checks.append(_check_regional_quotas(cfg))

    ok = all(c.status != "FAIL" for c in checks)
    return {
        "ok": ok,
        "project_id": cfg.project_id,
        "region": cfg.region,
        "checks": [asdict(c) for c in checks],
    }
