"""Time-boxed tester IAM, dataset ACLs (?accessPolicyVersion=3), and RLS/CLS management."""

from __future__ import annotations

import logging
import re
import urllib.parse
from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from typing import Any

import google.auth
from google.auth.transport.requests import AuthorizedSession
from google.cloud import bigquery

from airport_ops_demo.sandbox.config import SandboxConfig

LOGGER = logging.getLogger(__name__)

_CLOUD_PLATFORM_SCOPE = "https://www.googleapis.com/auth/cloud-platform"
_CRM_BASE = "https://cloudresourcemanager.googleapis.com/v3"
_IAM_BASE = "https://iam.googleapis.com/v1"
_BQ_BASE = "https://bigquery.googleapis.com/bigquery/v2"
_BQ_CONN_BASE = "https://bigqueryconnection.googleapis.com/v1"

JOB_LISTER_ROLE_ID = "airportSandboxJobLister"
TESTER_CONDITION_TITLE = "airport_sandbox_tester_ttl"
TESTER_CONDITION_DESCRIPTION = "Managed by sandbox_cli grant-tester"
SCRATCH_DEFAULT_EXPIRATION_MS = "604800000"  # 7 days

_VALID_PREFIXES = (
    "user:",
    "group:",
    "serviceAccount:",
    "principal:",
    "principalSet:",
)
_SAFE_MEMBER_RE = re.compile(r"^[A-Za-z0-9_.:/@+=-]+$")
_EXPIRY_EXPR_RE = re.compile(r"timestamp\('([^']+)'\)")

_PROJECT_TESTER_ROLES: tuple[str, ...] = (
    "roles/bigquery.jobUser",
    "roles/bigquery.studioUser",
    "roles/dataplex.catalogViewer",
    "roles/dataplex.dataScanDataViewer",
    "roles/datalineage.viewer",
    "roles/aiplatform.notebookRuntimeUser",
)

_SALES_CLS_POLICIES: tuple[str, ...] = (
    "staff_ssn_masking_policy",
    "staff_email_masking_policy",
    "staff_salary_masking_policy",
)

_ADMIN_CLS_POLICIES: tuple[str, ...] = (
    "staff_ssn_raw_policy",
    "staff_email_raw_policy",
    "staff_salary_raw_policy",
    "staff_bank_account_access_policy",
)


def normalize_member(member: str) -> str:
    """Normalize an IAM principal string, defaulting bare emails to ``user:``.

    Raises:
        ValueError: If ``member`` is empty, contains unsafe characters, or lacks a valid format.
    """
    raw = str(member or "").strip()
    if not raw:
        raise ValueError("member must not be empty")
    if any(ch.isspace() for ch in raw):
        raise ValueError(f"member must not contain whitespace: {member!r}")

    if raw.startswith(_VALID_PREFIXES):
        normalized = raw
    else:
        if "@" not in raw or ":" in raw:
            raise ValueError(
                f"Bare member must be a valid email address or carry a principal prefix: {member!r}"
            )
        normalized = f"user:{raw}"

    if not _SAFE_MEMBER_RE.fullmatch(normalized):
        raise ValueError(f"Unsafe characters in IAM member identifier: {normalized!r}")
    return normalized


def _get_http_session(http_session: Any | None = None) -> Any:
    if http_session is not None:
        return http_session
    creds, _ = google.auth.default(scopes=[_CLOUD_PLATFORM_SCOPE])
    return AuthorizedSession(creds)


def _get_bq_client(cfg: SandboxConfig, bq_client: Any | None = None) -> Any:
    if bq_client is not None:
        return bq_client
    return bigquery.Client(project=cfg.project_id, location=cfg.region)


def _request_json(
    session: Any,
    method: str,
    url: str,
    *,
    expected_statuses: tuple[int, ...] = (200,),
    **kwargs: Any,
) -> tuple[int, dict[str, Any]]:
    resp = session.request(method, url, **kwargs)
    status = int(resp.status_code)
    text = getattr(resp, "text", "") or ""
    if status not in expected_statuses:
        raise RuntimeError(f"HTTP {status} from {method} {url}: {text[:500]}")
    if not text.strip():
        return status, {}
    try:
        data = resp.json()
        return status, data if isinstance(data, dict) else {"items": data}
    except ValueError:
        return status, {}


def _is_tester_condition(condition: dict[str, Any] | None) -> bool:
    if not isinstance(condition, dict):
        return False
    return (
        condition.get("title") == TESTER_CONDITION_TITLE
        or condition.get("description") == TESTER_CONDITION_DESCRIPTION
    )


def _build_ttl_condition(expires_iso: str) -> dict[str, str]:
    return {
        "title": TESTER_CONDITION_TITLE,
        "description": TESTER_CONDITION_DESCRIPTION,
        "expression": f"request.time < timestamp('{expires_iso}')",
    }


def _upsert_conditional_binding(
    policy: dict[str, Any],
    roles: tuple[str, ...] | list[str],
    member: str,
    condition: dict[str, str],
) -> dict[str, Any]:
    bindings: list[dict[str, Any]] = list(policy.get("bindings") or [])
    target_roles = set(roles)

    # First remove member from any existing tester-managed binding for target_roles
    # so renewals cleanly replace stale TTL timestamps instead of accumulating duplicates.
    cleaned: list[dict[str, Any]] = []
    for b in bindings:
        role = b.get("role")
        cond = b.get("condition")
        members = list(b.get("members") or [])
        if role in target_roles and _is_tester_condition(cond) and member in members:
            members = [m for m in members if m != member]
            if not members:
                continue
            b = {**b, "members": members}
        cleaned.append(b)

    for role in roles:
        matched = next(
            (
                b
                for b in cleaned
                if b.get("role") == role and b.get("condition") == condition
            ),
            None,
        )
        if matched is not None:
            members = list(matched.get("members") or [])
            if member not in members:
                members.append(member)
                matched["members"] = sorted(members)
        else:
            cleaned.append(
                {
                    "role": role,
                    "members": [member],
                    "condition": dict(condition),
                }
            )

    updated = dict(policy)
    updated["version"] = 3
    updated["bindings"] = cleaned
    return updated


def _remove_tester_member_from_policy(
    policy: dict[str, Any],
    member: str,
    *,
    roles_filter: set[str] | None = None,
) -> tuple[dict[str, Any], bool]:
    changed = False
    new_bindings: list[dict[str, Any]] = []
    for b in policy.get("bindings") or []:
        role = b.get("role")
        cond = b.get("condition")
        members = list(b.get("members") or [])
        should_check = _is_tester_condition(cond) and (roles_filter is None or role in roles_filter)
        if should_check and member in members:
            members = [m for m in members if m != member]
            changed = True
            if not members:
                continue
            b = {**b, "members": members}
        new_bindings.append(b)
    updated = dict(policy)
    updated["version"] = 3
    updated["bindings"] = new_bindings
    return updated, changed


def ensure_job_lister_role(cfg: SandboxConfig, *, http_session: Any | None = None) -> str:
    """Create, undelete, or verify the single-permission ``airportSandboxJobLister`` custom role."""
    session = _get_http_session(http_session)
    role_name = f"projects/{cfg.project_id}/roles/{JOB_LISTER_ROLE_ID}"
    role_url = f"{_IAM_BASE}/{role_name}"

    status, existing = _request_json(session, "GET", role_url, expected_statuses=(200, 404))
    if status == 404:
        create_url = f"{_IAM_BASE}/projects/{cfg.project_id}/roles"
        payload = {
            "roleId": JOB_LISTER_ROLE_ID,
            "role": {
                "title": "Airport Sandbox Job Lister",
                "description": "Least-privilege role allowing testers to list their own BigQuery jobs.",
                "includedPermissions": ["bigquery.jobs.list"],
                "stage": "GA",
            },
        }
        _request_json(session, "POST", create_url, json=payload, expected_statuses=(200, 201))
        return role_name

    if existing.get("deleted") is True:
        _request_json(session, "POST", f"{role_url}:undelete", json={}, expected_statuses=(200,))

    perms = existing.get("includedPermissions") or []
    if list(perms) != ["bigquery.jobs.list"] or existing.get("deleted"):
        patch_url = f"{role_url}?updateMask=includedPermissions,stage"
        _request_json(
            session,
            "PATCH",
            patch_url,
            json={"includedPermissions": ["bigquery.jobs.list"], "stage": "GA"},
            expected_statuses=(200,),
        )
    return role_name


def _set_iam_with_version3_fallback(
    session: Any,
    set_url: str,
    policy_getter: Callable[[], dict[str, Any]],
    roles: tuple[str, ...] | list[str],
    member: str,
    condition: dict[str, str],
    *,
    resource_label: str,
) -> dict[str, Any]:
    policy = policy_getter()
    candidate = _upsert_conditional_binding(policy, roles, member, condition)
    try:
        _request_json(
            session,
            "POST",
            set_url,
            json={"policy": candidate},
            expected_statuses=(200,),
        )
        return {"resource": resource_label, "roles": list(roles), "conditional": True}
    except RuntimeError as exc:
        msg = str(exc).lower()
        if "400" in msg and ("condition" in msg or "invalid_argument" in msg):
            LOGGER.warning(
                "Resource %s rejected IAM condition (%s); retrying unconditional v3 binding.",
                resource_label,
                exc,
            )
            cleaned_bindings = list(policy.get("bindings") or [])
            for role in roles:
                matched = next(
                    (b for b in cleaned_bindings if b.get("role") == role and not b.get("condition")),
                    None,
                )
                if matched is not None:
                    members = list(matched.get("members") or [])
                    if member not in members:
                        members.append(member)
                        matched["members"] = sorted(members)
                else:
                    cleaned_bindings.append({"role": role, "members": [member]})
            fallback_policy = dict(policy)
            fallback_policy["version"] = 3
            fallback_policy["bindings"] = cleaned_bindings
            _request_json(
                session,
                "POST",
                set_url,
                json={"policy": fallback_policy},
                expected_statuses=(200,),
            )
            return {
                "resource": resource_label,
                "roles": list(roles),
                "conditional": False,
                "note": "API rejected condition; fell back to unconditional v3 binding",
            }
        raise


def _access_entry_member(entry: dict[str, Any]) -> str | None:
    if entry.get("iamMember"):
        return str(entry["iamMember"])
    if entry.get("userByEmail"):
        return f"user:{entry['userByEmail']}"
    if entry.get("groupByEmail"):
        return f"group:{entry['groupByEmail']}"
    return None


def _build_dataset_access_entry(
    role: str,
    member: str,
    condition: dict[str, str] | None,
) -> dict[str, Any]:
    entry: dict[str, Any] = {"role": role}
    if member.startswith("user:"):
        entry["userByEmail"] = member.split(":", 1)[1]
    elif member.startswith("group:"):
        entry["groupByEmail"] = member.split(":", 1)[1]
    else:
        entry["iamMember"] = member
    if condition is not None:
        entry["condition"] = dict(condition)
    return entry


_DATASET_ROLE_CANON: dict[str, str] = {
    "READER": "roles/bigquery.dataViewer",
    "WRITER": "roles/bigquery.dataEditor",
    "OWNER": "roles/bigquery.dataOwner",
}


def _normalize_dataset_role(role: str | None) -> str:
    raw = str(role or "")
    return _DATASET_ROLE_CANON.get(raw, raw)


def _patch_dataset_acl(
    session: Any,
    cfg: SandboxConfig,
    dataset_id: str,
    role: str,
    member: str,
    condition: dict[str, str],
    *,
    default_expiration_ms: str | None = None,
    optional: bool = False,
) -> str:
    ds_url = (
        f"{_BQ_BASE}/projects/{cfg.project_id}/datasets/{urllib.parse.quote(dataset_id, safe='')}"
        "?accessPolicyVersion=3"
    )
    status, ds_obj = _request_json(session, "GET", ds_url, expected_statuses=(200, 404))
    if status == 404:
        if optional:
            return "skipped_not_found"
        raise RuntimeError(f"Dataset {cfg.project_id}.{dataset_id} not found while setting tester ACL.")

    canon_role = _normalize_dataset_role(role)
    access_list = [
        entry
        for entry in (ds_obj.get("access") or [])
        if not (
            _access_entry_member(entry) == member
            and _normalize_dataset_role(entry.get("role")) == canon_role
            and _is_tester_condition(entry.get("condition"))
        )
    ]
    access_list.append(_build_dataset_access_entry(role, member, condition))

    patch_body: dict[str, Any] = {"access": access_list}
    if default_expiration_ms is not None:
        patch_body["defaultTableExpirationMs"] = str(default_expiration_ms)

    try:
        _request_json(session, "PATCH", ds_url, json=patch_body, expected_statuses=(200,))
        return "granted"
    except RuntimeError as exc:
        msg = str(exc).lower()
        if optional and ("400" in msg or "403" in msg or "linked" in msg):
            LOGGER.info("Skipping optional dataset ACL patch on %s: %s", dataset_id, exc)
            return "skipped_immutable"
        if "400" in msg and "condition" in msg:
            LOGGER.warning("Dataset %s rejected conditional ACL; retrying unconditional entry.", dataset_id)
            no_cond_list = [
                entry
                for entry in (ds_obj.get("access") or [])
                if not (
                    _access_entry_member(entry) == member
                    and _normalize_dataset_role(entry.get("role")) == canon_role
                )
            ]
            no_cond_list.append(_build_dataset_access_entry(role, member, None))
            patch_body["access"] = no_cond_list
            _request_json(session, "PATCH", ds_url, json=patch_body, expected_statuses=(200,))
            return "granted_unconditional"
        raise


def _remove_member_from_dataset_acl(
    session: Any,
    cfg: SandboxConfig,
    dataset_id: str,
    member: str,
) -> bool:
    ds_url = (
        f"{_BQ_BASE}/projects/{cfg.project_id}/datasets/{urllib.parse.quote(dataset_id, safe='')}"
        "?accessPolicyVersion=3"
    )
    status, ds_obj = _request_json(session, "GET", ds_url, expected_statuses=(200, 404))
    if status == 404:
        return False

    orig = list(ds_obj.get("access") or [])
    filtered = [
        entry
        for entry in orig
        if not (_access_entry_member(entry) == member and _is_tester_condition(entry.get("condition")))
    ]
    if len(filtered) == len(orig):
        return False

    try:
        _request_json(session, "PATCH", ds_url, json={"access": filtered}, expected_statuses=(200,))
        return True
    except RuntimeError as exc:
        if "linked" in str(exc).lower() or "400" in str(exc):
            return False
        raise


def _format_data_policy_principal(member: str) -> str:
    if member.startswith("user:"):
        return f"principal://goog/subject/{member.split(':', 1)[1]}"
    if member.startswith("group:"):
        return f"principalSet://goog/group/{member.split(':', 1)[1]}"
    if member.startswith("serviceAccount:"):
        return (
            "principal://iam.googleapis.com/projects/-/serviceAccounts/"
            f"{member.split(':', 1)[1]}"
        )
    return member


def _staff_table_exists(session: Any, cfg: SandboxConfig) -> bool:
    url = (
        f"{_BQ_BASE}/projects/{cfg.project_id}/datasets/"
        f"{urllib.parse.quote(cfg.ds_governance, safe='')}/tables/staff_directory"
    )
    status, _ = _request_json(session, "GET", url, expected_statuses=(200, 404))
    return status == 200


def _update_row_access_policy(
    session: Any,
    bq_client: Any,
    cfg: SandboxConfig,
    policy_id: str,
    filter_expr: str,
    member: str,
    *,
    present: bool,
) -> str:
    url = (
        f"{_BQ_BASE}/projects/{cfg.project_id}/datasets/"
        f"{urllib.parse.quote(cfg.ds_governance, safe='')}/tables/staff_directory/"
        f"rowAccessPolicies/{urllib.parse.quote(policy_id, safe='')}:getIamPolicy"
    )
    status, policy = _request_json(session, "POST", url, json={}, expected_statuses=(200, 404))

    members_set: set[str] = set()
    if status == 200:
        for binding in policy.get("bindings") or []:
            if binding.get("role") == "roles/bigquery.filteredDataViewer":
                members_set.update(binding.get("members") or [])

    if present:
        if member in members_set and status == 200:
            return "unchanged"
        members_set.add(member)
    else:
        if status == 404 or member not in members_set:
            return "unchanged"
        members_set.discard(member)

    table_ref = f"`{cfg.project_id}.{cfg.ds_governance}.staff_directory`"
    if members_set:
        grantees_sql = ", ".join(f'"{m}"' for m in sorted(members_set))
        ddl = (
            f"CREATE OR REPLACE ROW ACCESS POLICY {policy_id} "
            f"ON {table_ref} "
            f"GRANT TO ({grantees_sql}) "
            f"FILTER USING ({filter_expr})"
        )
        action = "updated"
    else:
        ddl = f"DROP ROW ACCESS POLICY IF EXISTS {policy_id} ON {table_ref}"
        action = "dropped"

    bq_client.query(ddl, job_config=bigquery.QueryJobConfig(use_query_cache=False)).result()
    return action


def _apply_rls_cls_for_tester(
    session: Any,
    bq_client: Any,
    cfg: SandboxConfig,
    member: str,
    rls_role: str | None,
) -> dict[str, Any]:
    if not _staff_table_exists(session, cfg):
        return {"status": "skipped_table_missing"}

    principal = _format_data_policy_principal(member)
    rls_actions: dict[str, str] = {}

    if rls_role == "sales":
        rls_actions["sales_department_access"] = _update_row_access_policy(
            session, bq_client, cfg, "sales_department_access", "department = 'Sales'", member, present=True
        )
        rls_actions["admin_full_access"] = _update_row_access_policy(
            session, bq_client, cfg, "admin_full_access", "TRUE", member, present=False
        )
        grant_policies = _SALES_CLS_POLICIES
        revoke_policies = _ADMIN_CLS_POLICIES
    elif rls_role == "admin":
        rls_actions["admin_full_access"] = _update_row_access_policy(
            session, bq_client, cfg, "admin_full_access", "TRUE", member, present=True
        )
        rls_actions["sales_department_access"] = _update_row_access_policy(
            session, bq_client, cfg, "sales_department_access", "department = 'Sales'", member, present=False
        )
        grant_policies = _ADMIN_CLS_POLICIES
        revoke_policies = _SALES_CLS_POLICIES
    else:
        rls_actions["sales_department_access"] = _update_row_access_policy(
            session, bq_client, cfg, "sales_department_access", "department = 'Sales'", member, present=False
        )
        rls_actions["admin_full_access"] = _update_row_access_policy(
            session, bq_client, cfg, "admin_full_access", "TRUE", member, present=False
        )
        grant_policies = ()
        revoke_policies = _SALES_CLS_POLICIES + _ADMIN_CLS_POLICIES

    cls_granted: list[str] = []
    for pol in grant_policies:
        ddl = (
            f"GRANT FINE_GRAINED_READ ON DATA_POLICY "
            f"`{cfg.project_id}.region-{cfg.region}.{pol}` "
            f'TO "{principal}"'
        )
        bq_client.query(ddl, job_config=bigquery.QueryJobConfig(use_query_cache=False)).result()
        cls_granted.append(pol)

    cls_revoked: list[str] = []
    for pol in revoke_policies:
        ddl = (
            f"REVOKE FINE_GRAINED_READ ON DATA_POLICY "
            f"`{cfg.project_id}.region-{cfg.region}.{pol}` "
            f'FROM "{principal}"'
        )
        try:
            bq_client.query(ddl, job_config=bigquery.QueryJobConfig(use_query_cache=False)).result()
            cls_revoked.append(pol)
        except Exception as exc:
            low = str(exc).lower()
            if "not found" in low or "does not exist" in low or "is not granted" in low:
                continue
            raise

    return {
        "status": "updated",
        "rls": rls_actions,
        "cls_granted": cls_granted,
        "cls_revoked": cls_revoked,
    }


def grant_tester(
    cfg: SandboxConfig,
    member: str,
    days: int = 7,
    rls_role: str = "sales",
    *,
    http_session: Any | None = None,
    bq_client: Any | None = None,
    now_fn: Callable[[], datetime] | None = None,
) -> dict[str, Any]:
    """Grant time-boxed, least-privilege IAM, dataset ACLs, SA, Connection, and RLS/CLS to a tester."""
    if int(days) < 1:
        raise ValueError(f"days must be >= 1, got {days}")
    if rls_role not in ("sales", "admin", "none"):
        raise ValueError(f"rls_role must be 'sales', 'admin', or 'none'; got {rls_role!r}")

    norm_member = normalize_member(member)
    session = _get_http_session(http_session)
    client = _get_bq_client(cfg, bq_client)

    now_dt = (now_fn() if now_fn else datetime.now(timezone.utc)).astimezone(timezone.utc)
    expires_dt = now_dt + timedelta(days=int(days))
    expires_iso = expires_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
    condition = _build_ttl_condition(expires_iso)

    custom_role = ensure_job_lister_role(cfg, http_session=session)
    project_roles = list(_PROJECT_TESTER_ROLES) + [custom_role]

    proj_get_url = f"{_CRM_BASE}/projects/{cfg.project_id}:getIamPolicy"
    proj_set_url = f"{_CRM_BASE}/projects/{cfg.project_id}:setIamPolicy"

    def _get_proj_policy() -> dict[str, Any]:
        _, pol = _request_json(
            session,
            "POST",
            proj_get_url,
            json={"options": {"requestedPolicyVersion": 3}},
            expected_statuses=(200,),
        )
        return pol

    proj_result = _set_iam_with_version3_fallback(
        session,
        proj_set_url,
        _get_proj_policy,
        project_roles,
        norm_member,
        condition,
        resource_label=f"projects/{cfg.project_id}",
    )

    dataset_results: dict[str, str] = {}
    viewer_datasets = (
        cfg.ds_bronze,
        cfg.ds_silver,
        cfg.ds_gold,
        cfg.ds_semantic,
        cfg.ds_share,
        cfg.ds_ai,
        cfg.ds_governance,
    )
    for ds in viewer_datasets:
        dataset_results[ds] = _patch_dataset_acl(
            session, cfg, ds, "roles/bigquery.dataViewer", norm_member, condition
        )
    if cfg.consumer_linked_dataset:
        dataset_results[cfg.consumer_linked_dataset] = _patch_dataset_acl(
            session,
            cfg,
            cfg.consumer_linked_dataset,
            "roles/bigquery.dataViewer",
            norm_member,
            condition,
            optional=True,
        )
    dataset_results[cfg.ds_scratch] = _patch_dataset_acl(
        session,
        cfg,
        cfg.ds_scratch,
        "roles/bigquery.dataEditor",
        norm_member,
        condition,
        default_expiration_ms=SCRATCH_DEFAULT_EXPIRATION_MS,
    )
    dataset_results[cfg.ds_control] = _patch_dataset_acl(
        session, cfg, cfg.ds_control, "roles/bigquery.metadataViewer", norm_member, condition
    )

    conn_res = f"projects/{cfg.project_id}/locations/{cfg.region}/connections/{cfg.spark_connection}"

    def _get_conn_policy() -> dict[str, Any]:
        _, pol = _request_json(
            session,
            "POST",
            f"{_BQ_CONN_BASE}/{conn_res}:getIamPolicy",
            json={"options": {"requestedPolicyVersion": 3}},
            expected_statuses=(200,),
        )
        return pol

    conn_result = _set_iam_with_version3_fallback(
        session,
        f"{_BQ_CONN_BASE}/{conn_res}:setIamPolicy",
        _get_conn_policy,
        ["roles/bigquery.connectionUser"],
        norm_member,
        condition,
        resource_label=conn_res,
    )

    sa_encoded = urllib.parse.quote(cfg.spark_runner_sa_email, safe="")
    sa_res = f"projects/{cfg.project_id}/serviceAccounts/{sa_encoded}"

    def _get_sa_policy() -> dict[str, Any]:
        _, pol = _request_json(
            session,
            "POST",
            f"{_IAM_BASE}/{sa_res}:getIamPolicy?options.requestedPolicyVersion=3",
            json={},
            expected_statuses=(200,),
        )
        return pol

    sa_result = _set_iam_with_version3_fallback(
        session,
        f"{_IAM_BASE}/{sa_res}:setIamPolicy",
        _get_sa_policy,
        ["roles/iam.serviceAccountUser"],
        norm_member,
        condition,
        resource_label=cfg.spark_runner_sa_email,
    )

    rls_cls_result = _apply_rls_cls_for_tester(
        session,
        client,
        cfg,
        norm_member,
        None if rls_role == "none" else rls_role,
    )

    return {
        "member": norm_member,
        "expires_at": expires_iso,
        "days": int(days),
        "rls_role": rls_role,
        "project_iam": proj_result,
        "datasets": dataset_results,
        "connection_iam": conn_result,
        "service_account_iam": sa_result,
        "rls_cls": rls_cls_result,
    }


def revoke_tester(
    cfg: SandboxConfig,
    member: str,
    *,
    http_session: Any | None = None,
    bq_client: Any | None = None,
) -> dict[str, Any]:
    """Revoke all managed tester IAM bindings, dataset ACLs, SA/connection access, and RLS/CLS."""
    norm_member = normalize_member(member)
    session = _get_http_session(http_session)
    client = _get_bq_client(cfg, bq_client)

    proj_get_url = f"{_CRM_BASE}/projects/{cfg.project_id}:getIamPolicy"
    proj_set_url = f"{_CRM_BASE}/projects/{cfg.project_id}:setIamPolicy"
    _, proj_pol = _request_json(
        session,
        "POST",
        proj_get_url,
        json={"options": {"requestedPolicyVersion": 3}},
        expected_statuses=(200,),
    )
    updated_proj_pol, proj_changed = _remove_tester_member_from_policy(proj_pol, norm_member)
    if proj_changed:
        _request_json(
            session,
            "POST",
            proj_set_url,
            json={"policy": updated_proj_pol},
            expected_statuses=(200,),
        )

    datasets_to_clean = list(
        dict.fromkeys(
            [
                cfg.ds_bronze,
                cfg.ds_silver,
                cfg.ds_gold,
                cfg.ds_semantic,
                cfg.ds_share,
                cfg.ds_ai,
                cfg.ds_governance,
                cfg.ds_scratch,
                cfg.ds_control,
                *(
                    [cfg.consumer_linked_dataset]
                    if cfg.consumer_linked_dataset
                    else []
                ),
            ]
        )
    )
    dataset_removed = [
        ds for ds in datasets_to_clean if _remove_member_from_dataset_acl(session, cfg, ds, norm_member)
    ]

    conn_res = f"projects/{cfg.project_id}/locations/{cfg.region}/connections/{cfg.spark_connection}"
    conn_status, conn_pol = _request_json(
        session,
        "POST",
        f"{_BQ_CONN_BASE}/{conn_res}:getIamPolicy",
        json={"options": {"requestedPolicyVersion": 3}},
        expected_statuses=(200, 404),
    )
    conn_changed = False
    if conn_status == 200:
        updated_conn, conn_changed = _remove_tester_member_from_policy(conn_pol, norm_member)
        if conn_changed:
            _request_json(
                session,
                "POST",
                f"{_BQ_CONN_BASE}/{conn_res}:setIamPolicy",
                json={"policy": updated_conn},
                expected_statuses=(200,),
            )

    sa_encoded = urllib.parse.quote(cfg.spark_runner_sa_email, safe="")
    sa_res = f"projects/{cfg.project_id}/serviceAccounts/{sa_encoded}"
    sa_status, sa_pol = _request_json(
        session,
        "POST",
        f"{_IAM_BASE}/{sa_res}:getIamPolicy?options.requestedPolicyVersion=3",
        json={},
        expected_statuses=(200, 404),
    )
    sa_changed = False
    if sa_status == 200:
        updated_sa, sa_changed = _remove_tester_member_from_policy(sa_pol, norm_member)
        if sa_changed:
            _request_json(
                session,
                "POST",
                f"{_IAM_BASE}/{sa_res}:setIamPolicy",
                json={"policy": updated_sa},
                expected_statuses=(200,),
            )

    rls_cls_result = _apply_rls_cls_for_tester(session, client, cfg, norm_member, None)

    return {
        "member": norm_member,
        "project_iam_updated": proj_changed,
        "datasets_updated": dataset_removed,
        "connection_iam_updated": conn_changed,
        "service_account_iam_updated": sa_changed,
        "rls_cls": rls_cls_result,
    }


def list_testers(
    cfg: SandboxConfig,
    *,
    http_session: Any | None = None,
    now_fn: Callable[[], datetime] | None = None,
) -> list[dict[str, Any]]:
    """List testers holding managed TTL conditional bindings on the project IAM policy."""
    session = _get_http_session(http_session)
    now_dt = (now_fn() if now_fn else datetime.now(timezone.utc)).astimezone(timezone.utc)

    _, proj_pol = _request_json(
        session,
        "POST",
        f"{_CRM_BASE}/projects/{cfg.project_id}:getIamPolicy",
        json={"options": {"requestedPolicyVersion": 3}},
        expected_statuses=(200,),
    )

    by_member: dict[str, dict[str, Any]] = {}
    for binding in proj_pol.get("bindings") or []:
        cond = binding.get("condition")
        if not _is_tester_condition(cond):
            continue
        role = str(binding.get("role", ""))
        expr = str((cond or {}).get("expression", ""))
        match = _EXPIRY_EXPR_RE.search(expr)
        expires_at = match.group(1) if match else ""
        expired = False
        if expires_at:
            try:
                exp_dt = datetime.fromisoformat(expires_at.replace("Z", "+00:00"))
                expired = exp_dt <= now_dt
            except ValueError:
                expired = False

        for member in binding.get("members") or []:
            entry = by_member.setdefault(
                member,
                {
                    "member": member,
                    "roles": set(),
                    "expires_at": expires_at,
                    "expired": expired,
                },
            )
            entry["roles"].add(role)
            if expires_at and (not entry["expires_at"] or expires_at > entry["expires_at"]):
                entry["expires_at"] = expires_at
                entry["expired"] = expired

    return [
        {
            "member": item["member"],
            "roles": sorted(item["roles"]),
            "expires_at": item["expires_at"],
            "expired": item["expired"],
        }
        for item in sorted(by_member.values(), key=lambda x: x["member"])
    ]
