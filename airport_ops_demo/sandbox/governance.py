"""Governance guardrails, reservation override probing, and quota enforcement."""

from __future__ import annotations

import logging
import re
import time
import urllib.parse
from collections.abc import Callable
from typing import Any

from google.api_core.exceptions import GoogleAPIError
from google.cloud import bigquery

from airport_ops_demo.sandbox.config import SandboxConfig, create_authorized_session

LOGGER = logging.getLogger(__name__)

_BQ_RESERVATION_BASE = "https://bigqueryreservation.googleapis.com/v1"
_SERVICE_USAGE_BASE = "https://serviceusage.googleapis.com/v1beta1"
_CLOUD_QUOTAS_BASE = "https://cloudquotas.googleapis.com/v1"
_CRM_BASE = "https://cloudresourcemanager.googleapis.com/v3"

_TIB_IN_BYTES = 1024**4
_UNIT_MULTIPLIERS_PER_TIB: dict[str, tuple[float, str]] = {
    "tib": (1.0, "TiBy"),
    "tiby": (1.0, "TiBy"),
    "tebibyte": (1.0, "TiBy"),
    "tebibytes": (1.0, "TiBy"),
    "tb": (_TIB_IN_BYTES / (1000**4), "TB"),
    "tby": (_TIB_IN_BYTES / (1000**4), "TB"),
    "terabyte": (_TIB_IN_BYTES / (1000**4), "TB"),
    "terabytes": (_TIB_IN_BYTES / (1000**4), "TB"),
    "gib": (1024.0, "GiBy"),
    "giby": (1024.0, "GiBy"),
    "gibibyte": (1024.0, "GiBy"),
    "gibibytes": (1024.0, "GiBy"),
    "gb": (_TIB_IN_BYTES / (1000**3), "GB"),
    "gby": (_TIB_IN_BYTES / (1000**3), "GB"),
    "gigabyte": (_TIB_IN_BYTES / (1000**3), "GB"),
    "gigabytes": (_TIB_IN_BYTES / (1000**3), "GB"),
    "mib": (float(1024 * 1024), "MiBy"),
    "miby": (float(1024 * 1024), "MiBy"),
    "mebibyte": (float(1024 * 1024), "MiBy"),
    "mebibytes": (float(1024 * 1024), "MiBy"),
    "mb": (_TIB_IN_BYTES / (1000**2), "MB"),
    "mby": (_TIB_IN_BYTES / (1000**2), "MB"),
    "megabyte": (_TIB_IN_BYTES / (1000**2), "MB"),
    "megabytes": (_TIB_IN_BYTES / (1000**2), "MB"),
    "kib": (float(1024**3), "KiBy"),
    "kiby": (float(1024**3), "KiBy"),
    "kibibyte": (float(1024**3), "KiBy"),
    "kibibytes": (float(1024**3), "KiBy"),
    "kb": (_TIB_IN_BYTES / 1000.0, "KB"),
    "kby": (_TIB_IN_BYTES / 1000.0, "KB"),
    "kilobyte": (_TIB_IN_BYTES / 1000.0, "KB"),
    "kilobytes": (_TIB_IN_BYTES / 1000.0, "KB"),
    "by": (float(_TIB_IN_BYTES), "By"),
    "b": (float(_TIB_IN_BYTES), "By"),
    "byte": (float(_TIB_IN_BYTES), "By"),
    "bytes": (float(_TIB_IN_BYTES), "By"),
}

_OVERRIDE_DENIAL_PATTERNS: tuple[re.Pattern[str], ...] = (
    re.compile(r"\bDENY_OVERRIDE_TO_NONE\b", re.IGNORECASE),
    re.compile(r"reservation_override_mode", re.IGNORECASE),
    re.compile(
        r"reservation\s+override(?:\s+to\s+'?none'?)?(?:\s+is)?\s+"
        r"(?:denied|disallowed|disabled|prohibited|forbidden|not\s+allowed|not\s+permitted|blocked)\b",
        re.IGNORECASE | re.DOTALL,
    ),
    re.compile(
        r"query\s+is\s+not\s+allowed\s+to\s+override\s+(?:the\s+)?reservation",
        re.IGNORECASE,
    ),
)


def matches_reservation_id(actual: str | None, expected: str) -> bool:
    """Return True if BigQuery ``reservation_id`` matches bare, ``project:loc.id``, or path form."""
    if not actual or not expected:
        return False
    val = str(actual).strip()
    return val == expected or val.endswith((f"/{expected}", f".{expected}"))


def _get_http_session(
    http_session: Any | None = None,
    quota_project_id: str | None = None,
) -> Any:
    if http_session is not None:
        return http_session
    return create_authorized_session(quota_project_id=quota_project_id)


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
        raise RuntimeError(
            f"HTTP {status} from {method} {url}: {text[:500]}"
        )
    if not text.strip():
        return status, {}
    try:
        data = resp.json()
        return status, data if isinstance(data, dict) else {"items": data}
    except ValueError:
        return status, {}


def _poll_operation(
    session: Any,
    op_data: dict[str, Any],
    base_url: str,
    *,
    timeout_s: float = 300.0,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    if "done" not in op_data or op_data.get("done"):
        if op_data.get("error"):
            raise RuntimeError(f"Operation failed: {op_data['error']}")
        return op_data

    op_name = op_data.get("name", "")
    if not op_name:
        raise RuntimeError(f"Pending operation missing name: {op_data}")
    op_url = op_name if op_name.startswith("https://") else f"{base_url.rstrip('/')}/{op_name.lstrip('/')}"

    deadline = time.monotonic() + timeout_s
    delay = 2.0
    while True:
        _, current = _request_json(session, "GET", op_url, expected_statuses=(200,))
        if current.get("done"):
            if current.get("error"):
                raise RuntimeError(f"Operation {op_name} failed: {current['error']}")
            return current
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Timed out polling operation {op_name}")
        sleep_fn(delay)
        delay = min(10.0, delay * 1.5)


def _resolve_project_number(session: Any, cfg: SandboxConfig) -> str:
    if cfg.project_number:
        return cfg.project_number
    url = f"{_CRM_BASE}/projects/{cfg.project_id}"
    try:
        status, data = _request_json(session, "GET", url, expected_statuses=(200, 403, 404))
    except (RuntimeError, GoogleAPIError, OSError, ValueError) as exc:
        LOGGER.debug("Project number lookup skipped for %s: %s", cfg.project_id, exc)
        return ""
    if status == 200:
        name = str(data.get("name", ""))
        if name.startswith("projects/"):
            return name.split("/", 1)[1]
    return ""


def _ensure_reservation_and_assignment(
    session: Any,
    bq_client: Any,
    cfg: SandboxConfig,
    *,
    canary_timeout_s: float = 120.0,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    parent = f"projects/{cfg.project_id}/locations/{cfg.region}"
    res_name = f"{parent}/reservations/{cfg.reservation_id}"
    res_url = f"{_BQ_RESERVATION_BASE}/{res_name}"

    status, existing = _request_json(session, "GET", res_url, expected_statuses=(200, 404))
    if status == 404:
        create_url = f"{_BQ_RESERVATION_BASE}/{parent}/reservations?reservationId={urllib.parse.quote(cfg.reservation_id, safe='')}"
        payload = {
            "slotCapacity": 0,
            "edition": "ENTERPRISE",
            "autoscale": {"maxSlots": int(cfg.reservation_max_slots)},
            "ignoreIdleSlots": False,
        }
        _, created = _request_json(session, "POST", create_url, json=payload, expected_statuses=(200, 201))
        reservation_state = "created"
        reservation_obj = created
    else:
        edition = existing.get("edition", "")
        if edition and edition != "ENTERPRISE":
            raise RuntimeError(
                f"Existing reservation {res_name} has edition={edition}; expected ENTERPRISE."
            )
        cur_cap = int(existing.get("slotCapacity", 0) or 0)
        cur_max = int((existing.get("autoscale") or {}).get("maxSlots", 0) or 0)
        if cur_cap != 0 or cur_max != int(cfg.reservation_max_slots):
            patch_url = f"{res_url}?updateMask=slotCapacity,autoscale"
            payload = {
                "slotCapacity": 0,
                "autoscale": {"maxSlots": int(cfg.reservation_max_slots)},
            }
            _, updated = _request_json(session, "PATCH", patch_url, json=payload, expected_statuses=(200,))
            reservation_state = "updated"
            reservation_obj = updated
        else:
            reservation_state = "unchanged"
            reservation_obj = existing

    # List assignments under this reservation
    assignments: list[dict[str, Any]] = []
    page_token = ""
    while True:
        list_url = f"{res_url}/assignments"
        if page_token:
            list_url += f"?pageToken={urllib.parse.quote(page_token, safe='')}"
        _, page = _request_json(session, "GET", list_url, expected_statuses=(200,))
        assignments.extend(page.get("assignments") or [])
        page_token = str(page.get("nextPageToken") or "")
        if not page_token:
            break

    project_num = _resolve_project_number(session, cfg)
    valid_assignees = {f"projects/{cfg.project_id}"}
    if project_num:
        valid_assignees.add(f"projects/{project_num}")

    matched_assignment = next(
        (
            a
            for a in assignments
            if a.get("jobType") == "QUERY"
            and (
                a.get("assignee") in valid_assignees
                or (not project_num and str(a.get("assignee", "")).startswith("projects/"))
            )
        ),
        None,
    )

    if matched_assignment is None:
        assign_url = f"{res_url}/assignments"
        assign_status, created_assign = _request_json(
            session,
            "POST",
            assign_url,
            json={"assignee": f"projects/{cfg.project_id}", "jobType": "QUERY"},
            expected_statuses=(200, 201, 409),
        )
        if assign_status == 409:
            assignment_state = "already_assigned"
            assignment_name = ""
        else:
            assignment_state = "created"
            assignment_name = str(created_assign.get("name", ""))
    else:
        assignment_state = "unchanged"
        assignment_name = str(matched_assignment.get("name", ""))

    # Poll canary SELECT 1 until reservation assignment propagates
    canary_res_id: str | None = None
    deadline = time.monotonic() + canary_timeout_s
    attempt = 0
    while True:
        attempt += 1
        job = bq_client.query(
            "SELECT 1 AS reservation_canary",
            job_config=bigquery.QueryJobConfig(use_query_cache=False),
        )
        job.result()
        canary_res_id = getattr(job, "reservation_id", None)
        if matches_reservation_id(canary_res_id, cfg.reservation_id):
            break
        if time.monotonic() >= deadline:
            raise TimeoutError(
                f"Canary query did not enter reservation '{cfg.reservation_id}' within "
                f"{canary_timeout_s}s (last reservation_id={canary_res_id!r})."
            )
        sleep_fn(min(10.0, 2.0 * attempt))

    return {
        "reservation": reservation_obj.get("name", res_name),
        "reservation_state": reservation_state,
        "assignment": assignment_name,
        "assignment_state": assignment_state,
        "canary_reservation_id": canary_res_id,
        "canary_attempts": attempt,
    }


def _ensure_deny_override(bq_client: Any, cfg: SandboxConfig) -> dict[str, Any]:
    ddl = (
        f"ALTER PROJECT `{cfg.project_id}` "
        f"SET OPTIONS (`region-{cfg.region}.reservation_override_mode` = 'DENY_OVERRIDE_TO_NONE')"
    )
    job = bq_client.query(ddl, job_config=bigquery.QueryJobConfig(use_query_cache=False))
    job.result()

    verify_sql = (
        "SELECT option_value "
        f"FROM `{cfg.project_id}.region-{cfg.region}.INFORMATION_SCHEMA.EFFECTIVE_PROJECT_OPTIONS` "
        "WHERE option_name = 'reservation_override_mode'"
    )
    rows = list(
        bq_client.query(
            verify_sql,
            job_config=bigquery.QueryJobConfig(use_query_cache=False),
        ).result()
    )
    values = [row["option_value"] for row in rows]
    if "DENY_OVERRIDE_TO_NONE" not in values:
        raise RuntimeError(
            "Failed to verify region EFFECTIVE_PROJECT_OPTIONS reservation_override_mode="
            f"DENY_OVERRIDE_TO_NONE; observed={values!r}"
        )
    return {"reservation_override_mode": "DENY_OVERRIDE_TO_NONE"}


def _parse_unit_token(raw_unit: str | None) -> tuple[float, str] | None:
    if not raw_unit:
        return None
    base = str(raw_unit).strip().split("/", 1)[0].strip()
    if not base or base == "1":
        return None
    normalized = re.sub(r"[^a-zA-Z]", "", base).lower()
    if normalized in _UNIT_MULTIPLIERS_PER_TIB:
        return _UNIT_MULTIPLIERS_PER_TIB[normalized]
    # Look for bracketed or embedded unit tokens (e.g., "Mebibytes (MiB)" or "Query usage (MiBy)")
    for token in re.findall(r"[A-Za-z]+", base):
        low = token.lower()
        if low in _UNIT_MULTIPLIERS_PER_TIB:
            return _UNIT_MULTIPLIERS_PER_TIB[low]
    return None


def compute_quota_override_value(
    tib_limit: float,
    metric_unit: str | None,
    limit_unit: str | None,
    default_limit: int | None,
    cloud_quota_unit: str | None = None,
) -> tuple[int, str]:
    """Compute integer overrideValue in the quota metric's native unit.

    Args:
        tib_limit: Target daily query usage limit in Tebibytes (TiB).
        metric_unit: Service Usage metric-level ``unit`` field.
        limit_unit: Service Usage limit-level ``unit`` field (e.g., ``1/d/{project}``).
        default_limit: Default integer limit from quotaBuckets (or ``-1`` if unlimited).
        cloud_quota_unit: Optional unit hint discovered from Cloud Quotas API.

    Returns:
        Tuple of ``(override_value, resolved_unit_name)``.

    Raises:
        ValueError: If ``tib_limit <= 0`` or the native unit cannot be resolved safely.
    """
    if tib_limit <= 0:
        raise ValueError(f"tib_limit must be positive, got {tib_limit}")

    for candidate in (limit_unit, metric_unit, cloud_quota_unit):
        parsed = _parse_unit_token(candidate)
        if parsed is not None:
            multiplier, unit_label = parsed
            return round(tib_limit * multiplier), unit_label

    if default_limit is not None and default_limit > 0:
        if default_limit >= 10**13:
            return round(tib_limit * _TIB_IN_BYTES), "By"
        if 10**7 <= default_limit < 10**12 and default_limit % (1024 * 1024) == 0:
            return round(tib_limit * 1024 * 1024), "MiBy"
        if 10**2 <= default_limit < 10**7 and default_limit % 1024 == 0:
            return round(tib_limit * 1024), "GiBy"

    raise ValueError(
        "Unable to determine QueryUsagePerDay native unit dynamically "
        f"(metric_unit={metric_unit!r}, limit_unit={limit_unit!r}, "
        f"cloud_quota_unit={cloud_quota_unit!r}, default_limit={default_limit!r})"
    )


def _discover_cloud_quota_unit_hint(session: Any, cfg: SandboxConfig) -> str | None:
    url = (
        f"{_CLOUD_QUOTAS_BASE}/projects/{cfg.project_id}/locations/global/"
        "services/bigquery.googleapis.com/quotaInfos"
    )
    try:
        status, data = _request_json(session, "GET", url, expected_statuses=(200, 403, 404))
    except (RuntimeError, GoogleAPIError, OSError, ValueError) as exc:
        LOGGER.debug("Cloud Quotas unit lookup skipped: %s", exc)
        return None
    if status != 200:
        return None
    for info in data.get("quotaInfos") or []:
        qid = str(info.get("quotaId", ""))
        metric = str(info.get("metric", ""))
        if qid == "QueryUsagePerDay" or metric == "bigquery.googleapis.com/quota/query/usage":
            for field in (
                info.get("metricUnit"),
                info.get("quotaDisplayName"),
                info.get("metricDisplayName"),
            ):
                if field and _parse_unit_token(str(field)) is not None:
                    return str(field)
    return None


def _encode_su_resource_path(resource_name: str) -> str:
    # Preserve literal '/' path separators while escaping any unencoded '{' / '}' or '%' in segment ids.
    segments = resource_name.split("/")
    out: list[str] = []
    for seg in segments:
        if "%" in seg:
            out.append(urllib.parse.quote(urllib.parse.unquote(seg), safe=""))
        else:
            out.append(urllib.parse.quote(seg, safe=""))
    return "/".join(out)


def _ensure_query_usage_quota(
    session: Any,
    cfg: SandboxConfig,
    *,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    metrics_url = (
        f"{_SERVICE_USAGE_BASE}/projects/{cfg.project_id}/services/"
        "bigquery.googleapis.com/consumerQuotaMetrics"
    )
    target_metric: dict[str, Any] | None = None
    page_token = ""
    while True:
        url = metrics_url
        if page_token:
            url += f"?pageToken={urllib.parse.quote(page_token, safe='')}"
        _, page = _request_json(session, "GET", url, expected_statuses=(200,))
        for m in page.get("metrics") or []:
            m_name = str(m.get("metric", ""))
            d_name = str(m.get("displayName", "")).lower().replace(" ", "")
            if m_name == "bigquery.googleapis.com/quota/query/usage" or "queryusageperday" in d_name:
                target_metric = m
                break
        if target_metric is not None:
            break
        page_token = str(page.get("nextPageToken") or "")
        if not page_token:
            break

    if target_metric is None:
        raise RuntimeError(
            "Could not locate bigquery.googleapis.com/quota/query/usage in Service Usage consumerQuotaMetrics."
        )

    limits = target_metric.get("consumerQuotaLimits") or []
    daily_limit: dict[str, Any] | None = None
    for lim in limits:
        unquoted_name = urllib.parse.unquote(str(lim.get("name", "")))
        unit = str(lim.get("unit", ""))
        if unquoted_name.endswith("/d/{project}") or unit.endswith("/d/{project}"):
            daily_limit = lim
            break
    if daily_limit is None and limits:
        daily_limit = next(
            (lim for lim in limits if "/d/" in urllib.parse.unquote(str(lim.get("name", "")))),
            limits[0],
        )
    if daily_limit is None:
        raise RuntimeError(f"Metric {target_metric.get('metric')} has no consumerQuotaLimits.")

    default_limit: int | None = None
    for bucket in daily_limit.get("quotaBuckets") or []:
        if "defaultLimit" in bucket:
            try:
                default_limit = int(bucket["defaultLimit"])
                break
            except (TypeError, ValueError):
                pass

    metric_unit = target_metric.get("unit")
    limit_unit = daily_limit.get("unit")
    cloud_quota_hint: str | None = None
    if _parse_unit_token(limit_unit) is None and _parse_unit_token(metric_unit) is None:
        cloud_quota_hint = _discover_cloud_quota_unit_hint(session, cfg)

    override_value, resolved_unit = compute_quota_override_value(
        cfg.query_usage_per_day_tib,
        metric_unit=metric_unit,
        limit_unit=limit_unit,
        default_limit=default_limit,
        cloud_quota_unit=cloud_quota_hint,
    )

    limit_resource = _encode_su_resource_path(str(daily_limit["name"]))

    def _upsert(collection: str) -> dict[str, Any]:
        coll_url = f"{_SERVICE_USAGE_BASE}/{limit_resource}/{collection}"
        st, existing_resp = _request_json(session, "GET", coll_url, expected_statuses=(200, 403, 404))
        if st == 403:
            raise PermissionError(f"403 reading {collection}")
        existing_overrides = existing_resp.get("overrides") or []
        body = {"overrideValue": str(override_value)}
        if existing_overrides:
            ov_name = _encode_su_resource_path(str(existing_overrides[0]["name"]))
            patch_url = f"{_SERVICE_USAGE_BASE}/{ov_name}?force=true"
            _, op = _request_json(session, "PATCH", patch_url, json=body, expected_statuses=(200,))
        else:
            post_url = f"{coll_url}?force=true"
            _, op = _request_json(session, "POST", post_url, json=body, expected_statuses=(200, 201))
        return _poll_operation(session, op, _SERVICE_USAGE_BASE, sleep_fn=sleep_fn)

    try:
        op_result = _upsert("consumerOverrides")
        override_kind = "consumerOverrides"
    except (PermissionError, RuntimeError) as err:
        LOGGER.warning("consumerOverrides upsert failed (%s); falling back to adminOverrides", err)
        op_result = _upsert("adminOverrides")
        override_kind = "adminOverrides"

    return {
        "metric": target_metric.get("metric"),
        "limit": daily_limit.get("name"),
        "unit": resolved_unit,
        "override_value": override_value,
        "override_kind": override_kind,
        "operation": op_result.get("name", ""),
    }


def _ensure_colab_runtime_template(
    session: Any,
    cfg: SandboxConfig,
    *,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    ai_base = f"https://{cfg.region}-aiplatform.googleapis.com/v1"
    parent = f"projects/{cfg.project_id}/locations/{cfg.region}"
    list_url = f"{ai_base}/{parent}/notebookRuntimeTemplates"

    templates: list[dict[str, Any]] = []
    page_token = ""
    while True:
        url = list_url
        if page_token:
            url += f"?pageToken={urllib.parse.quote(page_token, safe='')}"
        _, page = _request_json(session, "GET", url, expected_statuses=(200,))
        templates.extend(page.get("notebookRuntimeTemplates") or [])
        page_token = str(page.get("nextPageToken") or "")
        if not page_token:
            break

    existing = next(
        (t for t in templates if t.get("displayName") == cfg.colab_template_display_name),
        None,
    )
    if existing is not None:
        net_spec = existing.get("networkSpec") or {}
        euc_cfg = existing.get("eucConfig") or {}
        idle_cfg = existing.get("idleShutdownConfig") or {}
        # Vertex AI proto3 JSON may omit boolean fields whose value is default False.
        enable_internet = net_spec.get("enableInternetAccess")
        euc_disabled = euc_cfg.get("eucDisabled")
        idle_timeout = str(idle_cfg.get("idleTimeout") or "").strip()
        if (
            enable_internet not in (None, False)
            or euc_disabled not in (None, False)
            or not idle_timeout
        ):
            raise RuntimeError(
                f"Existing Colab runtime template {cfg.colab_template_display_name!r} "
                f"violates sandbox guardrails (enableInternetAccess={enable_internet!r}, "
                f"eucDisabled={euc_disabled!r}, idleTimeout={idle_timeout!r})."
            )
        return {
            "name": existing.get("name", ""),
            "display_name": cfg.colab_template_display_name,
            "state": "unchanged",
            "enable_internet_access": False,
            "idle_timeout": idle_timeout,
            "euc_disabled": False,
        }

    create_url = (
        f"{list_url}?notebookRuntimeTemplateId="
        f"{urllib.parse.quote(cfg.colab_template_display_name, safe='')}"
    )
    payload = {
        "displayName": cfg.colab_template_display_name,
        "description": "Airport Ops sandbox Colab Enterprise template (no public internet, EUC on, 1h idle shutdown)",
        "machineSpec": {"machineType": "e2-standard-4"},
        "networkSpec": {
            "network": f"projects/{cfg.project_id}/global/networks/{cfg.network}",
            "subnetwork": f"projects/{cfg.project_id}/regions/{cfg.region}/subnetworks/{cfg.subnet}",
            "enableInternetAccess": False,
        },
        "idleShutdownConfig": {"idleTimeout": "3600s"},
        "eucConfig": {"eucDisabled": False},
        "labels": {cfg.guard_label_key: cfg.guard_label_value},
    }
    _, op = _request_json(session, "POST", create_url, json=payload, expected_statuses=(200, 201))
    result = _poll_operation(session, op, ai_base, sleep_fn=sleep_fn)
    resp_obj = result.get("response") or result
    return {
        "name": resp_obj.get("name", ""),
        "display_name": cfg.colab_template_display_name,
        "state": "created",
        "enable_internet_access": False,
        "idle_timeout": "3600s",
        "euc_disabled": False,
    }


def setup_governance_guardrails(
    cfg: SandboxConfig,
    *,
    http_session: Any | None = None,
    bq_client: Any | None = None,
    canary_timeout_s: float = 120.0,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """Provision and verify all sandbox cost and network governance guardrails.

    Configures an autoscaling zero-idle-slot Enterprise reservation with ``QUERY``
    assignment, enforces ``DENY_OVERRIDE_TO_NONE``, sets the ``QueryUsagePerDay``
    backstop quota, and ensures the internal-only Colab Enterprise runtime template.
    """
    session = _get_http_session(http_session, quota_project_id=cfg.project_id)
    client = _get_bq_client(cfg, bq_client)

    reservation_res = _ensure_reservation_and_assignment(
        session,
        client,
        cfg,
        canary_timeout_s=canary_timeout_s,
        sleep_fn=sleep_fn,
    )
    override_res = _ensure_deny_override(client, cfg)
    quota_res = _ensure_query_usage_quota(session, cfg, sleep_fn=sleep_fn)
    colab_res = _ensure_colab_runtime_template(session, cfg, sleep_fn=sleep_fn)

    return {
        "reservation": reservation_res,
        "override_mode": override_res,
        "quota": quota_res,
        "colab_template": colab_res,
    }


def classify_override_result(error_message: str | None, reservation_id: str | None) -> str:
    """Classify the outcome of the negative ``SET @@reservation='none'`` probe fail-closed.

    Returns ``"BLOCKED"`` only when the error explicitly cites reservation-override
    denial policy. Any unrelated error (syntax, unknown option, auth, generic 400)
    returns ``"ERROR"``. When execution succeeds without error, a missing/empty
    ``reservation_id`` returns ``"ESCAPE"`` and a non-empty one returns
    ``"UNEXPECTED_SUCCESS"``.
    """
    if error_message is not None and error_message.strip():
        for pattern in _OVERRIDE_DENIAL_PATTERNS:
            if pattern.search(error_message):
                return "BLOCKED"
        return "ERROR"

    if reservation_id is None or not str(reservation_id).strip():
        return "ESCAPE"
    return "UNEXPECTED_SUCCESS"


def probe_override(
    cfg: SandboxConfig,
    *,
    bq_client: Any | None = None,
) -> dict[str, Any]:
    """Run positive and negative reservation override controls and classify fail-closed."""
    client = _get_bq_client(cfg, bq_client)

    pos_job = client.query(
        "SELECT 'w3_positive_canary' AS probe",
        job_config=bigquery.QueryJobConfig(use_query_cache=False),
    )
    pos_job.result()
    pos_res = getattr(pos_job, "reservation_id", None)
    pos_ok = matches_reservation_id(pos_res, cfg.reservation_id)

    neg_sql = "SET @@reservation='none'; SELECT 1;"
    neg_job = None
    error_message: str | None = None
    neg_res: str | None = None
    script_job_id: str | None = None

    try:
        neg_job = client.query(
            neg_sql,
            job_config=bigquery.QueryJobConfig(use_query_cache=False),
        )
        script_job_id = getattr(neg_job, "job_id", None)
        neg_job.result()
    except Exception as exc:  # noqa: BLE001
        error_message = str(exc)
        if neg_job is not None:
            script_job_id = getattr(neg_job, "job_id", None)
            neg_res = getattr(neg_job, "reservation_id", None)
    else:
        # Script succeeded without exception: resolve child SELECT job via JOBS_BY_USER
        # (never JOBS_BY_PROJECT, so non-owner testers without bigquery.jobs.listAll can probe).
        neg_res = getattr(neg_job, "reservation_id", None)
        if script_job_id:
            child_sql = (
                "SELECT job_id, statement_type, reservation_id, error_result "
                f"FROM `{cfg.project_id}.region-{cfg.region}.INFORMATION_SCHEMA.JOBS_BY_USER` "
                "WHERE parent_job_id = @script_job_id "
                "  AND statement_type IS DISTINCT FROM 'SCRIPT' "
                "ORDER BY creation_time DESC "
                "LIMIT 5"
            )
            child_cfg = bigquery.QueryJobConfig(
                use_query_cache=False,
                query_parameters=[
                    bigquery.ScalarQueryParameter("script_job_id", "STRING", script_job_id),
                ],
            )
            child_rows = list(client.query(child_sql, job_config=child_cfg).result())
            select_row = next(
                (r for r in child_rows if r.get("statement_type") == "SELECT"),
                child_rows[0] if child_rows else None,
            )
            if select_row is not None:
                neg_res = select_row.get("reservation_id")
                err_res = select_row.get("error_result")
                if isinstance(err_res, dict) and err_res.get("message"):
                    error_message = str(err_res["message"])

    status = classify_override_result(error_message, neg_res)
    return {
        "status": status,
        "positive_control_ok": pos_ok,
        "positive_reservation_id": pos_res,
        "negative_reservation_id": neg_res,
        "error_message": error_message,
        "script_job_id": script_job_id,
    }


def get_governance_status(
    cfg: SandboxConfig,
    *,
    http_session: Any | None = None,
    bq_client: Any | None = None,
) -> dict[str, Any]:
    """Inspect current reservation, override mode, quota override, and Colab template status."""
    session = _get_http_session(http_session, quota_project_id=cfg.project_id)
    client = _get_bq_client(cfg, bq_client)

    parent = f"projects/{cfg.project_id}/locations/{cfg.region}"
    res_url = f"{_BQ_RESERVATION_BASE}/{parent}/reservations/{cfg.reservation_id}"
    res_status, res_obj = _request_json(session, "GET", res_url, expected_statuses=(200, 404))

    assignments: list[dict[str, Any]] = []
    if res_status == 200:
        _, a_page = _request_json(session, "GET", f"{res_url}/assignments", expected_statuses=(200, 404))
        assignments = a_page.get("assignments") or []

    verify_sql = (
        "SELECT option_value "
        f"FROM `{cfg.project_id}.region-{cfg.region}.INFORMATION_SCHEMA.EFFECTIVE_PROJECT_OPTIONS` "
        "WHERE option_name = 'reservation_override_mode'"
    )
    opt_rows = list(
        client.query(verify_sql, job_config=bigquery.QueryJobConfig(use_query_cache=False)).result()
    )
    override_mode = opt_rows[0]["option_value"] if opt_rows else None

    ai_base = f"https://{cfg.region}-aiplatform.googleapis.com/v1"
    _, tpl_page = _request_json(
        session,
        "GET",
        f"{ai_base}/{parent}/notebookRuntimeTemplates",
        expected_statuses=(200, 403, 404),
    )
    colab_tpl = next(
        (
            t
            for t in (tpl_page.get("notebookRuntimeTemplates") or [])
            if t.get("displayName") == cfg.colab_template_display_name
        ),
        None,
    )

    return {
        "reservation_present": res_status == 200,
        "reservation": res_obj if res_status == 200 else None,
        "assignments": assignments,
        "reservation_override_mode": override_mode,
        "colab_template": colab_tpl,
    }
