"""Fail-closed stateless teardown ($0.00/hr idle) and sandbox verification."""

from __future__ import annotations

import logging
import time
import urllib.parse
from collections.abc import Callable
from typing import Any

from google.api_core.exceptions import GoogleAPIError
from google.cloud import bigquery

from airport_ops_demo.sandbox.config import SandboxConfig, create_authorized_session
from airport_ops_demo.sandbox.iam_testers import (
    JOB_LISTER_ROLE_ID,
    _is_tester_condition,
)

LOGGER = logging.getLogger(__name__)

_CRM_BASE = "https://cloudresourcemanager.googleapis.com/v3"
_COMPOSER_BASE = "https://composer.googleapis.com/v1"
_DATAFORM_BASE = "https://dataform.googleapis.com/v1beta1"
_BQ_RESERVATION_BASE = "https://bigqueryreservation.googleapis.com/v1"
_SERVICE_USAGE_BASE = "https://serviceusage.googleapis.com/v1beta1"
_DATAPLEX_BASE = "https://dataplex.googleapis.com/v1"
_ANALYTICSHUB_BASE = "https://analyticshub.googleapis.com/v1"
_BQ_BASE = "https://bigquery.googleapis.com/bigquery/v2"
_BQ_CONN_BASE = "https://bigqueryconnection.googleapis.com/v1"
_PUBSUB_BASE = "https://pubsub.googleapis.com/v1"
_GCS_BASE = "https://storage.googleapis.com/storage/v1"
_IAM_BASE = "https://iam.googleapis.com/v1"
_COMPUTE_BASE = "https://compute.googleapis.com/compute/v1"
_SQLADMIN_BASE = "https://sqladmin.googleapis.com/sql/v1beta4"

_SANDBOX_PUBSUB_TOPICS: tuple[str, ...] = (
    "baggage-events",
    "baggage-events-dlq",
)
_SANDBOX_PUBSUB_SUBSCRIPTIONS: tuple[str, ...] = ("baggage-events-bq-sub",)
_SANDBOX_PUBSUB_SCHEMAS: tuple[str, ...] = ("baggage-scan-event",)
_CLS_POLICY_NAMES: tuple[str, ...] = (
    "staff_ssn_masking_policy",
    "staff_email_masking_policy",
    "staff_salary_masking_policy",
    "staff_ssn_raw_policy",
    "staff_email_raw_policy",
    "staff_salary_raw_policy",
    "staff_bank_account_access_policy",
)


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


def _is_disabled_api_error(status: int, text: str) -> bool:
    if status != 403:
        return False
    low = text.lower()
    return any(
        token in low
        for token in (
            "service_disabled",
            "accessnotconfigured",
            "has not been used in project",
            "api is not enabled",
        )
    )


def _request_json(
    session: Any,
    method: str,
    url: str,
    *,
    expected_statuses: tuple[int, ...] = (200,),
    allow_disabled_api: bool = False,
    **kwargs: Any,
) -> tuple[int, dict[str, Any]]:
    resp = session.request(method, url, **kwargs)
    status = int(resp.status_code)
    text = getattr(resp, "text", "") or ""
    if allow_disabled_api and _is_disabled_api_error(status, text):
        return status, {"_api_disabled": True}
    if status not in expected_statuses:
        raise RuntimeError(f"HTTP {status} from {method} {url}: {text[:500]}")
    if not text.strip():
        return status, {}
    try:
        data = resp.json()
        return status, data if isinstance(data, dict) else {"items": data}
    except ValueError:
        return status, {}


def _poll_lro(
    session: Any,
    op_data: dict[str, Any],
    base_url: str,
    *,
    timeout_s: float = 300.0,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    if not op_data or "done" not in op_data or op_data.get("done"):
        if op_data.get("error"):
            raise RuntimeError(f"Operation failed: {op_data['error']}")
        return op_data
    op_name = str(op_data.get("name", ""))
    if not op_name:
        return op_data
    op_url = op_name if op_name.startswith("https://") else f"{base_url.rstrip('/')}/{op_name.lstrip('/')}"
    deadline = time.monotonic() + timeout_s
    delay = 2.0
    while True:
        _, cur = _request_json(session, "GET", op_url, expected_statuses=(200, 404))
        if not cur or cur.get("done"):
            if cur.get("error"):
                raise RuntimeError(f"Operation {op_name} failed: {cur['error']}")
            return cur
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Timed out polling LRO {op_name}")
        sleep_fn(delay)
        delay = min(10.0, delay * 1.5)


def _poll_compute_op(
    session: Any,
    op_data: dict[str, Any],
    *,
    timeout_s: float = 180.0,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    if not op_data or op_data.get("status") == "DONE":
        if op_data.get("error"):
            raise RuntimeError(f"Compute operation failed: {op_data['error']}")
        return op_data
    op_url = op_data.get("selfLink")
    if not op_url:
        return op_data
    deadline = time.monotonic() + timeout_s
    delay = 2.0
    while True:
        _, cur = _request_json(session, "GET", str(op_url), expected_statuses=(200,))
        if cur.get("status") == "DONE":
            if cur.get("error"):
                raise RuntimeError(f"Compute operation failed: {cur['error']}")
            return cur
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Timed out polling compute operation {op_url}")
        sleep_fn(delay)
        delay = min(10.0, delay * 1.5)


def _paginate(
    session: Any,
    url: str,
    item_key: str,
    *,
    allow_disabled_api: bool = True,
) -> tuple[bool, list[dict[str, Any]]]:
    items: list[dict[str, Any]] = []
    page_token = ""
    sep = "&" if "?" in url else "?"
    while True:
        page_url = f"{url}{sep}pageToken={urllib.parse.quote(page_token, safe='')}" if page_token else url
        status, data = _request_json(
            session,
            "GET",
            page_url,
            expected_statuses=(200, 404),
            allow_disabled_api=allow_disabled_api,
        )
        if status in (403, 404) or data.get("_api_disabled"):
            return False, []
        items.extend(data.get(item_key) or [])
        page_token = str(data.get("nextPageToken") or "")
        if not page_token:
            return True, items


def _collect_data_policy_column_paths(
    fields: list[dict[str, Any]],
    prefix: str = "",
) -> list[str]:
    """Return dotted column paths that still carry BigQuery Data Policy attachments."""
    cols: list[str] = []
    for field in fields:
        name = str(field.get("name", "")).strip()
        if not name:
            continue
        path = f"{prefix}.{name}" if prefix else name
        if field.get("dataPolicies"):
            cols.append(path)
        subfields = field.get("fields")
        if isinstance(subfields, list) and subfields:
            cols.extend(_collect_data_policy_column_paths(subfields, path))
    return cols


def _detach_dataset_data_policies(
    session: Any,
    client: Any,
    cfg: SandboxConfig,
    dataset_id: str,
) -> None:
    """Clear column-level data_policies before dataset deletion so Time Travel retains no locks."""
    ds_enc = urllib.parse.quote(dataset_id, safe="")
    ok, tables = _paginate(
        session,
        f"{_BQ_BASE}/projects/{cfg.project_id}/datasets/{ds_enc}/tables",
        "tables",
    )
    if not ok:
        return
    for t_obj in tables:
        if str(t_obj.get("type", "TABLE")).upper() in ("VIEW", "MATERIALIZED_VIEW"):
            continue
        tbl_id = str((t_obj.get("tableReference") or {}).get("tableId") or "")
        if not tbl_id:
            continue
        st_tbl, tbl_meta = _request_json(
            session,
            "GET",
            f"{_BQ_BASE}/projects/{cfg.project_id}/datasets/{ds_enc}/tables/{urllib.parse.quote(tbl_id, safe='')}",
            expected_statuses=(200, 404),
        )
        if st_tbl != 200:
            continue
        cols = _collect_data_policy_column_paths((tbl_meta.get("schema") or {}).get("fields") or [])
        for col in cols:
            col_ref = ".".join(f"`{part}`" for part in col.split("."))
            client.query(
                f"ALTER TABLE `{cfg.project_id}.{dataset_id}.{tbl_id}` "
                f"ALTER COLUMN {col_ref} SET OPTIONS (data_policies = [])",
                job_config=bigquery.QueryJobConfig(use_query_cache=False),
            ).result()


_BQ_DATASET_CHILD_SPECS: tuple[tuple[str, str, str, str], ...] = (
    ("tables", "tables", "tableReference", "tableId"),
    ("models", "models", "modelReference", "modelId"),
    ("routines", "routines", "routineReference", "routineId"),
)


def _purge_cooldown_dataset_contents(
    session: Any,
    cfg: SandboxConfig,
    dataset_id: str,
) -> list[str]:
    """Empty all tables/views/models/routines in an undelete-cooldown dataset ($0.00/hr)."""
    ds_url = f"{_BQ_BASE}/projects/{cfg.project_id}/datasets/{urllib.parse.quote(dataset_id, safe='')}"
    purged: list[str] = []
    for endpoint, item_key, ref_key, id_key in _BQ_DATASET_CHILD_SPECS:
        _, items = _paginate(session, f"{ds_url}/{endpoint}", item_key)
        for item in items:
            item_id = str((item.get(ref_key) or {}).get(id_key) or "")
            if not item_id:
                raise RuntimeError(
                    f"Missing {ref_key}.{id_key} while purging {cfg.project_id}.{dataset_id}/{endpoint}: {item!r}"
                )
            _request_json(
                session,
                "DELETE",
                f"{ds_url}/{endpoint}/{urllib.parse.quote(item_id, safe='')}",
                expected_statuses=(200, 204, 404),
            )
            purged.append(f"{endpoint[:-1]}:{cfg.project_id}.{dataset_id}.{item_id}")

        _, remaining_items = _paginate(session, f"{ds_url}/{endpoint}", item_key)
        if remaining_items:
            raise RuntimeError(
                f"Cooldown dataset {cfg.project_id}.{dataset_id} still contains {len(remaining_items)} {endpoint}."
            )
    return purged


def _assert_sandbox_guard(session: Any, cfg: SandboxConfig, confirm_project: str) -> str:
    """Enforce fail-closed confirmation and project label guard; returns project number."""
    if not confirm_project or confirm_project != cfg.project_id:
        raise RuntimeError(
            f"Teardown refused: --confirm {confirm_project!r} does not match project_id {cfg.project_id!r}."
        )
    status, proj = _request_json(
        session,
        "GET",
        f"{_CRM_BASE}/projects/{cfg.project_id}",
        expected_statuses=(200, 404),
    )
    if status != 200:
        raise RuntimeError(f"Teardown refused: could not inspect project {cfg.project_id}.")
    labels = proj.get("labels") or {}
    if labels.get(cfg.guard_label_key) != cfg.guard_label_value:
        raise RuntimeError(
            f"Teardown refused: project {cfg.project_id} lacks required guard label "
            f"{cfg.guard_label_key}={cfg.guard_label_value} (observed labels={labels!r})."
        )
    if cfg.project_number:
        return cfg.project_number
    name = str(proj.get("name", ""))
    return name.split("/", 1)[1] if name.startswith("projects/") else ""


def _is_sandbox_dataproc_session(session_obj: dict[str, Any], cfg: SandboxConfig) -> bool:
    labels = session_obj.get("labels") or {}
    if labels.get(cfg.guard_label_key) == cfg.guard_label_value:
        return True
    name = str(session_obj.get("name", ""))
    short_id = name.rsplit("/", 1)[-1]
    exec_sa = (
        ((session_obj.get("environmentConfig") or {}).get("executionConfig") or {}).get(
            "serviceAccount"
        )
    )
    if exec_sa and exec_sa == cfg.spark_runner_sa_email:
        return True
    return short_id.startswith(("spark-connect-", "airport-ops-", "sandbox-"))


def _is_sandbox_dataplex_scan(scan_obj: dict[str, Any], cfg: SandboxConfig) -> bool:
    labels = scan_obj.get("labels") or {}
    if labels.get(cfg.guard_label_key) == cfg.guard_label_value:
        return True
    resource = str(((scan_obj.get("data") or {}).get("resource")) or "")
    sandbox_ds = {
        cfg.ds_bronze,
        cfg.ds_silver,
        cfg.ds_gold,
        cfg.ds_semantic,
        cfg.ds_share,
        cfg.ds_ai,
        cfg.ds_control,
        cfg.ds_assertions,
        cfg.ds_governance,
        cfg.ds_scratch,
    }
    return any(
        f"/projects/{cfg.project_id}/datasets/{ds}/" in resource
        or resource.endswith(f"/projects/{cfg.project_id}/datasets/{ds}")
        for ds in sandbox_ds
    )


def _discover_sandbox_buckets(session: Any, cfg: SandboxConfig, project_number: str) -> list[str]:
    targets = {b for b in (cfg.raw_bucket, cfg.iceberg_bucket) if b}
    prefixes: tuple[str, ...] = ()
    if project_number:
        targets.add(f"dataproc-staging-{project_number}-{cfg.region}")
        targets.add(f"dataproc-temp-{project_number}-{cfg.region}")
        prefixes = (
            f"dataproc-staging-{cfg.region}-{project_number}-",
            f"dataproc-temp-{cfg.region}-{project_number}-",
        )

    _, buckets = _paginate(
        session,
        f"{_GCS_BASE}/b?project={urllib.parse.quote(cfg.project_id, safe='')}",
        "items",
    )
    existing_by_name = {str(b.get("name", "")): b for b in buckets if b.get("name")}
    found: set[str] = set()
    for name, b_obj in existing_by_name.items():
        labels = b_obj.get("labels") or {}
        if (
            name in targets
            or name.startswith(prefixes)
            or labels.get(cfg.guard_label_key) == cfg.guard_label_value
        ):
            found.add(name)
    return sorted(found)


def _delete_gcs_bucket(
    session: Any,
    bucket: str,
    *,
    dry_run: bool,
) -> list[str]:
    b_url = f"{_GCS_BASE}/b/{urllib.parse.quote(bucket, safe='')}"
    status, _ = _request_json(session, "GET", b_url, expected_statuses=(200, 404))
    if status == 404:
        return []
    if dry_run:
        return [f"gs://{bucket}"]

    # Clear soft-delete retention first so deleted live/noncurrent objects do not accrue storage fees.
    _request_json(
        session,
        "PATCH",
        b_url,
        json={"softDeletePolicy": {"retentionDurationSeconds": 0}},
        expected_statuses=(200, 404),
    )

    page_token = ""
    while True:
        list_url = f"{b_url}/o?versions=true"
        if page_token:
            list_url += f"&pageToken={urllib.parse.quote(page_token, safe='')}"
        st, page = _request_json(session, "GET", list_url, expected_statuses=(200, 404))
        if st == 404:
            return []
        for obj in page.get("items") or []:
            obj_name = urllib.parse.quote(str(obj["name"]), safe="")
            gen = obj.get("generation")
            del_url = f"{b_url}/o/{obj_name}"
            if gen is not None:
                del_url += f"?generation={urllib.parse.quote(str(gen), safe='')}"
            _request_json(session, "DELETE", del_url, expected_statuses=(200, 204, 404))
        page_token = str(page.get("nextPageToken") or "")
        if not page_token:
            break

    _request_json(session, "DELETE", b_url, expected_statuses=(200, 204, 404))
    return [f"gs://{bucket}"]


def _find_query_usage_limit_resource(session: Any, cfg: SandboxConfig) -> str | None:
    url = (
        f"{_SERVICE_USAGE_BASE}/projects/{cfg.project_id}/services/"
        "bigquery.googleapis.com/consumerQuotaMetrics"
    )
    ok, metrics = _paginate(session, url, "metrics")
    if not ok:
        return None
    for m in metrics:
        if m.get("metric") == "bigquery.googleapis.com/quota/query/usage":
            for lim in m.get("consumerQuotaLimits") or []:
                unquoted = urllib.parse.unquote(str(lim.get("name", "")))
                if unquoted.endswith("/d/{project}") or str(lim.get("unit", "")).endswith("/d/{project}"):
                    return str(lim["name"])
    return None


def _encode_su_path(resource_name: str) -> str:
    return "/".join(
        urllib.parse.quote(urllib.parse.unquote(seg), safe="") if "%" in seg else urllib.parse.quote(seg, safe="")
        for seg in resource_name.split("/")
    )


def teardown_sandbox(
    cfg: SandboxConfig,
    confirm_project: str,
    dry_run: bool = False,
    *,
    http_session: Any | None = None,
    bq_client: Any | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> dict[str, Any]:
    """Perform fail-closed, stateless 14-step cleanup of all sandbox resources to $0.00/hr idle.

    Preserves the project-level guard label ``sandbox=airport-ops`` ($0.00 metadata)
    so repeated runs remain idempotent while protecting non-sandbox projects.
    """
    session = _get_http_session(http_session, quota_project_id=cfg.project_id)
    client = _get_bq_client(cfg, bq_client)
    project_number = _assert_sandbox_guard(session, cfg, confirm_project)

    actions: list[str] = []
    errors: list[str] = []

    def _run_step(step_name: str, fn: Callable[[], list[str]]) -> None:
        try:
            items = fn()
            actions.extend(items)
        except Exception as exc:  # noqa: BLE001
            LOGGER.error("Teardown step %s failed: %s", step_name, exc)
            errors.append(f"{step_name}: {exc}")

    # Step 1: Cloud Composer 2/3 environment (must carry sandbox guard label)
    def _step_composer() -> list[str]:
        if not cfg.composer_env:
            return []
        url = f"{_COMPOSER_BASE}/projects/{cfg.project_id}/locations/{cfg.region}/environments/{cfg.composer_env}"
        st, env_obj = _request_json(session, "GET", url, expected_statuses=(200, 404), allow_disabled_api=True)
        if st != 200 or env_obj.get("_api_disabled"):
            return []
        if (env_obj.get("labels") or {}).get(cfg.guard_label_key) != cfg.guard_label_value:
            return []
        if dry_run:
            return [url]
        _, op = _request_json(session, "DELETE", url, expected_statuses=(200, 202, 404))
        _poll_lro(session, op, _COMPOSER_BASE, sleep_fn=sleep_fn)
        return [url]

    # Step 2: Colab Enterprise runtimes & runtime templates
    def _step_colab() -> list[str]:
        ai_base = f"https://{cfg.region}-aiplatform.googleapis.com/v1"
        parent = f"projects/{cfg.project_id}/locations/{cfg.region}"
        removed: list[str] = []

        _, runtimes = _paginate(session, f"{ai_base}/{parent}/notebookRuntimes", "notebookRuntimes")
        for rt in runtimes:
            rt_name = str(rt.get("name", ""))
            labels = rt.get("labels") or {}
            tpl_ref = str((rt.get("notebookRuntimeTemplateRef") or {}).get("notebookRuntimeTemplate", ""))
            if (
                labels.get(cfg.guard_label_key) == cfg.guard_label_value
                or tpl_ref.endswith(f"/{cfg.colab_template_display_name}")
            ):
                if dry_run:
                    removed.append(rt_name)
                else:
                    _, op = _request_json(session, "DELETE", f"{ai_base}/{rt_name}", expected_statuses=(200, 202, 404))
                    _poll_lro(session, op, ai_base, sleep_fn=sleep_fn)
                    removed.append(rt_name)

        _, templates = _paginate(session, f"{ai_base}/{parent}/notebookRuntimeTemplates", "notebookRuntimeTemplates")
        for tpl in templates:
            tpl_name = str(tpl.get("name", ""))
            labels = tpl.get("labels") or {}
            if (
                tpl.get("displayName") == cfg.colab_template_display_name
                or tpl_name.endswith(f"/{cfg.colab_template_display_name}")
                or labels.get(cfg.guard_label_key) == cfg.guard_label_value
            ):
                if dry_run:
                    removed.append(tpl_name)
                else:
                    _, op = _request_json(session, "DELETE", f"{ai_base}/{tpl_name}", expected_statuses=(200, 202, 404))
                    _poll_lro(session, op, ai_base, sleep_fn=sleep_fn)
                    removed.append(tpl_name)
        return removed

    # Step 3: Dataproc Serverless interactive sessions & sandbox-labeled Dataproc GCE clusters
    def _step_dataproc_sessions() -> list[str]:
        dp_base = f"https://{cfg.region}-dataproc.googleapis.com/v1"
        parent = f"projects/{cfg.project_id}/locations/{cfg.region}"
        _, sessions = _paginate(session, f"{dp_base}/{parent}/sessions", "sessions")
        removed: list[str] = []
        for s_obj in sessions:
            if not _is_sandbox_dataproc_session(s_obj, cfg):
                continue
            s_name = str(s_obj.get("name", ""))
            if dry_run:
                removed.append(s_name)
            else:
                _, op = _request_json(session, "DELETE", f"{dp_base}/{s_name}", expected_statuses=(200, 202, 404))
                _poll_lro(session, op, dp_base, sleep_fn=sleep_fn)
                removed.append(s_name)

        reg_parent = f"projects/{cfg.project_id}/regions/{cfg.region}"
        _, clusters = _paginate(session, f"{dp_base}/{reg_parent}/clusters", "clusters")
        for cl_obj in clusters:
            if (cl_obj.get("labels") or {}).get(cfg.guard_label_key) != cfg.guard_label_value:
                continue
            cl_name = str(cl_obj.get("clusterName", ""))
            if not cl_name:
                continue
            cl_res = f"{reg_parent}/clusters/{urllib.parse.quote(cl_name, safe='')}"
            if dry_run:
                removed.append(f"dataproc_cluster:{cl_name}")
            else:
                _, op = _request_json(session, "DELETE", f"{dp_base}/{cl_res}", expected_statuses=(200, 202, 404))
                _poll_lro(session, op, dp_base, sleep_fn=sleep_fn)
                removed.append(f"dataproc_cluster:{cl_name}")
        return removed

    # Step 4: Dataform workspaces inside repo, then repository cfg.dataform_repo_id
    def _step_dataform() -> list[str]:
        repo_name = f"projects/{cfg.project_id}/locations/{cfg.region}/repositories/{cfg.dataform_repo_id}"
        repo_url = f"{_DATAFORM_BASE}/{repo_name}"
        st, r_obj = _request_json(session, "GET", repo_url, expected_statuses=(200, 404), allow_disabled_api=True)
        if st != 200 or r_obj.get("_api_disabled"):
            return []
        removed: list[str] = []
        _, workspaces = _paginate(session, f"{repo_url}/workspaces", "workspaces")
        for ws in workspaces:
            ws_name = str(ws.get("name", ""))
            if dry_run:
                removed.append(ws_name)
            else:
                _request_json(session, "DELETE", f"{_DATAFORM_BASE}/{ws_name}", expected_statuses=(200, 204, 404))
                removed.append(ws_name)
        if dry_run:
            removed.append(repo_name)
        else:
            _request_json(session, "DELETE", f"{repo_url}?force=true", expected_statuses=(200, 204, 404))
            removed.append(repo_name)
        return removed

    # Step 5: BigQuery reservation assignment + reservation, reset override_mode, delete quota override
    def _step_bq_governance() -> list[str]:
        removed: list[str] = []
        res_name = f"projects/{cfg.project_id}/locations/{cfg.region}/reservations/{cfg.reservation_id}"
        res_url = f"{_BQ_RESERVATION_BASE}/{res_name}"
        st, res_obj = _request_json(session, "GET", res_url, expected_statuses=(200, 404), allow_disabled_api=True)
        if st == 200 and not res_obj.get("_api_disabled"):
            _, assignments = _paginate(session, f"{res_url}/assignments", "assignments")
            for a_obj in assignments:
                a_name = str(a_obj.get("name", ""))
                if dry_run:
                    removed.append(a_name)
                else:
                    _request_json(session, "DELETE", f"{_BQ_RESERVATION_BASE}/{a_name}", expected_statuses=(200, 204, 404))
                    removed.append(a_name)
            if dry_run:
                removed.append(res_name)
            else:
                _request_json(session, "DELETE", res_url, expected_statuses=(200, 204, 404))
                removed.append(res_name)

        if not dry_run:
            try:
                client.query(
                    f"ALTER PROJECT `{cfg.project_id}` SET OPTIONS (`region-{cfg.region}.reservation_override_mode` = NULL)",
                    job_config=bigquery.QueryJobConfig(use_query_cache=False),
                ).result()
                removed.append("project_option:reservation_override_mode=NULL")
            except Exception as exc:
                if "not found" not in str(exc).lower():
                    raise

        limit_name = _find_query_usage_limit_resource(session, cfg)
        if limit_name:
            limit_path = _encode_su_path(limit_name)
            for coll in ("consumerOverrides", "adminOverrides"):
                ok, overrides = _paginate(session, f"{_SERVICE_USAGE_BASE}/{limit_path}/{coll}", "overrides")
                if not ok:
                    continue
                for ov in overrides:
                    ov_name = str(ov.get("name", ""))
                    if dry_run:
                        removed.append(ov_name)
                    else:
                        del_url = f"{_SERVICE_USAGE_BASE}/{_encode_su_path(ov_name)}?force=true"
                        _, op = _request_json(session, "DELETE", del_url, expected_statuses=(200, 204, 404))
                        _poll_lro(session, op, _SERVICE_USAGE_BASE, sleep_fn=sleep_fn)
                        removed.append(ov_name)
        return removed

    # Step 6: Dataplex Auto-DQ / Profile / Doc data scans (sandbox-scoped only)
    def _step_dataplex() -> list[str]:
        parent = f"projects/{cfg.project_id}/locations/{cfg.region}"
        _, scans = _paginate(session, f"{_DATAPLEX_BASE}/{parent}/dataScans", "dataScans")
        removed: list[str] = []
        for sc in scans:
            if not _is_sandbox_dataplex_scan(sc, cfg):
                continue
            sc_name = str(sc.get("name", ""))
            if dry_run:
                removed.append(sc_name)
            else:
                _, op = _request_json(session, "DELETE", f"{_DATAPLEX_BASE}/{sc_name}?force=true", expected_statuses=(200, 202, 404))
                _poll_lro(session, op, _DATAPLEX_BASE, sleep_fn=sleep_fn)
                removed.append(sc_name)
        return removed

    # Step 7: Analytics Hub subscriptions, linked consumer dataset, listing, exchange (regional)
    def _step_analytics_hub() -> list[str]:
        removed: list[str] = []
        consumer_proj = cfg.consumer_project or cfg.project_id
        if cfg.consumer_linked_dataset:
            get_linked = f"{_BQ_BASE}/projects/{consumer_proj}/datasets/{urllib.parse.quote(cfg.consumer_linked_dataset, safe='')}"
            linked_url = f"{get_linked}?deleteContents=true"
            st, linked_ds_obj = _request_json(session, "GET", get_linked, expected_statuses=(200, 404))
            linked_src = linked_ds_obj.get("linkedDatasetSource") or {}
            src_proj = (linked_src.get("sourceDataset") or {}).get("projectId")
            safe_cross_proj_linked = bool(linked_src) and (src_proj is None or src_proj == cfg.project_id)
            if st == 200 and (consumer_proj == cfg.project_id or safe_cross_proj_linked):
                if dry_run:
                    removed.append(f"dataset:{consumer_proj}.{cfg.consumer_linked_dataset}")
                else:
                    _request_json(session, "DELETE", linked_url, expected_statuses=(200, 204, 404))
                    removed.append(f"dataset:{consumer_proj}.{cfg.consumer_linked_dataset}")

        exch_name = f"projects/{cfg.project_id}/locations/{cfg.region}/dataExchanges/{cfg.analytics_hub_exchange}"
        exch_url = f"{_ANALYTICSHUB_BASE}/{exch_name}"
        st, exch_obj = _request_json(session, "GET", exch_url, expected_statuses=(200, 404), allow_disabled_api=True)
        if st != 200 or exch_obj.get("_api_disabled"):
            return removed

        listing_name = f"{exch_name}/listings/{cfg.analytics_hub_listing}"
        lst_st, _ = _request_json(session, "GET", f"{_ANALYTICSHUB_BASE}/{listing_name}", expected_statuses=(200, 404))
        if lst_st == 200:
            _, subs = _paginate(session, f"{_ANALYTICSHUB_BASE}/{listing_name}:listSubscriptions", "subscriptions")
            for sub in subs:
                sub_name = str(sub.get("name", ""))
                if dry_run:
                    removed.append(sub_name)
                else:
                    _, op = _request_json(session, "DELETE", f"{_ANALYTICSHUB_BASE}/{sub_name}", expected_statuses=(200, 202, 404))
                    _poll_lro(session, op, _ANALYTICSHUB_BASE, sleep_fn=sleep_fn)
                    removed.append(sub_name)
            if dry_run:
                removed.append(listing_name)
            else:
                _request_json(session, "DELETE", f"{_ANALYTICSHUB_BASE}/{listing_name}", expected_statuses=(200, 204, 404))
                removed.append(listing_name)

        _, exch_subs = _paginate(session, f"{exch_url}:listSubscriptions", "subscriptions")
        for sub in exch_subs:
            sub_name = str(sub.get("name", ""))
            if dry_run:
                removed.append(sub_name)
            else:
                _, op = _request_json(session, "DELETE", f"{_ANALYTICSHUB_BASE}/{sub_name}", expected_statuses=(200, 202, 404))
                _poll_lro(session, op, _ANALYTICSHUB_BASE, sleep_fn=sleep_fn)
                removed.append(sub_name)

        if dry_run:
            removed.append(exch_name)
        else:
            _, op = _request_json(session, "DELETE", exch_url, expected_statuses=(200, 202, 204, 404))
            _poll_lro(session, op, _ANALYTICSHUB_BASE, sleep_fn=sleep_fn)
            removed.append(exch_name)
        return removed

    # Step 8: BigQuery sandbox datasets (deleteContents=true) BEFORE Data Policies
    def _step_bq_datasets() -> list[str]:
        removed: list[str] = []
        for ds in cfg.all_datasets:
            get_url = f"{_BQ_BASE}/projects/{cfg.project_id}/datasets/{urllib.parse.quote(ds, safe='')}"
            st, _ = _request_json(session, "GET", get_url, expected_statuses=(200, 404))
            if st == 404:
                continue
            if dry_run:
                removed.append(f"dataset:{cfg.project_id}.{ds}")
            else:
                _detach_dataset_data_policies(session, client, cfg, ds)
                try:
                    _request_json(
                        session,
                        "DELETE",
                        f"{get_url}?deleteContents=true",
                        expected_statuses=(200, 204, 404),
                    )
                    removed.append(f"dataset:{cfg.project_id}.{ds}")
                except RuntimeError as exc:
                    if "undelete cool down period" not in str(exc).lower():
                        raise
                    purged = _purge_cooldown_dataset_contents(session, cfg, ds)
                    LOGGER.warning(
                        "Dataset %s.%s is in BigQuery undelete cool down period and cannot be deleted yet; "
                        "emptied %d child resource(s) ($0.00/hr).",
                        cfg.project_id,
                        ds,
                        len(purged),
                    )
                    removed.extend(purged)
                    removed.append(f"dataset_emptied_undelete_cooldown:{cfg.project_id}.{ds}")
        return removed

    # Step 9: BigQuery Data Policies (staff_*) AFTER datasets drop column attachments
    def _step_data_policies() -> list[str]:
        removed: list[str] = []
        for pol in _CLS_POLICY_NAMES:
            if dry_run:
                removed.append(f"data_policy:{pol}")
                continue
            try:
                client.query(
                    f"DROP DATA_POLICY IF EXISTS `{cfg.project_id}.region-{cfg.region}.{pol}`",
                    job_config=bigquery.QueryJobConfig(use_query_cache=False),
                ).result()
                removed.append(f"data_policy:{pol}")
            except Exception as exc:
                if "not found" not in str(exc).lower():
                    raise
        return removed

    # Step 10: BigQuery Connections
    def _step_bq_connections() -> list[str]:
        removed: list[str] = []
        for conn in (cfg.spark_connection, cfg.gemini_connection, cfg.biglake_connection):
            if not conn:
                continue
            url = f"{_BQ_CONN_BASE}/projects/{cfg.project_id}/locations/{cfg.region}/connections/{urllib.parse.quote(conn, safe='')}"
            st, obj = _request_json(session, "GET", url, expected_statuses=(200, 404), allow_disabled_api=True)
            if st != 200 or obj.get("_api_disabled"):
                continue
            if dry_run:
                removed.append(f"connection:{conn}")
            else:
                _request_json(session, "DELETE", url, expected_statuses=(200, 204, 404))
                removed.append(f"connection:{conn}")
        return removed

    # Step 11: Pub/Sub sandbox subscriptions then topics (never touch non-sandbox topics)
    def _step_pubsub() -> list[str]:
        removed: list[str] = []
        parent = f"projects/{cfg.project_id}"
        _, subs = _paginate(session, f"{_PUBSUB_BASE}/{parent}/subscriptions", "subscriptions")
        for sub in subs:
            s_name = str(sub.get("name", ""))
            short = s_name.rsplit("/", 1)[-1]
            labels = sub.get("labels") or {}
            if short in _SANDBOX_PUBSUB_SUBSCRIPTIONS or labels.get(cfg.guard_label_key) == cfg.guard_label_value:
                if dry_run:
                    removed.append(s_name)
                else:
                    _request_json(session, "DELETE", f"{_PUBSUB_BASE}/{s_name}", expected_statuses=(200, 204, 404))
                    removed.append(s_name)

        _, topics = _paginate(session, f"{_PUBSUB_BASE}/{parent}/topics", "topics")
        for topic in topics:
            t_name = str(topic.get("name", ""))
            short = t_name.rsplit("/", 1)[-1]
            labels = topic.get("labels") or {}
            if short in _SANDBOX_PUBSUB_TOPICS or labels.get(cfg.guard_label_key) == cfg.guard_label_value:
                if dry_run:
                    removed.append(t_name)
                else:
                    _request_json(session, "DELETE", f"{_PUBSUB_BASE}/{t_name}", expected_statuses=(200, 204, 404))
                    removed.append(t_name)

        for schema_id in _SANDBOX_PUBSUB_SCHEMAS:
            schema_name = f"{parent}/schemas/{schema_id}"
            schema_url = f"{_PUBSUB_BASE}/{schema_name}"
            st_sc, sc_obj = _request_json(session, "GET", schema_url, expected_statuses=(200, 404), allow_disabled_api=True)
            if st_sc == 200 and not sc_obj.get("_api_disabled"):
                if dry_run:
                    removed.append(schema_name)
                else:
                    _request_json(session, "DELETE", schema_url, expected_statuses=(200, 204, 404))
                    removed.append(schema_name)
        return removed

    # Step 12: GCS Buckets (disable soft-delete + delete all versions + delete bucket)
    def _step_gcs_buckets() -> list[str]:
        removed: list[str] = []
        for bucket in _discover_sandbox_buckets(session, cfg, project_number):
            removed.extend(_delete_gcs_bucket(session, bucket, dry_run=dry_run))
        return removed

    # Step 13: Strip tester IAM bindings + SA tombstones, delete custom role & sandbox SAs
    def _step_iam() -> list[str]:
        removed: list[str] = []
        sa_principals = {
            f"serviceAccount:{cfg.dataform_sa_email}",
            f"deleted:serviceAccount:{cfg.dataform_sa_email}",
            f"serviceAccount:{cfg.spark_runner_sa_email}",
            f"deleted:serviceAccount:{cfg.spark_runner_sa_email}",
        }
        get_url = f"{_CRM_BASE}/projects/{cfg.project_id}:getIamPolicy"
        set_url = f"{_CRM_BASE}/projects/{cfg.project_id}:setIamPolicy"
        _, pol = _request_json(
            session,
            "POST",
            get_url,
            json={"options": {"requestedPolicyVersion": 3}},
            expected_statuses=(200,),
        )
        new_bindings: list[dict[str, Any]] = []
        iam_dirty = False
        for b in pol.get("bindings") or []:
            if _is_tester_condition(b.get("condition")):
                iam_dirty = True
                continue
            members = list(b.get("members") or [])
            kept = [m for m in members if m not in sa_principals]
            if len(kept) != len(members):
                iam_dirty = True
            if kept:
                new_bindings.append({**b, "members": kept})
        if iam_dirty:
            if dry_run:
                removed.append("project_iam:tester_and_sa_bindings")
            else:
                updated_pol = dict(pol)
                updated_pol["version"] = 3
                updated_pol["bindings"] = new_bindings
                _request_json(session, "POST", set_url, json={"policy": updated_pol}, expected_statuses=(200,))
                removed.append("project_iam:tester_and_sa_bindings")

        role_name = f"projects/{cfg.project_id}/roles/{JOB_LISTER_ROLE_ID}"
        st_role, role_obj = _request_json(session, "GET", f"{_IAM_BASE}/{role_name}", expected_statuses=(200, 404))
        if st_role == 200 and not role_obj.get("deleted"):
            if dry_run:
                removed.append(role_name)
            else:
                _request_json(session, "DELETE", f"{_IAM_BASE}/{role_name}", expected_statuses=(200, 404))
                removed.append(role_name)

        for sa_email in (cfg.dataform_sa_email, cfg.spark_runner_sa_email):
            sa_url = f"{_IAM_BASE}/projects/{cfg.project_id}/serviceAccounts/{urllib.parse.quote(sa_email, safe='')}"
            st_sa, _ = _request_json(session, "GET", sa_url, expected_statuses=(200, 404))
            if st_sa == 200:
                if dry_run:
                    removed.append(f"serviceAccount:{sa_email}")
                else:
                    _request_json(session, "DELETE", sa_url, expected_statuses=(200, 204, 404))
                    removed.append(f"serviceAccount:{sa_email}")
        return removed

    # Step 14: Networking (only when sandbox created sandbox-vpc)
    def _step_network() -> list[str]:
        if cfg.custom_network_provided or cfg.network != "sandbox-vpc":
            return []
        removed: list[str] = []
        _, firewalls = _paginate(session, f"{_COMPUTE_BASE}/projects/{cfg.project_id}/global/firewalls", "items")
        for fw in firewalls:
            net_link = str(fw.get("network", ""))
            if net_link.endswith(f"/networks/{cfg.network}"):
                fw_name = str(fw.get("name", ""))
                fw_url = f"{_COMPUTE_BASE}/projects/{cfg.project_id}/global/firewalls/{urllib.parse.quote(fw_name, safe='')}"
                if dry_run:
                    removed.append(f"firewall:{fw_name}")
                else:
                    _, op = _request_json(session, "DELETE", fw_url, expected_statuses=(200, 404))
                    _poll_compute_op(session, op, sleep_fn=sleep_fn)
                    removed.append(f"firewall:{fw_name}")

        _, routers = _paginate(
            session,
            f"{_COMPUTE_BASE}/projects/{cfg.project_id}/regions/{cfg.region}/routers",
            "items",
        )
        for rtr in routers:
            net_link = str(rtr.get("network", ""))
            if net_link.endswith(f"/networks/{cfg.network}"):
                rtr_name = str(rtr.get("name", ""))
                rtr_url = f"{_COMPUTE_BASE}/projects/{cfg.project_id}/regions/{cfg.region}/routers/{urllib.parse.quote(rtr_name, safe='')}"
                if dry_run:
                    removed.append(f"router:{rtr_name}")
                else:
                    _, op = _request_json(session, "DELETE", rtr_url, expected_statuses=(200, 404))
                    _poll_compute_op(session, op, sleep_fn=sleep_fn)
                    removed.append(f"router:{rtr_name}")

        sub_url = f"{_COMPUTE_BASE}/projects/{cfg.project_id}/regions/{cfg.region}/subnetworks/{urllib.parse.quote(cfg.subnet, safe='')}"
        st_sub, _ = _request_json(session, "GET", sub_url, expected_statuses=(200, 404), allow_disabled_api=True)
        if st_sub == 200:
            if dry_run:
                removed.append(f"subnet:{cfg.subnet}")
            else:
                _, op = _request_json(session, "DELETE", sub_url, expected_statuses=(200, 404))
                _poll_compute_op(session, op, sleep_fn=sleep_fn)
                removed.append(f"subnet:{cfg.subnet}")

        net_url = f"{_COMPUTE_BASE}/projects/{cfg.project_id}/global/networks/{urllib.parse.quote(cfg.network, safe='')}"
        st_net, _ = _request_json(session, "GET", net_url, expected_statuses=(200, 404), allow_disabled_api=True)
        if st_net == 200:
            if dry_run:
                removed.append(f"network:{cfg.network}")
            else:
                _, op = _request_json(session, "DELETE", net_url, expected_statuses=(200, 404))
                _poll_compute_op(session, op, sleep_fn=sleep_fn)
                removed.append(f"network:{cfg.network}")
        return removed

    ordered_steps: tuple[tuple[str, Callable[[], list[str]]], ...] = (
        ("composer", _step_composer),
        ("colab", _step_colab),
        ("dataproc_sessions", _step_dataproc_sessions),
        ("dataform", _step_dataform),
        ("bq_governance", _step_bq_governance),
        ("dataplex", _step_dataplex),
        ("analytics_hub", _step_analytics_hub),
        ("bq_datasets", _step_bq_datasets),
        ("data_policies", _step_data_policies),
        ("bq_connections", _step_bq_connections),
        ("pubsub", _step_pubsub),
        ("gcs_buckets", _step_gcs_buckets),
        ("iam", _step_iam),
        ("network", _step_network),
    )
    for step_name, fn in ordered_steps:
        _run_step(step_name, fn)

    if errors:
        raise RuntimeError(f"Teardown encountered errors: {'; '.join(errors)}")

    return {
        "project_id": cfg.project_id,
        "dry_run": dry_run,
        "guard_label_preserved": f"{cfg.guard_label_key}={cfg.guard_label_value}",
        "planned" if dry_run else "deleted": actions,
    }


def _verify_zero_cost(
    session: Any,
    client: Any,
    cfg: SandboxConfig,
) -> dict[str, Any]:
    remaining: list[str] = []
    checks: dict[str, Any] = {}

    st_proj, proj = _request_json(session, "GET", f"{_CRM_BASE}/projects/{cfg.project_id}", expected_statuses=(200, 404))
    labels = (proj.get("labels") or {}) if st_proj == 200 else {}
    guard_ok = labels.get(cfg.guard_label_key) == cfg.guard_label_value
    checks["project_guard_label"] = guard_ok

    project_number = cfg.project_number
    if not project_number and st_proj == 200:
        name = str(proj.get("name", ""))
        if name.startswith("projects/"):
            project_number = name.split("/", 1)[1]

    # Reservation must be gone
    res_url = f"{_BQ_RESERVATION_BASE}/projects/{cfg.project_id}/locations/{cfg.region}/reservations/{cfg.reservation_id}"
    st_res, res_obj = _request_json(session, "GET", res_url, expected_statuses=(200, 404), allow_disabled_api=True)
    if st_res == 200 and not res_obj.get("_api_disabled"):
        remaining.append(f"reservation:{cfg.reservation_id}")
    checks["reservation_absent"] = st_res != 200

    # Composer sandbox env must be gone (treat disabled API or non-sandbox env as absent)
    if cfg.composer_env:
        comp_url = f"{_COMPOSER_BASE}/projects/{cfg.project_id}/locations/{cfg.region}/environments/{cfg.composer_env}"
        st_comp, comp_obj = _request_json(session, "GET", comp_url, expected_statuses=(200, 404), allow_disabled_api=True)
        has_sandbox_comp = (
            st_comp == 200
            and not comp_obj.get("_api_disabled")
            and (comp_obj.get("labels") or {}).get(cfg.guard_label_key) == cfg.guard_label_value
        )
        if has_sandbox_comp:
            remaining.append(f"composer:{cfg.composer_env}")
        checks["composer_absent"] = not has_sandbox_comp

    # Colab runtimes + templates must be gone
    ai_base = f"https://{cfg.region}-aiplatform.googleapis.com/v1"
    parent = f"projects/{cfg.project_id}/locations/{cfg.region}"
    _, rts = _paginate(session, f"{ai_base}/{parent}/notebookRuntimes", "notebookRuntimes")
    for rt in rts:
        labels = rt.get("labels") or {}
        tpl_ref = str((rt.get("notebookRuntimeTemplateRef") or {}).get("notebookRuntimeTemplate", ""))
        if (
            labels.get(cfg.guard_label_key) == cfg.guard_label_value
            or tpl_ref.endswith(f"/{cfg.colab_template_display_name}")
        ):
            remaining.append(f"colab_runtime:{rt.get('name')}")
    _, tpls = _paginate(session, f"{ai_base}/{parent}/notebookRuntimeTemplates", "notebookRuntimeTemplates")
    for tpl in tpls:
        if (
            tpl.get("displayName") == cfg.colab_template_display_name
            or (tpl.get("labels") or {}).get(cfg.guard_label_key) == cfg.guard_label_value
        ):
            remaining.append(f"colab_template:{tpl.get('name')}")

    # Dataproc sessions & sandbox-labeled Dataproc GCE clusters must be gone
    dp_base = f"https://{cfg.region}-dataproc.googleapis.com/v1"
    _, dp_sessions = _paginate(session, f"{dp_base}/{parent}/sessions", "sessions")
    for s_obj in dp_sessions:
        if _is_sandbox_dataproc_session(s_obj, cfg):
            remaining.append(f"dataproc_session:{s_obj.get('name')}")
    reg_parent = f"projects/{cfg.project_id}/regions/{cfg.region}"
    _, dp_clusters = _paginate(session, f"{dp_base}/{reg_parent}/clusters", "clusters")
    for cl_obj in dp_clusters:
        if (cl_obj.get("labels") or {}).get(cfg.guard_label_key) == cfg.guard_label_value:
            remaining.append(f"dataproc_cluster:{cl_obj.get('clusterName')}")

    # Datasets must be gone
    for ds in list(cfg.all_datasets) + ([cfg.consumer_linked_dataset] if cfg.consumer_linked_dataset else []):
        st_ds, _ = _request_json(
            session,
            "GET",
            f"{_BQ_BASE}/projects/{cfg.project_id}/datasets/{urllib.parse.quote(ds, safe='')}",
            expected_statuses=(200, 404),
        )
        if st_ds == 200:
            remaining.append(f"dataset:{cfg.project_id}.{ds}")

    # Buckets must be gone
    for bucket in _discover_sandbox_buckets(session, cfg, project_number):
        remaining.append(f"bucket:gs://{bucket}")

    # Dataform sandbox repo must be gone
    df_url = f"{_DATAFORM_BASE}/{parent}/repositories/{cfg.dataform_repo_id}"
    st_df, df_obj = _request_json(session, "GET", df_url, expected_statuses=(200, 404), allow_disabled_api=True)
    if st_df == 200 and not df_obj.get("_api_disabled"):
        remaining.append(f"dataform_repo:{cfg.dataform_repo_id}")

    # Analytics Hub sandbox exchange must be gone
    ah_url = f"{_ANALYTICSHUB_BASE}/{parent}/dataExchanges/{cfg.analytics_hub_exchange}"
    st_ah, ah_obj = _request_json(session, "GET", ah_url, expected_statuses=(200, 404), allow_disabled_api=True)
    if st_ah == 200 and not ah_obj.get("_api_disabled"):
        remaining.append(f"analytics_hub_exchange:{cfg.analytics_hub_exchange}")

    # Dataplex sandbox scans must be gone
    _, scans = _paginate(session, f"{_DATAPLEX_BASE}/{parent}/dataScans", "dataScans")
    for sc in scans:
        if _is_sandbox_dataplex_scan(sc, cfg):
            remaining.append(f"dataplex_scan:{sc.get('name')}")

    # Pub/Sub sandbox topics/subscriptions must be gone
    _, topics = _paginate(session, f"{_PUBSUB_BASE}/projects/{cfg.project_id}/topics", "topics")
    for t in topics:
        short = str(t.get("name", "")).rsplit("/", 1)[-1]
        if short in _SANDBOX_PUBSUB_TOPICS or (t.get("labels") or {}).get(cfg.guard_label_key) == cfg.guard_label_value:
            remaining.append(f"pubsub_topic:{short}")
    _, subs = _paginate(session, f"{_PUBSUB_BASE}/projects/{cfg.project_id}/subscriptions", "subscriptions")
    for sub in subs:
        short = str(sub.get("name", "")).rsplit("/", 1)[-1]
        if short in _SANDBOX_PUBSUB_SUBSCRIPTIONS or (sub.get("labels") or {}).get(cfg.guard_label_key) == cfg.guard_label_value:
            remaining.append(f"pubsub_subscription:{short}")
    for schema_id in _SANDBOX_PUBSUB_SCHEMAS:
        st_sc, sc_obj = _request_json(
            session,
            "GET",
            f"{_PUBSUB_BASE}/projects/{cfg.project_id}/schemas/{schema_id}",
            expected_statuses=(200, 404),
            allow_disabled_api=True,
        )
        if st_sc == 200 and not sc_obj.get("_api_disabled"):
            remaining.append(f"pubsub_schema:{schema_id}")

    # SAs must be gone
    for sa_email in (cfg.dataform_sa_email, cfg.spark_runner_sa_email):
        st_sa, _ = _request_json(
            session,
            "GET",
            f"{_IAM_BASE}/projects/{cfg.project_id}/serviceAccounts/{urllib.parse.quote(sa_email, safe='')}",
            expected_statuses=(200, 404),
        )
        if st_sa == 200:
            remaining.append(f"serviceAccount:{sa_email}")

    # Billable Compute GCE instances (sandbox-labeled or attached to sandbox-vpc) must be gone
    gce_page_token = ""
    while True:
        agg_url = f"{_COMPUTE_BASE}/projects/{cfg.project_id}/aggregated/instances"
        if gce_page_token:
            agg_url += f"?pageToken={urllib.parse.quote(gce_page_token, safe='')}"
        st_gce, gce_data = _request_json(session, "GET", agg_url, expected_statuses=(200, 404), allow_disabled_api=True)
        if st_gce != 200 or gce_data.get("_api_disabled"):
            break
        for zone_data in (gce_data.get("items") or {}).values():
            if not isinstance(zone_data, dict):
                continue
            for inst in zone_data.get("instances") or []:
                inst_labels = inst.get("labels") or {}
                on_sandbox_net = (
                    not cfg.custom_network_provided
                    and cfg.network == "sandbox-vpc"
                    and any(
                        str(ni.get("network", "")).endswith(f"/networks/{cfg.network}")
                        or str(ni.get("subnetwork", "")).endswith(f"/subnetworks/{cfg.subnet}")
                        for ni in (inst.get("networkInterfaces") or [])
                    )
                )
                if inst_labels.get(cfg.guard_label_key) == cfg.guard_label_value or on_sandbox_net:
                    remaining.append(f"gce_instance:{inst.get('name')}")
        gce_page_token = str(gce_data.get("nextPageToken") or "")
        if not gce_page_token:
            break

    # Sandbox-labeled Cloud SQL instances must be gone
    _, sql_instances = _paginate(session, f"{_SQLADMIN_BASE}/projects/{cfg.project_id}/instances", "items")
    for sql_inst in sql_instances:
        user_labels = (sql_inst.get("settings") or {}).get("userLabels") or {}
        if user_labels.get(cfg.guard_label_key) == cfg.guard_label_value:
            remaining.append(f"cloud_sql:{sql_inst.get('name')}")

    # Sandbox VPC, subnet, routers & NATs must be gone when sandbox-created
    if not cfg.custom_network_provided and cfg.network == "sandbox-vpc":
        _, routers = _paginate(
            session,
            f"{_COMPUTE_BASE}/projects/{cfg.project_id}/regions/{cfg.region}/routers",
            "items",
        )
        for r_obj in routers:
            if str(r_obj.get("network", "")).endswith(f"/networks/{cfg.network}"):
                r_name = str(r_obj.get("name", ""))
                remaining.append(f"router:{r_name}")
                for nat in r_obj.get("nats") or []:
                    remaining.append(f"nat:{r_name}/{nat.get('name')}")
        st_sub, sub_obj = _request_json(
            session,
            "GET",
            f"{_COMPUTE_BASE}/projects/{cfg.project_id}/regions/{cfg.region}/subnetworks/{urllib.parse.quote(cfg.subnet, safe='')}",
            expected_statuses=(200, 404),
            allow_disabled_api=True,
        )
        if st_sub == 200 and not sub_obj.get("_api_disabled"):
            remaining.append(f"subnet:{cfg.subnet}")
        st_net, net_obj = _request_json(
            session,
            "GET",
            f"{_COMPUTE_BASE}/projects/{cfg.project_id}/global/networks/{urllib.parse.quote(cfg.network, safe='')}",
            expected_statuses=(200, 404),
            allow_disabled_api=True,
        )
        if st_net == 200 and not net_obj.get("_api_disabled"):
            remaining.append(f"network:{cfg.network}")

    # Clear query override option check for diagnostic visibility
    try:
        rows = list(
            client.query(
                "SELECT option_value "
                f"FROM `{cfg.project_id}.region-{cfg.region}.INFORMATION_SCHEMA.EFFECTIVE_PROJECT_OPTIONS` "
                "WHERE option_name = 'reservation_override_mode'",
                job_config=bigquery.QueryJobConfig(use_query_cache=False),
            ).result()
        )
        checks["reservation_override_mode"] = rows[0]["option_value"] if rows else None
    except (GoogleAPIError, RuntimeError, ValueError, KeyError) as exc:
        LOGGER.debug("Override mode diagnostic read skipped: %s", exc)
        checks["reservation_override_mode"] = None

    ok = len(remaining) == 0
    checks["remaining_count"] = len(remaining)
    return {
        "ok": ok,
        "zero_cost": True,
        "remaining": remaining,
        "checks": checks,
    }


def _verify_live_sandbox(
    session: Any,
    client: Any,
    cfg: SandboxConfig,
) -> dict[str, Any]:
    checks: dict[str, Any] = {}
    failures: list[str] = []

    # 1. Governance guardrails: reservation, override mode, Colab template
    res_url = f"{_BQ_RESERVATION_BASE}/projects/{cfg.project_id}/locations/{cfg.region}/reservations/{cfg.reservation_id}"
    st_res, res_obj = _request_json(session, "GET", res_url, expected_statuses=(200, 404))
    res_ok = (
        st_res == 200
        and res_obj.get("edition") == "ENTERPRISE"
        and int(res_obj.get("slotCapacity", 0) or 0) == 0
        and int((res_obj.get("autoscale") or {}).get("maxSlots", 0) or 0) == int(cfg.reservation_max_slots)
    )
    checks["reservation"] = res_ok
    if not res_ok:
        failures.append("reservation")

    opt_rows = list(
        client.query(
            "SELECT option_value "
            f"FROM `{cfg.project_id}.region-{cfg.region}.INFORMATION_SCHEMA.EFFECTIVE_PROJECT_OPTIONS` "
            "WHERE option_name = 'reservation_override_mode'",
            job_config=bigquery.QueryJobConfig(use_query_cache=False),
        ).result()
    )
    override_ok = any(r.get("option_value") == "DENY_OVERRIDE_TO_NONE" for r in opt_rows)
    checks["reservation_override_mode"] = override_ok
    if not override_ok:
        failures.append("reservation_override_mode")

    ai_base = f"https://{cfg.region}-aiplatform.googleapis.com/v1"
    _, tpls = _paginate(
        session,
        f"{ai_base}/projects/{cfg.project_id}/locations/{cfg.region}/notebookRuntimeTemplates",
        "notebookRuntimeTemplates",
    )
    colab_ok = any(
        t.get("displayName") == cfg.colab_template_display_name
        and (t.get("networkSpec") or {}).get("enableInternetAccess") in (None, False)
        for t in tpls
    )
    checks["colab_template"] = colab_ok
    if not colab_ok:
        failures.append("colab_template")

    # 2. Iceberg table check across bronze/silver/gold DDL
    iceberg_tables: list[str] = []
    for ds in (cfg.ds_bronze, cfg.ds_silver, cfg.ds_gold):
        sql = (
            "SELECT table_name, ddl "
            f"FROM `{cfg.project_id}.{ds}.INFORMATION_SCHEMA.TABLES`"
        )
        try:
            for r in client.query(sql, job_config=bigquery.QueryJobConfig(use_query_cache=False)).result():
                ddl = str(r.get("ddl", "")).upper()
                if "ICEBERG" in ddl or (
                    "FILE_FORMAT = 'PARQUET'" in ddl and "TABLE_FORMAT = 'ICEBERG'" in ddl
                ):
                    iceberg_tables.append(f"{ds}.{r.get('table_name')}")
        except (GoogleAPIError, RuntimeError, ValueError, KeyError) as exc:
            LOGGER.debug("Iceberg table check skipped for dataset %s: %s", ds, exc)
    checks["iceberg_tables"] = iceberg_tables
    if not iceberg_tables:
        failures.append("iceberg_table")

    # 3. Knowledge Catalog publish labels across core gold fact tables
    # (dp + dq always required = 6/6; data-documentation included when enabled = 9/9)
    dp_hits = 0
    dq_hits = 0
    doc_hits = 0
    for tbl in ("fct_flight", "fct_baggage", "fct_feedback"):
        st_tbl, tbl_obj = _request_json(
            session,
            "GET",
            f"{_BQ_BASE}/projects/{cfg.project_id}/datasets/{cfg.ds_gold}/tables/{tbl}",
            expected_statuses=(200, 404),
        )
        tbl_labels = (tbl_obj.get("labels") or {}) if st_tbl == 200 else {}
        if "dataplex-dp-published-scan" in tbl_labels:
            dp_hits += 1
        if "dataplex-dq-published-scan" in tbl_labels:
            dq_hits += 1
        if "dataplex-data-documentation-published-scan" in tbl_labels:
            doc_hits += 1

    # Check if any DATA_DOCUMENTATION scan exists for silver/gold (detect regional auto-skip)
    _, scans = _paginate(
        session,
        f"{_DATAPLEX_BASE}/projects/{cfg.project_id}/locations/{cfg.region}/dataScans",
        "dataScans",
    )
    has_doc_scans = any(
        s.get("type") == "DATA_DOCUMENTATION" and _is_sandbox_dataplex_scan(s, cfg)
        for s in scans
    )
    label_hits = dp_hits + dq_hits + doc_hits
    required_hits = 9 if (has_doc_scans or doc_hits > 0) else 6
    checks["knowledge_catalog_labels_count"] = label_hits
    checks["knowledge_catalog_required_count"] = required_hits
    if dp_hits < 3 or dq_hits < 3 or label_hits < required_hits:
        failures.append(f"knowledge_catalog_labels ({label_hits}/{required_hits})")

    # 4. Data Quality planted anomaly check: 28 failed rows for no-missing-load-scan
    dq_ok = False
    try:
        dq_rows = list(
            client.query(
                "SELECT rule_name, rule_passed, rule_rows_evaluated, rule_rows_passed "
                f"FROM `{cfg.project_id}.{cfg.ds_governance}.dq_scan_results` "
                "WHERE rule_name = 'no-missing-load-scan'",
                job_config=bigquery.QueryJobConfig(use_query_cache=False),
            ).result()
        )
        dq_ok = any(
            not bool(r.get("rule_passed"))
            and (int(r.get("rule_rows_evaluated", 0) or 0) - int(r.get("rule_rows_passed", 0) or 0)) == 28
            for r in dq_rows
        )
    except (GoogleAPIError, RuntimeError, ValueError, KeyError) as exc:
        LOGGER.debug("DQ scan results check failed: %s", exc)
        dq_ok = False
    checks["dq_no_missing_load_scan_28_failures"] = dq_ok
    if not dq_ok:
        failures.append("dq_no_missing_load_scan_28_failures")

    # 5. Analytics Hub linked dataset bu_consumer_ops
    consumer_proj = cfg.consumer_project or cfg.project_id
    st_ah_ds, _ = _request_json(
        session,
        "GET",
        f"{_BQ_BASE}/projects/{consumer_proj}/datasets/{urllib.parse.quote(cfg.consumer_linked_dataset, safe='')}",
        expected_statuses=(200, 404),
    )
    linked_ok = st_ah_ds == 200
    checks["consumer_linked_dataset"] = linked_ok
    if not linked_ok:
        failures.append("consumer_linked_dataset")

    return {
        "ok": len(failures) == 0,
        "zero_cost": False,
        "remaining": failures,
        "checks": checks,
    }


def verify_sandbox(
    cfg: SandboxConfig,
    zero_cost: bool = False,
    *,
    http_session: Any | None = None,
    bq_client: Any | None = None,
) -> dict[str, Any]:
    """Verify either active provisioned sandbox state or post-teardown $0.00/hr cleanliness."""
    session = _get_http_session(http_session, quota_project_id=cfg.project_id)
    client = _get_bq_client(cfg, bq_client)
    if zero_cost:
        return _verify_zero_cost(session, client, cfg)
    return _verify_live_sandbox(session, client, cfg)
