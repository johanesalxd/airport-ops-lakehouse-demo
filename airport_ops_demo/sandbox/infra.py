"""Idempotent infrastructure, least-privilege IAM, Dataform, Dataplex, and Hub setup."""

from __future__ import annotations

import json
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

import requests
from google.api_core.client_options import ClientOptions
from google.cloud import bigquery, bigquery_analyticshub_v1
from google.cloud.bigquery_analyticshub_v1 import types as ah_types
from google.cloud.exceptions import GoogleCloudError, NotFound

from airport_ops_demo.sandbox.config import (
    SandboxConfig,
    get_access_token,
    get_active_account,
    parse_gcloud_json,
    run_cmd,
)
from airport_ops_demo.sandbox.dataform_runner import (
    normalize_member,
    run_dataform_pipeline,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
BQ_CONN_API_ROOT = "https://bigqueryconnection.googleapis.com/v1"
BQ_API_ROOT = "https://bigquery.googleapis.com/bigquery/v2"
CRM_API_ROOT = "https://cloudresourcemanager.googleapis.com/v3"

BASE_APIS: tuple[str, ...] = (
    "bigquery.googleapis.com",
    "bigquerystorage.googleapis.com",
    "bigqueryconnection.googleapis.com",
    "bigqueryreservation.googleapis.com",
    "bigquerydatapolicy.googleapis.com",
    "analyticshub.googleapis.com",
    "dataform.googleapis.com",
    "dataplex.googleapis.com",
    "datalineage.googleapis.com",
    "dataproc.googleapis.com",
    "aiplatform.googleapis.com",
    "compute.googleapis.com",
    "storage.googleapis.com",
    "iam.googleapis.com",
    "cloudresourcemanager.googleapis.com",
    "serviceusage.googleapis.com",
    "cloudquotas.googleapis.com",
    "cloudaicompanion.googleapis.com",
)


def _retry_on_iam_propagation(fn: Any, *, attempts: int = 5, delay_s: float = 3.0) -> Any:
    """Retry transient IAM propagation errors shortly after SA creation."""
    last_exc: Exception | None = None
    for idx in range(attempts):
        try:
            return fn()
        except (subprocess.CalledProcessError, RuntimeError) as exc:
            msg = exc.stderr if isinstance(exc, subprocess.CalledProcessError) else str(exc)
            lower = (msg or "").lower()
            transient = (
                "does not exist" in lower
                or "not found" in lower
                or "was not found" in lower
                or "concurrent policy" in lower
                or "aborted" in lower
            )
            if not transient or idx == attempts - 1:
                raise
            last_exc = exc
            time.sleep(delay_s * (idx + 1))
    if last_exc:
        raise last_exc


def _enable_apis(cfg: SandboxConfig) -> list[str]:
    apis = list(BASE_APIS)
    if cfg.with_streaming:
        apis.append("pubsub.googleapis.com")
    if cfg.with_composer:
        apis.append("composer.googleapis.com")
    if cfg.dataform_git_secret:
        apis.append("secretmanager.googleapis.com")

    print(f">> Enabling {len(apis)} required Google Cloud API(s)...")
    run_cmd(["gcloud", "services", "enable", *apis, f"--project={cfg.project_id}"])
    return apis


def _stamp_project_guard_label(cfg: SandboxConfig) -> None:
    print(
        f">> Stamping project guard label {cfg.guard_label_key}={cfg.guard_label_value}..."
    )
    token = get_access_token()
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    proj_url = f"{CRM_API_ROOT}/projects/{cfg.project_id}"
    get_resp = requests.get(proj_url, headers=headers, timeout=30)
    if get_resp.status_code != 200:
        raise RuntimeError(
            f"CRM v3 GET project failed for {cfg.project_id}: "
            f"HTTP {get_resp.status_code} {get_resp.text[:240]}"
        )
    proj_data = get_resp.json()
    labels = dict(proj_data.get("labels") or {})
    if labels.get(cfg.guard_label_key) == cfg.guard_label_value:
        return
    labels[cfg.guard_label_key] = cfg.guard_label_value
    patch_body: dict[str, Any] = {"labels": labels}
    if proj_data.get("etag"):
        patch_body["etag"] = proj_data["etag"]
    patch_resp = requests.patch(
        proj_url,
        headers=headers,
        params={"updateMask": "labels"},
        json=patch_body,
        timeout=30,
    )
    if patch_resp.status_code != 200:
        raise RuntimeError(
            f"CRM v3 PATCH labels failed for {cfg.project_id}: "
            f"HTTP {patch_resp.status_code} {patch_resp.text[:240]}"
        )
    op = patch_resp.json()
    op_name = str(op.get("name") or "")
    if op_name.startswith("operations/") and not op.get("done"):
        deadline = time.monotonic() + 60.0
        while not op.get("done"):
            if time.monotonic() >= deadline:
                raise RuntimeError(
                    f"Timed out waiting for project label LRO {op_name}"
                )
            time.sleep(2.0)
            poll_resp = requests.get(
                f"{CRM_API_ROOT}/{op_name}", headers=headers, timeout=30
            )
            if poll_resp.status_code != 200:
                raise RuntimeError(
                    f"CRM v3 LRO poll failed for {op_name}: "
                    f"HTTP {poll_resp.status_code} {poll_resp.text[:240]}"
                )
            op = poll_resp.json()
    if op.get("error"):
        raise RuntimeError(f"CRM v3 project label update failed: {op['error']}")


def _configure_project_options_and_metadata(cfg: SandboxConfig) -> None:
    bq_client = bigquery.Client(project=cfg.project_id, location=cfg.region)
    statements = [
        (
            "default_query_optimizer_options",
            (
                f"ALTER PROJECT `{cfg.project_id}` SET OPTIONS "
                f"(`region-{cfg.region}.default_query_optimizer_options` = 'adaptive=on')"
            ),
        ),
        (
            "enable_info_schema_storage",
            (
                f"ALTER PROJECT `{cfg.project_id}` SET OPTIONS "
                f"(`region-{cfg.region}.enable_info_schema_storage` = true)"
            ),
        ),
    ]
    for opt_name, sql in statements:
        try:
            bq_client.query(sql, location=cfg.region).result()
            print(f"   - Set regional BigQuery project option: {opt_name}")
        except GoogleCloudError as exc:
            print(
                f"   - Note: BigQuery project option {opt_name} skipped/unsupported "
                f"in {cfg.region}: {exc}"
            )

    print(">> Enabling project-wide Dataproc lineage metadata...")
    run_cmd(
        [
            "gcloud",
            "compute",
            "project-info",
            "add-metadata",
            f"--project={cfg.project_id}",
            "--metadata=DATAPROC_LINEAGE_ENABLED=true",
            "--quiet",
        ]
    )


def _ensure_network(cfg: SandboxConfig) -> None:
    if cfg.custom_network_provided:
        print(
            f">> Using caller-provided network={cfg.network}, subnet={cfg.subnet} "
            "(validating existence)..."
        )
        run_cmd(
            [
                "gcloud",
                "compute",
                "networks",
                "describe",
                cfg.network,
                f"--project={cfg.project_id}",
                "--format=value(name)",
            ]
        )
        sub_res = run_cmd(
            [
                "gcloud",
                "compute",
                "networks",
                "subnets",
                "describe",
                cfg.subnet,
                f"--region={cfg.region}",
                f"--project={cfg.project_id}",
                "--format=json",
            ]
        )
        sub_info = parse_gcloud_json(sub_res.stdout)
        if not sub_info.get("privateIpGoogleAccess", False):
            print(
                f"   ! WARNING: custom subnet {cfg.subnet} has privateIpGoogleAccess=false; "
                "Dataproc/Colab without public IPs require Private Google Access."
            )
        return

    print(
        f">> Ensuring isolated VPC {cfg.network} + Private Google Access subnet "
        f"{cfg.subnet} (NO Cloud NAT)..."
    )
    vpc_check = run_cmd(
        [
            "gcloud",
            "compute",
            "networks",
            "describe",
            cfg.network,
            f"--project={cfg.project_id}",
        ],
        check=False,
    )
    if vpc_check.returncode != 0:
        run_cmd(
            [
                "gcloud",
                "compute",
                "networks",
                "create",
                cfg.network,
                f"--project={cfg.project_id}",
                "--subnet-mode=custom",
                "--quiet",
            ]
        )

    sub_check = run_cmd(
        [
            "gcloud",
            "compute",
            "networks",
            "subnets",
            "describe",
            cfg.subnet,
            f"--region={cfg.region}",
            f"--project={cfg.project_id}",
            "--format=json",
        ],
        check=False,
    )
    if sub_check.returncode != 0:
        run_cmd(
            [
                "gcloud",
                "compute",
                "networks",
                "subnets",
                "create",
                cfg.subnet,
                f"--project={cfg.project_id}",
                f"--region={cfg.region}",
                f"--network={cfg.network}",
                "--range=10.10.0.0/24",
                "--enable-private-ip-google-access",
                "--quiet",
            ]
        )
    else:
        sub_info = parse_gcloud_json(sub_check.stdout)
        if not sub_info.get("privateIpGoogleAccess", False):
            run_cmd(
                [
                    "gcloud",
                    "compute",
                    "networks",
                    "subnets",
                    "update",
                    cfg.subnet,
                    f"--project={cfg.project_id}",
                    f"--region={cfg.region}",
                    "--enable-private-ip-google-access",
                    "--quiet",
                ]
            )

    fw_name = "sandbox-allow-internal"
    fw_check = run_cmd(
        [
            "gcloud",
            "compute",
            "firewall-rules",
            "describe",
            fw_name,
            f"--project={cfg.project_id}",
        ],
        check=False,
    )
    if fw_check.returncode != 0:
        run_cmd(
            [
                "gcloud",
                "compute",
                "firewall-rules",
                "create",
                fw_name,
                f"--project={cfg.project_id}",
                f"--network={cfg.network}",
                "--direction=INGRESS",
                "--action=ALLOW",
                "--rules=tcp:0-65535,udp:0-65535,icmp",
                "--source-ranges=10.10.0.0/24",
                "--quiet",
            ]
        )


def _ensure_bucket(
    cfg: SandboxConfig,
    bucket_name: str,
    *,
    enable_autoclass: bool,
) -> None:
    uri = f"gs://{bucket_name}"
    label_arg = f"{cfg.guard_label_key}={cfg.guard_label_value}"
    desc = run_cmd(
        ["gcloud", "storage", "buckets", "describe", uri, f"--project={cfg.project_id}"],
        check=False,
    )
    if desc.returncode != 0:
        cmd = [
            "gcloud",
            "storage",
            "buckets",
            "create",
            uri,
            f"--project={cfg.project_id}",
            f"--location={cfg.region}",
            "--uniform-bucket-level-access",
            "--public-access-prevention",
            "--soft-delete-duration=0",
            "--quiet",
        ]
        if enable_autoclass:
            cmd.append("--enable-autoclass")
        run_cmd(cmd)
        run_cmd(
            [
                "gcloud",
                "storage",
                "buckets",
                "update",
                uri,
                f"--project={cfg.project_id}",
                f"--update-labels={label_arg}",
                "--quiet",
            ]
        )
        print(f"   - Created bucket {uri} (autoclass={enable_autoclass})")
    else:
        cmd = [
            "gcloud",
            "storage",
            "buckets",
            "update",
            uri,
            f"--project={cfg.project_id}",
            "--uniform-bucket-level-access",
            "--public-access-prevention",
            "--soft-delete-duration=0",
            f"--update-labels={label_arg}",
            "--quiet",
        ]
        run_cmd(cmd)
        print(f"   - Updated bucket {uri}")


def _ensure_datasets(cfg: SandboxConfig) -> None:
    print(f">> Ensuring {len(cfg.all_datasets)} BigQuery datasets in {cfg.region}...")
    bq_client = bigquery.Client(project=cfg.project_id, location=cfg.region)
    scratch_ttl_ms = 7 * 86400 * 1000

    for ds_name in cfg.all_datasets:
        ref = bigquery.DatasetReference(cfg.project_id, ds_name)
        try:
            ds = bq_client.get_dataset(ref)
            labels = dict(ds.labels or {})
            labels[cfg.guard_label_key] = cfg.guard_label_value
            ds.labels = labels
            fields = ["labels"]
            if ds_name == cfg.ds_scratch:
                ds.default_table_expiration_ms = scratch_ttl_ms
                fields.append("default_table_expiration_ms")
            bq_client.update_dataset(ds, fields)
            print(f"   - {ds_name} (updated labels)")
        except NotFound:
            ds = bigquery.Dataset(ref)
            ds.location = cfg.region
            ds.labels = {cfg.guard_label_key: cfg.guard_label_value}
            if ds_name == cfg.ds_scratch:
                ds.default_table_expiration_ms = scratch_ttl_ms
            bq_client.create_dataset(ds)
            print(f"   - {ds_name} (created)")

    # Ensure bronze streaming table schema exists ($0.00 empty table) so Dataform's
    # `silver` stage view (slv_baggage_events_stream_deduped) compiles/deploys cleanly
    # even when Pub/Sub streaming is disabled.
    stream_ddl = f"""
    CREATE TABLE IF NOT EXISTS `{cfg.project_id}.{cfg.ds_bronze}.brz_baggage_events_stream` (
      event_id STRING NOT NULL,
      bag_id STRING NOT NULL,
      flight_id STRING,
      scan_type STRING,
      scan_ts TIMESTAMP,
      terminal_id STRING,
      belt_id STRING,
      status STRING,
      simulator_run_id STRING,
      subscription_name STRING,
      message_id STRING,
      publish_time TIMESTAMP,
      attributes JSON
    )
    PARTITION BY TIMESTAMP_TRUNC(publish_time, HOUR)
    CLUSTER BY bag_id, flight_id, terminal_id
    OPTIONS (
      partition_expiration_days = 3,
      description = 'Streaming bronze baggage scan events written by Pub/Sub BigQuery subscription.'
    )
    """
    bq_client.query(stream_ddl, location=cfg.region).result()


def _ensure_streaming_resources(cfg: SandboxConfig) -> None:
    if not cfg.with_streaming:
        return
    print(">> Provisioning opt-in Pub/Sub streaming baggage resources...")
    schema_name = "baggage-scan-event"
    topic_name = "baggage-events"
    dlq_topic = "baggage-events-dlq"
    sub_name = "baggage-events-bq-sub"
    schema_file = REPO_ROOT / "schemas" / "baggage_scan_event.avsc"
    label_arg = f"{cfg.guard_label_key}={cfg.guard_label_value}"

    if run_cmd(
        ["gcloud", "pubsub", "schemas", "describe", schema_name, f"--project={cfg.project_id}"],
        check=False,
    ).returncode != 0:
        run_cmd(
            [
                "gcloud",
                "pubsub",
                "schemas",
                "create",
                schema_name,
                f"--project={cfg.project_id}",
                "--type=avro",
                f"--definition-file={schema_file}",
            ]
        )

    if run_cmd(
        ["gcloud", "pubsub", "topics", "describe", topic_name, f"--project={cfg.project_id}"],
        check=False,
    ).returncode != 0:
        run_cmd(
            [
                "gcloud",
                "pubsub",
                "topics",
                "create",
                topic_name,
                f"--project={cfg.project_id}",
                f"--schema={schema_name}",
                "--message-encoding=json",
                f"--labels={label_arg}",
            ]
        )

    if run_cmd(
        ["gcloud", "pubsub", "topics", "describe", dlq_topic, f"--project={cfg.project_id}"],
        check=False,
    ).returncode != 0:
        run_cmd(
            [
                "gcloud",
                "pubsub",
                "topics",
                "create",
                dlq_topic,
                f"--project={cfg.project_id}",
                f"--labels={label_arg}",
            ]
        )

    pubsub_agent = f"serviceAccount:service-{cfg.project_number}@gcp-sa-pubsub.iam.gserviceaccount.com"
    _ensure_dataset_iam_member(
        cfg.project_id, cfg.ds_bronze, pubsub_agent, "roles/bigquery.dataEditor"
    )
    _ensure_dataset_iam_member(
        cfg.project_id, cfg.ds_bronze, pubsub_agent, "roles/bigquery.metadataViewer"
    )
    for role in ("roles/pubsub.publisher", "roles/pubsub.subscriber"):
        _ensure_project_iam_member(cfg.project_id, pubsub_agent, role)

    if run_cmd(
        ["gcloud", "pubsub", "subscriptions", "describe", sub_name, f"--project={cfg.project_id}"],
        check=False,
    ).returncode != 0:
        run_cmd(
            [
                "gcloud",
                "pubsub",
                "subscriptions",
                "create",
                sub_name,
                f"--project={cfg.project_id}",
                f"--topic={topic_name}",
                f"--bigquery-table={cfg.project_id}:{cfg.ds_bronze}.brz_baggage_events_stream",
                "--use-topic-schema",
                "--write-metadata",
                f"--dead-letter-topic={dlq_topic}",
                "--max-delivery-attempts=5",
                "--expiration-period=never",
                f"--labels={label_arg}",
            ]
        )


def _ensure_bq_connection(cfg: SandboxConfig, conn_id: str, conn_type: str) -> str:
    """Create a BigQuery connection via Connection v1 REST and return its serviceAccountId."""
    token = get_access_token()
    headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
    parent = f"projects/{cfg.project_id}/locations/{cfg.region}"
    conn_name = f"{parent}/connections/{conn_id}"
    prop_key = "spark" if conn_type == "SPARK" else "cloudResource"

    resp = requests.get(f"{BQ_CONN_API_ROOT}/{conn_name}", headers=headers, timeout=30)
    if resp.status_code == 404:
        create_resp = requests.post(
            f"{BQ_CONN_API_ROOT}/{parent}/connections",
            headers=headers,
            params={"connectionId": conn_id},
            json={"friendlyName": conn_id, prop_key: {}},
            timeout=30,
        )
        if create_resp.status_code not in (200, 409):
            raise RuntimeError(
                f"Failed to create BigQuery {conn_type} connection {conn_id}: "
                f"HTTP {create_resp.status_code} {create_resp.text[:240]}"
            )
        resp = requests.get(f"{BQ_CONN_API_ROOT}/{conn_name}", headers=headers, timeout=30)

    if resp.status_code != 200:
        raise RuntimeError(
            f"Failed to describe BigQuery connection {conn_name}: "
            f"HTTP {resp.status_code} {resp.text[:240]}"
        )
    data = resp.json()
    sa_id = (data.get(prop_key) or {}).get("serviceAccountId", "")
    if not sa_id:
        raise RuntimeError(
            f"Connection {conn_name} returned empty {prop_key}.serviceAccountId: {data}"
        )
    print(f"   - {conn_id} ({conn_type}) -> {sa_id}")
    return sa_id


def _ensure_service_identities(cfg: SandboxConfig) -> None:
    print(">> Ensuring Dataform and Dataplex service agents exist...")
    for svc in ("dataform.googleapis.com", "dataplex.googleapis.com"):
        run_cmd(
            [
                "gcloud",
                "beta",
                "services",
                "identity",
                "create",
                f"--service={svc}",
                f"--project={cfg.project_id}",
                "--quiet",
            ]
        )


def _ensure_service_account(cfg: SandboxConfig, sa_name: str, display_name: str) -> str:
    email = f"{sa_name}@{cfg.project_id}.iam.gserviceaccount.com"
    check = run_cmd(
        [
            "gcloud",
            "iam",
            "service-accounts",
            "describe",
            email,
            f"--project={cfg.project_id}",
        ],
        check=False,
    )
    if check.returncode != 0:
        run_cmd(
            [
                "gcloud",
                "iam",
                "service-accounts",
                "create",
                sa_name,
                f"--project={cfg.project_id}",
                f"--display-name={display_name}",
                "--quiet",
            ]
        )
        print(f"   - Created SA {email}")
    else:
        print(f"   - SA {email} (exists)")
    return email


def _ensure_project_iam_member(project_id: str, member: str, role: str) -> None:
    _retry_on_iam_propagation(
        lambda: run_cmd(
            [
                "gcloud",
                "projects",
                "add-iam-policy-binding",
                project_id,
                f"--member={member}",
                f"--role={role}",
                "--condition=None",
                "--quiet",
            ]
        )
    )


def _ensure_sa_iam_member(
    project_id: str, sa_email: str, member: str, role: str
) -> None:
    _retry_on_iam_propagation(
        lambda: run_cmd(
            [
                "gcloud",
                "iam",
                "service-accounts",
                "add-iam-policy-binding",
                sa_email,
                f"--project={project_id}",
                f"--member={member}",
                f"--role={role}",
                "--condition=None",
                "--quiet",
            ]
        )
    )


def _ensure_bucket_iam_member(
    project_id: str, bucket_name: str, member: str, role: str
) -> None:
    _retry_on_iam_propagation(
        lambda: run_cmd(
            [
                "gcloud",
                "storage",
                "buckets",
                "add-iam-policy-binding",
                f"gs://{bucket_name}",
                f"--project={project_id}",
                f"--member={member}",
                f"--role={role}",
                "--quiet",
            ]
        )
    )


def _ensure_connection_iam_member(
    cfg: SandboxConfig, conn_id: str, member: str, role: str
) -> None:
    """Grant an IAM role on a single BigQuery Connection resource via v1 REST."""
    conn_name = f"projects/{cfg.project_id}/locations/{cfg.region}/connections/{conn_id}"

    def _apply() -> None:
        token = get_access_token()
        headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
        get_resp = requests.post(
            f"{BQ_CONN_API_ROOT}/{conn_name}:getIamPolicy",
            headers=headers,
            json={"options": {"requestedPolicyVersion": 3}},
            timeout=30,
        )
        if get_resp.status_code != 200:
            raise RuntimeError(
                f"Connection getIamPolicy failed for {conn_name}: "
                f"HTTP {get_resp.status_code} {get_resp.text[:200]}"
            )
        policy = get_resp.json()
        bindings = list(policy.get("bindings", []))
        target_binding = next(
            (b for b in bindings if b.get("role") == role and not b.get("condition")),
            None,
        )
        if target_binding is None:
            bindings.append({"role": role, "members": [member]})
        elif member in target_binding.get("members", []):
            return
        else:
            target_binding["members"] = [*target_binding.get("members", []), member]

        policy["bindings"] = bindings
        policy["version"] = 3
        set_resp = requests.post(
            f"{BQ_CONN_API_ROOT}/{conn_name}:setIamPolicy",
            headers=headers,
            json={"policy": policy},
            timeout=30,
        )
        if set_resp.status_code != 200:
            raise RuntimeError(
                f"Connection setIamPolicy failed for {conn_name}: "
                f"HTTP {set_resp.status_code} {set_resp.text[:200]}"
            )

    _retry_on_iam_propagation(_apply)


_BQ_DATASET_ROLE_ALIASES = {
    "roles/bigquery.dataViewer": "READER",
    "roles/bigquery.dataEditor": "WRITER",
    "roles/bigquery.dataOwner": "OWNER",
}


def canonical_dataset_role(role: str | None) -> str:
    """Normalize BigQuery dataset IAM role aliases (`roles/bigquery.data*` <-> legacy)."""
    if not role:
        return ""
    return _BQ_DATASET_ROLE_ALIASES.get(role, role)


def dataset_access_entry_matches(
    item: dict[str, Any],
    *,
    entry_key: str,
    entry_val: str,
    role: str,
) -> bool:
    """Return True when an unconditional BigQuery dataset ACL entry matches member + role."""
    if item.get("condition"):
        return False
    if canonical_dataset_role(item.get("role")) != canonical_dataset_role(role):
        return False
    return str(item.get(entry_key, "")).lower() == entry_val.lower()


def _ensure_dataset_iam_member(
    project_id: str,
    dataset_id: str,
    member: str,
    role: str,
) -> None:
    """Idempotently add an unconditional dataset access entry preserving v3 conditions."""
    norm = normalize_member(member)
    if norm.startswith("group:"):
        entry_key = "groupByEmail"
        entry_val = norm.split(":", 1)[1]
    elif norm.startswith(("user:", "serviceAccount:")):
        entry_key = "userByEmail"
        entry_val = norm.split(":", 1)[1]
    else:
        entry_key = "iamMember"
        entry_val = norm

    def _apply() -> None:
        token = get_access_token()
        headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
        url = f"{BQ_API_ROOT}/projects/{project_id}/datasets/{dataset_id}"
        get_resp = requests.get(
            url, headers=headers, params={"accessPolicyVersion": "3"}, timeout=30
        )
        if get_resp.status_code != 200:
            raise RuntimeError(
                f"Dataset GET failed for {project_id}.{dataset_id}: "
                f"HTTP {get_resp.status_code} {get_resp.text[:200]}"
            )
        ds_json = get_resp.json()
        access = list(ds_json.get("access", []))
        already = any(
            dataset_access_entry_matches(
                item, entry_key=entry_key, entry_val=entry_val, role=role
            )
            for item in access
        )
        if already:
            return
        access.append({entry_key: entry_val, "role": role})
        patch_resp = requests.patch(
            url,
            headers=headers,
            params={"accessPolicyVersion": "3"},
            json={"access": access},
            timeout=30,
        )
        if patch_resp.status_code != 200:
            raise RuntimeError(
                f"Dataset PATCH failed for {project_id}.{dataset_id}: "
                f"HTTP {patch_resp.status_code} {patch_resp.text[:200]}"
            )

    _retry_on_iam_propagation(_apply)


def _configure_least_privilege_iam(
    cfg: SandboxConfig,
    *,
    spark_conn_sa: str,
    gemini_conn_sa: str,
    biglake_conn_sa: str,
) -> None:
    print(">> Configuring dedicated least-privilege SAs & scoped IAM bindings...")
    dataform_sa = _ensure_service_account(
        cfg, cfg.dataform_sa_name, "Airport Demo Dataform execution SA"
    )
    spark_runner_sa = _ensure_service_account(
        cfg, cfg.spark_runner_sa_name, "Airport Demo Spark Connect / Colab runner SA"
    )

    dataform_agent = (
        f"serviceAccount:service-{cfg.project_number}@gcp-sa-dataform.iam.gserviceaccount.com"
    )
    dataplex_agent = (
        f"serviceAccount:service-{cfg.project_number}@gcp-sa-dataplex.iam.gserviceaccount.com"
    )

    # Dataform service agent impersonation on dedicated Dataform execution SA.
    for role in ("roles/iam.serviceAccountTokenCreator", "roles/iam.serviceAccountUser"):
        _ensure_sa_iam_member(cfg.project_id, dataform_sa, dataform_agent, role)

    # DATAFORM_SA: least privilege across project, managed datasets, connections, and buckets.
    dataform_member = f"serviceAccount:{dataform_sa}"
    for role in ("roles/bigquery.jobUser", "roles/bigquerydatapolicy.admin"):
        _ensure_project_iam_member(cfg.project_id, dataform_member, role)

    owner_datasets = {cfg.ds_governance, cfg.ds_bronze}
    for ds_name in cfg.all_datasets:
        ds_role = "roles/bigquery.dataOwner" if ds_name in owner_datasets else "roles/bigquery.dataEditor"
        _ensure_dataset_iam_member(cfg.project_id, ds_name, dataform_member, ds_role)

    # Scoped per-connection connectionAdmin grants bigquery.connections.delegate for
    # `CREATE PROCEDURE / EXTERNAL TABLE / TABLE ... WITH CONNECTION` without project-wide scope.
    for conn_id in (cfg.spark_connection, cfg.gemini_connection, cfg.biglake_connection):
        _ensure_connection_iam_member(
            cfg, conn_id, dataform_member, "roles/bigquery.connectionAdmin"
        )

    _ensure_bucket_iam_member(
        cfg.project_id, cfg.raw_bucket, dataform_member, "roles/storage.objectViewer"
    )
    _ensure_bucket_iam_member(
        cfg.project_id, cfg.iceberg_bucket, dataform_member, "roles/storage.objectUser"
    )

    # SPARK_CONN_SA
    spark_conn_member = f"serviceAccount:{spark_conn_sa}"
    _ensure_bucket_iam_member(
        cfg.project_id, cfg.raw_bucket, spark_conn_member, "roles/storage.objectUser"
    )
    for ds_name in (cfg.ds_bronze, cfg.ds_silver, cfg.ds_control, cfg.ds_scratch):
        _ensure_dataset_iam_member(
            cfg.project_id, ds_name, spark_conn_member, "roles/bigquery.dataEditor"
        )
    for role in (
        "roles/bigquery.jobUser",
        "roles/dataproc.worker",
        "roles/datalineage.producer",
    ):
        _ensure_project_iam_member(cfg.project_id, spark_conn_member, role)

    # GEMINI_CONN_SA
    _ensure_project_iam_member(
        cfg.project_id, f"serviceAccount:{gemini_conn_sa}", "roles/aiplatform.user"
    )

    # BIGLAKE_CONN_SA
    biglake_member = f"serviceAccount:{biglake_conn_sa}"
    _ensure_bucket_iam_member(
        cfg.project_id, cfg.raw_bucket, biglake_member, "roles/storage.objectViewer"
    )
    _ensure_bucket_iam_member(
        cfg.project_id, cfg.iceberg_bucket, biglake_member, "roles/storage.objectUser"
    )
    _ensure_bucket_iam_member(
        cfg.project_id, cfg.iceberg_bucket, biglake_member, "roles/storage.legacyBucketReader"
    )

    # sa-spark-sandbox-runner
    runner_member = f"serviceAccount:{spark_runner_sa}"
    for role in (
        "roles/dataproc.worker",
        "roles/bigquery.readSessionUser",
        "roles/bigquery.jobUser",
        "roles/datalineage.producer",
    ):
        _ensure_project_iam_member(cfg.project_id, runner_member, role)
    _ensure_dataset_iam_member(
        cfg.project_id, cfg.ds_gold, runner_member, "roles/bigquery.dataViewer"
    )
    _ensure_dataset_iam_member(
        cfg.project_id, cfg.ds_scratch, runner_member, "roles/bigquery.dataEditor"
    )
    _ensure_bucket_iam_member(
        cfg.project_id, cfg.raw_bucket, runner_member, "roles/storage.objectUser"
    )

    # Dataplex service agent
    for ds_name in (cfg.ds_silver, cfg.ds_gold, cfg.ds_semantic):
        _ensure_dataset_iam_member(
            cfg.project_id, ds_name, dataplex_agent, "roles/bigquery.dataViewer"
        )
    _ensure_dataset_iam_member(
        cfg.project_id, cfg.ds_governance, dataplex_agent, "roles/bigquery.dataEditor"
    )


def _generate_and_upload_raw_data(cfg: SandboxConfig, *, days: int, seed: int) -> None:
    print(f">> Generating {days} day(s) of synthetic data (seed={seed})...")
    with tempfile.TemporaryDirectory(prefix="airport-raw-") as tmp_dir:
        run_cmd(
            [
                sys.executable,
                str(REPO_ROOT / "scripts" / "generate_demo_data.py"),
                "--out-dir",
                tmp_dir,
                "--days",
                str(days),
                "--seed",
                str(seed),
            ]
        )
        run_cmd(
            ["gcloud", "storage", "rm", "-r", f"gs://{cfg.raw_bucket}/raw"],
            check=False,
        )
        print(f">> Uploading synthetic data to gs://{cfg.raw_bucket}/raw/...")
        run_cmd(
            [
                "gcloud",
                "storage",
                "rsync",
                "-r",
                tmp_dir,
                f"gs://{cfg.raw_bucket}/raw",
            ]
        )


def _run_dataplex_insights_and_quality(cfg: SandboxConfig) -> None:
    script_env = {
        "PROJECT_ID": cfg.project_id,
        "REGION": cfg.region,
        "DS_SILVER": cfg.ds_silver,
        "DS_GOLD": cfg.ds_gold,
        "DS_SEMANTIC": cfg.ds_semantic,
        "DS_GOVERNANCE": cfg.ds_governance,
        "GUARD_LABEL_KEY": cfg.guard_label_key,
        "GUARD_LABEL_VALUE": cfg.guard_label_value,
    }
    print(">> Running Dataplex Profile & Documentation scans (after Dataform)...")
    run_cmd(
        [
            sys.executable,
            str(REPO_ROOT / "scripts" / "generate_data_insights.py"),
            "--dataset-insights",
        ],
        env=script_env,
    )
    print(">> Running Dataplex Auto Data Quality scans...")
    run_cmd(
        [sys.executable, str(REPO_ROOT / "scripts" / "generate_data_quality.py")],
        env=script_env,
    )


def _setup_analytics_hub_showcase(cfg: SandboxConfig) -> dict[str, str]:
    print(">> Configuring same-project Analytics Hub exchange, listing, and subscriber...")
    active_user = get_active_account()
    contact = active_user if "@" in active_user else f"admin@{cfg.project_id}.iam.gserviceaccount.com"

    # Authorize airport_share to read gold/semantic via ?accessPolicyVersion=3-safe PATCH.
    for source_ds in (cfg.ds_gold, cfg.ds_semantic):
        token = get_access_token()
        headers = {"Authorization": f"Bearer {token}", "Content-Type": "application/json"}
        url = f"{BQ_API_ROOT}/projects/{cfg.project_id}/datasets/{source_ds}"
        get_resp = requests.get(
            url, headers=headers, params={"accessPolicyVersion": "3"}, timeout=30
        )
        if get_resp.status_code != 200:
            raise RuntimeError(
                f"Dataset GET failed for {cfg.project_id}.{source_ds}: "
                f"HTTP {get_resp.status_code} {get_resp.text[:200]}"
            )
        ds_json = get_resp.json()
        access = list(ds_json.get("access", []))
        already = any(
            (item.get("dataset") or {}).get("dataset", {}).get("datasetId") == cfg.ds_share
            for item in access
        )
        if not already:
            access.append(
                {
                    "dataset": {
                        "dataset": {
                            "projectId": cfg.project_id,
                            "datasetId": cfg.ds_share,
                        },
                        "targetTypes": ["VIEWS"],
                    }
                }
            )
            patch_resp = requests.patch(
                url,
                headers=headers,
                params={"accessPolicyVersion": "3"},
                json={"access": access},
                timeout=30,
            )
            if patch_resp.status_code != 200:
                raise RuntimeError(
                    f"Failed to authorize {cfg.ds_share} on {source_ds}: "
                    f"HTTP {patch_resp.status_code} {patch_resp.text[:200]}"
                )

    ah_client = bigquery_analyticshub_v1.AnalyticsHubServiceClient(
        client_options=ClientOptions(quota_project_id=cfg.project_id)
    )
    parent = f"projects/{cfg.project_id}/locations/{cfg.region}"
    exchange_name = f"{parent}/dataExchanges/{cfg.analytics_hub_exchange}"
    try:
        created_ex = ah_client.create_data_exchange(
            request=ah_types.CreateDataExchangeRequest(
                parent=parent,
                data_exchange_id=cfg.analytics_hub_exchange,
                data_exchange=ah_types.DataExchange(
                    display_name="Partner Data Exchange",
                    description="Private data exchange for curated airport operations share views.",
                    primary_contact=contact,
                ),
            )
        )
        exchange_name = created_ex.name
    except GoogleCloudError as exc:
        if "already exists" not in str(exc).lower():
            raise

    listing_name = f"{exchange_name}/listings/{cfg.analytics_hub_listing}"
    try:
        created_ls = ah_client.create_listing(
            request=ah_types.CreateListingRequest(
                parent=exchange_name,
                listing_id=cfg.analytics_hub_listing,
                listing=ah_types.Listing(
                    display_name="Airport Operations - Curated Share",
                    description=f"Curated views from {cfg.ds_share}.",
                    primary_contact=contact,
                    bigquery_dataset=ah_types.Listing.BigQueryDatasetSource(
                        dataset=f"projects/{cfg.project_id}/datasets/{cfg.ds_share}"
                    ),
                ),
            )
        )
        listing_name = created_ls.name
    except GoogleCloudError as exc:
        if "already exists" not in str(exc).lower():
            raise

    # Subscribe consumer linked dataset in cfg.consumer_project.
    try:
        ah_client.subscribe_listing(
            request=ah_types.SubscribeListingRequest(
                name=listing_name,
                destination_dataset=ah_types.DestinationDataset(
                    dataset_reference=ah_types.DestinationDatasetReference(
                        project_id=cfg.consumer_project,
                        dataset_id=cfg.consumer_linked_dataset,
                    ),
                    location=cfg.region,
                    labels={cfg.guard_label_key: cfg.guard_label_value},
                ),
            )
        )
    except GoogleCloudError as exc:
        if "already exists" not in str(exc).lower():
            raise

    bq_consumer = bigquery.Client(project=cfg.consumer_project, location=cfg.region)
    rows = list(
        bq_consumer.query(
            f"SELECT COUNT(*) AS row_count "
            f"FROM `{cfg.consumer_project}.{cfg.consumer_linked_dataset}.shr_airport_operations_daily`"
        ).result()
    )
    print(
        f"   - Linked dataset {cfg.consumer_project}:{cfg.consumer_linked_dataset} "
        f"queryable (rows={rows[0]['row_count'] if rows else 0})"
    )
    return {
        "exchange": exchange_name,
        "listing": listing_name,
        "linked_dataset": f"{cfg.consumer_project}:{cfg.consumer_linked_dataset}",
    }


def _configure_composer_if_enabled(cfg: SandboxConfig) -> None:
    if not cfg.with_composer:
        return
    print(f">> Configuring opt-in Cloud Composer environment {cfg.composer_env}...")
    desc_res = run_cmd(
        [
            "gcloud",
            "composer",
            "environments",
            "describe",
            cfg.composer_env,
            f"--location={cfg.region}",
            f"--project={cfg.project_id}",
            "--format=json",
        ]
    )
    info = parse_gcloud_json(desc_res.stdout)
    cfg_node = info.get("config", {})
    composer_sa = cfg_node.get("nodeConfig", {}).get("serviceAccount", "")
    dag_prefix = cfg_node.get("dagGcsPrefix", "")
    if not composer_sa or not dag_prefix:
        raise RuntimeError(
            f"Could not read serviceAccount/dagGcsPrefix for Composer env {cfg.composer_env}."
        )

    _ensure_project_iam_member(
        cfg.project_id, f"serviceAccount:{composer_sa}", "roles/dataform.admin"
    )
    _ensure_sa_iam_member(
        cfg.project_id,
        cfg.dataform_sa_email,
        f"serviceAccount:{composer_sa}",
        "roles/iam.serviceAccountUser",
    )

    caller = normalize_member(get_active_account())
    variables = {
        "airport_ops_project_id": cfg.project_id,
        "airport_ops_region": cfg.region,
        "airport_ops_dataform_repository_id": cfg.dataform_repo_id,
        "airport_ops_dataform_workspace_id": (
            "" if cfg.dataform_git_secret else cfg.dataform_workspace_id
        ),
        "airport_ops_dataform_git_commitish": (
            cfg.dataform_git_branch if cfg.dataform_git_secret else ""
        ),
        "airport_ops_raw_bucket": cfg.raw_bucket,
        "airport_ops_iceberg_bucket": cfg.iceberg_bucket,
        "airport_ops_spark_connection": f"{cfg.region}.{cfg.spark_connection}",
        "airport_ops_gemini_connection": f"{cfg.region}.{cfg.gemini_connection}",
        "airport_ops_biglake_connection": f"{cfg.region}.{cfg.biglake_connection}",
        "airport_ops_bronze_dataset": cfg.ds_bronze,
        "airport_ops_silver_dataset": cfg.ds_silver,
        "airport_ops_gold_dataset": cfg.ds_gold,
        "airport_ops_semantic_dataset": cfg.ds_semantic,
        "airport_ops_ai_dataset": cfg.ds_ai,
        "airport_ops_control_dataset": cfg.ds_control,
        "airport_ops_assertions_dataset": cfg.ds_assertions,
        "airport_ops_governance_dataset": cfg.ds_governance,
        "airport_ops_share_dataset": cfg.ds_share,
        "airport_ops_admin_members": cfg.admin_members or caller,
        "airport_ops_sales_members": cfg.sales_members or caller,
        "airport_ops_pubsub_baggage_topic": "baggage-events",
    }
    for key, value in variables.items():
        run_cmd(
            [
                "gcloud",
                "composer",
                "environments",
                "run",
                cfg.composer_env,
                f"--location={cfg.region}",
                f"--project={cfg.project_id}",
                "variables",
                "set",
                "--",
                key,
                value,
            ]
        )

    # Upload DAG files via a clean temp staging copy (omitting __pycache__).
    with tempfile.TemporaryDirectory(prefix="airport-dags-") as tmp_dir:
        tmp = Path(tmp_dir)
        for dag_name in (
            "airport_ops_lakehouse_dag.py",
            "airport_ops_baggage_stream_dag.py",
        ):
            src = REPO_ROOT / "composer" / "dags" / dag_name
            run_cmd(["gcloud", "storage", "cp", str(src), f"{dag_prefix}/"])

        for pkg_src, pkg_name in (
            (REPO_ROOT / "composer" / "dags" / "airport_ops_lib", "airport_ops_lib"),
            (REPO_ROOT / "airport_ops_demo", "airport_ops_demo"),
        ):
            dst = tmp / pkg_name
            shutil.copytree(
                pkg_src,
                dst,
                ignore=shutil.ignore_patterns("__pycache__", "*.pyc"),
            )
            run_cmd(["gcloud", "storage", "cp", "-r", str(dst), f"{dag_prefix}/"])


def provision_sandbox(
    cfg: SandboxConfig,
    *,
    days: int = 3,
    seed: int = 42,
    skip_governance: bool = False,
    skip_insights: bool = False,
    skip_dataform: bool = False,
) -> dict[str, Any]:
    """End-to-end idempotent turnkey provisioning (`sandbox_cli up`)."""
    summary: dict[str, Any] = {
        "project_id": cfg.project_id,
        "project_number": cfg.project_number,
        "region": cfg.region,
    }

    summary["apis"] = _enable_apis(cfg)
    _stamp_project_guard_label(cfg)
    _configure_project_options_and_metadata(cfg)
    _ensure_network(cfg)

    print(">> Ensuring GCS buckets...")
    _ensure_bucket(cfg, cfg.raw_bucket, enable_autoclass=False)
    _ensure_bucket(cfg, cfg.iceberg_bucket, enable_autoclass=True)

    _ensure_datasets(cfg)
    _ensure_streaming_resources(cfg)

    print(">> Ensuring BigQuery connections...")
    spark_conn_sa = _ensure_bq_connection(cfg, cfg.spark_connection, "SPARK")
    gemini_conn_sa = _ensure_bq_connection(cfg, cfg.gemini_connection, "CLOUD_RESOURCE")
    biglake_conn_sa = _ensure_bq_connection(cfg, cfg.biglake_connection, "CLOUD_RESOURCE")
    summary["connections"] = {
        cfg.spark_connection: spark_conn_sa,
        cfg.gemini_connection: gemini_conn_sa,
        cfg.biglake_connection: biglake_conn_sa,
    }

    _ensure_service_identities(cfg)
    _configure_least_privilege_iam(
        cfg,
        spark_conn_sa=spark_conn_sa,
        gemini_conn_sa=gemini_conn_sa,
        biglake_conn_sa=biglake_conn_sa,
    )

    _generate_and_upload_raw_data(cfg, days=days, seed=seed)

    if not skip_dataform:
        summary["dataform"] = run_dataform_pipeline(cfg)
    else:
        summary["dataform"] = {"skipped": True}

    if not skip_insights and not skip_dataform:
        _run_dataplex_insights_and_quality(cfg)
        summary["dataplex"] = {"executed": True}
    else:
        summary["dataplex"] = {"skipped": True}

    if not skip_dataform:
        summary["analytics_hub"] = _setup_analytics_hub_showcase(cfg)

    _configure_composer_if_enabled(cfg)

    if not skip_governance:
        from airport_ops_demo.sandbox import governance

        print(">> Applying governance and cost guardrails...")
        summary["governance"] = governance.setup_governance_guardrails(cfg)
    else:
        summary["governance"] = {"skipped": True}

    print(
        json.dumps(
            {
                "status": "READY",
                "project_id": cfg.project_id,
                "region": cfg.region,
                "raw_bucket": cfg.raw_bucket,
                "iceberg_bucket": cfg.iceberg_bucket,
                "network": cfg.network,
                "subnet": cfg.subnet,
            },
            indent=2,
        )
    )
    return summary
