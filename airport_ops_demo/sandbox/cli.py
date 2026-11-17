"""Unified CLI for the turnkey Airport Ops Lakehouse Sandbox."""

from __future__ import annotations

import argparse
import dataclasses
import json
import os
import subprocess
import sys
import urllib.parse
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from airport_ops_demo.sandbox.config import SandboxConfig, create_authorized_session, load_config
from airport_ops_demo.sandbox.infra import provision_sandbox
from airport_ops_demo.sandbox.preflight import run_preflight

DEMO_TARGETS = (
    "all",
    "w3-probe",
    "billing-boundary",
    "spark-connect",
    "slot-attribution",
    "storage-compression",
)


def _repo_root() -> Path:
    return Path(__file__).resolve().parents[2]


def _print_output(payload: Any, *, as_json: bool) -> None:
    if as_json:
        print(json.dumps(payload, indent=2, default=str))
        return
    if isinstance(payload, dict):
        for key, value in payload.items():
            if isinstance(value, (dict, list)):
                print(f"{key}: {json.dumps(value, default=str)}")
            else:
                print(f"{key}: {value}")
        return
    if isinstance(payload, list):
        for item in payload:
            print(json.dumps(item, default=str) if isinstance(item, dict) else str(item))
        return
    print(str(payload))


def _demo_env(cfg: SandboxConfig) -> dict[str, str]:
    env = dict(os.environ)
    env.update(
        {
            "PROJECT_ID": cfg.project_id,
            "PROJECT_NUMBER": cfg.project_number,
            "REGION": cfg.region,
            "NETWORK": cfg.network,
            "SUBNET": cfg.subnet,
            "RAW_BUCKET": cfg.raw_bucket,
            "ICEBERG_BUCKET": cfg.iceberg_bucket,
            "SPARK_CONNECTION": cfg.spark_connection,
            "GEMINI_CONNECTION": cfg.gemini_connection,
            "BIGLAKE_CONNECTION": cfg.biglake_connection,
            "DATAFORM_SA_EMAIL": cfg.dataform_sa_email,
            "SPARK_RUNNER_SA_EMAIL": cfg.spark_runner_sa_email,
            "RESERVATION_ID": cfg.reservation_id,
            "DS_BRONZE": cfg.ds_bronze,
            "DS_SILVER": cfg.ds_silver,
            "DS_GOLD": cfg.ds_gold,
            "DS_SEMANTIC": cfg.ds_semantic,
            "DS_SHARE": cfg.ds_share,
            "DS_AI": cfg.ds_ai,
            "DS_CONTROL": cfg.ds_control,
            "DS_ASSERTIONS": cfg.ds_assertions,
            "DS_GOVERNANCE": cfg.ds_governance,
            "DS_SCRATCH": cfg.ds_scratch,
            "CONSUMER_PROJECT": cfg.consumer_project,
            "CONSUMER_LINKED_DATASET": cfg.consumer_linked_dataset,
            "GUARD_LABEL_KEY": cfg.guard_label_key,
            "GUARD_LABEL_VALUE": cfg.guard_label_value,
        }
    )
    repo_str = str(_repo_root())
    existing_pp = env.get("PYTHONPATH", "")
    env["PYTHONPATH"] = f"{repo_str}{os.pathsep}{existing_pp}" if existing_pp else repo_str
    return env


def _sql_placeholders(cfg: SandboxConfig) -> dict[str, str]:
    return {
        "PROJECT_ID": cfg.project_id,
        "PROJECT_NUMBER": cfg.project_number,
        "REGION": cfg.region,
        "RESERVATION_ID": cfg.reservation_id,
        "DS_BRONZE": cfg.ds_bronze,
        "DS_SILVER": cfg.ds_silver,
        "DS_GOLD": cfg.ds_gold,
        "DS_SEMANTIC": cfg.ds_semantic,
        "DS_SHARE": cfg.ds_share,
        "DS_AI": cfg.ds_ai,
        "DS_CONTROL": cfg.ds_control,
        "DS_ASSERTIONS": cfg.ds_assertions,
        "DS_GOVERNANCE": cfg.ds_governance,
        "DS_SCRATCH": cfg.ds_scratch,
        "CONSUMER_PROJECT": cfg.consumer_project,
        "CONSUMER_LINKED_DATASET": cfg.consumer_linked_dataset,
        "RAW_BUCKET": cfg.raw_bucket,
        "ICEBERG_BUCKET": cfg.iceberg_bucket,
    }


def render_sql_template(sql_text: str, cfg: SandboxConfig) -> str:
    """Substitute known ${VAR} placeholders in demo SQL files."""
    rendered = sql_text
    for key, value in _sql_placeholders(cfg).items():
        rendered = rendered.replace(f"${{{key}}}", value)
    return rendered


def _run_python_demo(script_rel_path: str, cfg: SandboxConfig) -> dict[str, Any]:
    script_path = _repo_root() / script_rel_path
    if not script_path.exists():
        return {"ok": False, "script": str(script_path), "error": "Demo script not found"}
    proc = subprocess.run(
        [sys.executable, str(script_path), "--project", cfg.project_id, "--region", cfg.region],
        cwd=str(_repo_root()),
        env=_demo_env(cfg),
        text=True,
        capture_output=True,
        check=False,
    )
    if proc.stdout:
        print(proc.stdout, end="" if proc.stdout.endswith("\n") else "\n")
    if proc.stderr:
        print(proc.stderr, file=sys.stderr, end="" if proc.stderr.endswith("\n") else "\n")
    return {
        "ok": proc.returncode == 0,
        "returncode": proc.returncode,
        "script": str(script_path),
    }


def _run_sql_demo(sql_rel_path: str, cfg: SandboxConfig) -> dict[str, Any]:
    from google.cloud import bigquery

    sql_path = _repo_root() / sql_rel_path
    if not sql_path.exists():
        return {"ok": False, "sql": str(sql_path), "error": "Demo SQL file not found"}
    sql_text = render_sql_template(sql_path.read_text(encoding="utf-8"), cfg)
    client = bigquery.Client(project=cfg.project_id, location=cfg.region)
    job = client.query(sql_text, location=cfg.region)
    rows = [dict(row.items()) for row in job.result()]
    return {
        "ok": True,
        "sql": str(sql_path),
        "job_id": job.job_id,
        "row_count": len(rows),
        "rows": rows[:25],
    }


def is_w3_probe_passing(result: dict[str, Any]) -> bool:
    """Return True only when override is BLOCKED and positive control succeeded."""
    blocked = result.get("status") == "BLOCKED"
    positive_ok = bool(
        result.get("positive_control_ok", result.get("positive_control_passed", False))
    )
    return blocked and positive_ok


def _run_w3_probe(cfg: SandboxConfig) -> dict[str, Any]:
    from airport_ops_demo.sandbox import governance

    result = governance.probe_override(cfg)
    result = dict(result)
    result["ok"] = is_w3_probe_passing(result)
    return result


def _collect_dataset_storage_compression(
    cfg: SandboxConfig,
    *,
    http_session: Any | None = None,
) -> dict[str, Any]:
    """Collect dataset-scoped logical vs physical storage metrics via BigQuery REST API."""
    # Omit quota_project_id (x-goog-user-project) so least-privilege testers without
    # serviceusage.services.use on the project can run the dataset-scoped fallback.
    session = http_session or create_authorized_session()
    bq_base = "https://bigquery.googleapis.com/bigquery/v2"
    gib = float(1024**3)
    collected: list[dict[str, Any]] = []

    for ds in (cfg.ds_bronze, cfg.ds_silver, cfg.ds_gold, cfg.ds_control):
        ds_quoted = urllib.parse.quote(ds, safe="")
        ds_url = f"{bq_base}/projects/{cfg.project_id}/datasets/{ds_quoted}"
        ds_resp = session.request("GET", ds_url, timeout=30)
        if ds_resp.status_code == 404:
            continue
        if ds_resp.status_code != 200:
            raise RuntimeError(f"HTTP {ds_resp.status_code} from GET {ds_url}: {ds_resp.text[:300]}")
        ds_meta = ds_resp.json() or {}
        billing_model = ds_meta.get("storageBillingModel") or "LOGICAL"

        page_token: str | None = None
        while True:
            list_url = f"{ds_url}/tables?maxResults=100"
            if page_token:
                list_url += f"&pageToken={urllib.parse.quote(page_token, safe='')}"
            list_resp = session.request("GET", list_url, timeout=30)
            if list_resp.status_code != 200:
                raise RuntimeError(
                    f"HTTP {list_resp.status_code} from GET {list_url}: {list_resp.text[:300]}"
                )
            list_body = list_resp.json() or {}
            for item in list_body.get("tables") or []:
                table_id = str((item.get("tableReference") or {}).get("tableId") or "")
                if not table_id:
                    continue
                tbl_url = f"{ds_url}/tables/{urllib.parse.quote(table_id, safe='')}"
                tbl_resp = session.request("GET", tbl_url, timeout=30)
                if tbl_resp.status_code != 200:
                    continue
                tbl = tbl_resp.json() or {}
                total_logical = int(tbl.get("numTotalLogicalBytes") or tbl.get("numBytes") or 0)
                if total_logical <= 0:
                    continue
                active_logical = int(tbl.get("numActiveLogicalBytes") or tbl.get("numBytes") or 0)
                long_term_logical = int(
                    tbl.get("numLongTermLogicalBytes") or tbl.get("numLongTermBytes") or 0
                )
                total_physical = int(tbl.get("numTotalPhysicalBytes") or 0)
                active_physical = int(tbl.get("numActivePhysicalBytes") or 0)
                time_travel_physical = int(tbl.get("numTimeTravelPhysicalBytes") or 0)
                fail_safe_physical = max(
                    0,
                    total_physical
                    - active_physical
                    - time_travel_physical
                    - int(tbl.get("numLongTermPhysicalBytes") or 0),
                )
                ratio = round(active_logical / active_physical, 2) if active_physical > 0 else None
                savings_pct = round((total_logical - total_physical) * 100.0 / total_logical, 2)
                collected.append(
                    {
                        "_sort_logical": total_logical,
                        "dataset_name": ds,
                        "table_name": table_id,
                        "table_type": tbl.get("type") or item.get("type"),
                        "storage_billing_model": billing_model,
                        "total_rows": int(tbl.get("numRows") or 0),
                        "total_logical_bytes": total_logical,
                        "active_physical_bytes": active_physical,
                        "total_logical_gib": round(total_logical / gib, 6),
                        "active_logical_gib": round(active_logical / gib, 6),
                        "long_term_logical_gib": round(long_term_logical / gib, 6),
                        "total_physical_gib": round(total_physical / gib, 6),
                        "active_physical_gib": round(active_physical / gib, 6),
                        "time_travel_physical_gib": round(time_travel_physical / gib, 6),
                        "fail_safe_physical_gib": round(fail_safe_physical / gib, 6),
                        "active_compression_ratio": ratio,
                        "net_physical_savings_pct": savings_pct,
                    }
                )
            page_token = list_body.get("nextPageToken")
            if not page_token:
                break

    collected.sort(key=lambda r: (-r["_sort_logical"], r["dataset_name"], r["table_name"]))
    for row in collected:
        row.pop("_sort_logical", None)
    return {
        "ok": True,
        "source": "dataset_tables_rest_fallback",
        "sql": str(_repo_root() / "demos/sql/storage_compression.sql"),
        "row_count": len(collected),
        "rows": collected[:25],
    }


def _run_storage_compression_demo(cfg: SandboxConfig) -> dict[str, Any]:
    from google.api_core.exceptions import Forbidden

    try:
        res = _run_sql_demo("demos/sql/storage_compression.sql", cfg)
        res["source"] = "information_schema_table_storage"
        return res
    except Forbidden:
        return _collect_dataset_storage_compression(cfg)


def _run_demo_target(target: str, cfg: SandboxConfig) -> dict[str, Any]:
    if target == "w3-probe":
        return _run_w3_probe(cfg)
    if target == "billing-boundary":
        return _run_python_demo("demos/billing_boundary.py", cfg)
    if target == "spark-connect":
        return _run_python_demo("demos/spark_connect.py", cfg)
    if target == "slot-attribution":
        return _run_sql_demo("demos/sql/proportional_slot_attribution.sql", cfg)
    if target == "storage-compression":
        return _run_storage_compression_demo(cfg)
    raise ValueError(f"Unsupported demo target: {target}")


def _build_overrides(args: argparse.Namespace) -> dict[str, Any]:
    overrides: dict[str, Any] = {}
    simple_fields = (
        "project_id",
        "project_number",
        "region",
        "network",
        "subnet",
        "dataform_dir",
        "dataform_git_url",
        "dataform_git_branch",
        "dataform_git_secret",
        "reservation_max_slots",
        "admin_members",
        "sales_members",
        "composer_env",
    )
    for field in simple_fields:
        value = getattr(args, field, None)
        if value is not None:
            overrides[field] = value
    if getattr(args, "network", None) or getattr(args, "subnet", None):
        overrides["custom_network_provided"] = True
    if getattr(args, "with_composer", False):
        overrides["with_composer"] = True
    if getattr(args, "with_streaming", False):
        overrides["with_streaming"] = True
    return overrides


def _add_shared_flags(parser: argparse.ArgumentParser, *, suppress_defaults: bool) -> None:
    d_str: Any = argparse.SUPPRESS if suppress_defaults else None
    d_bool: Any = argparse.SUPPRESS if suppress_defaults else False
    parser.add_argument(
        "--project",
        "--project-id",
        dest="project_id",
        default=d_str,
        help="Target GCP project ID (overrides PROJECT_ID in .env/environment).",
    )
    parser.add_argument(
        "--project-number",
        dest="project_number",
        default=d_str,
        help="Target GCP project number (resolved automatically if omitted).",
    )
    parser.add_argument(
        "--region",
        dest="region",
        default=d_str,
        help="Target GCP region (default: us-central1).",
    )
    parser.add_argument(
        "--env-file",
        dest="env_file",
        default=d_str,
        help="Path to .env file (default: <repo>/.env if present).",
    )
    parser.add_argument(
        "--json",
        dest="json",
        action="store_true",
        default=d_bool,
        help="Emit machine-readable JSON output.",
    )


def build_parser() -> argparse.ArgumentParser:
    """Construct the sandbox CLI argument parser."""
    root = argparse.ArgumentParser(
        prog="sandbox_cli.py",
        description="Turnkey provisioning, governance, tester RBAC, demos, and teardown for Airport Ops Lakehouse Sandbox.",
    )
    _add_shared_flags(root, suppress_defaults=False)

    sub_common = argparse.ArgumentParser(add_help=False)
    _add_shared_flags(sub_common, suppress_defaults=True)

    subparsers = root.add_subparsers(dest="command", required=True)

    subparsers.add_parser(
        "preflight",
        parents=[sub_common],
        help="Verify ADC/identity, billing, IAM permissions, org policies, and regional quotas.",
    )

    up_p = subparsers.add_parser(
        "up",
        parents=[sub_common],
        help="Provision the turnkey sandbox, run Dataform pipeline, Insights/DQ, Analytics Hub, and governance.",
    )
    up_p.add_argument("--network", default=None, help="Existing VPC name to reuse instead of sandbox-vpc.")
    up_p.add_argument("--subnet", default=None, help="Existing PGA subnet name to reuse.")
    up_p.add_argument("--dataform-dir", default=None, help="Local Dataform repo path to upload via :writeFile.")
    up_p.add_argument("--dataform-git-url", default=None, help="Remote Git HTTPS URL for Dataform repo.")
    up_p.add_argument("--dataform-git-branch", default=None, help="Git branch for Dataform compilation.")
    up_p.add_argument("--dataform-git-secret", default=None, help="Secret Manager resource for private Dataform Git.")
    up_p.add_argument("--reservation-max-slots", type=int, default=None, help="Max autoscale slots for sandbox-elt-cap.")
    up_p.add_argument("--days", type=int, default=3, help="Days of synthetic seed data to generate (default: 3).")
    up_p.add_argument("--seed", type=int, default=42, help="Deterministic RNG seed for synthetic data (default: 42).")
    up_p.add_argument("--admin-members", default=None, help="Comma-separated IAM members for admin RLS/CLS policy.")
    up_p.add_argument("--sales-members", default=None, help="Comma-separated IAM members for sales RLS policy.")
    up_p.add_argument("--with-composer", action="store_true", help="Provision Cloud Composer (slow/costly; opt-in).")
    up_p.add_argument("--composer-env", default=None, help="Cloud Composer environment name.")
    up_p.add_argument("--with-streaming", action="store_true", help="Provision Pub/Sub streaming resources + stage.")
    up_p.add_argument("--skip-governance", action="store_true", help="Skip governance guardrails setup.")
    up_p.add_argument("--skip-insights", action="store_true", help="Skip post-Dataform Dataplex DataScan jobs.")
    up_p.add_argument("--skip-preflight", action="store_true", help="Skip preflight gate before provisioning.")
    up_p.add_argument("--skip-dataform", action="store_true", help="Skip Dataform compilation and workflow run.")

    grant_p = subparsers.add_parser(
        "grant-tester",
        parents=[sub_common],
        help="Grant time-bounded IAM + RLS access to a tester (user:<email> or group:<email>).",
    )
    grant_p.add_argument("member_pos", nargs="?", default=None, help="Tester IAM principal.")
    grant_p.add_argument("--member", dest="member", default=None, help="Tester IAM principal.")
    grant_p.add_argument("--days", type=int, default=7, help="Expiry duration in days (default: 7).")
    grant_p.add_argument(
        "--rls-role",
        choices=["sales", "admin"],
        default="sales",
        help="Row-level security role membership (default: sales).",
    )

    revoke_p = subparsers.add_parser(
        "revoke-tester",
        parents=[sub_common],
        help="Revoke all sandbox tester IAM and RLS/CLS bindings for a member.",
    )
    revoke_p.add_argument("member_pos", nargs="?", default=None, help="Tester IAM principal.")
    revoke_p.add_argument("--member", dest="member", default=None, help="Tester IAM principal.")

    subparsers.add_parser(
        "list-testers",
        parents=[sub_common],
        help="List currently bound conditional/expiring sandbox testers.",
    )

    demo_p = subparsers.add_parser(
        "demo",
        parents=[sub_common],
        help="Run live sandbox demonstration probes, Spark/BigFrames jobs, and SQL demos.",
    )
    demo_p.add_argument(
        "target",
        nargs="?",
        choices=list(DEMO_TARGETS),
        default="all",
        help="Demo target to execute (default: all).",
    )

    subparsers.add_parser(
        "status",
        parents=[sub_common],
        help="Show sandbox configuration and governance guardrail status.",
    )

    verify_p = subparsers.add_parser(
        "verify",
        parents=[sub_common],
        help="Verify live sandbox health or --zero-cost residual cleanliness.",
    )
    verify_p.add_argument(
        "--zero-cost",
        action="store_true",
        help="Verify zero billed/remaining sandbox resources after teardown.",
    )

    down_p = subparsers.add_parser(
        "down",
        parents=[sub_common],
        help="Tear down sandbox resources (requires --confirm <project_id> or --dry-run).",
    )
    down_p.add_argument(
        "--confirm",
        "--confirm-project",
        dest="confirm",
        default="",
        help="Exact project ID confirmation required for destructive teardown.",
    )
    down_p.add_argument(
        "--dry-run",
        action="store_true",
        help="List resources that would be deleted without deleting anything.",
    )

    return root


def _resolve_member(args: argparse.Namespace, parser: argparse.ArgumentParser) -> str:
    member = args.member or args.member_pos
    if not member:
        parser.error("Tester principal is required (pass --member <principal>).")
    return str(member)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint returning process exit code."""
    parser = build_parser()
    args = parser.parse_args(list(argv) if argv is not None else None)
    as_json = bool(getattr(args, "json", False))

    need_project_number = args.command in {"up", "preflight", "status", "verify", "down", "demo"}
    overrides = _build_overrides(args)
    env_file = Path(args.env_file) if getattr(args, "env_file", None) else None
    cfg = load_config(
        env_file=env_file,
        overrides=overrides,
        resolve_project_number=need_project_number,
    )

    if args.command == "preflight":
        result = run_preflight(cfg)
        _print_output(result, as_json=as_json)
        return 0 if result.get("ok") else 1

    if args.command == "up":
        if not args.skip_preflight:
            pf = run_preflight(cfg)
            if not pf.get("ok"):
                _print_output(pf, as_json=as_json)
                return 1
        result = provision_sandbox(
            cfg,
            days=args.days,
            seed=args.seed,
            skip_governance=args.skip_governance,
            skip_insights=args.skip_insights,
            skip_dataform=args.skip_dataform,
        )
        _print_output(result, as_json=as_json)
        return 0

    if args.command == "grant-tester":
        from airport_ops_demo.sandbox import iam_testers

        member = _resolve_member(args, parser)
        result = iam_testers.grant_tester(
            cfg, member=member, days=args.days, rls_role=args.rls_role
        )
        _print_output(result, as_json=as_json)
        return 0

    if args.command == "revoke-tester":
        from airport_ops_demo.sandbox import iam_testers

        member = _resolve_member(args, parser)
        result = iam_testers.revoke_tester(cfg, member=member)
        _print_output(result, as_json=as_json)
        return 0

    if args.command == "list-testers":
        from airport_ops_demo.sandbox import iam_testers

        result = iam_testers.list_testers(cfg)
        _print_output(result, as_json=as_json)
        return 0

    if args.command == "demo":
        targets = (
            [t for t in DEMO_TARGETS if t != "all"]
            if args.target == "all"
            else [args.target]
        )
        results: dict[str, Any] = {}
        all_ok = True
        for target in targets:
            res = _run_demo_target(target, cfg)
            results[target] = res
            if not res.get("ok", False):
                all_ok = False
        payload: Any = results[targets[0]] if len(targets) == 1 else {"ok": all_ok, "results": results}
        _print_output(payload, as_json=as_json)
        return 0 if all_ok else 1

    if args.command == "status":
        from airport_ops_demo.sandbox import governance

        gov_status = governance.get_governance_status(cfg)
        payload = {
            "config": dataclasses.asdict(cfg),
            "governance": gov_status,
        }
        _print_output(payload, as_json=as_json)
        return 0

    if args.command == "verify":
        from airport_ops_demo.sandbox import teardown

        result = teardown.verify_sandbox(cfg, zero_cost=args.zero_cost)
        _print_output(result, as_json=as_json)
        return 0 if result.get("ok") else 1

    if args.command == "down":
        from airport_ops_demo.sandbox import teardown

        if not args.dry_run and not args.confirm:
            print(
                "Error: destructive teardown requires --confirm <project_id> (or pass --dry-run).",
                file=sys.stderr,
            )
            return 2
        result = teardown.teardown_sandbox(
            cfg, confirm_project=args.confirm, dry_run=args.dry_run
        )
        _print_output(result, as_json=as_json)
        return 0

    parser.error(f"Unknown command: {args.command}")
    return 2
