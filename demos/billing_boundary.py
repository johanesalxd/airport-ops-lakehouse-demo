#!/usr/bin/env python3
"""Compare BigQuery Enterprise slot billing (BigFrames) vs Spark external billing."""

from __future__ import annotations

import argparse
import json
import os
import sys
from typing import Any

from google.cloud import bigquery


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse CLI arguments with SandboxConfig environment variable fallbacks."""
    parser = argparse.ArgumentParser(
        description=(
            "Demonstrate the billing boundary between BigQuery DataFrames (CTAS in "
            "Enterprise slots) and a BigQuery Spark stored procedure (external DCU billing)."
        )
    )
    parser.add_argument("--project", default=os.environ.get("PROJECT_ID", ""))
    parser.add_argument("--region", default=os.environ.get("REGION", "us-central1"))
    parser.add_argument("--ds-gold", default=os.environ.get("DS_GOLD", "airport_gold"))
    parser.add_argument("--ds-control", default=os.environ.get("DS_CONTROL", "airport_ops_control"))
    parser.add_argument("--ds-scratch", default=os.environ.get("DS_SCRATCH", "demo_scratch"))
    parser.add_argument(
        "--reservation-id",
        default=os.environ.get("RESERVATION_ID", "sandbox-elt-cap"),
    )
    return parser.parse_args(argv)


def _run_bigframes_ctas(
    project_id: str,
    region: str,
    ds_gold: str,
    ds_scratch: str,
) -> dict[str, Any]:
    try:
        import bigframes.pandas as bpd
    except ImportError as exc:
        raise RuntimeError(
            "BigFrames demo dependencies are missing; install with `uv sync --extra demos`."
        ) from exc

    bpd.options.bigquery.project = project_id
    bpd.options.bigquery.location = region
    bpd.options.bigquery.ordering_mode = "partial"

    source_table = f"{project_id}.{ds_gold}.fct_flight"
    dest_table = f"{project_id}.{ds_scratch}.bf_billing_probe"

    try:
        df = bpd.read_gbq(source_table)
        agg = (
            df.groupby(["terminal_id", "airline_code"], as_index=False)
            .agg(
                flight_count=("flight_id", "count"),
                avg_delay_minutes=("delay_minutes", "mean"),
                delayed_flights=("is_delayed", "sum"),
            )
        )
        agg.to_gbq(
            destination_table=dest_table,
            if_exists="replace",
            index=False,
            clustering_columns=["terminal_id", "airline_code"],
        )
    finally:
        close_fn = getattr(bpd, "close_session", None)
        if callable(close_fn):
            close_fn()

    return {
        "engine": "bigframes_partial_ordering",
        "source_table": source_table,
        "destination_table": dest_table,
        "ordering_mode": "partial",
    }


def _run_spark_stored_proc(
    bq_client: bigquery.Client,
    project_id: str,
    ds_control: str,
) -> dict[str, Any]:
    proc_fqn = f"`{project_id}.{ds_control}.sp_demo_spark_billing_probe`"
    job = bq_client.query(
        f"CALL {proc_fqn}()",
        job_config=bigquery.QueryJobConfig(use_query_cache=False),
    )
    job.result()
    return {
        "engine": "bq_spark_stored_procedure",
        "procedure": f"{project_id}.{ds_control}.sp_demo_spark_billing_probe",
        "job_id": job.job_id,
        "reservation_id": getattr(job, "reservation_id", None),
    }


def _collect_job_attribution(
    bq_client: bigquery.Client,
    project_id: str,
    region: str,
    start_ts: Any,
    ds_scratch: str,
    spark_job_id: str | None,
) -> list[dict[str, Any]]:
    sql = (
        "SELECT "
        "  job_id, "
        "  statement_type, "
        "  job_type, "
        "  reservation_id, "
        "  total_bytes_billed, "
        "  total_slot_ms, "
        "  TO_JSON_STRING(external_service_costs) AS external_service_costs_json, "
        "  destination_table.dataset_id AS dest_dataset, "
        "  destination_table.table_id AS dest_table, "
        "  creation_time "
        f"FROM `{project_id}.region-{region}.INFORMATION_SCHEMA.JOBS_BY_USER` "
        "WHERE creation_time >= TIMESTAMP_SUB(@start_ts, INTERVAL 1 MINUTE) "
        "  AND state = 'DONE' "
        "  AND statement_type IS DISTINCT FROM 'SCRIPT' "
        "  AND ("
        "    job_id = @spark_job_id "
        "    OR parent_job_id = @spark_job_id "
        "    OR (destination_table.dataset_id = @ds_scratch AND destination_table.table_id = 'bf_billing_probe')"
        "  ) "
        "ORDER BY creation_time ASC"
    )
    cfg = bigquery.QueryJobConfig(
        use_query_cache=False,
        query_parameters=[
            bigquery.ScalarQueryParameter("start_ts", "TIMESTAMP", start_ts),
            bigquery.ScalarQueryParameter("spark_job_id", "STRING", spark_job_id or ""),
            bigquery.ScalarQueryParameter("ds_scratch", "STRING", ds_scratch),
        ],
    )
    rows = list(bq_client.query(sql, job_config=cfg).result())
    out: list[dict[str, Any]] = []
    for row in rows:
        ext_costs = json.loads(row.get("external_service_costs_json") or "[]")
        out.append(
            {
                "job_id": row.get("job_id"),
                "statement_type": row.get("statement_type"),
                "reservation_id": row.get("reservation_id"),
                "total_bytes_billed": int(row.get("total_bytes_billed") or 0),
                "total_slot_ms": int(row.get("total_slot_ms") or 0),
                "external_service_costs": ext_costs,
                "destination": (
                    f"{row.get('dest_dataset')}.{row.get('dest_table')}"
                    if row.get("dest_table")
                    else None
                ),
            }
        )
    return out


def run_billing_boundary(args: argparse.Namespace) -> dict[str, Any]:
    """Execute BigFrames vs Spark billing comparison and collect JOBS_BY_USER telemetry."""
    if not args.project:
        raise ValueError("--project or PROJECT_ID is required")

    bq_client = bigquery.Client(project=args.project, location=args.region)
    start_row = next(
        iter(
            bq_client.query(
                "SELECT CURRENT_TIMESTAMP() AS ts",
                job_config=bigquery.QueryJobConfig(use_query_cache=False),
            ).result()
        )
    )
    start_ts = start_row["ts"]

    bf_summary = _run_bigframes_ctas(
        args.project,
        args.region,
        args.ds_gold,
        args.ds_scratch,
    )
    sp_summary = _run_spark_stored_proc(
        bq_client,
        args.project,
        args.ds_control,
    )
    jobs = _collect_job_attribution(
        bq_client,
        args.project,
        args.region,
        start_ts,
        args.ds_scratch,
        sp_summary.get("job_id"),
    )

    return {
        "project": args.project,
        "region": args.region,
        "expected_reservation": args.reservation_id,
        "bigframes": bf_summary,
        "spark_procedure": sp_summary,
        "jobs_by_user": jobs,
    }


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for the billing boundary demonstration."""
    args = parse_args(argv)
    report = run_billing_boundary(args)
    print("\n=== Billing Boundary Comparison (JOBS_BY_USER) ===")
    for job in report["jobs_by_user"]:
        print(
            f"- job_id={job['job_id']} type={job['statement_type']} "
            f"reservation={job['reservation_id'] or 'EXTERNAL'} "
            f"slot_ms={job['total_slot_ms']} bytes_billed={job['total_bytes_billed']} "
            f"external_costs={len(job['external_service_costs'])}"
        )
    print(json.dumps(report, indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
