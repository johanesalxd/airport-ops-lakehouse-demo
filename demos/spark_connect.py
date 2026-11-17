#!/usr/bin/env python3
"""Zero-JVM Serverless Spark Connect demo with Dataproc session lifecycle hygiene."""

from __future__ import annotations

import argparse
import datetime
import json
import os
import re
import sys
import time
from collections.abc import Callable
from typing import Any

from google.api_core.client_options import ClientOptions
from google.api_core.exceptions import NotFound

MIN_REMAINING_TTL_SECONDS = 1800
DEFAULT_IDLE_TTL_SECONDS = 5400
DEFAULT_TTL_SECONDS = 9000


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    """Parse CLI arguments with SandboxConfig environment variable fallbacks."""
    parser = argparse.ArgumentParser(
        description=(
            "Run a zero-JVM ManagedSparkSession (Spark Connect) aggregation over "
            "airport_gold.fct_flight into demo_scratch.spark_connect_probe."
        )
    )
    parser.add_argument("--project", default=os.environ.get("PROJECT_ID", ""))
    parser.add_argument("--region", default=os.environ.get("REGION", "us-central1"))
    parser.add_argument(
        "--subnet",
        default=os.environ.get("SUBNET", ""),
        help="Subnetwork name (defaults to sandbox-pga-<region>).",
    )
    parser.add_argument(
        "--service-account",
        default=os.environ.get("SPARK_RUNNER_SA_EMAIL", ""),
        help="Runner SA email (defaults to sa-spark-sandbox-runner@<project>.iam.gserviceaccount.com).",
    )
    parser.add_argument("--ds-gold", default=os.environ.get("DS_GOLD", "airport_gold"))
    parser.add_argument("--ds-scratch", default=os.environ.get("DS_SCRATCH", "demo_scratch"))
    parser.add_argument(
        "--session-id",
        default=os.environ.get("SPARK_SESSION_ID", "airport-ops-spark-connect"),
    )
    parser.add_argument(
        "--terminate",
        action="store_true",
        help="Delete the Dataproc Serverless session immediately after writing results.",
    )
    return parser.parse_args(argv)


def sanitize_session_id(raw_id: str) -> str:
    """Normalize a Dataproc Serverless session ID to lowercase RFC-1035 characters."""
    cleaned = re.sub(r"[^a-z0-9-]+", "-", raw_id.lower()).strip("-")
    if not cleaned or not cleaned[0].isalpha():
        cleaned = f"s-{cleaned or 'spark-connect'}"
    return cleaned[:63].rstrip("-")


def compute_remaining_ttl_seconds(
    session_obj: Any,
    *,
    now_fn: Callable[[], datetime.datetime] | None = None,
) -> int | None:
    """Return remaining session TTL in whole seconds using ``int(ttl.total_seconds())``."""
    env_cfg = getattr(session_obj, "environment_config", None)
    exec_cfg = getattr(env_cfg, "execution_config", None)
    ttl_td = getattr(exec_cfg, "ttl", None)
    if ttl_td is None:
        return None

    total_ttl_s = int(ttl_td.total_seconds())
    create_time = getattr(session_obj, "create_time", None)
    if create_time is None:
        return total_ttl_s

    now_utc = (now_fn() if now_fn else datetime.datetime.now(datetime.timezone.utc)).astimezone(
        datetime.timezone.utc
    )
    ct_utc = (
        create_time.astimezone(datetime.timezone.utc)
        if getattr(create_time, "tzinfo", None) is not None
        else create_time.replace(tzinfo=datetime.timezone.utc)
    )
    elapsed_s = int((now_utc - ct_utc).total_seconds())
    return max(0, total_ttl_s - elapsed_s)


def _poll_until_not_found(
    session_client: Any,
    session_name: str,
    *,
    timeout_s: float = 180.0,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> None:
    deadline = time.monotonic() + timeout_s
    delay = 2.0
    while True:
        try:
            session_client.get_session(name=session_name)
        except NotFound:
            return
        if time.monotonic() >= deadline:
            raise TimeoutError(f"Timed out waiting for Dataproc session deletion 404: {session_name}")
        sleep_fn(delay)
        delay = min(10.0, delay * 1.5)


def ensure_clean_session_slot(
    session_client: Any,
    session_name: str,
    *,
    min_remaining_ttl_s: int = MIN_REMAINING_TTL_SECONDS,
    now_fn: Callable[[], datetime.datetime] | None = None,
    sleep_fn: Callable[[float], None] = time.sleep,
) -> str:
    """Inspect existing Dataproc Serverless session and clean/recycle stale slots.

    - ``TERMINATED`` or ``FAILED``: delete and poll ``get_session`` until ``404 NotFound``.
    - ``TERMINATING``: poll ``get_session`` until ``404 NotFound``.
    - ``ACTIVE`` with remaining TTL < 30 minutes (``1800s``): delete and poll ``404 NotFound``.
    - ``ACTIVE`` / ``CREATING`` with >= 30 minutes remaining: reuse.
    """
    try:
        from google.cloud import dataproc_v1

        terminal_states: tuple[Any, ...] = (
            dataproc_v1.Session.State.TERMINATED,
            dataproc_v1.Session.State.FAILED,
        )
        terminating_state: Any = dataproc_v1.Session.State.TERMINATING
    except ImportError:
        terminal_states = ("TERMINATED", "FAILED")
        terminating_state = "TERMINATING"

    try:
        existing = session_client.get_session(name=session_name)
    except NotFound:
        return "not_found"

    state = getattr(existing, "state", None)
    state_name = getattr(state, "name", str(state))
    if state in terminal_states or state_name in ("TERMINATED", "FAILED"):
        op = session_client.delete_session(name=session_name)
        if hasattr(op, "result"):
            op.result()
        _poll_until_not_found(session_client, session_name, sleep_fn=sleep_fn)
        return "deleted_terminal"

    if state == terminating_state or state_name == "TERMINATING":
        _poll_until_not_found(session_client, session_name, sleep_fn=sleep_fn)
        return "waited_terminating"

    remaining_s = compute_remaining_ttl_seconds(existing, now_fn=now_fn)
    if remaining_s is not None and remaining_s < min_remaining_ttl_s:
        op = session_client.delete_session(name=session_name)
        if hasattr(op, "result"):
            op.result()
        _poll_until_not_found(session_client, session_name, sleep_fn=sleep_fn)
        return "recycled_expiring"

    return "reused_active"


def run_spark_connect(args: argparse.Namespace) -> dict[str, Any]:
    """Run zero-JVM ManagedSparkSession flight aggregation into demo_scratch."""
    if not args.project:
        raise ValueError("--project or PROJECT_ID is required")

    try:
        from google.cloud import dataproc_v1
        from google.cloud.managed_spark_connect import ManagedSparkSession
        from pyspark.sql import functions as F
    except ImportError as exc:
        raise RuntimeError(
            "Spark Connect demo dependencies are missing; install with `uv sync --extra demos`."
        ) from exc

    region = args.region
    subnet = args.subnet or f"sandbox-pga-{region}"
    runner_sa = (
        args.service_account
        or f"sa-spark-sandbox-runner@{args.project}.iam.gserviceaccount.com"
    )
    session_id = sanitize_session_id(args.session_id)
    session_name = f"projects/{args.project}/locations/{region}/sessions/{session_id}"
    subnetwork_uri = f"projects/{args.project}/regions/{region}/subnetworks/{subnet}"

    client = dataproc_v1.SessionControllerClient(
        client_options=ClientOptions(
            api_endpoint=f"{region}-dataproc.googleapis.com",
            quota_project_id=args.project,
        )
    )
    lifecycle_state = ensure_clean_session_slot(client, session_name)

    source_table = f"{args.project}.{args.ds_gold}.fct_flight"
    dest_table = f"{args.project}.{args.ds_scratch}.spark_connect_probe"

    spark = (
        ManagedSparkSession.builder
        .projectId(args.project)
        .location(region)
        .sessionId(session_id)
        .serviceAccount(runner_sa)
        .subnetwork(subnetwork_uri)
        .idleTtl(datetime.timedelta(seconds=DEFAULT_IDLE_TTL_SECONDS))
        .ttl(datetime.timedelta(seconds=DEFAULT_TTL_SECONDS))
        .labels({"sandbox": "airport-ops"})
        .getOrCreate()
    )

    try:
        flights_df = spark.read.format("bigquery").option("table", source_table).load()
        summary_df = (
            flights_df.groupBy("terminal_id", "airline_code")
            .agg(
                F.count("*").alias("flight_count"),
                F.round(F.avg("delay_minutes"), 2).alias("avg_delay_minutes"),
                F.sum("is_delayed").alias("delayed_flights"),
            )
            .orderBy("terminal_id", "airline_code")
        )
        summary_rows = [row.asDict() for row in summary_df.limit(15).collect()]
        (
            summary_df.write.format("bigquery")
            .option("table", dest_table)
            .option("writeMethod", "direct")
            .mode("overwrite")
            .save()
        )
    finally:
        spark.stop()

    if args.terminate:
        op = client.delete_session(name=session_name)
        if hasattr(op, "result"):
            op.result()
        _poll_until_not_found(client, session_name)

    return {
        "project": args.project,
        "region": region,
        "session_id": session_id,
        "lifecycle_before_connect": lifecycle_state,
        "service_account": runner_sa,
        "subnetwork": subnetwork_uri,
        "idle_ttl_seconds": DEFAULT_IDLE_TTL_SECONDS,
        "ttl_seconds": DEFAULT_TTL_SECONDS,
        "source_table": source_table,
        "destination_table": dest_table,
        "terminated_after_run": bool(args.terminate),
        "sample_rows": summary_rows,
    }


def main(argv: list[str] | None = None) -> int:
    """CLI entrypoint for the Serverless Spark Connect demonstration."""
    args = parse_args(argv)
    report = run_spark_connect(args)
    print(json.dumps(report, indent=2, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
