"""Configuration model and Cloudtop-safe gcloud helpers for the turnkey sandbox."""

from __future__ import annotations

import json
import os
import re
import subprocess
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import google.auth
from google.auth.transport.requests import AuthorizedSession

MTLS_PREFIX = "Created enterprise-certificate-proxy"
_PLACEHOLDER_PREFIXES = ("your-", "YOUR_")
_PLACEHOLDER_DOMAINS = ("your-domain.example",)


def strip_mtls_noise(text: str) -> str:
    """Remove Cloudtop CAA mTLS stdout notice lines emitted by gcloud/bq."""
    if not text:
        return ""
    lines = [
        line
        for line in text.splitlines()
        if not line.lstrip().startswith(MTLS_PREFIX)
    ]
    return "\n".join(lines)


def parse_gcloud_value(stdout: str) -> str:
    """Extract the clean scalar value from gcloud/bq stdout, stripping mTLS lines."""
    cleaned = strip_mtls_noise(stdout)
    lines = [line.strip() for line in cleaned.splitlines() if line.strip()]
    return lines[-1] if lines else ""


def parse_gcloud_json(stdout: str) -> Any:
    """Parse JSON from gcloud/bq stdout while tolerating leading mTLS notices."""
    cleaned = strip_mtls_noise(stdout).strip()
    if not cleaned:
        return {}
    obj_idx = cleaned.find("{")
    arr_idx = cleaned.find("[")
    candidates = [idx for idx in (obj_idx, arr_idx) if idx != -1]
    if not candidates:
        raise ValueError(f"Expected JSON in command output, got: {cleaned[:160]!r}")
    start = min(candidates)
    return json.loads(cleaned[start:])


def run_cmd(
    args: Sequence[str],
    *,
    check: bool = True,
    input_text: str | None = None,
    env: Mapping[str, str] | None = None,
) -> subprocess.CompletedProcess[str]:
    """Run a CLI subprocess cleanly without shell interpolation."""
    proc_env = None
    if env is not None:
        proc_env = {**os.environ, **env}
    return subprocess.run(
        list(args),
        check=check,
        capture_output=True,
        text=True,
        input=input_text,
        env=proc_env,
    )


def get_access_token() -> str:
    """Return a clean OAuth access token from gcloud, stripping Cloudtop mTLS output."""
    res = run_cmd(["gcloud", "auth", "print-access-token"])
    token = parse_gcloud_value(res.stdout)
    if not token:
        raise RuntimeError("gcloud auth print-access-token returned empty output")
    return token


def create_authorized_session(quota_project_id: str | None = None) -> AuthorizedSession:
    """Create a Cloud Platform AuthorizedSession anchored to ``quota_project_id``."""
    creds, _ = google.auth.default(scopes=["https://www.googleapis.com/auth/cloud-platform"])
    if quota_project_id and hasattr(creds, "with_quota_project"):
        creds = creds.with_quota_project(quota_project_id)
    session = AuthorizedSession(creds)
    if quota_project_id:
        session.headers["x-goog-user-project"] = quota_project_id
    return session


def get_active_account() -> str:
    """Return the active gcloud account email, falling back to ADC metadata."""
    res = run_cmd(
        ["gcloud", "auth", "list", "--filter=status:ACTIVE", "--format=value(account)"],
        check=False,
    )
    account = parse_gcloud_value(res.stdout) if res.returncode == 0 else ""
    if account:
        return account
    res_cfg = run_cmd(["gcloud", "config", "get-value", "account"], check=False)
    account = parse_gcloud_value(res_cfg.stdout) if res_cfg.returncode == 0 else ""
    if account and account != "(unset)":
        return account
    raise RuntimeError(
        "No active gcloud account found. Run `gcloud auth login` and "
        "`gcloud auth application-default login`."
    )


def fetch_project_number(project_id: str) -> str:
    """Look up numeric GCP project number via gcloud."""
    res = run_cmd(
        [
            "gcloud",
            "projects",
            "describe",
            project_id,
            "--format=value(projectNumber)",
        ]
    )
    number = parse_gcloud_value(res.stdout)
    if not number or not number.isdigit():
        raise RuntimeError(
            f"Could not resolve numeric project_number for {project_id!r}: {res.stdout!r}"
        )
    return number


def _is_placeholder(value: str) -> bool:
    stripped = value.strip()
    if not stripped:
        return True
    if any(stripped.startswith(prefix) for prefix in _PLACEHOLDER_PREFIXES):
        return True
    return any(domain in stripped for domain in _PLACEHOLDER_DOMAINS)


def _as_bool(value: Any, default: bool = False) -> bool:
    if isinstance(value, bool):
        return value
    if value is None:
        return default
    raw = str(value).strip().lower()
    if raw in ("1", "true", "yes", "on"):
        return True
    if raw in ("0", "false", "no", "off", ""):
        return False
    raise ValueError(f"Invalid boolean value: {value!r}")


def parse_env_file(path: Path) -> dict[str, str]:
    """Parse KEY=VALUE / `export KEY=VALUE` pairs safely without shell execution."""
    parsed: dict[str, str] = {}
    if not path.exists():
        return parsed
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :].lstrip()
        if "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip()
        if not key or not re.match(r"^[A-Za-z_][A-Za-z0-9_]*$", key):
            continue
        if len(val) >= 2 and val[0] == val[-1] and val[0] in ('"', "'"):
            val = val[1:-1]
        else:
            # Strip trailing inline comments for unquoted values.
            val = re.sub(r"\s+#.*$", "", val).strip()
        parsed[key] = val
    return parsed


@dataclass
class SandboxConfig:
    """Configuration for the turnkey Airport Operations Lakehouse sandbox."""

    project_id: str
    project_number: str = ""
    region: str = "us-central1"
    network: str = "sandbox-vpc"
    subnet: str = ""
    custom_network_provided: bool = False
    raw_bucket: str = ""
    iceberg_bucket: str = ""
    spark_connection: str = "spark-etl-conn"
    gemini_connection: str = "gemini_conn"
    biglake_connection: str = ""
    dataform_sa_name: str = "dataform-airport"
    spark_runner_sa_name: str = "sa-spark-sandbox-runner"
    dataform_repo_id: str = "airport-ops-lakehouse-dataform"
    dataform_workspace_id: str = "turnkey-sandbox"
    dataform_git_url: str = "https://github.com/johanesalxd/airport-ops-lakehouse-dataform.git"
    dataform_git_branch: str = "main"
    dataform_git_secret: str = ""
    dataform_dir: str = ""
    reservation_id: str = "sandbox-elt-cap"
    reservation_max_slots: int = 50
    query_usage_per_day_tib: float = 1.0
    colab_template_display_name: str = "airport-ops-sandbox-runtime"
    analytics_hub_exchange: str = "partner_exchange"
    analytics_hub_listing: str = "airport_ops_daily"
    consumer_project: str = ""
    consumer_linked_dataset: str = "bu_consumer_ops"
    composer_env: str = "dev-airflow"
    with_composer: bool = False
    with_streaming: bool = False
    guard_label_key: str = "sandbox"
    guard_label_value: str = "airport-ops"
    ds_bronze: str = "airport_bronze"
    ds_silver: str = "airport_silver"
    ds_gold: str = "airport_gold"
    ds_semantic: str = "airport_semantic"
    ds_share: str = "airport_share"
    ds_ai: str = "airport_ai"
    ds_control: str = "airport_ops_control"
    ds_assertions: str = "dataform_assertions"
    ds_governance: str = "airport_governance"
    ds_scratch: str = "demo_scratch"
    admin_members: str = ""
    sales_members: str = ""

    def __post_init__(self) -> None:
        self.project_id = self.project_id.strip()
        self.project_number = str(self.project_number or "").strip()
        self.region = self.region.strip() or "us-central1"
        self.network = self.network.strip() or "sandbox-vpc"
        if not self.subnet:
            self.subnet = f"sandbox-pga-{self.region}"
        if not self.biglake_connection:
            self.biglake_connection = f"default-{self.region}"
        if not self.raw_bucket and self.project_number:
            self.raw_bucket = f"airport-ops-demo-{self.project_number}"
        if not self.iceberg_bucket and self.project_number:
            self.iceberg_bucket = f"airport-ops-iceberg-{self.project_number}"
        if not self.consumer_project:
            self.consumer_project = self.project_id

    @property
    def dataform_sa_email(self) -> str:
        """Full service account email for Dataform execution."""
        return f"{self.dataform_sa_name}@{self.project_id}.iam.gserviceaccount.com"

    @property
    def spark_runner_sa_email(self) -> str:
        """Full service account email for Spark Connect / Colab user execution."""
        return f"{self.spark_runner_sa_name}@{self.project_id}.iam.gserviceaccount.com"

    @property
    def all_datasets(self) -> list[str]:
        """Ordered list of sandbox-managed BigQuery datasets created during `up`."""
        return [
            self.ds_control,
            self.ds_bronze,
            self.ds_silver,
            self.ds_gold,
            self.ds_semantic,
            self.ds_share,
            self.ds_ai,
            self.ds_assertions,
            self.ds_governance,
            self.ds_scratch,
        ]


def load_config(
    env_file: str | Path | None = None,
    overrides: Mapping[str, Any] | None = None,
    resolve_project_number: bool = True,
    environ: Mapping[str, str] | None = None,
) -> SandboxConfig:
    """Load SandboxConfig from `.env`, process env vars, and explicit CLI overrides."""
    merged_env: dict[str, str] = {}

    if env_file is not None:
        env_path = Path(env_file)
        if not env_path.exists():
            raise FileNotFoundError(f"Env file not found: {env_path}")
        merged_env.update(parse_env_file(env_path))
    else:
        default_env = Path.cwd() / ".env"
        if default_env.exists():
            merged_env.update(parse_env_file(default_env))

    source_env = os.environ if environ is None else environ
    merged_env.update({k: v for k, v in source_env.items() if isinstance(v, str)})

    ov = {k: v for k, v in (overrides or {}).items() if v is not None}

    def pick_str(field_key: str, *env_keys: str, default: str = "") -> str:
        if field_key in ov and str(ov[field_key]).strip() != "":
            return str(ov[field_key]).strip()
        for ek in env_keys:
            val = merged_env.get(ek, "")
            if val and not _is_placeholder(val):
                return val.strip()
        return default

    project_id = pick_str("project_id", "PROJECT_ID")
    if not project_id:
        raise ValueError(
            "project_id is required (pass --project/--project-id or set PROJECT_ID in .env)."
        )

    region = pick_str("region", "REGION", default="us-central1")
    project_number = pick_str("project_number", "PROJECT_NUMBER")
    if resolve_project_number and not project_number:
        project_number = fetch_project_number(project_id)

    network = pick_str("network", "NETWORK", default="sandbox-vpc")
    subnet = pick_str("subnet", "SUBNET", default="")

    env_custom_net = _as_bool(merged_env.get("CUSTOM_NETWORK_PROVIDED"), default=False)
    explicit_custom_net = bool(
        ov.get("custom_network_provided")
        or ("network" in ov and str(ov["network"]).strip())
        or ("subnet" in ov and str(ov["subnet"]).strip())
        or env_custom_net
        or (network != "sandbox-vpc")
        or (bool(subnet) and subnet != f"sandbox-pga-{region}")
    )

    admin_members = pick_str("admin_members", "ADMIN_MEMBERS")
    if not admin_members:
        legacy_admin = pick_str("admin_group", "ADMIN_GROUP")
        if legacy_admin:
            admin_members = legacy_admin if ":" in legacy_admin else f"group:{legacy_admin}"

    sales_members = pick_str("sales_members", "SALES_MEMBERS")
    if not sales_members:
        legacy_sales = pick_str("sales_group", "SALES_GROUP")
        if legacy_sales:
            sales_members = legacy_sales if ":" in legacy_sales else f"group:{legacy_sales}"

    with_composer = _as_bool(
        ov.get("with_composer", merged_env.get("WITH_COMPOSER")), default=False
    )
    with_streaming = _as_bool(
        ov.get("with_streaming", merged_env.get("WITH_STREAMING")), default=False
    )
    max_slots_raw = ov.get(
        "reservation_max_slots", merged_env.get("RESERVATION_MAX_SLOTS", 50)
    )
    usage_tib_raw = ov.get(
        "query_usage_per_day_tib", merged_env.get("QUERY_USAGE_PER_DAY_TIB", 1.0)
    )

    return SandboxConfig(
        project_id=project_id,
        project_number=project_number,
        region=region,
        network=network,
        subnet=subnet,
        custom_network_provided=explicit_custom_net,
        raw_bucket=pick_str("raw_bucket", "RAW_BUCKET"),
        iceberg_bucket=pick_str("iceberg_bucket", "ICEBERG_BUCKET"),
        spark_connection=pick_str("spark_connection", "SPARK_CONNECTION", default="spark-etl-conn"),
        gemini_connection=pick_str("gemini_connection", "GEMINI_CONNECTION", default="gemini_conn"),
        biglake_connection=pick_str("biglake_connection", "BIGLAKE_CONNECTION"),
        dataform_sa_name=pick_str(
            "dataform_sa_name", "DATAFORM_SA_NAME", "DATAFORM_SA", default="dataform-airport"
        ),
        spark_runner_sa_name=pick_str(
            "spark_runner_sa_name",
            "SPARK_RUNNER_SA_NAME",
            "SPARK_RUNNER_SA",
            default="sa-spark-sandbox-runner",
        ),
        dataform_repo_id=pick_str(
            "dataform_repo_id",
            "DATAFORM_REPO_ID",
            default="airport-ops-lakehouse-dataform",
        ),
        dataform_workspace_id=pick_str(
            "dataform_workspace_id", "DATAFORM_WORKSPACE_ID", default="turnkey-sandbox"
        ),
        dataform_git_url=pick_str(
            "dataform_git_url",
            "DATAFORM_GIT_URL",
            default="https://github.com/johanesalxd/airport-ops-lakehouse-dataform.git",
        ),
        dataform_git_branch=pick_str(
            "dataform_git_branch", "DATAFORM_GIT_BRANCH", default="main"
        ),
        dataform_git_secret=pick_str("dataform_git_secret", "DATAFORM_GIT_SECRET"),
        dataform_dir=pick_str("dataform_dir", "DATAFORM_DIR"),
        reservation_id=pick_str(
            "reservation_id", "RESERVATION_ID", default="sandbox-elt-cap"
        ),
        reservation_max_slots=int(max_slots_raw),
        query_usage_per_day_tib=float(usage_tib_raw),
        colab_template_display_name=pick_str(
            "colab_template_display_name",
            "COLAB_TEMPLATE_DISPLAY_NAME",
            default="airport-ops-sandbox-runtime",
        ),
        analytics_hub_exchange=pick_str(
            "analytics_hub_exchange", "ANALYTICS_HUB_EXCHANGE", default="partner_exchange"
        ),
        analytics_hub_listing=pick_str(
            "analytics_hub_listing", "ANALYTICS_HUB_LISTING", default="airport_ops_daily"
        ),
        consumer_project=pick_str("consumer_project", "CONSUMER_PROJECT", "SUBSCRIBER_PROJECT"),
        consumer_linked_dataset=pick_str(
            "consumer_linked_dataset",
            "CONSUMER_LINKED_DATASET",
            "SUBSCRIBER_LINKED_DATASET",
            default="bu_consumer_ops",
        ),
        composer_env=pick_str("composer_env", "COMPOSER_ENV", default="dev-airflow"),
        with_composer=with_composer,
        with_streaming=with_streaming,
        guard_label_key=pick_str("guard_label_key", "GUARD_LABEL_KEY", default="sandbox"),
        guard_label_value=pick_str(
            "guard_label_value", "GUARD_LABEL_VALUE", default="airport-ops"
        ),
        ds_bronze=pick_str("ds_bronze", "DS_BRONZE", default="airport_bronze"),
        ds_silver=pick_str("ds_silver", "DS_SILVER", default="airport_silver"),
        ds_gold=pick_str("ds_gold", "DS_GOLD", default="airport_gold"),
        ds_semantic=pick_str("ds_semantic", "DS_SEMANTIC", default="airport_semantic"),
        ds_share=pick_str("ds_share", "DS_SHARE", default="airport_share"),
        ds_ai=pick_str("ds_ai", "DS_AI", default="airport_ai"),
        ds_control=pick_str("ds_control", "DS_CONTROL", default="airport_ops_control"),
        ds_assertions=pick_str(
            "ds_assertions", "DS_ASSERTIONS", default="dataform_assertions"
        ),
        ds_governance=pick_str(
            "ds_governance", "DS_GOVERNANCE", default="airport_governance"
        ),
        ds_scratch=pick_str("ds_scratch", "DS_SCRATCH", default="demo_scratch"),
        admin_members=admin_members,
        sales_members=sales_members,
    )
