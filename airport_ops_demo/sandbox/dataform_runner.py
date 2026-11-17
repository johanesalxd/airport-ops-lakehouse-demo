"""Dataform v1beta1 REST workspace uploader, compiler, and 9-stage runner."""

from __future__ import annotations

import base64
import datetime as dt
import subprocess
import tempfile
import time
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

import requests

from airport_ops_demo.sandbox.config import (
    SandboxConfig,
    get_access_token,
    get_active_account,
)

DATAFORM_API_ROOT = "https://dataform.googleapis.com/v1beta1"

PIPELINE_STAGES: tuple[str, ...] = (
    "setup",
    "ingestion",
    "bronze",
    "silver",
    "gold",
    "semantic",
    "quality",
    "security",
    "share",
)

EXCLUDED_DIRS = frozenset(
    {
        ".git",
        "node_modules",
        "__pycache__",
        ".venv",
        ".pytest_cache",
        ".ruff_cache",
    }
)

ROOT_DATAFORM_FILES = frozenset(
    {
        "package.json",
        "package-lock.json",
        "workflow_settings.yaml",
        "dataform.json",
    }
)

WORKFLOW_POLL_INTERVAL_S = 5
WORKFLOW_POLL_TIMEOUT_S = 1800


def normalize_member(principal: str) -> str:
    """Normalize an IAM principal string, inferring `serviceAccount:`/`user:` when unprefixed."""
    cleaned = principal.strip()
    if not cleaned:
        return ""
    if ":" in cleaned or cleaned.startswith(("principal://", "principalSet://")):
        return cleaned
    if cleaned.endswith(".gserviceaccount.com"):
        return f"serviceAccount:{cleaned}"
    return f"user:{cleaned}"


def normalize_member_list(raw: str) -> list[str]:
    """Parse a comma-separated member list into normalized IAM member strings."""
    if not raw or not raw.strip():
        return []
    members: list[str] = []
    for item in raw.split(","):
        norm = normalize_member(item)
        if norm and norm not in members:
            members.append(norm)
    return members


def to_data_policy_principal(member: str) -> str:
    """Convert an IAM member into BigQuery v2 `GRANT FINE_GRAINED_READ` syntax."""
    norm = normalize_member(member)
    if not norm or norm.startswith(("principal://", "principalSet://")):
        return norm
    if norm.startswith("user:"):
        return f"principal://goog/subject/{norm.split(':', 1)[1]}"
    if norm.startswith("group:"):
        return f"principalSet://goog/group/{norm.split(':', 1)[1]}"
    if norm.startswith("serviceAccount:"):
        sa_email = norm.split(":", 1)[1]
        return f"principal://iam.googleapis.com/projects/-/serviceAccounts/{sa_email}"
    return norm


def resolve_default_principals(
    cfg: SandboxConfig, caller_email: str | None = None
) -> tuple[str, str]:
    """Return `(adminMembers, salesMembers)` strings, defaulting unset entries to caller."""
    admin_list = normalize_member_list(cfg.admin_members)
    sales_list = normalize_member_list(cfg.sales_members)

    if not admin_list or not sales_list:
        active = caller_email.strip() if caller_email else get_active_account()
        default_member = normalize_member(active)
        if not admin_list:
            admin_list = [default_member]
        if not sales_list:
            sales_list = [default_member]

    return ",".join(admin_list), ",".join(sales_list)


def discover_workspace_files(repo_dir: Path) -> list[tuple[str, bytes]]:
    """Collect Dataform project files from `repo_dir`, excluding `.git`/`node_modules`."""
    root = repo_dir.resolve()
    if not root.is_dir():
        raise FileNotFoundError(f"Dataform directory does not exist: {root}")

    collected: list[tuple[str, bytes]] = []
    for path in sorted(root.rglob("*")):
        if not path.is_file():
            continue
        rel = path.relative_to(root)
        parts = rel.parts
        if any(
            part in EXCLUDED_DIRS or part.startswith(".")
            for part in parts
        ):
            continue
        if len(parts) == 1:
            if parts[0] not in ROOT_DATAFORM_FILES:
                continue
        elif parts[0] not in ("includes", "definitions"):
            continue
        collected.append((rel.as_posix(), path.read_bytes()))

    if not any(rel == "workflow_settings.yaml" or rel == "dataform.json" for rel, _ in collected):
        raise ValueError(
            f"Directory {root} does not appear to be a valid Dataform project "
            "(missing workflow_settings.yaml or dataform.json)."
        )
    return collected


def build_compilation_config(
    cfg: SandboxConfig,
    *,
    batch_id: str | None = None,
    caller_email: str | None = None,
) -> dict[str, Any]:
    """Build Dataform `codeCompilationConfig` payload from `SandboxConfig`."""
    admin_members, sales_members = resolve_default_principals(cfg, caller_email=caller_email)
    first_admin = admin_members.split(",")[0]
    first_sales = sales_members.split(",")[0]
    effective_batch = batch_id or (
        f"turnkey-{dt.datetime.now(dt.timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"
    )

    return {
        "defaultDatabase": cfg.project_id,
        "defaultLocation": cfg.region,
        "defaultSchema": cfg.ds_silver,
        "assertionSchema": cfg.ds_assertions,
        "vars": {
            "batchId": effective_batch,
            "rawBucket": cfg.raw_bucket,
            "icebergBucket": cfg.iceberg_bucket,
            "sparkConnection": f"{cfg.region}.{cfg.spark_connection}",
            "geminiConnection": f"{cfg.region}.{cfg.gemini_connection}",
            "biglakeConnection": f"{cfg.region}.{cfg.biglake_connection}",
            "geminiEndpoint": "gemini-2.5-flash",
            "bronzeDataset": cfg.ds_bronze,
            "silverDataset": cfg.ds_silver,
            "goldDataset": cfg.ds_gold,
            "semanticDataset": cfg.ds_semantic,
            "shareDataset": cfg.ds_share,
            "aiDataset": cfg.ds_ai,
            "controlDataset": cfg.ds_control,
            "governanceDataset": cfg.ds_governance,
            "adminMembers": admin_members,
            "salesMembers": sales_members,
            "adminGroup": first_admin,
            "salesGroup": first_sales,
            "adminPrincipal": to_data_policy_principal(first_admin),
            "salesPrincipal": to_data_policy_principal(first_sales),
        },
    }


def select_stages(
    cfg: SandboxConfig, stages: Sequence[str] | None = None
) -> list[str]:
    """Return ordered stage tags, skipping `streaming` unless `cfg.with_streaming`."""
    requested = list(stages) if stages is not None else list(PIPELINE_STAGES)
    if not cfg.with_streaming:
        return [s for s in requested if s != "streaming"]
    return requested


def build_invocation_payload(compilation_result_name: str, stage: str) -> dict[str, Any]:
    """Construct a single-stage Dataform `workflowInvocations` REST payload."""
    return {
        "compilationResult": compilation_result_name,
        "invocationConfig": {
            "includedTags": [stage],
            "transitiveDependenciesIncluded": False,
        },
    }


class DataformClient:
    """Thin REST wrapper around Dataform v1beta1 workspace and workflow APIs."""

    def __init__(
        self,
        project_id: str,
        region: str,
        repository_id: str,
        token_provider: Callable[[], str] = get_access_token,
        session: requests.Session | None = None,
    ) -> None:
        self.project_id = project_id
        self.region = region
        self.repository_id = repository_id
        self._token_provider = token_provider
        self._session = session or requests.Session()
        self.parent = f"projects/{project_id}/locations/{region}"
        self.repo_name = f"{self.parent}/repositories/{repository_id}"

    def _headers(self) -> dict[str, str]:
        return {
            "Authorization": f"Bearer {self._token_provider()}",
            "Content-Type": "application/json",
        }

    def _request(
        self,
        method: str,
        path: str,
        body: dict[str, Any] | None = None,
        params: dict[str, str] | None = None,
    ) -> tuple[int, dict[str, Any]]:
        url = f"{DATAFORM_API_ROOT}/{path.lstrip('/')}"
        resp = self._session.request(
            method=method,
            url=url,
            headers=self._headers(),
            json=body,
            params=params,
            timeout=60,
        )
        try:
            data = resp.json() if resp.text else {}
        except ValueError:
            data = {"raw": resp.text}
        return resp.status_code, data

    def ensure_repository(self, cfg: SandboxConfig) -> str:
        """Create or update the Dataform repository with sandbox SA and guard label."""
        repo_body: dict[str, Any] = {
            "displayName": cfg.dataform_repo_id,
            "serviceAccount": cfg.dataform_sa_email,
            "labels": {cfg.guard_label_key: cfg.guard_label_value},
        }
        update_fields = ["serviceAccount", "labels"]
        if cfg.dataform_git_secret:
            secret_ver = cfg.dataform_git_secret
            if not secret_ver.startswith("projects/"):
                secret_ver = (
                    f"projects/{cfg.project_id}/secrets/{secret_ver}/versions/latest"
                )
            repo_body["gitRemoteSettings"] = {
                "url": cfg.dataform_git_url,
                "defaultBranch": cfg.dataform_git_branch,
                "authenticationTokenSecretVersion": secret_ver,
            }
            update_fields.append("gitRemoteSettings")

        code, body = self._request(
            "POST",
            f"{self.parent}/repositories",
            body=repo_body,
            params={"repositoryId": self.repository_id},
        )
        if code == 409:
            p_code, p_body = self._request(
                "PATCH",
                self.repo_name,
                body=repo_body,
                params={"updateMask": ",".join(update_fields)},
            )
            if p_code != 200:
                raise RuntimeError(
                    f"Failed to update Dataform repository {self.repo_name} "
                    f"(HTTP {p_code}): {p_body}"
                )
            return p_body.get("name", self.repo_name)
        if code != 200:
            raise RuntimeError(
                f"Failed to create Dataform repository {self.repo_name} "
                f"(HTTP {code}): {body}"
            )
        return body.get("name", self.repo_name)

    def ensure_workspace(self, workspace_id: str, *, recreate: bool = True) -> str:
        """Create a clean Dataform workspace (recreating stale workspaces by default)."""
        ws_name = f"{self.repo_name}/workspaces/{workspace_id}"
        code, body = self._request(
            "POST",
            f"{self.repo_name}/workspaces",
            body={},
            params={"workspaceId": workspace_id},
        )
        if code == 409 and recreate:
            del_code, del_body = self._request("DELETE", ws_name)
            if del_code not in (200, 204, 404):
                raise RuntimeError(
                    f"Failed to reset stale Dataform workspace {ws_name} "
                    f"(HTTP {del_code}): {del_body}"
                )
            code, body = self._request(
                "POST",
                f"{self.repo_name}/workspaces",
                body={},
                params={"workspaceId": workspace_id},
            )
        if code in (200, 409):
            return body.get("name", ws_name)
        raise RuntimeError(
            f"Failed to ensure Dataform workspace {ws_name} (HTTP {code}): {body}"
        )

    def write_file(self, workspace_name: str, rel_path: str, content: bytes) -> None:
        """Upload a single file into the Dataform workspace via `:writeFile`."""
        payload = {
            "path": rel_path,
            "contents": base64.b64encode(content).decode("ascii"),
        }
        code, body = self._request("POST", f"{workspace_name}:writeFile", body=payload)
        if code != 200:
            raise RuntimeError(
                f"Dataform writeFile failed for {rel_path!r} (HTTP {code}): {body}"
            )

    def install_npm_packages(self, workspace_name: str) -> None:
        """Install NPM dependencies in the Dataform workspace."""
        code, body = self._request(
            "POST", f"{workspace_name}:installNpmPackages", body={}
        )
        if code != 200:
            raise RuntimeError(
                f"Dataform installNpmPackages failed (HTTP {code}): {body}"
            )

    def compile_workspace(
        self, workspace_name: str, compilation_config: dict[str, Any]
    ) -> dict[str, Any]:
        """Compile `workspace_name` and fail closed on any `compilationErrors`."""
        payload = {
            "workspace": workspace_name,
            "codeCompilationConfig": compilation_config,
        }
        code, body = self._request(
            "POST", f"{self.repo_name}/compilationResults", body=payload
        )
        if code != 200:
            raise RuntimeError(
                f"Dataform compile failed (HTTP {code}): {body}"
            )
        errors = body.get("compilationErrors") or []
        if errors:
            raise RuntimeError(
                f"Dataform compilation returned {len(errors)} error(s): {errors[:5]}"
            )
        return body

    def invoke_stage(self, compilation_result_name: str, stage: str) -> dict[str, Any]:
        """Execute a single Dataform stage tag and poll until SUCCEEDED."""
        payload = build_invocation_payload(compilation_result_name, stage)
        code, body = self._request(
            "POST", f"{self.repo_name}/workflowInvocations", body=payload
        )
        if code != 200:
            raise RuntimeError(
                f"Failed to start Dataform stage {stage!r} (HTTP {code}): {body}"
            )
        inv_name = body["name"]
        deadline = time.monotonic() + WORKFLOW_POLL_TIMEOUT_S
        while True:
            g_code, g_body = self._request("GET", inv_name)
            state = g_body.get("state", "STATE_UNSPECIFIED") if g_code == 200 else "UNKNOWN"
            if state == "SUCCEEDED":
                return g_body
            if state in ("FAILED", "CANCELLED"):
                _, actions_body = self._request("GET", f"{inv_name}:query")
                failed_actions = [
                    a
                    for a in actions_body.get("workflowInvocationActions", [])
                    if a.get("state") in ("FAILED", "CANCELLED")
                ]
                raise RuntimeError(
                    f"Dataform stage {stage!r} ended in state={state} ({inv_name}). "
                    f"Failed actions: {failed_actions[:5]}"
                )
            if time.monotonic() >= deadline:
                raise TimeoutError(
                    f"Dataform stage {stage!r} timed out after {WORKFLOW_POLL_TIMEOUT_S}s ({inv_name})."
                )
            time.sleep(WORKFLOW_POLL_INTERVAL_S)


def _clone_public_repo(git_url: str, branch: str, dest_dir: Path) -> None:
    cmd = [
        "git",
        "clone",
        "--depth",
        "1",
        "--branch",
        branch,
        git_url,
        str(dest_dir),
    ]
    res = subprocess.run(cmd, capture_output=True, text=True, check=False)
    if res.returncode != 0:
        raise RuntimeError(
            f"Failed to clone Dataform repository {git_url} (branch={branch}): "
            f"{res.stderr.strip()}"
        )


def run_dataform_pipeline(
    cfg: SandboxConfig,
    *,
    stages: Sequence[str] | None = None,
    batch_id: str | None = None,
    caller_email: str | None = None,
    client: DataformClient | None = None,
) -> dict[str, Any]:
    """Upload Dataform SQLX files to a workspace, compile, and run stages sequentially."""
    df_client = client or DataformClient(
        cfg.project_id, cfg.region, cfg.dataform_repo_id
    )

    with tempfile.TemporaryDirectory(prefix="airport-dataform-") as tmp_dir:
        if cfg.dataform_dir:
            repo_dir = Path(cfg.dataform_dir)
        else:
            repo_dir = Path(tmp_dir) / "repo"
            print(
                f">> Cloning Dataform repo {cfg.dataform_git_url} "
                f"(branch={cfg.dataform_git_branch})..."
            )
            _clone_public_repo(cfg.dataform_git_url, cfg.dataform_git_branch, repo_dir)

        files = discover_workspace_files(repo_dir)
        print(f">> Discovered {len(files)} Dataform workspace file(s) from {repo_dir}")

        repo_name = df_client.ensure_repository(cfg)
        ws_name = df_client.ensure_workspace(cfg.dataform_workspace_id)
        print(f">> Uploading files into workspace {ws_name}...")
        for rel_path, content in files:
            df_client.write_file(ws_name, rel_path, content)

        if any(rel == "package.json" for rel, _ in files):
            print(">> Installing Dataform NPM packages...")
            df_client.install_npm_packages(ws_name)

    comp_config = build_compilation_config(
        cfg, batch_id=batch_id, caller_email=caller_email
    )
    print(">> Compiling Dataform workspace...")
    comp_res = df_client.compile_workspace(ws_name, comp_config)
    comp_name = comp_res["name"]
    print(f"   - Compilation succeeded: {comp_name}")

    ordered_stages = select_stages(cfg, stages=stages)
    invocations: list[dict[str, str]] = []
    for stage in ordered_stages:
        print(f">> Invoking Dataform stage [{stage}]...")
        inv = df_client.invoke_stage(comp_name, stage)
        invocations.append({"stage": stage, "name": inv["name"], "state": inv["state"]})
        print(f"   - Stage [{stage}] SUCCEEDED ({inv['name'].rsplit('/', 1)[-1]})")

    return {
        "repository": repo_name,
        "workspace": ws_name,
        "compilation_result": comp_name,
        "stages": invocations,
    }
