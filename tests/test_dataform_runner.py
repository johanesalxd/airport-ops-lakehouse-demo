"""Unit tests for Dataform REST runner and CLI governance/demo guards."""

from __future__ import annotations

import sys
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import pytest

from airport_ops_demo import sandbox
from airport_ops_demo.sandbox import cli
from airport_ops_demo.sandbox.config import SandboxConfig
from airport_ops_demo.sandbox.dataform_runner import (
    PIPELINE_STAGES,
    DataformClient,
    build_compilation_config,
    build_invocation_payload,
    discover_workspace_files,
    normalize_member,
    resolve_default_principals,
    run_dataform_pipeline,
    select_stages,
    to_data_policy_principal,
)


def _sample_cfg(**kwargs: object) -> SandboxConfig:
    defaults: dict[str, object] = {
        "project_id": "example-lakehouse-sandbox",
        "project_number": "1234567890",
        "region": "us-central1",
    }
    defaults.update(kwargs)
    return SandboxConfig(**defaults)  # type: ignore[arg-type]


def test_discover_workspace_files_filters_non_dataform_paths(tmp_path: Path) -> None:
    (tmp_path / "workflow_settings.yaml").write_text("defaultLocation: us-central1\n")
    (tmp_path / "package.json").write_text("{}\n")
    (tmp_path / "README.md").write_text("# Ignore me\n")
    (tmp_path / ".git").mkdir()
    (tmp_path / ".git" / "HEAD").write_text("ref: refs/heads/main\n")
    (tmp_path / "node_modules" / "pkg").mkdir(parents=True)
    (tmp_path / "node_modules" / "pkg" / "index.js").write_text("")
    (tmp_path / "includes").mkdir()
    (tmp_path / "includes" / "principals.js").write_text("module.exports = {};\n")
    (tmp_path / "definitions" / "bronze").mkdir(parents=True)
    (tmp_path / "definitions" / "bronze" / "brz_baggage_events.sqlx").write_text("SELECT 1\n")

    files = dict(discover_workspace_files(tmp_path))
    assert sorted(files) == [
        "definitions/bronze/brz_baggage_events.sqlx",
        "includes/principals.js",
        "package.json",
        "workflow_settings.yaml",
    ]


def test_principal_normalization_and_data_policy_syntax() -> None:
    assert normalize_member("alice@example.com") == "user:alice@example.com"
    assert (
        normalize_member("runner@example-lakehouse-sandbox.iam.gserviceaccount.com")
        == "serviceAccount:runner@example-lakehouse-sandbox.iam.gserviceaccount.com"
    )
    assert to_data_policy_principal("alice@example.com") == "principal://goog/subject/alice@example.com"
    assert (
        to_data_policy_principal("group:airport-admins@example.com")
        == "principalSet://goog/group/airport-admins@example.com"
    )
    assert (
        to_data_policy_principal(
            "runner@example-lakehouse-sandbox.iam.gserviceaccount.com"
        )
        == "principal://iam.googleapis.com/projects/-/serviceAccounts/"
        "runner@example-lakehouse-sandbox.iam.gserviceaccount.com"
    )

    cfg = _sample_cfg()
    admin_m, sales_m = resolve_default_principals(cfg, caller_email="tester@example.com")
    assert admin_m == "user:tester@example.com"
    assert sales_m == "user:tester@example.com"

    comp = build_compilation_config(
        _sample_cfg(
            admin_members="group:admins@example.com, alice@example.com",
            sales_members="bob@example.com",
        ),
        batch_id="batch-1",
        caller_email="tester@example.com",
    )
    vars_dict = comp["vars"]
    assert vars_dict["icebergBucket"] == "airport-ops-iceberg-1234567890"
    assert vars_dict["adminMembers"] == "group:admins@example.com,user:alice@example.com"
    assert vars_dict["salesMembers"] == "user:bob@example.com"
    assert vars_dict["adminGroup"] == "group:admins@example.com"
    assert vars_dict["adminPrincipal"] == "principalSet://goog/group/admins@example.com"
    assert vars_dict["salesPrincipal"] == "principal://goog/subject/bob@example.com"


def test_select_stages_skips_streaming_by_default() -> None:
    cfg = _sample_cfg(with_streaming=False)
    assert select_stages(cfg) == list(PIPELINE_STAGES)
    assert select_stages(cfg, [*PIPELINE_STAGES, "streaming"]) == list(PIPELINE_STAGES)

    cfg_stream = _sample_cfg(with_streaming=True)
    assert "streaming" in select_stages(cfg_stream, [*PIPELINE_STAGES, "streaming"])

    payload = build_invocation_payload("projects/p/locations/r/repositories/repo/compilationResults/c", "bronze")
    assert payload["invocationConfig"] == {
        "includedTags": ["bronze"],
        "transitiveDependenciesIncluded": False,
    }


def test_run_dataform_pipeline_executes_9_stages_in_order(tmp_path: Path) -> None:
    (tmp_path / "workflow_settings.yaml").write_text("defaultLocation: us-central1\n")
    (tmp_path / "package.json").write_text("{}\n")

    fake_client = mock.Mock()
    fake_client.ensure_repository.return_value = "projects/p/locations/us-central1/repositories/repo"
    fake_client.ensure_workspace.return_value = "projects/p/locations/us-central1/repositories/repo/workspaces/ws"
    fake_client.compile_workspace.return_value = {"name": "comp-123"}
    fake_client.invoke_stage.side_effect = [
        {"name": f"inv-{stage}", "state": "SUCCEEDED"} for stage in PIPELINE_STAGES
    ]

    cfg = _sample_cfg(dataform_dir=str(tmp_path))
    result = run_dataform_pipeline(
        cfg, batch_id="b1", caller_email="tester@example.com", client=fake_client
    )

    assert len(result["stages"]) == len(PIPELINE_STAGES)
    assert [inv["stage"] for inv in result["stages"]] == list(PIPELINE_STAGES)
    assert fake_client.write_file.call_count == 2
    fake_client.install_npm_packages.assert_called_once()
    fake_client.compile_workspace.assert_called_once()


def test_cli_project_flags_and_w3_probe_fail_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    parser = cli.build_parser()
    ns_before = parser.parse_args(["--project", "proj-a", "up"])
    ns_after = parser.parse_args(["up", "--project-id", "proj-b"])
    assert ns_before.project_id == "proj-a"
    assert ns_after.project_id == "proj-b"

    assert cli.is_w3_probe_passing({"status": "BLOCKED", "positive_control_ok": True}) is True
    assert cli.is_w3_probe_passing({"status": "ALLOWED", "positive_control_ok": True}) is False
    assert cli.is_w3_probe_passing({"status": "BLOCKED", "positive_control_ok": False}) is False

    monkeypatch.setattr(
        cli,
        "load_config",
        lambda **kw: _sample_cfg(),
    )
    fake_gov = SimpleNamespace(
        probe_override=lambda cfg: {"status": "ALLOWED", "positive_control_ok": True}
    )
    monkeypatch.setattr(sandbox, "governance", fake_gov, raising=False)
    monkeypatch.setitem(sys.modules, "airport_ops_demo.sandbox.governance", fake_gov)
    assert cli.main(["demo", "w3-probe", "--json"]) == 1

    fake_gov_pass = SimpleNamespace(
        probe_override=lambda cfg: {"status": "BLOCKED", "positive_control_ok": True}
    )
    monkeypatch.setattr(sandbox, "governance", fake_gov_pass, raising=False)
    monkeypatch.setitem(sys.modules, "airport_ops_demo.sandbox.governance", fake_gov_pass)
    assert cli.main(["demo", "w3-probe", "--json"]) == 0

    rendered = cli.render_sql_template(
        "SELECT '${PROJECT_ID}', '${REGION}', '${RESERVATION_ID}', '${DS_CONTROL}'",
        _sample_cfg(),
    )
    assert rendered == "SELECT 'example-lakehouse-sandbox', 'us-central1', 'sandbox-elt-cap', 'airport_ops_control'"


def test_ensure_workspace_recreates_on_409() -> None:
    client = DataformClient(
        "example-lakehouse-sandbox",
        "us-central1",
        "repo",
        token_provider=lambda: "dummy",
    )
    calls: list[tuple[str, str]] = []

    def fake_request(method: str, path: str, **kwargs: object) -> tuple[int, dict[str, str]]:
        calls.append((method, path))
        if len(calls) == 1:
            return 409, {"error": "already exists"}
        if method == "DELETE":
            return 200, {}
        return 200, {"name": f"{client.repo_name}/workspaces/ws"}

    with mock.patch.object(client, "_request", side_effect=fake_request):
        ws_name = client.ensure_workspace("ws")

    assert ws_name == f"{client.repo_name}/workspaces/ws"
    assert calls == [
        ("POST", f"{client.repo_name}/workspaces"),
        ("DELETE", f"{client.repo_name}/workspaces/ws"),
        ("POST", f"{client.repo_name}/workspaces"),
    ]
