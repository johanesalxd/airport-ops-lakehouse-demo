"""Unit tests for SandboxConfig, precedence, mTLS cleanup, and Dataplex helpers."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import pytest

from airport_ops_demo.sandbox import config as sandbox_config
from airport_ops_demo.sandbox import infra
from airport_ops_demo.sandbox.config import (
    SandboxConfig,
    create_authorized_session,
    load_config,
    parse_gcloud_json,
    parse_gcloud_value,
    strip_mtls_noise,
)
from scripts import generate_data_insights, generate_data_quality


def test_sandbox_config_defaults_and_properties() -> None:
    cfg = SandboxConfig(project_id="example-lakehouse-sandbox", project_number="1234567890")
    assert cfg.subnet == "sandbox-pga-us-central1"
    assert cfg.raw_bucket == "airport-ops-demo-1234567890"
    assert cfg.iceberg_bucket == "airport-ops-iceberg-1234567890"
    assert cfg.biglake_connection == "default-us-central1"
    assert cfg.consumer_project == "example-lakehouse-sandbox"
    assert (
        cfg.dataform_sa_email
        == "dataform-airport@example-lakehouse-sandbox.iam.gserviceaccount.com"
    )
    assert (
        cfg.spark_runner_sa_email
        == "sa-spark-sandbox-runner@example-lakehouse-sandbox.iam.gserviceaccount.com"
    )
    assert len(cfg.all_datasets) == 10
    assert "airport_bronze" in cfg.all_datasets
    assert "airport_governance" in cfg.all_datasets
    assert "demo_scratch" in cfg.all_datasets


def test_load_config_precedence_and_custom_network_detection(tmp_path: Path) -> None:
    env_file = tmp_path / ".env"
    env_file.write_text(
        (
            "PROJECT_ID=env-file-project\n"
            "PROJECT_NUMBER=1111111111\n"
            "REGION=europe-west1\n"
            "RESERVATION_MAX_SLOTS=100\n"
            "WITH_STREAMING=true\n"
        ),
        encoding="utf-8",
    )

    cfg = load_config(
        env_file=env_file,
        environ={"REGION": "us-east4", "NETWORK": "shared-vpc"},
        overrides={"project_id": "cli-override-project", "project_number": "2222222222"},
        resolve_project_number=False,
    )
    assert cfg.project_id == "cli-override-project"
    assert cfg.project_number == "2222222222"
    assert cfg.region == "us-east4"
    assert cfg.network == "shared-vpc"
    assert cfg.custom_network_provided is True
    assert cfg.reservation_max_slots == 100
    assert cfg.with_streaming is True


def test_strip_mtls_noise_and_parsers() -> None:
    noisy_val = (
        "Created enterprise-certificate-proxy configuration file [/tmp/cert.json].\n"
        "dummy-oauth-token-fixture\n"
    )
    assert strip_mtls_noise(noisy_val) == "dummy-oauth-token-fixture"
    assert parse_gcloud_value(noisy_val) == "dummy-oauth-token-fixture"

    noisy_json = (
        "Created enterprise-certificate-proxy configuration file [/tmp/cert.json].\n"
        '{"projectNumber": "1234567890"}'
    )
    assert parse_gcloud_json(noisy_json) == {"projectNumber": "1234567890"}


def test_dataplex_scripts_strip_mtls_and_attach_labels(monkeypatch: pytest.MonkeyPatch) -> None:
    fake_token_proc = mock.Mock(
        returncode=0,
        stdout=(
            "Created enterprise-certificate-proxy configuration file [/tmp/cert.json].\n"
            "dummy-oauth-token-fixture\n"
        ),
        stderr="",
    )
    monkeypatch.setattr(generate_data_insights.subprocess, "run", lambda *a, **kw: fake_token_proc)
    assert generate_data_insights.access_token() == "dummy-oauth-token-fixture"

    fake_ls_proc = mock.Mock(
        returncode=0,
        stdout=(
            "Created enterprise-certificate-proxy configuration file [/tmp/cert.json].\n"
            '[{"type": "TABLE", "tableReference": {"tableId": "gold_flight_turnaround_kpis"}}]'
        ),
        stderr="",
    )
    monkeypatch.setattr(generate_data_insights.subprocess, "run", lambda *a, **kw: fake_ls_proc)
    assert generate_data_insights.list_objects("example-lakehouse-sandbox", "airport_gold") == [
        ("TABLE", "gold_flight_turnaround_kpis")
    ]

    monkeypatch.setattr(
        generate_data_insights.subprocess,
        "run",
        lambda *a, **kw: mock.Mock(returncode=1, stdout="", stderr="bq update denied"),
    )
    assert (
        generate_data_insights.bq_set_labels(
            "example-lakehouse-sandbox:airport_gold.t1", {"k": "v"}, strict=True
        )
        is False
    )

    captured_specs: list[tuple[str, dict]] = []

    class FakeDataplex:
        def __init__(self, project: str, location: str) -> None:
            self.project = project
            self.location = location

        def refresh_token(self) -> None:
            pass

        def ensure_scan(self, scan_id: str, spec: dict, update_mask: str | None = None) -> bool:
            captured_specs.append((scan_id, spec))
            return spec.get("type") == "DATA_PROFILE"

        def run_and_wait(self, scan_id: str, action_label: str) -> bool:
            return True

    monkeypatch.setenv("PROJECT_ID", "example-lakehouse-sandbox")
    monkeypatch.setenv("REGION", "us-central1")
    monkeypatch.setenv("DS_SILVER", "airport_silver")
    monkeypatch.setenv("DS_GOLD", "airport_gold")
    monkeypatch.setenv("DS_SEMANTIC", "airport_semantic")
    monkeypatch.setenv("GUARD_LABEL_KEY", "sandbox")
    monkeypatch.setenv("GUARD_LABEL_VALUE", "airport-ops")
    monkeypatch.setattr(generate_data_insights, "Dataplex", FakeDataplex)
    monkeypatch.setattr(
        generate_data_insights,
        "list_objects",
        lambda _p, ds: [("TABLE", "tbl_a")] if ds == "airport_gold" else [],
    )
    monkeypatch.setattr(generate_data_insights, "bq_set_labels", lambda *a, **kw: True)
    monkeypatch.setattr(generate_data_insights.sys, "argv", ["generate_data_insights.py"])
    # DATA_PROFILE succeeds with guard label; DATA_DOCUMENTATION fails non-fatally -> exit 0.
    assert generate_data_insights.main() == 0
    assert captured_specs[0][1]["labels"] == {"sandbox": "airport-ops"}

    monkeypatch.setattr(
        generate_data_quality.subprocess,
        "run",
        lambda *a, **kw: mock.Mock(
            returncode=0,
            stdout=(
                "Created enterprise-certificate-proxy configuration file [/tmp/cert.json].\n"
                '{"schema":{"fields":[{"name":"flight_id"}]}}'
            ),
            stderr="",
        ),
    )
    assert (
        generate_data_quality.verify_table_columns(
            "example-lakehouse-sandbox",
            "airport_silver",
            "slv_flights",
            [{"name": "col_present", "column": "flight_id"}],
        )
        is True
    )


def test_dataset_iam_idempotency_normalizes_legacy_roles(monkeypatch: pytest.MonkeyPatch) -> None:
    assert infra.canonical_dataset_role("roles/bigquery.dataViewer") == "READER"
    assert infra.canonical_dataset_role("roles/bigquery.dataEditor") == "WRITER"
    assert infra.canonical_dataset_role("roles/bigquery.dataOwner") == "OWNER"
    assert (
        infra.dataset_access_entry_matches(
            {"userByEmail": "sa@example.iam.gserviceaccount.com", "role": "WRITER"},
            entry_key="userByEmail",
            entry_val="sa@example.iam.gserviceaccount.com",
            role="roles/bigquery.dataEditor",
        )
        is True
    )
    assert (
        infra.dataset_access_entry_matches(
            {
                "userByEmail": "sa@example.iam.gserviceaccount.com",
                "role": "WRITER",
                "condition": {"expression": "true"},
            },
            entry_key="userByEmail",
            entry_val="sa@example.iam.gserviceaccount.com",
            role="roles/bigquery.dataEditor",
        )
        is False
    )

    monkeypatch.setattr(infra, "get_access_token", lambda: "dummy-token")
    monkeypatch.setattr(
        infra.requests,
        "get",
        lambda *a, **kw: mock.Mock(
            status_code=200,
            json=lambda: {
                "access": [
                    {
                        "userByEmail": "dataform@example-lakehouse-sandbox.iam.gserviceaccount.com",
                        "role": "WRITER",
                    }
                ]
            },
        ),
    )
    patch_spy = mock.Mock()
    monkeypatch.setattr(infra.requests, "patch", patch_spy)
    infra._ensure_dataset_iam_member(
        "example-lakehouse-sandbox",
        "airport_silver",
        "serviceAccount:dataform@example-lakehouse-sandbox.iam.gserviceaccount.com",
        "roles/bigquery.dataEditor",
    )
    patch_spy.assert_not_called()


def test_stamp_project_guard_label_uses_crm_v3_patch_and_polls_lro(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg = SandboxConfig(project_id="example-lakehouse-sandbox", project_number="1234567890")
    monkeypatch.setattr(infra, "get_access_token", lambda: "dummy-token")
    monkeypatch.setattr(infra.time, "sleep", lambda _s: None)

    get_calls: list[str] = []
    patch_calls: list[dict[str, object]] = []

    def fake_get(url: str, **kwargs: object) -> mock.Mock:
        get_calls.append(url)
        if url.endswith("/projects/example-lakehouse-sandbox"):
            return mock.Mock(
                status_code=200,
                json=lambda: {"labels": {"env": "dev"}, "etag": "etag-1"},
            )
        assert url.endswith("/operations/lp.123")
        return mock.Mock(status_code=200, json=lambda: {"name": "operations/lp.123", "done": True})

    def fake_patch(url: str, **kwargs: object) -> mock.Mock:
        patch_calls.append({"url": url, **kwargs})
        return mock.Mock(
            status_code=200,
            json=lambda: {"name": "operations/lp.123", "done": False},
        )

    monkeypatch.setattr(infra.requests, "get", fake_get)
    monkeypatch.setattr(infra.requests, "patch", fake_patch)

    infra._stamp_project_guard_label(cfg)
    assert len(patch_calls) == 1
    assert patch_calls[0]["params"] == {"updateMask": "labels"}
    assert patch_calls[0]["json"] == {
        "labels": {"env": "dev", "sandbox": "airport-ops"},
        "etag": "etag-1",
    }
    assert any(u.endswith("/operations/lp.123") for u in get_calls)


def test_ensure_bucket_applies_labels_via_update_after_create(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg = SandboxConfig(project_id="example-lakehouse-sandbox", project_number="1234567890")
    cmds: list[list[str]] = []

    def fake_run_cmd(cmd: list[str], *, check: bool = True, **kwargs: object) -> mock.Mock:
        cmds.append(cmd)
        if cmd[:4] == ["gcloud", "storage", "buckets", "describe"]:
            return mock.Mock(returncode=1, stdout="", stderr="not found")
        return mock.Mock(returncode=0, stdout="", stderr="")

    monkeypatch.setattr(infra, "run_cmd", fake_run_cmd)
    infra._ensure_bucket(cfg, cfg.iceberg_bucket, enable_autoclass=True)

    assert len(cmds) == 3
    create_cmd = cmds[1]
    update_cmd = cmds[2]
    assert create_cmd[:4] == ["gcloud", "storage", "buckets", "create"]
    assert not any(arg.startswith("--labels=") for arg in create_cmd)
    assert "--enable-autoclass" in create_cmd
    assert update_cmd[:4] == ["gcloud", "storage", "buckets", "update"]
    assert "--update-labels=sandbox=airport-ops" in update_cmd


def test_create_authorized_session_anchors_quota_project(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_creds = mock.Mock()
    quota_creds = mock.Mock()
    fake_creds.with_quota_project.return_value = quota_creds
    monkeypatch.setattr(sandbox_config.google.auth, "default", lambda scopes=None: (fake_creds, None))

    captured_creds: list[object] = []

    class FakeSession:
        def __init__(self, creds: object) -> None:
            captured_creds.append(creds)
            self.headers: dict[str, str] = {}

    monkeypatch.setattr(sandbox_config, "AuthorizedSession", FakeSession)
    sess = create_authorized_session("example-lakehouse-sandbox")
    fake_creds.with_quota_project.assert_called_once_with("example-lakehouse-sandbox")
    assert captured_creds == [quota_creds]
    assert sess.headers["x-goog-user-project"] == "example-lakehouse-sandbox"


def test_analytics_hub_setup_sets_quota_project_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cfg = SandboxConfig(project_id="example-lakehouse-sandbox", project_number="1234567890")
    monkeypatch.setattr(infra, "get_active_account", lambda: "tester@example.com")
    monkeypatch.setattr(infra, "get_access_token", lambda: "dummy-token")
    monkeypatch.setattr(
        infra.requests,
        "get",
        lambda *a, **kw: mock.Mock(status_code=200, json=lambda: {"access": []}),
    )
    monkeypatch.setattr(
        infra.requests,
        "patch",
        lambda *a, **kw: mock.Mock(status_code=200, text=""),
    )

    captured_opts: list[object] = []
    fake_ah = mock.Mock()
    fake_ah.create_data_exchange.return_value = SimpleNamespace(
        name="projects/example-lakehouse-sandbox/locations/us-central1/dataExchanges/ex"
    )
    fake_ah.create_listing.return_value = SimpleNamespace(
        name="projects/example-lakehouse-sandbox/locations/us-central1/dataExchanges/ex/listings/ls"
    )

    def fake_ah_cls(*, client_options: object = None, **kwargs: object) -> mock.Mock:
        captured_opts.append(client_options)
        return fake_ah

    monkeypatch.setattr(infra.bigquery_analyticshub_v1, "AnalyticsHubServiceClient", fake_ah_cls)
    fake_bq = mock.Mock()
    fake_bq.query.return_value.result.return_value = [{"row_count": 12}]
    monkeypatch.setattr(infra.bigquery, "Client", lambda **kw: fake_bq)

    res = infra._setup_analytics_hub_showcase(cfg)
    assert res["linked_dataset"] == "example-lakehouse-sandbox:bu_consumer_ops"
    assert len(captured_opts) == 1
    assert getattr(captured_opts[0], "quota_project_id", None) == "example-lakehouse-sandbox"
