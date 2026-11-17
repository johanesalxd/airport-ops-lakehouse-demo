"""Tests for fail-closed stateless teardown ($0.00/hr) and live/zero-cost verifiers."""

from __future__ import annotations

from typing import Any

import pytest

from airport_ops_demo.sandbox.config import SandboxConfig
from airport_ops_demo.sandbox.teardown import teardown_sandbox, verify_sandbox


class _FakeResponse:
    def __init__(self, status_code: int, body: dict[str, Any] | None = None, text: str = "") -> None:
        self.status_code = status_code
        self._body = body
        self.text = text if text else ("" if body is None else "{}")

    def json(self) -> dict[str, Any]:
        return self._body or {}


class _FakeBQJob:
    def __init__(self, rows: list[dict[str, Any]] | None = None) -> None:
        self._rows = rows or []

    def result(self) -> list[dict[str, Any]]:
        return self._rows


class _FakeBQClient:
    def __init__(self, query_fn: Any | None = None) -> None:
        self._query_fn = query_fn
        self.sqls: list[str] = []

    def query(self, sql: str, job_config: Any = None) -> _FakeBQJob:
        self.sqls.append(sql)
        if self._query_fn:
            return _FakeBQJob(self._query_fn(sql))
        return _FakeBQJob()


def _make_cfg(*, custom_network: bool = False) -> SandboxConfig:
    return SandboxConfig(
        project_id="sandbox-test-proj",
        project_number="987654321",
        region="us-central1",
        custom_network_provided=custom_network,
    )


def test_teardown_refuses_mismatched_confirm_or_missing_label() -> None:
    cfg = _make_cfg()

    class _NoLabelHTTP:
        def request(self, method: str, url: str, **kwargs: Any) -> _FakeResponse:
            if url.endswith("/v3/projects/sandbox-test-proj"):
                return _FakeResponse(200, {"name": "projects/987654321", "labels": {"env": "prod"}})
            raise AssertionError(f"Guard failed to stop before mutating: {method} {url}")

    with pytest.raises(RuntimeError, match="does not match"):
        teardown_sandbox(cfg, confirm_project="wrong-proj", http_session=_NoLabelHTTP(), bq_client=_FakeBQClient())

    with pytest.raises(RuntimeError, match="guard label"):
        teardown_sandbox(cfg, confirm_project="sandbox-test-proj", http_session=_NoLabelHTTP(), bq_client=_FakeBQClient())


def test_teardown_dry_run_makes_zero_mutations() -> None:
    cfg = _make_cfg()
    mutations: list[tuple[str, str]] = []

    class _DryHTTP:
        def request(self, method: str, url: str, **kwargs: Any) -> _FakeResponse:
            if method in ("DELETE", "PATCH") or ":setIamPolicy" in url:
                mutations.append((method, url))
            if url.endswith("/v3/projects/sandbox-test-proj"):
                return _FakeResponse(200, {"name": "projects/987654321", "labels": {"sandbox": "airport-ops"}})
            if url.endswith("/reservations/sandbox-elt-cap"):
                return _FakeResponse(200, {"name": "res-1"})
            if url.endswith("/reservations/sandbox-elt-cap/assignments"):
                return _FakeResponse(200, {"assignments": [{"name": "a-1"}]})
            if "/v3/projects/sandbox-test-proj:getIamPolicy" in url:
                return _FakeResponse(200, {"version": 3, "bindings": []})
            if "/datasets/airport_gold" in url:
                return _FakeResponse(200, {"id": "airport_gold"})
            return _FakeResponse(404)

    bq = _FakeBQClient()
    res = teardown_sandbox(cfg, confirm_project="sandbox-test-proj", dry_run=True, http_session=_DryHTTP(), bq_client=bq)
    assert res["dry_run"] is True
    assert mutations == []
    assert bq.sqls == []
    assert "a-1" in res["planned"]
    assert "dataset:sandbox-test-proj.airport_gold" in res["planned"]


def test_teardown_scoped_cleanup_preserves_unrelated_resources_and_guard_label() -> None:
    cfg = _make_cfg()
    events: list[str] = []
    deleted_project_label = False

    class _ScopedHTTP:
        def request(self, method: str, url: str, **kwargs: Any) -> _FakeResponse:
            nonlocal deleted_project_label
            if method in ("PATCH", "DELETE") and url.endswith("/v3/projects/sandbox-test-proj"):
                deleted_project_label = True
                return _FakeResponse(200, {})
            if method == "GET" and url.endswith("/v3/projects/sandbox-test-proj"):
                return _FakeResponse(200, {"name": "projects/987654321", "labels": {"sandbox": "airport-ops"}})
            if "/environments/dev-airflow" in url:
                return _FakeResponse(404)
            if "/notebookRuntimes" in url or "/notebookRuntimeTemplates" in url:
                return _FakeResponse(200, {})
            if "/sessions" in url:
                return _FakeResponse(200, {"sessions": []})
            # Dataform: only cfg.dataform_repo_id deleted, workspaces BEFORE repo
            if "/repositories/airport-ops-lakehouse-dataform/workspaces" in url and method == "GET":
                return _FakeResponse(200, {"workspaces": [{"name": "projects/sandbox-test-proj/locations/us-central1/repositories/airport-ops-lakehouse-dataform/workspaces/turnkey-sandbox"}]})
            if "/workspaces/turnkey-sandbox" in url and method == "DELETE":
                events.append("del_df_ws")
                return _FakeResponse(200, {})
            if "/repositories/airport-ops-lakehouse-dataform?force=true" in url and method == "DELETE":
                events.append("del_df_repo")
                return _FakeResponse(200, {})
            if "/repositories/airport-ops-lakehouse-dataform" in url and method == "GET":
                return _FakeResponse(200, {"name": "df-repo"})
            # Dataplex: skip ewallet unrelated scan, delete sandbox-labeled scan
            if "/dataScans" in url and method == "GET":
                return _FakeResponse(
                    200,
                    {
                        "dataScans": [
                            {"name": "scans/doc-ewallet", "data": {"resource": "//bigquery.googleapis.com/projects/sandbox-test-proj/datasets/ewallet_provider/tables/t1"}},
                            {"name": "scans/dq-fct-flight", "labels": {"sandbox": "airport-ops"}, "data": {"resource": "//bigquery.googleapis.com/projects/sandbox-test-proj/datasets/airport_gold/tables/fct_flight"}},
                        ]
                    },
                )
            if "/dataScans/dq-fct-flight" in url or "scans/dq-fct-flight" in url:
                events.append("del_dataplex_sandbox")
                return _FakeResponse(200, {"done": True})
            if "ewallet" in url:
                raise AssertionError("Must NOT touch unrelated Dataplex scan!")
            # Pub/Sub: preserve unrelated topic, delete baggage-*
            if url.endswith("/topics") and method == "GET":
                return _FakeResponse(
                    200,
                    {
                        "topics": [
                            {"name": "projects/sandbox-test-proj/topics/demurrage-alerts"},
                            {"name": "projects/sandbox-test-proj/topics/baggage-events"},
                        ]
                    },
                )
            if url.endswith("/subscriptions") and method == "GET":
                return _FakeResponse(200, {"subscriptions": []})
            if "demurrage-alerts" in url:
                raise AssertionError("Must NOT touch unrelated Pub/Sub topic!")
            if url.endswith("/topics/baggage-events") and method == "DELETE":
                events.append("del_pubsub_baggage")
                return _FakeResponse(200, {})
            # GCS soft-delete zeroed BEFORE object version purge BEFORE bucket delete
            if "/storage/v1/b?project=" in url and method == "GET":
                return _FakeResponse(200, {"items": [{"name": "airport-ops-demo-987654321"}, {"name": "unrelated-customer-bucket"}]})
            if "/storage/v1/b/unrelated" in url:
                raise AssertionError("Must NOT touch unrelated bucket!")
            if url.endswith("/storage/v1/b/airport-ops-demo-987654321") and method == "GET":
                return _FakeResponse(200, {"name": "airport-ops-demo-987654321"})
            if url.endswith("/storage/v1/b/airport-ops-demo-987654321") and method == "PATCH":
                assert kwargs["json"] == {"softDeletePolicy": {"retentionDurationSeconds": 0}}
                events.append("gcs_soft_delete_zero")
                return _FakeResponse(200, {})
            if url.endswith("/airport-ops-demo-987654321/o?versions=true") and method == "GET":
                return _FakeResponse(200, {"items": [{"name": "raw/f.parquet", "generation": "42"}]})
            if "/o/raw%2Ff.parquet?generation=42" in url and method == "DELETE":
                events.append("gcs_del_obj")
                return _FakeResponse(204)
            if url.endswith("/storage/v1/b/airport-ops-demo-987654321") and method == "DELETE":
                events.append("gcs_del_bucket")
                return _FakeResponse(204)
            # Project IAM strips tester + SA tombstones, keeps owner
            if ":getIamPolicy" in url:
                return _FakeResponse(
                    200,
                    {
                        "version": 3,
                        "bindings": [
                            {"role": "roles/owner", "members": ["user:owner@example.com"]},
                            {
                                "role": "roles/bigquery.jobUser",
                                "members": ["user:tester@example.com"],
                                "condition": {"title": "airport_sandbox_tester_ttl", "expression": "request.time < timestamp('2026-01-01T00:00:00Z')"},
                            },
                            {"role": "roles/bigquery.jobUser", "members": ["deleted:serviceAccount:dataform-airport@sandbox-test-proj.iam.gserviceaccount.com"]},
                        ],
                    },
                )
            if ":setIamPolicy" in url:
                bindings = kwargs["json"]["policy"]["bindings"]
                assert len(bindings) == 1
                assert bindings[0]["role"] == "roles/owner"
                events.append("iam_cleaned")
                return _FakeResponse(200, {})
            # Compute firewall -> subnet -> VPC
            if url.endswith("/global/firewalls") and method == "GET":
                return _FakeResponse(200, {"items": [{"name": "sandbox-allow-internal", "network": "https://compute.googleapis.com/compute/v1/projects/sandbox-test-proj/global/networks/sandbox-vpc"}]})
            if "/firewalls/sandbox-allow-internal" in url and method == "DELETE":
                events.append("del_fw")
                return _FakeResponse(200, {"status": "DONE"})
            if url.endswith("/routers") and method == "GET":
                return _FakeResponse(200, {"items": []})
            if "/subnetworks/sandbox-pga-us-central1" in url and method == "GET":
                return _FakeResponse(200, {"name": "sandbox-pga-us-central1"})
            if "/subnetworks/sandbox-pga-us-central1" in url and method == "DELETE":
                events.append("del_subnet")
                return _FakeResponse(200, {"status": "DONE"})
            if "/networks/sandbox-vpc" in url and method == "GET":
                return _FakeResponse(200, {"name": "sandbox-vpc"})
            if "/networks/sandbox-vpc" in url and method == "DELETE":
                events.append("del_vpc")
                return _FakeResponse(200, {"status": "DONE"})
            return _FakeResponse(404)

    res = teardown_sandbox(
        cfg,
        confirm_project="sandbox-test-proj",
        http_session=_ScopedHTTP(),
        bq_client=_FakeBQClient(),
        sleep_fn=lambda _: None,
    )
    assert res["guard_label_preserved"] == "sandbox=airport-ops"
    assert deleted_project_label is False
    assert events.index("del_df_ws") < events.index("del_df_repo")
    assert events.index("gcs_soft_delete_zero") < events.index("gcs_del_obj") < events.index("gcs_del_bucket")
    assert events.index("del_fw") < events.index("del_subnet") < events.index("del_vpc")
    assert "del_dataplex_sandbox" in events
    assert "del_pubsub_baggage" in events
    assert "iam_cleaned" in events


def test_teardown_skips_custom_vpc() -> None:
    cfg = _make_cfg(custom_network=True)

    class _CustomNetHTTP:
        def request(self, method: str, url: str, **kwargs: Any) -> _FakeResponse:
            if "compute.googleapis.com" in url:
                raise AssertionError(f"Must not touch compute network when custom_network_provided=True: {url}")
            if url.endswith("/v3/projects/sandbox-test-proj"):
                return _FakeResponse(200, {"name": "projects/987654321", "labels": {"sandbox": "airport-ops"}})
            if ":getIamPolicy" in url:
                return _FakeResponse(200, {"version": 3, "bindings": []})
            return _FakeResponse(404)

    teardown_sandbox(cfg, confirm_project="sandbox-test-proj", http_session=_CustomNetHTTP(), bq_client=_FakeBQClient())


def test_verify_sandbox_zero_cost_handles_disabled_apis_and_leftovers() -> None:
    cfg = _make_cfg()

    class _CleanZeroCostHTTP:
        def request(self, method: str, url: str, **kwargs: Any) -> _FakeResponse:
            if url.endswith("/v3/projects/sandbox-test-proj"):
                return _FakeResponse(200, {"name": "projects/987654321", "labels": {"sandbox": "airport-ops"}})
            if "composer.googleapis.com" in url:
                return _FakeResponse(403, text="SERVICE_DISABLED: composer api is not enabled")
            return _FakeResponse(404)

    res = verify_sandbox(cfg, zero_cost=True, http_session=_CleanZeroCostHTTP(), bq_client=_FakeBQClient())
    assert res["ok"] is True
    assert res["zero_cost"] is True
    assert res["remaining"] == []
    assert res["checks"]["project_guard_label"] is True

    class _LeakyHTTP(_CleanZeroCostHTTP):
        def request(self, method: str, url: str, **kwargs: Any) -> _FakeResponse:
            if url.endswith("/reservations/sandbox-elt-cap"):
                return _FakeResponse(200, {"name": "res"})
            return super().request(method, url, **kwargs)

    bad = verify_sandbox(cfg, zero_cost=True, http_session=_LeakyHTTP(), bq_client=_FakeBQClient())
    assert bad["ok"] is False
    assert "reservation:sandbox-elt-cap" in bad["remaining"]


def test_verify_sandbox_live_checks() -> None:
    cfg = _make_cfg()

    class _LiveHTTP:
        def request(self, method: str, url: str, **kwargs: Any) -> _FakeResponse:
            if url.endswith("/reservations/sandbox-elt-cap"):
                return _FakeResponse(200, {"edition": "ENTERPRISE", "slotCapacity": 0, "autoscale": {"maxSlots": 50}})
            if url.endswith("/notebookRuntimeTemplates"):
                return _FakeResponse(
                    200,
                    {
                        "notebookRuntimeTemplates": [
                            {
                                "displayName": "airport-ops-sandbox-runtime",
                                "networkSpec": {
                                    "network": "projects/sandbox-test-proj/global/networks/sandbox-vpc"
                                },
                            }
                        ]
                    },
                )
            if url.endswith("/dataScans"):
                return _FakeResponse(
                    200,
                    {
                        "dataScans": [
                            {
                                "type": "DATA_DOCUMENTATION",
                                "labels": {"sandbox": "airport-ops"},
                                "data": {"resource": "//bigquery.googleapis.com/projects/sandbox-test-proj/datasets/airport_gold/tables/fct_flight"},
                            }
                        ]
                    },
                )
            if "/datasets/airport_gold/tables/" in url:
                return _FakeResponse(
                    200,
                    {
                        "labels": {
                            "dataplex-dp-published-scan": "dp-1",
                            "dataplex-data-documentation-published-scan": "doc-1",
                            "dataplex-dq-published-scan": "dq-1",
                        }
                    },
                )
            if url.endswith("/datasets/bu_consumer_ops"):
                return _FakeResponse(200, {"id": "bu_consumer_ops"})
            return _FakeResponse(404)

    def _live_bq(sql: str) -> list[dict[str, Any]]:
        if "EFFECTIVE_PROJECT_OPTIONS" in sql:
            return [{"option_value": "DENY_OVERRIDE_TO_NONE"}]
        if "airport_bronze.INFORMATION_SCHEMA.TABLES" in sql:
            return [{"table_name": "brz_baggage_events", "ddl": "CREATE TABLE ... OPTIONS(file_format='PARQUET', table_format='ICEBERG')"}]
        if "INFORMATION_SCHEMA.TABLES" in sql:
            return []
        if "dq_scan_results" in sql:
            return [
                {
                    "rule_name": "no-missing-load-scan",
                    "rule_passed": False,
                    "rule_rows_evaluated": 320,
                    "rule_rows_passed": 292,
                }
            ]
        raise AssertionError(f"Unexpected SQL: {sql}")

    ok_res = verify_sandbox(cfg, zero_cost=False, http_session=_LiveHTTP(), bq_client=_FakeBQClient(_live_bq))
    assert ok_res["ok"] is True
    assert ok_res["checks"]["knowledge_catalog_labels_count"] == 9
    assert ok_res["checks"]["dq_no_missing_load_scan_28_failures"] is True

    def _bad_dq(sql: str) -> list[dict[str, Any]]:
        if "dq_scan_results" in sql:
            return [{"rule_name": "no-missing-load-scan", "rule_passed": False, "rule_rows_evaluated": 320, "rule_rows_passed": 293}]
        return _live_bq(sql)

    bad_res = verify_sandbox(cfg, zero_cost=False, http_session=_LiveHTTP(), bq_client=_FakeBQClient(_bad_dq))
    assert bad_res["ok"] is False
    assert "dq_no_missing_load_scan_28_failures" in bad_res["remaining"]

    class _UnsafeInternetHTTP(_LiveHTTP):
        def request(self, method: str, url: str, **kwargs: Any) -> _FakeResponse:
            if url.endswith("/notebookRuntimeTemplates"):
                return _FakeResponse(
                    200,
                    {
                        "notebookRuntimeTemplates": [
                            {
                                "displayName": "airport-ops-sandbox-runtime",
                                "networkSpec": {"enableInternetAccess": True},
                            }
                        ]
                    },
                )
            return super().request(method, url, **kwargs)

    unsafe_res = verify_sandbox(
        cfg, zero_cost=False, http_session=_UnsafeInternetHTTP(), bq_client=_FakeBQClient(_live_bq)
    )
    assert unsafe_res["ok"] is False
    assert "colab_template" in unsafe_res["remaining"]


def test_teardown_and_zero_cost_verify_handle_composer_schema_dataproc_gce_sql_and_cross_project_link() -> None:
    cfg = SandboxConfig(
        project_id="sandbox-test-proj",
        project_number="987654321",
        region="us-central1",
        consumer_project="consumer-test-proj",
        consumer_linked_dataset="bu_consumer_ops",
    )
    deleted_urls: list[str] = []

    class _CrossProjGuardHTTP:
        def request(self, method: str, url: str, **kwargs: Any) -> _FakeResponse:
            if url.endswith("/v3/projects/sandbox-test-proj"):
                return _FakeResponse(200, {"name": "projects/987654321", "labels": {"sandbox": "airport-ops"}})
            if "composer.googleapis.com" in url and url.endswith("/environments/dev-airflow"):
                if method == "GET":
                    return _FakeResponse(200, {"name": "projects/sandbox-test-proj/locations/us-central1/environments/dev-airflow", "labels": {"sandbox": "airport-ops"}})
                if method == "DELETE":
                    deleted_urls.append(url)
                    return _FakeResponse(200, {"name": "op-comp", "done": True})
            if "/schemas/baggage-scan-event" in url:
                if method == "GET":
                    return _FakeResponse(200, {"name": "projects/sandbox-test-proj/schemas/baggage-scan-event"})
                if method == "DELETE":
                    deleted_urls.append(url)
                    return _FakeResponse(204)
            if "/regions/us-central1/clusters" in url and method == "GET":
                return _FakeResponse(
                    200,
                    {
                        "clusters": [
                            {"clusterName": "sandbox-cluster", "labels": {"sandbox": "airport-ops"}},
                            {"clusterName": "unrelated-cluster", "labels": {"env": "prod"}},
                        ]
                    },
                )
            if "/clusters/sandbox-cluster" in url and method == "DELETE":
                deleted_urls.append(url)
                return _FakeResponse(200, {"name": "op-dp", "done": True})
            if "/clusters/unrelated-cluster" in url and method == "DELETE":
                raise AssertionError("Must never delete non-sandbox Dataproc cluster!")
            if url.endswith("/projects/consumer-test-proj/datasets/bu_consumer_ops"):
                # Normal unlinked dataset in separate consumer project MUST NOT be deleted!
                return _FakeResponse(200, {"id": "bu_consumer_ops"})
            if "/projects/consumer-test-proj/datasets/bu_consumer_ops?deleteContents=true" in url and method == "DELETE":
                raise AssertionError("Must not delete unrelated non-linked dataset in separate consumer project!")
            if ":getIamPolicy" in url:
                return _FakeResponse(200, {"version": 3, "bindings": []})
            return _FakeResponse(404)

    td = teardown_sandbox(
        cfg,
        confirm_project="sandbox-test-proj",
        http_session=_CrossProjGuardHTTP(),
        bq_client=_FakeBQClient(),
        sleep_fn=lambda _: None,
    )
    assert any("environments/dev-airflow" in u for u in deleted_urls)
    assert any("schemas/baggage-scan-event" in u for u in deleted_urls)
    assert any("clusters/sandbox-cluster" in u for u in deleted_urls)
    assert "dataset:consumer-test-proj.bu_consumer_ops" not in td["deleted"]

    # Also verify cross-project linkedDatasetSource owned by sandbox project IS deleted
    deleted_linked: list[str] = []

    class _LinkedCrossProjHTTP(_CrossProjGuardHTTP):
        def request(self, method: str, url: str, **kwargs: Any) -> _FakeResponse:
            if url.endswith("/projects/consumer-test-proj/datasets/bu_consumer_ops"):
                return _FakeResponse(
                    200,
                    {"linkedDatasetSource": {"sourceDataset": {"projectId": "sandbox-test-proj", "datasetId": "airport_share"}}},
                )
            if url.endswith("/projects/consumer-test-proj/datasets/bu_consumer_ops?deleteContents=true") and method == "DELETE":
                deleted_linked.append(url)
                return _FakeResponse(204)
            return super().request(method, url, **kwargs)

    td2 = teardown_sandbox(
        cfg,
        confirm_project="sandbox-test-proj",
        http_session=_LinkedCrossProjHTTP(),
        bq_client=_FakeBQClient(),
        sleep_fn=lambda _: None,
    )
    assert len(deleted_linked) == 1
    assert "dataset:consumer-test-proj.bu_consumer_ops" in td2["deleted"]

    # Verify zero-cost scanner catches unlabeled Colab template ref, Composer, schema, Dataproc cluster, GCE, Cloud SQL, Router/NAT
    class _DirtyZeroCostHTTP:
        def request(self, method: str, url: str, **kwargs: Any) -> _FakeResponse:
            if url.endswith("/v3/projects/sandbox-test-proj"):
                return _FakeResponse(200, {"name": "projects/987654321", "labels": {"sandbox": "airport-ops"}})
            if url.endswith("/environments/dev-airflow"):
                return _FakeResponse(200, {"labels": {"sandbox": "airport-ops"}})
            if url.endswith("/notebookRuntimes"):
                return _FakeResponse(
                    200,
                    {
                        "notebookRuntimes": [
                            {
                                "name": "projects/sandbox-test-proj/locations/us-central1/notebookRuntimes/rt-unlabeled",
                                "notebookRuntimeTemplateRef": {
                                    "notebookRuntimeTemplate": "projects/sandbox-test-proj/locations/us-central1/notebookRuntimeTemplates/airport-ops-sandbox-runtime"
                                },
                            }
                        ]
                    },
                )
            if url.endswith("/clusters"):
                return _FakeResponse(200, {"clusters": [{"clusterName": "dp-1", "labels": {"sandbox": "airport-ops"}}]})
            if url.endswith("/schemas/baggage-scan-event"):
                return _FakeResponse(200, {"name": "baggage-scan-event"})
            if url.endswith("/aggregated/instances"):
                return _FakeResponse(
                    200,
                    {
                        "items": {
                            "zones/us-central1-a": {
                                "instances": [
                                    {
                                        "name": "gce-rogue",
                                        "networkInterfaces": [{"network": "projects/sandbox-test-proj/global/networks/sandbox-vpc"}],
                                    }
                                ]
                            }
                        }
                    },
                )
            if "/sql/v1beta4/projects/" in url and url.endswith("/instances"):
                return _FakeResponse(
                    200,
                    {"items": [{"name": "sql-rogue", "settings": {"userLabels": {"sandbox": "airport-ops"}}}]},
                )
            if url.endswith("/routers"):
                return _FakeResponse(
                    200,
                    {
                        "items": [
                            {
                                "name": "sandbox-router",
                                "network": "projects/sandbox-test-proj/global/networks/sandbox-vpc",
                                "nats": [{"name": "sandbox-nat"}],
                            }
                        ]
                    },
                )
            return _FakeResponse(404)

    dirty = verify_sandbox(cfg, zero_cost=True, http_session=_DirtyZeroCostHTTP(), bq_client=_FakeBQClient())
    assert dirty["ok"] is False
    assert dirty["checks"]["composer_absent"] is False
    rem_str = "\n".join(dirty["remaining"])
    assert "composer:dev-airflow" in rem_str
    assert "colab_runtime:" in rem_str
    assert "dataproc_cluster:dp-1" in rem_str
    assert "pubsub_schema:baggage-scan-event" in rem_str
    assert "gce_instance:gce-rogue" in rem_str
    assert "cloud_sql:sql-rogue" in rem_str
    assert "router:sandbox-router" in rem_str
    assert "nat:sandbox-router/sandbox-nat" in rem_str


def test_dataproc_regional_bucket_prefix_discovery_and_cleanup() -> None:
    cfg = _make_cfg()
    deleted_buckets: list[str] = []

    class _BucketHTTP:
        def request(self, method: str, url: str, **kwargs: Any) -> _FakeResponse:
            if url.endswith("/v3/projects/sandbox-test-proj"):
                return _FakeResponse(200, {"name": "projects/987654321", "labels": {"sandbox": "airport-ops"}})
            if "/storage/v1/b?project=" in url and method == "GET":
                return _FakeResponse(
                    200,
                    {
                        "items": [
                            {"name": "dataproc-staging-us-central1-987654321-abcd1234"},
                            {"name": "dataproc-temp-us-central1-987654321-efgh5678"},
                            {"name": "dataproc-staging-europe-west1-987654321-other99"},
                            {"name": "unrelated-customer-bucket"},
                        ]
                    },
                )
            if "/storage/v1/b/" in url and method == "GET" and url.endswith("/o?versions=true"):
                return _FakeResponse(200, {"items": []})
            if "/storage/v1/b/" in url and method == "GET":
                return _FakeResponse(200, {})
            if "/storage/v1/b/" in url and method == "PATCH":
                return _FakeResponse(200, {})
            if "/storage/v1/b/" in url and method == "DELETE":
                bname = url.rsplit("/", 1)[-1]
                assert "europe-west1" not in bname and "unrelated" not in bname
                deleted_buckets.append(bname)
                return _FakeResponse(204)
            if ":getIamPolicy" in url:
                return _FakeResponse(200, {"version": 3, "bindings": []})
            return _FakeResponse(404)

    td = teardown_sandbox(cfg, confirm_project="sandbox-test-proj", http_session=_BucketHTTP(), bq_client=_FakeBQClient(), sleep_fn=lambda _: None)
    assert "dataproc-staging-us-central1-987654321-abcd1234" in deleted_buckets
    assert "dataproc-temp-us-central1-987654321-efgh5678" in deleted_buckets
    assert len(deleted_buckets) == 2
    assert "gs://dataproc-staging-us-central1-987654321-abcd1234" in td["deleted"]
    assert "gs://dataproc-temp-us-central1-987654321-efgh5678" in td["deleted"]

    zero = verify_sandbox(cfg, zero_cost=True, http_session=_BucketHTTP(), bq_client=_FakeBQClient())
    assert zero["ok"] is False
    assert "bucket:gs://dataproc-staging-us-central1-987654321-abcd1234" in zero["remaining"]
    assert "bucket:gs://dataproc-temp-us-central1-987654321-efgh5678" in zero["remaining"]
    assert "bucket:gs://dataproc-staging-europe-west1-987654321-other99" not in zero["remaining"]


def test_teardown_detaches_column_data_policies_before_dataset_delete() -> None:
    cfg = _make_cfg()
    events: list[str] = []

    class _DataPolicyHTTP:
        def request(self, method: str, url: str, **kwargs: Any) -> _FakeResponse:
            if url.endswith("/v3/projects/sandbox-test-proj"):
                return _FakeResponse(200, {"name": "projects/987654321", "labels": {"sandbox": "airport-ops"}})
            if url.endswith("/datasets/airport_governance") and method == "GET":
                return _FakeResponse(200, {"id": "airport_governance"})
            if url.endswith("/datasets/airport_governance/tables") and method == "GET":
                return _FakeResponse(
                    200,
                    {
                        "tables": [
                            {"type": "TABLE", "tableReference": {"tableId": "staff_directory"}},
                            {"type": "VIEW", "tableReference": {"tableId": "staff_view"}},
                        ]
                    },
                )
            if url.endswith("/datasets/airport_governance/tables/staff_directory") and method == "GET":
                return _FakeResponse(
                    200,
                    {
                        "schema": {
                            "fields": [
                                {"name": "staff_id", "type": "STRING"},
                                {"name": "ssn", "type": "STRING", "dataPolicies": [{"name": "p1"}]},
                                {"name": "nested", "type": "RECORD", "fields": [{"name": "email", "type": "STRING", "dataPolicies": [{"name": "p2"}]}]},
                            ]
                        }
                    },
                )
            if url.endswith("/datasets/airport_governance?deleteContents=true") and method == "DELETE":
                events.append("delete_dataset:airport_governance")
                return _FakeResponse(204)
            if ":getIamPolicy" in url:
                return _FakeResponse(200, {"version": 3, "bindings": []})
            return _FakeResponse(404)

    class _RecordingBQClient(_FakeBQClient):
        def query(self, sql: str, job_config: Any = None) -> _FakeBQJob:
            if "SET OPTIONS (data_policies = [])" in sql:
                events.append(f"detach:{sql}")
            elif sql.startswith("DROP DATA_POLICY"):
                events.append(f"drop_dp:{sql}")
            return super().query(sql, job_config=job_config)

    bq = _RecordingBQClient()
    teardown_sandbox(
        cfg,
        confirm_project="sandbox-test-proj",
        http_session=_DataPolicyHTTP(),
        bq_client=bq,
        sleep_fn=lambda _: None,
    )

    detach_ssn = next(i for i, e in enumerate(events) if "ALTER COLUMN `ssn` SET OPTIONS (data_policies = [])" in e)
    detach_nested = next(i for i, e in enumerate(events) if "ALTER COLUMN `nested`.`email` SET OPTIONS (data_policies = [])" in e)
    del_ds = events.index("delete_dataset:airport_governance")
    first_drop_dp = next(i for i, e in enumerate(events) if e.startswith("drop_dp:"))
    assert detach_ssn < del_ds < first_drop_dp
    assert detach_nested < del_ds < first_drop_dp


def test_teardown_empties_undelete_cooldown_dataset_idempotently_and_keeps_verify_strict(
    caplog: pytest.LogCaptureFixture,
) -> None:
    cfg = _make_cfg()
    state: dict[str, list[Any]] = {
        "tables": [
            {"type": "TABLE", "tableReference": {"tableId": "t1"}},
            {"type": "VIEW", "tableReference": {"tableId": "v1"}},
        ],
        "models": [{"modelReference": {"modelId": "m1"}}],
        "routines": [{"routineReference": {"routineId": "r1"}}],
    }

    class _CooldownHTTP:
        def request(self, method: str, url: str, **kwargs: Any) -> _FakeResponse:
            if url.endswith("/v3/projects/sandbox-test-proj"):
                return _FakeResponse(200, {"name": "projects/987654321", "labels": {"sandbox": "airport-ops"}})
            if url.endswith("/datasets/airport_governance") and method == "GET":
                return _FakeResponse(200, {"id": "airport_governance"})
            if url.endswith("/datasets/airport_governance?deleteContents=true") and method == "DELETE":
                return _FakeResponse(
                    400,
                    text="Dataset airport_governance has been undeleted, which is within the undelete cool down period of 604800 seconds.",
                )
            for key, ref_key, id_key in (
                ("tables", "tableReference", "tableId"),
                ("models", "modelReference", "modelId"),
                ("routines", "routineReference", "routineId"),
            ):
                if url.endswith(f"/datasets/airport_governance/{key}") and method == "GET":
                    return _FakeResponse(200, {key: list(state[key])})
                if f"/datasets/airport_governance/{key}/" in url and method == "DELETE":
                    item_id = url.rsplit("/", 1)[-1]
                    state[key] = [x for x in state[key] if x[ref_key][id_key] != item_id]
                    return _FakeResponse(204)
            if "/datasets/airport_governance/tables/" in url and method == "GET":
                return _FakeResponse(200, {"schema": {"fields": [{"name": "id", "type": "STRING"}]}})
            if ":getIamPolicy" in url:
                return _FakeResponse(200, {"version": 3, "bindings": []})
            return _FakeResponse(404)

    caplog.set_level("WARNING")
    td1 = teardown_sandbox(
        cfg, confirm_project="sandbox-test-proj", http_session=_CooldownHTTP(), bq_client=_FakeBQClient(), sleep_fn=lambda _: None
    )
    deleted_items = td1["deleted"]
    assert "table:sandbox-test-proj.airport_governance.t1" in deleted_items
    assert "table:sandbox-test-proj.airport_governance.v1" in deleted_items
    assert "model:sandbox-test-proj.airport_governance.m1" in deleted_items
    assert "routine:sandbox-test-proj.airport_governance.r1" in deleted_items
    assert "dataset_emptied_undelete_cooldown:sandbox-test-proj.airport_governance" in deleted_items
    assert "undelete cool down period" in caplog.text

    # Second idempotent down also succeeds cleanly with 0 remaining child objects
    td2 = teardown_sandbox(
        cfg, confirm_project="sandbox-test-proj", http_session=_CooldownHTTP(), bq_client=_FakeBQClient(), sleep_fn=lambda _: None
    )
    assert "dataset_emptied_undelete_cooldown:sandbox-test-proj.airport_governance" in td2["deleted"]
    assert not any(
        item.startswith(("table:", "model:", "routine:")) for item in td2["deleted"]
    )

    # _verify_zero_cost remains strict and still reports the surviving dataset container
    ver = verify_sandbox(cfg, zero_cost=True, http_session=_CooldownHTTP(), bq_client=_FakeBQClient())
    assert ver["ok"] is False
    assert ver["remaining"] == ["dataset:sandbox-test-proj.airport_governance"]

    # Fails closed if any child object survives deletion inside a cooldown dataset
    state["tables"] = [{"type": "TABLE", "tableReference": {"tableId": "stuck_t"}}]

    class _StickyCooldownHTTP(_CooldownHTTP):
        def request(self, method: str, url: str, **kwargs: Any) -> _FakeResponse:
            if "/datasets/airport_governance/tables/stuck_t" in url and method == "DELETE":
                return _FakeResponse(204)
            return super().request(method, url, **kwargs)

    with pytest.raises(RuntimeError, match="still contains 1 tables"):
        teardown_sandbox(
            cfg, confirm_project="sandbox-test-proj", http_session=_StickyCooldownHTTP(), bq_client=_FakeBQClient(), sleep_fn=lambda _: None
        )


def test_teardown_still_raises_on_non_cooldown_dataset_delete_400() -> None:
    cfg = _make_cfg()

    class _Bad400HTTP:
        def request(self, method: str, url: str, **kwargs: Any) -> _FakeResponse:
            if url.endswith("/v3/projects/sandbox-test-proj"):
                return _FakeResponse(200, {"name": "projects/987654321", "labels": {"sandbox": "airport-ops"}})
            if url.endswith("/datasets/airport_governance") and method == "GET":
                return _FakeResponse(200, {"id": "airport_governance"})
            if url.endswith("/datasets/airport_governance?deleteContents=true") and method == "DELETE":
                return _FakeResponse(400, text="INVALID_ARGUMENT: unexpected bad request")
            if ":getIamPolicy" in url:
                return _FakeResponse(200, {"version": 3, "bindings": []})
            return _FakeResponse(404)

    with pytest.raises(RuntimeError, match="unexpected bad request"):
        teardown_sandbox(
            cfg, confirm_project="sandbox-test-proj", http_session=_Bad400HTTP(), bq_client=_FakeBQClient(), sleep_fn=lambda _: None
        )
