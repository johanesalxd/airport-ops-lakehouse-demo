"""Tests for time-boxed tester IAM, dataset ACLs (?accessPolicyVersion=3), and RLS/CLS."""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any

import pytest

from airport_ops_demo.sandbox.config import SandboxConfig
from airport_ops_demo.sandbox.iam_testers import (
    ensure_job_lister_role,
    grant_tester,
    list_testers,
    normalize_member,
    revoke_tester,
)


class _FakeResponse:
    def __init__(self, status_code: int, body: dict[str, Any] | None = None, text: str = "") -> None:
        self.status_code = status_code
        self._body = body
        self.text = text if text else ("" if body is None else "{}")

    def json(self) -> dict[str, Any]:
        return self._body or {}


class _FakeBQJob:
    def result(self) -> list[Any]:
        return []


class _FakeBQClient:
    def __init__(self) -> None:
        self.sqls: list[str] = []

    def query(self, sql: str, job_config: Any = None) -> _FakeBQJob:
        self.sqls.append(sql)
        return _FakeBQJob()


def _make_cfg() -> SandboxConfig:
    return SandboxConfig(project_id="sandbox-test-proj", project_number="987654321", region="us-central1")


def test_normalize_member_validation() -> None:
    assert normalize_member("tester@example.com") == "user:tester@example.com"
    assert normalize_member("user:a@example.com") == "user:a@example.com"
    assert normalize_member("group:team@example.com") == "group:team@example.com"
    assert normalize_member("serviceAccount:runner@sandbox-test-proj.iam.gserviceaccount.com").startswith(
        "serviceAccount:"
    )
    for bad in ("", "bareword", "bad user@example.com", "user:bad';DROP"):
        with pytest.raises(ValueError):
            normalize_member(bad)


def test_ensure_job_lister_role_undeletes_when_deleted() -> None:
    cfg = _make_cfg()
    calls: list[tuple[str, str]] = []

    class _FakeHTTP:
        def request(self, method: str, url: str, **kwargs: Any) -> _FakeResponse:
            calls.append((method, url))
            if method == "GET":
                return _FakeResponse(
                    200,
                    {"name": "projects/sandbox-test-proj/roles/airportSandboxJobLister", "deleted": True, "includedPermissions": ["bigquery.jobs.list"]},
                )
            if method == "POST" and url.endswith(":undelete"):
                return _FakeResponse(200, {})
            if method == "PATCH":
                return _FakeResponse(200, {})
            raise AssertionError(f"Unexpected call: {method} {url}")

    role = ensure_job_lister_role(cfg, http_session=_FakeHTTP())
    assert role == "projects/sandbox-test-proj/roles/airportSandboxJobLister"
    assert any(m == "POST" and u.endswith(":undelete") for m, u in calls)


def test_grant_list_and_revoke_tester_lifecycle() -> None:
    cfg = _make_cfg()
    state: dict[str, Any] = {
        "project_policy": {
            "version": 3,
            "etag": "etag-p",
            "bindings": [{"role": "roles/owner", "members": ["user:owner@example.com"]}],
        },
        "datasets": {
            ds: {"access": [{"role": "OWNER", "specialGroup": "projectOwners"}]}
            for ds in cfg.all_datasets
        },
        "conn_policy": {
            "version": 1,
            "etag": "etag-c",
            "bindings": [
                {
                    "role": "roles/bigquery.connectionUser",
                    "members": ["user:existing-conn@example.com"],
                }
            ],
        },
        "sa_policy": {"version": 3, "etag": "etag-s", "bindings": []},
        "rls_sales": ["user:existing@example.com"],
        "rls_admin": [],
    }
    saw_access_v3_urls: list[str] = []

    class _StatefulHTTP:
        def request(self, method: str, url: str, **kwargs: Any) -> _FakeResponse:
            body = kwargs.get("json") or {}
            if "/roles/airportSandboxJobLister" in url and method == "GET":
                return _FakeResponse(200, {"includedPermissions": ["bigquery.jobs.list"], "deleted": False})
            if ":getIamPolicy" in url and "/projects/sandbox-test-proj:" in url:
                assert body["options"]["requestedPolicyVersion"] == 3
                return _FakeResponse(200, state["project_policy"])
            if ":setIamPolicy" in url and "/projects/sandbox-test-proj:" in url:
                assert body["policy"]["version"] == 3
                state["project_policy"] = body["policy"]
                return _FakeResponse(200, state["project_policy"])
            if "/datasets/" in url and "/tables/" not in url:
                assert "accessPolicyVersion=3" in url
                saw_access_v3_urls.append(f"{method} {url}")
                ds_name = url.split("/datasets/")[1].split("?")[0]
                if ds_name == "bu_consumer_ops":
                    return _FakeResponse(404)
                if method == "GET":
                    return _FakeResponse(200, state["datasets"][ds_name])
                if method == "PATCH":
                    if ds_name == "demo_scratch":
                        is_grant = any(
                            e.get("userByEmail") == "tester@example.com"
                            for e in (body.get("access") or [])
                        )
                        if is_grant:
                            assert body.get("defaultTableExpirationMs") == "604800000"
                            state["demo_scratch_expiration"] = body["defaultTableExpirationMs"]
                    state["datasets"][ds_name] = body
                    return _FakeResponse(200, state["datasets"][ds_name])
            if "connections/gemini_conn" in url:
                raise AssertionError(f"Tester IAM must never touch gemini_conn: {method} {url}")
            if "connections/spark-etl-conn:getIamPolicy" in url:
                assert body == {}
                return _FakeResponse(200, state["conn_policy"])
            if "connections/spark-etl-conn:setIamPolicy" in url:
                for b in body["policy"].get("bindings") or []:
                    assert "condition" not in b
                state["conn_policy"] = body["policy"]
                return _FakeResponse(200, state["conn_policy"])
            if "serviceAccounts/sa-spark-sandbox-runner" in url and ":getIamPolicy" in url:
                return _FakeResponse(200, state["sa_policy"])
            if "serviceAccounts/sa-spark-sandbox-runner" in url and ":setIamPolicy" in url:
                state["sa_policy"] = body["policy"]
                return _FakeResponse(200, state["sa_policy"])
            if url.endswith("/tables/staff_directory"):
                return _FakeResponse(200, {"id": "staff_directory"})
            if "/rowAccessPolicies/sales_department_access:getIamPolicy" in url:
                return _FakeResponse(
                    200,
                    {"bindings": [{"role": "roles/bigquery.filteredDataViewer", "members": list(state["rls_sales"])}]},
                )
            if "/rowAccessPolicies/admin_full_access:getIamPolicy" in url:
                if not state["rls_admin"]:
                    return _FakeResponse(404)
                return _FakeResponse(
                    200,
                    {"bindings": [{"role": "roles/bigquery.filteredDataViewer", "members": list(state["rls_admin"])}]},
                )
            raise AssertionError(f"Unexpected HTTP call: {method} {url}")

    bq = _FakeBQClient()
    fixed_now = datetime(2026, 5, 1, 12, 0, 0, tzinfo=timezone.utc)
    grant_res = grant_tester(
        cfg,
        "tester@example.com",
        days=7,
        rls_role="sales",
        http_session=_StatefulHTTP(),
        bq_client=bq,
        now_fn=lambda: fixed_now,
    )

    assert grant_res["member"] == "user:tester@example.com"
    assert grant_res["expires_at"] == "2026-05-08T12:00:00Z"
    assert grant_res["datasets"]["bu_consumer_ops"] == "skipped_not_found"

    # Security assertions: NO roles/viewer, NO project-wide connectionUser/dataEditor/filteredDataViewer
    proj_roles = {b["role"] for b in state["project_policy"]["bindings"]}
    assert "roles/viewer" not in proj_roles
    assert "roles/bigquery.dataEditor" not in proj_roles
    assert "roles/bigquery.filteredDataViewer" not in proj_roles
    assert "roles/bigquery.connectionUser" not in proj_roles
    assert "projects/sandbox-test-proj/roles/airportSandboxJobLister" in proj_roles

    # Connection IAM scoped unconditionally to spark-etl-conn ONLY (never gemini_conn)
    assert grant_res["connection_iam"]["scope"] == "connection_only"
    assert grant_res["connection_iam"]["conditional"] is False
    conn_bindings = state["conn_policy"]["bindings"]
    assert conn_bindings == [
        {
            "role": "roles/bigquery.connectionUser",
            "members": ["user:existing-conn@example.com", "user:tester@example.com"],
        }
    ]

    # Only demo_scratch gets dataEditor; control gets metadataViewer
    scratch_roles = [e["role"] for e in state["datasets"]["demo_scratch"]["access"]]
    assert "roles/bigquery.dataEditor" in scratch_roles
    gold_roles = [e["role"] for e in state["datasets"]["airport_gold"]["access"]]
    assert "roles/bigquery.dataEditor" not in gold_roles
    assert "roles/bigquery.dataViewer" in gold_roles
    ctrl_roles = [e["role"] for e in state["datasets"]["airport_ops_control"]["access"]]
    assert "roles/bigquery.metadataViewer" in ctrl_roles

    # RLS preserves existing member + adds tester; CLS uses Data Policy v2 principal URI
    assert any(
        'CREATE OR REPLACE ROW ACCESS POLICY sales_department_access' in s
        and '"user:existing@example.com"' in s
        and '"user:tester@example.com"' in s
        for s in bq.sqls
    )
    assert any(
        'GRANT FINE_GRAINED_READ ON DATA_POLICY' in s
        and 'staff_ssn_masking_policy' in s
        and '"principal://goog/subject/tester@example.com"' in s
        for s in bq.sqls
    )

    # List testers returns active binding before expiry and expired=True after expiry
    active = list_testers(cfg, http_session=_StatefulHTTP(), now_fn=lambda: fixed_now)
    assert len(active) == 1
    assert active[0]["member"] == "user:tester@example.com"
    assert active[0]["expired"] is False
    assert len(active[0]["roles"]) == 7
    assert "roles/bigquery.connectionUser" not in active[0]["roles"]

    expired = list_testers(
        cfg,
        http_session=_StatefulHTTP(),
        now_fn=lambda: datetime(2026, 5, 9, 0, 0, 0, tzinfo=timezone.utc),
    )
    assert expired[0]["expired"] is True

    # Simulate updated RLS policy list for revoke
    state["rls_sales"] = ["user:existing@example.com", "user:tester@example.com"]
    bq.sqls.clear()
    revoke_res = revoke_tester(cfg, "tester@example.com", http_session=_StatefulHTTP(), bq_client=bq)
    assert revoke_res["project_iam_updated"] is True
    assert revoke_res["connection_iam_updated"] is True
    assert state["conn_policy"]["bindings"] == [
        {
            "role": "roles/bigquery.connectionUser",
            "members": ["user:existing-conn@example.com"],
        }
    ]
    # Owner binding remains intact!
    assert any(
        b["role"] == "roles/owner" and b["members"] == ["user:owner@example.com"]
        for b in state["project_policy"]["bindings"]
    )
    assert list_testers(cfg, http_session=_StatefulHTTP(), now_fn=lambda: fixed_now) == []
    assert any(
        'CREATE OR REPLACE ROW ACCESS POLICY sales_department_access' in s
        and '"user:existing@example.com"' in s
        and 'tester@example.com' not in s
        for s in bq.sqls
    )
    assert any(
        'REVOKE FINE_GRAINED_READ ON DATA_POLICY' in s
        and '"principal://goog/subject/tester@example.com"' in s
        for s in bq.sqls
    )


def test_grant_group_formats_cls_and_rls_differently() -> None:
    cfg = _make_cfg()

    class _HTTP:
        def request(self, method: str, url: str, **kwargs: Any) -> _FakeResponse:
            if "/roles/airportSandboxJobLister" in url:
                return _FakeResponse(200, {"includedPermissions": ["bigquery.jobs.list"]})
            if ":getIamPolicy" in url:
                return _FakeResponse(200, {"version": 3, "bindings": []})
            if ":setIamPolicy" in url:
                return _FakeResponse(200, kwargs["json"]["policy"])
            if "/datasets/" in url and "/tables/" not in url:
                if "bu_consumer_ops" in url:
                    return _FakeResponse(404)
                return _FakeResponse(200, {"access": []})
            if url.endswith("/tables/staff_directory"):
                return _FakeResponse(200, {})
            if "/rowAccessPolicies/" in url:
                return _FakeResponse(404)
            raise AssertionError(f"Unexpected: {method} {url}")

    bq = _FakeBQClient()
    grant_tester(
        cfg,
        "group:sales-team@example.com",
        rls_role="admin",
        http_session=_HTTP(),
        bq_client=bq,
    )
    assert any(
        'CREATE OR REPLACE ROW ACCESS POLICY admin_full_access' in s
        and '"group:sales-team@example.com"' in s
        for s in bq.sqls
    )
    assert any(
        'staff_bank_account_access_policy' in s
        and '"principalSet://goog/group/sales-team@example.com"' in s
        for s in bq.sqls
    )


def test_regrant_deduplicates_legacy_reader_writer_dataset_aliases() -> None:
    cfg = _make_cfg()
    patched_scratch: dict[str, Any] = {}
    patched_gold: dict[str, Any] = {}

    class _AliasHTTP:
        def request(self, method: str, url: str, **kwargs: Any) -> _FakeResponse:
            if "/roles/airportSandboxJobLister" in url:
                return _FakeResponse(200, {"includedPermissions": ["bigquery.jobs.list"]})
            if ":getIamPolicy" in url:
                return _FakeResponse(200, {"version": 3, "bindings": []})
            if ":setIamPolicy" in url:
                return _FakeResponse(200, kwargs["json"]["policy"])
            if "/datasets/" in url and "/tables/" not in url:
                ds_name = url.split("/datasets/")[1].split("?")[0]
                if ds_name == "bu_consumer_ops":
                    return _FakeResponse(404)
                if method == "GET":
                    legacy_role = "WRITER" if ds_name == "demo_scratch" else "READER"
                    return _FakeResponse(
                        200,
                        {
                            "access": [
                                {"role": "OWNER", "specialGroup": "projectOwners"},
                                {
                                    "role": legacy_role,
                                    "userByEmail": "tester@example.com",
                                    "condition": {
                                        "title": "airport_sandbox_tester_ttl",
                                        "expression": "request.time < timestamp('2026-01-01T00:00:00Z')",
                                    },
                                },
                            ]
                        },
                    )
                if method == "PATCH":
                    if ds_name == "demo_scratch":
                        patched_scratch.update(kwargs["json"])
                    if ds_name == "airport_gold":
                        patched_gold.update(kwargs["json"])
                    return _FakeResponse(200, kwargs["json"])
            return _FakeResponse(404)

    grant_tester(cfg, "tester@example.com", days=7, rls_role="none", http_session=_AliasHTTP(), bq_client=_FakeBQClient())
    gold_tester_entries = [e for e in patched_gold["access"] if e.get("userByEmail") == "tester@example.com"]
    scratch_tester_entries = [e for e in patched_scratch["access"] if e.get("userByEmail") == "tester@example.com"]
    assert len(gold_tester_entries) == 1
    assert gold_tester_entries[0]["role"] == "roles/bigquery.dataViewer"
    assert len(scratch_tester_entries) == 1
    assert scratch_tester_entries[0]["role"] == "roles/bigquery.dataEditor"


def test_grant_tester_fails_closed_when_condition_rejected() -> None:
    cfg = _make_cfg()
    set_iam_calls = 0
    ds_patch_calls: list[str] = []

    class _RejectCondProjectHTTP:
        def request(self, method: str, url: str, **kwargs: Any) -> _FakeResponse:
            nonlocal set_iam_calls
            if "/roles/airportSandboxJobLister" in url:
                return _FakeResponse(200, {"includedPermissions": ["bigquery.jobs.list"]})
            if ":getIamPolicy" in url:
                return _FakeResponse(200, {"version": 3, "bindings": []})
            if ":setIamPolicy" in url:
                set_iam_calls += 1
                return _FakeResponse(400, text="INVALID_ARGUMENT: Condition rejected for role")
            raise AssertionError(f"Unexpected call after IAM condition rejection: {method} {url}")

    with pytest.raises(RuntimeError, match="HTTP 400"):
        grant_tester(
            cfg,
            "tester@example.com",
            http_session=_RejectCondProjectHTTP(),
            bq_client=_FakeBQClient(),
        )
    assert set_iam_calls == 1

    class _RejectCondDatasetHTTP:
        def request(self, method: str, url: str, **kwargs: Any) -> _FakeResponse:
            if "/roles/airportSandboxJobLister" in url:
                return _FakeResponse(200, {"includedPermissions": ["bigquery.jobs.list"]})
            if ":getIamPolicy" in url:
                return _FakeResponse(200, {"version": 3, "bindings": []})
            if ":setIamPolicy" in url:
                return _FakeResponse(200, kwargs["json"]["policy"])
            if "/datasets/" in url and "/tables/" not in url:
                ds_name = url.split("/datasets/")[1].split("?")[0]
                if method == "GET":
                    return _FakeResponse(200, {"access": []})
                if method == "PATCH":
                    ds_patch_calls.append(ds_name)
                    return _FakeResponse(400, text="400 condition rejected on dataset ACL")
            raise AssertionError(f"Unexpected HTTP call: {method} {url}")

    with pytest.raises(RuntimeError, match="HTTP 400"):
        grant_tester(
            cfg,
            "tester@example.com",
            http_session=_RejectCondDatasetHTTP(),
            bq_client=_FakeBQClient(),
        )
    assert ds_patch_calls == [cfg.ds_bronze]


def test_revoke_last_rls_grantee_locks_fail_closed_and_non_linked_400_raises() -> None:
    cfg = _make_cfg()

    class _LastGranteeHTTP:
        def request(self, method: str, url: str, **kwargs: Any) -> _FakeResponse:
            if ":getIamPolicy" in url and "/rowAccessPolicies/" not in url:
                return _FakeResponse(200, {"version": 3, "bindings": []})
            if "/datasets/" in url and "/tables/" not in url:
                return _FakeResponse(404)
            if url.endswith("/tables/staff_directory"):
                return _FakeResponse(200, {})
            if "/rowAccessPolicies/sales_department_access:getIamPolicy" in url:
                return _FakeResponse(
                    200,
                    {"bindings": [{"role": "roles/bigquery.filteredDataViewer", "members": ["user:tester@example.com"]}]},
                )
            if "/rowAccessPolicies/admin_full_access:getIamPolicy" in url:
                return _FakeResponse(404)
            raise AssertionError(f"Unexpected: {method} {url}")

    bq = _FakeBQClient()
    res = revoke_tester(cfg, "tester@example.com", http_session=_LastGranteeHTTP(), bq_client=bq)
    assert res["rls_cls"]["rls"]["sales_department_access"] == "locked_empty"
    assert not any("DROP ROW ACCESS POLICY" in s for s in bq.sqls)
    assert any(
        "CREATE OR REPLACE ROW ACCESS POLICY sales_department_access" in s and "FILTER USING (FALSE)" in s
        for s in bq.sqls
    )

    class _OwnedDataset400HTTP:
        def request(self, method: str, url: str, **kwargs: Any) -> _FakeResponse:
            if ":getIamPolicy" in url and "/rowAccessPolicies/" not in url:
                return _FakeResponse(200, {"version": 3, "bindings": []})
            if "/datasets/airport_bronze" in url:
                if method == "GET":
                    return _FakeResponse(
                        200,
                        {
                            "access": [
                                {
                                    "role": "roles/bigquery.dataViewer",
                                    "userByEmail": "tester@example.com",
                                    "condition": {"title": "airport_sandbox_tester_ttl", "expression": "true"},
                                }
                            ]
                        },
                    )
                if method == "PATCH":
                    return _FakeResponse(400, text="Bad Request on owned dataset")
            return _FakeResponse(404)

    with pytest.raises(RuntimeError, match="HTTP 400"):
        revoke_tester(cfg, "tester@example.com", http_session=_OwnedDataset400HTTP(), bq_client=_FakeBQClient())
