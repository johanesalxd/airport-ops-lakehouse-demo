"""Tests for fail-closed reservation override classifier, quota unit resolution, and governance setup."""

from __future__ import annotations

import datetime
from types import SimpleNamespace
from typing import Any

import pytest
from google.api_core.exceptions import NotFound

from airport_ops_demo.sandbox.config import SandboxConfig
from airport_ops_demo.sandbox.governance import (
    classify_override_result,
    compute_quota_override_value,
    matches_reservation_id,
    probe_override,
    setup_governance_guardrails,
)
from demos.spark_connect import (
    compute_remaining_ttl_seconds,
    ensure_clean_session_slot,
    sanitize_session_id,
)


class _FakeResponse:
    def __init__(self, status_code: int, body: dict[str, Any] | None = None, text: str = "") -> None:
        self.status_code = status_code
        self._body = body
        self.text = text if text else ("" if body is None else "{}")

    def json(self) -> dict[str, Any]:
        return self._body or {}


class _FakeJob:
    def __init__(
        self,
        *,
        job_id: str = "job-1",
        reservation_id: str | None = None,
        rows: list[dict[str, Any]] | None = None,
        error: Exception | None = None,
    ) -> None:
        self.job_id = job_id
        self.reservation_id = reservation_id
        self._rows = rows or []
        self._error = error

    def result(self) -> list[dict[str, Any]]:
        if self._error is not None:
            raise self._error
        return self._rows


class _FakeBQClient:
    def __init__(self, handler: Any) -> None:
        self._handler = handler
        self.queries: list[tuple[str, Any]] = []

    def query(self, sql: str, job_config: Any = None) -> _FakeJob:
        self.queries.append((sql, job_config))
        return self._handler(sql, job_config)


def _make_cfg() -> SandboxConfig:
    return SandboxConfig(project_id="sandbox-test-proj", project_number="987654321", region="us-central1")


@pytest.mark.parametrize(
    ("err_msg", "res_id", "expected"),
    [
        (
            "400 Access Denied: User cannot override reservation with DENY_OVERRIDE_TO_NONE",
            None,
            "BLOCKED",
        ),
        (
            "Invalid query: Reservation override is not allowed for project sandbox-test-proj",
            None,
            "BLOCKED",
        ),
        (
            "400 Query is not allowed to override the reservation",
            "sandbox-test-proj/us-central1/sandbox-elt-cap",
            "BLOCKED",
        ),
        (
            "Setting @@reservation='none' is disallowed by reservation_override_mode",
            None,
            "BLOCKED",
        ),
        ("400 Syntax error: Unexpected identifier FOO", None, "ERROR"),
        ("400 Unrecognized project option: bogus_option", None, "ERROR"),
        ("403 Forbidden: Access Denied to dataset", None, "ERROR"),
        ("400 Bad Request", None, "ERROR"),
        ("Internal backend error", None, "ERROR"),
        (None, None, "ESCAPE"),
        ("", "   ", "ESCAPE"),
        (
            None,
            "projects/sandbox-test-proj/locations/us-central1/reservations/sandbox-elt-cap",
            "UNEXPECTED_SUCCESS",
        ),
    ],
)
def test_classify_override_result_fail_closed(
    err_msg: str | None,
    res_id: str | None,
    expected: str,
) -> None:
    assert classify_override_result(err_msg, res_id) == expected


def test_probe_override_blocked_and_positive_control() -> None:
    cfg = _make_cfg()

    def _handler(sql: str, _cfg: Any) -> _FakeJob:
        if "w3_positive_canary" in sql:
            return _FakeJob(
                job_id="pos-1",
                reservation_id="sandbox-test-proj:us-central1.sandbox-elt-cap",
            )
        if "SET @@reservation='none'" in sql:
            return _FakeJob(
                job_id="script-1",
                error=RuntimeError("400 Access Denied: Reservation override is denied (DENY_OVERRIDE_TO_NONE)"),
            )
        raise AssertionError(f"Unexpected query: {sql}")

    bq = _FakeBQClient(_handler)
    res = probe_override(cfg, bq_client=bq)
    assert res["status"] == "BLOCKED"
    assert res["positive_control_ok"] is True
    assert res["script_job_id"] == "script-1"
    assert matches_reservation_id("sandbox-test-proj:us-central1.sandbox-elt-cap", "sandbox-elt-cap") is True
    assert matches_reservation_id("projects/p/locations/r/reservations/sandbox-elt-cap", "sandbox-elt-cap") is True
    assert matches_reservation_id("other:us-central1.sandbox-elt-cap-2", "sandbox-elt-cap") is False


def test_probe_override_detects_escape_via_jobs_by_user_not_jobs_by_project() -> None:
    cfg = _make_cfg()

    def _handler(sql: str, _cfg: Any) -> _FakeJob:
        if "w3_positive_canary" in sql:
            return _FakeJob(reservation_id="sandbox-elt-cap")
        if "SET @@reservation='none'" in sql:
            return _FakeJob(job_id="script-escape", reservation_id="sandbox-elt-cap")
        assert "INFORMATION_SCHEMA.JOBS_BY_USER" in sql
        assert "JOBS_BY_PROJECT" not in sql
        return _FakeJob(
            rows=[
                {
                    "job_id": "child-1",
                    "statement_type": "SELECT",
                    "reservation_id": None,
                    "error_result": None,
                }
            ]
        )

    bq = _FakeBQClient(_handler)
    res = probe_override(cfg, bq_client=bq)
    assert res["status"] == "ESCAPE"
    assert res["negative_reservation_id"] is None
    assert res["positive_control_ok"] is True


def test_compute_quota_override_value_units() -> None:
    assert compute_quota_override_value(1.0, "MiBy", "1/d/{project}", 209715200) == (1048576, "MiBy")
    assert compute_quota_override_value(1.0, "By", "1/d/{project}", None) == (1099511627776, "By")
    assert compute_quota_override_value(1.0, "1", "MiBy/d/{project}", None) == (1048576, "MiBy")
    assert compute_quota_override_value(1.0, "1", "1/d/{project}", 209715200) == (1048576, "MiBy")
    assert compute_quota_override_value(2.0, "GiBy", "1/d/{project}", None) == (2048, "GiBy")
    with pytest.raises(ValueError, match="Unable to determine QueryUsagePerDay native unit"):
        compute_quota_override_value(1.0, "1", "1/d/{project}", -1)


def test_setup_governance_guardrails_end_to_end() -> None:
    cfg = _make_cfg()
    calls: list[tuple[str, str, dict[str, Any] | None]] = []
    canary_counter = {"n": 0}

    class _FakeHTTP:
        def request(self, method: str, url: str, **kwargs: Any) -> _FakeResponse:
            calls.append((method, url, kwargs.get("json")))
            if method == "GET" and url.endswith("/reservations/sandbox-elt-cap"):
                return _FakeResponse(404)
            if method == "POST" and "/reservations?reservationId=sandbox-elt-cap" in url:
                return _FakeResponse(200, {"name": "projects/sandbox-test-proj/locations/us-central1/reservations/sandbox-elt-cap"})
            if method == "GET" and url.endswith("/assignments"):
                return _FakeResponse(200, {"assignments": []})
            if method == "POST" and url.endswith("/assignments"):
                return _FakeResponse(200, {"name": "assign-1"})
            if method == "GET" and "consumerQuotaMetrics" in url:
                return _FakeResponse(
                    200,
                    {
                        "metrics": [
                            {
                                "metric": "bigquery.googleapis.com/quota/query/usage",
                                "displayName": "Query usage per day",
                                "unit": "MiBy",
                                "consumerQuotaLimits": [
                                    {
                                        "name": "projects/987654321/services/bigquery.googleapis.com/consumerQuotaMetrics/bigquery.googleapis.com%2Fquota%2Fquery%2Fusage/limits/%2Fd%2F%7Bproject%7D",
                                        "unit": "1/d/{project}",
                                        "quotaBuckets": [{"defaultLimit": "209715200"}],
                                    }
                                ],
                            }
                        ]
                    },
                )
            if method == "GET" and url.endswith("/consumerOverrides"):
                return _FakeResponse(200, {"overrides": []})
            if method == "POST" and "consumerOverrides?force=true" in url:
                assert kwargs["json"] == {"overrideValue": "1048576"}
                return _FakeResponse(200, {"name": "op-quota", "done": True})
            if method == "GET" and url.endswith("/notebookRuntimeTemplates"):
                return _FakeResponse(200, {"notebookRuntimeTemplates": []})
            if method == "POST" and "notebookRuntimeTemplateId=airport-ops-sandbox-runtime" in url:
                body = kwargs["json"]
                assert body["networkSpec"]["enableInternetAccess"] is False
                assert body["idleShutdownConfig"]["idleTimeout"] == "3600s"
                assert body["eucConfig"]["eucDisabled"] is False
                assert body["labels"] == {"sandbox": "airport-ops"}
                return _FakeResponse(200, {"done": True, "response": {"name": "tpl-1"}})
            raise AssertionError(f"Unexpected HTTP call: {method} {url}")

    def _bq_handler(sql: str, _cfg: Any) -> _FakeJob:
        if "SELECT 1 AS reservation_canary" in sql:
            canary_counter["n"] += 1
            res = None if canary_counter["n"] == 1 else "projects/sandbox-test-proj/locations/us-central1/reservations/sandbox-elt-cap"
            return _FakeJob(reservation_id=res)
        if "ALTER PROJECT" in sql:
            assert "DENY_OVERRIDE_TO_NONE" in sql
            return _FakeJob()
        if "EFFECTIVE_PROJECT_OPTIONS" in sql:
            return _FakeJob(rows=[{"option_value": "DENY_OVERRIDE_TO_NONE"}])
        raise AssertionError(f"Unexpected BQ SQL: {sql}")

    summary = setup_governance_guardrails(
        cfg,
        http_session=_FakeHTTP(),
        bq_client=_FakeBQClient(_bq_handler),
        sleep_fn=lambda _: None,
    )
    assert summary["reservation"]["canary_attempts"] == 2
    assert summary["override_mode"]["reservation_override_mode"] == "DENY_OVERRIDE_TO_NONE"
    assert summary["quota"]["override_value"] == 1048576
    assert summary["quota"]["unit"] == "MiBy"
    assert summary["colab_template"]["enable_internet_access"] is False


def test_spark_connect_ttl_and_session_lifecycle() -> None:
    assert sanitize_session_id("Airport_Ops Spark!") == "airport-ops-spark"
    now = datetime.datetime(2026, 1, 1, 2, 15, 0, tzinfo=datetime.timezone.utc)
    create_ts = datetime.datetime(2026, 1, 1, 0, 0, 0, tzinfo=datetime.timezone.utc)
    # ttl = 9000s (2.5h), elapsed = 8100s (2.25h) -> remaining = 900s < 1800s!
    session_expiring = SimpleNamespace(
        state="ACTIVE",
        create_time=create_ts,
        environment_config=SimpleNamespace(
            execution_config=SimpleNamespace(ttl=datetime.timedelta(seconds=9000))
        ),
    )
    # Note: timedelta(seconds=9000).total_seconds() is 9000, whereas .seconds would ALSO be 9000 (<1d),
    # and for >1 day (e.g., 90000s) .total_seconds() handles full duration accurately.
    assert compute_remaining_ttl_seconds(session_expiring, now_fn=lambda: now) == 900

    class _FakeSessionClient:
        def __init__(self, states: list[Any]) -> None:
            self._states = list(states)
            self.deleted = 0

        def get_session(self, name: str) -> Any:
            if not self._states:
                raise NotFound(name)
            nxt = self._states.pop(0)
            if isinstance(nxt, Exception):
                raise nxt
            return nxt

        def delete_session(self, name: str) -> Any:
            self.deleted += 1
            return SimpleNamespace(result=lambda: None)

    term_client = _FakeSessionClient([SimpleNamespace(state="TERMINATED"), NotFound("gone")])
    assert ensure_clean_session_slot(term_client, "sessions/s1", sleep_fn=lambda _: None) == "deleted_terminal"
    assert term_client.deleted == 1

    recycle_client = _FakeSessionClient([session_expiring, NotFound("gone")])
    assert (
        ensure_clean_session_slot(
            recycle_client,
            "sessions/s1",
            now_fn=lambda: now,
            sleep_fn=lambda _: None,
        )
        == "recycled_expiring"
    )
    assert recycle_client.deleted == 1


@pytest.mark.parametrize(
    "non_policy_err",
    [
        "400 Setting @@reservation='none' is not allowed inside a transaction",
        "400 Cannot override reservation option during dry run",
        "400 Access Denied: DENY_ANY_OVERRIDE",
    ],
)
def test_classify_override_rejects_non_policy_false_positives(non_policy_err: str) -> None:
    assert classify_override_result(non_policy_err, None) == "ERROR"


@pytest.mark.parametrize(
    "bad_template",
    [
        {
            "name": "tpl-bad-net",
            "displayName": "airport-ops-sandbox-runtime",
            "networkSpec": {"enableInternetAccess": True},
            "idleShutdownConfig": {"idleTimeout": "3600s"},
            "eucConfig": {"eucDisabled": False},
        },
        {
            "name": "tpl-bad-euc",
            "displayName": "airport-ops-sandbox-runtime",
            "networkSpec": {"enableInternetAccess": False},
            "idleShutdownConfig": {"idleTimeout": "3600s"},
            "eucConfig": {"eucDisabled": True},
        },
        {
            "name": "tpl-bad-idle",
            "displayName": "airport-ops-sandbox-runtime",
            "networkSpec": {"enableInternetAccess": False},
            "idleShutdownConfig": {},
            "eucConfig": {"eucDisabled": False},
        },
    ],
)
def test_setup_governance_rejects_unsafe_existing_colab_template(bad_template: dict[str, Any]) -> None:
    cfg = _make_cfg()

    class _BadTplHTTP:
        def request(self, method: str, url: str, **kwargs: Any) -> _FakeResponse:
            if method == "GET" and url.endswith("/reservations/sandbox-elt-cap"):
                return _FakeResponse(200, {"name": "res"})
            if method == "GET" and url.endswith("/assignments"):
                return _FakeResponse(200, {"assignments": [{"jobType": "QUERY", "assignee": f"projects/{cfg.project_id}"}]})
            if method == "GET" and "consumerQuotaMetrics" in url:
                return _FakeResponse(
                    200,
                    {
                        "metrics": [
                            {
                                "metric": "bigquery.googleapis.com/quota/query/usage",
                                "unit": "MiBy",
                                "consumerQuotaLimits": [
                                    {"name": "lim-1", "unit": "1/d/{project}", "quotaBuckets": [{"defaultLimit": "1"}]}
                                ],
                            }
                        ]
                    },
                )
            if method == "GET" and url.endswith("/consumerOverrides"):
                return _FakeResponse(200, {"overrides": [{"name": "ov-1"}]})
            if method == "PATCH":
                return _FakeResponse(200, {"done": True})
            if method == "GET" and url.endswith("/notebookRuntimeTemplates"):
                return _FakeResponse(200, {"notebookRuntimeTemplates": [bad_template]})
            raise AssertionError(f"Unexpected HTTP call: {method} {url}")

    def _bq_handler(sql: str, _cfg: Any) -> _FakeJob:
        if "SELECT 1 AS reservation_canary" in sql:
            return _FakeJob(reservation_id=f"projects/{cfg.project_id}/locations/{cfg.region}/reservations/{cfg.reservation_id}")
        if "EFFECTIVE_PROJECT_OPTIONS" in sql:
            return _FakeJob(rows=[{"option_value": "DENY_OVERRIDE_TO_NONE"}])
        return _FakeJob()

    with pytest.raises(RuntimeError, match="violates sandbox guardrails"):
        setup_governance_guardrails(
            cfg,
            http_session=_BadTplHTTP(),
            bq_client=_FakeBQClient(_bq_handler),
            sleep_fn=lambda _: None,
        )


def test_storage_compression_falls_back_to_dataset_rest_on_forbidden(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from google.api_core.exceptions import Forbidden

    from airport_ops_demo.sandbox import cli as sandbox_cli

    cfg = _make_cfg()

    class _FakeStorageHTTP:
        def request(self, method: str, url: str, **kwargs: Any) -> _FakeResponse:
            assert method == "GET"
            if url.endswith("/datasets/airport_silver"):
                return _FakeResponse(200, {"storageBillingModel": "PHYSICAL"})
            if url.endswith("/datasets/airport_silver/tables?maxResults=100"):
                return _FakeResponse(
                    200,
                    {"tables": [{"tableReference": {"tableId": "slv_customer_feedback_enriched"}}]},
                )
            if url.endswith("/datasets/airport_silver/tables/slv_customer_feedback_enriched"):
                return _FakeResponse(
                    200,
                    {
                        "type": "TABLE",
                        "numRows": "75",
                        "numTotalLogicalBytes": "36858",
                        "numActiveLogicalBytes": "36858",
                        "numLongTermLogicalBytes": "0",
                        "numTotalPhysicalBytes": "9644",
                        "numActivePhysicalBytes": "9644",
                        "numTimeTravelPhysicalBytes": "0",
                        "numLongTermPhysicalBytes": "0",
                    },
                )
            if "/datasets/" in url and "/tables" not in url:
                return _FakeResponse(404)
            raise AssertionError(f"Unexpected REST call: {url}")

    monkeypatch.setattr(
        sandbox_cli,
        "_run_sql_demo",
        lambda *_a, **_kw: (_ for _ in ()).throw(Forbidden("region-us-central1 TABLE_STORAGE denied")),
    )
    session_calls: list[Any] = []

    def _fake_session_factory(*args: Any, **kwargs: Any) -> _FakeStorageHTTP:
        session_calls.append((args, kwargs))
        return _FakeStorageHTTP()

    monkeypatch.setattr(sandbox_cli, "create_authorized_session", _fake_session_factory)

    result = sandbox_cli._run_demo_target("storage-compression", cfg)
    assert session_calls == [((), {})]
    assert result["ok"] is True
    assert result["source"] == "dataset_tables_rest_fallback"
    assert result["row_count"] == 1
    row = result["rows"][0]
    assert row["dataset_name"] == "airport_silver"
    assert row["table_name"] == "slv_customer_feedback_enriched"
    assert row["storage_billing_model"] == "PHYSICAL"
    assert row["active_compression_ratio"] == 3.82
    assert row["net_physical_savings_pct"] == 73.83
