"""Offline integrity tests for Cloud Composer 3 DAG definitions."""

from __future__ import annotations

import ast
import importlib.util
import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace

import pytest

DAGS_DIR = Path(__file__).resolve().parents[1] / "composer" / "dags"
LAKEHOUSE_DAG = DAGS_DIR / "airport_ops_lakehouse_dag.py"
BAGGAGE_STREAM_DAG = DAGS_DIR / "airport_ops_baggage_stream_dag.py"
EXPECTED_STAGES = [
    "setup",
    "ingestion",
    "bronze",
    "silver",
    "gold",
    "semantic",
    "quality",
    "security",
    "share",
]
MEDALLION_TAG_ORDER = ["bronze", "silver", "gold", "semantic", "quality", "security", "share"]
FORBIDDEN_TOP_LEVEL_MODULES = {
    "requests",
    "google.cloud.bigquery",
    "google.cloud.pubsub_v1",
}
FORBIDDEN_TOP_LEVEL_CALLS = {"Client", "PublisherClient", "urlopen"}


class _FakeTask:
    def __init__(self, operator_name: str, task_id: str, **kwargs: object) -> None:
        self.operator_name = operator_name
        self.task_id = task_id
        self.kwargs = kwargs
        self.downstream: list[_FakeTask] = []

    def __rshift__(self, other: _FakeTask) -> _FakeTask:
        self.downstream.append(other)
        return other


class _FakeDAG:
    def __init__(self, **kwargs: object) -> None:
        self.kwargs = kwargs
        self.tasks: list[_FakeTask] = []

    def __enter__(self):
        return self

    def __exit__(self, *_: object) -> None:
        return None


def _load_dag_with_stubs(
    monkeypatch: pytest.MonkeyPatch, dag_path: Path
) -> tuple[ModuleType, list[_FakeDAG]]:
    """Import a Composer DAG module with lightweight Airflow stubs."""
    dags: list[_FakeDAG] = []

    def _make_dag(**kwargs: object) -> _FakeDAG:
        dag = _FakeDAG(**kwargs)
        dags.append(dag)
        return dag

    def _make_op(name: str):
        def _factory(*, task_id: str, **kwargs: object) -> _FakeTask:
            task = _FakeTask(name, task_id, **kwargs)
            if dags:
                dags[-1].tasks.append(task)
            return task

        return _factory

    airflow = ModuleType("airflow")
    models = ModuleType("airflow.models")
    models.DAG = _make_dag  # type: ignore[attr-defined]
    models.Variable = SimpleNamespace(  # type: ignore[attr-defined]
        get=lambda key, default_var=None: default_var if default_var is not None else f"stub-{key}"
    )

    operators = ModuleType("airflow.operators")
    python_ops = ModuleType("airflow.operators.python")
    python_ops.PythonOperator = _make_op("PythonOperator")  # type: ignore[attr-defined]
    python_ops.get_current_context = dict  # type: ignore[attr-defined]

    providers = ModuleType("airflow.providers")
    providers_google = ModuleType("airflow.providers.google")
    providers_cloud = ModuleType("airflow.providers.google.cloud")
    providers_ops = ModuleType("airflow.providers.google.cloud.operators")
    bq_ops = ModuleType("airflow.providers.google.cloud.operators.bigquery")
    bq_ops.BigQueryInsertJobOperator = _make_op("BigQueryInsertJobOperator")  # type: ignore[attr-defined]
    df_ops = ModuleType("airflow.providers.google.cloud.operators.dataform")
    df_ops.DataformCreateCompilationResultOperator = _make_op(  # type: ignore[attr-defined]
        "DataformCreateCompilationResultOperator"
    )
    df_ops.DataformCreateWorkflowInvocationOperator = _make_op(  # type: ignore[attr-defined]
        "DataformCreateWorkflowInvocationOperator"
    )

    stub_modules = {
        "airflow": airflow,
        "airflow.models": models,
        "airflow.operators": operators,
        "airflow.operators.python": python_ops,
        "airflow.providers": providers,
        "airflow.providers.google": providers_google,
        "airflow.providers.google.cloud": providers_cloud,
        "airflow.providers.google.cloud.operators": providers_ops,
        "airflow.providers.google.cloud.operators.bigquery": bq_ops,
        "airflow.providers.google.cloud.operators.dataform": df_ops,
    }
    for name, mod in stub_modules.items():
        monkeypatch.setitem(sys.modules, name, mod)

    spec = importlib.util.spec_from_file_location(f"_dag_test_{dag_path.stem}", dag_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module, dags


@pytest.mark.parametrize("dag_path", [LAKEHOUSE_DAG, BAGGAGE_STREAM_DAG])
def test_dag_ast_syntax_and_no_top_level_network_calls(dag_path: Path) -> None:
    tree = ast.parse(dag_path.read_text(encoding="utf-8"), filename=str(dag_path))

    for node in tree.body:
        if isinstance(node, ast.Import):
            for alias in node.names:
                assert alias.name not in FORBIDDEN_TOP_LEVEL_MODULES
        elif isinstance(node, ast.ImportFrom) and node.module:
            assert node.module not in FORBIDDEN_TOP_LEVEL_MODULES
        elif isinstance(node, (ast.Assign, ast.Expr)):
            for child in ast.walk(node):
                if isinstance(child, ast.Call):
                    func_name = getattr(child.func, "attr", None) or getattr(
                        child.func, "id", None
                    )
                    assert func_name not in FORBIDDEN_TOP_LEVEL_CALLS


def test_lakehouse_dag_structure_and_medallion_tag_order(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    module, dags = _load_dag_with_stubs(monkeypatch, LAKEHOUSE_DAG)

    assert len(dags) == 1
    dag = dags[0]
    assert dag.kwargs["dag_id"] == "airport_ops_lakehouse"
    assert dag.kwargs["schedule"] is None
    assert dag.kwargs["catchup"] is False
    assert dag.kwargs["default_args"]["retries"] == 0
    assert dag.kwargs["tags"]

    task_ids = [t.task_id for t in dag.tasks]
    assert len(task_ids) == len(set(task_ids)), "Duplicate task_id detected"
    assert module.STAGES == EXPECTED_STAGES

    stage_tasks = [
        t for t in dag.tasks if t.operator_name == "DataformCreateWorkflowInvocationOperator"
    ]
    stage_tags = [
        t.kwargs["workflow_invocation"]["invocation_config"]["included_tags"][0]
        for t in stage_tasks
    ]
    assert stage_tags == EXPECTED_STAGES

    medallion_indices = [stage_tags.index(tag) for tag in MEDALLION_TAG_ORDER]
    assert medallion_indices == sorted(medallion_indices)

    expected_chain = ["compile_repo", *(f"run_{s}" for s in EXPECTED_STAGES), "publish_run_summary"]
    assert task_ids == expected_chain
    for upstream, downstream in zip(dag.tasks, dag.tasks[1:]):
        assert downstream in upstream.downstream


def test_baggage_stream_dag_structure(monkeypatch: pytest.MonkeyPatch) -> None:
    _, dags = _load_dag_with_stubs(monkeypatch, BAGGAGE_STREAM_DAG)

    assert len(dags) == 1
    dag = dags[0]
    assert dag.kwargs["dag_id"] == "airport_ops_baggage_stream_demo"
    assert dag.kwargs["schedule"] is None
    assert dag.kwargs["catchup"] is False
    assert dag.kwargs["default_args"]["retries"] == 0
    assert dag.kwargs["tags"]

    task_ids = [t.task_id for t in dag.tasks]
    assert task_ids == ["publish_baggage_events"]
    assert len(task_ids) == len(set(task_ids))
    assert callable(dag.tasks[0].kwargs["python_callable"])
