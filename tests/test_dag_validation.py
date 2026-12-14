"""DAG structure, task dependency, and AWS Step Functions ASL validation tests."""

from __future__ import annotations

import importlib
import json
from pathlib import Path

import pytest

airflow = pytest.importorskip("airflow")
from airflow.models import DagBag  # noqa: E402


REPO_ROOT = Path(__file__).resolve().parents[1]
DAGS_DIR = REPO_ROOT / "dags"
ASL_PATH = REPO_ROOT / "step_functions" / "etl_search_indexing_state_machine.asl.json"


def test_dag_bag_loads_without_import_errors() -> None:
    """Verify DagBag parses all DAGs under dags/ with zero import errors."""
    dag_bag = DagBag(dag_folder=str(DAGS_DIR), include_examples=False)
    assert len(dag_bag.import_errors) == 0, f"DAG import errors: {dag_bag.import_errors}"
    assert "aws_etl_search_indexing_pipeline" in dag_bag.dags


def test_dag_task_graph_and_configuration() -> None:
    """Verify expected tasks, upstream/downstream edges, schedule, and retry policy."""
    dag_bag = DagBag(dag_folder=str(DAGS_DIR), include_examples=False)
    dag = dag_bag.dags["aws_etl_search_indexing_pipeline"]

    expected_tasks = {
        "discover_raw_s3_object",
        "validate_s3_schema_and_nulls",
        "trigger_glue_or_step_function",
        "upsert_postgres_and_dynamodb",
        "index_opensearch_with_dlq",
    }
    assert set(dag.task_ids) == expected_tasks
    assert dag.catchup is False
    assert dag.max_active_runs == 1

    t_discover = dag.get_task("discover_raw_s3_object")
    t_validate = dag.get_task("validate_s3_schema_and_nulls")
    t_transform = dag.get_task("trigger_glue_or_step_function")
    t_upsert = dag.get_task("upsert_postgres_and_dynamodb")
    t_index = dag.get_task("index_opensearch_with_dlq")

    assert t_validate.task_id in t_discover.downstream_task_ids
    assert t_transform.task_id in t_validate.downstream_task_ids
    assert t_upsert.task_id in t_transform.downstream_task_ids
    assert t_index.task_id in t_upsert.downstream_task_ids

    for task in dag.tasks:
        assert task.retries >= 2


def test_step_functions_asl_structure_and_states() -> None:
    """Validate Step Functions ASL JSON syntax, states, retry/catch handlers, and terminal states."""
    assert ASL_PATH.is_file(), f"Missing ASL file at {ASL_PATH}"
    asl = json.loads(ASL_PATH.read_text(encoding="utf-8"))

    assert asl.get("StartAt") == "ValidateRawDataQuality"
    states = asl.get("States", {})

    required_states = {
        "ValidateRawDataQuality",
        "EvaluateQualityGate",
        "RunGlueTransformationJob",
        "IndexCuratedDocumentsParallel",
        "SendToDeadLetterQueue",
        "PipelineFailedWithDLQ",
        "PipelineSucceeded",
    }
    assert required_states.issubset(set(states.keys()))

    validate_state = states["ValidateRawDataQuality"]
    assert validate_state["Type"] == "Task"
    assert any(c.get("Next") == "SendToDeadLetterQueue" for c in validate_state.get("Catch", []))

    parallel_state = states["IndexCuratedDocumentsParallel"]
    assert parallel_state["Type"] == "Parallel"
    assert len(parallel_state.get("Branches", [])) == 3

    assert states["PipelineSucceeded"]["Type"] == "Succeed"
    assert states["PipelineFailedWithDLQ"]["Type"] == "Fail"


def test_dag_module_executes_end_to_end_in_local_mode(
    aws_mock_env: dict,
    fake_pg_store: tuple[dict, object],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Run DAG Python callables sequentially with mocked S3, DynamoDB, PostgreSQL, and OpenSearch."""
    store, pg_factory = fake_pg_store
    dag_mod = importlib.import_module("dags.etl_search_indexing_dag")

    import src.loaders as loaders_mod
    import src.opensearch_indexer as os_mod

    monkeypatch.setattr(loaders_mod.PostgreSQLUpsertLoader, "from_dsn", classmethod(lambda cls, dsn: cls(pg_factory)))

    fake_os = FakeOpenSearchClientWrapper()
    monkeypatch.setattr(
        os_mod.OpenSearchBulkIndexer,
        "from_config",
        classmethod(
            lambda cls, **kwargs: cls(
                client=fake_os,
                s3_client=aws_mock_env["s3"],
                index_name="test-docs-index",
                dlq_bucket=aws_mock_env["dlq_bucket"],
                dlq_prefix="dlq/opensearch",
                bulk_size=10,
                max_retries=1,
            )
        ),
    )

    class DummyTI:
        def __init__(self) -> None:
            self._data: dict[tuple[str, str], object] = {}

        def xcom_push(self, key: str, value: object, task_ids: str = "manual") -> None:
            self._data[(task_ids, key)] = value

        def xcom_pull(self, task_ids: str, key: str) -> object:
            return self._data.get((task_ids, key))

    class DummyRun:
        run_id = "manual__2026-12-01T10:00:00+00:00"
        conf = {
            "raw_s3_bucket": aws_mock_env["raw_bucket"],
            "raw_s3_key": aws_mock_env["raw_key"],
            "batch_id": "batch-dag-e2e-01",
            "orchestration_mode": "local",
            "ensure_os_index": True,
        }

    ti = DummyTI()
    run = DummyRun()

    # Bind task_ids dynamically for simple test XCom routing
    orig_push = ti.xcom_push
    call_stack: list[str] = []

    def tracked_push(key: str, value: object) -> None:
        current_task = call_stack[-1] if call_stack else "unknown"
        orig_push(key=key, value=value, task_ids=current_task)

    ti.xcom_push = tracked_push  # type: ignore[method-assign]

    for task_id, fn in [
        ("discover_raw_s3_object", dag_mod.discover_raw_s3_object),
        ("validate_s3_schema_and_nulls", dag_mod.validate_s3_schema_and_nulls),
        ("trigger_glue_or_step_function", dag_mod.trigger_glue_or_step_function),
        ("upsert_postgres_and_dynamodb", dag_mod.upsert_postgres_and_dynamodb),
        ("index_opensearch_with_dlq", dag_mod.index_opensearch_with_dlq),
    ]:
        call_stack.append(task_id)
        fn(ti=ti, dag_run=run)

    summary = ti.xcom_pull(task_ids="index_opensearch_with_dlq", key="pipeline_summary")
    assert summary is not None
    assert summary["curated_count"] == 2
    assert summary["postgres_upserted"] == 2
    assert summary["dynamodb_upserted"] == 2
    assert summary["opensearch_indexed"] == 2
    assert summary["opensearch_dlq_written"] == 0
    assert len(store) == 2
    assert len(fake_os.indexed_docs) == 2


class FakeOpenSearchClientWrapper:
    """Lightweight OpenSearch client stand-in for DAG end-to-end test."""

    def __init__(self) -> None:
        self.indices = type("Indices", (), {"_created": set(), "exists": lambda self, index: index in self._created, "create": lambda self, index, body: self._created.add(index)})()
        self.indexed_docs: dict[str, dict] = {}

    def bulk(self, body: str) -> dict:
        lines = [line for line in body.strip().splitlines() if line.strip()]
        items = []
        for i in range(0, len(lines), 2):
            action = json.loads(lines[i])
            doc = json.loads(lines[i + 1])
            doc_id = action["index"]["_id"]
            self.indexed_docs[doc_id] = doc
            items.append({"index": {"_index": action["index"]["_index"], "_id": doc_id, "status": 200}})
        return {"took": 2, "errors": False, "items": items}