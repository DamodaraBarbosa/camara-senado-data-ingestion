"""Graph of the ingestion DAGs. Needs Airflow, so it only runs in the `test-dags` CI job."""
import importlib.util
from pathlib import Path

import pytest

pytest.importorskip("airflow.providers.amazon.aws.operators.ecs")

DAG_FILE = Path(__file__).resolve().parents[2] / "airflow" / "dags" / "camera_ingestion_dag.py"


@pytest.fixture(scope="module")
def module():
    # Loaded by path: the repo's airflow/ folder would shadow the package in a regular import
    spec = importlib.util.spec_from_file_location("camera_ingestion_dag", DAG_FILE)
    loaded = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(loaded)
    return loaded


@pytest.fixture(params=["dev", "prod"])
def env_dag(request, module):
    suffix = "_prod" if request.param == "prod" else ""
    return request.param, getattr(module, f"camara_ingestion_pipeline{suffix}")


def test_dbt_is_the_only_leaf(env_dag):
    _, dag = env_dag
    assert [task.task_id for task in dag.leaves] == ["run_dbt_build"]


def test_dbt_waits_for_the_whole_ingestion(env_dag):
    _, dag = env_dag
    dbt = dag.get_task("run_dbt_build")
    ingestion = {task.task_id for task in dag.tasks} - {"run_dbt_build"}

    assert len(ingestion) == 56
    assert dbt.get_flat_relative_ids(upstream=True) == ingestion
    assert dbt.trigger_rule == "all_success"


def test_dbt_runs_in_its_own_environment(env_dag):
    env, dag = env_dag
    dbt = dag.get_task("run_dbt_build")

    assert dbt.cluster == f"dataplatform-ecs-cluster-{env}"
    assert dbt.task_definition == f"dataplatform-dbt-task-{env}"
    assert dbt.overrides["containerOverrides"][0]["name"] == "dbt-container"
    assert dbt.retries == 0
    assert dbt.pool == "default_pool"


def test_failure_alert_names_the_log_group_of_the_task(module, env_dag, monkeypatch):
    import boto3
    from types import SimpleNamespace
    from unittest.mock import MagicMock

    env, dag = env_dag
    sns = MagicMock()
    monkeypatch.setattr(module, "ALERT_SNS_TOPIC_ARN", "arn:test")
    monkeypatch.setattr(boto3, "client", lambda name: sns)

    task = dag.get_task("run_dbt_build")
    module.notify_failure({"task_instance": SimpleNamespace(task=task, task_id=task.task_id)})

    assert f"/ecs/dataplatform-dbt-task-{env}" in sns.publish.call_args.kwargs["Message"]
