import re
import sys
from pathlib import Path

import pytest

pytest.importorskip("airflow")

from airflow.models.dagbag import DagBag  # noqa: E402

REPO = Path(__file__).resolve().parents[2]


@pytest.fixture(scope="module")
def dagbag():
    dags_dir = str(REPO / "airflow" / "dags")
    if dags_dir not in sys.path:          # Airflow itself puts the DAGs folder on sys.path at runtime
        sys.path.insert(0, dags_dir)
    return DagBag(dag_folder=dags_dir, include_examples=False)


def test_no_import_errors(dagbag):
    assert dagbag.import_errors == {}


def test_expected_dags_and_schedules(dagbag):
    assert set(dagbag.dags) == {"weather_ingestion_hourly", "tradeops_daily_pipeline"}
    assert str(dagbag.dags["weather_ingestion_hourly"].schedule) == "@hourly"
    assert dagbag.dags["tradeops_daily_pipeline"].catchup is False
    assert dagbag.dags["tradeops_daily_pipeline"].max_active_runs == 1


def test_daily_pipeline_dependencies(dagbag):
    dag = dagbag.dags["tradeops_daily_pipeline"]
    up = lambda t: {x.task_id for x in dag.get_task(t).upstream_list}  # noqa: E731
    assert up("silver_commodities") == {"ingest_eia", "ingest_fred"}
    assert up("silver_weather") == {"silver_commodities"}
    assert up("silver_logistics") == {"silver_weather"}
    assert up("gold_analytics") == {"silver_logistics"}
    assert up("gold_risk_engine") == {"gold_analytics"}
    assert up("ingest_eia") == set() and up("ingest_fred") == set()


def test_every_task_has_retries_and_timeout(dagbag):
    for dag in dagbag.dags.values():
        for task in dag.tasks:
            assert task.retries == 2
            assert task.execution_timeout is not None
            assert task.on_failure_callback


def test_commands_point_at_files_that_exist(dagbag):
    """A typo in a path would only show up at 2 a.m. - catch it here instead."""
    checked = 0
    for dag in dagbag.dags.values():
        for task in dag.tasks:
            cmd = task.bash_command
            for script in re.findall(r"python ((?:[\w./]+)\.py)", cmd):
                assert (REPO / script).exists(), f"{task.task_id}: {script} not found"
                checked += 1
            for module in re.findall(r"python -m ([\w.]+)", cmd):
                assert (REPO / (module.replace(".", "/") + ".py")).exists(), f"{task.task_id}: {module} not found"
                checked += 1
    assert checked == 8
