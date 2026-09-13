from pathlib import Path

import pendulum
import pytest
from airflow.dag_processing.dagbag import DagBag

from dlt_sources import pipelines
from dlt_sources.core.containers import Container
from dlt_sources.core.enums import Destination

DAGS_DIR = Path(__file__).resolve().parents[2] / "dags"

PERIOD = pendulum.interval(pendulum.parse("2024-01-01"), pendulum.parse("2024-01-04"))

DAG_IDS = [
    "ingest_zones",
    "ingest_calendar",
    "ingest_weather",
    "ingest_nyc311",
    "ingest_nyc",
]


@pytest.fixture(scope="module")
def dagbag() -> DagBag:
    return DagBag(dag_folder=str(DAGS_DIR))


@pytest.mark.parametrize("dag_id", DAG_IDS)
def test_dag_loads_without_import_errors(dagbag: DagBag, dag_id: str):
    assert dagbag.import_errors == {}
    assert dag_id in dagbag.dag_ids


@pytest.mark.integration
def test_bronze_calendar_to_rustfs(rustfs):
    info = pipelines.run_calendar(
        PERIOD,
        container=Container(),
        granularities=["daily"],
        destination=Destination.S3,
        pipeline_name="test_bronze_s3",
        dataset_name="calendar",
        dev_mode=True,
    )

    assert info.loads_ids
    keys = rustfs.object_keys()
    assert any(key.endswith(".metadata.json") for key in keys), keys
