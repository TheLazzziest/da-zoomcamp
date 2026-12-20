import datetime

import httpx
import pytest
from airflow.dag_processing.dagbag import DagBag
from airflow.sdk import DagRunState, TaskInstanceState

DAG_IDS = [
    "ingest_zones",
    "ingest_calendar",
    "ingest_weather",
    "ingest_nyc311",
    "ingest_nyc",
]

# Manual runs cover the cron period before this date (CronDataIntervalTimetable).
RUN_DATE = datetime.datetime(2024, 1, 2, 12, tzinfo=datetime.UTC)

ZONE_CSV = (
    '"LocationID","Borough","Zone","service_zone"\n'
    '1,"EWR","Newark Airport","EWR"\n'
    '2,"Queens","Jamaica Bay","Boro Zone"\n'
)

WEATHER_PAYLOAD = {
    "latitude": 40.7128,
    "longitude": -74.006,
    "elevation": 10.0,
    "hourly": {
        "time": [f"2024-01-01T0{i}:00" for i in range(5)],
        "temperature_2m": [1.0, 1.5, 2.0, 2.5, 3.0],
        "relative_humidity_2m": [80, 81, 82, 83, 84],
        "precipitation": [0.0, 0.1, 0.0, 0.0, 0.2],
        "rain": [0.0, 0.1, 0.0, 0.0, 0.2],
        "snowfall": [0.0, 0.0, 0.0, 0.0, 0.0],
        "surface_pressure": [1010.0] * 5,
        "wind_speed_10m": [5.0, 6.0, 7.0, 8.0, 9.0],
        "wind_direction_10m": [180, 190, 200, 210, 220],
        "is_day": [0, 0, 0, 1, 1],
    },
}

SERVICE_REQUESTS = [
    {
        "unique_key": "1",
        "created_date": "2024-01-01T00:04:14.000",
        "complaint_type": "Illegal Parking",
        "status": "Closed",
        "borough": "BRONX",
    }
]

# DAGs whose ingestion can run offline (HTTP mocked), keyed to their patch.
RUNNABLE_DAGS = {
    "ingest_calendar": None,
    "ingest_zones": ("dlt_sources.sources.tlc_lookup.tlc_lookup", ZONE_CSV, "csv"),
    "ingest_weather": ("dlt_sources.sources.weather.weather", WEATHER_PAYLOAD, "json"),
    "ingest_nyc311": ("dlt_sources.sources.nyc311.nyc311", SERVICE_REQUESTS, "json"),
}


def _patch_client(monkeypatch, module_path: str, payload, kind: str) -> None:
    if kind == "csv":

        def handler(request):
            return httpx.Response(200, content=payload.encode())

    else:

        def handler(request):
            return httpx.Response(200, json=payload)

    transport = httpx.MockTransport(handler)
    monkeypatch.setattr(
        f"{module_path}.build_client",
        lambda **kwargs: httpx.Client(transport=transport, **kwargs),
    )


def _assert_all_succeeded(dag, dag_run) -> None:
    assert dag_run.state == DagRunState.SUCCESS
    for task in dag.tasks:
        assert (
            dag_run.get_task_instance(task_id=task.task_id).state
            == TaskInstanceState.SUCCESS
        )


@pytest.mark.parametrize("dag_id", DAG_IDS)
def test_dag_loads_without_import_errors(dagbag: DagBag, dag_id: str):
    assert dagbag.import_errors == {}
    assert dag_id in dagbag.dag_ids


@pytest.mark.parametrize("dag_id", list(RUNNABLE_DAGS))
def test_ingestion_dag_runs_e2e(dagbag: DagBag, monkeypatch, local_bucket, dag_id):
    """Run the DAG in-process (mocks reach the task) and write bronze to a local bucket."""
    patch = RUNNABLE_DAGS[dag_id]
    if patch is not None:
        _patch_client(monkeypatch, *patch)

    dag = dagbag.get_dag(dag_id)
    _assert_all_succeeded(dag, dag.test(logical_date=RUN_DATE))

    assert list(local_bucket.rglob("*.metadata.json")), f"{dag_id} wrote no bronze data"


@pytest.mark.integration
@pytest.mark.parametrize("dag_id", DAG_IDS)
def test_ingestion_dag_runs_on_rustfs(dagbag: DagBag, execution_api, rustfs, dag_id):
    """Run the DAG through the executor against real sources and an S3 (RustFS) bucket."""
    dag = dagbag.get_dag(dag_id)
    _assert_all_succeeded(dag, dag.test(logical_date=RUN_DATE, use_executor=True))

    keys = rustfs.object_keys()
    assert any(key.endswith(".metadata.json") for key in keys), keys
