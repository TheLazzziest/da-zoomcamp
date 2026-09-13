import datetime

import common
import httpx
import pendulum
import pytest
from airflow.dag_processing.dagbag import DagBag

DAG_IDS = [
    "ingest_zones",
    "ingest_calendar",
    "ingest_weather",
    "ingest_nyc311",
    "ingest_nyc",
]

INTERVAL_START = datetime.datetime(2024, 1, 1, tzinfo=datetime.UTC)
INTERVAL_END = datetime.datetime(2024, 1, 2, tzinfo=datetime.UTC)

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


def _run_dag(dagbag: DagBag, dag_id: str, monkeypatch) -> None:
    monkeypatch.setattr(
        common,
        "get_current_context",
        lambda: {
            "data_interval_start": INTERVAL_START,
            "data_interval_end": INTERVAL_END,
        },
    )
    task = dagbag.get_dag(dag_id).get_task("run")
    task.python_callable()


@pytest.mark.parametrize("dag_id", DAG_IDS)
def test_dag_loads_without_import_errors(dagbag: DagBag, dag_id: str):
    assert dagbag.import_errors == {}
    assert dag_id in dagbag.dag_ids


@pytest.mark.parametrize("dag_id", list(RUNNABLE_DAGS))
def test_ingestion_dag_runs_e2e(dagbag, monkeypatch, local_bucket, dag_id):
    patch = RUNNABLE_DAGS[dag_id]
    if patch is not None:
        module_path, payload, kind = patch
        _patch_client(monkeypatch, module_path, payload, kind)

    _run_dag(dagbag, dag_id, monkeypatch)

    assert list(local_bucket.rglob("*.metadata.json")), f"{dag_id} wrote no bronze data"


@pytest.mark.integration
def test_bronze_calendar_to_rustfs(rustfs):
    from dlt_sources import pipelines
    from dlt_sources.core.containers import Container
    from dlt_sources.core.enums import Destination

    info = pipelines.run_calendar(
        pendulum.interval(pendulum.parse("2024-01-01"), pendulum.parse("2024-01-04")),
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
