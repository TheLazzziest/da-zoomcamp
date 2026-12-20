from __future__ import annotations

from airflow.sdk import dag, task
from common import (
    DEFAULT_ARGS,
    START_DATE,
    current_period,
    get_destination,
    interval_schedule,
)

from dlt_sources import pipelines
from dlt_sources.core.containers import Container
from dlt_sources.sources.nyc.enums import NYCTripCategory


@dag(
    dag_id="ingest_nyc",
    schedule=interval_schedule("0 6 1 * *"),
    start_date=START_DATE,
    catchup=False,
    max_active_runs=1,
    max_active_tasks=1,
    default_args=DEFAULT_ARGS,
    tags=["bronze", "nyc"],
)
def ingest_nyc():
    @task
    def run() -> None:
        pipelines.run_nyc(
            list(NYCTripCategory),
            current_period(),
            container=Container(),
            destination=get_destination(),
            pipeline_name="nyc_trip_data_ingestion",
            dataset_name="nyc",
        )

    run()


ingest_nyc()
