import pendulum
import pytest

from dlt_sources import pipelines
from dlt_sources.core.containers import Container
from dlt_sources.core.enums import Destination

pytestmark = pytest.mark.integration

PERIOD = pendulum.interval(pendulum.parse("2024-01-01"), pendulum.parse("2024-01-04"))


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
