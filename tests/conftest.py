import pytest


def pytest_addoption(parser):
    parser.addoption(
        "--run-integration",
        action="store_true",
        default=False,
        help="run integration tests (requires Docker, e.g. RustFS/S3)",
    )
    parser.addoption(
        "--dlt-profile",
        action="store",
        default=None,
        help="dlt run-context profile to activate for the test session",
    )


def pytest_collection_modifyitems(config, items):
    if config.getoption("--run-integration"):
        return
    skip = pytest.mark.skip(reason="requires --run-integration")
    for item in items:
        if item.get_closest_marker("integration") is not None:
            item.add_marker(skip)


@pytest.fixture(scope="session", autouse=True)
def dlt_profile(request):
    """Activate the dlt run-context profile requested via ``--dlt-profile`` (may be None)."""
    from dlt.common.runtime.run_context import switch_context, switched_run_context

    profile = request.config.getoption("--dlt-profile")
    with switched_run_context(switch_context(run_dir=None, profile=profile)) as ctx:
        yield ctx
