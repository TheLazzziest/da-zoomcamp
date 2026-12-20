import os
import secrets
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import httpx
import pytest

# Must be set before Airflow's config is first loaded by test modules.
os.environ.setdefault("AIRFLOW_HOME", tempfile.mkdtemp(prefix="airflow-tests-"))

DAGS_DIR = Path(__file__).resolve().parent.parent / "dags"
os.environ.setdefault("AIRFLOW__CORE__DAGS_FOLDER", str(DAGS_DIR))
os.environ.setdefault("AIRFLOW__CORE__EXECUTOR", "LocalExecutor")
os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "false")
# The executor (test process) signs task-runner JWTs that the api-server verifies.
# Without a shared secret both sides generate their own and the task fails with
# "Invalid auth token".
os.environ.setdefault("AIRFLOW__API_AUTH__JWT_SECRET", secrets.token_urlsafe(64))
os.environ["PYTHONPATH"] = os.pathsep.join(
    filter(None, [str(DAGS_DIR), os.environ.get("PYTHONPATH")])
)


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


def get_free_port():
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("localhost", 0))
        return s.getsockname()[1]


@pytest.fixture(scope="session")
def airflow_db():
    """Migrate the Airflow metadata DB once per session (Airflow 3 has no ``db init``)."""
    subprocess.run(
        [sys.executable, "-m", "airflow", "db", "migrate"],
        check=True,
        capture_output=True,
    )


@pytest.fixture(scope="session")
def execution_api(airflow_db):
    """Run the Airflow Execution API for ``dag.test(use_executor=True)``.

    In-process ``dag.test()`` does not need it.
    """
    port = get_free_port()
    api = subprocess.Popen(
        [sys.executable, "-m", "airflow", "api-server", "--port", str(port)],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        health_url = f"http://127.0.0.1:{port}/api/v2/monitor/health"
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            try:
                if httpx.get(health_url, timeout=2).status_code == 200:
                    break
            except httpx.HTTPError:
                pass
            time.sleep(1)
        else:
            raise RuntimeError("Airflow api-server did not become healthy")

        os.environ["AIRFLOW__CORE__EXECUTION_API_SERVER_URL"] = (
            f"http://127.0.0.1:{port}/execution/"
        )
        yield f"http://127.0.0.1:{port}"
    finally:
        api.terminate()
        api.wait(timeout=30)


@pytest.fixture(scope="session")
def dagbag(airflow_db):
    from airflow.dag_processing.dagbag import DagBag

    return DagBag(dag_folder=str(DAGS_DIR))


@pytest.fixture
def dlt_env(monkeypatch, tmp_path):
    """Route every DAG's bronze load to the dlt filesystem destination, isolated per test."""
    monkeypatch.setenv("DLT_DATA_DIR", str(tmp_path / "dlt"))
    monkeypatch.setenv("RUNTIME__DLTHUB_TELEMETRY", "false")
    monkeypatch.setenv("AIRFLOW_VAR_DESTINATION", "filesystem")


@pytest.fixture
def local_bucket(dlt_env, monkeypatch, tmp_path):
    """Point the dlt filesystem destination at a throwaway local bucket."""
    bucket = tmp_path / "bucket"
    bucket.mkdir()
    monkeypatch.setenv("DESTINATION__FILESYSTEM__BUCKET_URL", f"file://{bucket}")
    return bucket


@pytest.fixture(scope="session", autouse=True)
def dlt_profile(request):
    """Activate the dlt run-context profile requested via ``--dlt-profile`` (may be None)."""
    from dlt.common.runtime.run_context import switch_context, switched_run_context

    profile = request.config.getoption("--dlt-profile")
    with switched_run_context(switch_context(run_dir=None, profile=profile)) as ctx:
        yield ctx
