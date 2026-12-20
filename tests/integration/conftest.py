import time
import uuid
from dataclasses import dataclass
from typing import Any

import boto3
import httpx
import pytest
from botocore.config import Config
from testcontainers.core.container import DockerContainer

RUSTFS_IMAGE = "rustfs/rustfs:1.0.0-rc.6"
RUSTFS_ACCESS_KEY = "rustfsadmin"
RUSTFS_SECRET_KEY = "rustfsadmin"
RUSTFS_REGION = "us-east-1"


@dataclass
class RustFS:
    endpoint: str
    bucket: str
    client: Any

    def object_keys(self) -> list[str]:
        response = self.client.list_objects_v2(Bucket=self.bucket)
        return [obj["Key"] for obj in response.get("Contents", [])]


@pytest.fixture(scope="session")
def rustfs_server():
    """Start RustFS once per session; yields ``(endpoint, boto3 client)``."""
    container = (
        DockerContainer(RUSTFS_IMAGE)
        .with_env("RUSTFS_ADDRESS", "0.0.0.0:9000")
        .with_env("RUSTFS_CONSOLE_ADDRESS", "0.0.0.0:9001")
        .with_env("RUSTFS_ACCESS_KEY", RUSTFS_ACCESS_KEY)
        .with_env("RUSTFS_SECRET_KEY", RUSTFS_SECRET_KEY)
        .with_exposed_ports(9000)
    )
    with container:
        endpoint = (
            f"http://{container.get_container_host_ip()}:"
            f"{container.get_exposed_port(9000)}"
        )
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            try:
                if httpx.get(f"{endpoint}/health", timeout=2).status_code == 200:
                    break
            except httpx.HTTPError:
                time.sleep(1)
        else:
            raise RuntimeError("RustFS did not become healthy in time")

        client = boto3.client(
            "s3",
            endpoint_url=endpoint,
            aws_access_key_id=RUSTFS_ACCESS_KEY,
            aws_secret_access_key=RUSTFS_SECRET_KEY,
            region_name=RUSTFS_REGION,
            config=Config(s3={"addressing_style": "path"}),
        )
        yield endpoint, client


@pytest.fixture
def rustfs(rustfs_server, dlt_env, monkeypatch):
    """Create a fresh bucket and point the dlt filesystem destination at it."""
    endpoint, client = rustfs_server
    bucket = f"bronze-{uuid.uuid4().hex[:12]}"
    client.create_bucket(Bucket=bucket)

    monkeypatch.setenv("DESTINATION__FILESYSTEM__BUCKET_URL", f"s3://{bucket}")
    monkeypatch.setenv(
        "DESTINATION__FILESYSTEM__CREDENTIALS__AWS_ACCESS_KEY_ID", RUSTFS_ACCESS_KEY
    )
    monkeypatch.setenv(
        "DESTINATION__FILESYSTEM__CREDENTIALS__AWS_SECRET_ACCESS_KEY", RUSTFS_SECRET_KEY
    )
    monkeypatch.setenv("DESTINATION__FILESYSTEM__CREDENTIALS__ENDPOINT_URL", endpoint)
    monkeypatch.setenv(
        "DESTINATION__FILESYSTEM__CREDENTIALS__REGION_NAME", RUSTFS_REGION
    )
    return RustFS(endpoint=endpoint, bucket=bucket, client=client)
