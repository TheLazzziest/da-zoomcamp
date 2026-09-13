import time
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
RUSTFS_BUCKET = "bronze"


@dataclass
class RustFS:
    endpoint: str
    bucket: str
    client: Any

    def object_keys(self) -> list[str]:
        response = self.client.list_objects_v2(Bucket=self.bucket)
        return [obj["Key"] for obj in response.get("Contents", [])]


@pytest.fixture(scope="session")
def rustfs(tmp_path_factory):
    """Start RustFS, create the bucket, and point the dlt filesystem destination at it."""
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
            region_name="us-east-1",
            config=Config(s3={"addressing_style": "path"}),
        )
        client.create_bucket(Bucket=RUSTFS_BUCKET)

        env = pytest.MonkeyPatch()
        env.setenv("DESTINATION__FILESYSTEM__BUCKET_URL", f"s3://{RUSTFS_BUCKET}")
        env.setenv(
            "DESTINATION__FILESYSTEM__CREDENTIALS__AWS_ACCESS_KEY_ID", RUSTFS_ACCESS_KEY
        )
        env.setenv(
            "DESTINATION__FILESYSTEM__CREDENTIALS__AWS_SECRET_ACCESS_KEY",
            RUSTFS_SECRET_KEY,
        )
        env.setenv("DESTINATION__FILESYSTEM__CREDENTIALS__ENDPOINT_URL", endpoint)
        env.setenv("DESTINATION__FILESYSTEM__CREDENTIALS__REGION_NAME", "us-east-1")
        env.setenv("DLT_DATA_DIR", str(tmp_path_factory.mktemp("dlt")))

        yield RustFS(endpoint=endpoint, bucket=RUSTFS_BUCKET, client=client)
        env.undo()
