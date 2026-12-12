"""Disposable S3 service for the opt-in RustFS integration tests."""

from __future__ import annotations

import os
import secrets
import subprocess
from collections.abc import Iterator
from contextlib import closing, contextmanager
from time import monotonic, sleep

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError, ConnectionClosedError, EndpointConnectionError

from grapharrow.config import GraphArrowSettings

# RustFS 1.0.7, pinned for both Linux CI and local Docker.
_IMAGE = "rustfs/rustfs@sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c"
BUCKET = "grapharrow-tests"


@contextmanager
def rustfs_service() -> Iterator[GraphArrowSettings]:
    access_key = secrets.token_hex(10).upper()
    secret_key = secrets.token_hex(20)
    container = subprocess.check_output(
        [
            "docker",
            "run",
            "--detach",
            "--rm",
            "--publish",
            "127.0.0.1::9000",
            "--mount",
            "type=tmpfs,destination=/data,tmpfs-mode=1777",
            "--env",
            "RUSTFS_ACCESS_KEY",
            "--env",
            "RUSTFS_SECRET_KEY",
            "--env",
            "RUSTFS_CONSOLE_ENABLE=false",
            _IMAGE,
            "/data",
        ],
        env=dict(os.environ, RUSTFS_ACCESS_KEY=access_key, RUSTFS_SECRET_KEY=secret_key),
        text=True,
        timeout=180,
    ).strip()
    try:
        endpoint = subprocess.check_output(
            ["docker", "port", container, "9000/tcp"], text=True, timeout=15
        ).strip()
        settings = GraphArrowSettings(
            _env_file=None,
            s3_endpoint=endpoint,
            s3_scheme="http",
            s3_region="us-east-1",
            s3_access_key=access_key,
            s3_secret_key=secret_key,
            s3_session_token=None,
            s3_anonymous=False,
        )
        _create_test_bucket(endpoint, access_key, secret_key)
        yield settings
    finally:
        subprocess.run(["docker", "stop", container], check=True, capture_output=True, timeout=30)


def _create_test_bucket(endpoint: str, access_key: str, secret_key: str) -> None:
    with closing(
        boto3.client(
            "s3",
            endpoint_url=f"http://{endpoint}",
            region_name="us-east-1",
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            config=Config(
                connect_timeout=2,
                read_timeout=3,
                retries={"total_max_attempts": 1},
                s3={"addressing_style": "path"},
            ),
        )
    ) as client:
        deadline = monotonic() + 60
        while True:
            try:
                client.create_bucket(Bucket=BUCKET)
                return
            except (ConnectionClosedError, EndpointConnectionError):
                if monotonic() >= deadline:
                    raise
            except ClientError as error:
                if error.response["ResponseMetadata"]["HTTPStatusCode"] != 503:
                    raise
                if monotonic() >= deadline:
                    raise
            sleep(0.25)
