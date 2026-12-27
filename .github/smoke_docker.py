"""Exercise a local image without publishing it or using user database paths."""

from __future__ import annotations

import argparse
import json
import secrets
import subprocess
import tempfile
import time
from importlib.metadata import version
from pathlib import Path
from uuid import uuid4

import httpx
from neo4j import GraphDatabase
from neo4j.exceptions import AuthError, ServiceUnavailable, SessionExpired

HARDENED = (
    "--read-only",
    "--tmpfs",
    "/tmp:rw,nosuid,nodev,noexec,mode=1777",
    "--cap-drop=ALL",
    "--security-opt=no-new-privileges",
)


def docker(*args: str) -> str:
    return subprocess.check_output(["docker", *args], text=True).strip()


def wait_ready(url: str) -> None:
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        try:
            response = httpx.get(url + "/health", timeout=2)
            if response.status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.5)
    raise RuntimeError("Container HTTP server did not become ready")


def count(client: httpx.Client) -> None:
    response = client.post("/v1/query", json={"query": "MATCH (n:Device) RETURN count(n) AS n"})
    assert response.status_code == 200, response.text
    assert response.json()["data"]["rows"] == [{"n": 2}], response.text


RUNTIME_CHECK = """
import bz2, ctypes, decimal, grp, lzma, os, pwd, shutil, ssl, sys, tempfile, uuid, zlib
from importlib.metadata import version
from importlib.util import find_spec
from pathlib import Path

import pyarrow
from grapharrow.app import build_application

assert f"{sys.version_info.major}.{sys.version_info.minor}" == sys.argv[1], sys.version
assert (os.getuid(), os.getgid(), os.geteuid(), os.getegid()) == (65532,) * 4
assert not any(account.pw_uid == 0 for account in pwd.getpwall())
assert not any(group.gr_gid == 0 for group in grp.getgrall())
assert os.statvfs("/").f_flag & os.ST_RDONLY, "The root filesystem must be read-only"
assert not os.access("/app/.venv", os.W_OK)
for command in ("sh", "bash", "apt", "apt-get", "dpkg", "pip", "uv", "gcc", "curl", "wget"):
    assert shutil.which(command) is None, command
for module in ("pip", "ensurepip", "agent_native_graph", "neo4j"):
    assert find_spec(module) is None, module
status = dict(line.split(":", 1) for line in Path("/proc/self/status").read_text().splitlines())
assert int(status["NoNewPrivs"]) == 1
assert int(status["CapEff"], 16) == int(status["CapBnd"], 16) == 0
assert ssl.create_default_context().get_ca_certs()
assert uuid.uuid4().version == 4

packages = ("boto3", "azure-identity", "azure-storage-blob", "google-cloud-storage", "deltalake")
for package in packages:
    version(package)
with tempfile.TemporaryDirectory() as work:
    app = build_application(work)
    app.use_cases.cypher.execute("CREATE (:Local {value:1})")
sdk_modules = ("boto3", "botocore", "azure.identity", "azure.storage.blob",
               "google.cloud.storage", "deltalake")
assert not [name for name in sys.modules if any(
    name == sdk or name.startswith(sdk + ".") for sdk in sdk_modules)]
import boto3, azure.identity, azure.storage.blob, google.cloud.storage, deltalake
print(version("grapharrow"))
"""


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("image")
    parser.add_argument("--expected-version", default=version("grapharrow"))
    parser.add_argument("--expected-python", default="3.15", help="Expected Python major.minor")
    parser.add_argument("--storage-backend", choices=("native", "delta"), default="native")
    args = parser.parse_args()
    expected = args.expected_version
    installed = docker(
        "run",
        "--rm",
        *HARDENED,
        "--entrypoint",
        "/app/.venv/bin/python",
        args.image,
        "-c",
        RUNTIME_CHECK,
        args.expected_python,
    )
    assert installed == expected, (installed, expected)
    identity = "grapharrow-smoke-" + uuid4().hex[:12]
    volume = identity + "-data"
    rest_key, ana_key, bolt_key = (secrets.token_urlsafe(32) for _ in range(3))
    docker("volume", "create", volume)
    container = None
    bolt_container = None
    try:
        with tempfile.TemporaryDirectory(prefix="grapharrow-docker-auth-") as temporary:
            root = Path(temporary)
            auth = root / "clients.json"
            auth.write_text(json.dumps({"clients": [{"id": "smoke", "api_key": ana_key}]}))
            auth.chmod(0o644)  # Disposable file read by the container, never a host credential.
            environment = root / "server.env"
            environment.write_text(
                f"GRAPHARROW_SERVER_AUTH_TOKEN={rest_key}\n"
                f"GRAPHARROW_BOLT_AUTH_TOKEN={bolt_key}\n"
                f"GRAPHARROW_STORAGE_BACKEND={args.storage_backend}\n"
                "ANA_AUTH_FILE=/run/grapharrow/clients.json\n"
            )
            environment.chmod(0o600)
            container = docker(
                "run",
                "-d",
                *HARDENED,
                "--name",
                identity,
                "--env-file",
                str(environment),
                "--mount",
                f"type=bind,source={auth},target=/run/grapharrow/clients.json,readonly",
                "--mount",
                f"type=volume,source={volume},target=/data",
                "-p",
                "127.0.0.1::8000",
                args.image,
            )
            http_port = docker("port", container, "8000/tcp").rsplit(":", 1)[1]
            url = "http://127.0.0.1:" + http_port
            wait_ready(url)
            with httpx.Client(base_url=url, timeout=15) as public:
                assert public.post("/v1/query", json={"query": "RETURN 1"}).status_code == 401
                assert public.post("/sessions").status_code == 401
                assert public.get("/openapi.json").json()["info"]["version"] == expected
            with httpx.Client(
                base_url=url, headers={"Authorization": "Bearer " + rest_key}, timeout=15
            ) as rest:
                ids = []
                for name in ("alpha", "beta"):
                    response = rest.post(
                        "/v1/nodes",
                        json={
                            "labels": ["Device"] + (["Target"] if name == "beta" else []),
                            "properties": {"name": name},
                        },
                    )
                    assert response.status_code == 201, response.text
                    ids.append(response.json()["data"]["id"])
                response = rest.post(
                    "/v1/edges", json={"src_id": ids[0], "dst_id": ids[1], "rel_type": "LINK"}
                )
                assert response.status_code == 201, response.text
                count(rest)
                sessions = []
                for label in ("Device", "Target"):
                    headers = {"Authorization": "Bearer " + ana_key}
                    response = rest.post("/sessions", headers=headers)
                    assert response.status_code == 201, response.text
                    sid = response.json()["session_id"]
                    assert response.headers["X-ANA-Session"] == sid
                    headers["X-ANA-Session"] = sid
                    response = rest.post(
                        "/tools/call",
                        headers=headers,
                        json={"tool": "count_nodes", "args": {"label": label}},
                    )
                    assert response.status_code == 200, response.text
                    assert response.headers["X-ANA-Session"] == sid
                    assert response.json()["result"]["handle"] == "h1"
                    sessions.append(headers)
                for headers, expected_count in zip(sessions, (2, 1), strict=True):
                    response = rest.post(
                        "/tools/call",
                        headers=headers,
                        json={"tool": "fetch", "args": {"from": "h1"}},
                    )
                    assert response.json()["result"]["rows"] == [[expected_count]], response.text
                    assert rest.delete("/sessions/current", headers=headers).status_code == 204
                bolt_container = docker(
                    "run",
                    "-d",
                    *HARDENED,
                    "--name",
                    identity + "-bolt",
                    "--env-file",
                    str(environment),
                    "--mount",
                    f"type=volume,source={volume},target=/data",
                    "-p",
                    "127.0.0.1::7687",
                    args.image,
                    "grapharrow-bolt",
                    "--host",
                    "0.0.0.0",
                    "--port",
                    "7687",
                    "--no-query-log",
                )
                bolt_port = docker("port", bolt_container, "7687/tcp").rsplit(":", 1)[1]
                bolt_url = "bolt://127.0.0.1:" + bolt_port
                deadline = time.monotonic() + 30
                while True:
                    try:
                        with GraphDatabase.driver(
                            bolt_url, auth=("smoke", bolt_key), connection_timeout=2
                        ) as driver:
                            driver.verify_connectivity()
                            with driver.session() as session:
                                assert (
                                    session.run("MATCH (n:Device) RETURN count(n) AS n").single()[
                                        "n"
                                    ]
                                    == 2
                                )
                        break
                    except (ServiceUnavailable, SessionExpired):
                        # Retry connection setup only; an assertion is a semantic failure.
                        if time.monotonic() >= deadline:
                            raise
                        time.sleep(0.5)
                try:
                    with GraphDatabase.driver(
                        bolt_url, auth=("smoke", "wrong"), connection_timeout=2
                    ) as driver:
                        driver.verify_connectivity()
                except AuthError:
                    pass
                else:
                    raise AssertionError("Bolt accepted an invalid password")
                docker("stop", "--time", "5", bolt_container)
                assert docker("inspect", "--format", "{{.State.ExitCode}}", bolt_container) == "0"
                docker("restart", container)
                http_port = docker("port", container, "8000/tcp").rsplit(":", 1)[1]
                restarted_url = "http://127.0.0.1:" + http_port
                wait_ready(restarted_url)
                with httpx.Client(
                    base_url=restarted_url, headers={"Authorization": "Bearer " + rest_key}
                ) as reopened:
                    count(reopened)
            print(
                f"Docker smoke passed: {args.image}, GraphArrow {expected}; "
                "REST/ANA/Bolt and persistence"
            )
    finally:
        for process in (bolt_container, container):
            if process:
                try:
                    print(docker("logs", "--tail", "25", process))
                finally:
                    docker("rm", "-f", process)
        docker("volume", "rm", volume)


if __name__ == "__main__":
    main()
