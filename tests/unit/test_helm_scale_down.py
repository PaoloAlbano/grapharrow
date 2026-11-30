"""Verify that Helm scale-down cannot reactivate a removed backend."""

from typing import Any

import pytest

from charts.grapharrow.files.scale_down import ScaleDown


@pytest.mark.parametrize("pool", ["http_pool", "bolt"])
@pytest.mark.parametrize("target_uid", [None, "replacement", "original"])
def test_restore_weight_resets_health_only_for_departed_pods(
    monkeypatch: pytest.MonkeyPatch, pool: str, target_uid: str | None
) -> None:
    drain = ScaleDown("graph", "ns", None)
    gateway, target = "gateway-0", "graph-2"
    pods = {gateway: {"metadata": {"uid": "gateway"}}}
    if target_uid is not None:
        pods[target] = {"metadata": {"uid": target_uid}}
    commands = []

    def resource(kind: str, name: str) -> dict[str, Any]:
        assert kind == "pod"
        return pods.get(name, {})

    def runtime(pod: str, command: str) -> str:
        assert pod == gateway
        commands.append(command)
        return ""

    monkeypatch.setattr(drain, "resource", resource)
    monkeypatch.setattr(drain, "runtime", runtime)
    server = f"{pool}/app_2"
    drain.restore_weight(gateway, server, 7, target, "original")
    expected = [f"set server {server} weight 7"]
    if target_uid != "original":
        expected.insert(0, f"set server {server} health down")
    assert commands == expected


def test_restore_weight_keeps_removed_backend_drained_if_health_reset_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    drain = ScaleDown("graph", "ns", None)
    gateway = "gateway-0"
    commands = []

    def runtime(_pod: str, command: str) -> str:
        commands.append(command)
        return "Runtime command rejected"

    monkeypatch.setattr(
        drain, "resource", lambda _kind, name: {"metadata": {}} if name == gateway else {}
    )
    monkeypatch.setattr(drain, "runtime", runtime)
    with pytest.raises(RuntimeError, match="Runtime command rejected"):
        drain.restore_weight(gateway, "http_pool/app_2", 1, "graph-2", "original")
    assert commands == ["set server http_pool/app_2 health down"]
