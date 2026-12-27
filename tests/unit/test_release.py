"""Release identity, artifact integrity and publication ordering checks."""

from __future__ import annotations

import hashlib
import importlib.util
import json
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

ROOT = Path(__file__).resolve().parents[2]


def load(name: str, filename: str) -> Any:
    spec = importlib.util.spec_from_file_location(name, ROOT / ".github" / filename)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def metadata() -> Any:
    return load("release_test_metadata", "release_metadata.py")


def test_release_version_comes_from_the_tag(metadata: Any) -> None:
    result = metadata.release_metadata("v0.2.0", "Owner/GraphArrow")
    assert result == {
        "version": "0.2.0",
        "prerelease": "false",
        "image": "ghcr.io/owner/grapharrow",
    }


@pytest.mark.parametrize(
    ("version", "expected"),
    [("0.5.7", "0.5.7"), ("0.5.7.dev0", "0.5.7-dev.0"), ("0.5.7.dev123", "0.5.7-dev.123")],
)
def test_helm_chart_version_uses_semver(metadata: Any, version: str, expected: str) -> None:
    assert metadata.helm_chart_version(version) == expected


@pytest.mark.parametrize("tag", ["0.2.0", "v0.02.0", "v0.2.0.dev1", "v0.2.0b1"])
def test_stable_release_rejects_invalid_tags(metadata: Any, tag: str) -> None:
    with pytest.raises(ValueError, match="canonical release tag"):
        metadata.release_metadata(tag, "Owner/GraphArrow")


@pytest.mark.parametrize(
    "version", ["01.2.3", "0.1", "0.1.0b1", "0.1.0.dev1", "0.1.0; echo unsafe", "0.1.0\nimage=bad"]
)
def test_release_rejects_noncanonical_versions(metadata: Any, tmp_path: Path, version: str) -> None:
    (tmp_path / "pyproject.toml").write_text("[project]\nversion = " + json.dumps(version) + "\n")
    with pytest.raises(ValueError, match="canonical"):
        metadata.project_version(tmp_path)


@pytest.fixture
def version_repo(
    metadata: Any, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> tuple[Any, Path]:
    monkeypatch.setitem(sys.modules, "release_metadata", metadata)
    version = load("release_version", "version.py")
    version.run(tmp_path, "git", "init", "-q", "-b", "main")
    (tmp_path / "pyproject.toml").write_text('[project]\nversion = "0.1.0"\n')
    (tmp_path / "uv.lock").write_text('[[package]]\nname = "grapharrow"\nversion = "0.1.0"\n')
    for key, value in {
        "user.name": "GraphArrow Tests",
        "user.email": "grapharrow@example.test",
        "commit.gpgsign": "false",
        "tag.gpgsign": "false",
        "core.hooksPath": str(tmp_path / "no-hooks"),
    }.items():
        version.run(tmp_path, "git", "config", "--local", key, value)
    version.run(tmp_path, "git", "add", "pyproject.toml", "uv.lock")
    version.run(tmp_path, "git", "commit", "-qm", "Release metadata")
    return version, tmp_path


@pytest.fixture
def version_remote(
    version_repo: tuple[Any, Path], tmp_path_factory: pytest.TempPathFactory
) -> Path:
    version, root = version_repo
    remote = tmp_path_factory.mktemp("release-origin")
    version.run(root, "git", "init", "-q", "--bare", "-b", "main", str(remote))
    version.run(root, "git", "remote", "add", "origin", str(remote))
    version.run(root, "git", "push", "origin", "refs/heads/main:refs/heads/main")
    return remote


def test_version_tag_requires_committed_metadata_and_refuses_duplicates(
    version_repo: tuple[Any, Path], version_remote: Path
) -> None:
    version, root = version_repo
    path = root / "uv.lock"
    original = path.read_text()
    path.write_text(original.replace("0.1.0", "0.2.0"))
    with pytest.raises(ValueError, match="Commit or restore"):
        version.publish_version(root, "tag", "0.2.0")
    assert not version.run(root, "git", "tag", "--list")
    path.write_text(original)
    tag = version.publish_version(root, "tag", "0.2.0")
    assert tag == "v0.2.0"
    assert version.run(root, "git", "cat-file", "-t", tag) == "tag"
    assert version.run(root, "git", "rev-parse", f"{tag}^{{commit}}") == version.run(
        root, "git", "rev-parse", "HEAD"
    )
    assert version.run(version_remote, "git", "rev-parse", f"refs/tags/{tag}") == version.run(
        root, "git", "rev-parse", f"refs/tags/{tag}"
    )
    with pytest.raises(ValueError, match="already exists"):
        version.publish_version(root, "tag", "0.2.0")


@pytest.mark.parametrize("checkout", [("-b", "feature"), ("--detach", "HEAD")])
def test_release_tag_requires_main(
    version_repo: tuple[Any, Path], checkout: tuple[str, str]
) -> None:
    version, root = version_repo
    version.run(root, "git", "checkout", "-q", *checkout)
    with pytest.raises(ValueError, match="Check out main"):
        version.publish_version(root, "minor")
    assert not version.run(root, "git", "tag", "--list")


def test_release_tag_requires_local_main_to_match_origin(
    version_repo: tuple[Any, Path], version_remote: Path
) -> None:
    version, root = version_repo
    run = version.run
    run(root, "git", "commit", "--allow-empty", "-qm", "Local work")
    with pytest.raises(ValueError, match="must match origin/main"):
        version.publish_version(root, "minor")
    assert not run(root, "git", "tag", "--list")
    assert not run(version_remote, "git", "tag", "--list")


def test_failed_release_push_keeps_only_a_local_tag(
    version_repo: tuple[Any, Path], version_remote: Path
) -> None:
    version, root = version_repo
    run = version.run
    run(root, "git", "remote", "set-url", "--push", "origin", str(root / "missing"))
    with pytest.raises(ValueError, match="Retry with: git push"):
        version.publish_version(root, "tag", "0.2.0")
    assert run(root, "git", "tag", "--list") == "v0.2.0"
    assert not run(version_remote, "git", "tag", "--list")


@pytest.mark.parametrize(
    ("bump", "expected"), [("patch", "v0.3.11"), ("minor", "v0.4.0"), ("major", "v1.0.0")]
)
def test_bump_fetches_tags_and_pushes_only_the_new_release_tag(
    version_repo: tuple[Any, Path], version_remote: Path, bump: str, expected: str
) -> None:
    version, root = version_repo
    run = version.run
    remote_tags = {"v0.3.9", "v0.3.10", "v0.8.0b1", "nightly-" + "a" * 40}
    for tag in remote_tags:
        run(version_remote, "git", "tag", tag)
    run(root, "git", "config", "--local", "push.followTags", "true")
    run(root, "git", "tag", "-a", "v0.1.0", "-m", "Unpublished old tag")
    assert version.publish_version(root, bump) == expected
    assert set(run(version_remote, "git", "tag", "--list").splitlines()) == remote_tags | {expected}
    assert not run(root, "git", "status", "--porcelain")
    assert version.project_version(root) == "0.1.0"


@pytest.mark.parametrize(("action", "explicit"), [("minor", ""), ("tag", "0.3.0")])
def test_release_dry_run_previews_tag_without_creating_it(
    version_repo: tuple[Any, Path],
    version_remote: Path,
    capsys: pytest.CaptureFixture[str],
    action: str,
    explicit: str,
) -> None:
    version, root = version_repo
    run = version.run
    run(version_remote, "git", "tag", "v0.2.0")
    assert version.publish_version(root, action, explicit, dry_run=True) == "v0.3.0"
    commit = run(root, "git", "log", "-1", "--format=%h %s")
    assert f"would create annotated tag v0.3.0 on {commit}" in capsys.readouterr().out
    assert run(root, "git", "tag", "--list") == "v0.2.0"
    assert run(version_remote, "git", "tag", "--list") == "v0.2.0"
    assert not run(root, "git", "status", "--porcelain")


@pytest.mark.parametrize("version", ["0.2.0", "0.2.1.dev0", "0.2.1.dev42"])
@pytest.mark.parametrize("mismatch", [None, "pyproject.toml", "uv.lock"])
def test_apply_build_version_checks_both_files(
    metadata: Any,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    version: str,
    mismatch: str | None,
) -> None:
    def update(command: list[str], *, cwd: Path, check: bool) -> None:
        assert command == ["uv", "version", "--no-sync", version]
        assert cwd == tmp_path and check
        project_version = "0.1.0" if mismatch == "pyproject.toml" else version
        lock_version = "0.1.0" if mismatch == "uv.lock" else version
        (cwd / "pyproject.toml").write_text(f'[project]\nversion = "{project_version}"\n')
        (cwd / "uv.lock").write_text(f'[[package]]\nname="grapharrow"\nversion="{lock_version}"\n')

    monkeypatch.setattr(metadata.subprocess, "run", update)
    if mismatch:
        with pytest.raises(ValueError, match=mismatch):
            metadata.apply_build_version(version, tmp_path)
    else:
        assert metadata.apply_build_version(version, tmp_path) is None


@pytest.mark.parametrize(
    ("kind", "draft", "covers"),
    [
        ("stable", False, True),
        ("nightly", False, True),
        ("nightly", True, False),
        ("untagged", False, False),
        ("older", False, False),
    ],
)
def test_nightly_skips_only_commits_covered_by_a_published_release(
    version_repo: tuple[Any, Path],
    metadata: Any,
    monkeypatch: pytest.MonkeyPatch,
    kind: str,
    draft: bool,
    covers: bool,
) -> None:
    version, root = version_repo
    previous = version.run(root, "git", "rev-parse", "HEAD")
    version.run(root, "git", "commit", "--allow-empty", "-qm", "Next change")
    revision = version.run(root, "git", "rev-parse", "HEAD")
    tag = f"nightly-{revision}" if kind in {"nightly", "untagged"} else "v0.1.0"
    if kind != "untagged":
        version.run(root, "git", "tag", tag, previous if kind == "older" else revision)
    check_output = subprocess.check_output

    def api(command: list[str], **kwargs: Any) -> str:
        if command[0] == "gh":
            release = {"tag_name": tag, "draft": draft, "prerelease": kind == "nightly"}
            return json.dumps([[release]])
        return check_output(command, **kwargs)

    monkeypatch.setattr(metadata.subprocess, "check_output", api)
    result = metadata.nightly_metadata("Owner/GraphArrow", revision, root)
    if covers:
        assert result == {}
    else:
        expected = "0.1.1.dev0" if kind == "older" else "0.1.0.dev0"
        assert result == {
            "tag": f"nightly-{revision}",
            "version": expected,
            "prerelease": "true",
            "image": "ghcr.io/owner/grapharrow",
        }


@pytest.fixture
def artifacts(metadata: Any, tmp_path: Path) -> Path:
    directory = tmp_path / "dist"
    directory.mkdir()
    for name in [
        "grapharrow-0.1.0-py3-none-any.whl",
        "grapharrow-0.1.0.tar.gz",
        "runtime-requirements.txt",
    ]:
        (directory / name).write_bytes(b"tested bytes")
    metadata.write_checksums(directory)
    return directory


@pytest.mark.parametrize("change", ["modified", "missing", "extra", "duplicate", "traversal"])
def test_checksums_reject_changed_assets(metadata: Any, artifacts: Path, change: str) -> None:
    metadata.verify_checksums(artifacts)
    if change == "modified":
        (artifacts / "runtime-requirements.txt").write_text("different")
    elif change == "missing":
        (artifacts / "runtime-requirements.txt").unlink()
    elif change == "extra":
        (artifacts / "grapharrow-extra.whl").write_text("different")
    elif change == "duplicate":
        path = artifacts / "SHA256SUMS"
        path.write_text(path.read_text() * 2)
    else:
        (artifacts / "SHA256SUMS").write_text("a" * 64 + "  ../private\n")
    with pytest.raises(ValueError):
        metadata.verify_checksums(artifacts)


def write_chart_fixture(name: str) -> None:
    data = b"validated chart"
    (Path("helm-dist") / name).write_bytes(data)
    digest = hashlib.sha256(data).hexdigest()
    Path("helm-dist/SHA256SUMS-helm").write_text(f"{digest}  {name}\n")


@pytest.fixture
def publication(metadata: Any, artifacts: Path, monkeypatch: pytest.MonkeyPatch) -> Any:
    monkeypatch.setitem(sys.modules, "release_metadata", metadata)
    publisher = load("release_test_publisher", "publish_release.py")
    monkeypatch.chdir(artifacts.parent)
    for key, value in {
        "RELEASE_TAG": "v0.1.0",
        "GITHUB_REPOSITORY": "Owner/GraphArrow",
        "GITHUB_SHA": "a" * 40,
        "GITHUB_ACTOR": "owner",
        "GH_TOKEN": "test-placeholder",
    }.items():
        monkeypatch.setenv(key, value)
    monkeypatch.delenv("GITHUB_EVENT_NAME", raising=False)
    Path("helm-dist").mkdir()
    write_chart_fixture("grapharrow-0.1.0.tgz")
    Path("image-reports").mkdir()
    for arch in ("amd64", "arm64"):
        for report in ("spdx", "buildkit", "vulnerabilities"):
            Path(f"image-reports/image-{arch}.{report}.json").write_text("{}")
    calls = []

    def run(*args: str, capture: bool = False, **kwargs: Any) -> str:
        calls.append(args)
        if args[:2] == ("gh", "api"):
            return "[[]]" if "--paginate" in args else json.dumps({"sha": "a" * 40})
        if args[:3] == ("docker", "image", "inspect"):
            arch = args[3].rsplit("-", 1)[-1]
            return json.dumps(
                [
                    {
                        "Architecture": arch,
                        "Os": "linux",
                        "Config": {
                            "User": "65532:65532",
                            "Labels": {
                                "org.opencontainers.image.version": "0.1.0",
                                "org.opencontainers.image.revision": "a" * 40,
                            },
                        },
                    }
                ]
            )
        return ""

    monkeypatch.setattr(publisher, "run", run)
    monkeypatch.setattr(publisher, "container_package_exists", lambda repository: True)
    monkeypatch.setattr(publisher, "require_unused_image", lambda image: None)
    return publisher, calls


def test_publication_promotes_tested_images_and_finalizes_last(
    publication: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    publisher, calls = publication
    original = publisher.run

    def run(*args: str, **kwargs: Any) -> str:
        if args[:3] == ("gh", "release", "create"):
            notes = kwargs["input"]
            assert "## Kubernetes" in notes
            assert "/releases/download/v0.1.0/grapharrow-0.1.0.tgz" in notes
            assert "/docs/kubernetes.md#quickstart-on-a-single-pvc" in notes
        return original(*args, **kwargs)

    monkeypatch.setattr(publisher, "run", run)
    publisher.main()
    assert [c[-1] for c in calls if c[:2] == ("docker", "load")] == [
        "images/image-amd64.tar.gz",
        "images/image-arm64.tar.gz",
    ]
    assert [c[-1] for c in calls if c[:2] == ("docker", "push")] == [
        "ghcr.io/owner/grapharrow:0.1.0-amd64",
        "ghcr.io/owner/grapharrow:0.1.0-arm64",
    ]
    assert not any("build" in c for c in calls)
    creation = next(c for c in calls if c[:3] == ("gh", "release", "create"))
    assert "--draft" in creation and "--verify-tag" in creation
    assert "helm-dist/grapharrow-0.1.0.tgz#Helm chart (grapharrow-0.1.0.tgz)" in creation
    assert "image-reports/image-arm64.spdx.json" in creation
    assert "image-reports/image-amd64.buildkit.json" in creation
    assert "image-reports/image-amd64.vulnerabilities.json" in creation
    assert any(c[:4] == ("docker", "buildx", "imagetools", "create") for c in calls)
    assert calls[-2][:3] == ("gh", "release", "edit") and "--draft=false" in calls[-2]
    assert calls[-1] == ("docker", "logout", "ghcr.io")


def test_commit_notes_use_the_previous_published_ancestor(
    version_repo: tuple[Any, Path], monkeypatch: pytest.MonkeyPatch
) -> None:
    version, root = version_repo
    publisher = load("release_notes_test", "publish_release.py")
    monkeypatch.chdir(root)

    def git(*args: str) -> str:
        return version.run(root, "git", *args)

    git("tag", "-a", "v0.1.0", "-m", "First release")
    git("commit", "--allow-empty", "-qm", "perf(cypher): prune [labels] & <fields>")
    nightly = f"nightly-{git('rev-parse', 'HEAD')}"
    git("tag", nightly)
    git("commit", "--allow-empty", "-qm", "build(deps): upgrade a dependency (#5)")
    revision = git("rev-parse", "HEAD")
    git("tag", "v0.2.0")
    git("tag", "v0.3.0")
    git("tag", "v1.0.0")
    git("checkout", "-q", "-b", "side", "v0.1.0")
    git("commit", "--allow-empty", "-qm", "Unrelated change")
    git("tag", "v0.4.0")
    releases = [
        {"tag_name": "v0.1.0"},
        {"tag_name": nightly, "prerelease": True},
        {"tag_name": "v0.3.0", "draft": True},
        {"tag_name": "v0.4.0"},
        {"tag_name": "v1.0.0"},
    ]

    stable_base = publisher.previous_release_tag(releases, "v0.5.0", revision)
    assert stable_base == "v0.1.0"
    notes = publisher.commit_notes("Owner/GraphArrow", revision, stable_base)
    assert notes.startswith("## Commits\n\n")
    assert f"https://github.com/Owner/GraphArrow/commit/{revision}" in notes
    assert r"perf(cypher): prune \[labels\] &amp; &lt;fields&gt;" in notes
    assert "build(deps): upgrade a dependency (#5)" in notes
    assert notes.count("\n- ") == 2

    earlier_releases = [release for release in releases if release["tag_name"] != "v1.0.0"]
    nightly_base = publisher.previous_release_tag(earlier_releases, f"nightly-{revision}", revision)
    assert nightly_base == nightly
    assert publisher.commit_notes("Owner/GraphArrow", revision, nightly_base).count("\n- ") == 1
    assert publisher.previous_release_tag([], "v0.1.0", revision) is None
    first_tag_commit = git("rev-parse", "v0.1.0^{commit}")
    assert "Release metadata" in publisher.commit_notes("Owner/GraphArrow", first_tag_commit, None)
    assert "No new commits." in publisher.commit_notes(
        "Owner/GraphArrow", first_tag_commit, "v0.1.0"
    )


def test_publication_uses_only_the_custom_commit_notes(
    publication: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    publisher, _ = publication
    original = publisher.run
    created = []
    revision = "a" * 40

    def run(*args: str, **kwargs: Any) -> str:
        if "--paginate" in args:
            return '[[{"tag_name":"v0.0.9"}]]'
        if args[:2] in {("git", "tag"), ("git", "describe")}:
            return "v0.0.9"
        if args[:2] == ("git", "log"):
            assert f"refs/tags/v0.0.9..{revision}" in args
            return f"{revision}\tperf(cypher): improve joins"
        if args[:3] == ("gh", "release", "create"):
            created.append((args, kwargs["input"]))
        return original(*args, **kwargs)

    monkeypatch.setattr(publisher, "run", run)
    publisher.main()
    [(args, notes)] = created
    assert "--generate-notes" not in args
    assert args[args.index("--notes-file") + 1] == "-"
    assert "--notes-start-tag" not in args
    assert "## Commits" in notes
    assert "perf(cypher): improve joins" in notes


def test_changed_tag_cannot_publish(publication: Any, monkeypatch: pytest.MonkeyPatch) -> None:
    publisher, calls = publication
    monkeypatch.setenv("GITHUB_SHA", "b" * 40)
    with pytest.raises(ValueError, match="tag moved"):
        publisher.main()
    assert len(calls) == 1


def test_existing_release_cannot_be_overwritten(
    publication: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    publisher, calls = publication
    original = publisher.run

    def run(*args: str, **kwargs: Any) -> str:
        if "--paginate" in args:
            return '[[{"tag_name":"v0.1.0"}]]'
        return original(*args, **kwargs)

    monkeypatch.setattr(publisher, "run", run)
    with pytest.raises(ValueError, match="already exists"):
        publisher.main()
    assert not any(c[0] == "docker" for c in calls)


@pytest.mark.parametrize(
    "code,message,raises",
    [
        (0, "", ValueError),
        (1, "manifest unknown", None),
        (1, "unauthorized", RuntimeError),
        (1, "connection timeout", RuntimeError),
    ],
)
def test_registry_check_fails_closed(
    metadata: Any, monkeypatch: pytest.MonkeyPatch, code: int, message: str, raises: Any
) -> None:
    monkeypatch.setitem(sys.modules, "release_metadata", metadata)
    publisher = load("release_registry_test", "publish_release.py")
    monkeypatch.setattr(
        publisher.subprocess,
        "run",
        lambda *a, **k: subprocess.CompletedProcess(a, code, "", message),
    )
    if raises:
        with pytest.raises(raises):
            publisher.require_unused_image("ghcr.io/owner/grapharrow:0.1.0")
    else:
        publisher.require_unused_image("ghcr.io/owner/grapharrow:0.1.0")


def test_changed_assets_prevent_all_external_calls(publication: Any) -> None:
    publisher, calls = publication
    Path("dist/runtime-requirements.txt").write_text("unverified bytes")
    with pytest.raises(ValueError, match="checksums"):
        publisher.main()
    assert not calls


def test_stable_release_rejects_assets_from_another_version(
    publication: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    publisher, calls = publication
    monkeypatch.setenv("RELEASE_TAG", "v0.2.0")
    with pytest.raises(ValueError, match="unexpected version"):
        publisher.main()
    assert not calls


@pytest.mark.parametrize("change", ["wrong version", "changed bytes", "wrong checksum target"])
def test_invalid_helm_artifact_blocks_publication(publication: Any, change: str) -> None:
    publisher, calls = publication
    chart = Path("helm-dist/grapharrow-0.1.0.tgz")
    if change == "wrong version":
        chart.rename(chart.with_name("grapharrow-0.2.0.tgz"))
    elif change == "changed bytes":
        chart.write_bytes(b"unverified chart")
    else:
        checksums = chart.parent / "SHA256SUMS-helm"
        checksums.write_text(checksums.read_text().replace(chart.name, "grapharrow-0.2.0.tgz"))
    with pytest.raises(ValueError, match="Helm package"):
        publisher.main()
    assert not any(c[0] == "docker" or c[:3] == ("gh", "release", "create") for c in calls)


@pytest.mark.parametrize(
    "label", ["org.opencontainers.image.revision", "org.opencontainers.image.version"]
)
def test_wrong_image_identity_prevents_creating_release(
    publication: Any, monkeypatch: pytest.MonkeyPatch, label: str
) -> None:
    publisher, calls = publication
    original = publisher.run

    def run(*args: str, **kwargs: Any) -> str:
        value = original(*args, **kwargs)
        if args[:4] == ("docker", "image", "inspect", "grapharrow:check-arm64"):
            data = json.loads(value)
            data[0]["Config"]["Labels"][label] = "wrong"
            return json.dumps(data)
        return value

    monkeypatch.setattr(publisher, "run", run)
    with pytest.raises(ValueError, match="unexpected release identity"):
        publisher.main()
    assert not any(c[:3] == ("gh", "release", "create") for c in calls)
    assert calls[-1] == ("docker", "logout", "ghcr.io")


def test_missing_report_prevents_any_registry_calls(publication: Any) -> None:
    publisher, calls = publication
    Path("image-reports/image-arm64.spdx.json").unlink()
    with pytest.raises(ValueError, match="Missing validated image report"):
        publisher.main()
    assert not any(c[0] == "docker" for c in calls)


def test_push_failure_keeps_the_release_unpublished(
    publication: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    publisher, calls = publication
    original = publisher.run

    def run(*args: str, **kwargs: Any) -> str:
        value = original(*args, **kwargs)
        if args[:2] == ("docker", "push"):
            raise subprocess.CalledProcessError(1, args)
        return value

    monkeypatch.setattr(publisher, "run", run)
    with pytest.raises(subprocess.CalledProcessError):
        publisher.main()
    assert any(c[:3] == ("gh", "release", "create") for c in calls)
    assert not any(c[:3] == ("gh", "release", "edit") for c in calls)
    assert calls[-1] == ("docker", "logout", "ghcr.io")


@pytest.mark.parametrize("failures", [1, 3])
def test_blob_error_retries_the_same_tested_image(
    publication: Any, monkeypatch: pytest.MonkeyPatch, failures: int
) -> None:
    publisher, calls = publication
    original = publisher.run
    amd64 = ("docker", "push", "ghcr.io/owner/grapharrow:0.1.0-amd64")
    delays: list[int] = []

    def run(*args: str, **kwargs: Any) -> str:
        if args == amd64 and calls.count(amd64) < failures:
            calls.append(args)
            raise subprocess.CalledProcessError(1, args, stderr="unknown blob")
        return original(*args, **kwargs)

    monkeypatch.setattr(publisher, "run", run)
    monkeypatch.setattr(publisher.time, "sleep", delays.append)
    if failures == 3:
        with pytest.raises(subprocess.CalledProcessError):
            publisher.main()
        assert calls.count(amd64) == 3
        assert delays == [2, 4]
        assert not any(call[:3] == ("gh", "release", "edit") for call in calls)
    else:
        publisher.main()
        assert calls.count(amd64) == 2
        assert delays == [2]
        assert calls[-2][:3] == ("gh", "release", "edit")


def test_nightly_counter_is_scoped_to_the_target_version(metadata: Any) -> None:
    def nightly(number: str, *, draft: bool = False) -> dict[str, Any]:
        return {
            "tag_name": "nightly-" + "a" * 40,
            "name": f"GraphArrow {number} (Nightly)",
            "draft": draft,
            "prerelease": True,
        }

    releases = [
        nightly("0.5.10.dev25"),
        nightly("0.5.11.dev0"),
        nightly("0.5.11.dev1", draft=True),
        {"tag_name": "v0.5.10", "name": "v0.5.10"},
    ]
    assert metadata.next_nightly_number(releases, "0.5.10") == 26
    assert metadata.next_nightly_number(releases, "0.5.11") == 1
    assert metadata.next_nightly_number(releases, "0.5.12") == 0
    releases.append(
        {
            "tag_name": "nightly-" + "b" * 40,
            "name": "Renamed build",
            "assets": [{"name": "grapharrow-0.5.11.dev2-py3-none-any.whl"}],
        }
    )
    assert metadata.next_nightly_number(releases, "0.5.11") == 3


@pytest.mark.parametrize("covered_during_build", [False, True])
@pytest.mark.parametrize("suffix", [0, 42])
def test_nightly_creates_only_its_own_tag_after_image_validation(
    publication: Any, monkeypatch: pytest.MonkeyPatch, covered_during_build: bool, suffix: int
) -> None:
    publisher, calls = publication
    tag, revision = "nightly-" + "a" * 40, "a" * 40
    version = f"0.1.1.dev{suffix}"
    chart_name = f"grapharrow-0.1.1-dev.{suffix}.tgz"
    for path in Path("dist").glob("grapharrow-0.1.0*"):
        path.rename(path.with_name(path.name.replace("0.1.0", version)))
    metadata = sys.modules["release_metadata"]
    metadata.write_checksums(Path("dist"))
    Path("helm-dist/grapharrow-0.1.0.tgz").unlink()
    write_chart_fixture(chart_name)
    monkeypatch.setenv("GITHUB_EVENT_NAME", "schedule")
    monkeypatch.setenv("GITHUB_REF", "refs/heads/main")
    monkeypatch.setenv("RELEASE_VERSION", version)
    monkeypatch.setenv("RELEASE_TAG", tag)
    monkeypatch.setattr(publisher, "release_covers_commit", lambda *args: covered_during_build)
    original = publisher.run

    def run(*args: str, **kwargs: Any) -> str:
        value = original(*args, **kwargs)
        if args[:3] == ("docker", "image", "inspect"):
            data = json.loads(value)
            data[0]["Config"]["Labels"]["org.opencontainers.image.version"] = version
            return json.dumps(data)
        return value

    monkeypatch.setattr(publisher, "run", run)
    publisher.main()
    if covered_during_build:
        assert all(c[0] != "docker" and "POST" not in c for c in calls)
        return
    created_ref = next(c for c in calls if c[:4] == ("gh", "api", "--method", "POST"))
    assert created_ref[-4:] == ("-f", f"ref=refs/tags/{tag}", "-f", f"sha={revision}")
    last_inspect = max(i for i, c in enumerate(calls) if c[:3] == ("docker", "image", "inspect"))
    assert calls.index(created_ref) > last_inspect
    creation = next(c for c in calls if c[:3] == ("gh", "release", "create"))
    assert creation[3] == tag and "--prerelease" in creation
    assert f"GraphArrow {version} (Nightly)" in creation
    assert f"helm-dist/{chart_name}#Helm chart ({chart_name})" in creation
    assert "--latest=false" in calls[-2]
    assert not any("ghcr.io/owner/grapharrow:latest" in c for c in calls)


def test_backfilled_stable_release_does_not_replace_newer_latest(
    publication: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    publisher, calls = publication
    original = publisher.run

    def run(*args: str, **kwargs: Any) -> str:
        if "--paginate" in args:
            return '[[{"tag_name":"v0.2.0","draft":false,"prerelease":false}]]'
        return original(*args, **kwargs)

    monkeypatch.setattr(publisher, "run", run)
    publisher.main()
    assert "--latest=false" in calls[-2]
    assert not any("ghcr.io/owner/grapharrow:latest" in c for c in calls)


@pytest.mark.parametrize("owner_type,route", [("User", "users"), ("Organization", "orgs")])
@pytest.mark.parametrize("status,exists", [(200, True), (404, False), (403, None), (500, None)])
def test_package_lookup_distinguishes_missing_and_forbidden(
    metadata: Any,
    monkeypatch: pytest.MonkeyPatch,
    owner_type: str,
    route: str,
    status: int,
    exists: bool | None,
) -> None:
    monkeypatch.setitem(sys.modules, "release_metadata", metadata)
    publisher = load("package_lookup_test", "publish_release.py")
    monkeypatch.setattr(publisher, "run", lambda *args, **kwargs: owner_type)
    calls = []

    def query(args: Any, **kwargs: Any) -> Any:
        calls.append(args)
        return subprocess.CompletedProcess(
            args,
            0 if status == 200 else 1,
            f"HTTP/2.0 {status}\ncontent-type: application/json\n\n{{}}",
            "request failed",
        )

    monkeypatch.setattr(publisher.subprocess, "run", query)
    if exists is None:
        with pytest.raises(RuntimeError, match="package availability"):
            publisher.container_package_exists("Owner/GraphArrow")
    else:
        assert publisher.container_package_exists("Owner/GraphArrow") is exists
    assert calls[0][-1] == f"{route}/Owner/packages/container/grapharrow"


def test_first_container_upload_does_not_require_an_existing_pull_token(
    publication: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    publisher, calls = publication
    monkeypatch.setattr(publisher, "container_package_exists", lambda repository: False)

    def unexpected_lookup(image: str) -> None:
        raise AssertionError("New package must not require a preexisting registry pull scope")

    monkeypatch.setattr(publisher, "require_unused_image", unexpected_lookup)
    publisher.main()
    assert len([c for c in calls if c[:2] == ("docker", "push")]) == 2
