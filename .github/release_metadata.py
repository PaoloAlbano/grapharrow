"""Validate release identity and checksum the artifacts that were tested."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import tomllib
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
FINAL_VERSION = r"(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)\.(?:0|[1-9][0-9]*)"
STABLE_TAG = re.compile(rf"v({FINAL_VERSION})")
DEVELOPMENT_VERSION = re.compile(rf"({FINAL_VERSION})\.dev(0|[1-9][0-9]*)")
NIGHTLY_TAG = re.compile(r"nightly-([a-f0-9]{40})")


def project_version(root: Path = ROOT, *, allow_development: bool = False) -> str:
    """Read the committed or runner-local package version."""
    version = tomllib.loads((root / "pyproject.toml").read_text())["project"]["version"]
    if not isinstance(version, str) or not (
        re.fullmatch(FINAL_VERSION, version)
        or (allow_development and DEVELOPMENT_VERSION.fullmatch(version))
    ):
        raise ValueError("Expected canonical X.Y.Z")
    return version


def release_metadata(tag: str, repository: str) -> dict[str, str]:
    """Read the stable build version from its release tag."""
    match = STABLE_TAG.fullmatch(tag)
    if match is None:
        raise ValueError(f"Expected a canonical release tag vX.Y.Z, got {tag!r}")
    return publication_metadata(match[1], repository, prerelease=False)


def helm_chart_version(version: str) -> str:
    """Convert the build version to the SemVer used by Helm packages."""
    if re.fullmatch(FINAL_VERSION, version):
        return version
    match = DEVELOPMENT_VERSION.fullmatch(version)
    if match is None:
        raise ValueError(f"Unexpected build version for Helm: {version!r}")
    return f"{match[1]}-dev.{match[2]}"


def publication_metadata(version: str, repository: str, *, prerelease: bool) -> dict[str, str]:
    if re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repository) is None:
        raise ValueError("Expected an owner/repository GitHub repository name")
    return {
        "version": version,
        "prerelease": str(prerelease).lower(),
        "image": f"ghcr.io/{repository.lower()}",
    }


def release_covers_commit(releases: list[dict[str, Any]], revision: str, root: Path = ROOT) -> bool:
    covered_by = set(
        subprocess.check_output(
            ["git", "tag", "--contains", revision, "--list", "v*", "nightly-*"],
            cwd=root,
            text=True,
        ).splitlines()
    )
    return any(
        release["tag_name"] in covered_by
        and not release.get("draft")
        and (
            NIGHTLY_TAG.fullmatch(release["tag_name"])
            or (not release.get("prerelease") and STABLE_TAG.fullmatch(release["tag_name"]))
        )
        for release in releases
    )


def next_nightly_number(releases: list[dict[str, Any]], version: str) -> int:
    """Advance the highest published suffix for this version, including legacy builds."""
    highest = -1
    for release in releases:
        if release.get("draft") or not NIGHTLY_TAG.fullmatch(release["tag_name"]):
            continue
        title = release.get("name") or ""
        candidates = [title.removeprefix("GraphArrow ").removesuffix(" (Nightly)")]
        # A maintainer can rename the release without changing the wheel.
        candidates.extend(
            asset["name"].split("-")[1]
            for asset in release.get("assets", [])
            if asset["name"].startswith("grapharrow-") and asset["name"].endswith(".whl")
        )
        for candidate in candidates:
            match = DEVELOPMENT_VERSION.fullmatch(candidate)
            if match and match[1] == version:
                highest = max(highest, int(match[2]))
    return highest + 1


def nightly_metadata(repository: str, revision: str, root: Path = ROOT) -> dict[str, str]:
    """Select an unpublished main commit and its development version."""
    tag = f"nightly-{revision}"
    if not NIGHTLY_TAG.fullmatch(tag):
        raise ValueError("Expected a full Git revision")
    version = project_version(root)
    require_locked_version(version, root)
    pages = subprocess.check_output(
        ["gh", "api", "--paginate", "--slurp", f"repos/{repository}/releases?per_page=100"],
        text=True,
    )
    published = [release for page in json.loads(pages) for release in page]
    if release_covers_commit(published, revision, root):
        return {}
    highest = (0, 0, 0)
    for release in published:
        stable = STABLE_TAG.fullmatch(release["tag_name"])
        if stable and not release.get("prerelease") and not release.get("draft"):
            highest = max(highest, tuple(map(int, stable[1].split("."))))
    if tuple(map(int, version.split("."))) <= highest:
        major, minor, patch = highest
        version = f"{major}.{minor}.{patch + 1}"
    number = next_nightly_number(published, version)
    return {
        "tag": tag,
        **publication_metadata(f"{version}.dev{number}", repository, prerelease=True),
    }


def require_locked_version(version: str, root: Path = ROOT) -> None:
    """Check that the lockfile records the requested project version."""
    lock = tomllib.loads((root / "uv.lock").read_text())
    packages = [p for p in lock["package"] if p["name"] == "grapharrow"]
    if len(packages) != 1 or packages[0]["version"] != version:
        raise ValueError(f"uv.lock must record GraphArrow {version}")


def apply_build_version(version: str, root: Path = ROOT) -> None:
    """Set the package version in the release build checkout."""
    if not re.fullmatch(FINAL_VERSION, version) and not DEVELOPMENT_VERSION.fullmatch(version):
        raise ValueError("Expected a build version in the form X.Y.Z or X.Y.Z.devN")
    subprocess.run(["uv", "version", "--no-sync", version], cwd=root, check=True)
    if project_version(root, allow_development=True) != version:
        raise ValueError(f"pyproject.toml must record GraphArrow {version}")
    require_locked_version(version, root)


def artifact_files(directory: Path) -> list[Path]:
    """Keep manifests flat and reject symlinks or unexpected artifact names."""
    files = []
    for path in sorted(directory.iterdir()):
        if path.is_symlink() or not path.is_file():
            raise ValueError(f"Artifact must be a regular file: {path.name}")
        if path.name in {"SHA256SUMS", ".gitignore"}:
            continue
        if not (
            path.name == "runtime-requirements.txt"
            or re.fullmatch(r"grapharrow-[A-Za-z0-9_.+-]+\.(?:whl|tar\.gz)", path.name)
        ):
            raise ValueError(f"Unexpected distribution artifact: {path.name}")
        files.append(path)
    if not files:
        raise ValueError("No distribution artifacts found")
    return files


def write_checksums(directory: Path) -> None:
    """Record the bytes that installation and image checks consume."""
    lines = []
    for path in artifact_files(directory):
        with path.open("rb") as stream:
            lines.append(f"{hashlib.file_digest(stream, 'sha256').hexdigest()}  {path.name}\n")
    (directory / "SHA256SUMS").write_text("".join(lines))


def verify_checksums(directory: Path) -> None:
    """Reject changed, missing, extra or duplicate assets before publication."""
    expected = {}
    for line in (directory / "SHA256SUMS").read_text().splitlines():
        match = re.fullmatch(r"([a-f0-9]{64})  ([A-Za-z0-9_.+-]+)", line)
        if match is None or match[2] in expected:
            raise ValueError("Invalid or duplicate checksum entry")
        expected[match[2]] = match[1]
    actual = {}
    for path in artifact_files(directory):
        with path.open("rb") as stream:
            actual[path.name] = hashlib.file_digest(stream, "sha256").hexdigest()
    if actual != expected:
        raise ValueError("Distribution checksums do not match the tested artifacts")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version", action="store_true")
    parser.add_argument("--tag")
    parser.add_argument("--nightly", action="store_true")
    parser.add_argument("--build-version", metavar="VERSION")
    parser.add_argument("--helm-chart-version", metavar="VERSION")
    parser.add_argument("--output", type=Path)
    parser.add_argument("--checksums", type=Path)
    args = parser.parse_args()
    if args.build_version:
        apply_build_version(args.build_version)
    elif args.helm_chart_version is not None:
        print(helm_chart_version(args.helm_chart_version))
    elif args.checksums:
        write_checksums(args.checksums)
    elif args.tag or args.nightly:
        repository = os.environ["GITHUB_REPOSITORY"]
        if args.nightly:
            values = nightly_metadata(repository, os.environ["GITHUB_SHA"])
        else:
            values = {"tag": args.tag, **release_metadata(args.tag, repository)}
        if args.output:
            with args.output.open("a") as stream:
                stream.writelines(f"{key}={value}\n" for key, value in values.items())
        print(json.dumps(values))
    else:
        print(project_version())


if __name__ == "__main__":
    main()
