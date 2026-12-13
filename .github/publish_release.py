"""Publish only the artifacts verified by the release workflow."""

from __future__ import annotations

import hashlib
import json
import os
import re
import subprocess
import sys
import time
from html import escape
from pathlib import Path
from typing import Any

from release_metadata import (
    DEVELOPMENT_VERSION,
    NIGHTLY_TAG,
    STABLE_TAG,
    artifact_files,
    helm_chart_version,
    publication_metadata,
    release_covers_commit,
    release_metadata,
    verify_checksums,
)

ARCHITECTURES = ("amd64", "arm64")


def run(*args: str, capture: bool = False, **kwargs: Any) -> str:
    """Fail closed on unexpected GitHub or registry errors."""
    result = subprocess.run(args, check=True, text=True, capture_output=capture, **kwargs)
    return result.stdout.strip() if capture else ""


def push_image(target: str) -> None:
    """Retry a registry blob error while publishing the same tested image."""
    for attempt in range(1, 4):
        try:
            print(run("docker", "push", target, capture=True), flush=True)
            return
        except subprocess.CalledProcessError as error:
            if error.stderr:
                print(error.stderr.strip(), file=sys.stderr, flush=True)
            output = f"{error.stdout or ''}\n{error.stderr or ''}".lower()
            if attempt == 3 or "unknown blob" not in output:
                if error.stdout:
                    print(error.stdout.strip(), file=sys.stderr, flush=True)
                raise
            delay = 2**attempt
            print(f"Retrying push of {target} in {delay} seconds.", flush=True)
            time.sleep(delay)


def require_unused_image(image: str) -> None:
    """Never replace an existing versioned image, including partial runs."""
    result = subprocess.run(
        ["docker", "buildx", "imagetools", "inspect", image], text=True, capture_output=True
    )
    if result.returncode == 0:
        raise ValueError(f"Container tag already exists: {image}; versions are immutable")
    message = (result.stdout + result.stderr).lower()
    if not (
        any(s in message for s in ("404 not found", "manifest unknown", "name unknown"))
        or f"{image.lower()}: not found" in message
    ):
        raise RuntimeError(f"Could not verify container tag availability: {message}")


def release_assets(version: str) -> tuple[Path, list[Path]]:
    chart_dir = Path("helm-dist")
    chart = chart_dir / f"grapharrow-{helm_chart_version(version)}.tgz"
    if list(chart_dir.glob("grapharrow-*.tgz")) != [chart]:
        raise ValueError(f"Expected exactly one validated Helm package named {chart.name}")
    checksums = chart_dir / "SHA256SUMS-helm"
    with chart.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    if checksums.read_text() != f"{digest}  {chart.name}\n":
        raise ValueError("Helm package checksum does not match the tested artifact")
    reports = []
    for arch in ARCHITECTURES:
        for suffix in ("spdx.json", "buildkit.json", "vulnerabilities.json"):
            report = Path("image-reports") / f"image-{arch}.{suffix}"
            if not report.is_file():
                raise ValueError(f"Missing validated image report: {report}")
            reports.append(report)
    return chart, [checksums, *reports]


def container_package_exists(repository: str) -> bool:
    """Distinguish a new GHCR package from registry authorization failures."""
    owner, package = repository.split("/")
    owner_type = run("gh", "api", f"repos/{repository}", "--jq", ".owner.type", capture=True)
    if owner_type not in {"User", "Organization"}:
        raise ValueError("Unknown GitHub package owner type")
    route = "orgs" if owner_type == "Organization" else "users"
    result = subprocess.run(
        ["gh", "api", "--include", f"{route}/{owner}/packages/container/{package.lower()}"],
        text=True,
        capture_output=True,
    )
    if result.returncode == 0:
        return True
    # GHCR can return 403 for a package that does not exist yet. Only GitHub's
    # explicit package-metadata 404 permits the first upload to skip tag lookup.
    status = re.findall(r"(?m)^HTTP/\S+\s+(\d{3})\b", result.stdout)
    if status and status[-1] == "404":
        return False
    raise RuntimeError(f"Could not check GitHub package availability: {result.stderr.strip()}")


def previous_release_tag(releases: list[dict[str, Any]], tag: str, revision: str) -> str | None:
    """Find the nearest eligible published tag on the release's Git history."""
    current = STABLE_TAG.fullmatch(tag)
    version = tuple(map(int, current[1].split("."))) if current else None
    eligible = set()
    for release in releases:
        name = release["tag_name"]
        if name == tag or release.get("draft"):
            continue
        stable = STABLE_TAG.fullmatch(name)
        if stable and not release.get("prerelease"):
            if version is None or tuple(map(int, stable[1].split("."))) < version:
                eligible.add(name)
        elif version is None and NIGHTLY_TAG.fullmatch(name) and release.get("prerelease"):
            eligible.add(name)
    if not eligible:
        return None
    merged = run("git", "tag", "--merged", revision, capture=True).splitlines()
    ancestors = sorted(eligible.intersection(merged))
    if not ancestors:
        return None
    return run(
        "git",
        "describe",
        "--tags",
        "--abbrev=0",
        f"--candidates={len(ancestors)}",
        *(f"--match={name}" for name in ancestors),
        revision,
        capture=True,
    )


def commit_notes(repository: str, revision: str, previous_tag: str | None) -> str:
    """Render every commit in the release range, including direct pushes."""
    history = f"refs/tags/{previous_tag}..{revision}" if previous_tag else revision
    log = run("git", "log", "--format=%H%x09%s", history, "--", capture=True)
    if not log:
        return "## Commits\n\nNo new commits.\n"
    lines = ["## Commits", ""]
    for entry in log.split("\n"):
        sha, _, subject = entry.partition("\t")
        title = re.sub(r"([\\`*_~\[\]])", r"\\\1", escape(subject or "(no subject)", quote=False))
        lines.append(f"- [`{sha[:7]}`](https://github.com/{repository}/commit/{sha}) {title}")
    return "\n".join(lines) + "\n"


def main() -> None:
    tag = os.environ["RELEASE_TAG"]
    repository = os.environ["GITHUB_REPOSITORY"]
    revision = os.environ["GITHUB_SHA"]
    nightly = os.environ.get("GITHUB_EVENT_NAME") == "schedule"
    if nightly:
        version = os.environ["RELEASE_VERSION"]
        if (
            not DEVELOPMENT_VERSION.fullmatch(version)
            or not NIGHTLY_TAG.fullmatch(tag)
            or tag != f"nightly-{revision}"
            or os.environ["GITHUB_REF"] != "refs/heads/main"
        ):
            raise ValueError("Unexpected nightly release identity")
        metadata = publication_metadata(version, repository, prerelease=True)
    else:
        metadata = release_metadata(tag, repository)
    version, image = metadata["version"], metadata["image"]
    verify_checksums(Path("dist"))
    files = artifact_files(Path("dist"))
    if {path.name for path in files} != {
        f"grapharrow-{version}-py3-none-any.whl",
        f"grapharrow-{version}.tar.gz",
        "runtime-requirements.txt",
    }:
        raise ValueError("Release distributions have an unexpected version")
    if nightly:
        run("git", "merge-base", "--is-ancestor", revision, "origin/main")
    else:
        remote = json.loads(run("gh", "api", f"repos/{repository}/commits/{tag}", capture=True))
        if remote["sha"] != revision:
            raise ValueError("The remote tag moved after validation")
    pages = json.loads(
        run(
            "gh",
            "api",
            "--paginate",
            "--slurp",
            f"repos/{repository}/releases?per_page=100",
            capture=True,
        )
    )
    releases = [release for page in pages for release in page]
    if nightly and release_covers_commit(releases, revision):
        print("This commit is already covered by a published release.")
        return
    if any(r["tag_name"] == tag for r in releases):
        raise ValueError(f"Release {tag} already exists; inspect any previous partial run")
    chart, assets = release_assets(version)
    previous_tag = previous_release_tag(releases, tag, revision)
    repository_url = f"https://github.com/{repository}"
    history_notes = commit_notes(repository, revision, previous_tag)
    notes = (
        "## Kubernetes\n\n"
        f"- [Helm chart (`{chart.name}`)]({repository_url}/releases/download/{tag}/{chart.name})\n"
        f"- [Installation guide]({repository_url}/blob/{revision}/docs/kubernetes.md"
        "#quickstart-on-a-single-pvc)\n\n"
        f"{history_notes}"
    )
    package_exists = container_package_exists(repository)
    latest = metadata["prerelease"] == "false"
    if latest:
        current = tuple(int(part) for part in version.split("."))
        for release in releases:
            match = re.fullmatch(r"v(\d+)\.(\d+)\.(\d+)", release["tag_name"])
            if (
                match
                and not release.get("draft")
                and not release.get("prerelease")
                and tuple(map(int, match.groups())) > current
            ):
                latest = False
    run(
        "docker",
        "login",
        "ghcr.io",
        "--username",
        os.environ["GITHUB_ACTOR"],
        "--password-stdin",
        input=os.environ["GH_TOKEN"] + "\n",
    )
    try:
        target = f"{image}:{version}"
        arch_tags = [f"{target}-{arch}" for arch in ARCHITECTURES]
        if package_exists:
            for candidate in (target, *arch_tags):
                require_unused_image(candidate)
        for arch in ARCHITECTURES:
            archive = Path("images") / f"image-{arch}.tar.gz"
            run("docker", "load", "--input", str(archive))
            info = json.loads(
                run("docker", "image", "inspect", f"grapharrow:check-{arch}", capture=True)
            )[0]
            labels = info["Config"]["Labels"]
            if (
                info["Architecture"] != arch
                or info["Os"] != "linux"
                or info["Config"]["User"] != "65532:65532"
                or labels.get("org.opencontainers.image.revision") != revision
                or labels.get("org.opencontainers.image.version") != version
            ):
                raise ValueError(f"Downloaded {arch} image has unexpected release identity")
        if nightly:
            # Creating the ref is atomic and fails if the tag already exists.
            # This uses a separate namespace from the owner's manual release tags.
            run(
                "gh",
                "api",
                "--method",
                "POST",
                f"repos/{repository}/git/refs",
                "-f",
                f"ref=refs/tags/{tag}",
                "-f",
                f"sha={revision}",
                capture=True,
            )
        args = [
            "gh",
            "release",
            "create",
            tag,
            "--verify-tag",
            "--draft",
            "--generate-notes",
            "--notes-file",
            "-",
            "--title",
            f"GraphArrow {version} (Nightly)" if nightly else tag,
            *[str(p) for p in files],
            "dist/SHA256SUMS",
            f"{chart}#Helm chart ({chart.name})",
            *map(str, assets),
        ]
        if previous_tag is not None:
            args.extend(("--notes-start-tag", previous_tag))
        if metadata["prerelease"] == "true":
            args.extend(("--prerelease", "--latest=false"))
        run(*args, input=notes)
        for arch, arch_tag in zip(ARCHITECTURES, arch_tags, strict=True):
            run("docker", "tag", f"grapharrow:check-{arch}", arch_tag)
            push_image(arch_tag)
        run("docker", "buildx", "imagetools", "create", "--tag", target, *arch_tags)
        if latest:
            run(
                "docker",
                "buildx",
                "imagetools",
                "create",
                "--tag",
                f"{image}:latest",
                target,
            )
        run(
            "gh",
            "release",
            "edit",
            tag,
            "--draft=false",
            "--latest=" + str(latest).lower(),
        )
    finally:
        run("docker", "logout", "ghcr.io")


if __name__ == "__main__":
    main()
