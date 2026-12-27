"""Resolve repository links in rendered guides while keeping Markdown portable."""

import posixpath
import re
from pathlib import Path

from mkdocs.structure.files import File


def on_files(files, *, config):
    """Use the same artwork as the repository README."""
    logo = Path(__file__).resolve().parents[1] / "images" / "grapharrow_1.jpg"
    files.append(File.generated(config, "assets/grapharrow.jpg", content=logo.read_bytes()))


def on_page_markdown(markdown, *, page, config, **kwargs):
    """Point references outside the site to their original files on GitHub."""
    root = config.repo_url.rstrip("/")
    directory = posixpath.dirname(f"docs/{page.file.src_uri}")

    def resolve(match):
        target = match.group(1)
        path, fragment, anchor = target.partition("#")
        kind = "tree" if path.endswith("/") else "blob"
        resolved = posixpath.normpath(posixpath.join(directory, path))
        if resolved.startswith("docs/") and not resolved.startswith("docs/benchmarks"):
            return match.group(0)
        return f"]({root}/{kind}/main/{resolved}{fragment}{anchor})"

    return re.sub(r"\]\(\s*((?:\.\./|benchmarks/)[^)]*)\)", resolve, markdown)
