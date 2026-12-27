"""Resolve repository links in rendered guides while keeping Markdown portable."""

import posixpath
from xml.etree.ElementTree import Element

from markdown import Extension, Markdown
from markdown.treeprocessors import Treeprocessor
from zensical.extensions.context import ContextPreprocessor


class RepositoryLinks(Treeprocessor):
    def run(self, root: Element) -> None:
        context = ContextPreprocessor.from_markdown(self.md)
        if context is None:
            raise RuntimeError("Missing Zensical rendering context")
        directory = posixpath.dirname(f"docs/{context.page.path}")
        repository = context.config["repo_url"].rstrip("/")
        for link in root.iter("a"):
            target = link.get("href", "")
            if not target.startswith(("../", "benchmarks/")):
                continue
            path, fragment, anchor = target.partition("#")
            resolved = posixpath.normpath(posixpath.join(directory, path))
            if resolved.startswith("docs/") and not resolved.startswith("docs/benchmarks"):
                continue
            kind = "tree" if path.endswith("/") else "blob"
            link.set("href", f"{repository}/{kind}/main/{resolved}{fragment}{anchor}")


class RepositoryLinksExtension(Extension):
    def extendMarkdown(self, md: Markdown) -> None:
        md.treeprocessors.register(RepositoryLinks(md), "repository_links", 5)


def makeExtension() -> RepositoryLinksExtension:
    return RepositoryLinksExtension()
