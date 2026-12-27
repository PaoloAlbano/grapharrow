"""Check the published paths after Zensical rewrites Markdown links."""

from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import unquote, urlsplit


class Page(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.anchors: set[str] = set()
        self.links: set[str] = set()
        self.canonical = ""

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag == "link" and ("rel", "canonical") in attrs:
            self.canonical = dict(attrs).get("href") or ""
        for name, value in attrs:
            if value and name == "id":
                self.anchors.add(value)
            if value and name in {"href", "src"}:
                self.links.add(value)


def main() -> None:
    site = Path("dist/docs").resolve()
    pages = {}
    for path in site.rglob("*.html"):
        page = Page()
        page.feed(path.read_text(encoding="utf-8"))
        pages[path] = page

    if site / "index.html" not in pages:
        raise SystemExit("Missing documentation homepage")
    prefix = urlsplit(pages[site / "index.html"].canonical).path
    errors = []
    for path, page in pages.items():
        for link in sorted(page.links):
            url = urlsplit(link)
            if url.scheme or url.netloc:
                continue
            if url.path.startswith(prefix) and prefix:
                target = (site / unquote(url.path.removeprefix(prefix))).resolve()
            else:
                target = (path.parent / unquote(url.path)).resolve() if url.path else path
            if target.is_dir():
                target /= "index.html"
            if not target.is_relative_to(site) or not target.is_file():
                errors.append(f"{path}: missing target {link}")
            elif (
                target in pages
                and url.fragment
                and unquote(url.fragment) not in pages[target].anchors
            ):
                errors.append(f"{path}: missing anchor {link}")
    if errors:
        raise SystemExit("\n".join(errors))
    print(f"Checked rendered links and assets on {len(pages)} pages.")


if __name__ == "__main__":
    main()
