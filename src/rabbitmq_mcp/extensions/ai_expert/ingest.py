"""Collect documentation pages from URLs or local directories."""

from __future__ import annotations

import hashlib
import logging
from collections.abc import Iterator
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urldefrag, urljoin, urlparse

import httpx

from .config import AIExpertSettings
from .parsing import Chunk, chunk_sections, parse_html, parse_markdown

log = logging.getLogger("rabbitmq_mcp.ai_expert")

_LOCAL_EXT = {".html", ".htm", ".md", ".markdown", ".txt"}


@dataclass(frozen=True)
class Page:
    url: str
    chunks: list[Chunk]
    content_hash: str


def _page_from_text(url: str, raw: str, name: str, s: AIExpertSettings) -> tuple[Page, list[str]]:
    links: list[str] = []
    if name.endswith((".md", ".markdown", ".txt")):
        title, sections = parse_markdown(raw, Path(name).stem)
    else:
        title, sections, links = parse_html(raw)
    chunks = chunk_sections(title or name, sections, s.chunk_chars, s.chunk_overlap)
    return Page(url, chunks, hashlib.sha256(raw.encode()).hexdigest()), links


def iter_local(root: Path, s: AIExpertSettings) -> Iterator[Page]:
    files = sorted(p for p in root.rglob("*") if p.suffix.lower() in _LOCAL_EXT and p.is_file())
    for p in files[: s.max_pages]:
        page, _ = _page_from_text(p.resolve().as_uri(), p.read_text(errors="replace"), p.name, s)
        if page.chunks:
            yield page


def _in_scope(url: str, base: str) -> bool:
    u, b = urlparse(url), urlparse(base)
    return u.scheme in ("http", "https") and u.netloc == b.netloc and u.path.startswith(b.path)


def iter_web(base: str, s: AIExpertSettings, client: httpx.Client | None = None) -> Iterator[Page]:
    """Breadth-first crawl bounded by max_pages and (optionally) the base URL's host and path."""
    own = client is None
    client = client or httpx.Client(
        timeout=20, follow_redirects=True, headers={"User-Agent": "rabbitmq-mcp-ingest"}
    )
    seen: set[str] = set()
    queue = [urldefrag(base)[0]]
    try:
        while queue and len(seen) < s.max_pages:
            url = queue.pop(0)
            if url in seen:
                continue
            seen.add(url)
            try:
                r = client.get(url)
                r.raise_for_status()
            except httpx.HTTPError as e:
                log.warning("skip %s: %s", url, e)
                continue
            if "html" not in r.headers.get("content-type", "html"):
                continue
            page, links = _page_from_text(url, r.text, url, s)
            if page.chunks:
                yield page
            for href in links:
                nxt = urldefrag(urljoin(url, href))[0]
                if nxt not in seen and (not s.same_host_only or _in_scope(nxt, base)):
                    queue.append(nxt)
    finally:
        if own:
            client.close()


def iter_source(source: str, s: AIExpertSettings) -> Iterator[Page]:
    if source.startswith(("http://", "https://")):
        yield from iter_web(source, s)
    else:
        root = Path(source).expanduser()
        if not root.is_dir():
            raise FileNotFoundError(f"documentation source is not a directory: {source}")
        yield from iter_local(root, s)
