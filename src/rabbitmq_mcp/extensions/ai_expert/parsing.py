"""HTML/Markdown/text -> titled chunks. Stdlib only."""

from __future__ import annotations

import re
from dataclasses import dataclass
from html.parser import HTMLParser

_SKIP = {"script", "style", "nav", "footer", "header", "aside", "noscript", "svg", "form"}
_BLOCK = {
    "p",
    "li",
    "pre",
    "div",
    "br",
    "tr",
    "section",
    "article",
    "ul",
    "ol",
    "table",
    "blockquote",
}
_HEAD = {"h1", "h2", "h3", "h4"}


@dataclass(frozen=True)
class Section:
    heading: str
    text: str


@dataclass(frozen=True)
class Chunk:
    title: str
    heading: str
    text: str


class _Extractor(HTMLParser):
    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.title = ""
        self.links: list[str] = []
        self.sections: list[Section] = []
        self._skip = 0
        self._in_title = False
        self._in_head = False
        self._head_buf: list[str] = []
        self._cur_head = ""
        self._buf: list[str] = []

    def _flush(self) -> None:
        text = re.sub(r"[ \t]+", " ", "".join(self._buf))
        text = re.sub(r"\n\s*\n+", "\n", text).strip()
        if text:
            self.sections.append(Section(self._cur_head, text))
        self._buf = []

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag in _SKIP:
            self._skip += 1
        elif tag == "title":
            self._in_title = True
        elif tag in _HEAD and not self._skip:
            self._flush()
            self._in_head, self._head_buf = True, []
        elif tag in _BLOCK and not self._skip:
            self._buf.append("\n")
        elif tag == "a":
            href = dict(attrs).get("href")
            if href:
                self.links.append(href)

    def handle_endtag(self, tag: str) -> None:
        if tag in _SKIP and self._skip:
            self._skip -= 1
        elif tag == "title":
            self._in_title = False
        elif tag in _HEAD and self._in_head:
            self._in_head = False
            self._cur_head = " ".join("".join(self._head_buf).split())
        elif tag in _BLOCK and not self._skip:
            self._buf.append("\n")

    def handle_data(self, data: str) -> None:
        if self._in_title:
            self.title += data
        elif self._skip:
            return
        elif self._in_head:
            self._head_buf.append(data)
        else:
            self._buf.append(data)

    def close(self) -> None:
        super().close()
        self._flush()


def parse_html(html: str) -> tuple[str, list[Section], list[str]]:
    """Return (title, sections, links)."""
    p = _Extractor()
    p.feed(html)
    p.close()
    title = " ".join(p.title.split())
    return title, p.sections, p.links


def parse_markdown(text: str, fallback_title: str = "") -> tuple[str, list[Section]]:
    title, head = "", ""
    buf: list[str] = []
    sections: list[Section] = []
    for line in text.splitlines():
        m = re.match(r"^(#{1,4})\s+(.*)$", line)
        if m:
            if "\n".join(buf).strip():
                sections.append(Section(head, "\n".join(buf).strip()))
            buf, head = [], m.group(2).strip()
            if len(m.group(1)) == 1 and not title:
                title = head
        else:
            buf.append(line)
    if "\n".join(buf).strip():
        sections.append(Section(head, "\n".join(buf).strip()))
    return title or fallback_title, sections


def chunk_sections(
    title: str, sections: list[Section], max_chars: int, overlap: int
) -> list[Chunk]:
    """Split each section on paragraph boundaries into <= max_chars chunks (with overlap
    only when a single paragraph has to be cut)."""
    out: list[Chunk] = []
    step = max(1, max_chars - overlap)
    for s in sections:
        cur = ""
        for para in s.text.split("\n"):
            para = para.strip()
            if not para:
                continue
            if len(para) > max_chars:
                if cur:
                    out.append(Chunk(title, s.heading, cur))
                    cur = ""
                for i in range(0, len(para), step):
                    out.append(Chunk(title, s.heading, para[i : i + max_chars]))
                continue
            if cur and len(cur) + 1 + len(para) > max_chars:
                out.append(Chunk(title, s.heading, cur))
                cur = ""
            cur = f"{cur}\n{para}" if cur else para
        if cur:
            out.append(Chunk(title, s.heading, cur))
    return out
