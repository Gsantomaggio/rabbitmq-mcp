"""KnowledgeBase: ingest + search. Synchronous; the extension wraps calls in threads."""

from __future__ import annotations

import hashlib
import time
from dataclasses import dataclass
from typing import Any

from .config import AIExpertSettings
from .embedding import Embedder, make_embedder
from .ingest import Page, iter_source
from .store import Hit, Record, VectorStore, make_store

_BATCH = 64


@dataclass
class Passage:
    score: float
    title: str
    heading: str
    url: str
    text: str


class KnowledgeBase:
    def __init__(
        self,
        settings: AIExpertSettings,
        embedder: Embedder | None = None,
        store: VectorStore | None = None,
    ) -> None:
        self.settings = settings
        self.embedder = embedder or make_embedder(settings)
        self.store = store or make_store(settings, self.embedder.dimensions)

    def _records(self, source: str, pages: list[Page]) -> list[Record]:
        recs: list[Record] = []
        for page in pages:
            texts = [f"{c.title}\n{c.heading}\n{c.text}" for c in page.chunks]
            for i in range(0, len(texts), _BATCH):
                vecs = self.embedder.embed(texts[i : i + _BATCH])
                for j, v in enumerate(vecs):
                    n = i + j
                    c = page.chunks[n]
                    cid = hashlib.sha256(f"{page.url}#{n}".encode()).hexdigest()[:32]
                    recs.append(
                        Record(
                            cid,
                            v,
                            {
                                "source": source,
                                "url": page.url,
                                "title": c.title,
                                "heading": c.heading,
                                "text": c.text,
                                "page_hash": page.content_hash,
                            },
                        )
                    )
        return recs

    def ingest(self, sources: list[str] | None = None) -> dict[str, Any]:
        """(Re)index sources. A source is replaced only after it was fully fetched and embedded,
        so a failed crawl leaves the previous index for that source intact."""
        report: dict[str, Any] = {"sources": {}}
        for src in sources or self.settings.sources:
            try:
                pages = list(iter_source(src, self.settings))
                if not pages:
                    report["sources"][src] = {"error": "no content found; index unchanged"}
                    continue
                recs = self._records(src, pages)
                self.store.replace_source(src, recs)
                report["sources"][src] = {"pages": len(pages), "chunks": len(recs)}
            except Exception as e:
                report["sources"][src] = {"error": f"{type(e).__name__}: {e}"}
        report["ingested_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
        ok = [s for s, r in report["sources"].items() if "error" not in r]
        if ok:
            self.store.set_meta(
                {
                    "ingested_at": report["ingested_at"],
                    "embedder": self.embedder.name,
                    "sources": sorted(set(self.store.meta().get("sources", [])) | set(ok)),
                }
            )
        return report

    def search(self, query: str, top_k: int | None = None) -> list[Passage]:
        k = top_k or self.settings.default_top_k
        vec = self.embedder.embed([query])[0]
        hits: list[Hit] = self.store.search(vec, k)
        return [
            Passage(
                round(h.score, 4),
                h.payload.get("title", ""),
                h.payload.get("heading", ""),
                h.payload.get("url", ""),
                h.payload.get("text", ""),
            )
            for h in hits
            if h.score >= self.settings.min_score
        ]

    def status(self) -> dict[str, Any]:
        return {
            **self.store.stats(),
            **self.store.meta(),
            "embedder": self.embedder.name,
            "store": self.settings.store,
            "configured_sources": self.settings.sources,
        }

    def close(self) -> None:
        self.store.close()
