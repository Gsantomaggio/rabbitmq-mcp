"""Vector stores. ``LocalStore`` is a dependency-free JSON file; ``QdrantStore`` needs the extra."""

from __future__ import annotations

import json
import math
import os
import tempfile
import threading
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol

from .config import AIExpertSettings


@dataclass
class Record:
    id: str
    vector: list[float]
    payload: dict[str, Any]


@dataclass
class Hit:
    score: float
    payload: dict[str, Any] = field(default_factory=dict)


class VectorStore(Protocol):
    def replace_source(self, source: str, records: list[Record]) -> None: ...
    def search(self, vector: list[float], top_k: int) -> list[Hit]: ...
    def stats(self) -> dict[str, Any]: ...
    def meta(self) -> dict[str, Any]: ...
    def set_meta(self, meta: dict[str, Any]) -> None: ...
    def close(self) -> None: ...


def _dot(a: list[float], b: list[float]) -> float:
    return math.fsum(x * y for x, y in zip(a, b, strict=True))


class LocalStore:
    def __init__(self, directory: str, dimensions: int) -> None:
        self._dir = Path(directory)
        self._dir.mkdir(parents=True, exist_ok=True)
        self._file = self._dir / "index.json"
        self._lock = threading.Lock()
        self._dim = dimensions
        self._records: dict[str, Record] = {}
        self._meta: dict[str, Any] = {}
        if self._file.exists():
            raw = json.loads(self._file.read_text())
            self._meta = raw.get("meta", {})
            if raw.get("dimensions") == dimensions:
                self._records = {
                    r["id"]: Record(r["id"], r["vector"], r["payload"]) for r in raw["records"]
                }
            else:  # embedder changed: old vectors are unusable
                self._meta["stale_reason"] = "embedding dimensions changed; re-run ingest"

    def _save(self) -> None:
        data = {
            "dimensions": self._dim,
            "meta": self._meta,
            "records": [r.__dict__ for r in self._records.values()],
        }
        fd, tmp = tempfile.mkstemp(dir=self._dir)
        with os.fdopen(fd, "w") as f:
            json.dump(data, f)
        os.replace(tmp, self._file)

    def replace_source(self, source: str, records: list[Record]) -> None:
        with self._lock:
            self._records = {
                k: v for k, v in self._records.items() if v.payload.get("source") != source
            }
            for r in records:
                self._records[r.id] = r
            self._save()

    def search(self, vector: list[float], top_k: int) -> list[Hit]:
        with self._lock:
            recs = list(self._records.values())
        scored = [Hit(_dot(vector, r.vector), r.payload) for r in recs]
        scored.sort(key=lambda h: h.score, reverse=True)
        return scored[:top_k]

    def stats(self) -> dict[str, Any]:
        with self._lock:
            pages = {r.payload.get("url") for r in self._records.values()}
            return {"chunks": len(self._records), "pages": len(pages)}

    def meta(self) -> dict[str, Any]:
        return dict(self._meta)

    def set_meta(self, meta: dict[str, Any]) -> None:
        with self._lock:
            self._meta = {**self._meta, **meta}
            self._meta.pop("stale_reason", None)
            self._save()

    def close(self) -> None:
        pass


class QdrantStore:  # pragma: no cover - needs optional dependency; not exercised in this repo's tests
    def __init__(self, s: AIExpertSettings, dimensions: int) -> None:
        try:
            from qdrant_client import QdrantClient, models
        except ImportError as e:
            raise RuntimeError("store 'qdrant' needs: pip install 'rabbitmq-mcp[expert]'") from e
        self._models = models
        self._c = (
            QdrantClient(url=s.qdrant_url)
            if s.qdrant_url
            else QdrantClient(path=str(Path(s.data_dir) / "qdrant"))
        )
        self._col = s.collection
        self._meta_file = Path(s.data_dir) / "meta.json"
        Path(s.data_dir).mkdir(parents=True, exist_ok=True)
        if not self._c.collection_exists(self._col):
            self._c.create_collection(
                self._col,
                vectors_config=models.VectorParams(
                    size=dimensions, distance=models.Distance.COSINE
                ),
            )

    def replace_source(self, source: str, records: list[Record]) -> None:
        m = self._models
        self._c.delete(
            self._col,
            points_selector=m.FilterSelector(
                filter=m.Filter(
                    must=[m.FieldCondition(key="source", match=m.MatchValue(value=source))]
                )
            ),
        )
        if records:
            import uuid

            self._c.upsert(
                self._col,
                points=[
                    m.PointStruct(
                        id=str(uuid.uuid5(uuid.NAMESPACE_URL, r.id)),
                        vector=r.vector,
                        payload=r.payload,
                    )
                    for r in records
                ],
            )

    def search(self, vector: list[float], top_k: int) -> list[Hit]:
        res = self._c.query_points(self._col, query=vector, limit=top_k, with_payload=True)
        return [Hit(float(p.score), dict(p.payload or {})) for p in res.points]

    def stats(self) -> dict[str, Any]:
        return {"chunks": self._c.count(self._col).count}

    def meta(self) -> dict[str, Any]:
        return json.loads(self._meta_file.read_text()) if self._meta_file.exists() else {}

    def set_meta(self, meta: dict[str, Any]) -> None:
        self._meta_file.write_text(json.dumps({**self.meta(), **meta}))

    def close(self) -> None:
        self._c.close()


def make_store(s: AIExpertSettings, dimensions: int) -> VectorStore:
    if s.store == "local":
        return LocalStore(s.data_dir, dimensions)
    return QdrantStore(s, dimensions)
