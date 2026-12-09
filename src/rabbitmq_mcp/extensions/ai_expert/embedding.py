"""Embedders. ``hash`` needs no model download; ``sentence-transformers`` is semantic."""

from __future__ import annotations

import hashlib
import math
import re
from typing import Protocol

from .config import AIExpertSettings

_TOKEN = re.compile(r"[a-z0-9_.\-]+")
_STOP = frozenset(
    [
        "a",
        "an",
        "and",
        "are",
        "as",
        "at",
        "be",
        "by",
        "for",
        "from",
        "in",
        "is",
        "it",
        "of",
        "on",
        "or",
        "that",
        "the",
        "this",
        "to",
        "with",
    ]
)


class Embedder(Protocol):
    name: str
    dimensions: int

    def embed(self, texts: list[str]) -> list[list[float]]: ...


def tokenize(text: str) -> list[str]:
    toks: list[str] = []
    for t in _TOKEN.findall(text.lower()):
        toks.append(t)
        if any(c in t for c in "._-"):
            toks.extend(p for p in re.split(r"[._\-]", t) if p)
    return [t for t in toks if t not in _STOP and len(t) > 1]


class HashEmbedder:
    """Signed feature hashing of unigrams + bigrams, L2-normalised. Lexical, deterministic."""

    def __init__(self, dimensions: int = 512) -> None:
        self.dimensions = dimensions
        self.name = f"hash-{dimensions}"

    def _vec(self, text: str) -> list[float]:
        v = [0.0] * self.dimensions
        toks = tokenize(text)
        feats = toks + [f"{a} {b}" for a, b in zip(toks, toks[1:], strict=False)]
        for f in feats:
            h = int.from_bytes(hashlib.blake2b(f.encode(), digest_size=8).digest(), "big")
            v[h % self.dimensions] += 1.0 if (h >> 63) & 1 else -1.0
        # sublinear tf damping
        v = [math.copysign(math.log1p(abs(x)), x) for x in v]
        n = math.sqrt(sum(x * x for x in v)) or 1.0
        return [x / n for x in v]

    def embed(self, texts: list[str]) -> list[list[float]]:
        return [self._vec(t) for t in texts]


class SentenceTransformerEmbedder:
    def __init__(self, model: str) -> None:
        try:
            from sentence_transformers import SentenceTransformer
        except ImportError as e:
            raise RuntimeError(
                "embedder 'sentence-transformers' needs: pip install 'rabbitmq-mcp[expert]'"
            ) from e
        self._m = SentenceTransformer(model)
        self.name = model
        self.dimensions = int(self._m.get_sentence_embedding_dimension() or 0)

    def embed(self, texts: list[str]) -> list[list[float]]:
        return [list(map(float, r)) for r in self._m.encode(texts, normalize_embeddings=True)]


def make_embedder(s: AIExpertSettings) -> Embedder:
    if s.embedder == "hash":
        return HashEmbedder(s.hash_dimensions)
    return SentenceTransformerEmbedder(s.embedding_model)
