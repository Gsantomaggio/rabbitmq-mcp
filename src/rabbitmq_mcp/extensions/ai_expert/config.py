"""AI Expert settings (validated when the extension loads; Core never imports this)."""

from __future__ import annotations

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class AIExpertSettings(BaseModel):
    model_config = ConfigDict(extra="forbid")

    enabled: bool = False
    #: "local" = dependency-free JSON file store; "qdrant" = qdrant-client (extra `expert`)
    store: Literal["local", "qdrant"] = "local"
    data_dir: str = ".rabbitmq-mcp/knowledge"
    qdrant_url: str | None = None  # None with store=qdrant -> embedded mode under data_dir
    collection: str = "rabbitmq_docs"
    #: "hash" = deterministic lexical embedding, no model download; "sentence-transformers" = semantic
    embedder: Literal["hash", "sentence-transformers"] = "hash"
    embedding_model: str = "sentence-transformers/all-MiniLM-L6-v2"
    hash_dimensions: int = Field(default=512, ge=64, le=4096)
    #: documentation sources: http(s) URLs or local directories of .html/.md/.txt files
    sources: list[str] = Field(default_factory=lambda: ["https://www.rabbitmq.com/docs"])
    max_pages: int = Field(default=200, ge=1, le=5000)
    same_host_only: bool = True
    chunk_chars: int = Field(default=1200, ge=200, le=8000)
    chunk_overlap: int = Field(default=150, ge=0, le=1000)
    default_top_k: int = Field(default=5, ge=1, le=20)
    min_score: float = Field(default=0.05, ge=0.0, le=1.0)
