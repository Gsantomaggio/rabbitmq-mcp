import json

import httpx
import pytest

from rabbitmq_mcp.config import AppConfig
from rabbitmq_mcp.extensions.ai_expert.config import AIExpertSettings
from rabbitmq_mcp.extensions.ai_expert.embedding import HashEmbedder
from rabbitmq_mcp.extensions.ai_expert.ingest import iter_web
from rabbitmq_mcp.extensions.ai_expert.parsing import chunk_sections, parse_html, parse_markdown
from rabbitmq_mcp.extensions.ai_expert.service import KnowledgeBase
from rabbitmq_mcp.extensions.registry import ExtensionRegistry
from rabbitmq_mcp.server import build_server

QUORUM = """<html><head><title>Quorum Queues</title></head><body>
<nav>SKIPME navigation</nav><h1>Quorum Queues</h1>
<p>Quorum queues are replicated, durable queues based on the Raft consensus algorithm.
Use them for data safety.</p><h2>Poison messages</h2>
<p>A delivery limit protects against poison messages that are requeued forever.</p>
<script>var SKIPME=1;</script></body></html>"""
STREAMS = """# Streams
Streams are append-only logs with non-destructive consumer semantics.
## Offsets
Consumers attach at an offset such as first, last or next.
"""
PUBCONF = "<html><title>Publisher Confirms</title><h1>Confirms</h1><p>Publisher confirms let a publisher know the broker has taken responsibility for a message.</p></html>"


@pytest.fixture
def docs(tmp_path):
    d = tmp_path / "docs"
    d.mkdir()
    (d / "quorum.html").write_text(QUORUM)
    (d / "streams.md").write_text(STREAMS)
    (d / "confirms.html").write_text(PUBCONF)
    return d


def settings(tmp_path, docs, **kw):
    return AIExpertSettings(enabled=True, data_dir=str(tmp_path / "kb"), sources=[str(docs)], **kw)


def test_parse_html_skips_chrome_and_keeps_headings():
    title, sections, _ = parse_html(QUORUM)
    text = " ".join(s.text for s in sections)
    assert title == "Quorum Queues"
    assert "SKIPME" not in text
    assert {s.heading for s in sections} == {"Quorum Queues", "Poison messages"}


def test_parse_markdown_and_chunk_bounds():
    title, sections = parse_markdown(STREAMS)
    assert title == "Streams" and [s.heading for s in sections] == ["Streams", "Offsets"]
    long = [type(sections[0])("h", ("word " * 50 + "\n") * 40)]
    chunks = chunk_sections("t", long, 300, 30)
    assert chunks and all(len(c.text) <= 300 for c in chunks)
    huge = [type(sections[0])("h", "x" * 1000)]
    assert all(len(c.text) <= 300 for c in chunk_sections("t", huge, 300, 30))


def test_hash_embedder_deterministic_and_normalised():
    e = HashEmbedder(128)
    a, b = e.embed(["quorum queue"])[0], e.embed(["quorum queue"])[0]
    assert a == b and abs(sum(x * x for x in a) - 1) < 1e-9


def test_ingest_search_status_and_persistence(tmp_path, docs):
    s = settings(tmp_path, docs)
    kb = KnowledgeBase(s)
    rep = kb.ingest()
    assert rep["sources"][str(docs)]["pages"] == 3
    top = kb.search("what protects against poison messages in quorum queues")[0]
    assert top.title == "Quorum Queues" and "delivery limit" in top.text
    assert kb.search("how do consumers pick an offset in a stream")[0].title == "Streams"
    assert kb.search("publisher confirms broker responsibility")[0].title == "Publisher Confirms"
    assert kb.search("zzzqqq xyzzy") == []
    st = kb.status()
    assert st["pages"] == 3 and st["chunks"] >= 3 and "ingested_at" in st
    # persisted across instances
    assert KnowledgeBase(s).search("raft consensus")[0].title == "Quorum Queues"


def test_reingest_replaces_not_duplicates(tmp_path, docs):
    kb = KnowledgeBase(settings(tmp_path, docs))
    kb.ingest()
    n = kb.status()["chunks"]
    kb.ingest()
    assert kb.status()["chunks"] == n


def test_failed_source_keeps_old_index(tmp_path, docs):
    kb = KnowledgeBase(settings(tmp_path, docs))
    kb.ingest()
    n = kb.status()["chunks"]
    rep = kb.ingest([str(tmp_path / "missing")])
    assert "error" in rep["sources"][str(tmp_path / "missing")]
    assert kb.status()["chunks"] == n


def test_embedder_change_marks_stale(tmp_path, docs):
    KnowledgeBase(settings(tmp_path, docs)).ingest()
    kb2 = KnowledgeBase(settings(tmp_path, docs, hash_dimensions=256))
    assert kb2.status()["chunks"] == 0 and "stale_reason" in kb2.status()


def test_web_crawl_scoped_and_bounded(tmp_path, docs):
    pages = {
        "https://x.test/docs": '<h1>Root</h1><p>root page text</p><a href="/docs/a">a</a>'
        '<a href="https://evil.test/docs/z">z</a><a href="/other">o</a>',
        "https://x.test/docs/a": "<h1>A</h1><p>page a text</p>",
        "https://x.test/other": "<h1>O</h1><p>out of scope</p>",
    }
    seen = []

    def handler(req: httpx.Request) -> httpx.Response:
        seen.append(str(req.url))
        if str(req.url) in pages:
            return httpx.Response(
                200, text=pages[str(req.url)], headers={"content-type": "text/html"}
            )
        return httpx.Response(404)

    c = httpx.Client(transport=httpx.MockTransport(handler))
    got = [p.url for p in iter_web("https://x.test/docs", settings(tmp_path, docs), c)]
    assert got == ["https://x.test/docs", "https://x.test/docs/a"]
    assert seen == got
    capped = AIExpertSettings(max_pages=1)
    assert len(list(iter_web("https://x.test/docs", capped, c))) == 1


async def test_extension_tools_through_server(tmp_path, docs):
    cfg = AppConfig()
    cfg.extensions.ai_expert = type(cfg.extensions.ai_expert)(
        **settings(tmp_path, docs).model_dump()
    )
    KnowledgeBase(settings(tmp_path, docs)).ingest()
    reg = ExtensionRegistry()
    server, ctx, _ = build_server(cfg, registry=reg)
    await reg.load_enabled(cfg, ctx, server)
    try:
        assert (await reg.health())["ai_expert"].state.value == "ok"
        names = {t.name for t in await server.list_tools()}
        assert {"search_rabbitmq_docs", "get_knowledge_status"} <= names
        r = await server.call_tool("search_rabbitmq_docs", {"query": "raft quorum queues"})
        body = json.dumps(
            r.structured_content if hasattr(r, "structured_content") else r, default=str
        )
        assert "Quorum Queues" in body and "untrusted" in body
    finally:
        await reg.shutdown()


async def test_empty_index_is_degraded(tmp_path, docs):
    cfg = AppConfig()
    cfg.extensions.ai_expert = type(cfg.extensions.ai_expert)(
        **settings(tmp_path, docs).model_dump()
    )
    reg = ExtensionRegistry()
    server, ctx, _ = build_server(cfg, registry=reg)
    await reg.load_enabled(cfg, ctx, server)
    try:
        assert (await reg.health())["ai_expert"].state.value == "degraded"
    finally:
        await reg.shutdown()


def test_unknown_setting_rejected():
    with pytest.raises(ValueError):
        AIExpertSettings.model_validate({"enabled": True, "bogus": 1})
