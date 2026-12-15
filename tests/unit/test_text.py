"""Chunking, token estimation, the lexical embedder, cache keys, JSON extraction, RAG helpers."""

import pytest

from switchyard.api.rag import ABSTAIN, build_messages, is_abstention, parse_citations
from switchyard.chunking import chunk_text, split_sentences
from switchyard.gateway.cache import context_hash, exact_key, is_cacheable
from switchyard.gateway.providers import ChatMessage, ChatParams
from switchyard.testing.fake_embedder import cosine, embed, tokenize
from switchyard.testing.fake_provider import generate
from switchyard.tokens import estimate_prompt_tokens, estimate_text_tokens
from switchyard.worker.handlers import parse_json_object

TEXT = (
    "Switchyard routes requests across providers. It fails over when one is down. "
    "Circuit breakers stop traffic to failing targets. Token buckets limit each tenant. "
    "Semantic caching reuses answers to paraphrased questions. Webhooks are signed with HMAC."
)


def test_chunks_respect_size_and_cover_all_sentences():
    chunks = chunk_text(TEXT, max_chars=120, overlap_sentences=1)
    assert len(chunks) > 1
    assert all(len(c) <= 120 for c in chunks)
    for sentence in split_sentences(TEXT):
        assert any(sentence in c for c in chunks)


def test_chunks_overlap_by_one_sentence():
    chunks = chunk_text(TEXT, max_chars=120, overlap_sentences=1)
    for prev, nxt in zip(chunks, chunks[1:], strict=False):
        assert split_sentences(prev)[-1] in nxt


def test_long_sentences_are_hard_split_and_chunking_is_deterministic():
    text = "x" * 500 + "."
    chunks = chunk_text(text, max_chars=100)
    assert all(len(c) <= 100 for c in chunks)
    assert chunk_text(TEXT, 120) == chunk_text(TEXT, 120)
    with pytest.raises(ValueError):
        chunk_text(TEXT, max_chars=10)


def test_token_estimates():
    assert estimate_text_tokens("") == 0
    assert estimate_text_tokens("abc") == 1
    assert estimate_text_tokens("a" * 400) == 100
    msgs = [ChatMessage("user", "a" * 40), ChatMessage("system", "b" * 40)]
    assert estimate_prompt_tokens(msgs) == 2 + (10 + 4) * 2


def test_fake_embeddings_are_deterministic_normalized_and_lexical():
    a = embed("How do I reset my password?")
    assert a == embed("How do I reset my password?")
    assert abs(sum(x * x for x in a) - 1.0) < 1e-9
    assert cosine(a, embed("how can I reset my password")) > 0.95  # stopwords differ only
    assert cosine(a, embed("What regions host my data?")) < 0.3
    assert tokenize("Running quickly") == ["runn", "quick"]
    assert len(embed("", 64)) == 64 and embed("", 64)[0] == 1.0


def test_cache_keys():
    msgs = [ChatMessage("system", "be brief"), ChatMessage("user", "hi")]
    p = ChatParams(max_tokens=100, temperature=0)
    assert exact_key("t1", "chat", msgs, p) == exact_key("t1", "chat", list(msgs), ChatParams(100, 0))
    assert exact_key("t1", "chat", msgs, p) != exact_key("t2", "chat", msgs, p)  # tenant isolation
    assert exact_key("t1", "chat", msgs, p) != exact_key("t1", "chat", msgs, ChatParams(101, 0))
    # context hash ignores the last user message (that part is matched semantically)
    other_last = [msgs[0], ChatMessage("user", "hello there")]
    assert context_hash("chat", msgs, p) == context_hash("chat", other_last, p)
    assert context_hash("chat", msgs, p) != context_hash("chat", [ChatMessage("system", "x"), msgs[1]], p)


def test_only_deterministic_requests_are_cacheable():
    msgs = [ChatMessage("user", "hi")]
    assert is_cacheable(ChatParams(10, 0), msgs, opt_out=False)
    assert not is_cacheable(ChatParams(10, 0.7), msgs, opt_out=False)
    assert not is_cacheable(ChatParams(10, None), msgs, opt_out=False)
    assert not is_cacheable(ChatParams(10, 0), msgs, opt_out=True)
    assert not is_cacheable(ChatParams(10, 0), [ChatMessage("assistant", "x")], opt_out=False)


@pytest.mark.parametrize(
    ("raw", "ok"),
    [
        ('{"name": "Ada", "email": null}', True),
        ('```json\n{"name": "Ada", "email": "a@x.io"}\n```', True),
        ('Sure! Here it is: {"name": "Ada", "email": "a@x.io", "extra": 1}', True),
        ('{"name": "Ada"}', False),  # missing key
        ('{"name": "Ada", "email": "x",,', False),  # broken JSON
        ("no json here", False),
        ('["not", "an", "object"]', False),
    ],
)
def test_parse_json_object(raw, ok):
    data, error = parse_json_object(raw, ["name", "email"])
    assert (error is None) is ok
    if ok:
        assert set(data) == {"name", "email"}


def test_rag_prompt_citations_and_abstention():
    sources = [{"doc_id": "a.md", "content": "Plans cost $10 per seat."},
               {"doc_id": "b.md", "content": "Data is stored in Frankfurt."}]
    msgs = build_messages("Where is data stored?", sources)
    assert msgs[0]["role"] == "system" and "[1] (doc: a.md)" in msgs[1]["content"]
    assert parse_citations("Frankfurt [2], also [2] and [7]", n_sources=2) == [2]  # [7] doesn't exist
    assert is_abstention(ABSTAIN)
    # the fake provider answers from the best-matching source sentence and cites it
    answer = generate(msgs, {"bad_json_rate": 0})
    assert answer.endswith("[2]") and "Frankfurt" in answer
    off_topic = build_messages("Who won the football match?", sources)
    assert is_abstention(generate(off_topic, {"bad_json_rate": 0}))
