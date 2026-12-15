"""Deterministic lexical embeddings (feature hashing) for offline tests and CI.

Not a semantic model: two texts are close when they share (stemmed) words and word pairs. That
is enough for retrieval tests on a small corpus, costs nothing, and gives identical results on
every machine. Swap in a real embedding model through config/models.yaml for real semantics.
"""

from __future__ import annotations

import hashlib
import math
import re

STOPWORDS = frozenset(
    """a an and are as at be been but by can could did do does for from had has have how i if in into is it
    its me my of on or our so that the their them then there these they this to was we were what when where
    which who why will with would you your yours i'm it's what's don't does doesn't""".split()
)

_WORD = re.compile(r"[a-z0-9]+(?:'[a-z]+)?")
_SUFFIXES = ("ingly", "edly", "ing", "ies", "ied", "ed", "es", "ly", "s")


def stem(word: str) -> str:
    for suffix in _SUFFIXES:
        if word.endswith(suffix) and len(word) - len(suffix) >= 3:
            base = word[: -len(suffix)]
            return base + "y" if suffix in ("ies", "ied") else base
    return word


def tokenize(text: str) -> list[str]:
    return [stem(w) for w in _WORD.findall(text.lower()) if w not in STOPWORDS]


def embed(text: str, dim: int = 256) -> list[float]:
    tokens = tokenize(text)
    features = [(t, 1.0) for t in tokens] + [(f"{a}_{b}", 0.5) for a, b in zip(tokens, tokens[1:], strict=False)]
    vec = [0.0] * dim
    for feature, weight in features:
        digest = hashlib.blake2b(feature.encode(), digest_size=8).digest()
        index = int.from_bytes(digest[:4], "little") % dim
        sign = 1.0 if digest[4] & 1 else -1.0
        vec[index] += sign * weight
    norm = math.sqrt(sum(v * v for v in vec))
    if norm == 0.0:  # empty text: return a fixed unit vector (a zero vector has no cosine distance)
        vec[0], norm = 1.0, 1.0
    return [v / norm for v in vec]


def cosine(a: list[float], b: list[float]) -> float:
    dot = sum(x * y for x, y in zip(a, b, strict=True))
    na = math.sqrt(sum(x * x for x in a))
    nb = math.sqrt(sum(y * y for y in b))
    return dot / (na * nb) if na and nb else 0.0
