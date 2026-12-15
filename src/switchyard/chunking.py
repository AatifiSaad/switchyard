"""Sentence-aware text chunking for RAG ingestion."""

from __future__ import annotations

import hashlib
import re

_SPLIT = re.compile(r"(?<=[.!?])\s+|\n\s*\n")


def split_sentences(text: str) -> list[str]:
    return [s.strip() for s in _SPLIT.split(text) if s and s.strip()]


def chunk_text(text: str, max_chars: int = 800, overlap_sentences: int = 1) -> list[str]:
    """Pack whole sentences into chunks of at most `max_chars`, repeating the last
    `overlap_sentences` sentences at the start of the next chunk so an answer that spans a
    boundary is still retrievable. Sentences longer than `max_chars` are hard-split. Sentences are
    joined with newlines so headings and list items stay separate from the text around them.
    """
    if max_chars < 50:
        raise ValueError("max_chars must be at least 50")
    pieces: list[str] = []
    for sentence in split_sentences(text):
        if len(sentence) <= max_chars:
            pieces.append(sentence)
        else:
            pieces.extend(sentence[i : i + max_chars] for i in range(0, len(sentence), max_chars))

    chunks: list[str] = []
    current: list[str] = []
    length = 0
    for piece in pieces:
        if current and length + len(piece) + 1 > max_chars:
            chunks.append("\n".join(current))
            current = current[-overlap_sentences:] if overlap_sentences else []
            length = sum(len(p) + 1 for p in current)
            if length + len(piece) + 1 > max_chars:  # the overlap alone would overflow
                current, length = [], 0
        current.append(piece)
        length += len(piece) + 1
    if current:
        chunks.append("\n".join(current))
    return chunks


def content_hash(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()
