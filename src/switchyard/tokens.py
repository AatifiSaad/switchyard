"""Token estimation used for rate-limit reservations before a request is sent upstream.

The exact count depends on each provider's tokenizer and is only known from the response, so the
gateway reserves an estimate, then reconciles with the real usage afterwards. ~4 characters per
token is the usual rule of thumb for English text. Using a real tokenizer would make reservations
tighter but couples the gateway to specific model families.
"""

from __future__ import annotations

import math
from collections.abc import Iterable
from typing import Protocol


class HasContent(Protocol):
    content: str


PER_MESSAGE_OVERHEAD = 4  # role markers and separators
PER_REQUEST_OVERHEAD = 2


def estimate_text_tokens(text: str) -> int:
    if not text:
        return 0
    return max(1, math.ceil(len(text) / 4))


def estimate_prompt_tokens(messages: Iterable[HasContent]) -> int:
    return PER_REQUEST_OVERHEAD + sum(estimate_text_tokens(m.content) + PER_MESSAGE_OVERHEAD for m in messages)
