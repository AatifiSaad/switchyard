"""Provider interface. Each adapter translates between our neutral types and one vendor's API."""

from __future__ import annotations

import email.utils
import time
from abc import ABC, abstractmethod
from collections.abc import AsyncIterator
from dataclasses import dataclass, field


@dataclass
class ChatMessage:
    role: str  # system | user | assistant
    content: str


@dataclass
class ChatParams:
    max_tokens: int
    temperature: float | None = None
    top_p: float | None = None
    stop: list[str] | None = None


@dataclass
class ChatResult:
    content: str
    finish_reason: str
    prompt_tokens: int
    completion_tokens: int
    model: str


@dataclass
class StreamDelta:
    text: str = ""
    finish_reason: str | None = None
    prompt_tokens: int | None = None
    completion_tokens: int | None = None


@dataclass
class EmbedResult:
    vectors: list[list[float]]
    prompt_tokens: int
    model: str = ""


@dataclass(eq=False)  # keep identity hashing: exceptions must stay hashable
class ProviderError(Exception):
    provider: str
    message: str
    retryable: bool
    status: int | None = None
    retry_after: float | None = None
    extra: dict = field(default_factory=dict)

    def __str__(self) -> str:
        code = f" {self.status}" if self.status else ""
        return f"{self.provider}{code}: {self.message}"


RETRYABLE_STATUS = {408, 409, 425, 429, 500, 502, 503, 504, 529}


def is_retryable_status(status: int) -> bool:
    return status in RETRYABLE_STATUS or status >= 500


def parse_retry_after(value: str | None) -> float | None:
    """Retry-After is either delta-seconds or an HTTP date."""
    if not value:
        return None
    try:
        return max(0.0, float(value))
    except ValueError:
        pass
    try:
        when = email.utils.parsedate_to_datetime(value)
        return max(0.0, when.timestamp() - time.time())
    except (TypeError, ValueError):
        return None


class Provider(ABC):
    name: str

    @abstractmethod
    async def chat(self, model: str, messages: list[ChatMessage], params: ChatParams) -> ChatResult: ...

    @abstractmethod
    def stream_chat(self, model: str, messages: list[ChatMessage], params: ChatParams) -> AsyncIterator[StreamDelta]:
        """Async generator of deltas. The last delta carries finish_reason and token usage."""

    @abstractmethod
    async def embed(self, model: str, inputs: list[str], dimensions: int | None = None) -> EmbedResult: ...

    async def aclose(self) -> None:  # noqa: B027 - optional hook
        pass
