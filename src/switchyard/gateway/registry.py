"""Model routing configuration (config/models.yaml).

A *route* is the model name clients ask for ("chat-default"). It maps to an ordered list of
*targets* (provider + provider-specific model). The router tries targets in order, so the list
is the failover chain.
"""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal

import yaml

from ..log import get_logger
from .providers import AnthropicProvider, OpenAICompatProvider, Provider

log = get_logger(__name__)

_ENV = re.compile(r"\$\{([A-Z0-9_]+)(?::-([^}]*))?\}")


def expand_env(value: str, env: Mapping[str, str]) -> str:
    """Expand ${VAR} and ${VAR:-default}."""
    return _ENV.sub(lambda m: env.get(m.group(1)) or (m.group(2) or ""), value)


@dataclass(frozen=True)
class Target:
    provider: str
    model: str
    dimensions: int | None = None

    @property
    def key(self) -> str:
        return f"{self.provider}/{self.model}"


@dataclass
class Route:
    name: str
    kind: Literal["chat", "embedding"]
    targets: list[Target]


@dataclass
class Price:
    input_per_mtok: float = 0.0
    output_per_mtok: float = 0.0

    def cost(self, prompt_tokens: int, completion_tokens: int) -> float:
        return (prompt_tokens * self.input_per_mtok + completion_tokens * self.output_per_mtok) / 1_000_000


@dataclass
class ProviderConfig:
    name: str
    type: Literal["openai_compat", "anthropic"]
    base_url: str | None = None
    api_key: str | None = None
    enabled: bool = True


@dataclass
class Registry:
    providers: dict[str, ProviderConfig]
    routes: dict[str, Route]
    pricing: dict[str, Price] = field(default_factory=dict)

    @classmethod
    def load(cls, path: str | Path, env: Mapping[str, str] | None = None) -> Registry:
        env = os.environ if env is None else env
        raw = yaml.safe_load(Path(path).read_text()) or {}
        return cls.from_dict(raw, env)

    @classmethod
    def from_dict(cls, raw: dict, env: Mapping[str, str]) -> Registry:
        providers: dict[str, ProviderConfig] = {}
        for name, cfg in (raw.get("providers") or {}).items():
            api_key = None
            enabled = True
            key_env = cfg.get("api_key_env")
            if key_env:
                api_key = env.get(key_env)
                if not api_key:
                    enabled = False
                    log.warning("provider disabled: missing API key",
                                extra={"fields": {"provider": name, "env": key_env}})
            base_url = expand_env(cfg["base_url"], env) if cfg.get("base_url") else None
            providers[name] = ProviderConfig(name=name, type=cfg["type"], base_url=base_url,
                                             api_key=api_key, enabled=enabled)

        routes: dict[str, Route] = {}
        for name, cfg in (raw.get("models") or {}).items():
            targets = []
            for t in cfg.get("targets") or []:
                if t["provider"] not in providers:
                    raise ValueError(f"model {name!r} references unknown provider {t['provider']!r}")
                if providers[t["provider"]].enabled:
                    targets.append(Target(t["provider"], t["model"], t.get("dimensions")))
            route = Route(name=name, kind=cfg.get("kind", "chat"), targets=targets)
            if route.kind == "embedding":
                cls._check_single_vector_space(route)
            if not targets:
                log.warning("model has no enabled targets", extra={"fields": {"model": name}})
            routes[name] = route

        pricing = {
            model: Price(float(p.get("input", 0)), float(p.get("output", 0)))
            for model, p in (raw.get("pricing") or {}).items()
        }
        return cls(providers=providers, routes=routes, pricing=pricing)

    @staticmethod
    def _check_single_vector_space(route: Route) -> None:
        # Vectors from different embedding models live in different spaces. Failing over from
        # model A to model B would silently write incomparable vectors into the same index, so an
        # embedding route may only fail over between providers serving the *same* model.
        spaces = {(t.model, t.dimensions) for t in route.targets}
        if len(spaces) > 1:
            raise ValueError(
                f"embedding model {route.name!r} mixes models/dimensions {sorted(spaces, key=str)}; "
                "vectors from different models are not comparable, so failover is only safe between "
                "providers serving the same embedding model (same vector space)"
            )

    def route(self, name: str) -> Route | None:
        return self.routes.get(name)

    def price(self, provider_model: str) -> Price:
        return self.pricing.get(provider_model, Price())

    def build_providers(self, timeout_s: float) -> dict[str, Provider]:
        built: dict[str, Provider] = {}
        for cfg in self.providers.values():
            if not cfg.enabled:
                continue
            if cfg.type == "anthropic":
                built[cfg.name] = AnthropicProvider(
                    cfg.name, api_key=cfg.api_key or "", base_url=cfg.base_url or "https://api.anthropic.com",
                    timeout_s=timeout_s,
                )
            elif cfg.type == "openai_compat":
                if not cfg.base_url:
                    raise ValueError(f"provider {cfg.name!r} needs base_url")
                built[cfg.name] = OpenAICompatProvider(cfg.name, cfg.base_url, cfg.api_key, timeout_s=timeout_s)
            else:
                raise ValueError(f"unknown provider type {cfg.type!r}")
        return built
