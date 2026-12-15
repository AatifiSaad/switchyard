from pathlib import Path

import pytest

from switchyard.gateway.registry import Registry, expand_env

ROOT = Path(__file__).resolve().parents[2]


def test_shipped_configs_load():
    reg = Registry.load(ROOT / "config" / "models.yaml", env={})
    route = reg.route("chat-default")
    assert [t.key for t in route.targets] == ["fake-a/fake-large", "fake-b/fake-small"]
    assert reg.route("embed-default").kind == "embedding"
    assert reg.price("fake-large").cost(1_000_000, 1_000_000) == pytest.approx(18.0)
    assert reg.price("unknown").cost(10, 10) == 0

    real = Registry.load(ROOT / "config" / "models.real.example.yaml", env={"ANTHROPIC_API_KEY": "k"})
    # providers without keys are disabled and dropped from failover chains
    assert [t.provider for t in real.route("chat-default").targets] == ["anthropic", "ollama"]
    assert real.route("embed-default").targets == []


def test_env_expansion():
    assert expand_env("${A:-x}/${B}", {"B": "b"}) == "x/b"
    assert expand_env("${A:-x}", {"A": "a"}) == "a"


def test_embedding_routes_cannot_mix_vector_spaces():
    raw = {
        "providers": {"p1": {"type": "openai_compat", "base_url": "http://x"},
                      "p2": {"type": "openai_compat", "base_url": "http://y"}},
        "models": {"emb": {"kind": "embedding", "targets": [{"provider": "p1", "model": "m1"},
                                                            {"provider": "p2", "model": "m2"}]}},
    }
    with pytest.raises(ValueError, match="vector"):
        Registry.from_dict(raw, env={})
    raw["models"]["emb"]["targets"][1]["model"] = "m1"
    Registry.from_dict(raw, env={})  # same model on two providers is fine


def test_unknown_provider_is_rejected():
    raw = {"providers": {}, "models": {"m": {"targets": [{"provider": "nope", "model": "x"}]}}}
    with pytest.raises(ValueError, match="unknown provider"):
        Registry.from_dict(raw, env={})
