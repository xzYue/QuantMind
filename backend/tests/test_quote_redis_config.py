"""模拟盘行情 Redis 配置单测（SIM_QUOTE_REDIS_* 回落语义）。"""

from __future__ import annotations

import pytest

from backend.shared import quote_redis_config as config


def _clear(monkeypatch: pytest.MonkeyPatch) -> None:
    for key in (
        "SIM_QUOTE_REDIS_HOST",
        "SIM_QUOTE_REDIS_PORT",
        "SIM_QUOTE_REDIS_PASSWORD",
        "SIM_QUOTE_REDIS_DB",
        "REMOTE_QUOTE_REDIS_HOST",
        "REMOTE_QUOTE_REDIS_PORT",
        "REMOTE_QUOTE_REDIS_PASSWORD",
        "REMOTE_QUOTE_REDIS_DB",
    ):
        monkeypatch.delenv(key, raising=False)


def test_sim_quote_falls_back_to_remote_when_host_unset(monkeypatch):
    _clear(monkeypatch)
    monkeypatch.setenv("REMOTE_QUOTE_REDIS_HOST", "remote.example")
    monkeypatch.setenv("REMOTE_QUOTE_REDIS_PORT", "6380")
    monkeypatch.setenv("REMOTE_QUOTE_REDIS_PASSWORD", "secret")
    monkeypatch.setenv("REMOTE_QUOTE_REDIS_DB", "4")
    # compose 会透传空的 SIM_QUOTE_*，不能因此把远端密码/库号覆盖掉
    monkeypatch.setenv("SIM_QUOTE_REDIS_PASSWORD", "")
    monkeypatch.setenv("SIM_QUOTE_REDIS_DB", "3")

    assert config.sim_quote_redis_local_enabled() is False
    assert config.sim_quote_redis_host() == "remote.example"
    assert config.sim_quote_redis_port() == 6380
    assert config.sim_quote_redis_password() == "secret"
    assert config.sim_quote_redis_db() == 4


def test_sim_quote_uses_local_redis_when_host_set(monkeypatch):
    _clear(monkeypatch)
    monkeypatch.setenv("SIM_QUOTE_REDIS_HOST", "redis")
    monkeypatch.setenv("SIM_QUOTE_REDIS_PORT", "6379")
    monkeypatch.setenv("SIM_QUOTE_REDIS_PASSWORD", "")
    monkeypatch.setenv("SIM_QUOTE_REDIS_DB", "3")

    assert config.sim_quote_redis_local_enabled() is True
    assert config.sim_quote_redis_host() == "redis"
    assert config.sim_quote_redis_port() == 6379
    assert config.sim_quote_redis_password() is None
    assert config.sim_quote_redis_db() == 3


def test_sim_quote_local_defaults_without_port_or_db(monkeypatch):
    _clear(monkeypatch)
    monkeypatch.setenv("SIM_QUOTE_REDIS_HOST", "redis")

    assert config.sim_quote_redis_port() == 6379
    assert config.sim_quote_redis_db() == 3
    assert config.sim_quote_redis_password() is None
