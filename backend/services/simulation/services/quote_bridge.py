"""Local real-time quote bridge for QuantMind simulation.

The public quote Redis (quantmindai.cn db3) is not always reachable and the
Futu OpenD on this host currently has no A-share quote permission.  This
bridge discovers the symbols the simulation actually needs (open positions +
the latest model signal top-N), fetches quotes from Futu when permitted and
Tencent otherwise, and writes the *same* `market:series` / `market:snapshot`
contract into local Redis.

Writes:
    db3: simulation reader (SIM_QUOTE_REDIS_* points here)
    db2: risk-trigger scanner (already reads local market:snapshot)
"""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import re
import signal
import sys
import time
import urllib.parse
import urllib.request
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from zoneinfo import ZoneInfo

import redis.asyncio as aioredis

from backend.services.simulation.services.redis_series_quote import (
    series_key_for,
    snapshot_key_for,
)
from backend.shared.stock_utils import StockCodeUtil

logger = logging.getLogger("quote_bridge")
TZ = ZoneInfo("Asia/Shanghai")
_TENCENT_URL = "http://qt.gtimg.cn/q="
_TENCENT_HEADERS = {
    "Referer": "http://finance.sina.com.cn",
    "User-Agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7)",
}
_A_SHARE_RE = re.compile(r"^\d{6}\.(SH|SZ|BJ)$")


@dataclass
class Quote:
    symbol: str
    price: float
    timestamp: int
    source: str
    open: float | None = None
    high: float | None = None
    low: float | None = None
    volume: float | None = None
    amount: float | None = None
    pre_close: float | None = None
    name: str | None = None

    def series_member(self) -> str:
        payload = {
            "price": self.price,
            "open": self.open,
            "high": self.high,
            "low": self.low,
            "volume": self.volume,
            "amount": self.amount,
            "timestamp": self.timestamp,
            "source": self.source,
            "name": self.name,
            "pre_close": self.pre_close,
        }
        return json.dumps(payload, ensure_ascii=False, separators=(",", ":"))

    def snapshot_hash(self) -> dict[str, str]:
        return {
            "Now": _s(self.price),
            "Open": _s(self.open),
            "High": _s(self.high),
            "Low": _s(self.low),
            "Volume": _s(self.volume),
            "Amount": _s(self.amount),
            "PreClose": _s(self.pre_close),
            "timestamp": str(self.timestamp),
            "source": self.source,
            "name": self.name or "",
        }


def _s(value: Any) -> str:
    return "" if value is None else str(value)


def _f(value: Any) -> float | None:
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    return out if out == out else None


def _exchange_prefix(symbol: str) -> str | None:
    normalized = StockCodeUtil.normalize(symbol)
    if not _A_SHARE_RE.match(normalized):
        return None
    return normalized[-2:].lower()


def _to_futu(symbol: str) -> str | None:
    normalized = StockCodeUtil.normalize(symbol)
    if not _A_SHARE_RE.match(normalized):
        return None
    code, exchange = normalized.split(".")
    return f"{exchange}.{code}"


class ProviderUnavailable(RuntimeError):
    pass


class TencentProvider:
    name = "tencent"

    def fetch(self, symbols: list[str]) -> dict[str, Quote]:
        by_prefix: dict[str, list[str]] = {}
        for symbol in symbols:
            prefix = _exchange_prefix(symbol)
            if prefix:
                by_prefix.setdefault(prefix, []).append(StockCodeUtil.normalize(symbol))
        quotes: dict[str, Quote] = {}
        for prefix, batch in by_prefix.items():
            for start in range(0, len(batch), 60):
                quotes.update(self._fetch_batch(prefix, batch[start : start + 60]))
        return quotes

    def _fetch_batch(self, prefix: str, symbols: list[str]) -> dict[str, Quote]:
        query = ",".join(f"{prefix}{symbol.split('.')[0]}" for symbol in symbols)
        req = urllib.request.Request(_TENCENT_URL + urllib.parse.quote(query), headers=_TENCENT_HEADERS)
        with urllib.request.urlopen(req, timeout=8) as resp:
            body = resp.read().decode("gbk", "ignore")
        out: dict[str, Quote] = {}
        for line in body.splitlines():
            line = line.strip()
            if not line.startswith("v_") or '="' not in line:
                continue
            head, raw = line.split('="', 1)
            fields = raw.rstrip('";').split("~")
            if len(fields) < 49:
                continue
            symbol = StockCodeUtil.normalize(fields[2])
            price = _f(fields[3])
            if not symbol or price is None or price <= 0:
                continue
            ts = _parse_tencent_time(fields[30])
            amount = _f(fields[57]) if len(fields) > 57 and fields[57] else _f(fields[37])
            out[symbol] = Quote(
                symbol=symbol,
                price=price,
                timestamp=ts,
                source=self.name,
                open=_f(fields[5]),
                high=_f(fields[33]),
                low=_f(fields[34]),
                volume=(_f(fields[6]) or 0.0) * 100.0,
                amount=amount,
                pre_close=_f(fields[4]),
                name=fields[1] or None,
            )
        return out


class FutuProvider:
    name = "futu"

    def __init__(self, host: str, port: int) -> None:
        self.host = host
        self.port = port
        self._ctx: Any | None = None
        self._disabled_until = 0.0

    def _context(self) -> Any:
        if self._ctx is not None:
            return self._ctx
        try:
            from futu import OpenQuoteContext
        except Exception as exc:  # noqa: BLE001
            raise ProviderUnavailable(f"futu import failed: {exc}") from exc
        self._ctx = OpenQuoteContext(host=self.host, port=self.port)
        return self._ctx

    def close(self) -> None:
        if self._ctx is not None:
            try:
                self._ctx.close()
            except Exception:
                pass
            self._ctx = None

    def fetch(self, symbols: list[str]) -> dict[str, Quote]:
        if time.time() < self._disabled_until:
            raise ProviderUnavailable("futu temporarily disabled after permission error")
        futu_symbols = [_to_futu(symbol) for symbol in symbols]
        futu_symbols = [item for item in futu_symbols if item]
        if not futu_symbols:
            return {}
        try:
            from futu import RET_OK
        except Exception as exc:  # noqa: BLE001
            raise ProviderUnavailable(f"futu import failed: {exc}") from exc
        ret, data = self._context().get_market_snapshot(futu_symbols)
        if ret != RET_OK:
            message = str(data)
            if "权限" in message or "订阅" in message or "permission" in message.lower():
                self._disabled_until = time.time() + 600
            raise ProviderUnavailable(f"futu snapshot failed: {message[:200]}")
        out: dict[str, Quote] = {}
        for _, row in data.iterrows():
            code = str(row.get("code") or "")
            if "." not in code:
                continue
            exchange, raw = code.split(".", 1)
            symbol = StockCodeUtil.normalize(f"{raw}.{exchange}")
            price = _f(row.get("last_price"))
            if not symbol or price is None or price <= 0:
                continue
            ts = _parse_futu_time(row.get("update_time"))
            turnover = _f(row.get("turnover"))
            out[symbol] = Quote(
                symbol=symbol,
                price=price,
                timestamp=ts,
                source=self.name,
                open=_f(row.get("open_price")),
                high=_f(row.get("high_price")),
                low=_f(row.get("low_price")),
                volume=_f(row.get("volume")),
                amount=turnover / 10000.0 if turnover is not None else None,
                pre_close=_f(row.get("prev_close_price")) or _f(row.get("pre_close_price")),
                name=str(row.get("name") or "") or None,
            )
        return out


def _parse_tencent_time(raw: str | None) -> int:
    try:
        return int(datetime.strptime(str(raw), "%Y%m%d%H%M%S").replace(tzinfo=TZ).timestamp())
    except (TypeError, ValueError):
        return int(time.time())


def _parse_futu_time(raw: Any) -> int:
    if raw is None:
        return int(time.time())
    if isinstance(raw, datetime):
        dt = raw if raw.tzinfo else raw.replace(tzinfo=TZ)
        return int(dt.timestamp())
    text = str(raw).strip().replace("T", " ")
    for fmt in ("%Y-%m-%d %H:%M:%S.%f", "%Y-%m-%d %H:%M:%S", "%Y%m%d%H%M%S"):
        try:
            return int(datetime.strptime(text, fmt).replace(tzinfo=TZ).timestamp())
        except ValueError:
            continue
    return int(time.time())


class QuoteBridge:
    def __init__(
        self,
        *,
        redis_host: str,
        redis_port: int,
        redis_password: str | None,
        quote_db: int,
        risk_db: int,
        signal_top_n: int,
        providers: list[str],
        futu_host: str,
        futu_port: int,
    ) -> None:
        self.quote_db = quote_db
        self.risk_db = risk_db
        self.signal_top_n = max(1, signal_top_n)
        self.provider_order = providers
        self._quote_redis = aioredis.Redis(
            host=redis_host,
            port=redis_port,
            password=redis_password,
            db=quote_db,
            decode_responses=True,
            socket_connect_timeout=3,
            socket_timeout=5,
        )
        self._risk_redis = (
            self._quote_redis
            if risk_db == quote_db
            else aioredis.Redis(
                host=redis_host,
                port=redis_port,
                password=redis_password,
                db=risk_db,
                decode_responses=True,
                socket_connect_timeout=3,
                socket_timeout=5,
            )
        )
        self._tencent = TencentProvider()
        self._futu = FutuProvider(futu_host, futu_port)
        self._pg: Any | None = None
        self._last_symbols: list[str] = []
        self._last_status: dict[str, Any] = {}

    async def close(self) -> None:
        self._futu.close()
        if self._pg is not None:
            await self._pg.close()
        if self._risk_redis is not self._quote_redis:
            await self._risk_redis.aclose()
        await self._quote_redis.aclose()

    async def _pg_pool(self) -> Any | None:
        if self._pg is not None:
            return self._pg
        try:
            import asyncpg
        except Exception as exc:  # noqa: BLE001
            logger.warning("asyncpg unavailable; signal symbols disabled: %s", exc)
            return None
        try:
            self._pg = await asyncpg.create_pool(
                host=os.getenv("DB_HOST", "db"),
                port=int(os.getenv("DB_PORT", "5432")),
                user=os.getenv("DB_USER", "quantmind"),
                password=os.getenv("DB_PASSWORD", "quantmind"),
                database=os.getenv("DB_NAME", "quantmind"),
                min_size=1,
                max_size=2,
                timeout=5,
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning("PG pool unavailable; signal symbols disabled: %s", exc)
        return self._pg

    async def _symbols_from_accounts(self) -> list[str]:
        symbols: list[str] = []
        try:
            keys = [key async for key in self._risk_redis.scan_iter("simulation:account:*")]
            for key in keys:
                raw = await self._risk_redis.get(key)
                if not raw:
                    continue
                data = json.loads(raw)
                positions = data.get("positions") or {}
                if not isinstance(positions, dict):
                    continue
                for symbol, position in positions.items():
                    if isinstance(position, dict):
                        side = str(position.get("side") or "long").lower()
                        if side not in {"long", "short"}:
                            continue
                    symbols.append(str(symbol))
        except Exception as exc:  # noqa: BLE001
            logger.warning("account symbol discovery failed: %s", exc)
        return symbols

    async def _symbols_from_signals(self) -> list[str]:
        pool = await self._pg_pool()
        if pool is None:
            return []
        try:
            async with pool.acquire() as conn:
                run_id = await conn.fetchval(
                    """
                    SELECT s.run_id
                    FROM engine_signal_scores s
                    JOIN qm_user_models m
                      ON m.tenant_id = s.tenant_id
                     AND m.user_id = s.user_id
                     AND m.is_default = TRUE
                     AND m.status IN ('ready', 'active')
                    WHERE s.trade_date <= CURRENT_DATE
                    GROUP BY s.run_id, s.trade_date
                    ORDER BY s.trade_date DESC, MAX(s.created_at) DESC
                    LIMIT 1
                    """
                )
                if not run_id:
                    run_id = await conn.fetchval(
                        """
                        SELECT run_id FROM engine_signal_scores
                        WHERE trade_date <= CURRENT_DATE
                        GROUP BY run_id, trade_date
                        ORDER BY trade_date DESC, MAX(created_at) DESC
                        LIMIT 1
                        """
                    )
                if not run_id:
                    return []
                rows = await conn.fetch(
                    """
                    SELECT symbol FROM engine_signal_scores
                    WHERE run_id = $1
                    ORDER BY COALESCE(fusion_score, light_score, tft_score) DESC NULLS LAST,
                             score_rank ASC NULLS LAST
                    LIMIT $2
                    """,
                    str(run_id),
                    self.signal_top_n,
                )
                return [str(row["symbol"]) for row in rows]
        except Exception as exc:  # noqa: BLE001
            logger.warning("signal symbol discovery failed: %s", exc)
            return []

    async def discover_symbols(self) -> list[str]:
        symbols = await self._symbols_from_accounts()
        symbols.extend(await self._symbols_from_signals())
        symbols.extend(
            item.strip()
            for item in (os.getenv("QUOTE_BRIDGE_SYMBOLS") or "").split(",")
            if item.strip()
        )
        symbols.extend(self._last_symbols)
        normalized: list[str] = []
        for symbol in symbols:
            item = StockCodeUtil.normalize(symbol)
            if _A_SHARE_RE.match(item) and item not in normalized:
                normalized.append(item)
        self._last_symbols = normalized
        return normalized

    async def _fetch(self, symbols: list[str]) -> tuple[dict[str, Quote], list[str]]:
        errors: list[str] = []
        providers = {
            "futu": self._futu,
            "tencent": self._tencent,
        }
        for name in self.provider_order:
            provider = providers.get(name)
            if provider is None:
                continue
            try:
                quotes = await asyncio.wait_for(
                    asyncio.to_thread(provider.fetch, symbols), timeout=12
                )
                if quotes:
                    return quotes, errors
                errors.append(f"{name}: empty")
            except Exception as exc:  # noqa: BLE001
                message = str(exc)
                if "temporarily disabled" not in message:
                    errors.append(f"{name}: {message[:160]}")
                    logger.warning("quote provider %s failed: %s", name, exc)
        return {}, errors

    async def _write_quotes(self, quotes: dict[str, Quote]) -> None:
        if not quotes:
            return
        for client in (self._quote_redis, self._risk_redis):
            pipe = client.pipeline(transaction=False)
            for quote in quotes.values():
                key = series_key_for(quote.symbol)
                snapshot_key = snapshot_key_for(quote.symbol)
                if not key or not snapshot_key:
                    continue
                member = quote.series_member()
                pipe.zadd(key, {member: quote.timestamp})
                pipe.zremrangebyrank(key, 0, -601)
                pipe.expire(key, 86400)
                pipe.hset(snapshot_key, mapping=quote.snapshot_hash())
                pipe.expire(snapshot_key, 86400)
            await pipe.execute()

    async def run_once(self) -> dict[str, Any]:
        symbols = await self.discover_symbols()
        started = time.time()
        quotes: dict[str, Quote] = {}
        errors: list[str] = []
        if symbols:
            quotes, errors = await self._fetch(symbols)
            await self._write_quotes(quotes)
        status = {
            "updated_at": datetime.now(TZ).isoformat(),
            "elapsed_ms": int((time.time() - started) * 1000),
            "symbols": len(symbols),
            "quotes": len(quotes),
            "providers": self.provider_order,
            "errors": errors[:5],
            "sample": next(iter(quotes.values())).__dict__ if quotes else None,
        }
        self._last_status = status
        try:
            await self._quote_redis.set(
                "simulation:quote_bridge:status",
                json.dumps(status, ensure_ascii=False, default=str),
                ex=3600,
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning("write bridge status failed: %s", exc)
        return status


async def _run(args: argparse.Namespace) -> int:
    logging.basicConfig(
        level=getattr(logging, (os.getenv("LOG_LEVEL") or "INFO").upper(), logging.INFO),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    bridge = QuoteBridge(
        redis_host=os.getenv("QUOTE_BRIDGE_REDIS_HOST") or os.getenv("REDIS_HOST", "redis"),
        redis_port=int(os.getenv("QUOTE_BRIDGE_REDIS_PORT") or os.getenv("REDIS_PORT", "6379")),
        redis_password=os.getenv("QUOTE_BRIDGE_REDIS_PASSWORD")
        if "QUOTE_BRIDGE_REDIS_PASSWORD" in os.environ
        else (os.getenv("REDIS_PASSWORD") or None),
        quote_db=int(os.getenv("QUOTE_BRIDGE_REDIS_DB", "3")),
        risk_db=int(os.getenv("QUOTE_BRIDGE_RISK_DB", "2")),
        signal_top_n=int(os.getenv("QUOTE_BRIDGE_SIGNAL_TOP_N", "200")),
        providers=[
            item.strip()
            for item in (args.providers or os.getenv("QUOTE_BRIDGE_PROVIDERS", "futu,tencent")).split(",")
            if item.strip()
        ],
        futu_host=os.getenv("FUTU_HOST", "host.docker.internal"),
        futu_port=int(os.getenv("FUTU_PORT", "11111")),
    )
    if args.symbols:
        os.environ["QUOTE_BRIDGE_SYMBOLS"] = args.symbols
    try:
        if args.once:
            status = await bridge.run_once()
            print(json.dumps(status, ensure_ascii=False, default=str, indent=2))
            return 0
        stop = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            try:
                loop.add_signal_handler(sig, stop.set)
            except NotImplementedError:
                pass
        interval = max(1, int(os.getenv("QUOTE_BRIDGE_INTERVAL_SEC", "5")))
        logger.info("quote bridge started interval=%ss providers=%s", interval, bridge.provider_order)
        while not stop.is_set():
            try:
                status = await bridge.run_once()
                if status["errors"]:
                    logger.warning("quote bridge cycle: %s", status["errors"])
                elif status["quotes"]:
                    logger.info(
                        "quote bridge cycle symbols=%s quotes=%s elapsed_ms=%s",
                        status["symbols"],
                        status["quotes"],
                        status["elapsed_ms"],
                    )
            except Exception:
                logger.exception("quote bridge cycle failed")
            try:
                await asyncio.wait_for(stop.wait(), timeout=interval)
            except asyncio.TimeoutError:
                continue
        return 0
    finally:
        await bridge.close()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--once", action="store_true", help="run one cycle and print status")
    parser.add_argument("--loop", action="store_true", help="run forever (default when no --once)")
    parser.add_argument("--symbols", help="extra comma-separated symbols")
    parser.add_argument("--providers", help="comma-separated provider order, default futu,tencent")
    args = parser.parse_args()
    return asyncio.run(_run(args))


if __name__ == "__main__":
    raise SystemExit(main())
