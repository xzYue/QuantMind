#!/usr/bin/env python3
"""Backfill QuantDB `daily_unadjusted` partitions from Tushare Pro.

ModelScope publishes QuantDB daily batches on a weekly-ish cadence.  The
simulation/EOD path needs *every* CN trading day, so this script fills the
gap with Tushare `daily` + `suspend_d` and, optionally, upserts the same
rows into PG `stock_daily_latest`.

Contract written to `{root}/dt=YYYYMMDD/data.parquet` (root is the
`daily_unadjusted` dataset directory):
    symbol, time, open, high, low, close, volume, amount
    - symbol: suffix form (600036.SH)
    - time: naive midnight Asia/Shanghai
    - volume: shares (Tushare vol is in lots -> *100)
    - amount: CNY 10k (Tushare amount is in CNY 1k -> /10)

Suspended stocks that appear only in `suspend_d` are carried at the previous
trading day's close with volume=amount=0, so EOD valuation does not lose them.

Usage (inside the quantmind container):
    TUSHARE_TOKEN=... python3 backend/scripts/tushare_daily_backfill.py \
        --start 20261116 --end 20261117 --force --refresh-pg
"""
from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import sys
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pandas as pd

TZ = ZoneInfo("Asia/Shanghai")
API_URL = "http://api.tushare.pro"
PARQUET_COLUMNS = ["symbol", "time", "open", "high", "low", "close", "volume", "amount"]


class TushareError(RuntimeError):
    """A non-retryable Tushare response."""


@dataclass
class TushareClient:
    token: str
    timeout: float = 30.0
    retries: int = 4
    min_interval_sec: float = 0.18

    _last_call: float = 0.0
    calls: int = 0

    def _post(self, api_name: str, params: dict[str, Any], fields: str = "") -> list[dict[str, Any]]:
        payload = json.dumps(
            {"api_name": api_name, "token": self.token, "params": params, "fields": fields},
            ensure_ascii=False,
        ).encode("utf-8")
        headers = {"Content-Type": "application/json", "User-Agent": "QuantMind-Tushare-Backfill/1.0"}
        last_exc: Exception | None = None
        for attempt in range(self.retries):
            wait = self.min_interval_sec - (time.monotonic() - self._last_call)
            if wait > 0:
                time.sleep(wait)
            self._last_call = time.monotonic()
            self.calls += 1
            try:
                req = urllib.request.Request(API_URL, data=payload, headers=headers)
                with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                    body = json.loads(resp.read().decode("utf-8"))
                if body.get("code") != 0:
                    msg = str(body.get("msg") or "")
                    if body.get("code") in {40203, 40204} or "每分钟" in msg or "频率" in msg:
                        time.sleep(2.0 + attempt * 2.0)
                        continue
                    raise TushareError(f"{api_name} failed: code={body.get('code')} msg={msg}")
                data = body.get("data") or {}
                names = data.get("fields") or []
                items = data.get("items") or []
                return [dict(zip(names, item)) for item in items]
            except (urllib.error.URLError, TimeoutError, ConnectionError, json.JSONDecodeError) as exc:
                last_exc = exc
                time.sleep(1.0 + attempt * 1.5)
        raise TushareError(f"{api_name} network failure: {last_exc}")

    def trade_calendar(self, start: str, end: str) -> list[str]:
        rows = self._post(
            "trade_cal",
            {"exchange": "SSE", "start_date": start, "end_date": end, "is_open": "1"},
            "cal_date,is_open",
        )
        out = sorted(str(row["cal_date"]) for row in rows if str(row.get("is_open")) == "1")
        return out

    def daily(self, trade_date: str) -> dict[str, dict[str, Any]]:
        rows = self._post(
            "daily",
            {"trade_date": trade_date},
            "ts_code,trade_date,open,high,low,close,pre_close,change,pct_chg,vol,amount",
        )
        return {str(row["ts_code"]).upper(): row for row in rows}

    def suspend_d(self, trade_date: str) -> set[str]:
        rows = self._post(
            "suspend_d",
            {"trade_date": trade_date},
            "ts_code,trade_date,suspend_timing,suspend_type",
        )
        return {str(row["ts_code"]).upper() for row in rows}

    def daily_basic(self, trade_date: str) -> dict[str, dict[str, Any]]:
        try:
            rows = self._post(
                "daily_basic",
                {"trade_date": trade_date},
                "ts_code,trade_date,turnover_rate,pe_ttm,pb,total_mv,circ_mv",
            )
        except TushareError:
            return {}
        return {str(row["ts_code"]).upper(): row for row in rows}

    def stock_basic(self) -> dict[str, dict[str, Any]]:
        rows = self._post(
            "stock_basic",
            {"exchange": "", "list_status": "L"},
            "ts_code,symbol,name,area,industry,market,list_date,list_status",
        )
        return {str(row["ts_code"]).upper(): row for row in rows}


def _f(value: Any) -> float | None:
    try:
        out = float(value)
    except (TypeError, ValueError):
        return None
    return out if out == out else None


def _date_from_dt(value: str) -> date:
    return datetime.strptime(value, "%Y%m%d").date()


def _latest_partition_before(root: Path, trade_date: str) -> Path | None:
    candidates: list[tuple[str, Path]] = []
    for child in root.glob("dt=????????"):
        raw = child.name.removeprefix("dt=")
        if len(raw) == 8 and raw.isdigit() and raw < trade_date:
            candidates.append((raw, child / "data.parquet"))
    candidates.sort(key=lambda item: item[0])
    for _, path in reversed(candidates):
        if path.is_file():
            return path
    return None


def _read_prev_close(path: Path | None) -> dict[str, float]:
    if path is None:
        return {}
    df = pd.read_parquet(path, columns=["symbol", "close"])
    out: dict[str, float] = {}
    for symbol, close in zip(df["symbol"], df["close"]):
        value = _f(close)
        if value is not None and value > 0:
            out[str(symbol).upper()] = value
    return out


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as handle:
        for chunk in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


@dataclass
class DateResult:
    trade_date: str
    status: str
    path: str | None = None
    sha256: str | None = None
    rows: int = 0
    daily_rows: int = 0
    suspended_filled: int = 0
    missing_prev_close: int = 0
    pg_rows: int = 0
    error: str | None = None


class DailyBackfill:
    def __init__(
        self,
        *,
        client: TushareClient,
        root: Path,
        audit_dir: Path,
        refresh_pg: bool,
        force: bool,
        dry_run: bool,
        min_rows: int,
    ) -> None:
        self.client = client
        self.root = root
        self.audit_dir = audit_dir
        self.refresh_pg = refresh_pg
        self.force = force
        self.dry_run = dry_run
        self.min_rows = min_rows
        self.basic = client.stock_basic()
        self.audit_dir.mkdir(parents=True, exist_ok=True)

    def _build(self, trade_date: str) -> tuple[pd.DataFrame, list[tuple[Any, ...]], DateResult]:
        daily = self.client.daily(trade_date)
        suspended = self.client.suspend_d(trade_date)
        basic = self.client.daily_basic(trade_date)
        prev_path = _latest_partition_before(self.root, trade_date)
        prev_close = _read_prev_close(prev_path)

        codes = sorted(set(daily) | suspended)
        rows: list[dict[str, Any]] = []
        pg_rows: list[tuple[Any, ...]] = []
        suspended_filled = 0
        missing_prev_close = 0
        daily_rows = 0

        for code in codes:
            raw = daily.get(code) or {}
            close = _f(raw.get("close"))
            if close is None or close <= 0:
                close = prev_close.get(code)
                if close is None:
                    missing_prev_close += 1
                    continue
                open_px = high = low = close
                volume = 0.0
                amount = 0.0
                pct_chg = 0.0
                suspended_filled += 1
            else:
                open_px = _f(raw.get("open"))
                high = _f(raw.get("high"))
                low = _f(raw.get("low"))
                volume = (_f(raw.get("vol")) or 0.0) * 100.0
                amount = (_f(raw.get("amount")) or 0.0) / 10.0
                pct_chg = _f(raw.get("pct_chg"))
                daily_rows += 1
                if open_px is None or high is None or low is None:
                    open_px = open_px or close
                    high = high or close
                    low = low or close

            basic_row = self.basic.get(code) or {}
            name = str(basic_row.get("name") or code.split(".")[0])
            industry = str(basic_row.get("industry") or "") or None
            is_st = 1 if "ST" in name.upper() else 0
            b = basic.get(code) or {}
            total_mv = _f(b.get("total_mv"))
            circ_mv = _f(b.get("circ_mv"))
            pe_ttm = _f(b.get("pe_ttm"))
            pb = _f(b.get("pb"))
            turnover_rate = _f(b.get("turnover_rate"))

            rows.append(
                {
                    "symbol": code,
                    "time": pd.Timestamp(trade_date),
                    "open": float(open_px),
                    "high": float(high),
                    "low": float(low),
                    "close": float(close),
                    "volume": float(volume),
                    "amount": float(amount),
                }
            )
            pg_rows.append(
                (
                    _date_from_dt(trade_date),
                    code,
                    float(open_px),
                    float(high),
                    float(low),
                    float(close),
                    float(volume),
                    float(amount),
                    pct_chg,
                    name,
                    is_st,
                    pe_ttm,
                    pb,
                    turnover_rate,
                    total_mv * 10000.0 if total_mv is not None else None,
                    circ_mv * 10000.0 if circ_mv is not None else None,
                    industry,
                    1.0,
                )
            )

        if len(rows) < self.min_rows:
            raise RuntimeError(
                f"{trade_date}: only {len(rows)} rows (min_rows={self.min_rows}); "
                "Tushare may not have finalized this trading day"
            )
        df = pd.DataFrame(rows, columns=PARQUET_COLUMNS)
        if df["symbol"].duplicated().any():
            raise RuntimeError(f"{trade_date}: duplicate symbols in Tushare response")
        df = df.sort_values("symbol").reset_index(drop=True)
        status = DateResult(
            trade_date=trade_date,
            status="built",
            rows=len(df),
            daily_rows=daily_rows,
            suspended_filled=suspended_filled,
            missing_prev_close=missing_prev_close,
        )
        return df, pg_rows, status

    def _write(self, trade_date: str, df: pd.DataFrame) -> tuple[Path, str]:
        target_dir = self.root / f"dt={trade_date}"
        target_dir.mkdir(parents=True, exist_ok=True)
        target = target_dir / "data.parquet"
        tmp = target_dir / "data.parquet.tmp"
        df.to_parquet(tmp, index=False, compression="snappy")
        os.replace(tmp, target)
        return target, _sha256(target)

    async def _upsert_pg(self, rows: list[tuple[Any, ...]]) -> int:
        import asyncpg

        host = os.getenv("DB_HOST", "db")
        port = int(os.getenv("DB_PORT", "5432"))
        user = os.getenv("DB_USER", "quantmind")
        password = os.getenv("DB_PASSWORD", "quantmind")
        database = os.getenv("DB_NAME", "quantmind")
        conn = await asyncpg.connect(
            host=host, port=port, user=user, password=password, database=database
        )
        sql = """
            INSERT INTO stock_daily_latest (
                trade_date, symbol, open, high, low, close, volume, amount,
                pct_change, stock_name, is_st, pe_ttm, pb, turnover_rate,
                total_mv, float_mv, industry, adj_factor
            ) VALUES (
                $1, $2, $3, $4, $5, $6, $7, $8,
                $9, $10, $11, $12, $13, $14, $15, $16, $17, $18
            )
            ON CONFLICT (trade_date, symbol) DO UPDATE SET
                open = EXCLUDED.open,
                high = EXCLUDED.high,
                low = EXCLUDED.low,
                close = EXCLUDED.close,
                volume = EXCLUDED.volume,
                amount = EXCLUDED.amount,
                pct_change = EXCLUDED.pct_change,
                stock_name = EXCLUDED.stock_name,
                is_st = EXCLUDED.is_st,
                pe_ttm = EXCLUDED.pe_ttm,
                pb = EXCLUDED.pb,
                turnover_rate = EXCLUDED.turnover_rate,
                total_mv = EXCLUDED.total_mv,
                float_mv = EXCLUDED.float_mv,
                industry = EXCLUDED.industry,
                adj_factor = EXCLUDED.adj_factor
        """
        try:
            async with conn.transaction():
                await conn.executemany(sql, rows)
        finally:
            await conn.close()
        return len(rows)

    async def run(self, trade_dates: list[str]) -> list[DateResult]:
        results: list[DateResult] = []
        for trade_date in trade_dates:
            target = self.root / f"dt={trade_date}" / "data.parquet"
            if target.is_file() and not self.force:
                result = DateResult(trade_date=trade_date, status="skipped_exists", path=str(target))
                results.append(result)
                print(f"[skip] {trade_date} exists: {target}")
                continue
            started = datetime.now(TZ).isoformat()
            try:
                df, pg_rows, result = self._build(trade_date)
                result.status = "dry_run" if self.dry_run else "written"
                if not self.dry_run:
                    path, sha = self._write(trade_date, df)
                    result.path = str(path)
                    result.sha256 = sha
                    if self.refresh_pg:
                        result.pg_rows = await self._upsert_pg(pg_rows)
                results.append(result)
                print(
                    f"[ok] {trade_date} rows={result.rows} daily={result.daily_rows} "
                    f"suspended={result.suspended_filled} pg={result.pg_rows}"
                )
            except Exception as exc:  # noqa: BLE001
                result = DateResult(trade_date=trade_date, status="failed", error=str(exc))
                results.append(result)
                print(f"[fail] {trade_date}: {exc}", file=sys.stderr)
            finally:
                _ = started
        self._write_manifest(results)
        return results

    def _write_manifest(self, results: list[DateResult]) -> None:
        manifest = {
            "generated_at": datetime.now(TZ).isoformat(),
            "source": "tushare.pro daily + suspend_d + daily_basic",
            "root": str(self.root),
            "refresh_pg": self.refresh_pg,
            "force": self.force,
            "dry_run": self.dry_run,
            "min_rows": self.min_rows,
            "api_calls": self.client.calls,
            "token_fingerprint": hashlib.sha256(self.client.token.encode()).hexdigest()[:12],
            "dates": [result.__dict__ for result in results],
        }
        target = self.audit_dir / "manifest.json"
        target.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")
        sums = self.audit_dir / "SHA256SUMS"
        lines = []
        for result in results:
            if result.path and result.sha256:
                lines.append(f"{result.sha256}  {result.path}")
        sums.write_text("\n".join(lines) + ("\n" if lines else ""), encoding="utf-8")
        print(f"[audit] {target}")


def _default_dates(root: Path, now: datetime) -> tuple[str, str]:
    latest: str | None = None
    for child in root.glob("dt=????????"):
        raw = child.name.removeprefix("dt=")
        if len(raw) == 8 and raw.isdigit() and (latest is None or raw > latest):
            latest = raw
    start = (
        (datetime.strptime(latest, "%Y%m%d").date() + timedelta(days=1)).strftime("%Y%m%d")
        if latest
        else (now.date() - timedelta(days=7)).strftime("%Y%m%d")
    )
    # Tushare daily is final after the 15:00 close; leave a small buffer.
    end_date = now.date() if now.time() >= datetime.strptime("15:10", "%H:%M").time() else now.date() - timedelta(days=1)
    return start, end_date.strftime("%Y%m%d")


async def _main_async(args: argparse.Namespace) -> int:
    token = (args.token or os.getenv("TUSHARE_TOKEN") or "").strip()
    if not token:
        print("missing TUSHARE_TOKEN (or --token)", file=sys.stderr)
        return 2
    root = Path(args.root)
    audit_dir = Path(args.audit_dir)
    client = TushareClient(token=token)
    if args.start and args.end:
        start, end = args.start, args.end
    elif args.start and not args.end:
        start = end = args.start
    else:
        start, end = _default_dates(root, datetime.now(TZ))
    trade_dates = client.trade_calendar(start, end)
    if not trade_dates:
        print(f"no open trading days between {start} and {end}")
        return 0
    print(f"backfill dates: {trade_dates}")
    backfill = DailyBackfill(
        client=client,
        root=root,
        audit_dir=audit_dir,
        refresh_pg=args.refresh_pg,
        force=args.force,
        dry_run=args.dry_run,
        min_rows=args.min_rows,
    )
    results = await backfill.run(trade_dates)
    failed = [item for item in results if item.status == "failed"]
    print(json.dumps({"dates": [item.__dict__ for item in results]}, ensure_ascii=False, indent=2))
    return 1 if failed else 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", help="YYYYMMDD; default latest local partition + 1")
    parser.add_argument("--end", help="YYYYMMDD; default today (after 15:10) or yesterday")
    parser.add_argument(
        "--root",
        default=os.getenv("QM_QUANTDB_DATA_DIR", "/data/quantdb")
        + "/1_kline_data/daily_unadjusted",
        help="daily_unadjusted dataset directory (contains dt=YYYYMMDD/data.parquet)",
    )
    parser.add_argument("--audit-dir", default="/tmp/tushare_backfill_audit")
    parser.add_argument("--refresh-pg", action="store_true", help="UPSERT stock_daily_latest")
    parser.add_argument("--force", action="store_true", help="overwrite existing partitions")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--min-rows", type=int, default=1000)
    parser.add_argument("--token", help="Tushare token; prefer TUSHARE_TOKEN env")
    args = parser.parse_args()
    return asyncio.run(_main_async(args))


if __name__ == "__main__":
    raise SystemExit(main())
