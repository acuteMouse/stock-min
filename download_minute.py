#!/usr/bin/env python
"""
zzshare 历史 1 分钟线下载器 —— 输出格式与 TSP 完全一致
=========================================================

用法
----
    # 看支持的市场
    python download_minute.py --list-markets

    # 下载沪市主板 2026 年全年 1 分钟线
    python download_minute.py --market sh --start 20260101 --end 20261231

    # 下载指定股票
    python download_minute.py --codes 600519.SH,000001.SZ --start 20260101 --end 20260131

    # 先看计划，不发请求
    python download_minute.py --market all --start 20260101 --end 20260131 --dry-run

输出
----
    <out>/kline_minute/date=2026-12-03/part.parquet

列与类型（与 D:\\TSP\\data\\kline_minute 完全一致）
    symbol    large_string     证券代码，如 000001.SZ
    datetime  timestamp[us]    分钟 K 线结束时刻，如 2026-12-03 09:31:00
    open      double           开（不复权）
    high      double           高
    low       double           低
    close     double           收
    volume    double           成交量（手）
    amount    double           成交额（元）

    行序：按 symbol, datetime 升序；ZSTD 压缩。

单位换算（zzshare -> TSP）
    zzshare 的 `vol` 单位是「股」，TSP 的 `volume` 单位是「手」 => volume = vol / 100
    zzshare 的 `amount` 单位是「元」，与 TSP 一致 => 原样
    价格未复权，与 TSP 一致 => 原样

效率
----
接口单次最多返回 1000 根 K 线，本程序用 `trade_time` 作游标向历史翻页，
一次请求可跨多个交易日（1min 约 4 个交易日/请求），比逐日请求快约 4 倍。

断点续传
--------
某日的 part.parquet 存在即视为该日已完成，重跑自动跳过。
想重下用 --overwrite。

限速
----
未配置 Token 时接口限 30 次/分钟。Token 可在
https://quant.zizizaizai.com/me/profile 免费获取，
用 --token 传入，或设置环境变量 ZZSHARE_TOKEN，或写进 config.json。
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import sys
import threading
import time
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent

# --------------------------------------------------------------------------
# TSP 输出格式定义
# --------------------------------------------------------------------------

DATASET_DIRNAME = "kline_minute"
OUTPUT_COLUMNS = [
    "symbol",
    "datetime",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "amount",
]
NUMERIC_COLUMNS = ["open", "high", "low", "close", "volume", "amount"]

# zzshare 成交量单位是股，TSP 是手
SHARES_PER_LOT = 100.0

# 一分钟线的标准时间网格（沪/深/北/科创/创业 全部一致）
# 09:31-11:30 与 13:01-15:00，共 240 个时刻，代表每根 K 线**结束**时刻
BARS_PER_DAY = 240


def standard_grid() -> list[str]:
    """返回标准网格的 240 个 HHMM 字符串。"""
    slots: list[str] = []
    for hour, start_min, end_min in (
        (9, 31, 60),
        (10, 0, 60),
        (11, 0, 31),
        (13, 1, 60),
        (14, 0, 60),
        (15, 0, 1),
    ):
        slots.extend(f"{hour:02d}{minute:02d}" for minute in range(start_min, end_min))
    return slots


DAY_GRID: list[str] = standard_grid()
GRID_INDEX: dict[str, int] = {slot: idx for idx, slot in enumerate(DAY_GRID)}

# 位图三态
COV_UNKNOWN = 0  # 还没查过
COV_PRESENT = 1  # 该时刻的 K 线已入库
COV_ABSENT = 2  # 已向服务端确认不存在（停牌等），不再重试


# --------------------------------------------------------------------------
# 市场定义（zzshare stock_basic 的 exchange 取值）
# --------------------------------------------------------------------------

MARKET_ALIASES: dict[str, str] = {
    "sh": "SSE",
    "sse": "SSE",
    "ss": "SSE",
    "沪市": "SSE",
    "沪主板": "SSE",
    "sz": "SZSE",
    "szse": "SZSE",
    "深市": "SZSE",
    "深主板": "SZSE",
    "gem": "GEM",
    "cyb": "GEM",
    "创业板": "GEM",
    "star": "KSH",
    "ksh": "KSH",
    "kcb": "KSH",
    "科创板": "KSH",
    "bj": "BSE",
    "bse": "BSE",
    "北交所": "BSE",
    "all": "ALL",
    "全部": "ALL",
    "全市场": "ALL",
}

MARKET_NAMES = ["SSE", "SZSE", "GEM", "KSH", "BSE", "ALL"]

MARKET_DESC = {
    "SSE": "上交所主板",
    "SZSE": "深交所主板",
    "GEM": "创业板",
    "KSH": "科创板",
    "BSE": "北交所",
    "ALL": "全市场（上述 5 个合并）",
}

MAX_BARS_PER_REQUEST = 1000
BARS_PER_DAY = 240

DEFAULT_RPM_ANONYMOUS = 27.0
DEFAULT_RPM_TOKEN = 180.0

EXIT_OK = 0
EXIT_ERROR = 1
EXIT_INTERRUPTED = 130

# --------------------------------------------------------------------------
# 控制台
# --------------------------------------------------------------------------

_LOG_LOCK = threading.Lock()
_QUIET = False
_LOG_FILE: Any = None
_PREFIX = {"info": "  ", "warn": "! ", "error": "x ", "ok": "+ ", "step": "> "}


def _init_console() -> None:
    for stream in (sys.stdout, sys.stderr):
        with contextlib.suppress(Exception):
            stream.reconfigure(encoding="utf-8", errors="replace")  # type: ignore[attr-defined]


def log(msg: str, level: str = "info") -> None:
    if _QUIET and level == "info":
        return
    line = f"{_PREFIX.get(level, '  ')}{msg}"
    with _LOG_LOCK:
        print(line, flush=True)
        if _LOG_FILE is not None:
            with contextlib.suppress(Exception):
                stamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
                _LOG_FILE.write(f"{stamp} {line}\n")
                _LOG_FILE.flush()


def open_log_file(path: Path) -> None:
    global _LOG_FILE
    path.parent.mkdir(parents=True, exist_ok=True)
    with contextlib.suppress(Exception):
        _LOG_FILE = path.open("a", encoding="utf-8")


def close_log_file() -> None:
    global _LOG_FILE
    with _LOG_LOCK:
        if _LOG_FILE is not None:
            with contextlib.suppress(Exception):
                _LOG_FILE.close()
            _LOG_FILE = None


# --------------------------------------------------------------------------
# 限速器：全局限定最小请求间隔
# --------------------------------------------------------------------------


class RateLimiter:
    def __init__(self, rpm: float) -> None:
        self._interval = 60.0 / rpm if rpm and rpm > 0 else 0.0
        self._next_at = 0.0
        self._lock = threading.Lock()

    def acquire(self) -> None:
        if self._interval <= 0:
            return
        with self._lock:
            now = time.monotonic()
            wait = self._next_at - now
            if wait <= 0:
                self._next_at = now + self._interval
                return
            self._next_at += self._interval
        time.sleep(wait)


# --------------------------------------------------------------------------
# 工具函数
# --------------------------------------------------------------------------


def normalize_day(value: str) -> str:
    """2024-01-02 / 20240102 / 2024/01/02 -> 20240102"""
    text = str(value).strip()
    for sep in ("-", "/", "."):
        text = text.replace(sep, "")
    if not text.isdigit() or len(text) != 8:
        raise ValueError(f"日期格式不正确：{value!r}（应为 20260102 或 2026-01-02）")
    datetime.strptime(text, "%Y%m%d")
    return text


def iso_day(yyyymmdd: str) -> str:
    """20260102 -> 2026-01-02（TSP 分区目录名用带连字符格式）"""
    return f"{yyyymmdd[:4]}-{yyyymmdd[4:6]}-{yyyymmdd[6:]}"


def to_symbol(code: str) -> str:
    """600000 / 600000.SH / 600000.SS -> 600000.SH"""
    text = str(code).strip().upper()
    if not text:
        raise ValueError("股票代码为空")
    if "." in text:
        num, suffix = text.split(".", 1)
        suffix = {"SS": "SH", "XSHG": "SH", "XSHE": "SZ", "BSE": "BJ"}.get(
            suffix, suffix
        )
        if suffix not in {"SH", "SZ", "BJ"}:
            raise ValueError(f"无法识别的交易所后缀：{code!r}")
        if not num.isdigit():
            raise ValueError(f"股票代码格式不正确：{code!r}")
        return f"{num}.{suffix}"
    if not text.isdigit():
        raise ValueError(f"股票代码格式不正确：{code!r}")
    if text.startswith(("5", "6", "9")):
        return f"{text}.SH"
    if text.startswith(("0", "1", "2", "3")):
        return f"{text}.SZ"
    if text.startswith(("4", "8")):
        return f"{text}.BJ"
    raise ValueError(f"无法推断交易所，请写成 600000.SH 形式：{code!r}")


def day_span(start: str, end: str) -> list[str]:
    d0 = datetime.strptime(start, "%Y%m%d").date()
    d1 = datetime.strptime(end, "%Y%m%d").date()
    if d0 > d1:
        raise ValueError(f"开始日期 {start} 晚于结束日期 {end}")
    return [
        (d0 + timedelta(days=i)).strftime("%Y%m%d") for i in range((d1 - d0).days + 1)
    ]


def chunked(items: Sequence[str], size: int) -> list[list[str]]:
    if size <= 0:
        return [list(items)]
    return [list(items[i : i + size]) for i in range(0, len(items), size)]


def human(n: float) -> str:
    value = float(n)
    for unit in ("", "万", "亿"):
        if abs(value) < 10000:
            return f"{value:,.0f}{unit}" if unit == "" else f"{value:,.2f}{unit}"
        value /= 10000
    return f"{value:,.2f}万亿"


def atomic_replace(tmp: Path, final: Path) -> None:
    final.parent.mkdir(parents=True, exist_ok=True)
    os.replace(tmp, final)


# --------------------------------------------------------------------------
# 依赖
# --------------------------------------------------------------------------


def load_deps() -> tuple[Any, Any, Any, Any]:
    missing: list[str] = []
    pandas_mod = pyarrow_mod = zzshare_mod = numpy_mod = None
    with contextlib.suppress(Exception):
        import pandas as pandas_mod  # type: ignore[no-redef]
    with contextlib.suppress(Exception):
        import numpy as numpy_mod  # type: ignore[no-redef]
    with contextlib.suppress(Exception):
        import pyarrow as pa_mod  # type: ignore[no-redef]
        import pyarrow.parquet as pq_mod  # type: ignore[no-redef]

        pyarrow_mod = (pa_mod, pq_mod)
    with contextlib.suppress(Exception):
        import zzshare as zzshare_mod  # type: ignore[no-redef]
    if pandas_mod is None or pandas_mod is Any:
        missing.append("pandas")
    if numpy_mod is None or numpy_mod is Any:
        missing.append("numpy")
    if pyarrow_mod is None or pyarrow_mod is Any:
        missing.append("pyarrow")
    if zzshare_mod is None or zzshare_mod is Any:
        missing.append("zzshare")
    if missing:
        log(f"缺少依赖：{', '.join(missing)}", "error")
        log("请安装：pip install -r requirements.txt", "error")
        log("或直接运行：Windows 双击 run.bat；macOS/Linux 执行 ./run.sh", "error")
        raise SystemExit(EXIT_ERROR)
    return pandas_mod, pyarrow_mod, zzshare_mod, numpy_mod


# --------------------------------------------------------------------------
# 下载器
# --------------------------------------------------------------------------


class MinuteDownloader:
    def __init__(self, args: argparse.Namespace) -> None:
        self.pd, self.pa, self.zzshare, self.np = load_deps()
        self._pa, self._pq = self.pa
        self.args = args
        self.out_dir = Path(args.out).expanduser().resolve()
        self.dataset_dir = self.out_dir / DATASET_DIRNAME
        self.dataset_dir.mkdir(parents=True, exist_ok=True)
        self.limiter = RateLimiter(args.rpm)
        self._local = threading.local()
        self._apis: list[Any] = []
        self._api_lock = threading.Lock()
        self._calendar: list[str] | None = None
        self._calendar_lock = threading.Lock()
        self.stop_event = threading.Event()
        self.stats_lock = threading.Lock()
        self.stats = {
            "requests": 0,
            "empty": 0,
            "bars": 0,
            "errors": 0,
            "days": 0,
            "files": 0,
            "refilled": 0,
        }

    # -- API ------------------------------------------------------------
    def _new_api(self) -> Any:
        api = self.zzshare.pro_api(
            token=self.args.token or "",
            timeout=(10, 45),
            max_retries=max(0, self.args.retries),
            backoff_factor=1.5,
            max_backoff=20,
        )
        with self._api_lock:
            self._apis.append(api)
        return api

    def _api(self) -> Any:
        api = getattr(self._local, "api", None)
        if api is None:
            api = self._new_api()
            self._local.api = api
        return api

    def close(self) -> None:
        with self._api_lock:
            apis, self._apis = self._apis, []
        for api in apis:
            with contextlib.suppress(Exception):
                api.close()

    # -- 交易日历 -------------------------------------------------------
    def trade_days(self) -> list[str]:
        if self._calendar is not None:
            return self._calendar
        with self._calendar_lock:
            if self._calendar is not None:
                return self._calendar
            days: list[str] = []
            try:
                self.limiter.acquire()
                raw = self._api().trade_days(
                    day_start=self.args.start, day_end=self.args.end
                )
                with self.stats_lock:
                    self.stats["requests"] += 1
                for item in raw or []:
                    text = str(item)[:10].replace("-", "")
                    if len(text) == 8 and text.isdigit():
                        days.append(text)
                days = sorted(set(days))
                log(
                    f"交易日历：{self.args.start} ~ {self.args.end} 共 {len(days)} 个交易日",
                    "ok",
                )
            except Exception as exc:
                log(f"交易日历获取失败（{exc}），改按工作日估算", "warn")
                days = []
            if not days:
                days = [
                    d
                    for d in day_span(self.args.start, self.args.end)
                    if datetime.strptime(d, "%Y%m%d").weekday() < 5
                ]
            self._calendar = days
        return self._calendar

    # -- 股票池 ---------------------------------------------------------
    def universe(self) -> list[str]:
        args = self.args
        if args.codes:
            return list(
                dict.fromkeys(to_symbol(c) for c in args.codes.split(",") if c.strip())
            )
        if args.codes_file:
            path = Path(args.codes_file).expanduser()
            if not path.is_absolute():
                candidate = SCRIPT_DIR / path
                path = candidate if candidate.exists() else Path.cwd() / path
            if not path.exists():
                raise SystemExit(f"股票池文件不存在：{path}")
            text = path.read_text(encoding="utf-8-sig")
            rows = [line.strip() for line in text.replace(",", "\n").splitlines()]
            codes = [
                to_symbol(r.split()[0]) for r in rows if r and not r.startswith("#")
            ]
            return list(dict.fromkeys(codes))

        # 股票池缓存放在脚本目录，不随 data/ 清理而丢失
        cache_dir = SCRIPT_DIR / ".cache"
        cache_dir.mkdir(parents=True, exist_ok=True)
        cache = cache_dir / f"symbols_{args.market}.json"
        if cache.exists() and not args.refresh_list:
            with contextlib.suppress(Exception):
                payload = json.loads(cache.read_text(encoding="utf-8"))
                codes = [str(c) for c in payload.get("symbols", [])]
                age = time.time() - float(payload.get("ts", 0))
                if codes and age < 86400:
                    log(
                        f"股票池（本地缓存）：{MARKET_DESC[args.market]} {len(codes)} 只",
                        "ok",
                    )
                    return codes

        log(f"拉取股票池：{MARKET_DESC[args.market]} ...", "step")
        self.limiter.acquire()
        df = self._api().stock_basic(
            exchange=args.market, list_status="L", fields="ts_code,symbol,name,exchange"
        )
        with self.stats_lock:
            self.stats["requests"] += 1
        codes = (
            list(dict.fromkeys(str(x) for x in df["ts_code"].tolist()))
            if df is not None and len(df)
            else []
        )
        if not codes:
            raise SystemExit(f"股票池为空（exchange={args.market}）")
        cache.write_text(
            json.dumps(
                {"ts": time.time(), "market": args.market, "symbols": codes},
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )
        log(f"股票池：{MARKET_DESC[args.market]} {len(codes)} 只", "ok")
        return codes

    # -- 抓取：逐日拉取 --------------------------------------------------
    def _request(self, symbol: str, cursor: str) -> Any:
        """单次请求。失败直接抛异常，由调用方决定重试。"""
        api = self._api()
        self.limiter.acquire()
        try:
            df = api.stk_mins(
                ts_code=symbol,
                trade_time=cursor,
                freq="1min",
                count=MAX_BARS_PER_REQUEST,
            )
        except Exception:
            with self.stats_lock:
                self.stats["errors"] += 1
            raise
        with self.stats_lock:
            self.stats["requests"] += 1
        return df

    def fetch_day(self, symbol: str, day: str) -> Any:
        """按单日拉取（游标固定为收盘 15:00）。

        服务端偶发返回异常 JSON（SDK 报 `string indices must be integers`）
        或 502，均为瞬时故障，这里做多次退避重试。
        重试全部用尽才记录失败，失败信息里带股票和日期，便于事后补拉。
        """
        close_cursor = f"{iso_day(day)} 15:00:00"
        attempts = max(1, self.args.day_retries)
        last_error = ""
        for attempt in range(1, attempts + 1):
            try:
                df = self._request(symbol, close_cursor)
            except Exception as exc:
                last_error = f"{type(exc).__name__}: {exc}"
                if attempt < attempts:
                    wait = min(3 * attempt, 15)
                    time.sleep(wait)
                    continue
                log(
                    f"{symbol} {day} 失败（已重试 {attempts} 次）：{last_error}",
                    "error",
                )
                self.record_failure(symbol, day, last_error)
                return None
            if df is None or len(df) == 0:
                with self.stats_lock:
                    self.stats["empty"] += 1
                return None
            return df
        return None

    def record_failure(self, symbol: str, day: str, reason: str) -> None:
        """把失败条目追加到失败清单，重新跑本脚本即可自动补拉。"""
        path = self.dataset_dir / ".failed.csv"
        line = f"{symbol},{day},{reason.replace(chr(10), ' ')[:160]}\n"
        with self.stats_lock:
            new_file = not path.exists()
            with (
                contextlib.suppress(Exception),
                path.open("a", encoding="utf-8") as handle,
            ):
                if new_file:
                    handle.write("symbol,date,reason\n")
                handle.write(line)

    def fetch_cursor(
        self, symbol: str, start_day: str, end_day: str
    ) -> tuple[list[Any], set[str]]:
        """跨日游标向历史翻页，一次请求拿最多 1000 根（约 5 个交易日）。

        返回 (数据帧列表, 已覆盖的交易日集合)。
        中途任何请求失败都直接结束翻页，由 fetch() 对剩余日期做逐日补齐。
        """
        frames: list[Any] = []
        covered: set[str] = set()
        cursor = f"{iso_day(end_day)} 15:00:00"
        first_day = datetime.strptime(start_day, "%Y%m%d").date()
        attempts = max(1, self.args.day_retries)

        while not self.stop_event.is_set():
            df = None
            for attempt in range(1, attempts + 1):
                try:
                    df = self._request(symbol, cursor)
                    break
                except Exception:
                    if attempt < attempts:
                        time.sleep(min(2 * attempt, 10))
                        continue
                    break

            if df is None or len(df) == 0:
                break

            frames.append(df)
            stamps = df["trade_time"].astype(str).str.strip()
            covered.update(t[:8] for t in stamps.tolist())
            earliest = str(stamps.min())[:12]
            if len(earliest) < 12 or not earliest.isdigit():
                break
            anchor = datetime.strptime(earliest, "%Y%m%d%H%M")
            if anchor.date() < first_day:
                break
            cursor = (anchor - timedelta(minutes=1)).strftime("%Y-%m-%d %H:%M:%S")

        return frames, covered

    def fetch(self, symbol: str, start_day: str, end_day: str) -> Any:
        """拉取 [start_day, end_day] 内该股票的全部 1 分钟线。

        先用跨日游标翻页（快 5 倍），再对游标没覆盖到的交易日逐日补齐。
        """
        window = [d for d in self.trade_days() if start_day <= d <= end_day]
        frames: list[Any] = []
        covered: set[str] = set()

        if self.args.mode == "cursor":
            cursor_frames, covered = self.fetch_cursor(symbol, start_day, end_day)
            frames.extend(cursor_frames)
            covered &= set(window)

        # 逐日补齐：游标未覆盖到的交易日（mode=daily 时就是全部）
        missing = [d for d in window if d not in covered]
        if missing and not self.stop_event.is_set():
            if frames:
                log(f"{symbol} 逐日补齐 {len(missing)} 天", "warn")
            for day in missing:
                if self.stop_event.is_set():
                    break
                part = self.fetch_day(symbol, day)
                if part is not None and len(part):
                    frames.append(part)

        if not frames:
            return self.pd.DataFrame(columns=OUTPUT_COLUMNS)

        raw = self.pd.concat(frames, ignore_index=True)
        raw = raw.drop_duplicates(subset=["trade_time"]).sort_values(["trade_time"])
        out = self.pd.DataFrame(
            {
                "symbol": symbol,
                "datetime": self.pd.to_datetime(raw["trade_time"], format="%Y%m%d%H%M"),
                "open": self.pd.to_numeric(raw["open"], errors="coerce"),
                "high": self.pd.to_numeric(raw["high"], errors="coerce"),
                "low": self.pd.to_numeric(raw["low"], errors="coerce"),
                "close": self.pd.to_numeric(raw["close"], errors="coerce"),
                "volume": self.pd.to_numeric(raw["vol"], errors="coerce")
                / SHARES_PER_LOT,
                "amount": self.pd.to_numeric(raw["amount"], errors="coerce"),
            }
        )
        day_col = out["datetime"].dt.strftime("%Y%m%d")
        out = out.loc[(day_col >= start_day) & (day_col <= end_day)]
        return out.reset_index(drop=True)

    # -- 输出：TSP 分区格式 ----------------------------------------------
    def part_path(self, day: str) -> Path:
        return self.dataset_dir / f"date={iso_day(day)}" / "part.parquet"

    def coverage_path(self, day: str) -> Path:
        """每日 K 线级位图：{symbol: 240 字节的 uint8 数组}。"""
        return self.dataset_dir / f"date={iso_day(day)}" / ".coverage.npz"

    def load_coverage(self, day: str) -> dict[str, Any]:
        """读取该日位图。没有位图时从 parquet 重建（兼容旧数据/TSP 原数据）。"""
        path = self.coverage_path(day)
        if path.exists():
            with contextlib.suppress(Exception):
                data = self.np.load(path, allow_pickle=False)
                out: dict[str, Any] = {}
                for key in data.files:
                    arr = data[key]
                    if arr.shape[0] == BARS_PER_DAY:
                        out[key] = arr.astype("uint8", copy=False)
                if out:
                    return out

        # 从 parquet 重建：有行即为 PRESENT，无行保持 UNKNOWN
        part = self.part_path(day)
        if not part.exists():
            return {}
        rebuilt: dict[str, Any] = {}
        with contextlib.suppress(Exception):
            table = self._pq.read_table(part, columns=["symbol", "datetime"])
            symbols = table.column("symbol").to_pylist()
            stamps = table.column("datetime").to_pylist()
            for symbol, stamp in zip(symbols, stamps, strict=False):
                hhmm = f"{stamp.hour:02d}{stamp.minute:02d}"
                idx = GRID_INDEX.get(hhmm)
                if idx is None:
                    continue
                arr = rebuilt.get(symbol)
                if arr is None:
                    arr = self.np.zeros(BARS_PER_DAY, dtype="uint8")
                    rebuilt[symbol] = arr
                arr[idx] = COV_PRESENT
            if rebuilt:
                self.save_coverage(day, rebuilt)
        return rebuilt

    def save_coverage(self, day: str, coverage: dict[str, Any]) -> None:
        path = self.coverage_path(day)
        path.parent.mkdir(parents=True, exist_ok=True)
        # 注意：np.savez_compressed 会给文件名自动补 .npz，先写到临时路径再改名
        tmp = path.with_name(".coverage.tmp")
        with tmp.open("wb") as handle:
            self.np.savez_compressed(handle, **coverage)
        atomic_replace(tmp, path)

    def done_path(self, day: str) -> Path:
        """每日的已入库股票清单（人工查看用，位图才是权威）。"""
        return self.dataset_dir / f"date={iso_day(day)}" / ".done.json"

    def load_done(self, day: str) -> set[str]:
        """读取该日已完成的股票集合（判断依据：240 格全部非 UNKNOWN）。"""
        coverage = self.load_coverage(day)
        return {
            symbol
            for symbol, arr in coverage.items()
            if not bool((arr == COV_UNKNOWN).any())
        }

    def save_done(self, day: str, symbols: set[str]) -> None:
        path = self.done_path(day)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(".done.json.tmp")
        tmp.write_text(
            json.dumps(
                {
                    "date": iso_day(day),
                    "count": len(symbols),
                    "symbols": sorted(symbols),
                },
                ensure_ascii=False,
            ),
            encoding="utf-8",
        )
        atomic_replace(tmp, path)

    def write_partition(self, day: str, frame: Any) -> Path | None:
        """写入某日分区。已有旧数据时按 symbol 合并（新数据覆盖同 symbol 行）。"""
        if frame is None or len(frame) == 0:
            return None
        pa, pq = self._pa, self._pq
        target = self.part_path(day)
        target.parent.mkdir(parents=True, exist_ok=True)
        tmp = target.with_name("part.parquet.tmp")

        fresh = frame[OUTPUT_COLUMNS].copy()
        new_symbols = set(fresh["symbol"].unique().tolist())

        # 增量合并：保留旧文件中未被本次覆盖的股票
        if target.exists() and not self.args.overwrite:
            with contextlib.suppress(Exception):
                old = pq.read_table(target, columns=OUTPUT_COLUMNS).to_pandas()
                keep = old.loc[~old["symbol"].isin(new_symbols)]
                if len(keep):
                    fresh = self.pd.concat([keep, fresh], ignore_index=True)
                    new_symbols |= set(keep["symbol"].unique().tolist())

        data = fresh.sort_values(["symbol", "datetime"], kind="stable")
        table = pa.Table.from_pandas(data, preserve_index=False)
        # 显式对齐 TSP 的列类型：large_string / timestamp[us] / double
        table = table.cast(
            pa.schema(
                [
                    ("symbol", pa.large_string()),
                    ("datetime", pa.timestamp("us")),
                    ("open", pa.float64()),
                    ("high", pa.float64()),
                    ("low", pa.float64()),
                    ("close", pa.float64()),
                    ("volume", pa.float64()),
                    ("amount", pa.float64()),
                ]
            )
        )
        pq.write_table(table, tmp, compression="zstd", row_group_size=131072)
        atomic_replace(tmp, target)
        self.update_coverage(
            day, fresh, requested=set(frame["symbol"].unique().tolist())
        )
        self.save_done(day, new_symbols)
        return target

    def update_coverage(self, day: str, written: Any, requested: set[str]) -> None:
        """根据实际写入的数据更新 K 线级位图。

        对每只被请求的股票：拿到的时间点标 PRESENT，标准网格里缺失的标 ABSENT
        （即服务端确认当日没有该时刻的 K 线，比如停牌）。这样重跑时不会反复要。
        """
        np = self.np
        coverage = self.load_coverage(day)
        present: dict[str, Any] = {}
        for symbol, stamp in zip(
            written["symbol"].tolist(), written["datetime"].tolist(), strict=False
        ):
            hhmm = f"{stamp.hour:02d}{stamp.minute:02d}"
            idx = GRID_INDEX.get(hhmm)
            if idx is None:
                continue
            arr = present.get(symbol)
            if arr is None:
                arr = np.zeros(BARS_PER_DAY, dtype="uint8")
                present[symbol] = arr
            arr[idx] = COV_PRESENT

        for symbol in requested:
            arr = coverage.get(symbol)
            if arr is None:
                arr = np.zeros(BARS_PER_DAY, dtype="uint8")
            got = present.get(symbol)
            if got is not None:
                arr[got == COV_PRESENT] = COV_PRESENT
            # 剩下的 UNKNOWN 格子：本次已查过该股票当日，确认为不存在
            arr[arr == COV_UNKNOWN] = COV_ABSENT
            coverage[symbol] = arr

        self.save_coverage(day, coverage)

    # -- 主流程 ---------------------------------------------------------
    def run(self) -> int:
        args = self.args
        calendar = self.trade_days()
        if args.limit:
            universe = self.universe()[: args.limit]
            log(f"仅处理前 {len(universe)} 只股票（--limit {args.limit}）", "warn")
        else:
            universe = self.universe()
        if not universe:
            log("股票池为空", "error")
            return EXIT_ERROR

        # 按 K 线级位图计算缺口：每天找出 240 格中存在 UNKNOWN 的股票
        universe_set = set(universe)
        gaps: dict[str, set[str]] = {}
        pending_bars = 0
        for day in calendar:
            if args.overwrite:
                gaps[day] = set(universe_set)
                pending_bars += len(universe_set) * BARS_PER_DAY
                continue
            coverage = self.load_coverage(day)
            missing: set[str] = set()
            for symbol in universe_set:
                arr = coverage.get(symbol)
                if arr is None:
                    missing.add(symbol)
                    pending_bars += BARS_PER_DAY
                    continue
                unknown = int((arr == COV_UNKNOWN).sum())
                if unknown:
                    missing.add(symbol)
                    pending_bars += unknown
            if missing:
                gaps[day] = missing

        if not gaps:
            log("所选股票均已完成，无需下载（要重下请加 --overwrite）", "ok")
            return EXIT_OK

        # 把相邻日期合并成窗口；每个窗口再按股票数切块，块内处理完立即落盘
        todo_days = sorted(gaps)
        tasks: list[tuple[list[str], list[str]]] = []
        for chunk in chunked(todo_days, args.window_days):
            union: set[str] = set()
            for d in chunk:
                union |= gaps[d]
            for block in chunked(sorted(union), max(1, args.batch_symbols)):
                tasks.append((chunk, block))

        total_tasks = sum(len(w[1]) * len(w[0]) for w in tasks)
        est_requests = 0
        for chunk, codes in tasks:
            bars = len(chunk) * BARS_PER_DAY
            est_requests += len(codes) * max(1, -(-bars // MAX_BARS_PER_REQUEST))

        log("=" * 64, "step")
        log(f"市场      : {MARKET_DESC[args.market]}（exchange={args.market}）")
        log(
            f"区间      : {self.args.start} ~ {self.args.end}（交易日 {len(calendar)} 天）"
        )
        log(f"股票数    : {len(universe)} 只")
        log(
            f"待补缺口  : {human(total_tasks)} 个股票-交易日（共缺 {human(pending_bars)} 根 K 线）"
        )
        log(f"窗口      : {args.window_days} 个交易日/窗口")
        log(f"分块      : 每 {args.batch_symbols} 只股票写一次盘，共 {len(tasks)} 块")
        log(f"预估请求  : 约 {human(est_requests)} 次")
        log(f"限速      : {args.rpm:g} 次/分钟，并发 {args.workers}")
        rate = args.rpm if args.rpm > 0 else 60.0
        log(f"预估耗时  : 约 {est_requests / rate:.0f} 分钟")
        log(f"输出      : {self.dataset_dir}")
        log("=" * 64, "step")

        if args.dry_run:
            log("--dry-run：仅显示计划，不发送下载请求", "warn")
            for chunk, codes in tasks[:10]:
                log(f"  {len(chunk)} 天（{chunk[0]}~{chunk[-1]}）× {len(codes)} 只股票")
            if len(tasks) > 10:
                log(f"  ... 其余 {len(tasks) - 10} 块省略")
            return EXIT_OK

        started = time.time()
        try:
            for index, (chunk, codes) in enumerate(tasks, 1):
                if self.stop_event.is_set():
                    break
                self.process_block(chunk, codes, index, len(tasks), started)
        except KeyboardInterrupt:
            log("已中断，已完成的分区文件均已落盘", "warn")
            self.stop_event.set()
            self.summary(started)
            return EXIT_INTERRUPTED
        finally:
            self.close()

        self.summary(started)
        return EXIT_OK if self.stats["errors"] == 0 else EXIT_ERROR

    def process_block(
        self,
        window: list[str],
        codes: list[str],
        index: int,
        total: int,
        started: float,
    ) -> None:
        """处理一个「日期窗口 × 一批股票」，拉完立即落盘并打进度。"""
        frames: list[Any] = []
        start_day, end_day = window[0], window[-1]
        day_set = set(window)
        done_count = 0
        block_started = time.time()
        total_codes = len(codes)

        def on_done() -> None:
            nonlocal done_count
            with self.stats_lock:
                done_count += 1
                if done_count % 20 == 0 or done_count == total_codes:
                    elapsed = max(time.time() - block_started, 1e-6)
                    rate = done_count / elapsed * 60
                    left = (total_codes - done_count) / max(rate, 1e-9)
                    log(
                        f"  块 {index}/{total} | 股票 {done_count}/{total_codes} | "
                        f"请求 {self.stats['requests']} 次 | 失败 {self.stats['errors']} | "
                        f"{rate:.0f} 只/分钟 | 本块剩余约 {left:.1f} 分钟"
                    )

        if self.args.workers <= 1:
            for symbol in codes:
                if self.stop_event.is_set():
                    return
                df = self.safe_fetch(symbol, start_day, end_day)
                if df is not None and len(df):
                    frames.append(df)
                on_done()
        else:
            with ThreadPoolExecutor(max_workers=self.args.workers) as pool:
                futures = {
                    pool.submit(self.safe_fetch, symbol, start_day, end_day): symbol
                    for symbol in codes
                }
                for fut in as_completed(futures):
                    if self.stop_event.is_set():
                        for pending in futures:
                            pending.cancel()
                        break
                    df = fut.result()
                    if df is not None and len(df):
                        frames.append(df)
                    on_done()

        if not frames:
            log(f"  块 {index}/{total} 无数据（{start_day}~{end_day}）", "warn")
            return

        merged = self.pd.concat(frames, ignore_index=True)
        del frames
        merged["_day"] = merged["datetime"].dt.strftime("%Y%m%d")
        merged = merged.loc[merged["_day"].isin(day_set)]

        written = 0
        for day, group in merged.groupby("_day", sort=True):
            if self.stop_event.is_set():
                break
            path = self.write_partition(str(day), group.drop(columns=["_day"]))
            if path is not None:
                written += 1
                with self.stats_lock:
                    self.stats["days"] += 1
                    self.stats["bars"] += len(group)
                    self.stats["files"] = len(
                        {
                            p.parent.name
                            for p in self.dataset_dir.glob("date=*/part.parquet")
                        }
                    )

        elapsed = max(time.time() - started, 1e-6)
        eta = (total - index) * (elapsed / index)
        log(
            f"块 {index}/{total} 已落盘 {written} 天 / {human(len(merged))} 行 | "
            f"累计 {human(self.stats['bars'])} 行 | 总进度 {index / total * 100:.1f}% | "
            f"已用 {elapsed / 60:.1f} 分，剩余约 {eta / 60:.1f} 分",
            "ok",
        )

    def safe_fetch(self, symbol: str, start_day: str, end_day: str) -> Any:
        if self.stop_event.is_set():
            return None
        try:
            return self.fetch(symbol, start_day, end_day)
        except Exception as exc:
            with self.stats_lock:
                self.stats["errors"] += 1
            log(f"{symbol} 下载失败：{type(exc).__name__}: {exc}", "error")
            return None

    def report(self, index: int, total: int, started: float) -> None:
        elapsed = max(time.time() - started, 1e-6)
        eta = (total - index) * (elapsed / index)
        log(
            f"批次 {index}/{total} 完成 | 已写 {self.stats['files']} 个分区 / "
            f"{human(self.stats['bars'])} 行 | 请求 {self.stats['requests']} 次 | "
            f"失败 {self.stats['errors']} | 速度 {elapsed / index:.1f}s/批 | "
            f"剩余约 {eta / 60:.1f} 分钟"
        )

    def summary(self, started: float) -> None:
        s = self.stats
        log("=" * 64, "step")
        log(
            f"本次写入 {s['files']} 个分区文件（{DATASET_DIRNAME}/date=*/part.parquet）"
        )
        log(
            f"共 {human(s['bars'])} 条分钟线，请求 {s['requests']} 次（空返回 {s['empty']} 次），失败 {s['errors']} 次"
        )
        log(f"耗时 {(time.time() - started) / 60:.1f} 分钟")
        log(f"输出目录：{self.dataset_dir}")
        log("=" * 64, "step")


# --------------------------------------------------------------------------
# CLI
# --------------------------------------------------------------------------


def read_config(path: Path) -> dict[str, Any]:
    if not path.exists():
        return {}
    try:
        payload = json.loads(path.read_text(encoding="utf-8-sig"))
        return payload if isinstance(payload, dict) else {}
    except Exception as exc:
        log(f"配置文件解析失败，已忽略：{exc}", "warn")
        return {}


def resolve_market(value: str) -> str:
    key = str(value).strip().lower()
    if key in MARKET_ALIASES:
        return MARKET_ALIASES[key]
    upper = key.upper()
    if upper in MARKET_NAMES:
        return upper
    raise SystemExit(
        f"未知市场：{value!r}\n"
        f"可用：{', '.join(MARKET_NAMES)}\n"
        f"别名：{', '.join(sorted(MARKET_ALIASES))}"
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="download_minute.py",
        description="zzshare 历史 1 分钟线下载器（按市场 + 时间跨度，输出 TSP 的 kline_minute 分区格式）",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog=(
            "示例:\n"
            "  python download_minute.py --list-markets\n"
            "  python download_minute.py --market sh --start 20260101 --end 20261231\n"
            "  python download_minute.py --market gem --start 20260601 --end 20260630\n"
            "  python download_minute.py --codes 600519.SH,000001.SZ --start 20260101 --end 20260331\n"
            "  python download_minute.py --market all --start 20260101 --end 20260131 --dry-run\n"
        ),
    )
    parser.add_argument(
        "--market",
        "-m",
        default=None,
        help="市场：sh/szse/gem/star/bj/all（也支持 SSE/GEM/KSH/BSE/创业板/科创板/北交所）",
    )
    parser.add_argument(
        "--codes", default=None, help="指定股票，逗号分隔，如 600519.SH,000001.SZ"
    )
    parser.add_argument(
        "--codes-file", default=None, help="股票池文件（每行一个代码，# 为注释）"
    )
    parser.add_argument(
        "--start", "-s", default=None, help="开始日期 20260101 或 2026-01-01"
    )
    parser.add_argument("--end", "-e", default=None, help="结束日期（默认今天）")
    parser.add_argument(
        "--out", "-o", default=None, help="输出根目录，默认脚本同级的 data/"
    )
    parser.add_argument(
        "--batch-symbols",
        type=int,
        default=None,
        help="每批处理多少只股票就落盘一次（默认 100），影响进度可见度和中断损失",
    )
    parser.add_argument(
        "--window-days",
        type=int,
        default=None,
        help="每批处理的交易日数，默认 5。调大可减少请求数但更吃内存",
    )
    parser.add_argument(
        "--mode",
        choices=("cursor", "daily"),
        default="cursor",
        help=(
            "下载模式：cursor=跨日游标翻页（快约 5 倍，失败自动降级逐日）；"
            "daily=纯逐日拉取（最稳但慢）。默认 cursor"
        ),
    )
    parser.add_argument(
        "--workers", "-w", type=int, default=None, help="并发线程数，默认 4"
    )
    parser.add_argument(
        "--rpm",
        type=float,
        default=None,
        help="限速（次/分钟），默认无 Token 27，有 Token 180",
    )
    parser.add_argument(
        "--token",
        default=None,
        help="API Token（也可用环境变量 ZZSHARE_TOKEN 或 config.json）",
    )
    parser.add_argument(
        "--retries", type=int, default=None, help="单请求 SDK 重试次数，默认 3"
    )
    parser.add_argument(
        "--day-retries",
        type=int,
        default=None,
        help="单个股票-交易日的重试次数（应对服务端偶发异常），默认 5",
    )
    parser.add_argument(
        "--max-requests-per-symbol",
        type=int,
        default=2000,
        help="单只股票单个窗口的请求上限，默认 2000",
    )
    parser.add_argument(
        "--limit", type=int, default=0, help="只处理前 N 只股票（试跑用）"
    )
    parser.add_argument("--overwrite", action="store_true", help="已有分区也重新下载")
    parser.add_argument(
        "--refresh-list", action="store_true", help="强制刷新股票池缓存"
    )
    parser.add_argument("--dry-run", action="store_true", help="只打印计划，不下载")
    parser.add_argument(
        "--log-file",
        default=None,
        help="日志文件路径，默认写到 <out>/download.log（设为 off 可关闭）",
    )
    parser.add_argument("--list-markets", action="store_true", help="列出支持的市场")
    parser.add_argument("--quiet", "-q", action="store_true", help="静默模式")
    parser.add_argument(
        "--config", default=str(SCRIPT_DIR / "config.json"), help="配置文件路径"
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    global _QUIET
    _init_console()
    parser = build_parser()
    args = parser.parse_args(argv)
    _QUIET = bool(args.quiet)

    if args.list_markets:
        print("支持的市场（--market 参数）：")
        seen: set[str] = set()
        for code in MARKET_ALIASES.values():
            if code in seen:
                continue
            seen.add(code)
            aliases = [k for k, v in MARKET_ALIASES.items() if v == code]
            print(f"  {code:5s} {MARKET_DESC[code]:24s} 别名: {', '.join(aliases)}")
        print("\n输出格式同 TSP：<out>/kline_minute/date=YYYY-MM-DD/part.parquet")
        return EXIT_OK

    # 配置文件：用户没在命令行显式指定的参数才用配置里的值
    # （rpm/workers/window_days 等有非 None 默认值的参数需要在 argparse 里标记为 None 才能让配置生效）
    explicit = set()
    argv_list = list(sys.argv[1:] if argv is None else argv)
    for item in argv_list:
        if item.startswith("--"):
            explicit.add(item[2:].split("=", 1)[0].replace("-", "_"))
    for key, value in read_config(Path(args.config).expanduser()).items():
        attr = key.replace("-", "_")
        if not hasattr(args, attr) or attr in explicit:
            continue
        if getattr(args, attr) in (None, False, 0):
            setattr(args, attr, value)

    token = (
        args.token
        or os.environ.get("ZZSHARE_TOKEN")
        or os.environ.get("ZZSHARE_API_TOKEN")
        or ""
    )
    args.token = str(token).strip()

    if not args.market and not args.codes and not args.codes_file:
        parser.error("请指定 --market 或 --codes / --codes-file（--help 查看示例）")
    if args.codes and not args.market:
        args.market = "ALL"
    args.market = resolve_market(args.market or "ALL")

    try:
        args.end = (
            normalize_day(args.end) if args.end else date.today().strftime("%Y%m%d")
        )
        args.start = (
            normalize_day(args.start)
            if args.start
            else (datetime.strptime(args.end, "%Y%m%d") - timedelta(days=90)).strftime(
                "%Y%m%d"
            )
        )
    except ValueError as exc:
        parser.error(str(exc))

    out_dir = Path(args.out).expanduser() if args.out else SCRIPT_DIR / "data"
    args.out = str(
        (out_dir if out_dir.is_absolute() else SCRIPT_DIR / out_dir).resolve()
    )

    if args.rpm is None:
        args.rpm = DEFAULT_RPM_TOKEN if args.token else DEFAULT_RPM_ANONYMOUS
    if args.workers is None:
        args.workers = 4
    if args.window_days is None:
        args.window_days = 5
    if args.batch_symbols is None:
        args.batch_symbols = 100
    if args.day_retries is None:
        args.day_retries = 5
    if args.retries is None:
        args.retries = 3
    args.workers = max(1, args.workers)
    args.window_days = max(1, args.window_days)
    args.batch_symbols = max(1, args.batch_symbols)
    args.day_retries = max(1, args.day_retries)

    # 日志文件：默认 <out>/download.log，追加写入
    log_setting = "" if args.log_file is None else str(args.log_file).strip()
    if log_setting.lower() not in {"off", "none"}:
        log_path = (
            Path(log_setting).expanduser().resolve()
            if log_setting
            else Path(args.out) / "download.log"
        )
        open_log_file(log_path)
        log(f"日志文件：{log_path}")

    try:
        return MinuteDownloader(args).run()
    except SystemExit:
        raise
    except KeyboardInterrupt:
        log("已手动中断", "warn")
        return EXIT_INTERRUPTED
    except Exception as exc:
        log(f"运行失败：{type(exc).__name__}: {exc}", "error")
        if os.environ.get("ZZSHARE_DEBUG"):
            raise
        return EXIT_ERROR
    finally:
        close_log_file()


if __name__ == "__main__":
    sys.exit(main())
