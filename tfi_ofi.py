#!/usr/bin/env python3
"""
Binance.US order-flow recorder: TFI and OFI every 60 seconds -> CSV, with data-quality flags.

  TFI = (buyVol - sellVol) / (buyVol + sellVol)   from aggTrade, per window
        m = false -> taker BUY, m = true -> taker SELL (buyer was the maker)
  OFI = (bidVol - askVol) / (bidVol + askVol)     top N levels (default 5) of the local book at window end
  mid = (best bid + best ask) / 2                  at window end

CSV columns
  timestamp       window END, UTC ISO 8601. Window = trades with trade time T in [end - window, end).
  TFI             blank if the window had no trades.
  OFI             blank unless ofi_valid.
  mid_price       blank if the book was not synchronized at window end.
  partial         True if tfi_complete, ofi_valid or aligned is False.
  tfi_complete    True only if every aggTrade of the window was received. Proven with aggTrade ids
                  (`a`, consecutive per symbol): a hole in the ids, or a trade-stream outage that is not
                  yet proven clean when the row is written, makes every window it may touch False.
  ofi_valid       True only if the book was synchronized at window end AND had been synchronized for at
                  least --ofi-warmup seconds (default 5) since the last (re)sync.
  aligned         True if |tfi_window_end - ofi_as_of| < align tolerance AND both row checks pass (else the row is
                  logged as a violation). Tolerance = --align-tol-frac x window (default 1/600: 100 ms at 60 s,
                  1 s at 600 s, 16.7 ms at 10 s). Row checks: book_synced_at <= row timestamp and
                  ofi_as_of <= row timestamp.
  ofi_lag_ms      tfi_window_end - ofi_as_of in ms (blank if the book has no exchange time). Positive = the
                  book state is that much older than the window end. Summarized in the log every 60 rows and
                  at exit (p50/p95 and more); a median above 20 ms is reported as systematic.
  Both aligned and ofi_lag_ms are computed when the row is written, i.e. after any backfill of its trades
  finished (or --backfill-wait ran out), from the OFI frozen at the boundary. Backfill only adds trades
  (TFI); it never touches ofi_as_of, ofi_lag_ms or aligned, which depend only on the frozen book state.
  ofi_as_of       exchange time (event time E) of the book state used for OFI and mid.
  book_synced_at  UTC time the current book was synchronized (snapshot + replay); blank if not synced.

Alignment: both metrics use the EXCHANGE clock. TFI buckets trades by trade time T into [end-window, end).
OFI is frozen in the depth handler, synchronously, just before applying the first depth event with event
time E >= end; the snapshot is therefore the book as of the last update before the boundary (ofi_as_of).
With the 100 ms depth stream that is normally < 100 ms before the boundary. asyncio runs one handler at a
time, so the snapshot cannot interleave with another update and needs no lock.

The trade stream and depth stream use SEPARATE connections that reconnect independently, so a minute
can be TFI-complete but OFI-invalid (depth dropped) or the reverse (trades dropped); the two flags say which.

Connection handoff: each connection is replaced before Binance's 24 h cutoff by opening the new one first
and closing the old one only after the new one is delivering data (overlap). Duplicates during the overlap
are dropped by aggTrade id (trades) and update id (depth), so a planned handoff loses nothing and does not
force a book resync. Unplanned drops reconnect with exponential backoff (1 s -> 60 s).

Trade backfill: when the aggTrade ids show a hole of at most --max-gap-size trades (default 3000), the
missing trades are fetched from REST /api/v3/aggTrades?fromId=... (max 1000 per request) and counted, so
the window becomes tfi_complete=True. Rows wait up to --backfill-wait s (default 15) for a running backfill
or an unresolved trade-stream outage. Larger holes are NOT fetched: they are written to the gap log
(default gaps_<symbol>.csv) and the windows they touch stay tfi_complete=False. A backfill that fails is
logged there too. --max-gap-size 0 turns backfill off (every hole is logged).

Order book: Binance diff-depth + REST snapshot procedure in LocalBook (reset / on_snapshot / on_diff / top /
ready / synced_at). To use lobkit's book.py, wrap it with the same members and pass Recorder(book=...).

Lag report for an existing CSV:  python tfi_ofi.py --lag-stats tfi_ofi_btcusdt.csv

Usage:
  pip install websockets
  python tfi_ofi.py [--symbol btcusdt] [--out file.csv] [--window 60] [--levels 5] [--ofi-warmup 5]
                    [--max-gap-size 3000] [--gap-log gaps.csv] [--backfill-wait 15]
"""
from __future__ import annotations

import argparse
import asyncio
import csv
import json
import logging
import math
import os
import random
import signal
import sys
import time
import urllib.request
from datetime import datetime, timezone

try:  # websockets >= 13
    from websockets.asyncio.client import connect as ws_connect
except ImportError:  # older websockets
    from websockets import connect as ws_connect  # type: ignore

log = logging.getLogger("tfi_ofi")

WS_BASE = "wss://stream.binance.us:9443"
REST_BASE = "https://api.binance.us"
MAX_CONN_AGE = 23 * 3600 + 50 * 60   # start the handoff before the 24 h hard limit
SNAPSHOT_LIMIT = 1000
GAP_HEADER = ["detected_at", "first_missing_id", "last_missing_id", "missing_count",
              "after_trade_time", "before_trade_time", "reason"]
HEADER = ["timestamp", "TFI", "OFI", "mid_price", "partial", "tfi_complete", "ofi_valid", "aligned",
          "ofi_lag_ms", "ofi_as_of", "book_synced_at"]
LAG_SYSTEMATIC_MS = 20
ALIGN_TOL_FRAC = 1 / 600            # default alignment tolerance: 100 ms for a 60 s window
DEPTH_CADENCE_MS = 100              # Binance.US fastest diff-depth stream (@100ms)


def now_ms() -> int:
    return int(time.time() * 1000)


def iso(ms: int | None) -> str:
    if ms is None:
        return ""
    return datetime.fromtimestamp(ms / 1000, tz=timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


# --------------------------------------------------------------------------- order book
class OutOfSync(Exception):
    """A diff event shows updates were missed; the book must be rebuilt from a new snapshot."""


class LocalBook:
    """Local L2 book synced with Binance's diff-depth stream.

    1. buffer diffs   2. REST snapshot (refetch if lastUpdateId < first buffered U)
    3. drop events with u <= lastUpdateId   4. first applied event must have U <= lastUpdateId+1 <= u
    5. then every event must continue the sequence (U <= last u + 1); a jump -> OutOfSync
    6. qty 0 removes a level.
    Overlapping events (U <= last+1 < u), which can occur while two connections overlap during a
    handoff, are applied: quantities are absolute, so re-applying already-seen updates is harmless.
    """

    def __init__(self) -> None:
        self.reset()

    def reset(self) -> None:
        self.bids: dict[float, float] = {}
        self.asks: dict[float, float] = {}
        self.last_update_id: int | None = None
        self.synced_at: int | None = None    # ms, when the current sync completed
        self.as_of: int | None = None        # exchange event time E of the last applied update
        self.buffer: list[dict] = []

    @property
    def ready(self) -> bool:
        return self.last_update_id is not None

    def first_buffered_U(self) -> int | None:
        return self.buffer[0]["U"] if self.buffer else None

    def on_snapshot(self, snap: dict) -> bool:
        lid = int(snap["lastUpdateId"])
        first_U = self.first_buffered_U()
        if first_U is not None and lid < first_U:
            return False
        self.bids = {float(p): float(q) for p, q in snap["bids"] if float(q) > 0}
        self.asks = {float(p): float(q) for p, q in snap["asks"] if float(q) > 0}
        self.last_update_id = lid
        # The REST snapshot carries no event time: the book's exchange time is unknown until a diff is applied.
        # as_of is ONLY ever set by _apply() from a diff's E (never from the snapshot or a local clock).
        self.as_of = None
        pending, self.buffer = self.buffer, []
        for ev in pending:
            if ev["u"] <= self.last_update_id:
                continue
            if ev["U"] > self.last_update_id + 1:
                self.reset()
                raise OutOfSync(f"buffered event U={ev['U']} does not continue from {lid}")
            self._apply(ev)
        self.synced_at = now_ms()
        return True

    def on_diff(self, ev: dict) -> None:
        if not self.ready:
            self.buffer.append(ev)
            if len(self.buffer) > 20000:
                self.buffer = self.buffer[-10000:]
            return
        if ev["u"] <= self.last_update_id:
            return  # already applied (e.g. the duplicate from the other connection during a handoff)
        if ev["U"] > self.last_update_id + 1:
            have = self.last_update_id
            self.reset()
            raise OutOfSync(f"gap in depth stream: have {have}, next event starts at {ev['U']}")
        self._apply(ev)

    def _apply(self, ev: dict) -> None:
        for side, levels in ((self.bids, ev["b"]), (self.asks, ev["a"])):
            for p, q in levels:
                price, qty = float(p), float(q)
                if qty == 0.0:
                    side.pop(price, None)
                else:
                    side[price] = qty
        self.last_update_id = ev["u"]
        if ev.get("E") is not None:
            self.as_of = int(ev["E"])

    def top(self, n: int):
        bids = sorted(self.bids.items(), key=lambda kv: -kv[0])[:n]
        asks = sorted(self.asks.items(), key=lambda kv: kv[0])[:n]
        return bids, asks


# --------------------------------------------------------------------------- trade completeness
class TradeTracker:
    """Dedupes aggTrades by id and proves completeness from id continuity.

    Ids are consecutive per symbol, so any skipped id is a missed trade. A hole is kept as a range
    [lo, hi] with the trade times on either side (t_before, t_after): the missed trades happened in
    that time span. Ids that arrive late (e.g. from the other connection during a handoff) fill holes.
    While the stream is down, or reconnected but with no trade received yet, completeness since the
    last received trade is unknown (`uncertain_since`).
    """

    def __init__(self, on_hole=None) -> None:
        self.max_id: int | None = None
        self.last_T: int | None = None
        self.holes: list[list] = []   # [lo, hi, t_before, t_after, state]  state: pending | large | failed
        self.uncertain_since: int | None = None
        self.on_hole = on_hole        # called with the new hole (list) so the owner can backfill or log it

    def mark_down(self, t_ms: int) -> None:
        if self.uncertain_since is None:
            self.uncertain_since = self.last_T if self.last_T is not None else t_ms

    def accept(self, a: int, T: int) -> bool:
        """True if the trade is new (count it), False if it is a duplicate."""
        if self.max_id is None:
            self.max_id, self.last_T = a, T
            self.uncertain_since = None
            return True
        if a > self.max_id:
            if a > self.max_id + 1:
                hole = [self.max_id + 1, a - 1, self.last_T if self.last_T is not None else T, T, "pending"]
                self.holes.append(hole)
                log.warning("trade stream: %d aggTrade(s) missing (ids %d..%d)", a - 1 - self.max_id, self.max_id + 1, a - 1)
                if self.on_hole:
                    self.on_hole(hole)
            self.max_id, self.last_T = a, T
            self.uncertain_since = None   # continuity re-established (any hole is now recorded explicitly)
            return True
        for i, h in enumerate(self.holes):   # late arrival filling a hole?
            if h[0] <= a <= h[1]:
                parts = []
                if h[0] <= a - 1:
                    parts.append([h[0], a - 1, h[2], h[3], h[4]])
                if a + 1 <= h[1]:
                    parts.append([a + 1, h[1], h[2], h[3], h[4]])
                self.holes[i:i + 1] = parts
                return True
        return False  # duplicate

    def complete(self, start: int, end: int, now: int) -> bool:
        """Could any trade with time in [start, end) have been missed?"""
        for h in self.holes:
            if h[2] < end and h[3] >= start:
                return False
        if self.uncertain_since is not None and self.uncertain_since < end and now >= start:
            return False
        return True

    def pending_for(self, start: int, end: int) -> bool:
        """Is a backfill still running for a hole that may touch [start, end)?"""
        return any(h[4] == "pending" and h[2] < end and h[3] >= start for h in self.holes)

    def remaining(self, lo: int, hi: int) -> int:
        return sum(min(h[1], hi) - max(h[0], lo) + 1 for h in self.holes if h[0] <= hi and h[1] >= lo)

    def set_state(self, lo: int, hi: int, state: str) -> None:
        for h in self.holes:
            if h[0] <= hi and h[1] >= lo:
                h[4] = state

    def prune(self, before_ms: int) -> None:
        # old holes no longer affect unwritten windows; a hole whose backfill is still running is kept
        self.holes = [h for h in self.holes if h[3] >= before_ms or h[4] == "pending"]


# --------------------------------------------------------------------------- metrics
def tfi(buy_vol: float, sell_vol: float) -> float | None:
    total = buy_vol + sell_vol
    return None if total <= 0 else (buy_vol - sell_vol) / total


def ofi(bids, asks) -> float | None:
    bid_vol = sum(q for _, q in bids)
    ask_vol = sum(q for _, q in asks)
    total = bid_vol + ask_vol
    return None if total <= 0 else (bid_vol - ask_vol) / total


def mid(bids, asks) -> float | None:
    return None if not bids or not asks else (bids[0][0] + asks[0][0]) / 2


def fmt(x: float | None, nd: int) -> str:
    return "" if x is None or (isinstance(x, float) and math.isnan(x)) else f"{x:.{nd}f}"


# --------------------------------------------------------------------------- lag distribution
def pct(sorted_vals: list, p: float) -> float:
    if not sorted_vals:
        return float("nan")
    k = (len(sorted_vals) - 1) * p / 100
    lo, hi = int(math.floor(k)), int(math.ceil(k))
    return sorted_vals[lo] + (sorted_vals[hi] - sorted_vals[lo]) * (k - lo)


def lag_summary(lags: list, missing: int = 0, tol_ms: float = 100.0) -> list[str]:
    """Human-readable distribution of ofi_lag_ms values."""
    v = sorted(lags)
    if not v:
        return [f"ofi_lag_ms: no values yet ({missing} rows without a book time)"]
    n = len(v)
    med = pct(v, 50)
    lines = [f"ofi_lag_ms over {n} rows ({missing} without a book time): "
             f"min {v[0]:.0f}  p10 {pct(v,10):.0f}  p50 {med:.0f}  mean {sum(v)/n:.1f}  p90 {pct(v,90):.0f}  "
             f"p95 {pct(v,95):.0f}  p99 {pct(v,99):.0f}  max {v[-1]:.0f}  | within tolerance ({tol_ms:g} ms): "
             f"{100*sum(abs(x) < tol_ms for x in v)/n:.1f}%"]
    edges = [0, 20, 40, 60, 80, 100, 200, 1000]
    buckets = []
    for lo, hi in zip(edges, edges[1:] + [None]):
        c = sum(1 for x in v if x >= lo and (hi is None or x < hi))
        buckets.append(f"{lo}-{hi if hi is not None else ''}ms:{c}")
    neg = sum(1 for x in v if x < 0)
    lines.append("  histogram  " + "  ".join(buckets) + (f"  negative:{neg}" if neg else ""))
    if med > LAG_SYSTEMATIC_MS:
        lines.append(f"  SYSTEMATIC: median lag {med:.0f} ms > {LAG_SYSTEMATIC_MS} ms. In the median row, OFI describes the book "
                     f"{med:.0f} ms before the TFI window end; account for this before backtesting.")
    else:
        lines.append(f"  median lag {med:.0f} ms <= {LAG_SYSTEMATIC_MS} ms: no systematic offset.")
    return lines


def lag_stats_file(path: str, tol_ms: float = 100.0) -> None:
    lags, missing = [], 0
    with open(path, newline="") as f:
        for r in csv.DictReader(f):
            x = r.get("ofi_lag_ms", "")
            if x == "":
                missing += 1
            else:
                lags.append(float(x))
    print("\n".join(lag_summary(lags, missing, tol_ms)))


# --------------------------------------------------------------------------- one stream, self-healing
class Feed:
    """Keeps one stream connected: reconnects with backoff on drops, and replaces the connection
    before max_age by overlapping old and new (the handler must tolerate duplicates)."""

    def __init__(self, name: str, url: str, handler, on_up, on_down, stop: asyncio.Event,
                 max_age: float = MAX_CONN_AGE, overlap_s: float = 5.0, idle_timeout: float = 30.0) -> None:
        self.name, self.url, self.handler = name, url, handler
        self.on_up, self.on_down, self.stop = on_up, on_down, stop
        self.max_age, self.overlap_s, self.idle_timeout = max_age, overlap_s, idle_timeout
        self.conn_seq = 0

    async def _open(self):
        return await ws_connect(self.url, ping_interval=20, ping_timeout=20, close_timeout=3, max_size=2 ** 22)

    @staticmethod
    def _quiet(task: asyncio.Task) -> asyncio.Task:
        # a reader of a connection we closed on purpose ends with ConnectionClosed; mark it as seen
        task.add_done_callback(lambda t: t.cancelled() or t.exception())
        return task

    async def _reader(self, ws, cid: int, first_msg: asyncio.Event) -> None:
        while True:
            raw = await asyncio.wait_for(ws.recv(), timeout=self.idle_timeout)
            first_msg.set()
            msg = json.loads(raw)
            self.handler(msg.get("data", msg), cid)

    async def _wait_stop(self, t: float) -> None:
        try:
            await asyncio.wait_for(self.stop.wait(), timeout=max(t, 0))
        except asyncio.TimeoutError:
            pass

    async def run(self) -> None:
        backoff = 1.0
        while not self.stop.is_set():
            try:
                ws = await self._open()
            except Exception as e:
                wait = backoff * (0.8 + 0.4 * random.random())
                log.warning("[%s] connect failed (%s); retry in %.1f s", self.name, e, wait)
                await self._wait_stop(wait)
                backoff = min(backoff * 2, 60.0)
                continue
            backoff = 1.0
            self.conn_seq += 1
            cid, opened = self.conn_seq, time.time()
            first = asyncio.Event()
            reader = self._quiet(asyncio.create_task(self._reader(ws, cid, first)))
            log.info("[%s] connected (#%d)", self.name, cid)
            self.on_up(cid)
            reason = None
            while not self.stop.is_set():
                age_left = self.max_age - (time.time() - opened)
                stopper = asyncio.create_task(self.stop.wait())
                done, _ = await asyncio.wait({reader, stopper}, timeout=max(age_left, 0),
                                             return_when=asyncio.FIRST_COMPLETED)
                stopper.cancel()
                if reader in done:              # unplanned drop
                    exc = reader.exception() if not reader.cancelled() else None
                    reason = f"{type(exc).__name__}: {exc}" if exc else "closed"
                    break
                if self.stop.is_set():
                    break
                # planned handoff: new connection first, old one closes only once the new one delivers
                try:
                    ws2 = await self._open()
                except Exception as e:
                    log.warning("[%s] handoff connect failed (%s); keeping the old connection, retry in 10 s", self.name, e)
                    opened = time.time() - self.max_age + 10
                    continue
                self.conn_seq += 1
                cid2, first2 = self.conn_seq, asyncio.Event()
                reader2 = self._quiet(asyncio.create_task(self._reader(ws2, cid2, first2)))
                try:
                    await asyncio.wait_for(first2.wait(), timeout=15)
                    await self._wait_stop(self.overlap_s)   # both connections feed the handler; duplicates dropped
                except asyncio.TimeoutError:
                    log.warning("[%s] new connection #%d sent nothing; keeping #%d", self.name, cid2, cid)
                    reader2.cancel(); await ws2.close()
                    opened = time.time() - self.max_age + 10
                    continue
                log.info("[%s] handoff #%d -> #%d after %.0f s overlap (no data gap)", self.name, cid, cid2, self.overlap_s)
                reader.cancel()
                try:
                    await ws.close()
                except Exception:
                    pass
                ws, reader, cid, opened = ws2, reader2, cid2, time.time()
            reader.cancel()
            try:
                await ws.close()
            except Exception:
                pass
            if self.stop.is_set():
                return
            self.on_down(cid)
            wait = backoff * (0.8 + 0.4 * random.random())
            log.warning("[%s] connection #%d dropped (%s); reconnecting in %.1f s", self.name, cid, reason, wait)
            await self._wait_stop(wait)
            backoff = min(backoff * 2, 60.0)


# --------------------------------------------------------------------------- recorder
class Recorder:
    def __init__(self, symbol: str, out_path: str, window_s: int = 60, levels: int = 5, ofi_warmup_s: float = 5.0,
                 book: LocalBook | None = None, ws_base: str = WS_BASE, rest_base: str = REST_BASE,
                 grace_s: float = 2.0, max_conn_age: float = MAX_CONN_AGE, overlap_s: float = 5.0,
                 max_gap_size: int = 3000, gap_log: str | None = None, backfill_wait_s: float = 15.0,
                 align_tol_frac: float = ALIGN_TOL_FRAC) -> None:
        self.symbol = symbol.lower()
        self.out_path = out_path
        self.window_ms = int(window_s * 1000)
        self.levels = levels
        self.warmup_ms = int(ofi_warmup_s * 1000)
        self.align_tol_ms = self.window_ms * align_tol_frac
        self._check_violations = 0
        self.book = book or LocalBook()
        self.trades = TradeTracker(on_hole=self._on_hole)
        self.max_gap_size = max(0, int(max_gap_size))
        self.gap_log = gap_log or f"gaps_{symbol.lower()}.csv"
        self.backfill_wait_s = backfill_wait_s
        self.rest_base = rest_base
        self._gap_csv = None
        self._backfills: set[asyncio.Task] = set()
        self.trade_url = f"{ws_base}/ws/{self.symbol}@aggTrade"
        self.depth_url = f"{ws_base}/ws/{self.symbol}@depth@100ms"
        self.rest_url = f"{rest_base}/api/v3/depth?symbol={self.symbol.upper()}&limit={SNAPSHOT_LIMIT}"
        self.grace_s = grace_s
        self.max_conn_age, self.overlap_s = max_conn_age, overlap_s
        self.vol: dict[int, list[float]] = {}          # window start -> [buy, sell]
        self.sample: dict[int, tuple] = {}             # window start -> (ofi, mid, valid, synced_at)
        self.closed_until = 0
        self._next_end: int | None = None   # next window end (exchange ms) at which to freeze the book
        self._lags: list[int] = []            # ofi_lag_ms of every row written in this run
        self._lag_missing = 0
        self.stop = asyncio.Event()
        self.need_snapshot = asyncio.Event()
        self._csv = None
        self._writer = None

    # ---- output
    def _open_csv(self) -> None:
        exists = os.path.exists(self.out_path) and os.path.getsize(self.out_path) > 0
        if exists:
            with open(self.out_path, newline="") as f:
                first = next(csv.reader(f), [])
            if first != HEADER:
                raise SystemExit(f"{self.out_path} has different columns ({','.join(first)}); use a new --out file")
        self._csv = open(self.out_path, "a", newline="")
        self._writer = csv.writer(self._csv)
        if not exists:
            self._writer.writerow(HEADER)
            self._csv.flush()

    def _write_row(self, start: int) -> None:
        end = start + self.window_ms
        buy, sell = self.vol.pop(start, [0.0, 0.0])
        o, m, ofi_ok, synced_at, as_of = self.sample.pop(start, (None, None, False, None, None))
        tfi_ok = self.trades.complete(start, end, now_ms())
        t = tfi(buy, sell)
        tfi_end = end   # TFI window end: trades are bucketed by exchange trade time T into [start, end)
        # computed now, after this window's backfill finished; as_of comes only from the boundary freeze
        lag = None if as_of is None else tfi_end - as_of
        aligned = lag is not None and abs(lag) < self.align_tol_ms
        # row checks: neither the book sync nor the book state may be later than the row timestamp
        bad = []
        if synced_at is not None and synced_at > end:
            bad.append(f"book_synced_at {iso(synced_at)} > row {iso(end)}")
        if as_of is not None and as_of > end:
            bad.append(f"ofi_as_of {iso(as_of)} > row {iso(end)}")
        if bad:
            aligned = False
            self._check_violations += 1
            log.warning("CHECK %s failed: %s", iso(end), "; ".join(bad))
        if lag is None:
            self._lag_missing += 1
        else:
            self._lags.append(lag)
        if (len(self._lags) + self._lag_missing) % 60 == 0:
            for line in lag_summary(self._lags, self._lag_missing, self.align_tol_ms):
                log.info(line)
        if not aligned and not bad:
            if as_of is None:
                log.warning("ALIGNMENT %s: book has no exchange time at the window end (not synchronized, "
                            "or synchronized from a snapshot with no depth diff applied since)", iso(end))
            else:
                log.warning("ALIGNMENT %s: OFI as of %s is %+d ms from the TFI window end (limit %g ms)",
                            iso(end), iso(as_of), as_of - tfi_end, self.align_tol_ms)
        partial = not (tfi_ok and ofi_ok and aligned)
        self._writer.writerow([iso(end), fmt(t, 6), fmt(o if ofi_ok else None, 6), fmt(m, 2),
                               partial, tfi_ok, ofi_ok, aligned, "" if lag is None else lag, iso(as_of), iso(synced_at)])
        self._csv.flush()
        flags = (("" if tfi_ok else " [trades incomplete]") + ("" if ofi_ok else " [OFI invalid]")
                 + ("" if aligned else " [not aligned]"))
        log.info("%s TFI=%-8s OFI=%-8s mid=%-10s%s", iso(end)[11:19], fmt(t, 4) or "-",
                 fmt(o if ofi_ok else None, 4) or "-", fmt(m, 2) or "-", (" PARTIAL" + flags) if partial else "")

    # ---- stream handlers
    def on_trade(self, d: dict, cid: int) -> None:
        if d.get("e") != "aggTrade":
            return
        self._count_trade(int(d["a"]), int(d["T"]), float(d["q"]), bool(d["m"]))

    def _count_trade(self, a: int, T: int, q: float, m: bool, quiet: bool = False) -> str:
        if not self.trades.accept(a, T):
            return "dup"  # duplicate (handoff overlap, or already backfilled)
        start = (T // self.window_ms) * self.window_ms
        if start + self.window_ms <= self.closed_until:
            if not quiet:
                log.warning("late trade %s for an already written window (%s)", a, iso(start + self.window_ms))
            return "late"
        v = self.vol.setdefault(start, [0.0, 0.0])
        v[1 if m else 0] += q
        return "new"

    # ---- gaps: backfill small ones, log large ones
    def _log_gap(self, hole: list, reason: str) -> None:
        if self._gap_csv is None:
            new = not os.path.exists(self.gap_log) or os.path.getsize(self.gap_log) == 0
            self._gap_csv = open(self.gap_log, "a", newline="")
            self._gap_writer = csv.writer(self._gap_csv)
            if new:
                self._gap_writer.writerow(GAP_HEADER)
        lo, hi, t0, t1 = hole[:4]
        self._gap_writer.writerow([iso(now_ms()), lo, hi, hi - lo + 1, iso(t0), iso(t1), reason])
        self._gap_csv.flush()

    def _on_hole(self, hole: list) -> None:
        size = hole[1] - hole[0] + 1
        if size > self.max_gap_size:
            hole[4] = "large"
            log.warning("gap of %d trades > max_gap_size %d: not backfilled, logged to %s", size, self.max_gap_size, self.gap_log)
            self._log_gap(hole, f"exceeds_max_gap_size ({self.max_gap_size})")
            return
        task = asyncio.get_running_loop().create_task(self._backfill(list(hole)))
        self._backfills.add(task)
        task.add_done_callback(self._backfills.discard)

    async def _backfill(self, hole: list) -> None:
        lo, hi = hole[0], hole[1]
        nxt, err, got, late = lo, None, 0, 0
        for attempt in range(1, 6):
            try:
                while nxt <= hi and not self.stop.is_set():
                    limit = min(1000, hi - nxt + 1)
                    url = (f"{self.rest_base}/api/v3/aggTrades?symbol={self.symbol.upper()}"
                           f"&fromId={nxt}&limit={limit}")
                    rows = await asyncio.to_thread(self._get_json, url)
                    if not rows:
                        raise RuntimeError(f"no trades returned from id {nxt}")
                    for r in rows:
                        a = int(r["a"])
                        if a > hi:
                            break
                        res = self._count_trade(a, int(r["T"]), float(r["q"]), bool(r["m"]), quiet=True)
                        got += res != "dup"
                        late += res == "late"
                    last = int(rows[-1]["a"])
                    if last < nxt:
                        raise RuntimeError(f"REST returned ids before {nxt}")
                    nxt = last + 1
                break
            except Exception as e:
                err = e
                log.warning("backfill ids %d..%d: attempt %d failed (%s)", lo, hi, attempt, e)
                await asyncio.sleep(min(0.5 * 2 ** attempt, 8))
        left = self.trades.remaining(lo, hi) if nxt > hi else max(self.trades.remaining(lo, hi), hi - nxt + 1)
        if left == 0 and late == 0:
            log.info("backfilled %d missing trade(s) (ids %d..%d) from REST", got, lo, hi)
        elif left == 0:
            self.trades.set_state(lo, hi, "failed")
            log.warning("backfilled ids %d..%d, but %d trade(s) came after their window was written "
                        "(those rows stay tfi_complete=False; raise --backfill-wait)", lo, hi, late)
            self._log_gap(hole, f"backfilled_too_late ({late} trades after their row was written)")
        else:
            self.trades.set_state(lo, hi, "failed")
            log.error("backfill of ids %d..%d incomplete (%d still missing); logged to %s", lo, hi, left, self.gap_log)
            self._log_gap(hole, f"backfill_failed ({left} still missing: {err})")

    def _freeze(self, start: int) -> None:
        """Snapshot OFI / mid / validity for the window starting at `start` from the book as it is now."""
        if start in self.sample or start + self.window_ms <= self.closed_until:
            return
        if self.book.ready:
            b, a = self.book.top(self.levels)
            valid = self.book.synced_at is not None and now_ms() - self.book.synced_at >= self.warmup_ms
            self.sample[start] = (ofi(b, a), mid(b, a), valid, self.book.synced_at, self.book.as_of)
        else:
            self.sample[start] = (None, None, False, None, None)

    def on_depth(self, d: dict, cid: int) -> None:
        if d.get("e") != "depthUpdate":
            return
        E = d.get("E")
        if E is not None and self._next_end is not None:
            while int(E) >= self._next_end:   # first event past a boundary: freeze BEFORE applying it
                self._freeze(self._next_end - self.window_ms)
                self._next_end += self.window_ms
        try:
            self.book.on_diff(d)
        except OutOfSync as e:
            log.warning("order book out of sync (%s); resyncing", e)
            self.book.on_diff(d)
            self.need_snapshot.set()

    def trade_up(self, cid: int) -> None:
        pass  # completeness is proven by the next trade's id

    def trade_down(self, cid: int) -> None:
        self.trades.mark_down(now_ms())

    def depth_up(self, cid: int) -> None:
        if not self.book.ready:
            self.need_snapshot.set()

    def depth_down(self, cid: int) -> None:
        self.book.reset()   # stale while disconnected: OFI/mid blank, ofi_valid False until resynced + warm-up

    # ---- tasks
    async def _snapshot_loop(self) -> None:
        while not self.stop.is_set():
            await self.need_snapshot.wait()
            self.need_snapshot.clear()
            for attempt in range(1, 11):
                if self.stop.is_set() or self.book.ready:
                    break
                for _ in range(50):
                    if self.book.first_buffered_U() is not None or self.stop.is_set():
                        break
                    await asyncio.sleep(0.1)
                try:
                    snap = await asyncio.to_thread(self._fetch_snapshot)
                    if self.book.on_snapshot(snap):
                        log.info("order book synchronized at update %s (OFI valid after %.0f s warm-up)",
                                 snap["lastUpdateId"], self.warmup_ms / 1000)
                        break
                    log.info("snapshot older than buffered stream, fetching again")
                except OutOfSync as e:
                    log.warning("snapshot replay failed (%s), retrying", e)
                except Exception as e:
                    log.warning("snapshot fetch failed (%s), retry %d", e, attempt)
                await asyncio.sleep(min(2 ** attempt * 0.25, 10))

    def _fetch_snapshot(self) -> dict:
        return self._get_json(self.rest_url)

    @staticmethod
    def _get_json(url: str):
        req = urllib.request.Request(url, headers={"User-Agent": "tfi-ofi-recorder/3.0"})
        with urllib.request.urlopen(req, timeout=10) as r:
            return json.loads(r.read())

    async def _sleep_until(self, t: float) -> None:
        while not self.stop.is_set():
            dt = t - time.time()
            if dt <= 0:
                return
            try:
                await asyncio.wait_for(self.stop.wait(), timeout=min(dt, 1.0))
            except asyncio.TimeoutError:
                pass

    async def _clock(self) -> None:
        """Writes rows in order: after the grace period, and after any backfill / unresolved trade outage
        touching the window (up to --backfill-wait)."""
        self.closed_until = self._first_start
        while not self.stop.is_set():
            end = self.closed_until + self.window_ms
            start = end - self.window_ms
            await self._sleep_until(end / 1000 + self.grace_s)
            deadline = end / 1000 + self.grace_s + self.backfill_wait_s
            while not self.stop.is_set() and time.time() < deadline and (
                    self.trades.pending_for(start, end) or
                    (self.trades.uncertain_since is not None and self.trades.uncertain_since < end)):
                await asyncio.sleep(0.2)   # a backfill is running, or a trade outage is not resolved yet
            if self.stop.is_set():
                return
            if start not in self.sample:
                # no depth event past the boundary yet (depth down or very quiet): use the book as it is now;
                # its as_of shows how far that is from the window end, so `aligned` flags it if needed
                self._freeze(start)
            if self._next_end is not None and self._next_end <= end:
                self._next_end = end + self.window_ms
            self.closed_until = end
            if start == self._first_start:
                self.vol.pop(start, None); self.sample.pop(start, None)
                log.info("first (partial) window skipped; full windows from %s", iso(end))
                continue
            self._write_row(start)
            for k in [k for k in self.vol if k + self.window_ms <= self.closed_until]:
                self.vol.pop(k, None)
            for k in [k for k in self.sample if k + self.window_ms <= self.closed_until]:
                self.sample.pop(k, None)
            self.trades.prune(self.closed_until - 10 * self.window_ms)

    async def run(self) -> None:
        self._open_csv()
        log.info("alignment tolerance %g ms (%.4g%% of the %d s window)", self.align_tol_ms,
                 100 * self.align_tol_ms / self.window_ms, self.window_ms // 1000)
        if self.align_tol_ms < DEPTH_CADENCE_MS:
            log.warning("alignment tolerance %g ms is below the %d ms depth-stream cadence: most rows will be "
                        "aligned=False by construction", self.align_tol_ms, DEPTH_CADENCE_MS)
        log.info("writing %s every %d s (top %d levels, OFI warm-up %.0f s) for %s; backfill gaps <= %d trades, larger -> %s",
                 self.out_path, self.window_ms // 1000, self.levels, self.warmup_ms / 1000, self.symbol.upper(),
                 self.max_gap_size, self.gap_log)
        feeds = [
            Feed("trades", self.trade_url, self.on_trade, self.trade_up, self.trade_down, self.stop,
                 self.max_conn_age, self.overlap_s),
            Feed("depth", self.depth_url, self.on_depth, self.depth_up, self.depth_down, self.stop,
                 self.max_conn_age, self.overlap_s),
        ]
        self._first_start = (now_ms() // self.window_ms) * self.window_ms   # the partial window we start in
        self.closed_until = self._first_start
        self._next_end = self._first_start + self.window_ms
        tasks = [asyncio.create_task(c) for c in (*(f.run() for f in feeds), self._snapshot_loop(), self._clock())]
        try:
            await self.stop.wait()
        finally:
            for t in [*tasks, *self._backfills]:
                t.cancel()
            await asyncio.gather(*tasks, *self._backfills, return_exceptions=True)
            self._csv.close()
            for line in lag_summary(self._lags, self._lag_missing, self.align_tol_ms):
                log.info(line)
            log.info("row checks (book_synced_at <= row, ofi_as_of <= row): %d violation(s)", self._check_violations)
            if self._gap_csv:
                self._gap_csv.close()
            log.info("stopped")


def main() -> None:
    ap = argparse.ArgumentParser(description="Record TFI and OFI from Binance.US to CSV.")
    ap.add_argument("--symbol", default="btcusdt")
    ap.add_argument("--lag-stats", metavar="CSV", help="print the ofi_lag_ms distribution of an existing CSV and exit")
    ap.add_argument("--out", default=None, help="CSV path (default tfi_ofi_<symbol>.csv; appends if same columns)")
    ap.add_argument("--window", type=int, default=60, help="window length in seconds (default 60)")
    ap.add_argument("--levels", type=int, default=5, help="book levels per side for OFI (default 5)")
    ap.add_argument("--ofi-warmup", type=float, default=5.0, help="seconds after any book (re)sync during which OFI is invalid (default 5)")
    ap.add_argument("--align-tol-frac", type=float, default=ALIGN_TOL_FRAC,
                    help="alignment tolerance as a fraction of --window (default 1/600 = 100 ms at 60 s)")
    ap.add_argument("--max-gap-size", type=int, default=3000, help="backfill trade gaps up to this many aggTrades from REST; larger gaps are only logged (default 3000; 0 = never backfill)")
    ap.add_argument("--gap-log", default=None, help="file for gaps that are not backfilled (default gaps_<symbol>.csv)")
    ap.add_argument("--backfill-wait", type=float, default=15.0, help="max seconds a row waits for a running backfill / unresolved outage (default 15)")
    ap.add_argument("--overlap", type=float, default=5.0, help="seconds old and new connections overlap at handoff (default 5)")
    ap.add_argument("--ws-base", default=WS_BASE, help=argparse.SUPPRESS)
    ap.add_argument("--rest-base", default=REST_BASE, help=argparse.SUPPRESS)
    ap.add_argument("--max-conn-age", type=float, default=MAX_CONN_AGE, help=argparse.SUPPRESS)
    ap.add_argument("-v", "--verbose", action="store_true")
    args = ap.parse_args()
    if args.lag_stats:
        lag_stats_file(args.lag_stats, args.window * 1000 * args.align_tol_frac)
        return
    logging.basicConfig(level=logging.DEBUG if args.verbose else logging.INFO,
                        format="%(asctime)s %(levelname)s %(message)s", stream=sys.stderr)
    rec = Recorder(args.symbol, args.out or f"tfi_ofi_{args.symbol.lower()}.csv", args.window, args.levels,
                   args.ofi_warmup, ws_base=args.ws_base, rest_base=args.rest_base,
                   max_conn_age=args.max_conn_age, overlap_s=args.overlap,
                   max_gap_size=args.max_gap_size, gap_log=args.gap_log, backfill_wait_s=args.backfill_wait,
                   align_tol_frac=args.align_tol_frac)

    async def runner() -> None:
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, rec.stop.set)
            except (NotImplementedError, RuntimeError):
                pass
        await rec.run()

    try:
        asyncio.run(runner())
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
