#!/usr/bin/env python3
"""
Binance.US tick recorder: every top-of-book change and every trade, for research on
(1) fast order-flow signals (Cont-style OFI from best bid/ask changes, over seconds) and
(2) limit-order execution (would a resting order at the best bid/ask have been filled, and when).

Runs beside tfi_ofi.py and reuses its tested pieces: LocalBook (snapshot + diff sync), Feed (independent
connections, overlapping 24 h handoff, backoff) and TradeTracker (aggTrade id continuity, REST backfill).

Output (one set per run, written as it goes, flushed every second):
  book_<tag>.csv    E,bid_px,bid_qty,ask_px,ask_qty,bid5_qty,ask5_qty,update_id,event
                    One row each time the best bid/ask price or size changes, stamped with the exchange event
                    time E (ms) of the depth update that changed it. event: top | sync (book just resynced)
                    | reset (book lost: rows until the next sync are missing, not unchanged).
  trades_<tag>.csv  a,T,price,qty,m,src
                    Every aggTrade once (deduplicated by id a). m=true: the buyer was the maker, so the taker sold.
                    src: ws (live) or rest (backfilled after a dropped connection).
  gaps_<tag>.csv    trade-id holes that were too large to backfill, or whose backfill failed.

    pip install websockets
    python tick_recorder.py --tag 20270101T000000Z --outdir data/ticks
"""
from __future__ import annotations

import argparse
import asyncio
import csv
import logging
import os
import signal
import time

import tfi_ofi as T

log = logging.getLogger("ticks")
BOOK_HDR = ["E", "bid_px", "bid_qty", "ask_px", "ask_qty", "bid5_qty", "ask5_qty", "update_id", "event"]
TRADE_HDR = ["a", "T", "price", "qty", "m", "src"]
GAP_HDR = ["detected_at", "first_missing_id", "last_missing_id", "missing_count", "after_trade_time", "before_trade_time", "reason"]


class TickRecorder:
    def __init__(self, symbol: str, outdir: str, tag: str, ws_base: str = T.WS_BASE, rest_base: str = T.REST_BASE,
                 max_gap_size: int = 3000, max_conn_age: float = T.MAX_CONN_AGE, overlap_s: float = 5.0) -> None:
        self.symbol = symbol.lower()
        os.makedirs(outdir, exist_ok=True)
        self.paths = {k: os.path.join(outdir, f"{k}_{tag}.csv") for k in ("book", "trades", "gaps")}
        self.book = T.LocalBook()
        self.trades = T.TradeTracker(on_hole=self._on_hole)
        self.max_gap_size = max_gap_size
        self.ws_base, self.rest_base = ws_base, rest_base
        self.max_conn_age, self.overlap_s = max_conn_age, overlap_s
        self.rest_url = f"{rest_base}/api/v3/depth?symbol={self.symbol.upper()}&limit={T.SNAPSHOT_LIMIT}"
        self.stop = asyncio.Event()
        self.need_snapshot = asyncio.Event()
        self._last_top = None
        self._backfills: set[asyncio.Task] = set()
        self.n_book = self.n_trades = 0
        self._files, self._w = {}, {}

    # ---- output
    def _open(self) -> None:
        for k, hdr in (("book", BOOK_HDR), ("trades", TRADE_HDR)):
            f = open(self.paths[k], "w", newline="")
            self._files[k], self._w[k] = f, csv.writer(f)
            self._w[k].writerow(hdr)

    def _gap(self, hole: list, reason: str) -> None:
        if "gaps" not in self._w:
            f = open(self.paths["gaps"], "w", newline="")
            self._files["gaps"], self._w["gaps"] = f, csv.writer(f)
            self._w["gaps"].writerow(GAP_HDR)
        lo, hi, t0, t1 = hole[:4]
        self._w["gaps"].writerow([T.iso(T.now_ms()), lo, hi, hi - lo + 1, T.iso(t0), T.iso(t1), reason])

    def _book_row(self, E, event: str) -> None:
        if event == "reset":
            self._w["book"].writerow([E, "", "", "", "", "", "", "", "reset"]); self._last_top = None; self.n_book += 1
            return
        b, a = self.book.top(5)
        if not b or not a:
            return
        top = (b[0][0], b[0][1], a[0][0], a[0][1])
        if event == "top" and top == self._last_top:
            return
        self._last_top = top
        self._w["book"].writerow([E, f"{b[0][0]:.2f}", f"{b[0][1]:.8g}", f"{a[0][0]:.2f}", f"{a[0][1]:.8g}",
                                  f"{sum(q for _, q in b):.8g}", f"{sum(q for _, q in a):.8g}", self.book.last_update_id, event])
        self.n_book += 1

    def _trade_row(self, a: int, Tms: int, p: str, q: str, m: bool, src: str) -> None:
        self._w["trades"].writerow([a, Tms, p, q, "true" if m else "false", src]); self.n_trades += 1

    # ---- streams
    def on_trade(self, d: dict, cid: int) -> None:
        if d.get("e") != "aggTrade":
            return
        a, Tms = int(d["a"]), int(d["T"])
        if self.trades.accept(a, Tms):
            self._trade_row(a, Tms, d["p"], d["q"], bool(d["m"]), "ws")

    def on_depth(self, d: dict, cid: int) -> None:
        if d.get("e") != "depthUpdate":
            return
        was_ready = self.book.ready
        try:
            self.book.on_diff(d)
        except T.OutOfSync as e:
            log.warning("order book out of sync (%s); resyncing", e)
            self._book_row(d.get("E", ""), "reset")
            self.book.on_diff(d)
            self.need_snapshot.set()
            return
        if was_ready and self.book.ready:
            self._book_row(d.get("E", ""), "top")

    def trade_up(self, cid): pass
    def trade_down(self, cid): self.trades.mark_down(T.now_ms())
    def depth_up(self, cid):
        if not self.book.ready: self.need_snapshot.set()
    def depth_down(self, cid):
        self._book_row(T.now_ms(), "reset"); self.book.reset()

    # ---- trade gaps: same rules as tfi_ofi.py
    def _on_hole(self, hole: list) -> None:
        size = hole[1] - hole[0] + 1
        if size > self.max_gap_size:
            hole[4] = "large"; self._gap(hole, f"exceeds_max_gap_size ({self.max_gap_size})")
            log.warning("trade gap of %d > %d: not backfilled", size, self.max_gap_size)
            return
        t = asyncio.get_running_loop().create_task(self._backfill(list(hole)))
        self._backfills.add(t); t.add_done_callback(self._backfills.discard)

    async def _backfill(self, hole: list) -> None:
        lo, hi = hole[0], hole[1]; nxt, err, got = lo, None, 0
        for attempt in range(1, 6):
            try:
                while nxt <= hi and not self.stop.is_set():
                    url = (f"{self.rest_base}/api/v3/aggTrades?symbol={self.symbol.upper()}&fromId={nxt}&limit={min(1000, hi - nxt + 1)}")
                    rows = await asyncio.to_thread(T.Recorder._get_json, url)
                    if not rows: raise RuntimeError(f"no trades returned from id {nxt}")
                    for r in rows:
                        a = int(r["a"])
                        if a > hi: break
                        if self.trades.accept(a, int(r["T"])):
                            self._trade_row(a, int(r["T"]), r["p"], r["q"], bool(r["m"]), "rest"); got += 1
                    nxt = int(rows[-1]["a"]) + 1
                break
            except Exception as e:
                err = e; log.warning("backfill %d..%d attempt %d failed (%s)", lo, hi, attempt, e)
                await asyncio.sleep(min(0.5 * 2 ** attempt, 8))
        left = self.trades.remaining(lo, hi)
        if left:
            self.trades.set_state(lo, hi, "failed"); self._gap(hole, f"backfill_failed ({left} still missing: {err})")
        else:
            log.info("backfilled %d trade(s) (ids %d..%d)", got, lo, hi)

    # ---- book sync
    async def _snapshot_loop(self) -> None:
        while not self.stop.is_set():
            await self.need_snapshot.wait(); self.need_snapshot.clear()
            for attempt in range(1, 11):
                if self.stop.is_set() or self.book.ready: break
                for _ in range(50):
                    if self.book.first_buffered_U() is not None or self.stop.is_set(): break
                    await asyncio.sleep(0.1)
                try:
                    snap = await asyncio.to_thread(T.Recorder._get_json, self.rest_url)
                    if self.book.on_snapshot(snap):
                        log.info("order book synchronized at update %s", snap["lastUpdateId"])
                        self._book_row(self.book.as_of if self.book.as_of is not None else T.now_ms(), "sync")
                        break
                except T.OutOfSync as e:
                    log.warning("snapshot replay failed (%s)", e)
                except Exception as e:
                    log.warning("snapshot fetch failed (%s), retry %d", e, attempt)
                await asyncio.sleep(min(2 ** attempt * 0.25, 10))

    async def _flusher(self) -> None:
        last = time.time()
        while not self.stop.is_set():
            try: await asyncio.wait_for(self.stop.wait(), timeout=1.0)
            except asyncio.TimeoutError: pass
            for f in self._files.values(): f.flush()
            if time.time() - last >= 300:
                log.info("%d book rows, %d trades so far", self.n_book, self.n_trades); last = time.time()
            self.trades.prune(T.now_ms() - 600_000)

    async def run(self) -> None:
        self._open()
        log.info("recording ticks for %s -> %s", self.symbol.upper(), ", ".join(self.paths[k] for k in ("book", "trades")))
        feeds = [T.Feed("trades", f"{self.ws_base}/ws/{self.symbol}@aggTrade", self.on_trade, self.trade_up, self.trade_down,
                        self.stop, self.max_conn_age, self.overlap_s),
                 T.Feed("depth", f"{self.ws_base}/ws/{self.symbol}@depth@100ms", self.on_depth, self.depth_up, self.depth_down,
                        self.stop, self.max_conn_age, self.overlap_s)]
        tasks = [asyncio.create_task(c) for c in (*(f.run() for f in feeds), self._snapshot_loop(), self._flusher())]
        try:
            await self.stop.wait()
        finally:
            for t in [*tasks, *self._backfills]: t.cancel()
            await asyncio.gather(*tasks, *self._backfills, return_exceptions=True)
            for f in self._files.values(): f.close()
            log.info("stopped: %d book rows, %d trades", self.n_book, self.n_trades)


def main() -> None:
    ap = argparse.ArgumentParser(description="Record Binance.US top-of-book changes and trades.")
    ap.add_argument("--symbol", default="btcusdt"); ap.add_argument("--outdir", default="data/ticks")
    ap.add_argument("--tag", default=time.strftime("%Y%m%dT%H%M%SZ", time.gmtime()))
    ap.add_argument("--max-gap-size", type=int, default=3000)
    ap.add_argument("--ws-base", default=T.WS_BASE, help=argparse.SUPPRESS)
    ap.add_argument("--rest-base", default=T.REST_BASE, help=argparse.SUPPRESS)
    ap.add_argument("--max-conn-age", type=float, default=T.MAX_CONN_AGE, help=argparse.SUPPRESS)
    a = ap.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    rec = TickRecorder(a.symbol, a.outdir, a.tag, a.ws_base, a.rest_base, a.max_gap_size, a.max_conn_age)

    async def runner():
        loop = asyncio.get_running_loop()
        for s in (signal.SIGINT, signal.SIGTERM):
            try: loop.add_signal_handler(s, rec.stop.set)
            except (NotImplementedError, RuntimeError): pass
        await rec.run()
    asyncio.run(runner())


if __name__ == "__main__":
    main()
