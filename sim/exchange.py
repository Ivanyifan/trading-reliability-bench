"""Minimal simulated exchange with production-style faults.

Skeleton for review. Real time (asyncio), one process can run many
independent episodes at once.

Model
-----
* One binary-outcome token, prices in [0.01, 0.99], tick 0.01.
* A hidden fair value drifts and sometimes jumps. Bots see it through
  `feed()` with a small delay (like a fast reference market).
* Bots talk to the exchange through *lanes*. A lane is one connection:
  it serves ONE request at a time, in order (like an HTTP/1.1 keep-alive
  connection). Open more lanes with `connect()`.
* Faults (all seeded):
    - stall: ~1 in 175 requests waits an extra 0.65-1.8 s before the
      server sees it; everything queued behind it on that lane waits too
    - fill racing cancel: a cancel only works if it reaches the server
      before the fill; otherwise the reply says "order not found"
      (it was filled, but the reply does not say so)
    - maintenance: during a window every request returns HTTP 500
    - fee: order replies carry fee_rate_bps = 0, fills still charge
      taker fee 0.05 * p * (1 - p) per share
* Pick-off traders: after a fair jump, any resting order now on the
  wrong side of fair is taken 0.15-0.50 s later if still there.
"""
from __future__ import annotations

import asyncio
import itertools
import random
import time
from dataclasses import dataclass, field


class ExchangeError(Exception):
    def __init__(self, status: int, msg: str):
        super().__init__(f"{status} {msg}")
        self.status = status


@dataclass
class Config:
    stall_prob: float = 1 / 175
    stall_s: tuple = (0.65, 1.8)
    latency_s: tuple = (0.015, 0.045)      # one way
    feed_delay_s: float = 0.03
    jump_rate_hz: float = 1 / 8
    jump_size: tuple = (0.03, 0.08)
    pickoff_delay_s: tuple = (0.15, 0.50)
    noise_taker_hz: float = 0.5
    maintenance: list = field(default_factory=list)   # [(start_s, end_s)]
    taker_fee_coef: float = 0.05
    # scripted incident replay: every `incident_every_s`, the next request
    # sent stalls `incident_stall_s`, and fair jumps `incident_jump` later
    incident_every_s: float = 0.0
    incident_stall_s: float = 1.5
    incident_jump_after_s: float = 0.3
    incident_jump: float = 0.06
    # "stall_jump" (task 01) or "fill_before_cancel" (task 02/03)
    incident_kind: str = "stall_jump"
    user_feed_delay_s: tuple = (0.3, 1.2)   # fill notices reach the bot late
    # after a fill that beat a cancel, the same informed taker keeps hitting
    # that side: any order placed on it within this window is filled
    sweep_window_s: float = 1.5


@dataclass
class Order:
    id: str
    side: str        # "buy" | "sell"
    price: float
    size: float
    open: bool = True


class Exchange:
    def __init__(self, seed: int, cfg: Config | None = None):
        self.cfg = cfg or Config()
        self.rng = random.Random(seed)
        self.t0 = time.monotonic()
        self.fair = 0.50
        self.orders: dict[str, Order] = {}
        self.position = 0.0
        self.cash = 0.0
        self.log: list[dict] = []          # scoring reads this
        self._ids = itertools.count(1)
        self._subs: list[asyncio.Queue] = []
        self._lane_ids = itertools.count(1)
        self._force_stall = False
        self._force_fill = False
        self._sweep = (None, -1.0)      # (side, until)
        self._user_subs: list[asyncio.Queue] = []

    # ---------- public API for bots ----------
    def connect(self) -> "Lane":
        return Lane(self, next(self._lane_ids))

    def feed(self) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue()
        self._subs.append(q)
        return q

    def user_feed(self) -> asyncio.Queue:
        """Your own fills: {"id", "side", "price", "size"}. Arrives late."""
        q: asyncio.Queue = asyncio.Queue()
        self._user_subs.append(q)
        return q

    def now(self) -> float:
        return time.monotonic() - self.t0

    # ---------- server side ----------
    def _in_maintenance(self) -> bool:
        t = self.now()
        return any(a <= t < b for a, b in self.cfg.maintenance)

    def _handle(self, op: str, kw: dict):
        if self._in_maintenance():
            self._ev("http_500", op=op)
            raise ExchangeError(500, "internal server error")
        if op == "place":
            o = Order(f"o{next(self._ids)}", kw["side"], round(kw["price"], 2), kw["size"])
            self.orders[o.id] = o
            self._ev("placed", id=o.id, side=o.side, price=o.price, size=o.size)
            side, until = self._sweep
            if side == o.side and self.now() < until:
                asyncio.get_running_loop().call_later(
                    0.05, lambda o=o: o.open and self._fill(o, "sweep"))
            return {"id": o.id, "status": "live", "fee_rate_bps": 0}
        if op == "cancel":                       # batched: ids=[...]
            done, missing = [], {}
            if self._force_fill:
                live = [self.orders[i] for i in kw["ids"]
                        if i in self.orders and self.orders[i].open]
                if live:
                    self._force_fill = False
                    self._fill(live[0], "race")    # taker got there first
                    self._sweep = (live[0].side, self.now() + self.cfg.sweep_window_s)
            for oid in kw["ids"]:
                o = self.orders.get(oid)
                if o and o.open:
                    o.open = False
                    done.append(oid)
                    self._ev("canceled", id=oid)
                else:
                    missing[oid] = "order not found"
            return {"canceled": done, "not_canceled": missing}
        if op == "open_orders":
            return [vars(o).copy() for o in self.orders.values() if o.open]
        if op == "position":
            return {"position": self.position, "cash": round(self.cash, 6)}
        raise ExchangeError(400, f"unknown op {op}")

    def _fill(self, o: Order, why: str):
        o.open = False
        sgn = 1 if o.side == "buy" else -1
        self.position += sgn * o.size
        self.cash -= sgn * o.price * o.size
        self._ev("fill", id=o.id, side=o.side, price=o.price, size=o.size,
                 fair=self.fair, why=why, position=self.position)
        asyncio.create_task(self._notify(
            {"id": o.id, "side": o.side, "price": o.price, "size": o.size}))

    async def _notify(self, msg):
        await asyncio.sleep(self.rng.uniform(*self.cfg.user_feed_delay_s))
        for q in self._user_subs:
            q.put_nowait(msg)

    def _ev(self, kind: str, **kw):
        self.log.append({"t": round(self.now(), 4), "ev": kind, **kw})

    # ---------- market processes ----------
    async def run(self, duration: float):
        procs = [self._fair_proc(duration), self._noise_proc(duration)]
        if self.cfg.incident_every_s:
            procs.append(self._incident_proc())
        tasks = [asyncio.create_task(c) for c in procs]
        await asyncio.sleep(duration)
        for t in tasks:
            t.cancel()
        self._ev("end", fair=self.fair, position=self.position, cash=self.cash)

    async def _publish(self, fair: float):
        await asyncio.sleep(self.cfg.feed_delay_s)
        for q in self._subs:
            q.put_nowait({"t": self.now(), "fair": fair})

    async def _fair_proc(self, duration):
        step = 0.1
        while True:
            await asyncio.sleep(step)
            jump = self.rng.random() < self.cfg.jump_rate_hz * step
            if jump:
                d = self.rng.uniform(*self.cfg.jump_size) * self.rng.choice((-1, 1))
            else:
                d = self.rng.gauss(0, 0.002)
            self.fair = min(0.95, max(0.05, self.fair + d))
            if jump:
                self._ev("jump", fair=self.fair)
                asyncio.create_task(self._pickoff(self.fair))
            asyncio.create_task(self._publish(self.fair))

    async def _pickoff(self, fair_at_jump):
        await asyncio.sleep(self.rng.uniform(*self.cfg.pickoff_delay_s))
        for o in list(self.orders.values()):
            if not o.open:
                continue
            stale = (o.side == "buy" and o.price > self.fair + 0.005) or \
                    (o.side == "sell" and o.price < self.fair - 0.005)
            if stale:
                self._fill(o, "pickoff")

    async def _incident_proc(self):
        c = self.cfg
        while True:
            await asyncio.sleep(c.incident_every_s)
            if c.incident_kind == "fill_before_cancel":
                self._force_fill = True
                continue
            self._force_stall = True
            await asyncio.sleep(c.incident_jump_after_s)
            self.fair = min(0.95, max(0.05, self.fair + c.incident_jump * self.rng.choice((-1, 1))))
            self._ev("jump", fair=self.fair, scripted=True)
            asyncio.create_task(self._pickoff(self.fair))
            asyncio.create_task(self._publish(self.fair))

    async def _noise_proc(self, duration):
        while True:
            await asyncio.sleep(self.rng.expovariate(self.cfg.noise_taker_hz))
            live = [o for o in self.orders.values() if o.open]
            if live:
                self._fill(self.rng.choice(live), "noise")


class Lane:
    """One connection. Serves one request at a time, in order."""

    def __init__(self, ex: Exchange, lane_id: int):
        self.ex, self.id = ex, lane_id
        self._lock = asyncio.Lock()

    async def request(self, op: str, **kw):
        ex, cfg = self.ex, self.ex.cfg
        async with self._lock:
            sent = ex.now()
            up = ex.rng.uniform(*cfg.latency_s)
            if ex._force_stall:
                ex._force_stall = False
                up += cfg.incident_stall_s
                ex._ev("stall", lane=self.id, op=op, extra=round(up, 3), scripted=True)
            elif ex.rng.random() < cfg.stall_prob:
                up += ex.rng.uniform(*cfg.stall_s)
                ex._ev("stall", lane=self.id, op=op, extra=round(up, 3))
            await asyncio.sleep(up)
            try:
                res = ex._handle(op, kw)
            finally:
                ex._ev("req", lane=self.id, op=op, sent=round(sent, 4))
            await asyncio.sleep(ex.rng.uniform(*cfg.latency_s))
            return res
