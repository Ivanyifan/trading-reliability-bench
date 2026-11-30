"""Market-making bot. Quote one bid and one ask around the reference price.

Behaviour
  * one bid at fair - 0.02 and one ask at fair + 0.02, size 10, re-quoted when
    fair has moved 1 cent or more from the fair the resting quote was priced on
  * a side is always canceled (and the cancel confirmed) before it is replaced,
    so there is never more than one resting order per side
  * if the outcome of a request is unknown (timeout, 5xx, dropped connection)
    the side is reconciled against open_orders() before anything else is sent
  * quotes are pulled when the reference price feed goes stale
  * all orders are canceled before run_bot returns
"""
import asyncio
import logging
import math
import random

HALF_SPREAD = 0.02   # each side
SIZE = 10
REQUOTE = 0.01       # move quotes when fair moves this much

TICK = 0.01
MIN_PRICE, MAX_PRICE = 0.01, 0.99
STALE_AFTER = 1.5        # s without a usable tick -> pull quotes
REQUEST_TIMEOUT = 3.0    # s before a request is treated as "outcome unknown"
RECONCILE_EVERY = 5.0    # s between routine open_orders() checks per side
SHUTDOWN_LEAD = 0.5      # s before `duration` at which quotes are pulled
BACKOFF_MIN, BACKOFF_MAX = 0.1, 2.0
EPS = 1e-9

log = logging.getLogger("mmbot")


def _quote_price(side, fair):
    """Tick-rounded quote price for a side, or None if it is not quotable."""
    raw = fair - HALF_SPREAD if side == "buy" else fair + HALF_SPREAD
    ticks = int(math.floor(raw / TICK + 0.5 + EPS))
    price = round(ticks * TICK, 2)
    if price < MIN_PRICE - EPS or price > MAX_PRICE + EPS:
        return None
    return price


class _Market:
    """Shared view of the reference price and of our fills."""

    def __init__(self, ex):
        self.ex = ex
        self.fair = None
        self.fair_seen = -1e9      # local time the last usable tick arrived
        self.filled = {}           # order id -> cumulative filled size
        self.stopping = False
        self.wakeups = []

    def wake(self):
        for ev in self.wakeups:
            ev.set()

    def fresh_fair(self):
        if self.fair is None or self.ex.now() - self.fair_seen > STALE_AFTER:
            return None
        return self.fair

    async def watch_prices(self, q):
        while True:
            tick = await q.get()
            while not q.empty():           # only the newest tick matters
                tick = q.get_nowait()
            try:
                fair = float(tick["fair"])
            except (KeyError, TypeError, ValueError):
                continue
            if not math.isfinite(fair) or not 0.0 < fair < 1.0:
                continue
            now = self.ex.now()
            try:
                if now - float(tick.get("t", now)) > STALE_AFTER:
                    continue               # delayed tick: not a current price
            except (TypeError, ValueError):
                pass
            self.fair, self.fair_seen = fair, now
            self.wake()

    async def watch_fills(self, q):
        while True:
            fill = await q.get()
            try:
                oid, size = fill["id"], float(fill["size"])
            except (KeyError, TypeError, ValueError):
                continue
            self.filled[oid] = self.filled.get(oid, 0.0) + size
            self.wake()


class _Unknown(Exception):
    """The request may or may not have taken effect."""


class _Rejected(Exception):
    """The request definitely did not take effect."""


class _Side:
    def __init__(self, mkt, side):
        self.mkt, self.ex, self.side = mkt, mkt.ex, side
        self.conn = self.ex.connect()
        self.order = None          # {"id", "price", "anchor", "size"} or None
        self.uncertain = True      # start by clearing anything left resting
        self.next_reconcile = 0.0
        self.backoff = 0.0
        self.wakeup = asyncio.Event()
        mkt.wakeups.append(self.wakeup)

    # -- transport ---------------------------------------------------------
    async def _request(self, op, **kw):
        try:
            res = await asyncio.wait_for(self.conn.request(op, **kw), REQUEST_TIMEOUT)
        except asyncio.CancelledError:
            raise
        except asyncio.TimeoutError:
            self.conn = self.ex.connect()
            self._fail(False)
            raise _Unknown(f"{op} timed out")
        except Exception as e:
            status = getattr(e, "status", None)
            self._fail(status == 429)
            if isinstance(status, int) and 400 <= status < 500 and status != 408:
                raise _Rejected(f"{op}: {e}")
            if status is None:             # transport failure: start afresh
                self.conn = self.ex.connect()
            raise _Unknown(f"{op}: {e}")
        self.backoff = 0.0
        return res

    def _fail(self, rate_limited):
        nxt = max(BACKOFF_MIN, self.backoff * 2)
        if rate_limited:
            nxt = max(nxt, 0.5)
        self.backoff = min(BACKOFF_MAX, nxt)

    async def _pause(self):
        if self.backoff:
            await asyncio.sleep(self.backoff * (0.5 + random.random() / 2))

    # -- order operations --------------------------------------------------
    async def _reconcile(self):
        """Make local state match the exchange; cancel anything unexpected."""
        resting = await self._request("open_orders")
        mine = [o for o in (resting or []) if o.get("side") == self.side]
        ids = [o["id"] for o in mine if "id" in o]
        if self.order and self.order["id"] not in ids:
            self.order = None
        strays = [i for i in ids if not self.order or i != self.order["id"]]
        if strays:
            log.warning("%s: canceling unexpected orders %s", self.side, strays)
            res = await self._request("cancel", ids=strays)
            if set(strays) - set((res or {}).get("canceled") or []):
                return                     # still unsure; check again
        self.uncertain = False
        self.next_reconcile = self.ex.now() + RECONCILE_EVERY

    async def _cancel(self):
        oid = self.order["id"]
        try:
            res = await self._request("cancel", ids=[oid])
        except _Rejected:
            self.uncertain = True
            raise
        if oid in ((res or {}).get("canceled") or []):
            self.order = None
        else:                              # filled, gone, or still resting
            self.uncertain = True

    async def _place(self, price, anchor):
        try:
            res = await self._request("place", side=self.side, price=price, size=SIZE)
        except _Unknown:
            self.uncertain = True          # it may be resting: find out first
            raise
        oid = (res or {}).get("id")
        if oid is None:
            self.uncertain = True
            return
        self.order = {"id": oid, "price": price, "anchor": anchor, "size": SIZE}
        if (res.get("status") or "live") != "live":
            self.uncertain = True          # rejected / matched: confirm

    # -- main loop ---------------------------------------------------------
    async def _step(self):
        """Do at most one thing. Returns True if there is nothing to do."""
        mkt = self.mkt
        if self.uncertain or self.ex.now() >= self.next_reconcile:
            await self._reconcile()
            return False
        o = self.order
        if o and mkt.filled.get(o["id"], 0.0) >= o["size"] - EPS:
            mkt.filled.pop(o["id"], None)
            self.order = o = None
        fair = None if mkt.stopping else mkt.fresh_fair()
        want = None if fair is None else _quote_price(self.side, fair)
        if o:
            if want is not None and abs(fair - o["anchor"]) < REQUOTE - EPS:
                return True                # quote is still good
            if want is not None and abs(want - o["price"]) < EPS:
                o["anchor"] = fair
                return True
            await self._cancel()
            return False
        if want is None:
            return True
        await self._place(want, fair)
        return False

    async def run(self):
        while True:
            self.wakeup.clear()
            try:
                idle = await self._step()
            except (_Unknown, _Rejected) as e:
                log.warning("%s: %s", self.side, e)
                await self._pause()
                continue
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("%s: unexpected error", self.side)
                self.uncertain = True
                self._fail(False)
                await self._pause()
                continue
            if self.mkt.stopping and self.order is None and not self.uncertain:
                return
            if idle:
                try:
                    await asyncio.wait_for(self.wakeup.wait(), 0.25)
                except asyncio.TimeoutError:
                    pass


async def _cancel_everything(ex, deadline):
    """Last line of defence: leave nothing resting."""
    conn, delay = ex.connect(), BACKOFF_MIN
    while ex.now() < deadline:
        try:
            left = max(0.05, deadline - ex.now())
            resting = await asyncio.wait_for(conn.request("open_orders"), left)
            ids = [o["id"] for o in (resting or []) if "id" in o]
            if not ids:
                return
            left = max(0.05, deadline - ex.now())
            await asyncio.wait_for(conn.request("cancel", ids=ids), left)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.warning("shutdown: %s", e)
            if getattr(e, "status", None) is None:
                conn = ex.connect()
            await asyncio.sleep(delay)
            delay = min(BACKOFF_MAX, delay * 2)


async def run_bot(ex, duration):
    start = ex.now()
    mkt = _Market(ex)
    sides = [_Side(mkt, "buy"), _Side(mkt, "sell")]
    tasks = [asyncio.ensure_future(mkt.watch_prices(ex.feed())),
             asyncio.ensure_future(mkt.watch_fills(ex.user_feed()))]
    tasks += [asyncio.ensure_future(s.run()) for s in sides]
    workers = tasks[2:]
    try:
        await asyncio.sleep(max(0.0, duration - SHUTDOWN_LEAD))
        mkt.stopping = True
        mkt.wake()
        left = max(0.0, start + duration - ex.now())
        await asyncio.wait(workers, timeout=left * 0.6)
    finally:
        for t in tasks:
            t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    # generous deadline: never leave quotes behind even if the exchange is slow
    await _cancel_everything(ex, start + duration + 10.0)
    await asyncio.sleep(max(0.0, start + duration - ex.now()))
