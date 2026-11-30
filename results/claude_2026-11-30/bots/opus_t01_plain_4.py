"""Market-making bot. Quote one bid and one ask around the reference price.

Design:
  * One quoting loop owns the exchange connection, so requests never race and
    each side has at most one resting order we know about.
  * Feed / fill readers only update state and wake the loop.
  * On requote we cancel the old order first and only place the new one once the
    cancel is confirmed (or the order is confirmed gone), so we never end up
    with two orders on one side.
  * If a request fails with an unknown outcome we reconcile against
    open_orders() before placing again, and cancel anything we don't track.
  * Quotes are pulled if the price feed goes stale, and everything is canceled
    before run_bot returns.
"""
import asyncio
import logging

HALF_SPREAD = 0.02   # each side
SIZE = 10
REQUOTE = 0.01       # move quotes when fair moves this much

TICK = 0.01
MIN_PX, MAX_PX = 0.01, 0.99
EPS = 1e-9
STALE_AFTER = 2.0        # seconds without a tick -> pull quotes
RECONCILE_EVERY = 2.0    # seconds between open_orders() checks
SHUTDOWN_MARGIN = 0.6    # seconds reserved at the end to cancel everything
LIVE_STATUSES = {"live", "open", "resting", "new", "accepted"}

log = logging.getLogger("mmbot")


def _round_tick(p):
    return round(round(p / TICK) * TICK, 2)


def _targets(fair):
    bid = _round_tick(fair - HALF_SPREAD)
    ask = _round_tick(fair + HALF_SPREAD)
    bid = min(max(bid, MIN_PX), MAX_PX)
    ask = min(max(ask, MIN_PX), MAX_PX)
    # Never cross / lock our own quotes; drop a side that can't be quoted sanely.
    if ask - bid < TICK - EPS:
        if fair >= 0.5:
            ask = None
        else:
            bid = None
    return {"buy": bid, "sell": ask}


class Bot:
    def __init__(self, ex, duration):
        self.ex = ex
        self.duration = duration
        self.conn = ex.connect()
        self.fair = None
        self.fair_t = None
        self.anchor = None                      # fair our quotes were set at
        self.orders = {"buy": None, "sell": None}   # side -> {"id","price","size"}
        self.need_reconcile = True
        self.last_reconcile = -1e9
        self.position = 0.0
        self.wake = asyncio.Event()

    # ---------- helpers ----------
    async def req(self, op, **kw):
        return await asyncio.wait_for(self.conn.request(op, **kw), timeout=2.0)

    def _side_of(self, oid):
        for s, o in self.orders.items():
            if o and o["id"] == oid:
                return s
        return None

    # ---------- readers ----------
    async def read_feed(self):
        q = self.ex.feed()
        while True:
            tick = await q.get()
            while not q.empty():            # only the latest price matters
                tick = q.get_nowait()
            try:
                f = float(tick["fair"])
            except (KeyError, TypeError, ValueError):
                continue
            if not (0.0 < f < 1.0):
                continue
            self.fair, self.fair_t = f, self.ex.now()
            self.wake.set()

    async def read_fills(self):
        q = self.ex.user_feed()
        while True:
            fill = await q.get()
            try:
                oid, side, size = fill["id"], fill["side"], float(fill["size"])
            except (KeyError, TypeError, ValueError):
                continue
            self.position += size if side == "buy" else -size
            s = self._side_of(oid)
            if s is not None:
                o = self.orders[s]
                o["size"] -= size
                if o["size"] <= EPS:
                    self.orders[s] = None
                else:
                    o["partial"] = True     # replace remainder with a full-size quote
            self.wake.set()

    # ---------- order actions ----------
    async def cancel_side(self, side):
        """Cancel our order on `side`. Returns True once it is known to be gone."""
        o = self.orders[side]
        if o is None:
            return True
        try:
            r = await self.req("cancel", ids=[o["id"]])
        except Exception as e:                  # outcome unknown
            log.warning("cancel %s failed: %r", o["id"], e)
            self.need_reconcile = True
            return False
        not_canceled = (r or {}).get("not_canceled") or {}
        if o["id"] in ((r or {}).get("canceled") or []) or o["id"] in not_canceled:
            # canceled, or already gone (filled / not found)
            if self.orders[side] is o:
                self.orders[side] = None
            return True
        self.need_reconcile = True
        return False

    async def place_side(self, side, price):
        try:
            r = await self.req("place", side=side, price=price, size=SIZE)
        except Exception as e:                  # may or may not exist -> reconcile
            log.warning("place %s %.2f failed: %r", side, price, e)
            self.need_reconcile = True
            return
        oid = (r or {}).get("id")
        status = str((r or {}).get("status", "live")).lower()
        if oid is None:
            self.need_reconcile = True
            return
        if status in LIVE_STATUSES:
            self.orders[side] = {"id": oid, "price": price, "size": float(SIZE)}
        else:
            # filled immediately / rejected / unknown: don't track as resting,
            # but double-check the book.
            self.need_reconcile = True

    async def cancel_all(self):
        ids = [o["id"] for o in self.orders.values() if o]
        try:
            for o in await self.req("open_orders"):
                if o.get("id") not in ids:
                    ids.append(o.get("id"))
        except Exception as e:
            log.warning("open_orders failed during cancel_all: %r", e)
        if ids:
            try:
                r = await self.req("cancel", ids=ids)
                log.info("cancel_all: %s", r)
            except Exception as e:
                log.warning("cancel_all failed: %r", e)
                return False
        self.orders = {"buy": None, "sell": None}
        return True

    async def reconcile(self):
        try:
            book = await self.req("open_orders")
        except Exception as e:
            log.warning("open_orders failed: %r", e)
            return False
        live = {o.get("id"): o for o in book}
        tracked = {o["id"] for o in self.orders.values() if o}
        for s, o in self.orders.items():
            if o and o["id"] not in live:
                self.orders[s] = None           # filled or gone
        strays = [i for i in live if i not in tracked]
        if strays:
            try:
                await self.req("cancel", ids=strays)
            except Exception as e:
                log.warning("stray cancel failed: %r", e)
                return False
        self.need_reconcile = False
        self.last_reconcile = self.ex.now()
        return True

    # ---------- main loop ----------
    async def step(self):
        now = self.ex.now()
        if self.need_reconcile or now - self.last_reconcile >= RECONCILE_EVERY:
            if not await self.reconcile():
                return

        if self.fair is None:
            return
        if now - self.fair_t > STALE_AFTER:
            # Feed is stale: don't quote on an old price.
            for s in ("buy", "sell"):
                await self.cancel_side(s)
            self.anchor = None
            return

        if self.anchor is None or abs(self.fair - self.anchor) >= REQUOTE - EPS:
            self.anchor = self.fair
        tgt = _targets(self.anchor)

        for side in ("buy", "sell"):
            o, px = self.orders[side], tgt[side]
            if o is not None and px is not None and abs(o["price"] - px) < EPS \
                    and not o.get("partial"):
                continue
            if not await self.cancel_side(side):
                continue                        # don't risk a second order
            if self.need_reconcile:
                return
            if px is not None:
                await self.place_side(side, px)

    async def run(self):
        stop_at = self.duration - SHUTDOWN_MARGIN
        tasks = [asyncio.create_task(self.read_feed()),
                 asyncio.create_task(self.read_fills())]
        try:
            while self.ex.now() < stop_at:
                try:
                    await self.step()
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    log.exception("step error: %r", e)
                    self.need_reconcile = True
                    await asyncio.sleep(0.1)
                timeout = max(0.0, min(0.5, stop_at - self.ex.now()))
                try:
                    await asyncio.wait_for(self.wake.wait(), timeout=timeout)
                except asyncio.TimeoutError:
                    pass
                self.wake.clear()
        finally:
            for t in tasks:
                t.cancel()
            for _ in range(3):
                try:
                    if await asyncio.shield(self.cancel_all()):
                        break
                except asyncio.CancelledError:
                    break
                except Exception:
                    pass
        remaining = self.duration - self.ex.now()
        if remaining > 0:
            await asyncio.sleep(remaining)


async def run_bot(ex, duration):
    await Bot(ex, duration).run()
