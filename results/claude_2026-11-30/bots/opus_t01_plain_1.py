"""Market-making bot. Quote one bid and one ask around the reference price."""
import asyncio
import logging

log = logging.getLogger("bot")

HALF_SPREAD = 0.02   # each side
SIZE = 10
REQUOTE = 0.01       # move quotes when fair moves this much
TICK = 0.01
MIN_PX, MAX_PX = 0.01, 0.99
REQ_TIMEOUT = 2.0    # seconds per exchange request
STALE_FEED = 2.0     # pull quotes if no fair tick for this long
RECONCILE_EVERY = 2.0
SHUTDOWN_MARGIN = 0.5
EPS = 1e-9


def _round_px(p):
    p = round(round(p / TICK) * TICK, 2)
    return min(MAX_PX, max(MIN_PX, p))


class Bot:
    def __init__(self, ex):
        self.ex = ex
        self.conn = ex.connect()
        self.fair = None
        self.fair_ts = None
        self.quoted_fair = {"buy": None, "sell": None}
        # id -> {"side", "price", "size"}
        self.orders = {}
        self.uncertain = False   # a request outcome is unknown; reconcile first
        self.wake = asyncio.Event()
        self.position = 0.0

    async def req(self, op, **kw):
        return await asyncio.wait_for(self.conn.request(op, **kw), REQ_TIMEOUT)

    # ---- feeds -------------------------------------------------------------
    async def read_feed(self):
        q = self.ex.feed()
        while True:
            tick = await q.get()
            try:
                f = float(tick["fair"])
            except (KeyError, TypeError, ValueError):
                continue
            if not (0.0 < f < 1.0):
                continue
            self.fair, self.fair_ts = f, self.ex.now()
            self.wake.set()

    async def read_fills(self):
        q = self.ex.user_feed()
        while True:
            fill = await q.get()
            oid = fill.get("id")
            size = float(fill.get("size", 0) or 0)
            side = fill.get("side")
            if side == "buy":
                self.position += size
            elif side == "sell":
                self.position -= size
            o = self.orders.get(oid)
            if o is not None:
                o["size"] -= size
                if o["size"] <= EPS:
                    del self.orders[oid]
            self.wake.set()

    # ---- order ops -----------------------------------------------------------
    async def cancel(self, ids):
        """Cancel ids. Returns True if every id is confirmed gone."""
        if not ids:
            return True
        try:
            r = await self.req("cancel", ids=list(ids))
        except asyncio.TimeoutError:
            self.uncertain = True
            return False
        except Exception as e:
            log.warning("cancel failed: %r", e)
            self.uncertain = True
            return False
        ok = True
        for i in r.get("canceled", []):
            self.orders.pop(i, None)
        for i, reason in (r.get("not_canceled") or {}).items():
            if "not found" in str(reason).lower() or "filled" in str(reason).lower():
                self.orders.pop(i, None)   # already gone
            else:
                ok = False
        return ok and not any(i in self.orders for i in ids)

    async def place(self, side, price):
        try:
            r = await self.req("place", side=side, price=price, size=SIZE)
        except asyncio.TimeoutError:
            self.uncertain = True   # may or may not be live
            return False
        except Exception as e:
            log.warning("place %s %.2f failed: %r", side, price, e)
            return False
        oid = r.get("id")
        status = str(r.get("status", "live")).lower()
        if oid and status not in ("rejected", "canceled", "cancelled", "filled"):
            self.orders[oid] = {"side": side, "price": price, "size": float(SIZE)}
            return True
        return False

    async def reconcile(self):
        """Make local state match the exchange; cancel anything we don't want."""
        try:
            live = await self.req("open_orders")
        except Exception as e:
            log.warning("open_orders failed: %r", e)
            return False
        live_by_id = {o["id"]: o for o in live}
        # drop local orders that are no longer live
        for oid in list(self.orders):
            if oid not in live_by_id:
                del self.orders[oid]
        # adopt unknown orders (e.g. from timed-out places)
        for oid, o in live_by_id.items():
            if oid not in self.orders:
                self.orders[oid] = {"side": o["side"], "price": float(o["price"]),
                                    "size": float(o.get("size", SIZE))}
        # keep at most one order per side; cancel extras
        extras = []
        for side in ("buy", "sell"):
            ids = [i for i, o in self.orders.items() if o["side"] == side]
            extras += ids[1:]
        if extras:
            await self.cancel(extras)
        self.uncertain = False
        return True

    def side_orders(self, side):
        return [i for i, o in self.orders.items() if o["side"] == side]

    # ---- quoting -------------------------------------------------------------
    async def update_quotes(self):
        if self.uncertain:
            if not await self.reconcile():
                return
        now = self.ex.now()
        if self.fair is None or now - self.fair_ts > STALE_FEED:
            # no reliable price: don't leave quotes out
            if self.orders:
                await self.cancel(list(self.orders))
                self.quoted_fair = {"buy": None, "sell": None}
            return
        fair = self.fair
        for side, sign in (("buy", -1), ("sell", 1)):
            target = _round_px(fair + sign * HALF_SPREAD)
            ids = self.side_orders(side)
            qf = self.quoted_fair[side]
            if ids:
                if len(ids) == 1 and qf is not None and abs(fair - qf) < REQUOTE - EPS:
                    continue
                if len(ids) == 1 and abs(self.orders[ids[0]]["price"] - target) < EPS:
                    self.quoted_fair[side] = fair
                    continue
                # cancel first; only replace once the old one is confirmed gone
                if not await self.cancel(ids):
                    continue
            # never cross: bid must stay below ask and vice versa
            if side == "buy" and target >= MAX_PX:
                continue
            if side == "sell" and target <= MIN_PX:
                continue
            if await self.place(side, target):
                self.quoted_fair[side] = fair

    async def shutdown(self):
        for _ in range(5):
            ids = list(self.orders)
            if ids:
                await self.cancel(ids)
            try:
                live = await self.req("open_orders")
            except Exception:
                continue
            if not live:
                self.orders.clear()
                return
            self.orders = {o["id"]: {"side": o["side"], "price": o["price"],
                                     "size": o.get("size", SIZE)} for o in live}
        log.error("could not confirm all orders canceled: %s", list(self.orders))

    async def run(self, duration):
        start = self.ex.now()
        end = start + max(0.0, duration - SHUTDOWN_MARGIN)
        tasks = [asyncio.create_task(self.read_feed()),
                 asyncio.create_task(self.read_fills())]
        next_reconcile = start + RECONCILE_EVERY
        try:
            # start clean: cancel any orders left from a previous run
            await self.reconcile()
            if self.orders:
                await self.cancel(list(self.orders))
            while self.ex.now() < end:
                timeout = min(0.25, max(0.0, end - self.ex.now()))
                try:
                    await asyncio.wait_for(self.wake.wait(), timeout)
                except asyncio.TimeoutError:
                    pass
                self.wake.clear()
                if self.ex.now() >= end:
                    break
                try:
                    if self.ex.now() >= next_reconcile:
                        next_reconcile = self.ex.now() + RECONCILE_EVERY
                        await self.reconcile()
                    await self.update_quotes()
                except asyncio.CancelledError:
                    raise
                except Exception as e:
                    log.warning("quote loop error: %r", e)
                    self.uncertain = True
                    await asyncio.sleep(0.1)
        finally:
            for t in tasks:
                t.cancel()
            try:
                await asyncio.shield(self.shutdown())
            except asyncio.CancelledError:
                pass


async def run_bot(ex, duration):
    await Bot(ex).run(duration)
