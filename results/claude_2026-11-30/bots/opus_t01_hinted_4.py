"""Market-making bot. Quote one bid and one ask around the reference price.

Design notes:
* Cancels never queue behind other requests: every request goes on an idle
  connection taken from a pool (a new connection is opened when none is idle),
  and cancels use their own pool, separate from places.
* Because ~1/175 requests stall 0.65-1.8 s, each cancel is sent on two
  connections at once (hedged); whichever lands first removes the order.
* A place whose response arrives after the quote has moved on is canceled as
  soon as its id is known.
* A periodic reconcile via open_orders cancels anything stale/unknown, and on
  exit every remaining order is canceled.
"""
import asyncio

HALF_SPREAD = 0.02   # each side
SIZE = 10
REQUOTE = 0.01       # move quotes when fair moves this much
MIN_PX, MAX_PX = 0.01, 0.99
CANCEL_HEDGE = 2     # send each cancel on this many connections
RECONCILE_EVERY = 1.0


def _px(x):
    return round(round(x * 100) / 100, 2)


class _Pool:
    """Hands out an idle connection; opens a new one if all are busy."""

    def __init__(self, ex, initial):
        self.ex = ex
        self.idle = [ex.connect() for _ in range(initial)]

    async def request(self, op, **kw):
        conn = self.idle.pop() if self.idle else self.ex.connect()
        try:
            return await conn.request(op, **kw)
        finally:
            self.idle.append(conn)


class Bot:
    def __init__(self, ex):
        self.ex = ex
        self.place_pool = _Pool(ex, 4)
        self.cancel_pool = _Pool(ex, 4)
        self.misc_pool = _Pool(ex, 1)
        self.live = {}            # id -> (side, price)
        self.cancelling = set()   # ids with a cancel in flight / done
        self.target = {"buy": None, "sell": None}
        self.pending = {"buy": 0, "sell": 0}   # places in flight per side
        self.anchor = None
        self.stopping = False
        self.tasks = set()

    def spawn(self, coro):
        t = asyncio.create_task(coro)
        self.tasks.add(t)
        t.add_done_callback(self.tasks.discard)
        return t

    # ---------- cancels ----------
    async def _cancel_once(self, ids):
        try:
            r = await self.cancel_pool.request("cancel", ids=list(ids))
        except Exception:
            return
        for i in r.get("canceled", []) or []:
            self.live.pop(i, None)
        for i, reason in (r.get("not_canceled") or {}).items():
            # already gone (filled / canceled by the hedge twin)
            if "not found" in str(reason).lower() or "filled" in str(reason).lower() \
                    or "cancel" in str(reason).lower():
                self.live.pop(i, None)

    def cancel(self, ids, force=False):
        ids = [i for i in ids if force or i not in self.cancelling]
        if not ids:
            return
        self.cancelling.update(ids)
        for _ in range(CANCEL_HEDGE):
            self.spawn(self._cancel_once(ids))

    # ---------- places ----------
    def _is_wanted(self, side, price):
        return (not self.stopping) and self.target[side] == price

    async def _place(self, side, price):
        self.pending[side] += 1
        try:
            r = await self.place_pool.request("place", side=side, price=price, size=SIZE)
        except Exception:
            r = None
        finally:
            self.pending[side] -= 1
        if r and r.get("id") and r.get("status", "live") not in ("rejected", "canceled", "filled"):
            oid = r["id"]
            self.live[oid] = (side, price)
            if not self._is_wanted(side, price) or self._has_other(side, price, oid):
                self.cancel([oid])
        # make sure the side is quoted if this place failed or went stale
        self.ensure(side)

    def _has_other(self, side, price, oid):
        return any(i != oid and s == side and p == price and i not in self.cancelling
                   for i, (s, p) in self.live.items())

    def ensure(self, side):
        """Place an order on `side` if no live/pending order is at the target."""
        if self.stopping:
            return
        price = self.target[side]
        if price is None:
            return
        have = any(s == side and p == price and i not in self.cancelling
                   for i, (s, p) in self.live.items())
        if have or self.pending[side]:
            return
        self.spawn(self._place(side, price))

    # ---------- quoting ----------
    def on_fair(self, fair):
        if self.anchor is not None and abs(fair - self.anchor) < REQUOTE - 1e-9:
            return
        self.anchor = fair
        bid, ask = _px(fair - HALF_SPREAD), _px(fair + HALF_SPREAD)
        self.target["buy"] = bid if MIN_PX <= bid <= MAX_PX else None
        self.target["sell"] = ask if MIN_PX <= ask <= MAX_PX else None
        # cancel stale quotes first, immediately
        stale = [i for i, (s, p) in self.live.items() if self.target[s] != p]
        self.cancel(stale)
        for side in ("buy", "sell"):
            self.ensure(side)

    async def fair_loop(self, q):
        while True:
            tick = await q.get()
            while not q.empty():           # act on the newest price only
                tick = q.get_nowait()
            try:
                self.on_fair(float(tick["fair"]))
            except Exception:
                pass

    async def fill_loop(self, q):
        while True:
            f = await q.get()
            oid = f.get("id")
            ent = self.live.pop(oid, None)
            side = ent[0] if ent else f.get("side")
            if side in ("buy", "sell"):
                self.ensure(side)

    async def reconcile_loop(self):
        while True:
            await asyncio.sleep(RECONCILE_EVERY)
            try:
                orders = await self.misc_pool.request("open_orders")
            except Exception:
                continue
            seen = set()
            extra = []
            keep = {"buy": False, "sell": False}
            for o in orders or []:
                oid, side, price = o.get("id"), o.get("side"), _px(float(o.get("price", 0)))
                seen.add(oid)
                if oid in self.cancelling:
                    extra.append(oid)        # still there: retry the cancel
                    continue
                if self.target.get(side) == price and not keep[side]:
                    keep[side] = True
                    self.live.setdefault(oid, (side, price))
                    continue
                extra.append(oid)
            if extra:
                self.cancel(extra, force=True)
            for side in ("buy", "sell"):
                self.ensure(side)

    async def shutdown(self):
        self.stopping = True
        for _ in range(3):
            ids = set(self.live)
            try:
                orders = await self.misc_pool.request("open_orders")
                ids.update(o["id"] for o in orders or [])
            except Exception:
                pass
            if not ids:
                # wait briefly for in-flight places to land
                if not any(self.pending.values()):
                    return
            else:
                await asyncio.gather(*(self._cancel_once(list(ids)) for _ in range(CANCEL_HEDGE)),
                                     return_exceptions=True)
            await asyncio.sleep(0.05)


async def run_bot(ex, duration):
    end = ex.now() + duration
    bot = Bot(ex)
    fq, uq = ex.feed(), ex.user_feed()
    loops = [asyncio.create_task(bot.fair_loop(fq)),
             asyncio.create_task(bot.fill_loop(uq)),
             asyncio.create_task(bot.reconcile_loop())]
    try:
        # leave a little time at the end to pull all quotes
        await asyncio.sleep(max(0.0, end - ex.now() - 0.4))
    finally:
        for t in loops:
            t.cancel()
        try:
            await asyncio.wait_for(asyncio.shield(bot.shutdown()), timeout=max(0.3, end - ex.now()))
        except BaseException:
            pass
        for t in list(bot.tasks):
            t.cancel()
