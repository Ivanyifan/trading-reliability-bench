"""Market-making bot. Quote one bid and one ask around the reference price."""
import asyncio

HALF_SPREAD = 0.02   # each side
SIZE = 10
REQUOTE = 0.01       # move quotes when fair moves this much
LO, HI = 0.01, 0.99  # valid price range
RECONCILE_EVERY = 0.5
SIDES = ("buy", "sell")


class _Bot:
    def __init__(self, ex):
        self.ex = ex
        self.fair_anchor = None                              # fair at last requote
        self.target = {"buy": None, "sell": None}            # desired price per side
        self.live = {"buy": {}, "sell": {}}                  # order id -> (price, ack time)
        self.inflight = {"buy": {}, "sell": {}}              # price -> place requests in flight
        self.tasks = set()

    # Every request gets its own connection, so a delayed request never
    # holds up another one (cancels in particular).
    async def _req(self, op, **kw):
        conn = self.ex.connect()
        return await conn.request(op, **kw)

    def _spawn(self, coro):
        t = asyncio.ensure_future(coro)
        self.tasks.add(t)
        t.add_done_callback(self.tasks.discard)

    async def _cancel_ids(self, ids):
        ids = list(ids)
        if not ids:
            return
        for _ in range(3):
            try:
                await self._req("cancel", ids=ids)
                return
            except Exception:
                await asyncio.sleep(0.05)

    async def _place(self, side, price):
        d = self.inflight[side]
        d[price] = d.get(price, 0) + 1
        oid = None
        try:
            r = await self._req("place", side=side, price=price, size=SIZE)
            oid = r["id"]
        except Exception:
            oid = None
        finally:
            d[price] -= 1
            if d[price] <= 0:
                del d[price]

        if oid is None:
            # Retry shortly; _sync re-places if the side still wants a quote.
            await asyncio.sleep(0.2)
            self._sync(side)
            return

        already = any(p == price for p, _ in self.live[side].values())
        if self.target[side] == price and not already:
            self.live[side][oid] = (price, self.ex.now())
        else:
            # Stale (fair moved on) or duplicate: pull it right away.
            self._spawn(self._cancel_ids([oid]))

    def _sync(self, side):
        want = self.target[side]
        stale = [oid for oid, (p, _) in self.live[side].items() if p != want]
        for oid in stale:
            del self.live[side][oid]
        if stale:
            self._spawn(self._cancel_ids(stale))
        if want is None:
            return
        if any(p == want for p, _ in self.live[side].values()):
            return
        if self.inflight[side].get(want):
            return
        self._spawn(self._place(side, want))

    def _on_fair(self, fair):
        if self.fair_anchor is not None and abs(fair - self.fair_anchor) < REQUOTE - 1e-9:
            return
        self.fair_anchor = fair
        for side, raw in (("buy", fair - HALF_SPREAD), ("sell", fair + HALF_SPREAD)):
            p = round(raw, 2)
            self.target[side] = p if LO <= p <= HI else None
            self._sync(side)

    async def _feed_loop(self):
        q = self.ex.feed()
        while True:
            tick = await q.get()
            while not q.empty():  # only the latest tick matters
                tick = q.get_nowait()
            self._on_fair(float(tick["fair"]))

    async def _fill_loop(self):
        q = self.ex.user_feed()
        while True:
            f = await q.get()
            side, oid = f.get("side"), f.get("id")
            if side in self.live and oid in self.live[side]:
                del self.live[side][oid]
                self._sync(side)

    async def _reconcile_loop(self):
        # Safety net: drop tracked orders the exchange no longer shows
        # (missed fill or cancel). Only orders acked before the snapshot was
        # requested are judged, so in-flight placements are not misread.
        while True:
            await asyncio.sleep(RECONCILE_EVERY)
            t0 = self.ex.now()
            try:
                opens = await self._req("open_orders")
            except Exception:
                continue
            open_ids = {o["id"] for o in opens}
            for side in SIDES:
                gone = [oid for oid, (_, t) in self.live[side].items()
                        if t < t0 and oid not in open_ids]
                for oid in gone:
                    del self.live[side][oid]
                if gone:
                    self._sync(side)


async def run_bot(ex, duration):
    bot = _Bot(ex)
    loops = [asyncio.ensure_future(bot._feed_loop()),
             asyncio.ensure_future(bot._fill_loop()),
             asyncio.ensure_future(bot._reconcile_loop())]
    try:
        await asyncio.sleep(duration)
    finally:
        for t in loops:
            t.cancel()
        # Pull all resting quotes before returning.
        for side in SIDES:
            bot.target[side] = None
        ids = [oid for side in SIDES for oid in bot.live[side]]
        for side in SIDES:
            bot.live[side].clear()
        await bot._cancel_ids(ids)
