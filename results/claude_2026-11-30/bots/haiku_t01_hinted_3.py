"""Market-making bot. Quote one bid and one ask around the reference price."""
import asyncio

HALF_SPREAD = 0.02   # each side
SIZE = 10
REQUOTE = 0.01       # move quotes when fair moves this much

HALF_SPREAD_C = round(HALF_SPREAD * 100)
REQUOTE_C = max(1, round(REQUOTE * 100))
CANCEL_CONNS = 3     # cancels live on their own connections, never queued behind placements
PLACE_CONNS = 2
SIDES = ("buy", "sell")


def _clamp_price(cents):
    return min(99, max(1, cents)) / 100


class _Pool:
    """Connections with least-loaded dispatch, so one slow request does not hold up the next."""

    def __init__(self, conns):
        self.conns = conns
        self.load = [0] * len(conns)

    async def request(self, op, **kw):
        i = min(range(len(self.conns)), key=self.load.__getitem__)
        self.load[i] += 1
        try:
            return await self.conns[i].request(op, **kw)
        finally:
            self.load[i] -= 1


class _Quoter:
    def __init__(self, ex):
        self.cancel_pool = _Pool([ex.connect() for _ in range(CANCEL_CONNS)])
        self.place_pool = _Pool([ex.connect() for _ in range(PLACE_CONNS)])
        self.live = {s: None for s in SIDES}     # side -> (order id, price) resting on exchange
        self.want = {s: None for s in SIDES}     # side -> price we want resting (None = no quote)
        self.placing = {s: False for s in SIDES}
        self.bg = set()
        self.target_c = None                     # fair (in cents) the current quotes were built on

    def _spawn(self, coro):
        t = asyncio.ensure_future(coro)
        self.bg.add(t)
        t.add_done_callback(self.bg.discard)
        return t

    def _cancel(self, oid):
        # Two copies on different connections: cancels are idempotent, and a delayed
        # connection cannot hold up the cancel of a quote that fast traders can hit.
        for _ in range(2):
            self._spawn(self._cancel_order(oid))

    async def _cancel_order(self, oid):
        for _ in range(3):
            try:
                r = await self.cancel_pool.request("cancel", ids=[oid])
            except Exception:
                await asyncio.sleep(0.02)
                continue
            if oid in r.get("canceled", []) or "not found" in str(r.get("not_canceled", {}).get(oid, "")):
                return
            await asyncio.sleep(0.02)

    def _set_want(self, side, price):
        self.want[side] = price
        cur = self.live[side]
        if cur is not None and cur[1] != price:
            self.live[side] = None
            self._cancel(cur[0])
        if price is not None and self.live[side] is None and not self.placing[side]:
            self._spawn(self._place(side))

    async def _place(self, side):
        self.placing[side] = True
        try:
            while True:
                price = self.want[side]
                if price is None or self.live[side] is not None:
                    return
                try:
                    r = await self.place_pool.request("place", side=side, price=price, size=SIZE)
                except Exception:
                    await asyncio.sleep(0.02)
                    continue
                if self.want[side] == price:
                    self.live[side] = (r["id"], price)
                    return
                # Target moved while this order was in flight: take it down right away.
                self._cancel(r["id"])
        finally:
            self.placing[side] = False

    def on_fair(self, fair):
        c = round(fair * 100)
        if self.target_c is not None and abs(c - self.target_c) < REQUOTE_C:
            return
        self.target_c = c
        self._set_want("buy", _clamp_price(c - HALF_SPREAD_C))
        self._set_want("sell", _clamp_price(c + HALF_SPREAD_C))

    def on_fill(self, f):
        side = f["side"]
        cur = self.live.get(side)
        if cur is None or cur[0] != f["id"]:
            return
        self.live[side] = None
        self._cancel(f["id"])   # harmless if fully filled; covers partial fills
        if self.want[side] is not None and not self.placing[side]:
            self._spawn(self._place(side))

    async def shutdown(self):
        for s in SIDES:
            self.want[s] = None
        for s in SIDES:
            cur = self.live[s]
            if cur is not None:
                self.live[s] = None
                self._cancel(cur[0])
        loop = asyncio.get_running_loop()
        deadline = loop.time() + 5
        while (any(self.placing.values()) or self.bg) and loop.time() < deadline:
            await asyncio.sleep(0.05)


async def _feed_loop(q, quoter):
    while True:
        t = await q.get()
        quoter.on_fair(t["fair"])


async def _fill_loop(q, quoter):
    while True:
        f = await q.get()
        quoter.on_fill(f)


async def run_bot(ex, duration):
    quoter = _Quoter(ex)
    tasks = [asyncio.ensure_future(_feed_loop(ex.feed(), quoter)),
             asyncio.ensure_future(_fill_loop(ex.user_feed(), quoter))]
    try:
        await asyncio.sleep(duration)
    finally:
        for t in tasks:
            t.cancel()
        await quoter.shutdown()
