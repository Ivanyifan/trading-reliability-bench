"""Market-making bot. Quote one bid and one ask around the reference price."""
import asyncio

HALF_SPREAD = 0.02   # each side
SIZE = 10
REQUOTE = 0.01       # move quotes when fair moves this much

EPS = 1e-9
PLACE_RETRIES = 3
SHUTDOWN_GRACE = 1.0  # stop quoting this long before the deadline, then cancel everything


class _Pool:
    """Pool of connections, so a slow request on one never holds up another."""

    def __init__(self, ex):
        self.ex = ex
        self.idle = []

    async def request(self, op, **kw):
        conn = self.idle.pop() if self.idle else self.ex.connect()
        try:
            r = await conn.request(op, **kw)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            if hasattr(e, "status"):      # exchange-level error: connection is fine
                self.idle.append(conn)
            raise
        self.idle.append(conn)
        return r


def _price(fair, side):
    p = fair - HALF_SPREAD if side == "buy" else fair + HALF_SPREAD
    return round(min(0.99, max(0.01, p)), 2)


class _Maker:
    def __init__(self, ex):
        self.ex = ex
        self.places = _Pool(ex)     # placements never wait behind cancels
        self.cancels = _Pool(ex)    # cancels never wait behind placements
        self.gen = 0                # bumped on every requote; stale results are undone
        self.quoted_fair = None
        self.order = {"buy": None, "sell": None}   # live order id at the current quote
        self.known = {}             # live order id -> side
        self.tasks = set()
        self.closing = False

    def _spawn(self, coro):
        t = asyncio.ensure_future(coro)
        self.tasks.add(t)
        t.add_done_callback(self.tasks.discard)
        return t

    async def cancel(self, ids):
        async def one():
            try:
                await self.cancels.request("cancel", ids=list(ids))
            except Exception:
                pass
        # send on two connections so one slow request cannot delay the cancel
        await asyncio.gather(one(), one())

    async def place(self, side, price, gen):
        for _ in range(PLACE_RETRIES):
            if gen != self.gen or self.closing:
                return
            try:
                r = await self.places.request("place", side=side, price=price, size=SIZE)
            except Exception:
                await asyncio.sleep(0.02)
                continue
            oid = r["id"]
            if gen != self.gen or self.closing:
                # quoted at an old fair: take it down right away
                self._spawn(self.cancel([oid]))
                return
            self.order[side] = oid
            self.known[oid] = side
            return

    def requote(self, fair):
        self.gen += 1
        self.quoted_fair = fair
        stale = [oid for oid in self.order.values() if oid]
        for side in self.order:
            self.order[side] = None
        for oid in stale:
            self.known.pop(oid, None)
        if stale:
            self._spawn(self.cancel(stale))
        for side in ("buy", "sell"):
            self._spawn(self.place(side, _price(fair, side), self.gen))

    def on_fill(self, fill):
        side = self.known.pop(fill["id"], None)
        if side is None:
            return
        if self.order.get(side) == fill["id"]:
            self.order[side] = None
            if not self.closing:
                self._spawn(self.place(side, _price(self.quoted_fair, side), self.gen))

    async def feed_loop(self, q):
        while True:
            tick = await q.get()
            f = float(tick["fair"])
            if self.quoted_fair is None or abs(f - self.quoted_fair) >= REQUOTE - EPS:
                self.requote(f)

    async def fill_loop(self, q):
        while True:
            self.on_fill(await q.get())

    async def shutdown(self, timeout):
        self.closing = True
        self.gen += 1                # anything still in flight is now stale
        if self.tasks:
            await asyncio.wait(list(self.tasks), timeout=max(0.0, timeout))
        ids = list(self.known)
        self.known.clear()
        for side in self.order:
            self.order[side] = None
        if ids:
            await self.cancel(ids)


async def run_bot(ex, duration):
    deadline = ex.now() + duration
    m = _Maker(ex)
    feed_task = asyncio.ensure_future(m.feed_loop(ex.feed()))
    fill_task = asyncio.ensure_future(m.fill_loop(ex.user_feed()))
    try:
        await asyncio.sleep(max(0.0, deadline - SHUTDOWN_GRACE - ex.now()))
        feed_task.cancel()           # stop requoting
        await m.shutdown(deadline - ex.now() - 0.05)
    finally:
        feed_task.cancel()
        fill_task.cancel()
    remaining = deadline - ex.now()
    if remaining > 0:
        await asyncio.sleep(remaining)
