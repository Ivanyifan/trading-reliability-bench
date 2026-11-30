"""Market-making bot. Quote one bid and one ask around the reference price.

Reliability design:
* Connections serve one request at a time and ~1/175 requests stall 0.65-1.8 s,
  so every request goes on an idle connection from a pool (new connections are
  opened on demand). Cancels have their own pool, so they never queue behind a
  place, a reconcile or another stalled request.
* Each cancel is sent on two connections at once; the exchange acts on
  whichever arrives first, so one stalled request cannot leave a stale quote.
* A place whose ack comes back after the target moved is cancelled at once.
* A periodic open_orders reconcile cancels any stray order at a stale price.
* On exit, all resting orders are cancelled.
"""
import asyncio

HALF_SPREAD = 0.02   # each side
SIZE = 10
REQUOTE = 0.01       # move quotes when fair moves this much
EPS = 1e-9
RECONCILE_EVERY = 1.0


def _clamp(p):
    return round(min(0.99, max(0.01, round(p, 2))), 2)


class _Pool:
    """Hands out an idle connection; opens a new one if all are busy."""

    def __init__(self, ex, max_conns=16):
        self.ex, self.idle, self.n, self.max = ex, [], 0, max_conns
        self.cond = asyncio.Condition()

    async def request(self, op, **kw):
        async with self.cond:
            while not self.idle and self.n >= self.max:
                await self.cond.wait()
            if self.idle:
                conn = self.idle.pop()
            else:
                conn = self.ex.connect()
                self.n += 1
        try:
            return await conn.request(op, **kw)
        finally:
            async with self.cond:
                self.idle.append(conn)
                self.cond.notify()


class Bot:
    def __init__(self, ex):
        self.ex = ex
        self.place_pool = _Pool(ex)
        self.cancel_pool = _Pool(ex, max_conns=32)
        self.misc_pool = _Pool(ex, max_conns=4)
        self.fair = None          # fair the current targets are based on
        self.target = {"buy": None, "sell": None}
        self.live = {"buy": None, "sell": None}      # (id, price) believed resting
        self.placing = {"buy": False, "sell": False}
        self.known = {}           # id -> (side, price) for all our orders not known dead
        self.dead = set()         # ids filled or confirmed canceled
        self.tasks = set()
        self.stopping = False

    def spawn(self, coro):
        t = asyncio.create_task(coro)
        self.tasks.add(t)
        t.add_done_callback(self.tasks.discard)
        return t

    # ---- cancels -------------------------------------------------------
    async def _cancel_one(self, ids):
        try:
            r = await self.cancel_pool.request("cancel", ids=list(ids))
            for i in r.get("canceled", []):
                self.dead.add(i)
                self.known.pop(i, None)
            for i, reason in (r.get("not_canceled") or {}).items():
                # Not found / already filled: it is gone either way.
                self.dead.add(i)
                self.known.pop(i, None)
            return True
        except Exception:
            return False

    async def _cancel(self, ids):
        ids = [i for i in ids if i not in self.dead]
        if not ids:
            return
        for attempt in range(3):
            # Fire on two connections concurrently; first to arrive wins.
            res = await asyncio.gather(self._cancel_one(ids), self._cancel_one(ids))
            if any(res):
                return
            await asyncio.sleep(0.05)

    def cancel(self, ids):
        if ids:
            self.spawn(self._cancel(ids))

    # ---- places --------------------------------------------------------
    async def _place(self, side, price):
        self.placing[side] = True
        try:
            r = await self.place_pool.request("place", side=side, price=price, size=SIZE)
        except Exception:
            self.placing[side] = False
            await asyncio.sleep(0.05)
            self.update_side(side)
            return
        self.placing[side] = False
        oid = r.get("id")
        if oid is None:
            self.update_side(side)
            return
        if oid in self.dead:          # filled before the ack arrived
            self.update_side(side)
            return
        self.known[oid] = (side, price)
        if self.stopping or self.target[side] is None or abs(self.target[side] - price) > EPS \
                or self.live[side] is not None:
            # Target moved while the place was in flight (or a duplicate): pull it.
            self.cancel([oid])
        else:
            self.live[side] = (oid, price)
        self.update_side(side)

    # ---- quoting logic -------------------------------------------------
    def update_side(self, side):
        if self.stopping:
            return
        tgt = self.target[side]
        lv = self.live[side]
        if lv is not None and (tgt is None or abs(lv[1] - tgt) > EPS):
            self.live[side] = None
            self.cancel([lv[0]])
            lv = None
        if lv is None and tgt is not None and not self.placing[side]:
            self.spawn(self._place(side, tgt))

    def on_fair(self, fair):
        if self.fair is not None and abs(fair - self.fair) < REQUOTE - EPS:
            return
        self.fair = fair
        self.target["buy"] = _clamp(fair - HALF_SPREAD)
        self.target["sell"] = _clamp(fair + HALF_SPREAD)
        # Cancels first (both sides), then places.
        for side in ("buy", "sell"):
            lv = self.live[side]
            if lv is not None and abs(lv[1] - self.target[side]) > EPS:
                self.live[side] = None
                self.cancel([lv[0]])
        for side in ("buy", "sell"):
            self.update_side(side)

    def on_fill(self, f):
        oid = f.get("id")
        self.dead.add(oid)
        self.known.pop(oid, None)
        for side in ("buy", "sell"):
            lv = self.live[side]
            if lv is not None and lv[0] == oid:
                self.live[side] = None
                self.update_side(side)

    async def reconcile_loop(self):
        while not self.stopping:
            await asyncio.sleep(RECONCILE_EVERY)
            try:
                orders = await self.misc_pool.request("open_orders")
            except Exception:
                continue
            if self.stopping:
                return
            keep = {lv[0] for lv in self.live.values() if lv is not None}
            stray = []
            for o in orders:
                oid = o.get("id")
                if oid in keep or oid in self.dead:
                    continue
                side, price = o.get("side"), o.get("price")
                tgt = self.target.get(side)
                # A matching-price order may be an in-flight place; leave it.
                if tgt is not None and abs(price - tgt) <= EPS and self.placing.get(side):
                    continue
                stray.append(oid)
            self.cancel(stray)

    async def fills_loop(self, q):
        while True:
            f = await q.get()
            self.on_fill(f)

    async def feed_loop(self, q):
        while True:
            tick = await q.get()
            while not q.empty():      # always act on the latest price
                tick = q.get_nowait()
            self.on_fair(tick["fair"])

    async def shutdown(self):
        self.stopping = True
        ids = set(self.known) | {lv[0] for lv in self.live.values() if lv is not None}
        await asyncio.wait_for(self._cancel(list(ids)), 3.0) if ids else None
        try:
            orders = await asyncio.wait_for(self.misc_pool.request("open_orders"), 3.0)
            rest = [o["id"] for o in orders]
            if rest:
                await asyncio.wait_for(self._cancel(rest), 3.0)
        except Exception:
            pass


async def run_bot(ex, duration):
    bot = Bot(ex)
    start = ex.now()
    feed_q, user_q = ex.feed(), ex.user_feed()
    loops = [asyncio.create_task(bot.feed_loop(feed_q)),
             asyncio.create_task(bot.fills_loop(user_q)),
             asyncio.create_task(bot.reconcile_loop())]
    try:
        remaining = duration - (ex.now() - start) - 0.3
        await asyncio.sleep(max(0.0, remaining))
    finally:
        for t in loops:
            t.cancel()
        try:
            await asyncio.shield(bot.shutdown())
        except Exception:
            pass
        for t in list(bot.tasks):
            t.cancel()
