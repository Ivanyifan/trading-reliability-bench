"""Market-making bot. Quote one bid and one ask around the reference price.

Design notes
------------
* A connection serves one request at a time and roughly 1 in 175 requests
  stalls for 0.65-1.8 s.  So no request is ever queued behind another: every
  request takes an idle connection from a pool, or opens a new one.
* Cancels are the urgent path (a quote left at an old price is picked off
  within 0.15-0.5 s).  Each cancel is sent on two connections at once and
  re-sent on a further one every HEDGE seconds until any copy answers.
  Cancels are idempotent, so duplicates are harmless.
* Places are never duplicated (that could leave two orders on one side).  If
  a place was slow and the price moved meanwhile, the order is canceled as
  soon as its id is known.
* Only the newest reference tick matters; older queued ticks are dropped.
"""
import asyncio
import math

HALF_SPREAD = 0.02   # each side
SIZE = 10
REQUOTE = 0.01       # move quotes when fair moves this much

TICK = 0.01
MIN_PX, MAX_PX = 0.01, 0.99
HEDGE = 0.1          # resend an unanswered cancel on a fresh connection after this
MAX_CANCEL_COPIES = 8
FEED_STALE = 1.5     # no reference price for this long -> pull quotes
RECONCILE_EVERY = 1.0
SHUTDOWN_LEAD = 0.3  # start pulling quotes this long before the end
EPS = 1e-9


def _quote_price(side, fair):
    raw = fair - HALF_SPREAD if side == "buy" else fair + HALF_SPREAD
    px = round(round(raw / TICK) * TICK, 2)
    return min(MAX_PX, max(MIN_PX, px))


class _Side:
    def __init__(self, side):
        self.side = side
        self.order_id = None     # resting order we believe is live
        self.price = None
        self.remaining = 0.0
        self.busy = False        # worker is mid-request
        self.wake = asyncio.Event()


class _Bot:
    def __init__(self, ex):
        self.ex = ex
        self.idle = []                       # idle connections
        self.sides = {"buy": _Side("buy"), "sell": _Side("sell")}
        self.anchor = None                   # fair the current quotes are built around
        self.quoting = False                 # False -> no quotes wanted
        self.fills = {}                      # order id -> filled size (may precede place reply)
        self.retired = set()                 # ids we already canceled / saw fully filled
        self.bg = set()

    # ---- transport -------------------------------------------------------
    async def req(self, op, **kw):
        conn = self.idle.pop() if self.idle else self.ex.connect()
        try:
            return await conn.request(op, **kw)
        finally:
            self.idle.append(conn)

    def spawn(self, coro):
        t = asyncio.ensure_future(coro)
        self.bg.add(t)
        t.add_done_callback(self._reap)
        return t

    def _reap(self, t):
        self.bg.discard(t)
        if not t.cancelled():
            t.exception()                    # mark retrieved

    async def cancel(self, ids):
        """Cancel `ids`; returns once the exchange has answered any copy."""
        ids = list(ids)
        if not ids:
            return
        self.retired.update(ids)
        tasks = {self.spawn(self.req("cancel", ids=ids)) for _ in range(2)}
        while True:
            done, tasks = await asyncio.wait(
                tasks, timeout=HEDGE, return_when=asyncio.FIRST_COMPLETED)
            failed = False
            for t in done:
                if t.cancelled() or t.exception() is not None:
                    failed = True
                    continue
                # Answered: each id is either canceled now or already gone
                # (filled, or canceled by a sibling copy).
                return
            if failed and not tasks:
                await asyncio.sleep(0.02)
            if len(tasks) < MAX_CANCEL_COPIES:
                tasks.add(self.spawn(self.req("cancel", ids=ids)))

    # ---- quoting ---------------------------------------------------------
    def target(self, side):
        if not self.quoting or self.anchor is None:
            return None
        bid = _quote_price("buy", self.anchor)
        ask = _quote_price("sell", self.anchor)
        if bid >= ask:                       # pinned at a price bound
            return None
        return bid if side == "buy" else ask

    def wake_all(self):
        for s in self.sides.values():
            s.wake.set()

    async def side_worker(self, s):
        while True:
            await s.wake.wait()
            s.wake.clear()
            s.busy = True
            try:
                while True:
                    want = self.target(s.side)
                    if s.order_id is not None:
                        if s.price == want and s.remaining > EPS:
                            break
                        oid, s.order_id = s.order_id, None
                        await self.cancel([oid])
                        continue
                    if want is None:
                        break
                    try:
                        r = await self.req("place", side=s.side, price=want, size=SIZE)
                    except asyncio.CancelledError:
                        raise
                    except Exception:
                        # Outcome unknown; the reconciler removes any orphan.
                        await asyncio.sleep(0.2)
                        continue
                    oid = r.get("id") if isinstance(r, dict) else None
                    if oid is None:
                        await asyncio.sleep(0.2)
                        continue
                    s.remaining = SIZE - self.fills.get(oid, 0.0)
                    if s.remaining <= EPS:
                        self.retired.add(oid)
                        continue
                    s.order_id, s.price = oid, want
                    # loop: if the price moved while the place was in flight,
                    # the next pass cancels it immediately.
            finally:
                s.busy = False

    async def fill_watcher(self, q):
        while True:
            f = await q.get()
            oid = f.get("id")
            self.fills[oid] = self.fills.get(oid, 0.0) + float(f.get("size", 0))
            for s in self.sides.values():
                if s.order_id == oid:
                    s.remaining -= float(f.get("size", 0))
                    if s.remaining <= EPS:
                        s.order_id = None
                        self.retired.add(oid)
                        s.wake.set()

    async def reconciler(self):
        """Cancel resting orders we do not own (e.g. after an ambiguous error)."""
        suspects = set()
        while True:
            await asyncio.sleep(RECONCILE_EVERY)
            try:
                orders = await asyncio.wait_for(self.req("open_orders"), 0.5)
            except asyncio.CancelledError:
                raise
            except Exception:
                continue
            mine = {s.order_id for s in self.sides.values()}
            unknown = {o.get("id") for o in orders or []} - mine - {None}
            # seen twice in a row -> not just a place whose reply is in flight
            stale = unknown & suspects
            suspects = unknown - stale
            if stale:
                self.spawn(self.cancel(stale))

    async def feed_loop(self, q, end):
        while True:
            left = end - self.ex.now()
            if left <= 0:
                return
            try:
                tick = await asyncio.wait_for(q.get(), min(left, FEED_STALE))
            except asyncio.TimeoutError:
                if end - self.ex.now() > 0 and self.quoting:
                    self.quoting = False     # flying blind: pull quotes
                    self.wake_all()
                continue
            while not q.empty():             # only the newest price matters
                tick = q.get_nowait()
            fair = tick.get("fair")
            if fair is None:
                continue
            if (self.anchor is None or not self.quoting
                    or abs(fair - self.anchor) >= REQUOTE - EPS):
                self.anchor = fair
                self.quoting = True
                self.wake_all()

    async def shutdown(self, end):
        self.quoting = False
        self.wake_all()
        while self.ex.now() < end:
            if not any(s.busy or s.order_id or s.wake.is_set()
                       for s in self.sides.values()):
                break
            await asyncio.sleep(0.01)
        try:
            left = max(0.05, end - self.ex.now())
            orders = await asyncio.wait_for(self.req("open_orders"), left)
            ids = [o.get("id") for o in orders or [] if o.get("id")]
            if ids:
                await asyncio.wait_for(self.cancel(ids), max(0.05, end - self.ex.now()))
        except asyncio.CancelledError:
            raise
        except Exception:
            pass


async def run_bot(ex, duration):
    start = ex.now()
    end = start + duration
    bot = _Bot(ex)
    # pre-open a few connections so the first cancels do not pay for setup
    bot.idle = [ex.connect() for _ in range(6)]
    feed, fills = ex.feed(), ex.user_feed()
    tasks = [asyncio.ensure_future(bot.side_worker(s)) for s in bot.sides.values()]
    tasks.append(asyncio.ensure_future(bot.fill_watcher(fills)))
    recon = asyncio.ensure_future(bot.reconciler())
    try:
        await bot.feed_loop(feed, max(start, end - SHUTDOWN_LEAD))
        recon.cancel()
        await bot.shutdown(end)
        left = end - ex.now()
        if left > 0:
            await asyncio.sleep(left)
    finally:
        for t in tasks + [recon] + list(bot.bg):
            t.cancel()
