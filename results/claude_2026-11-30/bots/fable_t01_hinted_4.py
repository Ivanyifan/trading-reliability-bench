"""Market-making bot. Quote one bid and one ask around the reference price.

Design notes
* A connection serves one request at a time and ~1 in 175 requests stalls for
  0.65-1.8 s before the exchange sees it, while stale quotes get picked off
  within 0.15 s.  So cancels never share a connection with anything else:
  every cancel goes out on connections that have nothing in flight, and it is
  sent on two such connections at once (cancel is idempotent), so one stalled
  request cannot delay it.  More copies follow if neither answers quickly.
* Each side is a small sequential state machine: cancel the old quote, wait
  for the cancel to be confirmed, then place the new one.  That keeps at most
  one resting order per side.
* A place that was delayed in transit may land at a price that is stale by
  then; it is checked against the current target as soon as its id is known
  and canceled if it is off.
"""
import asyncio

HALF_SPREAD = 0.02   # each side
SIZE = 10
REQUOTE = 0.01       # move quotes when fair moves this much

TICK = 0.01
MIN_PX, MAX_PX = 0.01, 0.99
EPS = 1e-9
CANCEL_FANOUT = 2        # copies of each cancel sent at once
CANCEL_HEDGE_AFTER = 0.2 # s without an answer before sending one more copy
CANCEL_MAX_COPIES = 6
GONE_REASONS = ("not found", "filled", "matched", "canceled", "cancelled", "closed", "done")


def _px(x):
    return min(MAX_PX, max(MIN_PX, round(round(x / TICK) * TICK, 2)))


class _Pool:
    """Connections used only for cancels; never queues behind a busy one."""

    def __init__(self, ex):
        self.ex, self.idle = ex, []

    async def request(self, op, **kw):
        conn = self.idle.pop() if self.idle else self.ex.connect()
        try:
            return await conn.request(op, **kw)
        finally:
            # also runs if we stop waiting; the connection is then dropped
            # rather than reused, since its state is unknown
            if not asyncio.current_task().cancelling():
                self.idle.append(conn)


class _Side:
    def __init__(self, bot, side):
        self.bot, self.side = bot, side
        self.conn = bot.ex.connect()      # places for this side only
        self.oid = None                   # resting order id, if any
        self.price = None
        self.wake = asyncio.Event()

    def target(self):
        b = self.bot
        if b.stopping or b.anchor is None:
            return None
        off = -HALF_SPREAD if self.side == "buy" else HALF_SPREAD
        return _px(b.anchor + off)

    async def run(self):
        while True:
            tgt = self.target()
            if self.oid is not None and self.oid in self.bot.filled:
                self.oid = None
            if self.oid is not None and (tgt is None or abs(self.price - tgt) > EPS):
                await self.bot.cancel(self.oid)
                self.oid = None
                continue
            if self.oid is None and tgt is not None:
                await self.place(tgt)
                continue                  # re-check: target may have moved meanwhile
            if self.bot.stopping:
                return
            self.wake.clear()
            # nothing changed since we looked? then sleep until woken
            if self.target() == tgt and not (self.oid in self.bot.filled):
                await self.wake.wait()

    async def place(self, price):
        try:
            r = await self.conn.request("place", side=self.side, price=price, size=SIZE)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            # Outcome unknown: the order may or may not be resting.  Use a
            # fresh connection from here on and sweep anything we don't track.
            self.conn = self.bot.ex.connect()
            await self.sweep()
            status = getattr(e, "status", None)
            await asyncio.sleep(1.0 if status == 429 else 0.2)
            return
        oid = r.get("id") if isinstance(r, dict) else None
        status = str(r.get("status", "live")).lower() if isinstance(r, dict) else ""
        if oid is None or status in ("rejected", "canceled", "cancelled", "filled", "matched"):
            if oid is None:
                await asyncio.sleep(0.2)
            return
        if oid in self.bot.filled:
            return
        self.oid, self.price = oid, price

    async def sweep(self):
        """Cancel any resting order on this side (called when we track none)."""
        try:
            orders = await self.bot.pool.request("open_orders")
            ids = [o["id"] for o in orders if o.get("side") == self.side]
        except asyncio.CancelledError:
            raise
        except Exception:
            return
        if ids:
            await self.bot.cancel(*ids)


class _Bot:
    def __init__(self, ex):
        self.ex, self.pool = ex, _Pool(ex)
        self.anchor = None                # fair the current quotes are built around
        self.stopping = False
        self.filled = set()               # ids fully filled
        self.remaining = {}
        self.sides = [_Side(self, "buy"), _Side(self, "sell")]

    def kick(self):
        for s in self.sides:
            s.wake.set()

    async def cancel(self, *ids):
        """Cancel ids; returns once the exchange confirms they are all gone."""
        pending = set(ids)
        while pending:
            pending -= self.filled
            if not pending:
                return
            batch = list(pending)
            tasks = set()
            try:
                for _ in range(CANCEL_FANOUT):
                    tasks.add(asyncio.ensure_future(self.pool.request("cancel", ids=batch)))
                waiting = set(tasks)
                answered = False
                while waiting and not answered:
                    done, waiting = await asyncio.wait(
                        waiting, timeout=CANCEL_HEDGE_AFTER, return_when=asyncio.FIRST_COMPLETED)
                    if not done:
                        if len(tasks) < CANCEL_MAX_COPIES:
                            t = asyncio.ensure_future(self.pool.request("cancel", ids=batch))
                            tasks.add(t); waiting.add(t)
                        continue
                    for t in done:
                        if t.exception() is not None:
                            continue
                        r = t.result() or {}
                        answered = True
                        pending -= set(r.get("canceled", ()))
                        for i, why in (r.get("not_canceled") or {}).items():
                            if any(g in str(why).lower() for g in GONE_REASONS):
                                pending.discard(i)
                if not answered:
                    await asyncio.sleep(0.05)   # every copy errored; try again
            finally:
                # Late copies are harmless (idempotent); let them finish in the
                # background so their connections go back to the pool.
                for t in tasks:
                    if not t.done():
                        t.add_done_callback(lambda t: t.cancelled() or t.exception())

    async def prices(self):
        q = self.ex.feed()
        while True:
            tick = await q.get()
            while not q.empty():          # only the newest tick matters
                tick = q.get_nowait()
            fair = tick.get("fair")
            if fair is None:
                continue
            if self.anchor is None or abs(fair - self.anchor) >= REQUOTE - EPS:
                self.anchor = fair
                self.kick()

    async def fills(self):
        q = self.ex.user_feed()
        while True:
            f = await q.get()
            oid = f.get("id")
            left = self.remaining.get(oid, SIZE) - float(f.get("size", SIZE))
            if left > EPS:
                self.remaining[oid] = left
                continue
            self.remaining.pop(oid, None)
            self.filled.add(oid)
            self.kick()                   # the filled side re-quotes


async def run_bot(ex, duration):
    end = ex.now() + duration
    bot = _Bot(ex)
    feeds = [asyncio.ensure_future(bot.prices()), asyncio.ensure_future(bot.fills())]
    workers = [asyncio.ensure_future(s.run()) for s in bot.sides]
    try:
        await asyncio.sleep(max(0.0, end - ex.now() - 0.3))
        # wind down: pull our quotes so nothing is left resting unattended
        bot.stopping = True
        bot.kick()
        await asyncio.wait(workers, timeout=max(0.0, end - ex.now()))
    finally:
        for t in feeds + workers:
            t.cancel()
