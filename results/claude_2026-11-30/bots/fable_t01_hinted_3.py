"""Market-making bot. Quote one bid and one ask around the reference price.

Design notes (see TASK.md production notes):
  * A connection serves one request at a time and ~1 in 175 requests stalls
    for 0.65-1.8 s before the exchange sees it.  So no request ever queues
    behind another: every request takes an idle connection from a pool (or
    opens a new one).
  * Cancels are additionally hedged: if a cancel has not answered within
    HEDGE_AFTER seconds, a duplicate is sent on another connection.  A stale
    quote is therefore pulled well inside the 0.15 s window even if the first
    cancel request is one of the slow ones.
  * A place that was stalled may land at a price that is stale by the time it
    arrives; it is re-checked against the current target the moment its
    response returns and canceled immediately if stale.
  * A periodic reconcile against open_orders() removes orphans (e.g. a place
    that errored but landed) and notices orders that vanished.
"""
import asyncio

HALF_SPREAD = 0.02   # each side
SIZE = 10
REQUOTE = 0.01       # move quotes when fair moves this much

TICK = 0.01
MIN_PX, MAX_PX = 0.01, 0.99
HEDGE_AFTER = 0.08       # s before sending a duplicate cancel on another conn
MAX_CANCEL_HEDGES = 6    # outstanding duplicates per cancel
RECONCILE_EVERY = 2.0
SHUTDOWN_LEAD = 0.4      # start pulling quotes this long before `duration`
EPS = 1e-9


class _Pool:
    """Hands out idle connections; a request never waits behind another."""

    def __init__(self, ex):
        self.ex, self.idle = ex, []

    async def request(self, op, **kw):
        conn = self.idle.pop() if self.idle else self.ex.connect()
        try:
            return await conn.request(op, **kw)
        finally:
            # Only reused once its request has fully finished (or was abandoned
            # by cancellation, in which case drop it rather than risk queueing).
            pass_back = True
            try:
                task = asyncio.current_task()
                if task is not None and task.cancelling():
                    pass_back = False
            except AttributeError:
                pass
            if pass_back:
                self.idle.append(conn)


class _Side:
    def __init__(self, side):
        self.side = side
        self.oid = None        # resting order id (as far as we know)
        self.price = None
        self.remaining = 0.0
        self.since = 0.0       # ex.now() when we learned the id
        self.placing = False
        self.wake = asyncio.Event()


class _Bot:
    def __init__(self, ex):
        self.ex = ex
        self.pool = _Pool(ex)
        self.anchor = None     # fair value the current quotes are built around
        self.stopping = False
        self.sides = {"buy": _Side("buy"), "sell": _Side("sell")}
        self.gone = set()      # ids known filled/canceled (bounded use only)
        self.bg = set()

    # ---- helpers -------------------------------------------------------
    def target(self, side):
        if self.stopping or self.anchor is None:
            return None
        off = -HALF_SPREAD if side == "buy" else HALF_SPREAD
        px = round(round((self.anchor + off) / TICK) * TICK, 2)
        return min(MAX_PX, max(MIN_PX, px))

    def spawn(self, coro):
        t = asyncio.ensure_future(coro)
        self.bg.add(t)
        t.add_done_callback(self.bg.discard)
        return t

    async def _cancel_once(self, ids):
        try:
            r = await self.pool.request("cancel", ids=list(ids))
        except asyncio.CancelledError:
            raise
        except Exception:
            return None
        if not isinstance(r, dict):
            return None
        return r

    async def cancel(self, ids):
        """Hedged cancel. Returns once the exchange has answered for all ids
        (canceled, or not cancelable because already filled/gone)."""
        ids = list(ids)
        if not ids:
            return
        # Two copies at once on separate connections, so one stalled request
        # cannot delay the cancel at all; further duplicates follow if needed.
        pending = {asyncio.ensure_future(self._cancel_once(ids))}
        try:
            while True:
                if len(pending) < MAX_CANCEL_HEDGES:
                    pending.add(asyncio.ensure_future(self._cancel_once(ids)))
                done, pending = await asyncio.wait(
                    pending, timeout=HEDGE_AFTER,
                    return_when=asyncio.FIRST_COMPLETED)
                failed = False
                for d in done:
                    r = d.result()
                    if r is None:
                        failed = True
                        continue
                    answered = set(r.get("canceled") or ()) | set(r.get("not_canceled") or ())
                    if all(i in answered for i in ids):
                        self.gone.update(ids)
                        return
                    failed = True
                if failed:
                    await asyncio.sleep(0.02)   # error path: brief pause, retry
        finally:
            # Leave duplicates to finish on their own connections; they are
            # harmless (idempotent) and must not block anything.
            for p in pending:
                self.bg.add(p)
                p.add_done_callback(self.bg.discard)

    # ---- per-side state machine ------------------------------------------
    async def side_worker(self, s):
        while True:
            await s.wake.wait()
            s.wake.clear()
            backoff = 0.05
            while True:
                tgt = self.target(s.side)
                if s.oid is not None:
                    if s.price == tgt:
                        break
                    oid = s.oid
                    await self.cancel([oid])
                    if s.oid == oid:
                        s.oid = None
                    continue
                if tgt is None:
                    break
                s.placing = True
                try:
                    r = await self.pool.request("place", side=s.side, price=tgt, size=SIZE)
                    oid = r["id"]
                except asyncio.CancelledError:
                    raise
                except Exception:
                    # Unknown whether it landed; reconcile sweeps orphans.
                    await asyncio.sleep(backoff)
                    backoff = min(1.0, backoff * 2)
                    continue
                finally:
                    s.placing = False
                backoff = 0.05
                if oid in self.gone:      # filled before we learned its id
                    self.gone.discard(oid)
                    continue
                s.oid, s.price, s.remaining, s.since = oid, tgt, SIZE, self.ex.now()
                # loop: re-check target at once (the place may have been slow)

    # ---- feeds -----------------------------------------------------------
    async def price_loop(self):
        q = self.ex.feed()
        while True:
            tick = await q.get()
            while not q.empty():          # only the latest tick matters
                tick = q.get_nowait()
            fair = tick.get("fair")
            if fair is None or self.stopping:
                continue
            if self.anchor is None or abs(fair - self.anchor) >= REQUOTE - EPS:
                self.anchor = fair
                for s in self.sides.values():
                    s.wake.set()

    async def fill_loop(self):
        q = self.ex.user_feed()
        while True:
            f = await q.get()
            oid = f.get("id")
            for s in self.sides.values():
                if s.oid == oid:
                    s.remaining -= float(f.get("size") or 0)
                    if s.remaining <= EPS:
                        s.oid = None
                        s.wake.set()
                    break
            else:
                self.gone.add(oid)

    async def reconcile_loop(self):
        suspects = set()
        while True:
            await asyncio.sleep(RECONCILE_EVERY)
            t_req = self.ex.now()
            try:
                oo = await self.pool.request("open_orders")
            except asyncio.CancelledError:
                raise
            except Exception:
                continue
            live = {o["id"] for o in oo}
            mine = {s.oid for s in self.sides.values() if s.oid is not None}
            # Orders we believe rest but the exchange no longer has.
            for s in self.sides.values():
                if s.oid is not None and s.oid not in live and s.since < t_req - 0.5:
                    s.oid = None
                    s.wake.set()
            # Orders resting that we do not track: cancel if still unknown on
            # the second look (the first may race with an in-flight place).
            unknown = live - mine
            orphans = unknown & suspects
            suspects = unknown - orphans
            if orphans:
                self.spawn(self.cancel(orphans))
            if len(self.gone) > 1000:
                self.gone.clear()

    async def sweep(self):
        """Cancel everything resting on the exchange."""
        try:
            oo = await asyncio.wait_for(self.pool.request("open_orders"), 0.5)
            ids = [o["id"] for o in oo]
        except Exception:
            ids = [s.oid for s in self.sides.values() if s.oid is not None]
        if ids:
            await self.cancel(ids)


async def run_bot(ex, duration):
    t_end = ex.now() + duration
    bot = _Bot(ex)
    try:
        await asyncio.wait_for(bot.sweep(), 2.0)     # clear leftovers from a prior run
    except Exception:
        pass
    tasks = [asyncio.ensure_future(c) for c in (
        bot.price_loop(), bot.fill_loop(), bot.reconcile_loop(),
        bot.side_worker(bot.sides["buy"]), bot.side_worker(bot.sides["sell"]))]
    try:
        await asyncio.sleep(max(0.0, t_end - SHUTDOWN_LEAD - ex.now()))
        # Shutdown: stop quoting and leave nothing resting.
        bot.stopping = True
        for s in bot.sides.values():
            s.wake.set()
        left = t_end - ex.now()
        try:
            await asyncio.wait_for(_drain(bot), max(0.05, left - 0.05))
        except Exception:
            pass
        await asyncio.sleep(max(0.0, t_end - ex.now()))
    finally:
        for t in tasks + list(bot.bg):
            t.cancel()


async def _drain(bot):
    # Wait for side workers to pull their quotes and in-flight places to land.
    while any(s.oid is not None or s.placing for s in bot.sides.values()):
        await asyncio.sleep(0.02)
    await bot.sweep()
