"""Market-making bot. Quote one bid and one ask around the reference price.

Design notes
------------
* Every request runs on its own idle connection (a small pool that grows on
  demand), so nothing ever queues behind a slow request.  In particular a
  cancel never waits behind a place or behind another cancel.
* Cancels are hedged: two copies go out at once on two connections, and more
  follow if neither has answered quickly.  One slow request (~1 in 175) can
  therefore not leave a stale quote exposed.
* A place whose answer comes back after the price has moved on is canceled
  the moment its id is known.
* A slow reconcile loop compares open_orders with what the bot believes and
  cancels anything it does not recognise (e.g. after an ambiguous error).
"""
import asyncio

HALF_SPREAD = 0.02   # each side
SIZE = 10
REQUOTE = 0.01       # move quotes when fair moves this much

TICK = 0.01
MIN_PX, MAX_PX = 0.01, 0.99
EPS = 1e-9

CANCEL_HEDGE_AFTER = 0.10   # send another cancel copy if no answer by then
CANCEL_MAX_COPIES = 6
REQUEST_TIMEOUT = 5.0
RECONCILE_EVERY = 1.0
SIDES = ("buy", "sell")


def _px(x):
    return min(MAX_PX, max(MIN_PX, round(round(x / TICK) * TICK, 2)))


class _Pool:
    """Hands out an idle connection per request; opens a new one if none."""

    def __init__(self, ex):
        self.ex, self.idle = ex, []

    async def request(self, op, **kw):
        conn = self.idle.pop() if self.idle else self.ex.connect()
        ok = False
        try:
            r = await asyncio.wait_for(conn.request(op, **kw), REQUEST_TIMEOUT)
            ok = True
            return r
        except Exception as e:
            # An HTTP-level error leaves the connection usable; anything else
            # (timeout, transport failure) does not -- drop it.
            ok = getattr(e, "status", None) is not None
            raise
        finally:
            if ok:
                self.idle.append(conn)


class _Bot:
    def __init__(self, ex):
        self.ex = ex
        self.pool = _Pool(ex)
        self.anchor = None                       # fair the quotes are built on
        self.want = {s: None for s in SIDES}     # desired price per side
        self.gen = {s: 0 for s in SIDES}         # bumped on every requote/fill
        self.live = {s: {} for s in SIDES}       # id -> price, believed resting
        self.pending = {s: 0 for s in SIDES}     # places in flight
        self.gone = set()                        # ids filled or canceled
        self.tasks = set()
        self.stopping = False

    def spawn(self, coro):
        t = asyncio.ensure_future(coro)
        self.tasks.add(t)
        t.add_done_callback(self.tasks.discard)
        return t

    # ---------------------------------------------------------------- cancel
    async def _cancel_once(self, ids):
        r = await self.pool.request("cancel", ids=list(ids))
        return r

    async def cancel(self, ids):
        """Hedged cancel; returns once the exchange has answered for all ids."""
        ids = [i for i in ids if i not in self.gone]
        if not ids:
            return
        left = set(ids)
        running, sent, backoff = set(), 0, 0.05
        try:
            while left:
                while sent < 2 or (not running and sent < CANCEL_MAX_COPIES):
                    running.add(asyncio.ensure_future(self._cancel_once(left)))
                    sent += 1
                if not running:
                    return          # gave up; reconcile loop will catch it
                done, running = await asyncio.wait(
                    running, timeout=CANCEL_HEDGE_AFTER,
                    return_when=asyncio.FIRST_COMPLETED)
                if not done:
                    if sent < CANCEL_MAX_COPIES:
                        running.add(asyncio.ensure_future(self._cancel_once(left)))
                        sent += 1
                    continue
                for d in done:
                    try:
                        r = d.result()
                    except Exception as e:
                        if getattr(e, "status", None) == 429:
                            await asyncio.sleep(backoff)
                            backoff = min(1.0, backoff * 2)
                        continue
                    answered = set(r.get("canceled", ())) | set(r.get("not_canceled", {}))
                    for i in answered:
                        self._forget(i)
                    left -= answered
        finally:
            # Late copies are harmless (they answer "not found"); let them
            # finish on their own connections instead of aborting mid-request.
            for t in running:
                t.add_done_callback(lambda f: f.cancelled() or f.exception())

    def _forget(self, oid):
        self.gone.add(oid)
        for s in SIDES:
            self.live[s].pop(oid, None)

    # ----------------------------------------------------------------- place
    async def place(self, side, gen):
        price = self.want[side]
        self.pending[side] += 1
        backoff = 0.1
        try:
            while not self.stopping and gen == self.gen[side]:
                try:
                    r = await self.pool.request("place", side=side, price=price, size=SIZE)
                except Exception as e:
                    st = getattr(e, "status", None)
                    if st is not None and 400 <= st < 500 and st != 429:
                        return      # rejected outright; wait for next requote
                    # Ambiguous (timeout / 5xx): order may be resting.  The
                    # reconcile loop cancels strays; retry after a pause.
                    await asyncio.sleep(backoff)
                    backoff = min(2.0, backoff * 2)
                    continue
                oid = r.get("id")
                if oid is None:
                    return
                if oid in self.gone:            # filled before we learned its id
                    continue                    # still current: quote again
                if self.stopping or gen != self.gen[side]:
                    self.spawn(self.cancel([oid]))   # stale: pull it right now
                    return
                self.live[side][oid] = price
                return
        finally:
            self.pending[side] -= 1

    # --------------------------------------------------------------- quoting
    def requote(self, fair):
        self.anchor = fair
        bid, ask = _px(fair - HALF_SPREAD), _px(fair + HALF_SPREAD)
        if bid >= ask:
            bid = _px(ask - TICK)
        stale = []
        for side, p in (("buy", bid), ("sell", ask)):
            if self.want[side] == p and (self.live[side] or self.pending[side]):
                continue                         # already quoting this price
            self.want[side] = p
            self.gen[side] += 1
            stale += list(self.live[side])
            self.live[side].clear()
            self.spawn(self.place(side, self.gen[side]))
        if stale:
            self.spawn(self.cancel(stale))       # goes out first, own connections

    async def feed_loop(self):
        q = self.ex.feed()
        while True:
            tick = await q.get()
            while not q.empty():                 # only the newest price matters
                tick = q.get_nowait()
            fair = tick["fair"]
            if self.anchor is None or abs(fair - self.anchor) >= REQUOTE - EPS:
                self.requote(fair)

    async def fill_loop(self):
        q = self.ex.user_feed()
        while True:
            f = await q.get()
            oid, side = f["id"], f["side"]
            self._forget(oid)
            if (side in self.gen and self.want[side] is not None and not self.stopping
                    and not self.live[side] and not self.pending[side]):
                # Quote was taken: put a fresh one up at the current price.
                self.gen[side] += 1
                self.spawn(self.place(side, self.gen[side]))

    async def reconcile_loop(self):
        while True:
            await asyncio.sleep(RECONCILE_EVERY)
            try:
                orders = await self.pool.request("open_orders")
            except Exception:
                continue
            stray, seen = [], {s: 0 for s in SIDES}
            for o in orders:
                oid, side = o.get("id"), o.get("side")
                if side not in self.live or oid in self.live[side]:
                    continue
                wrong = self.want[side] is None or abs(o.get("price", -1) - self.want[side]) > EPS
                if wrong or not self.pending[side]:
                    stray.append(oid)            # stale price, or nobody owns it
                else:
                    seen[side] += 1
                    if seen[side] > self.pending[side]:
                        stray.append(oid)
            if stray:
                self.spawn(self.cancel(stray))
            for side in SIDES:                   # quote went missing: restore it
                if self.want[side] is not None and not self.live[side] and not self.pending[side]:
                    self.gen[side] += 1
                    self.spawn(self.place(side, self.gen[side]))

    # -------------------------------------------------------------- shutdown
    async def shutdown(self):
        self.stopping = True
        for s in SIDES:
            self.gen[s] += 1
        for _ in range(3):
            ids = [i for s in SIDES for i in self.live[s]]
            try:
                ids += [o["id"] for o in await self.pool.request("open_orders")]
            except Exception:
                pass
            ids = list(dict.fromkeys(i for i in ids if i not in self.gone))
            if not ids and not any(self.pending.values()):
                break
            if ids:
                await self.cancel(ids)
            else:
                await asyncio.sleep(0.1)


async def run_bot(ex, duration):
    end = ex.now() + duration
    bot = _Bot(ex)
    loops = [asyncio.ensure_future(c) for c in
             (bot.feed_loop(), bot.fill_loop(), bot.reconcile_loop())]
    try:
        # Stop a little early so the quotes are pulled before we return.
        await asyncio.sleep(max(0.0, end - ex.now() - 0.3))
    finally:
        for t in loops:
            t.cancel()
        try:
            await asyncio.wait_for(bot.shutdown(), max(0.05, end - ex.now()))
        except (asyncio.TimeoutError, Exception):
            pass
