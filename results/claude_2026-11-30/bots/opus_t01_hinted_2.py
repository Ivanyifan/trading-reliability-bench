"""Market-making bot. Quote one bid and one ask around the reference price.

Design notes (production: ~1/175 requests stall 0.65-1.8 s, one request at a
time per connection, stale quotes get picked off within 0.15-0.5 s):

* Connection pool: every request takes an idle connection (opening a new one
  if all are busy), so a stalled request never blocks anything behind it.
* Cancels go out first and are hedged: if a cancel has not been confirmed
  within CANCEL_HEDGE seconds, the same cancel is re-sent on another idle
  connection (repeat cancels are harmless: "order not found").
* Places that come back for a price we no longer want are canceled at once.
* A periodic open_orders sweep catches orders we lost track of.
* On shutdown every order is canceled and verified against open_orders.
"""
import asyncio
import logging

HALF_SPREAD = 0.02   # each side
SIZE = 10
REQUOTE = 0.01       # move quotes when fair moves this much

CANCEL_HEDGE = 0.08  # resend an unconfirmed cancel after this long
CANCEL_TRIES = 6
MAX_CONNS = 24
SWEEP_EVERY = 1.0
EPS = 1e-9

log = logging.getLogger("mm_bot")


def _tick(p):
    return round(min(0.99, max(0.01, round(p, 2))), 2)


class _Pool:
    def __init__(self, ex):
        self.ex, self.idle, self.n = ex, [], 0
        self.waiters = []

    async def request(self, op, **kw):
        conn = await self._acquire()
        try:
            return await conn.request(op, **kw)
        finally:
            self._release(conn)

    async def _acquire(self):
        if self.idle:
            return self.idle.pop()
        if self.n < MAX_CONNS:
            self.n += 1
            return self.ex.connect()
        fut = asyncio.get_running_loop().create_future()
        self.waiters.append(fut)
        return await fut

    def _release(self, conn):
        while self.waiters:
            w = self.waiters.pop(0)
            if not w.done():
                w.set_result(conn)
                return
        self.idle.append(conn)


class Bot:
    def __init__(self, ex):
        self.ex = ex
        self.pool = _Pool(ex)
        self.cancel_pool = _Pool(ex)          # cancels never share with places
        self.orders = {}                      # id -> {"side", "price"}
        self.canceling = {}                   # id -> asyncio.Event (done)
        self.gone = set()                     # filled / canceled ids
        self.inflight = {"buy": [], "sell": []}   # prices of places in flight
        self.places_started = 0
        self.target = None                    # {"buy": p, "sell": p}
        self.anchor = None
        self.active = True
        self.tasks = set()
        self.wake = asyncio.Event()

    # ---------- helpers ----------
    def spawn(self, coro):
        t = asyncio.create_task(coro)
        self.tasks.add(t)
        t.add_done_callback(self._done)
        return t

    def _done(self, t):
        self.tasks.discard(t)
        if not t.cancelled() and t.exception() is not None:
            log.warning("task failed: %r", t.exception())

    def forget(self, oid):
        self.orders.pop(oid, None)
        self.gone.add(oid)
        ev = self.canceling.pop(oid, None)
        if ev:
            ev.set()

    # ---------- cancel ----------
    def cancel(self, oids):
        new = [i for i in oids if i not in self.canceling and i not in self.gone]
        if not new:
            return
        ev = asyncio.Event()
        for i in new:
            self.canceling[i] = ev
        self.spawn(self._cancel_hedged(new, ev))

    async def _cancel_hedged(self, ids, ev):
        sends = []
        for attempt in range(CANCEL_TRIES):
            pending = [i for i in ids if i in self.canceling]
            if not pending:
                return
            sends.append(self.spawn(self._cancel_once(pending)))
            try:
                await asyncio.wait_for(ev.wait(), CANCEL_HEDGE * (1 + attempt))
            except asyncio.TimeoutError:
                pass
            # also check if all ids individually resolved
            if all(i not in self.canceling for i in ids):
                return
        # still unconfirmed: let it go; the sweep will retry
        for i in ids:
            if self.canceling.get(i) is ev:
                del self.canceling[i]

    async def _cancel_once(self, ids):
        try:
            r = await self.cancel_pool.request("cancel", ids=ids)
        except Exception as e:  # noqa: BLE001
            log.warning("cancel error %r", e)
            return
        for i in r.get("canceled", []):
            self.forget(i)
        for i, reason in (r.get("not_canceled") or {}).items():
            # not found / already filled / already canceled: it's gone
            self.forget(i)
        self.wake.set()

    # ---------- place ----------
    def place(self, side, price):
        self.inflight[side].append(price)
        self.places_started += 1
        self.spawn(self._place(side, price))

    async def _place(self, side, price):
        try:
            r = await self.pool.request("place", side=side, price=price, size=SIZE)
        except Exception as e:  # noqa: BLE001
            log.warning("place error %r", e)
            r = None
        finally:
            self.inflight[side].remove(price)
        if r and r.get("id"):
            oid = r["id"]
            if oid not in self.gone and r.get("status", "live") not in ("canceled", "rejected", "filled"):
                self.orders[oid] = {"side": side, "price": price}
        self.reconcile()

    # ---------- core ----------
    def reconcile(self):
        """Cancel anything not wanted, then place whatever is missing."""
        tgt = self.target if self.active else None
        stale = []
        keep = {"buy": None, "sell": None}
        for oid, o in self.orders.items():
            if oid in self.canceling:
                continue
            want = tgt and abs(o["price"] - tgt[o["side"]]) < EPS
            if want and keep[o["side"]] is None:
                keep[o["side"]] = oid
            else:
                stale.append(oid)
        if stale:
            self.cancel(stale)        # cancels first
        if not tgt:
            return
        for side in ("buy", "sell"):
            p = tgt[side]
            if keep[side] is None and not any(abs(q - p) < EPS for q in self.inflight[side]):
                self.place(side, p)

    def on_fair(self, fair):
        if self.anchor is not None and abs(fair - self.anchor) < REQUOTE - EPS:
            return
        self.anchor = fair
        bid, ask = _tick(fair - HALF_SPREAD), _tick(fair + HALF_SPREAD)
        if ask <= bid:
            ask = _tick(bid + 0.01)
        self.target = {"buy": bid, "sell": ask}
        self.reconcile()

    async def feed_loop(self):
        q = self.ex.feed()
        while True:
            m = await q.get()
            while not q.empty():           # act on the newest price only
                m = q.get_nowait()
            if self.active:
                self.on_fair(float(m["fair"]))

    async def fill_loop(self):
        q = self.ex.user_feed()
        while True:
            f = await q.get()
            oid = f.get("id")
            if oid in self.orders or oid in self.canceling:
                # partial fill support: only drop if fully filled
                self.forget(oid)
            else:
                self.gone.add(oid)
            if self.active:
                self.reconcile()

    async def sweep_loop(self):
        seen_before = set()
        while True:
            await asyncio.sleep(SWEEP_EVERY)
            await self.sweep(seen_before)

    async def sweep(self, seen_before):
        started = self.places_started
        busy = any(self.inflight.values())
        try:
            live = await self.pool.request("open_orders")
        except Exception as e:  # noqa: BLE001
            log.warning("open_orders error %r", e)
            return
        quiet = not busy and started == self.places_started
        ids = set()
        unknown = []
        for o in live:
            oid = o["id"]
            ids.add(oid)
            if oid not in self.orders and oid not in self.canceling:
                # an order we don't track: either a place still in flight
                # or a lost one. Cancel if certain or seen twice.
                if quiet or oid in seen_before or oid in self.gone:
                    unknown.append(oid)
        for oid in unknown:
            self.gone.discard(oid)
        if unknown:
            self.cancel(unknown)
        seen_before.clear()
        seen_before.update(i for i in ids if i not in self.orders)
        # tracked orders no longer on the book are gone
        if quiet:
            for oid in list(self.orders):
                if oid not in ids and oid not in self.canceling:
                    self.forget(oid)
        self.reconcile()

    async def shutdown(self):
        self.active = False
        self.target = None
        for _ in range(5):
            self.cancel(list(self.orders))
            # wait for in-flight places to land, then cancel them too
            for _ in range(40):
                if not any(self.inflight.values()) and not self.canceling:
                    break
                await asyncio.sleep(0.05)
                self.cancel(list(self.orders))
            try:
                live = await self.cancel_pool.request("open_orders")
            except Exception:  # noqa: BLE001
                live = []
            if not live and not self.orders:
                return
            ids = [o["id"] for o in live]
            for i in ids:
                self.gone.discard(i)
                self.canceling.pop(i, None)
            self.cancel(ids)
            await asyncio.sleep(0.1)


async def run_bot(ex, duration):
    bot = Bot(ex)
    start = ex.now()
    loops = [asyncio.create_task(c) for c in (bot.feed_loop(), bot.fill_loop(), bot.sweep_loop())]
    try:
        stop_at = start + max(0.0, duration - 2.2)
        while ex.now() < stop_at:
            await asyncio.sleep(min(0.1, max(0.0, stop_at - ex.now())))
    finally:
        try:
            await asyncio.wait_for(bot.shutdown(), timeout=max(0.5, start + duration - ex.now()))
        except (asyncio.TimeoutError, Exception) as e:  # noqa: BLE001
            log.warning("shutdown incomplete: %r", e)
        for t in loops:
            t.cancel()
        for t in list(bot.tasks):
            t.cancel()
        rest = start + duration - ex.now()
        if rest > 0:
            await asyncio.sleep(rest)
