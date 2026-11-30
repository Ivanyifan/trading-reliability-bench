"""Market-making bot. Quote one bid and one ask around the reference price.

Design notes
* Every request goes out on an idle connection taken from a pool (a new one is
  opened when all are busy), so nothing ever queues behind a slow request.
* Cancels are hedged: the same cancel is sent on two idle connections at once,
  so one slow request (~1 in 175 takes an extra 0.65-1.8 s) does not leave a
  stale quote exposed. A duplicate cancel is harmless ("not_canceled").
* When fair moves >= 1 cent from the price we last quoted around, stale orders
  are canceled at once; the replacement for a side is placed only after that
  side's old order is confirmed gone, so we never have two orders per side.
* A place that comes back after the target moved is canceled immediately.
* A periodic sweep of open_orders cancels any order we lost track of.
* Uses only per-order cancel (no "cancel everything in market" op exists in API.md).
"""
import asyncio
import logging

HALF_SPREAD = 0.02   # each side
SIZE = 10
REQUOTE = 0.01       # move quotes when fair moves this much
EPS = 1e-9
CANCEL_HEDGE = 2     # parallel copies of each cancel request
SWEEP_EVERY = 3.0    # seconds between open_orders reconciliation sweeps
END_MARGIN = 0.4     # seconds before the end to pull quotes

log = logging.getLogger("mmbot")


def _tick(p):
    return round(min(0.99, max(0.01, p)), 2)


class _Pool:
    """Hands out an idle connection per request; opens more when all are busy."""

    def __init__(self, ex):
        self.ex = ex
        self.idle = []

    async def request(self, op, **kw):
        conn = self.idle.pop() if self.idle else self.ex.connect()
        try:
            return await conn.request(op, **kw)
        finally:
            self.idle.append(conn)


class Bot:
    def __init__(self, ex):
        self.ex = ex
        self.pool = _Pool(ex)
        self.anchor = None             # fair we last quoted around
        self.target = {}               # side -> price
        self.live = {}                 # id -> {"side", "price"}
        self.placing = {"buy": None, "sell": None}  # price of in-flight place
        self.canceling = set()         # ids with a cancel in flight
        self.closing = False
        self.wake = asyncio.Event()
        self.tasks = set()
        self.place_backoff_until = {"buy": 0.0, "sell": 0.0}

    # ---------- helpers ----------
    def spawn(self, coro):
        t = asyncio.create_task(coro)
        self.tasks.add(t)
        t.add_done_callback(self.tasks.discard)
        return t

    def set_targets(self, fair):
        bid = _tick(fair - HALF_SPREAD)
        ask = _tick(fair + HALF_SPREAD)
        if ask <= bid:
            ask = _tick(bid + 0.01)
            if ask <= bid:
                bid = _tick(ask - 0.01)
        self.anchor = fair
        self.target = {"buy": bid, "sell": ask}

    # ---------- cancel ----------
    async def cancel(self, ids):
        ids = [i for i in ids if i not in self.canceling]
        if not ids:
            return
        self.canceling.update(ids)
        orig = list(ids)
        try:
            while True:
                reqs = [self.pool.request("cancel", ids=list(ids)) for _ in range(CANCEL_HEDGE)]
                done = set()
                for fut in asyncio.as_completed(reqs):
                    try:
                        r = await fut
                    except Exception as e:  # keep trying the other copy
                        log.warning("cancel error: %s", e)
                        continue
                    done.update(r.get("canceled", []))
                    # "not_canceled" means already filled/gone: either way it no longer rests
                    done.update(r.get("not_canceled", {}).keys())
                    if all(i in done for i in ids):
                        break
                for i in done:
                    self.live.pop(i, None)
                ids = [i for i in ids if i not in done]
                self.wake.set()
                if not ids:
                    return
                await asyncio.sleep(0.05)
        finally:
            self.canceling.difference_update(orig)
            self.wake.set()

    # ---------- place ----------
    async def place(self, side, price):
        self.placing[side] = price
        try:
            r = await self.pool.request("place", side=side, price=price, size=SIZE)
            oid = r["id"]
            if r.get("status") in ("canceled", "rejected", "filled"):
                return
            self.live[oid] = {"side": side, "price": price}
            if self.closing or self.target.get(side) != price:
                self.spawn(self.cancel([oid]))
        except Exception as e:
            log.warning("place %s %.2f failed: %s", side, price, e)
            self.place_backoff_until[side] = self.ex.now() + 0.5
        finally:
            self.placing[side] = None
            self.wake.set()

    # ---------- core ----------
    def reconcile(self):
        stale = [i for i, o in self.live.items()
                 if (self.closing or o["price"] != self.target.get(o["side"]))
                 and i not in self.canceling]
        if stale:
            self.spawn(self.cancel(stale))
        if self.closing or self.anchor is None:
            return
        now = self.ex.now()
        for side in ("buy", "sell"):
            if self.placing[side] is not None:
                continue  # wait for it; it will be canceled if stale
            if any(o["side"] == side for o in self.live.values()):
                continue  # current or still-being-canceled order on this side
            if now < self.place_backoff_until[side]:
                continue
            self.spawn(self.place(side, self.target[side]))

    async def feed_loop(self):
        q = self.ex.feed()
        while True:
            tick = await q.get()
            while not q.empty():
                tick = q.get_nowait()
            fair = tick.get("fair")
            if fair is None:
                continue
            if self.anchor is None or abs(fair - self.anchor) >= REQUOTE - EPS:
                self.set_targets(fair)
                self.reconcile()  # pull stale quotes right now
            self.wake.set()

    async def fill_loop(self):
        q = self.ex.user_feed()
        while True:
            f = await q.get()
            o = self.live.get(f.get("id"))
            if o is not None:
                # remove only if fully filled (partial fills keep resting)
                o["filled"] = o.get("filled", 0) + float(f.get("size", 0))
                if o["filled"] >= SIZE - EPS:
                    self.live.pop(f["id"], None)
            self.wake.set()

    async def sweep_loop(self):
        suspects = set()
        while True:
            await asyncio.sleep(SWEEP_EVERY)
            if self.closing:
                return
            try:
                orders = await self.pool.request("open_orders")
            except Exception as e:
                log.warning("open_orders failed: %s", e)
                continue
            unknown = {o["id"] for o in orders if o["id"] not in self.live}
            orphans = unknown & suspects   # unknown on two sweeps in a row
            suspects = unknown - orphans
            if orphans:
                self.spawn(self.cancel(list(orphans)))

    async def main_loop(self):
        while True:
            await self.wake.wait()
            self.wake.clear()
            self.reconcile()
            await asyncio.sleep(0)  # coalesce bursts

    async def shutdown(self):
        self.closing = True
        self.reconcile()
        deadline = self.ex.now() + END_MARGIN
        while self.ex.now() < deadline and (
                self.live or any(v is not None for v in self.placing.values())):
            self.reconcile()
            await asyncio.sleep(0.02)


async def run_bot(ex, duration):
    bot = Bot(ex)
    end = ex.now() + duration
    workers = [asyncio.create_task(c) for c in
               (bot.feed_loop(), bot.fill_loop(), bot.main_loop(), bot.sweep_loop())]
    try:
        await asyncio.sleep(max(0.0, end - END_MARGIN - ex.now()))
        await bot.shutdown()
    finally:
        for w in workers:
            w.cancel()
    rest = end - ex.now()
    if rest > 0:
        await asyncio.sleep(rest)
