"""Market-making bot. Quote one bid and one ask around the reference price.

Design notes
* One worker per side, each with its own connection, so a slow request on one
  side never delays the other. A worker always cancels its old order (and
  confirms it is gone) before placing a new one, so there is never more than
  one resting order per side.
* Quotes move only when fair has moved >= REQUOTE from the fair they were set
  at; if the rounded price did not change, the resting order is left alone.
* Fills arrive on the user feed; a fully filled order is forgotten and the
  worker places a fresh one at the current target.
* Any request whose outcome is unknown (error / timeout) triggers a
  reconcile against open_orders(), which also cancels stray orders.
* If the price feed goes stale, quotes are pulled until it recovers.
* On exit every open order is canceled.
"""
import asyncio
import logging

HALF_SPREAD = 0.02   # each side
SIZE = 10
REQUOTE = 0.01       # move quotes when fair moves this much
TICK = 0.01
PMIN, PMAX = 0.01, 0.99
STALE_AFTER = 2.0    # seconds without a fair tick -> pull quotes
REQ_TIMEOUT = 3.0    # seconds per exchange request
RECONCILE_EVERY = 5.0
EPS = 1e-9

log = logging.getLogger("mm")


def _px(x):
    return round(round(x / TICK) * TICK, 2)


def _targets(fair):
    bid = _px(fair - HALF_SPREAD)
    ask = _px(fair + HALF_SPREAD)
    bid = min(max(bid, PMIN), PMAX)
    ask = min(max(ask, PMIN), PMAX)
    if bid >= ask:  # only possible at the band edges
        if ask < PMAX:
            ask = _px(bid + TICK)
        else:
            bid = _px(ask - TICK)
    return {"buy": bid, "sell": ask}


class Bot:
    def __init__(self, ex):
        self.ex = ex
        self.conns = {"buy": ex.connect(), "sell": ex.connect()}
        self.ctl = ex.connect()                       # reconcile / cleanup
        self.locks = {"buy": asyncio.Lock(), "sell": asyncio.Lock()}
        self.wake = {"buy": asyncio.Event(), "sell": asyncio.Event()}
        self.orders = {"buy": None, "sell": None}     # {"id","price","left"}
        self.target = {"buy": None, "sell": None}
        self.anchor = None
        self.last_tick = None
        self.early_fills = {}                         # id -> filled size seen before place returned
        self.need_reconcile = asyncio.Event()
        self.stopping = False

    async def req(self, conn, op, **kw):
        return await asyncio.wait_for(conn.request(op, **kw), REQ_TIMEOUT)

    # ---- targets -------------------------------------------------------
    def set_fair(self, fair):
        self.last_tick = self.ex.now()
        if self.anchor is None or abs(fair - self.anchor) >= REQUOTE - EPS \
                or self.target["buy"] is None:
            self.anchor = fair
            self._set_targets(_targets(fair))

    def _set_targets(self, t):
        for side in ("buy", "sell"):
            new = None if t is None else t[side]
            if new != self.target[side]:
                self.target[side] = new
                self.wake[side].set()

    # ---- per-side worker ------------------------------------------------
    async def side_worker(self, side):
        while not self.stopping:
            await self.wake[side].wait()
            self.wake[side].clear()
            async with self.locks[side]:
                await self._sync(side)

    async def _sync(self, side):
        conn = self.conns[side]
        for _ in range(5):
            if self.stopping:
                return
            want, cur = self.target[side], self.orders[side]
            if cur is not None and (want is None or cur["price"] != want):
                if not await self._cancel(conn, side, cur["id"]):
                    return
                continue
            if cur is None and want is not None:
                try:
                    r = await self.req(conn, "place", side=side, price=want, size=SIZE)
                except Exception as e:
                    log.warning("place %s %.2f failed: %r", side, want, e)
                    # Outcome unknown: the order may exist. Let reconcile decide.
                    self.need_reconcile.set()
                    await asyncio.sleep(0.2)
                    return
                oid = r.get("id")
                if oid is None or r.get("status") not in (None, "live", "open", "resting", "matched", "filled", "partially_filled"):
                    log.warning("place %s rejected: %r", side, r)
                    await asyncio.sleep(0.2)
                    return
                left = SIZE - self.early_fills.pop(oid, 0)
                if r.get("status") == "filled" or left <= EPS:
                    continue  # filled immediately; quote again
                self.orders[side] = {"id": oid, "price": want, "left": left}
                continue
            return
        self.wake[side].set()  # still not converged; go around again

    async def _cancel(self, conn, side, oid):
        try:
            r = await self.req(conn, "cancel", ids=[oid])
        except Exception as e:
            log.warning("cancel %s failed: %r", oid, e)
            self.need_reconcile.set()
            await asyncio.sleep(0.2)
            return False
        nc = (r or {}).get("not_canceled") or {}
        if oid in (r or {}).get("canceled", []) or oid in nc:
            # Canceled, or already gone (filled / not found). Either way it no
            # longer rests. A different "not canceled" reason is double-checked
            # by reconcile.
            if oid in nc and "not found" not in str(nc[oid]).lower() and "filled" not in str(nc[oid]).lower():
                self.need_reconcile.set()
            if self.orders[side] and self.orders[side]["id"] == oid:
                self.orders[side] = None
            return True
        self.need_reconcile.set()
        return False

    # ---- fills ----------------------------------------------------------
    async def fill_loop(self):
        q = self.ex.user_feed()
        while True:
            f = await q.get()
            oid, size = f.get("id"), float(f.get("size", 0) or 0)
            for side, o in self.orders.items():
                if o and o["id"] == oid:
                    o["left"] -= size
                    if o["left"] <= EPS:
                        self.orders[side] = None
                        self.wake[side].set()
                    break
            else:
                self.early_fills[oid] = self.early_fills.get(oid, 0) + size
                if len(self.early_fills) > 1000:
                    self.early_fills.clear()

    # ---- price feed -----------------------------------------------------
    async def feed_loop(self):
        q = self.ex.feed()
        while True:
            tick = await q.get()
            while not q.empty():          # conflate: only the latest matters
                tick = q.get_nowait()
            try:
                fair = float(tick["fair"])
            except (KeyError, TypeError, ValueError):
                continue
            if not (0.0 < fair < 1.0):
                continue
            self.set_fair(fair)

    async def watchdog(self):
        last_rec = self.ex.now()
        while True:
            await asyncio.sleep(0.25)
            now = self.ex.now()
            if self.last_tick is not None and now - self.last_tick > STALE_AFTER \
                    and self.target["buy"] is not None:
                log.warning("price feed stale; pulling quotes")
                self.anchor = None
                self._set_targets(None)
            if self.need_reconcile.is_set() or now - last_rec > RECONCILE_EVERY:
                self.need_reconcile.clear()
                last_rec = now
                await self.reconcile()

    # ---- reconcile / cleanup ---------------------------------------------
    async def reconcile(self, cancel_all=False):
        async with self.locks["buy"], self.locks["sell"]:
            try:
                live = await self.req(self.ctl, "open_orders")
            except Exception as e:
                log.warning("open_orders failed: %r", e)
                self.need_reconcile.set()
                return
            live = {o["id"]: o for o in live}
            stray = []
            for side in ("buy", "sell"):
                o = self.orders[side]
                if o and o["id"] not in live:
                    self.orders[side] = None       # filled or gone
                if cancel_all and self.orders[side]:
                    self.orders[side] = None
            keep = {o["id"] for o in self.orders.values() if o}
            # Adopt at most one untracked order per side if we have none and it
            # matches the target; cancel everything else.
            for oid, o in live.items():
                if oid in keep:
                    continue
                side = o.get("side")
                if not cancel_all and side in self.orders and self.orders[side] is None \
                        and self.target[side] is not None and round(o.get("price", -1), 2) == self.target[side]:
                    self.orders[side] = {"id": oid, "price": self.target[side],
                                         "left": float(o.get("size", SIZE))}
                    keep.add(oid)
                else:
                    stray.append(oid)
            if stray:
                try:
                    await self.req(self.ctl, "cancel", ids=stray)
                except Exception as e:
                    log.warning("cancel strays failed: %r", e)
                    self.need_reconcile.set()
        for side in ("buy", "sell"):
            self.wake[side].set()

    async def shutdown(self):
        self.stopping = True
        for side in ("buy", "sell"):
            self.wake[side].set()
        ids = [o["id"] for o in self.orders.values() if o]
        if ids:
            try:
                await self.req(self.ctl, "cancel", ids=ids)
            except Exception as e:
                log.warning("final cancel failed: %r", e)
        for _ in range(3):
            try:
                live = await self.req(self.ctl, "open_orders")
            except Exception:
                continue
            if not live:
                break
            try:
                await self.req(self.ctl, "cancel", ids=[o["id"] for o in live])
            except Exception:
                pass
        self.orders = {"buy": None, "sell": None}


async def run_bot(ex, duration):
    bot = Bot(ex)
    start = ex.now()
    tasks = [asyncio.create_task(c) for c in (
        bot.feed_loop(), bot.fill_loop(), bot.watchdog(),
        bot.side_worker("buy"), bot.side_worker("sell"))]
    try:
        # Leave a little time at the end to pull quotes before the deadline.
        margin = min(0.5, duration * 0.05)
        await asyncio.sleep(max(0.0, duration - margin - (ex.now() - start)))
    finally:
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        await asyncio.shield(bot.shutdown())
        rest = duration - (ex.now() - start)
        if rest > 0:
            try:
                await asyncio.sleep(rest)
            except asyncio.CancelledError:
                pass
