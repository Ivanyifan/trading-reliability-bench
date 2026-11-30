"""Market-making bot. Quote one bid and one ask around the reference price.

Safety properties:
* at most one resting order per side: an old quote is canceled (and confirmed
  gone) before its replacement is placed;
* every request has a timeout; anything uncertain (timeouts, errors, cancels
  that did not go through) triggers a reconciliation against open_orders(),
  which also cancels any stray/duplicate orders;
* quotes are pulled if the reference feed goes stale;
* all orders are canceled (and verified) before returning.
"""
import asyncio
import math

HALF_SPREAD = 0.02   # each side
SIZE = 10
REQUOTE = 0.01       # move quotes when fair moves this much

TICK = 0.01
MIN_PX, MAX_PX = 0.01, 0.99
REQ_TIMEOUT = 2.0        # seconds per exchange request
STALE_AFTER = 2.0        # pull quotes if no fair tick for this long
RECONCILE_EVERY = 3.0    # periodic open_orders check
CLEANUP_RESERVE = 1.0    # seconds kept at the end for canceling everything
MAX_POSITION = 100       # stop adding to a side beyond this inventory
EPS = 1e-9


def _px(x):
    return round(round(x / TICK) * TICK, 2)


class Bot:
    def __init__(self, ex, duration):
        self.ex = ex
        self.conns = [ex.connect(), ex.connect()]
        self.conn = self.conns[0]
        self.deadline = ex.now() + duration
        self.feed = ex.feed()
        self.fills = ex.user_feed()
        self.orders = {}           # id -> {"side", "price", "size"}
        self.fair = None
        self.last_tick = None
        self.quoted_fair = None    # fair the current quotes were based on
        self.position = 0.0
        self.need_reconcile = True
        self.last_reconcile = -1e9
        self.backoff_until = 0.0

    # ---------- helpers ----------
    async def req(self, op, conn=None, **kw):
        conn = conn or self.conn
        return await asyncio.wait_for(conn.request(op, **kw), REQ_TIMEOUT)

    def side_orders(self, side):
        return [i for i, o in self.orders.items() if o["side"] == side]

    def drain_fills(self):
        while True:
            try:
                f = self.fills.get_nowait()
            except asyncio.QueueEmpty:
                return
            try:
                size = float(f.get("size", 0))
                sgn = 1 if f.get("side") == "buy" else -1
                self.position += sgn * size
                o = self.orders.get(f.get("id"))
                if o is not None:
                    o["size"] -= size
                    if o["size"] <= EPS:
                        del self.orders[f["id"]]
            except Exception:
                self.need_reconcile = True

    def drain_feed(self):
        while True:
            try:
                tick = self.feed.get_nowait()
            except asyncio.QueueEmpty:
                return
            self._take_tick(tick)

    def _take_tick(self, tick):
        try:
            fair = float(tick["fair"])
        except Exception:
            return
        if math.isfinite(fair) and 0.0 < fair < 1.0:
            self.fair = fair
            self.last_tick = self.ex.now()

    def _error(self, e):
        status = getattr(e, "status", None)
        # rate limited / server trouble: back off a bit
        delay = 1.0 if status in (429, 503) else 0.3
        self.backoff_until = self.ex.now() + delay
        self.need_reconcile = True

    # ---------- order ops ----------
    async def cancel(self, ids):
        """Cancel ids. Returns True if all are confirmed gone."""
        ids = list(ids)
        if not ids:
            return True
        try:
            r = await self.req("cancel", ids=ids)
        except Exception as e:
            self._error(e)
            return False
        ok = True
        for i in r.get("canceled", []) or []:
            self.orders.pop(i, None)
        for i, reason in (r.get("not_canceled", {}) or {}).items():
            reason = str(reason).lower()
            if any(w in reason for w in ("not found", "filled", "unknown", "closed", "matched", "already")):
                self.orders.pop(i, None)   # it is no longer resting
            else:
                ok = False
                self.need_reconcile = True
        return ok and not any(i in self.orders for i in ids)

    async def place(self, side, price, size, conn=None):
        try:
            r = await self.req("place", conn=conn, side=side, price=price, size=size)
        except Exception as e:
            self._error(e)   # outcome unknown -> reconcile will find it
            return False
        oid = r.get("id") if isinstance(r, dict) else None
        status = str(r.get("status", "")).lower() if isinstance(r, dict) else ""
        if oid is None:
            self.need_reconcile = True
            return False
        if status in ("rejected", "canceled", "cancelled", "filled", "matched"):
            return status in ("filled", "matched")
        self.orders[oid] = {"side": side, "price": price, "size": float(size)}
        return True

    async def reconcile(self):
        try:
            live = await self.req("open_orders")
        except Exception as e:
            self._error(e)
            return
        self.last_reconcile = self.ex.now()
        live_by_id = {}
        for o in live or []:
            if isinstance(o, dict) and "id" in o:
                live_by_id[o["id"]] = o
        # forget orders that are no longer resting
        for i in list(self.orders):
            if i not in live_by_id:
                del self.orders[i]
        # adopt / update everything live, then cancel duplicates and strays
        for i, o in live_by_id.items():
            self.orders[i] = {"side": o.get("side"), "price": _px(float(o.get("price", 0))),
                              "size": float(o.get("size", 0))}
        extra = []
        for side in ("buy", "sell"):
            ids = self.side_orders(side)
            if len(ids) > 1:
                extra += ids[1:]
        extra += [i for i, o in self.orders.items() if o["side"] not in ("buy", "sell")]
        self.need_reconcile = False
        if extra:
            if not await self.cancel(extra):
                self.need_reconcile = True

    async def cancel_all(self):
        if self.orders:
            await self.cancel(list(self.orders))

    # ---------- quoting ----------
    def targets(self):
        bid = _px(self.fair - HALF_SPREAD)
        ask = _px(self.fair + HALF_SPREAD)
        t = {}
        if MIN_PX - EPS <= bid <= MAX_PX + EPS and self.position < MAX_POSITION:
            t["buy"] = bid
        if MIN_PX - EPS <= ask <= MAX_PX + EPS and self.position > -MAX_POSITION:
            t["sell"] = ask
        return t

    async def update_quotes(self):
        fair_moved = (self.quoted_fair is None or
                      abs(self.fair - self.quoted_fair) >= REQUOTE - EPS)
        tgt = self.targets() if fair_moved else None
        to_cancel, to_place = [], []
        for side in ("buy", "sell"):
            ids = self.side_orders(side)
            if fair_moved:
                want = tgt.get(side)
            else:
                # fair has not moved enough: only refill a missing side
                if ids:
                    continue
                want = self._target_for_quoted(side)
            keep = None
            if want is not None:
                for i in ids:
                    o = self.orders[i]
                    if abs(o["price"] - want) < EPS and abs(o["size"] - SIZE) < EPS:
                        keep = i
                        break
            to_cancel += [i for i in ids if i != keep]
            if want is not None and keep is None:
                to_place.append((side, want))
        # cancel first (one request); only place once the old quotes are gone
        if to_cancel and not await self.cancel(to_cancel):
            return
        if to_place:
            await asyncio.gather(*(self.place(sd, px, SIZE, self.conns[k % 2])
                                   for k, (sd, px) in enumerate(to_place)))
        if fair_moved:
            self.quoted_fair = self.fair

    def _target_for_quoted(self, side):
        saved = self.fair
        self.fair = self.quoted_fair
        try:
            return self.targets().get(side)
        finally:
            self.fair = saved

    # ---------- main ----------
    async def run(self):
        stop_at = self.deadline - CLEANUP_RESERVE
        try:
            while self.ex.now() < stop_at:
                timeout = max(0.01, min(0.25, stop_at - self.ex.now()))
                try:
                    tick = await asyncio.wait_for(self.feed.get(), timeout)
                    self._take_tick(tick)
                except asyncio.TimeoutError:
                    pass
                self.drain_feed()
                self.drain_fills()
                now = self.ex.now()
                if now >= stop_at:
                    break
                if now < self.backoff_until:
                    continue
                if self.need_reconcile or now - self.last_reconcile > RECONCILE_EVERY:
                    await self.reconcile()
                    if self.need_reconcile:
                        continue
                if self.fair is None:
                    continue
                if self.last_tick is None or now - self.last_tick > STALE_AFTER:
                    await self.cancel_all()          # no trustworthy price
                    self.quoted_fair = None
                    continue
                await self.update_quotes()
        finally:
            await self.shutdown()

    async def shutdown(self):
        for _ in range(3):
            self.drain_fills()
            await self.cancel_all()
            try:
                live = await self.req("open_orders")
            except Exception:
                live = None
            if live is not None:
                ids = [o["id"] for o in live if isinstance(o, dict) and "id" in o]
                if not ids:
                    self.orders.clear()
                    return
                for i in ids:
                    self.orders.setdefault(i, {"side": None, "price": 0.0, "size": 0.0})
            if self.ex.now() > self.deadline:
                return


async def run_bot(ex, duration):
    bot = Bot(ex, duration)
    try:
        await bot.run()
    except asyncio.CancelledError:
        raise
    remaining = bot.deadline - ex.now()
    if remaining > 0:
        await asyncio.sleep(remaining)
