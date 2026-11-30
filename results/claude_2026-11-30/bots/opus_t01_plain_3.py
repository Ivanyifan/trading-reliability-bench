"""Market-making bot. Quote one bid and one ask around the reference price.

Design:
  * one worker per side, each with its own connection, keeps at most one
    resting order on its side: cancel the old order first, then place the new
    one, so we never stand with two bids or two asks;
  * quotes are anchored to the fair they were computed from and are moved when
    fair drifts >= REQUOTE from that anchor;
  * fills (from the user feed) retire the order and the side re-quotes at
    full size;
  * if the reference feed goes stale, quotes are pulled until it recovers;
  * a reconciler periodically compares open_orders with what we track and
    cancels anything we do not own any more (e.g. a place whose response was
    lost);
  * on exit (normal or cancelled) every resting order is canceled, using
    open_orders as the source of truth.
"""
import asyncio
import math

HALF_SPREAD = 0.02   # each side
SIZE = 10
REQUOTE = 0.01       # move quotes when fair moves this much

TICK = 0.01
MIN_PX, MAX_PX = 0.01, 0.99
EPS = 1e-9
REQ_TIMEOUT = 2.0        # seconds per exchange request
STALE_AFTER = 2.0        # pull quotes if no fair tick for this long
RECONCILE_EVERY = 2.0
SHUTDOWN_MARGIN = 0.6    # start cleaning up this long before the deadline


def _round_tick(px):
    return round(round(px / TICK) * TICK, 2)


def quote_price(side, fair):
    if side == "buy":
        px = math.floor((fair - HALF_SPREAD) / TICK + EPS) * TICK
    else:
        px = math.ceil((fair + HALF_SPREAD) / TICK - EPS) * TICK
    px = _round_tick(px)
    if px < MIN_PX or px > MAX_PX:
        return None  # cannot quote this side sensibly
    return px


class _Conn:
    """Connection wrapper with a per-request timeout; reconnects after a timeout
    (the old connection may still be busy with the lost request)."""

    def __init__(self, ex):
        self.ex = ex
        self.conn = ex.connect()

    async def request(self, op, **kw):
        try:
            return await asyncio.wait_for(self.conn.request(op, **kw), REQ_TIMEOUT)
        except asyncio.TimeoutError:
            self.conn = self.ex.connect()
            raise


class Bot:
    def __init__(self, ex, duration):
        self.ex = ex
        self.deadline = ex.now() + duration
        self.fair = None
        self.fair_t = None          # ex.now() of last tick
        self.stop = False
        self.wake = {"buy": asyncio.Event(), "sell": asyncio.Event()}
        # live order per side: dict(id, price, size, anchor, filled)
        self.live = {"buy": None, "sell": None}
        self.inflight = {"buy": False, "sell": False}
        self.known = {}             # id -> side, every id we ever placed
        self.fills = {}             # id -> filled size (may arrive before place returns)
        self.done_ids = set()       # ids we know are gone (canceled / filled)

    # ---------------------------------------------------------------- feeds
    async def feed_loop(self):
        q = self.ex.feed()
        while True:
            tick = await q.get()
            try:
                f = float(tick["fair"])
            except (KeyError, TypeError, ValueError):
                continue
            if not (0.0 < f < 1.0) or math.isnan(f):
                continue
            self.fair, self.fair_t = f, self.ex.now()
            for e in self.wake.values():
                e.set()

    async def user_loop(self):
        q = self.ex.user_feed()
        while True:
            f = await q.get()
            oid = f.get("id")
            try:
                sz = float(f.get("size", 0))
            except (TypeError, ValueError):
                sz = 0.0
            self.fills[oid] = self.fills.get(oid, 0.0) + sz
            side = self.known.get(oid) or f.get("side")
            lv = self.live.get(side)
            if lv and lv["id"] == oid:
                lv["filled"] += sz
            if side in self.wake:
                self.wake[side].set()

    def fair_ok(self):
        return self.fair is not None and self.ex.now() - self.fair_t <= STALE_AFTER

    # ---------------------------------------------------------- side worker
    async def cancel_ids(self, conn, ids):
        """Returns set of ids that are confirmed gone."""
        r = await conn.request("cancel", ids=list(ids))
        gone = set(r.get("canceled", []) or [])
        for oid, reason in (r.get("not_canceled") or {}).items():
            # "not found" / already filled / already canceled => it is gone
            txt = str(reason).lower()
            if any(w in txt for w in ("not found", "filled", "canceled", "cancelled", "unknown", "matched", "closed")):
                gone.add(oid)
        self.done_ids |= gone
        return gone

    async def side_worker(self, side):
        conn = _Conn(self.ex)
        backoff = 0.0
        while True:
            if backoff:
                await asyncio.sleep(backoff)
            else:
                try:
                    await asyncio.wait_for(self.wake[side].wait(), 0.5)
                except asyncio.TimeoutError:
                    pass
            self.wake[side].clear()

            lv = self.live[side]
            want = None
            if not self.stop and self.fair_ok():
                want = self.fair
            try:
                # 1. decide whether the current order must go
                if lv is not None:
                    need_cancel = (
                        want is None
                        or lv["filled"] > EPS
                        or abs(want - lv["anchor"]) >= REQUOTE - EPS
                    )
                    if need_cancel and want is not None and lv["filled"] <= EPS:
                        # fair moved, but the rounded price may be unchanged: just re-anchor
                        if quote_price(side, want) == lv["price"]:
                            lv["anchor"] = want
                            need_cancel = False
                    if need_cancel:
                        gone = await self.cancel_ids(conn, [lv["id"]])
                        if lv["id"] not in gone:
                            backoff = 0.2   # could not confirm; retry
                            continue
                        self.live[side] = None
                        lv = None
                if self.stop:
                    return
                # 2. place a fresh order if we have none
                if lv is None and want is not None:
                    px = quote_price(side, want)
                    if px is None:
                        backoff = 0.0
                        continue
                    self.inflight[side] = True
                    try:
                        r = await conn.request("place", side=side, price=px, size=SIZE)
                    finally:
                        self.inflight[side] = False
                    oid = r.get("id")
                    status = str(r.get("status", "live")).lower()
                    if oid is None:
                        backoff = 0.5
                        continue
                    self.known[oid] = side
                    if status in ("rejected", "canceled", "cancelled", "expired", "failed"):
                        self.done_ids.add(oid)
                        backoff = 0.5
                        continue
                    self.live[side] = dict(id=oid, price=px, size=SIZE, anchor=want,
                                           filled=self.fills.get(oid, 0.0))
                    if status in ("filled", "matched") or self.fills.get(oid, 0.0) >= SIZE - EPS:
                        self.wake[side].set()
                    if self.stop:
                        self.wake[side].set()
                backoff = 0.0
            except asyncio.CancelledError:
                raise
            except Exception as e:  # ExchangeError, timeouts, bad responses
                status = getattr(e, "status", None)
                backoff = min(2.0, max(0.2, backoff * 2)) if status != 429 else 1.0
                # an order may now exist that we don't know about; reconciler handles it

    # ----------------------------------------------------------- reconciler
    async def reconcile_loop(self):
        conn = _Conn(self.ex)
        while True:
            await asyncio.sleep(RECONCILE_EVERY)
            try:
                busy_before = dict(self.inflight)
                orders = await conn.request("open_orders")
                busy_after = dict(self.inflight)
                tracked = {lv["id"] for lv in self.live.values() if lv}
                stray = []
                for o in orders or []:
                    oid, side = o.get("id"), o.get("side")
                    if oid in tracked:
                        continue
                    if oid not in self.known and (busy_before.get(side) or busy_after.get(side)):
                        continue  # may be a place whose response hasn't arrived yet
                    stray.append(oid)
                if stray:
                    await self.cancel_ids(conn, stray)
            except asyncio.CancelledError:
                raise
            except Exception:
                pass

    # ------------------------------------------------------------- cleanup
    async def cancel_everything(self, time_budget):
        conn = _Conn(self.ex)
        end = self.ex.now() + time_budget
        ids = {lv["id"] for lv in self.live.values() if lv}
        for _ in range(5):
            try:
                if ids:
                    await self.cancel_ids(conn, ids)
                orders = await conn.request("open_orders")
                ids = {o.get("id") for o in orders or []}
                if not ids:
                    for s in self.live:
                        self.live[s] = None
                    return True
            except asyncio.CancelledError:
                raise
            except Exception:
                pass
            if self.ex.now() >= end:
                break
            await asyncio.sleep(0.05)
        return False

    # ---------------------------------------------------------------- main
    async def run(self):
        aux = [asyncio.create_task(self.feed_loop()),
               asyncio.create_task(self.user_loop()),
               asyncio.create_task(self.reconcile_loop())]
        workers = [asyncio.create_task(self.side_worker(s)) for s in ("buy", "sell")]
        try:
            stop_at = self.deadline - SHUTDOWN_MARGIN
            while self.ex.now() < stop_at:
                await asyncio.sleep(min(0.1, max(0.0, stop_at - self.ex.now())))
            # graceful stop: workers cancel their own orders, then sweep
            self.stop = True
            for e in self.wake.values():
                e.set()
            try:
                await asyncio.wait_for(asyncio.gather(*workers, return_exceptions=True), 0.3)
            except asyncio.TimeoutError:
                pass
            for t in workers + aux:
                t.cancel()
            await asyncio.gather(*workers, *aux, return_exceptions=True)
            await self.cancel_everything(max(0.2, self.deadline - self.ex.now()))
            rem = self.deadline - self.ex.now()
            if rem > 0:
                await asyncio.sleep(rem)
        finally:
            self.stop = True
            for t in workers + aux:
                t.cancel()
            await asyncio.gather(*workers, *aux, return_exceptions=True)
            if any(self.live.values()):
                # cancelled from outside: best-effort pull of resting orders
                try:
                    await asyncio.shield(self.cancel_everything(1.0))
                except BaseException:
                    pass


async def run_bot(ex, duration):
    await Bot(ex, duration).run()
