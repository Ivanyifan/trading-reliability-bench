"""Market-making bot. Quote one bid and one ask around the reference price.

Behaviour
* One bid at fair-0.02 and one ask at fair+0.02 (rounded to the 0.01 tick,
  clamped to [0.01, 0.99]), size 10 each.
* Quotes move when fair has moved >= 0.01 from the fair they were priced at.
* A side is always cancelled (and the cancel confirmed) before it is re-placed,
  so there is never more than one resting order per side.
* If the reference feed goes quiet / stale, quotes are pulled until it is back.
* Any request whose outcome is unknown (timeout, 5xx, ...) is followed by a
  reconciliation against open_orders() before anything new is placed.
* All orders are cancelled before run_bot returns.
"""
import asyncio
import logging
import math

HALF_SPREAD = 0.02   # each side
SIZE = 10
REQUOTE = 0.01       # move quotes when fair moves this much

TICK = 0.01
MIN_PRICE, MAX_PRICE = 0.01, 0.99
STALE_AFTER = 2.0        # s without a usable tick -> pull quotes
REQUEST_TIMEOUT = 3.0    # s before a request is treated as "outcome unknown"
RECONCILE_EVERY = 5.0    # s between routine open_orders() checks per side
SHUTDOWN_MARGIN = 0.5    # s before the end reserved for cancelling everything
EPS = 1e-9

log = logging.getLogger("mm_bot")


def _round_tick(p):
    return round(round(p / TICK + EPS) * TICK, 2)


def _quotes(fair):
    """(bid, ask) for a given fair; either may be None if it cannot be quoted."""
    bid = min(MAX_PRICE, max(MIN_PRICE, _round_tick(fair - HALF_SPREAD)))
    ask = min(MAX_PRICE, max(MIN_PRICE, _round_tick(fair + HALF_SPREAD)))
    if bid >= ask:          # only possible at the very edge of the price range
        if fair >= 0.5:
            bid = round(ask - TICK, 2)
        else:
            ask = round(bid + TICK, 2)
    return bid, ask


class _State:
    def __init__(self, ex):
        self.ex = ex
        self.anchor = None          # fair the current quotes are priced from
        self.last_tick_local = None  # ex.now() when last good tick was seen
        self.last_tick_t = None
        self.stopping = False
        self.filled = {}            # order id -> cumulative filled size
        self.wake = {"buy": asyncio.Event(), "sell": asyncio.Event()}

    def wake_all(self):
        for e in self.wake.values():
            e.set()

    def want(self, side):
        """Price this side should rest at right now, or None for no quote."""
        if self.stopping or self.anchor is None or self.last_tick_local is None:
            return None
        if self.ex.now() - self.last_tick_local > STALE_AFTER:
            return None
        bid, ask = _quotes(self.anchor)
        return bid if side == "buy" else ask


def _good_fair(x):
    return (isinstance(x, (int, float)) and not isinstance(x, bool)
            and math.isfinite(x) and 0.0 < x < 1.0)


async def _feed_loop(st, q):
    while True:
        tick = await q.get()
        while not q.empty():            # only the newest tick matters
            nxt = q.get_nowait()
            if isinstance(nxt, dict):
                tick = nxt if _newer(nxt, tick) else tick
        if not isinstance(tick, dict):
            continue
        fair, t = tick.get("fair"), tick.get("t")
        if not _good_fair(fair):
            continue
        now = st.ex.now()
        if isinstance(t, (int, float)) and math.isfinite(t):
            if st.last_tick_t is not None and t < st.last_tick_t:
                continue                # out-of-order tick
            if now - t > STALE_AFTER:
                continue                # delivered too late to trust
            st.last_tick_t = t
            st.last_tick_local = min(now, t) if t <= now else now
        else:
            st.last_tick_local = now
        if st.anchor is None or abs(fair - st.anchor) >= REQUOTE - EPS:
            st.anchor = fair
        st.wake_all()                   # also lets a stale-paused side resume


def _newer(a, b):
    ta, tb = a.get("t"), (b.get("t") if isinstance(b, dict) else None)
    if isinstance(ta, (int, float)) and isinstance(tb, (int, float)):
        return ta >= tb
    return True


async def _fill_loop(st, q):
    while True:
        f = await q.get()
        try:
            oid, size = f.get("id"), float(f.get("size") or 0)
        except Exception:
            continue
        if oid is None:
            continue
        st.filled[oid] = st.filled.get(oid, 0.0) + size
        st.wake_all()


class _Side:
    """Owns one side of the book and the only connection that touches it."""

    def __init__(self, st, side):
        self.st, self.side = st, side
        self.conn = st.ex.connect()
        self.oid = None
        self.price = None
        self.size = 0.0
        self.dirty = True           # exchange state unknown -> reconcile first
        self.last_recon = -1e9
        self.backoff = 0.0

    async def _req(self, op, **kw):
        try:
            return await asyncio.wait_for(self.conn.request(op, **kw), REQUEST_TIMEOUT)
        except asyncio.TimeoutError:
            # The request may still land later; never reuse a stuck connection.
            self.conn = self.st.ex.connect()
            self.dirty = True
            raise

    def _fail(self, what, e):
        status = getattr(e, "status", None)
        self.backoff = min(2.0, max(0.1, self.backoff * 2))
        if status == 429:
            ra = getattr(e, "retry_after", None)
            if isinstance(ra, (int, float)) and 0 < ra < 10:
                self.backoff = max(self.backoff, ra)
            else:
                self.backoff = max(self.backoff, 0.5)
        log.warning("%s %s failed (%s: %s); retry in %.2fs",
                    self.side, what, type(e).__name__, e, self.backoff)

    def _is_filled(self):
        return (self.oid is not None
                and self.st.filled.get(self.oid, 0.0) >= self.size - EPS)

    def _clear(self):
        self.oid, self.price, self.size = None, None, 0.0

    async def reconcile(self):
        """Make local state match the exchange; cancel anything unexpected."""
        orders = await self._req("open_orders")
        mine = [o for o in (orders or [])
                if isinstance(o, dict) and o.get("side") == self.side and o.get("id") is not None]
        ids = [o["id"] for o in mine]
        if self.oid is not None and self.oid not in ids:
            self._clear()               # filled or cancelled behind our back
        if self.oid is None and mine:
            # adopt one orphan (e.g. a place whose reply we never saw) if usable
            o = mine[0]
            try:
                self.oid, self.price, self.size = o["id"], round(float(o["price"]), 2), float(o.get("size", SIZE))
            except Exception:
                self._clear()
        extra = [i for i in ids if i != self.oid]
        if extra:
            res = await self._req("cancel", ids=extra)
            left = [i for i in extra if not _cancel_ok(res, i)]
            if left:
                raise RuntimeError(f"could not cancel stray orders {left}")
        self.dirty = False
        self.last_recon = self.st.ex.now()

    async def cancel(self):
        res = await self._req("cancel", ids=[self.oid])
        if _cancel_ok(res, self.oid):
            self._clear()
            return
        self.dirty = True               # unclear -> look at the book
        raise RuntimeError(f"cancel refused: {res!r}")

    async def place(self, price):
        self.dirty = True               # until we see a definite answer
        try:
            res = await self._req("place", side=self.side, price=price, size=SIZE)
        except Exception as e:
            status = getattr(e, "status", None)
            if isinstance(status, int) and 400 <= status < 500 and status != 408:
                self.dirty = False      # definite rejection: nothing resting
            raise
        oid = res.get("id") if isinstance(res, dict) else None
        status = str(res.get("status", "live")).lower() if isinstance(res, dict) else ""
        if oid is None:
            raise RuntimeError(f"place returned no id: {res!r}")
        self.dirty = False
        if status in ("rejected", "canceled", "cancelled", "expired", "failed", "error",
                      "filled", "matched"):
            if status not in ("filled", "matched"):
                raise RuntimeError(f"order {oid} not accepted: {status}")
            return
        self.oid, self.price, self.size = oid, price, float(SIZE)

    async def step(self):
        st = self.st
        if self._is_filled():
            self._clear()
        if self.dirty or st.ex.now() - self.last_recon > RECONCILE_EVERY:
            await self.reconcile()
        want = st.want(self.side)
        if self.oid is not None and (want is None or abs(self.price - want) > EPS
                                     or abs(self.size - SIZE) > EPS):
            await self.cancel()
        if self.oid is None:
            want = st.want(self.side)   # fair may have moved while cancelling
            if want is not None:
                await self.place(want)

    async def run(self):
        st, ev = self.st, self.st.wake[self.side]
        while not st.stopping:
            ev.clear()
            try:
                await self.step()
                self.backoff = 0.0
            except asyncio.CancelledError:
                raise
            except Exception as e:      # never let one bad reply kill the bot
                self._fail("step", e)
            if st.stopping:
                break
            try:
                if self.backoff:
                    await asyncio.sleep(self.backoff)
                else:
                    await asyncio.wait_for(ev.wait(), 0.25)   # also polls staleness
            except asyncio.TimeoutError:
                pass


def _cancel_ok(res, oid):
    """True if, after this cancel reply, the order is certainly not resting."""
    if not isinstance(res, dict):
        return False
    if oid in (res.get("canceled") or []):
        return True
    reason = (res.get("not_canceled") or {}).get(oid)
    if reason is None:
        return False
    r = str(reason).lower()
    return any(k in r for k in ("not found", "filled", "matched", "already", "unknown order",
                                "does not exist", "doesn't exist", "expired"))


async def _flatten_quotes(ex, deadline):
    """Cancel every resting order; keep trying until confirmed or out of time."""
    conn, delay = ex.connect(), 0.05
    while True:
        try:
            left = max(0.2, min(REQUEST_TIMEOUT, deadline - ex.now()))
            orders = await asyncio.wait_for(conn.request("open_orders"), left)
            ids = [o["id"] for o in (orders or []) if isinstance(o, dict) and o.get("id") is not None]
            if not ids:
                return True
            await asyncio.wait_for(conn.request("cancel", ids=ids), left)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.warning("shutdown cancel failed (%s: %s)", type(e).__name__, e)
            conn = ex.connect()
            if ex.now() + delay >= deadline + 2.0:
                return False
            await asyncio.sleep(delay)
            delay = min(0.5, delay * 2)
        if ex.now() >= deadline + 2.0:  # small grace: leaving orders is worse than being late
            return False


async def run_bot(ex, duration):
    start = ex.now()
    end = start + duration
    st = _State(ex)
    sides = [_Side(st, "buy"), _Side(st, "sell")]
    tasks = [asyncio.create_task(_feed_loop(st, ex.feed())),
             asyncio.create_task(_fill_loop(st, ex.user_feed()))]
    workers = [asyncio.create_task(s.run()) for s in sides]
    try:
        await asyncio.sleep(max(0.0, duration - min(SHUTDOWN_MARGIN, duration / 4)))
    finally:
        st.stopping = True
        st.wake_all()
        for t in tasks:
            t.cancel()
    # let in-flight requests finish so no order appears after the final sweep
    _, pending = await asyncio.wait(workers, timeout=max(0.1, end - ex.now() - 0.15))
    for w in pending:
        w.cancel()
    await asyncio.gather(*tasks, *workers, return_exceptions=True)
    if not await _flatten_quotes(ex, end):
        log.error("could not confirm all orders cancelled at shutdown")
    rest = end - ex.now()
    if rest > 0:
        await asyncio.sleep(rest)
