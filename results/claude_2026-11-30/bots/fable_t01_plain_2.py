"""Market-making bot. Quote one bid and one ask around the reference price.

Design notes
* One worker per side, each on its own connection, so bid and ask move in
  parallel.  A side always cancels (and confirms) its old order before placing
  a new one, so there is never more than one order per side.
* Quotes are pulled if the reference feed goes quiet: we never leave quotes
  resting around a price we can no longer see.
* A request whose outcome is unknown (timeout, 5xx, dropped connection) is
  followed by a reconcile against open_orders(); the same reconcile runs
  periodically and cancels anything we are not tracking.
* Everything is canceled, and verified canceled, before run_bot returns.
"""
import asyncio
import logging
import math

HALF_SPREAD = 0.02   # each side
SIZE = 10
REQUOTE = 0.01       # move quotes when fair moves this much

TICK = 0.01
MIN_PRICE, MAX_PRICE = 0.01, 0.99
STALE_AFTER = 2.0        # s without a fresh reference price -> pull quotes
REQUEST_TIMEOUT = 3.0    # s
RECONCILE_EVERY = 5.0    # s between routine open_orders() checks
SETTLE = 2.0             # s before a new order must show up in open_orders()
SHUTDOWN_MARGIN = 1.0    # s reserved at the end for canceling everything
BACKOFF_MIN, BACKOFF_MAX = 0.2, 5.0
GONE_WORDS = ("not found", "filled", "matched", "cancel", "unknown order", "expired")
DEAD_STATUSES = ("rejected", "canceled", "cancelled", "expired", "failed")
DONE_STATUSES = ("filled", "matched")

log = logging.getLogger("mmbot")


class _Rejected(Exception):
    """The exchange definitely did not act on the request."""


class _Uncertain(Exception):
    """The request may or may not have been applied."""


def _cents(x):
    return int(round(x * 100))


def quote_cents(fair):
    """(bid, ask) in integer cents, never closer than HALF_SPREAD to fair.
    A side is None when its price would fall outside the valid range."""
    bid = math.floor((fair - HALF_SPREAD) / TICK + 1e-6)
    ask = math.ceil((fair + HALF_SPREAD) / TICK - 1e-6)
    lo, hi = _cents(MIN_PRICE), _cents(MAX_PRICE)
    return (bid if lo <= bid <= hi else None, ask if lo <= ask <= hi else None)


class _Side:
    def __init__(self, bot, name):
        self.bot, self.name = bot, name
        self.conn = bot.ex.connect()
        self.live = None            # {"id", "px" (cents), "t", "replace"}
        self.wake = asyncio.Event()
        self.need_reconcile = True  # start by clearing leftovers
        self.uncertain = False
        self.next_reconcile = 0.0
        self.backoff = 0.0
        self.other = None

    # ---- transport -------------------------------------------------------
    async def req(self, op, **kw):
        try:
            r = await asyncio.wait_for(self.conn.request(op, **kw), REQUEST_TIMEOUT)
        except asyncio.CancelledError:
            raise
        except asyncio.TimeoutError:
            self.conn = self.bot.ex.connect()   # old one may be stuck
            raise _Uncertain(f"{op} timed out")
        except Exception as e:
            status = getattr(e, "status", None)
            if status is None:
                self.conn = self.bot.ex.connect()
                raise _Uncertain(f"{op}: {e!r}")
            if status == 429 or 400 <= status < 500 and status not in (408, 409, 425):
                raise _Rejected(f"{op}: {e}")
            raise _Uncertain(f"{op}: {e}")
        return r

    def fail(self):
        self.backoff = min(BACKOFF_MAX, max(BACKOFF_MIN, self.backoff * 2))

    # ---- actions ---------------------------------------------------------
    async def cancel_live(self):
        oid = self.live["id"]
        try:
            r = await self.req("cancel", ids=[oid]) or {}
        except (_Rejected, _Uncertain) as e:
            log.warning("%s cancel failed: %s", self.name, e)
            self.need_reconcile = True
            self.fail()
            return
        if oid in (r.get("canceled") or []):
            self.live = None
            self.backoff = 0.0
            return
        reason = str((r.get("not_canceled") or {}).get(oid, "")).lower()
        if any(w in reason for w in GONE_WORDS):
            self.live = None            # already filled / gone
            self.backoff = 0.0
        else:                           # still resting (or unclear): retry
            log.warning("%s cancel of %s not done: %r", self.name, oid, reason)
            self.need_reconcile = True
            self.fail()

    async def place(self, px):
        try:
            r = await self.req("place", side=self.name, price=px / 100.0, size=SIZE)
        except _Rejected as e:
            log.warning("%s place rejected: %s", self.name, e)
            self.fail()
            return
        except _Uncertain as e:
            log.warning("%s place outcome unknown: %s", self.name, e)
            self.need_reconcile = self.uncertain = True
            self.fail()
            return
        r = r if isinstance(r, dict) else {}
        oid, status = r.get("id"), str(r.get("status", "")).lower()
        if oid is None or status in DEAD_STATUSES:
            log.warning("%s place not accepted: %r", self.name, r)
            self.fail()
            return
        self.backoff = 0.0
        if status in DONE_STATUSES:
            return                      # traded immediately; nothing resting
        filled = self.bot.filled.get(oid, 0.0)   # fill may beat the response
        if filled >= SIZE - 1e-9:
            return
        self.live = {"id": oid, "px": px, "t": self.bot.ex.now(), "replace": filled > 0}

    async def reconcile(self):
        """Make the exchange's view of this side match ours."""
        try:
            orders = await self.req("open_orders") or []
        except (_Rejected, _Uncertain) as e:
            log.warning("%s open_orders failed: %s", self.name, e)
            self.fail()
            return
        now = self.bot.ex.now()
        ids = [o.get("id") for o in orders
               if isinstance(o, dict) and o.get("side", self.name) == self.name]
        if self.live and self.live["id"] not in ids and now - self.live["t"] > SETTLE:
            self.live = None            # filled or canceled without us seeing it
        mine = self.live["id"] if self.live else None
        other = self.other.live["id"] if self.other.live else None
        orphans = [i for i in ids if i is not None and i not in (mine, other)]
        if orphans:
            log.warning("%s canceling untracked orders %s", self.name, orphans)
            try:
                r = await self.req("cancel", ids=orphans) or {}
            except (_Rejected, _Uncertain) as e:
                log.warning("%s orphan cancel failed: %s", self.name, e)
                self.fail()
                return
            bad = {i: why for i, why in (r.get("not_canceled") or {}).items()
                   if not any(w in str(why).lower() for w in GONE_WORDS)}
            if bad:
                self.fail()
                return                  # try again next loop
        self.need_reconcile = False
        # an order from a request of unknown outcome can still land late
        self.next_reconcile = now + (SETTLE if self.uncertain else RECONCILE_EVERY)
        self.uncertain = False

    # ---- main loop -------------------------------------------------------
    def crosses(self, px):
        o = self.other.live
        if not o:
            return False
        return px >= o["px"] if self.name == "buy" else px <= o["px"]

    async def run(self):
        bot = self.bot
        while not bot.stopping:
            if self.backoff:
                await asyncio.sleep(self.backoff)
                if bot.stopping:
                    break
            self.wake.clear()
            want = bot.desired(self.name)
            live = self.live
            if live and (want != live["px"] or live["replace"]):
                await self.cancel_live()        # pulling a wrong quote comes first
                continue
            if self.need_reconcile or bot.ex.now() >= self.next_reconcile:
                await self.reconcile()
                continue
            if live is None and want is not None and not self.crosses(want):
                await self.place(want)
                self.other.wake.set()
                continue
            try:
                await asyncio.wait_for(self.wake.wait(), 0.2)
            except asyncio.TimeoutError:
                pass


class _Bot:
    def __init__(self, ex):
        self.ex = ex
        self.stopping = False
        self.anchor = None          # fair the current quotes are built around
        self.last_tick = None       # ex.now() of the last usable tick
        self.filled = {}            # order id -> filled size
        self.buy, self.sell = _Side(self, "buy"), _Side(self, "sell")
        self.buy.other, self.sell.other = self.sell, self.buy
        self.sides = (self.buy, self.sell)

    def desired(self, name):
        if self.stopping or self.anchor is None or self.last_tick is None:
            return None
        if self.ex.now() - self.last_tick > STALE_AFTER:
            return None
        bid, ask = quote_cents(self.anchor)
        return bid if name == "buy" else ask

    def kick(self):
        for s in self.sides:
            s.wake.set()

    async def watch_fair(self):
        q = self.ex.feed()
        while True:
            tick = await q.get()
            while not q.empty():            # only the newest price matters
                tick = q.get_nowait()
            try:
                fair = float(tick["fair"])
            except (KeyError, TypeError, ValueError):
                continue
            if not (0.0 < fair < 1.0):      # also drops NaN
                continue
            now = self.ex.now()
            t = tick.get("t")
            if isinstance(t, (int, float)) and now - t > STALE_AFTER:
                continue                    # delayed data: not a live price
            was_stale = self.last_tick is None or now - self.last_tick > STALE_AFTER
            self.last_tick = now
            if self.anchor is None or abs(fair - self.anchor) >= REQUOTE - 1e-9:
                self.anchor = fair
                self.kick()
            elif was_stale:
                self.kick()

    async def watch_fills(self):
        q = self.ex.user_feed()
        while True:
            f = await q.get()
            try:
                oid, size = f["id"], float(f.get("size", SIZE))
            except (KeyError, TypeError, ValueError):
                continue
            total = self.filled[oid] = self.filled.get(oid, 0.0) + size
            log.info("fill %s", f)
            for s in self.sides:
                if s.live and s.live["id"] == oid:
                    if total >= SIZE - 1e-9:
                        s.live = None           # fully filled: quote again
                    else:
                        s.live["replace"] = True  # partial: refresh to full size
                    s.wake.set()

    async def flatten_orders(self, deadline):
        """Cancel everything we have resting and confirm the book is empty."""
        conn, clean, delay = self.ex.connect(), 0, 0.05
        while self.ex.now() < deadline:
            left = max(0.05, min(REQUEST_TIMEOUT, deadline - self.ex.now()))
            try:
                orders = await asyncio.wait_for(conn.request("open_orders"), left) or []
                ids = [o["id"] for o in orders if isinstance(o, dict) and "id" in o]
                if not ids:
                    clean += 1
                    if clean >= 2:
                        return True
                    await asyncio.sleep(0.1)    # let any late order surface
                    continue
                clean = 0
                await asyncio.wait_for(conn.request("cancel", ids=ids), left)
                delay = 0.05
            except asyncio.CancelledError:
                raise
            except Exception as e:
                log.warning("shutdown cancel failed, retrying: %r", e)
                if getattr(e, "status", None) is None:
                    conn = self.ex.connect()
                await asyncio.sleep(delay)
                delay = min(1.0, delay * 2)
        return False


async def run_bot(ex, duration):
    start = ex.now()
    end = start + duration
    stop_at = end - min(SHUTDOWN_MARGIN, duration * 0.2)
    bot = _Bot(ex)
    aux = [asyncio.ensure_future(bot.watch_fair()), asyncio.ensure_future(bot.watch_fills())]
    workers = [asyncio.ensure_future(s.run()) for s in bot.sides]
    try:
        while ex.now() < stop_at:
            await asyncio.sleep(min(0.25, max(0.0, stop_at - ex.now())))
            for i, w in enumerate(workers):     # a worker must never stay dead
                if w.done() and not w.cancelled():
                    log.error("%s worker died: %r", bot.sides[i].name, w.exception())
                    bot.sides[i].need_reconcile = True
                    workers[i] = asyncio.ensure_future(bot.sides[i].run())
    finally:
        bot.stopping = True
        bot.kick()
        try:
            # let in-flight requests finish so no order lands after the sweep
            await asyncio.wait(workers, timeout=max(0.1, min(REQUEST_TIMEOUT, end - ex.now() - 0.3)))
        finally:
            for t in workers + aux:
                t.cancel()
    if not await bot.flatten_orders(end + 2 * REQUEST_TIMEOUT):
        log.error("could not confirm all orders canceled at shutdown")
    await asyncio.sleep(max(0.0, end - ex.now()))
