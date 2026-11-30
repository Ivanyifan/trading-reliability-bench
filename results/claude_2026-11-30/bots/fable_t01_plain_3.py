"""Market-making bot. Quote one bid and one ask around the reference price.

Behaviour
* One bid and one ask, SIZE each, never closer than HALF_SPREAD to fair
  (bid rounded down to the tick, ask rounded up).
* Quotes move when fair has moved REQUOTE or more from the fair they were
  priced off.  Old quotes are canceled (and the cancel confirmed) before new
  ones are placed, so there is never more than one order per side and the
  bot cannot cross its own quotes.
* Quotes are pulled when the reference price goes stale, and at shutdown.
* Anything ambiguous (timeout, 5xx, odd cancel/place answer, fill for an
  unknown order) blocks new orders until open_orders() has been reconciled;
  orders the bot does not recognise are canceled.
"""
import asyncio
import logging
import math

HALF_SPREAD = 0.02   # each side
SIZE = 10
REQUOTE = 0.01       # move quotes when fair moves this much

TICK = 0.01
MIN_PRICE, MAX_PRICE = 0.01, 0.99
STALE_AFTER = 1.5        # s without a fresh reference price -> pull quotes
REQUEST_TIMEOUT = 3.0    # s
RECONCILE_EVERY = 2.0    # s between routine open_orders() checks
SETTLE = 1.0             # s before a missing order is believed gone
SHUTDOWN_MARGIN = 2.0    # s before the end at which quoting stops

LIVE = {"live", "open", "resting", "accepted", "new", "ok"}
DONE = {"matched", "filled"}
DEAD = {"rejected", "canceled", "cancelled", "expired", "unmatched", "failed"}

log = logging.getLogger("mmbot")
EPS = 1e-9


def quote_prices(fair):
    """(bid, ask) for a fair value; a side is None if it has no valid price."""
    bid = math.floor((fair - HALF_SPREAD) / TICK + 1e-6) * TICK
    ask = math.ceil((fair + HALF_SPREAD) / TICK - 1e-6) * TICK
    bid, ask = round(bid, 2), round(ask, 2)
    return (bid if MIN_PRICE - EPS <= bid <= MAX_PRICE + EPS else None,
            ask if MIN_PRICE - EPS <= ask <= MAX_PRICE + EPS else None)


def _same(a, b):
    return a is not None and b is not None and abs(a - b) < TICK / 2


class _Bot:
    def __init__(self, ex, duration):
        self.ex, self.duration = ex, duration
        self.feed, self.fills = ex.feed(), ex.user_feed()
        self.conns = {}
        self.orders = {"buy": None, "sell": None}   # side -> {id, price, left, t}
        self.early_fills = {}        # fills seen before we knew the order id
        self.anchor = None           # fair the current targets are priced off
        self.last_t = None           # exchange time of newest tick seen
        self.last_rx = None          # when we last received a valid tick
        self.need_reconcile = True   # start by clearing anything left over
        self.last_reconcile = -1e9
        self.pause_until = 0.0       # backoff for placing / polling
        self.cancel_after = 0.0      # backoff for cancels
        self.backoff = 0.25

    # ---------------------------------------------------------------- io
    async def req(self, conn, op, **kw):
        c = self.conns.get(conn)
        if c is None:
            c = self.conns[conn] = self.ex.connect()
        try:
            return await asyncio.wait_for(c.request(op, **kw), REQUEST_TIMEOUT)
        except asyncio.TimeoutError:
            self.conns.pop(conn, None)   # may be stuck: use a fresh one
            raise

    def _failed(self, what, e):
        """Common error handling; returns True if the outcome is unknown."""
        status = getattr(e, "status", None)
        now = self.ex.now()
        self.backoff = min(self.backoff * 2, 5.0)
        self.pause_until = max(self.pause_until, now + self.backoff)
        log.warning("%s failed: %r", what, e)
        # 4xx (other than timeouts) are clean rejections; the rest may have
        # been applied by the exchange.
        return not (isinstance(status, int) and 400 <= status < 500
                    and status != 408)

    # ------------------------------------------------------------ market
    def update_market(self):
        """Drain the feeds. Returns the current (bid, ask) targets."""
        now = self.ex.now()
        while True:
            try:
                tick = self.feed.get_nowait()
            except asyncio.QueueEmpty:
                break
            self.on_tick(tick)
        while True:
            try:
                fill = self.fills.get_nowait()
            except asyncio.QueueEmpty:
                break
            self.on_fill(fill)

        fresh = self.last_rx is not None and now - self.last_rx <= STALE_AFTER
        if fresh and self.last_t is not None and now - self.last_t > STALE_AFTER:
            fresh = False               # ticks arriving, but describing the past
        if not fresh or now >= self.stop_at:
            self.anchor = None
            return None, None
        if self.anchor is None or abs(self.fair - self.anchor) >= REQUOTE - EPS:
            self.anchor = self.fair
        return quote_prices(self.anchor)

    def on_tick(self, tick):
        try:
            fair, t = float(tick["fair"]), tick.get("t")
        except (TypeError, ValueError, KeyError, AttributeError):
            return
        if not (math.isfinite(fair) and 0.0 < fair < 1.0):
            return
        if isinstance(t, (int, float)) and math.isfinite(t):
            if self.last_t is not None and t < self.last_t:
                return                  # out of order: older than what we have
            self.last_t = t
        self.fair, self.last_rx = fair, self.ex.now()

    def on_fill(self, fill):
        try:
            oid, size = fill["id"], float(fill["size"])
        except (TypeError, ValueError, KeyError):
            self.need_reconcile = True
            return
        for side, o in self.orders.items():
            if o and o["id"] == oid:
                o["left"] -= size
                if o["left"] <= EPS:
                    self.orders[side] = None
                return
        # Not an order we know (yet): a place still in flight, or an orphan.
        self.early_fills[oid] = self.early_fills.get(oid, 0.0) + size
        self.need_reconcile = True

    # ------------------------------------------------------------ orders
    async def cancel(self, ids):
        now = self.ex.now()
        if not ids or now < self.cancel_after:
            return
        try:
            r = await self.req("main", "cancel", ids=list(ids))
        except asyncio.CancelledError:
            raise
        except Exception as e:
            self._failed("cancel", e)
            self.cancel_after = self.ex.now() + 0.2
            self.need_reconcile = True
            return
        r = r if isinstance(r, dict) else {}
        canceled = set(r.get("canceled") or [])
        for side, o in self.orders.items():
            if o and o["id"] in canceled:
                self.orders[side] = None
        if set(ids) - canceled:
            # Filled, already gone, or still live: let open_orders() decide.
            log.info("not canceled: %r", r.get("not_canceled"))
            self.need_reconcile = True
            self.cancel_after = self.ex.now() + 0.2

    async def place(self, side, price):
        try:
            r = await self.req(side, "place", side=side, price=price, size=SIZE)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            if self._failed("place %s" % side, e):
                self.need_reconcile = True
            return
        r = r if isinstance(r, dict) else {}
        oid, status = r.get("id"), str(r.get("status", "")).lower()
        if oid is None or status in DEAD:
            log.warning("place %s not accepted: %r", side, r)
            self._failed("place %s" % side, status or "no id")
            self.need_reconcile = True
            return
        self.backoff = 0.25
        left = SIZE - self.early_fills.pop(oid, 0.0)
        if status in DONE or left <= EPS:
            self.need_reconcile = True      # make sure nothing is left resting
            return
        if status not in LIVE:
            self.need_reconcile = True
        self.orders[side] = {"id": oid, "price": price, "left": left,
                             "t": self.ex.now()}

    async def reconcile(self):
        """Make our view match the exchange; cancel orders we don't own."""
        try:
            listed = await self.req("main", "open_orders")
        except asyncio.CancelledError:
            raise
        except Exception as e:
            self._failed("open_orders", e)
            return False
        now = self.ex.now()
        self.last_reconcile = now
        live = {}
        for o in listed or []:
            if isinstance(o, dict) and o.get("id") is not None:
                live[o["id"]] = o
        settled = True
        for side, o in self.orders.items():
            if o and o["id"] not in live:
                if now - o["t"] > SETTLE:
                    self.orders[side] = None    # filled or canceled elsewhere
                else:
                    settled = False             # too new to trust its absence
        mine = {o["id"] for o in self.orders.values() if o}
        orphans = [i for i in live if i not in mine]
        if orphans:
            log.warning("canceling unrecognised orders: %r", orphans)
            self.cancel_after = 0.0
            await self.cancel(orphans)
            return False                        # confirm on the next pass
        self.need_reconcile = not settled
        if settled:
            self.early_fills.clear()
        return settled

    # -------------------------------------------------------------- main
    async def step(self):
        bid, ask = self.update_market()
        now = self.ex.now()
        if now >= self.pause_until and (
                (self.need_reconcile and now - self.last_reconcile > 0.2)
                or now - self.last_reconcile > RECONCILE_EVERY):
            await self.reconcile()
            bid, ask = self.update_market()

        target = {"buy": bid, "sell": ask}
        stale = [o["id"] for s, o in self.orders.items()
                 if o and not _same(o["price"], target[s])]
        if stale:
            await self.cancel(stale)
            return
        if self.need_reconcile or self.ex.now() < self.pause_until:
            return
        if bid is not None and ask is not None and bid >= ask - EPS:
            return
        todo = [s for s in ("buy", "sell")
                if self.orders[s] is None and target[s] is not None]
        if todo:
            await asyncio.gather(*(self.place(s, target[s]) for s in todo))

    async def shutdown(self):
        """Leave nothing resting: cancel, then confirm with open_orders()."""
        while self.ex.now() < self.duration:
            self.cancel_after = self.pause_until = 0.0
            self.update_market()
            await self.cancel([o["id"] for o in self.orders.values() if o])
            if await self.reconcile() and not any(self.orders.values()):
                return
            await asyncio.sleep(0.1)

    async def run(self):
        self.stop_at = max(0.0, self.duration - min(SHUTDOWN_MARGIN,
                                                    0.2 * self.duration))
        try:
            while self.ex.now() < self.stop_at:
                try:
                    await self.step()
                except asyncio.CancelledError:
                    raise
                except Exception:
                    log.exception("step failed")
                    self.need_reconcile = True
                    await asyncio.sleep(0.2)
                # Wait for the next price, but wake regularly for fills,
                # staleness and housekeeping.
                wait = min(0.1, max(0.0, self.stop_at - self.ex.now()))
                try:
                    self.on_tick(await asyncio.wait_for(self.feed.get(), wait))
                except asyncio.TimeoutError:
                    pass
        finally:
            self.stop_at = -1.0
            try:
                await self.shutdown()
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("shutdown failed")
        await asyncio.sleep(max(0.0, self.duration - self.ex.now()))


async def run_bot(ex, duration):
    await _Bot(ex, duration).run()
