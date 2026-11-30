"""Market-making bot. Quote one bid and one ask around the reference price.

Design notes
* The feed reader never does network I/O: it only updates the target prices
  and kicks off work, so a slow request can never delay reacting to a tick.
* Every request goes out on a connection that is idle right now (a pool that
  opens a new connection rather than queueing).  Cancels have their own pool,
  so a cancel never waits behind a place or behind another cancel.
* About 1 request in 175 is held up for 0.65-1.8 s before the exchange sees
  it.  A cancel that has not been answered quickly is re-sent on another
  connection (cancel is idempotent), so one slow request cannot leave a stale
  quote in the book.
* A place that is held up cannot be cancelled until its id is known.  If a
  place has not answered in time we stop waiting for it, quote afresh, and
  cancel the late order the moment its id comes back.  Any place whose price
  is no longer wanted when it answers is cancelled the same way.
"""
import asyncio

HALF_SPREAD = 0.02   # each side
SIZE = 10
REQUOTE = 0.01       # move quotes when fair moves this much

TICK = 0.01
MIN_PX, MAX_PX = 0.01, 0.99
EPS = 1e-9

CANCEL_HEDGE_DELAYS = (0.08, 0.20, 0.40)  # re-send an unanswered cancel after these
CANCEL_GIVE_UP = 3.0
PLACE_ORPHAN_AFTER = 0.40                 # stop waiting for a place after this
RECONCILE_EVERY = 2.0
SHUTDOWN_MARGIN = 0.35                    # time kept at the end to pull quotes


class _Pool:
    """Connections that are never shared by two requests at once."""

    def __init__(self, ex, prewarm=0):
        self.ex = ex
        self.free = [ex.connect() for _ in range(prewarm)]

    async def request(self, op, **kw):
        conn = self.free.pop() if self.free else self.ex.connect()
        try:
            return await conn.request(op, **kw)
        finally:
            # Only reached when the request is over (or was abandoned by
            # cancellation, in which case the connection is dropped).
            self.free.append(conn)


class _Side:
    def __init__(self, name):
        self.name = name
        self.want = None        # price we want resting, None = no quote
        self.live = None        # {"id", "price", "left"} of our resting order
        self.placing = False    # a place we are still waiting for
        self.wake = asyncio.Event()


class _Bot:
    def __init__(self, ex):
        self.ex = ex
        self.cancels = _Pool(ex, prewarm=4)
        self.places = _Pool(ex, prewarm=2)
        self.misc = _Pool(ex, prewarm=1)
        self.sides = {"buy": _Side("buy"), "sell": _Side("sell")}
        self.anchor = None      # fair the current quotes are built around
        self.stopping = False
        self.inflight = 0       # places sent, answer not yet processed
        self.epoch = 0          # bumped on every order-state change
        self.gone = set()       # ids fully filled (may precede the place answer)
        self.tasks = set()

    # ------------------------------------------------------------ helpers
    def spawn(self, coro):
        t = asyncio.ensure_future(coro)
        self.tasks.add(t)
        t.add_done_callback(self.tasks.discard)
        return t

    @staticmethod
    def quote_prices(fair):
        bid = round(fair - HALF_SPREAD, 2)
        ask = round(fair + HALF_SPREAD, 2)
        bid = min(max(bid, MIN_PX), MAX_PX - TICK)
        ask = max(min(ask, MAX_PX), MIN_PX + TICK)
        if ask <= bid:
            ask = round(bid + TICK, 2)
        return round(bid, 2), round(ask, 2)

    # ------------------------------------------------------------ cancels
    async def _cancel_once(self, ids, done):
        backoff = 0.05
        while not done.is_set():
            try:
                await self.cancels.request("cancel", ids=list(ids))
                done.set()
                return
            except asyncio.CancelledError:
                raise
            except Exception as e:  # ExchangeError or transport trouble
                status = getattr(e, "status", None)
                if status is not None and 400 <= status < 500 and status != 429:
                    done.set()      # the exchange refuses: nothing to retry
                    return
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 0.5)

    async def cancel(self, ids):
        """Cancel ids; re-send on a fresh connection if not answered fast."""
        ids = [i for i in ids if i not in self.gone]
        if not ids:
            return
        done = asyncio.Event()
        attempts = [asyncio.ensure_future(self._cancel_once(ids, done))]
        try:
            waited = 0.0
            for delay in CANCEL_HEDGE_DELAYS:
                try:
                    await asyncio.wait_for(done.wait(), delay - waited)
                    return
                except asyncio.TimeoutError:
                    waited = delay
                    attempts.append(asyncio.ensure_future(self._cancel_once(ids, done)))
            try:
                await asyncio.wait_for(done.wait(), CANCEL_GIVE_UP)
            except asyncio.TimeoutError:
                pass
        finally:
            # Leave unanswered attempts running: they are already on the wire
            # and cancelling them locally would not recall them.
            for a in attempts:
                self.tasks.add(a)
                a.add_done_callback(self.tasks.discard)

    # ------------------------------------------------------------- places
    async def _place(self, side, price, state):
        """Send one place.  `state["orphan"]` is set if we stopped waiting."""
        backoff = 0.1
        try:
            while True:
                try:
                    r = await self.places.request(
                        "place", side=side.name, price=price, size=SIZE)
                    break
                except asyncio.CancelledError:
                    raise
                except Exception:
                    if state["orphan"] or self.stopping or side.want != price:
                        return
                    await asyncio.sleep(backoff)
                    backoff = min(backoff * 2, 1.0)
        finally:
            self.inflight -= 1
            self.epoch += 1
            if not state["orphan"]:
                side.placing = False
                side.wake.set()

        oid = r.get("id") if isinstance(r, dict) else None
        if oid is None:
            return
        status = str(r.get("status", "live")).lower()
        if oid in self.gone or status in ("rejected", "canceled", "cancelled",
                                          "filled", "matched", "expired"):
            return
        if (state["orphan"] or self.stopping or side.want != price
                or side.live is not None):
            await self.cancel([oid])     # late or no longer wanted
            return
        side.live = {"id": oid, "price": price, "left": SIZE}

    def start_place(self, side, price):
        state = {"orphan": False}
        side.placing = True
        self.inflight += 1
        self.epoch += 1
        task = self.spawn(self._place(side, price, state))

        def orphan():
            if not task.done() and not state["orphan"]:
                state["orphan"] = True
                side.placing = False
                side.wake.set()
        asyncio.get_event_loop().call_later(PLACE_ORPHAN_AFTER, orphan)

    # --------------------------------------------------------- per side
    def pull(self, side):
        """Cancel the resting order of a side, without waiting."""
        if side.live is not None:
            oid = side.live["id"]
            side.live = None
            self.epoch += 1
            self.spawn(self.cancel([oid]))

    def sync(self, side):
        """Bring one side to its wanted state.  Never blocks."""
        if side.live is not None and (self.stopping or side.want is None
                                      or side.live["price"] != side.want):
            self.pull(side)
        if (side.live is None and not side.placing and not self.stopping
                and side.want is not None):
            self.start_place(side, side.want)

    async def side_loop(self, side):
        while not self.stopping:
            await side.wake.wait()
            side.wake.clear()
            self.sync(side)

    # -------------------------------------------------------------- feeds
    def on_fair(self, fair):
        if self.anchor is not None and abs(fair - self.anchor) < REQUOTE - EPS:
            return
        self.anchor = fair
        bid, ask = self.quote_prices(fair)
        for side, px in ((self.sides["buy"], bid), (self.sides["sell"], ask)):
            side.want = px
            self.sync(side)          # cancel goes out right now

    async def feed_loop(self):
        q = self.ex.feed()
        while True:
            tick = await q.get()
            while not q.empty():     # only the newest price matters
                tick = q.get_nowait()
            try:
                fair = float(tick["fair"])
            except (KeyError, TypeError, ValueError):
                continue
            if fair != fair:         # NaN
                continue
            if not self.stopping:
                self.on_fair(fair)

    async def fill_loop(self):
        q = self.ex.user_feed()
        while True:
            f = await q.get()
            oid = f.get("id")
            for side in self.sides.values():
                o = side.live
                if o is not None and o["id"] == oid:
                    o["left"] -= float(f.get("size", SIZE))
                    if o["left"] <= EPS:
                        self.gone.add(oid)
                        side.live = None
                        self.epoch += 1
                    else:
                        self.pull(side)   # partial: replace with full size
                    side.wake.set()
                    break
            else:
                # Fill of an order whose place answer has not arrived yet (or
                # one we already pulled); remember it if it is fully done.
                if float(f.get("size", SIZE)) >= SIZE - EPS:
                    self.gone.add(oid)

    # ------------------------------------------------------ reconciliation
    async def reconcile_loop(self):
        """Safety net: remove strays, notice quotes that vanished."""
        while not self.stopping:
            await asyncio.sleep(RECONCILE_EVERY)
            if self.inflight or self.stopping:
                continue
            epoch = self.epoch
            try:
                orders = await asyncio.wait_for(
                    self.misc.request("open_orders"), 1.0)
            except asyncio.CancelledError:
                raise
            except Exception:
                continue
            if epoch != self.epoch or self.inflight or self.stopping:
                continue             # things moved meanwhile; snapshot is stale
            try:
                seen = {o["id"] for o in orders}
            except Exception:
                continue
            mine = {s.live["id"] for s in self.sides.values() if s.live}
            stray = [i for i in seen if i not in mine]
            if stray:
                self.spawn(self.cancel(stray))
            for side in self.sides.values():
                if side.live is not None and side.live["id"] not in seen:
                    side.live = None
                    self.epoch += 1
                    side.wake.set()

    # ------------------------------------------------------------ shutdown
    async def shutdown(self, deadline):
        self.stopping = True
        for side in self.sides.values():
            side.want = None
            self.pull(side)
            side.wake.set()
        # Wait for outstanding places/cancels, then sweep anything left.
        while self.ex.now() < deadline - 0.15:
            pending = [t for t in self.tasks if not t.done()]
            if not pending:
                break
            await asyncio.wait(pending, timeout=0.05)
        try:
            left = max(0.02, deadline - self.ex.now() - 0.08)
            orders = await asyncio.wait_for(self.misc.request("open_orders"), left)
            ids = [o["id"] for o in orders]
            if ids:
                left = max(0.02, deadline - self.ex.now())
                await asyncio.wait_for(self.cancel(ids), left)
        except asyncio.CancelledError:
            raise
        except Exception:
            pass


async def run_bot(ex, duration):
    start = ex.now()
    deadline = start + duration
    bot = _Bot(ex)
    loops = [asyncio.ensure_future(c) for c in (
        bot.feed_loop(), bot.fill_loop(), bot.reconcile_loop(),
        bot.side_loop(bot.sides["buy"]), bot.side_loop(bot.sides["sell"]))]
    try:
        margin = min(SHUTDOWN_MARGIN, duration / 2)
        while True:
            left = deadline - margin - ex.now()
            if left <= 0:
                break
            await asyncio.sleep(min(left, 0.5))
        await bot.shutdown(deadline)
        left = deadline - ex.now()
        if left > 0:
            await asyncio.sleep(left)
    finally:
        for t in loops:
            t.cancel()
