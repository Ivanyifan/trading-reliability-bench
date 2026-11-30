"""Market-making bot. Quote one bid and one ask around the reference price.

Design notes (latency / stale-quote safety):
* Cancels run on their own pool of connections, separate from places and
  queries, so a cancel never queues behind another request.
* Each request goes to an idle connection (a new one is opened if all are
  busy), so one slow request (~1 in 175 stalls 0.65-1.8 s) never blocks others.
* Cancels are hedged: if a cancel has not answered quickly, the same cancel is
  sent again on another idle connection. Cancels are idempotent.
* A place that stalls can land at the exchange at a stale price before we know
  its id. While any place is outstanding too long, open_orders is polled and
  any resting order that is not at the current target price is canceled.
* A periodic open_orders reconcile also cleans up anything we lost track of.
"""
import asyncio

HALF_SPREAD = 0.02   # each side
SIZE = 10
REQUOTE = 0.01       # move quotes when fair moves this much
TICK = 0.01

CANCEL_HEDGE_DELAY = 0.08   # resend a cancel on another connection after this
CANCEL_MAX_HEDGES = 3
SLOW_PLACE = 0.12           # place outstanding longer than this -> poll open_orders
RECONCILE_EVERY = 1.0
EPS = 1e-6


def _px(x):
    return round(min(0.99, max(0.01, round(x / TICK) * TICK)), 2)


class _Pool:
    """Connections handed out one request at a time; opens more on demand."""

    def __init__(self, ex, initial, cap=16):
        self.ex, self.cap = ex, cap
        self.idle = [ex.connect() for _ in range(initial)]
        self.count = initial

    async def request(self, op, **kw):
        if self.idle:
            conn = self.idle.pop()
        else:
            conn = self.ex.connect()
            self.count += 1
        try:
            return await conn.request(op, **kw)
        finally:
            self.idle.append(conn)


class Bot:
    def __init__(self, ex, duration):
        self.ex, self.duration = ex, duration
        self.cancels = _Pool(ex, 4)
        self.places = _Pool(ex, 2)
        self.queries = _Pool(ex, 1)
        self.fair = None
        self.qfair = None                    # fair our quotes are anchored to
        self.live = {}                       # id -> (side, price) believed resting
        self.pending = {"buy": [], "sell": []}   # [price, t_sent] of in-flight places
        self.canceling = set()               # ids with a cancel in flight
        self.stopping = False
        self.tasks = set()
        self.wake = asyncio.Event()
        self.added = {}                      # id -> time we learned of it

    # ---------- helpers ----------
    def spawn(self, coro):
        t = asyncio.create_task(coro)
        self.tasks.add(t)
        t.add_done_callback(self.tasks.discard)
        return t

    def target(self, side):
        if self.stopping or self.qfair is None:
            return None
        if side == "buy":
            return _px(self.qfair - HALF_SPREAD)
        return _px(self.qfair + HALF_SPREAD)

    # ---------- core sync ----------
    def sync(self):
        """Bring orders to the target. Cancels first, then places."""
        stale = []
        for oid, (side, price) in list(self.live.items()):
            tgt = self.target(side)
            if tgt is None or abs(price - tgt) > EPS:
                if oid not in self.canceling:
                    stale.append(oid)
        # duplicates at the right price: keep one per side
        for side in ("buy", "sell"):
            tgt = self.target(side)
            if tgt is None:
                continue
            good = [o for o, (s, p) in self.live.items()
                    if s == side and abs(p - tgt) <= EPS and o not in self.canceling]
            for extra in good[1:]:
                if extra not in stale:
                    stale.append(extra)
        if stale:
            self.cancel(stale)
        if self.stopping:
            return
        for side in ("buy", "sell"):
            tgt = self.target(side)
            if tgt is None:
                continue
            have = any(s == side and abs(p - tgt) <= EPS and o not in self.canceling
                       for o, (s, p) in self.live.items())
            inflight = any(abs(p - tgt) <= EPS for p, _ in self.pending[side])
            if not have and not inflight:
                self.spawn(self.place(side, tgt))

    # ---------- cancels ----------
    def cancel(self, ids):
        ids = [i for i in ids if i not in self.canceling]
        if not ids:
            return
        self.canceling.update(ids)
        self.spawn(self._cancel(ids))

    async def _cancel(self, ids):
        remaining = set(ids)
        attempts = 0
        try:
            while remaining and attempts < 8:
                attempts += 1
                batch = list(remaining)
                tries = [asyncio.create_task(self.cancels.request("cancel", ids=batch))]
                # hedge: resend on other connections if slow
                while tries:
                    timeout = CANCEL_HEDGE_DELAY if len(tries) <= CANCEL_MAX_HEDGES else None
                    done, _ = await asyncio.wait(tries, timeout=timeout,
                                                 return_when=asyncio.FIRST_COMPLETED)
                    ok = False
                    for t in done:
                        tries.remove(t)
                        try:
                            res = t.result()
                        except Exception:
                            continue
                        ok = True
                        self._cancel_result(res, remaining)
                    if ok:
                        break
                    if not done:
                        tries.append(asyncio.create_task(
                            self.cancels.request("cancel", ids=batch)))
                # let leftover hedges finish in the background, harmless
                for t in tries:
                    t.add_done_callback(lambda f: f.exception() if not f.cancelled() else None)
                if remaining:
                    await asyncio.sleep(0.05 * attempts)
        finally:
            for i in ids:
                self.canceling.discard(i)
            if remaining:
                # unsure; let reconcile check the exchange
                self.wake.set()
            self.sync()

    def _cancel_result(self, res, remaining):
        for i in res.get("canceled", []) or []:
            self.live.pop(i, None)
            self.added.pop(i, None)
            remaining.discard(i)
        for i, reason in (res.get("not_canceled", {}) or {}).items():
            r = str(reason).lower()
            if any(k in r for k in ("not found", "filled", "cancel", "unknown", "closed", "done")):
                self.live.pop(i, None)
                remaining.discard(i)

    # ---------- places ----------
    async def place(self, side, price):
        rec = [price, self.ex.now()]
        self.pending[side].append(rec)
        self.wake.set()
        try:
            for attempt in range(3):
                if self.target(side) is None or abs(self.target(side) - price) > EPS:
                    return
                try:
                    res = await self.places.request("place", side=side, price=price, size=SIZE)
                except Exception as e:
                    st = getattr(e, "status", None)
                    if st is not None and 400 <= st < 500 and st != 429:
                        return
                    await asyncio.sleep(0.05 * (attempt + 1))
                    continue
                oid = res.get("id") if isinstance(res, dict) else None
                if oid:
                    self.live[oid] = (side, price)
                    self.added[oid] = self.ex.now()
                return
        finally:
            self.pending[side].remove(rec)
            self.sync()

    # ---------- open_orders reconcile ----------
    async def reconcile(self):
        sent = self.ex.now()
        try:
            orders = await self.queries.request("open_orders")
        except Exception:
            return
        seen = set()
        for o in orders or []:
            oid = o.get("id")
            if oid is None:
                continue
            seen.add(oid)
            if oid not in self.live:
                self.added[oid] = self.ex.now()
                # landed but not yet acknowledged (or lost): adopt it; sync decides
                self.live[oid] = (o.get("side"), round(float(o.get("price")), 2))
        # orders we think are live but the exchange no longer has:
        # only drop those not still being placed (can't tell), so keep it simple
        for oid in list(self.live):
            if (oid not in seen and oid not in self.canceling
                    and self.added.get(oid, 0.0) < sent):
                self.live.pop(oid, None)
        self.sync()

    async def watchdog(self):
        last = 0.0
        while True:
            try:
                await asyncio.wait_for(self.wake.wait(), timeout=0.05)
            except asyncio.TimeoutError:
                pass
            self.wake.clear()
            now = self.ex.now()
            slow = any(now - t > SLOW_PLACE for side in ("buy", "sell")
                       for _, t in self.pending[side])
            if slow or now - last > RECONCILE_EVERY:
                last = now
                await self.reconcile()

    # ---------- feeds ----------
    async def on_feed(self, q):
        while True:
            tick = await q.get()
            # drain to latest
            while not q.empty():
                tick = q.get_nowait()
            f = tick.get("fair")
            if f is None:
                continue
            self.fair = float(f)
            if self.qfair is None or abs(self.fair - self.qfair) >= REQUOTE - EPS:
                self.qfair = self.fair
            self.sync()

    async def on_fills(self, q):
        while True:
            fill = await q.get()
            oid = fill.get("id")
            if oid in self.live:
                self.live.pop(oid, None)
            self.sync()

    async def run(self):
        start = self.ex.now()
        feed, fills = self.ex.feed(), self.ex.user_feed()
        workers = [self.spawn(self.on_feed(feed)), self.spawn(self.on_fills(fills)),
                   self.spawn(self.watchdog())]
        end = start + self.duration
        try:
            await asyncio.sleep(max(0.0, end - self.ex.now() - 0.4))
        finally:
            # shut down: stop quoting, pull everything
            self.stopping = True
            self.sync()
            try:
                await asyncio.wait_for(self._final_cleanup(), timeout=max(0.05, end - self.ex.now()))
            except (asyncio.TimeoutError, Exception):
                pass
            for w in workers:
                w.cancel()
            rest = end - self.ex.now()
            if rest > 0:
                await asyncio.sleep(rest)

    async def _final_cleanup(self):
        for _ in range(4):
            try:
                orders = await self.queries.request("open_orders")
            except Exception:
                await asyncio.sleep(0.05)
                continue
            ids = [o["id"] for o in orders or [] if o.get("id")]
            if not ids and not any(self.pending.values()):
                return
            if ids:
                try:
                    await self.cancels.request("cancel", ids=ids)
                except Exception:
                    pass
            await asyncio.sleep(0.05)


async def run_bot(ex, duration):
    await Bot(ex, duration).run()
