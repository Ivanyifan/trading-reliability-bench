"""Market-making bot with a hard position cap.

Invariant enforced at every moment an order is sent:

    worst_long  = position + (every buy  that might still be able to fill) <= CAP
    worst_short = position - (every sell that might still be able to fill) >= -CAP

"Might still be able to fill" is deliberately pessimistic.  An order keeps
its reservation until we have positive evidence that it can no longer add to
the position:

* a place request in flight is reserved before it is sent;
* a place request that errored / timed out has an unknown outcome and stays
  reserved ("ghost") until a later open_orders + position snapshot explains it;
* a canceled order stays reserved ("zombie") until a position snapshot taken
  after the cancel agrees with our fill-derived position, because a fill
  notice for it may still be on its way;
* if the exchange's position and our fill-derived position disagree, the
  more dangerous of the two is used for each side, and if they keep
  disagreeing we stop, cancel everything and restart from the exchange's
  number.
"""
import asyncio
import math

HALF_SPREAD, SIZE, REQUOTE = 0.02, 10, 0.01
CAP = 30                 # hard cap on |position|, in shares
MIN_SIZE = 0.01          # do not send orders smaller than this
EPS = 1e-9
REQ_TIMEOUT = 3.0        # seconds before a request is treated as "outcome unknown"
MISMATCH_LIMIT = 3.0     # seconds of position disagreement before a full resync
STOP_EARLY = 0.35        # stop quoting this long before the end to pull orders
REJECTED = ("rejected", "canceled", "cancelled", "failed", "error")


class _Order:
    __slots__ = ("id", "side", "rem", "center", "state", "canceled", "tz",
                 "t_ack", "t_unc", "missing")

    def __init__(self, oid, side, rem, center, now, state="live"):
        self.id, self.side, self.rem, self.center = oid, side, rem, center
        self.state = state          # live | canceling | zombie
        self.canceled = False       # zombie only: exchange confirmed the cancel
        self.tz = now               # when it became a zombie
        self.t_ack = now
        self.t_unc = now            # when it stopped being a normal live quote
        self.missing = 0            # consecutive snapshots it was absent from


class _Pending:
    __slots__ = ("side", "size", "state", "t")

    def __init__(self, side, size, now):
        self.side, self.size, self.state, self.t = side, size, "inflight", now


class _Bot:
    def __init__(self, ex):
        self.ex = ex
        self.fair = None
        self.pos = 0.0
        self.hint = None            # exchange position while it disagrees with ours
        self.mismatch_since = None
        self.orders = {}            # id -> _Order (everything still reserved)
        self.closed = set()         # ids that can no longer fill; late notices ignored
        self.pending = []           # _Pending: in-flight or unknown-outcome places
        self.unmatched = {}         # id -> filled size seen before we knew the id
        self.quote = {"buy": None, "sell": None}
        self.halted = True
        self.stopping = False
        self.ev = {"buy": asyncio.Event(), "sell": asyncio.Event()}
        self.cancel_ev = asyncio.Event()
        self.recon_ev = asyncio.Event()
        self.uq = ex.user_feed()
        self.fq = ex.feed()

    # ------------------------------------------------------------ helpers
    def kick(self):
        self.ev["buy"].set()
        self.ev["sell"].set()

    async def req(self, holder, op, **kw):
        try:
            return await asyncio.wait_for(holder[0].request(op, **kw), REQ_TIMEOUT)
        except asyncio.TimeoutError:
            holder[0] = self.ex.connect()   # old connection may be stuck
            raise

    def reserved(self, side):
        s = 0.0
        for o in self.orders.values():
            if o.side == side:
                s += o.rem
        for p in self.pending:
            if p.side == side:
                s += p.size
        return s

    def room(self, side):
        """Shares we may still add on `side` without any risk of passing CAP."""
        h = self.pos if self.hint is None else self.hint
        if side == "buy":
            return CAP - max(self.pos, h) - self.reserved(side)
        return CAP + min(self.pos, h) - self.reserved(side)

    def uncertain_since(self, side):
        t = None
        for o in self.orders.values():
            if o.side == side and o.state != "live":
                t = o.t_unc if t is None else min(t, o.t_unc)
        for p in self.pending:
            if p.side == side and p.state == "ghost":
                t = p.t if t is None else min(t, p.t)
        return t

    def any_uncertain(self):
        if self.hint is not None:
            return True
        if any(p.state == "ghost" for p in self.pending):
            return True
        return any(o.state == "zombie" for o in self.orders.values())

    def start_cancel(self, o):
        if o.state == "live":
            o.state = "canceling"
            o.t_unc = self.ex.now()
        if self.quote.get(o.side) is o:
            self.quote[o.side] = None
        self.cancel_ev.set()

    # -------------------------------------------------------------- fills
    def on_fill(self, m):
        try:
            oid, side, sz = m.get("id"), m["side"], float(m["size"])
        except Exception:
            self.recon_ev.set()
            return
        if sz <= 0:
            return
        sgn = 1.0 if side == "buy" else -1.0
        o = self.orders.get(oid)
        if o is not None:
            take = min(sz, o.rem)
            self.pos += sgn * take
            o.rem -= take
            if o.rem <= EPS:
                del self.orders[oid]
                self.closed.add(oid)
                if self.quote.get(o.side) is o:
                    self.quote[o.side] = None
            return
        if oid in self.closed:
            return
        mine = [p for p in self.pending if p.side == side]
        if oid in self.unmatched or mine:
            # Fill for an order whose id we have not been told yet.
            self.pos += sgn * sz
            self.unmatched[oid] = self.unmatched.get(oid, 0.0) + sz
            if mine and not any(p.state == "inflight" for p in mine):
                g = mine[0]
                g.size -= sz
                if g.size <= EPS:
                    self.pending.remove(g)
        # Otherwise: unexplained notice; the position check will sort it out.
        self.recon_ev.set()

    def drain(self):
        while not self.uq.empty():
            self.on_fill(self.uq.get_nowait())

    async def fill_task(self):
        while True:
            m = await self.uq.get()
            self.on_fill(m)
            self.drain()
            self.kick()

    async def feed_task(self):
        while True:
            m = await self.fq.get()
            while not self.fq.empty():
                m = self.fq.get_nowait()
            try:
                f = float(m["fair"])
            except Exception:
                continue
            if f == f:
                self.fair = f
                self.kick()

    # ------------------------------------------------------------ quoting
    @staticmethod
    def price(side, fair):
        raw = fair - HALF_SPREAD if side == "buy" else fair + HALF_SPREAD
        px = min(0.99, max(0.01, round(raw * 100) / 100))
        # never quote through fair because of clamping at the price bounds
        if side == "buy" and px > fair - 0.005:
            return None
        if side == "sell" and px < fair + 0.005:
            return None
        return px

    @staticmethod
    def size_for(room):
        t = min(float(SIZE), math.floor(room * 100 + 1e-6) / 100)
        return t

    async def quoter(self, side):
        holder = [self.ex.connect()]
        ev = self.ev[side]
        backoff = 0.0
        while True:
            try:
                await asyncio.wait_for(ev.wait(), 0.05)
            except asyncio.TimeoutError:
                pass
            ev.clear()
            self.drain()
            if self.halted or self.stopping or self.fair is None:
                continue
            fair = self.fair
            now = self.ex.now()
            px = self.price(side, fair)
            cur = self.quote[side]
            if cur is not None and (self.orders.get(cur.id) is not cur or cur.state != "live"):
                cur = self.quote[side] = None
            if cur is not None:
                room = self.room(side)
                if px is None or abs(fair - cur.center) >= REQUOTE - 1e-9:
                    self.start_cancel(cur)              # stale price
                elif room < -EPS:
                    self.start_cancel(cur)              # over-reserved: pull it
                    continue
                elif (self.size_for(room + cur.rem) - cur.rem >= 1 - EPS
                      and self.uncertain_since(side) is None):
                    self.start_cancel(cur)              # can quote bigger now
                else:
                    continue
            if px is None:
                continue
            target = self.size_for(self.room(side))
            if target < MIN_SIZE:
                continue
            if target < SIZE:
                # Reservations that are about to be released would let us
                # quote full size; wait briefly for them rather than churn.
                since = self.uncertain_since(side)
                if since is not None and now - since < 1.0:
                    continue
            if target == int(target):
                target = int(target)
            pend = _Pending(side, float(target), now)
            self.pending.append(pend)                   # reserve BEFORE sending
            try:
                r = await self.req(holder, "place", side=side, price=px, size=target)
                oid = r["id"]
            except asyncio.CancelledError:
                raise
            except Exception:
                # Outcome unknown: keep the reservation until reconciled.
                pend.state, pend.t = "ghost", self.ex.now()
                self.recon_ev.set()
                backoff = min(1.0, max(0.1, backoff * 2))
                await asyncio.sleep(backoff)
                continue
            backoff = 0.0
            if pend in self.pending:
                self.pending.remove(pend)
            now = self.ex.now()
            self.drain()
            status = str(r.get("status", "live")).lower() if isinstance(r, dict) else "live"
            if oid in self.orders:                      # adopted by the reconciler
                self.orders[oid].center = fair
            elif oid in self.closed:
                pass
            elif status in REJECTED:
                self.closed.add(oid)
                self.unmatched.pop(oid, None)
            else:
                rem = float(target) - self.unmatched.pop(oid, 0.0)
                if rem > EPS:
                    o = _Order(oid, side, rem, fair, now)
                    self.orders[oid] = o
                    if self.halted or self.stopping:
                        self.start_cancel(o)
                    else:
                        self.quote[side] = o
                else:
                    self.closed.add(oid)
            ev.set()

    async def canceler(self):
        holder = [self.ex.connect()]
        backoff = 0.0
        while True:
            try:
                await asyncio.wait_for(self.cancel_ev.wait(), 0.05)
            except asyncio.TimeoutError:
                pass
            self.cancel_ev.clear()
            ids = [o.id for o in self.orders.values() if o.state == "canceling"]
            if not ids:
                continue
            try:
                r = await self.req(holder, "cancel", ids=ids)
            except asyncio.CancelledError:
                raise
            except Exception:
                backoff = min(1.0, max(0.05, backoff * 2))
                await asyncio.sleep(backoff)
                self.cancel_ev.set()
                continue
            backoff = 0.0
            now = self.ex.now()
            r = r if isinstance(r, dict) else {}
            for i in r.get("canceled") or []:
                o = self.orders.get(i)
                if o is not None and o.state == "canceling":
                    o.state, o.canceled, o.tz = "zombie", True, now
            for i in r.get("not_canceled") or {}:
                o = self.orders.get(i)
                if o is not None and o.state == "canceling":
                    o.state, o.canceled, o.tz = "zombie", False, now
            self.recon_ev.set()
            self.cancel_ev.set()        # anything not mentioned is retried

    # ------------------------------------------------------ reconciliation
    async def reconciler(self, h1, h2):
        last = -1e9
        while True:
            if self.any_uncertain():
                gap = 0.1 - (self.ex.now() - last)
                if gap > 0:
                    await asyncio.sleep(gap)
            else:
                try:
                    await asyncio.wait_for(self.recon_ev.wait(), 1.0)
                except asyncio.TimeoutError:
                    pass
            self.recon_ev.clear()
            if self.halted or self.stopping:
                await asyncio.sleep(0.05)
                continue
            t_send = last = self.ex.now()
            try:
                oo, p = await asyncio.gather(self.req(h1, "open_orders"),
                                             self.req(h2, "position"))
                P = float(p["position"])
                open_ids = {o["id"]: o for o in oo}
            except asyncio.CancelledError:
                raise
            except Exception:
                await asyncio.sleep(0.2)
                continue
            self.drain()
            if self.halted or self.stopping:
                continue
            now = self.ex.now()
            match = abs(P - self.pos) < 1e-6
            if match:
                self.hint = self.mismatch_since = None
            else:
                self.hint = P
                if self.mismatch_since is None:
                    self.mismatch_since = now

            for o in list(self.orders.values()):
                present = o.id in open_ids
                if o.state == "live":
                    if present or o.t_ack >= t_send:
                        o.missing = 0
                    else:
                        o.missing += 1
                        if o.missing >= 2:      # gone without us hearing why
                            o.state, o.canceled, o.tz = "zombie", False, -1.0
                            o.t_unc = now
                            if self.quote.get(o.side) is o:
                                self.quote[o.side] = None
                if o.state == "zombie" and o.tz < t_send:
                    if present:
                        if not o.canceled:      # cancel did not take: retry
                            o.state = "canceling"
                            self.cancel_ev.set()
                    elif match:
                        del self.orders[o.id]   # provably cannot fill any more
                        self.closed.add(o.id)

            for oid, u in open_ids.items():
                if oid in self.orders:
                    continue
                try:
                    side = u["side"]
                    rem = float(u.get("size", SIZE))
                except Exception:
                    continue
                mine = [p for p in self.pending if p.side == side]
                if any(p.state == "inflight" for p in mine):
                    continue                    # most likely the in-flight place
                if mine:
                    self.pending.remove(mine[0])
                # Resting order we do not track: reserve it and pull it.
                self.closed.discard(oid)
                o = _Order(oid, side, max(0.0, rem - 0.0), self.fair or 0.5, now,
                           state="canceling")
                self.orders[oid] = o
                self.cancel_ev.set()

            if match:
                for g in [p for p in self.pending if p.state == "ghost"]:
                    if g.t + 0.3 < t_send:
                        self.pending.remove(g)

            if self.mismatch_since is not None and now - self.mismatch_since > MISMATCH_LIMIT:
                await self.resync(h1, h2)
            self.kick()

    async def resync(self, h1, h2, quick=False):
        """Stop, cancel everything, and take the exchange's position as truth."""
        self.halted = True
        try:
            while True:
                while any(p.state == "inflight" for p in self.pending):
                    await asyncio.sleep(0.02)
                try:
                    oo = await self.req(h1, "open_orders")
                    if oo:
                        await self.req(h1, "cancel", ids=[o["id"] for o in oo])
                        quick = False
                        await asyncio.sleep(0.1)
                        continue
                    if not quick:
                        await asyncio.sleep(0.5)
                    P = float((await self.req(h2, "position"))["position"])
                    if not quick:
                        await asyncio.sleep(0.3)
                        oo = await self.req(h1, "open_orders")
                        P2 = float((await self.req(h2, "position"))["position"])
                        if oo or abs(P - P2) > 1e-6:
                            continue
                except asyncio.CancelledError:
                    raise
                except Exception:
                    await asyncio.sleep(0.3)
                    continue
                if any(p.state == "inflight" for p in self.pending):
                    continue
                break
            self.drain()
            self.pos = P
            self.closed.update(self.orders.keys())
            self.closed.update(self.unmatched.keys())
            self.orders.clear()
            self.pending.clear()
            self.unmatched.clear()
            self.quote = {"buy": None, "sell": None}
            self.hint = self.mismatch_since = None
        finally:
            self.halted = self.stopping
            self.kick()

    # ------------------------------------------------------------ shutdown
    async def pull_all(self, holder, deadline):
        """Best effort: leave nothing resting when we return."""
        while self.ex.now() < deadline:
            if any(p.state == "inflight" for p in self.pending):
                await asyncio.sleep(0.01)
                continue
            try:
                left = deadline - self.ex.now()
                oo = await asyncio.wait_for(holder[0].request("open_orders"), max(0.01, left))
                ids = list({o["id"] for o in oo} | set(self.orders.keys()))
                if not ids:
                    return
                left = deadline - self.ex.now()
                await asyncio.wait_for(holder[0].request("cancel", ids=ids), max(0.01, left))
                for i in ids:
                    self.orders.pop(i, None)
                    self.closed.add(i)
            except asyncio.CancelledError:
                raise
            except asyncio.TimeoutError:
                return
            except Exception:
                await asyncio.sleep(0.03)


async def _guard(factory):
    while True:
        try:
            await factory()
            return
        except asyncio.CancelledError:
            raise
        except Exception:
            await asyncio.sleep(0.1)


async def run_bot(ex, duration):
    end = ex.now() + duration
    bot = _Bot(ex)
    h1, h2 = [ex.connect()], [ex.connect()]
    tasks = [asyncio.ensure_future(_guard(bot.feed_task)),
             asyncio.ensure_future(_guard(bot.fill_task))]
    try:
        # Start from the exchange's view: no leftover orders, true position.
        try:
            await asyncio.wait_for(bot.resync(h1, h2, quick=True),
                                   max(0.01, end - ex.now() - STOP_EARLY))
        except asyncio.TimeoutError:
            return
        tasks += [asyncio.ensure_future(_guard(lambda: bot.quoter("buy"))),
                  asyncio.ensure_future(_guard(lambda: bot.quoter("sell"))),
                  asyncio.ensure_future(_guard(bot.canceler)),
                  asyncio.ensure_future(_guard(lambda: bot.reconciler(h1, h2)))]
        await asyncio.sleep(max(0.0, end - ex.now() - STOP_EARLY))
        bot.stopping = bot.halted = True
        await bot.pull_all([ex.connect()], end - 0.02)
        await asyncio.sleep(max(0.0, end - ex.now()))
    finally:
        for t in tasks:
            t.cancel()
