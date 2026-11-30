"""Market-making bot with a hard position cap.

Safety invariant (checked before every order is sent):

    pos_hi + (all buy size that might still fill)  <=  CAP
    pos_lo - (all sell size that might still fill) >= -CAP

`pos_lo`/`pos_hi` bracket the true position; they differ only while something
is uncertain.  An order counts against the cap from the moment we send it until
the exchange confirms it is canceled, so a fill can never push us past the cap,
whatever the timing of fill notices.
"""
import asyncio
import math

HALF_SPREAD, SIZE, REQUOTE = 0.02, 10, 0.01
CAP = 30
MIN_SIZE = 0.01
REQ_TIMEOUT = 3.0
EPS = 1e-9


class _Lane:
    """One connection; replaced if a request hangs."""

    def __init__(self, ex):
        self.ex, self.conn = ex, ex.connect()

    async def request(self, op, **kw):
        try:
            return await asyncio.wait_for(self.conn.request(op, **kw), REQ_TIMEOUT)
        except asyncio.TimeoutError:
            self.conn = self.ex.connect()
            raise


class Bot:
    def __init__(self, ex):
        self.ex = ex
        self.lanes = {"buy": _Lane(ex), "sell": _Lane(ex)}
        self.ctl = _Lane(ex)
        self.fills = ex.user_feed()
        self.pos_lo = self.pos_hi = 0.0
        self.orders = {}      # id -> {side, price, rem, t}; counts against cap
        self.ghosts = []      # [side, size, t]: place sent, outcome unknown
        self.presumed = {}    # id -> [side, rem]: vanished, assumed filled
        self.fill_seq = 0
        self.last_snap = None     # (position, fill_seq) of last position() reply
        self.adopt_t = -1e9
        self.next_recon = 0.0
        self.dirty = True
        self.block = {"buy": 0.0, "sell": 0.0}
        self.pause = 0.0

    # ---------------------------------------------------------------- fills
    def drain(self):
        while True:
            try:
                f = self.fills.get_nowait()
            except asyncio.QueueEmpty:
                return
            try:
                self.on_fill(f)
            except Exception:
                self.dirty = True

    def on_fill(self, f):
        s = float(f["size"]) * (1 if f["side"] == "buy" else -1)
        oid = f.get("id")
        self.fill_seq += 1
        o = self.orders.get(oid)
        if o is not None:
            o["rem"] -= abs(s)
            if o["rem"] <= EPS:
                del self.orders[oid]
        p = self.presumed.get(oid)
        if p is not None:
            # already assumed filled on the risky bound; move the other one
            if s > 0:
                self.pos_lo += s
            else:
                self.pos_hi += s
            p[1] -= abs(s)
            if p[1] <= EPS:
                del self.presumed[oid]
            return
        if self.ex.now() - self.adopt_t < 0.3:
            # may already be included in the position snapshot just adopted
            if s > 0:
                self.pos_hi += s
            else:
                self.pos_lo += s
            self.dirty = True
            return
        self.pos_lo += s
        self.pos_hi += s

    # ------------------------------------------------------------- exposure
    def pending(self, side):
        return (sum(o["rem"] for o in self.orders.values() if o["side"] == side)
                + sum(g[1] for g in self.ghosts if g[0] == side))

    def room(self, side):
        if side == "buy":
            return CAP - self.pos_hi - self.pending("buy")
        return CAP + self.pos_lo - self.pending("sell")

    # ------------------------------------------------------------ reconcile
    async def reconcile(self):
        now = self.ex.now()
        self.next_recon = now + 0.5
        self.drain()
        try:
            listed = await self.ctl.request("open_orders")
            self.drain()
            seq = self.fill_seq
            p = float((await self.ctl.request("position"))["position"])
            quiet = self.fill_seq == seq
            self.drain()
        except asyncio.CancelledError:
            raise
        except Exception as e:
            self.backoff(e)
            return
        now = self.ex.now()
        seen = set()
        for lo in listed or []:
            try:
                oid, side, size = lo["id"], lo["side"], float(lo["size"])
                price = float(lo.get("price", 0))
            except Exception:
                continue
            seen.add(oid)
            o = self.orders.get(oid)
            if o is None:
                self.orders[oid] = dict(side=side, price=price, rem=size, t=now, foreign=True)
            self.presumed.pop(oid, None)
        for oid, o in list(self.orders.items()):
            if oid not in seen and now - o["t"] > 1.0:
                # gone without a cancel ack: assume it filled until proven otherwise
                del self.orders[oid]
                if o["side"] == "buy":
                    self.pos_hi += o["rem"]
                else:
                    self.pos_lo -= o["rem"]
                self.presumed[oid] = [o["side"], o["rem"]]
        self.ghosts = [g for g in self.ghosts if now - g[2] < 3.0]
        # position: adopt only when two consecutive replies agree with no fill between
        stable = (quiet and self.last_snap is not None
                  and self.last_snap == (p, self.fill_seq))
        self.last_snap = (p, self.fill_seq) if quiet else None
        if stable:
            self.pos_lo = self.pos_hi = p
            self.presumed.clear()
            self.adopt_t = now
            if not self.ghosts:
                self.dirty = False
                self.next_recon = now + 3.0
        else:
            self.pos_lo, self.pos_hi = min(self.pos_lo, p), max(self.pos_hi, p)

    def backoff(self, e):
        st = getattr(e, "status", None)
        if st == 429:
            self.pause = self.ex.now() + 1.0
        elif st is None or st >= 500:
            self.pause = self.ex.now() + 0.3

    # --------------------------------------------------------------- orders
    async def cancel(self, ids):
        if not ids:
            return
        try:
            r = await self.ctl.request("cancel", ids=list(ids))
        except asyncio.CancelledError:
            raise
        except Exception as e:
            self.dirty = True          # orders stay counted against the cap
            self.backoff(e)
            return
        finally:
            self.drain()
        for oid in (r or {}).get("canceled", []):
            self.orders.pop(oid, None)
        if (r or {}).get("not_canceled"):
            self.dirty = True          # still counted until a fill/reconcile explains it
            self.next_recon = min(self.next_recon, self.ex.now() + 0.1)

    async def place(self, side, price, want):
        self.drain()
        size = min(want, self.room(side))
        size = math.floor(size * 100 + 1e-6) / 100
        if size < MIN_SIZE:
            return
        ghost = [side, size, self.ex.now()]
        self.ghosts.append(ghost)      # reserved before the request leaves
        try:
            r = await self.lanes[side].request("place", side=side, price=price, size=size)
            oid = r["id"]
        except asyncio.CancelledError:
            raise
        except Exception as e:
            st = getattr(e, "status", None)
            if st is not None and 400 <= st < 500 and st != 408:
                self.ghosts.remove(ghost)          # definite reject
                self.block[side] = self.ex.now() + 1.0
            else:
                ghost[2] = self.ex.now()           # may be live: keep reserved
                self.dirty = True
                self.next_recon = min(self.next_recon, self.ex.now() + 0.2)
                self.block[side] = self.ex.now() + 0.5
            self.backoff(e)
            return
        finally:
            self.drain()
        self.ghosts.remove(ghost)
        if str((r or {}).get("status", "live")).lower() in ("rejected", "canceled", "cancelled"):
            return
        o = self.orders.get(oid)
        if o is None:
            self.orders[oid] = dict(side=side, price=price, rem=size, t=self.ex.now())
        else:
            o.pop("foreign", None)     # reconcile saw it before the ack arrived
            o["price"] = price

    async def step(self, fair):
        now = self.ex.now()
        if now < self.pause:
            return
        if self.dirty and now >= self.next_recon or now >= self.next_recon + 3.0 \
                or (not self.dirty and now >= self.next_recon):
            await self.reconcile()
            now = self.ex.now()
            if now < self.pause:
                return
        bid = min(0.99, max(0.01, round(fair - HALF_SPREAD, 2)))
        ask = min(0.99, max(0.01, round(fair + HALF_SPREAD, 2)))
        if bid >= ask:
            return
        target = {"buy": bid, "sell": ask}
        stale = [oid for oid, o in self.orders.items()
                 if o.get("foreign") or abs(o["price"] - target[o["side"]]) > REQUOTE - 1e-6]
        await self.cancel(stale)
        if self.ex.now() < self.pause:
            return
        jobs = []
        for side in ("buy", "sell"):
            if self.ex.now() < self.block[side]:
                continue
            want = SIZE - self.pending(side)
            if want >= MIN_SIZE and self.room(side) >= MIN_SIZE:
                jobs.append(self.place(side, target[side], want))
        if jobs:
            await asyncio.gather(*jobs)


async def run_bot(ex, duration):
    end = ex.now() + duration
    bot = Bot(ex)
    feed = ex.feed()
    fair = None
    while ex.now() < end - 0.5:
        try:
            msg = await asyncio.wait_for(feed.get(), 0.1)
            while not feed.empty():            # use the newest tick
                msg = feed.get_nowait()
            fair = msg["fair"]
        except asyncio.TimeoutError:
            pass
        bot.drain()
        if fair is None:
            continue
        try:
            await bot.step(fair)
        except asyncio.CancelledError:
            raise
        except Exception:
            bot.dirty = True
            await asyncio.sleep(0.2)
    # shutdown: leave nothing resting unattended
    try:
        bot.pause = 0.0
        await asyncio.wait_for(bot.cancel(list(bot.orders)), max(0.05, end - ex.now() - 0.05))
    except Exception:
        pass
    rest = end - ex.now()
    if rest > 0:
        await asyncio.sleep(rest)
