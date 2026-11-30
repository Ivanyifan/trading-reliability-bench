"""Market-making bot with a hard position cap.

Invariant, enforced before every `place` (per side, worst case):

    position + resting buys + in-flight buys + unresolved buys  <=  CAP
   -position + resting sells + in-flight sells + unresolved sells <=  CAP

"Unresolved" covers everything that might still turn into a fill we have not
been told about yet:
  * an order whose cancel said "not found" (it may have been filled; the fill
    notice comes later),
  * a `place` that raised (the order may or may not exist).
Opposite-side orders are never netted against the bound.
"""
import asyncio
import math

HALF_SPREAD, SIZE, REQUOTE = 0.02, 10, 0.01
CAP = 30
MIN_SIZE = 1
LIMBO_MIN_AGE = 2.0      # fill notices lag up to ~1.2 s; never release sooner
LIMBO_FORCE_AGE = 10.0   # after this, trust the exchange's position()
SYNC_EVERY = 1.0
EPS = 1e-9
SIGN = {"buy": 1, "sell": -1}


class _State:
    def __init__(self, ex):
        self.ex = ex
        self.pos = 0.0
        self.orders = {}      # id -> {"side", "price", "rem"}   believed resting
        self.limbo = {}       # id -> {"side", "rem", "t"}       cancel said "not found"
        self.ghosts = []      # {"side", "rem", "t"}             place raised, fate unknown
        self.pending = {"buy": 0.0, "sell": 0.0}   # place requests in flight
        self.early = {}       # id -> filled size seen before we knew the id
        self.dead = set()     # ids written off; late notices must not double count
        self.changed = False

    def exposure(self, side):
        e = SIGN[side] * self.pos + self.pending[side]
        e += sum(o["rem"] for o in self.orders.values() if o["side"] == side)
        e += sum(o["rem"] for o in self.limbo.values() if o["side"] == side)
        e += sum(g["rem"] for g in self.ghosts if g["side"] == side)
        return e

    def free(self, side):
        return CAP - self.exposure(side)

    def on_fill(self, f):
        oid, side, size = f.get("id"), f.get("side"), float(f.get("size", 0))
        if size <= 0 or side not in SIGN or oid in self.dead:
            return
        self.pos += SIGN[side] * size
        self.changed = True
        for book in (self.orders, self.limbo):
            o = book.get(oid)
            if o is not None:
                o["rem"] -= size
                if o["rem"] <= EPS:
                    del book[oid]
                return
        # Unknown id: a place still in flight, or one whose reply we lost.
        for g in self.ghosts:
            if g["side"] == side and g["rem"] > EPS:
                g["rem"] -= size
                self.ghosts = [x for x in self.ghosts if x["rem"] > EPS]
                return
        self.early[oid] = self.early.get(oid, 0.0) + size


async def _fill_reader(st, q):
    while True:
        st.on_fill(await q.get())


async def _cancel(st, lane, ids):
    """Cancel ids. Anything not positively confirmed canceled stays reserved."""
    ids = [i for i in ids if i in st.orders]
    if not ids:
        return
    r = await lane.request("cancel", ids=ids)   # on error: orders stay "resting"
    canceled = set((r or {}).get("canceled") or [])
    not_canceled = (r or {}).get("not_canceled") or {}
    for i in ids:
        o = st.orders.get(i)
        if o is None:
            continue
        if i in canceled:
            del st.orders[i]
        elif i in not_canceled:
            # "not found" can mean "filled": keep its size reserved until the
            # fill notice shows up or the exchange position proves otherwise.
            del st.orders[i]
            st.limbo[i] = {"side": o["side"], "rem": o["rem"], "t": st.ex.now()}
        # mentioned in neither list: still treated as resting


async def _place(st, lane, side, price, want):
    size = math.floor(min(want, st.free(side)) + EPS)
    if size < MIN_SIZE:
        return
    st.pending[side] += size          # reserved before we yield to the loop
    try:
        r = await lane.request("place", side=side, price=price, size=size)
    except BaseException:
        st.ghosts.append({"side": side, "rem": size, "t": st.ex.now()})
        raise
    finally:
        st.pending[side] -= size
    oid = r["id"]
    rem = size - st.early.pop(oid, 0.0)
    if rem > EPS:
        st.orders[oid] = {"side": side, "price": price, "rem": rem}


async def _quote_side(st, lane, side, price):
    mine = [i for i, o in st.orders.items() if o["side"] == side]
    stale = [i for i in mine if abs(st.orders[i]["price"] - price) > 1e-6]
    if stale:
        await _cancel(st, lane, stale)
    resting = sum(o["rem"] for o in st.orders.values()
                  if o["side"] == side and abs(o["price"] - price) <= 1e-6)
    if SIZE - resting >= MIN_SIZE:
        await _place(st, lane, side, price, SIZE - resting)


async def _sync(st, lane):
    """Resolve limbo / ghost reservations against the exchange's own view."""
    now = st.ex.now()
    try:
        oo = await lane.request("open_orders")
        p = float((await lane.request("position"))["position"])
    except Exception:
        return
    for o in oo or []:
        oid, side = o.get("id"), o.get("side")
        if side not in SIGN or oid in st.orders:
            continue
        rem = float(o.get("size", 0))
        st.limbo.pop(oid, None)       # it is resting after all
        for g in st.ghosts:           # this is (probably) the place whose reply we lost
            if g["side"] == side:
                st.ghosts.remove(g)
                break
        if rem > EPS:
            st.orders[oid] = {"side": side, "price": float(o.get("price", 0)), "rem": rem}
            st.changed = True
    old = [i for i, o in st.limbo.items() if now - o["t"] >= LIMBO_MIN_AGE]
    old_g = [g for g in st.ghosts if now - g["t"] >= LIMBO_MIN_AGE]
    if not old and not old_g:
        return
    if abs(p - st.pos) <= 1e-6:
        # Every fill the exchange knows about has been reported to us, so the
        # old unresolved orders are neither filled nor resting: release them.
        pass
    else:
        ages = [now - st.limbo[i]["t"] for i in old] + [now - g["t"] for g in old_g]
        if min(ages) < LIMBO_FORCE_AGE:
            return                    # a notice is probably still on its way
        st.pos = p                    # notice lost: the exchange is the truth
        st.dead.update(old)
    for i in old:
        del st.limbo[i]
    st.ghosts = [g for g in st.ghosts if g not in old_g]
    st.changed = True


def _px(x):
    return min(0.99, max(0.01, round(x + 1e-9, 2)))


async def run_bot(ex, duration):
    st = _State(ex)
    lanes = {"buy": ex.connect(), "sell": ex.connect()}
    feed = ex.feed()
    reader = asyncio.ensure_future(_fill_reader(st, ex.user_feed()))
    end = ex.now() + duration
    stop_quoting = end - 0.6          # leave time to pull everything
    center, fair, last_sync, backoff_until = None, None, 0.0, 0.0
    try:
        while ex.now() < stop_quoting:
            try:
                msg = await asyncio.wait_for(feed.get(), 0.2)
                while not feed.empty():        # use the newest tick
                    msg = feed.get_nowait()
                fair = msg["fair"]
            except asyncio.TimeoutError:
                pass
            now = ex.now()
            if (st.limbo or st.ghosts) and now - last_sync >= SYNC_EVERY:
                last_sync = now
                await _sync(st, lanes["buy"])
            if fair is None or now < backoff_until:
                continue
            moved = center is None or abs(fair - center) >= REQUOTE - 1e-12
            if not (moved or st.changed):
                continue
            if moved:
                center = fair
            st.changed = False
            res = await asyncio.gather(
                _quote_side(st, lanes["buy"], "buy", _px(center - HALF_SPREAD)),
                _quote_side(st, lanes["sell"], "sell", _px(center + HALF_SPREAD)),
                return_exceptions=True)
            if any(isinstance(r, Exception) for r in res):
                st.changed = True              # retry after a pause
                backoff_until = ex.now() + 1.0
            for r in res:
                if isinstance(r, asyncio.CancelledError):
                    raise r
        # Shutdown: do not leave quotes resting once nobody is watching them.
        for _ in range(3):
            if not st.orders or ex.now() >= end - 0.1:
                break
            try:
                await _cancel(st, lanes["buy"], list(st.orders))
            except Exception:
                await asyncio.sleep(0.1)
        rest = end - ex.now()
        if rest > 0:
            await asyncio.sleep(rest)
    finally:
        reader.cancel()
