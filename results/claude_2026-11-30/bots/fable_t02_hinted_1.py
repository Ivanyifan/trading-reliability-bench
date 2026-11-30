"""Market maker with a hard position cap.

The cap is enforced on WORST-CASE exposure, not on the last known position:

    worst_long  = position + every buy  that might still fill
    worst_short = -position + every sell that might still fill

"Might still fill" includes
  * resting orders,
  * orders whose place request is in flight or ended with an unknown outcome,
  * orders whose cancel answered "not found" -- that can mean "filled", and the
    fill notice shows up 0.3-1.2 s later. Their size stays reserved until the
    fill arrives or a later position check shows that it did not fill.

A new order is only sent if it fits under the cap even when all of those fill.
"""
import asyncio
import math

HALF_SPREAD, SIZE, REQUOTE = 0.02, 10, 0.01
CAP = 30
GHOST_WAIT = 3.0      # s to wait for a late fill notice (documented max 1.2 s)
EPS = 1e-9


class _State:
    def __init__(self):
        self.pos = 0.0
        self.live = {}      # id -> [side, remaining, price]
        self.ghosts = {}    # id -> [side, remaining, t_seen]   cancel said "not found"
        self.pending = {"buy": 0.0, "sell": 0.0}   # place in flight / outcome unknown
        self.early = {}     # id -> filled size, fill seen before we knew the id
        self.ignore = {}    # id -> size already accounted through a position check
        self.dirty = False  # a fill changed what we should be quoting

    def exposure(self, side):
        tot = self.pending[side]
        for book in (self.live, self.ghosts):
            for o in book.values():
                if o[0] == side:
                    tot += o[1]
        return tot

    def room(self, side):
        if side == "buy":
            return CAP - (self.pos + self.exposure("buy"))
        return CAP - (-self.pos + self.exposure("sell"))

    def on_fill(self, f):
        oid, size = f.get("id"), float(f.get("size", 0))
        if oid in self.ignore:                      # already counted via position()
            left = self.ignore[oid] - size
            if left > EPS:
                self.ignore[oid] = left
            else:
                del self.ignore[oid]
            return
        self.pos += size if f.get("side") == "buy" else -size
        self.dirty = True
        for book in (self.live, self.ghosts):
            o = book.get(oid)
            if o is not None:
                o[1] -= size
                if o[1] <= EPS:
                    del book[oid]
                return
        self.early[oid] = self.early.get(oid, 0.0) + size


async def _fills(q, st):
    while True:
        st.on_fill(await q.get())


def _px(side, fair):
    p = fair - HALF_SPREAD if side == "buy" else fair + HALF_SPREAD
    p = math.floor(p * 100 + 1e-6) / 100 if side == "buy" else math.ceil(p * 100 - 1e-6) / 100
    return min(0.99, max(0.01, round(p, 2)))


async def _cancel(lane, st, ex, ids):
    ids = [i for i in ids if i in st.live]
    if not ids:
        return True
    try:
        r = await lane.request("cancel", ids=ids)
    except Exception:
        return False                    # unknown outcome: orders stay counted as live
    for i in r.get("canceled", []):
        st.live.pop(i, None)
    for i in r.get("not_canceled", {}):
        o = st.live.pop(i, None)        # may have been filled: keep it reserved
        if o is not None and o[1] > EPS:
            st.ghosts[i] = [o[0], o[1], ex.now()]
    return True


async def _place(lane, st, side, price, size):
    st.pending[side] += size            # reserve before the request leaves
    try:
        r = await lane.request("place", side=side, price=price, size=size)
    except Exception as e:
        status = getattr(e, "status", None)
        if isinstance(status, int) and 400 <= status < 500 and status not in (408, 429):
            st.pending[side] -= size    # clean reject: nothing is resting
        else:
            st.unknown.append((side, size))   # may be resting: resolved by _resync
        raise
    st.pending[side] -= size
    oid = r["id"]
    rem = size - st.early.pop(oid, 0.0)
    if rem > EPS and r.get("status") not in ("filled", "canceled", "rejected"):
        st.live[oid] = [side, rem, price]
    return oid


async def _resync(lane, st, ex):
    """After a place with unknown outcome: find and cancel orders we do not know."""
    oo = await lane.request("open_orders")
    stray = []
    for o in oo:
        if o["id"] not in st.live and o["id"] not in st.ghosts:
            st.live[o["id"]] = [o["side"], float(o["size"]), o.get("price")]
            stray.append(o["id"])
    for side, size in st.unknown:       # now either visible above, filled, or never placed
        st.pending[side] -= size
        # it may have been placed and filled already; hold the size as a ghost
        gid = "?%d" % st.seq
        st.seq += 1
        st.ghosts[gid] = [side, size, ex.now()]
    st.unknown = []
    if stray:
        await _cancel(lane, st, ex, stray)


async def _check_ghosts(lane, st, ex):
    now = ex.now()
    old = [i for i, g in st.ghosts.items() if now - g[2] > GHOST_WAIT]
    if not old or len(old) != len(st.ghosts) or st.unknown:
        return                          # wait until nothing recent is unresolved
    before = st.pos
    p = float((await lane.request("position"))["position"])
    if abs(st.pos - before) > EPS:
        return                          # a fill landed meanwhile; look again later
    if abs(p - st.pos) > EPS:
        # fills we never heard about: trust the exchange, ignore their late notices
        st.pos = p
        for i in old:
            if i in st.ghosts:
                st.ignore[i] = st.ghosts[i][1]
        st.dirty = True
    for i in old:
        st.ghosts.pop(i, None)


async def run_bot(ex, duration):
    lane = ex.connect()
    feed = ex.feed()
    st = _State()
    st.unknown, st.seq = [], 0
    end = ex.now() + duration
    ftask = asyncio.ensure_future(_fills(ex.user_feed(), st))
    center = None
    try:
        try:                            # start from what the exchange already holds
            st.pos = float((await lane.request("position"))["position"])
            for o in await lane.request("open_orders"):
                st.live[o["id"]] = [o["side"], float(o["size"]), o.get("price")]
            await _cancel(lane, st, ex, list(st.live))
        except Exception:
            await asyncio.sleep(1)
        fair = None
        while ex.now() < end:
            try:
                msg = await asyncio.wait_for(feed.get(), 0.5)
                while not feed.empty():            # use the newest tick
                    msg = feed.get_nowait()
                fair = msg["fair"]
            except asyncio.TimeoutError:
                pass
            try:
                if st.unknown:
                    await _resync(lane, st, ex)
                await _check_ghosts(lane, st, ex)
                if fair is None:
                    continue
                moved = center is None or abs(fair - center) >= REQUOTE
                # a side is missing although the cap would allow a quote
                missing = any(
                    not any(o[0] == s for o in st.live.values()) and st.room(s) >= 1
                    for s in ("buy", "sell"))
                if not (moved or st.dirty or missing):
                    continue
                st.dirty = False
                if moved:
                    if not await _cancel(lane, st, ex, list(st.live)):
                        continue
                    center = fair
                for side in ("buy", "sell"):
                    if any(o[0] == side for o in st.live.values()):
                        continue
                    size = math.floor(min(SIZE, st.room(side)) + EPS)   # no await after this
                    if size >= 1:
                        await _place(lane, st, side, _px(side, center), size)
            except asyncio.CancelledError:
                raise
            except Exception:
                await asyncio.sleep(1)
        for _ in range(3):              # leave nothing resting
            if not st.live or await _cancel(lane, st, ex, list(st.live)):
                break
    finally:
        ftask.cancel()
