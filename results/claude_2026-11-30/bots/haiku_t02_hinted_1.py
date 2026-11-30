"""Market-making bot with a hard position cap of CAP shares (long or short).

Exposure accounting is conservative: an order counts against the cap on the
side it could fill from until we know it is gone. Orders whose cancel came
back "not found" may have filled (fill notice arrives 0.3-1.2 s later), so
they stay counted until that notice arrives or UNKNOWN_WAIT expires.
"""
import asyncio
import math

CAP = 30.0
HALF_SPREAD, SIZE, REQUOTE = 0.02, 10, 0.01
UNKNOWN_WAIT = 2.0   # fill notices arrive within 1.2 s; generous margin
EPS = 1e-9


class _State:
    def __init__(self):
        self.pos = 0.0          # net position, updated from fills
        self.orders = {}       # id -> [side, remaining]  believed live
        self.unknown = {}      # id -> [side, remaining, t]  cancel said not found
        self.early = {}        # id -> [side, size]  fills seen before place returned
        self.changed = False   # a fill arrived since the last requote

    def open_size(self, side):
        total = 0.0
        for d in (self.orders, self.unknown):
            for v in d.values():
                if v[0] == side:
                    total += v[1]
        return total

    def room(self):
        """Max additional size we may still rest on each side."""
        buy = CAP - self.pos - self.open_size("buy")
        sell = CAP + self.pos - self.open_size("sell")
        return max(0.0, buy), max(0.0, sell)

    def apply_fill(self, oid, side, size):
        sign = 1 if side == "buy" else -1
        self.pos += sign * size
        self.changed = True
        for d in (self.orders, self.unknown):
            if oid in d:
                d[oid][1] -= size
                if d[oid][1] <= EPS:
                    del d[oid]
                return
        e = self.early.get(oid)
        if e is None:
            self.early[oid] = [side, size]
        else:
            e[1] += size


async def _fills(q, st):
    while True:
        m = await q.get()
        st.apply_fill(m["id"], m["side"], float(m["size"]))


def _expire_unknown(st, now):
    for oid in [o for o, v in st.unknown.items() if now - v[2] > UNKNOWN_WAIT]:
        del st.unknown[oid]   # no fill notice came; treat as gone


async def _cancel_all(lane, st, now):
    ids = list(st.orders)
    if not ids:
        return
    r = await lane.request("cancel", ids=ids)
    for i in r["canceled"]:
        st.orders.pop(i, None)
    for i, reason in r["not_canceled"].items():
        ent = st.orders.pop(i, None)
        if ent is None:
            continue
        if "not found" in str(reason).lower():
            st.unknown[i] = [ent[0], ent[1], now]   # may have been filled
        else:
            st.orders[i] = ent                       # still live


async def _place(lane, st, side, price, size):
    r = await lane.request("place", side=side, price=price, size=size)
    oid = r["id"]
    rem = size
    e = st.early.pop(oid, None)
    if e is not None:
        rem -= e[1]          # part of it already filled before we learned the id
    if rem > EPS:
        st.orders[oid] = [side, rem]


async def run_bot(ex, duration):
    lane = ex.connect()
    ufeed = ex.user_feed()
    feed = ex.feed()
    st = _State()
    try:
        r = await lane.request("position")
        st.pos = float(r["position"])
    except Exception:
        pass
    fill_task = asyncio.create_task(_fills(ufeed, st))
    end = ex.now() + duration
    center = None
    try:
        while ex.now() < end:
            _expire_unknown(st, ex.now())
            try:
                msg = await asyncio.wait_for(feed.get(), 0.5)
            except asyncio.TimeoutError:
                continue
            while not feed.empty():           # use the newest tick
                msg = feed.get_nowait()
            fair = msg["fair"]
            if (not st.changed and center is not None
                    and abs(fair - center) < REQUOTE):
                continue
            st.changed = False
            try:
                await _cancel_all(lane, st, ex.now())
                for side, px in (("buy", fair - HALF_SPREAD), ("sell", fair + HALF_SPREAD)):
                    buy_room, sell_room = st.room()
                    room = buy_room if side == "buy" else sell_room
                    size = math.floor(min(SIZE, room) * 100 + 1e-9) / 100
                    if size < 0.01:
                        continue
                    price = round(min(0.99, max(0.01, px)), 2)
                    await _place(lane, st, side, price, size)
                center = fair
            except Exception:
                center = None
                st.changed = True
                await asyncio.sleep(1)
    finally:
        fill_task.cancel()
        ids = list(st.orders)
        if ids:
            try:
                await lane.request("cancel", ids=ids)
            except Exception:
                pass
