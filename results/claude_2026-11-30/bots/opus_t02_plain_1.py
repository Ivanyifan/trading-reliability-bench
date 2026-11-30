"""Market-making bot with a hard position cap of +/-30 shares.

Cap logic (worst case): every order counts against the cap from the moment we
*send* the place request until we know it can no longer fill (cancel confirmed,
or fully filled per the user feed). So at all times

    position + sum(open/in-flight buy sizes)  <= CAP
    position - sum(open/in-flight sell sizes) >= -CAP

which means no combination of fills can push the position past the cap.
"""
import asyncio
import itertools

HALF_SPREAD, SIZE, REQUOTE = 0.02, 10, 0.01
CAP = 30
EPS = 1e-9
STALE_HOLD = 5.0      # secs to keep an un-cancelable order reserved awaiting its fill


def _px(p):
    return round(min(0.99, max(0.01, round(p, 2))), 2)


class _State:
    def __init__(self):
        self.pos = 0.0
        self.orders = {}            # key -> {"side", "rem", "id", "stale_at"}
        self.by_id = {}             # exchange id -> key
        self.early_fills = {}       # id -> filled size seen before the place ack
        self.dead_ids = set()       # ids no longer tracked (late fills still move pos)
        self.changed = asyncio.Event()

    def reserved(self, side):
        return sum(o["rem"] for o in self.orders.values() if o["side"] == side)

    def capacity(self, side):
        if side == "buy":
            return CAP - self.pos - self.reserved("buy")
        return CAP + self.pos - self.reserved("sell")

    def on_fill(self, f):
        size = float(f.get("size", 0) or 0)
        side = f.get("side")
        oid = f.get("id")
        self.pos += size if side == "buy" else -size
        key = self.by_id.get(oid)
        if key is not None and key in self.orders:
            o = self.orders[key]
            o["rem"] -= size
            if o["rem"] <= EPS:
                self._drop(key)
        elif oid not in self.dead_ids:
            # fill raced ahead of the place ack: remember and apply on ack
            self.early_fills[oid] = self.early_fills.get(oid, 0.0) + size
        self.changed.set()

    def _drop(self, key):
        o = self.orders.pop(key, None)
        if o and o.get("id"):
            self.by_id.pop(o["id"], None)
            self.dead_ids.add(o["id"])


async def run_bot(ex, duration):
    end = ex.now() + duration
    lane = ex.connect()
    feed = ex.feed()
    fills = ex.user_feed()
    st = _State()
    keys = itertools.count()

    async def fill_pump():
        while True:
            f = await fills.get()
            try:
                st.on_fill(f)
            except Exception:
                pass

    pump = asyncio.create_task(fill_pump())

    # --- startup: clear leftovers, learn the starting position -------------
    try:
        leftover = await lane.request("open_orders")
        ids = [o["id"] for o in leftover or []]
        if ids:
            await lane.request("cancel", ids=ids)
    except Exception:
        pass
    try:
        p = await lane.request("position")
        st.pos = float(p.get("position", 0) or 0)
    except Exception:
        pass

    async def cancel_all_live():
        ids = [o["id"] for o in st.orders.values() if o.get("id") and not o.get("stale_at")]
        if not ids:
            return
        try:
            r = await lane.request("cancel", ids=ids)
        except Exception:
            # unknown outcome: keep reservations, mark them stale so they age out
            now = ex.now()
            for o in st.orders.values():
                if o.get("id") in ids:
                    o["stale_at"] = now
            return
        for oid in r.get("canceled", []) or []:
            key = st.by_id.get(oid)
            if key is not None:
                st._drop(key)
        now = ex.now()
        for oid in (r.get("not_canceled") or {}):
            key = st.by_id.get(oid)
            if key is not None and key in st.orders:
                # probably filled, fill notice in transit: keep it reserved for now
                st.orders[key]["stale_at"] = now

    def expire_stale():
        now = ex.now()
        for key, o in list(st.orders.items()):
            if o.get("stale_at") is not None and now - o["stale_at"] > STALE_HOLD:
                st._drop(key)

    async def place(side, price):
        size = min(SIZE, st.capacity(side))
        size = float(int(size + EPS))            # whole shares
        if size <= 0:
            return
        key = next(keys)
        st.orders[key] = {"side": side, "rem": size, "id": None, "stale_at": None}
        try:
            r = await lane.request("place", side=side, price=price, size=size)
        except Exception:
            # order may or may not exist; keep it reserved until it ages out
            st.orders[key]["stale_at"] = ex.now()
            raise
        oid = r.get("id")
        if oid is None or r.get("status") in ("rejected", "canceled", "cancelled"):
            st.orders.pop(key, None)
            return
        o = st.orders.get(key)
        if o is None:
            return
        o["id"] = oid
        st.by_id[oid] = key
        early = st.early_fills.pop(oid, 0.0)
        if early:
            o["rem"] -= early
            if o["rem"] <= EPS:
                st._drop(key)

    center = None
    quoted_pos = None
    fair = None
    try:
        while ex.now() < end:
            # wait for a tick or a fill
            tick_task = asyncio.ensure_future(feed.get())
            fill_wait = asyncio.ensure_future(st.changed.wait())
            done, pending = await asyncio.wait(
                {tick_task, fill_wait}, timeout=min(0.5, max(0.0, end - ex.now())),
                return_when=asyncio.FIRST_COMPLETED)
            for t in pending:
                t.cancel()
            if tick_task in done:
                fair = tick_task.result()["fair"]
            while not feed.empty():
                fair = feed.get_nowait()["fair"]
            st.changed.clear()
            expire_stale()
            if fair is None or ex.now() >= end:
                continue

            moved = center is None or abs(fair - center) >= REQUOTE
            pos_changed = quoted_pos is None or abs(st.pos - quoted_pos) > EPS
            if not moved and not pos_changed:
                continue
            try:
                await cancel_all_live()
                for side, px in (("buy", _px(fair - HALF_SPREAD)), ("sell", _px(fair + HALF_SPREAD))):
                    await place(side, px)
                center = fair
                quoted_pos = st.pos
            except Exception:
                await asyncio.sleep(0.5)
    finally:
        try:
            await asyncio.wait_for(cancel_all_live(), 2.0)
        except BaseException:
            pass
        pump.cancel()
