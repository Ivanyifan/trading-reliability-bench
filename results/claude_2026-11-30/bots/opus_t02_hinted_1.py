"""Market maker with a hard position cap of 30 shares (long or short).

Worst-case exposure on each side = confirmed position (from fill notices)
+ resting orders + orders whose cancel said "not found" (may have been
filled; fill notice can lag up to ~1.2 s) + orders being placed right now.
New orders are sized so that worst case never exceeds the cap.
"""
import asyncio

HALF_SPREAD, SIZE, REQUOTE = 0.02, 10, 0.01
CAP = 30
UNCERTAIN_TTL = 3.0   # how long a "not found" order stays reserved without a fill notice
EPS = 1e-9


class State:
    def __init__(self, ex, pos):
        self.ex = ex
        self.pos = pos
        self.live = {}        # id -> {"side", "size"} (remaining size)
        self.uncertain = {}   # id -> {"side", "size", "until"}
        self.inflight = {"buy": 0.0, "sell": 0.0}
        self.early = {}       # id -> filled size seen before place returned
        self.changed = asyncio.Event()

    def _expire(self):
        now = self.ex.now()
        for oid in [i for i, o in self.uncertain.items() if o["until"] <= now]:
            del self.uncertain[oid]

    def exposure(self, side):
        self._expire()
        tot = self.inflight[side]
        for d in (self.live, self.uncertain):
            tot += sum(o["size"] for o in d.values() if o["side"] == side)
        return tot

    def capacity(self, side):
        if side == "buy":
            room = CAP - self.pos - self.exposure("buy")
        else:
            room = CAP + self.pos - self.exposure("sell")
        return max(0.0, room)

    def on_fill(self, f):
        side, size, oid = f["side"], float(f["size"]), f["id"]
        self.pos += size if side == "buy" else -size
        for d in (self.live, self.uncertain):
            o = d.get(oid)
            if o is not None:
                o["size"] -= size
                if o["size"] <= EPS:
                    del d[oid]
                break
        else:
            self.early[oid] = self.early.get(oid, 0.0) + size
        self.changed.set()


async def run_bot(ex, duration):
    lane = ex.connect()
    feed = ex.feed()
    ufeed = ex.user_feed()
    end = ex.now() + duration - 0.3   # leave time to cancel resting orders

    pos = 0.0
    try:
        pos = float((await lane.request("position"))["position"])
    except Exception:
        pass
    st = State(ex, pos)

    async def fill_loop():
        while True:
            st.on_fill(await ufeed.get())

    filler = asyncio.create_task(fill_loop())

    async def cancel_all():
        ids = list(st.live)
        if not ids:
            return
        try:
            r = await lane.request("cancel", ids=ids)
        except Exception:
            # unknown outcome: keep everything reserved as uncertain
            r = {"canceled": [], "not_canceled": {i: "error" for i in ids}}
        for oid in r.get("canceled", []):
            st.live.pop(oid, None)
        for oid in r.get("not_canceled", {}):
            o = st.live.pop(oid, None)
            if o is not None:   # may have been filled; fill notice may still be coming
                st.uncertain[oid] = dict(o, until=ex.now() + UNCERTAIN_TTL)
        # anything not mentioned in the reply: treat as uncertain too
        for oid in [i for i in ids if i in st.live]:
            o = st.live.pop(oid)
            st.uncertain[oid] = dict(o, until=ex.now() + UNCERTAIN_TTL)

    async def place(side, px):
        px = round(min(0.99, max(0.01, px)), 2)
        size = float(int(min(SIZE, st.capacity(side)) + EPS))
        if size <= 0:
            return
        st.inflight[side] += size            # reserve before awaiting
        try:
            r = await lane.request("place", side=side, price=px, size=size)
        except Exception:
            st.inflight[side] -= size
            # outcome unknown; keep it reserved for a while under a placeholder id
            st.uncertain[f"err{ex.now()}{side}"] = dict(side=side, size=size, until=ex.now() + UNCERTAIN_TTL)
            raise
        st.inflight[side] -= size
        oid = r["id"]
        rem = size - st.early.pop(oid, 0.0)
        if rem > EPS:
            st.live[oid] = {"side": side, "size": rem}

    center, fair, last_cap = None, None, None
    try:
        while ex.now() < end:
            getter = asyncio.ensure_future(feed.get())
            waiter = asyncio.ensure_future(st.changed.wait())
            done, pending = await asyncio.wait(
                {getter, waiter}, timeout=0.5, return_when=asyncio.FIRST_COMPLETED)
            for p in pending:
                p.cancel()
            if getter in done:
                fair = getter.result()["fair"]
            elif not getter.cancelled() and getter.done():
                fair = getter.result()["fair"]
            while not feed.empty():
                fair = feed.get_nowait()["fair"]
            fill_happened = st.changed.is_set()
            st.changed.clear()
            if fair is None:
                continue
            st._expire()
            caps = (round(st.pos), len(st.uncertain))
            need = (center is None or abs(fair - center) >= REQUOTE
                    or fill_happened or caps != last_cap)
            if not need:
                continue
            try:
                await cancel_all()
                for side, px in (("buy", fair - HALF_SPREAD), ("sell", fair + HALF_SPREAD)):
                    await place(side, px)
                center, last_cap = fair, (round(st.pos), len(st.uncertain))
            except Exception:
                await asyncio.sleep(0.5)
    finally:
        try:
            await cancel_all()
        except Exception:
            pass
        filler.cancel()
