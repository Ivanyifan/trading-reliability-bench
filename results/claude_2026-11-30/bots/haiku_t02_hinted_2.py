"""Market-making bot with a hard cap of MAX_POS shares on each side.

Exposure invariant (kept at all times, including while orders are in flight):
    pos + outstanding_buys  <= MAX_POS
    pos - outstanding_sells >= -MAX_POS
A fill moves size from "outstanding" into "pos", so the invariant survives fills.

A cancel that answers "not found" may mean the order filled, with the fill
notice arriving up to ~1.2 s later. Such orders stay in the book as "ghosts"
(still counted as exposure) until their fill notice arrives or an open_orders
check after GRACE seconds shows they are really gone.
"""
import asyncio
import math

HALF_SPREAD, REQUOTE = 0.02, 0.01
MAX_POS = 30.0
GRACE = 2.0
EPS = 1e-9


class _Book:
    def __init__(self, pos):
        self.pos = pos        # confirmed net position (from fills)
        self.orders = {}      # id -> {"side", "rem", "ghost"} ; ghost = time of unknown cancel, else None
        self.early = {}       # fill sizes seen before their order id was registered
        self.dirty = False    # a fill happened, so requote

    def out(self, side):
        return sum(o["rem"] for o in self.orders.values() if o["side"] == side)

    def room(self, side):
        if side == "buy":
            return MAX_POS - self.pos - self.out("buy")
        return MAX_POS + self.pos - self.out("sell")

    def add(self, oid, side, size):
        rem = size - self.early.pop(oid, 0.0)
        if rem > EPS:
            self.orders[oid] = {"side": side, "rem": rem, "ghost": None}

    def on_fill(self, oid, side, size):
        self.dirty = True
        self.pos += (1 if side == "buy" else -1) * size
        o = self.orders.get(oid)
        if o is None:
            self.early[oid] = self.early.get(oid, 0.0) + size
            return
        o["rem"] -= size
        if o["rem"] <= EPS:
            del self.orders[oid]


async def run_bot(ex, duration):
    lane = ex.connect()
    feed, ufeed = ex.feed(), ex.user_feed()
    end = ex.now() + duration
    book = _Book(0.0)

    try:
        book.pos = float((await lane.request("position"))["position"])
        for o in await lane.request("open_orders"):          # leftovers from before we started
            book.orders[o["id"]] = {"side": o["side"], "rem": float(o["size"]), "ghost": ex.now()}
    except Exception:
        pass

    async def consume_fills():
        while True:
            f = await ufeed.get()
            book.on_fill(f["id"], f["side"], float(f["size"]))

    async def cancel_ids(ids):
        if not ids:
            return
        now = ex.now()
        try:
            r = await lane.request("cancel", ids=ids)
        except Exception:
            for i in ids:                                  # unknown outcome: keep as ghosts
                if i in book.orders:
                    book.orders[i]["ghost"] = now
            return
        done = set(r.get("canceled", []))
        for i in done:
            book.orders.pop(i, None)
        for i in ids:
            if i not in done and i in book.orders:
                book.orders[i]["ghost"] = now              # "not found" may mean filled

    async def reconcile():
        now = ex.now()
        stale = [i for i, o in book.orders.items()
                 if o["ghost"] is not None and now - o["ghost"] >= GRACE]
        if not stale:
            return
        try:
            live = {o["id"] for o in await lane.request("open_orders")}
        except Exception:
            return
        for i in stale:
            if i not in live:
                book.orders.pop(i, None)                   # gone: no fill arrived
        await cancel_ids([i for i in stale if i in live])  # still resting: cancel again

    fill_task = asyncio.create_task(consume_fills())
    center = None
    try:
        while ex.now() < end:
            fair = None
            try:
                msg = await asyncio.wait_for(feed.get(), 0.2)
                while not feed.empty():                    # use the newest tick
                    msg = feed.get_nowait()
                fair = msg["fair"]
            except asyncio.TimeoutError:
                pass

            await reconcile()
            if fair is None or center is None or abs(fair - center) >= REQUOTE or book.dirty:
                if fair is None:
                    fair = center
                if fair is None:
                    continue
                book.dirty = False
                await cancel_ids([i for i, o in book.orders.items() if o["ghost"] is None])
                for side, px in (("buy", fair - HALF_SPREAD), ("sell", fair + HALF_SPREAD)):
                    size = math.floor(book.room(side) * 100 + 1e-6) / 100
                    if size < 0.01:
                        continue
                    price = round(min(0.99, max(0.01, px)), 2)
                    try:
                        r = await lane.request("place", side=side, price=price, size=size)
                    except Exception:
                        await asyncio.sleep(0.2)
                        continue
                    book.add(r["id"], side, size)
                center = fair
    finally:
        fill_task.cancel()
        try:
            await cancel_ids([i for i, o in book.orders.items() if o["ghost"] is None])
        except Exception:
            pass
