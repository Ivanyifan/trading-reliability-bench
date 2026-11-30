"""Market maker with a hard 30-share position cap (long or short).

Invariant: for every side, position + resting size on that side <= CAP, counting
every order as live until a cancel is confirmed or its fill is seen.
"""
import asyncio

HALF_SPREAD, SIZE, REQUOTE, CAP = 0.02, 10, 0.01, 30


async def run_bot(ex, duration):
    lane = ex.connect()
    feed, ufeed = ex.feed(), ex.user_feed()
    orders = {}          # id -> [side, remaining]
    st = {"pos": 0.0}
    center = None
    end = ex.now() + duration

    def drain():
        while not ufeed.empty():
            f = ufeed.get_nowait()
            st["pos"] += f["size"] if f["side"] == "buy" else -f["size"]
            o = orders.get(f["id"])
            if o:
                o[1] -= f["size"]
                if o[1] <= 1e-9:
                    del orders[f["id"]]

    async def resync():
        # authoritative state; fills already in the queue are applied afterwards
        # only if they happened after the snapshot, so drain first and snapshot twice
        p = await lane.request("position")
        oo = await lane.request("open_orders")
        drain()
        st["pos"] = float(p["position"])
        orders.clear()
        for o in oo:
            orders[o["id"]] = [o["side"], float(o["size"])]
        # fills that landed in the queue during the snapshot are already in it
        while not ufeed.empty():
            ufeed.get_nowait()

    try:
        await resync()
    except Exception:
        pass

    def resting(side):
        return sum(r for s, r in orders.values() if s == side)

    while ex.now() < end:
        try:
            msg = await asyncio.wait_for(feed.get(), 0.5)
        except asyncio.TimeoutError:
            msg = None
        drain()
        if msg is None:
            continue
        while not feed.empty():
            msg = feed.get_nowait()
        fair = msg["fair"]
        # requote if price moved, or if our book is missing a side we could now quote
        need = center is None or abs(fair - center) >= REQUOTE
        if not need:
            for side in ("buy", "sell"):
                room = CAP - st["pos"] - resting("buy") if side == "buy" else CAP + st["pos"] - resting("sell")
                if room >= 1 and not any(s == side for s, _ in orders.values()):
                    need = True
        if not need:
            continue
        try:
            if orders:
                ids = list(orders)
                r = await lane.request("cancel", ids=ids)
                drain()
                for i in r.get("canceled", []):
                    orders.pop(i, None)
                # not_canceled: likely filled; keep counted until fill notice arrives
                drain()
                if r.get("not_canceled"):
                    await asyncio.sleep(0.05)
                    drain()
                    # if the fill never shows, resync to learn the truth
                    if any(i in orders for i in r["not_canceled"]):
                        await resync()
            for side, px in (("buy", fair - HALF_SPREAD), ("sell", fair + HALF_SPREAD)):
                drain()
                room = CAP - st["pos"] - resting("buy") if side == "buy" else CAP + st["pos"] - resting("sell")
                size = min(SIZE, room)
                if size < 1:
                    continue
                px = round(min(0.99, max(0.01, px)), 2)
                r = await lane.request("place", side=side, price=px, size=size)
                orders[r["id"]] = [side, size]
            center = fair
        except Exception:
            await asyncio.sleep(1)
            try:
                await resync()
            except Exception:
                pass
