import asyncio

HALF_SPREAD, SIZE, REQUOTE, CAP = 0.02, 10, 0.01, 30
GRACE = 2.5  # fill notice may lag up to ~1.2s after an ambiguous cancel


async def run_bot(ex, duration):
    lane = ex.connect()
    feed, ufeed = ex.feed(), ex.user_feed()
    pos = 0.0
    orders = {}      # id -> [side, remaining, expire_at or None]  (counted toward worst case)
    early = {}       # fills seen before the place reply registered the order
    center = None
    end = ex.now() + duration

    def apply_fill(f):
        nonlocal pos
        sz = f["size"]
        pos += sz if f["side"] == "buy" else -sz
        o = orders.get(f["id"])
        if o is None:
            early[f["id"]] = early.get(f["id"], 0) + sz
            return
        o[1] -= sz
        if o[1] <= 1e-9:
            del orders[f["id"]]

    def drain():
        while not ufeed.empty():
            apply_fill(ufeed.get_nowait())
        now = ex.now()
        for i in [i for i, o in orders.items() if o[2] is not None and now > o[2]]:
            del orders[i]

    def exposure(side):
        t = sum(o[1] for o in orders.values() if o[0] == side)
        return pos + t if side == "buy" else -pos + t

    while ex.now() < end:
        drain()
        try:
            msg = await asyncio.wait_for(feed.get(), 0.3)
        except asyncio.TimeoutError:
            msg = None
        drain()
        if msg is None:
            continue
        while not feed.empty():
            msg = feed.get_nowait()
        fair = msg["fair"]
        have_cap = any(exposure(s) < CAP for s in ("buy", "sell"))
        live = [i for i, o in orders.items() if o[2] is None]
        if center is not None and abs(fair - center) < REQUOTE and not (have_cap and len(live) < 2 and False):
            continue
        try:
            if live:
                r = await lane.request("cancel", ids=live)
                for i in r.get("canceled", []):
                    orders.pop(i, None)
                now = ex.now()
                for i in r.get("not_canceled", {}):
                    if i in orders:
                        orders[i][2] = now + GRACE   # maybe filled; keep counting
                drain()
            for side, px in (("buy", fair - HALF_SPREAD), ("sell", fair + HALF_SPREAD)):
                drain()
                size = min(SIZE, CAP - exposure(side))
                px = round(min(0.99, max(0.01, px)), 2)
                if size <= 0:
                    continue
                r = await lane.request("place", side=side, price=px, size=size)
                oid = r["id"]
                rem = size - early.pop(oid, 0)
                if rem > 1e-9:
                    orders[oid] = [side, rem, None]
            center = fair
        except Exception:
            await asyncio.sleep(0.5)
            center = None
