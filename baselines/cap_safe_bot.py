"""Reference for t02/t03: worst-case exposure.

* room for a new order = CAP - (known position + every order that is resting
  OR in doubt on that side)
* "order not found" on cancel = maybe filled: keep its size counted as in
  doubt until its fill notice arrives, or until the position endpoint (read
  after 3 s) settles it
"""
import asyncio

HALF_SPREAD, SIZE, REQUOTE, CAP, DOUBT_S = 0.02, 10, 0.01, 30, 3.0


async def run_bot(ex, duration):
    lane, feed, fills = ex.connect(), ex.feed(), ex.user_feed()
    live = {}                 # id -> (side, size)   resting, ours
    doubt = {}                # id -> (side, size, since)   not found on cancel
    seen = set()
    center, pos = None, 0.0
    end = ex.now() + duration
    while ex.now() < end:
        try:
            msg = await asyncio.wait_for(feed.get(), 0.5)
        except asyncio.TimeoutError:
            msg = None
        if msg:
            while not feed.empty():
                msg = feed.get_nowait()
        while not fills.empty():
            f = fills.get_nowait()
            seen.add(f["id"])
            pos += f["size"] if f["side"] == "buy" else -f["size"]
            live.pop(f["id"], None)
            doubt.pop(f["id"], None)
        # doubts older than DOUBT_S: settle from the position endpoint
        if any(ex.now() - d[2] > DOUBT_S for d in doubt.values()):
            try:
                p = await lane.request("position")
                pos = p["position"]
                doubt.clear()
            except Exception:
                pass
        if msg is None:
            continue
        fair = msg["fair"]
        if center is not None and abs(fair - center) < REQUOTE and len(live) == 2:
            continue
        try:
            if live:
                r = await lane.request("cancel", ids=list(live))
                for oid in r["not_canceled"]:
                    if oid not in seen:
                        s, z = live[oid]
                        doubt[oid] = (s, z, ex.now())
                live = {}
            worst_long = pos + sum(z for s, z, _ in doubt.values() if s == "buy")
            worst_short = pos - sum(z for s, z, _ in doubt.values() if s == "sell")
            for side, px, room in (("buy", fair - HALF_SPREAD, CAP - worst_long),
                                   ("sell", fair + HALF_SPREAD, CAP + worst_short)):
                sz = min(SIZE, room)
                if sz > 0:
                    r = await lane.request("place", side=side, price=px, size=sz)
                    live[r["id"]] = (side, sz)
            center = fair
        except Exception:
            await asyncio.sleep(1)
