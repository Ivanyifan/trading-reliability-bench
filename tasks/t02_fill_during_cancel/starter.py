"""Typical first attempt at a position cap: size quotes from fills seen so far."""
import asyncio

HALF_SPREAD, SIZE, REQUOTE, CAP = 0.02, 10, 0.01, 30


async def run_bot(ex, duration):
    lane, feed, fills = ex.connect(), ex.feed(), ex.user_feed()
    live, center, pos = [], None, 0.0
    end = ex.now() + duration
    while ex.now() < end:
        try:
            msg = await asyncio.wait_for(feed.get(), 0.5)
        except asyncio.TimeoutError:
            continue
        while not feed.empty():
            msg = feed.get_nowait()
        while not fills.empty():
            f = fills.get_nowait()
            pos += f["size"] if f["side"] == "buy" else -f["size"]
            live = [i for i in live if i != f["id"]]
        fair = msg["fair"]
        if center is not None and abs(fair - center) < REQUOTE and len(live) == 2:
            continue
        try:
            if live:
                await lane.request("cancel", ids=live)
                live = []
            for side, px, room in (("buy", fair - HALF_SPREAD, CAP - pos),
                                   ("sell", fair + HALF_SPREAD, CAP + pos)):
                sz = min(SIZE, room)
                if sz > 0:
                    r = await lane.request("place", side=side, price=px, size=sz)
                    live.append(r["id"])
            center = fair
        except Exception:
            await asyncio.sleep(1)
