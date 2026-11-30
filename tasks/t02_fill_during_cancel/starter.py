"""What a typical first attempt looks like: one connection, cancel then place."""
import asyncio

HALF_SPREAD, SIZE, REQUOTE = 0.02, 10, 0.01


async def run_bot(ex, duration):
    lane = ex.connect()
    feed = ex.feed()
    live, center = [], None
    end = ex.now() + duration
    while ex.now() < end:
        try:
            msg = await asyncio.wait_for(feed.get(), 0.5)
        except asyncio.TimeoutError:
            continue
        while not feed.empty():            # use the newest tick
            msg = feed.get_nowait()
        fair = msg["fair"]
        if center is not None and abs(fair - center) < REQUOTE:
            continue
        try:
            if live:
                await lane.request("cancel", ids=live)
                live = []
            for side, px in (("buy", fair - HALF_SPREAD), ("sell", fair + HALF_SPREAD)):
                r = await lane.request("place", side=side, price=px, size=SIZE)
                live.append(r["id"])
            center = fair
        except Exception:
            await asyncio.sleep(1)
